"""Pressure and settlement reductions. W4 provides validated per-bin meter operands."""
from collections import Counter, defaultdict
from dataclasses import dataclass
from itertools import groupby
from i2 import schema as c
from .evidence import ref, inventory, path


@dataclass(frozen=True)
class MeterBin:
    sample: c.Ref
    pending_B: int
    # Actual branch times, including events carried by the next closing batch.
    denials: tuple[tuple[int, str], ...]
    closing_batch_valid: bool


@dataclass(frozen=True)
class Closing:
    session: c.Session
    writer: c.Ref
    native: c.Sample  # W4 MeterLog.commit, never a derivative Ref
    actual: int
    operands: str
    valid: bool


def paired_seconds(t, session, bins, closings, seconds):
    """Only the two actual sender grids. Retry readings have no closing batch."""
    native = Counter((r.native.evidence, r.writer.role) for r in closings)
    markers = Counter(e.record.evidence for row in bins
                      if (e := t.resolve(row.sample, c.Sample)) and row.sample.role == "relay")
    times = Counter()
    for row in closings:
        sample = t.resolve(row.writer, c.Sample)
        role, batch = row.writer.role, row.native
        at, when = row.actual, batch.scheduled_us
        if (session is not None and row.session == session and session.connection == 1
                and role in ("relay", "v0") and role in t.seals
                and batch.series == "transport" and batch.connection == 1
                and row.valid and batch.valid and batch.evidence and batch.evidence.role == role
                and native[batch.evidence, role] == 1 and when <= at < when+10000
                and sample and sample.producer == "W4" and sample.at_us == at
                and sample.record == c.Sample("writer", when, 1, True, row.operands, batch.evidence)
                and (role == "v0" or markers[row.writer] == 1)):
            times[role, when] += 1
    return {s for s in seconds if all(times[role, t.time.t0_us+10000*k] == 1
            for k in range(s*100, (s+1)*100) for role in ("relay", "v0"))}


def operand_digest(source, at, scheduled, inventory_hash, pending, denials, valid):
    from i1.common import digest, encode
    return digest(encode([source.as_dict(), at, scheduled, inventory_hash, pending, denials, valid]))


def pressure(t, bins, telemetry):
    by_slot = defaultdict(list)
    blocked, queue, service = set(), set(), defaultdict(int)
    start = t.time.t0_us
    grid = Counter(e.record.scheduled_us for e in t[c.Sample]
                   if e.record.series == "transport" and e.record.connection == 1)
    expected = {ref(e) for e in t[c.Sample] if e.record.series == "transport" and e.record.connection == 1}
    t.check("pressure", expected == {row.sample for row in bins} and max(grid.values(), default=0) <= 1,
            "raw_samples")
    # Any new operation on this stream ends the previous pending wait.
    writers = defaultdict(list)
    for e in t[c.Poll]:
        p = e.record
        writers[p.work.binding, p.stream].append(e)
    ends = {}
    for events in writers.values():
        events.sort(key=lambda e: (e.record.start.at_us, e.record.start.seq))
        for old, new in zip(events, events[1:]):
            ends[ref(old)] = new.record.start.at_us
    for e in t[c.WriterExposure]:
        w = e.record
        if w.blocked:
            t.check("pressure", ends.get(w.application_poll, w.end_us) >= w.end_us,
                    "writer_lifetime", ref(e))
    for row in bins:
        e = t.resolve(row.sample, c.Sample)
        if not e or e.record.series != "transport" or e.record.connection != 1:
            t.check("pressure", None, "sample_binding")
            continue
        source = t.resolve(e.record.evidence, c.Sample)
        bound = (source and source.producer == e.producer == "W4" and
                 e.header.role == source.header.role and e.header.role in t.seals and
                 source.record.series == "writer" and source.record.connection == 1 and
                 source.record.scheduled_us == e.record.scheduled_us and source.at_us == e.at_us and
                 source.record.valid == e.record.valid == row.closing_batch_valid and
                 e.record.inventory_sha256 == operand_digest(e.record.evidence, e.at_us, e.record.scheduled_us,
                     source.record.inventory_sha256, row.pending_B, row.denials, row.closing_batch_valid))
        if not t.check("pressure", bool(bound), "sample_binding", row.sample):
            continue
        offset = e.record.scheduled_us-start
        n = offset//10_000
        valid = (grid[e.record.scheduled_us] == 1 and offset % 10_000 == 0 and (e.at_us-start)//10_000 == n and e.record.valid
                 and row.closing_batch_valid and type(row.pending_B) is int and row.pending_B >= 0)
        by_slot[n].append((valid, row.pending_B))
        if valid:
            for at, cause in row.denials:
                if (at-start)//10_000 == n and cause in ("cc", "conn", "stream"):
                    blocked.add((at-start)//10_000)
    for e in t[c.Datagram]:
        r = e.record
        if r.profile == c.Profile.PRESSURE and r.stage == "media" and r.direction == "down":
            n = (e.at_us-start)//10_000
            if r.after_B:
                queue.add(n)
            if r.action == "debit":
                service[n] += r.bytes_B
    output = {}
    for sec in range(4):
        a, b = start+sec*1_000_000, start+(sec+1)*1_000_000
        slots = range(sec*100, (sec+1)*100)
        valid = {n for n in slots if len(by_slot[n]) == 1 and by_slot[n][0][0]}
        hits = {n for n in valid if by_slot[n][0][1] > 0}
        run = max((len(list(xs)) for yes, xs in groupby(n in hits for n in slots) if yes), default=0)
        blocks = len(valid & blocked)
        serviced = sum(service[n] for n in slots)
        observed = run >= 10 and bool(blocks or set(slots) & queue)
        proxy = len(hits) == 100 and serviced >= 1_615_000
        transport = len(hits) == 100 and blocks >= 50
        witnesses = defaultdict(list)
        for e in t[c.WriterExposure]:
            w = e.record
            poll = t.resolve(w.application_poll, c.Poll)
            if not poll or w.media not in ("tick", "report"):
                continue
            p, binding = poll.record, poll.record.work.binding
            if not (w.session == binding.session and w.session.connection == 1 and w.live and w.continuous
                    and w.direction == binding.data_direction and w.media == p.work.logical.media
                    and binding.request == (0 if w.media == "tick" else 66)
                    and p.stage == "Application" and p.offered_B and p.accepted_B == w.accepted_B):
                continue
            overlap = None
            end = min(w.end_us, ends.get(w.application_poll, w.end_us))
            if w.blocked and p.result == "pending" and p.end_us <= w.start_us:
                if max(w.start_us, a) < min(end, b):
                    overlap = (max(w.start_us, a), min(end, b))
            if overlap or a <= p.start.at_us < b or p.accepted_B and a <= p.end_us < b:
                witnesses[w.media].append((ref(e), p.work.logical.index, overlap))
        exercise = (sec >= 2 and sec in telemetry and observed and (proxy or transport)
                    and bool(witnesses["tick"] and witnesses["report"]))
        output[sec] = dict(skipped=sorted(set(slots)-valid), positive=len(hits), run=run,
                           blocked=blocks, service_B=serviced, pressure=observed, proxy=proxy,
                           transport=transport, witnesses=dict(witnesses), exercise=exercise)
    t.check("pressure", any(row["exercise"] for row in output.values()), "M6", pending=True)
    return output


def union(ranges):
    result = []
    for a, b in sorted(ranges):
        if result and a <= result[-1][1]:
            result[-1] = result[-1][0], max(b, result[-1][1])
        else:
            result.append((a, b))
    return result


def without(ranges, removed):
    result = []
    for a, b in ranges:
        left, right = removed
        if a < min(b, left):
            result.append((a, min(b, left)))
        if max(a, right) < b:
            result.append((max(a, right), b))
    return result


def totals(t, rows, planned):
    """Disjoint application coordinates per physical job. No byte materialization."""
    offered = accepted = abandoned = pending = 0
    jobs = defaultdict(list)
    for e in rows:
        jobs[e.record.work].append(e)
    for work, events in jobs.items():
        end = cursor = discarded = appended = 0
        pending_polls = {}
        queued, retired = [], []
        for e in sorted(events, key=lambda e: e.record.order.seq):
            r = e.record
            a, b, op = r.start_B, r.end_B, r.action
            ok = b <= planned.get(work.logical, 0)
            if op == "offer":
                ok &= a == end == 0 and b == planned.get(work.logical)
                end = b
            elif op == "accept":
                poll = t.resolve(r.poll, c.Poll)
                ok &= bool(poll and poll.record.stage == "Application" and poll.record.work == work
                           and poll.record.stream == r.stream and poll.at_us == e.at_us
                           and poll.record.accepted_B == b-a and poll.record.cursor_B == a)
                ok &= a == cursor and b <= end-discarded
                # An append happens inside the poll. A send or ACK can
                # race its return, which must never recreate queued bytes.
                if r.poll in pending_polls:
                    ok &= pending_polls.pop(r.poll) == (a,b,r.stream)
                else:
                    ok &= a >= appended
                    queued = union(queued+[(a, b)])
                cursor = b
            elif op == "unsent" and r.poll is not None:
                poll = t.resolve(r.poll, c.Poll)
                ok &= bool(poll and poll.record.stage == "Application" and poll.record.work == work
                           and poll.record.stream == r.stream and poll.record.cursor_B == a
                           and poll.record.accepted_B == b-a and r.poll not in pending_polls
                           and poll.record.start.at_us <= e.at_us <= poll.record.end_us
                           and a == cursor == appended and b <= end)
                pending_polls[r.poll] = (a,b,r.stream)
                appended = b
                queued = union(queued+[(a,b)])
            elif op == "abandon":
                ok &= a == cursor and b == end and not discarded
                discarded += b-a
            else:
                ok &= b <= max(cursor, appended)
                if op in ("unsent", "retry"):
                    queued = union(queued+[(a, b)])
                    for span in retired:
                        queued = without(queued, span)
                else:
                    queued = without(queued, (a, b))
                    if op in ("ack", "reset", "dispose"):
                        retired = union(retired+[(a, b)])
            t.check("settlement", ok, "range_delta", ref(e))
        offered += end
        accepted += cursor
        abandoned += discarded
        pending += sum(max(0, min(cursor,b)-a) for a,b in queued)
    return offered, accepted, offered-accepted-abandoned, abandoned, pending


def settlement(t, sessions, planned, certified, bindings=None):
    """certified maps independently audited W4 witness names to sets of event Refs."""
    return _settle_directions(t, sessions, planned, certified, bindings, bool(t.attempt.slot.profile))


def _settle_directions(t, sessions, planned, certified, bindings, proxied):
    drain = t.time.drain_us
    grouped, cuts, crossings = defaultdict(list), defaultdict(set), defaultdict(list)
    orders, tail, proved = defaultdict(list), defaultdict(list), set()
    accepted = Counter()
    offered = set()
    problems = set()
    jobs = defaultdict(list)
    for e in t[c.RangeDelta]:
        r = e.record
        tag = r.work.binding.session, r.work.binding.data_direction
        if not t.check("settlement", r.work.logical in planned and
                       sessions.get(r.work.binding.session.connection) == tag[0] and
                       (bindings is None or r.work.binding in bindings), "delta_route", ref(e)):
            problems.add(tag)
        orders[tag].append(r.order)
        jobs[tag].append(e)
        if r.action == "offer":
            if e.at_us <= drain:
                offered.add(r.work)
        if e.at_us <= drain:
            grouped[*tag, r.work.logical.media].append(e)
        else:
            tail[tag].append(e)
        if r.action == "accept":
            accepted[r.poll] += 1
    for tag, items in orders.items():
        items.sort(key=lambda item: item.seq)
        if not t.check("settlement", all(x.seq == j and (j == 1 or items[j-2].at_us <= x.at_us)
                                  for j, x in enumerate(items, 1)), "meter_sequence"):
            problems.add(tag)
    for tag, rows in jobs.items():
        before = len(t.checks)
        totals(t, rows, planned)  # Include tail spans and crossing poll results.
        if len(t.checks) != before:
            problems.add(tag)
    required = {e.record.work for e in t[c.Poll]+t[c.Admission]}
    for w in required - offered:
        tag = w.binding.session, w.binding.data_direction
        problems.add(tag)
        t.check("settlement", None, "missing_job")
    if t.spec.fixture == c.Fixture.PRESSURE:
        keys = {w.logical for w in offered}
        excluded = {e.record.schedule.key for e in t[c.Generation] if e.record.generated_us is None
                    and ref(e) in certified.get("pressure_terminal", ()) and e.header.role in t.seals}
        for k in planned.keys() - keys:
            n, direction = path(k)
            if k not in excluded:
                problems.add((sessions.get(n), direction))
        if planned.keys() - keys - excluded:
            t.check("settlement", None, "pressure_offers")
    for e in t[c.Poll]:
        r = e.record
        tag = r.work.binding.session, r.work.binding.data_direction
        if r.start.at_us <= drain < r.end_us:
            crossings[*tag, r.work.logical.media].append(ref(e))
        if r.stage == "Application" and r.accepted_B:
            if not t.check("settlement", True if accepted[ref(e)] == 1 else None, "missing_accept", ref(e)):
                problems.add(tag)
    complete = set()
    classes = {"relay_to_viewer": {"tick", "visual"}, "source_to_relay": {"tick", "visual"},
               "viewer_to_relay": {"report"}}
    for e in t[c.DCut]:
        r = e.record
        tag = r.session, r.direction
        key = *tag, r.media
        rows = grouped[key]
        observed = (r.offered_B, r.accepted_B, r.outstanding_B, r.abandoned_B, r.distinct_unsent_retry_B)
        if r.method == "unknown":
            problems.add(tag)
            t.check("settlement", None, "unknown_cut", ref(e))
            continue
        if r.method == "synchronized_cut":
            verified = (ref(e) in certified.get("synchronized_cut", ()) and
                        (not rows or totals(t, rows, planned) == observed))
        else:
            verified = (totals(t, rows, planned) == observed and r.ranges_sha256 == inventory(rows)
                        and r.last_seq == max((o.seq for o in orders[tag] if o.at_us <= drain), default=0))
        ok = (verified and r.drain_us == drain and key not in complete
              and r.media in classes.get(r.direction, ()) and e.at_us >= drain
              and Counter(r.crossing_polls) == Counter(crossings[key]))
        if t.check("settlement", ok, "inclusive_D", ref(e)):
            cuts[tag].add(ref(e))
            complete.add(key)
        else:
            problems.add(tag)
    directions = {(s, d) for n, s in sessions.items() for d in
                  (("source_to_relay",) if not n else ("relay_to_viewer", "viewer_to_relay"))}
    closed = set()
    counts = Counter((e.record.session, e.record.direction) for e in t[c.Settlement])
    for e in t[c.Settlement]:
        r = e.record
        tag = r.session, r.direction
        fields = ["transport_disposal", "terminal_fence", "socket_fence", "producer_close",
                  "child_joins", "releases"]
        if r.session.connection == 1 and proxied:
            fields.append("proxy_drain")
        live = (r.live_tasks, r.live_bindings, r.live_writers, r.live_permits, r.live_leases)
        t.check("leak", False if any(live) else None if None in live else True, "ownership", ref(e))
        disposal = t.resolve(r.transport_disposal, c.Sample)
        if disposal:
            from i2.capture.integrate import disposal_digest
            sample = disposal.record
            if not (disposal.producer == "W4" and sample.series == "resource" and sample.valid and
                    sample.connection == r.session.connection and sample.evidence and
                    sample.evidence.role == disposal.header.role and sample.scheduled_us == disposal.at_us and
                    sample.inventory_sha256 == disposal_digest(r.session, r.direction, sample.evidence,
                                                                disposal.at_us, inventory(tail[tag]))):
                problems.add(tag)
        else:
            problems.add(tag)
        ok = (tag in directions and counts[tag] == 1 and tag not in problems
              and e.at_us >= drain and set(r.cuts) == cuts[tag]
              and {k[2] for k in complete if k[:2] == tag} == classes[r.direction]
              and all(x.at_us <= e.at_us for x in jobs[tag])
              and all(t.by_ref[x].at_us <= e.at_us for x in r.cuts)
              and len(r.cuts) == (1 if r.direction == "viewer_to_relay" else 2)
              and all(getattr(r, name) in certified.get(name, ()) and getattr(r, name) in t.by_ref
                      and t.by_ref[getattr(r, name)].at_us <= e.at_us
                      and getattr(r, name).role in t.seals for name in fields) and r.after_D_sha256 == inventory(tail[tag])
              and not any(live) and None not in live)
        if t.check("settlement", True if ok else None, "disposal", ref(e)):
            proved.add(ref(e))
            closed.add(tag)
    t.check("settlement", True if closed == directions and directions else None, "final_directions")
    return proved
