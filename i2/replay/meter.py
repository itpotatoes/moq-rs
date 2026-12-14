"""Pressure and settlement reductions. W4 provides validated per-bin meter operands."""
from collections import defaultdict
from dataclasses import dataclass
from itertools import groupby
from i2 import schema as c
from .evidence import ref, inventory


@dataclass(frozen=True)
class MeterBin:
    sample: c.Ref
    pending_B: int
    # Actual branch times, including events carried by the next closing batch.
    denials: tuple[tuple[int, str], ...]
    closing_batch_valid: bool


def pressure(t, bins, telemetry):
    by_slot = defaultdict(list)
    blocked, queue, service = set(), set(), defaultdict(int)
    start = t.time.t0_us
    for row in bins:
        e = t.resolve(row.sample, c.Sample)
        if not e or e.record.series != "transport" or e.record.connection != 1:
            t.check("pressure", None, "sample_binding")
            continue
        offset = e.record.scheduled_us-start
        n = offset//10_000
        valid = (offset % 10_000 == 0 and (e.at_us-start)//10_000 == n and e.record.valid
                 and row.closing_batch_valid and type(row.pending_B) is int and row.pending_B >= 0)
        by_slot[n].append((valid, row.pending_B))
        if valid:
            for at, cause in row.denials:
                if cause in ("cc", "conn", "stream"):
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
            if w.blocked and p.result == "pending" and p.end_us <= w.start_us:
                if max(w.start_us, a) < min(w.end_us, b):
                    overlap = (max(w.start_us, a), min(w.end_us, b))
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
        end = cursor = discarded = 0
        queued, retired = [], []
        for e in sorted(events, key=lambda e: e.record.order.seq):
            r = e.record
            a, b, op = r.start_B, r.end_B, r.action
            ok = b <= planned.get(work.logical, 0)
            if op == "offer":
                ok &= a == end == 0
                end = b
            elif op == "accept":
                poll = t.resolve(r.poll, c.Poll)
                ok &= bool(poll and poll.record.stage == "Application" and poll.record.work == work
                           and poll.record.stream == r.stream and poll.at_us == e.at_us
                           and poll.record.accepted_B == b-a and poll.record.cursor_B == a)
                ok &= a == cursor and b <= end-discarded
                cursor = b
                queued = union(queued+[(a, b)])
            elif op == "abandon":
                ok &= a == cursor and b == end and not discarded
                discarded += b-a
            else:
                ok &= b <= cursor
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
        pending += sum(b-a for a, b in queued)
    return offered, accepted, offered-accepted-abandoned, abandoned, pending


def settlement(t, sessions, planned, certified):
    """certified maps independently audited W4 witness names to sets of event Refs."""
    drain = t.time.drain_us
    grouped, cuts, crossings = defaultdict(list), defaultdict(set), defaultdict(list)
    orders, tail, proved = defaultdict(list), defaultdict(list), set()
    accepted = set()
    for e in t[c.RangeDelta]:
        r = e.record
        tag = r.work.binding.session, r.work.binding.data_direction
        orders[tag].append(r.order)
        if e.at_us <= drain:
            grouped[*tag, r.work.logical.media].append(e)
        else:
            tail[tag].append(e)
        if r.action == "accept":
            accepted.add(r.poll)
    for items in orders.values():
        items.sort(key=lambda item: item.seq)
        t.check("settlement", all(x.seq == j and (j == 1 or items[j-2].at_us <= x.at_us)
                                  for j, x in enumerate(items, 1)), "meter_sequence")
    for e in t[c.Poll]:
        r = e.record
        tag = r.work.binding.session, r.work.binding.data_direction
        if r.start.at_us <= drain < r.end_us:
            crossings[*tag, r.work.logical.media].append(ref(e))
        if r.stage == "Application" and r.accepted_B:
            t.check("settlement", True if ref(e) in accepted else None, "missing_accept", ref(e))
    complete = set()
    for e in t[c.DCut]:
        r = e.record
        tag = r.session, r.direction
        key = *tag, r.media
        rows = grouped[key]
        observed = (r.offered_B, r.accepted_B, r.outstanding_B, r.abandoned_B, r.distinct_unsent_retry_B)
        if r.method == "unknown":
            t.check("settlement", None, "unknown_cut", ref(e))
            continue
        if r.method == "synchronized_cut":
            verified = ref(e) in certified.get("synchronized_cut", ())
        else:
            verified = (totals(t, rows, planned) == observed and r.ranges_sha256 == inventory(rows)
                        and r.last_seq == max((o.seq for o in orders[tag] if o.at_us <= drain), default=0))
        ok = (verified and r.drain_us == drain and key not in complete
              and set(r.crossing_polls) == set(crossings[key]))
        if t.check("settlement", ok, "inclusive_D", ref(e)):
            cuts[tag].add(ref(e))
            complete.add(key)
    directions = {(s, d) for n, s in sessions.items() for d in
                  (("source_to_relay",) if not n else ("relay_to_viewer", "viewer_to_relay"))}
    closed = set()
    for e in t[c.Settlement]:
        r = e.record
        tag = r.session, r.direction
        fields = ["transport_disposal", "terminal_fence", "socket_fence", "producer_close",
                  "child_joins", "releases"]
        if r.session.connection == 1 and t.attempt.slot.profile:
            fields.append("proxy_drain")
        live = (r.live_tasks, r.live_bindings, r.live_writers, r.live_permits, r.live_leases)
        t.check("leak", False if any(live) else None if None in live else True, "ownership", ref(e))
        ok = (tag in directions and tag not in closed and e.at_us >= drain and set(r.cuts) == cuts[tag]
              and len(r.cuts) == (1 if r.direction == "viewer_to_relay" else 2)
              and all(getattr(r, name) in certified.get(name, ()) and getattr(r, name) in t.by_ref
                      for name in fields) and r.after_D_sha256 == inventory(tail[tag])
              and not any(live) and None not in live)
        if t.check("settlement", True if ok else None, "disposal", ref(e)):
            proved.add(ref(e))
            closed.add(tag)
    t.check("settlement", True if closed == directions and directions else None, "final_directions")
    return proved
