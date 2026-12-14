"""Offline adapters for verified artifacts. No launch, admission or permission."""
from collections import Counter, defaultdict
from dataclasses import dataclass, replace

from i1.common import require, integer, digest, encode
from i2 import plan, schema as c
from i2.analysis import adapter, cost, pairs, report
from i2.capture import storage, telemetry
from i2.capture.integrate import direction, indexed, seal
from i2.link import media
from i2.link.verify import verify_stage
from i2.replay.evidence import path
from i2.replay.meter import Closing, MeterBin, operand_digest


def schedule(attempt, timeline, rows, phase):
    """A schedule is supplied independently of any observed traffic."""
    items = plan.ledger(attempt.slot, rows, phase, timeline.t0_us)
    header = c.Header.for_attempt(attempt, "schedule")
    events = [c.Event(header, j, timeline.t0_us, "W1", r)
              for j, r in enumerate(plan.scheduled(attempt.slot, items), 1)]
    return seal(header, events, timeline.drain_us)


def receivers(capture, scheduled, permissions, pins):
    """permissions maps every non-picture key to (incarnations, independent Ref).
    Missing pins, parser errors and unknown opportunities cannot certify coverage.
    """
    groups, schedules = defaultdict(list), []
    require(scheduled.seal.header == c.Header.for_attempt(capture.attempt, "schedule") and
            scheduled.seal.verify(scheduled.rows), "unsealed schedule")
    for event in scheduled.rows:
        s = event.record.schedule
        if s.key.media != "picture":
            schedules.append(s)
            groups[path(s.key)].append((s.key, *permissions[s.key]))
    require(set(permissions) == {s.key for s in schedules} and len(permissions) == len(schedules),
            "opportunity inventory")
    require(set(pins) == set(groups), "endpoint roster")
    result = {}
    for (n, way), ops in groups.items():
        role = "relay" if way != "relay_to_viewer" else f"v{n-1}"
        if n not in capture.connections or any(x.role == role for x in getattr(capture, "losses", ())):
            continue
        endpoint = capture.endpoint(role, n, ops)
        rx = capture.receiver(role, n, endpoint, pins[n, way])
        if not rx.errors:
            capture.coverage(role, n, rx, schedules)
        result[n, way] = rx
    return result


@dataclass(frozen=True)
class LinkEvidence:
    journal: object
    trace: object
    summary: dict


def grades(summary):
    # Independent W6 checks include poll returns, required series and all carrier cuts.
    pin = digest(encode(report.plain(summary)))
    # Timer, eligibility and propagation series are replayed from W6
    # datagrams and wake rows at both cuts. Keep their full-series results
    # in the digest without turning them into undated shared violations.
    timed = {r["direction"]+"/"+r["kind"] for r in summary.get("timing", ()) if r["bad"]}
    residual = dict(summary, faults=[v for v in summary["faults"] if not isinstance(v, str) or v not in timed])
    return tuple(c.Sample(series, summary["through"], None, not residual[status], pin, c.Ref("link.media", 1))
                 for series, status in (("safety", "faults"), ("resource", "pending")))


def link(path, attempt, stage, pin, files, *, timeline=None, handoff=None, approved_sha256=None, legs=None):
    """Replay native nine-field input and poll records under a unique derivative header."""
    header = c.Header.for_attempt(attempt, "link."+stage)
    events = []

    def emit(at, record):
        require(record.profile == attempt.slot.profile and record.stage == stage, "link stage")
        events.append(c.Event(header, len(events)+1, at, "W6", record))

    if stage == "media":
        require(timeline and handoff and approved_sha256 and legs, "missing media proof")
        trace = media.verify_media(path, attempt, timeline, pin, files, handoff, approved_sha256, legs, emit)
        summary = dict(rates=list(trace.rates()), timing=list(trace.timing()), totals=trace.totals,
                       services=trace.services, series=trace.series, queue=trace.queue,
                       faults=trace.faults, pending=trace.pending)
        end = trace.end
        summary.update(handoff=approved_sha256, legs=legs, files=files, through=end)
        for item in grades(summary):
            events.append(c.Event(header, len(events)+1, end, "W6", item))
    else:
        result = verify_stage(path, attempt, stage, pin, files, emit)
        trace, summary, end = result.trace, result.summary(), result.stopped
    require(events and max(e.at_us for e in events) <= end, "link inventory")
    return LinkEvidence(seal(header, events, end), trace, summary)


def socket_inventory(src, timeline, local, peers):
    """Expand the actual final per-peer bins. Preserve failed and deferred sends separately."""
    rows = [(k, dict(x, at=at)) for _, at, k, x in src.rows if k.startswith(("socket_", "i2_socket_"))]
    arm, = [x for k, x in rows if k == "socket_arm"]
    end, = [x for k, x in rows if k == "i2_socket_end"]
    bins = [x for k, x in rows if k == "i2_socket_bin"]
    cuts = indexed(((x["port"], x) for k, x in rows if k == "i2_socket_D"), "duplicate cut")
    final = indexed(((x["port"], x) for k, x in rows if k == "socket_counts"
                     and x["phase"] == "final"), "duplicate final")
    require(arm["port"] == local and set(peers) == cuts.keys() == final.keys(), "socket peers")
    result = {}
    for peer in peers:
        cut = telemetry.socket_bins(bins, final[peer], arm, timeline=(timeline.t0_us, timeline.drain_us),
                                    peer=f"127.0.0.1:{peer}", subtotal=cuts[peer], end=end)
        result[local, peer] = arm, final[peer], cut
    return result


def carrier_legs(sockets, cuts, pressure):
    """Independent cut witnesses cover pre-arm and post-cut sends and ambiguous order.
    sockets includes both proxy directions, normalized to W4's segment counters.
    """
    required = media.peers(pressure)
    require(sockets.keys() == cuts.keys() == required, "carrier roster")
    result = {}
    for pair in required:
        _, sender, _ = sockets[pair]
        arm, recipient, _ = sockets[pair[::-1]]
        cut = cuts[pair]
        require((cut["armed"], cut["cutoff"]) == (arm["at"], recipient["at"]), "carrier cuts")
        require(47805 == pair[0] or not cut.get("crossings"), "non-proxy crossing")

        def totals(row, name):
            size, count = row[name][:2]
            return count, size

        leg = media.Leg(totals(sender, "sent"), cut["pre_arm"], cut["post_cut"], totals(recipient, "read"),
                        totals(recipient, "unread"), cut["losses"], arm["at"], recipient["at"],
                        cut["eagain"], recipient["truncated"], cut["sealed"], cut["witness"],
                        tuple(cut.get("crossings", ())))
        leg.reconcile()
        result[pair] = leg
    return result


def resource(role, watermark, producers, expected, rss, lock_us, *, occupied_slots):
    peak_bytes, slots, admitted, lost = watermark
    require(lost is False and integer(peak_bytes) <= integer(admitted), "journal loss")
    require(integer(rss) <= 4*storage.GIB, "RSS")
    require(integer(occupied_slots) <= integer(slots, 0, storage.SLOTS), "carry-in exceeds peak")
    return dict(burst=storage.burst(role, occupied_slots, producers, expected),
                rss=rss, lock_us=integer(lock_us), watermark=watermark)


def sample(capture, role, evidence, at, scheduled, connection, series, values, valid):
    """Seal independently observed gauges and deltas at the observation clock."""
    source = c.Ref(role, len(capture.rows[role])+1)
    rows = tuple(cost.Reading(source, at, hop, name, unit, integer(value), gauge, series)
                 for hop, name, unit, value, gauge in values)
    require(rows and len(set((r.path, r.name, r.unit) for r in rows)) == len(rows), "sample cardinality")
    event = c.Sample(series, scheduled, connection, valid, cost.sample_digest(rows), evidence)
    ref = capture.put(role, evidence.seq, at, event, producer="W4")
    require(source == ref and evidence.role == role, "sample provenance")
    return rows


def readings(capture, role, n):
    """Project independently replayed meter batches, including next-batch denials."""
    log, _, grid, _ = capture.meters[role, n]
    hop = (f"down{n-1}" if role == "relay" else f"reverse{n-1}") if n else (
        "relay_to_source" if role == "relay" else "upload")
    result, bins, denied = [], [], defaultdict(list)
    t0 = capture.time.t0_us
    for at, _, tag, _, _, _, mask, _ in log.rows:
        if tag == 5:
            for bit, cause in ((1, "conn"), (2, "stream"), (8, "cc")):
                if mask & bit:
                    denied[(at-t0)//10000].append((at, cause))
    for r in log.readings:
        if r.fence:
            continue
        k = (r.evidence.scheduled_us-t0)//10000
        valid = k in grid["valid"]
        pending = r.stats["pending"][0][3]
        values = [(hop, "lost", "packets", r.delta[11], False), (hop, "lost", "B", r.delta[12], False),
                  (hop, "flight", "B", r.stats["flight"], True), (hop, "cwnd", "B", r.stats["cwnd"], True),
                  (hop, "pending_visual", "B", pending, True)]
        # Only the pressure downlink provides W5's single transport grid.
        series = "transport" if n == 1 and role == "relay" else "writer"
        rows = sample(capture, role, r.evidence.evidence, r.actual, r.evidence.scheduled_us,
                      n, "writer", values, valid)
        result.extend(rows)
        if n == 1:
            if not hasattr(capture, "closings"):
                capture.closings = []
            capture.closings.append(Closing(capture.sessions[n], rows[0].source, r.evidence, r.actual,
                                            cost.sample_digest(rows), valid))
        if series == "transport":
            source, scheduled = rows[0].source, r.evidence.scheduled_us
            denials = tuple(denied[k])
            bound = operand_digest(source, r.actual, scheduled, cost.sample_digest(rows), pending, denials, valid)
            marker = c.Sample("transport", scheduled, n, valid, bound, source)
            address = capture.put(role, r.evidence.evidence.seq, r.actual, marker, producer="W4")
            bins.append(MeterBin(address, pending, denials, valid))
    return tuple(result), tuple(bins)


def analyze(capture, inputs, scheduled, projection_sha256, phase, *, extra=None, accounts=cost.Accounting()):
    require((inputs.attempt, inputs.timeline) == (capture.attempt, capture.time), "attempt binding")
    losses = getattr(capture, "losses", ())
    if losses:
        from i2.replay.loss import LossReplay
        require(adapter.Projection.capture(inputs).sha256 == projection_sha256, "manifest projection")
        failure = LossReplay(inputs.attempt, losses)
        for loss in losses:
            if loss.role in capture.unjoined:
                failure.trace.check("shared", None, "unjoined_inventory", loss.evidence)
        if capture.incomplete or scheduled is None or not inputs.frames or not inputs.truth:
            failure.trace.check("shared", None, "capture")
            # Positive contradictions survive missing downstream joins.
            for role, source in capture.sources.items():
                for seq, _, k, x in source.rows:
                    if k == "priority" and (x["installed"] != 255-x["wire"] or x["expiry"]):
                        failure.trace.check("shared", False, "priority", c.Ref(role, seq))
            for issue in capture.issues:
                if issue[2] == "control_prefix" and issue[0] not in {x.role for x in losses}:
                    failure.trace.check("controls", False, "control_chain")
            return failure, None
    journals = capture.derivatives() if losses else capture.journals()
    journals["schedule"] = scheduled
    for role, journal in (extra or {}).items():
        require(role not in journals, "journal collision")
        journals[role] = journal
    require(set(journals) == set(inputs.roles), "manifest roles")
    replay = adapter.replay_bound(inputs, journals, projection_sha256=projection_sha256)
    if losses:
        replay.trace.checks.extend(failure.checks)
    for _, _, _, result in capture.meters.values():
        if result is None:
            continue
        status = result["status"]
        replay.trace.check("settlement", False if status == "fault" else
                           True if status == "settled" else None, "native_settlement")
    for issue in capture.issues:
        replay.trace.check("shared", None if issue[2] in ("missing_meter", "control_unknown") else False, "capture")
    table = None
    if inputs.attempt.slot.fixture in (c.Fixture.COMPARISON, c.Fixture.CONCURRENT):
        accounts = replace(accounts, accepted_controls=tuple(capture.accepted.items()),
                           teardown_controls=accounts.teardown_controls | frozenset(capture.teardown))
        table = report.analyze(inputs, replay, phase=phase, accounts=accounts)
    return replay, table


def metric(table, measure, first, facts, checks, states, **proofs):
    diagnostic = table["diagnostic"]
    require(first == table["attempt"] and facts.entry == "yes", "first entry binding")
    # Caller may add independent W8 checks. Preserve every W5 occurrence, even repeats.
    checks = dict(checks)
    available = Counter(checks.values())
    for i, item in enumerate(diagnostic["checks"], 1):
        if available[item]:
            available[item] -= 1
        else:
            address = c.Ref("w5.metric", i)
            require(address not in checks, "check collision")
            checks[address] = item
    exercises = diagnostic["exercises"]
    require("required" not in proofs and "completed" not in proofs, "exercise override")
    proofs.update(required=tuple(exercises), completed=tuple(k for k, ok in exercises.items() if ok))
    verdicts = pairs.reduce_metrics(table["attempt"], table["timeline"], measure, facts, checks, states, **proofs)
    return report.metric_run(table, measure, first, verdicts)


def panel(runs, measure, group, missing, scope, inputs_sha256, scorer_sha256, ledger, artifact, write):
    table = pairs.inventory(runs, measure, group, missing=missing)
    raw, result = report.artifact("pair", table, scope, inputs_sha256, scorer_sha256)
    ledger.append("score", artifact, raw, write=write)
    return result


def native_costs(capture, *, sockets, host, link_evidence=None):
    """Socket returns, host gauges, queue levels and actual tag-8 retry ranges.
    No interval is promoted to complete by this adapter.
    """
    rows = []
    for (role, n), peer in sockets.items():
        way = direction(n, role == "relay")
        incoming = (f"reverse{n-1}" if role == "relay" else f"down{n-1}") if n else (
            "upload" if role == "relay" else "relay_to_source")
        hop = (f"down{n-1}" if role == "relay" else f"reverse{n-1}") if n else (
            "relay_to_source" if role == "relay" else "upload")
        src = capture.sources[role]
        for seq, at, k, x in src.rows:
            if k != "i2_socket_bin" or x["port"] != peer:
                continue
            # The native bin's event is emitted at final cutoff. Preserve
            # the scheduled bin separately and never date it by a packet guess.
            values = [(incoming if action in ("read", "unread") else hop, action, unit, x[action][j], False)
                      for action in telemetry.COUNTERS for j, unit in enumerate(("B", "datagrams"))]
            scheduled = x["t0"]+100_000*x["bin"]
            rows.extend(sample(capture, role, c.Ref(role, seq), at, scheduled, n, "socket", values, True))
        if (role, n) in capture.meters:
            log, inv, _, _ = capture.meters[role, n]
            require(inv.direction == way, "meter direction")
            retries = Counter()
            for delta in inv.deltas():
                if delta.action == "retry":
                    retries[delta.order.at_us] += delta.end_B-delta.start_B
            for at, total in sorted(retries.items()):
                rows.extend(sample(capture, role, log.disposal.ref, at, at, n, "writer",
                                   [(hop, "retry", "B", total, False)], True))
    for ref, at, values, ok in host:
        rows.extend(sample(capture, ref.role, ref, at, at, None, "host", values, ok))
    if link_evidence is not None:
        for e in link_evidence.journal.rows:
            r = e.record
            if isinstance(r, c.Datagram) and r.action in ("queued", "debit", "drop"):
                require(r.stage == "media" and r.profile == capture.attempt.slot.profile and
                        e.header.run == capture.attempt.run, "foreign proxy")
                values = [("proxy", r.direction+"_queue", "B", r.after_B, True),
                          ("proxy", r.direction+"_drops", "datagrams", int(r.action == "drop"), False)]
                # Link samples point to their exact W6 event, not a connection alias.
                target = c.Ref("relay", len(capture.rows["relay"])+1)
                readings = tuple(cost.Reading(target, e.at_us, *v, series="socket") for v in values)
                s = c.Sample("socket", e.at_us, None, True, cost.sample_digest(readings), c.Ref(e.header.role, e.seq))
                ref = capture.put("relay", e.seq, e.at_us, s, producer="W4")
                capture.native_ref[ref] = s.evidence
                rows.extend(readings)
    return tuple(rows)


def derive(capture, inputs, scheduled, projection_sha256, phase, *, endpoints, meters, sections,
           certified_seconds, link_evidence=None, accounts=cost.Accounting(), extra=None):
    """Complete verified direction joins, then bind the W1 projection for W5 and W7.
    Caller supplies the independent W8 evidence. No fallback can grant release.
    """
    losses = getattr(capture, "losses", ())
    if losses and (capture.incomplete or scheduled is None or not inputs.frames or not inputs.truth):
        replay, table = analyze(capture, inputs, scheduled, projection_sha256, phase)
        if scheduled is None or not inputs.frames or not inputs.truth:
            return replay, table, {}
        from i2.capture.survivors import SurvivingIO
        try:
            io = SurvivingIO(capture)
            rx = receivers(io, scheduled, *endpoints) if endpoints is not None else {}
            projections = io.projections()
        except (KeyError, ValueError, IndexError) as exc:
            replay.unjoined = str(exc) or type(exc).__name__
            replay.receiver_proofs(inputs, scheduled, {}, {}, (), extra)
            return replay, table, {}
        replay.native_ref = io.native_ref
        replay.receiver_proofs(inputs, scheduled, projections, io.sessions,
                               set(io.bindings.values()), extra)
        return replay, table, rx
    require(set(meters) == set(capture.links), "meter roster")
    bins, samples = [], []
    for (role, n), witnesses in meters.items():
        if witnesses is None or any(x.role == role for x in losses):
            capture.writer_prefix(role, n)
            capture.issues.append((role, n, "missing_meter"))
            continue
        capture.meter(role, n, **witnesses)
        observations, points = readings(capture, role, n)
        samples.extend(observations)
        bins.extend(points)
    rx = receivers(capture, scheduled, *endpoints)
    extra = dict(extra or {})
    if link_evidence:
        journal = link_evidence.journal
        require(journal.seal.header == c.Header.for_attempt(inputs.attempt, "link.media") and
                "link.media" not in extra and journal.seal.verify(journal.rows) and
                tuple(e.record for e in journal.rows[-2:]) == grades(link_evidence.summary) and
                link_evidence.summary["pending"] == link_evidence.trace.pending and
                link_evidence.summary["faults"] == link_evidence.trace.faults, "proxy derivative")
        extra["link.media"] = journal
    samples.extend(native_costs(capture, link_evidence=link_evidence, **sections))
    accounts = replace(accounts, readings=accounts.readings+tuple(samples))
    seconds = set(certified_seconds)
    if inputs.attempt.slot.fixture == c.Fixture.PRESSURE:
        for sender in ("relay", "v0"):
            grid = capture.meters.get((sender, 1))
            seconds = {s for s in seconds if grid and set(range(s*100, (s+1)*100)) <= grid[2]["valid"]}
    inputs = replace(inputs, bins=tuple(bins), telemetry=tuple(sorted(seconds)),
                     closings=tuple(getattr(capture, "closings", ())))
    replay, table = analyze(capture, inputs, scheduled, projection_sha256, phase, extra=extra, accounts=accounts)
    return replay, table, rx


def first_metric(table, measure, history, facts, checks, states, **proofs):
    from i2.validity import first_entries
    history = tuple(history)
    picked, deviations = first_entries(history)
    first = picked.get(table["attempt"].slot)
    require(first is not None, "unentered slot")
    require([f for a, f in history if a == first] == [facts], "entry history")
    return metric(table, measure, first, facts, checks, states, **proofs), deviations
