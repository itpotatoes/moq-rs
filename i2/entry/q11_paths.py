"""Select actual linked lifecycle-A witnesses from a newly reconstructed W5 replay."""
from collections import defaultdict
from dataclasses import replace

from i1.common import require
from i2 import schema as c
from i2.capture.storage import SHARD
from i2.replay.choice import g, select
from i2.replay.evidence import ref

VIEWERS = range(3)
BITS = {"settlement", "shared_upload", "suppression", "normal_close"} | {
    f"v{v}_{name}" for v in VIEWERS
    for name in ("reverse", "tick", "delay", "visual", "startup", "reports", "chain")}


def exercise_check(bits):
    require(set(bits) == BITS, "exercise inventory")
    missing = sorted(k for k in BITS if bits[k] is not True)
    require(not missing, "missing W5 exercises " + ", ".join(missing))


def offer(phase, replay):
    t = replay.trace
    require(t.attempt.slot.fixture == c.Fixture.LIFE_A and t.spec.arm == c.Arm.L1
            and phase == 10 and t.spec.pictures == 30, "phase 10 FILTER-L1")
    source = {k: n for k, n in replay.planned.items() if k.viewer is None}
    reports = [n for k, n in replay.planned.items() if k.media == "report"]
    counts = (sum(k.media == "visual" for k in source), sum(k.media == "tick" for k in source),
              len(source), sum(source.values()), len(replay.planned)-len(source)-len(reports),
              len(reports), sum(reports))
    require(counts == (844, 90, 934, 6524226, 2802, 90, 2880), "opportunity counts or bytes")
    scheduled = {e.record.schedule.key: e.record.schedule for e in t[c.Scheduled]}
    for v in VIEWERS:
        for i in range(30):
            for media, j in (("picture", i), ("tick", 3*i)):
                s = scheduled[c.OpportunityKey(t.attempt.slot.stable_id, v, media, j)]
                require((s.pts_us, s.event, s.scheduled_us, s.deadline_us) ==
                        (g(i), i+1, t.time.t0_us+g(i), t.time.t0_us+g(i)+150000), "3i anchor or J")
    return dict(zip(("visual", "tick", "uploads", "upload_B", "potential_clones", "reports", "report_B"), counts))


def sessions(wire):
    require(wire.complete and set(wire.sessions) == {0, 1, 2, 3}, "four sessions")
    aliases = {(b.session.connection, b.request, b.alias, b.track)
               for b in wire.bindings if b.data_direction == "viewer_to_relay"}
    require(aliases == {(v+1, 66, 66, f"view.v{v}") for v in VIEWERS}, "reverse alias reuse")
    return [wire.sessions[n].as_dict() for n in range(4)]


def silent(physical, proof, transfers):
    """D nonreceipt alone cannot rule out a writer, partial read or charge."""
    return (proof.presence == "missing" and proof.first_obstruction == "selection"
            and proof.coverage is not None and not proof.shadow_only and not transfers
            and not any(physical[k] for k in ("admissions", "opens", "polls", "charges", "accepted_B")))


def worksheet(replay, frames, native_ref):
    t, work, dec = replay.trace, replay.work, replay.decisions
    proofs = {p.key: p for p in replay.proofs if p.horizon == "D"}
    result = dict(sessions=sessions(replay.wire), viewers={})

    def mark(addr):
        event = t.by_ref[addr]
        raw = native_ref[addr]
        shard, offset = divmod(raw.seq-1, SHARD)
        return f"{raw.role}/{shard:05}.i1:{offset+2}@{event.at_us}"

    def hop(k):
        rr, val = work.rx.positive[k][0]
        proof = proofs[k]
        require(proof.presence == "present" and proof.receipt == rr and proof.validation == val,
                "attested L1")
        writes = [e for e in work.polls[k] if e.record.stage == "Application" and e.record.accepted_B
                  and e.record.stream == rr.stream and e.record.work == rr.work]
        require(sum(e.record.accepted_B for e in writes) == replay.planned[k], "positive application writes")
        b = rr.work.binding
        return dict(connection=b.session.connection, stream=rr.stream, alias=b.alias, request=b.request,
                    incarnation=b.incarnation, track=b.track, app_B=replay.planned[k],
                    write=mark(ref(writes[0])), last_read=mark(t.by_ref[rr.complete].record.last_read),
                    complete=mark(rr.complete), validation=mark(val))

    def report(v, j):
        k = c.OpportunityKey(t.attempt.slot.stable_id, v, "report", j)
        commit = dec.first[v, j, "relay"]
        return dict(j=j, sample=mark(ref(dec.samples[v, j])), fifo=mark(dec.first[v, j, "viewer"].record),
                    wire=hop(k), commit=mark(commit.record), commit_seq=commit.order.seq)

    positive = work.rx.positive
    # A RangeDelta offer also counts as work, even with zero accepted bytes.
    moved = {e.record.work.logical for e in t[c.RangeDelta]}
    chains = defaultdict(dict)
    suppressed = None
    for v in VIEWERS:
        for i, frame in enumerate(frames):
            ch, intent = dec.choices[v, i]
            require(ch and intent and i < 30, f"v{v} decision {i}")
            if i < 3:
                require(intent.reason == "startup" and intent.layers == select(frame, i, "W" if v else "U"),
                        f"v{v} startup {i}")
            for tier in frame.sizes:
                k = c.OpportunityKey(t.attempt.slot.stable_id, v, "visual", i, tier)
                src = replace(k, viewer=None)
                if not intent.executed or not work.joined[v, i]:
                    continue
                if tier not in ch.layers:
                    if (suppressed is None and positive.get(src) and k in work.ingress
                            and silent(work.physical[k], proofs[k], k in moved or positive.get(k))):
                        suppressed = dict(viewer=v, i=i, tier=tier, intent=mark(ref(dec.records[v, i])),
                            gate=mark(ref(work.ingress[k])), coverage_D=mark(proofs[k].coverage),
                            zero=["charge", "admission", "open", "poll", "offer", "write", "receive"])
                    continue
                win = ch.winner
                if not (win and ch.reason == "usable" and positive.get(src) and positive.get(k)):
                    continue
                due = t.time.t0_us+g(i)
                require(3 <= i-win.index <= 6 and win == dec.first[v, win.index, "relay"]
                        and win.order.at_us <= due == ch.cutoff_us, f"v{v} frozen winner {i}")
                ingress = work.ingress[k]
                admission, = work.admissions[k]
                join = work.joined[v, i]
                require(admission.record.work == positive[k][0][0].work
                        and admission.record.validation == ingress.record.validation == positive[src][0][1]
                        and admission.record.join == ref(join) and join.at_us <= due+150000,
                        f"v{v} admission link {i}/{tier}")
                chains[src][v] = k
    require(suppressed, "no covered zero-work suppression")
    shared = next((s for s in chains if len(chains[s]) >= 2), None)
    require(shared is not None, "two viewer chains on one upload")
    result.update(shared=dict(i=shared.index, tier=shared.tier, viewers=sorted(chains[shared])),
                  suppression=suppressed)
    for v in VIEWERS:
        k = chains[shared].get(v) or next((group[v] for group in chains.values() if v in group), None)
        require(k is not None, f"v{v} missing nonfallback chain")
        i = k.index
        ch, intent = dec.choices[v, i]
        tick = next((x for x in positive if x.viewer == v and x.media == "tick"
                     and positive[x] and positive.get(replace(x, viewer=None))), None)
        require(tick is not None, f"v{v} missing matching tick")
        d = next((x for x in replay.delays if x["viewer"] == v and x["domain"] == "relay"
                  and x["send_commit_us"] is not None and (v, x["j"]+3) in dec.anchors), None)
        require(d is not None, f"v{v} missing j+3 delay")
        result["viewers"][f"v{v}"] = dict(
            reports=[report(v, j) for j in (0, 1, 29)], winner=report(v, ch.winner.index),
            delay=dict(j=d["j"], send_commit_us=d["send_commit_us"], anchor=mark(ref(dec.anchors[v, d["j"]+3]))),
            i=i, tier=k.tier, cutoff_us=ch.cutoff_us, J_us=ch.cutoff_us+150000,
            mask=ch.mask, layers=ch.layers, trigger=mark(intent.trigger), intent=mark(ref(dec.records[v, i])),
            anchor=mark(ref(dec.anchors[v, i])), join=mark(ref(work.joined[v, i])),
            upload=hop(replace(k, viewer=None)), ingress=mark(ref(work.ingress[k])),
            admission=mark(ref(work.admissions[k][0])), visual=hop(k),
            tick=dict(j=tick.index, upload=hop(replace(tick, viewer=None)), viewer=hop(tick)))
    return result
