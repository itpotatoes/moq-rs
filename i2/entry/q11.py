"""Read-only row-3 worksheet. No authorization, persistence or launch path."""
import argparse
import json
import os
from pathlib import Path
from types import SimpleNamespace

from i1.common import decode, digest, encode, integer, now, require
from i2 import cursor, integration, plan, schema as c
from i2.capture.integrate import Native
from i2.replay import Inputs
from i2.validity import EntryFacts, FAMILIES, reduce_attempt
from . import authority, coverage, dependencies, ledger, progression, readiness, records, review, runner, witnesses
from .q11_paths import exercise_check, offer, worksheet

A = readiness.ROWS[2].slot
ROLES = frozenset(plan.topology(A))


def remaining(begin, current, pre=0, post=0, margin=0):
    """Slack in integer µs from durable begin. No time is reserved."""
    elapsed = integer(current)-integer(begin)
    left = readiness.LIFECYCLE_WALL_US-readiness.planned_lifecycle_us()-elapsed
    require(elapsed >= 0 and left >= 0, "clock epoch or B begin deadline")
    spare = left-integer(pre)-integer(post)-integer(margin)
    require(spare >= 0, "insufficient B settlement margin")
    return spare


def load_state(root, directory, journal):
    identity = readiness.series_of(root)
    ladder = readiness.Ladder(root, identity.stable_id)
    require(journal == ladder.path/"ledger" == journal.resolve(), "wrong readiness ledger")
    require(not authority.vetoes(root), "series veto")
    require(not os.path.lexists(directory/"w8.review.gap"), "w8.review.gap")
    require(not cursor.Cursor(identity).status().used, "prior comparison attempt")
    rows = ladder.records()
    state = ladder.ledger(rows)
    begin = state.begin_of(3, 1)
    require(directory == ladder.path/"row-3"/begin["run"] == directory.resolve(), "wrong row-3 directory")
    require(state.next() == ("start", 4, 1) and state.counts()["connections"] == 4
            and not (state.failures or state.carried or state.deviations),
            f"uncleared A, next {state.next()}, pending {state.reviews.get(3, [{}])[-1].get('pending')}")
    result, = state.results[3]
    decision, = state.reviews[3]
    require(decision["status"] == "pass" and not decision["pending"] and not decision["carried"],
            "A review incomplete")
    receipt = review.load(root/"authority/consumed"/begin["authorization"])
    require(receipt["at"] == begin["at"] <= result["at"] <= decision["at"], "A clock or spend mismatch")
    candidate = (root/"candidate/inventory.json").read_bytes()
    require(digest(candidate) == state.inputs, "candidate digest")
    master = review.load(directory/"archive/master.json")
    require((master["preflight_sha256"], master["build_sha256"], master["argv"]) ==
            (identity.preflight_sha256, identity.build_sha256, decode(candidate)["commands"]), "series pins")
    return identity, state, begin, result, decision, journal.read_bytes()


def clean(directory, audit):
    guard = review.load(directory/"guard.end")
    recompute = review.load(directory/"recompute.json")
    require(runner.guard_ok(guard) and guard["status"] == 0, "guard or launcher exit")
    require(recompute["status"] == 0 and recompute["killed"] is False, "recompute failed")
    require(not audit.hold and audit.exits.keys() == ROLES and all(status == 0 for _, status in audit.exits.values()),
            "participant exit or blocking issue")


def rebuild(root, directory, att, facts, entry, auth):
    """Reopen W4 independently of the review derivatives. Keep the native address map."""
    ctx, d, audit, journal, settled, _ = review.primary(directory, root, att, facts, entry, auth, None)
    clean(directory, audit)
    native = {}
    for role in sorted(ROLES):
        inventory = ledger.native_inventory(directory, role)
        require(inventory == settled["roles"][role] and inventory["at"] <= audit.exits[role][0],
                f"{role} native inventory")
        native[role] = Native.load(directory/role, att, role, inventory["seal"])
    cap = witnesses.RetainedCapture(att, ctx.timeline, native)
    require(not cap.losses and not cap.incomplete, "native loss")
    _, peers, _ = witnesses.sockets(ctx, cap)
    cap.cert = review.observations(journal, False)
    rid = review.load(directory/"release.json")["id"]
    rows = [coverage.record(att, role, d, rid, audit.ends[role], native[role].rows,
                            [n for name, n in cap.links if name == role], True) for role in sorted(ROLES)]
    span = coverage.combine(att, d, rows)
    require(span.elapsed_us == 1000000 and all(x["kind"] == "complete" for x in rows), "media span")
    phase, truth = plan.workload(A)
    catalogue = review.load(directory/"archive/opportunities.json")["catalogue"]
    inputs = Inputs(att, ctx.timeline, tuple(sorted((*ROLES, "schedule", records.ROLE))),
                    review.frames(att, catalogue), {v: tuple(m) for v, m in enumerate(truth["masks"])},
                    certified=cap.cert)
    pin = review.projection(inputs, catalogue, truth)
    scheduled = integration.schedule(att, ctx.timeline, plan.original.read_table(), phase)
    graph = dependencies.register(A, ctx.timeline, scheduled)
    meters = witnesses.meters(cap, peers, None, True)
    endpoints = witnesses.endpoints(cap, scheduled)
    replay, _, receivers = integration.derive(cap, inputs, scheduled, pin, phase,
        endpoints=endpoints, meters=meters, sections=dict(sockets=peers, host=()),
        accounts=witnesses.host(cap, directory, journal), certified_seconds=(), extra={records.ROLE: journal})
    require(not cap.issues and receivers.keys() == endpoints[1].keys() and len(receivers) == 7
            and all(not r.errors for r in receivers.values()), "receiver coverage")
    require(cap.meters.keys() == peers.keys() and len(peers) == 8, "meter roster")
    for key, (log, _, grid, result) in cap.meters.items():
        fence = cap.receiver_fence(*key)
        require(fence.children_ok and fence.clock_verified and log.disposal is not None and not grid["missing"]
                and (result is None or result["status"] == "settled"), f"meter settlement {key}")
    return replay, cap, audit, graph, inputs.frames, phase, span


def verify_journal(directory, attempt, seal_sha, payload):
    """Compare against the complete canonical W5 byte stream, including its common assessment time."""
    raw = (directory/(review.ROLE+".seal")).read_bytes()
    seal = c.Seal.loads(raw)
    header = c.Header.for_attempt(attempt, review.ROLE)
    events = [c.Event(header, i, seal.through_us, "W5", x) for i, x in enumerate(payload, 1)]
    require(digest(raw) == seal_sha and records.seal(header, events).seal.dumps() == raw,
            "review seal or checks")
    with (directory/(review.ROLE+".rows")).open("rb") as stream:
        require(all(stream.readline(2049) == e.journal_row() for e in events) and not stream.read(1),
                "review checks or proofs")


def reconcile(doc, directory, replay, cap, audit, graph, span):
    """Rebuild all W5 scopes and W8's aggregate, including verified service outcomes."""
    t = replay.trace
    exercise_check(doc["exercises"])
    require(doc["exercises"] == replay.exercises, "W5 disagreement")
    require(doc["sources"] == {k: digest(s.dumps()) for k, s in t.seals.items()}, "source seals")
    require(not doc["deviations"] and doc["terminal"] is None and doc["actual_media_us"] == span.elapsed_us
            and encode(doc["coverage"]) == encode(span.records), "review deviations or span")
    targets, suppressed = graph.evaluate(replay)
    refs = {name: [r.as_dict() for r in sorted(group, key=lambda x: (x.role, x.seq))]
            for name, group in cap.cert.items()}
    deps = dependencies.document(SimpleNamespace(edges=graph.edges, suppressed=suppressed,
                                 observations=refs, boundaries={}, certified={}))
    require(encode(deps) == encode(doc["dependencies"]), "W5 dependencies")
    checks = list(replay.checks)
    service = list(review.service_references(t))
    if any(review.transport_outcome(log, grid) for log, _, grid, _ in cap.meters.values()):
        service.extend(sorted(cap.cert["transport"], key=lambda r: r.seq))
    outcomes = []
    if service or any(row[2] == "service" for row in audit.issues.rows):
        checks.append(review.check("service", "verified", service[:1] or sorted(cap.cert["terminal"], key=lambda r: r.seq)))
        outcomes.append("slot")
    require(doc["outcomes"] == outcomes and all(x.status in ("verified", "NA") for x in checks),
            "unresolved W5 check")
    verify_journal(directory, t.attempt, doc["seal"], (*checks, *replay.proofs))
    review.validate_proofs(SimpleNamespace(trace=t, sources=doc["sources"], additions=replay.proofs))
    by_ref = {c.Ref(review.ROLE, i): x for i, x in enumerate(checks, 1)}
    scoped = reduce_attempt(t.attempt, audit.facts, by_ref, targets, outcomes=outcomes,
        edges=graph.edges, suppressed=suppressed, required=tuple(replay.exercises),
        completed=tuple(replay.exercises), registry=FAMILIES | t.external | review.W8)
    expected = [dict(scope=k.as_dict(), endpoint=targets[k], disposition=x.as_dict(), digest=digest(x.dumps()))
                for k, x in sorted(scoped.items(), key=lambda p: p[0].dumps())]
    require(encode(doc["scoped"]) == encode(expected), "scoped W5 dispositions")
    aggregate = progression.overall(t.attempt, scoped, audit.facts)
    require(aggregate.permitted and aggregate.next_action == "review" and
            aggregate.dumps() == encode(doc["aggregate"]), "aggregate disposition")


def check(root, directory, journal, *, clock=now, pre=0, post=0, margin=0):
    packet = dict(attempt=str(directory), ledger=str(journal), raw="role/shard.i1:line@monotonic_us",
                  references=["archive/master.json", "archive/opportunities.json", "guard.end", "w4.settled",
                              records.SEAL, "w8.review.rows", "w8.review.seal", review.FILE])
    try:
        identity, state, begin, result, decision, snapshot = load_state(root, directory, journal)
        att = c.Attempt(A, 1, begin["run"], decision["manifest"])
        packet.update(series=identity.stable_id, run=att.run, candidate=state.inputs, manifest=att.manifest_sha256,
                      begin_us=begin["at"], active_us=result["elapsed_us"], report=decision["report"],
                      next=state.next(), pending=decision["pending"])
        remaining(begin["at"], clock(), pre, post, margin)
        doc = review.retained(directory, decision["report"], att, decision["disposition"])
        facts = EntryFacts(**result["facts"])
        replay, cap, audit, graph, frames, phase, span = rebuild(
            root, directory, att, facts, result["evidence_sha256"], begin["authorization"])
        packet.update(phase=phase, arm=A.arm.value, pictures=len(frames), offer=offer(phase, replay),
                      media_us=span.elapsed_us, bits=doc["exercises"], scopes=len(doc["scoped"]),
                      dependencies=doc["dependency_sha256"], checks=len(replay.checks), proofs=len(replay.proofs))
        reconcile(doc, directory, replay, cap, audit, graph, span)
        packet.update(worksheet(replay, frames, cap.native_ref))
        require(journal.read_bytes() == snapshot and not os.path.lexists(directory/"w8.review.gap"),
                "ledger or gap changed")
        require(not authority.vetoes(root), "series veto during check")
        packet["spare_us"] = remaining(begin["at"], clock(), pre, post, margin)
        return dict(packet, verdict="PASS", reasons=[])
    except Exception as exc:
        return dict(packet, verdict="HOLD", reasons=[f"{type(exc).__name__} {exc}"[:300]])


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    for name in ("root", "attempt", "ledger"):
        parser.add_argument("--"+name, type=Path, required=True)
    args = parser.parse_args()
    packet = check(args.root, args.attempt, args.ledger)
    print(json.dumps(packet, ensure_ascii=False, separators=(",", ":")))
    return int(packet["verdict"] != "PASS")


if __name__ == "__main__":
    raise SystemExit(main())
