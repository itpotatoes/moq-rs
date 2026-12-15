"""RECORD 9. Scheduled coverage has its own proof, independent of sample time."""
from dataclasses import dataclass

from i1.common import digest, encode, integer, require
from i2 import plan, schema as c


@dataclass(frozen=True)
class Span:
    records: tuple
    elapsed_us: int | None
    terminal: bool


def schedule(role, slot):
    n = plan.setup(slot).pictures
    if role.startswith("v"):
        return {"report": n}
    if role == "shared" or role == "relay" and slot.fixture == c.Fixture.PRESSURE:
        return {"picture": n, "tick": 3*n}
    return {}


def terminal(role, rows, connections):
    """Use the actual admission cut after verifying the raw fences and disposal.
    No single connection is a boundary for the other connections."""
    cuts, refs = [], []
    for n in connections:
        stream = [r for r in rows if r[3].get("connection") == n]
        stops = [r for r in stream if r[2] == "i2_accept_stop"]
        closes = [r for r in stream if r[2] == "connection_end"]
        if len(stops) != 1 or len(closes) != 1:
            return None, ()
        seq, logged, _, stop = stops[0]
        close, ended, _, event = closes[0]
        actual = integer(stop["actual"])
        if not (stop["cause"] == "closed" and stop["closed_observed"] is True and event["closed"] is True
                and actual <= logged <= ended and seq < close and event["session"] == stop["session"]
                and all(t <= actual and i < seq for i, t, k, _ in stream if k in ("raw_accept", "rx_read"))):
            return None, ()
        refs.extend(((role, seq), (role, close)))
        cuts.append(actual)
    return (max(cuts), refs) if cuts else (None, ())


def record(attempt, role, d, release, end, rows, connections, accounted):
    """Rows are the sequenced raw native journal, not expanded viewer clones.
    accounted is supplied only after independent receiver and transport settlement."""
    expected = schedule(role, attempt.slot)
    seen, stamps, refs = dict.fromkeys(expected, 0), [], []
    closure = None
    for seq, at, kind, x in rows:
        if kind == "Generation":
            require(closure is None, "generation after close")
            key = x["schedule"]["key"]
            media, index = key["media"], integer(key["index"])
            require(key["slot_id"] == attempt.slot.stable_id and media in seen and seen[media] == index
                    and index < expected[media] and x["schedule"]["t0_us"] == d.t0
                    and key["viewer"] == (int(role[1]) if media == "report" else None)
                    and x["generated_us"] == at and d.t0 <= integer(at) <= end["at"], "generation sequence")
            seen[media] += 1
            stamps.append(at)
            refs.append((role, seq))
        elif kind == "ScheduleClose":
            require(closure is None, "duplicate schedule close")
            closure = at, x
            refs.append((role, seq))
    require(integer(end["generated"]) == len(stamps) and ("through_us" in end) == bool(stamps)
            and (not stamps or max(stamps) == integer(end["through_us"])), "generation digest")
    horizon = d.t0+d.duration
    kind, covered = "unknown", None
    if closure:
        at, x = closure
        require(x == dict(version="mv.i2.schedule.1", dispatch_seq=integer(x["dispatch_seq"], 1),
                          slot_id=attempt.slot.stable_id, reason=x["reason"], indices=seen,
                          t0_us=d.t0, horizon_us=horizon) and integer(at) <= end["at"], "schedule reconciliation")
        if accounted and x["reason"] == "returned" and at >= horizon and seen == expected:
            kind, covered = "complete", horizon
    if accounted and kind == "unknown":
        cut, proof = terminal(role, rows, connections)
        if cut is not None and cut < horizon and max(stamps, default=0) <= cut:
            # An early terminal accounts for the suffix only. It never hides a missing prefix.
            sizes = {k: min(n, (max(0, cut-d.t0)*(90 if k == "tick" else 30)+999999)//1000000)
                     for k, n in expected.items()}
            if sizes == seen:
                kind, covered = "terminal", max(d.t0, cut)
                refs.extend(proof)
    return dict(version="mv.i2.coverage.1", run=attempt.run, slot=attempt.slot.stable_id, number=attempt.number,
                manifest=attempt.manifest_sha256, role=role, release=release, end_sha256=digest(encode(end)),
                t0=d.t0, horizon_us=horizon, kind=kind, covered_until_us=covered,
                proof_refs=sorted(set(refs)))


def combine(attempt, d, records):
    roles = set(plan.topology(attempt.slot))-{"proxy"}
    require(len(records) == len(roles) and {x["role"] for x in records} == roles, "coverage roster")
    for row in records:
        require(row["run"] == attempt.run and row["slot"] == attempt.slot.stable_id
                and row["number"] == attempt.number and row["manifest"] == attempt.manifest_sha256
                and row["t0"] == d.t0 and row["horizon_us"] == d.t0+d.duration, "coverage binding")
    if any(x["kind"] == "unknown" for x in records):
        return Span(tuple(records), None, False)
    # A single disconnect does not shorten another producer's full schedule.
    producers = [x for x in records if schedule(x["role"], attempt.slot)]
    interrupted = [x for x in producers if x["kind"] == "terminal"]
    if interrupted and len(interrupted) != len(producers):
        return Span(tuple(records), None, False)
    elapsed = min(x["covered_until_us"] for x in producers)-d.t0
    return Span(tuple(records), integer(elapsed, 0, d.duration), bool(interrupted))
