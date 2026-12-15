"""W5 on actual generations, W8 attestations and W6. Never claim Quinn evidence."""
from collections import Counter
from dataclasses import replace
from unittest.mock import patch

from i1.common import decode, digest, encode, require
from i1.launch import immutable
from i2 import cursor, integration, plan, schema as c
from i2.capture.integrate import seal
from i2.entry import progression, records, review
from i2.replay import Frame, Inputs, replay
from i2.validity import scope
from .driver import PRESSURE


def normalize(r, role, native):
    """Capture.integrate's W2 one-to-many Generation mapping, no synthetic receipts."""
    header = c.Header.for_attempt(r.attempt, role)
    rows = []
    for _, at, kind, fields in native.rows:
        if kind not in ("Generation", "Barrier"):
            continue
        x = {k: v for k, v in fields.items() if k != "dispatch_seq"}
        values = [x]
        if kind == "Generation":
            key = x["schedule"]["key"]
            if key["viewer"] is None and (key["media"] == "picture" or r.attempt.slot == PRESSURE):
                viewers = [0] if r.attempt.slot == PRESSURE else [2, 1, 0]
                values = [dict(x, schedule=dict(x["schedule"], key=dict(key, viewer=v))) for v in viewers]
        for value in values:
            item = getattr(c, kind).loads(encode(dict(kind=kind, **value)))
            rows.append(c.Event(header, len(rows)+1, at, "W2", item))
    return seal(header, rows, r.d.join)


def inputs(r, native, entry, span, link):
    phase, truth = plan.workload(r.attempt.slot)
    catalogue = decode((r.path/"archive"/"opportunities.json").read_bytes())["catalogue"]
    frames = [Frame({}, {}) for _ in range(plan.setup(r.attempt.slot).pictures)]
    for x in catalogue:
        if x["kind"] == "visual":
            f = frames[x["index"]]
            f.sizes[x["tier"]] = x["app_B"]
            f.points[x["tile"]] = x["points"]
    journals = {role: normalize(r, role, src) for role, src in native.items()}
    cert = review.observations(entry, bool(link))
    if link:
        journals["link.media"] = link.journal
    for role, journal in journals.items():
        for e in journal.rows:
            if isinstance(e.record, c.Barrier):
                cert["barrier"].add(c.Ref(role, e.seq))
    journals[records.ROLE] = entry
    journals["schedule"] = integration.schedule(r.attempt, r.ctx.timeline, plan.original.read_table(), phase)
    cuts = {row["role"]: row["covered_until_us"] for row in span.records if row["kind"] == "terminal"}
    inp = Inputs(r.attempt, r.ctx.timeline, tuple(journals), tuple(frames),
                 {v: tuple(m) for v, m in enumerate(truth["masks"])}, certified=cert,
                 terminal_us=cuts if span.terminal else {})
    review.projection(inp, catalogue, truth)
    return inp, journals


def check(r, native, entry, span, link):
    inp, journals = inputs(r, native, entry, span, link)
    value = replay(inp, journals)
    require(set(value.trace.seals) == set(journals), "missing W5 seal")
    counts = Counter((x.hook_id, x.witness) for x in value.checks)
    issues = {h+"/"+w: n for (h, w), n in counts.items()}
    # This deliberate incomplete-input replay also proves that control success
    # cannot qualify a media path. Preserve every missing transport obligation.
    disposition = progression.overall(r.attempt, value.recommend(
        r.audit.facts, {scope(): "unknown"}, role=review.ROLE), r.audit.facts)
    require(not disposition.permitted, "missing media accepted")
    summary = dict(issues=issues, exercises=value.exercises, media=disposition.verdict,
                   planned=len(value.planned), proofs=len(value.proofs),
                   sources={k: j.seal_sha256 for k, j in journals.items()})
    immutable(r.root.parent/"replay.json", summary)
    require(counts["w5_shared", "generation"] == int(span.elapsed_us is None), "W5 prefix")
    require(not any(k in ("w5_identity", "w5_journal") or
                    w in {*records.OBSERVATIONS, "safety", "applied_profile"}
                    for k, w in counts if (k, w) != ("w5_shared", "generation")), str(issues))
    if r.cursor:
        control(r, entry, span, summary["sources"], inp.certified)
    return value


def control(r, entry, span, sources, cert):
    """Isolated synthetic schedule endpoint. No measured L1 value or live progression."""
    checks, terminal = [], None
    if span.terminal:
        refs = sorted(cert["terminal"] | cert["transport"], key=lambda x: x.seq)
        checks.append(review.check("terminal", "verified", refs))
        terminal = c.Ref(review.ROLE, len(checks))
    if span.elapsed_us is None:
        checks.append(review.check("gap", "unknown", tuple(cert["generation"])))
    # Replace only the physical witness adapter. W8's terminal reference, W5
    # reducer, review writer, progression and cursor validators are production.
    adapter = review.Verified(tuple(checks), (), {}, ("slot",) if terminal else (),
                              span, terminal, sources, {})
    with patch.object(review, "verify", return_value=adapter):
        _, decision, covered, proof, sha = review.assess(
            r.path, r.root, r.attempt, r.audit.facts, entry.seal_sha256, r.auth, None,
            {scope(dependents=("generation",)): "NA"})
    doc = review.retained(r.path, sha, r.attempt, digest(decision.dumps()))
    state = r.cursor.status()
    outcome = progression.result(state.pending, r.attempt, decision, r.audit, r.end, sha, t0=r.d.t0,
                                 duration=r.d.duration, finished_us=r.end["end"], protocol_terminal=proof,
                                 span=covered)
    state.settle(cursor.AttemptResult.loads(outcome.dumps()))
    if span.elapsed_us is None:
        require(state.stopped and not state.index and not decision.permitted, "unknown span")
    else:
        require(state.index == 1 and not state.stopped and outcome.actual_media_us == span.elapsed_us
                and decision.verdict == ("OUTCOME" if span.terminal else "CLEAN"), "control progression")
        if proof:
            journal = records.read(r.attempt, r.path, doc["seal"], role=review.ROLE)
            row = journal.rows[proof.seq-1].record
            require(proof in decision.checks and row.hook_id == "w8_terminal" and row.status == "verified"
                    and set(row.evidence) == cert["terminal"] | cert["transport"], "terminal reference")
            bad = r.cursor.status()
            bad.settle(replace(outcome, protocol_terminal=None))
            require(bad.stopped == "inconsistent_release", "untyped terminal")
            if outcome.zero_production:
                bad = r.cursor.status()
                bad.settle(replace(outcome, actual_media_us=1))
                require(bad.stopped == "inconsistent_release", "RECORD 5")
    immutable(r.root.parent/"control.json", dict(scope="schedule only", result=outcome.as_dict(),
                                                stopped=state.stopped, index=state.index))
