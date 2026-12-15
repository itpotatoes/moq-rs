"""Bind W5 scoped recommendations and W8 entry facts to the W1 cursor.

W5 recommends (`permitted` is always false there). W8 adds only what its own
evidence proves: an ordinary setup failure on tries 1-2 maps to `retry`, a
comparison progression with an entry maps to `advance`, everything else stops.
The cursor still requires a fresh, separately reviewed Permission per step.
"""
from i1.common import integer, require
from i2 import cursor, schema as c
from i2.validity import EntryFacts

ORDER = ("FAULT", "UNKNOWN", "SETUP_EXHAUSTED", "SETUP_RETRY", "OUTCOME", "CLEAN")


def overall(attempt, recommendations, facts):
    """One WHOLE_SLOT Disposition. Never upgrades a W5 stop or a scoped hold."""
    require(type(attempt) is c.Attempt and type(facts) is EntryFacts, "typed inputs")
    require(recommendations and all(type(d) is c.Disposition for d in recommendations.values()),
            "W5 recommendations")
    values = list(recommendations.values())
    worst = {d.worst_attempt for d in values}
    actions = {d.next_action for d in values}
    require(len(worst) == 1 and len(actions) == 1, "inconsistent W5 progression")
    worst, action = worst.pop(), actions.pop()
    require(all(d.entry == facts.entry and not d.permitted for d in values), "entry or permission drift")
    treatment = ("fault" if any(d.treatment == "fault" for d in values) else
                 "unknown" if any(d.treatment == "unknown" for d in values) else "verified")
    l1 = "NA" if facts.entry == "no" else min((d.l1 for d in values),
                                              key=("invalid", "unknown", "absent", "valid", "NA").index)
    checks = tuple(sorted({r for d in values for r in d.checks}, key=lambda r: (r.role, r.seq)))
    gaps = tuple(sorted({g for d in values for g in d.diagnostic_gaps}))
    required = tuple(sorted({x for d in values for x in d.required_exercises}))
    completed = tuple(sorted({x for d in values for x in d.completed_exercises}))
    comparison = attempt.slot.fixture == c.Fixture.COMPARISON
    if action == "review_setup_retry":
        ok = (worst == "SETUP_RETRY" and facts.retry_evidence and integer(attempt.number, 1) < 3
              and attempt.slot.fixture in (c.Fixture.COMPARISON, c.Fixture.CONCURRENT, c.Fixture.PRESSURE))
        nxt, permitted = ("retry", True) if ok else ("stop", False)
    elif action == "next_comparison" and comparison:
        ok = (facts.entry == "yes" and worst in ("CLEAN", "OUTCOME", "UNKNOWN") and not facts.veto
              and not facts.possible_release and facts.reaped)
        nxt, permitted = ("advance", True) if ok else ("stop", False)
    elif action in ("review_next_gate", "carry_pressure_pending") and not comparison:
        # Readiness rows: advance only to the separately authorized next row.
        carry = action == "carry_pressure_pending"
        permitted = (facts.entry == "yes" and facts.reaped and not facts.veto and not facts.possible_release
                     and worst in ("CLEAN", "OUTCOME") and (not carry or attempt.slot.fixture == c.Fixture.PRESSURE))
        nxt = ("carry_pressure_pending" if carry else "review") if permitted else "stop"
    else:
        nxt, permitted = ("hold" if action == "hold" else "stop"), False
    return c.Disposition(cursor.WHOLE_SLOT, checks, facts.entry, treatment, l1, gaps, required,
                         completed, worst, worst, nxt, permitted)


REVIEW = "w8.review"       # derivative role of W5's check journal for one attempt


def comparison(attempt, replay, facts, endpoints, *, role=REVIEW, **options):
    """Comparison callback for an entered (or possibly entered) attempt: W5
    recommends from its own replay with W8's independently proved EntryFacts;
    W8 then binds the single WHOLE_SLOT disposition. A not-entered attempt
    never reaches W5 replay here (setup-only reduction)."""
    require(type(facts) is EntryFacts and facts.entry in ("yes", "unknown"), "entered attempt")
    require(replay.trace.attempt == attempt, "replayed attempt")
    recommendations = replay.recommend(facts, endpoints, role=role, **options)
    return recommendations, overall(attempt, recommendations, facts)


def media_us(entry, ends, t0, duration, roles):
    """Elapsed scheduled media proven by the media participants' end records,
    from t0 (LD F12, W8-FIXRS item 1). 0 for a proved withholding. None, never
    a number, for an uncertain entry, a missing media end, or a producing media
    role without an integer through time. The proxy's end counts forwarded
    media and carries no through time; it never enters this minimum."""
    if entry == "no":
        return 0
    if entry != "yes":
        return None
    media = [r for r in roles if r != "proxy"]
    if any(r not in ends for r in media):
        return None
    producing = [ends[r] for r in media if ends[r].get("generated")]
    if not producing:
        return 0
    if any(type(e.get("through_us")) is not int or e["through_us"] < 0 for e in producing):
        return None
    through = min(e["through_us"] for e in producing)
    return duration if through >= t0+duration else max(0, through-t0)


def result(permission, attempt, disposition, audit, guard_end, evidence_sha256, *, t0, duration,
           finished_us, deviations=(), protocol_terminal=None):
    """The cursor callback result. Safety and reap come from the guard, not the
    launcher: no stop, a working sampler and a clean end (LD F6), so a failed
    final port check or reconciliation is never reported safe."""
    f = audit.facts
    safe = (type(guard_end) is dict and guard_end.get("stop") is None and guard_end.get("sampler") is True
            and guard_end.get("clean") is True)
    return cursor.AttemptResult(permission.stable_id, attempt, disposition, evidence_sha256, safe,
                                f.reaped, f.veto, f.withheld, f.zero_production, f.ordinary_cause,
                                integer(finished_us),
                                media_us(f.entry, audit.ends, t0, duration, [r for r in audit.spawned if r != "proxy"]),
                                tuple(deviations), protocol_terminal)
