"""Prospective §7.1 checks. Nothing in this package grants entry or release."""
from collections import defaultdict
from dataclasses import dataclass
from i1.common import require
from i2 import schema as c

C = c.CheckClass
# (dependency family, registered consequence). Each family has its own predicate
# and fragment ID. Scoped evidence is emitted even when another check failed.
GROUPS = {
    C.SAFETY: "leak safety",
    C.ENGINEERING: "exercise pressure integration",
    C.TREATMENT: ("journal identity order setup controls range admission permission duplicate "
                  "charge decision history join propagation ingress settlement link shared"),
    C.ENDPOINT: "receipt coverage diagnostic",
}
FAMILIES = {"w5_"+name: cls for cls, names in GROUPS.items() for name in names.split()}


def scope(viewer=None, direction=None, start=None, through=None, horizon=None,
          dependents=("slot",), shared=True, boundary=None):
    return c.Scope(direction, viewer, start, through, horizon, dependents, shared, boundary)


class Audit:
    def __init__(self):
        self.checks = []

    def check(self, name, ok, witness, *refs, affected=None, pending=False):
        hook = "w5_" + name
        cls = FAMILIES[hook]
        if ok:
            return True
        status = "pending" if pending else "unknown" if ok is None else "fault"
        action = {C.ENDPOINT: "withhold", C.ENGINEERING: "review"}.get(cls, "stop")
        self.checks.append(c.Check(hook, cls, witness, name, affected or scope(), status,
                                   tuple(r for r in refs if r is not None), action))
        return False


# Only these external proof obligations may close a causal path. The contract
# has no native cross-slot isolation record. Require the reviewed W4/W8 proofs.
FINAL = frozenset(("service", "controls", "polls", "terminal", "receipts", "absence",
                   "validation", "settlement", "cleanup", "isolation"))


@dataclass(frozen=True)
class Boundary:
    at_us: int
    proofs: dict[str, c.Ref]

    def closed(self, before_us, certified):
        return (before_us is not None and self.at_us < before_us and self.proofs.keys() == FINAL
                and all(certified.get((name, ref), self.at_us+1) <= self.at_us
                        for name, ref in self.proofs.items()))


@dataclass(frozen=True)
class EntryFacts:
    entry: str = "unknown"
    withheld: bool = False
    zero_production: bool = False
    ordinary_cause: bool = False
    reaped: bool = False
    possible_release: bool = False
    veto: bool = False
    repeated: bool = False

    @property
    def retry_evidence(self):
        return (self.entry == "no" and self.withheld and self.zero_production and
                self.ordinary_cause and self.reaped and not self.possible_release
                and not self.veto and not self.repeated)


def closure(roots, edges):
    seen, todo = set(), list(roots)
    while todo:
        key = todo.pop()
        if key not in seen:
            seen.add(key)
            todo.extend(edges.get(key, ()))
    return seen


PRIORITY = ("FAULT", "UNKNOWN", "SETUP_EXHAUSTED", "SETUP_RETRY", "OUTCOME", "CLEAN")


def reduce_attempt(attempt, facts, checks, endpoints, *, outcomes=(), required=(), completed=(),
                   edges=None, registry=None, boundaries=None, certified=None):
    """Map Ref→Check to Scope→Disposition, including unaffected scopes.

    W8 supplies independently proved EntryFacts and the sealed pre-entry dependency
    graph. Shared faults default to every scope. Names in edges can span slots.
    Outcomes is a set of affected dependent IDs with verified ordinary service events.
    """
    registry = FAMILIES if registry is None else registry
    require(facts.entry in ("yes", "no", "unknown"), "entry state")
    require(endpoints and all(registry.get(x.hook_id) == x.check_class for x in checks.values()),
            "unregistered check")
    require(set(completed) <= set(required), "unregistered exercise")
    missing = set(required) - set(completed)
    comparison = attempt.slot.fixture == c.Fixture.COMPARISON
    pressure = attempt.slot.fixture == c.Fixture.PRESSURE
    repeated = facts.repeated
    common, specific = [], defaultdict(list)
    stop = facts.veto or repeated or facts.entry == "unknown" or (facts.entry == "no" and facts.possible_release)
    pending = bool(missing)
    if pressure and missing - {"M6", "exercise", "telemetry", "pressure", "diagnostic"}:
        stop = True
    for ref, check in checks.items():
        if check.status in ("verified", "NA"):
            continue
        source = check.scope
        end = (boundaries or {}).get(source.final_boundary)
        audit_only = (check.check_class == C.TREATMENT and check.input_or_action in
                      ("link", "timer", "redundant_audit") and source.final_boundary is not None
                      and end is not None and end.closed(source.start_us, certified or {}))
        if not audit_only and check.check_class in (C.TREATMENT, C.SAFETY):
            stop = True
        if check.check_class == C.ENGINEERING:
            pending = True
            stop |= check.status != "pending" or not (pressure and check.input_or_action in
                                                       ("pressure", "diagnostic"))
        deps = closure(source.dependents, edges or {})
        item = (ref, check, audit_only, deps)
        if source.shared or "slot" in deps:
            common.append(item)
        else:
            for name in deps:
                specific[name].append(item)
    rows = {}
    for target, receipt in endpoints.items():
        fault = unknown = treatment_fault = treatment_gap = False
        gaps, refs = set(), []
        local = {}
        for key in target.dependents:
            for item in specific.get(key, ()):
                local[item[0]] = item
            if key.startswith("l1."):
                for item in specific.get("l1", ()):
                    local[item[0]] = item
        def ordered(item):
            return item[0].role, item[0].seq
        for ref, check, audit_only, deps in sorted((*common, *local.values()), key=ordered):
            s = check.scope
            if not s.shared and "slot" not in deps:
                # Downstream aggregates may span horizons or viewers.
                if ("l1" in deps or not edges) and any(a is not None and b is not None and a != b for a, b in
                                     ((s.viewer, target.viewer), (s.direction, target.direction),
                                      (s.horizon, target.horizon))):
                    continue
                if target.through_us is not None and s.start_us is not None and target.through_us < s.start_us:
                    continue
            refs.append(ref)
            cls = check.check_class
            if audit_only or cls == C.ENDPOINT and check.input_or_action == "diagnostic":
                gaps.add(check.witness)
            elif cls == C.ENGINEERING:
                gaps.add(check.witness)
                fault |= check.status == "fault"
                unknown |= check.status == "unknown"
            elif cls == C.ENDPOINT:
                gaps.add(check.witness)
                unknown = True
            else:
                bad = check.status == "fault"
                fault |= bad
                unknown |= not bad
                if cls == C.TREATMENT:
                    treatment_fault |= bad
                    treatment_gap |= not bad
        treatment = "fault" if treatment_fault else "unknown" if treatment_gap else "verified"
        entry = facts.entry
        outcome = "slot" in outcomes or bool(set(target.dependents).intersection(outcomes))
        if fault or repeated:
            verdict = "FAULT"
        elif unknown or entry == "unknown" or receipt == "unknown":
            verdict = "UNKNOWN"
        elif entry == "no":
            if facts.retry_evidence and not stop:
                retry = (attempt.number < 3 and attempt.slot.fixture in
                         (c.Fixture.COMPARISON, c.Fixture.CONCURRENT, c.Fixture.PRESSURE))
                verdict = "SETUP_RETRY" if retry else "SETUP_EXHAUSTED"
            else:
                verdict = "UNKNOWN"
        elif outcome or receipt == "absent":
            verdict = "OUTCOME"
        else:
            verdict = "CLEAN"
        rows[target] = (tuple(refs), treatment, receipt, tuple(sorted(gaps)), verdict)
    worst = min((r[-1] for r in rows.values()), key=PRIORITY.index)
    if stop or worst == "SETUP_EXHAUSTED" or facts.entry != "yes" and worst != "SETUP_RETRY":
        action = "stop"
    elif worst == "SETUP_RETRY":
        action = "review_setup_retry"
    elif worst == "UNKNOWN" and not comparison:
        action = "hold"
    elif pending:
        action = "carry_pressure_pending" if pressure else "hold"
    else:
        action = "next_comparison" if comparison else "review_next_gate"
    return {s: c.Disposition(s, refs, facts.entry, treatment, l1, gaps, tuple(sorted(required)),
                             tuple(sorted(completed)), verdict, worst, action, False)
            for s, (refs, treatment, l1, gaps, verdict) in rows.items()}


def first_entries(attempts):
    picked, deviations = {}, []
    for attempt, facts in sorted(attempts, key=lambda row: row[0].number):
        slot = attempt.slot
        if slot in picked:
            deviations.append(attempt)
        elif (facts.entry != "no" or not facts.retry_evidence or attempt.number >= 3
              or slot.fixture in (c.Fixture.LIFE_A, c.Fixture.LIFE_B)):
            picked[slot] = attempt if facts.entry == "yes" else None
    return picked, tuple(deviations)
