"""Prospective §7.1 checks. Nothing in this package grants entry or release."""
from collections import defaultdict
from dataclasses import dataclass
from i1.common import require
from i2 import schema as c

C = c.CheckClass
# (dependency family, registered consequence). Each family has its own predicate
# and fragment ID. Scoped evidence is emitted even when another check failed.
GROUPS = {
    C.SAFETY: "leak safety veto",
    C.ENGINEERING: "exercise pressure integration",
    C.TREATMENT: ("journal identity order setup controls range admission permission duplicate "
                  "charge decision history join propagation ingress settlement link shared"),
    C.ENDPOINT: "receipt coverage diagnostic",
}
FAMILIES = {"w5_"+name: cls for cls, names in GROUPS.items() for name in names.split()}


def scope(viewer=None, direction=None, start=None, through=None, horizon=None,
          dependents=("slot",), shared=True, boundary=None):
    return c.Scope(direction, viewer, start, through, horizon, dependents, shared, boundary)


JOURNAL = "bad_seal duplicate_seq loss_or_trailer lost_journal schema"
TIMERS = {"wake", "eligibility", "propagation", "housekeeping"}
PATH_EXERCISES = {f"v{v}_{name}" for v in range(3)
                  for name in ("reverse", "tick", "delay", "visual", "startup", "chain", "reports")}
PATH_EXERCISES.update("switch_add switch_remove active_timer bidirectional shared_upload suppression "
                      "normal_close partial_barrier cancel_v1 siblings".split())
# Prospective concrete witness vocabulary. W5 actions default to the whole
# slot. Only receiver checks may follow a narrower opportunity projection.
WITNESSES = {
    "journal": JOURNAL,
    "identity": "content_or_binding diagnostic_role foreign_role manifest_or_derivative orphan_work "
                "raw_route request_route",
    "order": "equal_g_fence linearization second_anchor snapshot_order track_sequence",
    "setup": "binding_inventory endpoint_readback live_setup missing_endpoint peer_ok",
    "controls": "control_chain control_order duplicate_control duplicate_pending filter_parameters "
                "ordered_diff orphan_control",
    "range": "decoded_add decoded_removal first_withdrawal frozen_install group_offer install_route "
             "prebind_install publication_maximum",
    "admission": "authorized_admission delayed_admission first_ready",
    "permission": "fifo_open fifo_binding fifo_stream job_inventory poll_permission suppression_leak unexplained_receipt",
    "duplicate": "duplicate_media duplicate_report full_copy reentry_work",
    "charge": "physical_charges reacquired unbalanced_release",
    "decision": "decision_evidence desired_T one_version orphan_trigger pressure_selector "
                "public_catalogue trigger_and_selection",
    "history": "commit_input commit_validation failure_cause fifo_evidence fifo_order first_commit "
               "missing_sample relay_evidence report_disposition report_submission sample_generation "
               "sample_identity wire_gap missing_eligibility",
    "join": "activation catalogue_commit execution missing_catalogue missing_join",
    "propagation": "control_delay fresh_self",
    "ingress": "anchor_read anchor_registration missing_gate_input missing_ingress validated_gate",
    "settlement": "native_settlement delta_route disposal final_directions inclusive_D meter_sequence missing_accept missing_job "
                  "pressure_offers range_delta unknown_cut",
    "link": "applied_edge applied_profile direct_path early_send edge_schedule missing_service "
            "media_grade media_pending media_fault missing_timer orphan_packet packet_balance profile proxy_packet timer_clock",
    "shared": "pins clock priority socket capture generation terminal isolation control transport "
              "schedule schedule_missing",
    "safety": "safety tasks resource watchdog",
    "leak": "live_charge ownership task",
    "veto": "veto",
    "integration": "start_review unregistered_external recorder_loss",
    "receipt": "orphan_validation stream_span unjoined_read unsealed_read validator_inventory",
    "coverage": "false_seal unknown_endpoint validator missing_read unsealed",
    "diagnostic": JOURNAL+" missing_shadow",
    "pressure": "M6 raw_samples sample_binding writer_lifetime",
    "exercise": "settlement telemetry",
}
WITNESSES = {k: set(v.split()) for k, v in WITNESSES.items()}
WITNESSES["link"].update(TIMERS)
WITNESSES["exercise"].update(PATH_EXERCISES)


@dataclass(frozen=True)
class Predicate:
    """W6/W7 declarations pinned with the role manifest before replay."""
    role: str
    check_class: c.CheckClass
    witness: str
    input_or_action: str
    affected: c.Scope
    next_action: str

    def matches(self, check, role):
        return (role == self.role and check.check_class == self.check_class
                and (check.witness, check.input_or_action, check.scope, check.next_action) ==
                (self.witness, self.input_or_action, self.affected, self.next_action)
                and bool(check.evidence) and check.scope.final_boundary is None)


def consequence(cls):
    return {C.ENDPOINT: "withhold", C.ENGINEERING: "review"}.get(cls, "stop")


def registered(check):
    name = check.input_or_action
    s = check.scope
    if (check.hook_id != "w5_"+name or check.witness not in WITNESSES.get(name, ())
            or check.next_action != consequence(check.check_class)):
        return False
    if check.check_class in (C.SAFETY, C.ENGINEERING) and s.final_boundary is not None:
        return (s.start_us is not None and s.final_boundary in check.evidence and
                s == scope(start=s.start_us, boundary=s.final_boundary))
    if name == "journal" and check.witness == "loss_or_trailer" and s.final_boundary:
        return (s.start_us is not None and check.status == "unknown" and check.evidence == (s.final_boundary,)
                and s == scope(start=s.start_us, boundary=s.final_boundary))
    if name == "link" and check.witness in TIMERS:
        return (s.start_us is not None and s.final_boundary is not None
                and check.evidence == (s.final_boundary,)
                and s == scope(start=s.start_us, through=s.through_us, boundary=s.final_boundary))
    if name in ("receipt", "coverage"):
        return not s.shared and s.final_boundary is None
    return s == scope()


class Audit:
    def __init__(self):
        self.checks = []

    def check(self, name, ok, witness, *refs, affected=None, pending=False):
        hook = "w5_" + name
        cls = FAMILIES[hook]
        if ok:
            return True
        status = "pending" if pending else "unknown" if ok is None else "fault"
        action = consequence(cls)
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
                and len(set(self.proofs.values())) == len(FINAL)
                and all(0 <= certified.get((name, ref), self.at_us+1) <= self.at_us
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
                   edges=None, registry=None, boundaries=None, certified=None, suppressed=frozenset()):
    """Map Ref→Check to Scope→Disposition, including unaffected scopes.

    W8 supplies independently proved EntryFacts and the sealed pre-entry dependency
    graph. Shared faults default to every scope. Names in edges can span slots.
    Outcomes is a set of affected dependent IDs with verified ordinary service events.
    """
    registry = FAMILIES if registry is None else registry
    require(facts.entry in ("yes", "no", "unknown"), "entry state")
    require(endpoints and all(getattr(registry.get(x.hook_id), "check_class", registry.get(x.hook_id))
                              == x.check_class for x in checks.values()),
            "unregistered check")
    require(set(completed) <= set(required), "unregistered exercise")
    missing = set(required) - set(completed)
    comparison = attempt.slot.fixture == c.Fixture.COMPARISON
    pressure = attempt.slot.fixture == c.Fixture.PRESSURE
    if comparison:
        missing -= PATH_EXERCISES
    repeated = facts.repeated
    common, specific = [], defaultdict(list)
    stop = facts.veto or repeated or facts.entry == "unknown" or (facts.entry == "no" and facts.possible_release)
    pending = bool(missing)
    if pressure and missing - {"M6", "exercise", "telemetry", "pressure", "diagnostic"}:
        stop = True
    unmatched = {}
    for ref, check in checks.items():
        rule = registry[check.hook_id]
        valid = (rule.matches(check, rule.role) if isinstance(rule, Predicate)
                 else check.hook_id in FAMILIES and registered(check))
        if not valid:
            check = c.Check("w5_identity", C.TREATMENT, "manifest_or_derivative", "identity",
                            scope(), "fault", check.evidence, "stop")
        if (comparison and check.hook_id == "w5_exercise" and check.status == "pending"
                and check.witness in PATH_EXERCISES):
            continue
        if check.status in ("verified", "NA"):
            continue
        source = check.scope
        end = (boundaries or {}).get(source.final_boundary)
        audit_only = (check.hook_id == "w5_link" and check.witness in TIMERS
                      and end is not None and end.closed(source.start_us, certified or {}))
        if check.hook_id == "w5_link" and check.witness in TIMERS and source.through_us is not None:
            # A previously bad percentile recovered in the full series.
            # Only a certified earlier cut can select this interval.
            audit_only = (end is not None and end.closed(end.at_us+1, certified or {})
                          and not source.start_us <= end.at_us <= source.through_us)
        if not audit_only and check.check_class in (C.TREATMENT, C.SAFETY):
            stop = True
        if check.check_class == C.ENGINEERING:
            pending = True
            exercise_gap = (not comparison and check.hook_id == "w5_exercise" and check.witness in missing
                            and check.status == "pending")
            stop |= check.status != "pending" or not (exercise_gap or pressure and
                                                       check.input_or_action in ("pressure", "diagnostic"))
        deps = closure(source.dependents, edges or {})
        item = (ref, check, audit_only, deps)
        unmatched[ref] = check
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
            # W7 metric_scope names the exact statistic. The graph also
            # retains the panel on which that statistic depends.
            if key.startswith("l1.w7."):
                parts = key.split(".")
                if len(parts) >= 7:
                    panel = "panel."+".".join(parts[2:6])
                    for item in specific.get(panel, ()):
                        local[item[0]] = item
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
            if ((check.check_class in (C.SAFETY, C.ENGINEERING) or check.hook_id == "w5_journal")
                    and s.final_boundary is not None
                    and target.through_us is not None and s.start_us is not None
                    and target.through_us < s.start_us):
                boundary = (boundaries or {}).get(s.final_boundary)
                if (boundary and target.through_us <= boundary.at_us and
                        boundary.closed(s.start_us, certified or {})):
                    # Still included in the worst attempt flag and stop decision.
                    continue
            refs.append(ref)
            unmatched.pop(ref, None)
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
        elif unknown or entry == "unknown" or receipt in ("unknown", "invalid"):
            verdict = "UNKNOWN"
        elif entry == "no":
            if facts.retry_evidence and not stop:
                retry = (attempt.number < 3 and attempt.slot.fixture in
                         (c.Fixture.COMPARISON, c.Fixture.CONCURRENT, c.Fixture.PRESSURE))
                verdict = "SETUP_RETRY" if retry else "SETUP_EXHAUSTED"
            else:
                verdict = "UNKNOWN"
        elif outcome or receipt == "absent" and target not in suppressed:
            verdict = "OUTCOME"
        else:
            verdict = "CLEAN"
        rows[target] = (tuple(refs), treatment, receipt, tuple(sorted(gaps)), verdict)
    flags = [r[-1] for r in rows.values()]
    for check in unmatched.values():
        flags.append("FAULT" if check.status == "fault" else "UNKNOWN")
    worst = min(flags, key=PRIORITY.index)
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
    picked, deviations, seen = {}, [], defaultdict(list)
    for attempt, facts in sorted(attempts, key=lambda row: row[0].number):
        slot = attempt.slot
        previous = seen[slot]
        if attempt.number != len(previous)+1 or attempt.run in previous:
            first = picked.get(slot)
            if first is None or (not facts.repeated and attempt.number <= first.number):
                picked[slot] = None
            deviations.append(attempt)
            continue
        previous.append(attempt.run)
        if slot in picked:
            deviations.append(attempt)
        elif (facts.entry != "no" or not facts.retry_evidence or attempt.number >= 3
              or slot.fixture in (c.Fixture.LIFE_A, c.Fixture.LIFE_B)):
            picked[slot] = attempt if facts.entry == "yes" else None
    return picked, tuple(deviations)
