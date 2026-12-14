"""Fixed descriptive inventory. No entry, ordering, retry or branch selection here."""
from dataclasses import dataclass
from collections import Counter, defaultdict
from fractions import Fraction

from i1.common import TIMELY, digest, encode, g, require, u
from i1.score import NAN, UNKNOWN
from i2.schema import Arm, Attempt, Disposition, Fixture, Profile, Slot, Speed, Timeline
from i2.validity import reduce_attempt, scope
from .cost import differences
from .score import WINDOWS

CELLS = {"A": (Profile.AMPLE, Speed.V1), "B": (Profile.STEP, Speed.V1),
         "C": (Profile.STEP, Speed.V2)}
CADENCE = ((Arm.L1, Arm.L6), (Arm.L1, Arm.L30), (Arm.L6, Arm.L30))
CONTRASTS = {
    (Arm.FRESH, Arm.RELAY): "own-anchor freshness across all viewers",
    (Arm.RELAY, Arm.L1): "placement and timing under the dated rule",
    (Arm.SUB, Arm.L1): "total endpoint strategy including information, switching and cancellation",
    (Arm.L1, Arm.BLIND): "total policy contrast with residual imbalance",
    (Arm.ALLBASE, Arm.FULL): "ordinary reduction with limited detail",
    (Arm.L1, Arm.FULL): "personal filtering versus the complete offer",
    (Arm.L1, Arm.ALLBASE): "personal versus ordinary reduction",
    **dict.fromkeys(CADENCE, "slow scheduled refresh at fixed report cadence and registered phase alignment"),
}
UNITS = {"share": ("pp", 100), "us": ("ms", Fraction(1, 1000)),
         "B": ("MB", Fraction(1, 1_000_000)), "count": ("count", 1)}


@dataclass(frozen=True)
class Signature:
    phase: int
    scheduled: str
    masks: str

    @classmethod
    def from_ledger(cls, ledger):
        # Remove slot identity and absolute clocks, never remove unsent members.
        normalized = sorted((k.viewer if k.viewer is not None else -1, k.media, k.index, k.tier, size)
                            for k, size in ledger.replay.planned.items())
        pin = ledger.replay.projection
        return cls(ledger.phase, digest(encode([normalized, pin.frames])), pin.masks)


@dataclass(frozen=True)
class Run:
    """One measure at one scheduled window. first_run comes from locked entry history."""
    attempt: Attempt
    first_run: Attempt | str | None
    signature: Signature
    measure: 'Measure'
    levels: tuple
    dispositions: tuple['MetricVerdict', ...]
    balance: dict | None = None
    branch: str | None = None
    timeline: Timeline | None = None

    def __post_init__(self):
        if isinstance(self.first_run, Attempt):
            require(self.first_run.slot == self.attempt.slot, "foreign first entry")
            require(self.first_run.run != self.attempt.run or self.first_run == self.attempt,
                    "conflicting first entry")
            object.__setattr__(self, "first_run", self.first_run.run)


@dataclass(frozen=True)
class Measure:
    name: str
    unit: str
    window: str
    horizon: str


@dataclass(frozen=True)
class MetricVerdict:
    """One W5 reduction output, bound at reduction time, never at scoring."""
    attempt: Attempt
    measure: Measure
    disposition: Disposition


def metric_scope(timeline, measure, viewer):
    lo, hi = WINDOWS[measure.window]
    first = timeline.t0_us+g(lo)
    last = u(3*hi-1) if measure.name.startswith("ticks.") else g(hi-1)
    end = {"deadline": timeline.t0_us+last+TIMELY, "O": timeline.observation_us,
           "D": timeline.drain_us, "settlement": None}[measure.horizon]
    direction = "viewer_to_relay" if measure.name.startswith("reverse.") else "relay_to_viewer"
    family = "work" if measure.name.startswith(("down.", "reverse.")) and ".validated." not in measure.name else "l1"
    dependency = f"{family}.w7.{viewer}.{measure.window}.{measure.horizon}.{measure.name}"
    return scope(viewer, direction, first, end, measure.horizon, (measure.name, dependency), False)


def reduce_metrics(attempt, timeline, measure, facts, checks, states, **proofs):
    """W5 must supply the registered dependency graph, including object-level edges."""
    require(len(states) == 3, "three endpoint states")
    targets = {metric_scope(timeline, measure, v): state for v, state in enumerate(states)}
    # W5's default graph does not connect per-object scopes to aggregates.
    # An explicit empty edge list records an independent observation.
    edges = proofs.get("edges") or {}
    for check in checks.values():
        for dep in check.scope.dependents:
            if dep.startswith("l1.") and not dep.startswith("l1.w7."):
                require(dep in edges, "missing object dependencies")
    result = reduce_attempt(attempt, facts, checks, targets, **proofs)
    return tuple(MetricVerdict(attempt, measure, result[target]) for target in targets)


def unavailable(run, v, level, proof):
    if not isinstance(proof, MetricVerdict) or proof.attempt != run.attempt:
        return "unbound attempt"
    if run.timeline is None or proof.measure != run.measure or run.timeline.fixture != run.attempt.slot.fixture:
        return "unbound measure"
    d = proof.disposition
    target = metric_scope(run.timeline, run.measure, v)
    if d.scope != target:
        return "unrelated disposition"
    if run.attempt.run != run.first_run or d.entry != "yes":
        return "unverified first entry"
    if d.treatment != "verified":
        return "treatment "+d.treatment
    if d.l1 in ("invalid", "unknown") or d.l1 == "NA" and target.dependents[1].startswith("l1."):
        return "endpoint "+d.l1
    if d.verdict not in ("CLEAN", "OUTCOME"):
        return "scoped verdict "+d.verdict
    if level == NAN:
        return "undefined (NaN)"
    if exact(level) is None:
        return "unidentified metric"
    if d.l1 == "absent" and exact(level) != 0:
        return "contradictory absence"
    return None


def exact(value):
    if value in (NAN, UNKNOWN, None):
        return None
    if isinstance(value, (tuple, list)):
        n, d = value
        require(type(n) is int and type(d) is int and d > 0, "fraction")
        return Fraction(n, d)
    require(type(value) in (int, Fraction), "unrounded metric")
    return Fraction(value)


def levels(run, unit):
    require(run.measure.unit == unit, "mixed units")
    require(len(run.levels) == len(run.dispositions) == 3, "three viewer results")
    values, reasons = [], []
    for v, (level, d) in enumerate(zip(run.levels, run.dispositions)):
        reason = unavailable(run, v, level, d)
        values.append(None if reason else exact(level)*UNITS[unit][1])
        reasons.append(reason)
    groups = {"v0": (0,), "v1": (1,), "v2": (2,), "slow": (0,), "fast": (1, 2),
              "all": (0, 1, 2), "minimum" if unit == "share" else "maximum": (0, 1, 2)}
    if unit == "B":
        groups["aggregate"] = (0, 1, 2)
    answer = {}
    for name, viewers in groups.items():
        gaps = {str(v): reasons[v] for v in viewers if reasons[v]}
        ids = []
        value = None
        if not gaps:
            selected = [values[v] for v in viewers]
            if name in ("minimum", "maximum"):
                value = (min if name == "minimum" else max)(selected)
                ids = [v for v in viewers if values[v] == value]
            elif name == "aggregate":
                value = sum(selected)
            else:
                value = sum(selected)/len(selected)
        answer[name] = dict(value=value, identities=ids, unavailable=gaps)
    return answer


def summarize(rows):
    usable = [r["difference"] for r in rows if r["status"] == "complete"]
    n = len(usable)
    return dict(planned=len(rows), status=dict(Counter(r["status"] for r in rows)),
                n=n, ties=usable.count(0), signed=[r["difference"] for r in rows],
                mean_min_max=[sum(usable)/6, min(usable), max(usable)] if n == 6 else None)


def slot(b, cell, arm):
    return Slot(Fixture.COMPARISON, arm, *CELLS[cell], b)


def balance(left, right):
    result = {}
    for window in ("post_warm", "middle"):
        l = (left.balance or {}).get(window, {})
        r = (right.balance or {}).get(window, {})
        result[window] = {key: differences(l[key], r[key]) if key in l and key in r else UNKNOWN
                          for key in sorted(set(l) | set(r))} or UNKNOWN
    return result


def pair(b, cell, arms, selected, group, missing, originals):
    slots = [slot(b, cell, a) for a in arms]
    ids = [s.stable_id for s in slots]
    entries = [selected.get(s) for s in slots]
    runs = [row[0] if row else None for row in entries]
    sides = [row[1][group] if row else None for row in entries]
    reasons = []
    unstarted = False
    for ident, run, side in zip(ids, runs, sides):
        if run is None:
            status, reason = missing.get(ident, ("unstarted", "no entry"))
            require(status in ("unstarted", "unavailable") and reason, "missing reason")
            reasons.append((ident, reason))
            unstarted |= status == "unstarted"
        elif side["unavailable"]:
            reasons.append((ident, side["unavailable"]))
    left, right = runs
    if left and right and left.signature != right.signature:
        reasons.append(("inputs", "phase, scheduled inventory or masks differ"))
    desc = CONTRASTS[arms]
    if arms[0] == Arm.SUB and left and left.branch == "LargestObject":
        desc = "total endpoint strategy, this reactive live-edge strategy versus persistent relay filtering"
    flags = None
    if arms[1] == Arm.BLIND and left and right:
        flags = balance(left, right)
    return dict(block=b, cell=cell, arms=arms, interpretation=desc, slot_ids=ids,
                runs=[r.attempt.run if r else None for r in runs],
                first_runs=[r.first_run if r else originals.get(s) for s, r in zip(slots, runs)],
                status="unstarted" if unstarted else "unavailable" if reasons else "complete",
                reasons=reasons, levels=sides, imbalance=flags,
                difference=None if reasons else sides[0]["value"]-sides[1]["value"])


def interaction(upper, lower, selected):
    rows = (upper, lower)
    reasons = [r["reasons"] for r in rows if r["reasons"]]
    cell = upper["cell"]+"-"+lower["cell"]
    if not reasons:
        signatures = [selected[slot(r["block"], r["cell"], r["arms"][0])][0].signature for r in rows]
        a, b = signatures
        if a.phase != b.phase or a.scheduled != b.scheduled or cell == "B-A" and a.masks != b.masks:
            reasons.append("incompatible scheduled inputs")
    return dict(cell=cell, block=upper["block"], arms=upper["arms"], constituents=rows,
                interpretation="profile interaction" if cell == "B-A" else "Step generator sensitivity including different walks",
                status="unstarted" if any(r["status"] == "unstarted" for r in rows) else
                "unavailable" if reasons else "complete", reasons=reasons,
                difference=None if reasons else upper["difference"]-lower["difference"])


def inventory(runs, measure: Measure, group, missing=None):
    """One 174-row inventory per measure and class. Only middle also has 72 interactions."""
    require(measure.unit in UNITS and measure.window in WINDOWS and
            measure.horizon in ("deadline", "O", "D", "settlement"), "measure")
    require(group in ("v0", "v1", "v2", "slow", "fast", "all",
                      "minimum" if measure.unit == "share" else "maximum")
            or group == "aggregate" and measure.unit == "B", "measure class")
    selected, seen, deviations, branches = {}, set(), [], set()
    absent = dict(missing or {})
    originals = {}
    for run in runs:
        require(run.measure == measure, "mixed measure or window")
        s = run.attempt.slot
        require(s.fixture == Fixture.COMPARISON and run.attempt.run not in seen, "comparison identity")
        seen.add(run.attempt.run)
        if run.first_run:
            require(originals.setdefault(s, run.first_run) == run.first_run, "conflicting original")
        if run.first_run and run.first_run != run.attempt.run:
            deviations.append(run.attempt)
            absent.setdefault(s.stable_id, ('unavailable', 'first entry lost'))
            continue
        require(s not in selected, "conflicting first entries")
        if s.arm == Arm.SUB:
            require(run.branch in ("AbsoluteStart", "LargestObject"), "unverified SUB branch")
            branches.add(run.branch)
        selected[s] = run, levels(run, measure.unit)
    require(len(branches) <= 1, "mixed SUB starts")
    pairs, interactions = {}, []
    for block in range(1, 7):
        for cell in CELLS:
            for arms in CONTRASTS:
                if cell == "A" and Arm.BLIND in arms:
                    continue
                pairs[block, cell, arms] = pair(block, cell, arms, selected, group, absent, originals)
                if measure.window == "middle" and (
                        cell == "B" and Arm.BLIND not in arms or cell == "C" and arms in CADENCE):
                    lower = "A" if cell == "B" else "B"
                    interactions.append(interaction(pairs[block, cell, arms], pairs[block, lower, arms], selected))
    def summaries(rows):
        panels = defaultdict(list)
        for r in rows:
            panels[r["cell"], r["arms"]].append(r)
        return [dict(cell=c, arms=a, **summarize(panel)) for (c, a), panel in panels.items()]
    return dict(measure=measure, group=group, unit=UNITS[measure.unit][0],
                scope="descriptive L1 arrival, correlated blocks and shared references",
                runs=[dict(attempt=r.attempt, timeline=r.timeline, signature=r.signature, levels=values,
                           dispositions=r.dispositions) for r, values in selected.values()],
                deviations=deviations, deviation_first_runs=[originals[a.slot] for a in deviations],
                pairs=list(pairs.values()), interactions=interactions,
                summaries=summaries(pairs.values()), interaction_summaries=summaries(interactions))
