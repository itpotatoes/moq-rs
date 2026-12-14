"""Fixed descriptive inventory. No entry, ordering, retry or branch selection here."""
from dataclasses import dataclass
from collections import Counter, defaultdict
from fractions import Fraction

from i1.common import digest, encode, require
from i1.score import NAN, UNKNOWN
from i2.schema import Arm, Attempt, Disposition, Fixture, Profile, Slot, Speed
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
        return cls(ledger.phase, digest(encode(normalized)), digest(encode(ledger.inputs.truth)))


@dataclass(frozen=True)
class Run:
    """One measure at one scheduled window. first_run comes from locked entry history."""
    attempt: Attempt
    first_run: str | None
    signature: Signature
    measure: 'Measure'
    levels: tuple
    dispositions: tuple[Disposition, ...]
    balance: dict | None = None
    branch: str | None = None


@dataclass(frozen=True)
class Measure:
    name: str
    unit: str
    window: str
    horizon: str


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
        require(d.scope.viewer in (None, v) and d.scope.horizon in (None, run.measure.horizon),
                "viewer disposition")
        reason = ("unverified first entry" if run.attempt.run != run.first_run or d.entry != "yes" else
                  "treatment "+d.treatment if d.treatment != "verified" else
                  "endpoint "+d.l1 if d.l1 in ("invalid", "unknown") else
                  "unidentified metric" if exact(level) is None else None)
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


def pair(b, cell, arms, selected, group, missing):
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
                first_runs=[r.first_run if r else None for r in runs],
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
    for run in runs:
        require(run.measure == measure, "mixed measure or window")
        s = run.attempt.slot
        require(s.fixture == Fixture.COMPARISON and run.attempt.run not in seen, "comparison identity")
        seen.add(run.attempt.run)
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
                pairs[block, cell, arms] = pair(block, cell, arms, selected, group, absent)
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
                runs=[dict(attempt=r.attempt, signature=r.signature, levels=values,
                           dispositions=r.dispositions) for r, values in selected.values()],
                deviations=deviations, pairs=list(pairs.values()), interactions=interactions,
                summaries=summaries(pairs.values()), interaction_summaries=summaries(interactions))
