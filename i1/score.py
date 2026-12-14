"""I1 §2 reference reduction. Integer intervals are inclusive, absence is a separate outcome."""
from collections import Counter
from dataclasses import dataclass

from i1.common import D, O, TIMELY, g, require, tick_size
from i1.journal import Evidence

UNKNOWN = "unknown"
NAN = "NaN"
LOW, HIGH = -118000, 77000


@dataclass(frozen=True)
class Possibilities:
    ranges: tuple[tuple[int, int], ...] = ()
    missing: bool = True

    def test(self, lower=None, upper=None):
        """Truth over all possible ages. No receipt fails the predicate."""
        yes = no = False
        for lo, hi in self.ranges:
            yes |= (lower is None or hi >= lower) and (upper is None or lo <= upper)
            no |= (lower is not None and lo < lower) or (upper is not None and hi > upper)
        return UNKNOWN if yes and (no or self.missing) else int(yes)

    @property
    def exact(self):
        if not self.ranges:
            return None
        a = min(lo for lo, _ in self.ranges)
        b = max(hi for _, hi in self.ranges)
        return a if a == b and not self.missing else UNKNOWN


def earliest(data: Evidence, horizon):
    observed = data.receipts[0][0] if data.receipts else horizon+1
    bound = min(observed, horizon)
    spans = [(lo, min(hi, bound)) for lo, hi in data.holes if lo <= bound]
    if data.through < bound and not (data.observed_first and observed<=horizon):
        spans.append((data.through+1, bound))
    if observed <= horizon:
        spans.append((observed, observed))
    return Possibilities(tuple(spans), observed > horizon)


def quorum(values):
    if not values or any(not v.ranges for v in values):
        return Possibilities()
    # A maximum must be attainable by some member, and every other member must
    # have at least one point at or below it. Keep disjoint holes disjoint.
    floor = max(min(lo for lo, _ in v.ranges) for v in values)
    spans = tuple((max(lo, floor), hi) for v in values for lo, hi in v.ranges if hi >= floor)
    return Possibilities(spans, any(v.missing for v in values))


def difference(p, a, timely=False):
    spans = []
    misses = p.missing or a.missing
    for lo, hi in p.ranges:
        for x, y in a.ranges:
            if timely:
                misses |= max(hi, y) > TIMELY
                if max(lo, x) > TIMELY:
                    continue
                hi_bound, y_bound = min(hi, TIMELY), min(y, TIMELY)
            else:
                hi_bound, y_bound = hi, y
            spans.append((lo-y_bound, hi_bound-x))
    return Possibilities(tuple(spans), misses)


def inventory(values):
    counts = Counter(v.test() for v in values)
    return dict(planned=len(values), received=counts[1], missing=counts[0], unknown=counts[UNKNOWN])


def picture(journal, pic, cutoff=O):
    i = pic.index
    limit = cutoff-g(i)
    members = {s: journal.members[pic.member(s)] for s in (*pic.visuals, "a")}
    ages = {s: earliest(v, limit) for s, v in members.items()}
    required = [ages[t] for t in pic.required]
    selected = None if pic.selected is None else [ages[t] for t in pic.selected]
    p, a = quorum(required), ages["a"]
    # With S lost, any possible base alone can witness success. Every legal
    # nonempty S needs at least one such base, including at the timely cutoff.
    # Empty S remains possible, so neither success nor an exact F is implied.
    full = (Possibilities(tuple(span for token in pic.visuals if token.startswith("b")
                                for span in ages[token].ranges))
            if selected is None else quorum(selected))
    if pic.orphaned:
        # Keep the injected selection visible, but it cannot complete a quorum.
        full = Possibilities()
    gap = difference(p, a)
    warm, empty = i < 15, not required
    counts = dict(on=p.test(upper=TIMELY), received=p.test(), matched=gap.test(),
                  full_received=full.test(), full_on=full.test(upper=TIMELY),
                  sync=difference(p, a, True).test(LOW, HIGH),
                  gap_below=gap.test(upper=LOW-1), gap_above=gap.test(lower=HIGH+1),
                  nonempty=UNKNOWN if selected is None else int(bool(selected)),
                  selection_covered=UNKNOWN if selected is None else int(set(pic.required) <= set(pic.selected)))
    misses = Counter()
    for token in pic.selected or ():
        if ages[token].test() == 0:
            stage = journal.stage_at(pic.member(token), journal.t0+cutoff)
            misses[stage[2] if stage else UNKNOWN] += 1
    primary = not (warm or empty)
    contributions = {k: value if primary else None for k, value in counts.items()}
    return dict(viewer=pic.viewer, index=i, N=int(primary), warm=int(warm),
                empty=int(empty), P=p.exact, F=full.exact, A=a.exact, gap=gap.exact,
                selected_misses=UNKNOWN if selected is None else dict(misses),
                duplicates=sum(m.duplicates for m in members.values()),
                required_inventory=inventory(required),
                selected_inventory=UNKNOWN if selected is None else inventory(selected),
                anchor_inventory=inventory([a]), raw=counts, **contributions)


def tick(journal, key, cutoff=O):
    data = journal.members[key]
    age = earliest(data, cutoff-key.pts)
    return dict(viewer=key.viewer, index=key.index, pts_us=key.pts, event=key.event,
                app_B=tick_size(key.index), planned=1, timely=age.test(upper=TIMELY),
                received=age.test(), age=age.exact, duplicates=data.duplicates)


def fraction(n, d):
    if d == 0:
        return NAN
    if UNKNOWN in (n, d):
        return UNKNOWN
    return [n, d]


def tail(values):
    if UNKNOWN in values:
        return UNKNOWN
    ordered = sorted(x for x in values if x is not None)
    n = len(ordered)
    if not n:
        return [0]+[NAN]*6
    return [n, ordered[0], *(ordered[(n*p+99)//100-1] for p in (1, 50, 95, 99)), ordered[-1]]


def aggregate(rows, kind):
    require(kind in ("picture", "tick") and len({r["viewer"] for r in rows}) <= 1, "cohort")
    if kind == "picture":
        out = dict(scheduled=len(rows), warm=sum(r["warm"] for r in rows),
                   empty=sum(r["empty"] for r in rows),
                   warm_empty=sum(r["warm"]*r["empty"] for r in rows),
                   post_warm_empty=sum((1-r["warm"])*r["empty"] for r in rows))
        rows = [r for r in rows if r["N"]]
        out["N"] = len(rows)
        metrics = ("received", "on", "matched", "sync", "full_received", "full_on",
                   "selection_covered", "nonempty", "gap_below", "gap_above")
        times = ("P", "F", "A", "gap")
    else:
        out = dict(planned=len(rows))
        metrics = ("timely", "received")
        times = ("age",)
    for key in metrics:
        c = Counter(r[key] for r in rows)
        out[key+"_known_success"] = c[1]
        out[key+"_known_failure"] = c[0]
        out[key+"_unknown"] = c[UNKNOWN]
        out[key] = UNKNOWN if c[UNKNOWN] else c[1]
        denom = out["matched"] if key.startswith("gap_") else len(rows)
        out[key+"_rate"] = fraction(out[key], denom)
    if kind == "picture":
        out["pair_coverage"] = fraction(out["matched"], len(rows))
        out["match_rate"] = fraction(out["matched"], out["received"])
    for name in times:
        values = [r[name] for r in rows]
        out[name+"_n_min_p01_p50_p95_p99_max"] = tail(values)
        out[name+"_known"] = sum(type(x) is int for x in values)
        out[name+"_unknown"] = values.count(UNKNOWN)
    return out


def object_rows(journal):
    """Every potential viewer object, irrespective of selection, including audit references."""
    selections = {(p.viewer,p.index): p.selected for p in journal.pictures}
    for k, data in journal.members.items():
        choice = selections.get((k.viewer, k.index))
        selected = 1 if k.token == "a" else UNKNOWN if choice is None else int(k.token in choice)
        row = dict(viewer=k.viewer, index=k.index, member=k.token, selected=selected,
                   receipts=data.receipts, invalid=data.invalid, duplicates=data.duplicates,
                   stages=journal.stages.get(k, []))
        for label, limit in (("closure", TIMELY), ("O", getattr(journal,"drain",D)-(D-O)-k.pts),
                             ("D", getattr(journal,"drain",D)-k.pts)):
            value = earliest(data, limit)
            row[label] = dict(age=value.exact, **inventory([value]),
                              last_stage=journal.stage_at(k, journal.t0+k.pts+limit))
        yield row


def reduce_viewer(journal, viewer):
    """Separate primary and inventory exports. Cohorts depend only on the schedule."""
    result = {"closure": dict(
        pictures=[picture(journal, p, g(p.index)+TIMELY)
                  for p in journal.pictures if p.viewer == viewer],
        ticks=[tick(journal, k, k.pts+TIMELY) for k in journal.ticks if k.viewer == viewer])}
    for label, cutoff in (("O", getattr(journal,"drain",D)-(D-O)), ("D", getattr(journal,"drain",D))):
        pics = [picture(journal, p, cutoff) for p in journal.pictures if p.viewer == viewer]
        ticks = [tick(journal, k, cutoff) for k in journal.ticks if k.viewer == viewer]
        groups = {}
        for group, lo, hi in (("all",0,420), ("warm",0,15), ("post_warm",15,420),
                              ("first",0,90), ("middle",90,270), ("last",270,420)):
            pr = [r for r in pics if lo <= r["index"] < hi]
            tr = [r for r in ticks if 3*lo <= r["index"] < 3*hi]
            groups[group] = dict(pictures=aggregate(pr, "picture"), ticks=aggregate(tr, "tick"),
                                 anchors=aggregate([r for r in tr if not r["index"]%3], "tick"))
        result[label] = dict(pictures=pics, ticks=ticks, groups=groups)
    return result
