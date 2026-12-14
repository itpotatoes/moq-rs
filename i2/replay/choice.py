"""I2 §§2.1–2.3. Independent, pure replay on authenticated first commits."""
from dataclasses import dataclass
from i1.common import digest, encode, require
from i2 import schema as c

A1 = (c.Arm.RELAY, c.Arm.FRESH)
J_US = 150_000


def g(i):
    return i * 1_000_000 // 30


def stamp(order):
    return order.at_us, order.seq


def tile(tier):
    return (tier - 1) // 2


def track(tier):
    return f"pc.t{tile(tier)}." + ("base" if tier % 2 else "enh")


def cyclic(i, tiers):
    return tuple(sorted(tiers, key=lambda x: ((tile(x) - i) % 16, x)))


@dataclass(frozen=True)
class Frame:
    """Public gross application bytes per tier, points per occupied tile."""
    sizes: dict[int, int]
    points: dict[int, int]

    def __post_init__(self):
        require(all(type(t) is int and 0 <= t < 16 and type(n) is int and n >= 0
                    for t, n in self.points.items()), "invalid points")
        require(set(self.sizes) == {t*2+l for t in self.points for l in (1, 2)}
                and all(type(n) is int and n >= 32 for n in self.sizes.values()), "invalid tiers")

    @property
    def occupied(self):
        return sum(1 << t for t in self.points)


def select(frame, i, mode, mask=None):
    layers = cyclic(i, frame.sizes)
    if mode == "U":
        return layers[:8]
    if mode in ("FULL", "W"):
        return layers
    if mode == "BLIND":
        ranked = sorted(frame.points, key=lambda t: (-frame.points[t], t))[:3]
        return tuple(x for x in layers if tile(x) in ranked)
    if mode == "ALLBASE":
        keep = {x for x in layers if x % 2}
        budget = 8192
        for x in sorted(set(layers) - keep):
            if frame.sizes[x] <= budget:
                budget -= frame.sizes[x]
                keep.add(x)
        return cyclic(i, keep)
    require(mode in ("P", "H") and mask is not None, "selection mode")
    halo = (mask << 1 | mask >> 15 | mask >> 1 | mask << 15)
    chosen = tuple(x for x in layers if mask >> tile(x) & 1
                   or mode == "H" and x % 2 and halo >> tile(x) & 1)
    return chosen or layers[:1]


@dataclass(frozen=True)
class Report:
    commit: c.CommitRef
    mask: int


@dataclass(frozen=True)
class Choice:
    viewer: int
    i: int
    refresh: int
    site: str
    cutoff: c.Use
    cutoff_us: int
    history: c.History | None
    candidate: c.CommitRef | None
    winner: c.CommitRef | None
    mask: int | None
    reason: str
    layers: tuple[int, ...]
    visual_B: int
    truth_covered: bool | None
    age: int | None
    age_us: int | None
    shadow_only: bool

    def names(self, outstanding):
        if self.mask is None:
            return self.layers
        return cyclic(self.i, {x for x in (*outstanding, *self.layers)
                               if self.mask >> tile(x) & 1})


def snapshot(reports, end, last):
    # Hash all first-valid entries in the captured prefix, even ineligible j.
    prefix = sorted((r for r in reports if stamp(r.commit.order) < end),
                    key=lambda r: r.commit.index)
    words = [0] * 14
    candidate = None
    for report in prefix:
        j = report.commit.index
        if j <= last:
            words[j // 32] |= 1 << (j % 32)
            candidate = report
    high = max((r.commit.order.seq for r in prefix), default=0)
    return c.History(high, digest(encode([r.commit.as_dict() for r in prefix])), tuple(words)), candidate


def choose(arm, v, i, t0, frame, histories, anchor=None, *, no_anchor=False, truth=None):
    """None is unresolved. no_anchor requires an independently proved absence by J."""
    fast = v != 0
    anchored = arm in A1
    due = t0 + g(i)
    if anchored and not no_anchor and (anchor is None or anchor.at_us > due + J_US):
        return None
    local = arm is c.Arm.SUB and not fast
    fixed = not fast and arm in (c.Arm.FULL, c.Arm.BLIND, c.Arm.ALLBASE)
    hold = 1 if fast else {c.Arm.L6: 6, c.Arm.L30: 30}.get(arm, 1)
    r = i if i < 3 else i - (i-3) % hold
    cutoff_us = t0 + g(r)
    history = candidate = winner = mask = None
    site = "viewer_fifo" if local else "scheduled"
    if fixed:
        cutoff = c.Use.IGNORE
        mode = "U" if arm is c.Arm.BLIND and i < 3 else arm.value
        reason = "startup" if mode == "U" else mode
    else:
        cutoff = c.Use.LOCAL if local else c.Use.RELAY
        if anchored:
            if no_anchor:
                site = "missed_J"
            else:
                site = "anchor"
                cutoff = c.Use.F if arm is c.Arm.FRESH else c.Use.R
        if cutoff is c.Use.F:
            cutoff_us, end, last = anchor.at_us, stamp(anchor), i
        else:
            end, last = (cutoff_us+1, 0), r-3
        history, report = snapshot(histories["viewer" if local else "relay"], end, last)
        candidate = report.commit if report else None
        mode = "W" if fast else "U"
        if i < 3:
            reason = "startup"
        elif candidate is None:
            reason = "missing"
        elif r - candidate.index > 6:
            reason = "stale"
        else:
            winner, mask = candidate, report.mask
            mode = "H" if fast else "P"
            reason = "usable"
    layers = select(frame, i, mode, mask)
    if mask and layers and not any(mask >> tile(x) & 1 for x in layers) and (
            mode == "P" or not any((mask >> ((tile(x)+d) % 16)) & 1
                                    for x in layers for d in (-1, 1))):
        reason = "first_base"
    required = {2*t+1 for t in frame.points if truth is not None and truth >> t & 1}
    return Choice(v, i, r, site, cutoff, cutoff_us, history, candidate, winner, mask, reason,
                  layers, sum(frame.sizes[x] for x in layers),
                  required.issubset(layers) if required else None,
                  i-candidate.index if candidate else None, g(i)-g(candidate.index) if candidate else None,
                  site == "missed_J")


def compare(before, after):
    if before is None or after is None:
        return {"status": "unknown"}
    j = after.winner.index if after.winner else None
    if after.shadow_only:
        status = "no_anchor"
    elif (before.winner.index if before.winner else None) == j and before.mask == after.mask:
        status = "unchanged"
    elif j is None:
        status = "fallback"
    elif after.cutoff is c.Use.F:
        status = f"lag{after.i-j}" if after.i-j < 3 else "dated_recovery"
    else:
        status = "endpoint"
    return dict(status=status, mask_changed=before.mask != after.mask,
                index_changed=(before.winner.index if before.winner else None) != j,
                layers_changed=before.layers != after.layers, delta_B=after.visual_B-before.visual_B,
                coverage=(before.truth_covered, after.truth_covered))


def churn(choices):
    """Ideal immediate controls only. Actual controls and retries stay separate."""
    previous = kept = set()
    prev_mask = None
    counts = dict(occupied=0, retained=0, unchanged=0, changed=0)
    for row in choices:
        if row is None:
            return None
        occupied = set(row.names(()))
        names = set(row.names(kept))
        counts["occupied"] += len(occupied-previous)
        counts["retained"] += len(names-kept)
        counts["unchanged" if prev_mask == row.mask and row.mask else "changed"] += len(
            (occupied-previous) & kept)
        previous, kept, prev_mask = occupied, names, row.mask
    return counts
