"""Predeclared W1 → L1 → aggregate dependencies and the independent W5 cuts."""
from collections import defaultdict
from dataclasses import dataclass

from i1.common import require
from i2 import schema as c
from i2.analysis.pairs import CADENCE, CELLS, CONTRASTS
from i2.analysis.score import WINDOWS
from i2.replay.evidence import horizon_times, observation_scope, ref
from i2.validity import Boundary, FINAL, TIMERS, scope


@dataclass
class Graph:
    objects: dict
    aggregates: dict
    edges: dict

    def evaluate(self, replay):
        require(replay.planned.keys() == {key for key, _ in self.objects}, "unplanned endpoint")
        endpoints, suppressed = {}, set()
        for p in replay.proofs:
            target = self.objects[p.key, p.horizon]
            require(p.scope == target and target not in endpoints, "endpoint scope")
            endpoints[target] = {"present":"valid", "missing":"absent", "unknown":"unknown"}[p.presence]
            if p.presence == "missing" and not p.shadow_only and p.first_obstruction in (
                    "selection", "wire_reachability"):
                suppressed.add(target)
        require(len(endpoints) == len(self.objects), "missing endpoint")
        return {**endpoints, **self.aggregates}, suppressed


def register(slot, time, scheduled):
    """Declare edges without access to service, exercise results or outcomes.

    An anchor is tick 3i only. Upload observations are shared by the clones.
    Treatment and safety checks already use a shared, whole-slot scope.
    """
    objects, aggregates, edges = {}, {}, defaultdict(set)
    viewers = (0,) if slot.fixture == c.Fixture.PRESSURE else (0, 1, 2)
    def target(label, viewer=None, h=None):
        aggregates[scope(viewer, horizon=h, dependents=(label,), shared=False)] = "NA"
        return label
    for event in scheduled.rows:
        k = event.record.schedule.key
        if k.media == "picture":
            continue
        picture = k.index//3 if k.media == "tick" else k.index
        families = {"report": ("reverse",), "visual": ("pictures", "down"),
                    "tick": ("ticks", "down", "anchors", "pictures") if k.index % 3 == 0
                    else ("ticks", "down")}[k.media]
        for h, through in horizon_times(time, k).items():
            endpoint = observation_scope(k, h, through)
            require((k, h) not in objects, "duplicate scheduled scope")
            objects[k, h] = endpoint
            key, = endpoint.dependents
            for viewer in viewers if k.viewer is None else (k.viewer,):
                for family in families:
                    # Use two hops to keep repeated tiers and ticks linear.
                    group = f"event.{viewer}.{picture}.{h}.{family}"
                    edges[key].add(group)
                    if group in edges:
                        continue
                    target(group, viewer, h)
                    for window, (lo, hi) in WINDOWS.items():
                        if not lo <= picture < hi:
                            continue
                        level = f"panel.{viewer}.{window}.{h}.{family}"
                        edges[group].add(level)
                        if level in edges:
                            continue
                        target(level, viewer, h)
                        # W7 levels(): individual, speed, pooled and extremal
                        # groups retain separate pair and summary dependencies.
                        if slot.fixture != c.Fixture.COMPARISON:
                            edges[level].add(target(f"panel.all.{window}.{h}.{family}", h=h))
                            continue
                        extra = "aggregate" if family in ("down", "reverse") else "minimum"
                        for panel in (f"v{viewer}", "slow" if viewer == 0 else "fast", "all", "maximum", extra):
                            combined = f"panel.{panel}.{window}.{h}.{family}"
                            edges[level].add(target(combined, h=h))
                            if combined in edges:
                                continue
                            cell, = [name for name, pair in CELLS.items() if pair == (slot.profile, slot.speed)]
                            for arms in CONTRASTS:
                                if slot.arm not in arms or (cell == "A" and c.Arm.BLIND in arms):
                                    continue
                                left, right = arms
                                tail = f"{left.value}.{right.value}.{window}.{h}.{family}.{panel}"
                                block = target(f"pair.{slot.block}.{cell}.{tail}", h=h)
                                edges[combined].add(block)
                                edges[block].add(target(f"summary.{cell}.{tail}", h=h))
                                if window == "middle":
                                    for contrast, include in (("B-A", c.Arm.BLIND not in arms),
                                                              ("C-B", arms in CADENCE)):
                                        if include and cell in contrast.split("-"):
                                            pair = target(f"interaction.{slot.block}.{contrast}.{tail}", h=h)
                                            edges[block].add(pair)
                                            edges[pair].add(target(f"summary.{contrast}.{tail}", h=h))
    return Graph(objects, aggregates, {k: tuple(sorted(v)) for k, v in sorted(edges.items())})


def final(trace, checks, ready):
    """Use distinct events resolved against independent sealed evidence families.

    Never date the cut earlier than a poll return, validation, disposal or
    last cleanup. A missing family or unresolved critical check leaves it open.
    """
    timers = {x.scope.final_boundary for x in checks if x.hook_id == "w5_link" and x.witness in TIMERS}
    if not (timers and ready) or any(x.status not in ("verified", "NA") and not (
            x.hook_id == "w5_link" and x.witness in TIMERS) for x in checks):
        return {}, {}
    by_kind = {c.RangeDelta:"service", c.Datagram:"service", c.Control:"controls", c.Poll:"polls",
               c.RawIO:"receipts", c.ReceiveComplete:"receipts",
               c.Coverage:"absence", c.Validation:"validation", c.Settlement:"settlement"}
    latest = {}
    for addr, event in trace.by_ref.items():
        row = event.record
        name = by_kind.get(type(row))
        if isinstance(row, c.Settlement):
            fence = trace.by_ref.get(row.terminal_fence)
            if not (fence and fence.producer == "W4" and isinstance(fence.record, c.Sample)
                    and fence.record.valid and fence.record.series == "resource"
                    and fence.record.connection == row.session.connection
                    and fence.at_us <= event.at_us and ref(fence) == row.terminal_fence
                    and fence.header.role in trace.seals):
                return {}, {}
            latest["terminal"] = max(latest.get("terminal", (-1, "", 0)),
                                     (fence.at_us, fence.header.role, fence.seq))
        if isinstance(row, c.Entry) and addr.role == "w8.entry":
            if row.action == "reap" and row.participant == "guard":
                name = "cleanup"
            if row.action == "observe" and row.participant == "isolation":
                name = "isolation"
        if name:
            require(addr == ref(event) and addr.role in trace.seals, "unsealed boundary")
            at = max(event.at_us, row.end_us) if isinstance(row, c.Poll) else event.at_us
            latest[name] = max(latest.get(name, (-1, "", 0)), (at, addr.role, addr.seq))
    if latest.keys() != FINAL:
        return {}, {}
    proofs = {n: c.Ref(role, seq) for n, (_, role, seq) in latest.items()}
    certified = {(n, proofs[n]): item[0] for n, item in latest.items()}
    cut = Boundary(max(certified.values()), proofs)
    require(all(addr in trace.by_ref and addr.role == "link.media" for addr in timers)
            and cut.closed(cut.at_us+1, certified), "boundary evidence")
    return dict.fromkeys(timers, cut), certified


def document(v):
    return dict(edges=v.edges, observations=getattr(v, "observations", {}),
        suppressed=[s.as_dict() for s in sorted(getattr(v, "suppressed", ()), key=lambda s: s.dumps())],
        boundaries=[dict(source=r.as_dict(), at_us=b.at_us,
                         proofs={n: ref.as_dict() for n, ref in b.proofs.items()})
                    for r, b in sorted(v.boundaries.items(), key=lambda p: p[0].dumps())],
        certified=[dict(name=n, ref=r.as_dict(), at_us=at)
                   for (n, r), at in sorted(v.certified.items(), key=lambda p: (p[0][0], p[0][1].dumps()))])
