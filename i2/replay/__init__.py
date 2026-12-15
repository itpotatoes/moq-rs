"""Offline I2 replay API. Inputs must come from the sealed manifest and independent witnesses."""
from dataclasses import dataclass, field, replace
from collections import defaultdict
from i1.common import require
from i2 import schema as c
from i2.validity import scope, reduce_attempt, FAMILIES, Predicate
from .choice import Frame, churn, cyclic, g
from .evidence import Trace, Journal, Receiver, ledger, horizon_times, ref
from .link import media_link
from .meter import MeterBin, Closing, paired_seconds, pressure, settlement
from .sub import Wire, add_results, transitions
from .timing import Decisions, check_order
from .work import Work


@dataclass(frozen=True)
class Inputs:
    attempt: c.Attempt
    timeline: c.Timeline
    roles: tuple[str, ...]
    frames: tuple[Frame, ...]
    truth: dict[int, tuple[int, ...]]
    branch: str | None = None
    certified: dict[str, set[c.Ref]] = field(default_factory=dict)
    bins: tuple[MeterBin, ...] = ()
    telemetry: tuple[int, ...] = ()
    # Contract extension for checks reviewed before entry, including W6 link proofs.
    external: dict[str, Predicate] = field(default_factory=dict)
    diagnostic_roles: tuple[str, ...] = ()
    closings: tuple[Closing, ...] = ()
    # Independently joined W8 protocol boundaries by schedule owner.
    # No bound changes the planned opportunity inventory.
    terminal_us: dict[str, int] = field(default_factory=dict)


@dataclass
class Replay:
    trace: Trace
    planned: dict
    wire: Wire
    decisions: Decisions
    work: Work
    proofs: tuple[c.Proof, ...]
    adds: tuple[c.AddResult, ...]
    delays: tuple[dict, ...]
    pressure: dict
    changes: list
    ideal: dict | None
    exercises: dict

    @property
    def checks(self):
        return tuple(self.trace.checks)

    def recommend(self, facts, endpoints, *, role, first_seq=1, external=None, **options):
        """Use a distinct W5 journal with checks first. W8 supplies independent entry facts."""
        require(role not in self.trace.seals and all(e.header.role != role
                for e in self.trace.by_ref.values()), "derivative journal collision")
        checks = {c.Ref(role, i): r for i, r in enumerate(self.checks, first_seq)}
        require(external is None or external == self.trace.external, "dependency drift")
        external = self.trace.external
        require(not FAMILIES.keys() & (external or {}).keys(), "reserved W5 check")
        return reduce_attempt(self.trace.attempt, facts, checks, endpoints,
            required=tuple(self.exercises), completed=tuple(k for k, v in self.exercises.items() if v),
            registry=FAMILIES | (external or {}), **options)

    def transition_rows(self):
        if self.wire.sub:
            yield from transitions(self.wire, self.decisions.choices, self.adds)

    def records(self):
        """W5 normalized payloads. The caller assigns the separate derivative header."""
        yield from self.checks
        yield from self.proofs
        yield from self.adds


def exercises(t, frames, wire, work, decisions, delays, settled, certified):
    bits = {"settlement": bool(settled) and not any(
        check.hook_id in ("w5_settlement", "w5_leak") for check in t.checks)}
    kind = t.spec.fixture
    if kind == c.Fixture.PRESSURE:
        return bits
    positive = work.rx.positive
    slot = t.attempt.slot.stable_id
    clones = defaultdict(set)
    for v in range(3):
        reports = {k.index for k in positive if k.viewer == v and k.media == "report"}
        bits[f"v{v}_reverse"] = bool(reports)
        ticks = [k for k in positive if k.viewer == v and k.media == "tick"
                 and replace(k, viewer=None) in positive]
        bits[f"v{v}_tick"] = bool(ticks)
        bits[f"v{v}_delay"] = any(d["viewer"] == v and d["domain"] == "relay" and
                d["send_commit_us"] is not None and (v, d["j"]+3) in decisions.anchors for d in delays)
        visuals = [k for k in work.physical if k.viewer == v and k.media == "visual"]
        bits[f"v{v}_visual"] = any(work.polls[k] for k in visuals)
        bits[f"v{v}_startup"] = all(decisions.choices.get((v, i), (None, None))[1] for i in range(30))
        if kind == c.Fixture.LIFE_A:
            bits[f"v{v}_reports"] = {0, 1, 29} <= reports
            bits[f"v{v}_chain"] = False
            for k in visuals:
                choice, actual = decisions.choices[v, k.index]
                source = replace(k, viewer=None)
                if (choice and choice.winner and choice.winner.index in reports and actual
                        and actual.executed and k.tier in choice.layers and source in positive
                        and k in positive and work.admissions[k] and work.physical[k]["accepted_B"]):
                    bits[f"v{v}_chain"] = True
                    clones[source].add(v)
    if kind == c.Fixture.LIFE_A:
        bits["shared_upload"] = any(len(v) >= 2 for v in clones.values())
        bits["suppression"] = any(k.viewer is not None and k.media == "visual"
            and (choice := decisions.choices[k.viewer, k.index][0]) and k.tier not in choice.layers
            and not work.polls[k] and not work.admissions[k] and not work.charges[k] and k not in positive
            for k in work.physical)
        bits["normal_close"] = bool(certified.get("normal_close"))
    if kind == c.Fixture.LIFE_B:
        signals = {e.record.signal: e for e in t[c.Barrier]}
        first = c.OpportunityKey(slot, None, "visual", 3, cyclic(3, frames[3].sizes)[0])
        bits["partial_barrier"] = (all(s in signals and signals[s].record.opportunity == first
                for s in ("visible", "partial", "release_chunk"))
                and max(signals[s].at_us for s in ("visible", "partial")) <= signals["release_chunk"].at_us
                and all(ref(signals[s]) in certified.get("barrier", ())
                        for s in ("visible", "partial", "release_chunk")))
        v1 = min(((e.at_us, k) for k, rows in work.opens.items() if k.media == "visual"
                  and k.viewer == 1 and k.index >= 4 for e in rows), key=lambda pair: pair[0], default=None)
        bits["cancel_v1"] = bool(v1 and all(s in signals and signals[s].record.opportunity == v1[1]
                and ref(signals[s]) in certified.get("barrier", ()) for s in ("open_before_prefix", "cancel_v1"))
                and v1[0] <= signals["open_before_prefix"].at_us <= signals["cancel_v1"].at_us
                and work.physical[v1[1]]["first_prefix_us"] is None)
        bits["siblings"] = bool(bits["cancel_v1"] and all(any(k.viewer == v and k.media == media
                and k.index == (89 if media == "tick" else 29)
                and rr.complete_us > signals["cancel_v1"].at_us
                for k, rows in positive.items() for rr, _ in rows)
                for v in (0, 2) for media in ("visual", "tick", "report")))
    if wire.sub:
        for action, evidence in (("add", wire.installs), ("remove", wire.fences)):
            bits["switch_"+action] = wire.complete and any(
                {"enqueue", "dequeue", "encoded", "decode"} <= {e.record.stage for e in wire.controls[b]
                 if e.record.action == action and (e.record.target or 0) > 0 and e.at_us >= t.time.t0_us}
                and (event.record.cause == "removal" if action == "remove" else
                     any(row.record.state == "eligible" for row in wire.offers[b])
                     or ref(event) in certified.get("nonuse", ()))
                for b, event in evidence.items())
    return bits


def replay(inputs: Inputs, journals: dict[str, Journal]) -> Replay:
    """No input winner lists. Even an empty journal map yields every scheduled proof row."""
    t = Trace(inputs.attempt, inputs.timeline, inputs.roles, journals, inputs.diagnostic_roles)
    t.external = dict(inputs.external)
    t.terminal_us = {}
    if inputs.terminal_us:
        refs = inputs.certified.get("terminal", ())
        require(refs and all(r.role == "w8.entry" and r.role in t.seals and t.resolve(r, c.Entry)
                            and t.by_ref[r].record.participant == "terminal" for r in refs), "terminal evidence")
        for role, at in inputs.terminal_us.items():
            require(role in t.seals and type(at) is int and t.time.t0_us <= at < t.time.drain_us-3000000,
                    "terminal scope")
            t.terminal_us[role] = at
    require(len(set(inputs.roles)) == len(inputs.roles) and inputs.roles, "role manifest")
    require(set(inputs.truth) == set(range(1 if t.spec.fixture == c.Fixture.PRESSURE else 3))
            and all(len(values) == t.spec.pictures and all(type(m) is int and 0 < m < 65536
                and m.bit_count() == 3 for m in values) for values in inputs.truth.values()), "private ledger")
    planned = ledger(t, inputs.frames)
    check_order(t)
    wire = Wire(t, inputs.frames[0], inputs.branch)
    closed = settlement(t, wire.sessions, planned, inputs.certified, wire.bindings)
    nonservice = {k for k in planned if wire.sub and wire.complete and k.viewer == 0
                  and k.media == "visual" and not wire.effective(k, t.time.drain_us)}
    rx = Receiver(t, planned, wire.bindings, wire.sessions, closed, nonservice=nonservice)
    decisions = Decisions(t, inputs.frames, inputs.truth, rx)
    for e in t[c.CatalogueCommit]:
        i = e.record.picture
        t.check("decision", i < len(inputs.frames) and e.record.occupied == inputs.frames[i].occupied,
                "public_catalogue", ref(e))
    changes, ideal, adds = [], None, ()
    if wire.sub:
        rows = [decisions.choices[0, i] for i in range(t.spec.pictures)]
        changes = wire.changes(rows)
        ideal = churn([r[0] for r in rows])
        if not wire.complete:
            rx.bound.difference_update(nonservice)
    work = Work(t, planned, wire, decisions, rx, inputs.certified)
    if wire.sub:
        adds = tuple(add_results(wire, decisions.choices, rx, work))
    proofs = tuple(work.proofs(planned))
    for p in proofs:
        if p.presence == "unknown":
            t.check("coverage", None, "unknown_endpoint", affected=p.scope)
    delays = tuple(decisions.delays(work.polls, work.first_open))
    measure = {}
    if t.spec.fixture is c.Fixture.PRESSURE:
        # The reverse sender's closing samples must independently cover the same second.
        seconds = paired_seconds(t, wire.sessions.get(1), inputs.bins, inputs.closings, inputs.telemetry)
        measure = pressure(t, inputs.bins, seconds)
    bits = {} if t.spec.fixture == c.Fixture.COMPARISON else exercises(
        t, inputs.frames, wire, work, decisions, delays, closed, inputs.certified)
    if t.spec.fixture == c.Fixture.PRESSURE:
        bits["M6"] = any(row["exercise"] for row in measure.values())
    for name, ok in bits.items():
        if name == "M6":
            continue
        t.check("exercise", ok, name, pending=True)
    for e in t[c.Check]:
        row = e.record
        rule = t.external.get(row.hook_id)
        if t.check("integration", row.hook_id not in FAMILIES and isinstance(rule, Predicate)
                   and rule.matches(row, e.header.role) and all(r in t.by_ref and r.role in t.seals for r in row.evidence),
                   "unregistered_external", ref(e)):
            t.checks.append(row)
    # A W8 observation must name the predicate, commit to its sealed inputs
    # and point at the actual evidence. An untyped observation proves nothing.
    def attested(name, address):
        from i1.common import digest, encode
        event = t.resolve(address, c.Entry)
        if not event or event.producer != "W8" or address.role not in t.seals:
            return False
        entry = event.record
        return (entry.action == "observe" and entry.participant == name and bool(entry.evidence)
                and all(r in t.by_ref and r.role in t.seals and r != address for r in entry.evidence)
                and entry.permission_sha256 == digest(encode([name, inputs.attempt.run,
                    [digest(t.by_ref[r].compact()) for r in entry.evidence]])))

    produced = [e.record.schedule.key for e in t[c.Generation] if e.record.schedule.key.media != "report"]
    expected = {k for k in planned if k.media == "tick" and
                (k.viewer is None or t.spec.fixture == c.Fixture.PRESSURE)}
    expected.update(c.OpportunityKey(t.attempt.slot.stable_id, v, "picture", i)
                    for v in inputs.truth for i in range(t.spec.pictures))
    source = "relay" if t.spec.fixture == c.Fixture.PRESSURE else "shared"
    if source in t.terminal_us:
        cut = t.terminal_us[source]
        expected = {k for k in expected if t.time.t0_us + k.index*1000000//(
                    90 if k.media == "tick" else 30) < cut}
    t.check("shared", True if len(produced) == len(expected) and set(produced) == expected else None, "generation")
    # Mandatory independent production attestations outside this package.
    for name in ("pins", "safety", "tasks", "clock", "priority", "socket", "resource",
                 "capture", "generation", "terminal", "isolation", "control", "transport"):
        evidence = inputs.certified.get(name, ())
        t.check("safety" if name in ("safety", "tasks", "resource") else "shared",
                True if evidence and all(attested(name, r) for r in evidence) else None,
                name, *sorted(evidence, key=lambda r: (r.role, r.seq)))
    media_link(t)
    if inputs.attempt.slot.profile:
        link = inputs.certified.get("link", ())
        t.check("link", True if link and "link.media" in t.seals and all(attested("link", r) for r in link)
                and any(e.record.profile == inputs.attempt.slot.profile and e.record.stage == "media"
                        for e in t[c.Datagram]) else None, "applied_profile", *sorted(link, key=lambda r: (r.role, r.seq)))
    return Replay(t, planned, wire, decisions, work, proofs, adds, delays, measure, changes, ideal, bits)
