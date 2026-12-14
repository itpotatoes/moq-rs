"""Ordered controls, per-incarnation service intervals and SUB opportunity proof."""
from collections import defaultdict
from dataclasses import dataclass
from i1.common import digest, encode
from i2 import schema as c
from .choice import cyclic, stamp, track, tile, g
from .evidence import ref, horizon_times

TIERS = {track(x): x for x in range(1, 33)}


@dataclass(frozen=True)
class Interval:
    binding: c.Incarnation
    install: c.Ref
    lower: c.Location
    start: tuple[int, int]
    end: tuple[int, int] | None

    def reaches(self, i, due, until):
        return ((self.lower.group, self.lower.object) <= (i, 0)
                and max(self.start, (due, 0))[0] <= until
                and (self.end is None or max(self.start, (due, 0)) < self.end))

    def permits(self, i, due, drain, order):
        at = stamp(order)
        return (self.reaches(i, due, drain) and max(self.start, (due, 0)) <= at
                and at[0] <= drain and (self.end is None or at < self.end))


def binding_digest(bindings):
    return digest(encode([b.as_dict() for b in sorted(bindings, key=lambda b: b.request)]))


class Wire:
    def __init__(self, trace, first, branch):
        self.trace, self.branch = trace, branch
        self.sub = trace.spec.arm is c.Arm.SUB
        self.sessions, self.bindings, self.setup = {}, set(), defaultdict(list)
        self.controls, self.intervals, self.offers = defaultdict(list), {}, defaultdict(list)
        self.installs, self.fences = {}, {}
        self.complete = True
        self.by_layer = defaultdict(list)
        if self.sub:
            trace.check("integration", True if branch in ("AbsoluteStart", "LargestObject") else None,
                        "start_review")
        for event in trace[c.Sample]:
            if event.producer == "W4" and event.record.series == "safety" and not event.record.valid:
                trace.check("controls", False, "control_chain", ref(event))
        self._sessions(first)
        if self.sub:
            self._intervals()
        published = defaultdict(list)
        for e in trace[c.Publication]:
            if e.record.stage == "visible":
                published[e.record.tier, e.record.group].append(stamp(e.record.order))
        for e in trace[c.GroupOffer]:
            r = e.record
            interval = self.intervals.get(r.binding)
            due = trace.time.t0_us+g(r.group)
            valid = (interval and r.order.domain == "relay" and r.group < trace.spec.pictures
                     and interval.start < stamp(r.order)
                     and (interval.end is None or stamp(r.order) < interval.end))
            if r.state != "skipped":
                valid = (valid and interval.permits(r.group, due, trace.time.drain_us, r.order)
                         and any(a < stamp(r.order) for a in published[TIERS[r.binding.track], r.group]))
            if trace.check("range", bool(valid), "group_offer", ref(e)):
                self.offers[r.binding].append(e)
        self.complete = not any(x.hook_id in ("w5_journal", "w5_identity", "w5_order", "w5_setup",
                                               "w5_range", "w5_controls") for x in trace.checks)

    def _sessions(self, first):
        t, spec = self.trace, self.trace.spec
        expected = {}
        for row in spec.bindings:
            if not row.media_ids:
                continue
            n = row.connection
            tiers = cyclic(0, first.sizes)[:8] if n == 1 and self.sub else range(1, 33)
            names = ["tick", *(track(x) for x in tiers)]
            expected[n] = dict(zip(row.media_ids, names))
            if row.report_id is not None:
                expected[n][row.report_id] = f"view.v{n-1}"
        allocated = defaultdict(list)
        aliases, incarnations = set(), set()
        messages = {}
        for e in t[c.Control]:
            r = e.record
            b, message = r.binding, r.reference
            key = message.session, message.sender, message.message_seq
            identity = message, r.action
            t.check("controls", messages.setdefault(key, identity) == identity, "control_chain", ref(e))
            # Setup, namespace and blocked candidates have no track allocation.
            if b is None:
                t.check("controls", r.action in ("setup", "namespace", "requests_blocked")
                        or r.stage == "blocked", "orphan_control", ref(e))
                continue
            if r.action in ("add", "remove", "publish") and not t.check("controls",
                    (r.action != "add" or r.target is not None or b.track == "tick")
                    and message.sender == b.initiator, "control_chain", ref(e)):
                continue
            self.controls[b].append(e)
            if e.record.stage == "allocate":
                allocated[b.session.connection].append(e)
        seen = set()
        for e in t[c.SessionReadback]:
            r = e.record
            n = r.session.connection
            limit = spec.exclusive_max_request_id
            ok = (n in expected and self.sessions.setdefault(n, r.session) == r.session
                  and (n, r.side) not in seen and r.local_max_request_id == r.peer_max_request_id == limit
                  and r.local_uni == r.local_bidi == r.peer_uni == r.peer_bidi == 16384
                  and r.media_oks == len(expected[n])-int(n != 0)
                  and r.publish_oks == int(n != 0) and r.namespace_oks == int(n == 0))
            t.check("setup", ok, "endpoint_readback", ref(e))
            seen.add((n, r.side))
        t.check("setup", True if len(seen) == spec.endpoint_readbacks else None, "missing_endpoint")
        for n, events in allocated.items():
            for i, e in enumerate(sorted(events, key=lambda e: stamp(e.record.order))):
                r, b = e.record, e.record.binding
                request = 2*i + int(n == 0)
                name = expected.get(n, {}).get(request)
                dynamic = (self.sub and n == 1 and 20 <= request <= 6722 and b.track in TIERS
                           and r.target is not None and r.target > 0)
                setup = name == b.track and (r.target == 0 or r.target is None and b.track not in TIERS)
                ok = (self.sessions.get(n) == b.session and b.request == request
                      and r.action == ("publish" if b.track.startswith("view.") else "add")
                      and (dynamic or setup)
                      and (b.data_direction == "viewer_to_relay") == b.track.startswith("view.")
                      and (n, b.data_direction, b.alias) not in aliases
                      and (n, b.data_direction, b.incarnation) not in incarnations)
                if t.check("identity", ok, "request_route", ref(e)):
                    self.bindings.add(b)
                    aliases.add((n, b.data_direction, b.alias))
                    incarnations.add((n, b.data_direction, b.incarnation))
                    if name:
                        self.setup[n].append(b)
        for n, names in expected.items():
            t.check("setup", True if len(self.setup[n]) == len(names) else None, "live_setup")
        for e in t[c.SessionReadback]:
            r = e.record
            t.check("setup", r.live_bindings_sha256 == binding_digest(self.setup[r.session.connection]),
                    "binding_inventory", ref(e))
        versions = {e.record.version: e.record.decision for e in t[c.Intent]}
        for b, events in self.controls.items():
            t.check("controls", b in self.bindings, "orphan_control", ref(events[0]))
            stages = [(e.record.action, e.record.stage) for e in events]
            if b in self.setup[b.session.connection]:
                t.check("setup", True if ("ok", "response") in stages else None, "peer_ok", ref(events[0]))
            for action in ("add", "remove"):
                rows = {e.record.stage: e for e in events if e.record.action == action}
                if not rows:
                    continue
                t.check("controls", len(rows) == sum(a == action for a, _ in stages),
                        "duplicate_control", ref(events[0]))
                order = (("allocate",) if action == "add" else ()) + ("enqueue", "dequeue", "encoded", "decode")
                for failed, stage in (("enqueue_failed", "enqueue"), ("encode_failed", "encoded")):
                    if failed in rows:
                        order = order[:order.index(stage)]+(failed,)
                        break
                stages_in_order = [rows[s] for s in order if s in rows]
                if not stages_in_order:
                    continue
                head = stages_in_order[0].record
                t.check("controls", all(a.at_us <= z.at_us for a, z in zip(stages_in_order, stages_in_order[1:]))
                        and all(e.record.target == head.target and e.record.reference == head.reference
                                for e in stages_in_order),
                        "control_order", ref(events[0]))
                if self.sub and b.session.connection == 1 and b.track in TIERS:
                    chain = [s for s in order if s in rows]
                    local = [rows[s].record.order for s in chain if s != "decode"]
                    decision = versions.get(head.decision)
                    valid = (chain == list(order[:len(chain)]) and len(chain) == len(rows)
                             and all(o.domain == "viewer" for o in local)
                             and all(stamp(a) < stamp(z) for a, z in zip(local, local[1:]))
                             and ("decode" not in rows or rows["decode"].record.order.domain == "relay")
                             and all(e.record.decision == head.decision for e in stages_in_order)
                             and (not head.target or decision and head.decision.viewer == 0
                                  and head.decision.picture == head.target and local
                                  and stamp(decision) < stamp(local[0])))
                    t.check("controls", bool(valid), "control_chain", ref(events[0]))
                    if action == "add":
                        t.check("controls", all(x.record.start == self.branch and x.record.forward
                                and x.record.subscriber_priority == 128 and x.record.group_order == "publisher"
                                and x.record.requested == (c.Location(head.target, 0)
                                if self.branch == "AbsoluteStart" else None) for x in stages_in_order),
                                "filter_parameters", ref(events[0]))
                    if "decode" in rows and "encoded" in rows:
                        t.check("propagation", rows["decode"].at_us >= rows["encoded"].at_us + 10_000,
                                "control_delay", ref(rows["decode"]))

    def _intervals(self):
        t = self.trace
        tracks = defaultdict(list)
        for e in t[c.Publication]:
            tracks[e.record.tier].append(e)
        for e in t[c.Install] + t[c.Fence]:
            b = e.record.binding
            if t.check("range", b in self.bindings and b.session.connection == 1 and b.track in TIERS,
                       "install_route", ref(e)):
                tracks[TIERS[b.track]].append(e)
        for x, events in tracks.items():
            high, active = None, None
            visible = set()
            for seq, e in enumerate(sorted(events, key=lambda e: stamp(e.record.order)), 1):
                r = e.record
                t.check("order", seq == r.track_seq, "track_sequence", ref(e))
                if isinstance(r, c.Publication):
                    if r.stage == "visible":
                        visible.add(r.group)
                    if r.stage == "visible" and (high is None or high.group < r.group):
                        high = r.location
                    t.check("range", high == r.high_water, "publication_maximum", ref(e))
                elif isinstance(r, c.Install):
                    b = r.binding
                    dec = t.resolve(r.decoded, c.Control)
                    avail = t.resolve(r.availability, c.Availability)
                    offered = {j for j in visible if (j, 0) >= (r.lower.group, r.lower.object)}
                    ok = (not active and b not in self.installs and r.start == self.branch
                          and r.high_water == high and dec and dec.record.binding == b
                          and dec.record.stage == "decode" and dec.record.action == "add"
                          and dec.record.target == r.target and dec.record.order.domain == "relay"
                          and stamp(dec.record.order) < stamp(r.order)
                          and avail and avail.record.binding == b and avail.record.track_seq == seq
                          and avail.at_us == e.at_us
                          and sorted(avail.record.available) == sorted(offered)
                          and sorted(avail.record.skipped) == sorted(visible - offered))
                    if t.check("range", bool(ok), "frozen_install", ref(e)):
                        active = b
                        self.installs[b] = e
                else:
                    cause = t.by_ref.get(r.evidence)
                    proof = cause.record if cause else None
                    if isinstance(proof, c.Control):
                        expected = {"removal": ("remove", "decode"), "cancel": ("cancel", "terminal"),
                                    "terminal": ("done", "terminal"), "reset": ("cancel", "terminal"), "disconnect": ("cancel", "terminal")}
                        valid = (proof.binding == active and proof.order.domain == "relay"
                                 and stamp(proof.order) < stamp(r.order)
                                 and expected.get(r.cause) == (proof.action, proof.stage))
                    elif isinstance(proof, c.Poll):
                        valid = (proof.work.binding == active and proof.start.domain == "relay"
                                 and stamp(proof.start) < stamp(r.order) and cause.at_us <= e.at_us
                                 and (r.cause, proof.result) in (("reset", "reset"), ("cancel", "cancelled")))
                    else:
                        valid = False
                    ok = active == r.binding and valid
                    if t.check("range", bool(ok), "first_withdrawal", ref(e)):
                        self.fences[active] = e
                        active = None
        for e in t[c.Control]:
            r = e.record
            if r.stage != "decode" or not r.binding or r.binding.session.connection != 1 or r.binding.track not in TIERS:
                continue
            if r.action == "remove" and r.binding in self.installs:
                t.check("range", True if r.binding in self.fences else None, "decoded_removal", ref(e))
            if r.action == "add" and r.binding not in self.installs:
                refused = any(x.record.binding == r.binding and x.record.action in ("error", "cancel")
                              and x.at_us >= e.at_us for x in t[c.Control])
                t.check("range", True if refused else None, "decoded_add", ref(e))
        for b, e in self.installs.items():
            fence = self.fences.get(b)
            row = Interval(b, ref(e), e.record.lower, stamp(e.record.order),
                           stamp(fence.record.order) if fence else None)
            self.intervals[b] = row
            self.by_layer[TIERS[b.track]].append(row)
        for b in self.setup[1]:
            if b.track in TIERS:
                t.check("range", True if b in self.installs else None, "prebind_install")

    def effective(self, key, until):
        due = self.trace.time.t0_us + g(key.index)
        witnesses = tuple(r for r in self.by_layer[key.tier]
                          if r.reaches(key.index, due, min(until, self.trace.time.drain_us)))
        return witnesses if self.complete else None

    def changes(self, decisions):
        """Local control sequence. A late OK cannot resurrect an old incarnation."""
        t = self.trace
        active, previous, vacant, out = {}, None, set(), []
        events = sorted((e for e in t[c.Control] if e.record.binding and e.record.binding.session.connection == 1
                         and e.record.binding.track in TIERS and e.record.order.domain == "viewer"),
                        key=lambda e: e.record.order.seq)
        by_target = defaultdict(list)
        for e in events:
            r = e.record
            if r.stage == "enqueue" and r.action in ("remove", "add"):
                by_target[r.target].append(e)
        pos = 0
        for i, (choice, intent) in enumerate(decisions):
            if choice is None or not intent or not intent.decision:
                previous = None
                continue
            while pos < len(events) and events[pos].record.order.seq < intent.decision.seq:
                r = events[pos].record
                pos += 1
                b = r.binding
                x = TIERS[b.track]
                if r.stage == "enqueue" and r.action == "add":
                    t.check("controls", x not in active, "duplicate_pending")
                    active[x] = b
                if (r.action in ("done", "cancel", "error") or r.action == "remove" and
                        r.stage == "enqueue") and active.get(x) == b:
                    del active[x]
            names = choice.names(active)
            t.check("decision", names == intent.desired_names, "desired_T", intent.trigger)
            removes = cyclic(i, active.keys()-set(names))
            adds = cyclic(i, set(names)-active.keys())
            expected = [("remove", x) for x in removes] + [("add", x) for x in adds]
            if i:
                actual = [(e.record.action, TIERS[e.record.binding.track]) for e in by_target[i]]
                t.check("controls", actual == expected and all(
                    e.record.decision == intent.version and e.record.order.seq > intent.decision.seq
                    and (e.record.action != "remove" or active.get(TIERS[e.record.binding.track])
                         == e.record.binding) for e in by_target[i]), "ordered_diff", intent.trigger)
            retained = set(names)-set(choice.layers)
            retry = set(adds).intersection(previous[1]) if previous else set()
            same = previous and choice.mask and choice.mask == previous[0].mask
            out.append(dict(i=i, adds=adds, removes=removes, retained=sorted(retained),
                            reused=sorted(vacant & set(choice.layers) & active.keys()),
                            retries=sorted(retry), occupancy_only=sorted(set(adds)-retry) if same else []))
            previous, vacant = (choice, names), retained
        if any(x.hook_id == "w5_controls" for x in t.checks):
            self.complete = False
        return out


def transitions(wire, choices, results):
    """Raw control timestamps, costs and signed lags. Keep nulls for censored transitions."""
    by_binding = defaultdict(list)
    for result in results:
        by_binding[result.binding].append(result)
    for b, rows in wire.controls.items():
        if b.session.connection != 1 or b.track not in TIERS:
            continue
        for action in ("add", "remove"):
            stages = {e.record.stage: e for e in rows if e.record.action == action}
            if not stages:
                continue
            i = next(iter(stages.values())).record.target
            _, intent = choices.get((0, i), (None, None))
            decision = intent.decision.at_us if intent and intent.decision and i else None
            change = (wire.installs if action == "add" else wire.fences).get(b)
            response = next((e for e in rows if e.record.action in (
                ("ok", "error") if action == "add" else ("done",)) and e.record.stage == "response"), None)
            eligible = min((e for e in wire.offers[b] if e.record.state == "eligible"),
                           key=lambda e: stamp(e.record.order), default=None)
            def lag(at):
                return at - decision if at is not None and decision is not None else None
            horizons = {}
            if action == "add":
                for result in by_binding[b]:
                    useful = result.first_useful
                    horizons[result.horizon] = dict(
                        decision_useful_us=lag(useful.complete_us if useful else None),
                        scheduled_useful_us=useful.complete_us-wire.trace.time.t0_us-g(i) if useful else None,
                        validation_us=wire.trace.by_ref[result.useful_validation].at_us if useful else None,
                        censor=result.censor)
            yield dict(binding=b, target=i, action=action, decision_us=decision,
                stages={s: e.at_us for s, e in stages.items()}, response_us=response.at_us if response else None,
                installed_or_fenced_us=change.at_us if change else None,
                change_lag_us=lag(change.at_us if change else None),
                response_lag_us=lag(response.at_us if response else None),
                first_eligible=eligible.record.group if eligible else None,
                wire_B=stages["encoded"].record.wire_B if "encoded" in stages else None,
                horizons=horizons)


def add_results(wire, choices, receiver, work):
    t = wire.trace
    receipts = defaultdict(list)
    for pairs in receiver.positive.values():
        for pair in pairs:
            receipts[pair[0].work.binding].append(pair)
    for b, controls in wire.controls.items():
        if b.track not in TIERS or b.session.connection != 1:
            continue
        origin = next((e for e in controls if e.record.stage == "allocate"), None)
        if not origin:
            continue
        i, x = origin.record.target, TIERS[b.track]
        k = c.OpportunityKey(t.attempt.slot.stable_id, 0, "visual", i, x)
        interval = wire.intervals.get(b)
        own = sorted(receipts[b], key=lambda pair: pair[0].complete_us)
        for h, until in horizon_times(t.time, k).items():
            def state(yes):
                return "present" if yes else "missing" if wire.complete else "unknown"
            ready = k in work.physical and interval and interval.reaches(i, t.time.t0_us+g(i), until)
            offered = any(e.record.group == i and e.record.state == "offered" and e.at_us <= until
                          for e in wire.offers[b])
            opened = any(e.record.work.binding == b and e.at_us <= until for e in work.opens[k])
            first = next((rr for rr, _ in own if rr.complete_us <= until), None)
            uncertain = False
            useful = validation = version = None
            for rr, val in own:
                j = rr.work.logical.index
                choice, intent = choices.get((0, j), (None, None))
                if rr.complete_us <= until and j >= i and (not choice or not intent):
                    uncertain = True
                if (rr.complete_us <= until and j >= i and choice and x in choice.layers
                        and intent and intent.version.basis == "actual"):
                    useful, validation, version = rr, val, intent.version
                    break
            # All raw reads up to the candidate must be reconciled. With a
            # broken inventory keep the observations in Receiver.positive.
            coverage = receiver.lookup(k, h, until)[3]
            if not coverage:
                first = None
                uncertain = True
            if uncertain:
                useful = validation = version = None
            other = next((rr for rr, _ in receiver.positive.get(k, ())
                          if rr.work.binding != b and rr.complete_us <= until), None)
            present = any(rr.work.logical == k and rr.complete_us <= until for rr, _ in own)
            current = "present" if present else "missing" if receiver.lookup(k, h, until)[3] else "unknown"
            actions = {e.record.action for e in controls if e.at_us <= until}
            cancelled = interval and interval.end and interval.end[0] <= until
            skipped = any(e.record.state == "skipped" and e.record.group == i and e.at_us <= until
                          for e in wire.offers[b])
            installed = interval and interval.start[0] <= until
            past = installed and (interval.lower.group, interval.lower.object) > (i, 0)
            censor = ("unknown" if uncertain else "none" if useful else "rejected" if "error" in actions else
                      "superseded" if "remove" in actions else "cancelled" if cancelled else
                      "skipped" if skipped else "no_group_left" if installed and
                      (interval.lower.group, interval.lower.object) > (t.spec.pictures-1, 0) else
                      "unknown" if current == "unknown" else "no_receipt")
            gate = getattr(work, "ingress", {}).get(k)
            end = getattr(work, "ends", {}).get((0, i))
            joined = work.joined.get((0, i))
            reason = ("validated" if present else "unknown" if current == "unknown" or not wire.complete else
                      "start_past" if past else "cancelled" if cancelled else "unavailable"
                      if not ready or not gate or gate.at_us > until else "unknown" if not end else
                      "join" if not joined or joined.at_us > until else
                      "transport" if offered else "unknown")
            yield c.AddResult(b, i, h, state(ready), state(offered), state(opened), current, first,
                              useful, validation, version, other, censor, reason)
