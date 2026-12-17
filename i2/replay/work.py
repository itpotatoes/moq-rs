"""Physical work replay and all-potential-clone projection. No receipt-based authorization."""
from collections import defaultdict
from dataclasses import replace
from i2 import schema as c
from .choice import stamp, g, J_US, cyclic, track
from .evidence import ref, observation_scope, horizon_times


def repeated(admissions, polls):
    return (len(admissions) > 1 or len({e.record.work for e in admissions+polls}) > 1
            or sum(e.record.result == "acquired" for e in polls) > 1)


def obstruction(presence, stages):
    """None is an unresolved stage. Keep every independent negative flag."""
    flags = tuple(name for name, ok in stages if ok is False)
    first = None
    if presence == "missing":
        for name, ok in stages:
            if ok is not True:
                first = name if ok is False else "unknown"
                break
    return flags, first


def account_charges(t):
    active, acquired, peaks = {}, set(), defaultdict(int)
    live = defaultdict(int)
    for e in sorted(t[c.Charge], key=lambda e: stamp(e.record.order)):
        r = e.record
        key = e.header.role, r.resource, r.charge_id
        group = key[:2]
        pair = r.work, r.bytes_B
        if r.action == "acquire":
            t.check("charge", key not in acquired, "reacquired", ref(e))
            acquired.add(key)
            active[key] = pair
            live[group] += r.bytes_B
            peaks[group] = max(peaks[group], live[group])
        else:
            t.check("charge", active.pop(key, None) == pair, "unbalanced_release", ref(e))
            live[group] -= r.bytes_B
    t.check("leak", not active, "live_charge")
    return dict(peaks)


class Work:
    def __init__(self, t, planned, wire, decisions, rx, certified=None):
        self.certified = certified or {}
        self.trace, self.wire, self.rx, self.decisions = t, wire, rx, decisions
        self.opens, self.admissions, self.polls, self.charges = (defaultdict(list) for _ in range(4))
        self.joined, self.ingress, self.catalogue = {}, {}, {}
        self.first_open, self.physical = {}, {}
        self.effective = {}
        self.peaks = account_charges(t)
        pressure = t.spec.fixture is c.Fixture.PRESSURE
        for e in t[c.CatalogueCommit]:
            r = e.record
            due = t.time.t0_us+g(r.picture)
            t.check("join", wire.sub and r.scheduled_us == due and e.at_us > due and
                    r.picture not in self.catalogue, "catalogue_commit", ref(e))
            self.catalogue[r.picture] = e
        for e in t[c.Join]:
            r = e.record
            if r.state == "pending":
                continue
            k = r.viewer, r.picture
            j = t.time.t0_us+g(r.picture)+J_US
            anchor = decisions.anchors.get(k)
            decision = (self.catalogue.get(k[1]) if k[0] == 0 and wire.sub
                        else decisions.records.get(k))
            ready = anchor and decision and decision.at_us <= j and anchor.at_us <= j
            cancelled = r.state == "cancelled"
            justified = ref(e) in self.certified.get("join_cancel", ())
            ok = (r.bound_us == j and k not in self.joined and
                  (justified if cancelled else bool(ready) == (r.state == "activated")))
            if r.state == "activated":
                prerequisite = (decision.record.order if decision and isinstance(decision.record, c.CatalogueCommit)
                                else decision.record.decision if decision else None)
                ok = (ok and ready and prerequisite and r.anchor == ref(anchor) and r.decision_or_catalogue == ref(decision)
                      and stamp(anchor.record.order) < stamp(r.order)
                      and stamp(prerequisite) < stamp(r.order))
            t.check("join", bool(ok), "activation", ref(e))
            self.joined[k] = e if r.state == "activated" and ok else None
        for k, (choice, actual) in decisions.choices.items():
            v, i = k
            sub = wire.sub and v == 0
            cut = getattr(t, "terminal_us", {}).get("relay")
            if cut is not None and t.time.t0_us+g(i) >= cut and k not in self.joined and not actual:
                continue
            t.check("join", True if k in self.joined else None, "missing_join")
            if sub:
                t.check("join", True if i in self.catalogue else None, "missing_catalogue")
            elif actual:
                t.check("join", actual.executed == bool(self.joined.get(k)), "execution", actual.trigger)
        self.ends = {(e.record.viewer, e.record.picture): e for e in t[c.Join]
                     if e.record.state != "pending"}
        negatives, negative_keys = set(), {}
        terminals = defaultdict(list)
        for raw in t[c.RawIO]:
            terminals[raw.record.raw].append(raw)
        completed = {event.record.raw for event in t[c.ReceiveComplete]}
        for e in t[c.GateInput]:
            r = e.record
            upstream = replace(r.key, viewer=None)
            ok = any(val == r.validation and t.by_ref[val].at_us <= e.at_us
                     for _, val in rx.positive.get(upstream, ()))
            if not r.valid:
                terminal = t.resolve(r.validation, c.RawIO)
                if terminal is None:
                    t.check("ingress", False if t.resolve(r.validation, c.Validation) else None,
                            "validated_gate", ref(e))
                    continue
                end = terminal.record
                chain = sorted(terminals[end.raw], key=lambda a: a.record.io_seq)
                valid = (end.action in ("reset", "abort", "eof")
                         and (end.action, end.result) in {("reset","drain"), ("abort","drain"),
                            ("abort","read_error"), ("eof","fin")}
                         and end.raw.direction == "source_to_relay" and end.raw.session.connection == 0
                         and end.raw not in completed and not rx.positive.get(upstream)
                         and r.key in planned and r.key.media == "visual"
                         and negative_keys.get(end.raw, upstream) == upstream
                         and (end.result != "drain" or terminal.at_us > t.time.drain_us)
                         and chain[0].record.io_seq == 1 and chain[0].record.cursor_B == 0
                         and all(a.record.action not in ("abort", "reset", "eof") for a in chain[:-1])
                         and all(not a.record.binding or
                                 (a.record.binding.session == end.raw.session and
                                  a.record.binding.data_direction == end.raw.direction and
                                  a.record.binding.track == track(r.key.tier)) for a in chain)
                         and terminal.at_us <= e.at_us and chain[-1] == terminal
                         and all(a.record.cursor_B+a.record.length_B == b.record.cursor_B
                                 and a.record.io_seq+1 == b.record.io_seq and a.at_us <= b.at_us
                                 for a,b in zip(chain,chain[1:]))
                         and r.key not in negatives and r.key not in self.ingress)
                if t.check("ingress", valid, "validated_gate", ref(e), r.validation):
                    negatives.add(r.key)
                    negative_keys[end.raw] = upstream
                continue
            if t.check("ingress", r.valid and ok and r.key not in negatives and r.key not in self.ingress, "validated_gate", ref(e)):
                self.ingress[r.key] = e
        for cls, store in ((c.Admission, self.admissions), (c.Poll, self.polls), (c.Charge, self.charges)):
            for e in t[cls]:
                w = e.record.work
                t.check("identity", w.logical in planned and w.binding in wire.bindings, "orphan_work", ref(e))
                store[w.logical].append(e)
        self.streams = {}
        for k in planned:
            rows, polls, charges = self.admissions[k], self.polls[k], self.charges[k]
            polls.sort(key=lambda e: stamp(e.record.start))
            t.check("duplicate", not repeated(rows, polls), "reentry_work", *(ref(e) for e in rows))
            visual = k.media == "visual"
            gated = visual and k.viewer is not None and not pressure
            dynamic = gated and wire.sub and k.viewer == 0
            pair = k.viewer, k.index
            choice, actual = decisions.choices.get(pair, (None, None))
            gate, join = self.ingress.get(k), self.joined.get(pair)
            due = horizon_times(t.time, k)["deadline"]-J_US
            drain = t.time.drain_us
            if gated and not dynamic and choice and (choice.shadow_only or k.tier not in choice.layers):
                t.check("permission", not (rows or polls or charges or rx.positive.get(k)),
                        "suppression_leak")
            cancellable = t.spec.fixture == c.Fixture.LIFE_B and k.viewer == 1
            permissions = {}
            upstream = rx.positive.get(replace(k, viewer=None), ()) if gated else ()
            if upstream and join and (dynamic or choice and k.tier in choice.layers):
                t.check("ingress", True if gate else None, "missing_gate_input", upstream[0][1])
            if gated and join and gate:
                start = max((due, 0), stamp(gate.record.order), stamp(join.record.order))
                if dynamic:
                    for interval in wire.by_layer[k.tier]:
                        when = max(start, interval.start)
                        if interval.reaches(k.index, due, drain) and when[0] <= drain and (
                                not interval.end or when < interval.end):
                            permissions[interval.install] = when
                elif (choice and actual and k.tier in choice.layers and start[0] <= drain
                      and not (cancellable and ref(gate) in self.certified.get("closed_gate", ()))):
                    permissions[None] = start
            if dynamic:
                for interval in wire.by_layer[k.tier]:
                    eligible = [e for e in wire.offers[interval.binding]
                                if e.record.group == k.index and e.record.state == "eligible"]
                    ready = permissions.get(interval.install)
                    t.check("range", len(eligible) == int(ready is not None) and
                            all(ready < stamp(e.record.order) for e in eligible),
                            "group_offer", *map(ref, eligible))
            if gated:
                t.check("admission", True if permissions.keys() <= {e.record.install for e in rows}
                        else None, "first_ready")
            for e in rows:
                r = e.record
                if gated:
                    ok = (r.install in permissions and r.join == ref(join) and r.validation == gate.record.validation
                          and r.order.domain == "relay" and stamp(r.order) > permissions[r.install] and e.at_us <= drain)
                    if cancellable and ref(e) in self.certified.get("closed_admission", ()):
                        ok = False
                    if dynamic:
                        interval = wire.intervals.get(r.work.binding)
                        ok = (ok and interval and interval.install == r.install and
                              interval.permits(k.index, due, drain, r.order))
                    t.check("admission", bool(ok), "authorized_admission", ref(e))
            self._polls(k, polls, rows, due, planned[k], dynamic)
            if k in negatives:
                t.check("ingress", not (rows or polls or charges or rx.positive.get(k)), "validated_gate")
            if visual:
                waiting = sorted((e.record for e in charges if e.record.resource == "waiting"),
                                 key=lambda a: stamp(a.order))
                if waiting:
                    end = self.ends.get(pair)
                    valid = (len(waiting) == 2 and waiting[0].action == "acquire"
                             and waiting[1].action == "release" and waiting[0].work == waiting[1].work
                             and waiting[0].charge_id == waiting[1].charge_id
                             and waiting[0].bytes_B == waiting[1].bytes_B == planned[k]
                             and waiting[0].order.at_us <= due+J_US and end is not None
                             and stamp(waiting[0].order) < stamp(end.record.order) < stamp(waiting[1].order)
                             and (end.record.state != "missed_J" or
                                  end.at_us > due+J_US and not rows and not polls))
                    t.check("charge", valid, "unbalanced_release", *map(ref, charges))
                attempts = {e.record.work for e in rows+polls+charges
                            if getattr(e.record, "resource", None) != "waiting"}
                for attempt in attempts:
                    admitted = [a for a in rows if a.record.work == attempt]
                    writes = [p for p in polls if p.record.work == attempt]
                    owned = [e for e in charges if e.record.work == attempt and e.record.resource == "writer"]
                    acquire = [e for e in owned if e.record.action == "acquire"]
                    release = [e for e in owned if e.record.action == "release"]
                    live = (len(acquire) == len(release) == 1 and
                            acquire[0].record.bytes_B == release[0].record.bytes_B == planned[k] and
                            acquire[0].header.role == release[0].header.role and
                            acquire[0].record.charge_id == release[0].record.charge_id and
                            stamp(acquire[0].record.order) < stamp(release[0].record.order) and
                            all(acquire[0].record.order.domain == p.record.start.domain ==
                                release[0].record.order.domain and
                                stamp(acquire[0].record.order) < stamp(p.record.start)
                                < stamp(release[0].record.order) and p.at_us <= release[0].at_us
                                for p in writes))
                    reservations = [e.record for e in charges if e.record.work == attempt
                                    and e.record.resource == "sub_job"]
                    fence = wire.fences.get(attempt.binding) if dynamic else None
                    # A SUB reservation encloses the writer, including disposal.
                    # A queued cancellation releases at the fence. A dequeued
                    # lease can be dropped later without ever claiming a writer.
                    reserved = (len(admitted) == 1 and len(reservations) == 2 and
                                [r.action for r in reservations] == ["acquire", "release"] and
                                reservations[0].charge_id == reservations[1].charge_id and
                                reservations[0].bytes_B == reservations[1].bytes_B == planned[k] and
                                all(r.order.domain == "relay" for r in reservations) and
                                stamp(admitted[0].record.order) < stamp(reservations[0].order)
                                < stamp(reservations[1].order))
                    if dynamic and owned:
                        live = (live and reserved and
                                stamp(reservations[0].order) < stamp(acquire[0].record.order) and
                                stamp(release[0].record.order) < stamp(reservations[1].order))
                    cancelled = (fence and reserved and stamp(reservations[0].order)
                                 < stamp(fence.record.order) < stamp(reservations[1].order))
                    unclaimed = (admitted and not writes and not owned and (cancelled if dynamic else
                                 ref(admitted[0]) in self.certified.get("cancel_before_open", ())))
                    t.check("charge", live if owned else True if unclaimed else None,
                            "physical_charges", *map(ref, owned))
                    t.check("permission", True if admitted and (writes or unclaimed or
                            ref(admitted[0]) in self.certified.get("cancel_before_open", ())) else None,
                            "job_inventory", *map(ref, admitted))
            if visual and gated and (polls or rows) and gate is None:
                t.check("ingress", None, "missing_ingress")
            if gated and self.opens[k]:
                at = self.opens[k][0].at_us
                self.first_open[pair] = min(self.first_open.get(pair, at), at)
            for rr, val in rx.positive.get(k, ()):
                accepted = sum(e.record.accepted_B for e in polls
                               if e.record.stage == "Application" and e.record.work == rr.work
                               and e.record.stream == rr.stream and e.record.start.at_us <= rr.complete_us)
                t.check("permission", True if accepted == planned[k] else None, "unexplained_receipt", val)
            self.physical[k] = dict(admissions=tuple(map(ref, rows)), opens=tuple(map(ref, self.opens[k])),
                polls=tuple(map(ref, polls)), charges=tuple(map(ref, charges)), ready=permissions,
                first_open_us=self.opens[k][0].at_us if self.opens[k] else None,
                first_prefix_us=next((e.at_us for e in polls if e.record.stage == "Prefix"
                                      and e.record.accepted_B), None),
                first_application_us=next((e.at_us for e in polls if e.record.stage == "Application"
                                           and e.record.accepted_B), None),
                accepted_B=sum(e.record.accepted_B for e in polls if e.record.stage == "Application"),
                racing_B=sum(e.record.racing_B for e in polls),
                tail_B=sum(e.record.accepted_B for e in polls if e.at_us > drain),
                resets=sum(e.record.stage == "Reset" for e in polls))
        self._earliest()
        self._fifo_streams()

    def _fifo_streams(self):
        # A tick/report stream carries successive objects in the same binding.
        # A terminal is final even if the next poll has a new logical key.
        by_stream = defaultdict(list)
        for key, polls in self.polls.items():
            if key.media != "visual":
                for e in polls:
                    p = e.record
                    by_stream[p.work.binding].append(e)
        for events in by_stream.values():
            previous = stream = None
            for e in sorted(events, key=lambda x: stamp(x.record.start)):
                p = e.record
                if p.stage == "Open":
                    self.trace.check("permission", stream is None and p.work.logical.index == 0,
                                     "fifo_open", ref(e))
                    if p.result == "acquired":
                        stream = p.stream
                else:
                    self.trace.check("permission", stream is not None and stream == p.stream,
                                     "fifo_binding", ref(e))
                if previous:
                    self.trace.check("permission", previous.result not in (
                        "reset", "cancelled", "error", "finished") and
                        previous.work.logical.index <= p.work.logical.index and
                        previous.end_us <= p.start.at_us, "fifo_stream", ref(e))
                previous = p

    def _earliest(self):
        # Admission belongs to the first ready transition. A later gate transition
        # in the same serialized viewer before that admission is a missed wake.
        from bisect import bisect_right
        transitions = defaultdict(list)
        for e in (*self.ingress.values(), *self.joined.values()):
            if e:
                v = e.record.key.viewer if isinstance(e.record, c.GateInput) else e.record.viewer
                transitions[v].append(stamp(e.record.order))
        transitions[0].extend(stamp(e.record.order) for e in
                              (*self.wire.installs.values(), *self.wire.fences.values()))
        for rows in transitions.values():
            rows.sort()
        from i1.common import digest
        spans = {e.record.evidence: e.record for e in self.trace[c.Sample]
                 if e.producer == "W4" and e.record.series == "writer" and e.record.valid}
        cohorts = defaultdict(list)
        for k, rows in self.admissions.items():
            for e in rows:
                ready = self.physical.get(k, {}).get("ready", {}).get(e.record.install)
                if ready:
                    if self.wire.sub and k.viewer == 0:
                        cohorts[k.index, ready].append(e)
                    seq = transitions[k.viewer]
                    pos = bisect_right(seq, ready)
                    # Distinct clocks require W2/W3 proof that the lock was not
                    # released between readiness and dispatch. No elapsed-time tolerance.
                    span = spans.get(c.Ref("dispatch."+e.header.role, e.seq))
                    locked = (span and span.connection == k.viewer+1 and span.scheduled_us == ready[0]
                              and span.inventory_sha256 == digest(c.Order(*ready, "relay").dumps()))
                    same_transition = (e.at_us == ready[0] or locked or
                                       ref(e) in self.certified.get("first_transition", ()))
                    next_event = pos == len(seq) or stamp(e.record.order) < seq[pos]
                    proved = (True if same_transition else None) if next_event else False
                    self.trace.check("admission", proved,
                                     "delayed_admission", ref(e))

        for (i, _), rows in cohorts.items():
            if len(rows) < 2:
                continue
            rows.sort(key=lambda e: stamp(e.record.order))
            tiers = tuple(e.record.work.logical.tier for e in rows)
            self.trace.check("admission", tiers == cyclic(i, tiers), "authorized_admission", *map(ref, rows))
            for stage in ("eligible", "offered"):
                offers = [x for e in rows for x in self.wire.offers[e.record.work.binding]
                          if x.record.group == i and x.record.state == stage]
                offers.sort(key=lambda e: stamp(e.record.order))
                self.trace.check("range", [e.record.binding for e in offers] ==
                                 [e.record.work.binding for e in rows], "group_offer", *map(ref, offers))

    def _polls(self, k, polls, admissions, due, size, dynamic):
        t, drain = self.trace, self.trace.time.drain_us
        cursor, stream = defaultdict(int), {}
        closed, prefixed = set(), set()
        last_end = {}
        for e in polls:
            p, w = e.record, e.record.work
            b = w.binding
            disposal = p.stage in ("Reset", "Finish") and not p.offered_B and not p.accepted_B
            ok = (disposal or p.start.at_us <= drain) and p.crosses_D == (p.start.at_us <= drain < p.end_us)
            ok &= w not in closed and p.start.at_us >= last_end.get(w, 0)
            last_end[w] = p.end_us
            if p.stage == "Open":
                ok &= p.result in ("pending", "acquired", "cancelled", "error")
            elif p.stage == "Reset":
                ok &= p.result in ("reset", "cancelled", "error") and not p.accepted_B
            elif p.stage == "Finish":
                ok &= p.result in ("finished", "pending", "cancelled", "error", "reset")
                if p.result == "finished":
                    ok &= cursor[w] == size
            else:
                ok &= p.result in ("progress", "pending", "cancelled", "error", "reset")
                ok &= not p.accepted_B or p.result == "progress" or bool(p.racing_B)
            if p.result in ("cancelled", "reset", "error", "finished"):
                closed.add(w)
            if k.media == "visual":
                ok &= p.start.at_us >= due and any(a.record.work == w and
                        stamp(a.record.order) < stamp(p.start) for a in admissions)
            if dynamic and not disposal:
                interval = self.wire.intervals.get(b)
                ok &= bool(interval and interval.permits(k.index, due, drain, p.start))
            if p.stage == "Open":
                ok &= w not in stream
                if p.result == "acquired":
                    self.opens[k].append(e)
                    stream[w] = p.stream
                    raw = b.session, b.data_direction, p.stream
                    owner = w if k.media == "visual" else b
                    ok &= self.streams.setdefault(raw, owner) == owner
            elif k.media == "visual":
                ok &= stream.get(w) == p.stream
                if p.stage == "Prefix":
                    ok &= not cursor[w]
                    if p.accepted_B:
                        prefixed.add(w)
                if p.stage in ("Application", "Framing"):
                    ok &= w in prefixed
            elif p.stream is not None:
                raw = b.session, b.data_direction, p.stream
                ok &= self.streams.setdefault(raw, b) == b and stream.setdefault(w, p.stream) == p.stream
            if p.stage == "Application":
                ok &= (p.cursor_B == cursor[w] and p.cursor_B+p.offered_B <= size
                       and p.offered_B > 0 and p.start.at_us >= due)
                cursor[w] += p.accepted_B
            t.check("permission", ok, "poll_permission", ref(e))
        t.check("duplicate", sum(cursor.values()) <= size, "full_copy")

    def proofs(self, planned):
        t = self.trace
        for k in planned:
            pair = k.viewer, k.index
            choice, actual = self.decisions.choices.get(pair, (None, None))
            dynamic = self.wire.sub and k.viewer == 0
            gated = k.media == "visual" and k.viewer is not None and t.spec.arm is not None
            for h, until in horizon_times(t.time, k).items():
                presence, receipt, validation, coverage = self.rx.lookup(k, h, until)
                stages = []
                if gated:
                    if dynamic:
                        witnesses = self.wire.effective(k, until)
                        self.effective[k, h] = witnesses
                        stages.append(("wire_reachability", None if witnesses is None else bool(witnesses)))
                    elif not choice or not choice.shadow_only:
                        stages.append(("selection", k.tier in choice.layers if actual else None))
                    ingress = self.rx.lookup(replace(k, viewer=None), h, until)[0]
                    stages.extend([("ingress", None if ingress == "unknown" else ingress == "present"),
                                   ("join", None if pair not in self.joined else bool(self.joined[pair])),
                                   ("admission", True if any(e.at_us <= until for e in self.admissions[k])
                                    else False if self.wire.complete else None)])
                d = self.rx.lookup(k, "D", t.time.drain_us)[0]
                stages.extend([("transport", None if d == "unknown" else d == "present"),
                               ("late_receipt", None if presence == "unknown" else presence == "present")])
                flags, first = obstruction(presence, stages)
                if dynamic and gated and actual and choice:
                    if presence == "present" and k.tier not in choice.layers:
                        flags += ("out_of_intent",)
                    if witnesses and presence == "missing":
                        flags += ("covered_miss",)
                yield c.Proof(k, h, presence, receipt, validation, coverage,
                              observation_scope(k, h, until),
                              actual.version if actual and gated else None,
                              bool(actual and gated and actual.shadow_only), flags, first)
