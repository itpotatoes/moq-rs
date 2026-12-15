"""Time operands are independent. A commit, read, poll and execution are distinct facts."""
from collections import defaultdict
from i2 import schema as c
from .choice import A1, J_US, Report, choose, compare, g, stamp
from .evidence import ref, horizon_times


def reverse_delay(send, read, anchor):
    if send is None or read is None:
        return None
    return send + 10_000 <= read <= anchor


def delta(end, start):
    return end-start if start is not None and end is not None else None


def lag_rows(i, due, anchor, reports, *, no_anchor=False, unavailable=(), actual=None):
    indexed = {r.commit.index: r.commit.order for r in reports}
    for lag in range(4):
        j = i-lag
        order = indexed.get(j)
        slack = delta(anchor.at_us, order.at_us) if anchor and order else None
        before = stamp(order) < stamp(anchor) if order and anchor else None
        late = bool(anchor and anchor.at_us > due+J_US)
        absent = j in unavailable
        eligible = (None if j < 0 else False if i < 3 or late or no_anchor or absent else before)
        winner = actual and actual.winner
        yield dict(lag=lag, applicable=j >= 0, startup=i < 3,
                   dated=(lag >= 3 and order.at_us <= due) if order else False if absent else None,
                   before_anchor=before, eligible=eligible, late_anchor=late,
                   won=(bool(winner and winner.index == j) if actual else None),
                   executed=(bool(actual.executed and winner and winner.index == j) if actual else None),
                   reason="NA" if j < 0 else "late_anchor" if late else "no_anchor" if no_anchor
                   else "unavailable" if absent else "unknown" if before is None
                   else "before" if before else "after",
                   slack_us=slack, tie=slack == 0 if slack is not None else None)


def check_order(t):
    groups = defaultdict(list)
    for e in t.by_ref.values():
        r = e.record
        order = r.start if isinstance(r, c.Poll) else getattr(r, "order", None)
        if not order or order.domain == "transport":
            continue
        if isinstance(r, (c.Intent, c.DecisionTrigger)):
            v = r.version.viewer
        elif isinstance(r, c.Control):
            v = r.reference.session.connection-1
        elif isinstance(r, c.GateInput):
            v = r.key.viewer
        elif isinstance(r, c.Publication):
            v = 0
        elif hasattr(r, "viewer"):
            v = r.viewer
        else:
            b = r.work.binding if hasattr(r, "work") else r.binding
            v = b.session.connection-1
        groups[order.domain, v].append((order, ref(e)))
    for e in t[c.Intent]:
        r = e.record
        if r.decision:
            groups[r.decision.domain, r.version.viewer].append((r.decision, ref(e)))
    for items in groups.values():
        items.sort(key=lambda x: x[0].seq)
        for (a, x), (b, y) in zip(items, items[1:]):
            t.check("order", a.seq < b.seq and a.at_us <= b.at_us, "linearization", x, y)


def first_reports(t, truth, rx, *, ordered=True):
    samples, first = {}, {}
    histories = {v: {"viewer": [], "relay": []} for v in truth}
    polls = defaultdict(list)
    for e in t[c.Poll]:
        p = e.record
        k = p.work.logical
        if k.media == "report" and p.stage == "Application":
            polls[k.viewer, k.index].append(p)
    for rows in polls.values():
        rows.sort(key=lambda p: stamp(p.start))
    for e in t[c.ReportSample]:
        r = e.record
        gen = t.resolve(r.generation, c.Generation)
        if not gen or r.viewer not in truth or r.index >= t.spec.pictures:
            t.check("history", None, "sample_generation", ref(e))
            continue
        k = gen.record.schedule.key
        if t.check("history", (k.viewer, k.media, k.index) == (r.viewer, "report", r.index)
                   and (r.viewer, r.index) not in samples and r.mask == truth[r.viewer][r.index]
                   and gen.record.schedule.t0_us == t.time.t0_us and gen.record.generated_us is not None and gen.at_us <= e.at_us
                   and gen.at_us >= t.time.t0_us+g(r.index), "sample_identity", ref(e)):
            samples[r.viewer, r.index] = e
    for e in sorted(t[c.ReportCommit], key=lambda e: stamp(e.record.order)):
        r = e.record
        v, j, domain = r.viewer, r.index, r.order.domain
        sample = samples.get((v, j))
        if not sample:
            t.check("history", None, "missing_sample", ref(e))
            continue
        s = sample.record
        if not t.check("history", s.valid and s.fifo == "committed" and s.generation == r.generation
                       and s.mask == r.mask and sample.at_us <= e.at_us, "commit_input", ref(e)):
            continue
        if domain == "viewer":
            # ReportSample is the local validated FIFO evidence. Validation is wire-only.
            valid = r.validation == ref(sample)
        else:
            key = c.OpportunityKey(t.attempt.slot.stable_id, v, "report", j)
            valid = any(rr.complete == r.receipt and val == r.validation
                        and t.by_ref[val].at_us <= e.at_us for rr, val in rx.positive.get(key, ()))
            valid &= (v, j, "viewer") in first
        if not t.check("history", True if valid else None, "commit_validation", ref(e)):
            continue
        if domain == "relay":
            rr = next(rr for rr, val in rx.positive[key] if val == r.validation)
            writes = polls[v, j]
            fifo = first[v, j, "viewer"].order
            cursor = 0
            chain = True
            for p in writes:
                chain &= (p.work == rr.work and p.stream == rr.stream and p.cursor_B == cursor
                          and p.start.at_us >= fifo.at_us and
                          (p.start.domain != "viewer" or p.start.seq > fifo.seq)
                          and p.start.at_us <= rr.complete_us)
                cursor += p.accepted_B
            if not t.check("history", chain and cursor == 32 if writes else None,
                           "report_submission", ref(e), r.receipt):
                continue
        prior = first.get((v, j, domain))
        if prior:
            t.check("duplicate", False, "duplicate_report", ref(e))
            t.check("history", prior == r.first, "first_commit", ref(e))
            continue
        rows = histories[v][domain]
        t.check("history", r.first is None and (not ordered or domain == "viewer" or j == len(rows)),
                "wire_gap", ref(e))
        first[v, j, domain] = commit = c.CommitRef(ref(e), j, r.order)
        rows.append(Report(commit, r.mask))
    failures = set()
    for e in t[c.ReportFailure]:
        f = e.record
        cause = t.by_ref.get(f.evidence)
        k = c.OpportunityKey(t.attempt.slot.stable_id, f.viewer, "report", f.index)
        if t.check("history", True if cause and cause.at_us <= e.at_us and
                   (getattr(getattr(cause.record, "work", None), "logical", None) == k or
                    isinstance(cause.record, c.ReportSample) and samples.get((f.viewer, f.index)) == cause
                    or f.stage != "send" and isinstance(cause.record, c.Entry) and cause.record.action == "terminal"
                    and cause.record.participant == f"v{f.viewer}") else None,
                   "failure_cause", ref(e)):
            failures.add((f.viewer, f.index))
    for v in truth:
        for j in range(t.spec.pictures):
            sample = samples.get((v, j))
            terminal = getattr(t, "terminal_us", {}).get(f"v{v}")
            if terminal is not None and t.time.t0_us+g(j) >= terminal:
                key = c.OpportunityKey(t.attempt.slot.stable_id, v, "report", j)
                t.check("history", not sample and not polls[v, j] and not rx.positive.get(key)
                        and (v, j, "viewer") not in first, "fifo_evidence")
                continue
            t.check("history", True if sample and (sample.record.fifo != "committed" or
                    (v, j, "viewer") in first) else None, "fifo_evidence", ref(sample) if sample else None)
            key = c.OpportunityKey(t.attempt.slot.stable_id, v, "report", j)
            if rx.positive.get(key):
                t.check("history", True if (v, j, "relay") in first else None,
                        "relay_evidence", rx.positive[key][0][1])
            elif (v, j, "viewer") in first:
                writes = polls[v, j]
                negative = rx.lookup(key, "D", t.time.drain_us)[0] == "missing"
                t.check("history", True if (v, j) in failures or writes and negative else None,
                        "report_disposition", ref(sample))
            if polls[v, j]:
                fifo = first.get((v, j, "viewer"))
                t.check("history", bool(fifo and fifo.order.at_us <= polls[v, j][0].start.at_us),
                        "fifo_order")
    return histories, samples, first


def anchor_fence(due, anchor, reports):
    return anchor.at_us != due or not any(r.commit.order.at_us == due
            and r.commit.order.seq > anchor.seq for r in reports)


def trigger_matches(expected, trigger, anchor_ref, due):
    return (trigger.site == expected.site and trigger.refresh == expected.refresh
            and trigger.cutoff == expected.cutoff and trigger.cutoff_us == expected.cutoff_us
            and trigger.scheduled_us == due and trigger.history == expected.history
            and trigger.anchor == (anchor_ref if expected.site == "anchor" else None)
            and (trigger.site == "anchor" or trigger.order.at_us > due)
            and (trigger.site != "missed_J" or trigger.order.at_us > due+J_US))


def intent_matches(choice, intent, occupied):
    return (intent.candidate == choice.candidate and intent.winner == choice.winner
            and intent.raw_mask == choice.mask and intent.layers == choice.layers
            and intent.reason == choice.reason and intent.occupied == occupied
            and intent.shadow_only == choice.shadow_only
            and (choice.shadow_only or intent.decision is not None))


class Decisions:
    def __init__(self, t, frames, truth, rx, ordered=True):
        self.choices, self.shadows, self.anchors, self.records = {}, {}, {}, {}
        self.t, self.rx = t, rx
        self.histories, self.samples, self.first = first_reports(t, truth, rx, ordered=ordered)
        self.timings = []
        self.known_history = not any(x.hook_id in ("w5_journal", "w5_history", "w5_order")
                                     for x in t.checks)
        # Missing future samples cannot affect a complete earlier FIFO
        # prefix. A gap inside the prefix, or a different history/order
        # defect, still withholds every dependent selection.
        prefix_only = not any(x.hook_id in ("w5_journal", "w5_history", "w5_order")
                              and x.witness != "fifo_evidence" for x in t.checks)
        t0, arm = t.time.t0_us, t.spec.arm
        if arm is None:
            t.check("decision", not t[c.Intent] and not t[c.DecisionTrigger], "pressure_selector")
            return
        for e in t[c.Anchor]:
            a = e.record
            v, i = a.viewer, a.picture
            key = c.OpportunityKey(t.attempt.slot.stable_id, None, "tick", 3*i)
            if not t.check("ingress", True if any(rr.complete == a.read and val == a.validated
                           and t.by_ref[val].at_us <= e.at_us for rr, val in rx.positive.get(key, ()))
                           else None, "anchor_read", ref(e)):
                continue
            if not t.check("order", v in self.histories and i < len(frames) and (v, i) not in self.anchors,
                           "second_anchor", ref(e)):
                continue
            self.anchors[v, i] = e
            t.check("order", anchor_fence(t0+g(i), a.order, self.histories[v]["relay"]),
                    "equal_g_fence", ref(e))
        for key in rx.positive:
            if key.viewer is None and key.media == "tick" and key.index % 3 == 0:
                for v in truth:
                    t.check("ingress", True if (v, key.index//3) in self.anchors else None,
                            "anchor_registration", rx.positive[key][0][1])
        for e in t[c.Intent]:
            ver = e.record.version
            t.check("decision", (ver.viewer, ver.picture) not in self.records
                    and ver.picture < t.spec.pictures, "one_version", ref(e))
            self.records[ver.viewer, ver.picture] = e
        used = set()
        versions = set()
        for v, hist in self.histories.items():
            previous = None
            prefix = prefix_only
            unavailable = {j for (viewer, j), e in self.samples.items()
                           if viewer == v and e.record.fifo != "committed" and self.known_history}
            for i, frame in enumerate(frames):
                due = t0+g(i)
                event = self.anchors.get((v, i))
                a = event.record.order if event else None
                key = c.OpportunityKey(t.attempt.slot.stable_id, None, "tick", 3*i)
                miss = (a.at_us > due+J_US if a else
                        rx.lookup(key, "deadline", due+J_US)[0] == "missing")
                sample = self.samples.get((v, i))
                prefix = bool(prefix and sample and (sample.record.fifo != "committed"
                              or (v, i, "viewer") in self.first))
                def derive(which):
                    if not (self.known_history or prefix) and not (v == 0 and which in (
                            c.Arm.FULL, c.Arm.ALLBASE, c.Arm.BLIND)):
                        return None
                    return choose(which, v, i, t0, frame, hist, a, no_anchor=miss, truth=truth[v][i])
                expected = derive(arm)
                row = self.records.get((v, i))
                actual = row.record if row else None
                trigger = t.resolve(actual.trigger, c.DecisionTrigger) if actual else None
                cut = getattr(t, "terminal_us", {}).get("relay")
                if cut is not None and due >= cut and not row and not event:
                    self.choices[v, i] = (None, None)
                elif not t.check("decision", True if expected and row and trigger else None,
                               "decision_evidence", ref(row) if row else None):
                    self.choices[v, i] = (None, None)
                else:
                    used.add(ref(trigger))
                    tr = trigger.record
                    serial = v, actual.version.version_seq
                    ok = (serial not in versions and tr.version == actual.version and trigger_matches(expected, tr,
                          ref(event) if event else None, due) and (tr.site != "anchor"
                          or a is not None and stamp(a) < stamp(tr.order)) and (not actual.decision or
                          stamp(tr.order) < stamp(actual.decision)))
                    if tr.site in ("scheduled", "viewer_fifo"):
                        ok &= t.check("order", previous is None or previous < stamp(tr.order),
                                      "snapshot_order", ref(trigger))
                        previous = stamp(actual.decision or tr.order)
                    versions.add(serial)
                    ok &= intent_matches(expected, actual, frame.occupied)
                    ok &= (actual.desired_names is not None) == (arm == c.Arm.SUB and v == 0)
                    t.check("decision", ok, "trigger_and_selection", ref(row), ref(trigger))
                    self.choices[v, i] = (expected, actual if ok else None)
                r, f = derive(c.Arm.RELAY), derive(c.Arm.FRESH)
                shadows = dict(R_shadow=r, F_shadow=f, freshness=compare(r, f))
                if v == 0 and arm in (c.Arm.SUB, c.Arm.L1):
                    local, relay = derive(c.Arm.SUB), derive(c.Arm.L1)
                    shadows.update(local_shadow=local, relay_shadow=relay, endpoint=compare(relay, local))
                self.shadows[v, i] = shadows
                self.timings.append(dict(viewer=v, picture=i,
                    anchor_read_us=t.by_ref[event.record.read].at_us if event else None,
                    anchor_validated_us=t.by_ref[event.record.validated].at_us if event else None,
                    anchor_us=a.at_us if a else None,
                    anchor_slip_us=delta(a.at_us, due) if a else None, no_anchor=miss,
                    lags=list(lag_rows(i, due, a, hist["relay"], no_anchor=miss,
                        unavailable=unavailable, actual=self.choices[v, i][1]))))
        t.check("decision", used == {ref(e) for e in t[c.DecisionTrigger]}, "orphan_trigger")

    def delays(self, polls, opens):
        t = self.t
        uses = defaultdict(list)
        for (v, i), (choice, intent) in self.choices.items():
            if choice and intent and choice.winner and not choice.shadow_only:
                uses[choice.winner.record].append((i, intent.executed, intent.decision.at_us,
                                                   opens.get((v, i)), choice.refresh))
        for v in self.histories:
            for j in range(t.spec.pictures):
                k = c.OpportunityKey(t.attempt.slot.stable_id, v, "report", j)
                due = t.time.t0_us+g(j)
                sample = self.samples.get((v, j))
                generation = t.by_ref[sample.record.generation].at_us if sample else None
                app = sorted((e.record for e in polls[k] if e.record.stage == "Application"),
                             key=lambda p: stamp(p.start))
                send = next((p.end_us for p in app if p.accepted_B), None)
                handoff = next((p.end_us for p in app if p.cursor_B+p.accepted_B == 32), None)
                receipts = self.rx.positive.get(k, ())
                read = receipts[0][0].complete_us if receipts else None
                validated = t.by_ref[receipts[0][1]].at_us if receipts else None
                fifo = self.first.get((v, j, "viewer"))
                queued = fifo.order.at_us if fifo else None
                for domain in ("viewer", "relay"):
                    first = self.first.get((v, j, domain))
                    at = first.order.at_us if first else None
                    cutoff = t.time.t0_us+g(j+3) if j+3 < t.spec.pictures else None
                    used = uses[first.record] if first else []
                    failures = [e.record.reason for e in t[c.ReportFailure]
                                if e.record.viewer == v and e.record.index == j]
                    status = ("tail" if cutoff is None else "available" if at is not None and at <= cutoff
                              else "late_commit" if at and read and read <= cutoff and domain == "relay"
                              else "late" if at else "terminal" if "terminal" in failures else "missing"
                              if failures or sample and sample.record.fifo != "committed" else "unknown")
                    if v == 0 and domain == "relay" and t.attempt.slot.arm is c.Arm.FRESH:
                        for i, executed, *_ in used:
                            if i == j:
                                a = self.anchors[v, i].at_us
                                t.check("propagation", reverse_delay(send, read, a), "fresh_self")
                    yield dict(viewer=v, j=j, domain=domain, due_us=due, sample_us=sample.at_us if sample else None,
                               generation_us=generation, slip_us=delta(generation, due), fifo_us=queued,
                               first_poll_us=app[0].start.at_us if app else None, send_us=send,
                               queue_us=delta(send, queued), handoff_us=handoff, read_us=read,
                               validation_us=validated, commit=first, send_read_us=delta(read, send) if send is None or read is None or read >= send else None,
                               send_commit_us=delta(at, send) if domain == "relay" else None,
                               offset_us=delta(at, due), dated_us=cutoff, dated=status, failures=failures,
                               fresh_earliest=max(3, j), uses=used,
                               freeze_age_us=[x[2]-due for x in used])
