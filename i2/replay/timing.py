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


def lag_rows(i, due, anchor, reports):
    indexed = {r.commit.index: r.commit.order for r in reports}
    for lag in range(4):
        j = i-lag
        order = indexed.get(j)
        slack = delta(anchor.at_us, order.at_us) if anchor and order else None
        yield dict(lag=lag, applicable=j >= 0, startup=i < 3,
                   dated=bool(order and lag >= 3 and order.at_us <= due),
                   eligible=bool(order and anchor and stamp(order) < stamp(anchor)),
                   reason="NA" if j < 0 else "no_anchor" if not anchor else "unavailable"
                   if not order else "before" if stamp(order) < stamp(anchor) else "after",
                   slack_us=slack, tie=slack == 0)


def check_order(t):
    groups = defaultdict(list)
    for e in t.by_ref.values():
        r = e.record
        order = r.start if isinstance(r, c.Poll) else getattr(r, "order", None)
        if not order or order.domain == "transport":
            continue
        if isinstance(r, (c.Intent, c.DecisionTrigger)):
            v = r.version.viewer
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
    for e in t[c.ReportSample]:
        r = e.record
        gen = t.resolve(r.generation, c.Generation)
        if not gen or r.viewer not in truth or r.index >= t.spec.pictures:
            t.check("history", None, "sample_generation", ref(e))
            continue
        k = gen.record.schedule.key
        if t.check("history", (k.viewer, k.media, k.index) == (r.viewer, "report", r.index)
                   and (r.viewer, r.index) not in samples and r.mask == truth[r.viewer][r.index]
                   and gen.record.generated_us is not None and gen.at_us <= e.at_us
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
    for v in truth:
        for j in range(t.spec.pictures):
            sample = samples.get((v, j))
            t.check("history", True if sample and (sample.record.fifo != "committed" or
                    (v, j, "viewer") in first) else None, "fifo_evidence", ref(sample) if sample else None)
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
            t.check("order", (v, i) not in self.anchors, "second_anchor", ref(e))
            self.anchors[v, i] = e
            t.check("order", anchor_fence(t0+g(i), a.order, self.histories[v]["relay"]),
                    "equal_g_fence", ref(e))
        for e in t[c.Intent]:
            ver = e.record.version
            t.check("decision", (ver.viewer, ver.picture) not in self.records
                    and ver.picture < t.spec.pictures, "one_version", ref(e))
            self.records[ver.viewer, ver.picture] = e
        used = set()
        versions = set()
        for v, hist in self.histories.items():
            for i, frame in enumerate(frames):
                due = t0+g(i)
                event = self.anchors.get((v, i))
                a = event.record.order if event else None
                key = c.OpportunityKey(t.attempt.slot.stable_id, None, "tick", 3*i)
                miss = (a.at_us > due+J_US if a else
                        rx.lookup(key, "deadline", due+J_US)[0] == "missing")
                def derive(which):
                    if not self.known_history and not (v == 0 and which in (
                            c.Arm.FULL, c.Arm.ALLBASE, c.Arm.BLIND)):
                        return None
                    return choose(which, v, i, t0, frame, hist, a, no_anchor=miss, truth=truth[v][i])
                expected = derive(arm)
                row = self.records.get((v, i))
                actual = row.record if row else None
                trigger = t.resolve(actual.trigger, c.DecisionTrigger) if actual else None
                if not t.check("decision", True if expected and row and trigger else None,
                               "decision_evidence", ref(row) if row else None):
                    self.choices[v, i] = (None, None)
                else:
                    used.add(ref(trigger))
                    tr = trigger.record
                    serial = v, actual.version.version_seq
                    ok = (serial not in versions and tr.version == actual.version and trigger_matches(expected, tr,
                          ref(event) if event else None, due) and (tr.site != "anchor"
                          or stamp(a) < stamp(tr.order)) and (not actual.decision or
                          stamp(tr.order) < stamp(actual.decision)))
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
                    lags=list(lag_rows(i, due, a, hist["relay"]))))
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
                               validation_us=validated, commit=first, send_read_us=delta(read, send),
                               send_commit_us=delta(at, send) if domain == "relay" else None,
                               offset_us=delta(at, due), dated_us=cutoff, dated=status, failures=failures,
                               fresh_earliest=max(3, j), uses=used,
                               freeze_age_us=[x[2]-(generation or due) if generation is not None else None
                                              for x in used])
