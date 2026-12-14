from collections import defaultdict
from dataclasses import replace
from types import SimpleNamespace
import unittest

from i2 import schema as c
from i2.replay import Decisions, Work
from i2.replay.choice import Frame, choose, g
from i2.replay.evidence import ref
from i2.replay.sub import Interval, Wire, add_results, transitions
from i2.replay.timing import first_reports, check_order
from i2.tests.replay.support import Events, T, RUN, SESSION, binding, control


class Joined(unittest.TestCase):
    def test_history(self):
        f = Events(c.Arm.FRESH)
        k = c.OpportunityKey(f.slot, 0, "report", 0)
        s = c.Schedule(k, T, 0, T, 1, T+150000)
        gen = f.emit(c.Generation(s, T, "ok"), T)
        sample = f.emit(c.ReportSample(0, 0, 7, gen, True, "committed"), T)
        local = f.emit(c.ReportCommit(0, 0, 7, gen, None, sample, c.Order(T, 1, "viewer"), None))
        b = binding(66, "view.v0")
        w = c.PhysicalKey(k, b, 1, c.Location(0, 0))
        raw = c.RawStream(SESSION, "viewer_to_relay", 7)
        due = T+g(3)
        f.emit(c.Poll(w, "Application", 7, c.Order(T+1, 2, "viewer"), T+2, 0, 32, 32,
                      "progress", False, 0), T+2)
        read = f.emit(c.RawIO(raw, 1, "payload", 0, 32, b, "ok"), due)
        receipt = f.emit(c.ReceiveComplete(raw, w.location, read, due, 32), due)
        rr = c.ReceiptRef(w, 7, receipt, due)
        val = f.emit(c.Validation(rr, True, "ok", due), due)
        relay = f.emit(c.ReportCommit(0, 0, 7, gen, receipt, val, c.Order(due, 1, "relay"), None))
        rx = SimpleNamespace(positive={k: [(rr, val)]}, lookup=lambda *args: ("unknown",))
        def inspect():
            t = f.trace()
            t.spec = SimpleNamespace(pictures=1)
            check_order(t)
            histories, _, first = first_reports(t, {0: (7,)}, rx)
            return t, histories, first
        t, histories, first = inspect()
        self.assertFalse(t.checks)
        self.assertEqual(first[0, 0, "viewer"].record, local)
        self.assertEqual(first[0, 0, "relay"].record, relay)
        f.emit(c.ReportCommit(0, 0, 7, gen, receipt, val, c.Order(due+1, 2, "relay"),
                              first[0, 0, "relay"]))
        t, histories, _ = inspect()
        self.assertEqual(len(histories[0]["relay"]), 1)
        self.assertIn("duplicate_report", [x.witness for x in t.checks])
        f.rows[-1] = replace(f.rows[-1], record=replace(f.rows[-1].record, first=None,
                            order=c.Order(due+1, 1, "relay")))
        self.assertIn("linearization", [x.witness for x in inspect()[0].checks])
        rx.positive.clear()
        self.assertFalse(inspect()[1][0]["relay"])

    def test_dispatch(self):
        for arm in c.Arm:
            f = Events(arm)
            frame = Frame({13: 44, 14: 44}, {6: 400})
            k = c.OpportunityKey(f.slot, None, "tick", 0)
            b = c.Incarnation(c.Session(RUN, 0, 1, 9), "relay_to_source", "source_to_relay",
                              1, 1, 1, "tick")
            raw = c.RawStream(b.session, b.data_direction, 4)
            at = T+100
            rr = f.emit(c.RawIO(raw, 1, "payload", 0, 208, b, "ok"), at)
            read = f.emit(c.ReceiveComplete(raw, c.Location(0, 0), rr, at, 208), at)
            receipt = c.ReceiptRef(c.PhysicalKey(k, b, 1, c.Location(0, 0)), 4, read, at)
            valid = f.emit(c.Validation(receipt, True, "ok", at), at)
            truth = {v: (7,) for v in range(3)}
            for v in truth:
                s = c.Schedule(c.OpportunityKey(f.slot, v, "report", 0), T, 0, T, 1, T+150000)
                gen = f.emit(c.Generation(s, T, "ok"), T)
                f.emit(c.ReportSample(v, 0, 7, gen, True, "terminal"), T)
                a = c.Order(at+v, 1, "relay")
                anchor = f.emit(c.Anchor(v, 0, read, valid, a))
                dynamic = arm == c.Arm.SUB and v == 0
                domain = "viewer" if dynamic else "relay"
                anchored = arm in (c.Arm.RELAY, c.Arm.FRESH)
                use = (c.Use.R if arm == c.Arm.RELAY else c.Use.F if arm == c.Arm.FRESH else
                       c.Use.LOCAL if dynamic else c.Use.IGNORE if not v and arm in (
                           c.Arm.FULL, c.Arm.BLIND, c.Arm.ALLBASE) else c.Use.RELAY)
                site = "viewer_fifo" if dynamic else "anchor" if anchored else "scheduled"
                reason = arm.value if not v and arm in (c.Arm.FULL, c.Arm.ALLBASE) else "startup"
                version = c.IntentVersion(RUN, v, 0, 1, "actual")
                from i1.common import digest
                history = None if use == c.Use.IGNORE else c.History(0, digest(b"[]\n"), (0,)*14)
                tr = f.emit(c.DecisionTrigger(version, site, c.Order(at+v, 2, domain), T, 0, use,
                            at+v if use == c.Use.F else T, anchor if anchored else None, history))
                f.emit(c.Intent(version, tr, None, None, None, 64, (13, 14), reason,
                       c.Order(at+v, 3, domain), True, False, (13, 14) if dynamic else None), at+v)
            t = f.trace()
            t.spec = SimpleNamespace(arm=arm, pictures=1)
            check_order(t)
            rx = SimpleNamespace(positive={k: [(receipt, valid)]})
            d = Decisions(t, [frame], truth, rx)
            self.assertFalse(t.checks, arm)
            self.assertEqual(len(d.choices), 3)
            self.assertEqual(d.timings[2]["anchor_slip_us"], 102)
            self.assertTrue(all(r[0].layers == (13, 14) for r in d.choices.values()))
            self.assertEqual(len(list(d.delays(defaultdict(list), {}))), 6)

    def test_physical(self):
        for case in ("good", "wrong", "cross", "after", "suppressed", "missing"):
            f = Events(c.Arm.FULL)
            k = c.OpportunityKey(f.slot, 0, "visual", 0, 13)
            b = binding(26)
            w = c.PhysicalKey(k, b, 1, c.Location(0, 0))
            frame = Frame({13: 64, 14: 64}, {6: 1})
            expected = choose(c.Arm.FULL, 0, 0, T, frame, {})
            if case == "suppressed":
                expected = replace(expected, layers=())
            version = c.IntentVersion(RUN, 0, 0, 1, "actual")
            def order(n):
                return c.Order(T+n, n, "relay")
            a = f.emit(c.Anchor(0, 0, c.Ref("source", 1), c.Ref("source", 2), order(1)))
            tr = f.emit(c.DecisionTrigger(version, "scheduled", order(2), T, 0, c.Use.IGNORE,
                                         T, None, None))
            intent = c.Intent(version, tr, None, None, None, 64, expected.layers, "FULL",
                              order(3), True, False, None)
            decision = f.emit(intent, T+3)
            joined = f.emit(c.Join(0, 0, a, decision, "activated", order(4), T+150000))
            evidence = c.Ref("fixture", 1)
            f.emit(c.GateInput(k, evidence, order(5), True))
            if case != "missing":
                f.emit(c.Admission(w, None, tr if case == "wrong" else joined, evidence, c.Order(T+5, 6, "relay")))
            f.emit(c.Charge(w, "writer", 1, "acquire", 64, order(7)))
            f.emit(c.Poll(w, "Open", 7, order(8), T+8, 0, 0, 0, "acquired", False, 0), T+8)
            f.emit(c.Poll(w, "Prefix", 7, order(9), T+9, 0, 10, 10, "progress", False, 0), T+9)
            d = f.time.drain_us
            start = d+1 if case == "after" else d if case == "cross" else T+10
            f.emit(c.Poll(w, "Application", 7, c.Order(start, 10, "relay"), start+1, 0, 64, 64,
                          "progress", case == "cross", 0), start+1)
            f.emit(c.Charge(w, "writer", 1, "release", 64, c.Order(start+2, 11, "relay")))
            t = f.trace()
            wire = SimpleNamespace(sub=False, complete=True, bindings={b}, installs={}, fences={})
            decisions = SimpleNamespace(choices={(0, 0): (expected, intent)},
                    records={(0, 0): t.by_ref[decision]}, anchors={(0, 0): t.by_ref[a]})
            rx = SimpleNamespace(positive={replace(k, viewer=None): [(None, evidence)]},
                                 lookup=lambda *args: ("missing", None, None, evidence))
            work = Work(t, {k: 64}, wire, decisions, rx)
            self.assertEqual(work.physical[k]["first_prefix_us"], T+9)
            self.assertEqual(work.physical[k]["tail_B"], 64 if case in ("cross", "after") else 0)
            self.assertEqual(work.physical[k]["accepted_B"], 64)
            self.assertEqual(work.first_open[0, 0], T+8)
            self.assertEqual(bool(t.checks), case not in ("good", "cross"), case)
            if case == "suppressed":
                self.assertEqual(next(work.proofs([k])).first_obstruction, "selection")

    def test_exercises(self):
        from i2.replay import exercises
        f = Events("life")
        frame = Frame({13: 64, 14: 64}, {6: 1})
        positive, jobs, admissions, decisions, delays = {}, {}, {}, {}, []
        rx = SimpleNamespace(positive=positive)
        for v in range(3):
            for j in (0, 1, 29):
                positive[c.OpportunityKey(f.slot, v, "report", j)] = [1]
            delays.append(dict(viewer=v, domain="relay", j=0, send_commit_us=12))
            for i in range(30):
                decisions[v, i] = (SimpleNamespace(winner=SimpleNamespace(index=0), layers=(13,)),
                                   SimpleNamespace(executed=True))
            for media, j, tier in (("visual", 3, 13), ("tick", 9, None)):
                k = c.OpportunityKey(f.slot, v, media, j, tier)
                positive[k] = positive[replace(k, viewer=None)] = [1]
                admissions[k] = [1]
                jobs[k] = {"accepted_B": 64}
        suppressed = c.OpportunityKey(f.slot, 0, "visual", 3, 14)
        jobs[suppressed] = {"accepted_B": 0}
        admissions[suppressed] = []
        work = SimpleNamespace(rx=rx, physical=jobs, admissions=admissions, charges={suppressed: []},
                               polls={k: admissions[k] for k in jobs})
        def bits():
            return exercises(f.trace(), [frame]*30, SimpleNamespace(sub=False), work,
                SimpleNamespace(choices=decisions, anchors=decisions), delays, True, {"normal_close": {1}})
        self.assertTrue(all(bits().values()))
        positive.pop(c.OpportunityKey(f.slot, 2, "report", 29))
        self.assertFalse(bits()["v2_reports"])
        positive.pop(c.OpportunityKey(f.slot, None, "visual", 3, 13))
        self.assertFalse(bits()["shared_upload"])
        self.assertFalse(bits()["v0_chain"])
        work.polls[suppressed] = [1]
        self.assertFalse(bits()["suppression"])

    def test_barriers(self):
        from i2.replay import exercises
        f = Events("barrier")
        frame = Frame({13: 64, 14: 64}, {6: 1})
        first = c.OpportunityKey(f.slot, None, "visual", 3, 13)
        cancel = c.OpportunityKey(f.slot, 1, "visual", 4, 13)
        at = T+g(3)
        refs = {f.emit(c.Barrier(first, name), at+j) for j, name in enumerate(
            ("visible", "partial", "release_chunk"))}
        opened = T+g(4)
        refs.add(f.emit(c.Barrier(cancel, "open_before_prefix"), opened))
        refs.add(f.emit(c.Barrier(cancel, "cancel_v1"), opened+1))
        positive = {c.OpportunityKey(f.slot, v, kind, j, tier):
                    [(SimpleNamespace(complete_us=opened+500000), None)] for v in (0, 2)
                    for kind, j, tier in (("tick", 89, None), ("visual", 29, 13), ("report", 29, None))}
        work = SimpleNamespace(rx=SimpleNamespace(positive=positive), opens={cancel: [SimpleNamespace(at_us=opened)]},
                    physical={cancel: {"first_prefix_us": None}}, polls={cancel: []})
        def bits():
            return exercises(f.trace(), [frame]*30, SimpleNamespace(sub=False), work,
                             SimpleNamespace(choices={}), [], True, {"barrier": refs})
        self.assertTrue(bits()["partial_barrier"])
        self.assertTrue(bits()["siblings"])
        refs.remove(c.Ref("fixture", 2))
        self.assertFalse(bits()["partial_barrier"])
        work.physical[cancel]["first_prefix_us"] = opened
        self.assertFalse(bits()["cancel_v1"])
        self.assertFalse(bits()["siblings"])

    def test_changes(self):
        f = Events()
        old, new = binding(2), binding(20, alias=77)
        name = 13
        versions = [c.IntentVersion(RUN, 0, i, i+1, "actual") for i in range(4)]
        def emit(b, i, action, stage, seq):
            return f.emit(control(b, i, action, stage, c.Order(T+seq, seq, "viewer"),
                                  decision=versions[i]))
        emit(old, 0, "add", "enqueue", 1)
        emit(old, 1, "remove", "enqueue", 4)
        emit(new, 2, "add", "enqueue", 6)
        emit(old, 1, "ok", "response", 7)
        emit(old, 1, "done", "terminal", 8)
        records = []
        for i, (names, seq) in enumerate((((name,), 2), ((), 3), ((name,), 5), ((name,), 9))):
            choice = SimpleNamespace(mask=None, layers=names, names=lambda active, n=names: n)
            intent = SimpleNamespace(version=versions[i], decision=c.Order(T+seq, seq, "viewer"),
                                     desired_names=names, trigger=c.Ref("fixture", 1))
            records.append((choice, intent))
        t = f.trace()
        changes = Wire.changes(SimpleNamespace(trace=t), records)
        self.assertFalse(t.checks)
        self.assertEqual(changes[1]["removes"], (name,))
        self.assertEqual(changes[2]["adds"], (name,))
        self.assertEqual(changes[3]["adds"], ())

    def test_add(self):
        f = Events()
        k = c.OpportunityKey(f.slot, 0, "visual", 3, 13)
        b, other = binding(20), binding(2, alias=4)
        due = T+g(3)
        version = c.IntentVersion(RUN, 0, 3, 4, "actual")
        origin = f.emit(control(b, 3, "add", "allocate", c.Order(due+5, 1, "viewer")))
        dec = f.emit(control(b, 3, "add", "decode", c.Order(due+10005, 1, "relay")))
        inst = f.emit(c.Install(b, 3, dec, "AbsoluteStart", None, c.Location(3, 0), 1,
                                c.Order(due+10010, 2, "relay"), dec))
        w = c.PhysicalKey(k, b, 2, c.Location(3, 0))
        from i2.replay.evidence import Receiver, inventory
        def receive(work, stream, at):
            raw = c.RawStream(SESSION, work.binding.data_direction, stream)
            f.emit(c.RawIO(raw, 1, "accept", 0, 0, None, "ok"), at-1)
            last = f.emit(c.RawIO(raw, 2, "payload", 0, 64, work.binding, "ok"), at)
            obj = f.emit(c.ReceiveComplete(raw, work.location, last, at, 64), at)
            rr = c.ReceiptRef(work, stream, obj, at)
            f.emit(c.Validation(rr, True, "ok", at+10), at+10)
            return rr
        old = receive(replace(w, binding=other, attempt_seq=1), 8, due+5000)
        own = receive(w, 12, due+160000)
        hashes = [inventory(e for e in f.rows if isinstance(e.record, cls))
                  for cls in (c.RawIO, c.ReceiveComplete, c.Validation)]
        for horizon in ("deadline", "O", "D"):
            f.emit(c.Coverage(SESSION, "v0", horizon, T, f.time.drain_us, 4, 4, *hashes,
                              None, None, True, True, False), f.time.drain_us+1)
        t = f.trace()
        row = Interval(b, inst, c.Location(3, 0), (due+10010, 2), None)
        wire = SimpleNamespace(trace=t, controls={b: t[c.Control]}, intervals={b: row}, complete=True,
            offers={b: []}, installs={b: t.by_ref[inst]}, fences={}, by_layer={13: [row]})
        self.assertEqual(Wire.effective(wire, k, due+150000), (row,))
        choice = SimpleNamespace(layers=(13, 14))
        intent = SimpleNamespace(version=version, decision=c.Order(due+2, 1, "viewer"))
        choices = {(0, 3): (choice, intent)}
        work = SimpleNamespace(physical={k: {}}, opens={k: []}, joined={(0, 3): True})
        rx = Receiver(t, {k: 64}, {b, other}, {1: SESSION})
        self.assertEqual([x.witness for x in t.checks], ["duplicate_media"])
        from i2.tests.replay.test_validity import reduce
        self.assertEqual((reduce(t).verdict, reduce(t).next_action), ("FAULT", "stop"))
        results = list(add_results(wire, choices, rx, work))
        self.assertEqual(results[0].other_supplier, old)
        self.assertIsNone(results[0].first_useful)
        self.assertEqual(results[1].first_useful, own)
        row = next(transitions(wire, choices, results))
        self.assertEqual(row["change_lag_us"], 10008)
        self.assertEqual(row["horizons"]["D"]["decision_useful_us"], 159998)

    def test_terminal_without_index(self):
        f = Events()
        k = c.OpportunityKey(f.slot, 0, "report", 0)
        schedule = c.Schedule(k, T, 0, T, 1, T+150000)
        gen = f.emit(c.Generation(schedule, T, "ok"), T)
        sample = f.emit(c.ReportSample(0, 0, 7, gen, True, "committed"), T)
        f.emit(c.ReportCommit(0, 0, 7, gen, None, sample, c.Order(T, 1, "viewer"), None))
        terminal = f.emit(c.Entry("terminal", "v0", 1, None, ()), T+1)
        f.emit(c.ReportFailure(0, 0, "send", "terminal", terminal), T+2)
        def inspect():
            t = f.trace()
            t.spec = SimpleNamespace(pictures=1)
            rx = SimpleNamespace(positive={}, lookup=lambda *args: ("unknown",))
            first_reports(t, {0: (7,)}, rx)
            return {x.witness for x in t.checks}
        self.assertEqual(inspect(), {"failure_cause", "report_disposition"})
        f.rows[-1] = replace(f.rows[-1], record=replace(f.rows[-1].record, reason="abandon", evidence=sample))
        self.assertFalse(inspect())
