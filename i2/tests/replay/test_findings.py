"""Offline regressions for R1, including removal of each of the eight surviving guards."""
from dataclasses import replace
from types import SimpleNamespace as NS
import unittest

from i2 import schema as c
from i2.replay import Receiver, Trace, Decisions, Wire, Work, Frame
from i2.replay.evidence import inventory
from i2.replay.choice import g, choose
from i2.replay.link import media_link
from i2.replay.sub import Interval, add_results
from i2.replay.timing import lag_rows
from i2.validity import Audit, Boundary, EntryFacts, FINAL, scope
from i2.tests.replay.support import Events, SESSION, T, RUN, binding, control
from i2.tests.replay.scenarios import gate, history, scenario, switch
from i2.tests.replay.test_validity import reduce


def witnesses(t):
    return {x.witness for x in t.checks}


def receive(size, media="visual", *, bound=True, early=None, duplicate=False):
    f = Events()
    b = binding() if media == "visual" else binding(66, "view.v0")
    k = c.OpportunityKey(f.slot, 0, media, 0, 13 if media == "visual" else None)
    raw = c.RawStream(SESSION, b.data_direction, 7)
    planned = {k: 64} if media == "visual" else {k: 32, replace(k, index=1): 32}
    if size:
        f.emit(c.RawIO(raw, 1, "accept", 0, 0, None, "ok"), T)
        last = f.emit(c.RawIO(raw, 2, "read", 0, size, b, "ok"), T+40000)
        if media == "visual" or size == 64:
            for key in planned:
                w = c.PhysicalKey(key, b, 1, c.Location(0, key.index))
                obj = f.emit(c.ReceiveComplete(raw, w.location, last, T+40000, planned[key]), T+40000)
                for _ in range(1+duplicate):
                    f.emit(c.Validation(c.ReceiptRef(w, 7, obj, T+40000), True, "ok", T+40001), T+40001)
        f.emit(c.RawIO(raw, 3, "reset", size, 0, b, "reset"), T+50000)
    d = f.time.drain_us
    end, closed, term = d, None, None
    if early:
        end = T+2
        term = f.emit(c.Entry("terminal", "v0", 1, None, ()), T)
        direction = "viewer_to_relay" if early == "wrong" else b.data_direction
        closed = f.emit(c.Settlement(SESSION, direction, (), None, None, term if early != "foreign" else None, *([None]*5), 0, 0, 0, 0, 0),
                        T+3 if early == "late" else T+1)
    groups = [[e for e in f.rows if isinstance(e.record, cls)]
              for cls in (c.RawIO, c.ReceiveComplete, c.Validation)]
    f.emit(c.Coverage(SESSION, "v0" if media == "visual" else "relay", "D", T, end,
                      len(groups[0]), len(groups[0]), *map(inventory, groups),
                      term, closed, True, True, bool(term)), d+1)
    t = f.trace()
    rx = Receiver(t, planned, {b} if bound else set(), {1: SESSION}, {closed})
    return [rx.lookup(key, "D", d)[0] for key in planned]


class Findings(unittest.TestCase):
    def test_span(self):
        self.assertEqual(receive(64), ["present"])
        self.assertEqual(receive(1), ["unknown"])
        self.assertEqual(receive(65), ["unknown"])
        self.assertEqual(receive(64, duplicate=True), ["unknown"])

    def test_crossed(self):
        self.assertEqual(receive(64, "report"), ["present"]*2)
        self.assertEqual(receive(33, "report"), ["unknown"]*2)
        self.assertEqual(receive(0, bound=False), ["unknown"])
        self.assertEqual(receive(0, early="ok"), ["missing"])
        self.assertEqual(receive(0, early="foreign"), ["unknown"])
        self.assertEqual(receive(0, early="wrong"), ["unknown"])
        self.assertEqual(receive(0, early="late"), ["unknown"])

    def test_anchor_registration(self):
        f = Events("life")
        t = f.trace()
        t.spec = NS(arm=c.Arm.L1, pictures=1)
        k = c.OpportunityKey(f.slot, None, "tick", 0)
        rx = NS(positive={k: [(None, c.Ref("r", 1))]}, lookup=lambda *_: ("present",))
        Decisions(t, [Frame({1: 32, 2: 32}, {0: 1})], {v: (7,) for v in range(3)}, rx)
        self.assertEqual(sum(x.witness == "anchor_registration" for x in t.checks), 3)

    def test_commit(self):
        self.assertFalse(history("baseline")[0].checks)
        for case, tag in (("lost_commit", "relay_evidence"), ("read_before_poll", "report_submission")):
            t, d, delay = history(case)
            self.assertIn(tag, witnesses(t))
            self.assertFalse(d.known_history)
            self.assertIsNone(d.choices[0, 3][1])
            self.assertIsNone(d.shadows[0, 3]["relay_shadow"])
        self.assertIn("snapshot_order", witnesses(history("reverse_pictures")[0]))
        self.assertIn("trigger_and_selection", witnesses(history("site")[0]))

    def test_gates(self):
        self.assertFalse(gate("control")[0].checks)
        for case, tag in (("dropped_gate", "missing_gate_input"), ("lost_admit", "first_ready"),
                          ("wrong_anchor", "activation"), ("late_anchor", "activation"), ("reversed_join", "activation"),
                          ("cancel_no_cause", "activation"), ("late_admit", "delayed_admission")):
            self.assertIn(tag, witnesses(gate(case)[0]), case)

    def test_terminal_stream(self):
        f = Events()
        b = binding(66, "view.v0")
        plan = {}
        for j in (0, 1):
            k = c.OpportunityKey(f.slot, 0, "report", j)
            w = c.PhysicalKey(k, b, 1, c.Location(0, j))
            plan[k] = 32
            at = T+g(j)
            p = c.Poll(w, "Application" if j else "Reset", 7+4*j, c.Order(at, j+1, "viewer"),
                       at, 0, j*32, j*32, "progress" if j else "reset", False, 0)
            f.emit(p, at)
        t = f.trace()
        wire = NS(sub=False, complete=True, bindings={b}, installs={}, fences={})
        Work(t, plan, wire, NS(choices={}, anchors={}, records={}), NS(positive={}))
        self.assertIn("fifo_stream", witnesses(t))
        self.assertIn("fifo_binding", witnesses(t))

    def test_jobs(self):
        for case, tag in (("open_only", "unexplained_receipt"), ("reset_then_write", "poll_permission"),
                          ("free_before_open", "physical_charges"), ("no_prefix", "poll_permission")):
            self.assertIn(tag, witnesses(gate(case)[0]), case)

    def test_switch(self):
        t, wire, bits, _ = switch("control")
        self.assertFalse(t.checks)
        self.assertTrue(bits["switch_add"] and bits["switch_remove"])
        for case, tag in (("unrelated_fence", "first_withdrawal"), ("no_fence", "decoded_removal"),
                          ("no_send", "control_chain"), ("install_before_decode", "frozen_install"),
                          ("fake_range", "frozen_install")):
            t, wire, bits, k = switch(case)
            self.assertIn(tag, witnesses(t), case)
            self.assertIsNone(wire.effective(k, T+g(4)+150000))
            self.assertFalse(bits["switch_remove"])
        self.assertFalse(switch("skipped_only")[2]["switch_add"])
        self.assertFalse(switch("teardown")[2]["switch_remove"])

    def test_versions(self):
        f = Events()
        b = binding(20)
        ver = c.IntentVersion(RUN, 0, 1, 2, "actual")
        intent = NS(version=ver, decision=c.Order(T+1, 1, "viewer"), desired_names=(13,), trigger=c.Ref("fixture", 1))
        choice = NS(mask=None, layers=(13,), names=lambda _: (13,))
        f.emit(control(b, 1, "add", "enqueue", c.Order(T+2, 2, "viewer"), decision=replace(ver, version_seq=3)))
        t = f.trace()
        wire = NS(trace=t, complete=True)
        Wire.changes(wire, [(None, None), (choice, intent)])
        self.assertIn("ordered_diff", witnesses(t))
        self.assertFalse(wire.complete)

    def test_useful(self):
        f = Events()
        b = binding(20)
        i, due = 3, T+g(3)
        origin = f.emit(control(b, i, "add", "allocate", c.Order(due+5, 1, "viewer")))
        k = c.OpportunityKey(f.slot, 0, "visual", i, 13)
        skip = f.emit(c.GroupOffer(b, 2, "skipped", "past", c.Order(due+9, 2, "relay")))
        t = f.trace()
        interval = Interval(b, origin, c.Location(i, 0), (due+20000, 2), None)
        wire = NS(trace=t, controls={b: t[c.Control]}, intervals={b: interval}, complete=True,
                  offers={b: [t.by_ref[skip]]})
        work = NS(physical={k: {}}, opens={k: []}, joined={})
        choices, own = {}, {}
        for j in (4, 5):
            key = replace(k, index=j)
            w = c.PhysicalKey(key, b, 1, c.Location(j, 0))
            own[key] = [(c.ReceiptRef(w, j, origin, T+g(j)+23000), origin)]
            choices[0,j] = (NS(layers=(13, 14)), NS(version=c.IntentVersion(RUN, 0, j, j+1, "actual")))
        def row(cover=origin):
            rx = NS(positive=own, lookup=lambda *args: (None, None, None, cover))
            return next(add_results(wire, choices, rx, work))
        self.assertEqual(row().first_useful.work.logical.index, 4)
        del choices[0,4]
        self.assertEqual((row().first_useful, row().censor), (None, "unknown"))
        del own[replace(k, index=4)]
        self.assertEqual((row(None).first_useful, row(None).censor), (None, "unknown"))
        own.clear()
        wire.intervals[b] = replace(interval, start=(due+200000, 3), lower=c.Location(i, 1))
        self.assertEqual((row().reason, row().censor), ("unavailable", "no_receipt"))

    def test_cut_inventory(self):
        out, row = scenario("control")
        self.assertFalse(out.exercises["M6"])
        self.assertEqual(sum(r.witness == "generation" for r in out.checks), 2)
        self.assertTrue({"generation", "applied_profile", "clock", "M6"} <= {x.witness for x in out.checks})
        self.assertEqual(row.completed_exercises, ("settlement",))
        self.assertEqual((row.verdict, row.next_action), ("UNKNOWN", "stop"))
        self.assertFalse(row.permitted)
        for case in ("duplicate_D", "wrong_D", "lost_offer", "extra"):
            out, row = scenario(case)
            self.assertNotIn("settlement", row.completed_exercises, case)
            self.assertEqual(row.next_action, "stop")

    def test_writer(self):
        for case in ("reset", "duplicate_sample", "reset_clipped"):
            out, row = scenario(case); second = out.pressure[2]  # resets: no report wait in [2,3); duplicate: < 100 valid slots
            self.assertFalse((second["transport"] or second["positive"] >= 100) if case == "duplicate_sample" else bool(second["witnesses"].get("report")), case)
            self.assertFalse(second["exercise"], case); self.assertEqual(any(o is not None and o[0] < o[1] for _, _, o in second["witnesses"].get("report", ())), case == "duplicate_sample", case)  # live report writer: positive overlap of [2,3) apart from saturation
            self.assertNotIn("M6", row.completed_exercises); self.assertEqual(row.next_action, "stop")
            self.assertEqual(any(x.witness == "writer_lifetime" for x in out.checks), case == "reset")

    def test_lags(self):
        self.assertEqual(history("baseline")[2]["freeze_age_us"][0], 100002)
        self.assertIsNone(next(lag_rows(6, T+g(6), None, []))["eligible"])
        due = T+g(6)
        anchor = c.Order(due+150001, 2, "relay")
        row = NS(commit=c.CommitRef(c.Ref("r", 1), 6, c.Order(due, 1, "relay")))
        lag = next(lag_rows(6, due, anchor, [row]))
        self.assertEqual((lag["before_anchor"], lag["eligible"]), (True, False))

    def test_service(self):
        a = Audit()
        a.check("exercise", False, "switch_add", pending=True)
        a.check("exercise", False, "v0_tick", pending=True)
        row = reduce(a, outcomes={"slot"}, l1="absent")
        self.assertEqual((row.verdict, row.next_action), ("OUTCOME", "next_comparison"))
        self.assertEqual(reduce(Audit(), EntryFacts("yes", veto=True)).next_action, "stop")

    def test_boundary(self):
        f = Events()
        for at, action, slip, rate in ((T+3000000, "edge", 0, c.LOW_BPS),
                (T+9000000, "edge", 0, c.HIGH_BPS), (T+17800000, "housekeeping", 22000, None)):
            f.emit(c.Timer(c.Profile.STEP, "media", "down", action, "active", at, at+slip, rate, 0, len(f.rows)+1), at+slip)
        t = f.trace()
        media_link(t)
        names = {n: c.Ref("proof", j+1) for j, n in enumerate(sorted(FINAL))}
        opts = dict(boundaries={c.Ref("fixture", 3): Boundary(T+17500000, names)},
                    certified={(n,r): T+17500000 for n,r in names.items()})
        self.assertEqual(reduce(t).verdict, "FAULT")
        self.assertEqual(reduce(t, **opts).verdict, "CLEAN")
        t.checks[0] = replace(t.checks[0], hook_id="w5_decision")
        self.assertEqual(reduce(t, **opts).verdict, "FAULT")

    def test_scope(self):
        self.assertEqual(reduce(Audit(), l1="invalid").verdict, "UNKNOWN")
        f = Events()
        t = Trace(f.attempt, f.time, ("fixture", "aux"), {"fixture": f.journal()}, ("aux",))
        self.assertEqual(reduce(t).treatment, "verified")
        a = Audit()
        a.check("decision", False, "trigger_and_selection", affected=scope(0, dependents=("a",), shared=False))
        self.assertEqual((reduce(a).treatment, reduce(a).worst_attempt), ("fault", "FAULT"))

    def test_shadow(self):
        f = Events(c.Arm.FRESH)
        k = c.OpportunityKey(f.slot, 0, "visual", 0, 13)
        version = c.IntentVersion(RUN, 0, 0, 1, "no_anchor")
        expected = choose(c.Arm.FRESH, 0, 0, T, Frame({1: 64, 2: 64}, {0: 1}),
                          {"relay": []}, no_anchor=True)
        intent = c.Intent(version, c.Ref("r", 1), None, None, None, 1, (1,2), "startup", None, False, True, None)
        dec = NS(choices={(0, 0): (expected, intent)}, anchors={}, records={})
        rx = NS(positive={}, lookup=lambda key, *_: ("missing", None, None, c.Ref("r", 1)))
        wire = NS(sub=False, complete=True, installs={}, fences={})
        out = Work(f.trace(), {k: 64}, wire, dec, rx)
        try:
            proof = next(out.proofs([k]))
        except ValueError:
            self.fail("shadow cannot be assigned a selection obstruction")
        self.assertNotIn("selection", proof.flags)

    def test_external(self):
        from i2.validity import Predicate
        row = c.Check("w6_queue", c.CheckClass.TREATMENT, "packet_loss", "proxy", scope(), "fault",
                      (c.Ref("proxy", 2),), "stop")
        spec = Predicate("proxy", row.check_class, row.witness, row.input_or_action, row.scope, "stop")
        self.assertTrue(spec.matches(row, "proxy"))
        self.assertFalse(spec.matches(row, "viewer"))
        self.assertFalse(spec.matches(replace(row, witness="other"), "proxy"))
        self.assertFalse(spec.matches(replace(row, next_action="continue"), "proxy"))
        self.assertFalse(spec.matches(replace(row, scope=scope(1)), "proxy"))

    def test_unrepresented(self):
        a = Audit()
        a.check("coverage", None, "validator", affected=scope(0, dependents=("a",), shared=False))
        self.assertEqual(reduce(a).worst_attempt, "UNKNOWN")

    def test_comparison(self):
        from i2.replay import Inputs, replay
        f = Events()
        inputs = Inputs(f.attempt, f.time, ("fixture",), (Frame({1: 64, 2: 64}, {0: 1}),)*420,
                        {v: (7,)*420 for v in range(3)})
        out = replay(inputs, {})
        self.assertEqual(out.exercises, {})
        self.assertNotIn("w5_exercise", {r.hook_id for r in out.checks})
        self.assertEqual(out.recommend(EntryFacts("yes"), {scope(): "unknown"},
                                      role="review")[scope()].next_action, "stop")

    def test_queued_withdrawal(self):
        def check(case):
            f = Events()
            b = binding(20)
            key = c.OpportunityKey(f.slot, 0, "visual", 0, 13)
            w = c.PhysicalKey(key, b, 1, c.Location(0, 0))
            def at(seq):
                return c.Order(T+10, seq, "relay")
            upstream = replace(key, viewer=None)
            sender = c.Incarnation(c.Session(RUN, 0, 2, 3), "relay_to_source",
                                   "source_to_relay", 27, 66, 1, b.track)
            rr = c.ReceiptRef(replace(w, logical=upstream, binding=sender), 8, c.Ref("source", 3), T+3)
            proof = f.emit(c.Validation(rr, True, "ok", T+4), T+4)
            install = f.emit(c.Install(b, 0, proof, "AbsoluteStart", None, w.location, 1, at(1), proof))
            anchor = f.emit(c.Anchor(0, 0, proof, proof, at(2)))
            cat = f.emit(c.CatalogueCommit(0, T, 64, at(3)))
            join = f.emit(c.Join(0, 0, anchor, cat, "activated", at(4), T+150000))
            f.emit(c.GateInput(key, proof, at(5), True))
            offer = f.emit(c.GroupOffer(b, 0, "eligible", "serving", at(6)))
            f.emit(c.Admission(w, install, join, proof, at(7)))
            if case != "missing":
                f.emit(c.Charge(w, "sub_job", 1, "acquire", 64, at(8)))
            if case in ("open", "reset", "late"):
                f.emit(c.Charge(w, "writer", 2, "acquire", 64, at(9)))
                f.emit(c.Poll(w, "Open", 7, at(10), T+10, 0, 0, 0, "acquired", False, 0), T+10)
            fence = f.emit(c.Fence(b, "removal", proof, at(11), 2))
            if case in ("open", "reset", "late"):
                if case == "late":
                    f.emit(c.Poll(w, "Prefix", 7, at(12), T+10, 0, 3, 3, "progress", False, 0), T+10)
                f.emit(c.Poll(w, "Reset", 7, at(13), T+10, 0, 0, 0, "reset", False, 0), T+10)
                f.emit(c.Charge(w, "writer", 2, "release", 64, at(14)))
            if case != "missing":
                f.emit(c.Charge(w, "sub_job", 1, "release", 64,
                                at(12 if case in ("queued", "open") else 15)))
            t = f.trace()
            interval = Interval(b, install, w.location, (T+10, 1), (T+10, 11))
            wire = NS(sub=True, complete=True, bindings={b}, by_layer={13: [interval]},
                      offers={b: [t.by_ref[offer]]}, intervals={b: interval},
                      installs={b: t.by_ref[install]}, fences={b: t.by_ref[fence]})
            choices = NS(anchors={(0, 0): t.by_ref[anchor]}, choices={})
            Work(t, {key: 64}, wire, choices, NS(positive={upstream: [(rr, proof)]}))
            return witnesses(t)

        self.assertEqual(check("queued"), set())
        self.assertEqual(check("reset"), set())
        self.assertEqual(check("dequeued"), set())
        self.assertIn("physical_charges", check("missing"))
        self.assertIn("physical_charges", check("open"))
        self.assertIn("poll_permission", check("late"))
