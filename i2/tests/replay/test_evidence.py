from dataclasses import replace
from types import SimpleNamespace
import unittest

from i1.common import digest
from i2 import schema as c
from i2.replay import Inputs, replay, Frame, Wire, Trace, Receiver
from i2.replay.evidence import inventory
from i2.replay.choice import g, track
from i2.replay.sub import Interval, binding_digest
from i2.replay.work import Work, repeated, account_charges
from i2.tests.replay.support import Events, binding, control, SESSION, T, RUN, HASH


class Evidence(unittest.TestCase):
    def test_journal(self):
        f = Events()
        f.emit(c.ReportFailure(0, 0, "send", "terminal", None), T)
        j = f.journal()
        self.assertFalse(f.trace().checks)
        for bad in (replace(j, seal=None), replace(j, seal_sha256=HASH),
                    replace(j, rows=(b"{}\n",)), replace(j, rows=j.rows*2),
                    replace(j, rows=(replace(j.rows[0], header=replace(f.header, run="1"*16)),))):
            t = Trace(f.attempt, f.time, ["fixture"], {"fixture": bad})
            self.assertTrue(t.checks)
            self.assertFalse(t.seals)
        self.assertTrue(Trace(f.attempt, f.time, ["missing"], {}).checks)

    def test_empty(self):
        f = Events("life")
        inputs = Inputs(f.attempt, f.time, ("fixture",), (Frame({1: 64, 2: 64}, {0: 2}),)*30,
                        {v: (7,)*30 for v in range(3)})
        out = replay(inputs, {})
        self.assertEqual((len(out.planned), len(out.proofs), len(out.delays)), (690, 2070, 180))
        self.assertEqual(len({p.scope for p in out.proofs}), 2070)
        self.assertEqual(len(list(out.records())), len(out.proofs)+len(out.checks))
        self.assertEqual({r.presence for r in out.proofs}, {"unknown"})
        self.assertEqual(set(out.decisions.choices.values()), {(None, None)})
        self.assertFalse(any(out.exercises.values()))
        self.assertIn("w5_exercise", {r.hook_id for r in out.checks})
        self.assertIn("w5_safety", {r.hook_id for r in out.checks})
        self.assertIn("w5_shared", {r.hook_id for r in out.checks})
        self.assertTrue(any(r.witness == "unknown_endpoint" for r in out.checks))
        from i2.validity import scope, EntryFacts
        result = out.recommend(EntryFacts("yes"), {scope(): "unknown"}, role="review")[scope()]
        self.assertFalse(result.permitted)
        self.assertEqual(result.next_action, "stop")
        self.assertEqual(result.checks[0], c.Ref("review", 1))
        self.assertRaises(ValueError, replay, replace(inputs, truth={}), {})
        f.emit(c.Check("unknown", c.CheckClass.ENDPOINT, "gap", "coverage", scope(),
                       "unknown", (), "hold"), T)
        f.rows[-1] = replace(f.rows[-1], producer="W6")
        out = replay(inputs, {"fixture": f.journal()})
        self.assertIn("w5_integration", {r.hook_id for r in out.checks})

    def test_pressure_absent(self):
        f = Events(None)
        inputs = Inputs(f.attempt, f.time, ("fixture",),
            (Frame({}, {}),)*30 + (Frame(dict.fromkeys(range(1, 11), 16416),
            dict.fromkeys(range(5), 3)),)*90, {0: (7,)*120})
        out = replay(inputs, {})
        self.assertEqual(sum(out.planned.values()), 14853760)
        self.assertEqual(len(out.planned), 1380)
        self.assertIn("w5_link", {r.hook_id for r in out.checks})
        self.assertFalse(out.decisions.choices)
        self.assertFalse(any(x["exercise"] for x in out.pressure.values()))

    def test_receiver(self):
        for case in ("ok", "alias", "broken", "missing", "gap", "prealias", "terminal", "false",
                     "orphan", "disconnect", "no_clock", "late", "invalid"):
            with self.subTest(case):
                f = Events()
                b = binding()
                k = c.OpportunityKey(f.slot, 0, "visual", 0, 13)
                raw = c.RawStream(SESSION, "relay_to_viewer", 7)
                work = c.PhysicalKey(k, b, 1, c.Location(0, 0))
                at = f.time.drain_us
                terminal = settled = None
                if case not in ("missing", "terminal", "disconnect"):
                    f.emit(c.RawIO(raw, 1, "accept", 0, 0, None, "ok"), T)
                    last = f.emit(c.RawIO(raw, 3 if case == "gap" else 2, "payload", 0, 64,
                                          None if case == "prealias" else binding(20) if case == "alias" else b, "ok"), at)
                    rr = f.emit(c.ReceiveComplete(raw, work.location, last, at, 64), at)
                    if case != "broken":
                        receipt = c.ReceiptRef(work, 7, rr, at)
                        f.emit(c.Validation(receipt, case != "invalid", "checked", at+1), at+1)
                if case in ("terminal", "disconnect"):
                    terminal = f.emit(c.Entry("terminal", "v0", 1, None, ()), T)
                    settled = f.emit(c.Settlement(SESSION, b.data_direction, (), None,
                                     None, terminal, *([None]*5), 0, 0, 0, 0, 0), T+1)
                raw_rows, objects, validations = ([e for e in f.rows if isinstance(e.record, cls)]
                                                for cls in (c.RawIO, c.ReceiveComplete, c.Validation))
                for h in ("deadline", "D"):
                    f.emit(c.Coverage(SESSION, "v0", h, T-1, T+2 if terminal else at,
                        len(raw_rows), len(raw_rows), HASH if case == "false" else inventory(raw_rows),
                        inventory(objects), inventory(validations), terminal, settled, case != "no_clock",
                        True, case == "terminal"), at+2)
                t = f.trace()
                rx = Receiver(t, {k: 64}, set() if case == "orphan" else {b, binding(20)}, {1: SESSION}, {settled})
                self.assertEqual(rx.lookup(k, "deadline", T+150000)[0],
                                 "missing" if case in ("ok", "late", "missing", "terminal") else "unknown")
                if case in ("ok", "false", "late"):
                    self.assertEqual(rx.lookup(k, "D", at)[0], "present")
                if case == "gap":
                    self.assertEqual(rx.lookup(k, "D", at)[0], "unknown")
                if case in ("alias", "invalid", "prealias", "orphan"):
                    self.assertTrue(any(r.status == "fault" for r in t.checks))

    def test_lost_object(self):
        f = Events()
        b = binding()
        k = c.OpportunityKey(f.slot, 0, "visual", 0, 13)
        raw = c.RawStream(SESSION, "relay_to_viewer", 7)
        f.emit(c.RawIO(raw, 1, "accept", 0, 0, None, "ok"), T)
        f.emit(c.RawIO(raw, 2, "payload", 0, 64, b, "ok"), T+2)
        at = f.time.drain_us
        f.emit(c.Coverage(SESSION, "v0", "D", T-1, at, 2, 2, inventory(f.rows),
                          inventory([]), inventory([]), None, None, True, True, False), at+1)
        t = f.trace()
        rx = Receiver(t, {k: 64}, {b}, {1: SESSION})
        self.assertIn("unjoined_read", [x.witness for x in t.checks])
        self.assertEqual(rx.lookup(k, "D", at)[0], "unknown")

    def test_charge(self):
        f = Events()
        work = c.PhysicalKey(c.OpportunityKey(f.slot, 0, "visual", 0, 13), binding(), 1, c.Location(0, 0))
        f.emit(c.Charge(work, "writer", 1, "acquire", 64, c.Order(T, 1, "relay")))
        trace = f.trace()
        self.assertEqual(account_charges(trace), {("fixture", "writer"): 64})
        self.assertIn("w5_leak", {r.hook_id for r in trace.checks})
        f.emit(c.Charge(work, "writer", 1, "release", 64, c.Order(T, 2, "relay")))
        trace = f.trace()
        account_charges(trace)
        self.assertFalse(trace.checks)
        f.emit(c.Charge(work, "writer", 1, "release", 64, c.Order(T, 3, "relay")))
        trace = f.trace()
        account_charges(trace)
        self.assertIn("w5_charge", {r.hook_id for r in trace.checks})

    def test_setup(self):
        f = Events()
        for n in range(4):
            s = c.Session(RUN, n, 1, n+1)
            count = 9 if n == 1 else 33
            bindings = []
            for j in range(count+int(n != 0)):
                name = "tick" if not j else f"view.v{n-1}" if j == count else track(j)
                b = (binding(2*j, name, 66 if j == 1 else 100+j, s) if n else
                     c.Incarnation(s, "relay_to_source", "source_to_relay", 2*j+1, j, j+1, name))
                bindings.append(b)
                f.emit(control(b, 0, "publish" if j == count else "add", "allocate", c.Order(T-30000, j+1, "viewer")))
                f.emit(control(b, 0, "ok", "response", c.Order(T-1, 100+j, "viewer")))
                if n == 1 and 1 <= j < count:
                    f.emit(control(b, 0, "add", "enqueue", c.Order(T-20000, 20+j, "viewer")))
                    f.emit(control(b, 0, "add", "dequeue", c.Order(T-16000, 30+j, "viewer")))
                    f.emit(control(b, 0, "add", "encoded", c.Order(T-15000, 40+j, "viewer")))
                    decoded = f.emit(control(b, 0, "add", "decode", c.Order(T-5, j, "relay")))
                    avail = f.emit(c.Availability(b, 1, (), ()), T-3)
                    f.emit(c.Install(b, 0, decoded, "AbsoluteStart", None, c.Location(0, 0), 1,
                                     c.Order(T-3, j+30, "relay"), avail))
            for side in ("client", "relay"):
                f.emit(c.SessionReadback(s, side, 8192, 8192, *([16384]*4), int(not n), count,
                                         int(bool(n)), binding_digest(bindings)), T-1)
        t = f.trace()
        first = Frame(dict.fromkeys(range(1, 9), 64), dict.fromkeys(range(4), 5))
        wire = Wire(t, first, "AbsoluteStart")
        self.assertFalse(t.checks)
        self.assertEqual([wire.setup[n][-1].request for n in (1, 2, 3)], [18, 66, 66])
        self.assertEqual(len(wire.bindings), 111)
        # Unbound setup carries a real message identity without consuming a
        # media request. A decode from another message cannot complete the chain.
        b = wire.setup[1][1]
        message = c.ControlRef(b.session, b.initiator, None, b.initiator, 100)
        f.emit(c.Control(None, None, None, "setup", "decode", c.Order(T-40000, 50, "relay"),
                         8, None, None, None, None, None, None, message))
        good = f.trace()
        Wire(good, first, "AbsoluteStart")
        self.assertFalse(good.checks)
        f.rows.pop()
        n = next(n for n, e in enumerate(f.rows) if isinstance(e.record, c.Control)
                 and e.record.binding == b and e.record.stage == "decode")
        original = f.rows[n]
        other = replace(original.record.reference, message_seq=101)
        f.rows[n] = replace(original, record=replace(original.record, reference=other))
        bad = f.trace()
        self.assertFalse(Wire(bad, first, "AbsoluteStart").complete)
        self.assertIn("control_order", {x.witness for x in bad.checks})
        f.rows[n] = original
        n = next(n for n, e in enumerate(f.rows) if isinstance(e.record, c.Control)
                 and e.record.action == "publish")
        original = f.rows[n]
        f.rows[n] = replace(original, record=replace(original.record, action="add", target=0))
        mislabeled = f.trace()
        self.assertFalse(Wire(mislabeled, first, "AbsoluteStart").complete)
        self.assertIn("request_route", {x.witness for x in mislabeled.checks})
        f.rows[n] = original
        f.rows[-1] = replace(f.rows[-1], record=replace(f.rows[-1].record, peer_max_request_id=100))
        t = f.trace()
        Wire(t, first, "AbsoluteStart")
        self.assertTrue(any(x.witness == "endpoint_readback" for x in t.checks))

    def test_intervals(self):
        b = binding()
        interval = Interval(b, c.Ref("r", 1), c.Location(0, 0), (T, 2), (T, 4))
        self.assertTrue(interval.reaches(0, T, T))
        self.assertFalse(interval.reaches(0, T+1, T+2))
        self.assertFalse(interval.permits(0, T, T, c.Order(T, 4, "relay")))
        self.assertTrue(interval.permits(0, T, T, c.Order(T, 3, "relay")))
        self.assertFalse(replace(interval, lower=c.Location(0, 1)).reaches(0, T, T))
        self.assertFalse(replace(interval, end=None).permits(0, T, T, c.Order(T+1, 5, "relay")))

    def test_reentry(self):
        for start in ("AbsoluteStart", "LargestObject"):
            for flight in (False, True):
                f = Events()
                b, new = binding(), binding(20, alias=77)
                due = T+g(147)
                def order(seq, dt):
                    return c.Order(due+dt, seq, "relay")
                def install(b, i, seq, dt, high, lower, n):
                    dec = f.emit(control(b, i, "add", "decode", order(seq, dt-1), start))
                    yes = (147,) if high and start == "AbsoluteStart" else ()
                    no = (146,) + (() if yes else (147,)) if high else ()
                    avail = f.emit(c.Availability(b, n, yes, no), due+dt)
                    return f.emit(c.Install(b, i, dec, start, high, lower, n, order(seq+1, dt), avail))
                high = c.Location(147, 0)
                old = install(b, 145, 1, -40000, None, c.Location(145 if start == "AbsoluteStart"
                              else 0, 0), 1)
                f.emit(control(b, 146, "remove", "enqueue", c.Order(due-33329, 1, "viewer")))
                f.emit(control(new, 147, "add", "enqueue", c.Order(due+5, 2, "viewer"), start))
                f.emit(c.Publication(RUN, 13, "visible", 147, high, high, 2, order(3, 1000)))
                key = c.OpportunityKey(f.slot, 0, "visual", 147, 13)
                w = c.PhysicalKey(key, b, 1, high)
                up = replace(key, viewer=None)
                ub = c.Incarnation(c.Session(RUN, 0, 1, 1), "relay_to_source", "source_to_relay",
                                   27, 1, 1, b.track)
                source = c.RawStream(ub.session, ub.data_direction, 1)
                f.emit(c.RawIO(source, 1, "accept", 0, 0, None, "ok"), due+450)
                last = f.emit(c.RawIO(source, 2, "read", 0, 64, ub, "ok"), due+500)
                obj = f.emit(c.ReceiveComplete(source, high, last, due+500, 64), due+500)
                evidence = f.emit(c.Validation(c.ReceiptRef(replace(w, logical=up, binding=ub), 1,
                                  obj, due+500), True, "ok", due+501), due+501)
                anchor = f.emit(c.Anchor(0, 147, evidence, evidence, order(20, 1500)))
                catalogue = f.emit(c.CatalogueCommit(147, due, 64, order(21, 1501)))
                latch = f.emit(c.Join(0, 147, anchor, catalogue, "activated", order(22, 1502), due+150000))
                f.emit(c.GateInput(key, evidence, order(23, 2000), True))
                f.emit(c.Admission(w, old, latch, evidence, order(25, 2000)))
                f.emit(c.Charge(w, "sub_job", 2, "acquire", 64, order(26, 2000)))
                f.emit(c.Charge(w, "writer", 1, "acquire", 64, order(27, 2000)))
                f.emit(c.Poll(w, "Open", 4, order(28, 2001), due+2002, 0, 0, 0, "acquired", False, 0),
                       due+2002)
                f.emit(c.Poll(w, "Prefix", 4, order(29, 2003), due+2003, 0, 8, 8,
                              "progress", False, 0), due+2003)
                f.emit(c.Poll(w, "Application", 4, order(30, 3000), due+4000, 0, 64, 64,
                              "progress", False, 0), due+4000)
                f.emit(c.Charge(w, "writer", 1, "release", 64, order(31, 5000)))
                f.emit(c.Charge(w, "sub_job", 2, "release", 64, order(32, 5000)))
                arrival = due+(26000 if flight else 18000)
                raw = c.RawStream(SESSION, "relay_to_viewer", 4)
                f.emit(c.RawIO(raw, 1, "accept", 0, 0, None, "ok"), due+12000)
                read = f.emit(c.RawIO(raw, 2, "payload", 0, 64, b, "ok"), arrival)
                complete = f.emit(c.ReceiveComplete(raw, high, read, arrival, 64), arrival)
                f.emit(c.Validation(c.ReceiptRef(w, 4, complete, arrival), True, "ok", arrival+1), arrival+1)
                dec = f.emit(control(b, 146, "remove", "decode", order(33, 21999)))
                f.emit(c.Fence(b, "removal", dec, order(34, 22000), 3))
                f.emit(c.Publication(RUN, 13, "empty_subgroup", 148, None, high, 4, order(35, 22001)))
                f.emit(c.Publication(RUN, 13, "visible", 146, c.Location(146, 0), high, 5, order(36, 22002)))
                lower = high if start == "AbsoluteStart" else c.Location(147, 1)
                new_ref = install(new, 147, 37, 23000, high, lower, 6)
                t = f.trace()
                wire = Wire.__new__(Wire)
                wire.trace, wire.branch, wire.bindings = t, start, {b, new}
                wire.setup, wire.installs, wire.fences, wire.intervals = {1: []}, {}, {}, {}
                wire.by_layer = {13: []}
                wire.offers = {b: [replace(t[c.Admission][0], producer="W3", record=c.GroupOffer(
                    b, 147, "eligible", "fixture", order(24, 2000)))], new: []}
                if start == "AbsoluteStart":
                    wire.offers[new].append(replace(t[c.Admission][0], at_us=due+23000, producer="W3", record=c.GroupOffer(
                        new, 147, "eligible", "fixture", order(39, 23000))))
                wire._intervals()
                self.assertFalse(t.checks)
                self.assertEqual(wire.intervals[new].reaches(147, due, due+150000),
                                 start == "AbsoluteStart")
                wire.sub, wire.complete = True, True
                def physical(t):
                    rx = Receiver(t, {up: 64, key: 64}, {ub, b, new}, {0: ub.session, 1: SESSION})
                    self.assertEqual(rx.lookup(key, "D", due+22000)[0], "unknown" if flight else "present")
                    self.assertEqual(rx.lookup(key, "D", due+27000)[0], "present")
                    decisions = SimpleNamespace(choices={(0, 147): (None, None)},
                                        anchors={(0, 147): t.by_ref[anchor]}, records={})
                    return Work(t, {key: 64}, wire, decisions, rx)
                self.assertEqual(physical(t).physical[key]["accepted_B"], 64)
                self.assertEqual({r.witness for r in t.checks}, {"first_ready"} if start == "AbsoluteStart" else set())
                self.assertFalse(repeated(t[c.Admission], t[c.Poll]))
                self.assertTrue(repeated(t[c.Admission]*2, []))
                replacement = replace(w, binding=new, attempt_seq=2)
                f.emit(c.Admission(replacement, new_ref, latch, evidence, order(40, 23000)))
                t = f.trace()
                physical(t)
                self.assertIn("reentry_work", {x.witness for x in t.checks})
                self.assertTrue(repeated(t[c.Admission], t[c.Poll]))
                poll = replace(t[c.Poll][0], record=replace(t[c.Poll][0].record, work=replacement))
                self.assertTrue(repeated(t[c.Admission][:1], [poll]))
