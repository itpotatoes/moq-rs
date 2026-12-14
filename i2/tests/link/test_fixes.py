"""W6 review counterexamples. Every damaged vector starts with an intact control."""
from copy import deepcopy
from dataclasses import replace
from unittest import TestCase
from unittest.mock import patch

from i1.common import encode
from i2 import schema as c
from i2.link import media, protocol, suite, verify
from i2.link.replay import Trace, replay
from i2.tests.link.fixtures import STEP, PIN, fresh, grant, guard, mock_platform
from i2.tests.link.test_link import T, P, A, SMALL, play


def packet(at, ident=1, n=96, side=1):
    return dict(input=[at, at, side, ident, n, 0, 0 if side else n, at, False])


def send(at, ident=1, n=96, side=1, slip=0):
    return dict(send=[at+slip, at+slip, side, ident, n, at])


class Replay(TestCase):
    def test_late_dispatch(self):
        # A previous propagation in either direction competes with an
        # eligible head. Exercise both deadline orders and the exact tie.
        for side in (0, 1):
            for offset in (9200, 9294, 9300):
                head = T+offset
                due = head+706
                t = T+10024
                rows = [packet(T, side=side)]
                if not side:
                    rows.append(dict(debit=[T, 1, 96, 0, 4000*8000000, T, 13600000]))
                request = min(due, T+10000)
                rows.extend([packet(head, 2, 4096, 0), dict(debit=[head, 2, 4096, 0, 0, head, 13600000]),
                             packet(head, 3, 1200, 0),
                             dict(poll=[head, head, request, head, request-head, t, "timer"]),
                             dict(debit=[t, 3, 1200, 0, (t-head)*13600000-1200*8000000, due, 13600000]),
                             send(T+10000, side=side, slip=24), send(head+10000, 2, 4096, 0),
                             send(t+10000, 3, 1200, 0), dict(done=[t+10000, t+10000])])
                with self.subTest(side=side, offset=offset):
                    try:
                        result = play(rows)
                    except ValueError as exc:
                        self.fail(str(exc))
                    self.assertEqual(result.faults, [])
                    self.assertEqual(result.series[0, "eligibility"][-1], (t, t-due))
                    self.assertEqual(result.sent[0][-1], t)
                    rows[-5], rows[-4] = rows[-4], rows[-5]
                    self.assertRaises(ValueError, play, rows)

    def test_edge_backlog(self):
        at = T+500000
        def run(items):
            return replay(P, "preload", T, T-1, enumerate(items, 1))
        rows = [dict(edge=[at, at, 66000000, 0, 4096*8000000]), dict(done=[at, at])]
        self.assertEqual(run(rows).edges, [(at, at, 0)])
        for field, value in ((2, 13600000), (3, 1000)):
            bad = deepcopy(rows)
            bad[0]["edge"][field] = value
            self.assertRaises(ValueError, run, bad)
        self.assertRaises(ValueError, run, [dict(done=[T, T])])
        self.assertRaises(ValueError, run, [packet(at-1, n=4096, side=0),
            dict(debit=[at, 1, 4096, 0, 0, at-1, 13600000]),
            dict(edge=[at, at, 66000000, 0, 0]), send(at+10000, n=4096, side=0),
            dict(done=[at+10000, at+10000])])
        self.assertRaises(ValueError, run, rows[1:])
        self.assertRaises(ValueError, run, [dict(interrupt=[at, at])]+rows)

    def test_receipt_clock(self):
        edge = T+500000
        def run(rows):
            return replay(P, "preload", T, T-1, enumerate(rows, 1))
        for t in (edge-1, edge+1):
            read = dict(input=[edge-1, t, 1, 1, 96, 0, 0, edge+4, False])
            step = dict(edge=[edge+4, edge, 66000000, 0, 4096*8000000])
            rows = [read, step] if t < edge else [step, read]
            rows.extend([send(t+10000), dict(done=[t+10000, t+10000])])
            try:
                x = run(rows)
            except ValueError as exc:
                self.fail(str(exc))
            self.assertEqual(x.inputs, [(t, 1, 1, 96, False)])
            self.assertEqual(x.sent[0][4], t+10000)
            self.assertEqual(x.edges, [(edge, edge+4, 0)])
            read["input"][7] = t-1
            self.assertRaises(ValueError, run, rows)
        rows = [dict(input=[T, T, 1, 1, 96, 0, 0, T+1, False]),
                dict(interrupt=[T, T+1]), send(T+10000), dict(done=[T+10000, T+10000])]
        self.assertRaises(ValueError, play, rows)
        rows[0]["input"][7] = T-1
        self.assertRaises(ValueError, play, rows)

    def test_isolated_defects(self):
        end = dict(done=[T+10000, T+10000])
        self.assertRaises(ValueError, play, [dict(interrupt=[T, T+1]), dict(done=[T, T+1])])
        self.assertRaises(ValueError, play, SMALL[:1]+[dict(interrupt=[T, T])]+SMALL[1:])
        self.assertRaises(ValueError, play, [packet(T, n=4097), send(T+10000, n=4097), end])
        self.assertRaises(ValueError, play, [packet(T), packet(T), send(T+10000), send(T+10000), end])
        self.assertRaises(ValueError, play, [dict(input=[T, T, 0, 1, 96, 0, 0, T, True]), end])
        rows = deepcopy(SMALL)
        rows[1]["debit"][1] = rows[6]["send"][3] = 9
        self.assertRaises(ValueError, play, rows)
        self.assertRaises(ValueError, play, [packet(T), send(T+10000, 2), end])
        rows = [packet(T), packet(T, 2, 96, 0), dict(debit=[T, 2, 96, 0, 4000*8000000, T, 13600000]),
                send(T+10000), send(T+10000, 2, 96, 0), end]
        self.assertRaises(ValueError, play, rows)
        self.assertRaises(ValueError, play,
                          [dict(poll=[T, T, T+9999, T, 9999, T+9999, "timer"]), end])

    def test_rx_marker(self):
        tx = [(1, 0, 96, T, T, T)]
        verify.rx_identity(tx, 1, 0, 96, T, T, T)
        for bad in ((1, 1, 96), (1, 0, 95), (2, 0, 96)):
            self.assertRaises(ValueError, verify.rx_identity, tx, *bad, T, T, T)

    def test_endpoint_chronology(self):
        x = Trace(protocol.settings(A, "light", T), T-1, end=T+2_000_000)
        tx, rx = [], []
        for i in range(60):
            t = T+i*25000+20
            tx.append(dict(tx=[i+1, i%2, 96, t-20, t, t+1]))
            rx.append(dict(rx=[i+1, i%2, 96, t+10000]))
            x.inputs.append((t, i%2, i+1, 96, False))
            x.sent.append((t+10001, i%2, i+1, 96, t+10000, t+10000))
        def check():
            return verify.traffic(x, tx, rx, x.end)
        self.assertEqual(check()["max_tx_lateness_us"], 20)
        x.sent[0] = (*x.sent[0][:-1], T+10021)
        self.assertRaises(ValueError, check)
        x.sent[0] = (*x.sent[0][:-1], T+10020)
        tx[0]["tx"][-1] = T+10020
        self.assertEqual(check()["down_us"][0], 10000)
        tx[0]["tx"][-1] += 1
        self.assertRaises(ValueError, check)

    def test_stimulus_groups(self):
        for stage in ("light", "preload", "peak"):
            x = Trace(protocol.settings(STEP, stage, T), T-1)
            tx, rx = [], []
            for i, (offset, side, n) in enumerate(protocol.offers(STEP, stage), 1):
                due = T+offset
                tx.append((i, side, n, due+20, due+21, due))
                rx.append((i, side, n, due+10020))
                x.inputs.append((due+20, side, i, n, False))
            def check():
                x.faults.clear()
                x.pending.clear()
                return verify.pacing(x, tx, rx)
            self.assertEqual(len(check()["groups"]), {"light": 60, "preload": 3, "peak": 30}[stage])
            self.assertEqual(x.faults+x.pending, [])
            if stage == "peak":
                # A preempted TX return with earlier, independent ingress is valid.
                tx[203] = (*tx[203][:4], T+33333, T)
                check()
                self.assertEqual(x.pending, [])
                x.inputs[203] = (T+33333, 0, 204, 1200, False)
                check()
                self.assertIn(("offer boundary", 204), x.pending)
            else:
                rx[0] = (*rx[0][:3], tx[1][3]+1)
                check()
                self.assertIn(("probe not isolated", 1), x.faults)
            offset = {"light": 2_000_000, "preload": 480000, "peak": 1_000_000}[stage]
            tx = [(i, s, n, T+offset, T+offset, due) for i, s, n, _, _, due in tx]
            check()
            missed = [i for reason, i in x.faults if reason == "missed offer group"]
            self.assertEqual(len(missed), {"light": 59, "preload": 2, "peak": 30}[stage])


class Boundaries(TestCase):
    def test_outbound_cuts(self):
        # Send sizes differ so a one-byte shift cannot hide in lifetime totals.
        x = Trace(protocol.settings(A, "media", T), T-1)
        x.sent = [(end, 0, i, n, start, start) for i, (start, end, n) in
                  enumerate([(9, 9, 96), (11, 19, 1200), (20, 21, 1000)], 1)]
        zero = (0, 0)
        leg = media.Leg((3, 2296), (1, 96), (1, 1000), (1, 1200), zero, zero,
                        10, 20, True, 0, True, c.Ref("meter", 1))
        def check(**changes):
            x.pending.clear()
            edited = replace(leg, **changes)
            edited.reconcile()
            media.outbound_interval(x, 0, edited)
            return x.pending
        self.assertEqual(check(), [])
        self.assertRaises(ValueError, check, cutoff=10)
        self.assertRaises(ValueError, check, armed=9)
        self.assertRaises(ValueError, check, pre_arm=(1, 97), post_cut=(1, 999))
        self.assertIn(("no active reception", 0), check(read=zero, unread=(1, 1200)))
        x.sent[1] = (20, 0, 2, 1200, 11, 11)
        self.assertIn(("cut order", 0, 2), check())
        order = (2, 10, 11, 15, c.Ref("order", 2))
        self.assertEqual(check(crossings=(order,)), [])
        for wrong in ((2, 10, 11, 15, leg.witness), (2, 10, 16, 15, order[-1]),
                      (2, 10, 10, 15, order[-1]), (3, 10, 16, 15, order[-1])):
            self.assertRaises(ValueError, check, crossings=(wrong,))
        self.assertRaises(ValueError, check, crossings=(order, order))
        self.assertRaises(ValueError, check, crossings=((2, 10, 15, 15, order[-1]),))
        x.sent[0] = (10, 0, 1, 96, 9, 9)
        self.assertRaises(ValueError, check, crossings=((1, 8, 7, 15, order[-1]), order))
        x.sent[0] = (9, 0, 1, 96, 9, 9)
        x.sent[1] = (21, 0, 2, 1200, 9, 9)
        self.assertRaises(ValueError, check, cutoff=10)
        x.sent[1] = (11, 0, 2, 1200, 9, 9)
        self.assertIn(("cut order", 0, 2), check())
        self.assertEqual(check(crossings=(order,)), [])


class History(TestCase):
    def spend(self):
        tmp, root = fresh()
        self.addCleanup(tmp.cleanup)
        g = grant(root)
        suite.reserve(g, clock=lambda: g.start, platform=mock_platform)
        return g

    def test_before_intent(self):
        for initial in (0, 1):
            g = self.spend()
            times = iter([g.start]*(initial+1)+[g.work_deadline]*6)
            suite.conduct(g, lambda *args: None, lambda: True, clock=lambda: next(times))
            self.assertFalse((g.path/"light.intent").exists())
            self.assertEqual((g.path/"light").exists(), bool(initial))

    def test_intent_expiry(self):
        for veto in (False, True):
            g = self.spend()
            expired = False
            seen = []
            write = suite.immutable
            def fsync(path, doc):
                nonlocal expired
                result = write(path, doc)
                if path.name.endswith(".intent"):
                    expired = True
                return result
            def clock():
                return g.work_deadline if expired and not veto else g.start
            with patch.object(suite, "immutable", side_effect=fsync):
                suite.conduct(g, lambda *args: seen.append(args), lambda: not (veto and expired), clock=clock)
            self.assertEqual(seen, [])
            self.assertIn("safety", verify.read(g.path/"checked")["failures"])
            self.assertFalse((g.path/"light.return").exists())
        g = self.spend()
        seen = []
        suite.conduct(g, lambda s, p, d: seen.append(d), lambda: True, clock=lambda: g.start)
        self.assertEqual(seen, [g.deadline-500000]*4)

    def test_return_guard(self):
        g = self.spend()
        times = iter([g.start]*16+[g.work_deadline]*2)
        suite.conduct(g, lambda *args: None, lambda: True, clock=lambda: next(times))
        self.assertIn("safety", verify.read(g.path/"checked")["failures"])
        suite.settle(g, guard(g), clock=lambda: g.deadline)
        self.assertFalse(verify.read(g.path/"outcome")["safe"])

    def test_post_write_wall(self):
        for delay in ("outcome", "completion"):
            g = self.spend()
            t = g.start
            write = suite.immutable
            def fsync(path, doc):
                nonlocal t
                result = write(path, doc)
                if path.name == delay:
                    t = g.deadline+1
                return result
            with patch.object(suite, "immutable", side_effect=fsync):
                self.assertRaises(ValueError, suite.settle, g, guard(g), clock=lambda: t)
            self.assertTrue((g.path/"outcome").exists())
            self.assertEqual((g.path/"completion").exists(), delay == "completion")
            self.assertFalse((g.path/"observed").exists())
            if delay == "completion":
                from i1.common import digest
                pin = digest((g.path/"completion").read_bytes())
                with self.assertRaisesRegex(ValueError, "missing completion observation"):
                    suite.prior(grant(g.root, number=2, previous=pin, start=g.deadline+1))
        g = self.spend()
        times = iter([g.start+1, g.start+2, g.start+3])
        signed = suite.settle(g, guard(g), clock=lambda: next(times))
        self.assertEqual(verify.read(g.path/"completion")["at"], g.start+2)
        self.assertEqual(suite.sealed(g.path, signed)[1], g.start+3)
        self.assertRaises(ValueError, suite.prior, grant(g.root, number=2, previous=signed, start=g.start+1))

    def test_control_inventory(self):
        g = self.spend()
        suite.conduct(g, lambda *args: None, lambda: True, clock=lambda: g.start)
        signed = suite.settle(g, guard(g), clock=lambda: g.start+2)
        retry = grant(g.root, number=2, previous=signed, start=g.start+3)
        doc = verify.read(g.path/"outcome")
        self.assertEqual(set(doc["controls"]), {"started", "reserved", "checked",
                         *(s+k for s in protocol.STAGES for k in (".intent", ".return"))})
        for name in ("started", "checked", "light.intent", "light.return"):
            p = g.path/name
            p.rename(g.root/name)
            self.assertRaises(ValueError, suite.prior, retry)
            p.write_bytes(encode(dict(at=g.start, event="foreign")))
            self.assertRaises(ValueError, suite.prior, retry)
            (g.root/name).replace(p)
        (g.path/"unexpected").touch()
        self.assertRaises(ValueError, suite.prior, retry)
        (g.path/"unexpected").unlink()
        suite.reserve(retry, clock=lambda: retry.start, platform=mock_platform)

    def test_interruption(self):
        g = self.spend()
        def capture(s, path, deadline):
            if s == "saturated":
                raise OSError("ordinary failure")
            if s == "preload":
                raise KeyboardInterrupt
        def verify_one(path, attempt, stage, pin, hashes):
            if stage != "light":
                raise ValueError("partial")
            x = Trace(protocol.settings(STEP, "light", T), g.start, end=g.start)
            return verify.Stage(x, {}, (1,), "a"*16, g.start, g.start)
        self.assertRaises(KeyboardInterrupt, suite.conduct, g, capture, lambda: True, clock=lambda: g.start)
        self.assertTrue((g.path/"light.return").is_file())
        self.assertIsNone(suite.controls(g.path)["checked"])
        with patch.object(suite, "verify_stage", side_effect=verify_one):
            signed = suite.settle(g, guard(g), clock=lambda: g.start+1)
        doc = verify.read(g.path/"outcome")
        self.assertEqual([doc["grades"][s]["status"] for s in protocol.STAGES],
                         ["passed", "failed", "interrupted", "unstarted"])
        self.assertEqual(doc["failures"].get("saturated"), "ordinary failure")
        self.assertEqual(doc["status"], "failed")
        self.assertIsNone(doc["controls"]["checked"])
        self.assertIsNone(doc["controls"]["peak.intent"])
        retry = grant(g.root, number=2, previous=signed, start=g.start+2)
        (g.path/"checked").write_bytes(encode({}))
        self.assertRaises(ValueError, suite.prior, retry)
        (g.path/"checked").unlink()
        suite.reserve(retry, clock=lambda: retry.start, platform=mock_platform)

    def test_history_order(self):
        g = self.spend()
        times = iter([g.start]+[g.start+i for i in range(1, 18)])
        suite.conduct(g, lambda *args: None, lambda: True, clock=lambda: next(times))
        def check():
            return suite.history(g, suite.controls(g.path))
        self.assertEqual(check(), g.start+17)
        self.assertRaises(ValueError, suite.history, replace(g, permission=PIN), suite.controls(g.path))
        for name, key, value in (("started", "event", "foreign"), ("reserved", "event", "foreign"),
                                 ("light.intent", "event", "foreign"), ("saturated.intent", "at", g.start+3),
                                 ("light.return", "at", g.start), ("checked", "at", g.start)):
            path = g.path/name
            doc = verify.read(path)
            path.rename(g.root/name)
            path.write_bytes(encode(dict(doc, **{key: value})))
            self.assertRaises(ValueError, check)
            (g.root/name).replace(path)
        p = g.path/"started"
        p.rename(g.root/"original")
        p.write_bytes(encode(dict(at=g.start+1, event=g.event(None, "started"))))
        # The sequence is still monotonic, but the bytes differ from 'checked'.
        self.assertRaises(ValueError, suite.settle, g, guard(g), clock=lambda: g.start+20)

    def test_intent_arm_return(self):
        g = self.spend()
        s = "light"
        hashes = dict.fromkeys(protocol.STAGES)
        hashes[s] = {"a": PIN}
        (g.path/(s+".intent")).write_bytes(encode(dict(at=g.start+2, event=g.event(s, "started"))))
        (g.path/(s+".return")).write_bytes(encode(dict(at=g.start+6, error=None)))
        x = Trace(protocol.settings(STEP, s, T), g.start+3, end=g.start+4)
        stage = verify.Stage(x, {}, (1,), "a"*16, g.start+5, g.start+2)
        def evaluate(previous=g.start, **changes):
            with patch.object(suite, "verify_stage", return_value=replace(stage, **changes)):
                return suite.evaluate(g, hashes, previous)[s]["status"]
        self.assertEqual(evaluate(), "passed")
        self.assertEqual(evaluate(first_arm=g.start+1), "failed")
        self.assertEqual(evaluate(previous=g.start+3), "failed")
        self.assertEqual(evaluate(stopped=g.start+7), "failed")

    def test_outcome_substitution(self):
        g = self.spend()
        signed = suite.settle(g, guard(g), clock=lambda: g.start+1)
        path = g.path/"outcome"
        doc = verify.read(path)
        path.rename(g.root/"original")
        path.write_bytes(encode(dict(doc, failures={})))
        self.assertRaises(ValueError, suite.sealed, g.path, signed)

    def test_orphaned_history(self):
        for orphan in (False, True):
            g = self.spend()
            (g.path/"light").mkdir()
            if orphan:
                (g.path/"light"/"partial").write_bytes(b"data without intent")
            signed = suite.settle(g, guard(g), clock=lambda: g.start+2)
            retry = grant(g.root, number=2, previous=signed, start=g.start+3)
            self.assertRaises(ValueError, suite.conduct, g, None, lambda: False, clock=lambda: g.start+2)
            if orphan:
                self.assertRaises(ValueError, suite.prior, retry)
            else:
                suite.prior(retry)

    def test_interrupted_overrun(self):
        g = self.spend()
        times = iter([g.start]*4+[g.work_deadline])
        def clock():
            return next(times)
        self.assertRaises(StopIteration, suite.conduct, g, lambda *args: None, lambda: True, clock=clock)
        self.assertFalse((g.path/"checked").exists())
        suite.settle(g, guard(g), clock=lambda: g.deadline)
        self.assertFalse(verify.read(g.path/"outcome")["safe"])
