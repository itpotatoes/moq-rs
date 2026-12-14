"""Hand cases independent of the Rust synthetic suite."""
from copy import deepcopy
from dataclasses import replace
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest import TestCase
from unittest.mock import patch

from i1.common import encode
from i2 import schema as c
from i2.link import media, protocol, suite, verify
from i2.link.replay import eligibility, replay, tails, wake, Trace
from i2.tests.link.fixtures import grant, guard, mock_platform, PIN, STEP

P = c.Profile.PRESSURE
A = c.Profile.AMPLE
T = 100_000
SMALL = [
    {"input": [T, T, 0, 1, 4096, 0, 4096, T, False]},
    {"debit": [T, 1, 4096, 0, 0, T, 13600000]},
    {"input": [T, T, 0, 2, 1200, 0, 1200, T, False]},
    {"poll": [T, T, T+706, T+1, 705, T+706, "timer"]},
    {"debit": [T+706, 2, 1200, 0, 1600000, T+706, 13600000]},
    {"poll": [T+706, T+706, T+10000, T+707, 9293, T+10000, "timer"]},
    {"send": [T+10000, T+10001, 0, 1, 4096, T+10000]},
    {"poll": [T+10001, T+10002, T+10706, T+10706, 0, T+10706, "recheck"]},
    {"send": [T+10706, T+10706, 0, 2, 1200, T+10706]},
    {"done": [T+10707, T+10708]},
]


def play(rows):
    return replay(P, "light", T, T-1, enumerate(rows, 1))


class Link(TestCase):
    def test_settings(self):
        self.assertEqual(protocol.settings(STEP, "saturated", T)["edges"],
                         [[T+2300000, 32621130], [T+4700000, 78290712]])
        self.assertEqual(protocol.settings(P, "preload", T)["edges"], [[T+500000, 66000000]])
        self.assertEqual(protocol.settings(P, "light", T)["rate"], 13600000)
        self.assertEqual(protocol.settings(STEP, "light", T)["rate"], 32621130)
        self.assertEqual(protocol.settings(STEP, "media", T)["edges"], [[3100000, 32621130], [9100000, 78290712]])
        self.assertEqual(protocol.settings(A, "preload", T)["edges"], [])
        self.assertEqual(protocol.settings(P, "media", T)["rate"], 13600000)
        self.assertEqual(protocol.settings(A, "peak", T)["limit"], 262144)
        self.assertEqual(protocol.settings(P, "peak", T)["limit"], 85000)
        self.assertEqual(protocol.settings(A, "media", T)["ports"], [47800, 47802, 47805])
        self.assertEqual(protocol.settings(A, "peak", T)["ports"], [47810, 47811, 47812])
        for p in c.Profile:
            a, b, d, e = (list(protocol.offers(p, s)) for s in protocol.STAGES)
            self.assertEqual(a, [(i*25000, i%2, 96) for i in range(60)])
            self.assertEqual((len(b), b[-1]), (70000, (6999900, 0, 1200)))
            self.assertEqual(d[:2], [(0, 0, 4096), (60000, 0, 4096)])
            self.assertEqual(len(d), 194 if p == P else 386)
            self.assertEqual(d[-1], (480000, 0, 1000))
            self.assertEqual((len(e), e[204], e[-1]), (6120, (33333, 0, 1200), (966666, 0, 1200)))

    def test_protocol_pin(self):
        f = Path(__file__).resolve()
        doc = protocol.protocol(P, f, f, f)
        for filename in ("i2/link/verify.py", "i1/launch.py", "i1/schema.py", "i1/records.py",
                         "i1/guard.py", "i1/pins.py"):
            self.assertEqual(doc["sources"].get(filename), protocol.file_sha(Path(filename)))
        self.assertEqual(doc["wrapper"], protocol.file_sha(f))
        self.assertEqual(doc["stages"], ["light", "saturated", "preload", "peak"])
        self.assertEqual(doc["wall"], 45000000)
        with patch.object(protocol.socket, "socket") as sock:
            fake = sock.return_value.__enter__.return_value
            fake.getsockopt.return_value = 8388608
            self.assertEqual(protocol.preflight(), [4194304, 8388608])
            fake.setsockopt.assert_called_once_with(protocol.socket.SOL_SOCKET, protocol.socket.SO_RCVBUF, 4194304)
            fake.bind.assert_not_called()

    def test_deadlines(self):
        self.assertEqual(eligibility(0, 13600000, 0, 1200, []), 706)
        self.assertEqual(eligibility(0, 13600000, 0, 1200, [(100, 66000000)]), 225)
        self.assertEqual(eligibility(0, 13600000, 350*8000000, 1200, []), 500)
        self.assertEqual(wake(0, 100, [[(100,)], []], [[100, 1]]), (100, 0, 0))
        self.assertEqual(wake(0, 100, [[(100,)], []], []), (100, 1, 0))
        self.assertEqual(wake(0, None, [[], [(10000,)]], []), (10000, 2, 1))
        self.assertEqual(wake(0, None, [[], []], []), (10000, 3, 0))
        self.assertEqual(wake(50, 40, [[], []], []), (40, 1, 0))

    def test_replay(self):
        try:
            x = play(SMALL)
        except Exception as exc:
            self.fail(str(exc))
        self.assertEqual(x.peak, 4096)
        self.assertEqual(x.totals[0]["input_B"], 5296)
        self.assertEqual(x.totals[0]["send"], 2)
        self.assertEqual(x.series[0, "timer"], [(100706, 0), (110000, 0)])
        self.assertEqual(x.series[0, "propagation"], [(110001, 1), (110706, 0)])
        self.assertIn("up/timer", x.pending)
        self.assertNotIn("up/eligibility", x.pending)
        self.assertEqual(list(x.rates())[2]["serviced_bps"], 5296*80)
        for i, j, bad, reason in [
            (0, 4, 4097, "datagram bounds"), (0, 5, 1, "admission"),
            (0, 6, 1, "queue after"), (0, 8, True, "admission"),
            (1, 0, T-1, "operation clock"), (1, 1, 2, "^FIFO$"),
            (1, 4, 1, "debit credit"), (1, 5, T-1, "eligibility"),
            (2, 3, 1, "duplicate packet"), (3, 2, T+1000, "requested wake"),
            (3, 4, 706, "requested wake"), (3, 5, T+705, "negative timer slip"),
            (4, 6, 66000000, "eligibility"), (6, 3, 2, "propagation FIFO"),
            (6, 5, T+9999, "early send"), (7, 6, "timer", "effective wait"),
            (8, 2, 1, "early send"), (8, 4, 1199, "propagation FIFO")]:
            with self.subTest(i=i, j=j):
                damaged = deepcopy(SMALL)
                next(iter(damaged[i].values()))[j] = bad
                self.assertRaisesRegex(ValueError, reason, play, damaged)
        self.assertRaisesRegex(ValueError, "missing drain", play, SMALL[:-1])
        self.assertRaisesRegex(ValueError, "deferred", play, SMALL[:1]+SMALL[2:])
        self.assertRaisesRegex(ValueError, "sequence", play, SMALL+SMALL)
        self.assertRaisesRegex(ValueError, "unresolved", play, SMALL[:3]+[dict(done=[T+1, T+1])])
        early = deepcopy(SMALL)
        early[3]["poll"][6] = "interrupt"
        early[5]["poll"][6] = "input"
        self.assertIn("down/timer", play(early).pending)
        idle = play([dict(poll=[T, T, T+10000, T, 10000, T+30001, "timer"]),
                     dict(done=[T+30002, T+30002])])
        self.assertEqual(idle.series[0, "idle"], [(T+30001, 20001)])
        self.assertFalse(idle.faults)

    def test_edge(self):
        edge = T+500000
        rows = [dict(input=[edge-1, edge-1, 0, 1, 4096, 0, 4096, edge-1, False]),
                dict(debit=[edge-1, 1, 4096, 0, 0, edge-1, 13600000]),
                dict(input=[edge-1, edge-1, 0, 2, 1200, 0, 1200, edge-1, False]),
                dict(poll=[edge-1, edge-1, edge, edge-1, 1, edge, "timer"]),
                dict(edge=[edge, edge, 66000000, 1200, 13600000]),
                dict(debit=[edge+146, 2, 1200, 0, 49600000, edge+146, 66000000]),
                dict(send=[edge+9999, edge+9999, 0, 1, 4096, edge+9999]),
                dict(send=[edge+10146, edge+10146, 0, 2, 1200, edge+10146]),
                dict(done=[edge+10146, edge+10146])]
        def run(items):
            return replay(P, "preload", T, T-1, enumerate(items, 1))
        try:
            self.assertFalse(run(rows).faults)
        except Exception as exc:
            self.fail(str(exc))
        self.assertRaisesRegex(ValueError, "missing edge", run, rows[:4]+rows[5:])
        bad = deepcopy(rows)
        bad[4]["edge"][4] = 0
        self.assertRaisesRegex(ValueError, "edge credit", run, bad)
        bad = deepcopy(rows)
        bad[4]["edge"][2] = 13600000
        self.assertRaisesRegex(ValueError, "edge application", run, bad)
        bad = deepcopy(rows)
        bad[4]["edge"][0] = edge+5001
        bad[5]["debit"][0] = edge+5001
        bad[5]["debit"][4] = (4096-1200)*8000000
        bad[7]["send"] = [edge+15001, edge+15001, 0, 2, 1200, edge+15001]
        bad[8]["done"] = [edge+15001, edge+15001]
        faults = run(bad).faults
        self.assertIn(("edge late", edge+5001), faults)
        self.assertIn(("edge service", edge+5001), faults)

    def test_tails(self):
        self.assertFalse(tails([5000]*99+[20000])["bad"])
        self.assertTrue(tails([5001]*2+[0]*98)["bad"])
        self.assertTrue(tails([0]*99+[20001])["bad"])
        self.assertFalse(tails([20001], False)["bad"])
        self.assertFalse(tails([2000])["warning"])
        self.assertTrue(tails([2001])["warning"])
        self.assertIsNone(tails([])["p99"])
        x = Trace(protocol.settings(STEP, "saturated", T), T-1)
        x.series[0, "timer"].append((1, 6000))
        self.assertIn("down/timer", x.close().faults)
        self.assertNotIn("up/timer", x.pending)

    def test_thresholds(self):
        verify.light([10000]+[11000]*28+[13000])
        for ds in ([10000]*29, [10000]*29+[13001], [9999]+[10000]*29, [11000]*28+[11001]*2):
            self.assertRaises(ValueError, verify.light, ds)
        for rate, minimum in [(78290712, 20551312), (32621130, 8563047), (66000000, 17325000), (13600000, 3570000)]:
            verify.window(rate, rate//4, minimum, 1900000)
            self.assertRaises(ValueError, verify.window, rate, rate//4, minimum-1, 1900000)
            self.assertRaises(ValueError, verify.window, rate, rate//4, minimum, 1899999)
        for sink in (9700, 10300):
            verify.window(40000, sink, 10500, 1900000)
        for sink in (9699, 10301):
            self.assertRaises(ValueError, verify.window, 40000, sink, 10500, 1900000)

    def test_peak_and_preload(self):
        x = Trace(protocol.settings(A, "peak", T), T-1)
        x.totals[0].update(input=6120, send=6120)
        verify.peak(x)
        x.plan = protocol.settings(P, "peak", T)
        self.assertRaises(ValueError, verify.peak, x)
        x.totals[0].update(drop=1)
        x.peak = 83799
        self.assertRaises(ValueError, verify.peak, x)
        x.peak = 83800
        verify.peak(x)
        x.totals[0]["send"] = 0
        self.assertRaises(ValueError, verify.peak, x)
        x.plan = protocol.settings(A, "preload", T)
        x.inputs = [(T, 0, 1, 4096, False), (T+60000, 0, 2, 4096, False), (T+480000, 0, 3, 1000, False)]
        x.queue = [(T+480000, 1000)]
        x.services = [(T+505000, 3, 1000)]
        x.peak = 261144
        self.assertRaises(ValueError, verify.preload, x)
        x.peak = 261145
        self.assertEqual(verify.preload(x)["first_service_us"], 5000)
        x.services[0] = (T+505001, 3, 1000)
        self.assertRaises(ValueError, verify.preload, x)
        x.services[0] = (T+505000, 3, 1000)
        x.inputs[-1] = (T+500000, 0, 3, 1000, False)
        self.assertRaisesRegex(ValueError, "arrivals", verify.preload, x)

    def test_traffic(self):
        x = Trace(protocol.settings(A, "light", T), T-1, end=T+1475000+160000)
        tx, rx = [], []
        for i in range(60):
            t = T+i*25000
            tx.append(dict(tx=[i+1, i%2, 96, t, t, t]))
            rx.append(dict(rx=[i+1, i%2, 96, t+10000]))
            x.inputs.append((t, i%2, i+1, 96, False))
            x.sent.append((t+10001, i%2, i+1, 96, t+10000, t+10000))
        events = []
        try:
            verify.traffic(x, tx, rx, x.end, lambda at, record: events.append(record.action))
        except Exception as exc:
            self.fail(str(exc))
        self.assertEqual(events.count("tx"), 60)
        self.assertEqual(events.count("rx"), 60)
        for index, value in ((0, 2), (1, 1), (2, 95), (3, T-1), (4, T-1)):
            bad = deepcopy(tx)
            bad[0]["tx"][index] = value
            self.assertRaisesRegex(ValueError, "TX plan", verify.traffic, x, bad, rx, x.end)
        for index, value in ((0, 2), (1, 1), (2, 95)):
            bad = deepcopy(rx)
            bad[0]["rx"][index] = value
            self.assertRaisesRegex(ValueError, "RX identity", verify.traffic, x, tx, bad, x.end)
        self.assertRaises(ValueError, verify.traffic, x, tx, rx[:-1], x.end)
        x.inputs[0] = (T-1, 0, 1, 96, False)
        self.assertRaisesRegex(ValueError, "ingress", verify.traffic, x, tx, rx, x.end)
        x.inputs[0] = (T, 0, 1, 96, False)
        x.sent[0] = (T+10001, 0, 1, 96, T+10001, T+10000)
        self.assertRaisesRegex(ValueError, "egress", verify.traffic, x, tx, rx, x.end)
        x.sent[0] = (T+10001, 0, 1, 96, T+10000, T+10000)
        x.end -= 1
        self.assertRaisesRegex(ValueError, "drain", verify.traffic, x, tx, rx, x.end)

    def test_windows(self):
        x = Trace(protocol.settings(P, "saturated", T), T-1)
        x.edges = [(2400000, 2400000, 1), (4800000, 4800000, 2)]
        x.totals[0]["drop"] = 1
        received = []
        for i, (start, target) in enumerate(((300000, 66000000), (2600000, 13600000), (5000000, 66000000))):
            x.queue.extend([(start, 1), (start+1900000, 0)])
            x.inputs.append((start, 0, i, target*105//400, True))
            received.append((i, 0, target//4, start))
        try:
            result = verify.saturation(x, received)
        except Exception as exc:
            self.fail(str(exc))
        self.assertEqual([r["busy_us"] for r in result], [1900000]*3)
        self.assertEqual([r["target"] for r in result], [66000000, 13600000, 66000000])
        x.queue[3] = (4499999, 0)
        self.assertRaisesRegex(ValueError, "busy", verify.saturation, x, received)
        x.queue[3] = (4500000, 0)
        x.edges[0] = (2400000, 2400000, 0)
        self.assertRaisesRegex(ValueError, "backlog", verify.saturation, x, received)

    def test_sockets(self):
        arm = dict(port=47810, requested=4194304, readback=8388608, overflow=1, inode=100, drops=0, at=1)
        self.assertEqual(verify.socket_fence(arm, [100, 0, 10], 47810, 2, 9), 100)
        for key in arm:
            bad = dict(arm)
            bad[key] += 10
            self.assertRaises(ValueError, verify.socket_fence, bad, [100, 0, 10], 47810, 2, 9)
        for final in ([100, 1, 10], [99, 0, 10], [100, 0, 8]):
            self.assertRaises(ValueError, verify.socket_fence, arm, final, 47810, 2, 9)
        leg = media.Leg((9, 10800), (0, 0), (1, 1200), (7, 8400), (1, 1200), (0, 0),
                        1, 10, True, 0, True, c.Ref("meter", 1))
        leg.reconcile()
        for key, v in (("sealed", False), ("eagain", False), ("truncated", 1), ("losses", (1, 1200)),
                       ("unread", (1, 1199)), ("read", (6, 8400))):
            self.assertRaises(ValueError, replace(leg, **{key: v}).reconcile)
        self.assertEqual(len(media.peers(False)), 10)
        self.assertEqual(media.peers(True), {(47800, 47805), (47805, 47802), (47805, 47800), (47802, 47805)})
        self.assertRaises(ValueError, media.reconcile, play(SMALL), {})


class Reservations(TestCase):
    def setUp(self):
        tmp = TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.g = grant(Path(tmp.name))

    def spend(self, g):
        suite.reserve(g, clock=lambda: g.start, platform=mock_platform)

    def test_preflight(self):
        g = self.g
        self.assertRaises(ValueError, suite.reserve, g, clock=lambda: g.start, platform=lambda: [4194304, 212992])
        self.assertFalse(g.path.exists())
        self.assertEqual(verify.read(g.root/("blocked-"+g.attempt.run))["actual"], [4194304, 212992])
        self.assertRaises(ValueError, suite.reserve, g, clock=lambda: g.deadline, platform=mock_platform)
        self.spend(g)
        self.assertRaises(ValueError, self.spend, g)
        self.assertEqual(len(verify.read(g.path/"reserved")["stages"]), 4)
        third = grant(g.root, number=3, previous=PIN)
        self.assertRaisesRegex(ValueError, "suite ceiling", third.binding)

    def test_crash_and_retry(self):
        g = self.g
        self.spend(g)
        def interrupted(stage, path, deadline):
            (path/"partial").write_bytes(b"incomplete")
            raise KeyboardInterrupt
        self.assertRaises(KeyboardInterrupt, suite.conduct, g, interrupted, lambda: True, clock=lambda: g.start)
        retry = grant(g.root, number=2, start=g.start+10, previous=PIN)
        self.assertRaises(OSError, self.spend, retry)
        first = suite.settle(g, guard(g), clock=lambda: g.start+1)
        self.assertRaises(ValueError, suite.conduct, g, None, lambda: False, clock=lambda: g.start+2)
        doc = verify.read(g.path/"outcome")
        self.assertEqual(doc["status"], "failed")
        self.assertEqual([e["status"] for e in doc["stages"]], ["started"]+["unstarted"]*3)
        self.assertEqual(doc["grades"]["light"]["status"], "interrupted")
        self.assertRaises(ValueError, self.spend, retry)
        retry = replace(retry, previous=first)
        self.assertRaises(ValueError, self.spend, replace(retry, protocol="e"*64))
        self.assertRaises(ValueError, self.spend, replace(retry, permission=g.permission))
        self.spend(retry)
        self.assertRaises(ValueError, self.spend, retry)

    def test_guard(self):
        g = self.g
        self.spend(g)
        suite.conduct(g, None, lambda: False, clock=lambda: g.start)
        self.assertRaises(FileExistsError, suite.conduct, g, None, lambda: False, clock=lambda: g.start)
        first = suite.settle(g, dict(guard(g), no_veto=False), clock=lambda: g.start+2)
        self.assertFalse(verify.read(g.path/"outcome")["safe"])
        self.assertRaises(ValueError, self.spend, grant(g.root, number=2, start=g.start+10, previous=first))
        self.assertEqual(suite.status_of({"a": dict(status="pending")}, {}, True), "pending")
        self.assertEqual(suite.status_of({"a": dict(status="passed")}, {}, False), "failed")
        self.assertEqual(suite.status_of({"a": dict(status="passed")}, {}, True), "passed")

    def test_wall(self):
        g = self.g
        self.spend(g)
        self.assertRaises(ValueError, suite.settle, g, guard(g), clock=lambda: g.deadline+1)
        self.assertFalse(verify.read(g.path/"outcome")["safe"])


class Evidence(TestCase):
    def setUp(self):
        tmp = TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.g = grant(Path(tmp.name))

    def test_handoff(self):
        g = self.g
        suite.reserve(g, clock=lambda: g.start, platform=mock_platform)
        def collect(stage, path, deadline):
            (path/"data").write_bytes(encode(stage))
        def verify_one(path, attempt, stage, pin, hashes):
            i = protocol.STAGES.index(stage)
            trace = Trace(protocol.settings(STEP, stage, T), g.start+100+i)
            trace.end = trace.start
            return verify.Stage(trace, {}, (i+1,), str(i), trace.end, trace.start)
        ticks = iter([g.start]+[g.start+100+i for i in range(4) for _ in range(4)]+[g.start+200])
        with patch.object(suite, "verify_stage", side_effect=verify_one) as check:
            suite.conduct(g, collect, lambda: True, clock=lambda: next(ticks))
            self.assertEqual(check.call_count, 4)
            signed = suite.settle(g, guard(g), clock=lambda: g.start+201)
            try:
                result = suite.handoff(g, signed, PIN)
            except Exception as exc:
                self.fail(str(exc))
            check.side_effect = ValueError("damaged during independent replay")
            self.assertRaises(ValueError, suite.handoff, g, signed, PIN)
            check.side_effect = verify_one
            self.assertEqual(result["event"]["status"], "handoff")
            self.assertRaisesRegex(ValueError, "signed outcome", suite.handoff, g, "0"*64, PIN)
            self.assertRaisesRegex(ValueError, "review", suite.handoff, g, signed, "")
            self.assertRaisesRegex(ValueError, "binding", suite.handoff, replace(g, protocol="b"*64), signed, PIN)
            self.assertRaisesRegex(ValueError, "retry eligibility", suite.reserve,
                                   grant(g.root, number=2, previous=signed, start=g.start+202),
                                   clock=lambda: g.start+203, platform=mock_platform)
            (g.path/"light"/"data").write_bytes(b"")
            self.assertRaisesRegex(ValueError, "independent stage", suite.handoff, g, signed, PIN)

    def test_remaining_stages(self):
        g = self.g
        suite.reserve(g, clock=lambda: g.start, platform=mock_platform)
        called = []
        def capture(stage, path, deadline):
            called.append(stage)
            if stage == "light":
                raise OSError("ordinary")
        with patch.object(suite, "verify_stage", side_effect=ValueError("damage")) as check:
            suite.conduct(g, capture, lambda: True, clock=lambda: g.start)
        self.assertEqual(called, list(protocol.STAGES))
        self.assertEqual(check.call_count, 4)
        checked = verify.read(g.path/"checked")
        self.assertEqual(checked["failures"], {"light": "ordinary"})
        self.assertTrue(all(x["status"] == "failed" for x in checked["grades"].values()))

    def test_guard_action(self):
        g = self.g
        suite.reserve(g, clock=lambda: g.start, platform=mock_platform)
        suite.settle(g, dict(guard(g), action="e"*64), clock=lambda: g.start)
        self.assertFalse(verify.read(g.path/"outcome")["safe"])

    def test_shards(self):
        root = self.g.root
        f = root/"tx.0000"
        f.write_bytes(b'{"tx":[1,0,96,0,0,0]}\n')
        sealed = verify.inventory(root)
        def rows(n):
            return list(verify.rows(root, "tx", n, sealed))
        self.assertEqual(rows(1)[0]["tx"][0], 1)
        self.assertRaisesRegex(ValueError, "missing", rows, 2)
        f.write_bytes(b'{"tx":[2,0,96,0,0,0]}\n')
        self.assertRaisesRegex(ValueError, "digest", rows, 1)
        f.write_bytes(b"[]\n[]\n")
        # A valid digest for the first row isolates the trailing-data check.
        from i1.common import digest
        sealed["tx.0000"] = digest(b"[]\n")
        self.assertRaisesRegex(ValueError, "extra", rows, 1)
        f.write_bytes(b" "*254+b"[]\n")
        sealed = verify.inventory(root)
        self.assertRaisesRegex(ValueError, "oversized", rows, 1)

    def test_leg_totals(self):
        leg = media.Leg((1, 1200), (0, 0), (0, 0), (1, 1200), (0, 0), (0, 0),
                        1, T+100, True, 0, True, c.Ref("meter", 1))
        x = Trace(protocol.settings(STEP, "media", T), T-1, end=T+50)
        for i in range(2):
            x.add(T, i, "input", 1200)
            x.add(T+5, i, "send", 1200)
            x.sent.append((T+5, i, i+1, 1200, T+4, T+4))
        legs = dict.fromkeys(media.peers(False), leg)
        self.assertFalse(media.reconcile(x, legs).pending)
        legs[47800, 47805] = replace(leg, read=(1, 1199), sent=(1, 1199))
        self.assertRaisesRegex(ValueError, "proxy leg", media.reconcile, x, legs)
        legs[47800, 47805] = replace(leg, cutoff=T-1)
        self.assertRaisesRegex(ValueError, "input interval", media.reconcile, x, legs)
        legs[47800, 47805] = leg
        x.totals[1]["send_B"] += 1
        self.assertRaisesRegex(ValueError, "proxy leg", media.reconcile, x, legs)
        x.totals[1]["send_B"] -= 1
        legs[47801, 47800] = replace(leg, read=(0, 0), post_cut=(1, 1200))
        self.assertIn(("direct", (47801, 47800)), media.reconcile(x, legs).pending)

    def test_sealed_stage(self):
        g = self.g
        s = "light"
        root = g.root
        (root/"settings").write_bytes(encode(protocol.settings(STEP, s, T)))
        (root/"proxy.0000").write_bytes(encode([1, dict(done=[T, T])]))
        arms = []
        for port in protocol.PROBE_PORTS:
            arm = dict(port=port, requested=4194304, readback=8388608, overflow=1,
                       inode=port, drops=0, at=T-10)
            arms.append([arm, [port, 0, T+1]])
        meta = dict(header=c.Header.for_attempt(g.attempt, "proxy.light").as_dict(), pin=PIN, start=T-5,
                    stop=T+2, through=T+1, process="1"*16, sockets=arms, rows=dict(proxy=1, tx=0, rx=0),
                    lost=0, truncated=0, exit=0, eagain=True)
        def check(doc, hashes=None):
            (root/"capture").write_bytes(encode(doc))
            return verify.verify_stage(root, g.attempt, s, PIN, hashes or verify.inventory(root))
        with patch.object(verify, "traffic", return_value={}):
            self.assertEqual(check(meta).trace.end, T)
            baseline = verify.inventory(root)
            for key, value, reason in [
                ("header", dict(meta["header"], run="0"*16), "stage binding"),
                ("pin", "0"*64, "stage binding"), ("lost", 1, "closure fault"),
                ("exit", -1, "integer"), ("eagain", False, "missing cutoff"),
                ("stop", T+45000000, "stage clock"), ("process", "", "process generation")]:
                self.assertRaisesRegex(ValueError, reason, check, dict(meta, **{key: value}))
            (root/"unsealed").touch()
            self.assertRaisesRegex(ValueError, "artifact integrity", check, meta, baseline)
            (root/"unsealed").unlink()
            wrong = deepcopy(meta)
            wrong["sockets"][0][0]["inode"] = wrong["sockets"][0][1][0] = 47811
            self.assertRaisesRegex(ValueError, "socket overlap", check, wrong)
            (root/"extra").touch()
            self.assertRaisesRegex(ValueError, "file set", check, meta)
            (root/"extra").unlink()
            (root/"settings").write_bytes(encode(protocol.settings(A, s, T)))
            self.assertRaisesRegex(ValueError, "stage settings", check, meta)

    def test_gaps(self):
        data = deepcopy(SMALL)
        data[5]["poll"][5] += 20001
        data[6]["send"][0:2] = [T+30001, T+30001]
        data[7] = dict(send=[T+30001, T+30001, 0, 2, 1200, T+10706])
        data[8:] = [dict(done=[T+30001, T+30001])]
        result = play(data)
        self.assertIn(("send gap", 0, T+30001), result.faults)
        self.assertIn("down/propagation", result.faults)
        self.assertIn("down/timer", result.faults)
        data = deepcopy(SMALL)
        data[3]["poll"][5] = T+20001
        data[4]["debit"][0] = T+20001
        data[4]["debit"][4] = (4096-1200)*8000000
        data[5:] = [dict(send=[T+20001, T+20001, 0, 1, 4096, T+10000]),
                    dict(send=[T+30001, T+30001, 0, 2, 1200, T+30001]), dict(done=[T+30001, T+30001])]
        result = play(data)
        self.assertIn(("service gap", T+20001), result.faults)
        self.assertIn("down/eligibility", result.faults)

    def test_event_emissions(self):
        events, order, polls = [], [], []
        def emit(at, row):
            if isinstance(row, c.Timer):
                polls.append(row)
                if row.poll:
                    order.append(row.poll.decision_seq)
                self.assertEqual(at, row.actual_us)
            order.append(row.proxy_seq)
            events.append((at, row.action))
        replay(P, "light", T, T-1, enumerate(SMALL, 1), emit)
        self.assertEqual([action for _, action in events],
                         ["input", "queued", "debit", "propagate", "input", "queued", "wake",
                          "debit", "propagate", "wake", "send", "wake", "send"])
        self.assertEqual(events[10][0], T+10001)
        self.assertEqual(order, list(range(1, 17)))
        self.assertEqual([r.slip_us for r in polls], [0, 0, None])
        self.assertEqual(polls[0].poll, c.PollTiming(7, T, T+1, 705, "expired"))
        self.assertEqual((polls[-1].poll.cause, polls[-1].poll.timeout_us), ("recheck", None))
        for cause, expected in (("interrupt", "interrupted"), ("input", "input_ready")):
            rows = [dict(poll=[T, T, T+10000, T, 10000, T+31000, cause]),
                    dict(done=[T+31000, T+31000])]
            replay(P, "light", T, T-1, enumerate(rows, 1), emit)
            self.assertEqual(polls[-1].poll.cause, expected)
            self.assertIsNone(polls[-1].slip_us)

    def test_media_proof(self):
        g = self.g
        proof = dict(version="mv.i2.handoff.2", binding=g.binding(), review="b"*64,
                     service=c.SERVICES[1].as_dict(), event=g.event(None, "handoff", PIN), outcome=PIN)
        from i1.common import digest
        from i2.tests.link.fixtures import attempt
        a = attempt(media=True)
        timeline = c.Timeline(a.slot.fixture, 0, 20_000_000, 34_700_000, 37_000_000)
        def call(doc, sha=None):
            return media.verify_media(g.root, a, timeline, PIN, {}, doc, sha or digest(encode(doc)), {})
        trace = Trace(protocol.settings(STEP, "media", timeline.t0_us), 10, end=37_000_000)
        stage = verify.Stage(trace, {}, (), "1"*16, 37_000_001, 1)
        with patch.object(media, "verify_stage", return_value=stage), patch.object(media, "reconcile", return_value=1):
            self.assertEqual(call(proof), 1)
            self.assertRaises(ValueError, call, proof, "0"*64)
            self.assertRaises(ValueError, call, dict(proof, outcome="0"*64))
            self.assertRaises(ValueError, call, dict(proof, service=c.SERVICES[0].as_dict()))
            self.assertRaises(ValueError, call, dict(proof, binding=dict(g.binding(), protocol="1"*64)))
            for field in ("review", "binding"):
                self.assertRaises(ValueError, call, {k: v for k, v in proof.items() if k != field})
            for bad in (dict(proof, extra=1), dict(proof, review=""), dict(proof, binding=dict(protocol=PIN)),
                        dict(proof, event=dict(proof["event"], suite_try=2))):
                self.assertRaises(ValueError, call, bad)
            self.assertRaises(ValueError, call, dict(proof, binding=dict(g.binding(), deadline=g.deadline+1)))
            for change in (dict(run=a.run), dict(slot=dict(g.binding()["attempt"]["slot"], profile="Ample"))):
                binding = dict(g.binding(), attempt=dict(g.binding()["attempt"], **change))
                self.assertRaises(ValueError, call, dict(proof, binding=binding))
            trace.end -= 1
            self.assertRaisesRegex(ValueError, "media clock", call, proof)

    def test_unreadable_inventory(self):
        g = self.g
        suite.reserve(g, clock=lambda: g.start, platform=mock_platform)
        def capture(stage, path, deadline):
            if stage == "light":
                (path/"not_a_shard").mkdir()
        suite.conduct(g, capture, lambda: True, clock=lambda: g.start)
        suite.settle(g, guard(g), clock=lambda: g.start+1)
        doc = verify.read(g.path/"outcome")
        self.assertIn("inventory_error", doc["artifacts"]["light"])
        self.assertEqual(set(doc["grades"]), set(protocol.STAGES))
        self.assertFalse(doc["safe"])
