from types import SimpleNamespace
from unittest import TestCase
from unittest.mock import patch

from i1.common import encode
from i2 import integration as api, schema as c
from i2.capture import native, telemetry
from i2.capture.integrate import Capture, groups
from i2.tests.capture.test_capture import H, SESSION, meter


class CaptureBridge(TestCase):
    def test_meter(self):
        # Replay the original W4 lock, range and tail fixture through the adapter.
        rows = []
        put = native.MeterLog.put

        def observe(log, seq, at, kind, x):
            rows.append((seq, at, kind, x))
            put(log, seq, at, kind, x)

        with patch.object(native.MeterLog, "put", observe):
            _, jobs = meter()
        cap = Capture.__new__(Capture)
        cap.time = SimpleNamespace(t0_us=100, drain_us=100)
        cap.sessions = {1: SESSION}
        cap.headers, cap.rows = {"relay": H}, {"relay": []}
        cap.sources, cap.native_ref = {"relay": SimpleNamespace(rows=rows)}, {}
        cap.jobs, cap.meters, cap.projected = {("relay", 1): jobs}, {}, set()
        _, inv, grid, result = cap.meter("relay", 1, 1, 118, witnesses={}, balances={}, proxied=True)
        self.assertEqual(grid["valid"], {0})
        self.assertEqual(result["status"], "unknown")
        self.assertEqual(inv.cut("visual").accepted_B, 16)
        samples, bins = api.readings(cap, "relay", 1)
        self.assertEqual(bins[0].pending_B, 16)
        self.assertEqual(bins[0].denials, ((120, "cc"),))
        self.assertEqual(cap.rows["relay"][-2].record.inventory_sha256, api.cost.sample_digest(samples))
        self.assertEqual(cap.rows["relay"][-1].record.evidence, samples[0].source)
        s, = [e.record for e in cap.rows["relay"] if isinstance(e.record, c.Settlement)]
        self.assertLessEqual(s.transport_disposal.seq, len(cap.rows["relay"]))
        disposal = cap.rows["relay"][s.transport_disposal.seq-1].record
        self.assertEqual(cap.native_ref[s.transport_disposal], disposal.evidence)
        self.assertEqual(disposal.series, "resource")
        self.assertEqual({r.record.media for r in cap.rows["relay"] if isinstance(r.record, c.DCut)}, {"visual", "tick"})
        with self.assertRaisesRegex(ValueError, "repeated meter"):
            cap.writer_prefix("relay", 1)

    def test_wire_options(self):
        from i2.capture.integrate import subscription
        fields = ("1234567890abcdef", 2, "pc.t0.base")
        self.assertEqual(subscription(*fields, "LargestObject", 0),
            "03003002030269321031323334353637383930616263646566056d656469610a70632e74302e62617365031001104080010102")
        self.assertTrue(subscription(*fields, "AbsoluteStart", 147).endswith("0403409300"))

    def test_writer_end(self):
        from i2.capture.integrate import writer_ends
        rows = [(1, 2999998, "poll", dict(stream=3, poll=1, start=2999997, end=2999998)),
                (2, 2999999, "revoke", {}),
                (3, 3010000, "sub_poll_span", dict(stage="Reset", stream=3, order=dict(at_us=3010000)))]
        self.assertEqual(writer_ends(rows)[1], 2999999)
        self.assertEqual(writer_ends(rows[::2])[1], 3010000)
        self.assertIsNone(writer_ends(rows[:1])[1])

    def test_committed_suffix(self):
        from i2.tests.replay.support import Events, binding, T
        f = Events()
        cap = Capture.__new__(Capture)
        cap.attempt, cap.time = f.attempt, f.time
        cap.dispatch, cap.work, cap.jobs, cap.native_ref = (), {}, {}, {}
        cap.rows, cap.headers = {"v0": []}, {"v0": c.Header.for_attempt(f.attempt, "v0")}
        cap.bindings = {(1, 18): binding(18, "view.v0")}
        cap.samples = {(0, i): {"dispatch_seq": 5+i} for i in (0, 1)}
        cap.fifo = {("v0", i): {} for i in (0, 1)}
        cap.links = {("v0", 1): [
            (1, T, "offer", dict(job=[18, 0, 0], lock_order=1, n=32, **{"class":"report"})),
            (2, T+33333, "offer", dict(job=[18, 0, 1], lock_order=2, n=32, **{"class":"report"})),
            (3, T+33334, "abandon", dict(job=[18, 0, 1], lock_order=3, bytes=32))]}
        cap.writers()
        self.assertEqual([(e.record.index, e.record.evidence) for e in cap.rows["v0"]
                          if isinstance(e.record, c.ReportFailure)], [(1, c.Ref("v0", 6))])

        # A bare connection terminal cannot identify a failed FIFO entry.
        cap.rows["v0"].clear()
        cap.links["v0", 1][-1] = (3, T+33334, "connection_end", dict(closed=True))
        cap.writers()
        self.assertFalse(any(isinstance(e.record, c.ReportFailure) for e in cap.rows["v0"]))

    def test_socket(self):
        values = {key: [0]*6 for key in telemetry.COUNTERS}
        values.update(sent=[2410, 3, 1, 3, 1, 10], inode=7, port=47801, sequence=4)
        final = dict(values, stopped=True, drops=0, overflow=False, errors=0, truncated=0, phase="final")
        arm = dict(inode=7, drops=0, buffers=[8388608]*2, port=47800)
        row = dict(values, through_D=True, bin=1, D=100000, t0=0, peer="127.0.0.1:47801")
        end = dict(row, drops=0, stopped=True, peers=1, bins=1)
        src = SimpleNamespace(rows=[(1, 0, "socket_arm", arm), (2, 120000, "socket_counts", final),
            (3, 120000, "i2_socket_bin", row), (4, 120000, "i2_socket_D", row), (5, 120000, "i2_socket_end", end)])
        timeline = SimpleNamespace(t0_us=0, drain_us=100000)
        result = api.socket_inventory(src, timeline, 47800, [47801])
        self.assertEqual(result[47800, 47801][2]["sent", 0], 2410)
        final["sent"] = [0]*6
        with self.assertRaisesRegex(ValueError, "socket balance"):
            api.socket_inventory(src, timeline, 47800, [47801])

    def test_burst(self):
        kinds = ("gate", "input_span", "i2_branches", "i2_pending", "i2_counters", "i2_stats", "writer_interval",
                 "i2_tail", "i2_disposal", "poll_totals", "terminal", "control", "shutdown")
        producers = {k: [encode([i+1, 10, k, "relay", {}])] for i, k in enumerate(kinds)}
        expected = dict.fromkeys(kinds, 1)
        proof = api.resource("relay", (64, 1, 65, False), producers, expected, 1024, 3, occupied_slots=1)
        self.assertEqual(proof["burst"]["rows"], len(kinds))
        reduced = {k:v for k,v in producers.items() if k != "input_span"}
        with self.assertRaisesRegex(ValueError, "producer census"):
            api.resource("relay", (64, 6, 65, False), reduced, dict.fromkeys(reduced,1), 1024, 3, occupied_slots=0)
        with self.assertRaisesRegex(ValueError, "journal loss"):
            api.resource("relay", (64, 1, 65, True), producers, expected, 1024, 3, occupied_slots=1)
        with self.assertRaisesRegex(ValueError, "stalled queue"):
            api.resource("relay", (64, 32768, 65, False), producers, expected, 1024, 3, occupied_slots=32768)

    def test_availability(self):
        self.assertEqual(groups(dict(bits=[2**32-1]*13+[15])), tuple(range(420)))
        with self.assertRaises(ValueError):
            groups(dict(bits=[0]*13+[16]))

    def test_control_prefixes(self):
        from i2.capture.integrate import complete_controls
        def stage(label, i):
            return 1, 2, "control", dict(name="SubscribeOk", request=i, stage=label, hex="aa")
        a, b = [stage("enqueue", i) for i in (2, 4)]
        def chain(i):
            return [stage("dequeue", i), (2, 2, "control_offer", dict(cursor=3, length=1, wire="aa")),
                    (3, 2, "control_progress", dict(accepted=1)), stage("encoded", i)]
        success = [a, b]+chain(2)+chain(4)
        self.assertTrue(complete_controls(success))
        for end in range(1, len(success)):
            self.assertFalse(complete_controls(success[:end]), end)
        for i in range(len(success)):
            self.assertFalse(complete_controls(success[:i]+success[i+1:]), i)
        for bad in [[a, b]+chain(4)+chain(2), [stage("enqueue_failed", 2)],
                    [a]+chain(2)[:-1]+[stage("encode_failed", 2)], success+[b]]:
            self.assertFalse(complete_controls(bad))

    def test_overlap(self):
        from i2.capture.integrate import reader_peak
        starts = [(i, 1, "raw_accept", dict(stream=i)) for i in range(16385)]
        ends = [(i, 1, "rx_aborted", dict(stream=i)) for i in range(16385)]
        self.assertEqual(reader_peak(starts[:-1]+ends[:-1]), 16384)
        with self.assertRaisesRegex(ValueError, "reader capacity"):
            reader_peak(starts+ends)
        with self.assertRaisesRegex(ValueError, "unowned reader"):
            reader_peak(ends+starts)
