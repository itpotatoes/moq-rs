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
        self.assertEqual(cap.rows["relay"][-1].record.inventory_sha256, api.cost.sample_digest(samples))
        self.assertEqual({r.record.media for r in cap.rows["relay"] if isinstance(r.record, c.DCut)}, {"visual", "tick"})
        with self.assertRaisesRegex(ValueError, "repeated meter"):
            cap.writer_prefix("relay", 1)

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
        kinds = ("gate", "i2_branches", "i2_pending", "i2_counters", "i2_stats", "writer_interval",
                 "i2_tail", "i2_disposal", "poll_totals", "terminal", "control", "shutdown")
        producers = {k: [encode([i+1, 10, k, "relay", {}])] for i, k in enumerate(kinds)}
        expected = dict.fromkeys(kinds, 1)
        proof = api.resource("relay", (64, 1, 65, False), producers, expected, 1024, 3)
        self.assertEqual(proof["burst"]["rows"], len(kinds))
        with self.assertRaisesRegex(ValueError, "journal loss"):
            api.resource("relay", (64, 1, 65, True), producers, expected, 1024, 3)
        with self.assertRaisesRegex(ValueError, "stalled queue"):
            api.resource("relay", (64, 32768, 65, False), producers, expected, 1024, 3)

    def test_availability(self):
        self.assertEqual(groups(dict(bits=[2**32-1]*13+[15])), tuple(range(420)))
        with self.assertRaises(ValueError):
            groups(dict(bits=[0]*13+[16]))
