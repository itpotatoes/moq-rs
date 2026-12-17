"""Offline rehearsal01 controls. No participants or fixed ports."""
from pathlib import Path
import unittest
from unittest.mock import patch

from i2.capture import safety
from i2.entry import supervisor as sup

LIMIT = 4 * safety.GIB
# guard.samples VmHWM, launcher wait4 peak, in rehearsal case order.
INVERTED = (
    (85393408, 84062208),
    (183103488, 182333440), (125763584, 124825600),
    (183750656, 182722560), (128430080, 127270912), (125861888, 124538880),
    (184688640, 183529472), (127746048, 126328832),
    (237375488, 234192896), (183578624, 181755904), (125947904, 124887040),
    (126390272, 124542976), (184102912, 182419456),
)


class Peaks(unittest.TestCase):
    def reconcile(self, sample, wait, *, start=7, born=7, cpu=20):
        seen = {"p23": dict(pid=23, start=start, cpu_us=19, peak_B=sample)}
        rows = [(0, 0, "spawn", None, dict(pid=23, start=7)),
                (1, 1, "exit", None, dict(pid=23, start=born, cpu_us=cpu, rss_B=wait))]
        with patch("i1.records.replay", lambda path, run, role, put: list(map(put, rows))):
            spawned, reaped = sup.exits(Path("offline"), 99, [], seen)
        safety.exits(seen, reaped, spawned)
        return reaped["p23"]

    def test_peaks(self):
        for peak, wait in (*INVERTED, (LIMIT, 1), (1, LIMIT)):
            try:
                row = self.reconcile(peak, wait)
            except ValueError as exc:
                self.fail(f"valid peak pair rejected {exc}")
            self.assertEqual(row["peak_B"], max(peak, wait), "settled participant peak")
            self.assertEqual((row.get("sample_B"), row.get("wait4_B")), (peak, wait), "raw peaks")

    def test_generation(self):
        for args in (dict(start=8), dict(born=8)):
            with self.assertRaisesRegex(ValueError, "p23 .*generation"):
                self.reconcile(30, 10, **args)

    def test_fields(self):
        for sample, wait in ((LIMIT+1, 1), (1, LIMIT+1), (12, -1)):
            with self.assertRaisesRegex(ValueError, "p23 peak_B"):
                self.reconcile(sample, wait)
        with self.assertRaisesRegex(ValueError, "p23 cpu_us"):
            self.reconcile(30, 40, cpu=18)


class Shutdown(unittest.TestCase):
    def test_failed_sender(self):
        from tempfile import TemporaryDirectory
        from types import SimpleNamespace
        import json
        for failed in ("relay", "v0"):
            with TemporaryDirectory() as tmp:
                obj = sup.Launcher.__new__(sup.Launcher)
                obj.dir = Path(tmp)
                obj.d = SimpleNamespace(join=10, watchdog=12, stop=14, reap=16)
                obj.ctx = SimpleNamespace(run="offline")
                obj.children = {r: sup.Child(r, None, 1) for r in ("proxy", "relay", "v0", "shared")}
                tick = [0]
                obj.clock = lambda: tick[0]
                obj.sleep = lambda _: None
                events, snapshots = [], {}
                obj.put = lambda event, **kw: events.append((event, tick[0], kw))
                marker = obj.dir/"proxy.sender_failed"

                def poll():
                    tick[0] += 1
                    t = tick[0]
                    if t == 1:
                        obj.children["shared"].status = 1
                    snapshots[t] = (json.loads(marker.read_bytes()) if marker.exists() else None,
                                    (obj.dir/"drain").exists())
                    if t == 2:
                        obj.children[failed].status = 1
                    if t == 3:
                        obj.children["proxy"].status = 1
                    if t == 4:
                        (obj.dir/("relay.quiet" if failed=="v0" else "v0.quiet")).touch()
                    if t == 5:
                        for child in obj.children.values():
                            if child.status is None:
                                child.status = 0

                obj.poll = poll
                obj.finish("released")
                self.assertIsNone(snapshots[2][0], "non-sender stopped proxy")
                record = snapshots[3][0]
                self.assertIsNotNone(record, "proxy left waiting for impossible quiet")
                self.assertEqual((record["role"], record["status"], record["at"]), (failed, 1, 2))
                self.assertFalse(snapshots[4][1], "live peer still sending")
                self.assertEqual([t for event,t,_ in events if event=="drain"], [4], "quiescent drain")
                self.assertEqual(obj.children[failed].status, 1)

    def test_quiet_sender(self):
        from tempfile import TemporaryDirectory
        from types import SimpleNamespace
        with TemporaryDirectory() as tmp:
            obj = sup.Launcher.__new__(sup.Launcher)
            obj.dir = Path(tmp)
            obj.d = SimpleNamespace(join=10, watchdog=12, stop=14, reap=16)
            obj.ctx = SimpleNamespace(run="offline")
            obj.children = {r: sup.Child(r, None, 1) for r in ("proxy", "relay", "v0")}
            (obj.dir/"relay.quiet").touch()
            (obj.dir/"v0.quiet").touch()
            obj.children["relay"].status = 0
            obj.clock = lambda: 1
            obj.sleep = lambda _: None
            obj.put = lambda *args, **kw: None
            def poll():
                if obj.children["v0"].status is None:
                    obj.children["v0"].status = 0
                else:
                    obj.children["proxy"].status = 0
            obj.poll = poll
            obj.finish("released")
            self.assertFalse((obj.dir/"proxy.sender_failed").exists(), "positive quiet ignored")
            self.assertTrue((obj.dir/"drain").exists(), "missing successful drain")
