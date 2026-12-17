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
            row = self.reconcile(peak, wait)
            self.assertEqual(row["peak_B"], max(peak, wait), "settled participant peak")
            self.assertEqual((row.get("sample_B"), row.get("wait4_B")), (peak, wait), "raw peaks")

    def test_generation(self):
        for args in (dict(start=8), dict(born=8)):
            with self.assertRaisesRegex(ValueError, "generation"):
                self.reconcile(30, 10, **args)

    def test_fields(self):
        for sample, wait in ((LIMIT+1, 1), (1, LIMIT+1), (12, -1)):
            with self.assertRaisesRegex(ValueError, "p23 peak_B"):
                self.reconcile(sample, wait)
        with self.assertRaisesRegex(ValueError, "p23 cpu_us"):
            self.reconcile(30, 40, cpu=18)
