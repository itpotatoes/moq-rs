"""§7.2 rows 1-13: order, authorizations, retries, suite limits, carried pending, review."""
from pathlib import Path
import shutil
import unittest

from i2 import order, schema as c
from i2.entry import authority, readiness
from i2.entry.authority import Authorization
from i2.tests.entry.support import root

SERIES = "aa"*32
INPUTS = "ee"*32
EVIDENCE = "12"*32


def outcome(status="pass", entry="yes", pending=(), carried=(), elapsed=30_000_000, **kw):
    return dict(status=status, entry=entry, elapsed_us=elapsed, pending=list(pending), carried=list(carried),
                evidence_sha256=EVIDENCE, **kw)


def suite(status="pass", stages=readiness.STAGES, **kw):
    return outcome(status, elapsed=40_000_000, banded=False, stages=list(stages), **kw)


class Ladder(unittest.TestCase):
    def setUp(self):
        self.root = root()
        self.addCleanup(shutil.rmtree, self.root)
        self.ladder = readiness.Ladder(self.root, SERIES)
        self.ladder.initialize()
        self.n = 0

    def start(self, row, start=1):
        self.n += 1
        action = "udp_suite" if readiness.ROWS[row-1].kind == "udp" else "readiness_row"
        sha = authority.record(self.root, Authorization(action, SERIES, f"row-{row}", start, INPUTS,
                                                        f"{self.n:064x}", "student", 0, 2**63))
        return self.ladder.begin(row, start, sha, INPUTS, f"{self.n:016x}")

    def offline(self, *rows):
        for row in rows:
            self.ladder.review(row, EVIDENCE, "pass")

    def media(self, row, result=None, start=1):
        self.start(row, start)
        return self.ladder.settle(row, start, result or outcome())

    def test_rows(self):
        rows = readiness.check_rows()
        self.assertEqual([r.name for r in rows][2:6], ["lifecycle_A", "lifecycle_B", "udp_pressure", "pressure"])
        self.assertEqual(rows[4].slot.profile, c.Profile.PRESSURE)
        self.assertEqual([r.starts for r in rows], [0, 0, 1, 1, 2, 3, 2, 2, 3, 3, 3, 3, 0])

    def test_full_order(self):
        self.assertEqual(self.ladder.state()["next"], ("review", 1))
        with self.assertRaisesRegex(ValueError, "out of order"):
            self.start(3)
        self.offline(1, 2)
        self.media(3)
        self.media(4)
        self.media(5, suite())
        self.media(6)
        self.media(7, suite())
        self.media(8, suite())
        for row in (9, 10, 11, 12):
            self.media(row)
        self.assertEqual(self.ladder.state()["next"], ("review", 13))
        self.ladder.review(13, EVIDENCE, "pass")
        self.assertEqual(self.ladder.state()["next"][0], "submit")

    def test_lifecycle_once(self):
        self.offline(1, 2)
        with self.assertRaisesRegex(ValueError, "setup retry scope"):
            self.media(3, outcome("retry", entry="no"))
        self.ladder.settle(3, 1, outcome("exhausted", entry="no"))
        self.assertEqual(self.ladder.state()["next"], ("hold", 3))

    def test_lifecycle_wall(self):
        self.offline(1, 2)
        self.media(3, outcome(elapsed=60_000_000))
        self.assertEqual(self.ladder.state()["next"], ("start", 4, 1))
        self.media(4, outcome(elapsed=60_000_001))
        self.assertEqual(self.ladder.state()["next"], ("hold", 4))

    def test_suite_retry(self):
        self.offline(1, 2)
        self.media(3)
        self.media(4)
        self.media(5, suite("fail", stages=readiness.STAGES[:2]))
        self.assertEqual(self.ladder.state()["next"], ("start", 5, 2))
        self.media(5, suite("fail"), start=2)
        s = self.ladder.state()
        self.assertEqual(s["next"], ("hold", 5))
        self.assertEqual([f[:2] for f in s["failures"]], [(5, 1), (5, 2)])
        with self.assertRaisesRegex(ValueError, "out of order"):
            self.start(5, 3)

    def test_no_band(self):
        self.offline(1, 2)
        self.media(3)
        self.media(4)
        self.start(5)
        for bad in (dict(suite(), banded=True), dict(suite(), stages=["light", "latency"]),
                    dict(suite(), elapsed_us=45_000_001)):
            with self.subTest(bad), self.assertRaisesRegex(ValueError, "suite record"):
                readiness.validate(readiness.ROWS[4], bad)
        self.ladder.settle(5, 1, suite())

    def test_pressure_carry(self):
        self.offline(1, 2)
        self.media(3)
        self.media(4)
        self.media(5, suite())
        self.media(6, outcome("pending", pending=["M6"], carried=["M6"]))
        self.assertEqual(self.ladder.state()["next"], ("start", 7, 1))
        self.media(7, suite())
        self.media(8, suite())
        for row in (9, 10, 11, 12):
            self.media(row)
        self.ladder.review(13, EVIDENCE, "pass")
        self.assertEqual(self.ladder.state()["next"], ("wait", 13))

    def test_pending_stops(self):
        self.offline(1, 2)
        self.start(3)
        with self.assertRaisesRegex(ValueError, "carry scope"):
            self.ladder.settle(3, 1, outcome("pending", pending=["x"], carried=["x"]))
        self.ladder.settle(3, 1, outcome("pending", pending=["v0_reverse"]))
        self.assertEqual(self.ladder.state()["next"], ("pending", 3))
        with self.assertRaisesRegex(ValueError, "out of order"):
            self.start(4)

    def test_setup_tries(self):
        self.offline(1, 2)
        for row in (3, 4):
            self.media(row)
        self.media(5, suite())
        self.media(6)
        self.media(7, suite())
        self.media(8, suite())
        self.media(9, outcome("retry", entry="no"))
        self.media(9, outcome("retry", entry="no"), start=2)
        self.assertEqual(self.ladder.state()["next"], ("start", 9, 3))
        self.media(9, outcome("exhausted", entry="no"), start=3)
        self.assertEqual(self.ladder.state()["next"], ("hold", 9))

    def test_veto(self):
        self.offline(1, 2)
        authority.veto(self.root, "halt readiness", "student")
        self.assertEqual(self.ladder.state()["next"], ("halt", "veto"))
        with self.assertRaisesRegex(ValueError, "out of order"):
            self.start(3)

    def test_action_scope(self):
        self.offline(1, 2)
        sha = authority.record(self.root, Authorization("udp_suite", SERIES, "row-3", 1, INPUTS, "77"*32,
                                                        "student", 0, 2**63))
        with self.assertRaisesRegex(ValueError, "authorization scope"):
            self.ladder.begin(3, 1, sha, INPUTS, "0000000000000077")
        self.assertEqual(self.ladder.state()["next"], ("start", 3, 1))

    def test_open_start(self):
        self.offline(1, 2)
        self.start(3)
        self.assertEqual(self.ladder.state()["next"], ("wait", (3, 1)))
        with self.assertRaisesRegex(ValueError, "out of order"):
            self.start(4)


if __name__ == "__main__":
    unittest.main()
