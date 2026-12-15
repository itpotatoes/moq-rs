"""§7.2 rows 1-13: order, authorizations, retries, suite limits, carried pending, review."""
from pathlib import Path
import shutil
import unittest
from unittest.mock import patch

from i2 import order, schema as c
from i2.entry import authority, readiness
from i2.entry.authority import Authorization
from i2.tests.entry.support import root
from i2.link import protocol, suite as w6, verify
from i2.link.replay import Trace
from i2.tests.link.fixtures import mock_platform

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


PROTOCOL = "f"*64


class Suites(unittest.TestCase):
    """Rows 5, 7 and 8 call W6 reserve, conduct, settle and handoff (blocker 6).
    W6's stage verifier is replaced by a fake; the capture writes a file only."""
    def setUp(self):
        self.root = root()
        self.addCleanup(shutil.rmtree, self.root)
        self.ladder = readiness.Ladder(self.root, SERIES)
        self.ladder.initialize()
        self.n = 0
        for row in (1, 2):
            self.ladder.review(row, EVIDENCE, "pass")
        for row in (3, 4):
            self.ladder.begin(row, 1, self.auth(row), INPUTS, f"{row:016x}")
            self.ladder.settle(row, 1, outcome())
        self.clock = iter(range(20_000_000, 60_000_000, 1000))
        self.captured = []

    def auth(self, row, start=1):
        self.n += 1
        action = "udp_suite" if readiness.ROWS[row-1].kind == "udp" else "readiness_row"
        return authority.record(self.root, Authorization(action, SERIES, f"row-{row}", start, INPUTS,
                                                         f"{self.n:064x}", "student", 0, 2**63))

    def capture(self, stage, path, deadline):
        self.captured.append(stage)
        (path/"data").write_bytes(stage.encode())

    def fake(self, row, fault=None, pending=False):
        """W6 stage verifier stand-in: a stage armed just after its own intent."""
        profile = readiness.ROWS[row-1].slot.profile

        def verify_one(path, attempt, stage, pin, hashes):
            i = protocol.STAGES.index(stage)
            at = verify.read(path.parent/(stage+".intent"))["at"]+1
            trace = Trace(protocol.settings(profile, stage, 1), at)
            trace.end = trace.start
            if fault == stage:
                trace.faults.append("synthetic fault")
            if pending:
                trace.pending.append("timer exercise")
            return verify.Stage(trace, {}, (i+1,), f"{row}{stage}{path.parent.name}", at, at)
        return verify_one

    def run_suite(self, row, start=1, verdict=None, safe=lambda: True, run=None, pending=False):
        sha = self.auth(row, start)
        with patch.object(w6, "verify_stage", side_effect=self.fake(row, verdict, pending)):
            state = self.ladder.suite(row, start, sha, INPUTS, run or f"{self.n:016x}", protocol=PROTOCOL,
                                      capture=self.capture, safe=safe, ports=(), platform=mock_platform,
                                      clock=lambda: next(self.clock))
        return state, sha

    def result(self, row):
        return [r for r in self.ladder.records() if r["kind"] == "result" and r["row"] == row][-1]

    def test_pass_and_handoff(self):
        state, sha = self.run_suite(5)
        self.assertEqual(self.captured, list(readiness.STAGES))
        r = self.result(5)
        self.assertEqual((r["status"], r["banded"], r["stages"], r["entry"]), ("pass", False, list(readiness.STAGES), "yes"))
        self.assertEqual(state["next"], ("start", 6, 1))
        self.assertTrue((self.root/"authority"/"consumed"/sha).exists())
        outcome_doc, _ = w6.sealed(self.root/"udp"/"I1-pressure"/"1", r["signed"])
        guard = outcome_doc["guard"]
        self.assertEqual((guard["action"], guard["exit"], guard["reaped"], guard["no_veto"], guard["safe"]),
                         (sha, 0, True, True, True))
        with self.assertRaisesRegex(ValueError, "qualified handoff"):
            self.ladder.handoff_document(c.Profile.PRESSURE)
        with patch.object(w6, "verify_stage", side_effect=self.fake(5)):
            raw = self.ladder.handoff(5, "e"*64, protocol=PROTOCOL)
        self.assertEqual(self.ladder.handoff_document(c.Profile.PRESSURE), raw)
        from i1.common import decode
        doc = decode(raw)
        self.assertEqual((doc["version"], doc["service"]["profile"], doc["event"]["status"]),
                         ("mv.i2.handoff.2", "I1-pressure", "handoff"))
        from i2.entry.release import qualified
        self.assertGreater(qualified(raw), 0)
        with patch.object(w6, "verify_stage", side_effect=self.fake(5)):
            self.assertRaises(FileExistsError, self.ladder.handoff, 5, "e"*64, protocol=PROTOCOL)
        # A changed stored handoff no longer names the journaled document.
        stored = self.ladder.path/"handoff-I1-pressure.json"
        stored.chmod(0o600)
        stored.write_bytes(raw.replace(b"handoff", b"hand0ff"))
        with self.assertRaisesRegex(ValueError, "handoff document"):
            self.ladder.handoff_document(c.Profile.PRESSURE)
        # Without the (faked) independent stage replay the handoff refuses.
        self.assertRaisesRegex(ValueError, "independent stage", self.ladder.handoff, 5, "e"*64, protocol=PROTOCOL)

    def test_failed_first_then_retry(self):
        self.run_suite(5, verdict="saturated")
        first = self.result(5)
        self.assertEqual(first["status"], "fail")
        self.assertEqual(self.ladder.state()["next"], ("start", 5, 2))
        with self.assertRaisesRegex(ValueError, "handoff|passed suite"):
            self.ladder.handoff(5, "e"*64, protocol=PROTOCOL)
        self.captured.clear()
        state, _ = self.run_suite(5, start=2)
        second = self.result(5)
        self.assertEqual(second["status"], "pass")
        self.assertEqual(self.captured, list(readiness.STAGES))
        reserved = verify.read(self.root/"udp"/"I1-pressure"/"2"/"reserved")
        self.assertEqual(reserved["binding"]["previous"], first["signed"])
        self.assertEqual(state["next"], ("start", 6, 1))

    def test_unsafe_suite(self):
        state, _ = self.run_suite(5, safe=lambda: False)
        r = self.result(5)
        self.assertEqual((r["status"], r["stages"]), ("fail", []))
        self.assertFalse(self.captured)
        self.assertEqual(state["next"], ("start", 5, 2))

    def test_no_third_and_no_band(self):
        self.run_suite(5, verdict="light")
        self.run_suite(5, start=2, verdict="light")
        self.assertEqual(self.ladder.state()["next"], ("hold", 5))
        with self.assertRaisesRegex(ValueError, "suite ceiling|out of order|retry history"):
            self.run_suite(5, start=3)
        for r in self.ladder.records():
            if r["kind"] == "result" and r["row"] == 5:
                self.assertIs(r["banded"], False)

    def test_unreaped_child(self):
        import subprocess
        children = []

        def capture(stage, path, deadline):
            self.capture(stage, path, deadline)
            if stage == "peak":                      # left running past the suite
                children.append(subprocess.Popen(["/bin/sleep", "30"]))
        self.addCleanup(lambda: [(p.kill(), p.wait()) for p in children])
        self.capture_with = capture
        sha = self.auth(5)
        with patch.object(w6, "verify_stage", side_effect=self.fake(5)):
            self.ladder.suite(5, 1, sha, INPUTS, "00000000000000bb", protocol=PROTOCOL, capture=capture,
                              safe=lambda: True, ports=(), platform=mock_platform, clock=lambda: next(self.clock))
        r = self.result(5)
        outcome_doc, _ = w6.sealed(self.root/"udp"/"I1-pressure"/"1", r["signed"])
        self.assertEqual((outcome_doc["guard"]["reaped"], outcome_doc["safe"], r["status"]), (False, False, "fail"))

    def test_veto_during_suite(self):
        def capture(stage, path, deadline):
            self.capture(stage, path, deadline)
            if stage == "peak":
                authority.veto(self.root, "stop the suite", "student")
        sha = self.auth(5)
        with patch.object(w6, "verify_stage", side_effect=self.fake(5)):
            self.ladder.suite(5, 1, sha, INPUTS, "00000000000000cc", protocol=PROTOCOL, capture=capture,
                              safe=lambda: True, ports=(), platform=mock_platform, clock=lambda: next(self.clock))
        r = self.result(5)
        outcome_doc, _ = w6.sealed(self.root/"udp"/"I1-pressure"/"1", r["signed"])
        self.assertEqual((outcome_doc["guard"]["no_veto"], r["status"]), (False, "fail"))
        self.assertEqual(self.ladder.state()["next"], ("halt", "veto"))

    def test_pending_grants_no_retry(self):
        state, _ = self.run_suite(5, pending=True)
        r = self.result(5)
        self.assertEqual((r["status"], r["pending"]), ("pending", list(readiness.STAGES)))
        self.assertEqual(state["next"], ("pending", 5))


if __name__ == "__main__":
    unittest.main()
