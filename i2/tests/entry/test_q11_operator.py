"""RECORD 11. No subprocess or attempt is started by these tests."""
from contextlib import ExitStack, redirect_stderr, redirect_stdout
from io import StringIO
from pathlib import Path
from types import SimpleNamespace as NS
import unittest
from unittest.mock import patch

from i2.entry import q11_operator as op


class Arguments(unittest.TestCase):
    def test_explicit(self):
        with (patch.object(op, "chain", return_value=dict(status="B_SETTLED")) as chain,
              patch.object(op, "rehearse", return_value=0) as rehearsal,
              redirect_stderr(StringIO()), redirect_stdout(StringIO())):
            live = ["--live", "--student-go", "--root", "/series", "--inputs", "i",
                    "--a-start", "a", "--a-review", "r", "--b-start", "b"]
            for args in ([], live[1:], live[:1]+live[2:], live[:-2], live+["--rehearse"],
                         live+["--scratch", "/tmp"], live+["--case", "positive"],
                         ["--rehearse"], ["--rehearse", "--scratch", "/tmp", "--student-go"],
                         ["--rehearse", "--scratch", "/tmp", "--root", "/series"]):
                with self.assertRaises(SystemExit):
                    op.main(args)
            self.assertFalse(chain.called or rehearsal.called)
            self.assertEqual(op.main(["--rehearse", "--scratch", "/scratch"]), 0)
            self.assertFalse(chain.called)
            self.assertTrue(rehearsal.called)
            self.assertEqual(op.main(live), 0)
            self.assertEqual(chain.call_count, 1)

    def test_child(self):
        job = op.Job(Path("/series"), "i", "a", "r", "b")
        with patch.object(op.subprocess, "run", return_value=NS(returncode=2)) as run:
            self.assertEqual(op.invoke(job, "readiness_review", 3, "r"), 2)
            argv = run.call_args.args[0]
            self.assertEqual(argv[-11:], ["readiness_review", "--root", "/series", "--authorization", "r",
                                         "--inputs", "i", "--target", "row-3", "--attempt", "1"])


class Sequence(unittest.TestCase):
    def setUp(self):
        stack = ExitStack()
        self.addCleanup(stack.close)
        self.job = op.Job(Path("/series"), "i", "a", "r", "b")
        self.calls, self.verified = [], []
        self.start = dict(authorization="a", run="aaaa", at=10)
        self.review = dict(authorization="r", status="pass", report="digest", pending=[], carried=[])
        self.b = dict(authorization="b", run="bbbb", at=87750010)
        self.results = {3: [dict(at=30000010, elapsed_us=30000000)], 4: [dict(at=120000010, elapsed_us=32250000)]}
        self.next = [("start", 3, 1), ("review", 3), ("start", 4, 1), ("review", 4)]
        self.now, self.stop, self.fault = 87000010, None, None
        self.digests = dict(a="one", r="two", b="three")
        self.packet = dict(verdict="PASS", reasons=[], run="aaaa", report="digest", begin_us=10,
                           candidate="i", series="series")
        self.state = NS(inputs="i", begin_of=lambda n, _: self.start if n == 3 else self.b,
                        next=lambda: self.next[len(self.calls)], reviews={3: [self.review]}, results=self.results)
        self.used = []
        self.history = [dict(review="past")]
        self.ladder = NS(path=self.job.root/"readiness", ledger=lambda: self.state, records=lambda: self.history)
        def verify(root, sha, **scope):
            self.verified.append(sha)
            if sha == self.fault:
                raise ValueError("expired")
            return NS(review_sha256=self.digests[sha])
        for module, name, value in (
            (op.readiness, "series_of", lambda _: NS(stable_id="series")),
            (op.readiness, "Ladder", lambda *_: self.ladder),
            (op.cursor, "Cursor", lambda _: NS(status=lambda: NS(used=self.used))),
            (op.authority, "verify", verify),
            (op.authority, "vetoes", lambda _: ("stop",) if self.stop == len(self.calls) else ())):
            stack.enter_context(patch.object(module, name, value))

    def action(self, job, action, n, auth):
        self.calls.append((action, n, auth))
        return int(len(self.calls) == self.fault)

    def checker(self, root, directory, journal):
        self.checked = (root, directory, journal)
        return self.packet

    def execute(self):
        self.calls.clear()
        self.verified.clear()
        return op.chain(self.job, self.action, self.checker, clock=lambda: self.now)

    def test_sequence(self):
        result = self.execute()
        self.assertEqual(result["status"], "B_SETTLED")
        self.assertEqual(self.calls, [("readiness_row", 3, "a"), ("readiness_review", 3, "r"),
                                      ("readiness_row", 4, "b")])
        self.assertEqual(self.verified, list("arbarb"))
        self.assertEqual(self.checked, (self.job.root, self.ladder.path/"row-3/aaaa", self.ladder.path/"ledger"))
        self.assertEqual((result["b_begin_us"], result["b_result_us"]), (87750000, 120000000))

    def test_grants(self):
        self.fault = "b"
        self.assertEqual(self.execute()["status"], "HOLD")
        self.assertEqual(self.calls, [])
        self.assertEqual(self.verified, list("arb"))
        self.fault = None
        for value in ("one", "past"):
            self.digests["b"] = value
            self.assertIn("review digest", self.execute().get("reason", ""))
            self.assertEqual(self.calls, [])

    def test_series(self):
        self.used.append(1)
        self.assertIn("comparison", self.execute().get("reason", ""))
        self.used.clear()
        self.state.inputs = "other"
        self.assertIn("candidate", self.execute().get("reason", ""))
        self.assertEqual(self.calls, [])

    def test_veto(self):
        for i in range(4):
            self.stop = i
            self.assertIn("veto", self.execute().get("reason", ""))
            self.assertEqual(len(self.calls), i)

    def test_order(self):
        for i in range(4):
            self.checked = None
            old, self.next[i] = self.next[i], ("hold", 3)
            self.assertIn("ladder", self.execute().get("reason", ""))
            self.assertEqual(len(self.calls), i)
            self.assertEqual(self.checked is not None, i == 3)
            self.next[i] = old

    def test_refusal(self):
        for i in (1, 2, 3):
            self.fault = i
            self.assertIn("dispatch", self.execute().get("reason", ""))
            self.assertEqual(len(self.calls), i)

    def test_identity(self):
        for row in (self.start, self.review, self.b):
            with patch.dict(row, authorization="wrong"):
                self.assertIn("authorization", self.execute().get("reason", ""))

    def test_review(self):
        for change in (dict(status="pending"), dict(pending=["link"]), dict(carried=["x"])):
            with patch.dict(self.review, change):
                self.assertIn("review incomplete", self.execute().get("reason", ""))
                self.assertEqual(len(self.calls), 2)

    def test_checker(self):
        for value in ("HOLD", "pass", True):
            self.packet["verdict"] = value
            self.assertIn("checker", self.execute().get("reason", ""))
            self.assertEqual(len(self.calls), 2)
        self.packet.update(verdict="PASS", reasons=["issue"])
        self.assertIn("checker", self.execute().get("reason", ""))

    def test_binding(self):
        for k in ("run", "begin_us", "candidate", "report", "series"):
            with patch.dict(self.packet, {k: "wrong"}):
                self.assertIn("packet binding", self.execute().get("reason", ""))
                self.assertEqual(len(self.calls), 2)

    def test_after_check(self):
        def change(*args):
            self.next[2] = ("hold", 4)
            return self.packet
        self.checker = change
        self.assertIn("ladder", self.execute().get("reason", ""))
        self.assertEqual(len(self.calls), 2)

    def test_long_gap(self):
        self.now = 180000010
        self.b["at"] = self.now
        self.results[4][0]["at"] = self.now+90000000
        self.assertEqual(self.execute()["status"], "B_SETTLED")
        self.assertEqual(len(self.calls), 3)

    def test_recorded(self):
        self.b["at"] = self.results[3][0]["at"]-1
        self.assertIn("order", self.execute().get("reason", ""))

    def test_result(self):
        self.results[4][0]["at"] += 1
        self.assertEqual(self.execute()["status"], "B_SETTLED")
        self.results[4][0]["at"] = self.b["at"]-1
        self.assertIn("settlement", self.execute().get("reason", ""))

    def test_active(self):
        self.results[4][0]["at"] = self.b["at"]+90000001
        self.assertIn("active", self.execute().get("reason", ""))

    def test_begin_changed(self):
        def change(*args):
            self.state.begin_of = lambda n, _: dict(self.start, at=11) if n == 3 else self.b
            return self.packet
        self.checker = change
        self.assertIn("changed during", self.execute().get("reason", ""))
        self.assertEqual(len(self.calls), 2)

    def test_replaced(self):
        count = 0
        def read():
            nonlocal count
            count += 1
            if count == 4:
                self.review = dict(self.review, report="replaced")
                self.state.reviews = {3: [self.review]}
            return self.state
        self.ladder.ledger = read
        self.assertIn("changed during", self.execute().get("reason", ""))
        self.assertEqual(len(self.calls), 2)

    def test_spans(self):
        result = self.execute()
        self.assertEqual(result["active_us"], 62250000)
        self.assertEqual(result["gap_us"], 57750000)
        self.assertEqual(result["spans_us"], [30000000, 32250000])

    def test_expired(self):
        def expire(*args):
            self.fault = "b"
            return self.packet
        self.checker = expire
        self.assertIn("expired", self.execute().get("reason", ""))
        self.assertEqual(len(self.calls), 2)

    def test_reversed_clock(self):
        self.now = 9
        self.assertIn("clock", self.execute().get("reason", ""))
        self.assertEqual(len(self.calls), 2)


class Rehearsal(unittest.TestCase):
    def test_trace(self):
        from tempfile import TemporaryDirectory
        def mock(cmd, **kwargs):
            self.assertIn("inject=bind:error=EACCES", cmd)
            self.assertIn("i2.tests.joined.q11_rehearsal", cmd)
            Path(cmd[cmd.index("-o")+1]).write_bytes(b"bind")
            return NS(returncode=0)
        with TemporaryDirectory() as tmp, redirect_stderr(StringIO()), patch.object(op.subprocess, "run", mock):
            with self.assertRaisesRegex(ValueError, "attempted bind"):
                op.rehearse(Path(tmp), "positive")
