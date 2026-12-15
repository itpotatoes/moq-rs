"""Authorization records, one-use consumption, veto and the refusing default entry."""
import os
from pathlib import Path
import shutil
import subprocess
import sys
import unittest

from i1.common import encode
from i2 import cursor, order
from i2.entry import authority
from i2.entry.authority import Authorization
from i2.tests.entry.support import Clock, root

REPO = Path(__file__).resolve().parents[3]
INPUTS = "ee"*32
SERIES = "aa"*32


def grant(action="readiness_row", target="row-3", attempt=1, **kw):
    fields = dict(action=action, series_id=SERIES, target=target, attempt=attempt, inputs_sha256=INPUTS,
                  review_sha256="bb"*32, issuer="coordinator", issued_us=100, not_after_us=10_000)
    fields.update(kw)
    return Authorization(**fields)


class Authority(unittest.TestCase):
    def setUp(self):
        self.root = root()
        self.addCleanup(shutil.rmtree, self.root)
        self.clock = Clock(500)

    def scope(self, **kw):
        s = dict(action="readiness_row", target="row-3", attempt=1, series_id=SERIES, inputs_sha256=INPUTS)
        s.update(kw)
        return s

    def test_consume_once(self):
        sha = authority.record(self.root, grant())
        a = authority.consume(self.root, sha, clock=self.clock, **self.scope())
        self.assertEqual(a.target, "row-3")
        self.assertTrue((self.root/"authority"/"consumed"/sha).exists())
        with self.assertRaisesRegex(ValueError, "already used"):
            authority.consume(self.root, sha, clock=self.clock, **self.scope())

    def test_scope(self):
        sha = authority.record(self.root, grant())
        for field, value in (("action", "udp_suite"), ("target", "row-4"), ("attempt", 2),
                             ("series_id", "cc"*32), ("inputs_sha256", "dd"*32)):
            with self.subTest(field), self.assertRaisesRegex(ValueError, "authorization scope"):
                authority.verify(self.root, sha, clock=self.clock, **self.scope(**{field: value}))
        self.assertFalse((self.root/"authority"/"consumed").exists())

    def test_window(self):
        sha = authority.record(self.root, grant())
        for t in (99, 10_001):
            with self.subTest(t), self.assertRaisesRegex(ValueError, "expired or premature"):
                authority.verify(self.root, sha, clock=Clock(t), **self.scope())
        authority.verify(self.root, sha, clock=Clock(10_000), **self.scope())

    def test_tampered(self):
        sha = authority.record(self.root, grant())
        path = self.root/"authority"/(sha+".json")
        os.chmod(path, 0o600)
        path.write_bytes(grant(attempt=2).dumps())
        with self.assertRaisesRegex(ValueError, "digest mismatch"):
            authority.verify(self.root, sha, clock=self.clock, **self.scope())
        with self.assertRaises(OSError):
            authority.verify(self.root, "0"*64, clock=self.clock, **self.scope())

    def test_veto_blocks(self):
        sha = authority.record(self.root, grant())
        authority.veto(self.root, "stop", "student", self.clock)
        with self.assertRaisesRegex(ValueError, "vetoed"):
            authority.consume(self.root, sha, clock=self.clock, **self.scope())
        self.assertFalse((self.root/"authority"/"consumed").exists())


class InProcess(unittest.TestCase):
    """The same entry imported in process, so source overlays reach it."""
    def call(self, argv):
        import contextlib
        import importlib
        import io
        sys.path.insert(0, str(REPO))
        try:
            run = importlib.import_module("i2_run")
        finally:
            sys.path.remove(str(REPO))
        err = io.StringIO()
        with contextlib.redirect_stderr(err):
            rc = run.main(argv)
        return rc, err.getvalue()

    def test_refusals(self):
        tmp = root()
        self.addCleanup(shutil.rmtree, tmp)
        self.assertEqual(self.call([])[0], 2)
        series = cursor.Series(str(tmp/"series"), "11"*32, "22"*32, "33"*32,
                               __import__("i1.common", fromlist=["digest"]).digest(encode(order.document())))
        cursor.Cursor(series).initialize()
        sha = authority.record(Path(series.root), grant(series_id=series.stable_id, not_after_us=2**63))
        args = ["readiness_row", "--root", series.root, "--authorization", sha, "--inputs", INPUTS,
                "--target", "row-3", "--attempt", "1"]
        rc, err = self.call(args)
        self.assertEqual(rc, 2)
        self.assertTrue("final freeze inventory absent" in err, "freeze inventory refusal")
        # A freeze file whose digest is not the authorized inputs still refuses.
        (Path(series.root)/"freeze").mkdir()
        (Path(series.root)/"freeze"/"inventory.json").write_bytes(b"{}\n")
        rc, err = self.call(args)
        self.assertIn("does not match the inputs", err)
        rc, err = self.call(args[:-1]+["2"])
        self.assertEqual(rc, 2)
        self.assertIn("authorization scope", err)
        self.assertFalse((Path(series.root)/"authority"/"consumed").exists())


class Entry(unittest.TestCase):
    """The default entry refuses with and without arguments and creates nothing."""
    def run_entry(self, *args, cwd):
        return subprocess.run([sys.executable, "-B", str(REPO/"i2_run.py"), *args], cwd=cwd,
                              capture_output=True, text=True, timeout=120)

    def test_default_refuses(self):
        tmp = root()
        self.addCleanup(shutil.rmtree, tmp)
        out = self.run_entry(cwd=tmp)
        self.assertEqual(out.returncode, 2)
        self.assertIn("refused", out.stderr)
        self.assertEqual(list(tmp.iterdir()), [])

    def test_unrecorded_refuses(self):
        tmp = root()
        self.addCleanup(shutil.rmtree, tmp)
        series = cursor.Series(str(tmp/"series"), "11"*32, "22"*32, "33"*32,
                               __import__("i1.common", fromlist=["digest"]).digest(encode(order.document())))
        cursor.Cursor(series).initialize()
        before = sorted(p.relative_to(tmp) for p in tmp.rglob("*"))
        args = ["readiness_row", "--root", series.root, "--authorization", "f"*64, "--inputs", INPUTS,
                "--target", "row-3", "--attempt", "1"]
        out = self.run_entry(*args, cwd=tmp)
        self.assertEqual(out.returncode, 2)
        self.assertIn("refused: FileNotFoundError", out.stderr)
        sha = authority.record(Path(series.root), grant(series_id=series.stable_id, not_after_us=2**63))
        args[4] = sha
        out = self.run_entry(*args, cwd=tmp)
        self.assertEqual(out.returncode, 2)
        self.assertIn("final freeze inventory absent", out.stderr)
        self.assertFalse((Path(series.root)/"authority"/"consumed").exists())
        args[6] = "dd"*32
        out = self.run_entry(*args, cwd=tmp)
        self.assertIn("authorization scope", out.stderr)
        after = sorted(p.relative_to(tmp) for p in tmp.rglob("*"))
        self.assertEqual(set(after)-set(before),
                         {Path("series/authority"), Path("series/authority")/(sha+".json")})


class Dispatch(unittest.TestCase):
    """With a valid synthetic authorization in a temporary root, i2_run.py
    dispatches one ladder action; inert participants come in as a function
    argument only. It never records an authorization or creates a root."""
    def series(self):
        from i1.common import digest
        from i2.entry import readiness
        tmp = root()
        self.addCleanup(shutil.rmtree, tmp)
        series = cursor.Series(str(tmp/"series"), "11"*32, "22"*32, "33"*32, digest(encode(order.document())))
        cursor.Cursor(series).initialize()
        ladder = readiness.Ladder(Path(series.root), series.stable_id)
        ladder.initialize()
        for row in (1, 2):
            ladder.review(row, "12"*32, "pass")
        return Path(series.root), series, ladder

    def argv(self, root_, sha, target="row-3", attempt=1, action="readiness_row"):
        return [action, "--root", str(root_), "--authorization", sha, "--inputs", INPUTS,
                "--target", target, "--attempt", str(attempt)]

    def test_dispatch(self):
        import i2_run
        from i2.entry import records, runner
        from i2.tests.entry import support as s
        path, series, ladder = self.series()
        sha = authority.record(path, grant(series_id=series.stable_id, not_after_us=2**63))
        inert = runner.Bindings(command=s.command, prepare=s.synthetic({}, path), precheck=s.quota, ports=())
        self.assertEqual(i2_run.main(self.argv(path, sha), bindings=inert), 0)
        self.assertTrue((path/"authority"/"consumed"/sha).exists())
        result = [r for r in ladder.records() if r["kind"] == "result"][-1]
        self.assertEqual((result["row"], result["status"], result["entry"]), (3, "pending", "yes"))
        self.assertEqual(result["pending"], ["w5_replay", "review"])
        attempt = path/"readiness"/"row-3"/result["run"]
        self.assertTrue((attempt/"guard.end").exists() and (attempt/records.SEAL).exists())
        from i2 import schema as c
        self.assertTrue(digest_of(attempt/records.SEAL) == result["evidence_sha256"], "evidence names the W8 seal")
        self.assertEqual(ladder.state()["next"], ("pending", 3))
        # Spent: the same authorization refuses, and nothing new is created.
        before = sorted(path.rglob("*"))
        self.assertEqual(i2_run.main(self.argv(path, sha), bindings=inert), 2)
        self.assertEqual(sorted(path.rglob("*")), before)

    def test_proxy_row_needs_handoff(self):
        from i2.entry import readiness, runner
        from i2.tests.entry import support as s
        path, series, ladder = self.series()
        for row in (3, 4, 5):
            a = authority.record(path, grant(action="udp_suite" if row == 5 else "readiness_row", target=f"row-{row}",
                                             series_id=series.stable_id, not_after_us=2**63))
            ladder.begin(row, 1, a, INPUTS, f"{row:016x}")
            ladder.settle(row, 1, dict(status="pass", entry="yes", elapsed_us=1, pending=[], carried=[],
                                       evidence_sha256="12"*32, **(dict(banded=False, stages=list(readiness.STAGES))
                                                                  if row == 5 else {})))
        sha = authority.record(path, grant(target="row-6", series_id=series.stable_id, not_after_us=2**63))
        args = __import__("i2_run").parse(self.argv(path, sha, target="row-6"))
        inert = runner.Bindings(command=s.command, prepare=s.synthetic({}, path), precheck=s.quota, ports=())
        with self.assertRaisesRegex(ValueError, "qualified handoff"):
            runner.dispatch(args, series, inert)
        self.assertFalse((path/"authority"/"consumed"/sha).exists())
        self.assertEqual(ladder.state()["next"], ("start", 6, 1))

    def test_no_creation_paths(self):
        import i2_run
        source = (REPO/"i2_run.py").read_text() + (REPO/"i2/entry/runner.py").read_text()
        for forbidden in ("authority.record", ".initialize(", "Authorization(", "cursor.Cursor(", "mkdtemp"):
            self.assertNotIn(forbidden, source)
        tmp = root()
        self.addCleanup(shutil.rmtree, tmp)
        for target in (tmp/"absent", tmp):
            self.assertEqual(i2_run.main(self.argv(target, "f"*64)), 2)
        self.assertEqual(list(tmp.iterdir()), [])
        path, series, ladder = self.series()
        sha = authority.record(path, grant(action="comparison_step", series_id=series.stable_id, not_after_us=2**63))
        import contextlib
        import io
        err = io.StringIO()
        with contextlib.redirect_stderr(err):
            self.assertEqual(i2_run.main(self.argv(path, sha, action="comparison_step")), 2)
        self.assertIn("not a ladder action", err.getvalue())


def digest_of(path):
    from i1.common import digest
    return digest(path.read_bytes())

if __name__ == "__main__":
    unittest.main()
