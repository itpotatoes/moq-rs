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
        self.assertIn("live dispatch is not bound", err)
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
        self.assertIn("live dispatch is not bound", out.stderr)
        self.assertFalse((Path(series.root)/"authority"/"consumed").exists())
        args[6] = "dd"*32
        out = self.run_entry(*args, cwd=tmp)
        self.assertIn("authorization scope", out.stderr)
        after = sorted(p.relative_to(tmp) for p in tmp.rglob("*"))
        self.assertEqual(set(after)-set(before),
                         {Path("series/authority"), Path("series/authority")/(sha+".json")})


if __name__ == "__main__":
    unittest.main()
