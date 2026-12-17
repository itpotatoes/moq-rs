"""Bounded participant output from inert processes with no TLS input."""
import sys
from pathlib import Path
from tempfile import TemporaryDirectory
from time import monotonic, sleep
from unittest import TestCase
from i2 import plan
from i2.entry import supervisor, retention, timeline
from i2.tests.entry import support as s


class Diagnostics(TestCase):
    def launch(self, program):
        root = Path(self.enterContext(TemporaryDirectory()))
        folder = root/s.RUN
        folder.mkdir()
        start = 7_000_000_000
        ctx = plan.Context(s.LIFE, s.RUN, start, folder)
        obj = supervisor.Launcher(s.synthetic({},root)(ctx,1), timeline.deadlines(s.LIFE,start),
                                  root, lambda role: [sys.executable, "-B", "-I", "-c", program],
                                  precheck=s.quota, clock=s.Clock(start))
        self.addCleanup(obj.log.close, start, {})
        obj.spawn("relay")
        child = obj.children["relay"]
        try:
            deadline = monotonic()+5
            while child.status is None and monotonic() < deadline:
                obj.poll()
                sleep(.001)
            self.assertEqual(child.status, 1)
        finally:
            if child.status is None:
                child.process.kill()
                child.process.wait()
        return folder/"launcher"

    def test_first_error(self):
        folder = self.launch("import os; os.write(2,b'Error: session failed\\n'); "
                             "os.write(1,b'role done\\n'); raise SystemExit(1)")
        for name, expected in (("stderr",b"Error: session failed\n"),("stdout",b"role done\n")):
            path = folder/("relay."+name)
            self.assertTrue(path.is_file(), "missing participant output")
            self.assertEqual(path.read_bytes(),expected)
            self.assertEqual(retention.category(path.relative_to(folder.parent)), "launcher")
            self.assertEqual(path.stat().st_mode & 0o077, 0)

    def test_bound(self):
        folder = self.launch("import os; os.write(2,b'first fault\\n'+b'more output\\n'*30000); "
                             "raise SystemExit(1)")
        data = (folder/"relay.stderr").read_bytes()
        self.assertTrue(data.startswith(b"first fault\n"))
        self.assertTrue(data.endswith(b"[truncated]\n"))
        self.assertLessEqual(len(data), 16384)
        self.assertFalse((folder/"relay.stdout").exists())

    def test_scrub(self):
        folder = self.launch("import os; os.write(2,b'Error: session\\n-----BEGIN PRIVATE KEY-----\\n"
                             "dummy\\n-----END PRIVATE KEY-----\\nsecret=dummy\\n'+b'Z'*80+b'\\n"
                             "binary\\x00dummy\\n'); raise SystemExit(1)")
        data = (folder/"relay.stderr").read_bytes()
        self.assertTrue(data.startswith(b"Error: session\n"))
        self.assertIn(b"[redacted]", data)
        for fragment in (b"dummy",b"PRIVATE",b"Z"*20,b"binary"):
            self.assertNotIn(fragment,data)
