"""Cross-process publication contract for launcher control files."""
from concurrent.futures import ThreadPoolExecutor
import os
from pathlib import Path
import stat
import sys
from tempfile import TemporaryDirectory
from types import SimpleNamespace
from unittest import TestCase
from unittest.mock import patch

from i1 import launch, lite
from i1.common import digest, encode


RUN = "0123456789abcdef"
DOC = dict(run=RUN, manifest="0"*64, version="mv.i2.release.1", t0=20_000_000, at=165_108)


class Publication(TestCase):
    def setUp(self):
        tmp = TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.path = Path(tmp.name)/"withheld"

    def at_write(self, publish):
        # Pause before the real buffered write. A second thread opens by name,
        # without the launcher's lock, just like Participant::setup_stop.
        def read():
            try:
                return self.path.read_bytes()
            except FileNotFoundError:
                return None

        samples = []
        with ThreadPoolExecutor(max_workers=1) as reader:
            def probe(frame, event, call):
                if (event == "c_call" and call.__name__ == "write" and
                        frame.f_code in (launch.immutable.__code__, lite.Children.withhold.__code__)):
                    samples.append(reader.submit(read).result())

            old = sys.getprofile()
            sys.setprofile(probe)
            try:
                publish()
            finally:
                sys.setprofile(old)
        return samples

    def test_withheld(self):
        samples = self.at_write(lambda: launch.immutable(self.path, DOC))
        self.assertEqual(samples, [None])
        self.assertEqual(self.path.read_bytes(), encode(DOC))

    def test_lite_marker(self):
        done = []
        child = SimpleNamespace(d=self.path.parent, children={"relay": None},
                                status=lambda role: 0 if done else None,
                                log=SimpleNamespace(first_loss=False, put=lambda *a, **kw: done.append(kw)))
        samples = self.at_write(lambda: lite.Children.withhold(child, ValueError("barrier timeout v0"), RUN))
        self.assertEqual(samples, [None])
        self.assertEqual(self.path.read_bytes(), RUN.encode())
        reference = self.path.with_name("reference")
        with reference.open("x"):
            pass
        self.assertTrue(self.path.stat().st_mode == reference.stat().st_mode, "Lite marker permissions")

    def test_synced_before_link(self):
        raw = encode(DOC)
        phases = []
        fsync = os.fsync

        def record(fd):
            s = os.fstat(fd)
            if stat.S_ISDIR(s.st_mode):
                phases.append(("directory", os.path.samestat(s, self.path.parent.stat()), self.path.exists()))
            else:
                local = Path(os.readlink(f"/proc/self/fd/{fd}")).parent == self.path.parent
                phases.append(("file", local, s.st_nlink, s.st_size, stat.S_IMODE(s.st_mode),
                               sorted(p.name for p in self.path.parent.iterdir())))
            fsync(fd)

        with patch.object(os, "fsync", record):
            result = launch.immutable(self.path, DOC)
        self.assertEqual(phases, [("file", True, 0, len(raw), 0o400, []), ("directory", True, True)])
        self.assertEqual(result, digest(raw))
        self.assertEqual(self.path.stat().st_nlink, 1)
        self.assertEqual(self.path.read_bytes(), raw)

    def test_no_replace(self):
        launch.immutable(self.path, DOC)
        original = self.path.stat()
        with self.assertRaises(FileExistsError):
            launch.immutable(self.path, dict(DOC, at=0))
        self.assertTrue(os.path.samestat(original, self.path.stat()))
        self.assertEqual(self.path.read_bytes(), encode(DOC))

    def test_sync_failure(self):
        with patch.object(os, "fsync", side_effect=OSError("failed file sync")), self.assertRaises(OSError):
            launch.immutable(self.path, DOC)
        self.assertEqual(sorted(p.name for p in self.path.parent.iterdir()), [])

    def test_directory_sync_failure(self):
        fsync = os.fsync
        synced = []

        def fail_directory(fd):
            synced.append(fd)
            if stat.S_ISDIR(os.fstat(fd).st_mode):
                raise OSError("directory sync")
            fsync(fd)

        with patch.object(os, "fsync", fail_directory), self.assertRaises(OSError):
            launch.immutable(self.path, DOC)
        self.assertEqual(self.path.read_bytes(), encode(DOC))
        for fd in synced:
            with self.assertRaises(OSError):
                os.fstat(fd)
