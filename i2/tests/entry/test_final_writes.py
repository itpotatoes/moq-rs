"""A22. Sparse retained files, actual terminal writers and no live workers."""
import os
import shutil
import signal
import unittest
from unittest.mock import PropertyMock, patch

from i1.launch import immutable, load
from i2.capture.storage import Caps, LIMITS
from i2.entry import readiness, records, series, supervisor, timeline
from i2.link import suite, verify
from i2.tests.entry import support as s, test_readiness, test_records
from i2.validity import EntryFacts


def setUpModule():
    s.synthetic_inventory()


def fill(path, target, name="v0/pad"):
    file = path/name
    file.parent.mkdir(exist_ok=True)
    with file.open("wb") as f:
        f.truncate(target-series.size(path))
    assert series.size(path) == target


class Settlement(test_readiness.Base):
    """Exercise the whole ladder with inert in-process capture and a fake file hash."""
    def settle(self, free, extra=0):
        self.b.through(4)
        self.path = self.root/"udp"/"I1-pressure"/"1"
        original = suite.settle

        def capture(stage, path, deadline):
            s.capture(stage, path, deadline)
            if stage == "light":
                for i in range(extra):
                    (path/str(i)).touch()

        def filled(grant, guard, **kwargs):
            fill(grant.path, Caps().suite-free, "light/data")
            return original(grant, guard, **kwargs)

        with patch.object(readiness, "bounded", side_effect=lambda fn, *_: fn), \
                patch.object(verify, "file_sha", return_value="f"*64), patch.object(suite, "settle", filled):
            return self.b.suite(5, capture=capture)

    def prefix(self):
        return [n for n in ("outcome", "completion", "observed") if (self.path/n).exists()]

    def refused(self, state):
        self.assertEqual(series.size(self.path), Caps().suite-1)
        result = self.result(5)
        self.assertIn("retained attempt cap", result["failure"])
        self.assertEqual((result["signed"], result["safe"], state["next"]), (None, False, ("hold", 5)))

    def test_outcome(self):
        state = self.settle(1)
        self.assertEqual(self.prefix(), [])
        self.refused(state)

    def test_completion(self):
        state = self.settle(4097)
        self.assertEqual(self.prefix(), ["outcome"])
        self.refused(state)

    def test_observed(self):
        state = self.settle(8193)
        self.assertEqual(self.prefix(), ["outcome", "completion"])
        self.refused(state)

    def test_large_outcome(self):
        state = self.settle(4096, extra=64)
        self.assertFalse((self.path/"outcome").exists())
        self.assertEqual(state["next"], ("hold", 5))

    def test_full_suite(self):
        state = self.settle(3*4096)
        self.assertEqual(state["next"], ("handoff", 5))
        self.assertEqual(series.size(self.path), Caps().suite)
        suite.sealed(self.path, self.result(5)["signed"])


class FinalRecords(unittest.TestCase):
    B = test_records.Synthetic.B

    def guard(self, target, name="v0/pad", orphans=(), published=False):
        path = s.root()
        self.addCleanup(shutil.rmtree, path)
        self.path = path
        if published:
            immutable(path/"release.json", dict(at=self.B+18_500_000, id="a"*64))
        fill(path, target, name)
        # End a deterministic guard with no OS child or scheduled sampling.
        with patch.object(os, "setsid"), patch.object(signal, "signal"), \
                patch.object(supervisor.ctypes, "CDLL") as libc, patch.object(os, "fork", return_value=101), \
                patch.object(supervisor.inherited, "clear"), patch.object(supervisor, "identity", return_value=(101, 17)), \
                patch.object(os, "wait4", return_value=(101, 0, None)), patch.object(supervisor, "reap_all", return_value=orphans), \
                patch.object(supervisor, "resources", return_value={}), patch.object(supervisor, "exits", return_value=({}, {})), \
                patch.object(supervisor.safety, "Sampler") as sampler:
            libc.return_value.prctl.return_value = 0
            end = self.B + (21_000_000 if published else 100_000)
            type(sampler.return_value).last = PropertyMock(side_effect=[end-100_000, end])
            times = iter((self.B-1, self.B, end, end+1))
            return supervisor.guard(path, timeline.deadlines(s.LIFE, self.B), None, ports=(), clock=lambda: next(times))

    def test_guard_end(self):
        with self.assertRaisesRegex(ValueError, "retained attempt cap"):
            self.guard(Caps().setup-1)
        self.assertFalse((self.path/"guard.end").exists())
        self.assertEqual(series.size(self.path), Caps().setup-1)

    def test_guard_category(self):
        with self.assertRaisesRegex(ValueError, "retained category cap"):
            self.guard(LIMITS["guard"]-1, "guard.pad")
        self.assertFalse((self.path/"guard.end").exists())

    def test_guard_media(self):
        with self.assertRaisesRegex(ValueError, "retained attempt cap"):
            self.guard(Caps().media-1, published=True)
        self.assertFalse((self.path/"guard.end").exists())
        self.assertEqual(series.size(self.path), Caps().media-1)

    def test_guard_large(self):
        with self.assertRaisesRegex(ValueError, "retained attempt cap"):
            self.guard(Caps().setup-4096, orphans=[(i, 0, {}) for i in range(1000, 1512)])
        self.assertFalse((self.path/"guard.end").exists())

    def test_guard_exact(self):
        self.assertTrue(self.guard(Caps().setup-4096).clean)
        self.assertTrue(load(self.path/"guard.end")["clean"])
        self.assertEqual(series.size(self.path), Caps().setup)

    def facts(self, path, tmp, attempt, left):
        fill(path, Caps().media-left)
        with self.assertRaises(records.ExportGap) as raised:
            records.write(attempt, path, tmp, facts=EntryFacts("yes", reaped=True))
        self.assertEqual(raised.exception.entry, "yes")
        self.assertIn("retained attempt cap", raised.exception.cause)
        self.assertFalse((path/records.ROWS).exists())
        self.assertFalse((path/records.SEAL).exists())

    def test_facts(self):
        attempt, tmp, path = test_records.Synthetic.make(self)
        immutable(path/"release.staged", dict(at=self.B+18_500_000, id="a"*64))
        self.facts(path, tmp, attempt, 1)
        self.assertFalse((path/records.FACTS).exists())
        self.assertEqual(series.size(path), Caps().media-1)

    def test_facts_setup(self):
        attempt, tmp, path = test_records.Synthetic.make(self)
        fill(path, Caps().setup-1)
        with self.assertRaisesRegex(records.ExportGap, "retained attempt cap") as raised:
            records.write(attempt, path, tmp, facts=EntryFacts("no", reaped=True))
        self.assertEqual(raised.exception.entry, "no")
        self.assertFalse((path/records.FACTS).exists())
        self.assertEqual(series.size(path), Caps().setup-1)

    def test_facts_before_derivatives(self):
        attempt, tmp, path = test_records.Synthetic.make(self)
        immutable(path/"release.staged", dict(at=self.B+18_500_000, id="a"*64))
        self.facts(path, tmp, attempt, 4096)
        self.assertEqual(load(path/records.FACTS)["entry"], "yes")
        self.assertEqual(series.size(path), Caps().media)
