"""Offline aggregate RSS and generation controls for the W8 guard."""
import os
from pathlib import Path
import subprocess
import tempfile
import unittest
from unittest.mock import patch

from i1.common import digest, encode, now
from i2 import schema as c
from i2.capture import safety
from i2.entry import records, supervisor as s, timeline
from i2.tests.entry import support

MIB = 1 << 20
PAGE = os.sysconf("SC_PAGE_SIZE")
OWNER, GUARD, LAUNCHER = 100, 101, 102
ROLES = dict(zip(range(103, 108), s.MEDIA, strict=True))


class Aggregate(unittest.TestCase):
    def setUp(self):
        self.path = Path(self.enterContext(tempfile.TemporaryDirectory()))
        self.gauge = s.Gauge(self.path)
        self.gauge.owner = OWNER, OWNER
        self.gauge.worker = LAUNCHER, LAUNCHER
        self.sizes = {OWNER: 64*MIB, GUARD: 32*MIB, LAUNCHER: 32*MIB, **dict.fromkeys(ROLES, 800*MIB)}
        self.children = [LAUNCHER, *ROLES]
        self.enterContext(patch.object(s.os, "getpid", return_value=GUARD))
        self.enterContext(patch.object(s.os, "getppid", return_value=OWNER))
        self.enterContext(patch.object(s, "identity", side_effect=lambda pid: (pid, pid)))
        self.enterContext(patch.object(s, "descendants", side_effect=self.tree))
        self.roles = self.enterContext(patch.object(s, "role_of", side_effect=ROLES.get))
        self.read = self.enterContext(patch.object(safety, "process", side_effect=self.one))

    def tree(self, root, *, generations=None):
        if generations is not None:
            for pid in self.children:
                generations.setdefault(pid, pid)
        return list(self.children)

    def one(self, pid):
        n = self.sizes[pid]
        return dict(pid=pid, start=pid, cpu_us=pid+1, threads=1, rss_B=n, peak_B=n+PAGE)

    def test_review_owner(self):
        row = self.gauge.read()
        self.assertFalse(safety.safe(row), "accepted 4,128 MiB without the ledger owner")
        self.assertEqual(sum(r["rss_B"] for r in row["processes"].values()), 4128*MIB)
        self.assertEqual(row["processes"].get("owner"), self.one(OWNER))

    def test_boundary(self):
        self.sizes[OWNER] = 32*MIB
        row = self.gauge.read()
        self.assertTrue(safety.safe(row), "rejected exactly 4 GiB")
        self.assertEqual(row["tasks"], 6, "owner counted as a child")
        self.sizes[OWNER] += PAGE
        self.assertFalse(safety.safe(self.gauge.read()), "accepted 4 GiB plus one page")

    def test_review_live_read(self):
        self.sizes.update(dict.fromkeys(ROLES, 810*MIB))
        del self.sizes[105]
        def read(pid):
            if pid == 105:
                raise OSError("transient read")
            return self.one(pid)
        self.read.side_effect = read
        emitted, stopped = [], []
        ok = safety.sample_loop(10, lambda: 10, self.gauge.read,
            lambda sample, row: emitted.append(sample.valid) is None,
            lambda due, why: stopped.append(due), clock=lambda: 10)
        self.assertEqual((ok, emitted, stopped), (False, [False], [10]), "unreadable live role did not stop")
        self.assertEqual(sum(call.args == (105,) for call in self.read.call_args_list), 2)

    def test_retry_freshness(self):
        (self.path/"v0.ready").touch()
        failed = []
        def read(pid):
            if pid == 105 and not failed:
                failed.append(pid)
                raise KeyError("VmRSS")
            return self.one(pid)
        self.read.side_effect = read
        row = self.gauge.read()
        self.assertEqual(row["gauge_stale"], ["v0"], "retry lost a ready role")
        self.assertEqual(row["processes"].get("p105"), self.one(105))

    def test_unresolved_role(self):
        self.sizes[OWNER] = MIB
        self.roles.side_effect = lambda pid: None if pid == 105 else ROLES.get(pid)
        self.assertFalse(safety.safe(self.gauge.read()), "accepted an unresolved role")

    def test_missing_owner(self):
        del self.sizes[OWNER]
        self.assertFalse(safety.safe(self.gauge.read()), "accepted an unreadable owner")

    def test_changed_owner(self):
        self.sizes[OWNER] = MIB
        self.gauge.owner = OWNER, OWNER+1
        self.assertFalse(safety.safe(self.gauge.read()), "accepted a different owner generation")

    def test_changed_role_generation(self):
        self.sizes[OWNER] = MIB
        self.read.side_effect = lambda pid: dict(self.one(pid), start=pid+(pid == 105))
        self.assertFalse(safety.safe(self.gauge.read()), "role generation changed inside a bin")

    def test_owner_not_reaped(self):
        observed = {"owner": self.one(OWNER), "guard": self.one(GUARD), "p102": self.one(LAUNCHER)}
        spawned, reaped = s.exits(self.path, LAUNCHER, [], observed, start=LAUNCHER, usage=self.one(LAUNCHER))
        self.assertEqual((set(spawned), set(reaped)), ({"p102"}, {"p102"}), "owner joined to child wait4")

    def test_replay_edges(self):
        self.sizes[OWNER] = MIB
        guard = dict(B=0, end=safety.PERIOD, owner=[OWNER, OWNER])
        def series(missing=None):
            for due in (0, safety.PERIOD):
                row = dict(self.gauge.read(), actual_us=due, end_us=due, skipped=0)
                if due == missing:
                    for name in ("roster", "processes"):
                        row[name].pop("owner", None)
                yield c.Sample("safety", due, None, True, digest(encode(row)), None), row
        self.assertTrue(records.complete(guard, list(series()), 0), "complete owner grid rejected")
        for due in (0, safety.PERIOD):
            self.assertFalse(records.complete(guard, list(series(due)), 0), "missing owner attested")
        self.assertFalse(records.complete(dict(guard, owner=[OWNER, 1]), list(series()), 0),
                         "replay ignored the pre-fork owner pin")


class RealProcesses(unittest.TestCase):
    def setUp(self):
        self.path = Path(self.enterContext(tempfile.TemporaryDirectory()))
        self.gauge = s.Gauge(self.path)
        self.gauge.owner = s.identity(os.getppid())

    def test_incomplete_scan(self):
        with patch.object(os, "listdir", side_effect=PermissionError("task")) as listing:
            row = self.gauge.read()
        self.assertFalse(safety.safe(row), "incomplete tree accepted")
        self.assertEqual(listing.call_count, 2)

    def test_exit_race(self):
        child = subprocess.Popen(["/bin/sleep", "30"])
        self.addCleanup(child.wait)
        self.addCleanup(child.kill)
        process = safety.process
        def race(pid):
            if pid == child.pid:
                child.kill()
                child.wait(timeout=2)
                raise FileNotFoundError("reaped during sample")
            return process(pid)
        with patch.object(safety, "process", side_effect=race):
            row = self.gauge.read()
        self.assertIsNotNone(child.returncode, "exit race not exercised")
        self.assertTrue(safety.safe(row), "confirmed exit broke safety")
        self.assertNotIn(f"p{child.pid}", row["processes"])

    def test_real_grid(self):
        pin = s.identity(os.getpid())
        d = timeline.deadlines(support.LIFE, now()+250_000)
        def work():
            import time
            time.sleep(.42)
            return 0
        code, end = s.run(self.path, d, work, ports=())
        self.assertEqual((code, end.get("owner")), (0, list(pin)), "guard omitted the pre-fork pin")
        samples = records.read_samples(self.path)
        self.assertTrue(records.complete(end, samples, d.B))
        self.assertGreaterEqual(len(samples), 2)
        for _, row in samples:
            self.assertEqual(row["roster"]["owner"], list(pin))
            self.assertEqual(sum(p["pid"] == pin[0] for p in row["processes"].values()), 1)
            self.assertGreater(row["processes"]["owner"]["cpu_us"], 0)
            self.assertGreaterEqual(row["processes"]["owner"]["peak_B"], row["processes"]["owner"]["rss_B"])
        self.assertEqual(set(samples[-1][1]["processes"]), {"guard", "owner"})
