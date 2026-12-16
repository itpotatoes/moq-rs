"""Offline aggregate RSS and generation controls for the W8 guard."""
import os
from pathlib import Path
import subprocess
import tempfile
from types import SimpleNamespace as NS
import unittest
from unittest.mock import patch

from i1.common import digest, encode, now
from i2 import schema as c
from i2.capture import safety
from i2.entry import records, supervisor as s, timeline, witnesses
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
        self.enterContext(patch.object(s, "exited", return_value=False))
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
        row = self.gauge.read()
        self.assertFalse(safety.safe(row), "accepted a different owner generation")
        self.assertEqual(row.get("process_error"), "ValueError", "owner generation not checked during scan")

    def test_parent_lost(self):
        self.sizes[OWNER] = MIB
        with patch.object(os, "getppid", return_value=1):
            self.assertFalse(safety.safe(self.gauge.read()), "accepted reparented guard")

    def test_role_changed(self):
        self.sizes[OWNER] = MIB
        self.assertTrue(safety.safe(self.gauge.read()))
        self.roles.side_effect = lambda pid: "proxy" if pid == 105 else ROLES[pid]
        self.assertFalse(safety.safe(self.gauge.read()), "accepted a changed descriptor")

    def test_missing_live_child(self):
        self.sizes[OWNER] = MIB
        self.assertTrue(safety.safe(self.gauge.read()))
        self.children.remove(105)
        self.assertFalse(safety.safe(self.gauge.read()), "incomplete census lost a known live PID")

    def test_missing_worker(self):
        self.sizes[OWNER] = MIB
        self.children.remove(LAUNCHER)
        self.assertFalse(safety.safe(self.gauge.read()), "unreadable launcher omitted at B")

    def test_changed_role_generation(self):
        self.sizes[OWNER] = MIB
        self.read.side_effect = lambda pid: dict(self.one(pid), start=pid+(pid == 105))
        row = self.gauge.read()
        self.assertFalse(safety.safe(row), "role generation changed inside a bin")
        self.assertEqual(row.get("process_error"), "ValueError", "changed PID not rejected during scan")

    def test_owner_not_reaped(self):
        observed = {"owner": self.one(OWNER), "guard": self.one(GUARD), "p102": self.one(LAUNCHER)}
        spawned, reaped = s.exits(self.path, LAUNCHER, [], observed, start=LAUNCHER, usage=self.one(LAUNCHER))
        self.assertEqual((sorted(spawned), sorted(reaped)), (["p102"], ["p102"]), "owner joined to child wait4")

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

    def test_roster(self):
        self.sizes[OWNER] = MIB
        row = self.gauge.read()
        self.assertTrue(safety.safe(row))
        self.assertFalse(safety.safe(dict(row, owner=[OWNER, 1])), "wrong pin accepted")
        for name in ("roster", "processes"):
            del row[name]["guard"]
        self.assertFalse(safety.safe(row), "owner alone substituted for guard")

    def test_bad_read_evidence(self):
        self.sizes[OWNER] = MIB
        self.read.side_effect = IndexError("truncated stat")
        row = self.gauge.read()
        self.assertEqual((row.get("loss"), row.get("process_error"), row["processes"]),
                         (True, "IndexError", {}), "failed read must leave an invalid bin")

    def test_owner_usage(self):
        self.sizes[OWNER] = MIB
        row = self.gauge.read()
        for key in ("cpu_us", "peak_B", "rss_B"):
            owner = row["processes"]["owner"].copy()
            del owner[key]
            self.assertFalse(safety.safe(dict(row, processes=dict(row["processes"], owner=owner))),
                             "incomplete owner resource evidence")

    def test_failed_scan_keeps_owner(self):
        self.sizes[OWNER] = MIB
        del self.sizes[105]
        row = self.gauge.read()
        self.assertFalse(safety.safe(row), "failed scan admitted")
        self.assertEqual(row["processes"].get("owner"), self.one(OWNER), "owner lost on child read failure")
        self.assertEqual(row["roster"].get("owner"), (OWNER, OWNER))

    def test_host(self):
        end = dict(B=100, end=100+safety.PERIOD, owner=[2, 1])
        (self.path/"guard.end").write_bytes(encode(end))
        support.safety_bins(self.path, end["B"], end["end"])
        header = c.Header.for_attempt(c.Attempt(support.LIFE, 1, support.RUN, "cd"*32), records.ROLE)
        journal = NS(rows=[c.Event(header, n, row["actual_us"], "W8", sample)
                           for n, (sample, row) in enumerate(records.read_samples(self.path), 1)])
        cap = NS(sources={"relay": NS(seal=dict(through=100))}, rows={"relay": []}, native_ref={},
                 put=lambda *a, **kw: c.Ref("relay", 1))
        account = witnesses.host(cap, self.path, journal)
        self.assertEqual({r.name: (r.value, r.unit) for r in account.readings},
                         {"available_B": (100, "B"), "free_B": (1<<30, "B"), "output_B": (3, "B"),
                          "rss": (9, "B"), "owner_cpu_us": (7, "us"), "owner_peak_B": (6, "B"),
                          "owner_rss_B": (5, "B")}, "host export lost owner resources")
        self.assertEqual(len(account.readings), 7)
        (self.path/"guard.end").write_bytes(encode(dict(end, owner=[2, 2])))
        with self.assertRaisesRegex(ValueError, "host safety coverage"):
            witnesses.host(cap, self.path, journal)


class RealProcesses(unittest.TestCase):
    def setUp(self):
        self.path = Path(self.enterContext(tempfile.TemporaryDirectory()))
        self.gauge = support.gauge(self.path)

    def test_partial_task_list(self):
        with patch.object(os, "listdir", return_value=[]):
            self.assertFalse(safety.safe(self.gauge.read()), "missing task leader accepted")

    def test_partial_children(self):
        # Discover the child before another task fails. It cannot vanish
        # without exit evidence on the second scan.
        pid = str(os.getpid())
        with patch.object(os, "listdir", side_effect=[[pid, "88"], [pid]]), \
                patch.object(os, "open", side_effect=[11, PermissionError(), 12]), \
                patch.object(os, "read", side_effect=[b"123 ", b"", b""]), patch.object(os, "close"), \
                patch.object(s, "exited", return_value=False):
            row = self.gauge.read()
        self.assertFalse(safety.safe(row), "retry discarded partial child list")

    def test_generation_reuse(self):
        child = subprocess.Popen(["/bin/sleep", "30"])
        self.addCleanup(child.wait)
        self.addCleanup(child.kill)
        generations = {child.pid: 1+s.identity(child.pid)[1]}
        with self.assertRaisesRegex(ValueError, "child generation"):
            s.descendants(os.getpid(), generations=generations)

    def test_zombie(self):
        child = subprocess.Popen(["/bin/true"])
        self.addCleanup(child.wait)
        os.waitid(os.P_PID, child.pid, os.WEXITED | os.WNOWAIT)
        self.assertTrue(s.exited(child.pid), "zombie not recognized")
        self.assertFalse(child.pid in s.descendants(os.getpid()), "zombie classified as a live child")
        self.assertTrue(safety.safe(self.gauge.read()), "zombie required an RSS sample")
        self.assertFalse(s.exited(os.getpid()), "live PID treated as exited")

    def test_descriptor(self):
        for data in (b"role\0--i2\0relay\0--i2\0v2\0", b"role\0--i2\0helper\0", b""):
            with patch.object(Path, "read_bytes", return_value=data):
                with self.assertRaises(ValueError):
                    s.role_of(123)
        with patch.object(Path, "read_bytes", return_value=b"role\0--i2\0v1\0"):
            self.assertEqual(s.role_of(123), "v1")
        with patch.object(Path, "read_bytes", return_value=b"openssl\0req\0"):
            try:
                helper = s.role_of(123)
            except ValueError:
                helper = None
            self.assertEqual(helper, "helper", "known helper not resolved")
        with patch.object(Path, "read_bytes", side_effect=PermissionError()):
            with self.assertRaises(PermissionError):
                s.role_of(123)

    def test_pin_before_fork(self):
        calls = []
        def pin(pid):
            calls.append("owner" if pid == os.getpid() else "other")
            return pid, 1
        with patch.object(s, "identity", side_effect=pin), \
                patch.object(os, "fork", side_effect=lambda: calls.append("fork") or 123), \
                patch.object(os, "waitpid", return_value=(123, 0)):
            s.run(self.path, None, None)
        self.assertEqual(calls, ["owner", "fork"], "owner pin not taken before fork")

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
        self.assertTrue(end.get("owner") == list(pin), "guard omitted the pre-fork pin")
        self.assertEqual(code, 0, "guard rejected a complete live grid")
        samples = records.read_samples(self.path)
        self.assertTrue(records.complete(end, samples, d.B))
        self.assertGreaterEqual(len(samples), 2)
        for _, row in samples:
            self.assertEqual(row["roster"]["owner"], list(pin))
            self.assertEqual(sum(p["pid"] == pin[0] for p in row["processes"].values()), 1)
            self.assertGreater(row["processes"]["owner"]["cpu_us"], 0)
            self.assertGreaterEqual(row["processes"]["owner"]["peak_B"], row["processes"]["owner"]["rss_B"])
        self.assertEqual(set(samples[-1][1]["processes"]), {"guard", "owner"})

    def test_two_exits(self):
        children = {}
        for _ in range(2):
            child = subprocess.Popen(["/bin/sleep", "30"])
            self.addCleanup(child.wait)
            self.addCleanup(child.kill)
            children[child.pid] = child
        process = safety.process
        def race(pid):
            if pid in children:
                children[pid].terminate()
                children[pid].wait(timeout=2)
            return process(pid)
        with patch.object(safety, "process", side_effect=race), patch.object(s, "descendants", wraps=s.descendants) as scan:
            row = self.gauge.read()
        self.assertTrue(all(c.returncode is not None for c in children.values()))
        self.assertTrue(safety.safe(row), "two confirmed exits exhausted the whole-tree retry")
        self.assertEqual(scan.call_count, 1, "confirmed resource exit forced a rescan")
        self.assertEqual(set(row["processes"]), {"guard", "owner"})

    def test_teardown_window(self):
        # The watchdog fixture recorded an unresolved scan at bin +1,923 us.
        # Model a child still exiting until 2 ms, then reap it.
        child = subprocess.Popen(["/bin/sleep", "30"])
        self.addCleanup(child.wait)
        self.addCleanup(child.kill)
        clock = support.Clock(0)
        def wait(seconds):
            clock.t += round(seconds*1_000_000)
            if clock.t >= 2000:
                child.terminate()
                child.wait()
        with patch.object(s.time, "sleep", side_effect=wait), patch.object(s, "role_of", side_effect=ValueError()):
            row = self.gauge.read()
        self.assertTrue(safety.safe(row), "reread ran before teardown could be confirmed")
        self.assertLess(clock.t, safety.PERIOD)

    def test_two_census_exits(self):
        children = {}
        for _ in range(2):
            child = subprocess.Popen(["/bin/sleep", "30"])
            self.addCleanup(child.wait)
            self.addCleanup(child.kill)
            children[Path(f"/proc/{child.pid}/stat")] = child
        original = Path.read_text
        def race(path, *args, **kw):
            if path in children:
                children[path].terminate()
                children[path].wait(timeout=2)
            return original(path, *args, **kw)
        with patch.object(Path, "read_text", race), patch.object(s, "descendants", wraps=s.descendants) as scan:
            row = self.gauge.read()
        self.assertTrue(all(c.returncode is not None for c in children.values()))
        self.assertTrue(safety.safe(row), "reaped children lost the census twice")
        self.assertEqual(scan.call_count, 1, "confirmed census exit forced a rescan")

    def test_vanished_task_file(self):
        # Two different task files can vanish as a role tears down.
        entries = os.listdir(f"/proc/{os.getpid()}/task")
        with patch.object(os, "listdir", side_effect=[FileNotFoundError(), FileNotFoundError(), entries]):
            row = self.gauge.read()
        self.assertTrue(safety.safe(row), "did not complete the teardown census")
        with patch.object(os, "listdir", side_effect=FileNotFoundError()) as listing:
            row = self.gauge.read()
        self.assertEqual(listing.call_count, 3)
        self.assertFalse(safety.safe(row), "permanently missing task file accepted")
        self.assertIn("owner", row["processes"])
