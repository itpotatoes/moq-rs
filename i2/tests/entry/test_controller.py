"""The waiting dispatcher remains in the W4 grid until the guard reaps."""
import os
from pathlib import Path
import tempfile
import time
from types import SimpleNamespace as NS
import unittest
from unittest.mock import patch

from i1.common import digest, encode, now
from i2 import schema as c
from i2.capture import safety
from i2.entry import q11_operator as op, records, supervisor as s, timeline, witnesses
from i2.tests.entry import support, test_rss

PID = 99
PIN = (PID, PID)
MIB = test_rss.MIB


class Accounting(unittest.TestCase):
    tree = test_rss.Aggregate.tree
    one = test_rss.Aggregate.one

    def setUp(self):
        test_rss.Aggregate.setUp(self)
        self.gauge.controller = PIN
        self.sizes[test_rss.OWNER] = 16*MIB
        self.sizes[PID] = 16*MIB

    def test_omission(self):
        self.sizes[PID] = 32*MIB
        row = self.gauge.read()
        self.assertFalse(safety.safe(row), "accepted 4112 MiB by dropping the waiting controller")
        self.assertEqual(sum(p["rss_B"] for p in row["processes"].values()), 4112*MIB)

    def test_boundary(self):
        row = self.gauge.read()
        self.assertTrue(safety.safe(row), "refused inclusive controller boundary")
        self.assertEqual(row["tasks"], 6)
        self.assertTrue(row["processes"].get("controller") == self.one(PID), "lost controller reading")
        self.assertTrue(row["roster"].get("controller") == PIN, "lost controller generation")
        self.assertEqual(sum(c.args == (PID,) for c in self.read.call_args_list), 1)

    def test_page(self):
        self.sizes[PID] += test_rss.PAGE
        self.assertFalse(safety.safe(self.gauge.read()), "accepted cap plus one page")

    def test_unreadable(self):
        for exc in (FileNotFoundError(), PermissionError(), KeyError(), IndexError(), ValueError()):
            calls = []
            def gone(pid):
                if pid == PID and not calls:
                    calls.append(pid)
                    raise exc
                return self.one(pid)
            self.read.side_effect = gone
            row = self.gauge.read()
            self.assertFalse(safety.safe(row), "admitted missing controller read")
            self.assertTrue(row.get("loss") is True and row.get("process_error") == type(exc).__name__,
                            "unreadable controller left no loss evidence")
            self.assertTrue(row.get("controller") == PIN, "failed bin lost its controller pin")

    def test_replaced(self):
        self.read.side_effect = lambda pid: dict(self.one(pid), start=pid+(pid == PID))
        self.assertFalse(safety.safe(self.gauge.read()), "accepted replacement controller")

    def test_invalid(self):
        row = self.gauge.read()
        self.assertFalse(safety.safe(dict(row, controller=(PID, 0))), "wrong controller pin accepted")
        row.pop("controller", None)
        self.assertFalse(safety.safe(row), "unbound controller accepted")

    def test_duplicate(self):
        self.gauge.controller = (test_rss.OWNER,)*2
        self.assertFalse(safety.safe(self.gauge.read()), "controller duplicated owner")

    def test_exit_and_stale(self):
        del self.sizes[105]
        with patch.object(s, "exited", side_effect=lambda pid: pid == 105):
            row = self.gauge.read()
        self.assertTrue(safety.safe(row))
        self.assertIn("controller", row["processes"])
        self.assertNotIn("p105", row["processes"])
        self.sizes[105] = 800*MIB
        (self.path/"v0.ready").touch()
        self.assertFalse(safety.safe(self.gauge.read()), "controller masked stale role")

    def test_joins(self):
        observed = {"controller": self.one(PID)}
        spawned, reaped = s.exits(self.path, 102, [], observed, start=102, usage=self.one(102))
        self.assertEqual((sorted(spawned), sorted(reaped)), (["p102"], ["p102"]), "controller in wait4")

    def grid(self):
        guard = dict(B=0, end=safety.PERIOD, owner=[100, 100], controller=list(PIN))
        samples = []
        for due in (0, safety.PERIOD):
            row = dict(self.gauge.read(), actual_us=due, end_us=due, skipped=0)
            samples.append((c.Sample("safety", due, None, True, digest(encode(row)), None), row))
        guard["controller_last"] = self.one(PID)
        return guard, samples

    def test_grid(self):
        guard, samples = self.grid()
        self.assertTrue(records.complete(guard, samples, 0), "complete controller grid rejected")
        for index in (0, -1):
            guard, samples = self.grid()
            row = samples[index][1]
            for key in ("processes", "roster"):
                row[key].pop("controller", None)
            self.assertFalse(records.complete(guard, samples, 0), "missing controller admitted")
            row.pop("controller", None)
            self.assertFalse(records.complete(guard, samples, 0), "missing controller pin admitted")

    def test_seal(self):
        guard, samples = self.grid()
        for value in (None, [PID, 1]):
            self.assertFalse(records.complete(dict(guard, controller=value), samples, 0),
                             "guard controller disagrees with samples")
        for name in ("rss_B", "peak_B", "cpu_us", "threads"):
            guard, samples = self.grid()
            guard["controller_last"][name] += 1
            self.assertFalse(records.complete(guard, samples, 0), "guard controller tail changed")

    def test_export(self):
        guard, samples = self.grid()
        (self.path/"guard.end").write_bytes(encode(guard))
        (self.path/"guard.samples").write_bytes(b"".join(encode([a.as_dict(), r]) for a, r in samples))
        header = c.Header.for_attempt(c.Attempt(support.LIFE, 1, support.RUN, "cd"*32), records.ROLE)
        journal = NS(rows=[c.Event(header, n, r["actual_us"], "W8", a)
                           for n, (a, r) in enumerate(samples, 1)])
        cap = NS(sources={"relay": NS(seal=dict(through=0))}, rows={"relay": []}, native_ref={},
                 put=lambda *a, **kw: c.Ref("relay", 1))
        account = witnesses.host(cap, self.path, journal)
        readings = {r.name: (r.value, r.unit) for r in account.readings}
        self.assertEqual(readings["rss"], (4096*MIB, "B"))
        for name, unit in (("rss_B", "B"), ("peak_B", "B"), ("cpu_us", "us"), ("threads", "count")):
            self.assertTrue(readings.get("controller_"+name) == (self.one(PID)[name], unit),
                            "controller export missing or incorrect "+name)
        self.assertEqual(len(account.readings), 11)


class DispatchPin(unittest.TestCase):
    def setUp(self):
        self.path = Path(self.enterContext(tempfile.TemporaryDirectory()))
        self.job = op.Job(self.path, "i", "a", "r", "b")
        self.pin = s.identity(os.getpid())
        self.token = "%d:%d" % self.pin

    def test_children(self):
        with patch.object(op.subprocess, "run", return_value=NS(returncode=0)) as call:
            for step in self.job.steps:
                op.invoke(self.job, *step)
                self.assertTrue(call.call_args.kwargs["env"].get("I2_CONTROLLER") == self.token,
                                "dispatch omitted actual controller identity")

    def test_rehearse(self):
        seen = []
        def child(cmd, **kw):
            Path(cmd[cmd.index("-o")+1]).touch()
            seen.append(kw["env"].get("I2_CONTROLLER"))
            return NS(returncode=0)
        with patch.object(op.subprocess, "run", child):
            op.rehearse(self.path, "positive")
        self.assertTrue(seen == [self.token], "rehearsal omitted controller")

    def test_parent(self):
        self.enterContext(patch.object(s.decision, "create"))
        parent = s.identity(os.getppid())
        for token in ("", self.token, "%d:%d" % (parent[0], parent[1]+1)):
            with patch.dict(os.environ, I2_CONTROLLER=token), patch.object(os, "fork", return_value=123) as fork, \
                    patch.object(os, "waitpid", return_value=(123, 0)):
                with self.assertRaisesRegex(ValueError, "controller"):
                    s.run(self.path, None, None, ports=())
                self.assertFalse(fork.called, "forked before verifying parent")

    def test_through_wait(self):
        (self.path/"guard.end").write_bytes(encode(dict(controller=list(s.identity(os.getppid())))))
        token = "%d:%d" % s.identity(os.getppid())
        with patch.dict(os.environ, I2_CONTROLLER=token), patch.object(os, "fork", return_value=123), \
                patch.object(os, "waitpid", return_value=(123, 0)), \
                patch.object(os, "getppid", side_effect=[os.getppid(), os.getpid()]):
            with self.assertRaisesRegex(ValueError, "controller"):
                s.run(self.path, None, None, ports=())

    def test_seal(self):
        token = "%d:%d" % s.identity(os.getppid())
        with patch.dict(os.environ, I2_CONTROLLER=token), patch.object(os, "fork", return_value=123), \
                patch.object(os, "waitpid", return_value=(123, 0)):
            (self.path/"guard.end").write_bytes(encode(dict(controller=[1, 0])))
            with self.assertRaisesRegex(ValueError, "controller seal"):
                s.run(self.path, None, None, ports=())

    def test_real_grid(self):
        # The test is the waiting controller. Only the owner, guard and an
        # inert sleeping worker are forked. No ports, CLI actions or roles.
        with patch.dict(os.environ, I2_CONTROLLER=self.token):
            owner = os.fork()
            if not owner:
                try:
                    d = timeline.deadlines(support.LIFE, now()+250_000)
                    code, _ = s.run(self.path, d, lambda: time.sleep(.42) or 0, ports=())
                    os._exit(code)
                except BaseException:
                    os._exit(125)
            status = os.waitstatus_to_exitcode(os.waitpid(owner, 0)[1])
        self.assertEqual(status, 0, "controller grid failed")
        end = s.load(self.path/"guard.end")
        self.assertTrue(end.get("controller") == list(self.pin), "guard lost dispatcher pin")
        self.assertEqual(end["owner"][0], owner)
        samples = records.read_samples(self.path)
        self.assertGreaterEqual(len(samples), 2)
        for _, row in samples:
            self.assertTrue(row.get("controller") == list(self.pin), "guard dropped controller")
            self.assertEqual(sum(p["pid"] == self.pin[0] for p in row["processes"].values()), 1)
        self.assertTrue(end.get("controller_last") == samples[-1][1]["processes"]["controller"],
                        "guard lost last controller resources")
        self.assertTrue(records.complete(end, samples, end["B"]))
        self.assertEqual(set(samples[-1][1]["processes"]), {"controller", "owner", "guard"})
