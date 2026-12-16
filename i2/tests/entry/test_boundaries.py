"""Offline boundary controls for the W8 candidate and retained attempt."""
from pathlib import Path
import os
import shutil
from unittest import TestCase
from unittest.mock import patch

from i1.checker import Issues
from i1.common import encode
from i1.launch import immutable
from i2 import plan
from i2.entry import coverage, ledger, live, progression, readiness, setup, supervisor
from i2.tests.entry import support as s, test_budget as budget, test_release as release


class Publication(release.Base):
    def test_loss_blocks_quota(self):
        refs = self.ready_all()
        self.clock.t = self.d.publish_from
        self.log.first_loss = [3, self.clock(), "launcher", "loss"]
        charged = []
        with self.assertRaises(ValueError):
            self.lock.commit(refs, lambda _: True, self.log, lambda: charged.append(True))
        self.assertEqual(charged, [])
        self.assertFalse(self.lock.staged.exists())


class Evidence(TestCase):
    def setUp(self):
        parent = s.root()
        self.addCleanup(shutil.rmtree, parent)
        self.path = parent/s.RUN
        self.path.mkdir()

    def test_elapsed(self):
        ends = {"v0": {"generated": 1}, "relay": {"generated": 0}}
        roles = ("v0", "relay", "proxy")
        span = coverage.Span((), 5, True)
        self.assertEqual(progression.media_us("yes", ends, 100, 10, roles, span), 5)
        self.assertIsNone(progression.media_us("unknown", ends, 100, 10, roles, span))
        self.assertIsNone(progression.media_us("yes", ends, 100, 10, roles, coverage.Span((), None, False)))
        self.assertIsNone(progression.media_us("yes", {}, 100, 10, roles, span))

    def test_refused_archive(self):
        # Complete bytes do not undo the refusal of the final record charge.
        record = live.retain(self.path, budget.ledger(), {"catalogue": b"data"}, 1 << 20)
        self.assertEqual(record["status"], "retained")
        path = self.path/"archive.json"
        path.chmod(0o600)
        path.write_bytes(encode(dict(record, status="refused")))
        issues = Issues()
        setup.archived(self.path, issues)
        self.assertEqual([r[3] for r in issues.rows], ["private archive"])

    def test_native_share(self):
        immutable(self.path/"v0.reserved", dict(role="v0", budget_B=4096, media_B=16384))
        try:
            with patch.object(ledger, "native_inventory", return_value={"held": 8192}):
                row = readiness.native_usage(self.path)
        except ValueError:
            self.fail("valid native share was refused")
        self.assertEqual(row["roles"]["v0"], dict(native_B=8192, media_B=16384, over=False))

    def test_deadline(self):
        # A past deadline must reject even a fast successful child.
        stage = readiness.bounded(lambda *_: None, lambda: 101)
        with self.assertRaises(ValueError):
            stage("light", self.path, 100)

    def test_charge_batch(self):
        owner = budget.ledger()
        ctx = plan.Context(s.LIFE, s.RUN, budget.B, self.path)
        history = ledger.History(ctx, 1, owner)
        try:
            with history.extension():
                with self.assertRaises(ValueError):
                    with history.extension():
                        pass
        except ValueError:
            self.fail("first extension refused")

    def test_task_children(self):
        # Each thread has its own procfs file, possibly longer than one read.
        with patch.object(os, "listdir", side_effect=[["8", "9"], [], [], []]), \
                patch.object(os, "open", side_effect=[11, 12]), patch.object(os, "close"), \
                patch.object(os, "read", side_effect=[b"42 ", b"43 ", b"", b"44 ", b""]), \
                patch.object(Path, "read_text", return_value="42 (task) S 0 0"):
            self.assertEqual(set(supervisor.descendants(8)), {42, 43, 44})

    def test_guard_log(self):
        from types import SimpleNamespace
        (self.path/"guard.samples").touch()
        with patch.object(os, "setsid"), patch.object(supervisor.ctypes, "CDLL") as libc, \
                patch.object(supervisor.signal, "signal"), patch.object(supervisor.inherited, "clear"), \
                patch.object(os, "fork", side_effect=OSError("unexpected worker")) as fork:
            libc.return_value.prctl.return_value = 0
            with self.assertRaises(OSError):
                supervisor.guard(self.path, SimpleNamespace(B=5), None, clock=lambda: 1, ports=())
        self.assertEqual(fork.call_count, 0)

    def test_snapshot(self):
        state = readiness.Ledger()
        with self.assertRaises(ValueError):
            readiness.storage_snapshot(state)
        for row in readiness.STORAGE_ROWS:
            state.results[row] = [dict(entry="yes", storage=s.usage(3, 4), status="pending",
                                       run=s.RUN, start=1, evidence_sha256=s.EVIDENCE)]
        try:
            snapshot = readiness.storage_snapshot(state)
        except ValueError as exc:
            self.fail("complete storage evidence rejected: "+str(exc))
        self.assertEqual([r["row"] for r in snapshot], [9, 10, 11, 12])
        self.assertTrue(all(r["affected"] == sorted(s.usage()["roles"]) for r in snapshot))

    def test_reserved_work(self):
        root = self.path.parent
        self.path.rmdir()
        class EndOfWork(Exception):
            pass
        def supervise(directory, deadlines, work, **kw):
            work()
            raise EndOfWork
        with patch.object(supervisor, "run", supervise), patch.object(ledger.Client, "call") as rpc, \
                patch.object(supervisor, "Launcher") as launcher, self.assertRaises(EndOfWork):
            live.attempt(self.path, s.LIFE, 1, s.RUN, prepare=s.synthetic(series_root=root),
                         command=s.command, series_root=root, precheck=s.quota, ports=(),
                         material=lambda: None, **s.bound(root))
        self.assertEqual(rpc.call_args.args, ("archive",))
        from i1.launch import load
        reserved = {p.stem: load(p) for p in self.path.glob("*.reserved")}
        self.assertTrue(reserved)
        self.assertEqual(launcher.call_args.kwargs["reserved"], reserved)
        self.assertIsInstance(launcher.call_args.kwargs["storage"], ledger.Client)
