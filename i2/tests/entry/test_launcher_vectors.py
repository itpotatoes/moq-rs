"""Deterministic launch boundaries with inert scheduler, guard and descriptor peers."""
from contextlib import nullcontext
import os
import shutil
import signal
from types import SimpleNamespace as NS
from unittest import TestCase
from unittest.mock import MagicMock, patch

from i1.common import encode
from i2 import plan
from i2.entry import decision, ledger, live, retention, supervisor, timeline
from i2.tests.entry import support as s
from i2.validity import EntryFacts


class Launch(TestCase):
    def setUp(self):
        self.root = s.root()
        self.addCleanup(shutil.rmtree, self.root)
        self.folder = self.root/s.RUN
        self.folder.mkdir()
        self.ctx = plan.Context(s.LIFE, s.RUN, 100000000, self.folder)
        self.clock = s.Clock(self.ctx.launch_us)
        self.d = timeline.deadlines(s.LIFE, self.clock())

    def launcher(self):
        launcher = object.__new__(supervisor.Launcher)
        launcher.ctx, launcher.d, launcher.clock, launcher.dir = self.ctx, self.d, self.clock, self.folder
        launcher.lock = NS(roles=("relay", "shared", "v0", "v1", "v2"))
        launcher.log = MagicMock()
        launcher.log.close.return_value = dict(chain="a"*64)
        launcher.stopping = False
        launcher.handoff = None
        launcher.spawned, launcher.failed, launcher.children = [], set(), {}
        launcher.prepared = NS(attempt=NS(manifest_sha256=s.INPUTS, number=1))
        launcher.abort = MagicMock()
        launcher.released = lambda:False
        return launcher

    def test_signal_at_begin(self):
        launcher = self.launcher()
        handler = {}
        pending = []
        def install(sig, callback):
            handler[sig] = callback
        def record(at, kind, participant, **fields):
            if kind == "begin":
                handler[signal.SIGTERM](signal.SIGTERM, None)
                handler[signal.SIGTERM](signal.SIGTERM, None)
                pending.append("row")
                raise supervisor.Stop("safety")
            return True
        launcher.log.put.side_effect = record
        launcher.log.interrupt.side_effect = lambda stop:pending.append(type(stop))
        launcher.until = MagicMock(side_effect=supervisor.Stop())
        with patch.object(signal, "signal", install):
            self.assertEqual(launcher.run(), 1)
        self.assertEqual(pending, [supervisor.Stop, "row"])
        self.assertTrue(launcher.stopping)
        launcher.abort.assert_called_once()
        launcher.log.close.assert_called_once()
        launcher.until.assert_not_called()
        self.assertTrue((self.folder/"attempt.json").is_file())

    def test_spawn_loop(self):
        launcher = self.launcher()
        launcher.handoff = b"reviewed"
        order = []
        launcher.until = lambda t:order.append(t)
        launcher.spawn = lambda role:order.append(role)
        def wait(names, deadline):
            if len(names) > 1:
                raise supervisor.Stop()
            order.extend(names)
        launcher.wait_for = wait
        with patch.object(supervisor.channels, "barrier", return_value=nullcontext({})), \
                patch.object(supervisor, "order", return_value=[("relay","armed"), ("v0",None)]), \
                patch.object(signal, "signal"), patch.object(supervisor, "immutable"), patch.object(os, "fsync") as sync:
            self.assertEqual(launcher.run(), 1)
        self.assertEqual(order, [self.d.B, "relay", "armed", "v0"])
        sync.assert_called_once()
        self.assertEqual((self.folder/"handoff.json").read_bytes(), launcher.handoff)

    def test_transfer(self):
        for role in ("proxy", "shared"):
            launcher = self.launcher()
            projection = self.enterContext((self.folder/role).open("wb"))
            barrier = self.enterContext((self.folder/(role+".peer")).open("wb"))
            pipe = self.enterContext((self.folder/(role+".pipe")).open("wb"))
            launcher.command = lambda _:["inert"]
            launcher.prepared.role_fd = lambda _:os.dup(projection.fileno())
            launcher.prepared.documents = {role+".json":b"{}"}
            launcher.failure = MagicMock(w=pipe.fileno(), process=s.RUN)
            launcher.barriers = {role:barrier} if role == "shared" else {}
            descriptor = barrier.fileno() if role == "shared" else None
            with patch.object(supervisor, "descriptor", return_value=["inert"]) as describe, \
                    patch.object(supervisor, "identity", return_value=(100, 20)), \
                    patch.object(supervisor.subprocess, "Popen", return_value=NS(pid=100)) as spawn:
                try:
                    launcher.spawn(role)
                except (AttributeError, ValueError, TypeError, OSError) as exc:
                    self.fail("valid descriptor handoff refused "+str(exc))
            self.assertEqual(launcher.spawned, [role])
            self.assertEqual(describe.call_args.args[-1], descriptor)
            self.assertEqual(barrier.closed, role == "shared")
            self.assertEqual(launcher.failure.close.call_count, int(role == "proxy"))
            self.assertIn(descriptor or pipe.fileno(), spawn.call_args.kwargs["pass_fds"])
            self.assertEqual(spawn.call_args.kwargs["env"].get("I2_LOSS_FD"),
                             str(pipe.fileno()) if role == "proxy" else None)

    def test_guard_pipe(self):
        class Complete(BaseException):
            pass
        failure = MagicMock(r=15, w=16)
        work = MagicMock(return_value=0)
        self.clock.t -= 1
        self.enterContext(patch.object(os, "setsid"))
        self.enterContext(patch.object(supervisor.inherited, "clear"))
        self.enterContext(patch.object(signal, "signal"))
        self.enterContext(patch.object(supervisor.ctypes, "CDLL")).return_value.prctl.return_value = 0
        child = self.folder/"child"
        child.mkdir()
        # Drive the child branch in process, including a simulated exit.
        with patch.object(os, "fork", return_value=0), patch.object(os, "close") as closed, \
                patch.object(os, "_exit", side_effect=Complete), patch.object(supervisor.traceback, "print_exc"):
            with self.assertRaises(Complete):
                supervisor.guard(child, self.d, work, ports=(), clock=self.clock, failure=failure)
            self.assertEqual(failure.r, -1)
            closed.assert_called_once_with(15)
            work.assert_called_once()
        with patch.object(os, "fork", return_value=101), patch.object(os, "close") as closed, \
                patch.object(supervisor, "identity", return_value=(101, 17)), patch.object(os, "kill") as kill, \
                patch.object(supervisor, "resources", return_value={}), patch.object(decision, "inhibit") as trip, \
                patch.object(os, "wait4", return_value=(101, 0, None)), patch.object(supervisor, "reap_all", return_value=[]), \
                patch.object(supervisor.safety, "Sampler", side_effect=ValueError("late")):
            result = supervisor.guard(self.folder, self.d, work, ports=(), clock=self.clock, failure=failure)
            self.assertFalse(result.clean)
            self.assertEqual(failure.w, -1)
            self.assertTrue(any(call.args == (16,) for call in closed.call_args_list))
            self.assertEqual(failure.read.call_count, 2)
            failure.close.assert_called_once()
            trip.assert_called_once()
            kill.assert_called_once_with(101, signal.SIGTERM)

    def test_guard_owner(self):
        owner = MagicMock()
        class Done(BaseException):
            pass
        with patch.object(os, "fork", return_value=0), patch.object(os, "_exit", side_effect=Done), \
                patch.object(supervisor, "guard", return_value=NS(clean=True)), \
                patch.object(supervisor.traceback, "print_exc"), patch.object(decision, "create"):
            with self.assertRaises(Done):
                supervisor.run(self.folder, self.d, None, owner=owner)
        owner.server.close.assert_called_once()
        with patch.object(os, "fork", return_value=8), patch.object(os, "waitpid", return_value=(8, 0)):
            supervisor.run(self.folder, self.d, None, owner=owner)
        owner.serve.assert_called_once()

    def test_tree(self):
        external = self.root/"outside"
        external.mkdir()
        (external/"other").write_bytes(b"x"*5000)
        role = self.folder/"v0"
        role.mkdir()
        (role/"link").symlink_to(external)
        (role/"nested").mkdir()
        (role/"nested"/"part").write_bytes(b"y")
        gauge = supervisor.Gauge(self.folder, clock=self.clock, setup_until=self.clock()+1)
        self.assertEqual(gauge.output_bytes(), 4096)
        self.assertEqual(gauge.setup_peak_B["v0"], 4096)
        with patch.object(os, "listdir", return_value=["4"]), patch.object(os, "open", return_value=17), \
                patch.object(os, "read", return_value=b""), patch.object(os, "close") as closed:
            self.assertEqual(list(supervisor.descendants(4)), [])
            closed.assert_called_once_with(17)

    def test_settlement(self):
        self.folder.rmdir()
        def supervise(directory, d, work, **kw):
            owner = kw["owner"]
            owner.archived = True
            (directory/"archive").mkdir()
            (directory/"archive"/"projected").write_bytes(b"saved")
            (directory/"archive.json").write_bytes(encode({}))
            return 0, {}
        audit = NS(hold=True, facts=EntryFacts("no", ordinary_cause=True), issues=MagicMock())
        with patch.object(supervisor, "run", supervise), patch.object(live.setup, "reconstruct", return_value=audit), \
                patch.object(ledger, "settle") as settle, patch.object(retention, "check") as check, \
                patch.object(live, "retain") as retain, patch.object(live, "recompute",
                return_value=(NS(manifest_sha256=s.INPUTS), {"projected":b"saved"})):
            live.attempt(self.folder, s.LIFE, 1, s.RUN, prepare=None, command=s.command,
                         series_root=self.root, precheck=s.quota, ports=(), material=lambda:None, **s.bound(self.root))
        self.assertFalse(audit.facts.ordinary_cause)
        self.assertFalse(audit.issues.add.called)
        settle.assert_called_once()
        retain.assert_not_called()
        self.assertTrue(check.called)

    def test_drain(self):
        for hurry in (False, True):
            launcher = self.launcher()
            child = NS(status=None)
            launcher.children = {"v0":child}
            launcher.drain = MagicMock()
            launcher.quiescent = MagicMock(return_value=True)
            launcher.poll = MagicMock()
            launcher.signal_all = MagicMock()
            def tick(_):
                self.clock.t += 1
                if launcher.poll.call_count >= 2:
                    child.status = 0
            launcher.sleep = tick
            launcher.finish(s.INPUTS, hurry=hurry)
            self.assertEqual(launcher.drain.call_count, int(not hurry))
            self.assertEqual(launcher.signal_all.call_count, int(hurry))

    def test_unstarted(self):
        launcher = self.launcher()
        launcher.signal_all = MagicMock()
        launcher.lock.withhold = MagicMock()
        launcher.spawned = ["proxy"]
        supervisor.Launcher.abort(launcher)
        marker = self.folder/"proxy.unstarted"
        self.assertTrue(marker.is_file())
        self.assertEqual(marker.read_bytes(), encode(dict(version="mv.i2.unstarted.1",
                                                         run=s.RUN, role="v0", at=self.clock())))
        launcher.lock.withhold.assert_called_once()
