"""Inert child processes only. No endpoint traffic, proxy or media roles."""
import ctypes
import os
from pathlib import Path
import signal
import socket
import time
from tempfile import TemporaryDirectory
from unittest import TestCase
from unittest.mock import patch

from i1 import guard,lite
from i1.launch import load


class Lifetime(TestCase):
    def setUp(self):
        tmp=TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root=Path(tmp.name)

    def test_entry_points(self):
        with patch.object(guard,"run",return_value=7) as run, \
                patch.object(lite,"_launch",return_value=9),patch.object(lite,"_qualify",return_value=9):
            self.assertEqual(lite.launch(self.root,"pressure"),7,"supervised proxy")
            self.assertEqual(lite.qualify(self.root),7,"supervised suite")
            self.assertEqual([x.args[1] for x in run.call_args_list],["pressure","qualify"])
        self.assertEqual(guard.WALL_US,45000000,"suite cap")
        self.assertTrue({47805,47810,47811,47812}<=set(guard.PORTS),"both proxy ports")

    def test_port(self):
        marker=self.root/"started"
        with patch.object(guard,"children",return_value=[123]):
            with self.assertRaisesRegex(ValueError,"leftover child",msg="no stage with an old child"):
                guard.clear(())
        with socket.socket(socket.AF_INET,socket.SOCK_DGRAM) as s:
            s.bind(("127.0.0.1",0))
            ports=(s.getsockname()[1],)
            try:
                with self.assertRaises(OSError,msg="occupied port stops entry"):
                    guard.run(self.root,"test",marker.touch,ports=ports,wall_us=2_000_000)
            except ValueError:
                self.fail("port preflight before reservation")
            self.assertFalse(marker.exists())
            with self.assertRaises(OSError,msg="occupied between stages"):
                guard.clear(ports)
        self.assertEqual(guard.run(self.root,"test",lambda:0,ports=ports,wall_us=2_000_000),0,"clean exit")
        self.assertTrue(self.result()["clean"])
        self.assertEqual(guard.run(self.root,"test",lambda:1,ports=ports,wall_us=2_000_000),1,"ordinary failure")

    def test_subreaper(self):
        with patch.object(guard.os,"setsid") as detach,patch.object(guard.ctypes,"CDLL") as libc, \
                patch.object(guard.os,"fork",side_effect=AssertionError("unsafe fork")) as fork:
            libc.return_value.prctl.return_value=-1
            with self.assertRaisesRegex(ValueError,"subreaper",msg="fail before worker"):
                guard.supervise(None,None,(),0,1,None)
            detach.assert_called_once_with()
            libc.return_value.prctl.assert_called_once_with(36,1,0,0,0)
            fork.assert_not_called()

    def result(self):
        return load(next(self.root.glob("guard-*.end")))

    def inert(self,wait):
        child=os.fork()
        if not child:
            os.setsid()
            grandchild=os.fork()
            if not grandchild:
                time.sleep(2)
                os._exit(0)
            (self.root/"pids").write_text(f"{os.getpid()} {grandchild}")
            time.sleep(2)
            os._exit(0)
        while not (self.root/"pids").exists():
            time.sleep(.002)
        if wait:
            time.sleep(2)
        return 0

    def check_stop(self):
        self.assertFalse(self.result()["clean"],"abnormal stop")
        ids={int(v) for v in (self.root/"pids").read_text().split()}
        self.assertTrue(ids<={p for p,_ in self.result()["reaped"]},"both descendants reaped")
        for pid in ids:
            self.assertFalse(Path(f"/proc/{pid}").exists(),"no remaining PID")
        with self.assertRaisesRegex(ValueError,"unresolved supervisor",msg="no later work"):
            guard.run(self.root,"again",lambda:0,ports=(),wall_us=2_000_000)

    def test_deadline(self):
        start=time.monotonic()
        with self.assertRaisesRegex(ValueError,"supervisor stop",msg="deadline stops suite"):
            guard.run(self.root,"test",lambda:self.inert(True),ports=(),wall_us=800000)
        self.assertLess(time.monotonic()-start,.8,"absolute deadline includes cleanup")
        self.assertEqual(self.result()["reason"],"deadline","deadline reason")
        self.check_stop()

    def test_leftover(self):
        with self.assertRaisesRegex(ValueError,"supervisor stop",msg="leftover blocks success"):
            guard.run(self.root,"test",lambda:self.inert(False),ports=(),wall_us=2_000_000)
        self.check_stop()

    def test_unknown(self):
        with self.assertRaisesRegex(ValueError,"supervisor stop",msg="unknown worker status"):
            guard.run(self.root,"test",lambda:72,ports=(),wall_us=2_000_000)
        self.assertFalse(self.result()["clean"],"unknown status quarantined")

    def test_lost_child(self):
        def lost():
            raise ChildProcessError("lost exit status")
        with self.assertRaisesRegex(ValueError,"supervisor stop",msg="lost status blocks retry"):
            guard.run(self.root,"test",lost,ports=(),wall_us=2_000_000)
        self.assertFalse(self.result()["clean"],"missing wait status")

    def test_launcher_death(self):
        # Adopt the independent supervisor itself when the outer CLI dies.
        libc=ctypes.CDLL(None)
        before=ctypes.c_int()
        self.assertEqual(libc.prctl(37,ctypes.byref(before),0,0,0),0)
        self.assertEqual(libc.prctl(36,1,0,0,0),0)
        launcher=os.fork()
        if not launcher:
            try:
                guard.run(self.root,"test",lambda:self.inert(True),ports=(),wall_us=1900000)
            finally:
                os._exit(1)
        try:
            end=time.monotonic()+1
            while time.monotonic()<end and not (self.root/"pids").exists():
                time.sleep(.005)
            os.kill(launcher,signal.SIGKILL)
            os.waitpid(launcher,0)
            guard_pid,status=os.waitpid(-1,0)
            self.assertGreater(guard_pid,0)
            self.assertEqual(os.waitstatus_to_exitcode(status),125,"guard stopped")
            self.assertEqual(self.result()["reason"],"launcher died","parent death observed")
            self.check_stop()
        finally:
            libc.prctl(36,before.value,0,0,0)

    def stub_entry(self,slot,elapsed,worker,clock):
        # Exercise the real guard and pre-start boundary. Replace every input
        # check and stop inside the plan stub, before TLS, roles or proxy.
        with patch.object(guard,"ports_free"),patch.object(guard,"now",clock), \
                patch.object(lite,"now",side_effect=lambda:1_000_000+(elapsed if preflight.called else 0)), \
                patch.object(lite,"a6",return_value=(None,None,None)), \
                patch.object(lite,"pin",return_value={}),patch.object(lite,"suite_pin"), \
                patch.object(lite,"qualification",return_value=0),patch.object(lite,"budget",return_value=1), \
                patch.object(lite,"preflight") as preflight,patch.object(lite,"create",side_effect=worker), \
                patch.object(lite.subprocess,"Popen",side_effect=AssertionError("unexpected child")):
            return lite.launch(self.root,slot)

    def test_launcher_reap(self):
        # At the last allowed B, all four launcher reap points must be safe.
        base=self.root
        for slot,reap in (("direct",25),("step",25),("pressure",15),("functional",12)):
            with self.subTest(slot=slot):
                self.root=base/slot
                self.root.mkdir()
                point=self.root/"reap"
                def worker(root,number,start,*args):
                    point.write_text(str(start))
                    os._exit(0)
                finish=1_000_000+(10+20+reap)*1_000_000
                def clock():
                    return finish if point.exists() else 1_000_000
                try:
                    code=self.stub_entry(slot,10_000_000,worker,clock)
                except ValueError:
                    self.fail("guard interrupted launcher reap")
                self.assertEqual(code,0,"inclusive pre-start limit")
                self.assertEqual(int(point.read_text()),11_000_000,"same B for plan")
                end=self.result()
                self.assertTrue(end["clean"] and not end["reaped"],"clean launcher reap")
                self.assertEqual(end["stop"],finish)
                self.assertEqual(end["deadline"]-finish,4_000_000,"slot teardown margin")
                self.assertGreaterEqual(end["deadline"]-guard.REAP_US-finish,3_000_000)
                self.assertEqual(load(self.root/"guard-1000000.setup")["label"],"prepared","on-time B")
                self.assertEqual(load(self.root/"guard-1000000.start")["deadline"],end["deadline"])

    def test_launch_overrun(self):
        # Jump beyond the pressure wall only after both inert PIDs exist.
        pids=self.root/"pids"
        def clock():
            return 50_000_001 if pids.exists() and pids.read_text() else 1_000_000
        def worker(*args):
            self.inert(True)
            os._exit(0)
        with self.assertRaisesRegex(ValueError,"supervisor stop",msg="launch wall enforced"):
            self.stub_entry("pressure",1,worker,clock)
        self.check_stop()
        end=self.result()
        self.assertEqual(end["reason"],"deadline")
        self.assertEqual(end["deadline"]-end["start"],49_000_000,"pressure wall")

    def test_prestart_overrun(self):
        def forbidden(*args):
            (self.root/"planned").touch()
            os._exit(0)
        code=self.stub_entry("step",10_000_001,forbidden,lambda:1_000_000)
        self.assertFalse(list(self.root.glob("*-try-*.json")),"no reservation on pre-start overrun")
        self.assertFalse((self.root/"planned").exists(),"no plan or children")
        self.assertEqual(code,1,"setup failure status")
        self.assertTrue(self.result()["clean"],"ordinary pre-start stop")
        self.assert_setup_failure(11_000_001)

    def assert_setup_failure(self,at):
        record=self.root/"guard-1000000.setup"
        self.assertTrue(record.is_file(),"persistent setup failure")
        self.assertEqual(load(record),dict(slot="step",guard_start=1_000_000,deadline=11_000_000,
                                           at=at,label="setup failure"),"pre-start evidence")

    def test_stalled_prestart(self):
        entered=self.root/"entered"
        def stall(*args):
            entered.touch()
            time.sleep(.5)
        def clock():
            return 11_000_001 if entered.exists() else 1_000_000
        with patch.object(guard,"ports_free"),patch.object(guard,"now",clock), \
                patch.object(lite,"_launch",stall):
            with self.assertRaisesRegex(ValueError,"supervisor stop",msg="independent pre-start stop"):
                lite.launch(self.root,"step")
        end=self.result()
        self.assertEqual(end["reason"],"pre-start timeout","setup stop reason")
        self.assertFalse(end["clean"])
        self.assertEqual([status for _,status in end["reaped"]],[-signal.SIGKILL])
        self.assert_setup_failure(11_000_001)
        # Even a worker descheduled after sampling an on-time B cannot
        # overwrite the supervisor's decision when it resumes.
        gate=guard.Prestart(self.root/"guard-1000000.setup","step",1_000_000,11_000_000)
        with self.assertRaises(FileExistsError,msg="exclusive setup decision"):
            gate.record(11_000_000)

    def test_qualification_wall(self):
        with patch.object(guard,"ports_free"),patch.object(lite,"_qualify",return_value=0):
            self.assertEqual(lite.qualify(self.root),0)
        end=self.result()
        self.assertEqual(end["deadline"]-end["start"],45_000_000,"qualification wall")
        self.assertFalse(list(self.root.glob("*.setup")),"qualification has no launch gate")
        with patch.object(guard,"run") as run:
            lite.launch(self.root,"direct")
            self.assertNotEqual(run.call_args.kwargs.get("wall_us",guard.WALL_US),45_000_000,
                                "45 s reserved for qualification")
            lite.qualify(self.root)
            self.assertEqual(run.call_args.kwargs.get("wall_us"),45_000_000,"explicit suite cap")
            self.assertIsNone(run.call_args.kwargs.get("prestart_us"),"no launch allowance for suite")
        with self.assertRaises(TypeError,msg="every action supplies a wall"):
            guard.run(self.root,"unsized",lambda:0,ports=())
