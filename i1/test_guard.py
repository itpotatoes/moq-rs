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
                    guard.run(self.root,"test",marker.touch,ports=ports)
            except ValueError:
                self.fail("port preflight before reservation")
            self.assertFalse(marker.exists())
            with self.assertRaises(OSError,msg="occupied between stages"):
                guard.clear(ports)
        self.assertEqual(guard.run(self.root,"test",lambda:0,ports=ports),0,"clean exit")
        self.assertTrue(self.result()["clean"])
        self.assertEqual(guard.run(self.root,"test",lambda:1,ports=ports),1,"ordinary failure")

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
            guard.run(self.root,"again",lambda:0,ports=())

    def test_deadline(self):
        start=time.monotonic()
        with self.assertRaisesRegex(ValueError,"supervisor stop",msg="deadline stops suite"):
            guard.run(self.root,"test",lambda:self.inert(True),ports=(),wall_us=800000)
        self.assertLess(time.monotonic()-start,.8,"absolute deadline includes cleanup")
        self.assertEqual(self.result()["reason"],"deadline","deadline reason")
        self.check_stop()

    def test_leftover(self):
        with self.assertRaisesRegex(ValueError,"supervisor stop",msg="leftover blocks success"):
            guard.run(self.root,"test",lambda:self.inert(False),ports=())
        self.check_stop()

    def test_unknown(self):
        with self.assertRaisesRegex(ValueError,"supervisor stop",msg="unknown worker status"):
            guard.run(self.root,"test",lambda:72,ports=())
        self.assertFalse(self.result()["clean"],"unknown status quarantined")

    def test_lost_child(self):
        def lost():
            raise ChildProcessError("lost exit status")
        with self.assertRaisesRegex(ValueError,"supervisor stop",msg="lost status blocks retry"):
            guard.run(self.root,"test",lost,ports=())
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
