"""Linux-only independent reaper for the single-threaded LITE entry point."""
import ctypes
from dataclasses import dataclass
import os
from pathlib import Path
import select
import signal
import socket
import sys
import time
import traceback

from i1.common import now, require
from i1.launch import immutable, load

WALL_US = 45_000_000  # UDP qualification only
REAP_US = 500_000
PORTS = (47800,47801,47802,47803,47804,47805,47810,47811,47812)


def ports_free(ports):
    for port in ports:
        with socket.socket(socket.AF_INET,socket.SOCK_DGRAM) as sock:
            sock.bind(("127.0.0.1",port))


def children():
    pid=os.getpid()
    return [int(p) for p in Path(f"/proc/{pid}/task/{pid}/children").read_text().split()]


def clear(ports):
    require(not children(),"leftover child")
    ports_free(ports)


def reap():
    # Only signal direct, unreaped children. After killing their parents,
    # even descendants in separate sessions are adopted by this subreaper.
    statuses=[]
    while True:
        for pid in children():
            try:
                os.kill(pid,signal.SIGKILL)
            except ProcessLookupError:
                pass
        try:
            pid,status=os.waitpid(-1,os.WNOHANG)
        except ChildProcessError:
            return statuses
        if pid:
            statuses.append([pid,os.waitstatus_to_exitcode(status)])
        else:
            time.sleep(.002)


@dataclass(frozen=True)
class Prestart:
    path: Path
    slot: str
    start: int
    deadline: int

    def record(self, at):
        # Exclusive creation arbitrates a race with the supervisor. A launcher
        # losing that race cannot reach the slot reservation.
        ready = at <= self.deadline
        immutable(self.path, dict(slot=self.slot, guard_start=self.start, deadline=self.deadline,
                                  at=at, label="prepared" if ready else "setup failure"))
        return ready


def watch(parent,worker,deadline,prestart):
    poll=select.poll()
    poll.register(parent,select.POLLIN)
    while True:
        if poll.poll(0):
            return "launcher died",None
        if prestart is not None and (at := now()) > prestart.deadline:
            try:
                prestart.record(at)
            except FileExistsError:
                prestart = None  # Worker already decided, including a normal late return.
            else:
                return "pre-start timeout",None
        if now()>=deadline-REAP_US:
            return "deadline",None
        pid,status=os.waitpid(worker,os.WNOHANG)
        if pid:
            return "exit",os.waitstatus_to_exitcode(status)
        if any(pid!=worker for pid in children()):
            return "leftover child",None
        poll.poll(5)


def supervise(parent,work,ports,start,deadline,path,prestart=None):
    os.setsid()
    # PR_SET_CHILD_SUBREAPER. Fail before forking the launcher on any error.
    require(ctypes.CDLL(None).prctl(36,1,0,0,0)==0,"subreaper")
    signal.signal(signal.SIGCHLD,signal.SIG_DFL)
    clear(ports)
    worker=os.fork()
    if not worker:
        try:
            os.close(parent)
            code=work(prestart) if prestart is not None else work()
            sys.stdout.flush()
            sys.stderr.flush()
            os._exit(0 if code is None else code)
        except ChildProcessError:
            os._exit(125)
        except Exception:
            traceback.print_exc()
            os._exit(1)
        finally:
            os._exit(125)
    try:
        reason,status=watch(parent,worker,deadline,prestart)
    finally:
        leftovers=reap()
    clear(ports)
    clean=reason=="exit" and status in (0,1) and not leftovers and now()<deadline
    immutable(path,dict(reason=reason,status=status,reaped=leftovers,clean=clean,
                        start=start,stop=now(),deadline=deadline))
    return status if clean else 125


def run(root,action,work,*,wall_us,prestart_us=None,ports=PORTS):
    """Run work() under an explicit cap, or work(prestart) for a gated launch."""
    start=now()
    for prior in root.glob("guard-*.start"):
        end=prior.with_suffix(".end")
        require(end.is_file() and load(end)["clean"] is True,"unresolved supervisor")
    ports_free(ports)
    path=root/f"guard-{start}.start"
    deadline=start+wall_us
    prestart = (Prestart(path.with_suffix(".setup"), action, start, start+prestart_us)
                if prestart_us is not None else None)
    immutable(path,dict(action=action,start=start,deadline=deadline))
    # Open before fork so a death between fork and registration is visible.
    parent=os.pidfd_open(os.getpid())
    sys.stdout.flush()
    sys.stderr.flush()
    guard=os.fork()
    if not guard:
        try:
            os._exit(supervise(parent,work,ports,start,deadline,path.with_suffix(".end"),prestart))
        except BaseException:
            traceback.print_exc()
            os._exit(125)
    os.close(parent)
    _,status=os.waitpid(guard,0)
    result=os.waitstatus_to_exitcode(status)
    require(result in (0,1) and load(path.with_suffix(".end"))["clean"] is True,
            "supervisor stop or unknown status")
    return result
