"""C1 supervision. One guard (subreaper and safety sampler from B) and one launcher.

The guard starts before B, samples every 100 ms from B through reap, enforces
the hard reap deadline independently of the launcher and reaps every
descendant. The launcher spawns roles in listener -> proxy -> namespace ->
viewer order, publishes at most once and never restarts anything.
"""
import ctypes
from dataclasses import dataclass
import json
import os
from pathlib import Path
import select
import signal
import subprocess
import sys
import time
import traceback

from i1.common import digest, encode, integer, now, require
from i1 import guard as inherited
from i1.launch import immutable, load
from i1.records import Recorder
from i2 import plan
from i2.capture import safety
from i2.capture.storage import SLOTS, WIDTH
from .release import Interlock

ORDINARY = ("readiness", "revoked", "setup")
ROLE_CAUSES = ("withheld", "bind", "handshake", "setup")
GRACE_US = 1_500_000       # SIGTERM to SIGKILL after an unpublished stop
POLL_S = .002


class Stop(Exception):
    """Raised in the launcher by the guard's safety stop."""


def order(slot):
    """Spawn order with the marker that must exist before the next role."""
    roles = plan.topology(slot)
    steps = [("relay", "listen.ready")]
    if "proxy" in roles:
        steps.append(("proxy", "link.ready"))
    if "shared" in roles:
        steps.append(("shared", "upload.ready"))
    steps += [(r, None) for r in ("v0", "v1", "v2") if r in roles]
    require({r for r, _ in steps} == set(roles), "role inventory")
    return tuple(steps)


def descriptor(prefix, role, ctx, deadlines, fd, projection_sha256, manifest_sha256, tls):
    """The exact argv tail parsed by i1_role/release.rs and i2_proxy/release.rs.
    The slot identity is the W2 plan's slot; the release binds the manifest."""
    return [*map(str, prefix), "--i2", role, ctx.run, str(ctx.slot.fixture), str(deadlines.t0),
            str(integer(fd, 3)), projection_sha256, manifest_sha256, str(integer(tls, -1, 2**31-1)),
            str(deadlines.watchdog), ctx.slot.stable_id]


def identity(pid):
    fields = Path(f"/proc/{integer(pid, 1)}/stat").read_text().rsplit(")", 1)[1].split()
    return pid, int(fields[19])


@dataclass
class Child:
    role: str
    process: subprocess.Popen
    start: int
    status: int | None = None


class Launcher:
    """Runs in the guard's forked worker. All waits are absolute deadlines."""
    def __init__(self, prepared, deadlines, series_root, command, *, precheck, material=lambda: -1,
                 clock=now, sleep=time.sleep, handoff=None):
        self.prepared, self.d = prepared, deadlines
        self.ctx = prepared.context
        self.dir = self.ctx.directory
        self.command, self.precheck, self.material = command, precheck, material
        self.clock, self.sleep = clock, sleep
        self.handoff = handoff
        self.lock = Interlock(self.ctx, prepared.attempt.manifest_sha256, deadlines, series_root, clock, handoff)
        self.log = Recorder(self.dir/"launcher", self.ctx.run, "launcher")
        self.children = {}
        self.spawned = []
        self.stopping = False

    def put(self, kind, **fields):
        require(self.log.put(self.clock(), kind, "launcher", **fields), "launcher recorder loss")

    def spawn(self, role):
        require(role not in self.children and self.d.B <= self.clock() < self.d.ready, "setup")
        fd = self.prepared.role_fd(role)
        tls = self.material() if role == "relay" else -1
        try:
            argv = descriptor(self.command(role), role, self.ctx, self.d, fd,
                              digest(self.prepared.documents[role+".json"]),
                              self.prepared.attempt.manifest_sha256, tls)
            fds = (fd,) if tls < 0 else (fd, tls)
            try:
                p = subprocess.Popen(argv, cwd=self.dir, pass_fds=fds, stdin=subprocess.DEVNULL,
                                     stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL,
                                     env={"PATH": "/usr/bin:/bin", "TOKIO_WORKER_THREADS": "2"})
            except OSError as exc:
                self.put("spawn_failed", role=role, errno=exc.errno or 0)
                raise ValueError("setup") from exc
            try:
                pid, start = identity(p.pid)
            except (OSError, ValueError, IndexError):
                start = 0
                pid = p.pid
            self.children[role] = Child(role, p, start)
            self.spawned.append(role)
            self.put("spawn", role=role, pid=pid, start=start, argv=digest(encode(argv[len(self.command(role)):])))
        finally:
            os.close(fd)
            if tls >= 0:
                os.close(tls)

    def poll(self):
        for role, child in self.children.items():
            if child.status is None:
                pid, status, usage = os.wait4(child.process.pid, os.WNOHANG)
                if pid:
                    child.status = child.process.returncode = os.waitstatus_to_exitcode(status)
                    self.put("exit", role=role, pid=pid, start=child.start, status=child.status,
                             cpu_us=int(1e6*(usage.ru_utime+usage.ru_stime)), rss_B=usage.ru_maxrss*1024)

    def alive(self, role):
        child = self.children.get(role)
        if child is None or child.status is not None:
            return False
        return os.waitid(os.P_PID, child.process.pid, os.WEXITED | os.WNOHANG | os.WNOWAIT) is None

    def wait_for(self, names, until):
        while True:
            self.poll()
            missing = [n for n in names if not (self.dir/n).exists()]
            if not missing:
                return
            ended = [r for r, c in self.children.items() if c.status is not None]
            require(not ended, "setup")
            if self.clock() > until:
                raise ValueError("readiness")
            self.sleep(POLL_S)

    def until(self, at):
        while self.clock() < at:
            self.poll()
            self.sleep(min(POLL_S, max(0, at-self.clock())/1e6))

    def signal_all(self, sig):
        for role, child in self.children.items():
            if child.status is None:
                try:
                    os.kill(child.process.pid, sig)
                    self.put("signal", role=role, sig=int(sig))
                except ProcessLookupError:
                    pass

    def released(self):
        return self.lock.release.exists() or self.lock.staged.exists()

    def finish(self, release, hurry=False):
        """Normal close never cuts writes before the child watchdog. A safety stop
        after release stops participants at once, then kills after the grace."""
        t = self.clock()
        stages = (((t, signal.SIGTERM), (min(t+GRACE_US, self.d.stop), signal.SIGKILL)) if hurry else
                  ((self.d.watchdog, signal.SIGTERM), (self.d.stop, signal.SIGKILL)))
        sent = set()
        while any(c.status is None for c in self.children.values()) and self.clock() < self.d.reap:
            self.poll()
            t = self.clock()
            if t > self.d.join and "join" not in sent:
                sent.add("join")
                self.put("late_join", pending=sorted(r for r, c in self.children.items() if c.status is None))
            for at, sig in stages:
                if t >= at and sig not in sent:
                    sent.add(sig)
                    self.signal_all(sig)
            self.sleep(POLL_S)

    def abort(self):
        """Pre-release stop: withhold, let participants seal zero production, then stop."""
        if not self.released():
            try:
                self.lock.withhold()
                self.put("withhold")
            except (OSError, ValueError):
                self.put("withhold_failed")
        end = min(self.clock()+GRACE_US, self.d.reap-inherited.REAP_US)
        while any(c.status is None for c in self.children.values()) and self.clock() < end:
            self.poll()
            self.sleep(POLL_S)
        self.signal_all(signal.SIGTERM)
        end = min(self.clock()+GRACE_US, self.d.reap-inherited.REAP_US)
        while any(c.status is None for c in self.children.values()) and self.clock() < end:
            self.poll()
            self.sleep(POLL_S)
        self.signal_all(signal.SIGKILL)
        while any(c.status is None for c in self.children.values()) and self.clock() < self.d.reap:
            self.poll()
            self.sleep(POLL_S)

    def run(self):
        roles = self.lock.roles
        failure = release = None

        def safety_stop(signum, frame):
            if not self.stopping:
                self.stopping = True
                raise Stop("safety")
        signal.signal(signal.SIGTERM, safety_stop)
        self.put("begin", B=self.d.B, t0=self.d.t0, manifest=self.prepared.attempt.manifest_sha256,
                 slot=self.ctx.slot.stable_id, number=self.prepared.attempt.number)
        try:
            if self.handoff is not None:
                # The matching profile's qualified W6 handoff, read by the proxy
                # (and by every participant's interlock) before any spawn.
                with (self.dir/"handoff.json").open("xb") as f:
                    f.write(self.handoff)
                    os.fsync(f.fileno())
            self.until(self.d.B)            # B is fixed before spawn; no participant starts earlier
            for role, marker in order(self.ctx.slot):
                self.spawn(role)
                if marker:
                    self.wait_for([marker], self.d.ready)
            self.wait_for([r+".ready" for r in roles], self.d.ready)
            refs = self.lock.references()
            self.put("ready", roles=list(roles))
            self.until(self.d.publish_from)
            release = self.lock.commit(refs, self.alive, self.log, self.precheck)
            self.until(self.d.observe+1)
            for role in roles:
                seen = load(self.dir/(role+".observed"))
                require(seen["release"] == release and seen["at"] <= self.d.observe, "missing observation")
            self.put("observed", roles=list(roles))
            self.finish(release)
        except BaseException as exc:
            failure = str(exc) if isinstance(exc, ValueError) and str(exc) in ORDINARY else type(exc).__name__
            try:
                self.put("stop", error=failure)
            except ValueError:
                pass
            if not self.released():
                self.abort()
            else:
                self.finish(release, hurry=isinstance(exc, Stop))
        finally:
            for role in roles:
                if role not in self.spawned:
                    self.log.put(self.clock(), "never_started", "launcher", role=role)
            pending = sum(c.status is None for c in self.children.values())
            seal = self.log.close(self.clock(), {"children": pending}, "reset" if failure else "closed")
            immutable(self.dir/"attempt.json", dict(run=self.ctx.run, number=self.prepared.attempt.number,
                      release=release, failure=failure, unjoined=pending, launcher_chain=seal["chain"]))
        return 0 if failure is None else 1


def descendants(root):
    """Live, non-zombie descendants of root by walking task children lists."""
    out, todo = [], [root]
    while todo:
        pid = todo.pop()
        kids = set()
        try:
            for task in Path(f"/proc/{pid}/task").iterdir():
                kids.update(map(int, (task/"children").read_text().split()))
        except OSError:
            continue
        for k in sorted(kids):
            try:
                state = Path(f"/proc/{k}/stat").read_text().rsplit(")", 1)[1].split()[0]
            except OSError:
                continue
            if state != "Z":
                out.append(k)
            todo.append(k)
    return out


QUEUE_B = SLOTS*WIDTH       # W4 native queue bound per role journal


def journals(directory):
    """Role journal loss and W4 native queue peaks from the roles' file channel:
    sticky `<role>.loss` markers and `<role>.gauge` watermarks (peak_B, high,
    lost). A peak over the W4 queue bound or an unreadable gauge is unsafe."""
    lost = any(p.is_file() for p in directory.glob("*.loss") if not p.name.startswith("."))
    peak, over = 0, False
    for path in sorted(directory.glob("*.gauge")):
        if path.name.startswith("."):
            continue
        try:
            doc = json.loads(path.read_bytes())
            require(type(doc) is dict and doc["role"]+".gauge" == path.name and type(doc["lost"]) is bool,
                    "gauge")
            role_peak, high = integer(doc["peak_B"]), integer(doc["high"])
            lost |= doc["lost"]
            over |= role_peak > QUEUE_B or high > SLOTS
            peak += role_peak
        except (OSError, ValueError, KeyError, TypeError):
            over = True
    return lost, peak, over


class Gauge:
    """W4 sampler inputs. Exited or zombie processes leave the live roster."""
    def __init__(self, directory):
        self.dir = directory
        self.peak = 0
        self.queue = 0
        self.names = {}

    def read(self):
        me = os.getpid()
        roster, processes = {}, {}
        for pid in [me, *descendants(me)]:
            try:
                r = safety.process(pid)
            except (OSError, KeyError, ValueError, IndexError):
                continue        # exited between listing and reading: not live
            name = "guard" if pid == me else f"p{pid}"
            roster[name] = (pid, r["start"])
            processes[name] = r
        live = len(roster)-1
        self.peak = max(self.peak, live)
        fs = os.statvfs(self.dir)
        available = next(int(s.split()[1])*1024 for s in Path("/proc/meminfo").read_text().splitlines()
                         if s.startswith("MemAvailable:"))
        size = sum(p.stat().st_size for p in self.dir.rglob("*") if p.is_file() and not p.is_symlink())
        lost, queue, over = journals(self.dir)
        self.queue = max(self.queue, queue)
        return dict(processes=processes, roster=roster, free_B=fs.f_bavail*fs.f_frsize,
                    available_B=available, load_milli=round(os.getloadavg()[0]*1000), tasks=live,
                    task_peak=self.peak, queue_peak_B=self.queue, output_B=size, loss=lost or over,
                    journal_loss=lost, queue_over=over)


@dataclass(frozen=True)
class GuardResult:
    reason: str
    status: int | None
    reaped: tuple
    clean: bool
    sampler: bool
    stop: dict | None


def guard(directory, deadlines, work, *, ports=inherited.PORTS, clock=now, gauge=None):
    """Run in a fresh forked process. Never restarts the worker."""
    require(clock() < deadlines.B, "guard after B")
    os.setsid()
    require(ctypes.CDLL(None).prctl(36, 1, 0, 0, 0) == 0, "subreaper")
    signal.signal(signal.SIGCHLD, signal.SIG_DFL)
    inherited.clear(ports)
    sys.stdout.flush()
    sys.stderr.flush()
    worker = os.fork()
    if not worker:
        try:
            os._exit(integer(work(), 0, 1))
        except BaseException:
            traceback.print_exc()
            os._exit(125)
    gauge = gauge or Gauge(directory)
    log = (directory/"guard.samples").open("xb")
    stopped = {}

    def emit(sample, row):
        try:
            log.write(encode([sample.as_dict(), row]))
            log.flush()
            return True
        except (OSError, ValueError):
            return False

    def stop(due, reason):
        if not stopped:
            stopped.update(due=due, reason=reason, at=clock())
            try:
                immutable(directory/"safety-stop.json", dict(stopped))
            except OSError:
                pass
            try:
                os.kill(worker, signal.SIGTERM)
            except ProcessLookupError:
                pass

    try:
        sampler = safety.Sampler(deadlines.B, gauge.read, emit, stop, clock=clock)
    except ValueError:
        # Armed after B: no unsampled first interval is allowed. Stop at once.
        stop(deadlines.B, "sampler armed late")
        sampler = None
    status = None
    reason = "deadline"
    try:
        while clock() < deadlines.reap-inherited.REAP_US:
            pid, raw = os.waitpid(worker, os.WNOHANG)
            if pid:
                status, reason = os.waitstatus_to_exitcode(raw), "exit"
                break
            select.poll().poll(5)
    finally:
        leftovers = inherited.reap()
        if status is None:
            for pid, code in leftovers:
                if pid == worker:
                    status = code
    # Close the safety series just after a completed bin, never before its
    # first bin at B: a sample in flight past `end` would be invalid.
    if sampler is not None:
        seen = sampler.last
        while clock() < deadlines.reap and sampler.last == seen and not sampler.failed.is_set():
            time.sleep(.0005)
    end = clock()
    try:
        require(sampler is not None, "no sampler")
        spawned, reaped = exits(directory, worker, leftovers, sampler.observed)
        sampler.reap(end, 2, spawned=spawned, reaped=reaped)
        sampled = True
    except (OSError, ValueError, KeyError, TypeError):
        sampled = False
    log.close()
    orphans = tuple(tuple(x) for x in leftovers if x[0] != worker)
    clean = (reason == "exit" and status in (0, 1) and not orphans and sampled and not stopped)
    try:
        inherited.clear(ports)
    except (OSError, ValueError):
        clean = False
    immutable(directory/"guard.end", dict(reason=reason, status=status, reaped=[list(x) for x in orphans],
              clean=clean, sampler=sampled, stop=stopped or None, B=deadlines.B, end=end,
              reap=deadlines.reap))
    return GuardResult(reason, status, orphans, clean, sampled, stopped or None)


def exits(directory, worker, leftovers, observed):
    """Join sampled identities to independent exits: launcher wait4 rows and guard reaps."""
    from i1.records import replay
    rows = []
    try:
        replay(directory/"launcher", directory.name, "launcher", rows.append)
    except (OSError, ValueError, KeyError, TypeError, IndexError):
        pass
    usage = {}
    for _, _, kind, _, data in rows:
        if kind == "exit":
            usage[f"p{data['pid']}"] = dict(pid=data["pid"], start=data["start"], cpu_us=data["cpu_us"],
                                            peak_B=data["rss_B"])
    spawned, reaped = {}, {}
    for name, r in observed.items():
        if name == "guard":
            continue
        spawned[name] = (r["pid"], r["start"])
        if name in usage:
            reaped[name] = usage[name]
        else:
            # Reaped by the guard (launcher or adopted orphan): bounded by last sample.
            reaped[name] = dict(pid=r["pid"], start=r["start"], cpu_us=r["cpu_us"], peak_B=r["peak_B"])
            if not any(pid == r["pid"] for pid, _ in leftovers) and r["pid"] != worker:
                raise ValueError("unreaped "+name)
    return spawned, reaped


def run(directory, deadlines, work, **kwargs):
    """Fork the guard from the caller and wait. Returns the guard's sealed end record."""
    sys.stdout.flush()
    sys.stderr.flush()
    pid = os.fork()
    if not pid:
        try:
            result = guard(directory, deadlines, work, **kwargs)
            os._exit(0 if result.clean else 3)
        except BaseException:
            traceback.print_exc()
            os._exit(125)
    _, raw = os.waitpid(pid, 0)
    code = os.waitstatus_to_exitcode(raw)
    end = load(directory/"guard.end") if (directory/"guard.end").exists() else None
    return code, end
