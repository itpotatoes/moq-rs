"""C1 supervision. One guard (subreaper and safety sampler from B) and one launcher.

The guard starts before B, samples every 100 ms from B through reap, enforces
the hard reap deadline independently of the launcher and reaps every
descendant. The launcher spawns roles in listener -> proxy -> namespace ->
viewer order, publishes at most once and never restarts anything.
"""
import ctypes
from dataclasses import dataclass, field
import json
import os
from pathlib import Path
import select
import signal
import stat
import subprocess
import sys
import threading
import time
import traceback

from i1.common import digest, encode, integer, now, require
from i1 import guard as inherited
from i1.launch import immutable, load
from . import channels, decision, diagnostics, retention
from i2 import plan, schema as c
from i2.capture import safety
from i2.capture.storage import SLOTS, WIDTH, Caps
from .release import Interlock, atomic

ORDINARY = ("readiness", "revoked", "setup")
# Recorded stop causes: the ordinary setup causes and a withheld native
# extension (RECORD 6), which is recorded but never an ordinary retry.
EXTENSION = "extension"
RECORDED = (*ORDINARY, EXTENSION)
ROLE_CAUSES = ("withheld", "bind", "handshake", "setup")
GRACE_US = 1_500_000       # SIGTERM to SIGKILL after an unpublished stop
# A withheld Rust role seals zero production only after its teardown: owner
# disposal, the runtime join bounded at 0.5 s (i1_role/main.rs `shutdown_timeout`),
# disposal records, gauge stop and journal seal (W8-FIXRS item 5). GRACE_US
# must leave that bound and the seal margin before SIGTERM.
TEARDOWN_US = 500_000
DRAIN = "drain"            # W2 settlement trigger after every `.quiet` and the proxy exit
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


def descriptor(prefix, role, ctx, deadlines, fd, projection_sha256, manifest_sha256, tls, barrier_fd=None):
    """The exact argv tail parsed by i1_role/release.rs and i2_proxy/release.rs.
    The slot identity is the W2 plan's slot; the release binds the manifest."""
    paired = ctx.slot.fixture == c.Fixture.LIFE_B and role in ("shared", "relay")
    require(paired == (barrier_fd is not None), "barrier ownership")
    if paired:
        require(integer(barrier_fd, 3) not in (fd, tls), "barrier alias")
    return [*map(str, prefix), "--i2", role, ctx.run, str(ctx.slot.fixture), str(deadlines.t0),
            str(integer(fd, 3)), projection_sha256, manifest_sha256, str(integer(tls, -1, 2**31-1)),
            str(deadlines.watchdog), ctx.slot.stable_id] + ([str(barrier_fd)] if paired else [])


def identity(pid):
    fields = Path(f"/proc/{integer(pid, 1)}/stat").read_text().rsplit(")", 1)[1].split()
    return pid, int(fields[19])


def controller_token():
    """Set I2_CONTROLLER to this value on each directly dispatched child."""
    return "%d:%d" % identity(os.getpid())


def controller_pin():
    """A standalone owner has no dispatching controller. Empty is invalid."""
    token = os.environ.get("I2_CONTROLLER")
    if token is None:
        return None
    parent = identity(os.getppid())
    require(token == "%d:%d" % parent, "controller parent generation")
    return parent


@dataclass
class Child:
    role: str
    process: subprocess.Popen
    start: int
    status: int | None = None
    output: dict = field(default_factory=dict)


class Launcher:
    """Runs in the guard's forked worker. All waits are absolute deadlines."""
    def __init__(self, prepared, deadlines, series_root, command, *, precheck, material=lambda: -1,
                 clock=now, sleep=time.sleep, handoff=None, storage=None, reserved=None, failure=None):
        self.prepared, self.d = prepared, deadlines
        self.failure, self.barriers = failure, {}
        # The worker's copy of the attempt's W4 ledger and the `<role>.reserved`
        # documents: the release barrier extends each setup budget to its media share.
        self.storage, self.reserved = storage, reserved
        self.ctx = prepared.context
        self.dir = self.ctx.directory
        self.command, self.precheck, self.material = command, precheck, material
        self.clock, self.sleep = clock, sleep
        self.handoff = handoff
        self.lock = Interlock(self.ctx, prepared.attempt.manifest_sha256, deadlines, series_root, clock, handoff)
        self.log = decision.LauncherLog(self.dir/"launcher", self.ctx.run, clock)
        self.children = {}
        self.spawned = []
        self.failed = set()       # roles whose spawn raised: recorded once, never as never_started
        self.stopping = False

    def put(self, kind, **fields):
        require(self.log.put(self.clock(), kind, "launcher", **fields), "launcher recorder loss")

    def spawn(self, role):
        require(role not in self.children and self.d.B <= self.clock() < self.d.ready, "setup")
        fd = self.prepared.role_fd(role)
        tls = -1
        barrier = self.barriers.pop(role, None)
        try:
            # Session material inside the block that closes the projection fd.
            tls = self.material() if role == "relay" else -1
            argv = descriptor(self.command(role), role, self.ctx, self.d, fd,
                              digest(self.prepared.documents[role+".json"]),
                              self.prepared.attempt.manifest_sha256, tls, barrier.fileno() if barrier else None)
            fds = (fd,) if tls < 0 else (fd, tls)
            env = {"PATH": "/usr/bin:/bin", "TOKIO_WORKER_THREADS": "2"}
            extra = {}
            if barrier:
                fds += (barrier.fileno(),)
                extra["barrier_inode"] = os.fstat(barrier.fileno()).st_ino
            if role == "proxy":
                require(self.failure and self.failure.w >= 3 and self.failure.w not in fds, "proxy failure pipe")
                fds += (self.failure.w,)
                env.update(I2_PROXY_PROCESS=self.failure.process, I2_LOSS_FD=str(self.failure.w))
                extra["process"] = self.failure.process
            try:
                p = subprocess.Popen(argv, cwd=self.dir, pass_fds=fds, stdin=subprocess.DEVNULL,
                                     stdout=subprocess.PIPE, stderr=subprocess.PIPE,
                                     env=env)
            except OSError as exc:
                self.failed.add(role)
                self.put("spawn_failed", role=role, errno=exc.errno or 0)
                raise ValueError("setup") from exc
            try:
                pid, start = identity(p.pid)
            except (OSError, ValueError, IndexError):
                start = 0
                pid = p.pid
            self.children[role] = Child(role, p, start)
            self.spawned.append(role)
            self.put("spawn", role=role, pid=pid, start=start, argv=digest(encode(argv[len(self.command(role)):])), **extra)
        finally:
            if barrier:
                barrier.close()
            if role == "proxy" and self.failure:
                self.failure.close()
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
                diagnostics.collect(child, self.dir)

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

    def extension(self):
        """The release barrier's native extensions (RECORD 6 decision 1)."""
        return self.lock.extend(self.storage, self.reserved, self.put) if self.reserved else {}

    def quiescent(self):
        """W2 settlement trigger (W8-FIXRS item 6): every media role has written
        `<role>.quiet` (endpoint dropped, runtime joined) or has been reaped,
        and the proxy, if any, has been reaped."""
        for role, child in self.children.items():
            if role == "proxy":
                if child.status is None:
                    return False
            elif child.status is None and not (self.dir/(role+".quiet")).exists():
                return False
        return True

    def drain(self):
        """Create `drain` once, exclusively. W2 `network::settle` waits for it
        after `.quiet` and fails at D+3 s without it."""
        quiet = sorted(r for r in self.children if (self.dir/(r+".quiet")).exists())
        exited = sorted(r for r, c in self.children.items() if c.status is not None)
        try:
            with (self.dir/DRAIN).open("xb") as f:
                os.fsync(f.fileno())
        except FileExistsError:
            self.put("drain_conflict")
            return
        self.put("drain", quiet=quiet, exited=exited)

    def finish(self, release, hurry=False):
        """Normal close never cuts writes before the child watchdog. A safety stop
        after release stops participants at once, then kills after the grace.
        On a normal close `drain` follows the last quiescent role and the
        proxy's exit; a hurried stop never drains."""
        t = self.clock()
        stages = (((t, signal.SIGTERM), (min(t+GRACE_US, self.d.stop), signal.SIGKILL)) if hurry else
                  ((self.d.watchdog, signal.SIGTERM), (self.d.stop, signal.SIGKILL)))
        sent = set()
        while any(c.status is None for c in self.children.values()) and self.clock() < self.d.reap:
            self.poll()
            proxy = self.children.get("proxy")
            if not hurry and proxy is not None and proxy.status is None and "sender_failed" not in sent:
                for role in ("relay", "v0"):
                    sender = self.children.get(role)
                    if sender is not None and sender.status is not None and not (self.dir/(role+".quiet")).exists():
                        # wait4 proves this marker can never arrive. Stop only
                        # proxy forwarding. drain still requires actual reaps
                        # or positive quiet evidence from every live role.
                        atomic(self.dir/"proxy.sender_failed", encode(dict(
                            run=self.ctx.run, role=role, status=sender.status, at=self.clock())))
                        sent.add("sender_failed")
                        break
            if not hurry and DRAIN not in sent and self.quiescent():
                sent.add(DRAIN)
                self.drain()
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
                if "proxy" in self.spawned and "v0" not in self.spawned:
                    atomic(self.dir/"proxy.unstarted", encode(dict(version="mv.i2.unstarted.1",
                           run=self.ctx.run, role="v0", at=self.clock())))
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
                self.log.interrupt(Stop("safety"))
        signal.signal(signal.SIGTERM, safety_stop)
        try:
            self.put("begin", B=self.d.B, t0=self.d.t0, manifest=self.prepared.attempt.manifest_sha256,
                     slot=self.ctx.slot.stable_id, number=self.prepared.attempt.number)
            if self.handoff is not None:
                # The matching profile's qualified W6 handoff, read by the proxy
                # (and by every participant's interlock) before any spawn.
                with (self.dir/"handoff.json").open("xb") as f:
                    f.write(self.handoff)
                    os.fsync(f.fileno())
            self.until(self.d.B)            # B is fixed before spawn; no participant starts earlier
            with channels.barrier(self.ctx) as self.barriers:
                for role, marker in order(self.ctx.slot):
                    self.spawn(role)
                    if marker:
                        self.wait_for([marker], self.d.ready)
            self.wait_for([r+".ready" for r in roles], self.d.ready)
            refs = self.lock.references()
            self.put("ready", roles=list(roles))
            self.until(self.d.publish_from)
            release = self.lock.commit(refs, self.alive, self.log, self.precheck, extend=self.extension)
            self.until(self.d.observe+1)
            for role in roles:
                seen = load(self.dir/(role+".observed"))
                require(seen["release"] == release and seen["at"] <= self.d.observe, "missing observation")
            self.put("observed", roles=list(roles))
            self.finish(release)
        except BaseException as exc:
            failure = str(exc) if isinstance(exc, ValueError) and str(exc) in RECORDED else type(exc).__name__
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
                if role not in self.spawned and role not in self.failed:
                    self.log.put(self.clock(), "never_started", "launcher", role=role)
            pending = sum(c.status is None for c in self.children.values())
            seal = self.log.close(self.clock(), {"children": pending}, "reset" if failure else "closed")
            immutable(self.dir/"attempt.json", dict(run=self.ctx.run, number=self.prepared.attempt.number,
                      release=release, failure=failure, unjoined=pending, launcher_chain=seal["chain"]))
        return 0 if failure is None else 1


def descendants(root, *, generations=None):
    """Walk every task. Preserve discovered PIDs even across an incomplete scan."""
    out, todo = [], [root]
    while todo:
        pid = todo.pop()
        kids = set()
        tasks = f"/proc/{pid}/task"
        tids = os.listdir(tasks)
        if generations is not None:
            require(str(pid) in tids, "incomplete task list")
        for tid in tids:
            # One procfs file per thread, usually empty.
            fd = os.open(f"{tasks}/{tid}/children", os.O_RDONLY)
            try:
                raw = bytearray()
                while block := os.read(fd, 4096):
                    raw.extend(block)
                kids.update(map(int, raw.split()))
                if generations is not None and raw:
                    for child in kids:
                        generations.setdefault(child, None)
            finally:
                os.close(fd)
        for k in sorted(kids):
            try:
                fields = Path(f"/proc/{k}/stat").read_text().rsplit(")", 1)[1].split()
            except FileNotFoundError:
                if exited(k):
                    continue
                raise
            if fields[0] != "Z":
                if generations is not None:
                    start = int(fields[19])
                    require(generations[k] in (None, start), "child generation")
                    generations[k] = start
                out.append(k)
                todo.append(k)
    return out


def exited(pid):
    """An unreadable procfs file alone cannot establish exit."""
    try:
        os.kill(pid, 0)
    except ProcessLookupError:
        return True
    return Path(f"/proc/{pid}/stat").read_text().rsplit(")", 1)[1].split()[0] == "Z"


QUEUE_B = SLOTS*WIDTH       # W4 native queue bound per role journal
MEDIA = ("relay", "shared", "v0", "v1", "v2")     # roles with a native journal and a gauge
GAUGE_PERIOD_US = 100_000   # i1_role/main.rs i2_glue::Gauge rewrites `<role>.gauge` every 100 ms
GAUGE_STALE_US = 10*GAUGE_PERIOD_US    # ten missed rewrites: provisional engineering bound


def journals(directory, clock, alive=None):
    """Role journal loss and W4 native queue peaks from the roles' file channel:
    sticky `<role>.loss` markers and `<role>.gauge` watermarks (peak_B, high,
    lost, at). A peak over the W4 queue bound or an unreadable gauge is unsafe.
    A media role that has announced readiness, has neither ended nor sealed
    zero production and still has a live process (`alive`, from the guard's own
    process scan; None = assume every role lives) must have a gauge no older
    than GAUGE_STALE_US: an absent or stale gauge cannot prove an idle queue
    (PY F4). A dead role has no queue left; its exit is audited separately. The reference time is read
    after every gauge, so a rewrite during the scan is never in the future.
    Returns (lost, peak, over, stale)."""
    lost = any(p.is_file() for p in directory.glob("*.loss") if not p.name.startswith("."))
    peak, over, stamps = 0, False, {}
    for path in sorted(directory.glob("*.gauge")):
        if path.name.startswith("."):
            continue
        try:
            doc = json.loads(path.read_bytes())
            require(type(doc) is dict and doc["role"]+".gauge" == path.name and type(doc["lost"]) is bool,
                    "gauge")
            role_peak, high, stamp = integer(doc["peak_B"]), integer(doc["high"]), integer(doc["at"])
            lost |= doc["lost"]
            over |= role_peak > QUEUE_B or high > SLOTS
            peak += role_peak
            stamps[doc["role"]] = stamp
        except (OSError, ValueError, KeyError, TypeError):
            over = True
    at = clock()
    fresh = {role for role, stamp in stamps.items() if at-GAUGE_STALE_US <= stamp <= at}
    live = [r for r in MEDIA if (directory/(r+".ready")).exists() and (alive is None or r in alive)
            and not (directory/(r+".end")).exists() and not (directory/(r+".closed")).exists()]
    return lost, peak, over, sorted(set(live)-fresh)


def role_of(pid):
    """Resolve a participant or a known helper (TLS or inert test sleeper)."""
    args = Path(f"/proc/{pid}/cmdline").read_bytes().split(b"\0")
    if b"--i2" not in args and os.path.basename(args[0]) in (b"openssl", b"sleep"):
        return "helper"
    require(args.count(b"--i2") == 1, "role descriptor")
    role = args[args.index(b"--i2")+1].decode()
    require(role in (*MEDIA, "proxy"), "participant role")
    return role


def allocated(path):
    """Charged bytes of one file: the larger of its logical and allocated size.
    A file renamed or removed between the directory listing and this lstat (a
    role's temporary gauge or acknowledgement, a launcher's `.extend` temporary)
    counts 0 here; its bytes are counted under its final name at the next 100 ms
    sample. Any other error stays a guard fault."""
    try:
        st = path.lstat()
    except FileNotFoundError:
        return 0
    return max(st.st_size, st.st_blocks*512) if stat.S_ISREG(st.st_mode) else 0


class Gauge:
    """W4 sampler inputs. Exited or zombie processes leave the live roster.
    The attempt directory is charged against the adopted Q13 caps (PY F5):
    the setup cap S until a release is staged or published, the media cap M after."""
    def __init__(self, directory, caps=Caps(), clock=now, *, setup_until=None):
        self.dir = directory
        self.caps, self.clock = caps, clock
        self.peak = 0
        self.queue = 0
        self.names = {}
        self.owner = self.worker = None
        self.controller = None
        self.setup_until = setup_until
        self.setup_peak_B = {}
        self.setup_samples = 0

    def output_bytes(self):
        """Reuse the guard's charged file sizes for RECORD 8. Only scans
        completed before the earliest extension contribute to setup peaks.
        The attempt-wide sum always includes all files, in both stages."""
        total = 0
        native = dict.fromkeys(MEDIA, 0) if self.setup_until is not None else {}
        pending = [(self.dir, None)]
        while pending:
            directory, role = pending.pop()
            try:
                entries = os.scandir(directory)
            except FileNotFoundError:
                continue
            with entries:
                for entry in entries:
                    if entry.is_dir(follow_symlinks=False):
                        pending.append((entry.path, entry.name if directory == self.dir else role))
                        continue
                    # A single lstat proves regular type and both sizes. No
                    # symlink following or size cached across safety bins.
                    size = allocated(Path(entry.path))
                    total += size
                    if role in native:
                        native[role] += size
        if native and self.clock() < self.setup_until:
            self.setup_samples += 1
            for role, size in native.items():
                self.setup_peak_B[role] = max(self.setup_peak_B.get(role, 0), size)
        return total

    def snapshot(self, generations, supervisors):
        """Bind RSS, CPU and high water to the same scan and role generation."""
        me = os.getpid()
        require(self.owner and self.owner[0] == os.getppid(), "ledger owner")
        roster = {"owner": self.owner, "guard": identity(me)}
        processes = {name: safety.process(pid) for name, (pid, _) in roster.items()}
        # Keep independently verified supervisor readings even if the child
        # scan fails. They must never be accepted as a complete aggregate.
        for name, r in processes.items():
            require((r["pid"], r["start"]) == roster[name], "supervisor generation")
            supervisors[name] = r
        children = descendants(me, generations=generations)
        for pid in generations.keys() - set(children):
            require(exited(pid), "missing live child")
        names = {}
        for pid in children:
            born = generations[pid]
            try:
                role = "launcher" if self.worker == (pid, born) else role_of(pid)
                reading = safety.process(pid)
            except (OSError, KeyError, ValueError, IndexError):
                # Several children can exit in one bin. Only independently
                # confirmed exits can leave the roster without a new census.
                if exited(pid):
                    continue
                raise
            require(role is not None, "unknown role")
            require(pid not in self.names or self.names[pid] == (born, role), "role changed")
            require((reading["pid"], reading["start"]) == (pid, born), "sample generation")
            names[pid] = born, role
            roster[f"p{pid}"] = pid, born
            processes[f"p{pid}"] = reading
        self.names = names
        return roster, processes, {role for _, role in names.values()}

    def read(self):
        row = self._tree()
        if self.controller is not None:
            # A waiting parent cannot legitimately exit during a child scan.
            # Sample it exactly once, outside the descendant teardown retries.
            row["controller"] = self.controller
            try:
                reading = safety.process(self.controller[0])
            except (OSError, KeyError, ValueError, IndexError) as exc:
                row["loss"] = True
                row["process_error"] = type(exc).__name__
            else:
                row["roster"]["controller"] = self.controller
                row["processes"]["controller"] = reading
        return row

    def _tree(self):
        generations = {pid: born for pid, (born, _) in self.names.items()}
        if self.worker:
            generations[self.worker[0]] = self.worker[1]
        # Retry once, with one extra census for disappearing procfs entries
        # during concurrent teardown. All reads share the original 100 ms bin.
        for attempt in range(3):
            supervisors = {}
            try:
                roster, processes, alive = self.snapshot(generations, supervisors)
                break
            except (OSError, KeyError, ValueError, IndexError) as exc:
                if attempt and (attempt == 2 or not isinstance(exc, FileNotFoundError)):
                    pins = {name: (r["pid"], r["start"]) for name, r in supervisors.items()}
                    return dict(owner=self.owner, processes=supervisors, roster=pins, loss=True,
                                process_error=type(exc).__name__)
                time.sleep(.010)  # allow teardown to finish within the same bin
        live = len(self.names)
        self.peak = max(self.peak, live)
        fs = os.statvfs(self.dir)
        available = next(int(s.split()[1])*1024 for s in Path("/proc/meminfo").read_text().splitlines()
                         if s.startswith("MemAvailable:"))
        released = (self.dir/"release.staged").exists() or (self.dir/"release.json").exists()
        size = self.output_bytes()
        cap = self.caps.media if released else self.caps.setup
        lost, queue, over, stale = journals(self.dir, self.clock, alive)
        self.queue = max(self.queue, queue)
        storage = size > cap
        return dict(owner=self.owner, processes=processes, roster=roster, free_B=fs.f_bavail*fs.f_frsize,
                    available_B=available, load_milli=round(os.getloadavg()[0]*1000), tasks=live,
                    task_peak=self.peak, queue_peak_B=self.queue, output_B=size,
                    loss=lost or over or storage or bool(stale), journal_loss=lost, queue_over=over,
                    storage_cap_B=cap, storage_over=storage, gauge_stale=stale)


@dataclass(frozen=True)
class GuardResult:
    reason: str
    status: int | None
    reaped: tuple
    clean: bool
    sampler: bool
    stop: dict | None


def resources(ru):
    return dict(cpu_us=int(1e6*(ru.ru_utime+ru.ru_stime)), peak_B=ru.ru_maxrss*1024)


def reap_all():
    """SIGKILL and wait4 every child, adopted descendants included: [(pid, status, usage)]."""
    out = []
    while True:
        for pid in inherited.children():
            try:
                os.kill(pid, signal.SIGKILL)
            except ProcessLookupError:
                pass
        try:
            pid, raw, ru = os.wait4(-1, os.WNOHANG)
        except ChildProcessError:
            return out
        if pid:
            out.append((pid, os.waitstatus_to_exitcode(raw), resources(ru)))
        else:
            time.sleep(.002)


def guard(directory, deadlines, work, *, ports=inherited.PORTS, clock=now, gauge=None, vetoed=None, failure=None,
          owner_id=None, controller=None):
    """Run in a fresh forked process. Never restarts the worker.

    Everything that can fail before supervision exists (the sample log and the
    gauge) is prepared before the worker is forked, so such a failure leaves no
    worker at all. After the fork every path ends in a wait4 reap of the worker
    and every descendant. A failed guard.end reservation or write leaves the
    stop unproved. `vetoed()` is polled with the worker: a recorded veto stops
    the attempt safely like any other safety stop (§7.1).
    """
    require(clock() < deadlines.B, "guard after B")
    os.setsid()
    require(ctypes.CDLL(None).prctl(36, 1, 0, 0, 0) == 0, "subreaper")
    signal.signal(signal.SIGCHLD, signal.SIG_DFL)
    inherited.clear(ports)
    gauge = gauge or Gauge(directory)
    gauge.owner = owner_id
    gauge.controller = controller
    log = (directory/"guard.samples").open("xb")
    sys.stdout.flush()
    sys.stderr.flush()
    worker = os.fork()
    if not worker:
        try:
            log.close()
            if failure:
                os.close(failure.r)
                failure.r = -1
            os._exit(integer(work(), 0, 1))
        except BaseException:
            traceback.print_exc()
            os._exit(125)
    if failure:
        os.close(failure.w)
        failure.w = -1
    stopped, once = {}, threading.Lock()
    sampler = fault = status = usage = start = None
    reason = "deadline"

    def emit(sample, row):
        try:
            log.write(encode([sample.as_dict(), row]))
            log.flush()
            return True
        except (OSError, ValueError):
            return False

    def stop(due, why):
        with once:
            if stopped:
                return
            try:
                decision.inhibit(directory, directory.name, "guard", clock)
            except (OSError, ValueError):
                why = "decision failure"
            stopped.update(due=due, reason=why, at=clock())
        try:
            immutable(directory/"safety-stop.json", dict(stopped))
        except OSError:
            pass
        try:
            os.kill(worker, signal.SIGTERM)
        except ProcessLookupError:
            pass

    try:
        start = identity(worker)[1]
        gauge.worker = worker, start
        try:
            sampler = safety.Sampler(deadlines.B, gauge.read, emit, stop, clock=clock)
        except ValueError:
            # Armed after B: no unsampled first interval is allowed. Stop at once.
            stop(deadlines.B, "sampler armed late")
        while clock() < deadlines.reap-inherited.REAP_US:
            if failure:
                failure.read(stop, clock)
            pid, raw, ru = os.wait4(worker, os.WNOHANG)
            if pid:
                status, reason, usage = os.waitstatus_to_exitcode(raw), "exit", resources(ru)
                break
            if vetoed is not None and vetoed():
                stop(clock(), "veto")
            select.poll().poll(5)
    except BaseException as exc:
        fault = type(exc).__name__
    finally:
        leftovers = reap_all()
        if failure:
            try:
                failure.read(stop, clock)
            finally:
                failure.close()
    for pid, code, used in leftovers:
        if pid == worker and status is None:
            status, usage = code, used
    # Close the safety series just after a completed bin, never before its
    # first bin at B: a sample in flight past `end` would be invalid.
    if sampler is not None:
        seen = sampler.last
        while clock() < deadlines.reap and sampler.last == seen and not sampler.failed.is_set():
            time.sleep(.0005)
    end = clock()
    sampled = False
    if sampler is not None:
        try:
            spawned, reaped = exits(directory, worker, leftovers, sampler.observed, start=start, usage=usage)
        except (OSError, ValueError, KeyError, TypeError) as exc:
            fault = fault or f"exit inventory {exc}"[:240]
            sampler.end = end           # stop the series; the exit inventory stays unproved
            sampler.thread.join(2)
        else:
            try:
                sampler.reap(end, 2, spawned=spawned, reaped=reaped)
                sampled = fault is None
            except (OSError, ValueError, KeyError, TypeError) as exc:
                fault = fault or f"sampler reap {exc}"[:240]
    log.close()
    orphans = tuple((pid, code) for pid, code, _ in leftovers if pid != worker)
    clean = (fault is None and reason == "exit" and status in (0, 1) and not orphans and sampled
             and not stopped)
    try:
        inherited.clear(ports)
    except (OSError, ValueError):
        clean = False
    observation = {}
    if controller is not None:
        observation["controller"] = controller
        observation["controller_last"] = sampler.observed.get("controller") if sampler else None
    if isinstance(gauge, Gauge) and gauge.setup_until is not None:
        observation["setup"] = dict(peak_B=gauge.setup_peak_B, samples=gauge.setup_samples,
                                    before_us=gauge.setup_until)
    record = dict(reason=reason, status=status, reaped=[list(x) for x in orphans],
                  clean=clean, sampler=sampled, stop=stopped or None, B=deadlines.B, end=end,
                  reap=deadlines.reap, fault=fault, worker=[worker, start], owner=owner_id, **observation)
    retention.check(directory, reserve=(("guard.end", len(encode(record))),))
    immutable(directory/"guard.end", record)
    return GuardResult(reason, status, orphans, clean, sampled, stopped or None)


def exits(directory, worker, leftovers, observed, *, start=None, usage=None):
    """Exit inventory for W4 `safety.exits`: every sampled identity, every
    launcher spawn row (even a child born and reaped between samples, PY F3) and
    the worker itself, each joined to an independent wait4 record: the
    launcher's exit row, the guard's own reap, or for a process reaped inside
    the worker's subtree the worker's own RUSAGE_BOTH wait4 record."""
    from i1.records import replay
    rows = []
    try:
        replay(directory/"launcher", directory.name, "launcher", rows.append)
    except (OSError, ValueError, KeyError, TypeError, IndexError):
        pass
    spawned, journaled = {}, {}
    for _, _, kind, _, data in rows:
        if kind == "spawn":
            spawned.setdefault(f"p{data['pid']}", (data["pid"], data["start"]))
        elif kind == "exit":
            journaled[f"p{data['pid']}"] = dict(pid=data["pid"], start=data["start"], cpu_us=data["cpu_us"],
                                                peak_B=data["rss_B"])
    for name, r in observed.items():
        if name == "controller":
            continue
        if name not in ("guard", "owner"):
            spawned.setdefault(name, (r["pid"], r["start"]))
    if start is not None:
        spawned.setdefault(f"p{worker}", (worker, start))
    waited = {f"p{pid}": used for pid, _, used in leftovers}
    if usage is not None:
        waited[f"p{worker}"] = usage
    # The worker's wait4 record is RUSAGE_BOTH: it includes every descendant the
    # worker's subtree waited for (cpu summed, maxrss maximal), e.g. the A6 TLS
    # helper the launcher runs and reaps itself.
    subtree = waited.get(f"p{worker}")
    reaped = {}
    for name, (pid, born) in spawned.items():
        if name in journaled:
            row = journaled[name]
            prior = observed.get(name)
            require((row["pid"], row["start"]) == (pid, born), f"{name} exit generation")
            if prior is None:
                reaped[name] = row
                continue
            require((prior["pid"], prior["start"]) == (pid, born), f"{name} sample generation")
            # VmHWM and wait4 can disagree in either direction. Keep both
            # originals and pass the upper envelope to the unchanged W4 check.
            try:
                wait = integer(row["peak_B"], 0, 4*safety.GIB)
                sample = integer(prior["peak_B"], 0, 4*safety.GIB)
            except ValueError as exc:
                raise ValueError(f"{name} peak_B {exc}") from exc
            try:
                integer(row["cpu_us"], prior["cpu_us"])
            except ValueError as exc:
                raise ValueError(f"{name} cpu_us {exc}") from exc
            reaped[name] = dict(row, wait4_B=wait, sample_B=sample, peak_B=max(wait, sample))
        elif name in waited or subtree is not None:
            # The guard's own wait4 and its own samples bound the same process:
            # wait4 maxrss can read below a sampled VmHWM, so keep the larger.
            used, prior = waited.get(name, subtree), observed.get(name, {})
            reaped[name] = dict(pid=pid, start=born, cpu_us=max(used["cpu_us"], prior.get("cpu_us", 0)),
                                peak_B=max(used["peak_B"], prior.get("peak_B", 0)))
        else:
            raise ValueError("unreaped "+name)
    return spawned, reaped


def run(directory, deadlines, work, *, owner=None, **kwargs):
    """Fork the guard from the caller and wait. Returns the guard's sealed end record."""
    sys.stdout.flush()
    sys.stderr.flush()
    controller = controller_pin()
    decision.create(directory)
    owner_id = identity(os.getpid())
    pid = os.fork()
    if not pid:
        try:
            if owner is not None:
                owner.server.close()
            result = guard(directory, deadlines, work, controller=controller, owner_id=owner_id, **kwargs)
            os._exit(0 if result.clean else 3)
        except BaseException:
            traceback.print_exc()
            os._exit(125)
    if owner is not None:
        try:
            owner.serve()
        except (ValueError, OSError):
            owner.storage.failed = True
            owner.server.close()
    _, raw = os.waitpid(pid, 0)
    code = os.waitstatus_to_exitcode(raw)
    end = load(directory/"guard.end") if (directory/"guard.end").exists() else None
    if controller is not None:
        require(identity(os.getppid()) == controller, "controller changed through reap")
        require(end and end.get("controller") == list(controller), "controller seal")
    return code, end
