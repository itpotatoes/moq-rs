"""I1 process and publication boundaries. No implicit live entry point."""
from contextlib import contextmanager
import fcntl
from hashlib import file_digest
import os
from pathlib import Path
import shutil
import signal
import subprocess
import time

from i1.common import decode, digest, encode, integer, now, require
from i1.pins import REPO, QUINN, verify
from i1.records import worksheet, AUX
from i1.schema import ports, limits, LIMITS as L


@contextmanager
def exclusive(path, block=False):
    with path.open("ab") as handle:
        end = now()+250000
        while True:
            try:
                fcntl.flock(handle, fcntl.LOCK_EX | fcntl.LOCK_NB)
                break
            except BlockingIOError:
                if not block or now() >= end:
                    raise
                time.sleep(.0005)
        yield


def sync(path):
    fd = os.open(path, os.O_DIRECTORY | os.O_RDONLY)
    try:
        os.fsync(fd)
    finally:
        os.close(fd)


@contextmanager
def publish_once(path, mode):
    """Publish once on Linux. No directory entry exists during the write."""
    directory = os.open(path.parent, os.O_RDONLY | os.O_DIRECTORY)
    try:
        fd = os.open(".", os.O_TMPFILE | os.O_WRONLY, 0o666, dir_fd=directory)
        with os.fdopen(fd, mode) as handle:
            yield handle
            handle.flush()
            os.fsync(fd)
            # dst_dir_fd selects linkat, following the procfs link to the
            # anonymous inode. An existing destination always fails.
            os.link(f"/proc/self/fd/{fd}", path.name, dst_dir_fd=directory, follow_symlinks=True)
            os.fsync(directory)
    finally:
        os.close(directory)


def immutable(path, doc):
    data = encode(doc)
    require(len(data) <= L["roles_B"], "control document")
    with publish_once(path, "wb") as handle:
        handle.write(data)
        os.fchmod(handle.fileno(), 0o400)
    return digest(data)


def load(path):
    with path.open("rb") as f:
        data = f.read(L["roles_B"]+1)
    require(len(data) <= L["roles_B"] and encode(decode(data)) == data, "publication")
    return decode(data)


def bindings(ctx, role):
    n = 1 if ctx.kind == "pressure" else 3
    roles = ports(ctx.kind, ctx.profile)
    require(role in roles, "role")
    if role == "proxy":
        return ["armed", "qualified", "recorder", "clock"]
    keys = ["clock", "recorder", "policy", "writer", "receiver", "timers"]
    if ctx.profile == "step":
        keys.append("qualified")
    if role in ("relay", "shared") and ctx.kind != "pressure":
        keys += ["namespace", "upload"]+["up/"+str(j) for j in range(33)]
    for v in range(n):
        if role in ("relay", f"v{v}"):
            keys += [f"{v}/{tag}" for tag in ("session", "publish_ok", "sink", *range(33))]
    return keys


class Interlock:
    """Roles and launcher use the same lock for publication and terminal revocation."""
    def __init__(self, ctx, manifest, clock=now):
        self.ctx, self.clock = ctx, clock
        self.path = ctx.directory
        self.lock = self.path/"release.lock"
        self.release = self.path/"release.json"
        self.roles = tuple(ports(ctx.kind, ctx.profile))
        self.meta = dict(run=ctx.run, t0=ctx.t0_us, manifest=manifest, version="i1.release.1")
        self.observed = {}

    def ready(self, role, generations, grants):
        with exclusive(self.lock, True):
            require(not self.release.exists() and not (self.path/(role+".revoked")).exists(), "closed")
            keys = bindings(self.ctx, role)
            require(set(generations) == set(keys) and all(integer(x, 1) for x in generations.values()), "bindings")
            sessions = sum(k == "upload" or k.endswith("/session") for k in keys)
            require(grants == [[16384]*4 for _ in range(sessions)], "grants")
            stamp = self.clock()
            require(self.ctx.t0_us-L["lead_us"] <= stamp <= self.ctx.t0_us-2000000, "late ready")
            return immutable(self.path/(role+".ready"), dict(**self.meta, role=role, at=stamp,
                             generations=generations, grants=grants))

    def revoke(self, role, binding, generation):
        with exclusive(self.lock, True):
            require(binding in bindings(self.ctx, role), "binding")
            if (self.path/(role+".ready")).exists():
                require(load(self.path/(role+".ready"))["generations"][binding] == generation, "stale revocation")
            published = self.release.exists()
            immutable(self.path/(role+".revoked"), dict(at=self.clock(), binding=binding,
                      generation=generation, post=published))
            return published

    def references(self):
        refs = {}
        for role in self.roles:
            path = self.path/(role+".ready")
            doc = load(path)
            require(all(doc[k] == v for k, v in self.meta.items()) and doc["role"] == role
                    and set(doc["generations"]) == set(bindings(self.ctx, role))
                    and doc["at"] <= self.ctx.t0_us-2000000, "stale ready")
            keys = bindings(self.ctx, role)
            sessions = sum(k == "upload" or k.endswith("/session") for k in keys)
            require(doc["grants"] == [[16384]*4 for _ in range(sessions)] and
                    all(integer(v, 1) for v in doc["generations"].values()), "invalid readiness")
            refs[role] = digest(encode(doc))
        return refs

    def commit(self, expected, alive, journal):
        with exclusive(self.lock, True):
            require(not self.release.exists() and not (self.path/"withheld").exists(), "settled")
            require(expected == self.references(), "ready comparison")
            for role in self.roles:
                require(not (self.path/(role+".revoked")).exists() and alive(role), "revoked")
            t = self.clock()
            require(self.ctx.t0_us-1500000 <= t <= self.ctx.t0_us-1000000, "release window")
            doc = dict(**self.meta, ready=expected, at=t)
            doc["id"] = digest(encode(doc))
            stage = self.path/"release.staged"
            immutable(stage, doc)
            require(all(alive(r) for r in self.roles) and expected == self.references()
                    and self.clock() <= self.ctx.t0_us-1000000, "late commit")
            os.link(stage, self.release)  # exclusive exposure, no overwrite
            published = self.clock()
            sync(self.path)
            require(journal.put(published, "publish", "launcher", release=doc["id"], synced=self.clock()), "publication gap")
            require(t <= published <= self.ctx.t0_us-1000000, "post-entry deadline breach")
            return doc["id"]

    def withhold(self):
        with exclusive(self.lock, True):
            require(not self.release.exists(), "already entered")
            immutable(self.path/"withheld", dict(**self.meta, at=self.clock()))

    def observe(self, role):
        with exclusive(self.lock, True):
            doc = load(self.release)
            release = doc.pop("id")
            stamp = self.clock()
            require(role in self.roles and digest(encode(doc)) == release and
                    doc == dict(**self.meta, ready=self.references(), at=doc["at"]) and
                    self.ctx.t0_us-1500000 <= doc["at"] <= self.ctx.t0_us-1000000 and
                    doc["at"] <= stamp <= self.ctx.t0_us-250000, "release observation")
            immutable(self.path/(role+".observed"), dict(at=stamp, release=release))
            self.observed[role] = release
            return release

    def close_generator(self,role,cause,generated):
        with exclusive(self.lock,True):
            require(role in self.roles and not self.release.exists() and not self.observed,"already released")
            immutable(self.path/(role+".closed"),dict(run=self.ctx.run,role=role,at=self.clock(),
                      generated=integer(generated),released=False,cause=cause))

    def due(self, role, when):
        return role in self.observed and self.clock() >= integer(when, self.ctx.t0_us)


def inventory(binaries, commands, features):
    """Freeze and compare before entering any future lifecycle or media run."""
    require(commands and features and binaries, "empty inventory")
    paths = {p for folder in ("i1", "moq-transport", "moq-native-ietf", "moq-relay-ietf")
             for p in (REPO/folder).rglob("*") if p.suffix in (".rs", ".py", ".toml")}
    paths.update(p for p in QUINN.parents[1].rglob("*") if p.is_file())
    paths.update((REPO/"i1_check.py", REPO/"i1/hooks.json", REPO/"HOOKS.md", REPO/"Cargo.lock", REPO/"Cargo.toml"))
    paths.update(binaries.values())
    files = {}
    for path in sorted(paths):
        require(path.is_relative_to(REPO) and not path.is_symlink(), "build path")
        with path.open("rb") as f:
            files[str(path.relative_to(REPO))] = file_digest(f, "sha256").hexdigest()
    tools = [subprocess.check_output([tool, "-Vv"], text=True) for tool in ("rustc", "cargo")]
    return dict(build=verify(), tools=tools, commands=commands, features=features,
                binaries={k: str(v) for k, v in binaries.items()}, files=files)


def preflight(root, docs, memory=None, free=None):
    if memory is None:
        memory = next(int(line.split()[1])*1024 for line in Path("/proc/meminfo").read_text().splitlines()
                      if line.startswith("MemAvailable:"))
    if free is None:
        free = shutil.disk_usage(root).free
    require(memory >= L["memory_B"] and free >= L["free_B"], "host limits")
    require(sum(len(v) for v in docs.values()) <= AUX["inputs"], "plan storage")
    return worksheet()


def watchdog(t0, kind):
    """Call as the first operation in a role bootstrap, before parsing the role fd."""
    remaining = t0+limits(kind)["watchdog_us"]-now()
    require(remaining > 0, "child deadline")
    signal.signal(signal.SIGALRM, signal.SIG_DFL)
    signal.setitimer(signal.ITIMER_REAL, remaining/1000000)


def sample(pid):
    fields = Path(f"/proc/{pid}/stat").read_text().rsplit(")", 1)[1].split()
    cpu = (int(fields[11])+int(fields[12]))*1000000//os.sysconf("SC_CLK_TCK")
    return cpu, int(fields[21])*os.sysconf("SC_PAGE_SIZE")


class Supervisor:
    """Absolute parent limits. No role inherits another projection or private archive."""
    def __init__(self, plan, journal, pin, binaries, commands, features):
        self.plan, self.log = plan, journal
        self.manifest = digest(plan.documents["master.json"])
        self.ctx = plan.context
        self.roles = ports(self.ctx.kind, self.ctx.profile)
        require(set(binaries) == set(self.roles), "role executable inventory")
        actual = digest(encode(inventory(binaries, commands, features)))
        require(pin == actual, "unreviewed inventory")
        preflight(self.ctx.directory, plan.documents)
        self.binaries = binaries
        self.limits = limits(self.ctx.kind)
        self.children = {}
        self.next = self.ctx.t0_us-L["lead_us"]
        self.stopped = set()

    def spawn(self, role):
        require(role not in self.children and now() <= self.ctx.t0_us-2000000, "setup")
        fd = self.plan.role_fd(role)
        try:
            args = [str(self.binaries[role]), role, self.ctx.run, self.ctx.kind, self.ctx.profile,
                    str(self.ctx.t0_us), str(fd), digest(self.plan.documents[role+".json"]), self.manifest]
            process = subprocess.Popen(args, cwd=self.ctx.directory, pass_fds=(fd,),
                                       env={"TOKIO_WORKER_THREADS": "2"}, stdin=subprocess.DEVNULL,
                                       stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
            self.children[role] = process
            self.log.put(now(), "spawn", "launcher", role=role, pid=process.pid)
        finally:
            os.close(fd)

    def check(self):
        require(not self.log.first_loss and self.log.error is None,"launcher recorder loss")
        at = now()
        rss = 0
        for role, child in list(self.children.items()):
            pid, status, usage = os.wait4(child.pid, os.WNOHANG)
            if pid:
                child.returncode = os.waitstatus_to_exitcode(status)
                self.log.put(at, "exit", "launcher", role=role, status=child.returncode,
                             cpu_us=int(1e6*(usage.ru_utime+usage.ru_stime)), rss_B=usage.ru_maxrss*1024)
                del self.children[role]
                continue
            if at >= self.next:
                try:
                    cpu, size = sample(child.pid)
                except FileNotFoundError:
                    continue
                rss += size
                self.log.put(at, "usage", "launcher", role=role, rss_B=size, cpu_us=cpu)
        if at >= self.next:
            cpu, size = sample(os.getpid())
            used = sum(x.stat().st_size for x in self.ctx.directory.rglob("*") if x.is_file())
            self.log.put(at, "sample", "launcher", slip=at-self.next, cpu_us=cpu, rss_B=rss+size,
                         load_milli=round(os.getloadavg()[0]*1000), output_B=used)
            self.next += (1+(at-self.next)//100000)*100000
            require(rss+size <= L["rss_B"] and used <= L["output_B"]-7*2**20, "host safety stop")
        require(at <= self.ctx.t0_us+self.limits["reap_us"], "reap")
        return at

    def stop(self, hard):
        for role, child in self.children.items():
            if (role, hard) not in self.stopped:
                try:
                    os.kill(child.pid, signal.SIGKILL if hard else signal.SIGTERM)
                    self.log.put(now(), "watchdog", "launcher", role=role, hard=hard)
                except ProcessLookupError:
                    pass
                self.stopped.add((role, hard))

    def reap(self, abort=False):
        if abort:
            self.stop(False)
        while self.children:
            at = now()-self.ctx.t0_us
            if at >= self.limits["watchdog_us"]:
                self.stop(False)
            if abort or at >= self.limits["stop_us"]:
                self.stop(True)
            self.check()
            time.sleep(.005)


def launch(root, archive, number, series, slot, attempt, kind, profile, binaries, commands, features, review_pin):
    """One externally approved attempt. Never loops over attempts or schedules a retry."""
    from i1.plan import create
    from i1.records import Recorder
    with exclusive(root/"i1.lock"):
        preflight(root, {})
        require(digest(encode(inventory(binaries, commands, features))) == review_pin, "unreviewed build")
        from i1.manual import reserve
        require(kind!="qualification","qualification uses the UDP suite")
        reserve(root,archive,number,series,slot,attempt,kind,profile,review_pin)
        start = now()
        plan, manifest = create(root, number, start, series, slot, attempt,
                                [str(binaries[r]) for r in ports(kind, profile)], kind, profile)
        ctx = plan.context
        journal = Recorder(ctx.directory/"launcher", ctx.run, "launcher")
        journal.put(start, "begin", "launcher", pin=review_pin, manifest=manifest)
        lock = Interlock(ctx, manifest)
        supervisor = None
        failure = None
        try:
            supervisor = Supervisor(plan, journal, review_pin, binaries, commands, features)
            supervisor.manifest = manifest
            for role in lock.roles:
                supervisor.spawn(role)
            while supervisor.check() < start+L["release_from_us"]:
                if now()>start+L["ready_us"] and not all((ctx.directory/(r+".ready")).exists() for r in lock.roles):
                    raise TimeoutError("readiness")
                if len(supervisor.children) != len(lock.roles):
                    ended = set(lock.roles)-supervisor.children.keys()
                    causes = {load(ctx.directory/(role+".closed"))["cause"] for role in ended}
                    raise ValueError(causes.pop() if len(causes)==1 else "setup exit")
                time.sleep(.001)
            if not all((ctx.directory/(role+".ready")).exists() for role in lock.roles):
                raise TimeoutError("readiness")
            refs = lock.references()
            def alive(role):
                child = supervisor.children.get(role)
                return child is not None and os.waitid(os.P_PID, child.pid,
                    os.WEXITED | os.WNOHANG | os.WNOWAIT) is None
            rid = lock.commit(refs, alive, journal)
            while supervisor.check() < start+L["observe_us"]:
                time.sleep(.001)
            for role in lock.roles:
                observed = load(ctx.directory/(role+".observed"))
                require(observed["release"] == rid and observed["at"] <= start+L["observe_us"], "missing observation")
            supervisor.reap()
        except Exception as exc:
            failure = (str(exc) if str(exc) in ("setup","readiness","bind","handshake")
                       else type(exc).__name__)
            journal.put(now(), "stop", "launcher", error=failure)
            if supervisor:
                supervisor.stop(True)
                for role, child in list(supervisor.children.items()):
                    try:
                        status = child.wait(timeout=max(0, (ctx.t0_us+supervisor.limits["reap_us"]-now())/1e6))
                    except subprocess.TimeoutExpired:
                        continue
                    journal.put(now(), "exit", "launcher", role=role, status=status, forced=True)
                    del supervisor.children[role]
            if not lock.release.exists() and not (ctx.directory/"release.staged").exists():
                lock.withhold()
        finally:
            survivors = len(supervisor.children) if supervisor else 0
            seal = journal.close(now(), {"children": survivors}, "reset" if failure else "closed")
            if not survivors:
                plan.archive_after_exit(archive)
            immutable(ctx.directory/"attempt.json", dict(run=ctx.run, slot=slot, series=series, attempt=attempt,
                published=lock.release.exists(), withheld=(ctx.directory/"withheld").exists(),
                failure=failure, unjoined=survivors, launcher_chain=seal["chain"]))
        return ctx.directory


def bootstrap(argv):
    """Run once in a fresh cooperating role, before setup or construction of any generator."""
    from i1.schema import Context, read_role
    role, run, kind, profile, t0, fd, own, manifest = argv
    watchdog(int(t0), kind)
    ctx = Context(kind, profile, run, int(t0), Path.cwd())
    media, reporter, timing = read_role(ctx, role, own, int(fd))
    return Interlock(ctx, manifest), media, reporter, timing


def publication(lock, issues):
    """Cross-check inode publication, directory-sync log and every independent generation.

    Returns True for a proved publication even with later revocations or gaps.
    Absence of a release file alone can never prove nonentry.
    """
    from i1.records import replay
    events = []
    try:
        seal = replay(lock.path/"launcher", lock.ctx.run, "launcher", events.append)
    except (OSError, TypeError, ValueError, KeyError, IndexError):
        seal = None
        issues.add("launcher", None, "gap", "launcher journal")
    commits = [row for row in events if row[2] == "publish"]
    if not lock.release.exists():
        if commits or (lock.path/"release.staged").exists() or not seal:
            issues.add("launcher", None, "gap", "uncertain publication")
            return None
        try:
            withheld = load(lock.path/"withheld")
            require(withheld == dict(**lock.meta, at=integer(withheld["at"])), "interlock")
            if any((lock.path/(role+".observed")).exists() for role in lock.roles):
                issues.add("launcher",withheld["at"],"fault","observed withheld release")
            if withheld["at"]>seal["through"]:
                issues.add("launcher",withheld["at"],"gap","withholding after seal")
        except (OSError, TypeError, ValueError, KeyError):
            issues.add("launcher", None, "gap", "no interlock")
            return None
        return False
    try:
        doc = load(lock.release)
        rid = doc.pop("id")
        require(rid == digest(encode(doc)), "id")
        if not lock.release.samefile(lock.path/"release.staged"):
            issues.add("launcher",None,"fault","publication inode")
        if doc != dict(**lock.meta, ready=lock.references(), at=doc["at"]):
            issues.add("launcher", doc["at"], "fault", "stale generation")
        if not lock.ctx.t0_us-1500000 <= doc["at"] <= lock.ctx.t0_us-1000000:
            issues.add("launcher", doc["at"], "fault", "release time")
        if not commits or seal is None:
            issues.add("launcher", doc["at"], "gap", "publication sync")
        elif (len(commits) != 1 or commits[0][4]["release"] != rid or
              not doc["at"] <= commits[0][1] <= lock.ctx.t0_us-1000000 or
              not commits[0][1] <= commits[0][4]["synced"] <= seal["through"]):
            issues.add("launcher", doc["at"], "fault", "publication mismatch")
    except (OSError, TypeError, ValueError, KeyError, IndexError):
        issues.add("launcher", None, "gap", "release document")
        return None
    if (lock.path/"withheld").exists():
        issues.add("launcher", None, "fault", "release and withholding")
    fence = commits[0][4].get("synced",doc["at"]) if commits else doc["at"]
    for role in lock.roles:
        try:
            path = lock.path/(role+".revoked")
            if path.exists():
                revoked = load(path)
                ready = load(lock.path/(role+".ready"))
                if (revoked["post"] is not True or revoked["at"] < fence or
                        ready["generations"].get(revoked["binding"]) != revoked["generation"]):
                    issues.add(role, revoked["at"], "fault", "revoked binding")
                else:
                    issues.add(role, revoked["at"], "service", "post-entry terminal")
            seen = load(lock.path/(role+".observed"))
            if seen["release"] != rid or not fence <= seen["at"] <= lock.ctx.t0_us-250000:
                issues.add(role, seen["at"], "fault", "observation")
        except (OSError, TypeError, ValueError, KeyError):
            issues.add(role, None, "gap", "observation")
    return True
