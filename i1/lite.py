"""One A6-style attempt. The generation and publication protocol in launch.py is separate."""
import os
import subprocess
import sys
import time
import traceback
from pathlib import Path

from i1.common import RUN, decode, digest, encode, now, require
from i1.launch import exclusive, immutable, inventory, load, preflight, publish_once, sample
from i1.pins import REPO
from i1.plan import create, read_master
from i1.records import Recorder, AUX
from i1 import lite_entry as entry
from i1 import lite_qband as band
from i1 import guard
from i1.schema import limits, parse_role, ports

A6 = REPO/"skew-moq-spike/a6_main"
BIN = REPO/"target/release"
BUILD = "cargo build --offline --locked --release -p skew-moq-spike --features i1 --bin i1_role --bin a5_ratecap"
# The functional slot borrows ONLY the 30-picture input schema. No lifecycle case.
SLOTS = {"functional": ("lifecycle", "direct"), "direct": ("smoke", "direct"),
         "pressure": ("pressure", "step"), "step": ("smoke", "step")}
# Allow for binary hashes and replay of all four saved stage journals before B.
PRESTART_US = 10_000_000
TEARDOWN_US = 4_000_000  # Includes the guard's 500 ms reap reserve.


def a6():
    # Only use the tracked A6 helpers. No calls to the A6 launcher or its output paths.
    sys.path.insert(0, str(A6))
    try:
        import launch as old
        import link
        import qualify as suite
    finally:
        sys.path.pop(0)
    link.BIN = suite.BIN = BIN
    require((link.HIGH, link.LOW, link.LIMIT, link.DELAY, link.BUCKET) ==
            (66000000, 13600000, 85000, 10000, 4096), "A6 link constants")
    return old, link, suite


def pin():
    build = inventory({name: BIN/name for name in ("a5_ratecap", "i1_role")}, [BUILD], ["i1"])
    build["commit"] = subprocess.check_output(["git", "rev-parse", "HEAD"], cwd=REPO, text=True).strip()
    for path in [REPO/"i1_lite.py", REPO/"skew-moq-spike/Cargo.toml",
                 *A6.glob("*.py"), *(REPO/"skew-moq-spike/src").rglob("*.rs")]:
        build["files"][str(path.relative_to(REPO))] = digest(path.read_bytes())
    build["interpreter"]=str(Path(sys.executable).resolve())
    return build


def suite_pin():
    files=(BIN/"a5_ratecap", A6/"qualify.py", A6/"link.py", A6/"design.py",
           REPO/"i1/lite_qband.py", band.SCOPE,
           REPO/"i1_lite.py", REPO/"i1/lite.py", REPO/"i1/lite_entry.py", REPO/"i1/guard.py", Path(sys.executable).resolve())
    return {str(p):entry.sha(p) for p in files}


def qualification(root, expected):
    if root == band.ROOT:
        band.eligibility(root, expected)
        path = root/"qualification-3"
        if not path.exists():
            return 3
        result = load(path/"outcome.json")
        require(result["pin"] == expected and result["passed"] is True, "qualification exhausted")
        _, link, suite = a6()
        entry.verify_stages(path,result,expected,suite,link,banded=True)
        return 0
    for i in (1, 2):
        path = root/f"qualification-{i}"
        if not path.exists():
            return i
        result = load(path/"outcome.json")
        require(result["pin"] == expected, "qualification changed")
        if result["passed"] is True:
            require(result["stages"]==list(entry.STAGES) and "artifacts" in result,"incomplete qualification")
            _,link,suite=a6()
            entry.verify_stages(path,result,expected,suite,link)
            return 0
        require(result["passed"] is False, "ambiguous qualification")
    raise ValueError("qualification exhausted")


def qualify(root):
    return guard.run(root,"qualify",lambda:_qualify(root),wall_us=guard.WALL_US)


def _qualify(root):
    start=now()
    build = pin()
    identity = digest(encode(build))
    entry.authorize(root,"qualify",identity)
    _, link, suite = a6()
    expected = suite_pin()
    number = qualification(root, expected)
    require(number, "already qualified")
    if number == 3:
        band.check_build(root, build)
        return _run_band(root, expected, identity, suite, link, start)
    suite.ROOT = root/f"qualification-{number}"
    suite.ROOT.mkdir(mode=0o700)
    protocol=immutable(suite.ROOT/"protocol.json", dict(pin=expected, argv=sys.argv, stages=list(suite.STAGES),
        root=str(suite.ROOT.resolve()),python=str(Path(sys.executable).resolve())))
    stages = []
    files = {}
    try:
        for name in suite.STAGES:
            guard.clear(guard.PORTS)
            suite.stage(name)
            guard.clear(guard.PORTS)
            files.update(entry.artifacts(suite.ROOT,[name]))
            stages.append(name)
    finally:
        elapsed=now()-start
        immutable(suite.ROOT/"outcome.json", dict(pin=expected, stages=stages, wall_us=elapsed,
            passed=len(stages)==4 and elapsed<guard.WALL_US,
            protocol=protocol,artifacts=files))


def _run_band(root, expected, identity, suite, link, start):
    require(root == band.ROOT and tuple(suite.STAGES) == entry.STAGES, "suite 3 protocol")
    path = suite.ROOT = root/"qualification-3"
    path.mkdir(mode=0o700)
    protocol = immutable(path/"protocol.json", dict(pin=expected, identity=identity, argv=sys.argv,
        stages=list(entry.STAGES), root=str(path.resolve()), python=str(Path(sys.executable).resolve()),
        scope=band.SCOPE_SHA, note=band.NOTE, host=band.host()))
    results, files = {}, {}
    for name in entry.STAGES:
        guard.clear(guard.PORTS)
        try:
            recover = False
            try:
                suite.stage(name)
            except ValueError as exc:
                # A6 saves no checks on a delay exception, even for the other direction.
                if name != "latency" or str(exc) != "delay tolerance":
                    raise
                recover = True
            results[name] = entry.verify_stage(path,name,suite,link,banded=True,recover=recover)
            files.update(entry.artifacts(path,[name]))
        except ChildProcessError:
            raise  # The guard must treat a lost child as an unclean stop.
        except Exception as exc:
            results[name] = dict(verdict="fail", error=f"{type(exc).__name__}: {exc}"[:1024])
        finally:
            guard.clear(guard.PORTS)
        immutable(path/(name+".result.json"), results[name])
    decision = band.decision(results)
    elapsed = now()-start
    if not 0 < elapsed < guard.WALL_US:
        decision = band.decision({})
        decision["error"] = "suite wall"
    immutable(path/"outcome.json", dict(pin=expected, protocol=protocol, stages=list(results),
        stage_results=results, artifacts=files, wall_us=elapsed, **decision))
    print(decision, flush=True)
    return 0 if decision["passed"] else 1


def proxy(ctx):
    cfg = decode(ctx.documents["proxy.json"])
    _, link, _ = a6()
    p = cfg["ports"]
    spec = link.config(cfg["t0_us"], p["relay"], p["proxy"], p["v0"], cfg["initial_bps"], cfg["steps"])
    return spec, link.command(ctx.context.directory, spec)


def premedia(d, logs):
    return entry.ordinary(d,logs)


def budget(root, slot, identity):
    entry.authorize(root,slot,identity)
    prior = sorted(root.glob(slot+"-try-*.json"))
    require(len(prior) < 3, "setup attempts exhausted")
    for n, path in enumerate(prior, 1):
        old = load(path)
        d = root/old["run"]
        same = old["pin"] == identity
        require(old["attempt"] == n and same, "different inputs")
        require(load(d/"classification.json")["label"] == "setup failure"
                and premedia(d,load(d/"processes.json")), "slot closed or unclassified")
    return len(prior)+1


def classify(root, run, label, reason):
    require(RUN.fullmatch(run) and reason.strip(), "review identity and reason")
    d = root/run
    logs = load(d/"processes.json")
    require(label in ("ran","crashed","setup failure"), "label")
    if label == "setup failure":
        require(premedia(d,logs), "cannot retry")
    if label == "ran":
        require((d/"go").exists() and logs["error"] is None and
                logs["exits"] and all(x==0 for x in logs["exits"].values()), "process failed")
    immutable(d/"classification.json", dict(run=run, label=label, reason=reason, at=now(),
                                             **entry.retained(root,run)))


class Children:
    def __init__(self, ctx, log):
        self.d, self.t, self.log = ctx.directory, ctx.t0_us, log
        self.ends = {k: self.t+v for k,v in limits(ctx.kind).items() if k in ("watchdog_us","reap_us")}
        self.deadline = self.t-2_000_000
        self.children, self.starts, self.commands, self.usage = {}, {}, {}, {}
        self.last = 0
        self.early = set()

    def spawn(self, role, argv, fds=()):
        self.starts[role] = now()
        self.commands[role] = list(map(str,argv))
        with (self.d/(role+".log")).open("xb") as stream:
            self.children[role] = subprocess.Popen(argv, cwd=self.d, stdout=stream, stderr=subprocess.STDOUT,
                env={"PATH":"/usr/bin:/bin", "TOKIO_WORKER_THREADS":"2"}, pass_fds=fds)

    def status(self, role):
        child = self.children[role]
        if child.returncode is None:
            pid,status,r = os.wait4(child.pid, os.WNOHANG)
            if pid:
                child.returncode = os.waitstatus_to_exitcode(status)
                self.usage[role] = dict(at=now(), cpu_us=int((r.ru_utime+r.ru_stime)*1e6), rss_B=r.ru_maxrss*1024)
        return child.returncode

    def monitor(self):
        if now()-self.last < 100000:
            return
        self.last = now()
        usage = {"launcher":list(sample(os.getpid()))}
        for role, child in self.children.items():
            if child.returncode is None:
                try:
                    usage[role] = list(sample(child.pid))
                except FileNotFoundError:
                    require(self.status(role) is not None, "missing process")
        size = entry.room(self.d,AUX["inputs"]+AUX["supervisor"]+entry.EXPORT)
        require(self.log.put(now(),"host","launcher",usage=usage,output_B=size,
                             load_milli=[round(x*1000) for x in os.getloadavg()]), "launcher journal")
        require(sum(r for _,r in usage.values())<=4<<30, "resource stop")

    def wait(self, files, deadline=None):
        limit = self.deadline if deadline is None else deadline
        while True:
            self.monitor()
            require(now()<=limit, "barrier timeout "+str(files))
            # A dead child cannot make its quiet marker. After release, give
            # surviving peers their ordinary D and socket settlement window.
            exited = {name+".quiet" for name in self.children if self.status(name) is not None}
            if exited:
                late = now()>self.ends["watchdog_us"]-4000000 and "proxy.quiet" not in exited
                require(deadline is not None and (late or (self.d/"go").is_file()),
                        "early exit "+str(sorted(exited)))
                if not late:
                    self.early.update(exited)
            if all(name in exited or (self.d/name).is_file() for name in files):
                return
            time.sleep(.005)

    def withhold(self,exc,run):
        if (not isinstance(exc,ValueError) or not str(exc).startswith("barrier timeout ")
                or (self.d/"go").exists() or (self.d/"go.staged").exists()
                or self.log.first_loss or not self.children or any(self.status(r) is not None for r in self.children)):
            return None
        with publish_once(self.d/"withheld", "w") as marker:
            marker.write(run)
        self.log.put(now(),"setup_withheld","launcher",run=run)
        if "proxy" in self.children:
            os.kill(self.children["proxy"].pid,15)
        stop=now()+750000
        while now()<stop and any(self.status(r) is None for r in self.children):
            time.sleep(.005)
        return "barrier timeout"

    def finish(self, failed):
        kill_at = min(self.ends["reap_us"]-500000, now()+1500000) if failed else self.ends["watchdog_us"]
        while True:
            pending = [r for r in self.children if self.status(r) is None]
            if not pending:
                return
            for role in pending:
                if now()>=kill_at:
                    os.kill(self.children[role].pid, 9)
                elif failed:
                    os.kill(self.children[role].pid, 15)
            if not failed:
                self.monitor()
            time.sleep(.01)


def launch(root, slot):
    schedule = limits(SLOTS[slot][0])
    wall = PRESTART_US + schedule["lead_us"] + schedule["reap_us"] + TEARDOWN_US
    return guard.run(root,slot,lambda setup:_launch(root,slot,setup),
                     wall_us=wall,prestart_us=PRESTART_US)


def _launch(root, slot, setup):
    old, _, _ = a6()
    build = pin()
    identity = digest(encode(build))
    kind, profile = SLOTS[slot]
    extra = {}
    if profile=="step":
        require(qualification(root, suite_pin())==0, "qualification required")
        if root == band.ROOT:
            band.check_build(root, build)
            extra = entry.shaped_record(root)
    attempt = budget(root, slot, identity)
    if extra:
        extra["host"] = band.host()
    preflight(root,{})
    start = now()
    if not setup.record(start):
        return 1
    number = time.time_ns()
    run = f"{number:016x}"
    label = "FUNCTIONAL ONLY" if slot=="functional" else "EXPLORATORY"
    immutable(root/f"{slot}-try-{attempt}.json", dict(run=run, slot=slot, label=label, attempt=attempt,
                                                      pin=identity, **extra))
    prepared, master = create(root, number, start, "I1-LITE", slot, attempt, sys.argv, kind, profile)
    ctx = prepared.context
    d, t = ctx.directory, ctx.t0_us
    print(run, label, flush=True)
    if extra:
        print(extra["qualification"], flush=True)
    read_master(prepared, master)
    preflight(root, prepared.documents)
    for role in ports(kind,profile):
        data = prepared.documents[role+".json"]
        parse_role(data, ctx, role, digest(data))
    with (d/"build.json").open("xb") as f:
        f.write(encode(build))
    immutable(d/"manifest.json", dict(run=run, slot=slot, label=label, master=master, pin=identity,
                                     start=start, t0=t, attempt=attempt, argv=sys.argv, **extra))
    log = Recorder(d/"launcher",run,"launcher")
    c = Children(ctx,log)
    roles = [r for r in ports(kind,profile) if r!="proxy"]
    error = cause = None
    def spawn(role, tls=-1):
        fd = prepared.role_fd(role)
        try:
            argv = [str(BIN/"i1_role"),role,str(fd),digest(prepared.documents[role+".json"]),
                    str(tls),str(c.ends["watchdog_us"])]
            c.spawn(role,argv,(fd,) if tls<0 else (fd,tls))
        finally:
            os.close(fd)
    try:
        key = os.memfd_create("disposable-loopback")
        try:
            old.ephemeral_tls(d/"loopback.pem",key,3)
            spawn("relay",key)
        finally:
            os.close(key)
        c.wait(["listen.ready"])
        if profile=="step":
            spec, command = proxy(prepared)
            immutable(d/"link-config.json",spec)
            immutable(d/"schedule.json",spec["steps"])
            c.spawn("proxy",command)
            c.wait(["link.ready"])
        if kind!="pressure":
            spawn("shared")
            c.wait(["upload.ready"])
        for role in roles:
            if role.startswith("v"):
                spawn(role)
        c.wait([r+".ready" for r in roles])
        require(log.put(now(),"ready","launcher",roles=roles), "ready log")
        # A6-style positive start marker. Withhold it on any pre-media failure.
        with (d/"go.staged").open("x") as f:
            f.write(run)
        require(now()<=c.deadline and not log.first_loss, "late or incomplete setup")
        os.link(d/"go.staged",d/"go")
        require(log.put(now(),"go","launcher",run=run), "go log")
        c.wait([r+".quiet" for r in roles], c.ends["watchdog_us"])
        if profile=="step":
            child = c.children["proxy"]
            if "proxy.quiet" not in c.early:
                try:
                    os.kill(child.pid,15)
                except ProcessLookupError:
                    c.early.add("proxy.quiet")
            while c.status("proxy") is None:
                require(now()<c.ends["watchdog_us"], "proxy drain timeout")
                c.monitor()
                time.sleep(.005)
        (d/"drain").touch(exist_ok=False)
        c.finish(False)
        require(not c.early and all(p.returncode==0 for p in c.children.values()), "role exit")
    except BaseException as exc:
        error = traceback.format_exc()
        try:
            cause=c.withhold(exc,run)
        finally:
            c.finish(True)
    finally:
        archive = root/"archive"
        archive.mkdir(mode=0o700,exist_ok=True)
        try:
            entry.room(d,sum(map(len,prepared.documents.values()))+AUX["supervisor"])
            prepared.archive_after_exit(archive)
        except (ValueError,OSError):
            error=error or traceback.format_exc()
            cause="archive failure"
        exits = {r:p.returncode for r,p in c.children.items()}
        seal = log.close(now(),dict(children=sum(x is None for x in exits.values())))
        immutable(d/"processes.json",dict(commands=c.commands,starts=c.starts,usage=c.usage,exits=exits,
            stop=now(),early=sorted(c.early),error=error,cause=cause,setup_only=not (d/"go").exists() and not seal["lost"]
            and all(x==0 for x in exits.values()) and cause=="barrier timeout", **extra))
    if error:
        print(error,file=sys.stderr)
        return 1
