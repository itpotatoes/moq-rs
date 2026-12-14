"""One A6-style attempt. The generation and publication protocol in launch.py is separate."""
import os
import subprocess
import sys
import time
import traceback
from pathlib import Path

from i1.common import RUN, decode, digest, encode, now, require
from i1.launch import exclusive, immutable, inventory, load, preflight, sample
from i1.pins import REPO
from i1.plan import create, read_master
from i1.records import Recorder
from i1.schema import limits, parse_role, ports

A6 = REPO/"skew-moq-spike/a6_main"
BIN = REPO/"target/release"
BUILD = "cargo build --offline --locked --release -p skew-moq-spike --features i1 --bin i1_role --bin a5_ratecap"
# The functional slot borrows ONLY the 30-picture input schema. No lifecycle case.
SLOTS = {"functional": ("lifecycle", "direct"), "direct": ("smoke", "direct"),
         "pressure": ("pressure", "step"), "step": ("smoke", "step")}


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
    return build


def suite_pin():
    return {str(p.relative_to(REPO)): digest(p.read_bytes())
            for p in (BIN/"a5_ratecap", A6/"qualify.py", A6/"link.py", A6/"design.py")}


def qualification(root, expected):
    for i in (1, 2):
        path = root/f"qualification-{i}"
        if not path.exists():
            return i
        result = load(path/"outcome.json")
        require(result["pin"] == expected, "qualification changed")
        if result["passed"] is True:
            require(result["stages"] == ["latency", "saturation", "burst", "high_peak"],
                    "incomplete qualification")
            return 0
        require(result["passed"] is False, "ambiguous qualification")
    raise ValueError("qualification exhausted")


def qualify(root):
    _, _, suite = a6()
    expected = suite_pin()
    number = qualification(root, expected)
    require(number, "already qualified")
    suite.ROOT = root/f"qualification-{number}"
    suite.ROOT.mkdir(mode=0o700)
    immutable(suite.ROOT/"protocol.json", dict(pin=expected, argv=sys.argv, stages=list(suite.STAGES)))
    stages = []
    try:
        for name in suite.STAGES:
            suite.stage(name)
            stages.append(name)
    finally:
        immutable(suite.ROOT/"outcome.json", dict(pin=expected, stages=stages, passed=len(stages)==4))


def proxy(ctx):
    cfg = decode(ctx.documents["proxy.json"])
    _, link, _ = a6()
    p = cfg["ports"]
    spec = link.config(cfg["t0_us"], p["relay"], p["proxy"], p["v0"], cfg["initial_bps"], cfg["steps"])
    return spec, link.command(ctx.context.directory, spec)


def premedia(d, logs):
    if (d/"go").exists():
        return False
    if logs["setup_only"]:
        return True
    # A functional launcher fault before any client was spawned cannot
    # produce media. Keep the failed journal and its separate review.
    return (load(d/"manifest.json")["slot"]=="functional" and set(logs["commands"])=={"relay"}
            and set(logs["exits"])=={"relay"} and logs["exits"]["relay"] is not None
            and not (d/"listen.ready").exists())


def budget(root, slot, identity):
    prior = sorted(root.glob(slot+"-try-*.json"))
    require(len(prior) < 3, "setup attempts exhausted")
    for n, path in enumerate(prior, 1):
        old = load(path)
        d = root/old["run"]
        same = old["pin"] == identity
        if not same and slot=="functional":
            raw = (d/"build.json").read_bytes()
            same = digest(raw)==old["pin"] and decode(raw)["files"]["target/release/i1_role"]==digest((BIN/"i1_role").read_bytes())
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
    immutable(d/"classification.json", dict(run=run, label=label, reason=reason, at=now()))


class Children:
    def __init__(self, ctx, log):
        self.d, self.t, self.log = ctx.directory, ctx.t0_us, log
        self.ends = {k: self.t+v for k,v in limits(ctx.kind).items() if k in ("watchdog_us","reap_us")}
        self.deadline = self.t-2_000_000
        self.children, self.starts, self.commands, self.usage = {}, {}, {}, {}
        self.last = 0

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
        usage = {}
        for role, child in self.children.items():
            if child.returncode is None:
                try:
                    usage[role] = list(sample(child.pid))
                except FileNotFoundError:
                    require(self.status(role) is not None, "missing process")
        size = sum(p.stat().st_size for p in self.d.rglob("*") if p.is_file())
        require(self.log.put(now(),"host","launcher",usage=usage,output_B=size,
                             load_milli=[round(x*1000) for x in os.getloadavg()]), "launcher journal")
        require(sum(r for _,r in usage.values())<=4<<30 and size<(12<<30)-(7<<20), "resource stop")

    def wait(self, files, deadline=None):
        limit = self.deadline if deadline is None else deadline
        while True:
            self.monitor()
            require(now()<=limit, "barrier timeout "+str(files))
            # Keep the remaining socket owners alive for settlement after a
            # post-D failure. finish() still fails the attempt on any bad exit.
            exited = {name+".quiet" for name in self.children if self.status(name) is not None}
            if exited:
                require(deadline is not None and now()>self.ends["watchdog_us"]-4000000
                        and "proxy.quiet" not in exited, "early exit "+str(sorted(exited)))
            if all(name in exited or (self.d/name).is_file() for name in files):
                return
            time.sleep(.005)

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
    old, _, _ = a6()
    build = pin()
    identity = digest(encode(build))
    kind, profile = SLOTS[slot]
    if profile=="step":
        require(qualification(root, suite_pin())==0, "qualification required")
    attempt = budget(root, slot, identity)
    preflight(root,{})
    start = now()
    number = time.time_ns()
    run = f"{number:016x}"
    label = "FUNCTIONAL ONLY" if slot=="functional" else "EXPLORATORY"
    immutable(root/f"{slot}-try-{attempt}.json", dict(run=run, slot=slot, label=label, attempt=attempt, pin=identity))
    prepared, master = create(root, number, start, "I1-LITE", slot, attempt, sys.argv, kind, profile)
    ctx = prepared.context
    d, t = ctx.directory, ctx.t0_us
    print(run, label, flush=True)
    read_master(prepared, master)
    preflight(root, prepared.documents)
    for role in ports(kind,profile):
        data = prepared.documents[role+".json"]
        parse_role(data, ctx, role, digest(data))
    with (d/"build.json").open("xb") as f:
        f.write(encode(build))
    immutable(d/"manifest.json", dict(run=run, slot=slot, label=label, master=master, pin=identity,
                                     start=start, t0=t, attempt=attempt, argv=sys.argv))
    log = Recorder(d/"launcher",run,"launcher")
    c = Children(ctx,log)
    roles = [r for r in ports(kind,profile) if r!="proxy"]
    error = None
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
            os.kill(child.pid,15)
            while c.status("proxy") is None:
                require(now()<c.ends["watchdog_us"], "proxy drain timeout")
                time.sleep(.005)
            require(c.status("proxy")==0, "proxy exit")
        (d/"drain").touch(exist_ok=False)
        c.finish(False)
        require(all(p.returncode==0 for p in c.children.values()), "role exit")
    except BaseException:
        error = traceback.format_exc()
        c.finish(True)
    finally:
        archive = root/"archive"
        archive.mkdir(mode=0o700,exist_ok=True)
        prepared.archive_after_exit(archive)
        exits = {r:p.returncode for r,p in c.children.items()}
        seal = log.close(now(),dict(children=sum(x is None for x in exits.values())))
        immutable(d/"processes.json",dict(commands=c.commands,starts=c.starts,usage=c.usage,exits=exits,
            stop=now(),error=error,setup_only=not (d/"go").exists() and not seal["lost"]
            and all(x is not None for x in exits.values()) and error is not None and "resource stop" not in error))
    if error:
        print(error,file=sys.stderr)
        return 1
