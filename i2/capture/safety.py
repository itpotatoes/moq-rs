"""Independent supervisor sampler for W8. No launch or automatic restart."""
from pathlib import Path
from threading import Event, Thread
from time import sleep
import os

from i1.common import digest, encode, integer, now, require
from i2 import schema as c
from .storage import ATTEMPT, GIB, RESERVE

PERIOD = 100_000


def process(pid):
    """Use Linux clock ticks and pages, verify PID generation across reads."""
    base = Path("/proc")/str(integer(pid, 1))
    fields = (base/"stat").read_text().rsplit(")", 1)[1].split()
    start = int(fields[19])
    ticks = int(fields[11])+int(fields[12])
    status = (base/"status").read_text().splitlines()
    memory = {s.split(":")[0]: int(s.split()[1])*1024 for s in status
              if s.startswith(("VmHWM:", "VmRSS:"))}
    require(int((base/"stat").read_text().rsplit(")", 1)[1].split()[19]) == start, "PID changed")
    return dict(pid=pid, start=start, cpu_us=ticks*1000000//os.sysconf("SC_CLK_TCK"),
                threads=int(fields[17]), rss_B=memory["VmRSS"], peak_B=memory["VmHWM"])


def measure(root, pids, usage):
    """W8 provides all live PIDs (including guard, launcher and sampler) and
    a constant-time snapshot of charged output, queue/task peaks and loss."""
    roster = pids()
    require(len(set(roster.values())) == len(roster) and os.getpid() in roster.values(), "sampler roster")
    processes = {k: process(v) for k, v in sorted(roster.items())}
    fs = os.statvfs(root)
    available = next(int(s.split()[1])*1024 for s in Path("/proc/meminfo").read_text().splitlines()
                     if s.startswith("MemAvailable:"))
    return dict(processes=processes, free_B=fs.f_bavail*fs.f_frsize, available_B=available,
                load_milli=round(os.getloadavg()[0]*1000), **usage())


def safe(data):
    """The roster is an independent generation snapshot supplied by W8."""
    try:
        processes, roster = data["processes"], data["roster"]
        require(processes and processes.keys() == roster.keys(), "live roster")
        if "owner" in data:  # W8 pins the serving parent before the guard fork.
            require("guard" in roster and tuple(roster["owner"]) == tuple(data["owner"]), "owner generation")
        controller = data.get("controller")
        require(("controller" in roster) == (controller is not None), "controller roster")
        if controller is not None:
            require(tuple(roster["controller"]) == tuple(controller), "controller generation")
        pids = set()
        for name, r in processes.items():
            pid = integer(r["pid"], 1)
            require((pid, integer(r["start"])) == tuple(roster[name]) and pid not in pids, "generation")
            pids.add(pid)
            integer(r["threads"], 1)
            integer(r["cpu_us"])
            integer(r["peak_B"], integer(r["rss_B"]), 4*GIB)
        for key in ("available_B", "load_milli", "tasks", "task_peak", "queue_peak_B"):
            integer(data[key])
        rss = sum(integer(r["rss_B"]) for r in processes.values())
        return bool(rss <= 4*GIB and data["tasks"] <= data["task_peak"] and
                    integer(data["output_B"]) <= ATTEMPT-RESERVE and
                    integer(data["free_B"]) >= RESERVE and data["loss"] is False)
    except (KeyError, TypeError, ValueError, AttributeError):
        return False


def exits(observed, reaped, spawned):
    """Include even children born and reaped between samples. W8 supplies
    independent spawn identities and wait4 usage in bytes and microseconds.
    """
    require(reaped.keys() == spawned.keys(), "exit inventory")
    for name, identity in spawned.items():
        r = reaped[name]
        require(tuple(identity) == (integer(r["pid"], 1), integer(r["start"])), "exit generation")
        prior = observed.get(name)
        if prior:
            require(tuple(identity) == (prior["pid"], prior["start"]), "sample generation")
        integer(r["cpu_us"], prior["cpu_us"] if prior else 0)
        integer(r["peak_B"], prior["peak_B"] if prior else 0, 4*GIB)


def sample_loop(B, finished, read, emit, stop, clock=now, wait=sleep):
    """Absolute grid from B. Missing evidence is sticky, continue through reap.
    finished() returns the actual reap timestamp or None. stop must be
    idempotent and nonblocking, independent of the journal consumer.
    """
    due = integer(B)
    failed = False
    seen = {}
    while True:
        end = finished()
        if end is not None and due > integer(end, B):
            return not failed
        at = clock()
        if at < due:
            wait((due-at)/1000000)
            continue
        try:
            skipped = (at-due)//PERIOD
            due += skipped*PERIOD
            row = dict(read(), actual_us=at, skipped=skipped, slip_us=at-due,
                       first_missing_us=due-skipped*PERIOD if skipped else None)
            row["end_us"] = clock()
            end = finished()
            ok = (not skipped and at <= row["end_us"] < due+PERIOD and
                  (end is None or row["end_us"] <= end) and safe(row))
            if ok:
                for name, r in row["processes"].items():
                    identity = r["pid"], r["start"]
                    ok &= seen.setdefault(name, identity) == identity
            sample = c.Sample("safety", due, None, ok, digest(encode(row)), None)
            ok &= emit(sample, row) is True
        except Exception as exc:
            ok = False
            reason = type(exc).__name__
        else:
            reason = "safety limit or coverage"
        if not ok:
            failed = True
            stop(due, reason)
        due += PERIOD


class Sampler:
    """Start before B on the guard, independent of synchronous launcher work."""
    def __init__(self, B, read, emit, stop, *, clock=now, wait=sleep):
        require(clock() <= B, "sampler armed late")
        self.end = None
        self.failed = Event()
        self.clock = clock

        def fail(due, reason):
            self.failed.set()
            stop(due, reason)

        self.observed, self.last = {}, B

        def record(sample, row):
            self.last = row["end_us"]
            if sample.valid:
                for name, r in row["processes"].items():
                    self.observed[name] = dict(r)
            return emit(sample, row)

        def run():
            try:
                sample_loop(B, lambda: self.end, read, record, fail, clock, wait)
            except BaseException as exc:
                fail(B, type(exc).__name__)

        self.thread = Thread(target=run, name="i2-safety")
        self.thread.start()

    def reap(self, end, timeout, *, spawned, reaped):
        self.end = integer(end, 0, self.clock())
        self.thread.join(timeout)
        require(not self.thread.is_alive() and not self.failed.is_set() and self.last <= end, "sampler stop")
        exits(self.observed, reaped, spawned)
