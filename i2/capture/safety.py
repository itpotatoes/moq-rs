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
    rss = sum(integer(r["rss_B"]) for r in data["processes"].values())
    return bool(data["processes"] and rss <= 4*GIB and
                integer(data["output_B"]) <= ATTEMPT-RESERVE and
                integer(data["free_B"]) >= RESERVE and data["loss"] is False)


def sample_loop(B, finished, read, emit, stop, clock=now, wait=sleep):
    """Absolute grid from B. Missing evidence is sticky, continue through reap.
    finished() returns the actual reap timestamp or None. stop must be
    idempotent and nonblocking, independent of the journal consumer.
    """
    due = integer(B)
    failed = False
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
            row = dict(read(), actual_us=at, skipped=skipped, slip_us=at-due)
            row["end_us"] = clock()
            ok = not skipped and at <= row["end_us"] < due+PERIOD and safe(row)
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
        self.end = None
        self.failed = Event()
        self.clock = clock

        def fail(due, reason):
            self.failed.set()
            stop(due, reason)

        def run():
            try:
                sample_loop(B, lambda: self.end, read, emit, fail, clock, wait)
            except BaseException as exc:
                fail(B, type(exc).__name__)

        self.thread = Thread(target=run, name="i2-safety")
        self.thread.start()

    def reap(self, end, timeout):
        self.end = integer(end, 0, self.clock())
        self.thread.join(timeout)
        require(not self.thread.is_alive() and not self.failed.is_set(), "sampler stop")
