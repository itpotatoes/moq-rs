"""Case descriptions, exclusive allocation and capacity checks. No socket operations."""
from contextlib import contextmanager
from dataclasses import dataclass
import fcntl
import os
from pathlib import Path
import re
import shutil
import sys

from i1 import guard, pins
from i1.common import now, require
from i1.launch import immutable, load
from i2 import order, plan
from i2.capture.storage import Remaining
from i2.entry import live, readiness, series, timeline

from . import LABEL

RUNS = Path("/home/yjlee/Skew_offsync/runs")
DEFAULT = RUNS/"i2_rehearsal"
W1 = RUNS/"i2_ready/row3packet/w1_preflight"
INDEX = "bb0377aa3bc2b3a99224d377078b9952aa574a379cfd6265fbb83471f5cc7f11"
FLOOR = 400_000_000_000
CASES = {r.name: r.number for r in readiness.ROWS if r.slot}
CASES["comparison"] = 14
FIRST = order.comparison()[0].slot
# Allow time for inventory and handoff verification *before* the required spend lead.
LAUNCH_LEAD = live.COMPARISON_LEAD_US + 60_000_000
WINDOW = 3_600_000_000
# Both summaries and action diagnostics together. Separate from the series.
EXTRA = series.CAPS.common


def canonical(path):
    require(path.is_absolute() and path.anchor == "/" and ".." not in path.parts
            and not any(x.startswith("i2_series_") for x in path.parts), "unsafe path")
    # Stop before following even a dangling alias, including a linked ancestor.
    for part in (*reversed(path.parents), path):
        require(not part.is_symlink(), "symlink in path")
    require(path.resolve() == path, "canonical path required")
    return path


def check_base(base):
    canonical(base)
    require(base.parent.is_dir() and not base.is_relative_to(W1)
            and not base.is_relative_to(pins.REPO), "unsafe rehearsal base")
    if base.exists():
        require(base.is_dir(), "base is not a directory")
        require(not any(re.search("stop|veto|halt|abort|pause", f.name, re.I)
                        for f in base.iterdir()), "base stop or veto")
    # A scratch container must never be nested in an existing series.
    for parent in (base, *base.parents):
        require(not any(os.path.lexists(parent/n) for n in ("history.heads", "readiness/ledger",
                                                            "candidate/inventory.json")), "inside series")


@dataclass(frozen=True)
class Case:
    name: str
    base: Path
    tag: str

    @property
    def number(self):
        return CASES[self.name]

    @property
    def home(self):
        require(re.fullmatch("[a-zA-Z0-9_-]{1,64}", self.tag), "simple scratch tag required")
        return self.base/f"rehearsal-{self.name}-{self.tag}"

    @property
    def root(self):
        return self.home/"series"

    @property
    def seeded(self):
        return list(range(1, 3 if self.number == 4 else self.number))

    @property
    def rows(self):
        return [3, 4] if self.number == 4 else [self.number]

    @property
    def bound(self):
        # One try per row, including the preceding synthetic starts. Count each
        # media start at M (setup inclusive), and each suite at U. No retries.
        media = sum(slot(n) is not None and not udp(n) for n in self.seeded+self.rows)
        suites = sum(udp(n) for n in self.seeded+self.rows)
        return Remaining((0, 0, media), 0, suites).bound(series.CAPS) + EXTRA

    def actions(self):
        for n in self.rows:
            if n == 14:
                yield "comparison_step", FIRST.stable_id
            else:
                yield "udp_suite" if udp(n) else "readiness_row", f"row-{n}"
                yield "readiness_review", f"row-{n}"

    def check_new(self):
        check_base(self.base)
        require(self.home.parent == self.base and not os.path.lexists(self.home), "existing scratch path")

    def capacity(self):
        free = shutil.disk_usage(self.base if self.base.exists() else self.base.parent).free
        require(free >= FLOOR+self.bound, f"disk floor: {free} free, need {FLOOR+self.bound}")
        return free

    def describe(self):
        rows = []
        for n in self.rows:
            s = slot(n)
            if udp(n):
                wall = readiness.ROWS[n-1].wall_us
                detail = dict(stages=readiness.STAGES, wall_us=wall, work_us=wall-guard.REAP_US)
            else:
                d = timeline.deadlines(s, 1)
                detail = dict(roles=sorted(plan.topology(s)), duration_us=d.duration,
                              offsets_from_B_us={k: v-1 for k, v in d.absolute().items()})
            rows.append(dict(row=n if n < 14 else "first comparison", slot=s.as_dict(), **detail))
        return dict(label=LABEL, case=self.name, checkout=str(pins.REPO), python=sys.executable,
                    release=str(pins.REPO/"target/release"), root=str(self.root), w1=str(W1),
                    preflight_sha256=INDEX, offline=self.seeded, adoption=self.number == 14,
                    live=rows, actions=list(self.actions()), attempt=1, issuer="rehearsal",
                    entry="i2_run.py", grant_window_us=WINDOW, retries=0,
                    checks="exclusive lock, veto, inventory, W1, disk, ports before and after",
                    continuation="review only after eligible settlement, B only after Q11 PASS",
                    q11="chain + checker" if self.number == 4 else "checker" if self.number == 3 else None,
                    launch_lead_us=LAUNCH_LEAD if self.number == 14 else None,
                    ports=list(guard.PORTS), bound_B=self.bound, required_free_B=FLOOR+self.bound,
                    summaries=[str(self.home/("summary."+ext)) for ext in ("json", "md")])


def slot(number):
    return FIRST if number == 14 else readiness.ROWS[number-1].slot


def udp(number):
    return number != 14 and readiness.ROWS[number-1].kind == "udp"


@contextmanager
def single_case():
    # A single stable directory inode across *all* bases and worktrees.
    fd = os.open(RUNS, os.O_DIRECTORY | os.O_RDONLY | os.O_NOFOLLOW)
    try:
        fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
        yield fd
    finally:
        os.close(fd)


class Scratch:
    """Created once, never reopened from a caller-supplied root or marker."""
    def __init__(self, case):
        case.check_new()
        case.capacity()
        case.base.mkdir(mode=0o700, exist_ok=True)
        case.check_new()
        case.home.mkdir(mode=0o700)
        self.case = case
        self.home = case.home
        self.root = case.root
        self._stat = self.home.stat()
        self._series = None
        self._mark = dict(label=LABEL, root=str(self.root), created_us=now(), case=case.name)
        immutable(self.home/"REHEARSAL.json", self._mark)

    def check(self):
        check_base(self.case.base)
        self.check_identity()

    def check_identity(self):
        require(self.home == self.case.home and self.root == self.case.root
                and canonical(self.home) == self.home and os.path.samestat(self.home.stat(), self._stat)
                and load(self.home/"REHEARSAL.json") == self._mark, "scratch identity")
        if self._series is None:
            require(not os.path.lexists(self.root), "existing series")
        else:
            require(canonical(self.root) == self.root and os.path.samestat(self.root.stat(), self._series),
                    "scratch series changed")
            for name in ("authority", "readiness", "udp", "candidate", "freeze", "permissions", "reviews"):
                require(not (self.root/name).is_symlink(), "linked scratch directory")

    def initialize(self, identity):
        from i2 import cursor
        self.check()
        require(self._series is None and identity.root == str(self.root), "fresh scratch series")
        cursor.Cursor(identity).initialize()  # exclusive mkdir
        self._series = self.root.stat()
        self.check()
        immutable(self.root/"REHEARSAL.json", self._mark)
