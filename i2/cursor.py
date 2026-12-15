"""One externally permissioned comparison step. No launcher or default permission.

W8 owns the canonical series root, trusted head, approval verification, fresh
resources, setup audit and stop decision. A reservation is durable before the
callback. A crash, incomplete result or veto cannot cause another invocation.
"""
from contextlib import contextmanager
from dataclasses import dataclass, field
from functools import cache, lru_cache
import fcntl
import os
from pathlib import Path

from i1.common import digest, encode, require
from i2 import order, plan, schema as c

WHOLE_SLOT = c.Scope(None, None, None, None, None, ("slot",), True, None)
PUBLICATION_US = 18_500_000
MEDIA_START_US = 20_000_000


@cache
def _ids():
    return tuple(a.slot.stable_id for a in order.comparison())


@dataclass(frozen=True)
class Series(c.Model):
    root: str
    preflight_sha256: c.Hash
    build_sha256: c.Hash
    review_sha256: c.Hash
    order_sha256: c.Hash

    def check(self):
        path = Path(self.root)
        require(path.is_absolute() and str(path.resolve()) == self.root, "canonical root")
        require(self.order_sha256 == digest(encode(order.document())), "sealed order")


@dataclass(frozen=True)
class Permission(c.Model):
    series_id: c.Hash
    previous: c.Hash
    slot_id: c.Hash
    number: c.Positive
    run: c.Run
    launch_us: c.UInt
    review_sha256: c.Hash
    veto: bool


@dataclass(frozen=True)
class AttemptResult(c.Model):
    permission_id: c.Hash
    attempt: c.Attempt
    disposition: c.Disposition
    evidence_sha256: c.Hash
    safe: bool
    reaped: bool
    veto: bool
    withheld: bool
    zero_production: bool
    ordinary_setup: bool
    finished_us: c.UInt
    actual_media_us: c.UInt | None
    deviations: tuple[c.Tag, ...]
    protocol_terminal: c.Ref | None = None


@dataclass(frozen=True)
class Reservation:
    series: Series
    permission: Permission
    context: plan.Context


@dataclass
class State:
    head: str
    index: int = 0
    number: int = 1
    stopped: str | None = None
    pending: Permission | None = None
    finished_us: int | None = None
    used: set = field(default_factory=set)
    reviews: set = field(default_factory=set)
    attempted: list = field(default_factory=list)
    results: list = field(default_factory=list)

    @property
    def next_slot(self):
        if not self.stopped and not self.pending and self.index < len(_ids()):
            return order.comparison()[self.index].slot
        return None

    def inventory(self):
        started = {p.slot_id for p in self.attempted}
        entered = [o for o in self.results if o.disposition.entry == "yes"]
        times = [o.actual_media_us for o in self.results]
        return dict(attempts=len(self.attempted), entered=len(entered), attempted_s=14*len(self.attempted),
                    scheduled_s=14*len(_ids()), entered_s=14*len(entered),
                    actual_media_us=None if None in times or self.pending else sum(times),
                    unknown_entries=sum(o.disposition.entry == "unknown" for o in self.results)
                                    + int(self.pending is not None),
                    deviations=[(o.attempt.run, d) for o in self.results for d in o.deviations],
                    unstarted=[k for k in _ids() if k not in started], stopped=self.stopped,
                    complete=self.index == len(_ids()) and not self.stopped)

    def reserve(self, permission, series_id):
        p = permission
        require(self.next_slot is not None, "closed, exhausted or pending")
        require(p.series_id == series_id and p.previous == self.head, "stale permission")
        require(p.slot_id == _ids()[self.index] and p.number == self.number <= 3, "order or try")
        require(p.run not in self.used and p.review_sha256 not in self.reviews, "reused identity")
        require(self.finished_us is None or p.launch_us > self.finished_us, "overlap")
        self.head = _id(p)
        if p.veto:
            self.stopped = "veto"
            return
        self.used.add(p.run)
        self.reviews.add(p.review_sha256)
        self.attempted.append(p)
        self.pending = p

    def settle(self, outcome):
        p, a, d = self.pending, outcome.attempt, outcome.disposition
        require(p and outcome.permission_id == self.head and a.slot == order.comparison()[self.index].slot
                and a.run == p.run and a.number == p.number, "foreign result")
        self.pending = None
        self.head = _id(outcome)
        self.results.append(outcome)
        self.finished_us = outcome.finished_us
        if outcome.veto or not outcome.safe or not outcome.reaped:
            self.stopped = "veto_or_safety"
        elif d.treatment == "fault" or "FAULT" in (d.verdict, d.worst_attempt):
            self.stopped = "fault"
        elif d.scope != WHOLE_SLOT:
            self.stopped = "scoped_decision"
        elif outcome.finished_us < p.launch_us:
            self.stopped = "result_clock"
        elif d.entry == "unknown" or d.treatment != "verified":
            self.stopped = "unverified"
        elif d.entry == "no":
            proved = (d.l1 == "NA" and outcome.withheld and outcome.zero_production and outcome.ordinary_setup
                      and outcome.actual_media_us == 0 and not outcome.deviations)
            if "UNKNOWN" in (d.verdict, d.worst_attempt):
                self.stopped = "unverified"
            elif not proved:
                self.stopped = "unproved_setup"
            elif self.number == 3:
                exhausted = (d.verdict == d.worst_attempt == "SETUP_EXHAUSTED"
                             and d.next_action == "stop" and not d.permitted)
                self.stopped = "setup_exhausted" if exhausted else "unproved_setup"
            elif (d.permitted and d.next_action == "retry"
                  and d.verdict == d.worst_attempt == "SETUP_RETRY"):
                self.number += 1
            else:
                self.stopped = "unproved_setup"
        elif not d.permitted:
            self.stopped = "held"
        elif (outcome.finished_us < p.launch_us + PUBLICATION_US
              or (d.verdict == "CLEAN" and outcome.actual_media_us != 14_000_000)
              or (outcome.actual_media_us is not None and outcome.actual_media_us > 14_000_000)
              or (outcome.actual_media_us == 0 and not outcome.zero_production)
              or (d.verdict in ("OUTCOME", "UNKNOWN") and outcome.actual_media_us != 14_000_000 and
                  (outcome.protocol_terminal is None or outcome.protocol_terminal not in d.checks))
              or (outcome.actual_media_us and
                  outcome.finished_us < p.launch_us + MEDIA_START_US + outcome.actual_media_us)
              or (outcome.zero_production and (outcome.actual_media_us or d.verdict == "CLEAN" or d.l1 == "valid"))):
            self.stopped = "inconsistent_release"
        elif (d.next_action == "advance" and d.verdict in ("CLEAN", "OUTCOME", "UNKNOWN")
              and d.worst_attempt == d.verdict
              and not outcome.withheld and not outcome.ordinary_setup):
            # An isolated endpoint gap or a proved terminal before byte one consumes the entry.
            self.index += 1
            self.number = 1
        else:
            self.stopped = "no_post_entry_retry"


@lru_cache(maxsize=1024)
def _id(model):
    return model.stable_id


@lru_cache(maxsize=1024)
def _parse(raw):
    if raw.startswith(b"P "):
        return Permission.loads(raw[2:])
    require(raw.startswith(b"R "), "journal tag")
    return AttemptResult.loads(raw[2:])


def _heads(lines):
    previous = "0"*64
    for seq, line in enumerate(lines, 1):
        row = encode(dict(version="mv.i2.history.1", seq=seq, previous=previous, record=digest(line)))
        previous = digest(row)
        yield row


def check_heads(path, lines):
    """Independent append-only witness. A torn pair cannot authorize another step."""
    witness = path.with_suffix(".heads")
    require(witness.is_file() and not witness.is_symlink() and witness.stat().st_nlink == 1
            and witness.read_bytes() == b"".join(_heads(lines)), "history witness drift")


def initialize_heads(path):
    with path.with_suffix(".heads").open("xb") as f:
        f.write(next(_heads([path.read_bytes()])))
        f.flush()
        os.fsync(f.fileno())
    _sync(path.parent)
    _sync(path.parent.parent)


def append_pair(path, raw):
    # The owner already holds the ledger or cursor lock. Never repair a torn append.
    with path.open("rb") as f:
        lines = list(f)
    check_heads(path, lines)
    _append(path, raw)
    _append(path.with_suffix(".heads"), list(_heads([*lines, raw]))[-1])


def _append(path, raw):
    with os.fdopen(os.open(path, os.O_WRONLY | os.O_APPEND | os.O_NOFOLLOW), "ab") as f:
        require(f.write(raw) == len(raw), "short journal write")
        f.flush()
        os.fsync(f.fileno())


def _sync(directory):
    fd = os.open(directory, os.O_DIRECTORY | os.O_RDONLY)
    try:
        os.fsync(fd)
    finally:
        os.close(fd)


class Cursor:
    def __init__(self, series):
        require(type(series) is Series, "external series")
        self.series = series
        self.root = Path(series.root)
        self.journal = self.root/"history"
        self.runs = self.root/"attempts"
        self.identity = series.stable_id

    def initialize(self):
        """Explicit, exclusive creation only. A reopened cursor never calls this."""
        self.root.mkdir(mode=0o700)
        self.runs.mkdir(mode=0o700)
        with self.journal.open("xb") as f:
            f.write(self.series.dumps())
            f.flush()
            os.fsync(f.fileno())
        initialize_heads(self.journal)

    @contextmanager
    def _locked(self):
        require(self.root.resolve() == self.root and not self.journal.is_symlink()
                and not self.runs.is_symlink(), "series path")
        fd = os.open(self.root, os.O_DIRECTORY | os.O_RDONLY)
        try:
            fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
            state = State(self.identity)
            with self.journal.open("rb") as f:
                check_heads(self.journal, f)
                f.seek(0)
                require(f.readline() == self.series.dumps(), "series pin")
                for raw in f:
                    item = _parse(raw)
                    if type(item) is Permission:
                        state.reserve(item, self.identity)
                    else:
                        state.settle(item)
            with os.scandir(self.runs) as entries:
                dirs = {item.name if item.is_dir(follow_symlinks=False) else None for item in entries}
            require(dirs == state.used, "attempt directory discrepancy")
            yield state
        finally:
            os.close(fd)

    def status(self, trusted_head=None):
        with self._locked() as state:
            require(trusted_head is None or state.head == trusted_head, "history drift")
            return state

    def step(self, permission, callback, *, spend=None):
        """Call an inert or W8-supplied callback at most once. Never retry internally."""
        require(type(permission) is Permission and callable(callback), "external permission and callback")
        with self._locked() as state:
            slot = state.next_slot
            state.reserve(permission, self.identity)
            def intent():
                append_pair(self.journal, b"P " + permission.dumps())

            if spend is None:
                intent()
            else:
                spend(state, intent)
            if permission.veto:
                return state
            directory = self.runs/permission.run
            directory.mkdir(mode=0o700)
            _sync(self.runs)
            ctx = plan.Context(slot, permission.run, permission.launch_us, directory)
            outcome = callback(Reservation(self.series, permission, ctx))
            require(type(outcome) is AttemptResult, "external attempt result")
            state.settle(outcome)
            append_pair(self.journal, b"R " + outcome.dumps())
            return state
