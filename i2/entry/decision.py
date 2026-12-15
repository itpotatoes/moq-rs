"""Attempt-local release decision shared with native participants (mv.i2.w8fix.wire.1)."""
from contextlib import contextmanager
import fcntl
import os
import stat
import time

from i1.common import decode, encode, integer, now, require
from i1.launch import sync
from i1.records import Recorder

VERSION = "mv.i2.decision.1"
BASENAME = "decision.lock"
SOURCES = {"launcher", "guard", "shared", "relay", "v0", "v1", "v2", "proxy"}


def create(directory):
    with (directory/BASENAME).open("xb") as f:
        os.fchmod(f.fileno(), 0o600)
        os.fsync(f.fileno())
    sync(directory)


def check(fd, path):
    st = os.fstat(fd)
    require(stat.S_ISREG(st.st_mode) and stat.S_IMODE(st.st_mode) == 0o600 and st.st_nlink == 1
            and os.path.samestat(st, path.lstat()), "invalid decision channel")


def history(raw, run):
    rows = []
    for line in raw.splitlines(keepends=True):
        x = decode(line)
        require(type(x) is dict and set(x) == {"version", "order", "run", "state", "source", "at"}
                and len(line) <= 512 and encode(x) == line and x["version"] == VERSION and x["run"] == run
                and integer(x["order"], 1, 2) == len(rows)+1 and x["source"] in SOURCES
                and (x["state"] == "INHIBITED" or
                     (not rows and x["state"] == "PUBLISHED" and x["source"] == "launcher"))
                and (not rows or rows[-1]["state"] == "PUBLISHED")
                and integer(x["at"]) >= (rows[-1]["at"] if rows else 0), "decision history")
        rows.append(x)
    return rows


@contextmanager
def turn(directory, run):
    """New open description on each turn. No inherited flock or slow sync under lock."""
    path = directory/BASENAME
    fd = os.open(path, os.O_RDWR | os.O_APPEND | os.O_NOFOLLOW | os.O_NONBLOCK)
    try:
        check(fd, path)
        deadline = now()+25_000
        while True:
            try:
                fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
                break
            except BlockingIOError:
                if now() >= deadline:
                    os.fchmod(fd, 0)
                    raise
                time.sleep(.0001)
        try:
            check(fd, path)
            rows = history(os.pread(fd, 1025, 0), run)

            def append(state, source, at):
                line = encode(dict(version=VERSION, run=run, at=at, order=len(rows)+1, source=source, state=state))
                try:
                    require(len(line) <= 512 and os.write(fd, line) == len(line), "decision write")
                except BaseException:
                    os.fchmod(fd, 0)
                    raise

            yield rows, append
        finally:
            fcntl.flock(fd, fcntl.LOCK_UN)
    finally:
        os.close(fd)


def flush(directory):
    with (directory/BASENAME).open("rb") as f:
        check(f.fileno(), directory/BASENAME)
        os.fsync(f.fileno())


def inhibit(directory, run, source, clock=now):
    with turn(directory, run) as (rows, append):
        if not rows or rows[-1]["state"] == "PUBLISHED":
            append("INHIBITED", source, clock())
    flush(directory)


class LauncherLog(Recorder):
    """Trip at the two sticky assignments inside Recorder.put and _consume."""
    def __init__(self, path, run, clock=now, **options):
        self._clock = clock
        self._run = run
        self._directory = path.parent
        self._tripped = False
        self._recording = False
        self._interrupt = None
        super().__init__(path, run, "launcher", **options)

    def interrupt(self, stop):
        # Guard inhibition already precedes its signal. Do not unwind between
        # Recorder's sequence allocation and queue admission (or sticky loss).
        if not self._recording:
            raise stop
        self._interrupt = stop

    def put(self, *args, **kwargs):
        self._recording = True
        try:
            return super().put(*args, **kwargs)
        finally:
            self._recording = False
            if self._interrupt is not None:
                stop, self._interrupt = self._interrupt, None
                raise stop

    def __setattr__(self, name, value):
        if name in ("first_loss", "error") and value is not None and not self._tripped:
            self._tripped = True
            try:
                inhibit(self._directory, self._run, "launcher", self._clock)
            except (OSError, ValueError):
                # Keep Recorder's own error and prefix even on channel failure.
                self._decision_error = True
        super().__setattr__(name, value)
