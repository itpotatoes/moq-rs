"""156-slot comparison runner over the W1 cursor. One authorized step per call.

The runner never loops. Each call spends one action-specific authorization,
checks the whole remaining series against the Q13 caps, reserves through the
cursor and runs the supplied attempt once. Veto halts and is recorded.
"""
from dataclasses import replace
from pathlib import Path

from i1.common import integer, require
from i2 import cursor, order, schema as c
from i2.capture.storage import Caps, Remaining, Storage
from . import authority

MIB = 1 << 20
# Q13 append, 2026-12-15 (student): setup 128 MiB, media 1.5 GiB, suite 512 MiB, common 256 MiB.
CAPS = Caps(setup=128*MIB, media=1536*MIB, suite=512*MIB, common=256*MIB)
CEILINGS = dict(slots=156, references=18, tries=468, scheduled_s=2184, readiness_s=62, total_s=2246)


def ceilings():
    slots = order.comparison()
    refs = sum(a.slot.arm == c.Arm.L1 for a in slots)
    require(len(slots) == CEILINGS["slots"] and refs == CEILINGS["references"]
            and 3*len(slots) == CEILINGS["tries"] and 14*len(slots) == CEILINGS["scheduled_s"]
            and CEILINGS["scheduled_s"]+CEILINGS["readiness_s"] == CEILINGS["total_s"] <= 2700, "ceilings")
    return dict(CEILINGS)


def remaining(state):
    """Starts left including the current slot (Q13): slots with 3, 2 or 1 starts."""
    left = len(order.comparison()) - state.index
    if state.stopped or left <= 0:
        return Remaining((0, 0, 0), 0, 0)
    n = integer(state.number, 1, 3)
    return Remaining((left-1+(n == 1), int(n == 2), int(n == 3)), 0, 0)


def size(path):
    return sum(p.lstat().st_size for p in Path(path).rglob("*") if not p.is_symlink() and p.is_file())


def release_check(storage, rest, host):
    """The interlock's resource readback: W4 quota with release=True, immediately
    before a possible publication, for exactly one attempt."""
    def check():
        return storage.quota(rest, *host(), release=True).as_dict()
    return check


class Runner:
    def __init__(self, series, caps=CAPS):
        require(type(series) is cursor.Series and type(caps) is Caps, "typed series")
        ceilings()
        self.series, self.caps = series, caps
        self.cursor = cursor.Cursor(series)
        self.root = Path(series.root)

    def common_used(self):
        return sum(size(p) if p.is_dir() else p.lstat().st_size
                   for p in self.root.iterdir() if p.name != "attempts")

    def inventory(self):
        state = self.cursor.status()
        inv = state.inventory()
        inv.update(ceilings=ceilings(), tries_left=CEILINGS["tries"]-inv["attempts"],
                   common_B=self.common_used(), vetoes=list(authority.vetoes(self.root)))
        require(inv["attempts"] <= CEILINGS["tries"] and inv["entered"] <= CEILINGS["slots"], "ceiling breach")
        return inv

    def veto(self, permission):
        """Record a manual veto in the locked attempt history. It grants nothing."""
        require(permission.veto is True and authority.vetoes(self.root), "recorded veto")
        return self.cursor.step(permission, lambda reservation: None)

    def step(self, permission, authorization_sha256, inputs_sha256, attempt, host):
        """attempt(reservation, storage, remaining) -> AttemptResult, called at most once."""
        require(not permission.veto and not authority.vetoes(self.root), "vetoed")
        auth = authority.consume(self.root, authorization_sha256, action="comparison_step",
                                 target=permission.slot_id, attempt=permission.number,
                                 series_id=self.series.stable_id, inputs_sha256=inputs_sha256)
        require(auth.review_sha256 == permission.review_sha256, "review binding")
        state = self.cursor.status(permission.previous)
        rest = remaining(state)
        storage = Storage(self.caps, common_used=min(self.common_used(), self.caps.common))
        storage.quota(rest, *host())

        def callback(reservation):
            out = attempt(reservation, storage, rest)
            require(type(out) is cursor.AttemptResult, "attempt result")
            cap = self.caps.media if out.disposition.entry != "no" else self.caps.setup
            used = size(reservation.context.directory)
            if used > cap:
                # Fail closed: an attempt over its cap is unsafe and stops the series.
                out = replace(out, safe=False, deviations=(*out.deviations, "storage_cap"))
            return out
        return self.cursor.step(permission, callback)
