"""Synthetic inputs for W8 tests. Temporary roots only, never a real series."""
from pathlib import Path
from types import MappingProxyType
import sys
from tempfile import mkdtemp

from i1.common import digest, encode
from i2 import order, plan, schema as c

PARTICIPANT = Path(__file__).resolve().with_name("participant.py")
RUN = "00000000000000a1"
LIFE = order.MEDIA_READINESS[0]
PRESSURE = order.MEDIA_READINESS[2]
FULL = order.MEDIA_READINESS[3]
SUB = order.MEDIA_READINESS[4]


class Clock:
    """Fake monotonic µs clock for in-process interlock tests."""
    def __init__(self, t):
        self.t = t

    def __call__(self):
        return self.t


def root():
    """A canonical temporary series root under TMPDIR. Never a real series."""
    path = Path(mkdtemp(prefix="w8-")).resolve()
    return path


def synthetic(behavior=None, series_root="/nonexistent"):
    """prepare(ctx, number) with per-role inert behaviour embedded in each projection."""
    behavior = behavior or {}

    def prepare(ctx, number):
        docs = {}
        for role in plan.topology(ctx.slot):
            docs[role+".json"] = encode(dict(role=role, run=ctx.run, slot=ctx.slot.dumps().decode(),
                                             behavior=behavior.get(role, {}), series_root=str(series_root)))
        docs["master.json"] = encode(dict(run=ctx.run, slot=ctx.slot.stable_id, number=number,
                                          launch_us=ctx.launch_us))
        attempt = c.Attempt(ctx.slot, number, ctx.run, digest(docs["master.json"]))
        return plan.Prepared(ctx, attempt, MappingProxyType(docs))
    return prepare


def command(role):
    return [sys.executable, "-I", "-B", str(PARTICIPANT)]


def quota():
    return dict(checked=True)
