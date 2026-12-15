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


class Ledger:
    """Stand-in for a W4 Storage that admits every native reservation and
    records it. The real W4 Storage refuses these budgets before release
    (setup cap S); see test_supervisor.Budget."""
    def __init__(self):
        self.reserved = []

    def reserve_native(self, artifact, n):
        self.reserved.append((artifact, n))


def authorize(series, number=1, action=None, target=None, slot=None):
    """Record and spend one synthetic action-specific authorization in a
    temporary series root, naming `slot`'s readiness row (default lifecycle A)
    or, for a comparison slot, its stable ID. Returns its digest."""
    from i2.entry import authority, readiness
    slot = slot or LIFE
    if target is None:
        rows = [r.number for r in readiness.ROWS if r.kind == "media" and r.slot == slot]
        target = f"row-{rows[0]}" if rows else slot.stable_id
    action = action or ("readiness_row" if target.startswith("row-") else "comparison_step")
    issued = len(list((series/"authority").glob("*.json"))) if (series/"authority").is_dir() else 0
    a = authority.Authorization(action, "aa"*32, target, number, "ee"*32, "bb"*32, "student", issued, 2**63)
    sha = authority.record(series, a)
    authority.consume(series, sha, action=action, target=target, attempt=number, series_id="aa"*32,
                      inputs_sha256="ee"*32)
    return sha


def bound(series, number=1, slot=None, **kw):
    """Keyword arguments binding a fresh test attempt to a spent authorization
    and a reservation ledger. Arguments a revision of live.attempt does not
    accept are left out, so the same test runs against the pre-fix revision."""
    import inspect
    from i2.entry import live
    accepted = inspect.signature(live.attempt).parameters
    out = dict(storage=Ledger(), authorization=authorize(series, number, slot=slot))
    out.update(kw)
    return {k: v for k, v in out.items() if k in accepted}


def command(role):
    return [sys.executable, "-I", "-B", str(PARTICIPANT)]


def quota():
    return dict(checked=True)


def handoff(profile, outcome="1", suite_try=1, review="e", **changes):
    """A complete synthetic W6 `mv.i2.handoff.2` document of `profile`, in the
    shape `i2.link.suite.handoff` writes and `i2_proxy` accepts (temporary
    roots only; no suite ran). `changes` replace top-level fields."""
    profile = c.Profile(str(profile))
    protocol = "f"*64
    binding = dict(root="/nonexistent/udp", attempt=dict(run="0"*16), protocol=protocol, permission="a"*64,
                   previous=None, start=1, deadline=45_000_001, preflight=[])
    doc = dict(version="mv.i2.handoff.2", binding=binding, outcome=outcome*64, review=review*64,
               service=next(x.as_dict() for x in c.SERVICES if x.profile == profile),
               event=c.Suite(profile, suite_try, None, "handoff", protocol, outcome*64).as_dict())
    doc.update(changes)
    return encode(doc)

