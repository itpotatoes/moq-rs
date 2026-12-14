"""Deterministic, invented evidence only."""
from types import SimpleNamespace as NS
from collections import defaultdict
from i1.common import g
from i1.journal import Journal, Member, Picture
from i2 import schema as c
from i2.replay import Frame, Inputs
from i2.analysis.adapter import Projection, replay_bound
from i2.replay.choice import track, choose
from i2.replay.evidence import observation_scope, horizon_times
from i2.tests.replay.support import Events, RUN, T, binding
from i2.analysis.adapter import Ledger, token


def replay(inputs, journals):
    return replay_bound(inputs, journals, projection_sha256=Projection.capture(inputs).sha256)


def setup(arm=c.Arm.L1, i=15, v=0, selected=(1, 2), truth=7, tiles=(0, 4),
          shadow=False, decision_us=None):
    events = Events(arm)
    frame = Frame({2*k+j: 64 for k in tiles for j in (1, 2)}, dict.fromkeys(tiles, 1))
    dynamic = arm == c.Arm.SUB and v == 0
    inputs = Inputs(events.attempt, events.time, ("fixture",), (frame,)*420,
                    {x: (truth,)*420 for x in range(3)}, "AbsoluteStart" if dynamic else None)
    pic = Picture(v, i, frame.occupied, truth, tuple(map(token, selected)) if selected is not None else None)
    journal = Journal(RUN, T, [pic], [Member(v, j, "a") for j in range(i*3, i*3+3)])
    keys = {m: c.OpportunityKey(events.slot, v, "tick", m.index) if m.token == "a" else
            c.OpportunityKey(events.slot, v, "visual", i, int(m.token[1], 16)*2+
                             (1 if m.token[0] == "b" else 2)) for m in journal.members}
    intent = None
    if selected is not None:
        at = T+g(i)+1 if decision_us is None else decision_us
        intent = c.Intent(c.IntentVersion(RUN, v, i, 1, "no_anchor" if shadow else "actual"),
                          c.Ref("fixture", 1), None, None, None, frame.occupied, selected, "missing",
                          None if shadow else c.Order(at, 1, "viewer" if dynamic else "relay"),
                          not shadow and at <= T+g(i)+150000, shadow, selected if dynamic else None)
    work = NS(rx=NS(positive=defaultdict(list)), effective={}, admissions=defaultdict(list),
              polls=defaultdict(list), peaks={}, first_open={})
    wire = NS(installs={}, sub=dynamic, branch=inputs.branch, intervals={}, controls=defaultdict(list))
    replay = NS(trace=events.trace(), wire=wire, work=work, planned={k: 64 for k in keys.values()})
    ages = {k: journal.members[m] for m, k in keys.items()}
    for data in ages.values():
        data.through = 17000000
    return Ledger(inputs, replay, journal, keys, {}, {(v, i): intent}, ages, 14), pic


def physical(k, request=2):
    b = binding(request, track(k.tier))
    return c.PhysicalKey(k, b, 1, c.Location(k.index, 0))


def proof(k, t, h, receipt=None, *, cover=True, intent=None, reason=None):
    scope = observation_scope(k, h, horizon_times(t, k)[h])
    return c.Proof(k, h, "present" if receipt else "missing" if cover else "unknown",
                   receipt, c.Ref("fixture", 2) if receipt else None,
                   c.Ref("fixture", 3) if cover else None, scope,
                   intent.version if intent else None, bool(intent and intent.shadow_only),
                   (reason,) if reason else (), reason)


def reads(ledger, pic, **members):
    for name, age in members.items():
        ledger.journal.members[pic.member(name)].receipts = [(age, 1)]
