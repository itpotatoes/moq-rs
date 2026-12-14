from collections import Counter
from i1.common import digest
from i2 import schema as c
from i2.replay import Trace, Journal

T = 20_000_000
RUN = "1234567890abcdef"
HASH = "d"*64


def attempt(arm=c.Arm.SUB):
    if arm is None:
        slot = c.Slot(c.Fixture.PRESSURE, None, c.Profile.PRESSURE, None, None)
    elif arm in ("life", "barrier"):
        slot = c.Slot(c.Fixture.LIFE_A if arm == "life" else c.Fixture.LIFE_B, c.Arm.L1, None, None, None)
    else:
        slot = c.Slot(c.Fixture.COMPARISON, arm, c.Profile.STEP, c.Speed.V2, 3)
    return c.Attempt(slot, 1, RUN, HASH)


class Events:
    def __init__(self, arm=c.Arm.SUB):
        self.attempt = attempt(arm)
        self.header = c.Header.for_attempt(self.attempt, "fixture")
        self.slot = self.header.slot_id
        end = T+(1 if arm in ("life", "barrier") else 4 if arm is None else 14)*1_000_000
        self.time = c.Timeline(self.header.fixture, 0, T, end+700000, end+3000000)
        self.rows = []

    def emit(self, r, at=None):
        producer = next(k for k, types in c.PRODUCERS.items() if type(r) in types)
        e = c.Event(self.header, len(self.rows)+1, at if at is not None else r.order.at_us, producer, r)
        self.rows.append(e)
        return c.Ref("fixture", e.seq)

    def journal(self):
        counts = Counter(e.record.kind for e in self.rows)
        n = len(self.rows)
        seal = c.Seal(self.header, n, n, tuple(c.KindCount(k, v, v) for k, v in counts.items()), (),
                      self.time.drain_us+1_000_000,
                      digest(self.header.dumps()+b"".join(e.compact() for e in self.rows)), "closed")
        return Journal(tuple(self.rows), seal, digest(seal.dumps()))

    def trace(self):
        return Trace(self.attempt, self.time, ("fixture",), {"fixture": self.journal()})


SESSION = c.Session(RUN, 1, 1, 2)


def binding(request=2, name="pc.t6.base", alias=66, session=SESSION):
    return c.Incarnation(session, "viewer_to_relay", "viewer_to_relay" if name.startswith("view.")
                         else "relay_to_viewer", request, alias, request+1, name)


def control(b, i, action, stage, order, start="AbsoluteStart", decision=None):
    sender = b.initiator
    if action in ("ok", "error", "done"):
        sender = "relay_to_viewer" if b.session.connection else "source_to_relay"
    seq = b.request + 1 + int(action in ("remove", "done"))
    reference = c.ControlRef(b.session, b.initiator, b.request, sender, seq)
    if b.track.startswith("view.") or i is None:
        return c.Control(b, None, decision, action, stage, order, 16, None,
                         None, None, None, None, None, reference)
    return c.Control(b, i, decision, action, stage, order, 16, None, start,
                     c.Location(i, 0) if start == "AbsoluteStart" else None, True, 128, "publisher", reference)
