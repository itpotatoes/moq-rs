"""Adapter for W4's sealed per-peer carrier inventory. No packet identity
is inferred by subtraction from QUIC counters or arrival timestamps.
"""
from dataclasses import dataclass
from i1.common import digest, encode, integer, require
from i2 import schema as c
from .verify import verify_stage


@dataclass(frozen=True)
class Leg:
    # Separate directions. All counts are (UDP datagrams, payload B) after
    # GSO/GRO expansion including short segments. W4 retains the raw batches.
    sent: tuple
    pre_arm: tuple
    post_cut: tuple
    read: tuple
    unread: tuple
    losses: tuple
    armed: int
    cutoff: int
    eagain: bool
    truncated: int
    sealed: bool
    witness: c.Ref

    def reconcile(self):
        for pair in (self.sent, self.pre_arm, self.post_cut, self.read, self.unread, self.losses):
            n, b = pair
            require(integer(n) <= integer(b) <= 4096*n, "carrier units")
        require(self.losses == (0, 0) and integer(self.truncated) == 0, "socket fault")
        require(self.sealed is True and self.eagain is True and type(self.witness) is c.Ref
                and integer(self.armed) <= integer(self.cutoff), "unproved socket fence")
        for index in (0, 1):
            require(self.sent[index]-self.pre_arm[index]-self.post_cut[index] ==
                    self.read[index]+self.unread[index], "active leg residual")


def peers(pressure):
    # Directed socket tuples, including both proxy legs. No extra feedback leg.
    links = [(47800, 47805), (47805, 47802)]
    if not pressure:
        links += [(47800, p) for p in (47801, 47803, 47804)]
    return {pair for a, b in links for pair in ((a, b), (b, a))}


def reconcile(trace, legs):
    required = peers(trace.plan["profile"] == c.Profile.PRESSURE)
    require(set(legs) == required, "peer map")
    for key, leg in legs.items():
        leg.reconcile()
        if 47805 not in key and not leg.read[0]:
            trace.pending.append(("direct", key))
    for side, (source, dest) in enumerate(((47800, 47802), (47802, 47800))):
        inbound, outbound = legs[source, 47805], legs[47805, dest]
        totals = trace.totals[side]
        require(inbound.read == (totals["input"], totals["input_B"]) and inbound.unread == (0, 0)
                and outbound.sent == (totals["send"], totals["send_B"]), "proxy leg mismatch")
        require(inbound.armed <= trace.start and inbound.cutoff >= trace.end, "proxy input interval")
        if not totals["send"]:
            trace.pending.append(("proxy", side))
    return trace


def verify_media(path, attempt, timeline, pin, files, handoff, approved_sha256, legs, emit=None):
    """Pass only the independently reviewed handoff, matching W8 pins and W4 sealed legs."""
    profile = attempt.slot.profile
    event = c.Suite.loads(encode(handoff["event"]))
    require(event.status == "handoff" and event.stage is None and event.profile == profile
            and event.protocol_sha256 == pin and event.evidence_sha256 == handoff["outcome"]
            and timeline.fixture == attempt.slot.fixture and digest(encode(handoff)) == approved_sha256
            and handoff["version"] == "mv.i2.handoff.1" and handoff["binding"]["protocol"] == pin
            and handoff["service"] == next(s.as_dict() for s in c.SERVICES if s.profile == profile),
            "profile handoff")
    result = verify_stage(path, attempt, "media", pin, files, emit)
    require(timeline.launch_us <= result.trace.start < timeline.t0_us == result.trace.plan["t0"]
            and timeline.drain_us <= result.trace.end <= result.stopped <= timeline.drain_us+2_000_000,
            "media clock")
    return reconcile(result.trace, legs)
