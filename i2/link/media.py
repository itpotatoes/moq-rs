"""Adapter for W4's sealed per-peer carrier inventory. No packet identity
is inferred by subtraction from QUIC counters or arrival timestamps.
"""
from dataclasses import dataclass
from pathlib import Path
import re
from i1.common import digest, encode, integer, require
from i2 import schema as c
from .suite import Grant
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
    # W4-validated serializations of ambiguous proxy sends only.
    crossings: tuple = ()  # (proxy id, arm ordinal, send ordinal, cut ordinal, independent Ref)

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


def outbound_interval(trace, side, leg):
    """Replay W4's two acknowledged counter cuts against ordered send intervals."""
    first, last = leg.pre_arm[0], leg.sent[0]-leg.post_cut[0]
    partitions = {"pre_arm": leg.pre_arm, "post_cut": leg.post_cut,
                  "active": tuple(a+b for a, b in zip(leg.read, leg.unread))}
    actual = {key: [0, 0] for key in partitions}
    orders = {}
    fences = None
    for packet, arm, send, cut, ref in leg.crossings:
        require(integer(packet, 1) not in orders and type(ref) is c.Ref and ref != leg.witness,
                "independent cut order")
        require(integer(arm, 1) < integer(cut, 1) and integer(send, 1) not in (arm, cut)
                and fences in (None, (arm, cut)), "inconsistent cut ordinals")
        fences = (arm, cut)
        orders[packet] = send
    prior = 0
    def classify(t):
        return 0 if t < leg.armed else 1 if t < leg.cutoff else 2
    sends = (row for row in trace.sent if row[1] == side)
    for i, (end, _, packet, size, _, start) in enumerate(sends):
        scope = "pre_arm" if i < first else "active" if i < last else "post_cut"
        expected = ("pre_arm", "active", "post_cut").index(scope)
        require(classify(start) <= expected <= classify(end)
                and (scope != "active" or leg.armed < leg.cutoff), "outbound interval")
        if classify(start) != classify(end):
            if packet in orders:
                arm, cut = fences
                seq = orders.pop(packet)
                position = 0 if seq < arm else 1 if seq < cut else 2
                require(prior < seq and position == expected, "contradictory cut order")
                prior = seq
            else:
                trace.pending.append(("cut order", side, packet))
        actual[scope][0] += 1
        actual[scope][1] += size
    require(not orders and all(tuple(actual[k]) == v for k, v in partitions.items()),
            "outbound partition totals")
    if not leg.read[0]:
        trace.pending.append(("no active reception", side))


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
        outbound_interval(trace, side, outbound)
        if not totals["send"]:
            trace.pending.append(("proxy", side))
    return trace


def verify_media(path, attempt, timeline, pin, files, handoff, approved_sha256, legs, emit=None):
    """Pass only the independently reviewed handoff, matching W8 pins and W4 sealed legs."""
    profile = attempt.slot.profile
    require(set(handoff) == {"version", "binding", "outcome", "review", "service", "event"}
            and re.fullmatch("[a-f0-9]{64}", handoff["review"]), "handoff review")
    event = c.Suite.loads(encode(handoff["event"]))
    binding = handoff["binding"]
    require(set(binding) == {"root", "attempt", "protocol", "permission", "previous", "start",
                             "deadline", "preflight"}, "handoff fields")
    udp = c.Attempt.loads(encode(binding["attempt"]))
    grant = Grant(Path(binding["root"]), udp, binding["protocol"], binding["permission"],
                  binding["previous"], binding["start"])
    require(encode(grant.binding()) == encode(binding) and udp.number == event.suite_try
            and udp.slot.profile == profile and udp.run != attempt.run, "handoff attempt")
    require(event.status == "handoff" and event.stage is None and event.profile == profile
            and event.protocol_sha256 == pin and event.evidence_sha256 == handoff["outcome"]
            and timeline.fixture == attempt.slot.fixture and digest(encode(handoff)) == approved_sha256
            and handoff["version"] == "mv.i2.handoff.2" and handoff["binding"]["protocol"] == pin
            and handoff["service"] == next(s.as_dict() for s in c.SERVICES if s.profile == profile),
            "profile handoff")
    result = verify_stage(path, attempt, "media", pin, files, emit)
    require(timeline.launch_us <= result.trace.start < timeline.t0_us == result.trace.plan["t0"]
            and timeline.drain_us <= result.trace.end <= result.stopped <= timeline.drain_us+2_000_000,
            "media clock")
    return reconcile(result.trace, legs)
