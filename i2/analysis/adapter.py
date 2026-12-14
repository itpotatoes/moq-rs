"""Normalize independently replayed I2 opportunities to the I1 reference journal.

Never construct the I1 smoke plan or ingest a synthetic seal. W5 owns positive
attestation, C2 continuity, settlement, identity, and execution replay. The
absence of a W5 row does not remove a member or certify a negative observation.
"""
from copy import deepcopy
from dataclasses import dataclass

from i1.common import TIMELY, digest, encode, g, require, tick_size, u
from i1.journal import Evidence, Journal, Member, Picture
from i2 import schema as c
from i2.replay import Inputs, Replay, replay
from i2.replay.evidence import horizon_times, path

HORIZONS = ("deadline", "O", "D")


@dataclass(frozen=True)
class Projection:
    attempt: c.Attempt
    frames: str
    masks: str

    @classmethod
    def capture(cls, inputs):
        frames = [(sorted(f.sizes.items()), sorted(f.points.items())) for f in inputs.frames]
        return cls(inputs.attempt, digest(encode(frames)), digest(encode(inputs.truth)))

    @property
    def sha256(self):
        # The external manifest commits to this value, so exclude its own hash.
        return digest(encode([self.frames, self.masks]))


@dataclass
class BoundReplay(Replay):
    projection: Projection


def replay_bound(inputs, journals, *, projection_sha256):
    """Pin the W1 projection before W5 consumes it, even with no ReportSample."""
    snapshot = deepcopy(inputs)
    pin = Projection.capture(snapshot)
    require(pin.sha256 == projection_sha256, "manifest projection")
    result = replay(snapshot, journals)
    return BoundReplay(**vars(result), projection=pin)


def token(tier):
    return ("b" if tier % 2 else "e") + format((tier-1)//2, "x")


def due(key):
    return u(key.index) if key.media == "tick" else g(key.index)


def evidence(key, timeline, proofs, positives):
    """A later continuous inventory also excludes earlier hidden completions.

    Without continuity the earliest age can precede the first attested read.
    Feed that interval to I1 even when presence itself is certain.
    """
    data = Evidence()
    origin = timeline.t0_us + due(key)
    times = horizon_times(timeline, key)
    for rr, validation in positives:
        require(rr.work.logical == key and rr.complete_us >= origin and validation, "positive identity")
        data.receipts.append((rr.complete_us-origin, rr.complete.role, rr.complete.seq))
    data.receipts.sort()
    for h, limit in times.items():
        proof = proofs.get((key, h))
        if proof is None:
            continue
        require(proof.key == key and proof.horizon == h and proof.scope.through_us == limit
                and proof.scope.horizon == h and proof.scope.viewer == key.viewer
                and proof.scope.direction == path(key)[1], "proof scope")
        observed = [row for row in positives if row[0].complete_us <= limit]
        if proof.presence == "present":
            require(observed and (proof.receipt, proof.validation) in observed
                    and proof.receipt.complete_us == origin + data.receipts[0][0], "earliest attestation")
        elif proof.presence == "missing":
            require(not observed, "contradictory absence")
        if proof.coverage and proof.presence != "unknown":
            data.through = max(data.through, limit-origin)
    return data


def intent_at(replay, v, i, frame):
    expected, intent = replay.decisions.choices.get((v, i), (None, None))
    if not expected or not intent:
        return None
    version = intent.version
    require((version.run, version.viewer, version.picture) == (replay.trace.attempt.run, v, i)
            and intent.layers == expected.layers and intent.occupied == frame.occupied
            and intent.shadow_only == expected.shadow_only, "intent join")
    if intent.shadow_only:
        require(replay.trace.spec.arm in (c.Arm.RELAY, c.Arm.FRESH)
                and expected.site == "missed_J" and not intent.executed, "undated shadow")
    else:
        require(version.basis == "actual" and intent.decision is not None, "actual decision")
    return intent


@dataclass
class Ledger:
    inputs: Inputs
    replay: Replay
    journal: Journal
    keys: dict
    proofs: dict
    intents: dict
    ages: dict
    phase: int

    def limits(self, i):
        t = self.inputs.timeline
        return dict(deadline=g(i)+TIMELY, O=t.observation_us-t.t0_us, D=t.drain_us-t.t0_us)


def normalize(inputs: Inputs, replay: Replay, phase: int) -> Ledger:
    attempt, t = inputs.attempt, inputs.timeline
    require(attempt == replay.trace.attempt and t == replay.trace.time
            and inputs.branch == replay.wire.branch, "attempt or timeline")
    require(attempt.slot.fixture in (c.Fixture.COMPARISON, c.Fixture.CONCURRENT)
            and len(inputs.frames) == 420 and set(inputs.truth) == {0, 1, 2}
            and all(len(seq) == 420 for seq in inputs.truth.values()), "I2 score scope")
    require(type(phase) is int and 0 <= phase < 15 and
            phase == ((9, 11, 14, 6, 4, 1)[attempt.slot.block-1] if attempt.slot.block else 0), "phase")
    inputs = deepcopy(inputs)
    require(isinstance(replay, BoundReplay) and replay.projection == Projection.capture(inputs),
            "unbound replay projection")
    slot = attempt.slot.stable_id
    intents, pictures, ticks, keys = {}, [], [], {}
    expected = {}
    for i, frame in enumerate(inputs.frames):
        for v in (None, 0, 1, 2):
            if v is not None:
                intent = intents[v, i] = intent_at(replay, v, i, frame)
                selected = tuple(map(token, intent.layers)) if intent else None
                pic = Picture(v, i, frame.occupied, inputs.truth[v][i], selected)
                pictures.append(pic)
                expected[c.OpportunityKey(slot, v, "report", i)] = 32
            for x, size in frame.sizes.items():
                key = c.OpportunityKey(slot, v, "visual", i, x)
                expected[key] = size
                if v is not None:
                    keys[pic.member(token(x))] = key
            for j in range(3*i, 3*i+3):
                key = c.OpportunityKey(slot, v, "tick", j)
                expected[key] = tick_size(j)
                if v is not None:
                    ticks.append(Member(v, j, "a"))
                    keys[ticks[-1]] = key
    require(expected == replay.planned, "schedule inventory")
    journal = Journal(attempt.run, t.t0_us, pictures, ticks)
    proofs = {}
    for p in replay.proofs:
        k = p.key
        require(k in expected and p.horizon in HORIZONS and
                (k, p.horizon) not in proofs, "duplicate or foreign proof")
        if k.viewer is not None and k.media == "visual":
            intent = intents[k.viewer, k.index]
            require(p.version == (intent.version if intent else None), "proof version")
        proofs[k, p.horizon] = p
    ages = {}
    for key in expected:
        rows = replay.work.rx.positive.get(key, ())
        require(all(r.work.binding.session.run == attempt.run for r, _ in rows), "foreign receipt")
        ages[key] = evidence(key, t, proofs, rows)
    for member, key in keys.items():
        journal.members[member] = ages[key]
        if ages[key].duplicates:
            journal.faults.append(("duplicate", member))
    return Ledger(inputs, replay, journal, keys, proofs, intents, ages, phase)
