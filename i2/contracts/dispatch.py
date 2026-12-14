"""Typed normalized W2 dispatch evidence and independent history references."""
from dataclasses import dataclass
from typing import Annotated, Literal

from i1.common import require
from .codec import Hash, Model, Positive, Record, Run, Tag, UInt
from .inputs import Mask, OpportunityKey, Picture, Schedule, Tier, Use, Viewer


@dataclass(frozen=True)
class Ref(Model):
    """Address within the enclosing run. Role identifies one journal, including its stage."""
    role: Tag
    seq: Positive


@dataclass(frozen=True)
class Order(Model):
    """Local linearization order. Sequence is independent of the journal."""
    at_us: UInt
    seq: Positive
    domain: Literal["viewer", "relay", "transport"]


@dataclass(frozen=True)
class IntentVersion(Model):
    run: Run
    viewer: Viewer
    picture: Picture
    version_seq: Positive
    basis: Literal["actual", "no_anchor", "local_shadow", "relay_shadow", "R_shadow", "F_shadow"]


@dataclass(frozen=True)
class Scheduled(Record):
    schedule: Schedule
    app_B: UInt
    occupied: Mask | None


@dataclass(frozen=True)
class Generation(Record):
    schedule: Schedule
    generated_us: UInt | None
    reason: Tag


@dataclass(frozen=True)
class CommitRef(Model):
    record: Ref
    index: Picture
    order: Order


@dataclass(frozen=True)
class ReportSample(Record):
    viewer: Viewer
    index: Picture
    mask: Mask
    generation: Ref
    valid: bool
    fifo: Literal["committed", "failed", "terminal"]


@dataclass(frozen=True)
class ReportCommit(Record):
    viewer: Viewer
    index: Picture
    mask: Mask
    generation: Ref
    receipt: Ref | None
    validation: Ref
    order: Order
    first: CommitRef | None

    def check(self):
        require(self.mask.bit_count() == 3, "report mask")
        require(self.order.domain == ("relay" if self.receipt else "viewer"), "commit endpoint")
        if self.first:
            require(self.first.index == self.index and self.first.order.domain == self.order.domain
                    and self.first.order.seq < self.order.seq, "first commit reference")


@dataclass(frozen=True)
class ReportFailure(Record):
    viewer: Viewer
    index: Picture
    stage: Literal["generate", "validation", "enqueue", "send", "read", "commit"]
    reason: Tag
    evidence: Ref | None


@dataclass(frozen=True)
class Anchor(Record):
    viewer: Viewer
    picture: Picture
    read: Ref
    validated: Ref
    order: Order

    def check(self):
        require(self.order.domain == "relay", "anchor domain")


@dataclass(frozen=True)
class History(Model):
    high_water_seq: UInt
    slice_sha256: Hash
    eligible_words: tuple[Annotated[int, 0, 2**32-1], ...]

    def check(self):
        require(len(self.eligible_words) == 14 and self.eligible_words[-1] < 16, "420-bit eligibility")


@dataclass(frozen=True)
class DecisionTrigger(Record):
    version: IntentVersion
    site: Literal["scheduled", "viewer_fifo", "anchor", "missed_J", "replay"]
    order: Order
    scheduled_us: UInt
    refresh: Picture
    cutoff: Use
    cutoff_us: UInt
    anchor: Ref | None
    history: History | None

    def check(self):
        require(self.refresh <= self.version.picture, "future refresh")
        require(self.cutoff != Use.F or self.anchor is not None, "F requires an anchor")
        require(self.cutoff == Use.IGNORE or self.history is not None, "missing history")
        require(self.site != "anchor" or self.anchor is not None, "missing anchor")
        require((self.site == "missed_J") == (self.version.basis == "no_anchor"), "no-anchor trigger")
        if self.site == "missed_J":
            require(self.anchor is None and self.cutoff is Use.RELAY, "dated shadow only")
        require(self.order.domain == ("viewer" if self.cutoff is Use.LOCAL else "relay"), "history domain")


@dataclass(frozen=True)
class Intent(Record):
    version: IntentVersion
    trigger: Ref
    candidate: CommitRef | None
    winner: CommitRef | None
    raw_mask: Mask | None
    occupied: Mask
    layers: tuple[Tier, ...]
    reason: Tag
    decision: Order | None
    executed: bool
    shadow_only: bool
    desired_names: tuple[Tier, ...] | None
    unreachable: tuple[Tier, ...] = ()

    def check(self):
        require(self.shadow_only == (self.version.basis == "no_anchor"), "shadow_only disagreement")
        if self.version.basis != "actual":
            require(not self.executed and self.decision is None, "shadow execution")
        if self.decision:
            require(self.decision.domain == ("viewer" if self.desired_names is not None else "relay"),
                    "decision endpoint")
        require(not self.executed or self.decision is not None, "execution needs decision")
        require(self.winner is None or self.winner == self.candidate, "winner reference")
        require(self.raw_mask is None or self.raw_mask.bit_count() == 3, "raw mask")
        for values in (self.layers, self.desired_names or (), self.unreachable):
            require(len(set(values)) == len(values), "duplicate tier")
        for tier in self.layers:
            require(self.occupied & (1 << ((tier-1)//2)), "vacant S")
            require(tier % 2 or tier-1 in self.layers, "enhancement dependency")
        if self.desired_names is not None:
            require(self.version.viewer == 0, "dynamic subscriptions only for v0")
            require(set(self.unreachable) == set(self.layers)-set(self.desired_names), "S minus T")
        else:
            require(not self.unreachable, "no T")


@dataclass(frozen=True)
class CatalogueCommit(Record):
    """C_i at relay for SUB v0. Has no private input."""
    picture: Picture
    scheduled_us: UInt
    occupied: Mask
    order: Order
    viewer: Literal[0] = 0

    def check(self):
        require(self.order.domain == "relay", "public commit domain")


@dataclass(frozen=True)
class GateInput(Record):
    key: OpportunityKey
    validation: Ref
    order: Order
    valid: bool

    def check(self):
        require(self.order.domain == "relay" and self.key.media == "visual"
                and self.key.viewer is not None, "visual gate domain")


@dataclass(frozen=True)
class Join(Record):
    viewer: Viewer
    picture: Picture
    anchor: Ref | None
    decision_or_catalogue: Ref | None
    state: Literal["pending", "activated", "missed_J", "cancelled"]
    order: Order
    bound_us: UInt

    def check(self):
        require(self.order.domain == "relay", "join domain")
        if self.state == "activated":
            require(self.anchor and self.decision_or_catalogue and self.order.at_us <= self.bound_us,
                    "activation prerequisites")
        if self.state == "missed_J":
            require(self.order.at_us > self.bound_us, "inclusive join")


@dataclass(frozen=True)
class Barrier(Record):
    opportunity: OpportunityKey
    signal: Literal["visible", "partial", "release_chunk", "open_before_prefix", "cancel_v1"]
