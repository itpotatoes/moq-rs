"""W3 identity and wire observations. Admission is distinct from raw acquisition."""
from dataclasses import dataclass
from typing import Annotated, Literal

from i1.common import require
from .codec import Hash, Model, Positive, Record, Run, Tag, UInt
from .dispatch import IntentVersion, Order, Ref
from .inputs import Connection, Direction, OpportunityKey, Picture, Tier

Start = Literal["AbsoluteStart", "LargestObject"]
Horizon = Literal["deadline", "O", "D", "settlement"]
Presence = Literal["present", "missing", "unknown"]


@dataclass(frozen=True)
class Session(Model):
    run: Run
    connection: Connection
    client_session: Positive
    relay_session: Positive


@dataclass(frozen=True)
class Location(Model):
    group: UInt
    object: UInt


@dataclass(frozen=True)
class Incarnation(Model):
    session: Session
    initiator: Direction
    data_direction: Direction
    request: UInt
    alias: UInt
    incarnation: Positive
    track: Tag

    def check(self):
        if self.session.connection == 0:
            require(self.initiator == "relay_to_source" and self.data_direction == "source_to_relay",
                    "upstream SUBSCRIBE")
        else:
            require(self.initiator == "viewer_to_relay" and
                    self.data_direction in ("viewer_to_relay", "relay_to_viewer"), "viewer binding")


@dataclass(frozen=True)
class PhysicalKey(Model):
    logical: OpportunityKey
    binding: Incarnation
    attempt_seq: Positive
    location: Location
    subgroup: Literal[0] = 0

    def check(self):
        k, b = self.logical, self.binding
        c = 0 if k.viewer is None else k.viewer + 1
        require(c == b.session.connection and k.media != "picture", "physical connection")
        if k.media == "visual":
            layer = "base" if k.tier % 2 else "enh"
            name = f"pc.t{(k.tier-1)//2}.{layer}"
            expected = Location(k.index, 0)
        else:
            name = "tick" if k.media == "tick" else f"view.v{k.viewer}"
            expected = Location(0, k.index)
        require(b.track == name and self.location == expected, "track or location")
        require((k.media == "report") == (b.data_direction == "viewer_to_relay"), "report direction")


@dataclass(frozen=True)
class RawStream(Model):
    session: Session
    direction: Direction
    stream: UInt


@dataclass(frozen=True)
class SessionReadback(Record):
    session: Session
    side: Literal["client", "relay"]
    local_max_request_id: UInt
    peer_max_request_id: UInt
    local_uni: UInt
    local_bidi: UInt
    peer_uni: UInt
    peer_bidi: UInt
    namespace_oks: UInt
    media_oks: UInt
    publish_oks: UInt
    live_bindings_sha256: Hash


@dataclass(frozen=True)
class ControlRef(Model):
    """One message across local stages and peer decode, even before allocation."""
    session: Session
    initiator: Direction
    request: UInt | None
    sender: Direction
    message_seq: Positive

    def check(self):
        directions = (("source_to_relay", "relay_to_source") if self.session.connection == 0
                      else ("viewer_to_relay", "relay_to_viewer"))
        require(self.initiator in directions and self.sender in directions, "control connection")


@dataclass(frozen=True)
class Control(Record):
    binding: Incarnation | None
    target: Picture | None
    decision: IntentVersion | None
    action: Literal["setup", "namespace", "publish", "requests_blocked", "add", "remove",
                    "ok", "error", "done", "cancel", "retire"]
    stage: Literal["allocate", "blocked", "enqueue", "enqueue_failed", "dequeue", "encoded",
                   "encode_failed", "decode", "response", "terminal", "tombstone"]
    order: Order
    wire_B: UInt
    wire: Ref | None
    start: Start | None
    requested: Location | None
    forward: bool | None
    subscriber_priority: Annotated[int, 0, 255] | None
    group_order: Tag | None
    reference: ControlRef

    def check(self):
        ref, binding = self.reference, self.binding
        require((ref.request is None) == (self.action == "setup"), "control request")
        if self.action == "namespace":
            require(ref.initiator == "source_to_relay" and ref.request == 0, "namespace request")
        if self.stage == "blocked" or self.action in ("setup", "requests_blocked"):
            require(binding is None, "unbound control")
        if binding:
            require((ref.session, ref.initiator, ref.request) ==
                    (binding.session, binding.initiator, binding.request), "control binding")


def _visual_high_water(h):
    require(h is None or (h.group < 420 and h.object == 0), "visual high water")


@dataclass(frozen=True)
class Publication(Record):
    """Serving-track order spans install, publication and fence. Empty means no location."""
    run: Run
    tier: Tier
    stage: Literal["ingress_registered", "empty_subgroup", "visible", "complete", "validated"]
    group: Picture
    location: Location | None
    high_water: Location | None
    track_seq: Positive
    order: Order

    def check(self):
        require(self.order.domain == "relay", "publication domain")
        _visual_high_water(self.high_water)
        require(self.location is None or self.location == Location(self.group, 0), "publication location")
        if self.stage == "empty_subgroup":
            require(self.location is None, "empty subgroup location")
        if self.stage == "visible":
            require(self.location and self.high_water and self.high_water.group >= self.group,
                    "visible high water")


@dataclass(frozen=True)
class Availability(Record):
    binding: Incarnation
    track_seq: Positive
    available: tuple[Picture, ...]
    skipped: tuple[Picture, ...]


@dataclass(frozen=True)
class Install(Record):
    binding: Incarnation
    target: Picture
    decoded: Ref
    start: Start
    high_water: Location | None
    lower: Location
    track_seq: Positive
    order: Order
    availability: Ref

    def check(self):
        require(self.order.domain == "relay", "install domain")
        _visual_high_water(self.high_water)
        expected = Location(self.target, 0)
        if self.start == "LargestObject":
            h = self.high_water
            expected = Location(0, 0) if h is None else Location(h.group, h.object+1)
        require(self.lower == expected, "frozen lower bound")


@dataclass(frozen=True)
class Fence(Record):
    binding: Incarnation
    cause: Literal["removal", "cancel", "terminal", "disconnect", "reset"]
    evidence: Ref
    order: Order
    track_seq: Positive
    exclusive: Literal[True] = True

    def check(self):
        require(self.order.domain == "relay", "fence domain")


@dataclass(frozen=True)
class GroupOffer(Record):
    binding: Incarnation
    group: Picture
    state: Literal["available", "skipped", "eligible", "offered"]
    reason: Tag
    order: Order


@dataclass(frozen=True)
class Admission(Record):
    work: PhysicalKey
    install: Ref | None
    join: Ref | None
    validation: Ref | None
    order: Order


@dataclass(frozen=True)
class Charge(Record):
    work: PhysicalKey
    resource: Tag
    charge_id: Positive
    action: Literal["acquire", "release"]
    bytes_B: UInt
    order: Order


@dataclass(frozen=True)
class Poll(Record):
    work: PhysicalKey
    stage: Literal["Open", "Prefix", "Framing", "Application", "Finish", "Reset"]
    stream: UInt | None
    start: Order
    end_us: UInt
    cursor_B: UInt
    offered_B: UInt
    accepted_B: UInt
    result: Literal["pending", "acquired", "progress", "finished", "cancelled", "reset", "error"]
    crosses_D: bool
    racing_B: UInt

    def check(self):
        require(self.start.at_us <= self.end_us and self.racing_B <= self.accepted_B <= self.offered_B,
                "poll span")
        if self.stage == "Open":
            require(self.accepted_B == 0 and (self.stream is not None) == (self.result == "acquired"),
                    "raw open identity")
        else:
            require(self.stream is not None, "write needs stream")


@dataclass(frozen=True)
class RawIO(Record):
    raw: RawStream
    io_seq: Positive
    action: Literal["accept", "prefix", "header", "payload", "read", "reset", "eof", "abort"]
    cursor_B: UInt
    length_B: UInt
    binding: Incarnation | None
    result: Tag


@dataclass(frozen=True)
class ReceiveComplete(Record):
    raw: RawStream
    location: Location
    last_read: Ref
    complete_us: UInt
    length_B: Positive


@dataclass(frozen=True)
class ReceiptRef(Model):
    work: PhysicalKey
    stream: UInt
    complete: Ref
    complete_us: UInt


@dataclass(frozen=True)
class Validation(Record):
    receipt: ReceiptRef
    valid: bool
    reason: Tag
    validated_us: UInt

    def check(self):
        require(self.validated_us >= self.receipt.complete_us, "validation before receipt")


@dataclass(frozen=True)
class AddResult(Record):
    binding: Incarnation
    target: Picture
    horizon: Horizon
    reachable: Presence
    offered: Presence
    opened: Presence
    current: Presence
    first_any: ReceiptRef | None
    first_useful: ReceiptRef | None
    useful_validation: Ref | None
    useful_intent: IntentVersion | None
    other_supplier: ReceiptRef | None
    censor: Literal["none", "no_group_left", "skipped", "rejected", "superseded",
                    "cancelled", "no_receipt", "unknown"]
    reason: Tag

    def check(self):
        for r in (self.first_any, self.first_useful):
            require(r is None or r.work.binding == self.binding, "wrong supplier")
        if self.other_supplier:
            other = self.other_supplier.work
            require(other.binding != self.binding and other.binding.session == self.binding.session
                    and other.binding.track == self.binding.track and other.logical.index == self.target,
                    "wrong other supplier")
        r, intent = self.first_useful, self.useful_intent
        require((r is not None) == (self.useful_validation is not None) == (intent is not None),
                "incomplete useful receipt proof")
        if r:
            require(self.first_any and self.first_any.complete_us <= r.complete_us, "earliest receipt")
            require(r.work.logical.index >= self.target and intent.picture == r.work.logical.index
                    and intent.viewer == r.work.logical.viewer and intent.run == self.binding.session.run
                    and intent.basis == "actual", "useful receipt scope")
