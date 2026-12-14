"""Public W1A contract. See contracts/CONTRACT.md. No I2 runner or policy here."""
from dataclasses import dataclass, fields
from hashlib import sha256
from typing import Literal, get_args

from i1.common import decode, encode, require
from .contracts.codec import VERSION, Hash, Model, Positive, Run, Tag, UInt, document
from .contracts.inputs import (
    Arm, Attempt, BINDINGS, Binding, Definitions, Edge, Expectations, Fixture, HIGH_BPS,
    LOW_BPS, OpportunityKey, Profile, RULES, SERVICES, Schedule, Service, Slot, Speed,
    Timeline, Use, ViewerRule, WALKS, Walk, expectations,
)
from .contracts.dispatch import (
    Anchor, Barrier, CatalogueCommit, CommitRef, DecisionTrigger, Generation, History,
    GateInput, Intent, IntentVersion, Join, Order, Ref, ReportCommit, ReportFailure, ReportSample, Scheduled,
)
from .contracts.wire import (
    AddResult, Admission, Charge, Control, ControlRef, Fence, GroupOffer, Incarnation, Install,
    Location, PhysicalKey, Poll, Publication, RawIO, RawStream, ReceiptRef,
    Availability, ReceiveComplete, Session, SessionReadback, Validation,
)
from .contracts.evidence import (
    I1_EXTENDED, I1_REUSED, Check, CheckClass, Coverage, DCut, Datagram, Disposition,
    Entry, Exposure, Proof, Quota, RangeDelta, Result, Sample, Scope, Settlement,
    PollTiming, SourceRow, Storage, Suite, Timer, WriterExposure,
)

Producer = Literal["W1", "W2", "W3", "W4", "W5", "W6", "W7", "W8"]
Payload = (Scheduled | Generation | ReportCommit | ReportFailure | Anchor | DecisionTrigger |
           Intent | CatalogueCommit | Join | Barrier | Control | Publication | Install |
           Fence | GroupOffer | Admission | Charge | Poll | RawIO | ReceiveComplete |
           Validation | SourceRow | Coverage | RangeDelta | DCut | Settlement | WriterExposure |
           Sample | Storage | Quota | Check | Exposure | Entry | Disposition | Proof | AddResult |
           Result | Suite | Datagram | Timer | Availability | GateInput | ReportSample | SessionReadback)

PRODUCERS = {
    "W1": (Scheduled, Exposure),
    "W2": (Generation, ReportSample, ReportCommit, ReportFailure, Anchor, DecisionTrigger, Intent,
           CatalogueCommit, GateInput, Join, Admission, Charge, Validation, Barrier),
    "W3": (SessionReadback, Control, Publication, Availability, Install, Fence, GroupOffer, Admission, Charge, Poll,
           RawIO, ReceiveComplete, Validation),
    "W4": (SourceRow, RawIO, ReceiveComplete, Validation, Coverage, RangeDelta, DCut,
           Settlement, WriterExposure, Sample, Storage, Quota),
    "W5": (Check, Proof, Disposition, AddResult, DecisionTrigger, Intent),
    "W6": (Suite, Datagram, Timer, Sample, Storage, Check),
    "W7": (Result, Storage, Check),
    "W8": (Exposure, Entry, Quota, Storage, Sample),
}
RECORD_KINDS = tuple(t.__name__ for t in get_args(Payload))


@dataclass(frozen=True)
class Header(Model):
    run: Run
    role: Tag
    fixture: Fixture
    slot_id: Hash
    manifest_sha256: Hash
    version: Literal["mv.i2.1"] = VERSION
    record_version: Literal["mv.i2.records.2"] = "mv.i2.records.2"
    clock: Literal["CLOCK_MONOTONIC"] = "CLOCK_MONOTONIC"

    @classmethod
    def for_attempt(cls, attempt: Attempt, role: str):
        return cls(attempt.run, role, attempt.slot.fixture, attempt.slot.stable_id, attempt.manifest_sha256)


def _check_ids(header, value):
    if isinstance(value, Model):
        if hasattr(value, "run"):
            require(value.run == header.run, "foreign run")
        if isinstance(value, OpportunityKey):
            require(value.slot_id == header.slot_id, "foreign slot")
        for field in fields(value):
            _check_ids(header, getattr(value, field.name))
    elif type(value) is tuple:
        for member in value:
            _check_ids(header, member)


@dataclass(frozen=True)
class Event(Model):
    header: Header
    seq: Positive
    at_us: UInt
    producer: Producer
    record: Payload

    def check(self):
        r = self.record
        require(type(r) in PRODUCERS[self.producer], "unregistered producer")
        require(not isinstance(r, Barrier) or self.header.fixture is Fixture.LIFE_B, "B-only barrier")
        _check_ids(self.header, r)
        if hasattr(r, "order"):
            require(r.order.at_us == self.at_us, "linearization time")
        if isinstance(r, Intent) and r.decision:
            require(r.decision.at_us == self.at_us, "decision commit time")
        if isinstance(r, Generation) and r.generated_us is not None:
            require(r.generated_us == self.at_us, "generation time")
        if isinstance(r, ReceiveComplete):
            require(self.at_us == r.complete_us, "completion time")
        if isinstance(r, Validation):
            require(self.at_us == r.validated_us, "validation time")
        if isinstance(r, Poll):
            require(self.at_us == r.end_us, "poll end")
        if isinstance(r, Timer) and r.actual_us is not None:
            require(self.at_us == r.actual_us, "timer event time")

    def compact(self):
        """Canonical row for a journal with an immutable shared header."""
        row = self.record.as_dict()
        if isinstance(self.record, AddResult) and row["first_useful"] is not None:
            if row["first_useful"] == row["first_any"]:
                row["first_useful"] = "@first_any"
        return encode([self.seq, self.at_us, self.producer, row])

    def journal_row(self):
        """Check the native row budget before admission. Never truncate an export."""
        raw = self.compact()
        require(len(raw) <= 2048, "oversize journal row")
        return raw

    @classmethod
    def expand(cls, header: Header, raw: bytes):
        row = decode(raw)
        require(type(row) is list and len(row) == 4 and encode(row) == raw, "compact row")
        record = row[3]
        if type(record) is dict and record.get("kind") == "AddResult":
            if record.get("first_useful") == "@first_any":
                record["first_useful"] = record.get("first_any")
        event = cls.loads(encode(dict(header=header.as_dict(), seq=row[0], at_us=row[1],
                                      producer=row[2], record=record)))
        require(event.compact() == raw, "noncanonical compact row")
        return event


@dataclass(frozen=True)
class LossRange(Model):
    first_seq: Positive
    last_seq: Positive
    earliest_us: UInt | None
    latest_us: UInt | None
    scope: Scope
    cause: Tag

    def check(self):
        require(self.first_seq <= self.last_seq, "reversed loss range")
        require(self.earliest_us is None or self.latest_us is None or self.earliest_us <= self.latest_us,
                "reversed loss time")


@dataclass(frozen=True)
class KindCount(Model):
    kind: Tag
    attempted: UInt
    persisted: UInt

    def check(self):
        require(self.kind in (*RECORD_KINDS, "schema_error") and self.persisted <= self.attempted,
                "kind counts")


@dataclass(frozen=True)
class Seal(Model):
    header: Header
    attempted: UInt
    persisted: UInt
    counts: tuple[KindCount, ...]
    losses: tuple[LossRange, ...]
    through_us: UInt
    journal_sha256: Hash
    status: Literal["closed", "reset", "drain_stop", "failed"]

    def check(self):
        require(len(set(c.kind for c in self.counts)) == len(self.counts)
                and sum(c.attempted for c in self.counts) == self.attempted
                and sum(c.persisted for c in self.counts) == self.persisted, "seal counts")
        last = lost = 0
        for gap in self.losses:
            require(last < gap.first_seq <= gap.last_seq <= self.attempted, "loss order")
            last = gap.last_seq
            lost += last - gap.first_seq + 1
        require(self.persisted + lost == self.attempted, "unexplained losses")
        require(not lost or self.status == "failed", "loss requires failed seal")

    def verify(self, rows):
        """Check even a failed journal's surviving rows. Return True only for intact framing."""
        expected = {c.kind: c.persisted for c in self.counts}
        digest = sha256(self.header.dumps())
        gaps = iter(self.losses)
        gap = next(gaps, None)
        seq = 1
        for event in rows:
            while gap and gap.first_seq == seq:
                seq = gap.last_seq + 1
                gap = next(gaps, None)
            require(event.header == self.header and event.seq == seq, "journal sequence")
            require(event.at_us <= self.through_us, "event after seal")
            kind = event.record.kind
            require(expected.get(kind, 0) > 0, "unexpected persisted kind")
            expected[kind] -= 1
            digest.update(event.compact())
            seq += 1
        require(not any(expected.values()) and digest.hexdigest() == self.journal_sha256,
                "missing rows or wrong journal digest")
        return self.status != "failed"


def json_schema():
    return document(Event, Seal, Definitions, Slot, Attempt, Timeline, Schedule,
                    OpportunityKey, PhysicalKey, IntentVersion, Header)
