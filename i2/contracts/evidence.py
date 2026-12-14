"""Capture, link, proof and result records. Values are evidence, never authority."""
from dataclasses import dataclass
from enum import StrEnum
from typing import Literal

from i1.common import require
from .codec import Hash, Model, Positive, Record, Tag, UInt
from .dispatch import IntentVersion, Order, Ref
from .inputs import Connection, Direction, OpportunityKey, Profile, Viewer
from .wire import Horizon, PhysicalKey, Presence, ReceiptRef, Session

# Scope is the native I1 role, launcher and proxy journals. Focused adjudication
# fixtures live under a distinct manifest and are never promoted to native facts.
I1_REUSED = tuple("""
picture_generation tick_generation control_priority priority control_offer control_progress
input_span control_eof io_start io_end io_stopped io_join child_terminal task_start task_end
owner_join observer_join skipped_samples quinn_branch connection_end production_end quiescent
usage exit watchdog stop
""".split())
I1_EXTENDED = tuple("""
bootstrap ready armed setup setup_withheld interlock_failure revoke connection limits allocate refused
control bind declared report_sample report report_suffix snapshot gate_input gate_failed validated
visible join_state clone_state charge balance gate_poll disconnect generator offer open open_cancel
writer_cancel poll poll_totals handoff fin reset stopped partial_reset abandon raw_accept
prefix_read lookup header payload receipt attestation rx_terminal rx_end rx_aborted receiver_inventory
producer_close drained join retire fence lease pending_range writer_interval stats socket_arm
socket_counts socket_fence settlement_end begin spawn publish sample wake datagram
""".split())


@dataclass(frozen=True)
class SourceRow(Record):
    """Lossless reference to original bytes. A bridge, never a substitute for new facts."""
    source_version: Literal["mv.i1.records.1"]
    native_kind: Literal[*I1_REUSED, *I1_EXTENDED]
    shard_sha256: Hash
    role: Tag
    seq: Positive
    row_sha256: Hash


@dataclass(frozen=True)
class Coverage(Record):
    session: Session
    endpoint: Tag
    horizon: Horizon
    from_us: UInt
    through_us: UInt
    attempted: UInt
    persisted: UInt
    raw_inventory: Hash
    object_inventory: Hash
    validations: Hash
    irreversible_terminal: Ref | None
    settled: Ref | None
    clock_verified: bool
    contiguous: bool
    no_future_ingress: bool

    def check(self):
        require(self.from_us <= self.through_us and self.persisted <= self.attempted, "coverage span")
        require(not self.contiguous or self.persisted == self.attempted, "false continuity")


@dataclass(frozen=True)
class RangeDelta(Record):
    work: PhysicalKey
    order: Order
    stream: UInt | None
    start_B: UInt
    end_B: UInt
    action: Literal["offer", "accept", "abandon", "unsent", "send", "retry", "ack", "reset", "dispose"]
    poll: Ref | None

    def check(self):
        require(self.start_B < self.end_B and self.order.domain == "transport", "byte delta")


@dataclass(frozen=True)
class DCut(Record):
    session: Session
    direction: Direction
    media: Literal["tick", "report", "visual"]
    drain_us: UInt
    method: Literal["sequenced_deltas", "synchronized_cut", "unknown"]
    last_seq: UInt | None
    ranges_sha256: Hash | None
    offered_B: UInt | None
    accepted_B: UInt | None
    outstanding_B: UInt | None
    abandoned_B: UInt | None
    distinct_unsent_retry_B: UInt | None
    crossing_polls: tuple[Ref, ...]

    def check(self):
        if self.method != "unknown":
            require(None not in (self.last_seq, self.offered_B, self.accepted_B, self.outstanding_B,
                                 self.abandoned_B, self.distinct_unsent_retry_B), "incomplete D cut")
            require(self.ranges_sha256 and self.offered_B ==
                    self.accepted_B + self.outstanding_B + self.abandoned_B, "D conservation")
            require(self.distinct_unsent_retry_B <= self.accepted_B, "D distinct pending bytes")


@dataclass(frozen=True)
class Settlement(Record):
    session: Session
    direction: Direction
    cuts: tuple[Ref, ...]
    after_D_sha256: Hash | None
    transport_disposal: Ref | None
    terminal_fence: Ref | None
    socket_fence: Ref | None
    proxy_drain: Ref | None
    producer_close: Ref | None
    child_joins: Ref | None
    releases: Ref | None
    live_tasks: UInt | None
    live_bindings: UInt | None
    live_writers: UInt | None
    live_permits: UInt | None
    live_leases: UInt | None


@dataclass(frozen=True)
class WriterExposure(Record):
    session: Session
    direction: Direction
    media: Literal["tick", "report", "visual"]
    start_us: UInt
    end_us: UInt
    live: bool
    blocked: bool
    application_poll: Ref | None
    accepted_B: UInt
    continuous: bool

    def check(self):
        require(self.start_us <= self.end_us, "exposure interval")


@dataclass(frozen=True)
class Sample(Record):
    series: Literal["host", "safety", "transport", "writer", "socket", "resource"]
    scheduled_us: UInt
    connection: Connection | None
    valid: bool
    inventory_sha256: Hash
    evidence: Ref | None


@dataclass(frozen=True)
class Storage(Record):
    category: Literal["launcher", "guard", "proxy", "failed_stage", "private_archive", "export",
                      "common", "journal", "seal", "input", "score", "other"]
    artifact: Tag
    growth_B: UInt
    total_B: UInt
    sha256: Hash
    previous_sha256: Hash | None

    def check(self):
        require(self.growth_B <= self.total_B, "artifact growth")


@dataclass(frozen=True)
class Quota(Record):
    inventory_sha256: Hash
    attempt_used_B: UInt
    common_used_B: UInt
    common_limit_B: UInt
    remaining_series_B: UInt
    reserve_B: Positive
    free_B: UInt
    available_memory_B: UInt
    rss_B: UInt
    attempt_limit_B: Literal[12884901888] = 12 << 30
    launch_free_min_B: Literal[13958643712] = 13 << 30
    memory_min_B: Literal[4294967296] = 4 << 30
    rss_limit_B: Literal[4294967296] = 4 << 30


Stage = Literal["light", "saturated", "preload", "peak", "media"]
LinkDirection = Literal["down", "up"]


@dataclass(frozen=True)
class Suite(Record):
    profile: Profile
    suite_try: Literal[1, 2]
    stage: Stage | None
    status: Literal["preflight", "reserved", "unstarted", "started", "failed", "passed", "handoff"]
    protocol_sha256: Hash
    evidence_sha256: Hash | None


@dataclass(frozen=True)
class Datagram(Record):
    profile: Profile
    stage: Stage
    direction: LinkDirection
    packet_seq: Positive
    action: Literal["tx", "input", "queued", "drop", "debit", "propagate", "send", "rx", "unread"]
    bytes_B: Positive
    before_B: UInt
    after_B: UInt
    credit_units: UInt | None
    eligible_us: UInt | None
    due_us: UInt | None
    proxy_seq: Positive | None

    def check(self):
        require((self.proxy_seq is None) == (self.action in ("tx", "rx")), "proxy order")


@dataclass(frozen=True)
class PollTiming(Model):
    """The decision's proxy sequence is the poll ID. Preserve the actual syscall input."""
    decision_seq: Positive
    decision_us: UInt
    pre_poll_us: UInt
    timeout_us: UInt | None
    cause: Literal["expired", "input_ready", "interrupted", "error", "recheck"]


@dataclass(frozen=True)
class Timer(Record):
    profile: Profile
    stage: Stage
    direction: LinkDirection
    action: Literal["wake", "interruption", "eligibility", "propagation", "edge", "housekeeping"]
    exercise: Literal["active", "idle", "NA", "missing"]
    requested_us: UInt
    actual_us: UInt | None
    rate_bps: Positive | None
    backlog_B: UInt
    proxy_seq: Positive | None = None
    poll: PollTiming | None = None

    def check(self):
        p = self.poll
        if self.actual_us is None:
            require(self.exercise in ("missing", "NA") and p is None, "missing timer observation")
            return
        require(self.proxy_seq is not None, "timer order")
        require((p is not None) == (self.action in ("wake", "interruption")), "poll evidence")
        if p:
            require(p.decision_seq < self.proxy_seq, "poll order")
            require(p.decision_us <= p.pre_poll_us <= self.actual_us, "poll clocks")
            require((p.cause == "interrupted") == (self.action == "interruption"), "interrupt cause")
            remaining = self.requested_us - p.pre_poll_us
            if remaining <= 0:
                require(p.cause == "recheck" and p.timeout_us is None, "sleep when due")
            else:
                require(p.cause != "recheck" and p.timeout_us == remaining, "programmed timeout")
            require(p.cause != "expired" or self.actual_us >= self.requested_us, "early expiration")

    @property
    def slip_us(self):
        if self.poll and self.poll.cause == "expired":
            return self.actual_us - self.requested_us
        return None


class CheckClass(StrEnum):
    SAFETY = "safety_stop"
    ENGINEERING = "engineering_acceptance"
    TREATMENT = "treatment_validity"
    ENDPOINT = "endpoint_availability"


@dataclass(frozen=True)
class Scope(Model):
    direction: Direction | None
    viewer: Viewer | None
    start_us: UInt | None
    through_us: UInt | None
    horizon: Horizon | None
    dependents: tuple[Tag, ...]
    shared: bool
    final_boundary: Ref | None

    def check(self):
        require(self.start_us is None or self.through_us is None or self.start_us <= self.through_us,
                "scope interval")
        require(self.dependents, "unscoped result")


@dataclass(frozen=True)
class Check(Record):
    hook_id: Tag
    check_class: CheckClass
    witness: Tag
    input_or_action: Tag
    scope: Scope
    status: Literal["verified", "fault", "pending", "unknown", "NA"]
    evidence: tuple[Ref, ...]
    next_action: Tag

    @classmethod
    def from_hook(cls, hook, status, evidence):
        """W1 fragments use stable IDs for actions and keep prose in reason."""
        d = hook["dependency"]
        require(d["input_or_action"] == hook["id"], "action tag")
        require(d["interval"] in ("attempt", "preflight", "series", "through_D"), "hook interval")
        viewer = {"all": None, "v0": 0, "v1": 1, "v2": 2}[d["viewer"]]
        scope = Scope(None if d["direction"] == "all" else d["direction"], viewer, None, None,
                      "D" if d["interval"] == "through_D" else None, tuple(d["dependents"]), True, None)
        return cls(hook["id"], CheckClass(d["check_class"]), d["witness"], d["input_or_action"],
                   scope, status, evidence, d["next_action"])


@dataclass(frozen=True)
class Exposure(Record):
    input_sha256: Hash
    actor: Tag
    i1_live: Literal["yes", "no", "unknown"]
    i1_disclosure: Literal["yes", "no", "unknown"]
    possible_release: bool
    production: Literal["yes", "no", "unknown"]
    interference: Literal["yes", "no", "unknown"]
    evidence: tuple[Ref, ...]


@dataclass(frozen=True)
class Entry(Record):
    action: Literal["authorize", "veto", "launch_intent", "spawn", "never_started", "withhold",
                    "revoke", "stage", "publish", "observe", "zero_production", "reap", "terminal"]
    participant: Tag
    generation: UInt
    permission_sha256: Hash | None
    evidence: tuple[Ref, ...]


Verdict = Literal["FAULT", "UNKNOWN", "SETUP_RETRY", "SETUP_EXHAUSTED", "OUTCOME", "CLEAN"]


@dataclass(frozen=True)
class Disposition(Record):
    scope: Scope
    checks: tuple[Ref, ...]
    entry: Literal["yes", "no", "unknown"]
    treatment: Literal["verified", "fault", "unknown"]
    l1: Literal["valid", "absent", "invalid", "unknown", "NA"]
    diagnostic_gaps: tuple[Tag, ...]
    required_exercises: tuple[Tag, ...]
    completed_exercises: tuple[Tag, ...]
    verdict: Verdict
    worst_attempt: Verdict
    next_action: Tag
    permitted: bool


@dataclass(frozen=True)
class Proof(Record):
    key: OpportunityKey
    horizon: Horizon
    presence: Presence
    receipt: ReceiptRef | None
    validation: Ref | None
    coverage: Ref | None
    scope: Scope
    version: IntentVersion | None
    shadow_only: bool
    flags: tuple[Tag, ...]
    first_obstruction: Literal["selection", "wire_reachability", "ingress", "join", "admission",
                               "transport", "late_receipt", "absent_anchor", "late_anchor",
                               "signed_gap", "unknown"] | None

    def check(self):
        if self.version is not None:
            picture = self.key.index // 3 if self.key.media == "tick" else self.key.index
            require(self.key.viewer == self.version.viewer and picture == self.version.picture,
                    "intent scope")
        require(self.shadow_only == (self.version is not None and self.version.basis == "no_anchor"),
                "shadow proof")
        require(not self.shadow_only or self.first_obstruction != "selection", "shadow attribution")
        if self.presence == "present":
            require(self.receipt and self.receipt.work.logical == self.key and self.validation,
                    "unbound receipt proof")
        if self.presence == "missing":
            require(self.coverage and self.receipt is None, "absence proof reference")


@dataclass(frozen=True)
class Result(Record):
    report: Literal["score", "cost", "pair", "interaction", "balance", "diagnostic"]
    scope: Scope
    inputs_sha256: Hash
    result_sha256: Hash
    scorer_sha256: Hash
    prior_result_sha256: Hash | None
    correction_review_sha256: Hash | None

    def check(self):
        require((self.prior_result_sha256 is None) == (self.correction_review_sha256 is None),
                "reviewed scoring-only correction")
