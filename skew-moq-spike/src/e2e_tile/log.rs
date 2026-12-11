//! e2e-log-4 row vocabulary and JSONL codec, not a logger or an engine.
//! e2e-log-4 = e2e-log-3 plus exactly two row kinds, `optional_policy_binding`
//! (publisher only) and `socket_receipt` (both endpoints); no other row changed.
use super::contract::{valid_sha256, Action, Arm, ControlRecord, Phase, Track, MAX_REQUEST_ID};
use anyhow::{ensure, Result};
use serde::{Deserialize, Serialize};

pub const LOG_SCHEMA: &str = "e2e-log-4";
/// `binding_version` of the `optional_policy_binding` row.
pub const OPTIONAL_BINDING_VERSION: &str = "pa-fp-1";

/// Exact source-receipt binding for CLARIFICATION_4_engine_policies sections 1–4.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct EnginePolicies {
    pub id: String,
    pub receiver_event_order: Vec<String>,
    pub publisher_event_order: Vec<String>,
    pub within_class_order: String,
    pub epoch_order: Vec<String>,
    pub first_incarnation: u64,
    pub incarnation_scope: String,
    pub incarnation_order: String,
    pub eligible_incarnation_rule: String,
    pub buffer_scope: String,
    pub buffer_limit_objects: u64,
    pub buffer_apply_order: String,
    pub activation_timeout_us: u64,
    pub skipped_frame_rule: String,
    pub window_counts: String,
}
impl EnginePolicies {
    pub fn clarification4() -> Self {
        let list = |values: &[&str]| values.iter().map(|v| (*v).to_owned()).collect();
        Self {
            id: "e2e-engine-policies-1".into(),
            receiver_event_order: list(&["activation", "object_completion", "request_result", "activation_timeout", "transaction_deadline", "epoch"]),
            publisher_event_order: list(&["unsubscribe", "subscribe_activation", "production"]),
            within_class_order: "track_bytewise_then_incarnation_ascending".into(),
            epoch_order: list(&["pose_read", "maturity_evaluation", "decision", "requests"]),
            first_incarnation: 1,
            incarnation_scope: "per_track".into(),
            incarnation_order: "request_issue_order".into(),
            eligible_incarnation_rule: "latest_activation_then_largest_incarnation".into(),
            buffer_scope: "per_incarnation".into(),
            buffer_limit_objects: 64,
            buffer_apply_order: "original_arrival_order".into(),
            activation_timeout_us: 300_000,
            skipped_frame_rule: "issued_request_unresolved_at_maturity".into(),
            window_counts: "non_skipped_frames_only".into(),
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Endpoint { Receiver, Publisher }

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SubscriptionKey {
    pub track: Track,
    #[serde(deserialize_with = "super::contract::positive_incarnation", serialize_with = "super::contract::serialize_incarnation")]
    pub incarnation: u64,
    /// Null only for a locally attempted request before an allocator ID exists.
    #[serde(deserialize_with = "required_option")]
    pub request: Option<u64>,
}
fn required_option<'de, D: serde::Deserializer<'de>, T: Deserialize<'de>>(d: D) -> Result<Option<T>, D::Error> {
    Option::<T>::deserialize(d)
}
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ObjectKey { pub subscription: SubscriptionKey, pub phase: Phase, pub frame: u64 }

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Stage { Waiting, Admitted, Opening, Writing, AckWaiting, Closed }
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum RequestOutcome { Accepted, Refused, Error, LocalError }
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum WaitOutcome { Admitted, Expired, Cancelled, Error }
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum TransactionOutcome { Ready, Deadline, Superseded, FailedProbe, EmptyEntering, Stopped }
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum MemberOutcome { Retained, ReturnedActive, Unsubscribed, CancelledPending, StillEntering, StillLeaving }
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ActivationDisposition { Established, IgnoredClosed, BufferedUnknown }
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TransactionMember {
    pub subscription: SubscriptionKey,
    pub first_retirement_deadline_us: Option<u64>,
    pub ready_object: Option<ObjectKey>,
}
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct MemberCut {
    pub subscription: SubscriptionKey, pub effective_us: u64,
    pub retirement_deadline_us: Option<u64>, pub outcome: MemberOutcome,
}
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RequestFact {
    pub subscription: SubscriptionKey, pub issued_us: u64, pub closed_us: Option<u64>,
}
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ActivationFact { pub control: ControlRecord, pub registered_us: u64, pub removed_us: Option<u64> }
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Demand { pub track: Track, pub bytes_including_header: u64 }

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum BufferDisposition { Retained, Applied, Dropped, Overflow }
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum BufferReason { ActivationUnknown, ActivationReceived, ActivationTimeout, CapacityExceeded }
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum FrameOutcome { Success, Failure, Skipped }
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct FrameIdentity { pub phase: Phase, pub frame: u64 }
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct WindowEvidence {
    pub instance: u64,
    pub before: Vec<FrameIdentity>,
    pub after: Vec<FrameIdentity>,
    pub included: bool,
}
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "status", rename_all = "snake_case", deny_unknown_fields)]
pub enum Production { Produced { bytes_including_header: u64 }, Absent { reason: String } }
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Direction { ReceiverToPublisher, PublisherToReceiver }
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum LifecyclePoint { InitialIdentitiesEstablished, Warmup, RunStart, DecisionsStopped, ScoringFrozen, TransportReleased, Finalized }
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum JoinOutcome { Completed, CancelledAndJoined, Panicked, TimedOut, NotStarted }

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum Row {
    Opening {
        source_commit: String, catalogue_sha256: String, pose_sha256: String,
        t0_us: u64, arm: Arm, host_clock_id: String, clock: String,
        max_request_id: u64,
        policies: EnginePolicies,
    },
    EpochDecision {
        epoch: u64, effective_us: u64, rung: Action, instance: u64, target: Vec<Track>,
        pose_slot: usize, hold_us: u64, applied: bool, reason: String,
    },
    /// Explicit negative evidence; no request/selection may be inferred from a missing row.
    ReceiverSnapshot {
        phase: Phase, frame: u64, reference_us: u64, instance: u64,
        target: Vec<Track>, requests: Vec<RequestFact>, target_demand: Vec<Demand>,
        retiring_surplus: Vec<Demand>, complete: bool,
    },
    TransactionOpen {
        transaction: u64, instance: u64, decision_us: u64, deadline_us: u64,
        target: Vec<Track>, entering: Vec<TransactionMember>, leaving: Vec<TransactionMember>,
    },
    TransactionSupersede {
        transaction: u64, replacement: u64, instance: u64, effective_us: u64,
        entering: Vec<TransactionMember>, leaving: Vec<TransactionMember>, cuts: Vec<MemberCut>,
    },
    TransactionClose {
        transaction: u64, instance: u64, effective_us: u64, outcome: TransactionOutcome,
        entering: Vec<TransactionMember>, leaving: Vec<TransactionMember>, cuts: Vec<MemberCut>,
    },
    RequestIssued { subscription: SubscriptionKey, #[serde(deserialize_with = "required_option")] transaction: Option<u64>, instance: u64, activation_deadline_us: u64 },
    RequestResult { subscription: SubscriptionKey, #[serde(deserialize_with = "required_option")] transaction: Option<u64>, instance: u64, outcome: RequestOutcome, code: Option<u64>, detail: String },
    ActivationReceived { control: ControlRecord, disposition: ActivationDisposition },
    ObligationCreated { object: ObjectKey, instance: u64, reference_us: u64, deadline_us: u64, bytes_including_header: u64, target_member: bool },
    ObjectCompletion {
        object: ObjectKey, bytes_including_header: u64, first_byte_us: Option<u64>, last_byte_us: Option<u64>,
        completed_us: u64, valid: bool, activation_known: bool,
    },
    PreActivationBuffer {
        object: ObjectKey, disposition: BufferDisposition, reason: BufferReason,
        original_completed_us: u64, arrival_ordinal: u64,
        occupancy_before: u64, occupancy_after: u64, cumulative_overflow: u64,
        control_accounted: bool,
    },
    MatureFrameEvaluation {
        phase: Phase, frame: u64, instance: u64, reference_us: u64, evaluated_us: u64,
        outcome: FrameOutcome, unresolved_at_maturity: Vec<SubscriptionKey>,
        obligation_bytes: u64, timely_bytes: u64, window: WindowEvidence,
    },
    UnsubscribeIssued { subscription: SubscriptionKey, #[serde(deserialize_with = "required_option")] transaction: Option<u64>, instance: u64, reason: String },
    Timeout { subscription: SubscriptionKey, #[serde(deserialize_with = "required_option")] transaction: Option<u64>, instance: u64, deadline_us: u64, reason: String },
    SubscriptionObserved { subscription: SubscriptionKey },
    ActivationRegistered { control: ControlRecord, registered_us: u64, production_lock_order: u64 },
    UnsubscribeObserved { subscription: SubscriptionKey, removed_us: u64, production_lock_order: u64 },
    /// Full publisher registry census frozen at the nominal reference instant.
    PublisherSnapshot { phase: Phase, frame: u64, reference_us: u64, eligible: Vec<ActivationFact>, complete: bool, production_lock_order: u64 },
    Production { object: ObjectKey, reference_us: u64, expiry_us: Option<u64>, production: Production, production_lock_order: u64 },
    AdmissionWaitStart { object: ObjectKey, bytes_including_header: u64, charge_bytes: u64 },
    AdmissionWaitEnd { object: ObjectKey, outcome: WaitOutcome, charge_bytes: u64 },
    Expiry { object: ObjectKey, stage: Stage, expiry_us: u64, released_charge_bytes: u64 },
    Cancellation { object: ObjectKey, stage: Stage, released_charge_bytes: u64, retained_quic_bytes: Option<u64>, waiter_unregistered: bool },
    Reset { object: ObjectKey, stage: Stage, released_charge_bytes: u64, retained_quic_bytes: Option<u64>, outcome: String },
    HandoffCompleted { object: ObjectKey, bytes_including_header: u64 },
    StreamClose { object: ObjectKey, released_charge_bytes: u64, outcome: String },
    ChargeBalance { admitted_bytes: u64, released_bytes: u64, outstanding_bytes: u64, waiters: u64, streams: u64 },
    FrameClockLateness { phase: Phase, frame: u64, reference_us: u64, production_start_us: u64, late_us: u64, over_5ms: bool, haptic_tick: bool },
    RequestAllocation { direction: Direction, #[serde(deserialize_with = "required_option")] request: Option<u64>, uses_including_setup: u64, exhausted: bool, purpose: String },
    Lifecycle { point: LifecyclePoint, effective_us: u64, identities: Vec<SubscriptionKey> },
    TaskJoin { task: String, forced: bool, outcome: JoinOutcome },
    LogGap { start_us: u64, end_us: u64, dropped_rows: u64, errors: u64, reason: String },
    Closing {
        rows_before_closing: u64, dropped_rows: u64, io_errors: u64, after_close: u64,
        measurement_errors: u64, complete_through_us: u64, producers_joined: bool, clean: bool,
    },
    /// Publisher only, once (seq 2 of the binary's log): the pair (c, a) read
    /// back from the publication session after the bind, and whether each
    /// option was present on the command line.
    OptionalPolicyBinding {
        binding_version: String, optional_gate_bytes: u64, optional_expiry_age_us: u64,
        gate_explicit: bool, expiry_explicit: bool,
    },
    /// Both endpoints, once: raw getsockopt(SOL_SOCKET, SO_RCVBUF/SO_SNDBUF) of
    /// the endpoint's own UDP socket; null values exactly when `error` is set.
    SocketReceipt {
        role: Endpoint,
        #[serde(deserialize_with = "required_option")] so_rcvbuf_bytes: Option<u64>,
        #[serde(deserialize_with = "required_option")] so_sndbuf_bytes: Option<u64>,
        read_start_us: u64, read_end_us: u64, local_addr: String,
        #[serde(deserialize_with = "required_option")] error: Option<String>,
    },
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct LogRecord {
    pub schema: String,
    pub session: String,
    pub endpoint: Endpoint,
    /// Strictly increasing within this endpoint's file, starting at zero.
    pub seq: u64,
    /// Assigned by event processing before async log enqueue, independently of seq.
    pub processing_ordinal: u64,
    /// Occurrence time, integer CLOCK_MONOTONIC microseconds on the common host.
    pub t_us: u64,
    pub row: Row,
}
impl LogRecord {
    pub fn validate(&self) -> Result<()> {
        ensure!(self.schema == LOG_SCHEMA && !self.session.is_empty(), "unknown log schema or empty session");
        let receiver = matches!(self.row, Row::EpochDecision {..} | Row::ReceiverSnapshot {..} | Row::TransactionOpen {..}
            | Row::TransactionSupersede {..} | Row::TransactionClose {..} | Row::RequestIssued {..} | Row::RequestResult {..}
            | Row::ActivationReceived {..} | Row::ObligationCreated {..} | Row::ObjectCompletion {..} | Row::UnsubscribeIssued {..} | Row::Timeout {..}
            | Row::PreActivationBuffer {..} | Row::MatureFrameEvaluation {..});
        let both = matches!(self.row, Row::Opening {..} | Row::Closing {..} | Row::RequestAllocation {..} | Row::Lifecycle {..} | Row::TaskJoin {..} | Row::LogGap {..}
            | Row::SocketReceipt {..});
        ensure!(both || receiver == (self.endpoint == Endpoint::Receiver), "row belongs to other endpoint");
        match &self.row {
            Row::Opening { source_commit, catalogue_sha256, pose_sha256, max_request_id, clock, host_clock_id, policies, .. } => {
                ensure!(source_commit.len() == 40 && source_commit.bytes().all(|b| b.is_ascii_hexdigit()), "invalid source commit");
                ensure!(valid_sha256(catalogue_sha256) && valid_sha256(pose_sha256), "invalid content hashes");
                ensure!(*max_request_id == MAX_REQUEST_ID && clock == "CLOCK_MONOTONIC" && !host_clock_id.is_empty(), "wrong clock/request contract");
                ensure!(*policies == EnginePolicies::clarification4(), "policy binding differs from clarification 4");
            }
            Row::ActivationReceived { control, .. } | Row::ActivationRegistered { control, .. } => {
                control.validate()?; ensure!(control.session == self.session, "control session mismatch");
            }
            Row::PublisherSnapshot { eligible, .. } => {
                for activation in eligible {
                    activation.control.validate()?;
                    ensure!(activation.control.session == self.session, "snapshot control session mismatch");
                }
            }
            Row::EpochDecision { pose_slot, .. } => ensure!(*pose_slot < 1401, "invalid pose slot"),
            Row::ObjectCompletion { first_byte_us, last_byte_us, completed_us, bytes_including_header, .. } => {
                ensure!(*bytes_including_header >= 32 && *completed_us <= self.t_us, "invalid completion");
                ensure!(first_byte_us.zip(*last_byte_us).is_none_or(|(a,b)| a <= b), "reversed byte times");
                ensure!(first_byte_us.is_none_or(|a| a <= *completed_us) && last_byte_us.is_none_or(|a| a <= *completed_us), "byte time after completion");
            }
            Row::PreActivationBuffer { disposition, reason, original_completed_us, arrival_ordinal,
                occupancy_before, occupancy_after, cumulative_overflow, control_accounted, .. } => {
                ensure!(*original_completed_us <= self.t_us && *arrival_ordinal <= self.processing_ordinal,
                    "buffer event precedes original completion");
                ensure!(*occupancy_before <= 64 && *occupancy_after <= 64, "buffer bound exceeded");
                match disposition {
                    BufferDisposition::Retained => ensure!(*reason == BufferReason::ActivationUnknown &&
                        occupancy_before.checked_add(1) == Some(*occupancy_after) && !control_accounted, "invalid retention evidence"),
                    BufferDisposition::Applied => ensure!(*reason == BufferReason::ActivationReceived &&
                        occupancy_before.checked_sub(1) == Some(*occupancy_after) && *control_accounted, "invalid buffered application evidence"),
                    BufferDisposition::Dropped => ensure!(matches!(reason, BufferReason::ActivationTimeout | BufferReason::CapacityExceeded) &&
                        occupancy_before.checked_sub(1) == Some(*occupancy_after) && !control_accounted, "invalid buffer removal evidence"),
                    BufferDisposition::Overflow => ensure!(*reason == BufferReason::CapacityExceeded &&
                        *cumulative_overflow > 0 && !control_accounted, "invalid overflow evidence"),
                }
            }
            Row::MatureFrameEvaluation { phase, frame, instance, reference_us, evaluated_us, outcome, unresolved_at_maturity, obligation_bytes, timely_bytes, window } => {
                ensure!(reference_us.checked_add(100_000).is_some_and(|m| m <= *evaluated_us) && *evaluated_us <= self.t_us,
                    "evaluation before maturity or after row time");
                ensure!((*outcome == FrameOutcome::Skipped) == !unresolved_at_maturity.is_empty(), "skipped-frame rule violated");
                ensure!(timely_bytes <= obligation_bytes, "timely bytes exceed obligation bytes");
                for entries in [&window.before, &window.after] {
                    ensure!(entries.len() <= 15 && entries.iter().enumerate().all(|(i, e)| !entries[..i].contains(e)), "invalid window membership");
                }
                if *outcome == FrameOutcome::Skipped || *instance != window.instance {
                    ensure!(!window.included && window.before == window.after, "excluded frame changed window");
                }
                if window.included {
                    ensure!(window.after.contains(&FrameIdentity { phase: *phase, frame: *frame }), "included frame absent from window");
                }
            }
            Row::FrameClockLateness { reference_us, production_start_us, late_us, over_5ms, .. } => {
                ensure!(*late_us == production_start_us.saturating_sub(*reference_us) && *over_5ms == (*late_us > 5000), "inconsistent lateness");
            }
            Row::ChargeBalance { admitted_bytes, released_bytes, outstanding_bytes, .. } =>
                ensure!(admitted_bytes.checked_sub(*released_bytes) == Some(*outstanding_bytes), "inconsistent charge balance"),
            Row::LogGap { start_us, end_us, .. } => ensure!(start_us <= end_us, "reversed log gap"),
            Row::Closing { dropped_rows, io_errors, after_close, measurement_errors, clean, producers_joined, .. } => {
                ensure!(!clean || (*dropped_rows == 0 && *io_errors == 0 && *after_close == 0 && *measurement_errors == 0 && *producers_joined), "false clean closing claim");
            }
            Row::OptionalPolicyBinding { binding_version, optional_gate_bytes, optional_expiry_age_us, gate_explicit, expiry_explicit } => {
                ensure!(binding_version == OPTIONAL_BINDING_VERSION, "unknown optional binding version");
                ensure!(moq_transport::session::OptionalPolicy::new(*optional_gate_bytes, *optional_expiry_age_us).is_ok(),
                    "optional gate or expiry age not accepted");
                // An omitted option takes its default; an explicit default stays valid.
                ensure!(*gate_explicit || *optional_gate_bytes == moq_transport::session::PUBLICATION_LIMIT_BYTES,
                    "an omitted --optional-gate-bytes must carry the default 2000000");
                ensure!(*expiry_explicit || *optional_expiry_age_us == moq_transport::session::OPTIONAL_EXPIRY_AGE_US,
                    "an omitted --optional-expiry-age-us must carry the default 60000");
            }
            Row::SocketReceipt { role, so_rcvbuf_bytes, so_sndbuf_bytes, read_start_us, read_end_us, local_addr, error } => {
                ensure!(*role == self.endpoint, "socket receipt role differs from the log's endpoint");
                ensure!(read_start_us <= read_end_us && *read_end_us <= self.t_us, "invalid socket read bracket");
                ensure!(local_addr.parse::<std::net::SocketAddr>().is_ok(), "invalid socket local address");
                ensure!((so_rcvbuf_bytes.is_none() || so_sndbuf_bytes.is_none()) == error.is_some(), "socket receipt null/error mismatch");
                ensure!(error.as_ref().is_none_or(|e| !e.is_empty()), "empty socket receipt error");
            }
            _ => {}
        }
        Ok(())
    }
    pub fn to_json_line(&self) -> Result<String> { self.validate()?; Ok(serde_json::to_string(self)? + "\n") }
    pub fn from_json_line(line: &str) -> Result<Self> {
        let content = line.strip_suffix('\n').unwrap_or(line);
        ensure!(!content.contains(['\n', '\r']), "expected one JSON line");
        let record: Self = serde_json::from_str(content)?;
        record.validate()?;
        Ok(record)
    }
}
