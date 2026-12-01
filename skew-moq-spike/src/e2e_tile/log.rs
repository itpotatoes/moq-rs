//! e2e-log-1 row vocabulary and JSONL codec, not a logger or an engine.
use super::contract::{valid_sha256, Action, Arm, ControlRecord, Phase, Track, MAX_REQUEST_ID};
use anyhow::{ensure, Result};
use serde::{Deserialize, Serialize};

pub const LOG_SCHEMA: &str = "e2e-log-1";

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Endpoint { Receiver, Publisher }

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SubscriptionKey {
    pub track: Track,
    pub incarnation: u64,
    /// Null only for a locally attempted request before an allocator ID exists.
    pub request: Option<u64>,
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
pub struct TransactionMember {
    pub subscription: SubscriptionKey,
    pub first_retirement_deadline_us: Option<u64>,
    pub ready_object: Option<ObjectKey>,
}
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct MemberCut {
    pub subscription: SubscriptionKey, pub effective_us: u64,
    pub retirement_deadline_us: Option<u64>, pub outcome: MemberOutcome,
}
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RequestFact {
    pub subscription: SubscriptionKey, pub issued_us: u64, pub closed_us: Option<u64>,
}
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ActivationFact { pub control: ControlRecord, pub registered_us: u64, pub removed_us: Option<u64> }
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Demand { pub track: Track, pub bytes_including_header: u64 }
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
        /// References to the later packages' frozen policies, not defaults chosen here.
        simultaneous_event_order: String, incarnation_tie_rule: String,
        data_before_ctl_limit_bytes: u64, data_before_ctl_limit_objects: u64,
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
    RequestIssued { subscription: SubscriptionKey, transaction: Option<u64>, instance: u64, activation_deadline_us: u64 },
    RequestResult { subscription: SubscriptionKey, transaction: Option<u64>, instance: u64, outcome: RequestOutcome, code: Option<u64>, detail: String },
    ActivationReceived { control: ControlRecord, disposition: ActivationDisposition },
    ObligationCreated { object: ObjectKey, instance: u64, reference_us: u64, deadline_us: u64, bytes_including_header: u64, target_member: bool },
    ObjectCompletion {
        object: ObjectKey, bytes_including_header: u64, first_byte_us: Option<u64>, last_byte_us: Option<u64>,
        completed_us: u64, valid: bool, activation_known: bool,
    },
    UnsubscribeIssued { subscription: SubscriptionKey, transaction: Option<u64>, instance: u64, reason: String },
    Timeout { subscription: SubscriptionKey, transaction: Option<u64>, instance: u64, deadline_us: u64, reason: String },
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
    RequestAllocation { direction: Direction, request: Option<u64>, uses_including_setup: u64, exhausted: bool, purpose: String },
    Lifecycle { point: LifecyclePoint, effective_us: u64, identities: Vec<SubscriptionKey> },
    TaskJoin { task: String, forced: bool, outcome: JoinOutcome },
    LogGap { start_us: u64, end_us: u64, dropped_rows: u64, errors: u64, reason: String },
    Closing {
        rows_before_closing: u64, dropped_rows: u64, io_errors: u64, after_close: u64,
        measurement_errors: u64, complete_through_us: u64, producers_joined: bool, clean: bool,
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
    /// Occurrence time, integer CLOCK_MONOTONIC microseconds on the common host.
    pub t_us: u64,
    pub row: Row,
}
impl LogRecord {
    pub fn validate(&self) -> Result<()> {
        ensure!(self.schema == LOG_SCHEMA && !self.session.is_empty(), "unknown log schema or empty session");
        let receiver = matches!(self.row, Row::EpochDecision {..} | Row::ReceiverSnapshot {..} | Row::TransactionOpen {..}
            | Row::TransactionSupersede {..} | Row::TransactionClose {..} | Row::RequestIssued {..} | Row::RequestResult {..}
            | Row::ActivationReceived {..} | Row::ObligationCreated {..} | Row::ObjectCompletion {..} | Row::UnsubscribeIssued {..} | Row::Timeout {..});
        let both = matches!(self.row, Row::Opening {..} | Row::Closing {..} | Row::RequestAllocation {..} | Row::Lifecycle {..} | Row::TaskJoin {..} | Row::LogGap {..});
        ensure!(both || receiver == (self.endpoint == Endpoint::Receiver), "row belongs to other endpoint");
        match &self.row {
            Row::Opening { source_commit, catalogue_sha256, pose_sha256, max_request_id, clock, host_clock_id, simultaneous_event_order, incarnation_tie_rule, .. } => {
                ensure!(source_commit.len() == 40 && source_commit.bytes().all(|b| b.is_ascii_hexdigit()), "invalid source commit");
                ensure!(valid_sha256(catalogue_sha256) && valid_sha256(pose_sha256), "invalid content hashes");
                ensure!(*max_request_id == MAX_REQUEST_ID && clock == "CLOCK_MONOTONIC" && !host_clock_id.is_empty(), "wrong clock/request contract");
                ensure!(!simultaneous_event_order.is_empty() && !incarnation_tie_rule.is_empty(), "missing frozen policy reference");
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
            Row::FrameClockLateness { reference_us, production_start_us, late_us, over_5ms, .. } => {
                ensure!(*late_us == production_start_us.saturating_sub(*reference_us) && *over_5ms == (*late_us > 5000), "inconsistent lateness");
            }
            Row::ChargeBalance { admitted_bytes, released_bytes, outstanding_bytes, .. } =>
                ensure!(admitted_bytes.checked_sub(*released_bytes) == Some(*outstanding_bytes), "inconsistent charge balance"),
            Row::LogGap { start_us, end_us, .. } => ensure!(start_us <= end_us, "reversed log gap"),
            Row::Closing { dropped_rows, io_errors, after_close, measurement_errors, clean, producers_joined, .. } => {
                ensure!(!clean || (*dropped_rows == 0 && *io_errors == 0 && *after_close == 0 && *measurement_errors == 0 && *producers_joined), "false clean closing claim");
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
