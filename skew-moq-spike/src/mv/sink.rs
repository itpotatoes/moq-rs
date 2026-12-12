//! Plain sink for stage 2a runs (R8): subscribes to the four tracks through
//! the default relay with an AbsoluteStart(0,0) filter and no declaration,
//! and logs per-object completion with the first step's capture code. The
//! retained-byte cap is the exact ledger size of each key, with the
//! largest planned size of the track as the hard maximum (no 50,000 B cap).
//!
//! Carried requirements, sink part (`cutb/CARRIED_REQUIREMENTS.md`):
//! - CR1. Every task (the relay session and one reader per track) stamps its
//!   own end inside the task, under a guard that also stamps a panic or an
//!   abort. Results are kept in bounded memory through the local stop and the
//!   join; a stop-observed end is told apart from an own end; a session end
//!   is never excused; the earliest fault is kept and named in the footer.
//! - CR2. The transport reports every audited stream's end explicitly (opt-in
//!   `explicit_stream_ends`). A receipt's terminal is `end` only for a
//!   confirmed FIN; a malformed or truncated suffix, a truncated object and
//!   any reset before stop are faults. This bed requests no delivery timeout.
//! - CR3. The stream guard exists from acceptance; the track of a pre-object
//!   end is frozen at binding and reconciled by serial before writing.
//! - CR4. Capture storage (a reserved slot of the receipt queue) is claimed
//!   per planned key before its group is read; out-of-plan keys and fault
//!   rows have their own bounds with dropped counts; rows are counted only
//!   after a successful write and a failed write ends the file's use; every
//!   accepted stream is cross-checked against the rows before the footer;
//!   concurrent stream tasks are bounded and an excess is refused, never
//!   waited for. The plain sink arms no marker.
//! - CR5. The first observation is kept on repeats; a refused object is
//!   discarded to its stream's end (bounded) and does not end observation of
//!   its track; a failing group never ends its track.
//!
//! localhost, unshaped — wiring check, not a result.
use super::{
    plan::{hash, Kind, TRACKS},
    receive::{Capture, Cutoff, Receipt},
    until, Common, Log,
};
use crate::{now_us, pack_header, HAPTIC_TIER_FULL, HDR, TRACK_HAPTIC, TRACK_PC};
use anyhow::{bail, ensure, Context, Result};
use clap::Parser;
use moq_transport::{
    coding::{KeyValuePairs, Location, TrackName, TrackNamespace},
    message::{FilterType, SubscriptionFilter},
    serve::{ServeError, SubgroupReader, Track, TrackReader, TrackReaderMode},
    session::{Session, StreamReport, SubgroupAudit, Subscribe, Subscriber, WireEnd, AUDIT_DISCARD_LIMIT},
};
use serde::Deserialize;
use serde_json::{json, Value};
use std::{
    collections::{BTreeMap, BTreeSet},
    io::Write,
    path::PathBuf,
    sync::{atomic::{AtomicU64, AtomicUsize, Ordering}, Arc, Mutex, MutexGuard},
};
use tokio::{
    sync::{mpsc, watch},
    task::JoinSet,
};

#[derive(Parser, Debug)]
pub struct Sink {
    #[command(flatten)]
    common: Common,
    #[arg(long)]
    sink: u8,
    /// The publisher's ledger: one row per planned key with its exact size.
    #[arg(long)]
    ledger: PathBuf,
    /// Output file name inside the run directory (create-only).
    #[arg(long)]
    out: String,
    /// Read horizon relative to t0 (µs).
    #[arg(long)]
    horizon_rel_us: u64,
    /// SUBSCRIBE deadline relative to t0 (negative: before t0).
    #[arg(long, allow_negative_numbers = true)]
    subscribe_deadline_rel_us: i64,
    #[arg(long)]
    live_sha256: Option<String>,
}

#[derive(Deserialize)]
pub(super) struct Row {
    kind: Kind,
    index: u32,
    group: u64,
    ref_us: u64,
    pub(super) bytes: u32,
    pub(super) payload_sha256: String,
    pub(super) pts_us: u64,
    event_id: u32,
}

impl Row {
    pub(super) fn header(&self) -> [u8; HDR] {
        let (track, tier) = match self.kind {
            Kind::Tick => (TRACK_HAPTIC, HAPTIC_TIER_FULL),
            Kind::Pc0 => (TRACK_PC, 0),
            Kind::Pc1 => (TRACK_PC, 1),
            Kind::Pc2 => (TRACK_PC, 2),
        };
        pack_header(track, tier, self.index, self.pts_us, self.event_id, self.ref_us, self.bytes - HDR as u32)
    }
}

/// Out-of-plan keys whose receipts are stored; later ones are dropped and counted.
const OOP_CAP: usize = 16;
/// Fault rows kept; later ones are dropped and counted (the count stays exact).
const FAULT_CAP: usize = 256;
/// Each task set is joined within this bound after its stop, then aborted and
/// collected within the same bound again.
const DRAIN_BOUND_US: u64 = 2_000_000;
const EMPTY_MEANING: &str =
    "ended before its first subgroup; legitimate only if the publisher exposed nothing on this track";

fn lock<T>(m: &Mutex<T>) -> MutexGuard<'_, T> {
    m.lock().unwrap_or_else(|p| p.into_inner())
}

fn fault_cap() -> usize {
    #[cfg(test)]
    {
        let cap = test_hooks::FAULT_CAP.load(Ordering::SeqCst);
        if cap > 0 {
            return cap;
        }
    }
    FAULT_CAP
}

/// Twice the stream credit this endpoint grants: a run within its own credit
/// cannot reach it, and an excess is refused as a fault (CR4).
fn stream_task_bound(limits: &Value) -> usize {
    #[cfg(test)]
    {
        let bound = test_hooks::STREAM_TASK_BOUND.load(Ordering::SeqCst);
        if bound > 0 {
            return bound;
        }
    }
    let uni = limits["initial_max_streams_uni"].as_u64().unwrap_or(100).max(1);
    2 * uni as usize
}

/// Every fault: an exact count, the earliest by its own stamp, and rows in
/// bounded storage with a dropped count (CR1, CR4).
struct Faults {
    count: u64,
    first: Option<(u64, String)>,
    rows: Vec<Value>,
    cap: usize,
    dropped: u64,
}

impl Faults {
    fn new(cap: usize) -> Self {
        Self { count: 0, first: None, rows: Vec::new(), cap, dropped: 0 }
    }

    fn note(&mut self, t_us: u64, what: impl Into<String>) {
        self.count += 1;
        if self.first.as_ref().is_none_or(|(t, _)| t_us < *t) {
            self.first = Some((t_us, what.into()));
        }
    }

    fn row(&mut self, t_us: u64, what: impl Into<String>, row: Value) {
        self.note(t_us, what);
        if self.rows.len() < self.cap {
            self.rows.push(row);
        } else {
            self.dropped += 1;
        }
    }
}

type SharedFaults = Arc<Mutex<Faults>>;

/// The transport's report of one stream's end (CR2), stamped on arrival.
#[derive(Clone, Debug)]
struct End {
    kind: &'static str,
    code: Option<u32>,
    detail: Option<String>,
    t_us: u64,
}

impl End {
    fn new(end: &WireEnd, t_us: u64) -> Self {
        let (kind, code, detail) = match end {
            WireEnd::Fin => ("fin", None, None),
            WireEnd::Reset { code, in_object } => ("reset", Some(*code), Some(format!("in_object={in_object}"))),
            WireEnd::MalformedSuffix(d) => ("malformed_suffix", None, Some(d.clone())),
            WireEnd::TruncatedObject { remaining } => ("truncated", None, Some(format!("{remaining} bytes missing"))),
            WireEnd::Rejected { object, first } => ("rejected", None, Some(format!("object {object}, first={first}"))),
            WireEnd::Error(d) => ("error", None, Some(d.clone())),
            WireEnd::BeforeObject { reason, reset_code } => ("before_object", *reset_code, Some(reason.clone())),
            WireEnd::Dropped => ("dropped", None, None),
        };
        Self { kind, code, detail, t_us }
    }

    /// This fixed profile requests no delivery timeout, including for code 2.
    fn faulty(&self) -> bool {
        self.kind != "fin"
    }
}

/// One accepted stream, from acceptance (CR3) to its disposition (CR4).
struct StreamRec {
    accepted_us: u64,
    alias: Option<u64>,
    track: Option<Kind>,
    group: Option<u64>,
    admitted_us: Option<u64>,
    end: Option<End>,
    discard: Option<Value>,
    /// Accounted by a written (or counted-and-dropped) row.
    disposed: bool,
    /// A receipt row was written before the end was known.
    receipt_without_end: bool,
}

#[derive(Default)]
struct AuditState {
    accepted: u64,
    // Fixed scratch slots cover acceptance until the first header or
    // interruption. A rejected excess identity never enters a permanent map.
    pending: Vec<(u64, u64, Option<Kind>)>,
    streams: BTreeMap<u64, StreamRec>,
    record_cap: usize,
    records_dropped: u64,
    /// First admitted stream of each key (CR5: the first is kept).
    by_key: BTreeMap<(Kind, u64), u64>,
    groups: BTreeSet<(Kind, u64)>,
    planned: BTreeMap<(Kind, u64), usize>,
    exceptional: BTreeMap<(Kind, u64), u64>,
    excess: u64,
    admitted: u64,
    rejected: u64,
    duplicate_ends: u64,
    /// Pre-object outcomes after the stop.
    outcomes: Vec<Value>,
    outcome_cap: usize,
    outcomes_dropped: u64,
}

impl AuditState {
    fn promote(&mut self, serial: u64, planned: bool) -> bool {
        if self.streams.contains_key(&serial) { return true; }
        let Some(i) = self.pending.iter().position(|p| p.0 == serial) else { return false };
        let (_, accepted_us, track) = self.pending.swap_remove(i);
        // Repeats and pre-object faults cannot spend the remaining planned slots.
        let reserved = self.planned.len().saturating_sub(self.groups.len());
        if self.streams.len() >= self.record_cap.saturating_sub(if planned { 0 } else { reserved }) {
            self.records_dropped += 1;
            return false;
        }
        self.streams.insert(serial, StreamRec {
            accepted_us, alias: None, track, group: None, admitted_us: None, end: None, discard: None,
            disposed: false, receipt_without_end: false,
        });
        true
    }
}

/// The sink's subgroup audit (explicit stream ends). Its callbacks run on the
/// session's tasks; every stamp is taken inside the callback.
struct SinkAudit {
    meter: Option<Arc<super::rpath::meter::Meter>>,
    sink: u8,
    state: Mutex<AuditState>,
    faults: SharedFaults,
    /// The local stop instant (0 until set); ends at or after it are excused.
    stop_us: AtomicU64,
}

fn kind_of(track: &TrackName) -> Option<Kind> {
    TRACKS.into_iter().find(|k| k.name().as_bytes() == track.as_ref())
}

impl SinkAudit {
    fn after_stop(&self, t_us: u64) -> bool {
        let stop = self.stop_us.load(Ordering::SeqCst);
        stop != 0 && t_us >= stop
    }
}

impl SubgroupAudit for SinkAudit {
    fn admit(&self, track: &TrackName, group: u64, subgroup: u64, object: u64, first: bool) -> bool {
        self.admit_stream(0, track, group, subgroup, object, first)
    }

    fn interrupted(&self, track: Option<&TrackName>, group: Option<u64>, reason: &str) {
        // Not called in explicit mode; kept as a fault should it ever be.
        let t = now_us();
        lock(&self.faults).row(t, format!("interrupt: {reason}"), json!({"rec":"s2a_rx_interrupt", "sink":self.sink,
            "track":track.map(|t| t.to_string_lossy()), "group":group, "reason":reason, "t_us":t, "class":"fault"}));
    }

    fn explicit_stream_ends(&self) -> bool {
        true
    }

    fn accepted(&self) -> u64 {
        let t = now_us();
        let mut s = lock(&self.state);
        s.accepted += 1;
        let serial = s.accepted;
        if s.pending.len() < s.pending.capacity() {
            s.pending.push((serial, t, None));
        } else {
            s.records_dropped += 1;
            drop(s);
            lock(&self.faults).note(t, format!("stream record storage exhausted at stream {serial}"));
        }
        serial
    }

    fn admit_stream(&self, serial: u64, track: &TrackName, group: u64, subgroup: u64, object: u64, first: bool)
        -> bool {
        // Direct audit tests use this entry point. The wire always supplies
        // the actual declaration via admit_declared.
        let size = kind_of(track).and_then(|k| lock(&self.state).planned.get(&(k,group)).copied());
        self.admit_declared(serial, track, group, subgroup, object, first, size.unwrap_or(0), true)
    }

    fn admit_declared(&self, serial: u64, track: &TrackName, group: u64, subgroup: u64,
                      object: u64, first: bool, bytes: usize, normal: bool) -> bool {
        let _reservation=self.meter.as_ref().map(|m|m.reserve());
        let t = now_us();
        let kind = kind_of(track);
        let mut s = lock(&self.state);
        let planned = kind.and_then(|k| s.planned.get(&(k,group)).copied());
        if first && planned.is_none() && s.exceptional.len() >= OOP_CAP {
            // Release the temporary acceptance slot before transport creates
            // any subgroup, object, meter entry, reader or payload storage.
            if let Some(i) = s.pending.iter().position(|p| p.0 == serial) {
                s.pending.swap_remove(i);
                s.records_dropped += 1;
            }
            s.excess += 1;
            s.rejected += 1;
            drop(s);
            lock(&self.faults).note(t, "out-of-plan identity bound");
            return false;
        }
        let reserved = kind.is_some_and(|k| planned.is_some() && !s.groups.contains(&(k,group)));
        if !s.promote(serial, reserved) {
            s.rejected += 1;
            drop(s);
            lock(&self.faults).note(t, "no stream evidence slot");
            return false;
        }
        let reason = match kind {
            None => "unexpected track",
            Some(_) if !first => "second object",
            Some(k) if planned.is_some() && !s.groups.insert((k, group)) => "repeated group",
            Some(k) if s.exceptional.contains_key(&(k,group)) => "repeated group",
            Some(_) if object != 0 => "nonzero object",
            Some(_) if subgroup != 0 => "nonzero subgroup",
            Some(_) if !normal => "non-normal object status",
            Some(_) if planned.is_some_and(|n| n != bytes) => "declared size differs from plan",
            Some(k) => {
                if let Some(m)=&self.meter { m.start((k,group),t); }
                s.admitted += 1;
                if planned.is_some() {
                    s.by_key.entry((k, group)).or_insert(serial);
                } else {
                    s.exceptional.insert((k,group), serial);
                }
                if let Some(rec) = s.streams.get_mut(&serial) {
                    rec.admitted_us = Some(t);
                    rec.track = Some(k);
                    rec.group = Some(group);
                }
                return true;
            }
        };
        s.rejected += 1;
        if let Some(rec) = s.streams.get_mut(&serial) {
            rec.track = kind;
            rec.group = Some(group);
            // A refused first object: its error row is the stream's disposition.
            // A refused later object: the first object's receipt is.
            rec.disposed |= first;
        }
        drop(s);
        lock(&self.faults).row(t, format!("{reason}: {} group {group} object {object}", track.to_string_lossy()),
            json!({"rec":"s2a_rx_error", "sink":self.sink, "track":track.to_string_lossy(), "group":group,
                "object":object, "reason":reason, "declared_bytes":bytes, "normal":normal,
                "planned_bytes":planned, "stream":serial, "t_us":t, "class":"fault"}));
        false
    }

    fn alias_bound(&self, serial: u64, alias: u64, track: &TrackName) {
        let mut s = lock(&self.state);
        if let Some(rec) = s.streams.get_mut(&serial) {
            rec.alias.get_or_insert(alias);
            rec.track = rec.track.or_else(|| kind_of(track));
        } else if let Some(slot) = s.pending.iter_mut().find(|p| p.0 == serial) {
            slot.2 = slot.2.or_else(|| kind_of(track));
        }
    }

    fn unresolved_overflow(&self, serial: u64) {
        lock(&self.faults).note(now_us(), format!("unresolved alias budget exhausted at {serial}"));
    }

    fn stream_end(&self, report: &StreamReport<'_>) {
        let t = now_us();
        let end = End::new(report.end, t);
        let kind = report.track.and_then(kind_of);
        let mut s = lock(&self.state);
        if !s.promote(report.serial, false) { return; }
        let Some(rec) = s.streams.get_mut(&report.serial) else { return };
        if rec.end.is_some() {
            // CR5: the first report is kept; a repeat is a fault.
            s.duplicate_ends += 1;
            drop(s);
            lock(&self.faults).note(t, format!("second end report for stream {}", report.serial));
            return;
        }
        rec.alias = report.alias;
        rec.track = rec.track.or(kind);
        rec.group = rec.group.or(report.group);
        rec.end = Some(end.clone());
        if !matches!(report.end, WireEnd::BeforeObject { .. }) {
            return;
        }
        rec.disposed = true;
        let accepted_us = rec.accepted_us;
        let outcome = !end.faulty() || self.after_stop(t);
        let row = json!({"rec":"s2a_rx_interrupt", "sink":self.sink, "kind":kind, "track":kind,
            "group":report.group, "alias":report.alias, "reason":end.detail, "reset_code":end.code,
            "stream":report.serial, "accepted_us":accepted_us, "t_us":t,
            "class":if outcome { "outcome" } else { "fault" }});
        if outcome {
            if s.outcomes.len() < s.outcome_cap {
                s.outcomes.push(row);
            } else {
                s.outcomes_dropped += 1;
            }
        } else {
            drop(s);
            lock(&self.faults).row(t, format!("stream {} ended before its object: {}", report.serial,
                end.detail.as_deref().unwrap_or("")), row);
        }
    }

    fn discard_end(&self, serial: u64, bytes: u64, outcome: &str, code: Option<u32>) {
        let t = now_us();
        if let Some(rec) = lock(&self.state).streams.get_mut(&serial) {
            rec.discard.get_or_insert_with(|| json!({"bytes":bytes, "outcome":outcome,
                "reset_code":code, "end_us":t}));
        }
        if outcome == "bound" || outcome.starts_with("error") {
            lock(&self.faults).note(t, format!("refused stream {serial} discard ended by {outcome} after {bytes} B"));
        }
    }
}

/// What a group's key holds (CR4).
#[derive(Default)]
struct Slots {
    claimed: BTreeMap<(Kind, u64), &'static str>,
    oop_stored: usize,
    oop_dropped: u64,
    refused: u64,
}

/// Shared by the readers: per-key claims with reserved queue slots, the
/// out-of-plan bound and the concurrent stream task bound (CR4).
struct Ctx {
    sink: u8,
    planned: BTreeMap<(Kind, u64), usize>,
    hard: BTreeMap<Kind, usize>,
    slots: Mutex<Slots>,
    tx: mpsc::Sender<Capture>,
    live: AtomicUsize,
    peak: AtomicUsize,
    bound: usize,
    faults: SharedFaults,
}

impl Ctx {
    fn fault_row(&self, t_us: u64, reason: &str, key: (Kind, u64), detail: String) {
        lock(&self.faults).row(t_us, format!("{reason}: {} group {}", key.0.name(), key.1),
            json!({"rec":"s2a_sink_fault", "sink":self.sink, "kind":key.0, "group":key.1, "reason":reason,
                "detail":detail, "t_us":t_us, "class":"fault"}));
    }

    /// Claim the key and a queue slot before the group is read; refuse (and
    /// count) instead of waiting when a bound is reached.
    fn spawn_group(self: &Arc<Self>, tasks: &mut JoinSet<()>, kind: Kind, group: SubgroupReader, cutoff: Cutoff)
        -> Option<(tokio::task::Id, GuardSlot)> {
        let key = (kind, group.group_id);
        let t = now_us();
        let planned = self.planned.get(&key).copied();
        let mut slots = lock(&self.slots);
        if slots.claimed.contains_key(&key) {
            drop(slots);
            self.fault_row(t, "second group for a claimed key", key, "the first observation is kept".into());
            return None;
        }
        if planned.is_none() && slots.oop_stored >= OOP_CAP {
            slots.oop_dropped += 1;
            drop(slots);
            self.fault_row(t, "out-of-plan storage bound", key, format!("{OOP_CAP} out-of-plan receipts already stored"));
            return None;
        }
        let live = self.live.fetch_add(1, Ordering::SeqCst) + 1;
        if live > self.bound {
            self.live.fetch_sub(1, Ordering::SeqCst);
            slots.refused += 1;
            if planned.is_some() { slots.claimed.insert(key, "refused"); }
            drop(slots);
            self.fault_row(t, "stream task bound", key, format!("{} concurrent stream tasks", self.bound));
            return None;
        }
        self.peak.fetch_max(live, Ordering::SeqCst);
        let Ok(permit) = self.tx.clone().try_reserve_owned() else {
            self.live.fetch_sub(1, Ordering::SeqCst);
            if planned.is_some() { slots.claimed.insert(key, "no_storage"); }
            drop(slots);
            self.fault_row(t, "capture storage exhausted", key, String::new());
            return None;
        };
        if planned.is_none() {
            slots.oop_stored += 1;
        }
        moq_transport::evidence::push(||json!({"event":"reserve","track":kind,"group":key.1}));
        slots.claimed.insert(key, "claimed");
        drop(slots);
        let cap = planned.unwrap_or(self.hard[&kind]);
        let ctx = self.clone();
        let guard = GuardSlot::default();
        let stamp = guard.clone();
        let handle = tasks.spawn(async move {
            let mut g = TaskGuard { slot: stamp, returned: false };
            read_one_group(ctx, kind, group, cap, permit, cutoff).await;
            g.returned = true;
        });
        Some((handle.id(), guard))
    }
}

/// One group: at most one object (the transport refuses a second one).
async fn read_one_group(ctx: Arc<Ctx>, kind: Kind, mut group: SubgroupReader, cap: usize,
                        permit: mpsc::OwnedPermit<Capture>, mut cutoff: Cutoff) {
    struct Live(Arc<Ctx>, Kind, u64);
    impl Drop for Live {
        fn drop(&mut self) {
            // Use the reservation lock to linearize the decrement and the observation.
            let _slots = lock(&self.0.slots);
            self.0.live.fetch_sub(1, Ordering::SeqCst);
            moq_transport::evidence::push(||json!({"event":"free","track":self.1,"group":self.2}));
        }
    }
    let _live = Live(ctx.clone(), kind, group.group_id);
    let key = (kind, group.group_id);
    let next = tokio::select! {
        biased;
        _ = cutoff.reached() => None,
        next = group.next() => Some(next),
    };
    match next {
        None => {
            lock(&ctx.slots).claimed.insert(key, "unacquired");
        }
        Some(Ok(Some(object))) => {
            let capture = Receipt::new(kind, &group, object.object_id).capture(object, cap, &mut cutoff, None).await;
            permit.send(capture);
        }
        Some(Ok(None)) => ctx.fault_row(now_us(), "subgroup ended without an object", key, String::new()),
        // CR5: a failing group is recorded; its track keeps being read.
        Some(Err(error)) => ctx.fault_row(now_us(), "subgroup error", key, error.to_string()),
    }
}

/// Exceptional exit witness: stamps a drop without return (panic, abort).
type GuardSlot = Arc<Mutex<Option<(u64, bool)>>>;

struct TaskGuard {
    slot: GuardSlot,
    returned: bool,
}

impl Drop for TaskGuard {
    fn drop(&mut self) {
        if !self.returned {
            lock(&self.slot).get_or_insert((now_us(), std::thread::panicking()));
        }
    }
}

/// How a reader's own work ended.
enum ReaderEnd {
    /// Observed the cutoff (horizon or local stop).
    Stopped,
    /// The track ended before its first subgroup (S4).
    Empty,
    /// The track ended after subgroups (the peer ended it).
    TrackEnded,
    Failed(String),
}

// Look through the mode into its subgroup source without taking any queued
// group. Cause and timestamp share the first writer transition.
fn track_terminal(track: &TrackReader, fallback: ReaderEnd) -> (ReaderEnd, u64) {
    let Some((stamp, error, mode)) = track.close_observation() else { return (fallback, now_us()) };
    let end = match error {
        ServeError::Done if mode => ReaderEnd::TrackEnded,
        ServeError::Done => ReaderEnd::Empty,
        other => ReaderEnd::Failed(other.to_string()),
    };
    (end, stamp)
}

/// One track's reader. `end_us` is stamped when its own work ends, inside
/// the task; the group tasks are joined afterwards.
async fn read_sink_track(kind: Kind, track: TrackReader, ctx: Arc<Ctx>, mut cutoff: Cutoff) -> (ReaderEnd, u64) {
    let mode = tokio::select! {
        biased;
        _ = cutoff.reached() => return track_terminal(&track, ReaderEnd::Stopped),
        mode = track.mode() => mode,
    };
    let mut groups = match mode {
        Err(ServeError::Done) => return track_terminal(&track, ReaderEnd::Empty),
        Err(error) => return track_terminal(&track, ReaderEnd::Failed(error.to_string())),
        Ok(TrackReaderMode::Subgroups(groups)) => groups,
        Ok(_) => return (ReaderEnd::Failed("expected a subgroup track".into()), now_us()),
    };
    let mut tasks = JoinSet::new();
    let mut guards: BTreeMap<tokio::task::Id, GuardSlot> = BTreeMap::new();
    // A group task that panics or is aborted is stamped by its own guard.
    let joined_fault = |guards: &mut BTreeMap<tokio::task::Id, GuardSlot>, joined: Result<(tokio::task::Id, ()), tokio::task::JoinError>| {
        let id = match &joined { Ok((id, ())) => *id, Err(e) => e.id() };
        let guard = guards.remove(&id);
        if let Err(join) = joined {
            let stamp = guard.and_then(|g| *lock(&g)).map_or_else(now_us, |g| g.0);
            lock(&ctx.faults).note(stamp, format!("{} group task did not end by itself: {join}", kind.name()));
        }
    };
    let end = loop {
        tokio::select! {
            biased;
            _ = cutoff.reached() => break track_terminal(&track, ReaderEnd::Stopped),
            Some(joined) = tasks.join_next_with_id(), if !tasks.is_empty() => joined_fault(&mut guards, joined),
            next = groups.next() => match next {
                Ok(Some(group)) => {
                    if let Some((id, guard)) = ctx.spawn_group(&mut tasks, kind, group, cutoff.clone()) {
                        guards.insert(id, guard);
                    }
                }
                Ok(None) | Err(ServeError::Done) => break track_terminal(&track, ReaderEnd::TrackEnded),
                Err(error) => break track_terminal(&track, ReaderEnd::Failed(error.to_string())),
            }
        }
    };
    while let Some(joined) = tasks.join_next_with_id().await {
        joined_fault(&mut guards, joined);
    }
    end
}

enum How {
    FeedbackDrain(u64),
    Stopped,
    Session(String),
    Reader(ReaderEnd),
}

struct TaskEnd {
    name: String,
    end_us: u64,
    exit_us: u64,
    how: How,
}

type Joined = Result<(tokio::task::Id, TaskEnd), tokio::task::JoinError>;

/// The session task and the readers, each spawned with its guard (CR1).
struct Tasks {
    network: JoinSet<TaskEnd>,
    readers: JoinSet<TaskEnd>,
    names: BTreeMap<tokio::task::Id, (String, bool, GuardSlot)>,
    net_stop: watch::Sender<bool>,
    net_stop_us: Option<u64>,
    /// The readers' local stop: the horizon, or an earlier stop decision.
    reader_stop_us: Option<u64>,
    joined: Vec<(u64, Joined)>,
    drains: Vec<Value>,
}

impl Tasks {
    fn new() -> Self {
        Self { network: JoinSet::new(), readers: JoinSet::new(), names: BTreeMap::new(),
            net_stop: watch::channel(false).0, net_stop_us: None, reader_stop_us: None, joined: Vec::new(),
            drains: Vec::new() }
    }

    fn spawn_in(&mut self, network: bool, name: String,
                work: impl std::future::Future<Output = TaskEnd> + Send + 'static) {
        let slot = GuardSlot::default();
        let stamp = slot.clone();
        moq_transport::evidence::push(||json!({"event":"spawn","task":name}));
        let observed = moq_transport::evidence::stamp().map(|_| name.clone());
        let task = async move {
            let mut guard = TaskGuard { slot: stamp, returned: false };
            let end = work.await;
            moq_transport::evidence::push(||json!({"event":"exit","task":observed}));
            guard.returned = true;
            end
        };
        let set = if network { &mut self.network } else { &mut self.readers };
        let handle = set.spawn(task);
        self.names.insert(handle.id(), (name, network, slot));
    }

    /// The session's own work is polled first, so a result that is ready
    /// when the stop arrives is reported as its own end.
    fn spawn_session(&mut self, session: Session) {
        let mut stop = self.net_stop.subscribe();
        self.spawn_in(true, "session".into(), async move {
            let how = tokio::select! {
                biased;
                result = session.run() => How::Session(format!("{result:?}")),
                _ = stop.wait_for(|s| *s) => How::Stopped,
            };
            let now = now_us();
            TaskEnd { name: "session".into(), end_us: now, exit_us: now, how }
        });
    }

    fn spawn_reader(&mut self, kind: Kind, track: TrackReader, ctx: Arc<Ctx>, cutoff: Cutoff) {
        let name = format!("reader {}", kind.name());
        let task_name = name.clone();
        self.spawn_in(false, name, async move {
            let (end, end_us) = read_sink_track(kind, track, ctx, cutoff).await;
            let how = match end {
                ReaderEnd::Stopped => How::Stopped,
                other => How::Reader(other),
            };
            TaskEnd { name: task_name, end_us, exit_us: now_us(), how }
        });
    }

    fn keep(&mut self, joined: Joined) {
        self.joined.push((now_us(), joined));
    }

    /// Signal one set (the caller records the stop first), join it under an
    /// absolute deadline, abort and collect under a second one; nothing here
    /// writes evidence or can fail (CR1).
    async fn drain(&mut self, network: bool) {
        let start = now_us();
        let deadline = start + DRAIN_BOUND_US;
        let set = if network { &mut self.network } else { &mut self.readers };
        let (mut timed_out, mut abort_timed_out) = (false, false);
        let mut got = Vec::new();
        for (limit, aborting) in [(deadline, false), (deadline + DRAIN_BOUND_US, true)] {
            if aborting {
                if !timed_out {
                    break;
                }
                set.abort_all();
            }
            while !set.is_empty() {
                if now_us() > limit {
                    if aborting { abort_timed_out = true } else { timed_out = true }
                    break;
                }
                let next = tokio::select! {
                    biased;
                    joined = set.join_next_with_id() => joined,
                    _ = until(limit) => {
                        if aborting { abort_timed_out = true } else { timed_out = true }
                        break;
                    }
                };
                match next {
                    Some(j) => got.push((now_us(), j)),
                    None => break,
                }
            }
        }
        if !set.is_empty() {
            set.detach_all();
        }
        let seen: BTreeSet<tokio::task::Id> = got.iter().chain(self.joined.iter())
            .map(|(_,j)| match j { Ok((id, _)) => *id, Err(e) => e.id() }).collect();
        let unjoined: Vec<String> = self.names.iter()
            .filter(|(id, (_, net, _))| *net == network && !seen.contains(id))
            .map(|(_, (name, _, _))| name.clone()).collect();
        let mut members: Vec<_> = self.names.iter()
            .filter(|(id, (_, net, _))| *net == network && seen.contains(id))
            .map(|(_, (name, _, _))| name.clone()).collect();
        members.sort();
        self.joined.extend(got);
        let finished = now_us();
        timed_out |= finished > deadline;
        self.drains.push(json!({"rec":"s2a_sink_task_drain", "set":if network { "network" } else { "readers" },
            "members":members, "joined":members.len(), "overflow":0, "started_us":start,
            "stop_us":if network { self.net_stop_us } else { self.reader_stop_us }, "bound_us":DRAIN_BOUND_US,
            "timed_out":timed_out, "abort_timed_out":abort_timed_out, "unjoined":unjoined,
            "finished_us":finished, "elapsed_us":finished.saturating_sub(start)}));
    }

    /// The one classifier for every join (CR1). A stop-observed end is
    /// excused only at or after its recorded stop; a session's own end never
    /// is; a reader's own end is an outcome before the stop (S4 empty track,
    /// or a track the peer ended) unless it failed.
    fn classify(&self, faults: &SharedFaults, sink: u8) -> (Vec<Value>, Vec<(Kind, u64)>) {
        let mut rows = Vec::new();
        let mut empty = Vec::new();
        for (joined_us, joined) in &self.joined {
            let joined_us = *joined_us;
            match joined {
                Ok((_, end)) => {
                    let stop = match end.how {
                        How::FeedbackDrain(t)=>Some(t),
                        _ if end.name=="session"=>self.net_stop_us,
                        _=>self.reader_stop_us,
                    };
                    let before_stop = stop.is_none_or(|s| end.end_us < s);
                    let (how, result, class, why) = match &end.how {
                        How::FeedbackDrain(_) => ("feedback_drain", None, "excused", None),
                        How::Stopped if !before_stop => ("stopped", None, "excused", None),
                        How::Stopped => ("stopped", None, "fault", Some("ended on the stop branch before the local stop".to_owned())),
                        How::Session(r) => ("own", Some(r.clone()), "fault",
                            Some(format!("the relay session ended by itself: {r}"))),
                        How::Reader(ReaderEnd::Failed(e)) => ("own", Some(e.clone()), "fault",
                            Some(format!("track reader failed: {e}"))),
                        How::Reader(ReaderEnd::Empty) if before_stop => {
                            if let Some(kind) = TRACKS.into_iter().find(|k| end.name == format!("reader {}", k.name())) {
                                empty.push((kind, end.end_us));
                            }
                            ("own", Some("empty track".to_owned()), "outcome", None)
                        }
                        How::Reader(ReaderEnd::TrackEnded) if before_stop =>
                            ("own", Some("track ended by the peer".to_owned()), "outcome", None),
                        How::Reader(_) => ("own", Some("ended at the stop".to_owned()), "fault",
                            Some("reader ended without observing stop".to_owned())),
                    };
                    if let Some(why) = why {
                        lock(faults).note(end.end_us, format!("{} at {}: {why}", end.name, end.end_us));
                    }
                    rows.push(json!({"rec":"s2a_sink_task_end", "sink":sink, "task":end.name, "end_us":end.end_us,
                        "exit_us":end.exit_us, "stop_us":stop, "how":how, "result":result, "class":class,
                        "joined_us":joined_us}));
                }
                Err(join) => {
                    let (name, guard) = match self.names.get(&join.id()) {
                        Some((name, _, slot)) => (name.clone(), *lock(slot)),
                        None => ("unknown task".to_owned(), None),
                    };
                    let how = if join.is_panic() { "panic" } else if join.is_cancelled() { "aborted" } else { "join_error" };
                    let stamp = guard.map_or(joined_us, |g| g.0);
                    lock(faults).note(stamp, format!("{name} did not end by itself ({how}): {join}"));
                    rows.push(json!({"rec":"s2a_sink_task_end", "sink":sink, "task":name, "end_us":guard.map(|g| g.0),
                        "guard_panicking":guard.map(|g| g.1), "how":how, "result":join.to_string(), "class":"fault",
                        "joined_us":joined_us}));
                }
            }
        }
        (rows, empty)
    }
}

pub(super) fn params() -> Result<KeyValuePairs> {
    let mut params = KeyValuePairs::default();
    params.set_subscription_filter(&SubscriptionFilter {
        filter_type: FilterType::AbsoluteStart,
        start_location: Some(Location::new(0, 0)),
        end_group_id: None,
    })?;
    Ok(params)
}

async fn subscribe(subscriber: &mut Subscriber, namespace: &TrackNamespace, kind: Kind, deadline: u64)
    -> Result<(Subscribe, TrackReader)> {
    loop {
        let (writer, reader) = Track::new(namespace.clone(), kind.name()).produce();
        let writer = writer.with_close_clock(now_us);
        let result = tokio::select! {
            biased;
            _ = until(deadline) => bail!("{} SUBSCRIBE deadline passed", kind.name()),
            result = subscriber.subscribe_open_with_params(writer, params()?) => result,
        };
        match result {
            Ok(handle) => return Ok((handle, reader)),
            Err(error) if now_us() >= deadline => return Err(error.into()),
            Err(error) => {
                eprintln!("{} SUBSCRIBE failed: {error}", kind.name());
                until((now_us() + 20_000).min(deadline)).await;
            }
        }
    }
}

#[derive(Default, serde::Serialize)]
struct Totals {
    rx: usize,
    complete_ok: usize,
    partials: usize,
    invalid: usize,
    dups: usize,
    out_of_plan: usize,
    errors: usize,
    interrupts: usize,
    /// Tracks that ended before their first subgroup (S4); reconciled
    /// against the publisher's actual exposures (zero) after the run.
    empty_tracks: usize,
    /// Receipts that reached the recorder but were not written (CR4).
    not_written: usize,
}

/// The only writer of the sink's file (CR4): a row is counted only after it
/// was handed to the file without error; after one failure nothing else is
/// written except the footer, on a line of its own.
struct Rows<'a> {
    log: &'a mut Log,
    written: u64,
    /// Rows that failed or were refused after the first failure.
    unwritten: u64,
    failed: Option<String>,
}

impl Rows<'_> {
    fn put(&mut self, row: Value) -> Result<()> {
        if let Some(failure) = &self.failed {
            self.unwritten += 1;
            bail!("sink log unusable after an earlier write failure: {failure}");
        }
        #[cfg(test)]
        if row["rec"] == "s2a_rx" || row["rec"] == "s2a_rx_partial" {
            if let Err(error) = test_hooks::fail_row() {
                self.unwritten += 1;
                self.failed = Some(format!("{error:#}"));
                return Err(error);
            }
        }
        match self.log.row(row) {
            Ok(()) => {
                self.written += 1;
                Ok(())
            }
            Err(error) => {
                self.unwritten += 1;
                self.failed = Some(format!("{error:#}"));
                Err(error)
            }
        }
    }

    fn flush(&mut self) -> Result<()> {
        if self.failed.is_some() {
            return Ok(());
        }
        self.log.flush().inspect_err(|error| self.failed = Some(format!("{error:#}")))
    }
}

struct Recorder<'a, 'b> {
    rows: &'b mut Rows<'a>,
    totals: Totals,
    ledger: &'b BTreeMap<(Kind, u64), Row>,
    audit: Arc<SinkAudit>,
    faults: SharedFaults,
    sink: u8,
}

impl Recorder<'_, '_> {
    /// Write one receipt with its explicit stream end (CR2). Faults are
    /// counted whether or not the row can be written; totals only after it was.
    fn record(&mut self, capture: Capture) -> Result<()> {
        let Capture { receipt, terminal: reader_terminal, final_us } = capture;
        #[cfg(test)]
        test_hooks::stall(receipt.kind, receipt.group);
        let key = (receipt.kind, receipt.group);
        let expected = self.ledger.get(&key);
        let (serial, accepted_us, admitted_us, end, alias) = {
            let s = lock(&self.audit.state);
            let serial = s.by_key.get(&key).or_else(|| s.exceptional.get(&key)).copied();
            let rec = serial.and_then(|n| s.streams.get(&n));
            (serial, rec.map(|r| r.accepted_us), rec.and_then(|r| r.admitted_us), rec.and_then(|r| r.end.clone()), rec.and_then(|r|r.alias))
        };
        let stop = self.audit.stop_us.load(Ordering::SeqCst);
        let before_stop = |t: u64| stop == 0 || t < stop;
        let mut faults: Vec<(u64, String)> = Vec::new();
        let full = receipt.partial.is_none();
        let terminal: String = match (full, reader_terminal, end.as_ref()) {
            (true, "end", Some(e)) if e.kind == "fin" => "end".into(),
            (true, "reset", Some(e)) if e.kind == "reset" => "reset".into(),
            (true, "reset", Some(e)) if e.kind == "rejected" => "rejected_suffix".into(),
            (true, _, Some(e)) if e.kind == "malformed_suffix" => "malformed_suffix".into(),
            (true, "unconfirmed", _) => "unconfirmed".into(),
            (true, "end", None) => "eof_unconfirmed".into(),
            (true, "reset", None) => "reset_unreported".into(),
            (true, _, Some(e)) => e.kind.into(),
            (false, _, Some(e)) => e.kind.into(),
            (false, _, None) => "partial".into(),
            (true, other, None) => other.into(),
        };
        match end.as_ref() {
            Some(e) if !full && expected.is_some() && e.kind == "fin" && before_stop(e.t_us)
                && before_stop(receipt.end_us) => faults.push((receipt.end_us, "short planned body with FIN".into())),
            Some(e) if e.faulty() && before_stop(e.t_us) => faults.push((e.t_us,
                format!("stream end {}{}", e.kind, e.code.map(|c| format!(" code {c}")).unwrap_or_default()))),
            Some(_) => {}
            None if full && reader_terminal != "unconfirmed" => faults.push((final_us.unwrap_or(receipt.end_us),
                format!("object terminal {reader_terminal} without a reported stream end"))),
            None if !full && before_stop(receipt.end_us) =>
                faults.push((receipt.end_us, "partial object without a reported stream end".to_owned())),
            None => {}
        }
        if serial.is_none() {
            faults.push((receipt.end_us, "receipt of a key without an admitted stream".to_owned()));
        }
        let mut row = json!({"sink":self.sink, "kind":receipt.kind, "group":receipt.group, "subgroup":receipt.subgroup,
            "object":receipt.object, "bytes":receipt.bytes, "first_byte_us":receipt.first_byte_us,
            "last_byte_us":receipt.last_byte_us, "t_us":receipt.end_us, "label":super::s2a::LABEL,
            "stream":serial, "alias":alias, "accepted_us":accepted_us, "admitted_us":admitted_us,
            "wire_end":end.as_ref().map(|e| e.kind), "wire_end_us":end.as_ref().map(|e| e.t_us),
            "wire_end_detail":end.as_ref().and_then(|e| e.detail.clone()),
            "reset_code":end.as_ref().and_then(|e| e.code), "reader_terminal":reader_terminal,
            "planned":expected.is_some()});
        let mut content_ok = false;
        if let Some(reason) = &receipt.partial {
            row["rec"] = json!("s2a_rx_partial");
            row["reason"] = json!(reason);
            row["planned_bytes"] = json!(expected.map(|r| r.bytes));
        } else {
            row["header"] = json!(receipt.data.get(..HDR));
            row["body_sha256"] = json!(receipt.data.get(HDR..).map(hash));
            let hdr_ok = expected.is_some_and(|r| receipt.object == 0 && receipt.subgroup == 0
                && receipt.bytes == r.bytes as usize && receipt.data.get(..HDR) == Some(r.header().as_slice()));
            let hash_ok = expected.is_some_and(|r| receipt.bytes == r.bytes as usize
                && receipt.data.get(HDR..).is_some_and(|body| hash(body) == r.payload_sha256));
            content_ok = hdr_ok && hash_ok;
            if expected.is_none() {
                faults.push((receipt.end_us, "out-of-plan key".to_owned()));
            } else if !content_ok {
                faults.push((receipt.end_us, "receipt does not match its planned header or body".to_owned()));
            }
            row["rec"] = json!("s2a_rx");
            row["completed_us"] = json!(receipt.end_us);
            row["final_us"] = json!(final_us);
            row["hdr_ok"] = json!(hdr_ok);
            row["hash_ok"] = json!(hash_ok);
            row["ref_us"] = json!(expected.map(|r| r.ref_us));
        }
        row["terminal"] = json!(terminal);
        row["class"] = json!(if faults.is_empty() { "outcome" } else { "fault" });
        row["fault"] = json!(if faults.is_empty() { None } else {
            Some(faults.iter().map(|(_, w)| w.as_str()).collect::<Vec<_>>().join("; ")) });
        for (stamp, what) in &faults {
            lock(&self.faults).note(*stamp, format!("{} group {}: {what}", receipt.kind.name(), receipt.group));
        }
        if let Err(error) = self.rows.put(row) {
            self.totals.not_written += 1;
            return Err(error);
        }
        if let Some(n) = serial {
            if let Some(rec) = lock(&self.audit.state).streams.get_mut(&n) {
                rec.disposed = true;
                rec.receipt_without_end = end.is_none();
            }
        }
        self.totals.rx += 1;
        if receipt.partial.is_some() {
            self.totals.partials += 1;
        } else {
            self.totals.invalid += usize::from(!content_ok);
            self.totals.complete_ok += usize::from(content_ok);
        }
        self.totals.out_of_plan += usize::from(expected.is_none());
        Ok(())
    }
}

/// Everything the footer reports beyond the totals.
#[derive(Default)]
struct Report {
    stop_us: Option<u64>,
    stop_cause: Option<String>,
    oop: Value,
    stream_tasks: Value,
    streams: Value,
}

pub async fn sink(args: Sink) -> Result<()> {
    let common = &args.common;
    let mut log = Log::new(common, &args.out)?;
    let mut rows = Rows { log: &mut log, written: 0, unwritten: 0, failed: None };
    let mut totals = Totals::default();
    let mut report = Report::default();
    let mut ledger_sha256 = None;
    let horizon = common.t0_us + args.horizon_rel_us;
    let faults: SharedFaults = Arc::new(Mutex::new(Faults::new(fault_cap())));
    let mut configured_limits = Value::Null;
    let result = run(&args, &mut rows, &mut totals, &mut report, &mut ledger_sha256, &faults, horizon,
        &mut configured_limits).await;
    if let Err(error) = &result {
        lock(&faults).note(now_us(), format!("{error:#}"));
    }
    let flushed = rows.flush();
    let f = lock(&faults);
    let status = if result.is_ok() && f.count == 0 && rows.failed.is_none() && flushed.is_ok() { "ok" } else { "error" };
    let reason = match (&result, &f.first, &rows.failed) {
        (_, Some((_, what)), _) => Some(what.clone()),
        (Err(error), None, _) => Some(format!("{error:#}")),
        (Ok(()), None, Some(failure)) => Some(format!("sink log write failure: {failure}")),
        _ => None,
    };
    let footer = json!({"rec":"s2a_sink_done", "sink":args.sink, "status":status, "reason":reason,
        "first_fault":f.first.as_ref().map(|(t, what)| json!({"t_us":t, "what":what})),
        "faults":f.count, "fault_rows_dropped":f.dropped, "rows_written":rows.written, "rows_unwritten":rows.unwritten,
        "write_failure":rows.failed, "totals":totals, "ledger_sha256":ledger_sha256, "read_horizon_us":horizon,
        "stop_us":report.stop_us, "stop_cause":report.stop_cause, "out_of_plan":report.oop,
        "stream_tasks":report.stream_tasks, "streams":report.streams, "explicit_stream_ends":true,
        "configured_limits":configured_limits, "label":super::s2a::LABEL, "t_us":now_us()});
    let reason_text = reason.clone();
    drop(f);
    // The footer goes on a line of its own even after a failed write.
    if rows.failed.is_some() {
        let _ = rows.log.file.write_all(b"\n");
    }
    rows.log.row(footer)?;
    rows.log.flush()?;
    match (result, status) {
        (Err(error), _) => Err(error),
        (Ok(()), "ok") => Ok(()),
        (Ok(()), _) => bail!("{}", reason_text.unwrap_or_else(|| "sink fault".into())),
    }
}

#[allow(clippy::too_many_arguments)]
async fn run(args: &Sink, rows: &mut Rows<'_>, totals: &mut Totals, report: &mut Report,
             ledger_sha256: &mut Option<String>, faults: &SharedFaults, horizon: u64,
             configured_limits: &mut Value) -> Result<()> {
    let common = &args.common;
    let namespace = common.validate()?;
    let raw = std::fs::read(&args.ledger).with_context(|| format!("read {}", args.ledger.display()))?;
    *ledger_sha256 = Some(hash(&raw));
    let mut ledger = BTreeMap::new();
    for line in raw.split(|&b| b == b'\n').filter(|l| !l.is_empty()) {
        let row: Row = serde_json::from_slice(line)?;
        ensure!(row.bytes as usize >= HDR && row.group == u64::from(row.index), "invalid ledger row");
        ensure!(ledger.insert((row.kind, row.group), row).is_none(), "duplicate ledger key");
    }
    ensure!(ledger.len() == 720, "expected 720 planned keys, found {}", ledger.len());
    let planned: BTreeMap<(Kind, u64), usize> = ledger.iter().map(|(k, r)| (*k, r.bytes as usize)).collect();
    let hard: BTreeMap<Kind, usize> = TRACKS.into_iter().map(|kind| {
        (kind, planned.iter().filter(|(k, _)| k.0 == kind).map(|(_, b)| *b).max().unwrap_or(HDR))
    }).collect();
    rows.put(json!({"rec":"s2a_sink_start", "sink":args.sink, "t_us":now_us(), "ledger_sha256":ledger_sha256,
        "caps":"exact ledger size per key; hard maximum = largest planned size of the track",
        "hard_max":TRACKS.map(|k| hard[&k]), "out_of_plan_cap":OOP_CAP, "fault_row_cap":lock(faults).cap,
        "discard_limit_bytes":AUDIT_DISCARD_LIMIT, "explicit_stream_ends":true,
        "stream_task_bound":"twice the applied initial_max_streams_uni (footer)", "label":super::s2a::LABEL}))?;
    rows.flush()?;
    let deadline = common.t0_us.checked_add_signed(args.subscribe_deadline_rel_us).context("deadline")?;
    use super::rpath::{self, sender};
    let ledger=Arc::new(ledger);
    let live=if let Some(digest)=&args.live_sha256 {
        let bytes=std::fs::read(common.run_dir.join(super::s2a::file_name("profile","json")))?;
        ensure!(hash(&bytes)==*digest && args.sink<3 && args.horizon_rel_us==5_500_000,"live sink binding");
        let v:super::s2a::profile::Verification=serde_json::from_slice(&bytes)?;
        v.check_literals()?;
        ensure!(v.live.is_some(),"script in live sink");
        Some(v)
    }else{None};
    let meter=live.as_ref().map(|_|Arc::new(rpath::meter::Meter::new(ledger.clone(),common.t0_us)));
    let history=sender::HistoryRef::default();
    let profile=live.as_ref().map(|v|v.transport.native()).transpose()?;
    let (_endpoint, session, publisher, mut subscriber, telemetry, debug) =
        common.connect_metered(deadline,&mut *rows.log,profile).await?;
    let session_id=publisher.trace_session();
    let mut stats=rpath::telemetry(&telemetry,&debug);
    let mut transport=Some(telemetry);
    if live.is_none(){transport.take();}
    *configured_limits = rows.log.configured_limits.clone();
    if live.is_some(){
        // The native handle's legacy applied snapshot contains defaults
        // for windows. Read the profiled client's actual builder instead.
        for (field,source) in [("initial_max_data","receive_window"),("send_window","send_window"),
            ("initial_max_streams_uni","max_concurrent_uni_streams"),
            ("initial_max_streams_bidi","max_concurrent_bidi_streams"),
            ("initial_max_stream_data_uni","stream_receive_window"),
            ("initial_max_stream_data_bidi_local","stream_receive_window"),
            ("initial_max_stream_data_bidi_remote","stream_receive_window")]{
            configured_limits[field]=json!(stats["applied"][source].as_str().context("applied transport")?.parse::<u64>()?);
        }
    }
    let bound = stream_task_bound(configured_limits);
    report.stream_tasks = json!({"bound":bound, "peak":0, "refused":0});
    let audit = Arc::new(SinkAudit {
        meter: meter.clone(),
        sink: args.sink,
        state: Mutex::new(AuditState {
            pending: Vec::with_capacity(256),
            planned: planned.clone(),
            record_cap: 2 * ledger.len() + OOP_CAP + FAULT_CAP + 256,
            outcome_cap: ledger.len(),
            ..Default::default()
        }),
        faults: faults.clone(),
        stop_us: AtomicU64::new(horizon),
    });
    subscriber.audit_subgroups(audit.clone())?;
    let (tx, mut rx) = mpsc::channel::<Capture>(ledger.len() + OOP_CAP);
    let ctx = Arc::new(Ctx { sink: args.sink, planned, hard, slots: Mutex::default(), tx, live: AtomicUsize::new(0),
        peak: AtomicUsize::new(0), bound, faults: faults.clone() });
    let mut tasks = Tasks::new();
    tasks.spawn_session(session);
    let (cancel, mut cutoff) = Cutoff::new(horizon);
    cutoff.meter=meter.clone();
    let mut handles = Vec::new();
    let mut recorder = Recorder { rows, totals: Totals::default(), ledger: &ledger, audit: audit.clone(),
        faults: faults.clone(), sink: args.sink };
    // Subscribe, then observe until the horizon. An own end of the session or
    // a failed write stops intake early; every result is kept for the join.
    let early: Result<Option<(u64, String)>> = async {
        for kind in TRACKS {
            let (handle, reader) = tokio::select! {
                Some(joined) = tasks.network.join_next_with_id(), if !tasks.network.is_empty() => {
                    tasks.keep(joined);
                    return Ok(Some((now_us(), format!("relay session ended before the {} SUBSCRIBE", kind.name()))));
                }
                accepted = subscribe(&mut subscriber, &namespace, kind, deadline) => accepted?,
            };
            recorder.rows.put(json!({"rec":"s2a_sub_ok", "sink":args.sink, "track":kind,
                "request_id":handle.info.id,"alias":handle.accepted_alias(),"session":session_id, "t_us":now_us()}))?;
            recorder.rows.flush()?;
            handles.push(handle);
            tasks.spawn_reader(kind, reader, ctx.clone(), cutoff.clone());
        }
        if let (Some(v),Some(m))=(&live,meter.clone()){
            let k=args.sink as usize;
            let ann=tokio::select!{
                _=until(deadline)=>bail!("feedback announce deadline"),
                r=sender::announce(common,k,publisher,args.live_sha256.as_ref().unwrap())=>r?,
            };
            let mut stop=cutoff.clone();
            let t0=common.t0_us;
            let h=history.clone();
            let l=v.live.clone().unwrap();
            let opening=v.crate_profile.opening8[k];
            tasks.spawn_in(false,"feedback".into(),async move{
                let how=tokio::select!{
                    biased;
                    result=sender::serve(ann,k,t0,m,h,l,opening)=>match result{
                        Ok(())=>How::FeedbackDrain(t0+rpath::RECEIPT+50_000),
                        Err(e)=>How::Reader(ReaderEnd::Failed(format!("{e:#}"))),
                    },
                    _=stop.reached()=>How::Reader(ReaderEnd::Failed("feedback cancelled".into())),
                };
                TaskEnd{name:"feedback".into(),end_us:now_us(),exit_us:now_us(),how}
            });
            until(t0).await;
            stats["t0"]=rpath::counters(transport.as_ref().unwrap());
        }
        loop {
            tokio::select! {
                biased;
                Some(joined) = tasks.network.join_next_with_id(), if !tasks.network.is_empty() => {
                    tasks.keep(joined);
                    break Ok(Some((now_us(), "relay session ended".to_owned())));
                }
                _ = until(horizon) => break Ok(None),
                Some(joined) = tasks.readers.join_next_with_id(), if !tasks.readers.is_empty() => tasks.keep(joined),
                Some(capture) = rx.recv() => {
                    if let Err(error) = recorder.record(capture) {
                        let t = now_us();
                        lock(faults).note(t, format!("{error:#}"));
                        break Ok(Some((t, "row write failure".to_owned())));
                    }
                }
            }
        }
    }.await;
    // The local stop: recorded before it is signalled. Readers stop at the
    // horizon on their own; an earlier decision moves their stop forward.
    let (decided, cause) = match &early {
        Ok(Some((t, cause))) => (*t, cause.clone()),
        Ok(None) => (horizon, "read horizon".to_owned()),
        Err(error) => (now_us(), format!("{error:#}")),
    };
    let stop_us = decided.min(horizon);
    report.stop_us = Some(stop_us);
    report.stop_cause = Some(cause);
    audit.stop_us.store(stop_us, Ordering::SeqCst);
    tasks.reader_stop_us = Some(stop_us);
    cancel.send_replace(true);
    if let Some(t)=&transport {stats["receipt_end"]=rpath::counters(t);}
    tasks.drain(false).await;
    if !moq_transport::evidence::confirmed(stop_us + DRAIN_BOUND_US).await {
        lock(faults).note(now_us(), "missing relay confirmation");
    }
    // Subscriptions stay open until the session is joined, so a stream end
    // reported during its shutdown still resolves its alias (CR3).
    tasks.net_stop_us = Some(now_us());
    tasks.net_stop.send_replace(true);
    tasks.drain(true).await;
    drop(handles);
    let peak = ctx.peak.load(Ordering::SeqCst);
    let (oop_stored, oop_dropped, refused, claims) = {
        let slots = lock(&ctx.slots);
        (slots.oop_stored, slots.oop_dropped, slots.refused, slots.claimed.clone())
    };
    drop(ctx);
    // Receipts already in the queue (their senders are gone or detached).
    while let Ok(capture) = rx.try_recv() {
        if recorder.rows.failed.is_some() {
            recorder.totals.not_written += 1;
            continue;
        }
        if let Err(error) = recorder.record(capture) {
            lock(faults).note(now_us(), format!("{error:#}"));
        }
    }
    let (task_rows, empty) = tasks.classify(faults, args.sink);
    let mut extra = task_rows;
    if let (Some(m),Some(t))=(&meter,&transport){
        stats["stop"]=rpath::counters(t);
        let h=lock(&history);
        if !h.ok(){lock(faults).note(now_us(),"feedback incomplete");}
        extra.push(json!({"rec":"rpath_sink_v1","sink":args.sink,"digest":args.live_sha256,"t0":common.t0_us,
            "markers":m.evidence(),"history":&*h,"stats":stats,"label":super::s2a::LABEL}));
    }
    for mut drain in tasks.drains.iter().cloned() {
        drain["sink"] = json!(args.sink);
        extra.push(drain);
    }
    for d in &tasks.drains {
        if d["timed_out"] == true || d["abort_timed_out"] == true || d["unjoined"].as_array().is_some_and(|u| !u.is_empty()) {
            lock(faults).note(now_us(), format!("task drain incomplete: {d}"));
        }
    }
    for (kind, at) in &empty {
        recorder.totals.empty_tracks += 1;
        extra.push(json!({"rec":"s2a_empty_track", "sink":args.sink, "track":kind, "t_us":at,
            "meaning":EMPTY_MEANING, "label":super::s2a::LABEL}));
    }
    // CR4 cross-check: every accepted stream is accounted by exactly one
    // disposition row (a receipt, an error, a pre-object end or a row here).
    let mut s = lock(&audit.state);
    let (mut no_receipt, mut late, mut unaccounted) = (0u64, 0u64, s.pending.len() as u64);
    let mut stream_rows = Vec::new();
    for (serial, rec) in s.streams.iter_mut() {
        let end = rec.end.as_ref();
        let base = json!({"rec":"s2a_stream_end", "sink":args.sink, "stream":serial, "kind":rec.track,
            "group":rec.group, "alias":rec.alias, "accepted_us":rec.accepted_us, "admitted_us":rec.admitted_us,
            "wire_end":end.map(|e| e.kind), "wire_end_us":end.map(|e| e.t_us), "reset_code":end.and_then(|e| e.code),
            "wire_end_detail":end.and_then(|e| e.detail.clone()),
            "discarded":rec.discard});
        let faulty_end = end.is_some_and(|e| e.faulty() && e.t_us < stop_us);
        if let Some(discard) = &rec.discard {
            stream_rows.push(json!({"rec":"s2a_discard", "sink":args.sink, "stream":serial,
                "kind":rec.track, "group":rec.group, "rejection_us":end.map(|e| e.t_us),
                "discarded":discard, "class":"fault"}));
        }
        if rec.disposed {
            if rec.receipt_without_end {
                if let Some(e) = end {
                    late += 1;
                    if faulty_end {
                        lock(faults).note(e.t_us, format!("stream {serial} ended {} after its receipt row", e.kind));
                    }
                    let mut row = base;
                    row["disposition"] = json!("receipt_written_before_end");
                    row["class"] = json!(if faulty_end { "fault" } else { "outcome" });
                    stream_rows.push(row);
                }
            }
            continue;
        }
        let Some(e) = end else {
            unaccounted += 1;
            continue;
        };
        let key = rec.track.zip(rec.group);
        let state = key.and_then(|k| claims.get(&k).copied());
        let disposition = match (rec.admitted_us, state) {
            (None, _) => "not_admitted",
            (Some(_), Some(state)) => state,
            (Some(_), None) => "not_read",
        };
        // refused, oop_dropped, no_storage and a claimed group without an
        // object were counted when they happened; a stream the reader never
        // saw before the stop, or one never admitted, is counted here.
        let counted = matches!(disposition, "refused" | "oop_dropped" | "no_storage" | "claimed");
        let gap = matches!(disposition, "not_admitted") || (disposition == "not_read" && e.t_us < stop_us);
        let fault = faulty_end || counted || gap;
        if (faulty_end || gap) && !counted {
            lock(faults).note(e.t_us, format!("stream {serial} without a receipt ({disposition}, end {})", e.kind));
        }
        no_receipt += 1;
        rec.disposed = true;
        let mut row = base;
        row["disposition"] = json!(disposition);
        row["class"] = json!(if fault { "fault" } else { "outcome" });
        stream_rows.push(row);
    }
    if unaccounted > 0 {
        lock(faults).note(now_us(), format!("{unaccounted} accepted stream(s) without a reported end or a row"));
    }
    if s.records_dropped > 0 {
        lock(faults).note(now_us(), format!("{} stream record(s) beyond the record bound", s.records_dropped));
    }
    if s.outcomes_dropped > 0 {
        lock(faults).note(now_us(), format!("{} pre-object outcome row(s) beyond their bound", s.outcomes_dropped));
    }
    let interrupts = std::mem::take(&mut s.outcomes);
    let summary = json!({"accepted":s.accepted, "records":s.streams.len(), "records_dropped":s.records_dropped,
        "admitted":s.admitted, "rejected":s.rejected, "duplicate_end_reports":s.duplicate_ends,
        "rows_without_receipt":no_receipt, "late_end_rows":late, "pre_object_outcome_rows":interrupts.len(),
        "pre_object_outcomes_dropped":s.outcomes_dropped, "unaccounted":unaccounted});
    let oop_dropped = oop_dropped + s.excess;
    drop(s);
    report.streams = summary;
    report.oop = json!({"cap":OOP_CAP, "stored":oop_stored, "dropped":oop_dropped});
    report.stream_tasks = json!({"bound":bound, "peak":peak, "refused":refused});
    let fault_rows = std::mem::take(&mut lock(faults).rows);
    for row in &fault_rows {
        if row["rec"] == "s2a_rx_interrupt" {
            recorder.totals.interrupts += 1;
        } else if row["rec"] == "s2a_rx_error" {
            recorder.totals.errors += 1;
            recorder.totals.dups += usize::from(row["reason"] == "repeated group");
        }
    }
    recorder.totals.interrupts += interrupts.len();
    let pending: Vec<Value> = extra.into_iter().chain(interrupts).chain(stream_rows).chain(fault_rows).collect();
    // After a failed write every remaining row is refused and counted.
    let mut write_error = None;
    for mut row in pending {
        // Interruptions stay in bounded storage through network join. Resolve
        // them by serial here, before their first and only write.
        if row["rec"] == "s2a_rx_interrupt" {
            let state = lock(&audit.state);
            let track = row["stream"].as_u64().and_then(|n| state.streams.get(&n)).and_then(|r| r.track);
            row["kind"] = json!(track);
            row["track"] = json!(track);
            row["resolution"] = json!(if track.is_some() { "bound" } else { "unresolved" });
        }
        if let Err(error) = recorder.rows.put(row) {
            write_error.get_or_insert(error);
        }
    }
    *totals = std::mem::take(&mut recorder.totals);
    if let Some(error) = write_error {
        return Err(error.context("sink rows after the stop"));
    }
    early.map(|_| ())
}

/// Test-only instrumentation (sink_wire_tests): a synchronous recorder stall
/// on one key, an injected failure of the n-th receipt row write, and test
/// bounds. Compiled only under cfg(test).
#[cfg(test)]
pub(super) mod test_hooks {
    use super::Kind;
    use std::sync::{atomic::{AtomicU64, AtomicUsize, Ordering}, Mutex};
    /// (track name, group, milliseconds): stall once when recording this key.
    pub static STALL_ON: Mutex<Option<(&'static str, u64, u64)>> = Mutex::new(None);
    /// Fail the n-th receipt row write (1-based; 0 = never).
    pub static FAIL_RECEIPT_ROW: AtomicU64 = AtomicU64::new(0);
    pub static RECEIPT_ROWS: AtomicU64 = AtomicU64::new(0);
    /// Concurrent stream task bound (0 = the sink's own bound).
    pub static STREAM_TASK_BOUND: AtomicUsize = AtomicUsize::new(0);
    /// Fault row storage bound (0 = the sink's own bound).
    pub static FAULT_CAP: AtomicUsize = AtomicUsize::new(0);

    pub fn stall(kind: Kind, group: u64) {
        let hit = {
            let mut slot = STALL_ON.lock().unwrap();
            match *slot {
                Some((name, g, ms)) if name == kind.name() && g == group => { *slot = None; Some(ms) }
                _ => None,
            }
        };
        if let Some(ms) = hit {
            std::thread::sleep(std::time::Duration::from_millis(ms));
        }
    }

    pub fn fail_row() -> anyhow::Result<()> {
        let n = RECEIPT_ROWS.fetch_add(1, Ordering::SeqCst) + 1;
        if FAIL_RECEIPT_ROW.load(Ordering::SeqCst) == n {
            anyhow::bail!("injected row write failure (receipt row {n})");
        }
        Ok(())
    }
}

#[cfg(test)]
fn unit_ctx(bound: usize) -> (Arc<Ctx>, mpsc::Receiver<Capture>) {
    let (tx, rx) = mpsc::channel(8);
    (Arc::new(Ctx { sink: 0, planned: BTreeMap::new(), hard: TRACKS.into_iter().map(|k| (k, 64)).collect(),
        slots: Mutex::default(), tx, live: AtomicUsize::new(0), peak: AtomicUsize::new(0), bound,
        faults: Arc::new(Mutex::new(Faults::new(8))) }), rx)
}

/// S4: a track that ends before its first subgroup is an empty track; a
/// track closed with an error before its first subgroup stays a failure.
#[tokio::test]
async fn an_empty_track_is_recorded_and_an_error_close_still_fails() {
    let horizon = now_us() + 2_000_000;
    let (_cancel, cutoff) = Cutoff::new(horizon);
    let (ctx, _rx) = unit_ctx(4);
    let (writer, reader) = Track::new(TrackNamespace::from_utf8_path("unit"), "pc2").produce();
        let writer = writer.with_close_clock(now_us);
    drop(writer);
    let (got, _) = read_sink_track(Kind::Pc2, reader, ctx.clone(), cutoff.clone()).await;
    assert!(matches!(got, ReaderEnd::Empty));
    let (writer, reader) = Track::new(TrackNamespace::from_utf8_path("unit"), "pc1").produce();
        let writer = writer.with_close_clock(now_us);
    writer.close(ServeError::Internal("malformed".into())).unwrap();
    let (got, _) = read_sink_track(Kind::Pc1, reader, ctx, cutoff).await;
    assert!(matches!(got, ReaderEnd::Failed(_)));
}

/// CR1: one classifier. A queued own end of the session is a fault even
/// after the stop; a stop-observed end is excused only at or after the stop.
#[tokio::test]
async fn the_classifier_never_excuses_an_own_session_end_or_an_early_stop() {
    let mut tasks = Tasks::new();
    let faults: SharedFaults = Arc::new(Mutex::new(Faults::new(8)));
    tasks.net_stop_us = Some(1_000);
    tasks.reader_stop_us = Some(1_000);
    let mut set = JoinSet::new();
    let ends = [
        TaskEnd { name: "session".into(), end_us: 1_500, exit_us: 1_500, how: How::Session("Err(x)".into()) },
        TaskEnd { name: "reader tick".into(), end_us: 999, exit_us: 999, how: How::Stopped },
        TaskEnd { name: "reader pc0".into(), end_us: 1_000, exit_us: 1_000, how: How::Stopped },
        TaskEnd { name: "reader pc1".into(), end_us: 500, exit_us: 900, how: How::Reader(ReaderEnd::TrackEnded) },
        TaskEnd { name: "reader pc2".into(), end_us: 700, exit_us: 700, how: How::Reader(ReaderEnd::Failed("e".into())) },
    ];
    for end in ends {
        set.spawn(async move { end });
    }
    while let Some(j) = set.join_next_with_id().await {
        tasks.keep(j);
    }
    let (rows, _) = tasks.classify(&faults, 0);
    let class = |task: &str| rows.iter().find(|r| r["task"] == task).unwrap()["class"].clone();
    assert_eq!(class("session"), "fault");
    assert_eq!(class("reader tick"), "fault");
    assert_eq!(class("reader pc0"), "excused");
    assert_eq!(class("reader pc1"), "outcome");
    assert_eq!(class("reader pc2"), "fault");
    let f = lock(&faults);
    assert_eq!(f.count, 3);
    assert_eq!(f.first.as_ref().unwrap().0, 700);
}

#[tokio::test]
async fn rvs_queued_track_error() {
    for (mode, with_stop) in [(false,false),(true,false),(false,true),(true,true)] {
        let (ctx, _rx) = unit_ctx(4);
        let mut tasks = Tasks::new();
        let (writer, reader) = Track::new(TrackNamespace::from_utf8_path("unit"),"pc1").produce();
        let writer = writer.with_close_clock(now_us);
        let (w, g) = if mode { (None,Some(writer.subgroups().unwrap())) } else { (Some(writer),None) };
        let horizon=now_us()+40_000;
        let (cancel,cutoff)=Cutoff::new(horizon);
        tasks.spawn_reader(Kind::Pc1,reader,ctx.clone(),cutoff);
        tokio::task::yield_now().await;
        let e=ServeError::Internal("queued pre-horizon failure".into());
        if let Some(w)=w { w.close(e).unwrap(); } else { g.unwrap().close(e).unwrap(); }
        let failure=now_us();
        assert!(failure<horizon);
        tasks.reader_stop_us=Some(horizon);
        if with_stop {
            // Scheduler fixture. The current-thread executor's other work
            // delays the already runnable reader past its horizon.
            std::thread::sleep(std::time::Duration::from_millis(50));
            cancel.send_replace(true);
        }
        tasks.drain(false).await;
        let (rows,_)=tasks.classify(&ctx.faults,0);
        assert_eq!(lock(&ctx.faults).count, 1);
        assert_eq!(rows[0]["class"], "fault");
        assert!(rows[0]["end_us"].as_u64().unwrap() < horizon);
        assert!(rows[0]["result"].as_str().unwrap().contains("queued pre-horizon"));
        println!("RVS queued groups={mode} stop={with_stop} failure={failure} faults={} row={}",lock(&ctx.faults).count,rows[0]);
    }
}

#[tokio::test]
async fn rvs_group_failure_then_valid() {
    use moq_transport::serve::Subgroup;
    use bytes::Bytes;
    let (ctx,mut rx)=unit_ctx(4);
    let (writer,reader)=Track::new(TrackNamespace::from_utf8_path("unit"),"pc1").produce();
        let writer = writer.with_close_clock(now_us);
    let mut groups=writer.subgroups().unwrap();
    let fail=groups.create(Subgroup{group_id:0,subgroup_id:0,priority:1}).unwrap();
    fail.close(ServeError::Internal("injected group close".into())).unwrap();
    let mut good=groups.create(Subgroup{group_id:1,subgroup_id:0,priority:1}).unwrap();
    good.write(Bytes::from_static(b"survivor")).unwrap();
    drop(good);
    drop(groups);
    let (_cancel,cutoff)=Cutoff::new(now_us()+500_000);
    let (end,_) = read_sink_track(Kind::Pc1,reader,ctx.clone(),cutoff).await;
    let got=rx.try_recv().unwrap();
    println!("RVS group first={:?} survivor={} bytes={} terminal={}",lock(&ctx.faults).first,got.receipt.group,got.receipt.bytes,got.terminal);
    assert!(matches!(end,ReaderEnd::TrackEnded));
    assert_eq!(lock(&ctx.faults).count,1);
    assert_eq!(lock(&ctx.faults).rows[0]["detail"],"internal error: injected group close");
    assert_eq!((got.receipt.group,got.receipt.bytes,got.terminal),(1,8,"end"));
}

#[test]
fn rvs_map_size() {
    let a=SinkAudit{meter:None,sink:0,state:Mutex::new(AuditState{pending:Vec::with_capacity(1),planned:BTreeMap::from([((Kind::Tick,0),210)]),record_cap:1976,outcome_cap:720,..Default::default()}),
        faults:Arc::new(Mutex::new(Faults::new(256))),stop_us:AtomicU64::new(u64::MAX)};
    let track: TrackName="tick".into();
    for g in 1000..51000 {
        let serial=a.accepted();
        if g>=1016 { assert_eq!(lock(&a.state).streams.len(),OOP_CAP); }
        assert_eq!(a.admit_stream(serial,&track,g,0,0,true),g<1016);
        a.stream_end(&StreamReport{serial,alias:Some(0),track:Some(&track),group:Some(g),
            subgroup:Some(0),objects:1,end:&WireEnd::Fin});
        if g==5999 || g==50999 {
            let s=lock(&a.state);
            println!("RVS size accepted={} streams={} dropped={} groups={} by_key={} faults={}",s.accepted,s.streams.len(),s.records_dropped,s.groups.len(),s.by_key.len(),lock(&a.faults).count);
        }
    }
    let serial=a.accepted();
    assert!(a.admit_declared(serial,&track,0,0,0,true,210,true));
    let s=lock(&a.state);
    assert_eq!((s.groups.len(),s.by_key.len(),s.exceptional.len()),(1,1,OOP_CAP));
    assert_eq!((s.streams.len(),s.excess),(OOP_CAP+1,50_000-OOP_CAP as u64));
}

#[test]
fn rvs_declarations_and_late_alias_use_reserved_storage() {
    let audit = SinkAudit {
        meter: None, sink: 0, stop_us: AtomicU64::new(u64::MAX),
        faults: Arc::new(Mutex::new(Faults::new(8))),
        state: Mutex::new(AuditState {
            planned: (0..3).map(|g| ((Kind::Tick,g),210)).collect(),
            pending: Vec::with_capacity(2), record_cap: 5, ..Default::default()
        }),
    };
    let tick: TrackName = "tick".into();
    for (group, bytes, normal) in [(0,209,true),(1,210,false)] {
        let id = audit.accepted();
        assert!(!audit.admit_declared(id,&tick,group,0,0,true,bytes,normal));
    }
    let early = audit.accepted();
    audit.stream_end(&StreamReport { serial: early, alias: Some(10), track: None, group: None,
        subgroup: None, objects: 0, end: &WireEnd::BeforeObject {reason:"interrupted".into(),reset_code:None} });
    audit.alias_bound(early,10,&tick);
    audit.alias_bound(early,10,&"pc2".into());
    assert_eq!(lock(&audit.state).streams[&early].track, Some(Kind::Tick));
    let good = audit.accepted();
    assert!(audit.admit_declared(good,&tick,2,0,0,true,210,true));
    assert_eq!(lock(&audit.state).by_key.len(),1);
}

#[tokio::test]
async fn rvlast_queued_done() {
    for (mode, delayed) in [(false,false),(true,false),(false,true),(true,true)] {
        let (ctx, _rx) = unit_ctx(4);
        let mut tasks = Tasks::new();
        let (writer, reader) = Track::new(TrackNamespace::from_utf8_path("unit"),"pc1").produce();
        let writer = writer.with_close_clock(now_us);
        let (w, g) = if mode { (None,Some(writer.subgroups().unwrap())) } else { (Some(writer),None) };
        let horizon=now_us()+40_000;
        let (cancel,cutoff)=Cutoff::new(horizon);
        tasks.spawn_reader(Kind::Pc1,reader,ctx.clone(),cutoff);
        tokio::task::yield_now().await;
        if let Some(w)=w { w.close(ServeError::Done).unwrap(); } else { g.unwrap().close(ServeError::Done).unwrap(); }
        assert!(now_us()<horizon);
        tasks.reader_stop_us=Some(horizon);
        if delayed {
            std::thread::sleep(std::time::Duration::from_millis(50));
            cancel.send_replace(true);
        }
        tasks.drain(false).await;
        let (rows,empty)=tasks.classify(&ctx.faults,0);
        let f=lock(&ctx.faults);
        assert_eq!(f.count, 0); assert_eq!(empty.len(), usize::from(!mode));
        println!("RVLAST Done groups={mode} delayed={delayed} empty={} faults={} first={:?} row={}",empty.len(),f.count,f.first,rows[0]);
    }
}
