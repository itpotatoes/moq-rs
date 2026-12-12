//! The single owner of the publisher→relay connection: the decision crate's
//! state, the writer records, the claim table and the sidecar evidence.
//!
//! Batch time (S1): every batch first detaches all queued writer callbacks,
//! then samples the clock. That sample is the batch time; every consumed
//! callback was stamped before it was sent, so before the sample. Later
//! arrivals wait for the next batch. Every due boundary is computed at the
//! batch time. Nothing is backdated.
use super::{
    content::Content,
    profile::{Caps, AUDIT_BATCH_RESERVE},
    sidecar::Sidecar,
    ticket::{self, Callback, Claims, Note, Return, Revoke, Status, Ticket, STOP_CANCEL, STOP_CLEANUP,
             STOP_NONE, STOP_SHUTDOWN},
};
use super::super::plan::Kind;
use crate::now_us;
use anyhow::{bail, ensure, Context, Result};
use bytes::Bytes;
use moq_transport::serve::{Subgroup, SubgroupsWriter};
use mv_chooser::{
    audit::{Input, Journal},
    Action, Admission, Class, Event, PermitId, Rates, Snapshot, Stop, Terminal,
};
use serde_json::{json, Value};
use std::{
    collections::{BTreeMap, BTreeSet, VecDeque},
    sync::{atomic::Ordering, Arc},
};
use tokio::sync::Notify;

/// One permit as the owner sees it: its own return channel and the
/// evidence already forwarded to the crate.
pub(in crate::mv) struct Writer {
    pub kind: Kind,
    pub group: u64,
    pub w: u32,
    ret: Return,
    opened: bool,
    started: bool,
    prefix: u32,
    terminal: Option<Terminal>,
    claimed: bool,
    /// Absolute time at which the owner requested a local stop (S3).
    stop_us: Option<u64>,
    /// Stamp of the transport's acknowledgement of that stop (T4): the
    /// forwarder observed it on its stop branch. Kept apart from the drop.
    stop_ack_us: Option<u64>,
    /// The terminal's own callback stamp and the transport return that
    /// produced it, kept in memory before any audit write (T6).
    terminal_us: Option<u64>,
    returned: Option<String>,
}

/// Callback rows and crate events translated from a detached buffer whose
/// rows could not be written: the writer state is already updated; rows and
/// events are carried into the next batch (T6).
pub(in crate::mv) struct Carry {
    rows: Vec<Value>,
    events: Vec<Event>,
    terminal: BTreeSet<PermitId>,
}

/// A terminal, input or internal state outside the expected set of this
/// fixed topology (S3, S5, S7). Each fails the run; the earliest is named.
#[derive(Debug, Clone)]
pub(in crate::mv) struct Fault {
    pub t_us: u64,
    pub kind: &'static str,
    pub what: String,
}

/// Outcome of one wake that applied a batch.
#[derive(Debug, Default)]
pub(in crate::mv) struct Applied {
    pub batch: u64,
    pub admissions: Vec<Admission>,
    pub settled: Vec<PermitId>,
    pub stops_forwarded: Vec<(PermitId, Stop)>,
    pub stops_suppressed: Vec<PermitId>,
    /// The crate's actions of this batch, for inspection.
    pub actions: Vec<Action>,
}

pub(in crate::mv) struct Owner<'a> {
    pub broker: Option<crate::mv::rpath::broker::Broker>,
    pub journal: Journal,
    pub content: Arc<Content>,
    pub claims: Claims,
    pub wake: Arc<Notify>,
    pub writers: BTreeMap<PermitId, Writer>,
    /// Settled records keep their receivers through drain, so a callback
    /// after a terminal is still observed (and never forwarded).
    pub settled: BTreeMap<PermitId, Writer>,
    pub tracks: BTreeMap<Kind, SubgroupsWriter>,
    pub routes: BTreeSet<Kind>,
    pub sidecar: &'a mut Sidecar,
    pub caps: Caps,
    pub rates: VecDeque<(u64, Rates)>,
    pub reports: VecDeque<(u64, Snapshot)>,
    /// Configured horizon (crate µs): immutable (S2).
    pub horizon_us: u64,
    /// Early stop (crate µs) requested after the first fault (S2).
    pub early_stop_us: Option<u64>,
    pub shutdown_sent: bool,
    pub cancels: BTreeSet<PermitId>,
    pub queue: BTreeMap<u32, Class>,
    pub buffered: Vec<Callback>,
    pub last_batch_us: Option<u64>,
    pub high_queue: usize,
    pub high_writers: usize,
    /// Peak of planned bytes exposed but not yet settled (S8).
    pub high_unsettled_bytes: u64,
    /// Bytes held by the track store's history: every exposed object stays
    /// readable there after settlement; nothing is evicted (S8).
    pub history_bytes: u64,
    pub anomalies: u64,
    /// Batches successfully applied (equals the crate's batch number).
    pub batches: u64,
    pub poll: u64,
    pub watermarks: Vec<(u64,u32,u64)>,
    /// Faults found while applying batches; drained by the driver.
    pub faults: Vec<Fault>,
    /// Committed admissions without a writer record (only if staging
    /// itself failed): kept so a failed drain can persist their keys.
    pub orphans: Vec<PermitId>,
    /// Absolute t0 (µs).
    pub t0_us: u64,
    /// Translated callbacks whose rows were not written yet (T6).
    pub carry: Option<Carry>,
    /// The outstanding keys were persisted (S7, T6).
    pub outstanding_persisted: bool,
}

fn class_index(c: Class) -> usize {
    c as usize
}

fn key(k: PermitId) -> Value {
    json!({"generation":k.generation, "membership":k.membership, "id":k.id, "serial":k.serial})
}

impl Owner<'_> {
    pub fn closed(&self) -> bool {
        self.journal.state().closed()
    }

    /// The instant at which Shutdown is due: the configured horizon or an
    /// earlier stop requested after a fault.
    pub fn stop_target(&self) -> u64 {
        self.early_stop_us.map_or(self.horizon_us, |s| s.min(self.horizon_us))
    }

    /// Next instant (crate µs) at which a batch is due without any input.
    pub fn next_target(&self) -> Option<u64> {
        let internal = self.journal.state().next_wake();
        let script = [self.rates.front().map(|r| r.0), self.reports.front().map(|r| r.0)];
        let stop = (!self.shutdown_sent).then_some(self.stop_target());
        internal.into_iter().chain(script.into_iter().flatten()).chain(stop).min()
    }

    /// Ask the crate to stop one committed permit (test and future policy hook).
    #[allow(dead_code)]
    pub fn request_cancel(&mut self, token: PermitId) {
        self.cancels.insert(token);
    }

    /// Detach every pending callback into the buffer, per writer in order.
    pub fn collect(&mut self) {
        if !self.closed(){
            if let Some(b)=&mut self.broker{ b.detach(); }
        }
        self.watermarks.clear();
        for (k, w) in &mut self.writers {
            let mut cut = w.ret.cut.lock().unwrap();
            let stamp = now_us();
            while let Ok(mut cb) = w.ret.rx.try_recv() {
                cb.detached = stamp;
                self.buffered.push(cb);
            }
            self.watermarks.push((k.serial,cut.1,stamp));
            cut.0 = self.poll;
        }
        // A settled sender is consumed. Any further observation is a fault.
        for w in self.settled.values_mut() {
            while let Ok(cb) = w.ret.rx.try_recv() { self.buffered.push(cb); }
        }
    }

    /// Planned bytes exposed whose writer has not reported a terminal.
    pub fn unsettled_bytes(&self) -> u64 {
        self.writers.values().filter(|w| w.terminal.is_none()).map(|w| u64::from(w.w)).sum()
    }

    fn fault(&mut self, t_us: u64, kind: &'static str, what: String) {
        self.faults.push(Fault { t_us, kind, what });
    }

    /// Translate buffered callbacks into crate events and classify every
    /// terminal (S3). Duplicates, zero writes and anything after a terminal
    /// stay in the sidecar only.
    ///
    /// T6: two phases. First the whole detached buffer is applied to the
    /// writer records in memory (terminal identity, stamp, prefix and the
    /// transport return), every fault is recorded and the rows are built,
    /// with progress coalesced per key and anomalies per key and kind, so the
    /// rows of one batch are bounded by the keys it touches, not by the
    /// number of callbacks. Then the rows are sized before writing.  If they cannot be written, nothing already applied is lost:
    /// rows and events are carried into the next batch.
    pub(in crate::mv) fn translate(&mut self, batch: u64, batch_abs: Option<u64>)
        -> Result<(Vec<Event>, BTreeSet<PermitId>)> {
        self.absorb(batch_abs);
        self.emit(batch)
    }

    /// Phase 1 of [`Self::translate`]: apply every detached callback to the
    /// writer records and record every fault, without any write. Rows and
    /// events accumulate in `carry`.
    pub(in crate::mv) fn absorb(&mut self, batch_abs: Option<u64>) {
        let (mut rows, mut events, mut terminal) = match self.carry.take() {
            Some(c) => (c.rows, c.events, c.terminal),
            None => (Vec::new(), Vec::new(), BTreeSet::new()),
        };
        let buffered = std::mem::take(&mut self.buffered);
        let mut faults = Vec::new();
        let mut last_row: BTreeMap<PermitId, usize> = BTreeMap::new();
        let mut last_event: BTreeMap<PermitId, usize> = BTreeMap::new();
        let mut anomaly_row: BTreeMap<(PermitId, &'static str), usize> = BTreeMap::new();
        for cb in buffered {
            let k = cb.token;
            let in_settled = self.settled.contains_key(&k);
            let Some(w) = self.writers.get_mut(&k).or_else(|| self.settled.get_mut(&k)) else {
                faults.push((cb.t_us, format!("callback for a permit this owner never issued: {k:?} (note {:?})", cb.note)));
                self.anomalies += 1;
                rows.push(json!({"rec":"s2a_callback", "forward":false, "token":key(k), "seq":cb.seq, "seq_end":cb.seq,
                    "poll":self.poll,"inserted":cb.inserted,"inserted_last":cb.inserted,"detached":cb.detached,
                "after_poll":cb.interval,"header_seq":(cb.note==Note::Accepted(32)).then_some(cb.seq),
                "coalesced":1, "t_us":cb.t_us, "t_first_us":cb.t_us, "note":format!("{:?}", cb.note), "observation":cb.note, "last_observation":cb.note,
                    "event":null, "forwarded":null, "anomaly":"callback for a permit this owner never issued",
                    "class":null, "open_attempt_us":null}));
                continue;
            };
            let mut forward = None;
            let mut anomaly: Option<&'static str> = None;
            let mut class: Option<&'static str> = None;
            if w.terminal.is_some() || in_settled {
                anomaly = Some("callback after terminal");
            } else {
                match cb.note {
                    Note::Claimed => w.claimed = true,
                    Note::Opened => {
                        w.opened = true;
                        forward = Some(Event::Open(k));
                    }
                    Note::FirstWrite if w.opened => {
                        w.started = true;
                        forward = Some(Event::Start(k));
                    }
                    Note::FirstWrite => anomaly = Some("first write before open"),
                    Note::Accepted(cum) if w.started && cum > w.prefix && cum <= w.w => {
                        w.prefix = cum;
                        forward = Some(Event::Prefix(k, cum));
                    }
                    Note::Accepted(_) => anomaly = Some("non-increasing or oversize prefix"),
                    Note::AcceptedZero => anomaly = Some("zero-byte write"),
                    Note::DuplicateOpen => anomaly = Some("duplicate callback, first kept"),
                    Note::StopAck { .. } => {
                        let requested = w.ret.stop.load(Ordering::SeqCst) != STOP_NONE
                            && w.stop_us.is_some_and(|s| s <= cb.t_us);
                        if !requested {
                            anomaly = Some("stop acknowledged without a prior local stop request");
                        } else if w.stop_ack_us.is_some() {
                            anomaly = Some("duplicate stop acknowledgement, first kept");
                        } else {
                            w.stop_ack_us = Some(cb.t_us);
                        }
                    }
                    Note::Finish(status) => {
                        let t = match status {
                            Status::Forwarded if w.opened && w.started && w.prefix == w.w => Terminal::Success,
                            Status::Forwarded => {
                                anomaly = Some("forwarded without complete evidence");
                                Terminal::LocalFailure
                            }
                            Status::Error if w.opened => Terminal::LocalFailure,
                            Status::Error => Terminal::OpenError,
                            Status::OpenTimeout => Terminal::Timeout,
                            Status::Reset => Terminal::Reset,
                        };
                        forward = Some(Event::Finish(k, t));
                    }
                    Note::Dropped { stop } => {
                        let t = if stop == STOP_SHUTDOWN { Terminal::Shutdown } else { Terminal::TaskDrop };
                        forward = Some(Event::Finish(k, t));
                    }
                    Note::Revoked(why) => {
                        let t = match why {
                            Revoke::NoRoute => Terminal::NoRoute,
                            Revoke::Skip => Terminal::Skip,
                            Revoke::Teardown | Revoke::Cleanup
                                if w.ret.stop.load(Ordering::SeqCst) == STOP_SHUTDOWN => Terminal::Shutdown,
                            Revoke::Teardown | Revoke::Cleanup => Terminal::TaskDrop,
                            Revoke::Expose | Revoke::Identity => Terminal::LocalFailure,
                        };
                        forward = Some(Event::Finish(k, t));
                    }
                }
                if let Some(Event::Finish(_, t)) = &forward {
                    // Preserved before any write (T6).
                    w.terminal = Some(*t);
                    w.terminal_us = Some(cb.t_us);
                    w.returned = Some(format!("{:?}", cb.note));
                    // S3: expected terminals of this fixed topology. A stop
                    // excuses a terminal only if the owner requested it first;
                    // a writer that dropped its handoff is excused only if the
                    // transport acknowledged the stop before the drop (T4).
                    // A revocation under the claim-table lock is the owner's
                    // own act and needs no acknowledgement.
                    let stop = w.ret.stop.load(Ordering::SeqCst);
                    let prior = w.stop_us.is_some_and(|s| s <= cb.t_us);
                    let dropped = matches!(cb.note, Note::Dropped { .. });
                    let acked = !dropped || w.stop_ack_us.is_some_and(|a| a <= cb.t_us);
                    let c = match t {
                        Terminal::Success => "expected",
                        Terminal::Skip if stop == STOP_CANCEL && prior => "expected",
                        Terminal::Shutdown if stop == STOP_SHUTDOWN && prior && acked => "expected",
                        Terminal::TaskDrop if stop == STOP_CANCEL && prior && acked => "expected",
                        Terminal::TaskDrop if stop == STOP_CLEANUP && prior => "cleanup",
                        _ => "fault",
                    };
                    class = Some(c);
                    if c == "fault" {
                        let why = match t {
                            Terminal::Shutdown if prior && stop == STOP_SHUTDOWN =>
                                "Shutdown by a dropped handoff without a transport acknowledgement of the stop",
                            Terminal::TaskDrop if prior && stop == STOP_CANCEL =>
                                "TaskDrop by a dropped handoff without a transport acknowledgement of the stop",
                            Terminal::Shutdown => "Shutdown before the requested teardown",
                            Terminal::TaskDrop => "TaskDrop without a prior local stop",
                            Terminal::Skip => "Skip without a prior local cancel",
                            _ => "unexpected terminal in this fixed topology",
                        };
                        faults.push((cb.t_us, format!("{t:?} for {k:?}: {why} (note {:?})", cb.note)));
                    }
                }
            }
            // S1 guard: a consumed callback is never stamped after its batch.
            if batch_abs.is_some_and(|b| forward.is_some() && cb.t_us > b) {
                faults.push((cb.t_us, format!("callback for {k:?} stamped after its batch time {batch_abs:?}")));
            }
            if anomaly.is_some() {
                self.anomalies += 1;
            }
            // Bounded evidence: an anomaly without a forwarded event is
            // coalesced per key and kind; progress per key.
            if let (Some(kind), None) = (anomaly, &forward) {
                if let Some(&i) = anomaly_row.get(&(k, kind)) {
                    let r = &mut rows[i];
                    r["seq_end"] = json!(cb.seq);
                    r["t_us"] = json!(cb.t_us);
                    r["coalesced"] = json!(r["coalesced"].as_u64().unwrap_or(1) + 1);
                    continue;
                }
                anomaly_row.insert((k, kind), rows.len());
            }
            if let Some(Event::Prefix(_, cum)) = &forward {
                if let (Some(&i), Some(&e)) = (last_row.get(&k), last_event.get(&k)) {
                    if rows[i]["event"].get("Prefix").is_some() {
                        let merged = Event::Prefix(k, *cum);
                        let r = &mut rows[i];
                        r["last_observation"] = json!(cb.note);
                        r["inserted_last"] = json!(cb.inserted);
                        if cb.note==Note::Accepted(32) { r["header_seq"]=json!(cb.seq); }
                        r["event"] = serde_json::to_value(&merged).unwrap_or(Value::Null);
                        r["forwarded"] = json!(format!("{merged:?}"));
                        r["seq_end"] = json!(cb.seq);
                        r["t_us"] = json!(cb.t_us);
                        r["coalesced"] = json!(r["coalesced"].as_u64().unwrap_or(1) + 1);
                        events[e] = merged;
                        continue;
                    }
                }
            }
            if let Some(e) = &forward {
                if matches!(e, Event::Finish(..)) {
                    terminal.insert(k);
                }
            }
            rows.push(json!({
                "rec":"s2a_callback", "forward":forward.is_some(), "token":key(k), "seq":cb.seq, "seq_end":cb.seq,
                "poll":self.poll,"inserted":cb.inserted,"inserted_last":cb.inserted,"detached":cb.detached,
                "after_poll":cb.interval,"header_seq":(cb.note==Note::Accepted(32)).then_some(cb.seq),
                "coalesced":1, "t_us":cb.t_us, "t_first_us":cb.t_us, "note":format!("{:?}", cb.note), "observation":cb.note, "last_observation":cb.note,
                "event":forward.as_ref().map(|e| serde_json::to_value(e).ok()),
                "forwarded":forward.as_ref().map(|e| format!("{e:?}")), "anomaly":anomaly, "class":class,
                "open_attempt_us":(cb.note == Note::Claimed).then_some(cb.t_us),
            }));
            if anomaly.is_none() || forward.is_some() {
                last_row.insert(k, rows.len() - 1);
            }
            if let Some(e) = forward {
                events.push(e);
                last_event.insert(k, events.len() - 1);
            }
        }
        // Faults are recorded before any write (T6).
        for (t, what) in faults {
            self.fault(t, "terminal", what);
        }
        self.carry = Some(Carry { rows, events, terminal });
    }

    /// Phase 2 of [`Self::translate`]: reserve the absorbed rows and carry
    /// any unwritten suffix (with its events) on failure.
    fn emit(&mut self, batch: u64) -> Result<(Vec<Event>, BTreeSet<PermitId>)> {
        let Some(Carry { mut rows, events, terminal }) = self.carry.take() else {
            return Ok((Vec::new(), BTreeSet::new()));
        };
        for r in rows.iter_mut() {
            let fwd = r["forward"] == json!(true);
            r["batch"] = if fwd { json!(batch) } else { Value::Null };
            r["before_batch"] = json!(batch);
        }
        match self.sidecar.write_pending(&mut rows) {
            Ok(()) => Ok((events, terminal)),
            Err(error) => {
                let n = rows.len();
                self.carry = Some(Carry { rows, events, terminal });
                Err(error.context(format!("{n} callback rows not written; writer state kept, rows and events carried to the next batch")))
            }
        }
    }

    /// First-order missed boundaries at a batch (M-1): the parked state's
    /// boundaries before `now`, plus the deterministic purge instants of
    /// releases missed in this gap. Flips of parts released in the gap are
    /// contingent and unknown.
    fn missed(&self, now: u64) -> Result<(Vec<u64>, Vec<u64>)> {
        let state = self.journal.state();
        let parked: BTreeSet<u64> = state.wakes_until(now).map_err(anyhow::Error::msg)?
            .into_iter().filter(|&b| b < now).collect();
        let expiries: BTreeSet<u64> = self.content.by_id.values()
            .filter(|e| e.release_us < now && self.last_batch_us.is_none_or(|l| e.release_us > l))
            .map(|e| e.expiry_us.saturating_add(1)).filter(|&x| x < now).collect();
        Ok((parked.into_iter().collect(), expiries.into_iter().collect()))
    }

    /// Production wake (S1): detach every queued input, then sample the
    /// clock; that sample is the batch time. `armed` is the target the
    /// driver waited for, kept apart from the trigger (M-1).
    pub fn wake_now(&mut self, trigger: &str, armed: Option<u64>, requested: Option<u64>) -> Result<Option<Applied>> {
        if trigger == "after_close" {
            self.collect();
            return self.apply(now_us().saturating_sub(self.t0_us), trigger, armed, requested, None);
        }
        ensure!(self.poll < 32768, "poll evidence exhausted");
        self.poll += 1;
        let begin = now_us();
        self.collect();
        let abs = now_us();
        let cut = self.broker.as_ref().map(|b| (b.cut_us,b.through));
        let applied = if abs < self.t0_us { None } else {
            self.apply(abs - self.t0_us, trigger, armed, requested, Some(abs))?
        };
        self.sidecar.row(json!({"rec":"s2a_poll","ordinal":self.poll,"begin":begin,
            "selected":trigger,"armed":armed,"requested":requested,"cut":cut,"queues":self.watermarks,
            "sample":abs,"batch":applied.as_ref().map(|a|a.batch),"finished":now_us()}))?;
        Ok(applied)
    }

    /// Test wake: detach, then apply at the given crate time.
    #[cfg(test)]
    pub fn wake(&mut self, now: u64, trigger: &str, requested: Option<u64>) -> Result<Option<Applied>> {
        self.collect();
        self.apply(now, trigger, requested, requested, None)
    }

    /// One batch at crate time `now`. Returns `None` when nothing is due (no
    /// batch, no row in the decision log).
    fn apply(&mut self, now: u64, trigger: &str, armed: Option<u64>, requested: Option<u64>,
             batch_abs: Option<u64>) -> Result<Option<Applied>> {
        if self.closed() {
            let late = std::mem::take(&mut self.buffered);
            for cb in late {
                self.anomalies += 1;
                self.sidecar.row(json!({"rec":"s2a_callback", "batch":null, "token":key(cb.token),
                    "seq":cb.seq, "t_us":cb.t_us, "note":format!("{:?}", cb.note), "observation":cb.note, "last_observation":cb.note,
                    "forwarded":null, "anomaly":"callback after close"}))?;
            }
            return Ok(None);
        }
        ensure!(self.last_batch_us.is_none_or(|t| t <= now), "backward clock");
        let state = self.journal.state();
        let next_internal = state.next_wake();
        let due_internal = next_internal.is_some_and(|w| w <= now);
        let due_rates = self.rates.front().is_some_and(|r| r.0 <= now);
        let due_reports = self.reports.front().is_some_and(|r| r.0 <= now);
        let due_shutdown = !self.shutdown_sent && now >= self.stop_target();
        let live_due=self.broker.as_ref().is_some_and(|b|!b.pending.is_empty());
        let due = live_due || due_internal || due_rates || due_reports || due_shutdown || !self.cancels.is_empty();
        if self.buffered.is_empty() && self.carry.is_none() && !due {
            return Ok(None);
        }
        // S7/S8: reserve audit space for this batch before applying it.
        if let Some(left) = self.sidecar.remaining_normal() {
            if left < AUDIT_BATCH_RESERVE && !self.sidecar.reserve_mode() {
                self.sidecar.enter_reserve();
                bail!("audit storage: {left} B left before the final reserve, below the {AUDIT_BATCH_RESERVE} B batch reserve");
            }
        }
        let audit_before = self.sidecar.total();
        let (missed, missed_release_expiries) = self.missed(now)?;
        let cancels: Vec<PermitId> = std::mem::take(&mut self.cancels).into_iter().collect();
        let batch = self.batches + 1;
        // All completions and returns of this wake first, then the owner's
        // own stop requests for keys still outstanding at the batch start.
        let (callbacks, terminal) = self.translate(batch, batch_abs)?;
        if callbacks.is_empty() && !due {
            // Only sidecar-level notes (claims, duplicates): no crate input.
            self.sidecar.flush()?;
            return Ok(None);
        }
        let mut events = Vec::new();
        let mut cancel_rows = Vec::new();
        for k in cancels {
            match self.writers.get_mut(&k) {
                Some(w) if w.ret.stop.load(Ordering::SeqCst) != STOP_NONE => {
                    cancel_rows.push((k, "stop already requested"));
                }
                Some(w) if w.terminal.is_none() || terminal.contains(&k) => {
                    w.ret.stop.store(STOP_CANCEL, Ordering::SeqCst);
                    w.stop_us = Some(now_us());
                    events.push(Event::CancelPermit(k));
                    cancel_rows.push((k, "submitted"));
                }
                _ => cancel_rows.push((k, "already settled before this batch")),
            }
        }
        events.extend(callbacks);
        let mut observations = Vec::new();
        while self.rates.front().is_some_and(|r| r.0 <= now) {
            let (at, r) = self.rates.pop_front().unwrap();
            observations.push(json!({"kind":"rates", "at_us":at, "late_us":now - at}));
            events.push(Event::Rates(r));
        }
        while self.reports.front().is_some_and(|r| r.0 <= now) {
            let (at, s) = self.reports.pop_front().unwrap();
            observations.push(json!({"kind":"report", "seq":s.seq, "at_us":at, "late_us":now - at}));
            events.push(Event::Report(s));
        }
        if let Some(b)=&mut self.broker {
            let arrivals=std::mem::take(&mut b.pending);
            let (pair,disposition)=b.table.apply(&arrivals,now,due_shutdown || self.shutdown_sent)?;
            observations.push(json!({"kind":"feedback_v1","cut_us":b.cut_us,"through":b.through,"cut":arrivals,"state":disposition,"assembled":now_us()}));
            if !pair.is_empty(){
                events.extend(pair);
                let mut preview=self.journal.state().clone();
                let test=mv_chooser::apply_batch(&mut preview,now,&events).map_err(anyhow::Error::msg)?;
                ensure!(!test.actions.iter().any(|a|matches!(a,Action::RejectRates(_)|Action::RejectReport(..))),
                    "preflight rejected live update");
            }
        }
        if due_shutdown {
            events.push(Event::Shutdown);
            self.shutdown_sent = true;
        }
        let input = Input { now_us: now, trigger: trigger.to_owned(), events };
        // Mirror the exact input before submitting it, flushed, so a later
        // failure (including a failed drain) never loses the batch.
        self.sidecar.input(batch, &input)?;
        self.sidecar.row(json!({
            "rec":"s2a_wake", "batch":batch, "trigger":trigger, "armed_target_us":armed,
            "requested_us":requested, "actual_us":now, "batch_abs_us":batch_abs,
            "lag_us":requested.map(|r| now.saturating_sub(r)),
            "missed_boundaries":missed, "missed_release_expiries":missed_release_expiries,
            "missed_order":"first-order: parked-state boundaries plus purge instants of releases missed in this gap; contingent flips unknown",
            "observations":observations,
            "cancels":cancel_rows.iter().map(|(k, why)| json!({"token":key(*k), "result":why})).collect::<Vec<_>>(),
            "shutdown":due_shutdown.then(|| if self.early_stop_us.is_some_and(|s| s < self.horizon_us && now >= s) {"early_stop"} else {"horizon"}),
        }))?;
        let (b, admissions) = match self.journal.batch(&input) {
            Ok(result) => result,
            Err(why) => {
                self.sidecar.row(json!({"rec":"s2a_rejected_batch", "batch":batch, "error":why,
                    "input":&input}))?;
                self.sidecar.flush()?;
                bail!("batch {batch} rejected by the decision crate: {why}");
            }
        };
        let committed=now_us();
        self.sidecar.set_journal_bytes(self.journal.record_len() as u64);
        ensure!(b.batch == batch, "batch numbering drift");
        self.batches = batch;
        self.last_batch_us = Some(now);
        let stamp = batch_abs.unwrap_or_else(now_us);
        let mut applied = Applied { batch, ..Default::default() };
        let mut credit_error = None;
        for action in &b.actions {
            match action {
                Action::Enqueue(id) => {
                    let class = self.content.by_id[id].class();
                    self.queue.insert(*id, class);
                }
                Action::Retire(id, _) => {
                    self.queue.remove(id);
                }
                Action::CreditReturn(k, ..) => match self.writers.remove(k) {
                    Some(w) if w.terminal.is_some() => {
                        self.settled.insert(*k, w);
                        applied.settled.push(*k);
                    }
                    Some(w) => {
                        self.writers.insert(*k, w);
                        credit_error.get_or_insert(format!("credit returned before the writer's terminal: {k:?}"));
                    }
                    None => {
                        credit_error.get_or_insert(format!("credit return for an unknown writer: {k:?}"));
                    }
                },
                // S5: any installation rejection is fatal.
                Action::RejectReport(seq, why) => {
                    self.fault(stamp, "input", format!("scripted report {seq} rejected at installation: {why}"));
                }
                Action::RejectRates(sample) => {
                    self.fault(stamp, "input", format!("scripted rates sampled at {sample} rejected at installation"));
                }
                _ => {}
            }
        }
        // Stop responses only after every return of this batch is known.
        // Every stop request gets its own row (T2/T4 stop evidence), written
        // after all state changes of this batch.
        let mut stop_rows = Vec::new();
        for action in &b.actions {
            if let Action::StopRequested(k, why) = *action {
                let Some(w) = self.writers.get_mut(&k) else {
                    applied.stops_suppressed.push(k);
                    continue;
                };
                w.ret.stop.store(if why == Stop::Shutdown { STOP_SHUTDOWN } else { STOP_CANCEL }, Ordering::SeqCst);
                let stop_us = *w.stop_us.get_or_insert(now_us());
                let revoke = if why == Stop::Shutdown { Revoke::Teardown } else { Revoke::Skip };
                let (path, delivered) = if self.claims.revoke(w.kind, w.group, revoke) {
                    ("revoked_unclaimed", None)
                } else if let Some(tx) = w.ret.stop_tx.take() {
                    // A writer that already finished has dropped its
                    // receiver; its own terminal is in its channel.
                    ("signalled", Some(tx.send(()).is_ok()))
                } else {
                    ("already_signalled", None)
                };
                stop_rows.push(json!({"rec":"s2a_stop_request", "batch":batch, "token":key(k),
                    "why":format!("{why:?}"), "t_us":stop_us, "path":path, "delivered":delivered,
                    "scope":"reset 0x1 only if the stream was already open; before open the attempt is dropped; \
                             a delivered signal is not an acknowledgement (see the writer's StopAck)"}));
                applied.stops_forwarded.push((k, why));
            }
        }
        for row in stop_rows {
            self.sidecar.row(row)?;
        }
        // S7: guards for the whole returned batch before any fallible exposure.
        let mut staged = VecDeque::new();
        let mut stage_error = None;
        for a in admissions.iter().copied() {
            self.queue.remove(&a.token.id);
            if stage_error.is_some() {
                self.orphans.push(a.token);
                continue;
            }
            match self.stage(batch, now, a) {
                Ok(s) => staged.push_back(s),
                Err(error) => {
                    self.orphans.push(a.token);
                    stage_error = Some(error);
                }
            }
        }
        let veto=self.broker.is_some() && b.actions.iter().any(|a|matches!(a,Action::RejectRates(_)|Action::RejectReport(..)));
        let mut expose_error = stage_error.or_else(||veto.then(||anyhow::anyhow!("rejected live batch")));
        while let Some(s) = staged.pop_front() {
            if expose_error.is_some() {
                self.retire_unexposed(s)?;
                continue;
            }
            if let Err(error) = self.expose(s) {
                expose_error = Some(error);
            }
        }
        applied.admissions = admissions;
        applied.actions = b.actions.clone();
        let s = self.journal.state();
        let mut depth = [0usize; 3];
        for c in self.queue.values() {
            depth[class_index(*c)] += 1;
        }
        let unsettled = self.unsettled_bytes();
        self.high_queue = self.high_queue.max(self.queue.len());
        self.high_writers = self.high_writers.max(self.writers.len());
        self.high_unsettled_bytes = self.high_unsettled_bytes.max(unsettled);
        self.sidecar.row(json!({
            "rec":"s2a_state","finished_us":now_us(), "batch":batch, "t_us":now,"commit_execution_us":committed, "queue":{"tick":depth[0], "base":depth[1], "optional":depth[2]},
            "outstanding":s.outstanding(), "balances":s.balances(), "unsettled_writer_bytes":unsettled,
            "track_history_bytes":self.history_bytes, "unsettled_writers":self.writers.len(),
            "settled_records":self.settled.len(), "unclaimed":self.claims.len(),
            "journal_bytes":self.journal.record_len(), "audit_bytes":self.sidecar.total(),
        }))?;
        self.sidecar.flush()?;
        if let Some(error) = credit_error {
            bail!("{error}");
        }
        if let Some(error) = expose_error {
            return Err(error);
        }
        // Runtime guards; the preflight makes each unreachable.
        ensure!(self.queue.len() <= self.caps.queue_keys, "application queue cap exceeded");
        ensure!(self.writers.len() <= self.caps.unsettled_writers, "unsettled writer cap exceeded");
        ensure!(unsettled <= self.caps.unsettled_writer_bytes, "unsettled writer byte cap exceeded");
        ensure!(self.history_bytes <= self.caps.track_history_bytes, "track history byte cap exceeded");
        let grew = self.sidecar.total().saturating_sub(audit_before);
        ensure!(grew <= AUDIT_BATCH_RESERVE, "batch {batch} wrote {grew} audit bytes, above its {AUDIT_BATCH_RESERVE} B reserve");
        Ok(Some(applied))
    }

    /// The guard of one committed admission: its ticket and writer record
    /// exist before anything of the batch is exposed (S7).
    fn stage(&mut self, batch: u64, now: u64, a: Admission) -> Result<(Ticket, Value)> {
        let k = a.token;
        let e = self.content.by_id.get(&k.id).context("admission outside the content plan")?;
        ensure!(a.bytes == e.row.bytes, "admission bytes differ from the plan");
        let (ticket, ret) = ticket::pair(k, e.row.kind, e.row.group, e.row.bytes, self.wake.clone());
        let row = json!({"rec":"s2a_expose", "batch":batch, "token":key(k), "id":k.id,
            "kind":e.row.kind, "index":e.row.index, "bytes":e.row.bytes, "class":format!("{:?}", a.class),
            "release_us":e.release_us, "grant_us":now, "release_wait_us":a.release_wait_us,
            "enqueue_wait_us":a.enqueue_wait_us, "payload_sha256":e.row.payload_sha256,
            "source_sha256":e.source_sha256});
        let writer = Writer { kind: e.row.kind, group: e.row.group, w: e.row.bytes, ret,
            opened: false, started: false, prefix: 0, terminal: None, claimed: false, stop_us: None,
            stop_ack_us: None, terminal_us: None, returned: None };
        ensure!(self.writers.insert(k, writer).is_none(), "duplicate permit");
        Ok((ticket, row))
    }

    /// A staged admission that will not be exposed because an earlier
    /// exposure of its batch failed: stop it locally and retire it.
    fn retire_unexposed(&mut self, (ticket, mut row): (Ticket, Value)) -> Result<()> {
        let k = ticket.token;
        let mut stop_us = None;
        if let Some(w) = self.writers.get_mut(&k) {
            w.ret.stop.store(STOP_CLEANUP, Ordering::SeqCst);
            stop_us = Some(*w.stop_us.insert(now_us()));
        }
        ticket.revoke(Revoke::Cleanup);
        row["result"] = json!("not exposed: retired by cleanup after an earlier exposure of this batch failed");
        self.sidecar.row(row)?;
        self.sidecar.row(json!({"rec":"s2a_stop_request", "batch":null, "token":key(k), "why":"Cleanup",
            "t_us":stop_us, "path":"revoked_unclaimed", "delivered":null}))
    }

    /// Reserve-then-expose: the crate has already committed the permit and
    /// the guard exists. The ticket is in the claim table before the
    /// subgroup is visible.
    fn expose(&mut self, (ticket, mut row): (Ticket, Value)) -> Result<()> {
        let k = ticket.token;
        let content = self.content.clone();
        let e = content.by_id.get(&k.id).context("admission outside the content plan")?;
        if !self.routes.contains(&e.row.kind) {
            ticket.revoke(Revoke::NoRoute);
            row["result"] = json!("no_route");
            return self.sidecar.row(row);
        }
        let (header, body) = match content.bytes(e) {
            Ok(bytes) => bytes,
            Err(error) => {
                ticket.revoke(Revoke::Expose);
                row["result"] = json!(format!("content check failed: {error:#}"));
                self.sidecar.row(row)?;
                bail!("content check failed for object {}", k.id);
            }
        };
        if let Err(ticket) = self.claims.insert(ticket) {
            ticket.revoke(Revoke::Expose);
            row["result"] = json!("duplicate claim key");
            self.sidecar.row(row)?;
            bail!("duplicate claim key for object {}", k.id);
        }
        let Some(track) = self.tracks.get_mut(&e.row.kind) else {
            self.claims.revoke(e.row.kind, e.row.group, Revoke::Expose);
            row["result"] = json!("missing track writer");
            self.sidecar.row(row)?;
            bail!("missing track writer for object {}", k.id);
        };
        // Stamp immediately before making the subgroup visible. A concurrent
        // forwarder may claim it before the last object.write returns.
        row["expose_us"] = json!(now_us());
        let exposed = (|| {
            let mut group = track.create(Subgroup {
                group_id: e.row.group, subgroup_id: 0, priority: u8::from(e.row.kind != Kind::Tick),
            })?;
            let mut object = group.create(e.row.bytes as usize, None)?;
            object.write(Bytes::from(header))?;
            object.write(Bytes::from(body))?;
            Ok::<_, moq_transport::serve::ServeError>(())
        })();
        row["expose_done_us"] = json!(now_us());
        match exposed {
            Ok(()) => {
                // The track store keeps this object after settlement (S8).
                self.history_bytes += u64::from(e.row.bytes);
                row["result"] = json!("visible");
            }
            Err(error) => {
                self.claims.revoke(e.row.kind, e.row.group, Revoke::Expose);
                row["result"] = json!(format!("subgroup creation failed: {error}"));
            }
        }
        self.sidecar.row(row)
    }

    /// Full keys still unsettled (for a failed drain, S7), with the
    /// terminal identity, stamp, prefix and transport return preserved in
    /// memory independently of audit writes (T6).
    pub fn outstanding_keys(&self) -> Vec<Value> {
        let mut out: Vec<Value> = self.writers.iter().map(|(k, w)| json!({"token":key(*k), "kind":w.kind,
            "group":w.group, "claimed":w.claimed, "opened":w.opened, "started":w.started, "prefix":w.prefix,
            "terminal_seen":w.terminal.map(|t| format!("{t:?}")), "terminal_us":w.terminal_us,
            "returned":w.returned, "stop":w.ret.stop.load(Ordering::SeqCst), "stop_us":w.stop_us,
            "stop_ack_us":w.stop_ack_us})).collect();
        out.extend(self.orphans.iter().map(|k| json!({"token":key(*k), "orphan":"committed without a writer record"})));
        out
    }

    /// Persist the outstanding full keys from the audit reserve (S7, T6).
    /// Pending callbacks are detached and applied to the writer records first
    /// (their rows are carried, not lost) so the row shows every terminal seen.
    pub fn persist_outstanding(&mut self, t_us: u64, why: &str) -> Result<()> {
        self.collect();
        self.absorb(None);
        self.sidecar.enter_reserve();
        let keys = self.outstanding_keys();
        let carried = self.carry.as_ref().map_or(0, |c| c.rows.len());
        self.sidecar.row(json!({"rec":"s2a_outstanding", "t_us":t_us, "why":why,
            "crate_outstanding":self.journal.state().outstanding(), "keys":keys,
            "callbacks_not_forwarded_to_the_crate":carried,
            "unwritten_callbacks":self.carry.as_ref().map(|c| &c.rows)}))?;
        self.outstanding_persisted = true;
        self.sidecar.flush()
    }

    /// Stop every unsettled writer locally for the bounded cleanup of an
    /// error exit (S7): unclaimed tickets are revoked at once, claimed
    /// writers get their stop signal. Keys already stopped keep their stop.
    pub fn stop_all_for_cleanup(&mut self) -> Result<usize> {
        let now = now_us();
        let mut rows = Vec::new();
        for (k, w) in self.writers.iter_mut() {
            if w.terminal.is_some() {
                continue;
            }
            if w.ret.stop.load(Ordering::SeqCst) == STOP_NONE {
                w.ret.stop.store(STOP_CLEANUP, Ordering::SeqCst);
                w.stop_us = Some(now);
            }
            let (path, delivered) = if self.claims.revoke(w.kind, w.group, Revoke::Cleanup) {
                ("revoked_unclaimed", None)
            } else if let Some(tx) = w.ret.stop_tx.take() {
                ("signalled", Some(tx.send(()).is_ok()))
            } else {
                ("already_signalled", None)
            };
            rows.push(json!({"rec":"s2a_stop_request", "batch":null, "token":key(*k), "why":"Cleanup",
                "t_us":w.stop_us, "path":path, "delivered":delivered}));
        }
        // Every stop is in effect before the first row is written (T6).
        let stopped = rows.len();
        for row in rows {
            self.sidecar.row(row)?;
        }
        Ok(stopped)
    }
}

impl super::content::Entry {
    pub fn class(&self) -> Class {
        match self.row.kind {
            Kind::Tick => Class::Tick,
            Kind::Pc0 => Class::Base,
            _ => Class::Optional,
        }
    }
}
