//! The single owner of the publisher→relay connection: the decision crate's
//! state, the writer records, the claim table and the sidecar evidence.
//! Every batch is applied at the actual wake time; nothing is backdated.
use super::{
    content::Content,
    profile::Caps,
    sidecar::Sidecar,
    ticket::{self, Callback, Claims, Note, Return, Revoke, Status, STOP_CANCEL, STOP_SHUTDOWN},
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
use serde_json::json;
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
    pub horizon_us: u64,
    pub shutdown_sent: bool,
    pub cancels: BTreeSet<PermitId>,
    pub queue: BTreeMap<u32, Class>,
    pub buffered: Vec<Callback>,
    pub last_batch_us: Option<u64>,
    pub high_queue: usize,
    pub high_writers: usize,
    pub high_retained: u64,
    pub anomalies: u64,
    /// Batches successfully applied (equals the crate's batch number).
    pub batches: u64,
}

fn class_index(c: Class) -> usize {
    c as usize
}

impl Owner<'_> {
    pub fn closed(&self) -> bool {
        self.journal.state().closed()
    }

    /// Next instant (crate µs) at which a batch is due without any input.
    pub fn next_target(&self) -> Option<u64> {
        let internal = self.journal.state().next_wake();
        let script = [self.rates.front().map(|r| r.0), self.reports.front().map(|r| r.0)];
        let horizon = (!self.shutdown_sent).then_some(self.horizon_us);
        internal.into_iter().chain(script.into_iter().flatten()).chain(horizon).min()
    }

    /// Ask the crate to stop one committed permit (test and future policy hook).
    pub fn request_cancel(&mut self, token: PermitId) {
        self.cancels.insert(token);
    }

    /// Move every pending callback into the buffer, per writer in order.
    pub fn collect(&mut self) {
        for (_, w) in self.writers.iter_mut().chain(self.settled.iter_mut()) {
            while let Ok(cb) = w.ret.rx.try_recv() {
                self.buffered.push(cb);
            }
        }
    }

    pub fn retained_bytes(&self) -> u64 {
        self.writers.values().filter(|w| w.terminal.is_none()).map(|w| u64::from(w.w)).sum()
    }

    /// Translate buffered callbacks into crate events. Duplicates, zero
    /// writes and anything after a terminal stay in the sidecar only.
    fn translate(&mut self, batch: u64) -> Result<(Vec<Event>, BTreeSet<PermitId>)> {
        let mut events = Vec::new();
        let mut terminal = BTreeSet::new();
        let buffered = std::mem::take(&mut self.buffered);
        for cb in buffered {
            let k = cb.token;
            let in_settled = self.settled.contains_key(&k);
            let w = match self.writers.get_mut(&k).or_else(|| self.settled.get_mut(&k)) {
                Some(w) => w,
                None => bail!("callback for a permit this owner never issued: {k:?}"),
            };
            let mut forward = None;
            let mut anomaly: Option<&'static str> = None;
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
                    Note::Duplicate(_) => anomaly = Some("duplicate callback, first kept"),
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
                        w.terminal = Some(t);
                        forward = Some(Event::Finish(k, t));
                    }
                    Note::Dropped { stop } => {
                        let t = if stop == STOP_SHUTDOWN { Terminal::Shutdown } else { Terminal::TaskDrop };
                        w.terminal = Some(t);
                        forward = Some(Event::Finish(k, t));
                    }
                    Note::Revoked(why) => {
                        let t = match why {
                            Revoke::NoRoute => Terminal::NoRoute,
                            Revoke::Skip => Terminal::Skip,
                            Revoke::Teardown if w.ret.stop.load(Ordering::SeqCst) == STOP_SHUTDOWN => Terminal::Shutdown,
                            Revoke::Teardown => Terminal::TaskDrop,
                            Revoke::Expose | Revoke::Identity => Terminal::LocalFailure,
                        };
                        w.terminal = Some(t);
                        forward = Some(Event::Finish(k, t));
                    }
                }
            }
            if matches!(forward, Some(Event::Finish(..))) {
                terminal.insert(k);
            }
            if anomaly.is_some() {
                self.anomalies += 1;
            }
            self.sidecar.row(json!({
                "rec":"s2a_callback", "before_batch":batch, "token":k, "seq":cb.seq, "t_us":cb.t_us,
                "note":format!("{:?}", cb.note), "forwarded":forward.as_ref().map(|e| format!("{e:?}")),
                "anomaly":anomaly,
            }))?;
            if let Some(e) = forward {
                events.push(e);
            }
        }
        Ok((events, terminal))
    }

    /// One wake at the actual crate time `now`. Returns `None` when nothing
    /// is due (no batch, no row in the decision log).
    pub fn wake(&mut self, now: u64, trigger: &str, requested: Option<u64>) -> Result<Option<Applied>> {
        if self.closed() {
            self.collect();
            let late = std::mem::take(&mut self.buffered);
            for cb in late {
                self.anomalies += 1;
                self.sidecar.row(json!({"rec":"s2a_callback", "batch":null, "token":cb.token,
                    "seq":cb.seq, "t_us":cb.t_us, "note":format!("{:?}", cb.note),
                    "forwarded":null, "anomaly":"callback after close"}))?;
            }
            return Ok(None);
        }
        ensure!(self.last_batch_us.is_none_or(|t| t <= now), "backward clock");
        self.collect();
        let state = self.journal.state();
        let next_internal = state.next_wake();
        let missed: Vec<u64> = state.wakes_until(now).map_err(anyhow::Error::msg)?
            .into_iter().filter(|&b| b < now).collect();
        let due_internal = next_internal.is_some_and(|w| w <= now);
        let due_rates = self.rates.front().is_some_and(|r| r.0 <= now);
        let due_reports = self.reports.front().is_some_and(|r| r.0 <= now);
        let due_shutdown = !self.shutdown_sent && now >= self.horizon_us;
        let cancels: Vec<PermitId> = std::mem::take(&mut self.cancels).into_iter().collect();
        if self.buffered.is_empty() && !due_internal && !due_rates && !due_reports && !due_shutdown
            && cancels.is_empty() {
            return Ok(None);
        }
        let batch = self.batches + 1;
        // All completions and returns of this wake first, then the owner's
        // own stop requests for keys still outstanding at the batch start.
        let (callbacks, terminal) = self.translate(batch)?;
        if callbacks.is_empty() && !due_internal && !due_rates && !due_reports && !due_shutdown
            && cancels.is_empty() {
            // Only sidecar-level notes (claims, duplicates): no crate input.
            self.sidecar.flush()?;
            return Ok(None);
        }
        let mut events = Vec::new();
        let mut cancel_rows = Vec::new();
        for k in cancels {
            match self.writers.get(&k) {
                Some(w) if w.ret.stop.load(Ordering::SeqCst) != ticket::STOP_NONE => {
                    cancel_rows.push((k, "stop already requested"));
                }
                Some(w) if w.terminal.is_none() || terminal.contains(&k) => {
                    w.ret.stop.store(STOP_CANCEL, Ordering::SeqCst);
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
        if due_shutdown {
            events.push(Event::Shutdown);
            self.shutdown_sent = true;
        }
        let input = Input { now_us: now, trigger: trigger.to_owned(), events };
        // Mirror the exact input before submitting it, flushed, so a later
        // failure (including a failed drain) never loses the batch.
        self.sidecar.input(batch, &input)?;
        self.sidecar.row(json!({
            "rec":"s2a_wake", "batch":batch, "trigger":trigger, "requested_us":requested,
            "actual_us":now, "lag_us":requested.map(|r| now.saturating_sub(r)),
            "missed_boundaries":missed, "observations":observations, "cancels":format!("{cancel_rows:?}"),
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
        ensure!(b.batch == batch, "batch numbering drift");
        self.batches = batch;
        self.last_batch_us = Some(now);
        let mut applied = Applied { batch, ..Default::default() };
        for action in &b.actions {
            match *action {
                Action::Enqueue(id) => {
                    let class = self.content.by_id[&id].class();
                    self.queue.insert(id, class);
                }
                Action::Retire(id, _) => {
                    self.queue.remove(&id);
                }
                Action::CreditReturn(k, ..) => {
                    let w = self.writers.remove(&k).context("credit return for an unknown writer")?;
                    ensure!(w.terminal.is_some(), "credit returned before the writer's terminal");
                    self.settled.insert(k, w);
                    applied.settled.push(k);
                }
                _ => {}
            }
        }
        // Stop responses only after every return of this batch is known.
        for action in &b.actions {
            if let Action::StopRequested(k, why) = *action {
                let Some(w) = self.writers.get_mut(&k) else {
                    applied.stops_suppressed.push(k);
                    continue;
                };
                w.ret.stop.store(if why == Stop::Shutdown { STOP_SHUTDOWN } else { STOP_CANCEL }, Ordering::SeqCst);
                let revoke = if why == Stop::Shutdown { Revoke::Teardown } else { Revoke::Skip };
                if !self.claims.revoke(w.kind, w.group, revoke) {
                    if let Some(tx) = w.ret.stop_tx.take() {
                        // A writer that already finished has dropped its
                        // receiver; its own terminal is in its channel.
                        let delivered = tx.send(()).is_ok();
                        self.sidecar.row(json!({"rec":"s2a_stop", "batch":batch, "token":k,
                            "why":format!("{why:?}"), "delivered":delivered}))?;
                    }
                }
                applied.stops_forwarded.push((k, why));
            }
        }
        for a in admissions.iter().copied() {
            self.queue.remove(&a.token.id);
            self.expose(batch, now, a)?;
        }
        applied.admissions = admissions;
        applied.actions = b.actions.clone();
        let s = self.journal.state();
        let mut depth = [0usize; 3];
        for c in self.queue.values() {
            depth[class_index(*c)] += 1;
        }
        let retained = self.retained_bytes();
        self.high_queue = self.high_queue.max(self.queue.len());
        self.high_writers = self.high_writers.max(self.writers.len());
        self.high_retained = self.high_retained.max(retained);
        self.sidecar.row(json!({
            "rec":"s2a_state", "batch":batch, "t_us":now, "queue":{"tick":depth[0], "base":depth[1], "optional":depth[2]},
            "outstanding":s.outstanding(), "balances":s.balances(), "retained_bytes":retained,
            "unclaimed":self.claims.len(), "journal_bytes":self.journal.record_len(),
        }))?;
        self.sidecar.flush()?;
        let audit = self.journal.record_len() as u64 + self.sidecar.bytes();
        ensure!(self.queue.len() <= self.caps.queue_keys, "application queue cap exceeded");
        ensure!(self.writers.len() <= self.caps.pending_tasks, "pending writer cap exceeded");
        ensure!(retained <= self.caps.retained_bytes, "retained byte cap exceeded");
        ensure!(audit <= self.caps.audit_bytes, "audit storage cap exceeded");
        Ok(Some(applied))
    }

    /// Reserve-then-expose: the crate has already committed the permit. The
    /// ticket is in the claim table before the subgroup is visible.
    fn expose(&mut self, batch: u64, now: u64, a: Admission) -> Result<()> {
        let k = a.token;
        let content = self.content.clone();
        let e = content.by_id.get(&k.id).context("admission outside the content plan")?;
        ensure!(a.bytes == e.row.bytes, "admission bytes differ from the plan");
        let (ticket, ret) = ticket::pair(k, e.row.kind, e.row.group, e.row.bytes, self.wake.clone());
        let writer = Writer { kind: e.row.kind, group: e.row.group, w: e.row.bytes, ret,
            opened: false, started: false, prefix: 0, terminal: None, claimed: false };
        ensure!(self.writers.insert(k, writer).is_none(), "duplicate permit");
        let mut row = json!({"rec":"s2a_expose", "batch":batch, "token":k, "id":k.id,
            "kind":e.row.kind, "index":e.row.index, "bytes":e.row.bytes, "class":format!("{:?}", a.class),
            "release_us":e.release_us, "grant_us":now, "release_wait_us":a.release_wait_us,
            "enqueue_wait_us":a.enqueue_wait_us, "payload_sha256":e.row.payload_sha256,
            "source_sha256":e.source_sha256});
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
            bail!("duplicate claim key for object {}", k.id);
        }
        let track = self.tracks.get_mut(&e.row.kind).context("missing track writer")?;
        let exposed = (|| {
            let mut group = track.create(Subgroup {
                group_id: e.row.group, subgroup_id: 0, priority: u8::from(e.row.kind != Kind::Tick),
            })?;
            let mut object = group.create(e.row.bytes as usize, None)?;
            object.write(Bytes::from(header))?;
            object.write(Bytes::from(body))?;
            Ok::<_, moq_transport::serve::ServeError>(())
        })();
        row["expose_us"] = json!(now_us());
        match exposed {
            Ok(()) => row["result"] = json!("visible"),
            Err(error) => {
                self.claims.revoke(e.row.kind, e.row.group, Revoke::Expose);
                row["result"] = json!(format!("subgroup creation failed: {error}"));
            }
        }
        self.sidecar.row(row)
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
