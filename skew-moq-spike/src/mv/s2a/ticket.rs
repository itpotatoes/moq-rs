//! Writer-side ownership of one permit. A ticket is created by its owner at
//! commitment, before the subgroup becomes visible, and carries a return
//! channel to that owner only. It reports exactly one terminal: its explicit
//! finish, a revocation by the owner while unclaimed, or its drop guard.
use super::super::plan::{Kind, TRACKS};
use crate::now_us;
use moq_transport::{
    serve::SubgroupObject,
    session::{HandoffStatus, ObjectHandoff, SingleObjectPolicy},
};
use mv_chooser::PermitId;
use std::{
    collections::BTreeMap,
    sync::{
        atomic::{AtomicU8, Ordering},
        Arc, Mutex,
    },
};
use tokio::sync::{mpsc, oneshot, Notify};

/// Why the owner asked a writer to stop. Read by the drop guard.
pub(in crate::mv) const STOP_NONE: u8 = 0;
pub(in crate::mv) const STOP_CANCEL: u8 = 1;
pub(in crate::mv) const STOP_SHUTDOWN: u8 = 2;
/// The bounded cleanup of an error exit stopped this writer (S7).
pub(in crate::mv) const STOP_CLEANUP: u8 = 3;

#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub(in crate::mv) enum Revoke {
    /// No serving subscription for the track at exposure or after it ended.
    NoRoute,
    /// Withdrawn by the owner before any writer claimed it.
    Skip,
    /// Unclaimed when the owner tore the session down.
    Teardown,
    /// Exposure itself failed after reservation (e.g. subgroup creation).
    Expose,
    /// The forwarder offered an object whose identity differs from the plan.
    Identity,
    /// Committed but never exposed: retired by the bounded cleanup of an
    /// error exit (S7).
    Cleanup,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub(in crate::mv) enum Note {
    /// A forwarder took the ticket in `before_open`; the stream open attempt
    /// follows synchronously (M-2: this stamp is the open attempt).
    Claimed,
    Opened,
    FirstWrite,
    /// Cumulative accepted payload bytes after one successful write.
    Accepted(u32),
    /// A write callback that reported zero bytes (never forwarded to the crate).
    AcceptedZero,
    Finish(Status),
    /// Guard dropped without finish; `stop` is the requested stop, if any.
    Dropped { stop: u8 },
    Revoked(Revoke),
    /// A repeated callback that must not happen twice; the first is kept.
    DuplicateOpen,
    /// The transport observed the owner's stop on its stop branch, before
    /// dropping the handoff (T4). `reset` = a reset of an opened stream was
    /// requested. Recorded apart from the drop that follows it.
    StopAck { reset: bool },
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub(in crate::mv) enum Status {
    Forwarded,
    Error,
    OpenTimeout,
    Reset,
}

#[derive(Debug, Clone, Copy)]
pub(in crate::mv) struct Callback {
    pub token: PermitId,
    /// Per-ticket ordinal of this callback.
    pub seq: u32,
    pub t_us: u64,
    pub note: Note,
    pub inserted: u64,
    pub detached: u64,
    pub interval: u64,
}

/// The writer half of one permit's return channel and its local evidence.
pub(in crate::mv) struct Ticket {
    pub token: PermitId,
    pub kind: Kind,
    pub group: u64,
    pub w: u32,
    cut: Arc<Mutex<(u64,u32)>>,
    tx: mpsc::UnboundedSender<Callback>,
    wake: Arc<Notify>,
    stop: Arc<AtomicU8>,
    stop_rx: Option<oneshot::Receiver<()>>,
    seq: u32,
    opened: bool,
    first_write: bool,
    accepted: u32,
    done: bool,
}

/// The owner half: the receiver bound to this owner and the stop handle.
pub(in crate::mv) struct Return {
    pub cut: Arc<Mutex<(u64,u32)>>,
    pub rx: mpsc::UnboundedReceiver<Callback>,
    pub stop: Arc<AtomicU8>,
    pub stop_tx: Option<oneshot::Sender<()>>,
}

pub(in crate::mv) fn pair(token: PermitId, kind: Kind, group: u64, w: u32, wake: Arc<Notify>) -> (Ticket, Return) {
    let (tx, rx) = mpsc::unbounded_channel();
    let (stop_tx, stop_rx) = oneshot::channel();
    let stop = Arc::new(AtomicU8::new(STOP_NONE));
    let cut = Arc::new(Mutex::new((0,0)));
    let ticket = Ticket { cut: cut.clone(),
        token, kind, group, w, tx, wake, stop: stop.clone(), stop_rx: Some(stop_rx),
        seq: 0, opened: false, first_write: false, accepted: 0, done: false,
    };
    (ticket, Return { cut, rx, stop, stop_tx: Some(stop_tx) })
}

impl Ticket {
    fn send(&mut self, note: Note) {
        let t_us = now_us();
        let mut cut = self.cut.lock().unwrap();
        let cb = Callback { token: self.token, seq: self.seq, t_us, note, inserted: now_us(),
            detached: 0, interval: cut.0 };
        cut.1 += 1;
        self.seq += 1;
        // A closed receiver means the owner is gone; nothing else can settle.
        let _ = self.tx.send(cb);
        self.wake.notify_one();
    }

    /// Terminal for an unclaimed ticket, decided under the claim-table lock.
    pub fn revoke(mut self, why: Revoke) {
        self.done = true;
        self.send(Note::Revoked(why));
    }
}

impl ObjectHandoff for Ticket {
    fn opened(&mut self) {
        if self.opened {
            self.send(Note::DuplicateOpen);
        } else {
            self.opened = true;
            self.send(Note::Opened);
        }
    }

    fn first_write(&mut self) {
        // Called before every nonempty chunk; only the first is the Start.
        if !self.first_write {
            self.first_write = true;
            self.send(Note::FirstWrite);
        }
    }

    fn accepted(&mut self, bytes: usize) {
        if bytes == 0 {
            self.send(Note::AcceptedZero);
            return;
        }
        self.accepted = self.accepted.saturating_add(u32::try_from(bytes).unwrap_or(u32::MAX));
        let cumulative = self.accepted;
        self.send(Note::Accepted(cumulative));
    }

    fn finish(mut self: Box<Self>, status: HandoffStatus) {
        self.done = true;
        let status = match status {
            HandoffStatus::Forwarded => Status::Forwarded,
            HandoffStatus::Error => Status::Error,
            HandoffStatus::OpenTimeout => Status::OpenTimeout,
            HandoffStatus::Reset => Status::Reset,
        };
        self.send(Note::Finish(status));
    }

    fn take_stop(&mut self) -> Option<oneshot::Receiver<()>> {
        self.stop_rx.take()
    }

    fn stop_observed(&mut self, reset_requested: bool) {
        self.send(Note::StopAck { reset: reset_requested });
    }
}

impl Drop for Ticket {
    fn drop(&mut self) {
        if !self.done {
            self.done = true;
            let stop = self.stop.load(Ordering::SeqCst);
            self.send(Note::Dropped { stop });
        }
    }
}

/// Unclaimed tickets of one owner, keyed by bed identity. Claim and revoke
/// both remove under this lock, so exactly one of them gets a ticket.
#[derive(Clone, Default)]
pub(in crate::mv) struct Claims(Arc<Mutex<BTreeMap<(Kind, u64), Ticket>>>);

impl Claims {
    pub fn insert(&self, ticket: Ticket) -> Result<(), Ticket> {
        let mut table = self.0.lock().unwrap();
        let key = (ticket.kind, ticket.group);
        if table.contains_key(&key) {
            return Err(ticket);
        }
        table.insert(key, ticket);
        Ok(())
    }

    /// Revoke one unclaimed ticket. False if a writer already claimed it.
    pub fn revoke(&self, kind: Kind, group: u64, why: Revoke) -> bool {
        let taken = self.0.lock().unwrap().remove(&(kind, group));
        match taken {
            Some(ticket) => {
                ticket.revoke(why);
                true
            }
            None => false,
        }
    }

    pub fn revoke_track(&self, kind: Kind, why: Revoke) -> Vec<PermitId> {
        let taken: Vec<Ticket> = {
            let mut table = self.0.lock().unwrap();
            let keys: Vec<_> = table.keys().filter(|k| k.0 == kind).copied().collect();
            keys.into_iter().filter_map(|k| table.remove(&k)).collect()
        };
        taken.into_iter().map(|t| { let k = t.token; t.revoke(why); k }).collect()
    }

    pub fn revoke_all(&self, why: Revoke) -> Vec<PermitId> {
        let taken: Vec<Ticket> = std::mem::take(&mut *self.0.lock().unwrap()).into_values().collect();
        taken.into_iter().map(|t| { let k = t.token; t.revoke(why); k }).collect()
    }

    pub fn len(&self) -> usize {
        self.0.lock().unwrap().len()
    }

    /// Test access: claim one ticket as a writer would.
    #[cfg(test)]
    pub fn take(&self, kind: Kind, group: u64) -> Option<Ticket> {
        self.0.lock().unwrap().remove(&(kind, group))
    }
}

/// The per-track forwarding policy: hand the writer its own ticket.
pub(in crate::mv) struct Policy {
    pub claims: Claims,
}

impl SingleObjectPolicy for Policy {
    fn before_open(&self, object: &SubgroupObject) -> Option<Box<dyn ObjectHandoff>> {
        let name = object.track.name.as_ref();
        let kind = TRACKS.into_iter().find(|k| k.name().as_bytes() == name)?;
        let ticket = self.claims.0.lock().unwrap().remove(&(kind, object.group_id))?;
        if object.subgroup_id != 0 || object.object_id != 0 || object.size != ticket.w as usize {
            // Never write an object the plan does not describe.
            ticket.revoke(Revoke::Identity);
            return None;
        }
        let mut ticket = ticket;
        ticket.send(Note::Claimed);
        Some(Box::new(ticket))
    }
}
