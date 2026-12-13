//! Opt-in loopback diagnostics for the ordinary SUBSCRIBE forwarder.
//! A session is bound once, before run(). No observer does I/O on the data path.
use super::{handoff, DataPriorityMapping, HandoffLimit, HandoffOrder, Session, SessionError};
use crate::{object_trace::{self, Boundary, Observer, TrackBinding}, serve::{Track, SubgroupObject}};
use serde::Deserialize;
use serde_json::{json, Value};
use std::{
    fs::File, io::{self, BufWriter, Write}, num::NonZeroU64, path::Path,
    sync::{Arc, Mutex},
};
use web_transport::quinn::{self, quinn::congestion};

#[derive(Clone, Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Policy {
    pub tracks: Vec<String>,
    pub timeout_ms: NonZeroU64,
    pub limit_bytes: NonZeroU64,
    pub expire_base: Option<u64>,
}

impl Policy {
    fn deadlines(&self) -> Vec<(String, NonZeroU64)> {
        self.tracks.iter().filter(|name| name.as_str() != "tick")
            .map(|name| (name.clone(), self.timeout_ms)).collect()
    }
}

/// Bounded in memory. Overflow, truncation and failed sealing invalidate the run.
#[derive(Clone)]
pub struct Journal {
    run: String,
    t0_us: u64,
    role: String,
    clock: fn() -> u64,
    rows: Arc<Mutex<Vec<Value>>>,
    tracks: Arc<Mutex<Vec<Arc<Track>>>>,
}

const MAX_ROWS: usize = 16384;
impl Journal {
    pub fn new(run: String, t0_us: u64, role: String, clock: fn() -> u64) -> Self {
        Self { run, t0_us, role, clock, rows: Default::default(), tracks: Default::default() }
    }

    pub fn record(&self, mut row: Value) {
        let at = (self.clock)();
        row["run"] = json!(self.run);
        row["role"] = json!(self.role);
        row["t0_us"] = json!(self.t0_us);
        row["at_us"] = json!(at);
        let mut rows = self.rows.lock().unwrap();
        if rows.len() <= MAX_ROWS { rows.push(row); }
    }

    pub fn seal(&self, path: &Path) -> io::Result<()> {
        let rows = self.rows.lock().unwrap();
        if rows.len() > MAX_ROWS { return Err(io::Error::other("diagnostic overflow")); }
        let mut out = BufWriter::new(File::create_new(path)?);
        for row in rows.iter() {
            serde_json::to_writer(&mut out, row)?;
            writeln!(out)?;
        }
        writeln!(out, "{}", json!({"sealed": rows.len(), "capacity": MAX_ROWS, "overflow": false, "drained": true}))?;
        out.flush()
    }
}

#[derive(Clone)]
pub struct Link {
    journal: Journal,
    cid: String,
    session: u64,
    viewer: String,
}

impl Link {
    pub(super) fn now(&self) -> u64 { (self.journal.clock)() }

    // Assign bounded process-local ordinals. Holding metadata only prevents
    // pointer reuse, including when several viewer requests share a track.
    pub(super) fn incarnation(&self, track: &Arc<Track>) -> usize {
        let mut tracks = self.journal.tracks.lock().unwrap();
        if let Some(i) = tracks.iter().position(|t| Arc::ptr_eq(t, track)) { return i + 1; }
        if tracks.len() == 32 { return 0; }
        tracks.push(track.clone());
        tracks.len()
    }

    pub(super) fn binding(&self, kind: &str, track: &Arc<Track>, request: u64) {
        self.record(json!({"kind":kind, "track":track.name.to_string_lossy(),
            "request":request, "incarnation":self.incarnation(track)}));
    }

    pub fn record(&self, mut row: Value) {
        row["connection"] = json!(self.cid);
        row["session"] = json!(self.session);
        row["viewer"] = json!(self.viewer);
        row["hop"] = json!(if self.viewer == "shared" { "up" } else { "down" });
        self.journal.record(row);
    }
}

// The relay receives media from exactly one upstream connection, and each
// viewer has one connection. Never infer a downstream viewer from an alias.
impl Observer for Link {
    fn now_us(&self) -> u64 { self.now() }
    fn observes_control(&self) -> bool { true }
    fn record_link(&self, side: TrackBinding, session: u64, request: u64, track: &Arc<Track>, _: u64) {
        if side == TrackBinding::UpstreamSubscribe && session == self.session {
            self.binding("request", track, request);
        }
    }
    fn record(&self, boundary: Boundary, object: &Arc<SubgroupObject>, alias: u64, at: u64) {
        self.record_progress(boundary, object, alias, at, None);
    }
    fn record_progress(&self, boundary: Boundary, object: &Arc<SubgroupObject>, alias: u64,
                       at: u64, received: Option<usize>) {
        if !matches!(boundary, Boundary::ReceiveComplete | Boundary::ReceiveTimeout |
            Boundary::ReceiveInterrupted) { return; }
        let sg = &object.group;
        self.record(json!({"kind":"receipt", "boundary":boundary.as_str(), "receipt_us":at,
            "track":sg.track.name.to_string_lossy(), "incarnation":self.incarnation(&sg.track),
            "group":sg.group_id, "subgroup":sg.subgroup_id, "object":object.object_id,
            "alias":alias, "received":received, "wire":sg.priority}));
    }
}

/// The diagnostic budget charges one complete application object per
/// visual stream. A persistent tick stream never owns a visual permit.
pub(super) fn check_charge(tick: bool, ordinal: usize, size: usize, cap: Option<u64>)
    -> Result<(), SessionError> {
    if !tick && (ordinal != 0 || cap.is_some_and(|limit| size as u64 > limit)) {
        return Err(SessionError::WrongSize);
    }
    Ok(())
}

pub(super) struct Sender {
    pub expire_base: Option<u64>,
    pub native: quinn::Session,
    pub link: Link,
}

impl Session {
    /// Only the session's publisher receives and dispatches SUBSCRIBE. Each
    /// Subscribed clones it with its own session's policy and limiter.
    pub fn diagnose(&mut self, native: quinn::Session, cid: String, viewer: String,
        journal: Journal, sending: bool, policy: Option<&Policy>) -> Result<Link, SessionError> {
        if self.webtransport != web_transport::Session::from(native.clone()) {
            return Err(SessionError::Internal);
        }
        let link = Link { journal, cid, session: self.trace_session, viewer };
        let state = native.congestion_state().into_any();
        let cc = if state.is::<congestion::Bbr>() { "bbr" }
            else if state.is::<congestion::Cubic>() { "cubic" } else { "unknown" };
        link.record(json!({"kind":"connection", "peer":native.remote_address().to_string(), "cc":cc,
            "scope":if link.journal.role == "relay" { "listener-wide" } else { "client" }}));
        if sending {
            let publisher = self.publisher.as_mut().ok_or(SessionError::Internal)?;
            if publisher.diagnostic.is_some() { return Err(SessionError::Duplicate); }
            if let Some(policy) = policy {
                publisher.data_priority_mapping = DataPriorityMapping::MoqtV2;
                publisher.publisher_delivery_timeouts = policy.deadlines();
                publisher.handoff_limiter = Some(handoff::Limiter::new(HandoffLimit {
                    order: HandoffOrder::Fifo,
                    max_outstanding_bytes: policy.limit_bytes.get(),
                }));
            }
            publisher.diagnostic = Some(Arc::new(Sender { native, link: link.clone(),
                expire_base:policy.and_then(|p| p.expire_base) }));
        } else {
            object_trace::install(Arc::new(link.clone())).map_err(|_| SessionError::Duplicate)?;
        }
        Ok(link)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::session::publisher::effective_delivery_timeout;
    use std::time::Duration;

    #[test]
    fn diagnostic_charge_bound_and_persistent_tick() {
        // Same object rule for packed pictures and individual split parts.
        assert!(check_charge(false, 0, 20000, Some(20000)).is_ok());
        assert!(check_charge(false, 0, 20001, Some(20000)).is_err());
        assert!(check_charge(false, 1, 1, Some(20000)).is_err());
        for i in 0..90 {
            assert!(check_charge(true, i, 210, Some(100)).is_ok());
        }
    }

    #[test]
    fn diagnostic_bound_on_in_memory_journal() {
        let journal = Journal::new("test".into(), 1, "v0".into(), || 2);
        for _ in 0..MAX_ROWS + 10 { journal.record(json!({})); }
        // A single sentinel beyond capacity makes seal() fail.
        assert_eq!(journal.rows.lock().unwrap().len(), MAX_ROWS + 1);
    }

    #[test]
    fn diagnostic_exact_names_and_tighter_request() {
        let policy: Policy = serde_json::from_value(json!({
            "tracks":["pc.base","pc.a","pc.b","tick"],"timeout_ms":350,"limit_bytes":20000
        })).unwrap();
        let list = policy.deadlines();
        assert_eq!(effective_delivery_timeout(&list, "tick", None), None);
        for name in policy.tracks.iter().filter(|s| s.as_str() != "tick") {
            assert_eq!(effective_delivery_timeout(&list, name, None), Some(Duration::from_millis(350)));
            let shorter = Some(Duration::from_millis(50));
            assert_eq!(effective_delivery_timeout(&list, name, shorter), shorter);
        }
        assert_eq!(effective_delivery_timeout(&list, "pc", None), None);
        assert_eq!(effective_delivery_timeout(&list, "pc.ab", None), None);
        for (ms, cap) in [(0,1),(1,0)] {
            assert!(serde_json::from_value::<Policy>(json!({
                "tracks":["pc.a"],"timeout_ms":ms,"limit_bytes":cap
            })).is_err());
        }
    }
}
