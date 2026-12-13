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
    pub late_open_base: Option<u64>,
    pub reset_base: Option<u64>,
}

#[derive(Deserialize)]
#[serde(transparent)]
pub struct Ports(std::collections::BTreeMap<String, std::num::NonZeroU16>);

impl Ports {
    pub fn address(&self, role: &str) -> Option<std::net::SocketAddr> {
        let distinct: std::collections::BTreeSet<_> = self.0.values().collect();
        if distinct.len() != self.0.len() { return None; }
        Some((std::net::Ipv4Addr::LOCALHOST, self.0.get(role)?.get()).into())
    }

    pub fn peer(&self, addr: std::net::SocketAddr) -> Option<&str> {
        self.0.keys().find(|r| *r != "relay" && self.address(r) == Some(addr)).map(String::as_str)
    }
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
    endpoints: Arc<Mutex<Vec<(String, quinn::Session)>>>,
}

const MAX_ROWS: usize = 262144;
impl Journal {
    pub fn new(run: String, t0_us: u64, role: String, clock: fn() -> u64) -> Self {
        Self { run, t0_us, role, clock, rows: Default::default(), tracks: Default::default(), endpoints: Default::default() }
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

    fn media_complete(&self) -> bool {
        let rows = self.rows.lock().unwrap();
        let mut tasks = rows.iter().filter(|row| row["kind"] == "task").peekable();
        tasks.peek().is_some() && tasks.all(|row| row["outcome"] == "completed")
    }

    pub fn seal(&self, path: &Path, success: bool) -> io::Result<()> {
        let rows = self.rows.lock().unwrap();
        if rows.len() > MAX_ROWS { return Err(io::Error::other("diagnostic overflow")); }
        let mut out = BufWriter::new(File::create_new(path)?);
        for row in rows.iter() {
            serde_json::to_writer(&mut out, row)?;
            writeln!(out)?;
        }
        let tasks = |outcome: &str| rows.iter().filter(|r|
            r["kind"] == "task" && r["outcome"] == outcome).count();
        let completed = tasks("completed");
        let drained = success && completed > 0 && tasks("aborted") == 0 && tasks("failed") == 0;
        // ConnectionStats reads Quinn state after session teardown, including on failed drains.
        let mut credits = std::collections::BTreeMap::new();
        for (viewer, native) in self.endpoints.lock().unwrap().iter() {
            let stats = quinn::quinn::Connection::stats(native);
            credits.insert(viewer.clone(), stats.a6);
        }
        writeln!(out, "{}", json!({"credits":credits, "sealed": rows.len(), "capacity": MAX_ROWS, "overflow": false,
            "completed":completed, "aborted":tasks("aborted"), "failed":tasks("failed"), "drained":drained}))?;
        out.flush()?;
        if success && !drained { return Err(io::Error::other("incomplete diagnostic tasks")); }
        Ok(())
    }
}

#[derive(Clone)]
pub struct Link {
    journal: Journal,
    cid: String,
    session: u64,
    viewer: String,
}

/// Own this guard inside each media task, including futures in FuturesUnordered.
/// Dropping the future without observing its result is never a successful drain.
pub struct Task {
    link: Link,
    row: Value,
}

impl Task {
    pub(super) fn finish_forward(mut self, success: bool, timeouts: u64, resets: u64) {
        self.row["delivery_timeouts"] = json!(timeouts);
        self.row["delivery_timeout_resets"] = json!(resets);
        self.finish(success);
    }

    pub fn finish(mut self, success: bool) {
        self.row["outcome"] = json!(if success { "completed" } else { "failed" });
    }
}

impl Drop for Task {
    fn drop(&mut self) {
        self.link.record(self.row.take());
    }
}

impl Link {
    #[cfg(test)]
    pub(super) fn for_test() -> Self {
        Self { journal: Journal::new("test".into(), 1, "relay".into(), || 2),
            session: 1, cid: "test".into(), viewer: "v0".into() }
    }

    pub fn task(&self, work: &str, id: Value) -> Task {
        Task { link: self.clone(), row: json!({"kind":"task","work":work,"id":id,"outcome":"aborted"}) }
    }

    pub fn drained(&self) -> io::Result<()> {
        if !self.journal.media_complete() {
            return Err(io::Error::other("missing, aborted or failed media tasks"));
        }
        self.record(json!({"kind":"drained"}));
        Ok(())
    }

    pub fn write(&self, group: &mut crate::serve::SubgroupWriter, data: bytes::Bytes)
        -> Result<(), crate::serve::ServeError> {
        let stamp = crate::serve::ObjectStamp { origin_us:self.now(), wire:None };
        let mut object = group.create_stamped(data.len(), None, tokio::time::Instant::now(), Some(stamp))?;
        object.write(data)
    }

    pub(super) fn now(&self) -> u64 { (self.journal.clock)() }

    // Assign bounded process-local ordinals. Holding metadata only prevents
    // pointer reuse, including when several viewer requests share a track.
    pub(super) fn incarnation(&self, track: &Arc<Track>) -> usize {
        let mut tracks = self.journal.tracks.lock().unwrap();
        if let Some(i) = tracks.iter().position(|t| Arc::ptr_eq(t, track)) { return i + 1; }
        if tracks.len() == 128 { return 0; }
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
        let stamp = object.stamp;
        let wire = stamp.and_then(|s| s.wire);
        self.record(json!({"kind":"receipt", "boundary":boundary.as_str(), "receipt_us":at,
            "track":sg.track.name.to_string_lossy(), "incarnation":self.incarnation(&sg.track),
            "group":sg.group_id, "subgroup":sg.subgroup_id, "object":object.object_id,
            "origin_us":stamp.map(|s| s.origin_us), "stream":wire.map(|w| w.0),
            "decoded_object":wire.map(|w| w.1),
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
    pub late_open_base: Option<u64>,
    pub reset_base: Option<u64>,
    pub native: quinn::Session,
    pub link: Link,
}

impl Session {
    /// Only the session's publisher receives and dispatches SUBSCRIBE. Each
    /// Subscribed clones it with its own session's policy and limiter.
    pub fn diagnose(&mut self, native: quinn::Session, cid: String, viewer: String,
        journal: Journal, sending: bool, policy: Option<&Policy>) -> Result<Link, SessionError> {
        if self.transport != super::Transport::WebTransport ||
            self.webtransport != web_transport::Session::from(native.clone()) {
            return Err(SessionError::Internal);
        }
        let link = Link { journal, cid, session: self.trace_session, viewer };
        link.journal.endpoints.lock().unwrap().push((link.viewer.clone(), native.clone()));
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
                publisher.handoff_limiter = Some(handoff::Limiter::diagnostic(HandoffLimit {
                    order: HandoffOrder::Fifo,
                    max_outstanding_bytes: policy.limit_bytes.get(),
                }, link.journal.clock));
            }
            publisher.diagnostic = Some(Arc::new(Sender { native, link: link.clone(),
                expire_base:policy.and_then(|p| p.expire_base),
                late_open_base:policy.and_then(|p| p.late_open_base),
                reset_base:policy.and_then(|p| p.reset_base) }));
        } else {
            object_trace::install(Arc::new(link.clone())).map_err(|_| SessionError::Duplicate)?;
            self.diagnostic_receiver = Some((native, link.clone()));
        }
        Ok(link)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::session::publisher::effective_delivery_timeout;
    use std::time::Duration;

    #[tokio::test]
    async fn diagnostic_aborted_guard_is_not_completion() {
        let journal = Journal::new("test".into(), 1, "v0".into(), || 2);
        let link = Link { journal:journal.clone(), session:1, cid:"test".into(), viewer:"v0".into() };
        let guard = link.task("validate", json!("pc.base"));
        let task = tokio::spawn(async move {
            std::future::pending::<()>().await;
            guard.finish(true);
        });
        task.abort();
        assert!(task.await.unwrap_err().is_cancelled());
        link.task("validate", json!("pc.a")).finish(false);
        assert!(link.drained().is_err());
        let rows = journal.rows.lock().unwrap();
        assert_eq!(rows[0]["outcome"], "aborted");
        assert_eq!(rows[1]["outcome"], "failed");
    }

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
