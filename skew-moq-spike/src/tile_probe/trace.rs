//! Tile probe (P-T): probe-local `object_trace::Observer`.
//!
//! The transport calls an observer on its own tasks; this one only reads the
//! clock, offers a record to the bounded log sink (never blocks, never does
//! I/O) and keeps two small lookups the engines read:
//!
//! * publisher: the instant a SUBSCRIBE was decoded from the control stream
//!   (`t_learnt`), keyed by (session, request id);
//! * subscriber: the request id the transport bound to an outgoing SUBSCRIBE,
//!   recorded synchronously inside the first poll of the request.
//!
//! No hook is added to the transport (design section 4). A forwarding start is
//! the per-object event after the stream was opened and its header admitted
//! (B5); it is not a stream count.

use std::collections::HashMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};

use moq_transport::object_trace::{Boundary, ControlDirection, ControlMessage, Observer, TrackBinding};
use moq_transport::serve::{SubgroupObject, Track};

use super::log::{js, opt, LogSink};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Role {
    Publisher,
    Subscriber,
}

struct Link {
    track: Arc<Track>,
    session: u64,
    request_id: u64,
}

pub struct ProbeTrace {
    role: Role,
    sink: LogSink,
    learnt: Mutex<HashMap<(u64, u64), u64>>,
    links: Mutex<Vec<Link>>,
    /// Object-boundary callbacks seen, by boundary (index = `boundary_index`).
    counts: [AtomicU64; 8],
}

fn boundary_index(boundary: Boundary) -> usize {
    match boundary {
        Boundary::ReceiveRegistered => 0,
        Boundary::ReceiveComplete => 1,
        Boundary::ForwardStart => 2,
        Boundary::ForwardAccepted => 3,
        Boundary::ReceiveTimeout => 4,
        Boundary::ReceiveInterrupted => 5,
        Boundary::ForwardTimeout => 6,
        Boundary::ForwardInterrupted => 7,
    }
}

pub const BOUNDARY_NAMES: [&str; 8] = [
    "receive_registered",
    "receive_complete",
    "forward_start",
    "forward_accepted",
    "receive_timeout",
    "receive_interrupted",
    "forward_timeout",
    "forward_interrupted",
];

impl ProbeTrace {
    pub fn new(role: Role, sink: LogSink) -> Arc<Self> {
        Arc::new(Self {
            role,
            sink,
            learnt: Mutex::new(HashMap::new()),
            links: Mutex::new(Vec::new()),
            counts: Default::default(),
        })
    }

    /// Install as the process-global observer (once per process).
    pub fn install(self: &Arc<Self>) -> anyhow::Result<()> {
        moq_transport::object_trace::install(self.clone())
            .map_err(|_| anyhow::anyhow!("an object_trace observer is already installed"))
    }

    /// Publisher: when the SUBSCRIBE (session, request id) was decoded.
    pub fn take_learnt(&self, session: u64, request_id: u64) -> Option<u64> {
        self.learnt.lock().ok()?.remove(&(session, request_id))
    }

    /// Subscriber: the (session, request id) bound to the outgoing SUBSCRIBE
    /// that writes into `track` (identity = the address of the `Arc<Track>`
    /// of that request, which the record keeps alive).
    pub fn take_link(&self, track: usize) -> Option<(u64, u64)> {
        let mut links = self.links.lock().ok()?;
        let index = links.iter().position(|link| Arc::as_ptr(&link.track) as usize == track)?;
        let link = links.swap_remove(index);
        Some((link.session, link.request_id))
    }

    /// `{"receive_registered": n, ...}` for the end row.
    pub fn counts_json(&self) -> String {
        let parts: Vec<String> = BOUNDARY_NAMES
            .iter()
            .zip(self.counts.iter())
            .map(|(name, count)| format!("\"{name}\":{}", count.load(Ordering::Relaxed)))
            .collect();
        format!("{{{}}}", parts.join(","))
    }

    fn object(&self, boundary: Boundary, object: &Arc<SubgroupObject>, alias: u64, t_us: u64, received: Option<usize>) {
        self.counts[boundary_index(boundary)].fetch_add(1, Ordering::Relaxed);
        let log = match self.role {
            // Every forwarding boundary of the publisher is a row (B5).
            Role::Publisher => matches!(
                boundary,
                Boundary::ForwardStart | Boundary::ForwardAccepted | Boundary::ForwardTimeout | Boundary::ForwardInterrupted
            ),
            // The subscriber's own rx rows carry the completions; only the
            // abnormal receive ends are rows, the rest is counted.
            Role::Subscriber => matches!(boundary, Boundary::ReceiveTimeout | Boundary::ReceiveInterrupted),
        };
        if log {
            self.sink.object(boundary.as_str(), object, alias, t_us, received);
        }
    }
}

impl Observer for ProbeTrace {
    fn now_us(&self) -> u64 {
        skew_moq::now_us()
    }

    fn record(&self, boundary: Boundary, object: &Arc<SubgroupObject>, track_alias: u64, timestamp_us: u64) {
        self.object(boundary, object, track_alias, timestamp_us, None);
    }

    fn record_progress(
        &self,
        boundary: Boundary,
        object: &Arc<SubgroupObject>,
        track_alias: u64,
        timestamp_us: u64,
        received_bytes: Option<usize>,
    ) {
        self.object(boundary, object, track_alias, timestamp_us, received_bytes);
    }

    fn observes_control(&self) -> bool {
        true
    }

    fn record_control(
        &self,
        direction: ControlDirection,
        message: ControlMessage<'_>,
        session: u64,
        timestamp_us: u64,
        send_begin_us: Option<u64>,
    ) {
        let name = message.boundary(direction);
        let (request_id, detail) = match message {
            ControlMessage::Subscribe(m) => {
                if direction == ControlDirection::Received && self.role == Role::Publisher {
                    if let Ok(mut learnt) = self.learnt.lock() {
                        learnt.insert((session, m.id), timestamp_us);
                    }
                }
                (m.id, format!(",\"track\":{}", js(&m.track_name.to_string_lossy())))
            }
            ControlMessage::SubscribeOk(m) => (m.id, format!(",\"alias\":{}", m.track_alias)),
            ControlMessage::RequestError(m) => {
                (m.id, format!(",\"code\":{},\"reason\":{}", m.error_code, js(&m.reason.0)))
            }
            ControlMessage::PublishDone(m) => (
                m.id,
                format!(",\"code\":{},\"streams\":{},\"reason\":{}", m.status_code, m.stream_count, js(&m.reason.0)),
            ),
        };
        self.sink.row(format!(
            "{{\"k\":\"ctl\",\"msg\":\"{name}\",\"sess\":{session},\"req\":{request_id},\"t\":{timestamp_us},\"t_begin\":{}{detail}}}",
            opt(send_begin_us)
        ));
    }

    fn record_link(&self, binding: TrackBinding, session: u64, request_id: u64, track: &Arc<Track>, timestamp_us: u64) {
        if binding == TrackBinding::UpstreamSubscribe && self.role == Role::Subscriber {
            if let Ok(mut links) = self.links.lock() {
                links.push(Link { track: track.clone(), session, request_id });
            }
        }
        self.sink.row(format!(
            "{{\"k\":\"link\",\"binding\":\"{}\",\"sess\":{session},\"req\":{request_id},\"track\":{},\"t\":{timestamp_us}}}",
            binding.as_str(),
            js(&track.name.to_string_lossy())
        ));
    }
}
