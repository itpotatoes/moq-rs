// SPDX-FileCopyrightText: 2024-2026 Cloudflare Inc., Luke Curley, Mike English and contributors
// SPDX-FileCopyrightText: 2023-2024 Luke Curley and contributors
// SPDX-License-Identifier: MIT OR Apache-2.0

use std::{
    collections::{hash_map, HashMap, HashSet},
    io,
    sync::{Arc, Mutex, OnceLock},
    time::Duration,
};

use tokio::sync::Notify;

use crate::{
    coding::{Decode, TrackName, TrackNamespace},
    data,
    message::{self, Message, RequestErrorCode},
    mlog,
    serve::{self, FullTrackName, ServeError},
};

use crate::watch::Queue;

use super::{
    PendingRequest, PendingRequests, PublishReceived, PublishReceivedRecv, PublishedNamespace,
    PublishedNamespaceRecv, Reader, RequestId, RequestIdAllocation, Session, SessionConfig,
    SessionError, Subscribe, SubscribeRecv, SubscribeResponse,
};

// Default timeout for waiting for subscribe aliases to become available via SUBSCRIBE_OK (1 second)
const DEFAULT_ALIAS_WAIT_TIME_MS: u64 = 1000;

/// Classify a serve-layer error raised while receiving one subgroup stream.
///
/// Stream-local conditions — a duplicate or late subgroup identity, an
/// unknown/already-removed subscription, a wrong mode or size, or a closed
/// subgroup — must end only that stream's task; other streams of the track
/// keep serving. Only errors meaning the local consumer of the whole track is
/// gone (`Cancel`: all readers dropped; `Done`: track writer already closed)
/// or an internal invariant failure justify tearing down the subscription,
/// which sends UNSUBSCRIBE for the entire track.
fn serve_error_is_stream_local(err: &ServeError) -> bool {
    match err {
        ServeError::Duplicate
        | ServeError::NotFound
        | ServeError::NotFoundWithId(..)
        | ServeError::Mode
        | ServeError::Size
        | ServeError::Closed(_)
        | ServeError::NotImplemented(_)
        | ServeError::NotImplementedWithId(..) => true,
        ServeError::Cancel
        | ServeError::Done
        | ServeError::Internal(_)
        | ServeError::InternalWithId(..) => false,
    }
}

/// Optional, session-local inspection before subgroup deduplication and
/// object registration. Returning false rejects just this stream.
///
/// Every method after `interrupted` has a default body, so an audit that
/// implements only `admit` and `interrupted` keeps its behaviour, except that
/// its stream guard now exists from the stream's acceptance (CR3).
pub trait SubgroupAudit: Send + Sync {
    fn admit(&self, track: &TrackName, group: u64, subgroup: u64, object: u64, first: bool) -> bool;
    fn interrupted(&self, track: Option<&TrackName>, group: Option<u64>, reason: &str);

    /// Opt in to explicit stream ends (CR2): every registered object writer
    /// of an audited stream is held until the stream's end is known, the end
    /// is reported once through `stream_end` before any such writer is
    /// released, and a refused object's stream is discarded to its end
    /// within a bound instead of being stopped (CR5). With this opt-in the
    /// pre-object cases are reported through `stream_end`, not `interrupted`.
    fn explicit_stream_ends(&self) -> bool {
        false
    }

    /// Called synchronously when the session accepts a uni stream, before
    /// its task is first polled (CR3). Returns the stream's serial.
    fn accepted(&self) -> u64 {
        0
    }

    /// Reserve before queuing the reader, including a stalled first header.
    fn try_accept(&self) -> Option<u64> { Some(self.accepted()) }
    fn reader_released(&self, _serial: u64) {}

    /// `admit` with the serial returned by `accepted` (explicit mode only).
    fn admit_stream(&self, _serial: u64, track: &TrackName, group: u64, subgroup: u64, object: u64,
                    first: bool) -> bool {
        self.admit(track, group, subgroup, object, first)
    }

    /// Check the decoded declaration before allocating a subgroup or object.
    #[allow(clippy::too_many_arguments)]
    fn admit_declared(&self, serial: u64, track: &TrackName, group: u64, subgroup: u64,
                      object: u64, first: bool, _bytes: usize, _normal: bool) -> bool {
        self.admit_stream(serial, track, group, subgroup, object, first)
    }

    /// Optional explicit reader. Inspect the resolved subscription before
    /// registration, then consume chunks without a second stream task.
    fn bound_header(&self, _serial: u64, _object: IncomingObject<'_>, _extensions: bool) -> bool { true }
    fn required_header_bytes(&self) -> Option<usize> { None }
    fn payload(&self, _serial: u64, _chunk: &[u8]) {}

    /// A previously unknown alias was registered, possibly after stream_end.
    fn alias_bound(&self, _serial: u64, _alias: u64, _track: &TrackName) {}
    fn unresolved_overflow(&self, _serial: u64) {}

    /// Explicit mode: the stream's end, reported exactly once.
    fn stream_end(&self, _report: &StreamReport<'_>) {}

    /// Explicit mode: the remainder of a refused stream was discarded
    /// (`outcome`: "fin", "bound", "reset <code>" or "error <text>").
    fn stream_discarded(&self, _serial: u64, _bytes: u64, _outcome: &str) {}
    fn discard_end(&self, serial: u64, bytes: u64, outcome: &str, _reset_code: Option<u32>) {
        self.stream_discarded(serial, bytes, outcome);
    }
}

/// How an audited wire stream ended for the application (explicit mode).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum WireEnd {
    /// FIN confirmed after the last registered object; nothing followed.
    Fin,
    /// RESET_STREAM with this application code; `in_object` when it cut the
    /// payload of a registered object.
    Reset { code: u32, in_object: bool },
    /// Bytes after a complete object that are not a decodable object header
    /// (a truncated or malformed suffix); no identity is invented for them.
    MalformedSuffix(String),
    /// FIN inside a registered object's payload.
    TruncatedObject { remaining: u64 },
    /// The audit refused this object; the stream is discarded, bounded.
    Rejected { object: u64, first: bool },
    /// Any other read, decode or local failure after acceptance.
    Error(String),
    /// The stream ended before any object was registered.
    BeforeObject { reason: String, reset_code: Option<u32> },
    /// The stream task was dropped (session end or abort) first.
    Dropped,
}

/// One explicit stream end. `track` is resolved again from `alias` at the
/// time of the report when it was not known earlier (CR3).
pub struct StreamReport<'a> {
    pub serial: u64,
    pub alias: Option<u64>,
    pub track: Option<&'a TrackName>,
    pub group: Option<u64>,
    pub subgroup: Option<u64>,
    pub objects: u64,
    pub end: &'a WireEnd,
}

/// Bound on the bytes discarded from one refused stream (explicit mode).
pub const AUDIT_DISCARD_LIMIT: u64 = 262_144;

// Subgroup streams can beat SUBSCRIBE_OK. Reserve one bounded entry per
// unresolved serial, including interruptions whose guard has already gone.
const MAX_ALIAS_WAITERS: usize = 2048;
type FrozenTrack = Arc<OnceLock<TrackName>>;

/// Also covers cancellation of an accepted stream during session shutdown.
/// Disarm once the application has an object or an explicit identity error.
/// Constructed when the session accepts the stream (CR3), not on first poll.
pub(super) struct StreamAudit {
    sink: Arc<dyn SubgroupAudit>,
    track: Option<TrackName>,
    group: Option<u64>,
    pending: bool,
    reason: &'static str,
    /// The stream's task has started reading (false: still queued).
    polled: bool,
    alias: Option<u64>,
    aliases: Arc<Mutex<TrackAliasRegistry>>,
    frozen: FrozenTrack,
    explicit: bool,
    serial: u64,
    subgroup: Option<u64>,
    objects: u64,
    reported: bool,
    discarding: Option<u64>,
}

impl StreamAudit {
    fn observe_alias(&mut self, alias: u64) {
        self.alias = Some(alias);
        let mut registry = self.aliases.lock().unwrap();
        if let Some(track) = registry.bound.get(&alias) {
            self.track = Some(track.clone());
        } else if registry.waiters.len() < MAX_ALIAS_WAITERS {
            registry.waiters.push((alias, self.serial, self.frozen.clone()));
        } else {
            drop(registry);
            self.sink.unresolved_overflow(self.serial);
        }
    }

    fn resolve(&mut self) {
        if self.track.is_none() {
            self.track = self.frozen.get().cloned();
        }
    }

    /// Explicit mode: report the end once (later calls are ignored, so the
    /// first observation is kept).
    fn report(&mut self, end: WireEnd) {
        if !self.explicit || self.reported {
            return;
        }
        self.reported = true;
        self.pending = false;
        self.resolve();
        self.sink.stream_end(&StreamReport {
            serial: self.serial, alias: self.alias, track: self.track.as_ref(), group: self.group,
            subgroup: self.subgroup, objects: self.objects, end: &end,
        });
    }
}

impl Drop for StreamAudit {
    fn drop(&mut self) {
        if let Some(bytes) = self.discarding.take() {
            self.sink.discard_end(self.serial, bytes, "dropped", None);
        }
        let unpolled = "accepted stream dropped before its first read";
        if self.explicit {
            if !self.reported {
                let end = if self.objects == 0 {
                    WireEnd::BeforeObject {
                        reason: if self.polled { self.reason } else { unpolled }.to_owned(), reset_code: None,
                    }
                } else {
                    WireEnd::Dropped
                };
                self.report(end);
            }
        } else if self.pending {
            self.resolve();
            let reason = if self.polled { self.reason } else { unpolled };
            self.sink.interrupted(self.track.as_ref(), self.group, reason);
        }
        self.sink.reader_released(self.serial);
    }
}

/// Explicit mode: the end of a stream whose task returned an error before it
/// reported one (a header, alias or routing failure). No-op otherwise.
fn explicit_error_end(a: &mut StreamAudit, err: &SessionError) {
    if a.objects == 0 {
        a.report(WireEnd::BeforeObject { reason: err.to_string(), reset_code: err.stream_reset_code() });
    } else {
        a.report(WireEnd::Error(err.to_string()));
    }
}

/// Optional admission check BEFORE a local writer can hide a wire identity or
/// reserve a subgroup. A duplicate notification is observational only.
pub struct IncomingObject<'a> {
    pub session: u64,
    pub request_id: u64,
    pub track: &'a FullTrackName,
    pub header: &'a data::SubgroupHeader,
    pub object_id: u64,
    pub bytes: usize,
    pub duplicate: bool,
}

type AdmissionCheck = dyn Fn(IncomingObject<'_>) -> bool + Send + Sync;

// TODO remove Clone.
#[derive(Clone)]
pub struct Subscriber {
    admission: Arc<std::sync::OnceLock<Arc<AdmissionCheck>>>,
    /// Active inbound PUBLISH_NAMESPACE messages, keyed by namespace.
    published_namespaces: Arc<Mutex<HashMap<TrackNamespace, PublishedNamespaceRecv>>>,

    /// Queue of inbound PUBLISH_NAMESPACE events waiting to be consumed by the application.
    published_namespace_queue: Queue<PublishedNamespace>,

    /// The currently active outbound subscribes, keyed by request id.
    subscribes: Arc<Mutex<HashMap<u64, SubscribeRecv>>>,

    /// Outbound TRACK_STATUS requests awaiting a shared REQUEST_OK / REQUEST_ERROR response.
    track_statuses: Arc<Mutex<HashSet<u64>>>,

    /// Unified map of Track Alias → owning subscription (draft-16 §10.1).
    ///
    /// Track Aliases are session-scoped and shared between SUBSCRIBE-initiated
    /// and PUBLISH-initiated subscriptions, so a single map keyed by alias
    /// resolves an inbound stream/datagram to the correct receiver.
    track_alias_map: Arc<Mutex<TrackAliasRegistry>>,

    /// Notify when `track_alias_map` is updated (for stream/datagram routing
    /// that may arrive before SUBSCRIBE_OK populates the alias).
    track_alias_notify: Arc<Notify>,

    /// Active inbound PUBLISH subscriptions, keyed by PUBLISH request id.
    /// The transport writes Objects into the TrackWriter stored here;
    /// the application receives the TrackReader from PublishReceived::ok.
    publishes_received: Arc<Mutex<HashMap<u64, PublishReceivedRecv>>>,

    /// Queue of inbound PUBLISH events waiting for the application to accept.
    publish_received_queue: Queue<PublishReceived>,

    /// Tracks which (namespace, name) pairs this endpoint is subscribed to
    /// (as subscriber role) — covers both outbound SUBSCRIBE and inbound PUBLISH.
    /// Used for §5.1 same-role duplicate-subscription enforcement.
    subscriber_names: Arc<Mutex<SubscriberNameRegistry>>,

    /// The queue we will write any outbound control messages we want to send, the session run_send task
    /// will process the queue and send the message on the control stream.
    outgoing: Queue<Message>,

    /// Shared with Publisher so all requests within a session use unique IDs.
    /// When we need a new Request Id for sending a request, we can get it from here.
    /// The manager is shared with the Publisher, so the session uses unique request ids
    /// for all requests generated.  If we initiated the QUIC connection then request
    /// IDs start at 0 and increment by 2 (even numbers).  If we accepted an inbound
    /// QUIC connection then request IDs start at 1 and increment by 2 (odd numbers).
    request_id: RequestId,

    /// Tracks outbound subscriber-role requests waiting for OK/error responses.
    pending_requests: PendingRequests,

    /// Optional mlog writer for logging transport events
    mlog: Option<Arc<Mutex<mlog::MlogWriter>>>,

    /// The owning session's `object_trace` ordinal (0 outside a `Session`);
    /// observation identity only, never sent on the wire.
    trace_session: u64,
    subgroup_audit: Arc<OnceLock<Arc<dyn SubgroupAudit>>>,
}

/// Which subscription owns a given Track Alias (draft-16 §10.1).
///
/// SUBSCRIBE and PUBLISH share one session-scoped alias namespace, so a single
/// `track_alias_map` keyed by alias resolves inbound streams/datagrams to the
/// correct receiver.
#[derive(Clone, Copy, Debug)]
enum TrackOrigin {
    /// Alias belongs to an outbound SUBSCRIBE; carries the subscribe request id.
    Subscribe(u64),
    /// Alias belongs to an inbound PUBLISH; carries the PUBLISH request id.
    Publish(u64),
}

impl TrackOrigin {
    fn request_id(self) -> u64 {
        match self {
            Self::Subscribe(id) | Self::Publish(id) => id,
        }
    }
}

#[derive(Default)]
struct TrackAliasRegistry {
    by_alias: HashMap<u64, TrackOrigin>,
    bound: HashMap<u64, TrackName>,
    waiters: Vec<(u64, u64, FrozenTrack)>,
    by_request_id: HashMap<u64, u64>,
}

impl TrackAliasRegistry {
    fn contains_alias(&self, alias: u64) -> bool {
        self.by_alias.contains_key(&alias)
    }

    fn get(&self, alias: u64) -> Option<TrackOrigin> {
        self.by_alias.get(&alias).copied()
    }

    fn insert(&mut self, alias: u64, origin: TrackOrigin, name: TrackName) -> Result<Vec<u64>, ()> {
        if self.by_alias.contains_key(&alias) {
            return Err(());
        }

        if let Some(old_alias) = self.by_request_id.insert(origin.request_id(), alias) {
            self.by_alias.remove(&old_alias);
            self.bound.remove(&old_alias);
        }
        self.by_alias.insert(alias, origin);
        let mut resolved = Vec::new();
        self.waiters.retain(|(a, serial, slot)| {
            if *a != alias { return true; }
            let _ = slot.set(name.clone());
            resolved.push(*serial);
            false
        });
        self.bound.insert(alias, name);
        Ok(resolved)
    }

    fn remove_by_request_id(&mut self, request_id: u64) -> Option<TrackOrigin> {
        let alias = self.by_request_id.remove(&request_id)?;
        self.bound.remove(&alias);
        self.by_alias.remove(&alias)
    }

    #[cfg(test)]
    fn is_empty(&self) -> bool {
        self.by_alias.is_empty() && self.by_request_id.is_empty()
    }
}

#[derive(Default)]
struct SubscriberNameRegistry {
    by_name: HashMap<FullTrackName, u64>,
    by_request_id: HashMap<u64, FullTrackName>,
}

impl SubscriberNameRegistry {
    fn contains_name(&self, name: &FullTrackName) -> bool {
        self.by_name.contains_key(name)
    }

    fn insert(&mut self, name: FullTrackName, request_id: u64) {
        if let Some(old_name) = self.by_request_id.insert(request_id, name.clone()) {
            self.by_name.remove(&old_name);
        }
        if let Some(old_id) = self.by_name.insert(name, request_id) {
            self.by_request_id.remove(&old_id);
        }
    }

    fn remove_by_request_id(&mut self, request_id: u64) -> Option<FullTrackName> {
        let name = self.by_request_id.remove(&request_id)?;
        self.by_name.remove(&name);
        Some(name)
    }
}

impl Subscriber {
    /// Install before running this session. Only audited subscriptions
    /// preserve decoded wire IDs in the local object reader.
    pub fn audit_subgroups(&self, audit: Arc<dyn SubgroupAudit>) -> Result<(), SessionError> {
        self.subgroup_audit.set(audit).map_err(|_| SessionError::Internal)
    }

    /// Install once across this session's clones, before running the session.
    pub fn check_incoming_objects(&self, check: Arc<AdmissionCheck>) -> Result<(), SessionError> {
        self.admission.set(check).map_err(|_| SessionError::Duplicate)
    }

    pub fn observe_request_allocations(&self, callback: Arc<dyn Fn(super::AllocationObservation) + Send + Sync>) -> Result<(), SessionError> {
        self.request_id.observe_allocations(callback)
    }
    pub(super) fn new(
        outgoing: Queue<Message>,
        mlog: Option<Arc<Mutex<mlog::MlogWriter>>>,
        request_id: RequestId,
        pending_requests: PendingRequests,
    ) -> Self {
        Self {
            admission: Default::default(),
            published_namespaces: Default::default(),
            published_namespace_queue: Default::default(),
            subscribes: Default::default(),
            track_statuses: Default::default(),
            track_alias_map: Default::default(),
            track_alias_notify: Arc::new(Notify::new()),
            publishes_received: Default::default(),
            publish_received_queue: Default::default(),
            subscriber_names: Default::default(),
            outgoing,
            request_id,
            pending_requests,
            mlog,
            trace_session: 0,
            subgroup_audit: Default::default(),
        }
    }

    pub(super) fn set_trace_session(&mut self, trace_session: u64) {
        self.trace_session = trace_session;
    }

    /// Create an inbound/server QUIC connection, by accepting a bi-directional QUIC stream for control messages.
    pub async fn accept(
        session: web_transport::Session,
        transport: super::Transport,
    ) -> Result<(Session, Self), SessionError> {
        Self::accept_with_config(session, transport, SessionConfig::default()).await
    }

    pub async fn accept_with_config(
        session: web_transport::Session,
        transport: super::Transport,
        config: SessionConfig,
    ) -> Result<(Session, Self), SessionError> {
        let (session, _, subscriber) =
            Session::accept_with_config(session, None, transport, config).await?;
        let subscriber = subscriber.ok_or(SessionError::Internal)?;
        Ok((session, subscriber))
    }

    /// Create an outbound/client QUIC connection, by opening a bi-directional QUIC stream for control messages.
    pub async fn connect(
        session: web_transport::Session,
        transport: super::Transport,
    ) -> Result<(Session, Self), SessionError> {
        Self::connect_with_config(session, transport, SessionConfig::default()).await
    }

    pub async fn connect_with_config(
        session: web_transport::Session,
        transport: super::Transport,
        config: SessionConfig,
    ) -> Result<(Session, Self), SessionError> {
        let (session, _, subscriber) =
            Session::connect_with_config(session, None, transport, config).await?;
        Ok((session, subscriber))
    }

    /// Wait for the next inbound PUBLISH_NAMESPACE from the peer, if any.
    pub async fn published_namespace(&mut self) -> Option<PublishedNamespace> {
        self.published_namespace_queue.pop().await
    }

    /// Wait for the next inbound PUBLISH from the peer, if any.
    ///
    /// The returned [`PublishReceived`] must be accepted with
    /// [`PublishReceived::ok`] or dropped to reject.
    pub async fn publish_received(&mut self) -> Option<PublishReceived> {
        self.publish_received_queue.pop().await
    }

    /// Remove all subscriber-side state for an inbound PUBLISH.
    ///
    /// Called by `PublishReceived::drop` when the app did not call `ok()`.
    pub(super) fn remove_publish_received(&self, request_id: u64) {
        if let Err(err) = self.remove_publish_received_state(request_id) {
            tracing::error!(request_id, error = %err, "failed to remove inbound PUBLISH state");
        }
    }

    fn remove_publish_received_state(&self, request_id: u64) -> Result<(), SessionError> {
        self.publishes_received
            .lock()
            .map_err(|_| SessionError::Internal)?
            .remove(&request_id);
        self.track_alias_map
            .lock()
            .map_err(|_| SessionError::Internal)?
            .remove_by_request_id(request_id);
        self.subscriber_names
            .lock()
            .map_err(|_| SessionError::Internal)?
            .remove_by_request_id(request_id);
        Ok(())
    }

    fn add_mlog_event<F>(&self, make_event: F)
    where
        F: FnOnce(f64) -> mlog::Event,
    {
        if let Some(ref mlog) = self.mlog {
            if let Ok(mut mlog) = mlog.lock() {
                let event = make_event(mlog.elapsed_ms());
                let _ = mlog.add_event(event);
            }
        }
    }

    fn log_request_ok_parsed(&self, request_kind: &str, msg: &message::RequestOk) {
        self.add_mlog_event(|time| mlog::events::request_ok_parsed(time, 0, request_kind, msg));
    }

    fn log_request_error_parsed(&self, request_kind: &str, msg: &message::RequestError) {
        self.add_mlog_event(|time| mlog::events::request_error_parsed(time, 0, request_kind, msg));
    }

    fn log_request_error_created(&self, request_kind: &str, msg: &message::RequestError) {
        self.add_mlog_event(|time| mlog::events::request_error_created(time, 0, request_kind, msg));
    }

    pub(super) fn send_request_ok(&mut self, request_kind: &str, msg: message::RequestOk) {
        self.add_mlog_event(|time| mlog::events::request_ok_created(time, 0, request_kind, &msg));
        self.send_message(msg);
    }

    pub(super) fn send_request_error(&mut self, request_kind: &str, msg: message::RequestError) {
        self.log_request_error_created(request_kind, &msg);
        self.send_message(msg);
    }

    /// Allocate the next outbound request ID, enforcing the peer-advertised maximum.
    ///
    /// Returns `Err(TooManyRequests)` if no budget remains and also sends
    /// REQUESTS_BLOCKED if not already sent for this limit.
    fn get_next_request_id(&mut self) -> Result<u64, SessionError> {
        match self.request_id.allocate()? {
            RequestIdAllocation::Allocated(id) => Ok(id),
            blocked @ RequestIdAllocation::Blocked { .. } => {
                if let Some(msg) = blocked.requests_blocked() {
                    let _ = self.outgoing.push(msg.into());
                }
                Err(SessionError::TooManyRequests)
            }
        }
    }

    pub fn track_status(
        &mut self,
        track_namespace: &TrackNamespace,
        track_name: impl Into<TrackName>,
    ) {
        let id = match self.get_next_request_id() {
            Ok(id) => id,
            Err(e) => {
                tracing::warn!(error = %e, "could not send TRACK_STATUS: request ID limit reached");
                return;
            }
        };
        if let Ok(mut track_statuses) = self.track_statuses.lock() {
            track_statuses.insert(id);
        } else {
            tracing::warn!("could not track outbound TRACK_STATUS: lock poisoned");
            return;
        }
        self.send_message(message::TrackStatus {
            id,
            track_namespace: track_namespace.clone(),
            track_name: track_name.into(),
            params: Default::default(),
        });
        // TODO(itzmanish): make async and wait for response?
    }

    /// Subscribe to a track by creating a new subscribe request to the publisher.  Block until subscription is closed.
    pub async fn subscribe(&mut self, track: serve::TrackWriter) -> Result<(), ServeError> {
        let subscribe = self.subscribe_open(track).await?;
        subscribe.closed().await
    }

    /// Subscribe to a track and wait until the publisher acknowledges it.
    pub async fn subscribe_open(
        &mut self,
        track: serve::TrackWriter,
    ) -> Result<Subscribe, ServeError> {
        self.subscribe_open_with_params(track, Default::default()).await
    }

    /// Subscribe with explicit request parameters.
    ///
    /// The default [`subscribe_open`](Self::subscribe_open) path remains
    /// byte-identical. This entry point is used by experiments that
    /// deliberately request hop-local DELIVERY_TIMEOUT.
    pub async fn subscribe_open_with_params(
        &mut self,
        track: serve::TrackWriter,
        params: crate::coding::KeyValuePairs,
    ) -> Result<Subscribe, ServeError> {
        let mut send = self.prepare_subscribe_with_params(track, params)?;
        send.send_request();
        send.ok().await?;
        Ok(send)
    }

    /// Reserve/register a subscription without sending it. This permits an
    /// application to persist request identity before wire issuance, and to
    /// drive acknowledgement/activation deadlines without blocking its policy.
    /// Call `Subscribe::send_request` once; dropping an unsent handle unregisters
    /// it without sending an UNSUBSCRIBE for a request the peer never received.
    /// The wire requires contiguous request IDs: send prepared handles in
    /// allocation order. After abandoning an unsent ID, end this session;
    /// that ID is not reusable and a later request would create a wire gap.
    pub fn prepare_subscribe_with_params(
        &mut self,
        track: serve::TrackWriter,
        params: crate::coding::KeyValuePairs,
    ) -> Result<Subscribe, ServeError> {
        let request_id = self
            .get_next_request_id()
            .map_err(|e| ServeError::internal_ctx(format!("request ID limit: {}", e)))?;

        // §5.1: enforce single subscriber-role subscription per track.
        // Both outbound SUBSCRIBE and inbound PUBLISH make this endpoint the
        // subscriber for the track.
        let full_name = FullTrackName {
            namespace: track.namespace.clone(),
            name: track.name.clone(),
        };
        {
            let mut names = self
                .subscriber_names
                .lock()
                .map_err(|_| ServeError::internal_ctx("subscriber_names lock poisoned"))?;
            if names.contains_name(&full_name) {
                return Err(ServeError::Duplicate);
            }
            names.insert(full_name.clone(), request_id);
        }

        if let Err(err) = self
            .pending_requests
            .insert(request_id, PendingRequest::Subscribe)
        {
            if let Ok(mut names) = self.subscriber_names.lock() {
                names.remove_by_request_id(request_id);
            }
            return Err(ServeError::internal_ctx(format!(
                "pending request insert: {}",
                err
            )));
        }

        // Bind this request to its track incarnation for an opted-in observer
        // only (no Arc clone otherwise); bound before the SUBSCRIBE is queued.
        let trace_track = crate::object_trace::observing_control().then(|| track.info.clone());
        let (send, recv) =
            match Subscribe::new_with_params(self.clone(), request_id, track, params) {
                Ok(pair) => pair,
                Err(err) => {
                    let _ = self.pending_requests.remove(request_id);
                    if let Ok(mut names) = self.subscriber_names.lock() {
                        names.remove_by_request_id(request_id);
                    }
                    return Err(serve::ServeError::from(err));
                }
            };
        match self.subscribes.lock() {
            Ok(mut subscribes) => {
                subscribes.insert(request_id, recv);
            }
            Err(_) => {
                let _ = self.pending_requests.remove(request_id);
                if let Ok(mut names) = self.subscriber_names.lock() {
                    names.remove_by_request_id(request_id);
                }
                return Err(ServeError::internal_ctx("subscribe lock poisoned"));
            }
        }
        if let Some(track) = &trace_track {
            crate::object_trace::link(
                crate::object_trace::TrackBinding::UpstreamSubscribe,
                self.trace_session, request_id, track,
            );
        }
        Ok(send)
    }

    /// Send a message to the publisher via the control stream.
    pub(super) fn queue_subscribe(&mut self, msg: message::Subscribe) -> Result<(), ServeError> {
        self.outgoing.push(message::Subscriber::Subscribe(msg).into()).map_err(|_| ServeError::Done)
    }

    pub(super) fn send_message<M: Into<message::Subscriber>>(&mut self, msg: M) {
        let msg = msg.into();

        // Remove our entry on terminal state.
        // Draft-16: PUBLISH_NAMESPACE_CANCEL carries Request ID, so look up
        // the namespace by iterating the map.
        if let message::Subscriber::PublishNamespaceCancel(msg) = &msg {
            let _ = self.drop_publish_namespace(msg.id);
        }

        // TODO report dropped messages?
        let _ = self.outgoing.push(msg.into());
    }

    /// Receive a message from the publisher via the control stream.
    pub(super) fn recv_message(&mut self, msg: message::Publisher) -> Result<(), SessionError> {
        match &msg {
            message::Publisher::PublishNamespace(msg) => self.recv_publish_namespace(msg)?,
            message::Publisher::PublishNamespaceDone(msg) => {
                self.recv_publish_namespace_done(msg)?;
            }
            // PUBLISH: publisher-initiated subscription (draft-16 §9.13).
            message::Publisher::Publish(msg) => self.recv_publish(msg)?,
            // PUBLISH_DONE terminates either a SUBSCRIBE-created or PUBLISH-created
            // subscription.  The request id alone does not tell us which map to look
            // in; we check both (§9.15).
            message::Publisher::PublishDone(msg) => self.recv_publish_done(msg)?,
            message::Publisher::SubscribeOk(msg) => self.recv_subscribe_ok(msg)?,
            // Draft-16 shared responses (REQUEST_OK / REQUEST_ERROR).
            message::Publisher::RequestOk(msg) => self.recv_request_ok(msg)?,
            message::Publisher::RequestError(msg) => self.recv_request_error(msg)?,
            // FETCH_OK is part of draft-16, but FETCH is not implemented here yet.
            message::Publisher::FetchOk(msg) => {
                tracing::debug!(
                    target: "moq_transport::control",
                    request_id = msg.id,
                    "received FETCH_OK for unsupported FETCH — ignoring"
                );
            }
        }

        Ok(())
    }

    /// Handle reception of an inbound PUBLISH_NAMESPACE from the publisher.
    fn recv_publish_namespace(
        &mut self,
        msg: &message::PublishNamespace,
    ) -> Result<(), SessionError> {
        let mut published_namespaces = self
            .published_namespaces
            .lock()
            .map_err(|_| SessionError::Internal)?;

        // Duplicate PUBLISH_NAMESPACE for the same namespace within a session is invalid.
        let entry = match published_namespaces.entry(msg.track_namespace.clone()) {
            hash_map::Entry::Occupied(_) => return Err(SessionError::Duplicate),
            hash_map::Entry::Vacant(entry) => entry,
        };

        let (published_ns, recv) =
            PublishedNamespace::new(self.clone(), msg.id, msg.track_namespace.clone());
        if let Err(published_ns) = self.published_namespace_queue.push(published_ns) {
            published_ns.close(ServeError::Cancel)?;
            return Ok(());
        }
        entry.insert(recv);

        Ok(())
    }

    /// Handle reception of PUBLISH_NAMESPACE_DONE from the publisher.
    fn recv_publish_namespace_done(
        &mut self,
        msg: &message::PublishNamespaceDone,
    ) -> Result<(), SessionError> {
        // Draft-16 §9.22: PUBLISH_NAMESPACE_DONE carries Request ID, not namespace.
        if let Some(recv) = self.drop_publish_namespace(msg.id) {
            recv.recv_done()?;
        }
        Ok(())
    }

    /// Handle the reception of a SUBSCRIBE_OK message from the publisher.
    pub(super) fn recv_subscribe_ok(
        &mut self,
        msg: &message::SubscribeOk,
    ) -> Result<(), SessionError> {
        if let Some(subscribe) = self
            .subscribes
            .lock()
            .map_err(|_| SessionError::Internal)?
            .get_mut(&msg.id)
        {
            // Track Aliases are session-scoped (§10.1).  The SUBSCRIBE_OK alias
            // must not collide with any alias already bound by a SUBSCRIBE or a
            // PUBLISH subscription.
            let name = subscribe.name.clone();
            let resolved = {
                let mut aliases = self
                    .track_alias_map
                    .lock()
                    .map_err(|_| SessionError::Internal)?;
                if aliases.contains_alias(msg.track_alias) {
                    return Err(SessionError::Duplicate);
                }
                aliases
                    .insert(msg.track_alias, TrackOrigin::Subscribe(msg.id), name.clone())
                    .map_err(|_| SessionError::Duplicate)?
            };
            if let Some(audit) = self.subgroup_audit.get() {
                for serial in resolved { audit.alias_bound(serial, msg.track_alias, &name); }
            }

            // Notify waiting tasks that the alias map has been updated.
            self.track_alias_notify.notify_waiters();

            // Notify the subscribe of the successful subscription.
            subscribe.ok(msg.track_alias)?;
        }

        Ok(())
    }

    /// Opt-in drain: release the active name, but keep the old request and alias
    /// distinct from a subsequent incarnation of that name.
    pub(super) fn retain_subscribe_route(&mut self, id: u64) {
        if let Ok(mut subscribes) = self.subscribes.lock() {
            if let Some(subscribe) = subscribes.get_mut(&id) { subscribe.retained = true; }
        }
        if let Ok(mut names) = self.subscriber_names.lock() { names.remove_by_request_id(id); }
    }

    /// Remove a subscribe from our map of active subscribes, the alias map, and subscriber_names.
    pub(super) fn remove_subscribe(&mut self, id: u64) -> Option<SubscribeRecv> {
        let _ = self.pending_requests.remove(id);
        let subscribe = self.subscribes.lock().ok().and_then(|mut s| s.remove(&id));
        if let Ok(mut alias_map) = self.track_alias_map.lock() {
            alias_map.remove_by_request_id(id);
        }
        if let Ok(mut names) = self.subscriber_names.lock() {
            names.remove_by_request_id(id);
        }
        subscribe
    }

    /// Capture the response before relinquishing dispatcher ownership. Explicit
    /// local retirement uses this same lock, so it cannot resolve a claimed
    /// response as LocalEnd while its dispatcher continues outside the map.
    pub(super) fn take_subscribe_response(&mut self,id:u64,response:SubscribeResponse)->Option<SubscribeRecv> {
        let subscribe=self.subscribes.lock().ok().and_then(|mut routes| {
            if let Some(route)=routes.get(&id){route.capture_response(response);}
            routes.remove(&id)
        });
        let _=self.pending_requests.remove(id);
        if let Ok(mut aliases)=self.track_alias_map.lock(){aliases.remove_by_request_id(id);}
        if let Ok(mut names)=self.subscriber_names.lock(){names.remove_by_request_id(id);}
        subscribe
    }

    /// Opt-in application notification of an actual non-local session end.
    /// Resolves only the new initial-response waiters, without changing legacy
    /// stream/handle closure or enqueuing any protocol message.
    pub fn end_pending_responses(&self,at_us:u64,cause:&str) {
        if let Ok(routes)=self.subscribes.lock() {
            for route in routes.values(){route.capture_response(SubscribeResponse::SessionEnded {at_us,cause:cause.into()});}
        }
    }

    /// Handle an inbound PUBLISH from the publisher (draft-16 §9.13).
    ///
    /// This establishes a publisher-initiated subscription.  The endpoint
    /// becomes the subscriber for this track.
    fn recv_publish(&mut self, msg: &message::Publish) -> Result<(), SessionError> {
        // First-cut policy: reject non-empty TrackExtensions.
        // We do not yet propagate track extensions through the serve model, so
        // accepting them would silently drop relay-visible metadata (§8.6).
        // TODO(itzmanish): lift this restriction once TrackExtensions are
        // carried through TrackReader/TrackWriter.
        if !msg.track_extensions.is_empty() {
            self.send_request_error(
                "publish",
                message::RequestError {
                    id: msg.id,
                    error_code: RequestErrorCode::NotSupported as u64,
                    retry_interval: 0,
                    reason: crate::coding::ReasonPhrase(
                        "track extensions not supported".to_string(),
                    ),
                },
            );
            return Ok(());
        }

        // §5.1: enforce single subscriber-role subscription per track.
        // Both outbound SUBSCRIBE and inbound PUBLISH make this endpoint the
        // subscriber for the given (namespace, name).
        let full_name = FullTrackName {
            namespace: msg.track_namespace.clone(),
            name: msg.track_name.clone(),
        };

        // Parse FORWARD and LARGEST_OBJECT from the PUBLISH params before
        // reserving session state, so malformed parameters cannot leave stale
        // alias/name entries behind.
        let initial_forward = msg
            .params
            .forward()
            .map_err(SessionError::Decode)?
            .unwrap_or(true);
        let largest_location = msg.params.largest_object().map_err(SessionError::Decode)?;

        // Reserve the track name before queueing the PublishReceived. The
        // duplicate-subscription check intentionally runs before the alias
        // check so a duplicate PUBLISH for the same track is rejected as a
        // request error instead of a duplicate-alias session close.
        {
            let mut names = self
                .subscriber_names
                .lock()
                .map_err(|_| SessionError::Internal)?;
            if names.contains_name(&full_name) {
                drop(names);
                self.send_request_error(
                    "publish",
                    message::RequestError {
                        id: msg.id,
                        error_code: RequestErrorCode::DuplicateSubscription as u64,
                        retry_interval: 0,
                        reason: crate::coding::ReasonPhrase("duplicate subscription".to_string()),
                    },
                );
                return Ok(());
            }

            names.insert(full_name.clone(), msg.id);
        }

        // Then reserve the alias without holding subscriber_names, avoiding a
        // lock-order dependency between cleanup and inbound PUBLISH handling.
        let alias_result = match self.track_alias_map.lock() {
            Ok(mut aliases) => {
                if aliases.contains_alias(msg.track_alias) {
                    // §9.13: duplicate Track Alias for a different track closes the session.
                    Err(SessionError::Duplicate)
                } else {
                    aliases
                        .insert(msg.track_alias, TrackOrigin::Publish(msg.id), msg.track_name.clone())
                        .map_err(|_| SessionError::Duplicate)
                }
            }
            Err(_) => Err(SessionError::Internal),
        };
        if let Err(err) = alias_result {
            if let Ok(mut names) = self.subscriber_names.lock() {
                names.remove_by_request_id(msg.id);
            }
            return Err(err);
        }

        if let (Ok(resolved), Some(audit)) = (alias_result, self.subgroup_audit.get()) {
            for serial in resolved { audit.alias_bound(serial, msg.track_alias, &msg.track_name); }
        }

        // Allocate the track.  The transport owns the writer; the application
        // receives the reader via PublishReceived::ok.
        let (writer, reader) =
            crate::serve::Track::new(msg.track_namespace.clone(), msg.track_name.clone()).produce();

        // Build both handles sharing the same state.
        let (publish_received, recv) = PublishReceivedRecv::produce(
            self.clone(),
            msg.id,
            msg.track_alias,
            msg.track_namespace.clone(),
            msg.track_name.clone(),
            initial_forward,
            largest_location,
            writer,
            reader,
        );

        // The alias was registered before queueing the PublishReceived so that
        // Object streams racing the PUBLISH (§5.1 allows pre-PUBLISH_OK
        // delivery) can be resolved immediately.
        self.track_alias_notify.notify_waiters();

        // Store the transport recv handle keyed by request id.
        match self.publishes_received.lock() {
            Ok(mut publishes_received) => {
                publishes_received.insert(msg.id, recv);
            }
            Err(_) => {
                if let Ok(mut aliases) = self.track_alias_map.lock() {
                    aliases.remove_by_request_id(msg.id);
                }
                if let Ok(mut names) = self.subscriber_names.lock() {
                    names.remove_by_request_id(msg.id);
                }
                return Err(SessionError::Internal);
            }
        }

        tracing::debug!(
            target: "moq_transport::control",
            request_id = msg.id,
            track_alias = msg.track_alias,
            namespace = %msg.track_namespace,
            name = %msg.track_name,
            forward = initial_forward,
            "received PUBLISH"
        );

        // If the application is no longer listening, drop the PublishReceived
        // which sends REQUEST_ERROR back to the publisher.
        if self.publish_received_queue.push(publish_received).is_err() {
            // Queue is closed; clean up state we just inserted.
            self.remove_publish_received(msg.id);
        }

        Ok(())
    }

    /// Handle PUBLISH_DONE from the publisher (draft-16 §9.15).
    ///
    /// PUBLISH_DONE terminates either a SUBSCRIBE-created subscription
    /// (publisher sends PUBLISH_DONE after SUBSCRIBE was sent to it) or a
    /// PUBLISH-created subscription (publisher sends PUBLISH_DONE to end its
    /// push).  The request id alone does not tell us which map to look in,
    /// so we check both.
    fn recv_publish_done(&mut self, msg: &message::PublishDone) -> Result<(), SessionError> {
        let err = if msg.status_code == message::PublishDoneCode::TrackEnded as u64 {
            ServeError::Done
        } else {ServeError::Closed(msg.status_code)};
        // A control FIN is not proof that every independently ordered subgroup
        // has arrived. The explicit drain owner releases this route at its bound.
        {
            let routes=self.subscribes.lock().map_err(|_| SessionError::Internal)?;
            if let Some(route)=routes.get(&msg.id) {
                route.capture_response(SubscribeResponse::Error(err.clone()));
                if route.retained {return Ok(());}
            }
        }
        // Check SUBSCRIBE-initiated subscriptions first.
        if let Some(subscribe) = self.take_subscribe_response(msg.id,SubscribeResponse::Error(err.clone())) {
            #[cfg(test)] super::subscribe::response_tests::claimed();
            subscribe.error(err)?;
            return Ok(());
        }

        // Then check PUBLISH-initiated subscriptions.
        let recv = self
            .publishes_received
            .lock()
            .map_err(|_| SessionError::Internal)?
            .remove(&msg.id);
        if let Some(mut recv) = recv {
            recv.recv_done(msg.status_code);
            self.track_alias_map
                .lock()
                .map_err(|_| SessionError::Internal)?
                .remove_by_request_id(msg.id);
            self.subscriber_names
                .lock()
                .map_err(|_| SessionError::Internal)?
                .remove_by_request_id(msg.id);
        } else {
            tracing::debug!(
                target: "moq_transport::control",
                request_id = msg.id,
                "received PUBLISH_DONE for unknown subscription — ignoring"
            );
        }

        Ok(())
    }

    /// Handle REQUEST_OK from the publisher (draft-16 §9.7).
    ///
    /// REQUEST_OK is the shared positive response for REQUEST_UPDATE, TRACK_STATUS,
    /// SUBSCRIBE_NAMESPACE, and PUBLISH_NAMESPACE. SUBSCRIBE uses its own dedicated
    /// SUBSCRIBE_OK message (§9.10) and does not come through this handler.
    fn recv_request_ok(&mut self, msg: &message::RequestOk) -> Result<(), SessionError> {
        if self.drop_track_status(msg.id)? {
            let request_kind = "track_status";
            self.log_request_ok_parsed(request_kind, msg);
            tracing::debug!(
                target: "moq_transport::control",
                request_id = msg.id,
                request_kind,
                "received REQUEST_OK"
            );
            return Ok(());
        }

        let request_kind = "unknown";
        self.log_request_ok_parsed(request_kind, msg);
        tracing::debug!(
            target: "moq_transport::control",
            request_id = msg.id,
            request_kind,
            "received REQUEST_OK"
        );
        Ok(())
    }

    /// Handle REQUEST_ERROR from the publisher (draft-16 §9.8).
    ///
    /// Routes to an active SUBSCRIBE by request id, otherwise logs and ignores.
    pub(super) fn recv_request_error(
        &mut self,
        msg: &message::RequestError,
    ) -> Result<(), SessionError> {
        // Route to a matching SUBSCRIBE if present.
        if let Some(subscribe) = self.take_subscribe_response(msg.id,SubscribeResponse::Refused {
            code:msg.error_code,reason:msg.reason.0.to_string()}) {
            self.log_request_error_parsed("subscribe", msg);
            #[cfg(test)] super::subscribe::response_tests::claimed();
            subscribe.refused(msg.error_code, msg.reason.0.to_string())?;
            tracing::debug!(
                target: "moq_transport::control",
                request_id = msg.id,
                request_kind = "subscribe",
                error_code = msg.error_code,
                retry_interval = msg.retry_interval,
                reason = %msg.reason.0,
                "received REQUEST_ERROR"
            );
            return Ok(());
        } else if self.drop_track_status(msg.id)? {
            self.log_request_error_parsed("track_status", msg);
            tracing::debug!(
                target: "moq_transport::control",
                request_id = msg.id,
                request_kind = "track_status",
                error_code = msg.error_code,
                retry_interval = msg.retry_interval,
                reason = %msg.reason.0,
                "received REQUEST_ERROR"
            );
            return Ok(());
        }

        self.log_request_error_parsed("unknown", msg);
        tracing::debug!(
            target: "moq_transport::control",
            request_id = msg.id,
            request_kind = "unknown",
            error_code = msg.error_code,
            retry_interval = msg.retry_interval,
            reason = %msg.reason.0,
            "received REQUEST_ERROR"
        );
        Ok(())
    }

    pub(super) fn recv_request_timeout(
        &mut self,
        id: u64,
        request: PendingRequest,
    ) -> Result<(), SessionError> {
        match request {
            PendingRequest::Subscribe => {
                if let Some(subscribe) = self.remove_subscribe(id) {
                    subscribe.error(ServeError::internal_ctx("SUBSCRIBE response timed out"))?;
                }
            }
            PendingRequest::PublishNamespace | PendingRequest::Publish => {
                return Err(SessionError::Internal)
            }
        }

        Ok(())
    }

    fn drop_track_status(&mut self, id: u64) -> Result<bool, SessionError> {
        Ok(self
            .track_statuses
            .lock()
            .map_err(|_| SessionError::Internal)?
            .remove(&id))
    }

    fn drop_publish_namespace(&mut self, id: u64) -> Option<PublishedNamespaceRecv> {
        if let Ok(mut ns) = self.published_namespaces.lock() {
            let key = ns
                .iter()
                .find(|(_k, v)| v.request_id == id)
                .map(|(k, _)| k.clone());
            if let Some(key) = key {
                return ns.remove(&key);
            }
        }
        None
    }

    /// Resolve a Track Alias to its owning subscription (draft-16 §10.1).
    ///
    /// PUBLISH aliases are registered eagerly in `recv_publish` (before
    /// PUBLISH_OK), and SUBSCRIBE aliases in `recv_subscribe_ok`. A stream or
    /// datagram can still race ahead of SUBSCRIBE_OK, so when `timeout_ms` is
    /// set we wait up to that long for the alias to appear.
    ///
    /// Returns `None` if the alias is not found (immediately when `timeout_ms`
    /// is `None`, or after the timeout otherwise).
    async fn get_track_origin_by_alias(
        &self,
        track_alias: u64,
        timeout_ms: Option<u64>,
    ) -> Result<Option<TrackOrigin>, SessionError> {
        // Fast path: already present.
        {
            let aliases = self
                .track_alias_map
                .lock()
                .map_err(|_| SessionError::Internal)?;
            if let Some(origin) = aliases.get(track_alias) {
                return Ok(Some(origin));
            }
        }

        let timeout_ms = match timeout_ms {
            Some(ms) => ms,
            None => return Ok(None),
        };

        let timeout_duration = Duration::from_millis(timeout_ms);
        tokio::time::timeout(timeout_duration, async {
            loop {
                // Register notification before checking to avoid a TOCTOU gap.
                let notified = self.track_alias_notify.notified();

                {
                    let aliases = self
                        .track_alias_map
                        .lock()
                        .map_err(|_| SessionError::Internal)?;
                    if let Some(origin) = aliases.get(track_alias) {
                        return Ok(Some(origin));
                    }
                }

                notified.await;
            }
        })
        .await
        .unwrap_or(Ok(None))
    }

    /// The stream guard of a newly accepted stream, if an audit is installed
    /// (CR3): built synchronously on acceptance and moved into the stream's
    /// queued task, so a stream dropped before its first poll is reported.
    pub(super) fn stream_audit(&self) -> Result<Option<StreamAudit>, ()> {
        let Some(sink) = self.subgroup_audit.get().cloned() else { return Ok(None) };
        let explicit = sink.explicit_stream_ends();
        let serial = sink.try_accept().ok_or(())?;
        Ok(Some(StreamAudit {
            sink, track: None, group: None, pending: true, reason: "incomplete subgroup header", polled: false,
            alias: None,
            aliases: self.track_alias_map.clone(), frozen: Arc::default(),
            explicit, serial, subgroup: None, objects: 0, reported: false, discarding: None,
        }))
    }

    fn audit_track(&self, origin: TrackOrigin) -> Option<TrackName> {
        if let TrackOrigin::Subscribe(id) = origin {
            return self.subscribes.lock().ok()?.get(&id).map(|sub| sub.name.clone());
        }
        self.subscriber_names.lock().ok()?.by_request_id
            .get(&origin.request_id()).map(|t| t.name.clone())
    }

    // Decode the subgroup prefix field by field only for the audit. A
    // truncated header can still identify a track, or both track and group.
    async fn audited_header(
        &self, reader: &mut Reader, audit: &mut StreamAudit,
    ) -> Result<data::StreamHeader, SessionError> {
        let header_type = reader.decode::<data::StreamHeaderType>().await?;
        if !header_type.is_subgroup() {
            return Err(SessionError::unimplemented("non-SUBGROUP stream types"));
        }
        let track_alias = reader.decode().await?;
        // Keep the alias: when it is not known yet, the guard resolves it
        // again at the time it reports (CR3).
        audit.observe_alias(track_alias);
        let group_id = reader.decode().await?;
        audit.group = Some(group_id);
        let subgroup_id = if header_type.has_subgroup_id() {
            Some(reader.decode().await?)
        } else {
            None
        };
        audit.subgroup = subgroup_id;
        let publisher_priority = reader.decode().await?;
        audit.reason = "stream ended before object registration";
        Ok(data::StreamHeader {
            header_type, fetch_header: None,
            subgroup_header: Some(data::SubgroupHeader {
                header_type, track_alias, group_id, subgroup_id, publisher_priority,
            }),
        })
    }

    /// Handle reception of a new stream from the QUIC session.
    pub(super) async fn recv_stream(
        mut self,
        stream: web_transport::RecvStream,
        mut audit: Option<StreamAudit>,
    ) -> Result<(), SessionError> {
        tracing::trace!("[SUBSCRIBER] recv_stream: new stream received, decoding header");
        let mut reader = Reader::new(stream);
        reader.session=self.trace_session;
        if let Some(a) = audit.as_mut() {
            a.polled = true;
        }
        let res = self.recv_stream_audited(reader, audit.as_mut()).await;
        if let (Some(a), Err(err)) = (audit.as_mut(), &res) {
            explicit_error_end(a, err);
        }
        res
    }

    async fn recv_stream_audited(
        &mut self,
        mut reader: Reader,
        mut audit: Option<&mut StreamAudit>,
    ) -> Result<(), SessionError> {
        // Decode the stream header
        let stream_header = match audit.as_deref_mut() {
            Some(a) => self.audited_header(&mut reader, a).await?,
            None => reader.decode::<data::StreamHeader>().await?,
        };
        tracing::trace!(
            "[SUBSCRIBER] recv_stream: decoded stream header type={:?}",
            stream_header.header_type
        );

        // No fetch support yet
        if !stream_header.header_type.is_subgroup() {
            return Err(SessionError::unimplemented("non-SUBGROUP stream types"));
        }

        let subgroup_header = stream_header
            .subgroup_header
            .ok_or(SessionError::Internal)?;

        // Log subgroup header parsed/received
        if let Some(ref mlog) = self.mlog {
            if let Ok(mut mlog_guard) = mlog.lock() {
                let time = mlog_guard.elapsed_ms();
                let stream_id = 0; // TODO: Placeholder, need actual QUIC stream ID
                let event = mlog::subgroup_header_parsed(time, stream_id, &subgroup_header);
                let _ = mlog_guard.add_event(event);
            }
        }

        let track_alias = subgroup_header.track_alias;
        tracing::trace!(
            "[SUBSCRIBER] recv_stream: stream for subscription track_alias={}",
            track_alias
        );

        let mlog = self.mlog.clone();
        let res = self
            .recv_stream_inner(reader, stream_header.header_type, subgroup_header, mlog, audit.as_deref_mut())
            .await;
        // Explicit mode: classify an unreported end before a stream-local
        // error is absorbed below.
        if let (Some(a), Err(err)) = (audit.as_deref_mut(), &res) {
            explicit_error_end(a, err);
        }
        if let Err(SessionError::Serve(err)) = &res {
            // An error scoped to this one subgroup stream must not tear down
            // the subscription: terminate only this stream's task.
            if serve_error_is_stream_local(err) {
                tracing::warn!(
                    "[SUBSCRIBER] recv_stream: stream-local error for track_alias={}: {:?}; subscription kept",
                    track_alias,
                    err
                );
                return Ok(());
            }

            tracing::warn!(
                "[SUBSCRIBER] recv_stream: stream processing error for track_alias={}: {:?}",
                track_alias,
                err
            );
            // The writer is closed, so we should terminate.
            // TODO it would be nice to do this immediately when the Writer is closed.
            if let Some(TrackOrigin::Subscribe(subscribe_id)) =
                self.get_track_origin_by_alias(track_alias, None).await?
            {
                if let Some(subscribe) = self.remove_subscribe(subscribe_id) {
                    subscribe.error(err.clone())?;
                }
            }
        }

        res
    }

    /// Continue handling the reception of a new stream from the QUIC session.
    async fn recv_stream_inner(
        &mut self,
        reader: Reader,
        stream_header_type: data::StreamHeaderType,
        subgroup_header: data::SubgroupHeader,
        mlog: Option<Arc<Mutex<mlog::MlogWriter>>>,
        mut audit: Option<&mut StreamAudit>,
    ) -> Result<(), SessionError> {
        let track_alias = subgroup_header.track_alias;
        tracing::trace!(
            "[SUBSCRIBER] recv_stream_inner: processing stream for track_alias={}",
            track_alias
        );

        let origin = self
            .get_track_origin_by_alias(track_alias, Some(DEFAULT_ALIAS_WAIT_TIME_MS))
            .await?
            .ok_or_else(|| {
                SessionError::Serve(ServeError::not_found_ctx(format!(
                    "track_alias={} not found",
                    track_alias
                )))
            })?;

        crate::evidence::push(||serde_json::json!({"event":"resolved","session":self.trace_session,
            "stream":reader.id(),"serial":audit.as_ref().map(|a|a.serial),"alias":track_alias,
            "request":origin.request_id(),"group":subgroup_header.group_id}));
        if let Some(a) = audit.as_mut() {
            a.resolve();
            if a.track != self.audit_track(origin) {
                return Err(ServeError::NotFound.into());
            }
        }
        self.recv_subgroup(stream_header_type, subgroup_header, origin, reader, mlog, audit)
            .await?;

        tracing::trace!(
            "[SUBSCRIBER] recv_stream_inner: completed processing stream for track_alias={}",
            track_alias
        );
        Ok(())
    }

    /// Decode subgroup objects from a stream and write them via `get_writer`.
    ///
    /// This is the single implementation of the subgroup receive loop shared
    /// by both SUBSCRIBE-initiated and PUBLISH-initiated subscriptions.
    ///
    /// `get_writer` is called once — on the first object in the subgroup — to
    /// obtain a `SubgroupWriter`.  It receives the (possibly updated) subgroup
    /// header and must open the writer against the correct map entry (either
    /// `subscribes` for outbound SUBSCRIBE, or `publishes_received` for inbound
    /// PUBLISH).  Keeping this as a closure avoids duplicating ~100 lines of
    /// object decoding, ID tracking, validation, logging, and payload reading.
    async fn recv_subgroup_objects(
        stream_header_type: data::StreamHeaderType,
        mut subgroup_header: data::SubgroupHeader,
        mut reader: Reader,
        mlog: Option<Arc<Mutex<mlog::MlogWriter>>>,
        mut audit: Option<&mut StreamAudit>,
        admission: Option<(&AdmissionCheck, u64, u64, FullTrackName)>,
        mut get_writer: impl FnMut(data::SubgroupHeader) -> Result<serve::SubgroupWriter, SessionError>,
    ) -> Result<(), SessionError> {
        tracing::trace!(
            "[SUBSCRIBER] recv_subgroup_objects: starting - group_id={}, subgroup_id={:?}, priority={}",
            subgroup_header.group_id,
            subgroup_header.subgroup_id,
            subgroup_header.publisher_priority
        );

        if audit.as_ref().is_some_and(|a| a.explicit) {
            let audit = audit.expect("checked above");
            return Self::recv_subgroup_objects_explicit(
                stream_header_type, subgroup_header, reader, audit, admission, get_writer,
            ).await;
        }

        let mut object_count = 0;
        let mut previous_object_id: Option<u64> = None;
        let mut subgroup_writer: Option<serve::SubgroupWriter> = None;

        while !reader.done().await? {
            // Decode the object header.  Extension-header variant carries extra
            // relay-visible fields; plain variant does not.
            let (mut remaining_bytes, object_id_delta, status, decoded_object) =
                if stream_header_type.has_extension_headers() {
                    let object = reader.decode::<data::SubgroupObjectExt>().await?;
                    tracing::trace!(
                        "[SUBSCRIBER] recv_subgroup_objects: object #{} with ext headers \
                         object_id_delta={} payload={} status={:?} ext={:?}",
                        object_count + 1,
                        object.object_id_delta,
                        object.payload_length,
                        object.status,
                        object.extension_headers
                    );
                    // Check for known draft-14 extension types
                    if object.extension_headers.has(0xB) {
                        tracing::trace!(
                            "[SUBSCRIBER] recv_subgroup_objects: object #{} has IMMUTABLE EXTENSIONS (0xB)",
                            object_count + 1
                        );
                    }
                    if object.extension_headers.has(0x3C) {
                        tracing::trace!(
                            "[SUBSCRIBER] recv_subgroup_objects: object #{} has PRIOR GROUP ID GAP (0x3C)",
                            object_count + 1
                        );
                    }
                    let obj_copy = object.clone();
                    (
                        object.payload_length,
                        object.object_id_delta,
                        object.status,
                        Some(obj_copy),
                    )
                } else {
                    let object = reader.decode::<data::SubgroupObject>().await?;
                    tracing::trace!(
                        "[SUBSCRIBER] recv_subgroup_objects: object #{} \
                         object_id_delta={} payload={} status={:?}",
                        object_count + 1,
                        object.object_id_delta,
                        object.payload_length,
                        object.status
                    );
                    (
                        object.payload_length,
                        object.object_id_delta,
                        object.status,
                        None,
                    )
                };

            // Compute the absolute object ID from the delta.
            let current_object_id = match previous_object_id {
                Some(prev) => prev
                    .checked_add(object_id_delta)
                    .and_then(|v| v.checked_add(1))
                    .ok_or_else(|| {
                        SessionError::ProtocolViolation("subgroup object id overflow".to_string())
                    })?,
                None => object_id_delta,
            };
            previous_object_id = Some(current_object_id);

            let extension_headers = decoded_object.as_ref().map(|o| o.extension_headers.clone());

            // Non-normal status with extension headers is a protocol violation.
            if status.is_some_and(|s| s != data::ObjectStatus::NormalObject)
                && extension_headers.as_ref().is_some_and(|h| !h.is_empty())
            {
                return Err(SessionError::ProtocolViolation(
                    "non-normal object status with extension headers".to_string(),
                ));
            }

            // DELIVERY_TIMEOUT starts when this hop receives the object
            // header, not from sender generation time or after payload
            // completion. Capture it before opening/writing the local object.
            let object_received_at = tokio::time::Instant::now();

            if object_count == 0 && stream_header_type.uses_first_object_id_as_subgroup_id() {
                subgroup_header.subgroup_id = Some(current_object_id);
            }
            let allow = |duplicate| admission.as_ref().is_none_or(|(check, session, request_id, track)| {
                check(IncomingObject {
                    session: *session, request_id: *request_id, track, header: &subgroup_header,
                    object_id: current_object_id, bytes: remaining_bytes, duplicate,
                })
            });
            if !allow(false) {
                // Drain without reserving this identity in the cache. Returning
                // early could stop the peer's stream and tear down its track.
                while remaining_bytes > 0 {
                    let chunk = reader.read_chunk(remaining_bytes).await?.ok_or(SessionError::WrongSize)?;
                    remaining_bytes -= chunk.len();
                }
                object_count += 1;
                continue;
            }
            if let Some(a) = audit.as_mut() {
                let track = a.track.as_ref().ok_or(ServeError::NotFound)?;
                if !a.sink.admit(track, subgroup_header.group_id, subgroup_header.subgroup_id.unwrap_or(0),
                                 current_object_id, object_count == 0) {
                    a.pending = false;
                    return Err(ServeError::Duplicate.into());
                }
            }
            if subgroup_writer.is_none() {
                subgroup_writer = Some(get_writer(subgroup_header.clone()).inspect_err(|err| {
                    if matches!(err, SessionError::Serve(ServeError::Duplicate)) {
                        allow(true);
                    }
                })?);
            }

            // Log the object.
            if let Some(ref mlog) = mlog {
                if let Ok(mut mlog_guard) = mlog.lock() {
                    let time = mlog_guard.elapsed_ms();
                    let stream_id = 0; // TODO: Placeholder, need actual QUIC stream ID
                    let event = if let Some(obj_ext) = decoded_object {
                        mlog::subgroup_object_ext_parsed(
                            time,
                            stream_id,
                            subgroup_header.group_id,
                            subgroup_header.subgroup_id.unwrap_or(0),
                            current_object_id,
                            &obj_ext,
                        )
                    } else {
                        // For non-extension objects, create a temporary SubgroupObject for logging
                        let temp_obj = data::SubgroupObject {
                            object_id_delta,
                            payload_length: remaining_bytes,
                            status,
                        };
                        mlog::subgroup_object_parsed(
                            time,
                            stream_id,
                            subgroup_header.group_id,
                            subgroup_header.subgroup_id.unwrap_or(0),
                            current_object_id,
                            &temp_obj,
                        )
                    };
                    let _ = mlog_guard.add_event(event);
                }
            }

            // Write the object payload.
            let subgroup_writer = subgroup_writer.as_mut().ok_or(SessionError::Internal)?;
            if audit.is_some() {
                subgroup_writer.set_wire_object_id(current_object_id)?;
            }
            // Capture before create_at publishes the reader to forwarding tasks.
            // This is buffer registration, not the first byte on the wire.
            crate::evidence::push(||serde_json::json!({"event":"declaration","session":reader.session,"stream":reader.id(),
                "header":reader.decoded_bytes,"bytes":remaining_bytes,"extensions":extension_headers.as_ref().is_some_and(|e|!e.is_empty())}));
            let trace_registered = crate::object_trace::timestamp();
            let mut object_writer = subgroup_writer.create_at(
                remaining_bytes,
                extension_headers,
                object_received_at,
            )?;
            if let Some(a) = audit.as_mut() {
                a.pending = false;
            }
            crate::object_trace::emit_at(
                crate::object_trace::Boundary::ReceiveRegistered,
                &object_writer.info, subgroup_header.track_alias, trace_registered,
            );
            let mut receive_trace = crate::object_trace::ReceiveScope::new(
                &object_writer.info, subgroup_header.track_alias,
            );
            let feedback = crate::object_trace::checks_feedback()
                && object_writer.info.name.as_bytes().starts_with(b"completion-");
            // In this fixed profile all fields except the two-byte length
            // occupy one byte. A wider varint would falsify the price audit.
            if feedback && (object_count != 0 || current_object_id != 0 || remaining_bytes != 64
                || reader.decoded_bytes != 9 || subgroup_header.track_alias >= 64
                || subgroup_header.group_id >= 40 || subgroup_header.subgroup_id != Some(0)
                || subgroup_header.publisher_priority != 1
                || stream_header_type != data::StreamHeaderType::SubgroupIdExt
                || !object_writer.info.extension_headers.is_empty()) {
                crate::object_trace::source_terminal(&object_writer.info, "invalid_header");
                object_writer.abort(ServeError::Size)?;
                return Err(SessionError::WrongSize);
            }
            if remaining_bytes == 0 {
                receive_trace.finish_at(
                    crate::object_trace::Boundary::ReceiveComplete, trace_registered,
                );
            }

            while remaining_bytes > 0 {
                let chunk = match reader.read_chunk(remaining_bytes).await {
                    Ok(Some(chunk)) => chunk,
                    Ok(None) => {
                        tracing::error!(
                            "[SUBSCRIBER] recv_subgroup_objects: stream ended with {} bytes remaining",
                            remaining_bytes
                        );
                        return Err(SessionError::WrongSize);
                    }
                    Err(err) if err.stream_reset_code() == Some(0x2) => {
                        // Draft-16 DELIVERY_TIMEOUT deliberately resets this
                        // subgroup stream. Mark the partially received object
                        // as expired so a consumer never observes truncated
                        // bytes, then continue with the next independent
                        // subgroup stream.
                        receive_trace.finish(crate::object_trace::Boundary::ReceiveTimeout);
                        object_writer.abort(ServeError::Closed(0x2))?;
                        return Ok(());
                    }
                    Err(err) => return Err(err),
                };
                remaining_bytes -= chunk.len();
                receive_trace.received(chunk.len());
                if remaining_bytes == 0 {
                    // All payload bytes have been read; stamp before publishing
                    // the last chunk so forwarding completion cannot race ahead.
                    receive_trace.finish(crate::object_trace::Boundary::ReceiveComplete);
                    if feedback {
                        // No forwarding reader can complete this object until
                        // the source proves exactly one object and clean FIN.
                        let terminal = reader.done().await;
                        let end = match &terminal {
                            Ok(true) => "fin",
                            Ok(false) => "suffix",
                            Err(e) if e.stream_reset_code().is_some() => "reset",
                            Err(_) => "read_error",
                        };
                        crate::object_trace::source_terminal(&object_writer.info, end);
                        if !matches!(terminal, Ok(true)) {
                            object_writer.abort(ServeError::Size)?;
                            return Err(terminal.err().unwrap_or(SessionError::WrongSize));
                        }
                        object_writer.write(chunk)?;
                        return Ok(());
                    }
                }
                object_writer.write(chunk)?;
            }

            object_count += 1;
            // An audited one-object stream must not manufacture a clean
            // application EOF by dropping the writer before a trailing reset.
            if audit.is_some() {
                match reader.done().await {
                    Ok(true) => break,
                    Ok(false) => (),
                    Err(err) => {
                        if let Some(code) = err.stream_reset_code() {
                            object_writer.abort(ServeError::Closed(u64::from(code)))?;
                        }
                        return Err(err);
                    }
                }
            }
        }

        tracing::trace!(
            "[SUBSCRIBER] recv_subgroup_objects: completed (group_id={}, subgroup_id={}, {} objects)",
            subgroup_header.group_id,
            subgroup_header.subgroup_id.unwrap_or(0),
            object_count
        );
        Ok(())
    }

    /// Explicit-end variant of `recv_subgroup_objects` (CR2, CR5), used only
    /// when the installed audit opts in. Differences from the default loop:
    /// every registered object writer is held until the stream's end is known;
    /// that end is reported once through the audit before any held writer is
    /// released; a held writer is aborted unless the end is a confirmed FIN;
    /// a refused object is discarded to the stream's end within
    /// `AUDIT_DISCARD_LIMIT` bytes instead of stopping the stream. No mlog or
    /// object-trace events are emitted on this path (its only user, the
    /// stage-2a plain sink, installs neither).
    async fn recv_subgroup_objects_explicit(
        stream_header_type: data::StreamHeaderType,
        mut subgroup_header: data::SubgroupHeader,
        mut reader: Reader,
        a: &mut StreamAudit,
        admission: Option<(&AdmissionCheck, u64, u64, FullTrackName)>,
        mut get_writer: impl FnMut(data::SubgroupHeader) -> Result<serve::SubgroupWriter, SessionError>,
    ) -> Result<(), SessionError> {
        let mut previous_object_id: Option<u64> = None;
        let mut subgroup_writer: Option<serve::SubgroupWriter> = None;
        let mut held: Vec<serve::SubgroupObjectWriter> = Vec::new();
        let mut decoded = 0u64;

        // Report first, then release: an aborted writer never looks clean.
        fn fail(a: &mut StreamAudit, held: Vec<serve::SubgroupObjectWriter>, end: WireEnd, why: &str) {
            a.report(end);
            for writer in held {
                let _ = writer.abort(ServeError::Internal(why.to_owned()));
            }
        }

        loop {
            match reader.done().await {
                Ok(true) => {
                    if a.objects == 0 {
                        a.report(WireEnd::BeforeObject {
                            reason: "stream ended before object registration".to_owned(), reset_code: None,
                        });
                    } else {
                        a.report(WireEnd::Fin);
                    }
                    drop(held);
                    return Ok(());
                }
                Ok(false) => {}
                Err(err) => {
                    let code = err.stream_reset_code();
                    let end = match (a.objects, code) {
                        (0, _) => WireEnd::BeforeObject { reason: err.to_string(), reset_code: code },
                        (_, Some(code)) => WireEnd::Reset { code, in_object: false },
                        _ => WireEnd::Error(err.to_string()),
                    };
                    a.report(end);
                    for writer in held {
                        let closed = code.map_or(ServeError::Internal(err.to_string()), |c| ServeError::Closed(u64::from(c)));
                        let _ = writer.abort(closed);
                    }
                    return Err(err);
                }
            }

            // Bytes follow: decode one object header. After a complete object,
            // anything that does not decode is a malformed suffix.
            let header = if stream_header_type.has_extension_headers() {
                reader.decode::<data::SubgroupObjectExt>().await
                    .map(|o| (o.payload_length, o.object_id_delta, o.status, Some(o.extension_headers)))
            } else {
                reader.decode::<data::SubgroupObject>().await
                    .map(|o| (o.payload_length, o.object_id_delta, o.status, None))
            };
            let (mut remaining_bytes, object_id_delta, status, extension_headers) = match header {
                Ok(h) => h,
                Err(err) => {
                    let end = if decoded == 0 {
                        WireEnd::BeforeObject { reason: format!("incomplete object header: {err}"),
                            reset_code: err.stream_reset_code() }
                    } else if let Some(code) = err.stream_reset_code() {
                        WireEnd::Reset { code, in_object: false }
                    } else {
                        WireEnd::MalformedSuffix(format!("after {decoded} object(s): {err}"))
                    };
                    fail(a, held, end, "malformed stream suffix");
                    return Err(err);
                }
            };
            decoded += 1;
            let current_object_id = match previous_object_id {
                Some(prev) => prev.checked_add(object_id_delta).and_then(|v| v.checked_add(1)),
                None => Some(object_id_delta),
            };
            let invalid = match current_object_id {
                None => Some("subgroup object id overflow"),
                Some(_) if status.is_some_and(|s| s != data::ObjectStatus::NormalObject)
                    && extension_headers.as_ref().is_some_and(|h| !h.is_empty()) =>
                    Some("non-normal object status with extension headers"),
                _ => None,
            };
            if let Some(why) = invalid {
                let end = if a.objects == 0 {
                    WireEnd::BeforeObject { reason: why.to_owned(), reset_code: None }
                } else {
                    WireEnd::MalformedSuffix(why.to_owned())
                };
                fail(a, held, end, why);
                return Err(SessionError::ProtocolViolation(why.to_string()));
            }
            let current_object_id = current_object_id.expect("checked above");
            previous_object_id = Some(current_object_id);
            let object_received_at = tokio::time::Instant::now();
            if decoded == 1 && stream_header_type.uses_first_object_id_as_subgroup_id() {
                subgroup_header.subgroup_id = Some(current_object_id);
                a.subgroup = subgroup_header.subgroup_id;
            }
            let allow = |duplicate| admission.as_ref().is_none_or(|(check, session, request_id, track)| {
                check(IncomingObject {
                    session: *session, request_id: *request_id, track, header: &subgroup_header,
                    object_id: current_object_id, bytes: remaining_bytes, duplicate,
                })
            });
            if !allow(false) {
                while remaining_bytes > 0 {
                    match reader.read_chunk(remaining_bytes).await {
                        Ok(Some(chunk)) => remaining_bytes -= chunk.len(),
                        Ok(None) => {
                            fail(a, held, WireEnd::TruncatedObject { remaining: remaining_bytes as u64 },
                                 "stream ended inside an object");
                            return Err(SessionError::WrongSize);
                        }
                        Err(err) => {
                            let end = err.stream_reset_code().map_or_else(|| WireEnd::Error(err.to_string()),
                                |code| WireEnd::Reset { code, in_object: true });
                            fail(a, held, end, "stream error");
                            return Err(err);
                        }
                    }
                }
                continue;
            }
            let Some(track) = a.track.clone() else {
                fail(a, held, WireEnd::Error("audited stream without a known track".to_owned()), "unknown track");
                return Err(ServeError::NotFound.into());
            };
            crate::evidence::push(||serde_json::json!({"event":"declaration","session":reader.session,"stream":reader.id(),
                "header":reader.decoded_bytes,"bytes":remaining_bytes,"extensions":extension_headers.as_ref().is_some_and(|e|!e.is_empty())}));
            if a.sink.required_header_bytes().is_some_and(|n| reader.decoded_bytes != n) {
                fail(a, held, WireEnd::Error("noncanonical framing".into()), "header length");
                return Err(SessionError::WrongSize);
            }
            if let Some((_, session, request_id, track)) = admission.as_ref() {
                if !a.sink.bound_header(a.serial, IncomingObject {
                    session: *session, request_id: *request_id, track, header: &subgroup_header,
                    object_id: current_object_id, bytes: remaining_bytes, duplicate: false,
                }, extension_headers.as_ref().is_some_and(|e| !e.is_empty())) {
                    fail(a, held, WireEnd::Error("foreign object".into()), "foreign object");
                    return Err(ServeError::Internal("foreign object".into()).into());
                }
            }
            let first = a.objects == 0 && held.is_empty();
            if !a.sink.admit_declared(a.serial, &track, subgroup_header.group_id,
                                    subgroup_header.subgroup_id.unwrap_or(0), current_object_id, first,
                                    remaining_bytes, status.is_none_or(|s| s == data::ObjectStatus::NormalObject)) {
                // CR5: the identity error is the audit's; the stream is drained,
                // bounded, so a refusal never stops the peer's stream.
                fail(a, held, WireEnd::Rejected { object: current_object_id, first }, "object refused by the audit");
                let mut discarded = 0u64;
                a.discarding = Some(0);
                let mut reset = None;
                let outcome = loop {
                    if discarded >= AUDIT_DISCARD_LIMIT {
                        break "bound".to_owned();
                    }
                    let want = (AUDIT_DISCARD_LIMIT - discarded).min(65_536) as usize;
                    match reader.read_chunk(want).await {
                        Ok(Some(chunk)) => {
                            discarded += chunk.len() as u64;
                            a.discarding = Some(discarded);
                        }
                        Ok(None) => break "fin".to_owned(),
                        Err(err) => break match err.stream_reset_code() {
                            Some(code) => { reset = Some(code); "reset".to_owned() },
                            None => format!("error {err}"),
                        },
                    }
                };
                a.discarding = None;
                a.sink.discard_end(a.serial, discarded, &outcome, reset);
                return Ok(());
            }
            if subgroup_writer.is_none() {
                match get_writer(subgroup_header.clone()) {
                    Ok(writer) => subgroup_writer = Some(writer),
                    Err(err) => {
                        if matches!(err, SessionError::Serve(ServeError::Duplicate)) {
                            allow(true);
                        }
                        fail(a, held, WireEnd::Error(format!("subgroup writer: {err}")), "subgroup writer");
                        return Err(err);
                    }
                }
            }
            let writer = subgroup_writer.as_mut().ok_or(SessionError::Internal)?;
            let registered = writer.set_wire_object_id(current_object_id)
                .and_then(|()| writer.create_at(remaining_bytes, extension_headers, object_received_at));
            let mut object_writer = match registered {
                Ok(w) => w,
                Err(err) => {
                    fail(a, held, WireEnd::Error(format!("object registration: {err}")), "object registration");
                    return Err(err.into());
                }
            };
            a.pending = false;
            a.objects += 1;
            while remaining_bytes > 0 {
                match reader.read_chunk(remaining_bytes).await {
                    Ok(Some(chunk)) => {
                        remaining_bytes -= chunk.len();
                        a.sink.payload(a.serial, &chunk);
                        if let Err(err) = object_writer.write(chunk) {
                            held.push(object_writer);
                            fail(a, held, WireEnd::Error(format!("object write: {err}")), "object write");
                            return Err(err.into());
                        }
                    }
                    Ok(None) => {
                        a.report(WireEnd::TruncatedObject { remaining: remaining_bytes as u64 });
                        let _ = object_writer.abort(ServeError::Size);
                        for writer in held {
                            let _ = writer.abort(ServeError::Internal("stream ended inside an object".to_owned()));
                        }
                        return Err(SessionError::WrongSize);
                    }
                    Err(err) => {
                        let code = err.stream_reset_code();
                        match code {
                            Some(code) => a.report(WireEnd::Reset { code, in_object: true }),
                            None => a.report(WireEnd::Error(err.to_string())),
                        }
                        let closed = code.map_or(ServeError::Internal(err.to_string()), |c| ServeError::Closed(u64::from(c)));
                        let _ = object_writer.abort(closed.clone());
                        for writer in held {
                            let _ = writer.abort(closed.clone());
                        }
                        // As on the default path: a DELIVERY_TIMEOUT reset ends
                        // just this stream.
                        return if code == Some(0x2) { Ok(()) } else { Err(err) };
                    }
                }
            }
            held.push(object_writer);
        }
    }

    /// Handle subgroup stream data, routing the writer through the owning
    /// subscription (SUBSCRIBE or PUBLISH) identified by `origin`.
    ///
    /// The shared object loop (`recv_subgroup_objects`) opens the writer lazily
    /// on the first object via the closure, which preserves the case where the
    /// subgroup id is derived from the first object id.
    async fn recv_subgroup(
        &mut self,
        stream_header_type: data::StreamHeaderType,
        subgroup_header: data::SubgroupHeader,
        origin: TrackOrigin,
        reader: Reader,
        mlog: Option<Arc<Mutex<mlog::MlogWriter>>>,
        audit: Option<&mut StreamAudit>,
    ) -> Result<(), SessionError> {
        let subscribes = self.subscribes.clone();
        let publishes_received = self.publishes_received.clone();
        let admission = if let Some(check) = self.admission.get() {
            let id = origin.request_id();
            self.subscriber_names.lock().map_err(|_| SessionError::Internal)?
                .by_request_id.get(&id).cloned()
                .map(|name| (check.as_ref(), self.trace_session, id, name))
        } else {
            None
        };
        Self::recv_subgroup_objects(
            stream_header_type,
            subgroup_header,
            reader,
            mlog,
            audit,
            admission,
            move |header| match origin {
                TrackOrigin::Subscribe(subscribe_id) => {
                    let mut map = subscribes.lock().map_err(|_| SessionError::Internal)?;
                    let recv = map.get_mut(&subscribe_id).ok_or_else(|| {
                        SessionError::Serve(ServeError::not_found_ctx(format!(
                            "subscribe_id={} not found for track_alias={}",
                            subscribe_id, header.track_alias
                        )))
                    })?;
                    Ok(recv.subgroup(header)?)
                }
                TrackOrigin::Publish(publish_id) => {
                    let mut map = publishes_received
                        .lock()
                        .map_err(|_| SessionError::Internal)?;
                    let recv = map.get_mut(&publish_id).ok_or_else(|| {
                        SessionError::Serve(ServeError::not_found_ctx(format!(
                            "publish_id={} not found for track_alias={}",
                            publish_id, header.track_alias
                        )))
                    })?;
                    Ok(recv.subgroup(header)?)
                }
            },
        )
        .await
    }

    /// Handle reception of a datagram from the QUIC session.
    pub async fn recv_datagram(&mut self, datagram: bytes::Bytes) -> Result<(), SessionError> {
        let mut cursor = io::Cursor::new(datagram);
        let datagram = data::Datagram::decode(&mut cursor)?;

        if let Some(ref mlog) = self.mlog {
            if let Ok(mut mlog_guard) = mlog.lock() {
                let time = mlog_guard.elapsed_ms();
                let stream_id = 0; // TODO: Placeholder, need actual QUIC stream ID
                let _ =
                    mlog_guard.add_event(mlog::object_datagram_parsed(time, stream_id, &datagram));
            }
        }

        // Check for extension headers in the datagram
        if let Some(ref ext_headers) = datagram.extension_headers {
            tracing::trace!(
                "[SUBSCRIBER] recv_datagram: datagram contains extension headers: {:?}",
                ext_headers
            );

            // Check for known draft-14 extension types

            // Check for Immutable Extensions (type 0xB = 11)
            if ext_headers.has(0xB) {
                tracing::trace!(
                    "[SUBSCRIBER] recv_datagram: datagram contains IMMUTABLE EXTENSIONS (type 0xB)"
                );
                if let Some(immutable_ext) = ext_headers.get(0xB) {
                    tracing::trace!(
                        "[SUBSCRIBER] recv_datagram: immutable extension details: {:?}",
                        immutable_ext
                    );
                }
            }

            // Check for Prior Group ID Gap (type 0x3C = 60)
            if ext_headers.has(0x3C) {
                tracing::trace!(
                    "[SUBSCRIBER] recv_datagram: datagram contains PRIOR GROUP ID GAP (type 0x3C)"
                );
                if let Some(gap_ext) = ext_headers.get(0x3C) {
                    tracing::trace!(
                        "[SUBSCRIBER] recv_datagram: prior group id gap details: {:?}",
                        gap_ext
                    );
                }
            }
        }

        let track_alias = datagram.track_alias;
        let origin = self
            .get_track_origin_by_alias(track_alias, Some(DEFAULT_ALIAS_WAIT_TIME_MS))
            .await?;

        match origin {
            Some(TrackOrigin::Subscribe(subscribe_id)) => {
                if let Some(subscribe) = self
                    .subscribes
                    .lock()
                    .ok()
                    .as_mut()
                    .and_then(|s| s.get_mut(&subscribe_id))
                {
                    tracing::trace!(
                        "[SUBSCRIBER] recv_datagram (SUBSCRIBE): track_alias={}, group_id={}, object_id={}",
                        track_alias,
                        datagram.group_id,
                        datagram.object_id.unwrap_or(0)
                    );
                    subscribe.datagram(datagram)?;
                }
            }
            Some(TrackOrigin::Publish(publish_id)) => {
                if let Some(recv) = self
                    .publishes_received
                    .lock()
                    .ok()
                    .as_mut()
                    .and_then(|m| m.get_mut(&publish_id))
                {
                    tracing::trace!(
                        "[SUBSCRIBER] recv_datagram (PUBLISH): track_alias={}, group_id={}, object_id={}",
                        track_alias,
                        datagram.group_id,
                        datagram.object_id.unwrap_or(0)
                    );
                    recv.datagram(datagram)?;
                }
            }
            None => {
                tracing::warn!(
                    "[SUBSCRIBER] recv_datagram: discarded due to unknown track_alias={}, group_id={}, object_id={}",
                    track_alias,
                    datagram.group_id,
                    datagram.object_id.unwrap_or(0)
                );
            }
        }

        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use std::task::Poll;

    use super::*;
    use crate::{message, serve::Track};

    fn subscriber() -> Subscriber {
        let request_id = RequestId::new(0, 100, 100, 0);
        Subscriber::new(
            Queue::default(),
            None,
            request_id,
            PendingRequests::default(),
        )
    }

    fn publish_msg(id: u64, alias: u64, track: &str) -> message::Publish {
        message::Publish {
            id,
            track_namespace: TrackNamespace::from_utf8_path("test"),
            track_name: TrackName::from(track),
            track_alias: alias,
            params: Default::default(),
            track_extensions: Default::default(),
        }
    }

    #[test]
    fn serve_error_classification_isolates_stream_local_errors() {
        // Stream-local: terminate only the one subgroup stream's task.
        assert!(serve_error_is_stream_local(&ServeError::Duplicate));
        assert!(serve_error_is_stream_local(&ServeError::NotFound));
        assert!(serve_error_is_stream_local(&ServeError::not_found_ctx(
            "subscribe_id=1 not found".to_string()
        )));
        assert!(serve_error_is_stream_local(&ServeError::Mode));
        assert!(serve_error_is_stream_local(&ServeError::Size));
        assert!(serve_error_is_stream_local(&ServeError::Closed(0x2)));

        // Consumer gone or invariant failure: the subscription is torn down.
        assert!(!serve_error_is_stream_local(&ServeError::Cancel));
        assert!(!serve_error_is_stream_local(&ServeError::Done));
        assert!(!serve_error_is_stream_local(&ServeError::internal_ctx(
            "invariant".to_string()
        )));
    }

    #[tokio::test]
    async fn duplicate_publish_for_same_track_sends_request_error() {
        let mut subscriber = subscriber();

        subscriber
            .recv_publish(&publish_msg(1, 10, "0.mp4"))
            .unwrap();
        subscriber
            .recv_publish(&publish_msg(3, 10, "0.mp4"))
            .unwrap();

        let msg = subscriber.outgoing.pop().await.unwrap();
        let message::Message::RequestError(err) = msg else {
            panic!("expected REQUEST_ERROR for duplicate PUBLISH");
        };
        assert_eq!(err.id, 3);
        assert_eq!(
            err.error_code,
            RequestErrorCode::DuplicateSubscription as u64
        );
    }

    #[test]
    fn duplicate_publish_alias_for_different_track_closes_session() {
        let mut subscriber = subscriber();

        subscriber
            .recv_publish(&publish_msg(1, 10, "0.mp4"))
            .unwrap();
        let err = subscriber.recv_publish(&publish_msg(3, 10, "1.mp4"));

        assert!(matches!(err, Err(SessionError::Duplicate)));

        let failed_name = FullTrackName {
            namespace: TrackNamespace::from_utf8_path("test"),
            name: TrackName::from("1.mp4"),
        };
        assert!(!subscriber
            .subscriber_names
            .lock()
            .unwrap()
            .contains_name(&failed_name));
    }

    #[test]
    fn request_ok_routes_to_pending_track_status() {
        let mut subscriber = subscriber();
        let namespace = TrackNamespace::from_utf8_path("test");

        subscriber.track_status(&namespace, "0.mp4");
        assert!(subscriber.track_statuses.lock().unwrap().contains(&0));

        subscriber
            .recv_request_ok(&message::RequestOk {
                id: 0,
                params: Default::default(),
            })
            .unwrap();

        assert!(subscriber.track_statuses.lock().unwrap().is_empty());
    }

    #[test]
    fn request_error_routes_to_pending_track_status() {
        let mut subscriber = subscriber();
        let namespace = TrackNamespace::from_utf8_path("test");

        subscriber.track_status(&namespace, "0.mp4");
        assert!(subscriber.track_statuses.lock().unwrap().contains(&0));

        subscriber
            .recv_request_error(&message::RequestError {
                id: 0,
                error_code: message::RequestErrorCode::DoesNotExist as u64,
                retry_interval: 0,
                reason: crate::coding::ReasonPhrase("not found".to_string()),
            })
            .unwrap();

        assert!(subscriber.track_statuses.lock().unwrap().is_empty());
    }

    #[tokio::test]
    async fn subscribe_open_cleans_up_when_cancelled_before_ok() {
        let mut subscriber = subscriber();
        let observer = subscriber.clone();
        let (writer, _reader) =
            Track::new(TrackNamespace::from_utf8_path("test"), "0.mp4").produce();

        {
            let subscribe = subscriber.subscribe_open(writer);
            futures::pin_mut!(subscribe);

            assert!(matches!(futures::poll!(&mut subscribe), Poll::Pending));
            assert_eq!(observer.subscribes.lock().unwrap().len(), 1);
        }

        assert!(observer.subscribes.lock().unwrap().is_empty());
        assert!(observer.track_alias_map.lock().unwrap().is_empty());
    }

    #[tokio::test]
    async fn invalid_subscribe_parameters_leave_no_reserved_state() {
        let mut subscriber = subscriber();
        let observer = subscriber.clone();
        let (writer, _reader) =
            Track::new(TrackNamespace::from_utf8_path("test"), "0.mp4").produce();
        let mut params = crate::coding::KeyValuePairs::default();
        params.set_delivery_timeout(0);

        let err = match subscriber.subscribe_open_with_params(writer, params).await {
            Ok(_) => panic!("zero DELIVERY_TIMEOUT was accepted"),
            Err(err) => err,
        };
        assert!(matches!(err, ServeError::InternalWithId(_, _)));
        assert!(observer.subscribes.lock().unwrap().is_empty());
        let names = observer.subscriber_names.lock().unwrap();
        assert!(names.by_name.is_empty());
        assert!(names.by_request_id.is_empty());
        drop(names);
        assert!(observer.pending_requests.next_deadline().unwrap().is_none());
    }

    #[tokio::test]
    async fn dropping_open_subscribe_removes_recv_state() {
        let mut subscriber = subscriber();
        let observer = subscriber.clone();
        let (writer, _reader) =
            Track::new(TrackNamespace::from_utf8_path("test"), "0.mp4").produce();

        let subscribe = subscriber.subscribe_open(writer);
        futures::pin_mut!(subscribe);

        assert!(matches!(futures::poll!(&mut subscribe), Poll::Pending));
        assert_eq!(observer.subscribes.lock().unwrap().len(), 1);

        let mut receiver = observer.clone();
        receiver
            .recv_subscribe_ok(&message::SubscribeOk {
                id: 0,
                track_alias: 10,
                params: Default::default(),
                track_extensions: Default::default(),
            })
            .unwrap();

        let subscribe = match futures::poll!(&mut subscribe) {
            Poll::Ready(Ok(subscribe)) => subscribe,
            Poll::Ready(Err(err)) => panic!("subscribe failed: {err}"),
            Poll::Pending => panic!("subscribe remained pending after SubscribeOk"),
        };

        assert_eq!(observer.subscribes.lock().unwrap().len(), 1);
        assert!(matches!(
            observer.track_alias_map.lock().unwrap().get(10),
            Some(TrackOrigin::Subscribe(0))
        ));

        drop(subscribe);

        assert!(observer.subscribes.lock().unwrap().is_empty());
        assert!(observer.track_alias_map.lock().unwrap().is_empty());
    }

    #[tokio::test]
    async fn rvs_alias_around_report() {
        #[derive(Default)]
        struct Seen(Mutex<Vec<(Option<u64>,Option<String>)>>, Mutex<u64>, Mutex<Vec<u64>>);
        impl SubgroupAudit for Seen {
            fn admit(&self,_:&TrackName,_:u64,_:u64,_:u64,_:bool)->bool {true}
            fn interrupted(&self,_:Option<&TrackName>,_:Option<u64>,_:&str){unreachable!()}
            fn explicit_stream_ends(&self)->bool {true}
            fn accepted(&self)->u64 { let mut n=self.1.lock().unwrap(); *n+=1; *n }
            fn alias_bound(&self,serial:u64,alias:u64,track:&TrackName) {
                assert_eq!(alias,10);
                assert_eq!(track.to_string_lossy(),"tick");
                self.2.lock().unwrap().push(serial);
            }
            fn stream_end(&self,r:&StreamReport<'_>){
                self.0.lock().unwrap().push((r.alias,r.track.map(|n| n.to_string_lossy().to_string())));
            }
        }
        let mut s=subscriber();
        let a=Arc::new(Seen::default());
        s.audit_subgroups(a.clone()).unwrap();
        let mut obs=s.clone();
        let (w,_r)=Track::new(TrackNamespace::from_utf8_path("test"),"tick").produce();
        let sub=s.subscribe_open(w);
        futures::pin_mut!(sub);
        assert!(matches!(futures::poll!(&mut sub),Poll::Pending));
        let guard=||{
            let mut g=obs.stream_audit().unwrap().unwrap();
            g.polled=true;
            g.observe_alias(10);
            g
        };
        let (early,during,late)=(guard(),guard(),guard());
        drop(early);
        obs.recv_subscribe_ok(&message::SubscribeOk{id:0,track_alias:10,params:Default::default(),track_extensions:Default::default()}).unwrap();
        let handle=match futures::poll!(&mut sub){Poll::Ready(Ok(sub))=>sub,_=>panic!()};
        drop(during);
        drop(handle);
        drop(late);
        let mut never=obs.stream_audit().unwrap().unwrap();
        never.observe_alias(99);
        drop(never);
        let rows=a.0.lock().unwrap();
        println!("RVS alias BEFORE/DURING/AFTER binding {:?}",rows);
        assert_eq!(*rows,vec![(Some(10),None),(Some(10),Some("tick".into())),
                              (Some(10),Some("tick".into())),(Some(99),None)]);
        assert_eq!(*a.2.lock().unwrap(),vec![1,2,3]);
        assert_eq!(obs.track_alias_map.lock().unwrap().waiters.len(),1);
    }

    #[tokio::test]
    async fn rvlast_retained() {
        for retained in [false,true] {
            let mut s=subscriber();
            let (w,_r)=Track::new(TrackNamespace::from_utf8_path("test"),"tick").produce();
            let mut sub=s.prepare_subscribe_with_params(w,Default::default()).unwrap();
            sub.send_request_checked().unwrap();
            if retained { sub.unsubscribe_retain_route(); }
            let result=s.recv_subscribe_ok(&message::SubscribeOk{id:0,track_alias:10,params:Default::default(),track_extensions:Default::default()});
            assert!(result.is_ok()); assert_eq!(sub.accepted_alias(), Some(10));
            println!("RVLAST pending retained={retained} result={result:?} response={:?} alias={:?}",sub.response_now(),sub.accepted_alias());
        }
    }
}
