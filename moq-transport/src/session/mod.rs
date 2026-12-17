// SPDX-FileCopyrightText: 2024-2026 Cloudflare Inc., Luke Curley, Mike English and contributors
// SPDX-FileCopyrightText: 2023-2024 Luke Curley and contributors
// SPDX-License-Identifier: MIT OR Apache-2.0

pub mod diagnostic;
#[cfg(feature = "i1")]
pub mod wiring;
mod error;
mod handoff;
pub use handoff::{HandoffLimit, HandoffOrder};
mod pending_requests;
mod publish_namespace;
mod publish_received;
mod published;
mod published_namespace;
mod publisher;
mod reader;
mod request_id;
mod subscribe;
mod subscribed;
mod subscriber;
mod track_status_requested;
mod writer;

pub use error::*;
pub(crate) use pending_requests::{PendingRequest, PendingRequests, PendingResponse};
pub use publish_namespace::*;
pub use publish_received::PublishReceived;
pub(crate) use publish_received::PublishReceivedRecv;
pub(crate) use published::{split_published_state, PublishedRecv};
pub use published::{Published, PublishedInfo};
pub use published_namespace::*;
pub use publisher::*;
pub use request_id::{RequestId, RequestIdAllocation};
pub use subscribe::*;
pub use subscribed::*;
pub use subscriber::*;
pub use track_status_requested::*;

use reader::*;
use writer::*;

use futures::{stream::FuturesUnordered, StreamExt};
use request_id::max_request_id_from_params;
use std::{
    fmt,
    str::FromStr,
    sync::{Arc, Mutex},
};

use crate::coding::{KeyValuePairs, Value};
use crate::message::Message;
use crate::mlog;
use crate::watch::Queue;
use crate::{message, setup};
use std::path::PathBuf;

/// The transport protocol negotiated for this MoQT connection.
///
/// MoQT can run over either WebTransport (HTTP/3 + QUIC) or raw QUIC.
/// The transport type affects protocol behavior — for example, the PATH
/// parameter is only sent in CLIENT_SETUP for raw QUIC connections,
/// since WebTransport carries the path in the HTTP/3 CONNECT URL.
///
/// This enum is intentionally extensible for future transport options
/// (e.g., QMUX, WebSocket fallback).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Transport {
    /// WebTransport over HTTP/3 (RFC 9220).
    /// ALPN: "h3". Path carried in HTTP/3 CONNECT :path pseudo-header.
    WebTransport,
    /// Raw QUIC with MoQT framing directly on QUIC streams.
    /// ALPN: "moqt-16". Path carried in CLIENT_SETUP PATH parameter.
    RawQuic,
}

const DEFAULT_MAX_REQUEST_ID: u64 = 100;

/// Send priority applied to the MoQT control stream on both the client
/// (`open_bi`) and server (`accept_bi`) paths.
///
/// quinn schedules send streams strictly by descending `i32` priority with no
/// anti-starvation, and data subgroup streams are assigned
/// `publisher_priority as i32` (a `u8`, so at most 255; see
/// `subscribed.rs`). Without an explicit priority the control stream stays at
/// quinn's default of 0, so a sustained data backlog can starve tiny control
/// frames (e.g. SUBSCRIBE_OK) indefinitely. `i32::MAX` guarantees control
/// frames always preempt data subgroups while leaving the relative ordering
/// *between* data streams untouched.
pub(crate) const CONTROL_STREAM_PRIORITY: i32 = i32::MAX;

/// Translation from the MoQT publisher-priority domain to quinn's send-stream
/// priority domain.
///
/// MoQT assigns higher precedence to smaller `u8` values, whereas quinn sends
/// larger `i32` priorities first. `LegacyV1` preserves the historical direct
/// cast for reproducibility. `MoqtV2` reverses the bounded `u8` domain so the
/// wire priority order is preserved at the QUIC scheduler.
#[derive(Debug, Clone, Copy, Eq, PartialEq)]
pub enum DataPriorityMapping {
    LegacyV1,
    MoqtV2,
}

impl DataPriorityMapping {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::LegacyV1 => "legacy-v1",
            Self::MoqtV2 => "moqt-v2",
        }
    }

    pub const fn to_quinn(self, publisher_priority: u8) -> i32 {
        match self {
            Self::LegacyV1 => publisher_priority as i32,
            Self::MoqtV2 => (u8::MAX - publisher_priority) as i32,
        }
    }
}

impl Default for DataPriorityMapping {
    fn default() -> Self {
        Self::LegacyV1
    }
}

impl fmt::Display for DataPriorityMapping {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(self.as_str())
    }
}

impl FromStr for DataPriorityMapping {
    type Err = String;

    fn from_str(value: &str) -> Result<Self, Self::Err> {
        match value {
            "legacy-v1" => Ok(Self::LegacyV1),
            "moqt-v2" => Ok(Self::MoqtV2),
            _ => Err(format!(
                "invalid data priority mapping {value:?}; expected legacy-v1 or moqt-v2"
            )),
        }
    }
}

/// Session-level setup limits and local publisher policies.
#[derive(Debug, Clone, Eq, PartialEq)]
pub struct SessionConfig {
    /// Maximum request ID plus one that we advertise to the peer.
    pub max_request_id: u64,

    /// Local QUIC scheduler translation for MoQT publisher priorities.
    ///
    /// This does not change the publisher-priority byte on the wire.
    pub data_priority_mapping: DataPriorityMapping,
    pub handoff_limit: Option<HandoffLimit>,
    /// Local diagnostic policy only; not signalled on the wire. Exact track names.
    pub publisher_delivery_timeouts: Vec<(String, std::num::NonZeroU64)>,
}

impl Default for SessionConfig {
    fn default() -> Self {
        Self {
            max_request_id: DEFAULT_MAX_REQUEST_ID,
            data_priority_mapping: DataPriorityMapping::LegacyV1,
            handoff_limit: None,
            publisher_delivery_timeouts: Vec::new(),
        }
    }
}

/// Session object for managing all communications in a single QUIC connection.
#[must_use = "run() must be called"]
pub struct Session {
    diagnostic_receiver: Option<(web_transport::quinn::Session, diagnostic::Link)>,
    webtransport: web_transport::Session,

    /// Control Stream Reader and Writer (QUIC bi-directional stream)
    sender: Writer, // Control Stream Sender
    recver: Reader, // Control Stream Receiver

    publisher: Option<Publisher>, // Contains Publisher side logic, uses outgoing message queue to send control messages
    subscriber: Option<Subscriber>, // Contains Subscriber side logic, uses outgoing message queue to send control messages

    /// Queue used by Publisher and Subscriber for sending Control Messages
    outgoing: Queue<Message>,

    /// Session-level request ID manager.
    /// Publisher and Subscriber share one outbound request ID sequence.
    request_id: RequestId,

    /// Outbound requests that are waiting for a terminal response.
    pending_requests: PendingRequests,

    /// Optional mlog writer for MoQ Transport events
    /// Wrapped in Arc<Mutex<>> to share across send/recv tasks when enabled
    mlog: Option<Arc<Mutex<mlog::MlogWriter>>>,

    /// The transport protocol negotiated for this connection.
    transport: Transport,

    /// The connection path, derived from the WebTransport URL path or CLIENT_SETUP PATH parameter.
    /// For incoming connections: extracted during accept() from the WebTransport CONNECT URL
    /// (takes precedence) or the CLIENT_SETUP PATH parameter (key 0x1).
    /// For outgoing connections: auto-extracted from the session URL in connect().
    connection_path: Option<String>,

    /// Process-local ordinal for optional control-stream observations
    /// (`object_trace::control`); never sent on the wire.
    trace_session: u64,
}

impl Session {
    const MAX_CONNECTION_PATH_LEN: usize = 1024;

    fn log_peer_max_request_id(peer_max: u64) {
        if peer_max == 0 {
            tracing::warn!(
                target: "moq_transport::control",
                "peer MAX_REQUEST_ID is 0; outbound requests are disabled until MAX_REQUEST_ID increases"
            );
        }
    }

    /// Normalize and validate a connection path.
    ///
    /// Returns `Ok(None)` for empty or root-only paths. Returns `Err` for
    /// paths that are too long, don't start with `/`, contain empty,
    /// dot, or percent-encoded segments, or are otherwise malformed.
    ///
    /// Percent-encoded characters are rejected rather than decoded because
    /// scope identity must be unambiguous: `/foo%2Fbar` and `/foo/bar`
    /// must not silently map to different scopes, and `%2E%2E` must not
    /// bypass the dot-segment check.
    ///
    /// This is used internally by `accept()` and `connect()`, but is also
    /// available for callers that need to validate paths from other sources
    /// (e.g., announce URLs used for forward connections).
    pub fn normalize_connection_path(raw: &str) -> Result<Option<String>, SessionError> {
        if raw.is_empty() || raw == "/" {
            return Ok(None);
        }

        if raw.len() > Self::MAX_CONNECTION_PATH_LEN {
            return Err(SessionError::InvalidPath("path too long".to_string()));
        }

        if !raw.starts_with('/') {
            return Err(SessionError::InvalidPath(
                "path must start with '/'".to_string(),
            ));
        }

        let trimmed = raw.trim_end_matches('/');
        if trimmed.is_empty() {
            return Ok(None);
        }

        let mut segments = trimmed.split('/');
        let _ = segments.next();
        for segment in segments {
            if segment.is_empty() {
                return Err(SessionError::InvalidPath(
                    "path contains empty segment".to_string(),
                ));
            }
            if segment.contains('%') {
                return Err(SessionError::InvalidPath(
                    "path must not contain percent-encoded characters".to_string(),
                ));
            }
            if segment == "." || segment == ".." {
                return Err(SessionError::InvalidPath(
                    "path contains invalid segment".to_string(),
                ));
            }
        }

        Ok(Some(trimmed.to_string()))
    }

    fn decode_client_setup_path(params: &KeyValuePairs) -> Result<Option<String>, SessionError> {
        let Some(kvp) = params.get(setup::ParameterType::Path.into()) else {
            return Ok(None);
        };

        let bytes = match &kvp.value {
            Value::BytesValue(bytes) => bytes,
            _ => {
                return Err(SessionError::InvalidPath(
                    "PATH parameter must be bytes-encoded".to_string(),
                ))
            }
        };

        if bytes.len() > Self::MAX_CONNECTION_PATH_LEN {
            return Err(SessionError::InvalidPath("path too long".to_string()));
        }

        let path = std::str::from_utf8(bytes)
            .map_err(|_| SessionError::InvalidPath("path must be UTF-8".to_string()))?;

        Self::normalize_connection_path(path)
    }

    /// Returns the negotiated transport protocol for this connection.
    pub fn transport(&self) -> Transport {
        self.transport
    }

    /// Returns the connection path, if one was present on the incoming connection.
    ///
    /// For server-side sessions (created via `accept()`), this is derived from:
    /// 1. The WebTransport CONNECT URL path (takes precedence), or
    /// 2. The CLIENT_SETUP PATH parameter (key 0x1), used for raw QUIC connections.
    ///
    /// Returns `None` if no path was present or if the path was just "/".
    pub fn connection_path(&self) -> Option<&str> {
        self.connection_path.as_deref()
    }

    /// Log a control message with structured fields for observability.
    /// Uses target "moq_transport::control" so it can be filtered independently.
    fn log_control_message(msg: &Message, direction: &str) {
        match msg {
            Message::Subscribe(m) => {
                tracing::debug!(
                    target: "moq_transport::control",
                    direction,
                    msg_type = "SUBSCRIBE",
                    subscribe_id = m.id,
                    namespace = %m.track_namespace,
                    track_name = %m.track_name,
                    "MoQT control message"
                );
            }
            Message::SubscribeOk(m) => {
                tracing::debug!(
                    target: "moq_transport::control",
                    direction,
                    msg_type = "SUBSCRIBE_OK",
                    subscribe_id = m.id,
                    track_alias = m.track_alias,
                    "MoQT control message"
                );
            }
            Message::Unsubscribe(m) => {
                tracing::debug!(
                    target: "moq_transport::control",
                    direction,
                    msg_type = "UNSUBSCRIBE",
                    subscribe_id = m.id,
                    "MoQT control message"
                );
            }
            Message::PublishNamespace(m) => {
                tracing::debug!(
                    target: "moq_transport::control",
                    direction,
                    msg_type = "PUBLISH_NAMESPACE",
                    request_id = m.id,
                    namespace = %m.track_namespace,
                    "MoQT control message"
                );
            }
            Message::PublishNamespaceDone(m) => {
                tracing::debug!(
                    target: "moq_transport::control",
                    direction,
                    msg_type = "PUBLISH_NAMESPACE_DONE",
                    request_id = m.id,
                    "MoQT control message"
                );
            }
            Message::Namespace(m) => {
                tracing::debug!(
                    target: "moq_transport::control",
                    direction,
                    msg_type = "NAMESPACE",
                    namespace_suffix = %m.track_namespace_suffix,
                    "MoQT control message"
                );
            }
            Message::NamespaceDone(m) => {
                tracing::debug!(
                    target: "moq_transport::control",
                    direction,
                    msg_type = "NAMESPACE_DONE",
                    namespace_suffix = %m.track_namespace_suffix,
                    "MoQT control message"
                );
            }
            Message::PublishNamespaceCancel(m) => {
                tracing::debug!(
                    target: "moq_transport::control",
                    direction,
                    msg_type = "PUBLISH_NAMESPACE_CANCEL",
                    request_id = m.id,
                    error_code = m.error_code,
                    reason = %m.reason_phrase.0,
                    "MoQT control message"
                );
            }
            Message::TrackStatus(m) => {
                tracing::debug!(
                    target: "moq_transport::control",
                    direction,
                    msg_type = "TRACK_STATUS",
                    request_id = m.id,
                    namespace = %m.track_namespace,
                    track_name = %m.track_name,
                    "MoQT control message"
                );
            }
            Message::SubscribeNamespace(m) => {
                tracing::debug!(
                    target: "moq_transport::control",
                    direction,
                    msg_type = "SUBSCRIBE_NAMESPACE",
                    request_id = m.id,
                    namespace_prefix = %m.track_namespace_prefix,
                    "MoQT control message"
                );
            }
            Message::Fetch(m) => {
                tracing::debug!(
                    target: "moq_transport::control",
                    direction,
                    msg_type = "FETCH",
                    request_id = m.id,
                    fetch_type = ?m.fetch_type,
                    "MoQT control message"
                );
            }
            Message::FetchOk(m) => {
                tracing::debug!(
                    target: "moq_transport::control",
                    direction,
                    msg_type = "FETCH_OK",
                    request_id = m.id,
                    end_of_track = m.end_of_track,
                    "MoQT control message"
                );
            }
            Message::FetchCancel(m) => {
                tracing::debug!(
                    target: "moq_transport::control",
                    direction,
                    msg_type = "FETCH_CANCEL",
                    request_id = m.id,
                    "MoQT control message"
                );
            }
            Message::Publish(m) => {
                tracing::debug!(
                    target: "moq_transport::control",
                    direction,
                    msg_type = "PUBLISH",
                    request_id = m.id,
                    namespace = %m.track_namespace,
                    track_name = %m.track_name,
                    track_alias = m.track_alias,
                    "MoQT control message"
                );
            }
            Message::PublishOk(m) => {
                tracing::debug!(
                    target: "moq_transport::control",
                    direction,
                    msg_type = "PUBLISH_OK",
                    request_id = m.id,
                    "MoQT control message"
                );
            }
            Message::PublishDone(m) => {
                tracing::debug!(
                    target: "moq_transport::control",
                    direction,
                    msg_type = "PUBLISH_DONE",
                    request_id = m.id,
                    status_code = m.status_code,
                    stream_count = m.stream_count,
                    "MoQT control message"
                );
            }
            Message::GoAway(m) => {
                tracing::debug!(
                    target: "moq_transport::control",
                    direction,
                    msg_type = "GOAWAY",
                    uri = %m.uri.0,
                    "MoQT control message"
                );
            }
            Message::MaxRequestId(m) => {
                tracing::debug!(
                    target: "moq_transport::control",
                    direction,
                    msg_type = "MAX_REQUEST_ID",
                    request_id = m.request_id,
                    "MoQT control message"
                );
            }
            Message::RequestsBlocked(m) => {
                tracing::debug!(
                    target: "moq_transport::control",
                    direction,
                    msg_type = "REQUESTS_BLOCKED",
                    max_request_id = m.max_request_id,
                    "MoQT control message"
                );
            }
            Message::RequestOk(m) => {
                tracing::debug!(
                    target: "moq_transport::control",
                    direction,
                    msg_type = "REQUEST_OK",
                    request_id = m.id,
                    "MoQT control message"
                );
            }
            Message::RequestError(m) => {
                tracing::debug!(
                    target: "moq_transport::control",
                    direction,
                    msg_type = "REQUEST_ERROR",
                    request_id = m.id,
                    error_code = m.error_code,
                    retry_interval = m.retry_interval,
                    "MoQT control message"
                );
            }
            Message::RequestUpdate(m) => {
                tracing::debug!(
                    target: "moq_transport::control",
                    direction,
                    msg_type = "REQUEST_UPDATE",
                    request_id = m.id,
                    existing_request_id = m.existing_request_id,
                    "MoQT control message"
                );
            }
        }
    }

    fn new(
        webtransport: web_transport::Session,
        sender: Writer,
        recver: Reader,
        mlog: Option<mlog::MlogWriter>,
        transport: Transport,
        connection_path: Option<String>,
        request_id: RequestId,
        data_priority_mapping: DataPriorityMapping,
        handoff_limit: Option<HandoffLimit>,
        publisher_delivery_timeouts: Vec<(String, std::num::NonZeroU64)>,
    ) -> (Self, Option<Publisher>, Option<Subscriber>) {
        tracing::info!(
            data_priority_mapping = data_priority_mapping.as_str(),
            "configured MoQT-to-quinn data priority mapping"
        );
        let outgoing = Queue::default().split();
        let pending_requests = PendingRequests::default();

        // Wrap mlog in Arc<Mutex<>> for sharing across tasks
        let mlog_shared = mlog.map(|m| Arc::new(Mutex::new(m)));

        // One ordinal per session, shared by its control rows and by the
        // binding observations of its publisher and subscriber roles. Set
        // before any clone, so every clone (e.g. a Subscribed's) carries it.
        #[cfg(not(feature = "i1"))]
        let trace_session = crate::object_trace::next_session_ordinal();
        #[cfg(feature = "i1")]
        let trace_session = wiring::SETUP.try_with(|l|l.session).unwrap_or_else(|_|crate::object_trace::next_session_ordinal());
        let mut publisher = Publisher::new(
            outgoing.0.clone(),
            webtransport.clone(),
            mlog_shared.clone(),
            request_id.clone(),
            pending_requests.clone(),
            data_priority_mapping,
        );
        publisher.publisher_delivery_timeouts = publisher_delivery_timeouts;
        publisher.handoff_limiter = handoff_limit.map(handoff::Limiter::new);
        publisher.set_trace_session(trace_session);
        let mut subscriber = Subscriber::new(
            outgoing.0,
            mlog_shared.clone(),
            request_id.clone(),
            pending_requests.clone(),
        );
        subscriber.set_trace_session(trace_session);
        let publisher = Some(publisher);
        let subscriber = Some(subscriber);

        let session = Self {
            diagnostic_receiver: None,
            webtransport,
            sender,
            recver,
            publisher: publisher.clone(),
            subscriber: subscriber.clone(),
            outgoing: outgoing.1,
            request_id,
            pending_requests,
            mlog: mlog_shared,
            transport,
            connection_path,
            trace_session,
        };

        (session, publisher, subscriber)
    }

    /// Create an outbound/client QUIC connection.
    ///
    /// Opens the bidirectional control stream, sends CLIENT_SETUP with
    /// parameters only (version is agreed via ALPN), and waits for SERVER_SETUP.
    ///
    /// For native `moqt://` connections the PATH and AUTHORITY parameters are
    /// sent automatically.  For WebTransport the path is carried in the HTTP/3
    /// CONNECT URL so PATH is not sent.
    pub async fn connect(
        session: web_transport::Session,
        mlog_path: Option<PathBuf>,
        transport: Transport,
    ) -> Result<(Session, Publisher, Subscriber), SessionError> {
        Self::connect_with_config(session, mlog_path, transport, SessionConfig::default()).await
    }

    /// Create an outbound/client QUIC connection with explicit session configuration.
    pub async fn connect_with_config(
        session: web_transport::Session,
        mlog_path: Option<PathBuf>,
        transport: Transport,
        config: SessionConfig,
    ) -> Result<(Session, Publisher, Subscriber), SessionError> {
        let url = session.url().clone();
        let url_path = url.path();
        let path = Self::normalize_connection_path(url_path)?;

        let mlog = mlog_path.and_then(|p| {
            mlog::MlogWriter::new(p)
                .map_err(|e| tracing::warn!("Failed to create mlog: {}", e))
                .ok()
        });

        let control = session.open_bi().await?;
        let (mut control_send, control_recv) = control;
        // Keep control messages ahead of any data-stream backlog; see
        // CONTROL_STREAM_PRIORITY. Data subgroup priorities are untouched.
        #[cfg(feature="i1")]
        wiring::before_priority();
        control_send.set_priority(CONTROL_STREAM_PRIORITY);
        #[cfg(feature="i1")]
        wiring::verify_priority()?;
        let mut sender = Writer::new(control_send);
        let mut recver = Reader::new(control_recv);

        let mut params = KeyValuePairs::default();

        if transport == Transport::RawQuic {
            // Draft-16 §9.3.1.1: send AUTHORITY for native QUIC.
            if let Some(host) = url.host_str() {
                let authority = if let Some(port) = url.port() {
                    format!("{}:{}", host, port)
                } else {
                    host.to_string()
                };
                params.set_bytesvalue(
                    setup::ParameterType::Authority.into(),
                    authority.into_bytes(),
                );
            }

            // Draft-16 §9.3.1.2: send PATH (path + optional query) for native QUIC.
            let path_and_query = match url.query() {
                Some(q) => format!("{}?{}", url_path, q),
                None => url_path.to_string(),
            };
            if !path_and_query.is_empty() && path_and_query != "/" {
                params.set_bytesvalue(
                    setup::ParameterType::Path.into(),
                    path_and_query.into_bytes(),
                );
            }
        }

        // The MAX_REQUEST_ID we advertise to the server.
        let our_max_request_id = config.max_request_id;
        params.set_intvalue(
            setup::ParameterType::MaxRequestId.into(),
            our_max_request_id,
        );

        let client = setup::Client { params };

        tracing::debug!(
            target: "moq_transport::control",
            direction = "sent",
            msg_type = "CLIENT_SETUP",
            ?transport,
            path = path.as_deref(),
            "MoQT control message"
        );
        #[cfg(feature = "i1")]
        wiring::setup("encode_start","client",our_max_request_id);
        sender.encode(&client).await?;
        #[cfg(feature = "i1")]
        wiring::setup("encoded","client",our_max_request_id);

        let server: setup::Server = recver.decode().await?;
        #[cfg(feature = "i1")]
        wiring::setup("decoded","server",max_request_id_from_params(&server.params));
        tracing::debug!(
            target: "moq_transport::control",
            direction = "recv",
            msg_type = "SERVER_SETUP",
            "MoQT control message"
        );

        let peer_max = max_request_id_from_params(&server.params);
        Self::log_peer_max_request_id(peer_max);
        // Client sends even IDs (0); peer server sends odd IDs (1).
        let request_id = RequestId::new(0, peer_max, our_max_request_id, 1);
        let session = Session::new(
            session,
            sender,
            recver,
            mlog,
            transport,
            path,
            request_id,
            config.data_priority_mapping,
            config.handoff_limit,
            config.publisher_delivery_timeouts,
        );
        let publisher = session.1.ok_or(SessionError::Internal)?;
        let subscriber = session.2.ok_or(SessionError::Internal)?;
        Ok((session.0, publisher, subscriber))
    }

    /// Accept an inbound server connection.
    ///
    /// Waits for the bidirectional control stream, decodes CLIENT_SETUP,
    /// sends SERVER_SETUP with parameters only.  Version is already agreed
    /// via ALPN before this is called.
    pub async fn accept(
        session: web_transport::Session,
        mlog_path: Option<PathBuf>,
        transport: Transport,
    ) -> Result<(Session, Option<Publisher>, Option<Subscriber>), SessionError> {
        Self::accept_with_config(session, mlog_path, transport, SessionConfig::default()).await
    }

    /// Accept an inbound server connection with explicit session configuration.
    pub async fn accept_with_config(
        session: web_transport::Session,
        mlog_path: Option<PathBuf>,
        transport: Transport,
        config: SessionConfig,
    ) -> Result<(Session, Option<Publisher>, Option<Subscriber>), SessionError> {
        let mut mlog = mlog_path.and_then(|p| {
            mlog::MlogWriter::new(p)
                .map_err(|e| tracing::warn!("Failed to create mlog: {}", e))
                .ok()
        });

        let control = session.accept_bi().await?;
        let (mut control_send, control_recv) = control;
        // Keep control messages ahead of any data-stream backlog; see
        // CONTROL_STREAM_PRIORITY. Data subgroup priorities are untouched.
        #[cfg(feature="i1")]
        wiring::before_priority();
        control_send.set_priority(CONTROL_STREAM_PRIORITY);
        #[cfg(feature="i1")]
        wiring::verify_priority()?;
        let mut sender = Writer::new(control_send);
        let mut recver = Reader::new(control_recv);

        let client: setup::Client = recver.decode().await?;
        #[cfg(feature = "i1")]
        wiring::setup("decoded","client",max_request_id_from_params(&client.params));
        tracing::debug!(
            target: "moq_transport::control",
            direction = "recv",
            msg_type = "CLIENT_SETUP",
            "MoQT control message"
        );

        // For WebTransport the path arrives in the HTTP/3 CONNECT :path.
        // For raw QUIC the PATH setup parameter carries it instead.
        let wt_url_path = session.url().path();
        let wt_path = Self::normalize_connection_path(wt_url_path)?;

        let client_setup_path = if wt_path.is_none() {
            Self::decode_client_setup_path(&client.params)?
        } else {
            None
        };

        let connection_path = wt_path.or(client_setup_path);

        if connection_path.is_some() {
            tracing::debug!(
                connection_path = connection_path.as_deref(),
                "Connection path resolved"
            );
        }

        if let Some(ref mut mlog) = mlog {
            let event = mlog::events::client_setup_parsed(mlog.elapsed_ms(), 0, &client);
            let _ = mlog.add_event(event);
        }

        let peer_max = max_request_id_from_params(&client.params);
        Self::log_peer_max_request_id(peer_max);

        // The MAX_REQUEST_ID we advertise to the client.
        let our_max_request_id = config.max_request_id;
        let mut params = KeyValuePairs::default();
        params.set_intvalue(
            setup::ParameterType::MaxRequestId.into(),
            our_max_request_id,
        );

        let server = setup::Server { params };

        tracing::debug!(
            target: "moq_transport::control",
            direction = "sent",
            msg_type = "SERVER_SETUP",
            "MoQT control message"
        );

        if let Some(ref mut mlog) = mlog {
            let event = mlog::events::server_setup_created(mlog.elapsed_ms(), 0, &server);
            let _ = mlog.add_event(event);
        }

        #[cfg(feature = "i1")]
        wiring::setup("encode_start","server",our_max_request_id);
        sender.encode(&server).await?;
        #[cfg(feature = "i1")]
        wiring::setup("encoded","server",our_max_request_id);

        // Server sends odd IDs (1); peer client sends even IDs (0).
        let request_id = RequestId::new(1, peer_max, our_max_request_id, 0);
        Ok(Session::new(
            session,
            sender,
            recver,
            mlog,
            transport,
            connection_path,
            request_id,
            config.data_priority_mapping,
            config.handoff_limit,
            config.publisher_delivery_timeouts,
        ))
    }

    /// Run Tasks for the session, including sending of control messages, receiving and processing
    /// inbound control messages, receiving and processing new inbound uni-directional QUIC streams,
    /// and receiving and processing QUIC datagrams received
    pub async fn run(self) -> Result<(), SessionError> {
        #[cfg(feature = "i1")]
        if let Some(link)=self.request_id.link().cloned(){
            return self.run_i1(link).await;
        }
        tokio::select! {
            res = Self::run_recv(self.recver, self.publisher.clone(), self.subscriber.clone(), self.mlog.clone(), self.request_id.clone(), self.pending_requests.clone(), self.trace_session) => res,
            res = Self::run_send(self.sender, self.outgoing, self.mlog.clone(), self.trace_session, #[cfg(feature = "i1")] self.request_id.clone()) => res,
            res = Self::run_streams(self.webtransport.clone(), self.subscriber.clone(), self.diagnostic_receiver) => res,
            res = Self::run_datagrams(self.webtransport, self.subscriber.clone()) => res,
            res = Self::run_pending_timeouts(self.publisher, self.subscriber, self.pending_requests) => res,
        }
    }

    /// Processes the outgoing control message queue, and sends queued messages on the control stream sender/writer.
    async fn run_send(
        mut sender: Writer,
        mut outgoing: Queue<message::Message>,
        mlog: Option<Arc<Mutex<mlog::MlogWriter>>>,
        trace_session: u64,
        #[cfg(feature = "i1")]
        ids:RequestId,
    ) -> Result<(), SessionError> {
        loop {
            #[cfg(not(feature = "i1"))]
            let Some(msg)=outgoing.pop().await else{break};
            #[cfg(feature = "i1")]
            let Some(msg)=(if let Some(link)=ids.link(){
                link.dequeue(&mut outgoing).await?
            }else{outgoing.pop().await}) else{break};
            // Emit structured tracing log for sent control messages
            Self::log_control_message(&msg, "sent");

            // Emit mlog event for sent control messages
            if let Some(ref mlog) = mlog {
                if let Ok(mut mlog_guard) = mlog.lock() {
                    let time = mlog_guard.elapsed_ms();
                    let stream_id = 0; // Control stream is always stream 0

                    // Emit events based on message type
                    let event = match &msg {
                        Message::Subscribe(m) => {
                            Some(mlog::events::subscribe_created(time, stream_id, m))
                        }
                        Message::SubscribeOk(m) => {
                            Some(mlog::events::subscribe_ok_created(time, stream_id, m))
                        }
                        Message::Unsubscribe(m) => {
                            Some(mlog::events::unsubscribe_created(time, stream_id, m))
                        }
                        Message::PublishNamespace(m) => {
                            Some(mlog::events::publish_namespace_created(time, stream_id, m))
                        }
                        Message::GoAway(m) => {
                            Some(mlog::events::go_away_created(time, stream_id, m))
                        }
                        _ => None, // TODO: Add other message types
                    };

                    if let Some(event) = event {
                        let _ = mlog_guard.add_event(event);
                    }
                }
            }

            let send_begin = crate::object_trace::control_begin(&msg);
            #[cfg(not(feature = "i1"))]
            sender.encode(&msg).await?;
            #[cfg(feature = "i1")]
            if let Some(l)=ids.link(){l.control_write.store(true,std::sync::atomic::Ordering::Release);}
            #[cfg(feature = "i1")]
            let encoded=sender.encode(&msg).await;
            #[cfg(feature = "i1")]
            if let Some(l)=ids.link(){
                l.control_write.store(false,std::sync::atomic::Ordering::Release);
                l.encoded(&msg,encoded.is_ok());
            }
            #[cfg(feature = "i1")]
            encoded?;
            crate::object_trace::control(
                crate::object_trace::ControlDirection::Sent, &msg, trace_session, send_begin,
            );
        }

        Ok(())
    }

    /// Receives inbound messages from the control stream reader/receiver.  Analyzes if the message
    /// is to be handled by Subscriber or Publisher logic and calls recv_message on either the
    /// Publisher or Subscriber.
    /// Receives and dispatches control messages.
    /// Handles session-level messages (GOAWAY, MAX_REQUEST_ID, REQUESTS_BLOCKED)
    /// directly and routes role-specific messages to Publisher or Subscriber.
    async fn run_recv(
        mut recver: Reader,
        mut publisher: Option<Publisher>,
        mut subscriber: Option<Subscriber>,
        mlog: Option<Arc<Mutex<mlog::MlogWriter>>>,
        request_id: RequestId,
        pending_requests: PendingRequests,
        trace_session: u64,
    ) -> Result<(), SessionError> {
        let mut goaway_received = false;

        loop {
            #[cfg(not(feature = "i1"))]
            let msg: message::Message = recver.decode().await?;
            #[cfg(feature = "i1")]
            let msg: message::Message = if let Some(link)=request_id.link() {
                let Some(msg)=recver.control_i1(&link).await? else {return Ok(())};
                msg
            } else {recver.decode().await?};
            #[cfg(feature = "i1")]
            if let Some(l)=request_id.link(){l.control("decoded",&msg);l.check(&msg,true).inspect_err(|_| l.revoke("route"))?;}
            crate::object_trace::control(
                crate::object_trace::ControlDirection::Received, &msg, trace_session, None,
            );

            // Emit structured tracing log for received control messages
            Self::log_control_message(&msg, "recv");

            // Emit mlog event for received control messages
            if let Some(ref mlog) = mlog {
                if let Ok(mut mlog_guard) = mlog.lock() {
                    let time = mlog_guard.elapsed_ms();
                    let stream_id = 0; // Control stream is always stream 0

                    // Emit events based on message type
                    let event = match &msg {
                        Message::Subscribe(m) => {
                            Some(mlog::events::subscribe_parsed(time, stream_id, m))
                        }
                        Message::SubscribeOk(m) => {
                            Some(mlog::events::subscribe_ok_parsed(time, stream_id, m))
                        }
                        Message::Unsubscribe(m) => {
                            Some(mlog::events::unsubscribe_parsed(time, stream_id, m))
                        }
                        Message::PublishNamespace(m) => {
                            Some(mlog::events::publish_namespace_parsed(time, stream_id, m))
                        }
                        Message::GoAway(m) => {
                            Some(mlog::events::go_away_parsed(time, stream_id, m))
                        }
                        _ => None, // TODO: Add other message types
                    };

                    if let Some(event) = event {
                        let _ = mlog_guard.add_event(event);
                    }
                }
            }

            if let Some(id) = msg.sequenced_request_id() {
                request_id.validate_incoming(id)?;
            }

            #[cfg(feature="i1")]
            if let Some(l)=request_id.link().filter(|l| l.sub_control(&msg)) {
                if !l.relay {
                    l.sub_response(&msg)?;
                    continue;
                }
                let sender=publisher.as_mut().ok_or(SessionError::RoleViolation)?;
                match &msg {
                    Message::Subscribe(m)=>sender.send_message(l.install_sub(m)?)?,
                    Message::Unsubscribe(m)=>sender.send_message(l.remove_sub(m.id)?)?,
                    _=>return Err(SessionError::RoleViolation),
                }
                continue;
            }
            let msg = match msg {
                Message::RequestOk(msg) => {
                    Self::recv_request_ok(&pending_requests, &mut publisher, msg)?;
                    continue;
                }
                Message::RequestError(msg) => {
                    Self::recv_request_error(
                        &pending_requests,
                        &mut publisher,
                        &mut subscriber,
                        msg,
                    )?;
                    continue;
                }
                Message::PublishOk(msg) => {
                    Self::recv_publish_ok(&pending_requests, &mut publisher, msg)?;
                    continue;
                }
                Message::SubscribeOk(msg) => {
                    Self::recv_subscribe_ok(&pending_requests, &mut subscriber, msg)?;
                    continue;
                }
                msg => msg,
            };

            let msg = match TryInto::<message::Publisher>::try_into(msg) {
                Ok(msg) => {
                    subscriber
                        .as_mut()
                        .ok_or(SessionError::RoleViolation)?
                        .recv_message(msg)?;
                    continue;
                }
                Err(msg) => msg,
            };

            let msg = match TryInto::<message::Subscriber>::try_into(msg) {
                Ok(msg) => {
                    publisher
                        .as_mut()
                        .ok_or(SessionError::RoleViolation)?
                        .recv_message(msg)?;
                    continue;
                }
                Err(msg) => msg,
            };

            // Session-level messages handled here (not role-specific).
            match msg {
                Message::GoAway(ref m) => {
                    // Draft-16 §9.4: receiving a second GOAWAY is PROTOCOL_VIOLATION.
                    if goaway_received {
                        return Err(SessionError::ProtocolViolation(
                            "received multiple GOAWAY messages".to_string(),
                        ));
                    }
                    goaway_received = true;
                    tracing::info!(
                        target: "moq_transport::control",
                        new_uri = %m.uri.0,
                        "received GOAWAY"
                    );
                    // TODO(itzmanish): trigger session migration.
                }
                Message::MaxRequestId(ref m) => {
                    request_id.apply_max_request_id(m)?;
                    tracing::debug!(
                        target: "moq_transport::control",
                        max_request_id = m.request_id,
                        "received MAX_REQUEST_ID"
                    );
                }
                Message::RequestsBlocked(ref m) => {
                    tracing::debug!(
                        target: "moq_transport::control",
                        max_request_id = m.max_request_id,
                        "received REQUESTS_BLOCKED"
                    );
                    // REQUESTS_BLOCKED tells us the peer's send budget is exhausted.
                    request_id.handle_requests_blocked(m)?;
                }
                other => {
                    tracing::warn!(msg_type = other.name(), "received unhandled message type");
                    return Err(SessionError::unimplemented(&format!(
                        "message type {}",
                        other.name()
                    )));
                }
            }
        }
    }

    fn recv_request_ok(
        pending_requests: &PendingRequests,
        publisher: &mut Option<Publisher>,
        msg: message::RequestOk,
    ) -> Result<(), SessionError> {
        match pending_requests.complete(msg.id, PendingResponse::RequestOk)? {
            Some(PendingRequest::PublishNamespace) => publisher
                .as_mut()
                .ok_or(SessionError::RoleViolation)?
                .recv_request_ok(msg),
            Some(request) => Err(SessionError::ProtocolViolation(format!(
                "REQUEST_OK completed unexpected {:?} request {}",
                request, msg.id
            ))),
            None => {
                tracing::debug!(
                    target: "moq_transport::control",
                    request_id = msg.id,
                    "received REQUEST_OK for unknown outbound request — ignoring"
                );
                Ok(())
            }
        }
    }

    fn recv_request_error(
        pending_requests: &PendingRequests,
        publisher: &mut Option<Publisher>,
        subscriber: &mut Option<Subscriber>,
        msg: message::RequestError,
    ) -> Result<(), SessionError> {
        match pending_requests.complete(msg.id, PendingResponse::RequestError)? {
            Some(PendingRequest::PublishNamespace | PendingRequest::Publish) => publisher
                .as_mut()
                .ok_or(SessionError::RoleViolation)?
                .recv_request_error(msg),
            Some(PendingRequest::Subscribe) => subscriber
                .as_mut()
                .ok_or(SessionError::RoleViolation)?
                .recv_request_error(&msg),
            None => {
                tracing::debug!(
                    target: "moq_transport::control",
                    request_id = msg.id,
                    error_code = msg.error_code,
                    retry_interval = msg.retry_interval,
                    reason = %msg.reason.0,
                    "received REQUEST_ERROR for unknown outbound request — ignoring"
                );
                Ok(())
            }
        }
    }

    fn recv_publish_ok(
        pending_requests: &PendingRequests,
        publisher: &mut Option<Publisher>,
        msg: message::PublishOk,
    ) -> Result<(), SessionError> {
        match pending_requests.complete(msg.id, PendingResponse::PublishOk)? {
            Some(PendingRequest::Publish) => publisher
                .as_mut()
                .ok_or(SessionError::RoleViolation)?
                .recv_publish_ok(msg),
            Some(request) => Err(SessionError::ProtocolViolation(format!(
                "PUBLISH_OK completed unexpected {:?} request {}",
                request, msg.id
            ))),
            None => {
                tracing::debug!(
                    target: "moq_transport::control",
                    request_id = msg.id,
                    "received PUBLISH_OK for unknown outbound request — ignoring"
                );
                Ok(())
            }
        }
    }

    fn recv_subscribe_ok(
        pending_requests: &PendingRequests,
        subscriber: &mut Option<Subscriber>,
        msg: message::SubscribeOk,
    ) -> Result<(), SessionError> {
        match pending_requests.complete(msg.id, PendingResponse::SubscribeOk)? {
            Some(PendingRequest::Subscribe) => subscriber
                .as_mut()
                .ok_or(SessionError::RoleViolation)?
                .recv_subscribe_ok(&msg),
            Some(request) => Err(SessionError::ProtocolViolation(format!(
                "SUBSCRIBE_OK completed unexpected {:?} request {}",
                request, msg.id
            ))),
            None => {
                tracing::debug!(
                    target: "moq_transport::control",
                    request_id = msg.id,
                    "received SUBSCRIBE_OK for unknown outbound request — ignoring"
                );
                Ok(())
            }
        }
    }

    async fn run_pending_timeouts(
        mut publisher: Option<Publisher>,
        mut subscriber: Option<Subscriber>,
        pending_requests: PendingRequests,
    ) -> Result<(), SessionError> {
        loop {
            let Some(deadline) = pending_requests.next_deadline()? else {
                pending_requests.changed().await;
                continue;
            };

            tokio::select! {
                _ = tokio::time::sleep_until(deadline) => {},
                _ = pending_requests.changed() => continue,
            }

            for (id, request) in pending_requests.expire()? {
                tracing::warn!(
                    target: "moq_transport::control",
                    request_id = id,
                    request = ?request,
                    "outbound request timed out waiting for response"
                );
                match request {
                    PendingRequest::PublishNamespace | PendingRequest::Publish => publisher
                        .as_mut()
                        .ok_or(SessionError::RoleViolation)?
                        .recv_request_timeout(id, request)?,
                    PendingRequest::Subscribe => subscriber
                        .as_mut()
                        .ok_or(SessionError::RoleViolation)?
                        .recv_request_timeout(id, request)?,
                }
            }
        }
    }

    /// Accepts uni-directional quic streams and starts handling for them.
    /// Will read stream header to know what type of stream it is and create
    /// the appropriate stream handlers.
    async fn run_streams(
        webtransport: web_transport::Session,
        subscriber: Option<Subscriber>,
        diagnostic: Option<(web_transport::quinn::Session, diagnostic::Link)>,
    ) -> Result<(), SessionError> {
        #[cfg(feature = "i1")]
        if let Some(s)=&subscriber {
            if let Some(l)=s.request_id.link(){return l.receive_streams(s.clone()).await;}
        }
        let mut tasks = FuturesUnordered::new();
        loop {
            let accept = async {
                if let Some((native, link)) = &diagnostic {
                    let stream = native.accept_uni().await.map_err(web_transport::Error::from)?;
                    let task = link.task("receive", serde_json::json!(u64::from(stream.quic_id())));
                    Ok::<_, web_transport::Error>((Reader::native(stream), Some(task)))
                } else {
                    Ok((Reader::new(webtransport.accept_uni().await?), None))
                }
            };
            tokio::select! {
                res = accept => {
                    let (reader, task) = res?;
                    let subscriber = subscriber.clone().ok_or(SessionError::RoleViolation)?;
                    tasks.push(async move {
                        let result = Subscriber::recv_stream(subscriber, reader).await;
                        if let Some(task) = task { task.finish(result.is_ok()); }
                        if let Err(err) = result {
                            tracing::warn!("failed to serve stream: {}", err);
                        }
                    });
                },
                _ = tasks.next(), if !tasks.is_empty() => {},
            };
        }
    }

    /// Receives QUIC datagrams and processes them using the Subscriber logic
    async fn run_datagrams(
        webtransport: web_transport::Session,
        mut subscriber: Option<Subscriber>,
    ) -> Result<(), SessionError> {
        loop {
            let datagram = webtransport.recv_datagram().await?;
            subscriber
                .as_mut()
                .ok_or(SessionError::RoleViolation)?
                .recv_datagram(datagram)
                .await?;
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    // ========================================================================
    // control-stream priority
    // ========================================================================

    /// The generic `web_transport::SendStream` exposes `set_priority` but no
    /// `priority()` getter, and constructing a real stream requires a live
    /// QUIC session, so the applied value cannot be read back at unit level.
    /// This constant-level assertion pins the invariant instead: the control
    /// stream must strictly dominate every possible data subgroup priority
    /// (`publisher_priority as i32`, a `u8`, so <= 255 — see
    /// `subscribed.rs::serve_subgroup`). Live verification path: quinn qlog /
    /// mlog control-message latency under saturated data backlog.
    #[test]
    fn control_stream_priority_dominates_all_data_priorities() {
        assert_eq!(CONTROL_STREAM_PRIORITY, i32::MAX);
        assert!(CONTROL_STREAM_PRIORITY > u8::MAX as i32);
    }

    #[test]
    fn data_priority_mapping_preserves_legacy_and_corrects_moqt_order() {
        assert_eq!(DataPriorityMapping::LegacyV1.to_quinn(0), 0);
        assert_eq!(DataPriorityMapping::LegacyV1.to_quinn(1), 1);
        assert!(
            DataPriorityMapping::LegacyV1.to_quinn(1) > DataPriorityMapping::LegacyV1.to_quinn(0)
        );

        assert_eq!(DataPriorityMapping::MoqtV2.to_quinn(0), 255);
        assert_eq!(DataPriorityMapping::MoqtV2.to_quinn(1), 254);
        assert!(DataPriorityMapping::MoqtV2.to_quinn(0) > DataPriorityMapping::MoqtV2.to_quinn(1));
        assert_eq!(DataPriorityMapping::MoqtV2.to_quinn(u8::MAX), 0);
    }

    #[test]
    fn data_priority_mapping_parser_is_fail_closed() {
        assert_eq!(
            "legacy-v1".parse::<DataPriorityMapping>().unwrap(),
            DataPriorityMapping::LegacyV1
        );
        assert_eq!(
            "moqt-v2".parse::<DataPriorityMapping>().unwrap(),
            DataPriorityMapping::MoqtV2
        );
        assert!("v2".parse::<DataPriorityMapping>().is_err());
    }

    // ========================================================================
    // normalize_connection_path
    // ========================================================================

    #[test]
    fn normalize_empty_and_root() {
        assert_eq!(Session::normalize_connection_path("").unwrap(), None);
        assert_eq!(Session::normalize_connection_path("/").unwrap(), None);
        assert_eq!(Session::normalize_connection_path("///").unwrap(), None);
    }

    #[test]
    fn normalize_valid_paths() {
        assert_eq!(
            Session::normalize_connection_path("/app").unwrap(),
            Some("/app".to_string())
        );
        assert_eq!(
            Session::normalize_connection_path("/tenant/stream-1").unwrap(),
            Some("/tenant/stream-1".to_string())
        );
        // Trailing slash is trimmed
        assert_eq!(
            Session::normalize_connection_path("/app/").unwrap(),
            Some("/app".to_string())
        );
    }

    #[test]
    fn normalize_rejects_missing_leading_slash() {
        assert!(Session::normalize_connection_path("app").is_err());
    }

    #[test]
    fn normalize_rejects_empty_segments() {
        assert!(Session::normalize_connection_path("/app//stream").is_err());
    }

    #[test]
    fn normalize_rejects_dot_segments() {
        assert!(Session::normalize_connection_path("/app/./stream").is_err());
        assert!(Session::normalize_connection_path("/app/../secret").is_err());
        assert!(Session::normalize_connection_path("/..").is_err());
    }

    #[test]
    fn normalize_rejects_percent_encoded_characters() {
        // %2F = '/' — would create scope ambiguity
        assert!(Session::normalize_connection_path("/foo%2Fbar").is_err());
        // %2E%2E = '..' — would bypass dot-segment check
        assert!(Session::normalize_connection_path("/%2E%2E/secret").is_err());
        // %00 = null — general injection risk
        assert!(Session::normalize_connection_path("/app/%00").is_err());
        // Uppercase hex digits
        assert!(Session::normalize_connection_path("/app/%2e%2e").is_err());
    }

    #[test]
    fn normalize_rejects_too_long_path() {
        let long_path = format!("/{}", "a".repeat(Session::MAX_CONNECTION_PATH_LEN));
        assert!(Session::normalize_connection_path(&long_path).is_err());
    }

    #[test]
    fn normalize_accepts_max_length_path() {
        // Exactly at the limit (1024 total including leading slash)
        let path = format!("/{}", "a".repeat(Session::MAX_CONNECTION_PATH_LEN - 1));
        assert!(Session::normalize_connection_path(&path).is_ok());
    }

    #[test]
    fn subscribe_ok_for_unknown_request_id_is_ignored() {
        let pending_requests = PendingRequests::default();
        let mut subscriber = None;

        Session::recv_subscribe_ok(
            &pending_requests,
            &mut subscriber,
            message::SubscribeOk {
                id: 42,
                track_alias: 7,
                params: Default::default(),
                track_extensions: Default::default(),
            },
        )
        .unwrap();
    }
}
