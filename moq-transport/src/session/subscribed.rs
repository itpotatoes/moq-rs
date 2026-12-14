// SPDX-FileCopyrightText: 2024-2026 Cloudflare Inc., Luke Curley, Mike English and contributors
// SPDX-FileCopyrightText: 2023-2024 Luke Curley and contributors
// SPDX-License-Identifier: MIT OR Apache-2.0

use std::ops;
use std::sync::{Arc, Mutex};

use futures::stream::FuturesUnordered;
use futures::StreamExt;

use crate::coding::{Encode, KeyValuePairs, Location, ReasonPhrase};
use crate::message::RequestErrorCode;
use crate::mlog;
use crate::serve::{ServeError, TrackReaderMode};
use crate::watch::State;
use crate::{data, message, serve};

use web_transport::quinn::{proto, quinn as raw};
use super::{DeliveryFilter, Publisher, SessionError, SubscribeInfo, Writer};

// This file defines Publisher handling of inbound Subscriptions

/// Draft-16 §10.4.3 RESET_STREAM code for an object delivery timeout.
const DELIVERY_TIMEOUT_RESET_CODE: u32 = 0x2;

#[derive(Debug)]
struct ObjectForwarderState {
    largest_location: Option<Location>,
    stream_count: u64,
    delivery_timeouts: u64,
    delivery_timeout_resets: u64,
    /// Set to true when UNSUBSCRIBE is received.  When true, Drop skips sending
    /// PUBLISH_DONE or REQUEST_ERROR because the subscriber already terminated.
    unsubscribed: bool,
    closed: Result<(), ServeError>,
}

impl ObjectForwarderState {
    fn record_stream_opened(&mut self) {
        self.stream_count = self.stream_count.saturating_add(1);
    }

    fn update_largest_location(&mut self, group_id: u64, object_id: u64) -> Result<(), ServeError> {
        if let Some(current_largest_location) = self.largest_location {
            let update_largest_location = Location::new(group_id, object_id);
            if update_largest_location > current_largest_location {
                self.largest_location = Some(update_largest_location);
            }
        }

        Ok(())
    }

    fn record_delivery_timeout(&mut self, reset: bool) {
        self.delivery_timeouts = self.delivery_timeouts.saturating_add(1);
        if reset {
            self.delivery_timeout_resets = self.delivery_timeout_resets.saturating_add(1);
        }
    }
}

impl Default for ObjectForwarderState {
    fn default() -> Self {
        Self {
            largest_location: None,
            stream_count: 0,
            delivery_timeouts: 0,
            delivery_timeout_resets: 0,
            unsubscribed: false,
            closed: Ok(()),
        }
    }
}

pub struct Subscribed {
    /// The tracknamespace and trackname for the subscription.
    pub info: SubscribeInfo,

    forwarder: ObjectForwarder,

    /// Tracks if SubscribeOk has been sent yet or not. Used to send
    /// PUBLISH_DONE vs REQUEST_ERROR on drop.
    ok: bool,

    /// Largest location captured when SUBSCRIBE_OK was sent. The outer Option
    /// distinguishes "not accepted" from an accepted empty track.
    accepted_largest: Option<Option<Location>>,
}

pub(super) struct ObjectForwarder {
    /// The sessions Publisher manager, used to create streams and datagrams.
    publisher: Publisher,
    state: State<ObjectForwarderState>,
    track_alias: u64,
    mlog: Option<Arc<Mutex<mlog::MlogWriter>>>,
}

/// The forwarder's stored terminal, if any: `Cancel` after a peer
/// UNSUBSCRIBE (`ObjectForwarderRecv::recv_unsubscribe`) or a local `close`,
/// otherwise the error passed to `close`. `None` when nothing is stored, which
/// says nothing about whether the watch peer is still alive. Reads with
/// `lock()`, which keeps working after the peer dropped the state.
fn stored_terminal(state: &State<ObjectForwarderState>) -> Option<ServeError> {
    state.lock().closed.clone().err()
}

/// Error for a forwarder path that found the forwarder state vanished
/// (`lock_mut()`/`into_mut()` returned `None`). `recv_unsubscribe` stores
/// `Cancel` and only then drops the recv half, so a child racing that drop
/// surfaces the peer's stored terminal (track-level `Cancel`); any other
/// stored terminal is surfaced as-is. A pure watch loss with nothing stored
/// is a fault (internal error), never a synthetic `Done`/`Cancel`.
///
/// This is the ONLY place a track-level `Cancel` can originate from inside a
/// child: errors yielded by the subgroup's own reader are classified where
/// they are observed by [`subgroup_reader_error`], so the parent loop never
/// has to guess which of the two a child `Cancel` was.
fn forwarder_state_vanished(state: &State<ObjectForwarderState>) -> SessionError {
    SessionError::Serve(stored_terminal(state).unwrap_or_else(|| {
        ServeError::internal_ctx("forwarder state vanished with nothing stored")
    }))
}

/// Classify an error yielded by the subgroup's own reader
/// (`SubgroupReader::next`, `SubgroupObjectReader::read`) at the boundary
/// where it is observed. `Cancel` here is an aborted object/subgroup
/// (`SubgroupObjectWriter::abort`, `SubgroupWriter::close`); `Done` is the
/// subgroup state ending before forwarding completed. Both are
/// subgroup-internal faults regardless of any stored forwarder terminal and
/// must never look like the track-level `Cancel`/`Done` (peer UNSUBSCRIBE /
/// track vanished) that callers normalize. `Size`, `Closed(code)` and other
/// errors pass through unchanged. Ordinary end-of-subgroup is `Ok(None)` and
/// the registered DELIVERY_TIMEOUT paths return `Ok` before reaching here.
fn subgroup_reader_error(err: ServeError) -> SessionError {
    SessionError::Serve(match err {
        ServeError::Cancel => ServeError::internal_ctx("subgroup object aborted"),
        ServeError::Done => {
            ServeError::internal_ctx("subgroup state ended before forwarding completed")
        }
        other => other,
    })
}

/// Resolve once the forwarder is closed: the stored terminal as an error, or
/// `Ok(())` when the watch peer is gone with nothing stored.
async fn forwarder_closed(state: &State<ObjectForwarderState>) -> Result<(), ServeError> {
    loop {
        {
            let state = state.lock();
            state.closed.clone()?;

            match state.modified() {
                Some(notify) => notify,
                None => return Ok(()),
            }
        }
        .await;
    }
}

/// Store `err` as the forwarder's terminal state. Fails with the error that
/// is already stored (a `Cancel` from UNSUBSCRIBE) or `Done` when the watch
/// peer is gone.
fn close_forwarder_state(
    state: &State<ObjectForwarderState>,
    err: ServeError,
) -> Result<(), ServeError> {
    let state = state.lock();
    state.closed.clone()?;

    let mut state = state.into_mut().ok_or(ServeError::Done)?;
    state.closed = Err(err);

    Ok(())
}

/// Cleanup after `serve` returned: store the error, but ALWAYS return the
/// FIRST observed serve result. A racing UNSUBSCRIBE (stored `Cancel`) or a
/// vanished watch peer (`Done`) must not replace the transport error that
/// actually ended forwarding; the stored value is only logged.
fn finish_serve(
    state: &State<ObjectForwarderState>,
    res: Result<(), SessionError>,
) -> Result<(), SessionError> {
    if let Err(err) = &res {
        if let Err(stored) = close_forwarder_state(state, err.clone().into()) {
            tracing::debug!(
                first = ?err,
                stored = ?stored,
                "forwarder already closed; keeping the first serve error"
            );
        }
    }
    res
}

impl ObjectForwarder {
    pub(super) fn new(
        publisher: Publisher,
        track_alias: u64,
        mlog: Option<Arc<Mutex<mlog::MlogWriter>>>,
    ) -> (Self, ObjectForwarderRecv) {
        let (send, recv) = State::default().split();
        let send = Self {
            publisher,
            state: send,
            track_alias,
            mlog,
        };
        let recv = ObjectForwarderRecv { state: recv };
        (send, recv)
    }

    pub(super) fn set_largest_location(
        &self,
        largest_location: Option<Location>,
    ) -> Result<(), SessionError> {
        self.state
            .lock_mut()
            .ok_or_else(|| forwarder_state_vanished(&self.state))?
            .largest_location = largest_location;
        Ok(())
    }

    fn terminal_state(&self) -> (ServeError, u64, bool) {
        let state = self.state.lock();
        let err = state
            .closed
            .as_ref()
            .err()
            .cloned()
            .unwrap_or(ServeError::Done);
        (err, state.stream_count, state.unsubscribed)
    }

    fn close(&self, err: ServeError) -> Result<(), ServeError> {
        close_forwarder_state(&self.state, err)
    }

    async fn closed(&self) -> Result<(), ServeError> {
        forwarder_closed(&self.state).await
    }

    pub(super) async fn serve(
        &mut self,
        track: serve::TrackReader,
        delivery_filter: DeliveryFilter,
        delivery_timeout: Option<std::time::Duration>,
    ) -> Result<(), SessionError> {
        match track.mode().await? {
            TrackReaderMode::Stream(_stream) => Err(SessionError::Serve(
                ServeError::not_implemented_ctx("stream track reader mode"),
            )),
            TrackReaderMode::Subgroups(subgroups) => {
                self.serve_subgroups(subgroups, delivery_filter, delivery_timeout)
                    .await
            }
            TrackReaderMode::Datagrams(datagrams) => {
                self.serve_datagrams(datagrams, delivery_filter).await
            }
        }
    }
}

struct ForwardEvidence<'a> {
    link: &'a super::diagnostic::Link,
    row: serde_json::Value,
    inject_reset: bool,
}

enum SubgroupOutput {
    Stream(Writer),
    // A5 owns the WT prefix on this connection's raw stream. This keeps
    // the original STOP code and the priority of the first queued byte.
    Native(raw::SendStream),
    #[cfg(test)]
    Buffer(bytes::BytesMut),
}

// A5 uses one fresh HTTPS connection per session. The pinned WT client opens
// CONNECT as the first client bidirectional stream (ID 0). The native accept
// path independently decodes and checks this ID before exposing the stream.
pub(super) fn diagnostic_prefix() -> Vec<u8> {
    let mut prefix = Vec::new();
    proto::StreamUni::WEBTRANSPORT.encode(&mut prefix);
    proto::VarInt::from_u32(0).encode(&mut prefix);
    prefix
}

fn reset_code(code: u32) -> raw::VarInt {
    proto::error_to_http3(code).try_into().expect("WT code fits QUIC varint")
}

fn install_priority(stream: &raw::SendStream, desired: i32) -> Result<i32, SessionError> {
    stream.set_priority(desired).map_err(|_| SessionError::Internal)?;
    let installed = stream.priority().map_err(|_| SessionError::Internal)?;
    if installed != desired { return Err(SessionError::Internal); }
    Ok(installed)
}

async fn finish_native(stream: &mut raw::SendStream) -> (&'static str, Option<u64>) {
    if stream.finish().is_err() { return ("error", None); }
    match stream.stopped().await {
        Ok(None) => ("acked", None),
        Ok(Some(code)) => ("stopped", Some(code.into_inner())),
        Err(_) => ("error", None),
    }
}

impl SubgroupOutput {
    async fn encode<T: Encode>(&mut self, msg: &T) -> Result<(), SessionError> {
        match self {
            Self::Stream(writer) => writer.encode(msg).await,
            Self::Native(stream) => {
                let mut buf = bytes::BytesMut::new();
                msg.encode(&mut buf)?;
                stream.write_chunk(buf.freeze()).await.map_err(|_| SessionError::Internal)?;
                Ok(())
            }
            #[cfg(test)]
            Self::Buffer(buffer) => {
                msg.encode(buffer)?;
                Ok(())
            }
        }
    }

    async fn write(&mut self, buf: &[u8]) -> Result<(), SessionError> {
        match self {
            Self::Stream(writer) => writer.write(buf).await,
            Self::Native(stream) => {
                stream.write_all(buf).await.map_err(|_| SessionError::Internal)?;
                Ok(())
            }
            #[cfg(test)]
            Self::Buffer(buffer) => {
                buffer.extend_from_slice(buf);
                Ok(())
            }
        }
    }

    fn reset(&mut self, code: u32) -> bool {
        match self {
            Self::Stream(writer) => {
                writer.reset(code);
                true
            }
            Self::Native(stream) => stream.reset(reset_code(code)).is_ok(),
            #[cfg(test)]
            Self::Buffer(_) => false,
        }
    }

    #[cfg(test)]
    fn into_buffer(self) -> bytes::BytesMut {
        match self {
            Self::Buffer(buffer) => buffer,
            Self::Stream(_) | Self::Native(_) => unreachable!("test output should use a buffer"),
        }
    }
}

impl Subscribed {
    pub(super) fn new(
        publisher: Publisher,
        msg: message::Subscribe,
        mlog: Option<Arc<Mutex<mlog::MlogWriter>>>,
    ) -> Result<(Self, ObjectForwarderRecv), SessionError> {
        let info = SubscribeInfo::new_from_subscribe(&msg)?;
        let track_alias = info.id;
        let (forwarder, recv) = ObjectForwarder::new(publisher, track_alias, mlog);
        let send = Self {
            info,
            forwarder,
            ok: false,
            accepted_largest: None,
        };

        Ok((send, recv))
    }

    pub async fn serve(mut self, track: serve::TrackReader) -> Result<(), SessionError> {
        let res = async {
            self.accept(&track).await?;
            self.serve_accepted_inner(track).await
        }
        .await;
        finish_serve(&self.forwarder.state, res)
    }

    /// Send SUBSCRIBE_OK without starting object forwarding.
    ///
    /// Subscription-scoped producers use this barrier to ensure they do not
    /// generate objects before the peer has received an accepted track alias.
    pub async fn accept(&mut self, track: &serve::TrackReader) -> Result<(), SessionError> {
        if self.ok {
            return Err(SessionError::Duplicate);
        }
        if track.namespace != self.info.track_namespace || track.name != self.info.track_name {
            return Err(SessionError::Internal);
        }

        // Update largest location before sending SubscribeOk
        let largest_location = track.largest_location();
        self.forwarder.set_largest_location(largest_location)?;

        // Send SubscribeOk using send_message_and_wait to ensure it is sent at least to the QUIC stack before
        // we start serving the track.  If a subscriber gets the stream before SubscribeOk
        // then they won't recognize the track_alias in the stream header.
        let mut params = KeyValuePairs::default();
        if let Some(largest) = largest_location {
            params
                .set_largest_object(largest)
                .map_err(|_| SessionError::Internal)?;
        }
        if let Some(timeout_ms) = self.info.delivery_timeout_ms {
            params.set_delivery_timeout(timeout_ms);
        }

        let _sent = self.forwarder
            .publisher
            .send_message_and_wait(message::SubscribeOk {
                id: self.info.id,
                track_alias: self.info.id,
                params,
                track_extensions: Default::default(),
            })
            .await;
        #[cfg(feature = "i1")]
        _sent?;

        if let Some(diag) = &self.forwarder.publisher.diagnostic {
            diag.link.binding("binding", &track.info, self.info.id);
        }
        #[cfg(feature = "i1")]
        if let Some(l)=self.forwarder.publisher.request_id.link(){l.bind(self.info.id,&track.info,false,false)?;}
        self.ok = true; // So we send PUBLISH_DONE on drop
        self.accepted_largest = Some(largest_location);
        Ok(())
    }

    /// Forward an already accepted subscription. [`Self::accept`] must have
    /// completed for this same track before calling this method.
    pub async fn serve_accepted(mut self, track: serve::TrackReader) -> Result<(), SessionError> {
        let res = self.serve_accepted_inner(track).await;
        finish_serve(&self.forwarder.state, res)
    }

    async fn serve_accepted_inner(
        &mut self,
        track: serve::TrackReader,
    ) -> Result<(), SessionError> {
        if track.namespace != self.info.track_namespace || track.name != self.info.track_name {
            return Err(SessionError::Internal);
        }
        let largest_location = self.accepted_largest.ok_or(SessionError::Internal)?;
        let delivery_filter = self.info.delivery_filter(largest_location);
        let delivery_timeout = self
            .info
            .delivery_timeout_ms
            .map(std::time::Duration::from_millis);

        let task = self.forwarder.publisher.diagnostic.as_ref().map(|d|
            d.link.task("forward", serde_json::json!(track.name.to_string_lossy())));
        let result = self.forwarder.serve(track, delivery_filter, delivery_timeout).await;
        if let Some(task) = task {
            let counts = self.forwarder.state.lock();
            task.finish_forward(result.is_ok(), counts.delivery_timeouts, counts.delivery_timeout_resets);
        }
        result
    }

    /// The owning session's `object_trace` ordinal (0 outside a `Session`),
    /// for binding this request (peer-issued `self.id`) to a track
    /// incarnation in an observer.
    pub fn trace_session(&self) -> u64 {
        self.forwarder.publisher.trace_session()
    }

    pub fn close(self, err: ServeError) -> Result<(), ServeError> {
        self.forwarder.close(err)
    }

    pub async fn closed(&self) -> Result<(), ServeError> {
        self.forwarder.closed().await
    }
}

impl ops::Deref for Subscribed {
    type Target = SubscribeInfo;

    fn deref(&self) -> &Self::Target {
        &self.info
    }
}

impl Drop for Subscribed {
    fn drop(&mut self) {
        let (err, stream_count, unsubscribed) = self.forwarder.terminal_state();

        #[cfg(feature = "i1")]
        let stream_count=self.forwarder.publisher.request_id.link().map_or(stream_count,|l|l.finish_binding(self.info.id));
        // Subscriber already sent UNSUBSCRIBE — no terminal message needed.
        if unsubscribed {
            return;
        }

        if self.ok {
            let _ = self.forwarder.publisher.send_message(message::PublishDone {
                id: self.info.id,
                status_code: Self::publish_done_code(&err),
                stream_count,
                reason: ReasonPhrase(err.to_string()),
            });
        } else {
            // Draft-16 §9.8: subscription rejection uses REQUEST_ERROR, not the
            // legacy SUBSCRIBE_ERROR.
            let _ = self.forwarder.publisher.send_request_error(
                "subscribe",
                message::RequestError {
                    id: self.info.id,
                    error_code: Self::request_error_code(&err),
                    retry_interval: 0,
                    reason: ReasonPhrase(err.to_string()),
                },
            );
            self.forwarder.publisher.drop_subscribe(self.info.id);
        };
    }
}

impl Subscribed {
    fn publish_done_code(err: &ServeError) -> u64 {
        match err {
            ServeError::Done => message::PublishDoneCode::TrackEnded as u64,
            ServeError::Closed(code) => *code,
            _ => message::PublishDoneCode::InternalError as u64,
        }
    }

    fn request_error_code(err: &ServeError) -> u64 {
        match err {
            ServeError::Closed(code) => *code,
            ServeError::NotFound | ServeError::NotFoundWithId(_, _) => {
                RequestErrorCode::DoesNotExist as u64
            }
            ServeError::Duplicate => RequestErrorCode::DuplicateSubscription as u64,
            ServeError::Cancel | ServeError::Done => RequestErrorCode::Uninterested as u64,
            ServeError::Mode
            | ServeError::Size
            | ServeError::NotImplemented(_)
            | ServeError::NotImplementedWithId(_, _) => RequestErrorCode::NotSupported as u64,
            ServeError::Internal(_) | ServeError::InternalWithId(_, _) => {
                RequestErrorCode::InternalError as u64
            }
        }
    }

    fn is_expected_serve_shutdown(err: &SessionError) -> bool {
        matches!(
            err,
            SessionError::Serve(ServeError::Cancel | ServeError::Done)
        )
    }
}

impl ObjectForwarder {
    #[cfg(not(feature = "i1"))]
    async fn serve_subgroups(
        &mut self,
        subgroups: serve::SubgroupsReader,
        delivery_filter: DeliveryFilter,
        delivery_timeout: Option<std::time::Duration>,
    ) -> Result<(), SessionError> {
        let publisher = self.publisher.clone();
        let state = self.state.clone();
        let mlog = self.mlog.clone();
        let track_alias = self.track_alias;
        Self::forward_subgroups(subgroups, self.closed(), move |subgroup| {
            let header = data::SubgroupHeader {
                header_type: data::StreamHeaderType::SubgroupIdExt,
                track_alias,
                group_id: subgroup.group_id,
                subgroup_id: Some(subgroup.subgroup_id),
                publisher_priority: subgroup.priority,
            };
            Self::serve_subgroup(header, subgroup, publisher.clone(), state.clone(),
                mlog.clone(), delivery_filter, delivery_timeout)
        }).await
    }

    #[cfg(feature = "i1")]
    async fn serve_subgroups(
        &mut self,
        subgroups: serve::SubgroupsReader,
        delivery_filter: DeliveryFilter,
        delivery_timeout: Option<std::time::Duration>,
    ) -> Result<(), SessionError> {
        let publisher = self.publisher.clone();
        let state = self.state.clone();
        let mlog = self.mlog.clone();
        let track_alias = self.track_alias;
        #[cfg(feature = "i1")]
        let i1=publisher.request_id.link().cloned();
        Self::drive_groups(subgroups,self.closed(),i1,move |subgroup| {
            let header = data::SubgroupHeader {
                header_type: data::StreamHeaderType::SubgroupIdExt,
                track_alias,
                group_id: subgroup.group_id,
                subgroup_id: Some(subgroup.subgroup_id),
                publisher_priority: subgroup.priority,
            };
            Self::serve_subgroup(header, subgroup, publisher.clone(), state.clone(),
                mlog.clone(), delivery_filter, delivery_timeout)
        }).await
    }

    /// Drive the real subgroup reader and all forwarders together. A child
    /// failure cancels the other in-task futures before returning the error.
    /// Keep watching remote cancellation after the track producer has ended:
    /// outstanding subgroup writes can still fail during this drain. The
    /// producer has ended when its writer is dropped or closed with `Done`;
    /// any other track terminal is an error that ends the forward at once.
    ///
    /// Child errors pass through unchanged: they are already classified at
    /// their source. A child `Cancel` can only come from a vanished forwarder
    /// state with a stored peer terminal ([`forwarder_state_vanished`], the
    /// value the biased `closed` arm would return on its next poll); an
    /// aborted object or an ended subgroup state is already an internal error
    /// ([`subgroup_reader_error`]). The parent therefore never substitutes a
    /// stored terminal for a child error, so a real object abort observed
    /// after a racing UNSUBSCRIBE stays a fault.
    #[cfg(not(feature = "i1"))]
    async fn forward_subgroups<F, Fut>(
        mut subgroups: serve::SubgroupsReader,
        closed: impl std::future::Future<Output = Result<(), ServeError>>,
        mut forward: F,
    ) -> Result<(), SessionError>
    where
        F: FnMut(serve::SubgroupReader) -> Fut,
        Fut: std::future::Future<Output = Result<(), SessionError>>,
    {
        let mut tasks: FuturesUnordered<Fut> = FuturesUnordered::new();
        let mut done = false;
        let mut close_seen = false;
        tokio::pin!(closed);
        loop {
            tokio::select! {
                // A stored remote error wins over final success.
                biased;
                result = &mut closed, if !close_seen => {
                    close_seen = true;
                    result?;
                    // A dropped watch peer is not proof that queued groups
                    // were forwarded. Drain the reader and child futures;
                    // their own outcomes decide completion.
                }
                result = tasks.next(), if !tasks.is_empty() => {
                    if let Some(result) = result {
                        // Already classified at the source (see the doc
                        // comment above); ordinary end-of-subgroup and the
                        // DELIVERY_TIMEOUT paths returned Ok inside the child.
                        result?;
                    }
                }
                result = subgroups.next(), if !done => match result {
                    Ok(Some(subgroup)) => tasks.push(forward(subgroup)),
                    // The normal end of the track producer: `Ok(None)` when its
                    // writer was dropped, `Err(Done)` when it was closed with
                    // `Done`, which is what a relay's upstream PUBLISH_DONE
                    // (TrackEnded) does through `Subscribe::error(Done)`. That
                    // control message is sent at CONTROL_STREAM_PRIORITY and
                    // can overtake the tail of the last object on its data
                    // stream. No new subgroup can appear, but every child
                    // already forwarding owns its own subgroup and object
                    // readers and must finish (or fail) on its own: returning
                    // here would drop it, quinn FINs a dropped send stream, and
                    // the downstream subscriber would read the truncated object
                    // as `wrong size`. Every other terminal (`Closed(code)`,
                    // `Cancel`, ...) still ends the forward at once.
                    Ok(None) | Err(ServeError::Done) => done = true,
                    Err(err) => return Err(err.into()),
                },
                _ = std::future::ready(()), if done && tasks.is_empty() => return Ok(()),
            }
        }
    }
    #[cfg(feature = "i1")]
    #[cfg(test)]
    async fn forward_subgroups<F, Fut>(
        subgroups: serve::SubgroupsReader,
        closed: impl std::future::Future<Output = Result<(), ServeError>>,
        forward: F,
    ) -> Result<(),SessionError>
    where F:FnMut(serve::SubgroupReader)->Fut,Fut:std::future::Future<Output=Result<(),SessionError>> {
        Self::drive_groups(subgroups,closed,None,forward).await
    }

    #[cfg(feature = "i1")]
    async fn drive_groups<F, Fut>(
        mut subgroups: serve::SubgroupsReader,
        closed: impl std::future::Future<Output = Result<(), ServeError>>,
        link: Option<Arc<super::wiring::Link>>,
        mut forward: F,
    ) -> Result<(), SessionError>
    where
        F: FnMut(serve::SubgroupReader) -> Fut,
        Fut: std::future::Future<Output = Result<(), SessionError>>,
    {
        let mut tasks: FuturesUnordered<Fut> = FuturesUnordered::new();
        let mut done = false;
        let mut close_seen = false;
        let mut first_error=None;
        tokio::pin!(closed);
        loop {
            tokio::select! {
                // A stored remote error wins over final success.
                biased;
                result = &mut closed, if !close_seen => {
                    close_seen = true;
                    if let Err(e)=result {
                        let Some(l)=&link else{return Err(e.into())};
                        l.revoke("remote cancellation");
                        done=true;
                        first_error.get_or_insert(SessionError::Serve(e));
                    }
                    // A dropped watch peer is not proof that queued groups
                    // were forwarded. Drain the reader and child futures;
                    // their own outcomes decide completion.
                }
                result = tasks.next(), if !tasks.is_empty() => {
                    if let Some(result) = result {
                        // Already classified at the source (see the doc
                        // comment above); ordinary end-of-subgroup and the
                        // DELIVERY_TIMEOUT paths returned Ok inside the child.
                        if let Err(err)=result {
                            let Some(l)=&link else{return Err(err)};
                            l.event(serde_json::json!({"kind":"child_terminal","error":err.to_string()}));
                            if !matches!(err,SessionError::Serve(ServeError::Closed(_)|ServeError::Cancel)){
                                first_error.get_or_insert(err);
                            }
                        }
                    }
                }
                result = subgroups.next(), if !done => match result {
                    Ok(Some(subgroup)) => tasks.push(forward(subgroup)),
                    // The normal end of the track producer: `Ok(None)` when its
                    // writer was dropped, `Err(Done)` when it was closed with
                    // `Done`, which is what a relay's upstream PUBLISH_DONE
                    // (TrackEnded) does through `Subscribe::error(Done)`. That
                    // control message is sent at CONTROL_STREAM_PRIORITY and
                    // can overtake the tail of the last object on its data
                    // stream. No new subgroup can appear, but every child
                    // already forwarding owns its own subgroup and object
                    // readers and must finish (or fail) on its own: returning
                    // here would drop it, quinn FINs a dropped send stream, and
                    // the downstream subscriber would read the truncated object
                    // as `wrong size`. Every other terminal (`Closed(code)`,
                    // `Cancel`, ...) still ends the forward at once.
                    Ok(None) | Err(ServeError::Done) => done = true,
                    Err(err) => {
                        let Some(l)=&link else{return Err(err.into())};
                        l.revoke("track failure");
                        done=true;
                        first_error.get_or_insert(SessionError::Serve(err));
                    },
                },
                _ = std::future::ready(()), if done && tasks.is_empty() => return first_error.map_or(Ok(()),Err),
            }
        }
    }

    async fn serve_subgroup(
        header: data::SubgroupHeader,
        mut subgroup_reader: serve::SubgroupReader,
        mut publisher: Publisher,
        state: State<ObjectForwarderState>,
        mlog: Option<Arc<Mutex<mlog::MlogWriter>>>,
        delivery_filter: DeliveryFilter,
        delivery_timeout: Option<std::time::Duration>,
    ) -> Result<(), SessionError> {
        tracing::trace!(
            "[PUBLISHER] serve_subgroup: starting - group_id={}, subgroup_id={:?}, priority={}",
            subgroup_reader.group_id,
            subgroup_reader.subgroup_id,
            subgroup_reader.priority
        );

        let Some(first_object) =
            Self::next_allowed_object(&mut subgroup_reader, delivery_filter).await?
        else {
            return Ok(());
        };

        #[cfg(feature = "i1")]
        if let Some(link)=publisher.request_id.link(){
            if publisher.handoff_limiter.is_some() || !publisher.publisher_delivery_timeouts.is_empty()
                || delivery_timeout.is_some() || !delivery_filter.forward || delivery_filter.start_location.is_some()
                || delivery_filter.end_group_id.is_some() || publisher.data_priority_mapping()!=super::DataPriorityMapping::MoqtV2{
                return Err(SessionError::RoleViolation);
            }
            return link.send_group(header,subgroup_reader,first_object).await;
        }
        let diagnostic = publisher.diagnostic.clone();
        let tick = diagnostic.is_some() && subgroup_reader.track.name.as_ref() == b"tick";
        let delivery_timeout = if tick { None } else {
            super::publisher::effective_delivery_timeout(
                &publisher.publisher_delivery_timeouts, &subgroup_reader.track.name, delivery_timeout)
        };
        let first_deadline = delivery_timeout.map(|timeout| first_object.received_at + timeout);
        let entered = diagnostic.as_ref().map(|d| d.link.now());
        let origin = first_object.stamp.map(|s| s.origin_us);
        let timeout_us = delivery_timeout.map(|d| d.as_micros() as u64);
        let deadline_us = origin.zip(timeout_us).map(|(t, duration)| t + duration);
        let base = subgroup_reader.track.name.as_ref() == b"pc.base";
        let inject_late = base && diagnostic.as_ref().is_some_and(|d| d.late_open_base == Some(header.group_id));
        let inject_reset = base && diagnostic.as_ref().is_some_and(|d| d.reset_base == Some(header.group_id));
        // Deliberate loopback fault before admission. The actual gate must
        // reject it, without allocating a stream or changing the clock.
        if diagnostic.as_ref().is_some_and(|d| d.expire_base == Some(header.group_id))
            && subgroup_reader.track.name.as_ref() == b"pc.base" {
            tokio::time::sleep_until(first_deadline.ok_or(SessionError::Internal)?).await;
        }
        // P's ordinary gate allows an oversize first admission. A diagnostic
        // subgroup must be bounded even on an idle connection.
        if diagnostic.is_some() {
            super::diagnostic::check_charge(tick, 0, first_object.size,
                publisher.handoff_limiter.as_ref().map(|l| l.maximum()))?;
        }
        let mut permit = match Self::handoff_gate(
            publisher.handoff_limiter.as_ref(), &header, &subgroup_reader, &first_object,
            &state, &mlog, delivery_timeout,
        ).await {
            Ok(permit) => permit,
            Err(()) => {
                if let Some(d) = &diagnostic {
                    d.link.record(serde_json::json!({"kind":"wait_expired",
                        "request":header.track_alias, "incarnation":d.link.incarnation(&subgroup_reader.track),
                        "track":subgroup_reader.name.to_string_lossy(), "group":header.group_id,
                        "subgroup":subgroup_reader.subgroup_id, "object":first_object.object_id,
                        "entered_us":entered, "origin_us":origin, "deadline_us":deadline_us,
                        "admitted_us":null, "opening_us":null, "opened_us":null, "gate":null,
                        "visual_charge":0, "timeout_us":timeout_us}));
                }
                return Ok(());
            }
        };
        let result = async {
            let admission = permit.as_ref().and_then(|p| p.change);
            let admitted = admission.map(|c| c.at_us);
            let mapping = publisher.data_priority_mapping();
            let quinn_priority = mapping.to_quinn(subgroup_reader.priority);
            let opening = diagnostic.as_ref().map(|d| d.link.now());
            if inject_late {
                // Reproduce a suspended task waking with both timer and stream credit ready.
                tokio::time::sleep_until(first_deadline.ok_or(SessionError::Internal)?).await;
            }
            let open = async {
                if let Some(diag) = &diagnostic {
                    let stream = raw::Connection::open_uni(&diag.native).await
                        .map_err(|_| SessionError::Internal)?;
                    Ok::<_, SessionError>(SubgroupOutput::Native(stream))
                } else {
                    let mut stream = publisher.open_uni().await?;
                    stream.set_priority(quinn_priority);
                    Ok(SubgroupOutput::Stream(Writer::new(stream)))
                }
            };
            let mut output = match first_deadline {
                Some(deadline) => match tokio::time::timeout_at(deadline, open).await {
                    Ok(result) => result?,
                    Err(_) => {
                        if let Some(diag) = &diagnostic {
                            diag.link.record(serde_json::json!({"kind":"open_timeout",
                                "track":subgroup_reader.name.to_string_lossy(), "group":header.group_id,
                                "subgroup":subgroup_reader.subgroup_id, "object":first_object.object_id,
                                "request":header.track_alias, "incarnation":diag.link.incarnation(&subgroup_reader.track),
                                "origin_us":origin, "timeout_us":timeout_us, "deadline_us":deadline_us,
                                "admitted_us":admitted, "opening_us":opening, "opened_us":null,
                                "entered_us":entered, "visual_charge":permit.as_ref().map(|p| p.admission().1)}));
                            if let Some(mut held) = permit.take() { held.release("open_timeout"); }
                        }
                        Self::record_delivery_timeout(
                            &state,
                            &mlog,
                            &header,
                            &first_object,
                            delivery_timeout.expect("deadline implies timeout"),
                            false,
                        );
                        return Ok(());
                    }
                },
                None => open.await?,
            };
            let opened = diagnostic.as_ref().map(|d| d.link.now());
            if let (Some(diag), Some(at), Some(end)) = (&diagnostic, opened, deadline_us) {
                if at >= end || first_deadline.is_some_and(|t| tokio::time::Instant::now() >= t) {
                    let SubgroupOutput::Native(stream) = &output else { return Err(SessionError::Internal); };
                    let stream_id = u64::from(stream.id());
                    let reset = output.reset(DELIVERY_TIMEOUT_RESET_CODE);
                    Self::record_delivery_timeout(&state, &mlog, &header, &first_object,
                        delivery_timeout.unwrap(), reset);
                    diag.link.record(serde_json::json!({"kind":"late_open", "stream":stream_id,
                        "track":subgroup_reader.name.to_string_lossy(), "group":header.group_id,
                        "subgroup":subgroup_reader.subgroup_id, "object":first_object.object_id,
                        "request":header.track_alias, "incarnation":diag.link.incarnation(&subgroup_reader.track),
                        "origin_us":origin, "timeout_us":timeout_us, "deadline_us":end, "entered_us":entered,
                        "admitted_us":admitted, "opening_us":opening, "opened_us":at, "reset":reset,
                        "visual_charge":permit.as_ref().map(|p| p.admission().1)}));
                    if let Some(mut held) = permit.take() { held.release("late_open"); }
                    return Ok(());
                }
            }
            tracing::trace!("[PUBLISHER] serve_subgroup: opened unidirectional stream");

            state
                .lock_mut()
                .ok_or_else(|| forwarder_state_vanished(&state))?
                .record_stream_opened();

            tracing::trace!(
                publisher_priority = subgroup_reader.priority,
                quinn_priority,
                data_priority_mapping = mapping.as_str(),
                "mapped MoQT publisher priority to quinn send-stream priority"
            );
            let evidence = if let (SubgroupOutput::Native(stream), Some(diag)) = (&output, &diagnostic) {
                let installed = install_priority(stream, quinn_priority)?;
                let priority_us = diag.link.now();
                let gate = permit.as_ref().map(|held| {
                    let (limit, charged, outstanding) = held.admission();
                    serde_json::json!({"limit":limit.max_outstanding_bytes, "order":limit.order.as_str(),
                        "charged":charged, "outstanding":outstanding})
                });
                let row = serde_json::json!({"kind":"forward", "track":subgroup_reader.name.to_string_lossy(),
                    "incarnation":diag.link.incarnation(&subgroup_reader.track), "request":header.track_alias,
                    "entered_us":entered, "opening_us":opening, "opened_us":opened, "priority_us":priority_us,
                    "admitted_us":admitted, "admit_seq":admission.map(|c| c.sequence),
                    "deadline_us":deadline_us, "origin_us":origin,
                    "tick_exempt":tick, "pre_priority_wait_possible":true,
                    "group":subgroup_reader.group_id, "subgroup":subgroup_reader.subgroup_id,
                    "object":first_object.object_id, "alias":header.track_alias,
                    "stream":u64::from(stream.id()), "wire":subgroup_reader.priority,
                    "installed":installed, "mapping":mapping.as_str(),
                    "timeout_us":delivery_timeout.map(|d| d.as_micros() as u64), "gate":gate});
                Some(ForwardEvidence { link:&diag.link, row, inject_reset })
            } else { None };

            Self::serve_subgroup_objects(
                header,
                subgroup_reader,
                first_object,
                &mut output,
                state,
                mlog,
                delivery_filter,
                delivery_timeout,
                &mut permit,
                evidence.as_ref(),
            )
            .await?;
            if let Some(held) = permit.as_mut() {
                let (outcome, stop_code) = match &mut output {
                    SubgroupOutput::Stream(writer) => (writer.finish_closed().await, None),
                    SubgroupOutput::Native(stream) => finish_native(stream).await,
                    #[cfg(test)]
                    SubgroupOutput::Buffer(_) => unreachable!(),
                };
                held.release(outcome);
                if let Some(ForwardEvidence { link, mut row, .. }) = evidence {
                    let release = held.change.ok_or(SessionError::Internal)?;
                    row["released_us"] = serde_json::json!(release.at_us);
                    row["release_seq"] = serde_json::json!(release.sequence);
                    row["remaining"] = serde_json::json!(release.balance);
                    row["kind"] = serde_json::json!("release");
                    row["outcome"] = serde_json::json!(outcome);
                    row["stop_code"] = serde_json::json!(stop_code);
                    link.record(row);
                }
            }
            Ok(())
        }.await;
        if let Some(held) = permit.as_mut() { held.release("error"); }
        result
    }

    /// The gate precedes every stream-side effect. Err means an already
    /// recorded delivery timeout, not a session error.
    async fn handoff_gate(
        limiter: Option<&Arc<super::handoff::Limiter>>,
        header: &data::SubgroupHeader,
        subgroup: &serve::SubgroupReader,
        first: &serve::SubgroupObjectReader,
        state: &State<ObjectForwarderState>,
        mlog: &Option<Arc<Mutex<mlog::MlogWriter>>>,
        timeout: Option<std::time::Duration>,
    ) -> Result<Option<super::handoff::Permit>, ()> {
        let (Some(limiter), Some(timeout)) = (limiter, timeout) else { return Ok(None); };
        let event = crate::handoff_trace::HandoffEvent {
            track_name: subgroup.name.to_string_lossy().into_owned(),
            track_alias: header.track_alias, group_id: subgroup.group_id,
            subgroup_id: subgroup.subgroup_id, event: "admit", need: first.size as u64,
            charged: 0, outcome: "", outstanding_bytes: 0, outstanding_subgroups: 0, waiters: 0,
        };
        match limiter.acquire(event, first.received_at + timeout).await {
            Some(permit) => Ok(Some(permit)),
            None => {
                Self::record_delivery_timeout(state, mlog, header, first, timeout, false);
                Err(())
            }
        }
    }

    /// Next object the delivery filter allows, or `Ok(None)` at ordinary
    /// end-of-subgroup. Reader errors are classified here, at the boundary
    /// where the subgroup's own state is observed.
    async fn next_allowed_object(
        subgroup_reader: &mut serve::SubgroupReader,
        delivery_filter: DeliveryFilter,
    ) -> Result<Option<serve::SubgroupObjectReader>, SessionError> {
        while let Some(subgroup_object_reader) =
            subgroup_reader.next().await.map_err(subgroup_reader_error)?
        {
            if delivery_filter.allows(subgroup_reader.group_id, subgroup_object_reader.object_id) {
                return Ok(Some(subgroup_object_reader));
            }

            tracing::trace!(
                "[PUBLISHER] serve_subgroup: filtered object group_id={}, object_id={}",
                subgroup_reader.group_id,
                subgroup_object_reader.object_id
            );
        }

        Ok(None)
    }

    fn record_delivery_timeout(
        state: &State<ObjectForwarderState>,
        mlog: &Option<Arc<Mutex<mlog::MlogWriter>>>,
        header: &data::SubgroupHeader,
        object: &serve::SubgroupObjectReader,
        timeout: std::time::Duration,
        reset: bool,
    ) {
        crate::object_trace::emit(
            crate::object_trace::Boundary::ForwardTimeout,
            &object.info, header.track_alias,
        );
        if let Some(mut locked) = state.lock_mut() {
            locked.record_delivery_timeout(reset);
        }

        let age_ms = tokio::time::Instant::now()
            .saturating_duration_since(object.received_at)
            .as_millis();
        tracing::info!(
            track_alias = header.track_alias,
            group_id = header.group_id,
            subgroup_id = object.subgroup_id,
            object_id = object.object_id,
            timeout_ms = timeout.as_millis(),
            age_ms,
            reset_code = DELIVERY_TIMEOUT_RESET_CODE,
            stream_reset = reset,
            "delivery timeout"
        );

        if let Some(mlog) = mlog {
            if let Ok(mut guard) = mlog.lock() {
                let event = mlog::loglevel_event(
                    guard.elapsed_ms(),
                    mlog::LogLevel::Info,
                    format!(
                        "delivery_timeout: track_alias={} group_id={} subgroup_id={} object_id={} timeout_ms={} age_ms={} reset_code={} stream_reset={}",
                        header.track_alias,
                        header.group_id,
                        object.subgroup_id,
                        object.object_id,
                        timeout.as_millis(),
                        age_ms,
                        DELIVERY_TIMEOUT_RESET_CODE,
                        reset,
                    ),
                );
                let _ = guard.add_event(event);
            }
        }
    }

    async fn serve_subgroup_objects(
        header: data::SubgroupHeader,
        mut subgroup_reader: serve::SubgroupReader,
        first_object: serve::SubgroupObjectReader,
        output: &mut SubgroupOutput,
        state: State<ObjectForwarderState>,
        mlog: Option<Arc<Mutex<mlog::MlogWriter>>>,
        delivery_filter: DeliveryFilter,
        delivery_timeout: Option<std::time::Duration>,
        permit: &mut Option<super::handoff::Permit>,
        evidence: Option<&ForwardEvidence<'_>>,
    ) -> Result<(), SessionError> {
        let mut object_count = 0;
        let mut next_object = Some(first_object);
        let mut prefix_us = None;
        let mut first_priority = None;
        loop {
            let mut subgroup_object_reader = match next_object.take() {
                Some(reader) => reader,
                None => {
                    match Self::next_allowed_object(&mut subgroup_reader, delivery_filter).await? {
                        Some(reader) => reader,
                        None => break,
                    }
                }
            };

            let subgroup_object = data::SubgroupObjectExt {
                // TODO(itzmanish): compute real delta when the receive side uses object IDs
                // for ordering. Both sender and receiver must agree on the same prev tracking
                // semantics before this is meaningful.
                object_id_delta: 0,
                extension_headers: subgroup_object_reader.extension_headers.clone(), // Pass through extension headers
                payload_length: subgroup_object_reader.size,
                status: if subgroup_object_reader.size == 0 {
                    // Only set status if payload length is zero
                    Some(subgroup_object_reader.status)
                } else {
                    None
                },
            };

            tracing::trace!(
                "[PUBLISHER] serve_subgroup: sending object #{} - object_id={}, object_id_delta={}, payload_length={}, status={:?}, extension_headers={:?}",
                object_count + 1,
                subgroup_object_reader.object_id,
                subgroup_object.object_id_delta,
                subgroup_object.payload_length,
                subgroup_object.status,
                subgroup_object.extension_headers
            );

            let mut forward_trace = crate::object_trace::ForwardScope::new(
                &subgroup_object_reader.info, header.track_alias,
            );
            let deadline =
                delivery_timeout.map(|timeout| subgroup_object_reader.received_at + timeout);
            if object_count > 0 {
                // No ungated second charge on the diagnostic path.
                if evidence.is_some() {
                    let bypass = subgroup_reader.name.as_ref() == b"tick" && permit.is_none();
                    super::diagnostic::check_charge(bypass, object_count, subgroup_object_reader.size, None)?;
                }
                if let Some(held) = permit.as_mut() { held.charge(subgroup_object_reader.size as u64); }
            }
            let origin = subgroup_object_reader.stamp.map(|s| s.origin_us);
            let end_us = origin.zip(delivery_timeout).map(|(start, t)| start + t.as_micros() as u64);
            let write_started = evidence.map(|e| e.link.now());
            let mut written = None;
            let inject_reset = evidence.is_some_and(|e| e.inject_reset);
            let send_object = async {
                crate::object_trace::emit(
                    crate::object_trace::Boundary::ForwardStart,
                    &subgroup_object_reader.info, header.track_alias,
                );
                if object_count == 0 {
                    tracing::trace!(
                        "[PUBLISHER] serve_subgroup: sending header - track_alias={}, group_id={}, subgroup_id={:?}, priority={}, header_type={:?}",
                        header.track_alias,
                        header.group_id,
                        header.subgroup_id,
                        header.publisher_priority,
                        header.header_type
                    );
                    if let (Some(ForwardEvidence { link, .. }), SubgroupOutput::Native(stream)) = (evidence, &mut *output) {
                        // No earlier enqueue on this stream, including the WT prefix.
                        first_priority = Some(stream.priority().map_err(|_| SessionError::Internal)?);
                        prefix_us = Some(link.now());
                        stream.write_all(&diagnostic_prefix()).await.map_err(|_| SessionError::Internal)?;
                    }
                    output.encode(&header).await?;

                    if let Some(ref mlog) = mlog {
                        if let Ok(mut mlog_guard) = mlog.lock() {
                            let time = mlog_guard.elapsed_ms();
                            let stream_id = 0;
                            let event = mlog::subgroup_header_created(time, stream_id, &header);
                            let _ = mlog_guard.add_event(event);
                        }
                    }
                }

                output.encode(&subgroup_object).await?;

                if let Some(ref mlog) = mlog {
                    if let Ok(mut mlog_guard) = mlog.lock() {
                        let time = mlog_guard.elapsed_ms();
                        let stream_id = 0;
                        let event = mlog::subgroup_object_ext_created(
                            time,
                            stream_id,
                            subgroup_reader.group_id,
                            subgroup_reader.subgroup_id,
                            subgroup_object_reader.object_id,
                            &subgroup_object,
                        );
                        let _ = mlog_guard.add_event(event);
                    }
                }

                let mut chunks_sent = 0;
                let mut bytes_sent = 0;
                // Object reader errors are classified at this boundary: an
                // aborted object is a fault, never a track-level Cancel.
                while let Some(chunk) = subgroup_object_reader
                    .read()
                    .await
                    .map_err(subgroup_reader_error)?
                {
                    tracing::trace!(
                        "[PUBLISHER] serve_subgroup: sending payload chunk #{} for object #{} ({} bytes)",
                        chunks_sent + 1,
                        object_count + 1,
                        chunk.len()
                    );
                    if inject_reset && bytes_sent == 0 {
                        output.write(&chunk[..(chunk.len() / 2).max(1)]).await?;
                        // Let the next hop publish a partial reader before resetting.
                        tokio::time::sleep(std::time::Duration::from_millis(15)).await;
                        return Err(SessionError::Serve(ServeError::Closed(2)));
                    }
                    output.write(&chunk).await?;
                    written = evidence.map(|e| e.link.now());
                    bytes_sent += chunk.len();
                    chunks_sent += 1;
                    // Diagnostic handoff ends at the last promised payload byte.
                    // The writer may remain alive well beyond this deadline.
                    if evidence.is_some() && bytes_sent == subgroup_object.payload_length {
                        break;
                    }
                }

                Ok::<(usize, usize), SessionError>((bytes_sent, chunks_sent))
            };

            let sent = match deadline {
                Some(end) => tokio::time::timeout_at(end, send_object).await.ok(),
                None => Some(send_object.await),
            };
            // timeout_at polls a ready future first. Preserve ready errors even
            // when observed late, and judge success by the sampled handoff.
            let partial = matches!(sent, Some(Err(SessionError::Serve(ServeError::Closed(2)))))
                && evidence.is_some() && subgroup_reader.name.as_ref() != b"tick";
            let sent = match sent {
                Some(Err(_)) if partial => None,
                Some(Err(err)) => return Err(err),
                Some(Ok(_)) if written.zip(end_us).is_some_and(|(at, end)| at >= end) => None,
                Some(Ok(counts)) => Some(counts),
                None => None,
            };
            let Some((bytes_sent, chunks_sent)) = sent else {
                let reset = output.reset(DELIVERY_TIMEOUT_RESET_CODE);
                if let Some(mut held) = permit.take() { held.release("reset"); }
                if let Some(timeout) = delivery_timeout.filter(|_| !partial) {
                    Self::record_delivery_timeout(&state, &mlog, &header, &subgroup_object_reader, timeout, reset);
                }
                if let Some(ForwardEvidence { link, row:template, .. }) = evidence {
                    let mut row = template.clone();
                    row["kind"] = serde_json::json!(if partial { "partial_reset" } else { "late_write" });
                    row["reset"] = serde_json::json!(reset);
                    row["injected"] = serde_json::json!(inject_reset);
                    row["last_chunk_us"] = serde_json::json!(written);
                    row["write_started_us"] = serde_json::json!(write_started);
                    link.record(row);
                }
                forward_trace.disarm();
                // Only this visual subgroup ends. Do not cancel sibling groups.
                return Ok(());
            };
            if let Some(ForwardEvidence { link, row:template, .. }) = evidence {
                // Observe termination separately, still propagating reader faults.
                if bytes_sent != subgroup_object.payload_length
                    || subgroup_object_reader.read().await.map_err(subgroup_reader_error)?.is_some() {
                    return Err(SessionError::WrongSize);
                }
                let mut row = template.clone();
                row["object"] = serde_json::json!(subgroup_object_reader.object_id);
                row["origin_us"] = serde_json::json!(origin);
                row["write_started_us"] = serde_json::json!(write_started);
                row["written_us"] = serde_json::json!(written);
                row["prefix_us"] = serde_json::json!(prefix_us);
                row["first_priority"] = serde_json::json!(first_priority);
                row["bytes"] = serde_json::json!(bytes_sent);
                row["visual_charge"] = serde_json::json!(permit.as_ref().map_or(0, |p| p.admission().1));
                if let SubgroupOutput::Native(stream) = output {
                    row["priority"] = serde_json::json!(stream.priority().map_err(|_| SessionError::Internal)?);
                }
                link.record(row);
            }
            crate::object_trace::emit(
                crate::object_trace::Boundary::ForwardAccepted,
                &subgroup_object_reader.info, header.track_alias,
            );
            forward_trace.disarm();

            state
                .lock_mut()
                .ok_or_else(|| forwarder_state_vanished(&state))?
                .update_largest_location(
                    subgroup_reader.group_id,
                    subgroup_object_reader.object_id,
                )?;

            // Instrumentation only (see crate::accept_trace). The payload write
            // loop above awaits QUIC flow control, so this is the last point in
            // this crate that is still subject to send backpressure.
            //
            // This is a transport-accept time, NOT an on-the-wire time: the
            // QUIC stack has accepted the bytes, it has not necessarily sent
            // them and has certainly not had them acknowledged. Under
            // congestion, flow-control credit runs out and this tracks
            // backpressure well; outside congestion it is close to a pure
            // application handoff time.
            //
            // Must not block: when no observer is installed this is one
            // OnceLock load.
            if let Some(obs) = crate::accept_trace::observer() {
                obs.on_object_accepted(&crate::accept_trace::ObjectAccepted {
                    track_name: &subgroup_reader.name.to_string_lossy(),
                    track_alias: header.track_alias,
                    group_id: subgroup_reader.group_id,
                    subgroup_id: subgroup_reader.subgroup_id,
                    object_id: subgroup_object_reader.object_id,
                    payload_bytes: bytes_sent,
                });
            }

            tracing::trace!(
                "[PUBLISHER] serve_subgroup: completed object #{} ({} chunks, {} bytes total)",
                object_count + 1,
                chunks_sent,
                bytes_sent
            );
            object_count += 1;
        }

        tracing::trace!(
            "[PUBLISHER] serve_subgroup: completed subgroup (group_id={}, subgroup_id={:?}, {} objects sent)",
            subgroup_reader.group_id,
            subgroup_reader.subgroup_id,
            object_count
        );

        Ok(())
    }

    #[cfg(test)]
    async fn serve_subgroup_to_buffer(
        header: data::SubgroupHeader,
        mut subgroup_reader: serve::SubgroupReader,
        state: State<ObjectForwarderState>,
        delivery_filter: DeliveryFilter,
        delivery_timeout: Option<std::time::Duration>,
    ) -> Result<bytes::BytesMut, SessionError> {
        let Some(first_object) =
            Self::next_allowed_object(&mut subgroup_reader, delivery_filter).await?
        else {
            return Ok(bytes::BytesMut::new());
        };

        state
            .lock_mut()
            .ok_or_else(|| forwarder_state_vanished(&state))?
            .record_stream_opened();

        let mut output = SubgroupOutput::Buffer(bytes::BytesMut::new());
        Self::serve_subgroup_objects(
            header,
            subgroup_reader,
            first_object,
            &mut output,
            state,
            None,
            delivery_filter,
            delivery_timeout,
            &mut None,
            None,
        )
        .await?;

        Ok(output.into_buffer())
    }

    async fn serve_datagrams(
        &mut self,
        mut datagrams: serve::DatagramsReader,
        delivery_filter: DeliveryFilter,
    ) -> Result<(), SessionError> {
        tracing::debug!("[PUBLISHER] serve_datagrams: starting");

        let mut datagram_count = 0;
        while let Some(datagram) = datagrams.read().await? {
            if !delivery_filter.allows(datagram.group_id, datagram.object_id) {
                tracing::trace!(
                    "[PUBLISHER] serve_datagrams: filtered datagram group_id={}, object_id={}",
                    datagram.group_id,
                    datagram.object_id
                );
                continue;
            }

            // Determine datagram type based on extension headers presence
            let has_extension_headers = !datagram.extension_headers.is_empty();
            let datagram_type = if has_extension_headers {
                data::DatagramType::ObjectIdPayloadExt
            } else {
                data::DatagramType::ObjectIdPayload
            };

            let encoded_datagram = data::Datagram {
                datagram_type,
                track_alias: self.track_alias,
                group_id: datagram.group_id,
                object_id: Some(datagram.object_id),
                publisher_priority: datagram.priority,
                extension_headers: if has_extension_headers {
                    Some(datagram.extension_headers.clone())
                } else {
                    None
                },
                status: None,
                payload: Some(datagram.payload),
            };

            let payload_len = encoded_datagram
                .payload
                .as_ref()
                .map(|p| p.len())
                .unwrap_or(0);
            let mut buffer = bytes::BytesMut::with_capacity(payload_len + 100);
            encoded_datagram.encode(&mut buffer)?;

            tracing::trace!(
                "[PUBLISHER] serve_datagrams: sending datagram #{} - track_alias={}, group_id={}, object_id={}, priority={}, payload_len={}, extension_headers={:?}, total_encoded_len={}",
                datagram_count + 1,
                encoded_datagram.track_alias,
                encoded_datagram.group_id,
                encoded_datagram.object_id.unwrap(),
                encoded_datagram.publisher_priority,
                payload_len,
                encoded_datagram.extension_headers,
                buffer.len()
            );

            // Create mlog event for datagram created
            if let Some(ref mlog) = self.mlog {
                if let Ok(mut mlog_guard) = mlog.lock() {
                    let time = mlog_guard.elapsed_ms();
                    let stream_id = 0; // TODO: Placeholder, need actual QUIC stream ID
                    let _ = mlog_guard.add_event(mlog::object_datagram_created(
                        time,
                        stream_id,
                        &encoded_datagram,
                    ));
                }
            }

            self.publisher.send_datagram(buffer.into()).await?;

            self.state
                .lock_mut()
                .ok_or_else(|| forwarder_state_vanished(&self.state))?
                .update_largest_location(
                    encoded_datagram.group_id,
                    encoded_datagram.object_id.unwrap(),
                )?;

            datagram_count += 1;
        }

        tracing::trace!(
            "[PUBLISHER] serve_datagrams: completed ({} datagrams sent)",
            datagram_count
        );

        Ok(())
    }
}

pub(super) struct ObjectForwarderRecv {
    state: State<ObjectForwarderState>,
}

impl ObjectForwarderRecv {
    pub fn recv_unsubscribe(&mut self) -> Result<(), ServeError> {
        let state = self.state.lock();
        state.closed.clone()?;

        if let Some(mut state) = state.into_mut() {
            state.unsubscribed = true;
            state.closed = Err(ServeError::Cancel);
        }

        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    #[ignore = "run via a5_harness/probe_native.py with fresh loopback TLS and assigned ports"]
    async fn diagnostic_native_terminal_and_first_enqueue() {
        use moq_native_ietf::{quic, tls};
        use std::{env, net::{Ipv4Addr, SocketAddr}, path::PathBuf};
        tokio::time::timeout(std::time::Duration::from_secs(10), async {
            let addr = |name| SocketAddr::from((Ipv4Addr::LOCALHOST,
                env::var(name).unwrap().parse::<std::num::NonZeroU16>().unwrap().get()));
            let listener = addr("A5_LISTENER");
            let cert = PathBuf::from(env::var("A5_CERT").unwrap());
            let server_tls = tls::Args {
                cert: vec![cert.clone()], root: vec![cert.clone()],
                key: vec![env::var("A5_DISPOSABLE_FD").unwrap().into()], ..Default::default()
            }.load().unwrap();
            let client_tls = tls::Args { root:vec![cert], ..Default::default() }.load().unwrap();
            let mut server = quic::Endpoint::new(quic::Config::new(listener, None, server_tls).unwrap())
                .unwrap().server.unwrap();
            let endpoint = quic::Endpoint::new(quic::Config::new(addr("A5_CLIENT"), None, client_tls)
                .unwrap()).unwrap();
            let url = url::Url::parse(&format!("https://{listener}/")).unwrap();
            let (client, peer) = tokio::join!(
                endpoint.client.connect_native(&url, Some(listener)), server.accept_native());
            let (client, _, _) = client.unwrap();
            let (peer, _, _) = peer.unwrap();
            let mut tick = raw::Connection::open_uni(&client).await.unwrap();
            install_priority(&tick, 255).unwrap();
            tick.write_all(&diagnostic_prefix()).await.unwrap();
            tick.write_all(b"T").await.unwrap();
            let mut ticks = peer.accept_uni().await.unwrap();
            ticks.read_exact(&mut [0]).await.unwrap();
            for expected in [Some(0), Some(proto::error_to_http3(2)), None] {
                let mut visual = raw::Connection::open_uni(&client).await.unwrap();
                // On the current-thread runtime these small writes complete without
                // yielding to the driver. Keep the established tick pending first.
                assert!(matches!(futures::poll!(Box::pin(tick.write_all(b"T"))), std::task::Poll::Ready(Ok(()))));
                assert!(install_priority(&visual, 254).unwrap() < tick.priority().unwrap());
                visual.write_all(&diagnostic_prefix()).await.unwrap();
                visual.write_all(b"picture").await.unwrap();
                assert_eq!(visual.priority().unwrap(), 254);
                ticks.read_exact(&mut [0]).await.unwrap();
                let mut input = peer.accept_uni().await.unwrap();
                assert_eq!(input.quic_id(), visual.id());
                let mut data = [0; 7];
                input.read_exact(&mut data).await.unwrap();
                assert_eq!(&data, b"picture");
                if let Some(code) = expected {
                    if code != 0 { input.stop(2).unwrap(); }
                    // Unfinished reader drop generates raw STOP_SENDING(0).
                    drop(input);
                    assert_eq!(visual.stopped().await.unwrap().unwrap().into_inner(), code);
                }
                let actual = finish_native(&mut visual).await;
                println!("first tick=255 visual=254, after last byte {actual:?}");
                assert_eq!(actual, (if expected.is_some() { "stopped" } else { "acked" }, expected));
            }
            assert_eq!(finish_native(&mut tick).await, ("acked", None));
        }).await.expect("native terminal probe timed out");
    }

    #[test]
    fn subscribed_state_counts_opened_streams() {
        let mut state = ObjectForwarderState::default();
        assert_eq!(state.stream_count, 0);

        state.record_stream_opened();
        assert_eq!(state.stream_count, 1);

        state.record_stream_opened();
        assert_eq!(state.stream_count, 2);
    }

    #[test]
    fn recv_unsubscribe_marks_unsubscribed_and_closes() {
        let state = State::<ObjectForwarderState>::default();
        let (_send, recv_state) = state.split();
        let mut recv = ObjectForwarderRecv { state: recv_state };

        assert!(!recv.state.lock().unsubscribed);

        recv.recv_unsubscribe().unwrap();

        let locked = recv.state.lock();
        assert!(locked.unsubscribed);
        assert!(matches!(locked.closed, Err(ServeError::Cancel)));
    }

    #[tokio::test]
    async fn subgroup_failure_after_track_end_reaches_parent_and_cancels_siblings() {
        use crate::coding::TrackNamespace;
        use bytes::Bytes;
        for cause in [ServeError::Cancel, ServeError::Size, ServeError::Done] {
            let (writer, reader) = serve::Track::new(
                TrackNamespace::from_utf8_path("test"), "video").produce();
            let mut groups = writer.subgroups().unwrap();
            let mut failed = groups.append(1).unwrap();
            let mut object = failed.create(5, None).unwrap();
            object.write(Bytes::from_static(b"hi")).unwrap();
            let mut pending = groups.append(1).unwrap();
            let pending_object = pending.create(5, None).unwrap();
            drop(failed);
            drop(pending);
            drop(groups); // producer FIN before the residual object fails
            let TrackReaderMode::Subgroups(subgroups) = reader.mode().await.unwrap() else {
                panic!("subgroups expected");
            };
            let state = State::<ObjectForwarderState>::default();
            let forward = ObjectForwarder::forward_subgroups(
                subgroups, std::future::ready(Ok(())), |subgroup| {
                    let header = data::SubgroupHeader {
                        header_type: data::StreamHeaderType::SubgroupIdExt,
                        track_alias: 42, group_id: subgroup.group_id,
                        subgroup_id: Some(subgroup.subgroup_id),
                        publisher_priority: subgroup.priority,
                    };
                    let state = state.clone();
                    async move {
                        ObjectForwarder::serve_subgroup_to_buffer(header, subgroup, state,
                            DeliveryFilter { forward: true, start_location: None, end_group_id: None },
                            None).await.map(|_| ())
                    }
                });
            tokio::pin!(forward);
            // Poll the actual reader/writer path until blocked on payload.
            assert!(futures::poll!(&mut forward).is_pending());
            let aborted_with_cancel = cause == ServeError::Cancel;
            object.abort(cause).unwrap();
            let result = tokio::time::timeout(std::time::Duration::from_secs(1), forward)
                .await.expect("failure must not wait for the unfinished sibling");
            assert!(result.is_err(), "residual object error was swallowed");
            assert!(!matches!(result, Err(SessionError::Serve(ServeError::Done))));
            // An aborted object must never look like a peer UNSUBSCRIBE.
            assert!(!matches!(result, Err(SessionError::Serve(ServeError::Cancel))));
            if aborted_with_cancel {
                // `internal_ctx` keeps the context in the log only; the typed
                // variant is what separates it from a track-level Cancel.
                assert!(
                    matches!(&result, Err(SessionError::Serve(
                        ServeError::InternalWithId(_, _) | ServeError::Internal(_)))),
                    "unexpected mapping for subgroup-internal Cancel: {result:?}"
                );
            }
            drop(pending_object);
        }
    }

    #[tokio::test]
    async fn parent_forwarder_accepts_normal_end_and_delivery_timeout_drop() {
        use crate::coding::TrackNamespace;
        for timeout_drop in [false, true] {
            let (writer, reader) = serve::Track::new(
                TrackNamespace::from_utf8_path("test"), "video").produce();
            let mut groups = writer.subgroups().unwrap();
            let mut group = groups.append(1).unwrap();
            let held_object = if timeout_drop {
                Some(group.create(5, None).unwrap())
            } else {
                group.write(bytes::Bytes::from_static(b"hello")).unwrap();
                None
            };
            drop(group);
            drop(groups);
            let TrackReaderMode::Subgroups(subgroups) = reader.mode().await.unwrap() else {
                panic!("subgroups expected");
            };
            let state = State::<ObjectForwarderState>::default();
            let result = ObjectForwarder::forward_subgroups(subgroups,
                std::future::pending(), |subgroup| {
                    let header = data::SubgroupHeader {
                        header_type: data::StreamHeaderType::SubgroupIdExt,
                        track_alias: 42, group_id: subgroup.group_id,
                        subgroup_id: Some(subgroup.subgroup_id), publisher_priority: subgroup.priority,
                    };
                    let state = state.clone();
                    async move {
                        ObjectForwarder::serve_subgroup_to_buffer(header, subgroup, state,
                            DeliveryFilter { forward: true, start_location: None, end_group_id: None },
                            Some(std::time::Duration::from_millis(1))).await.map(|_| ())
                    }
                });
            tokio::time::timeout(std::time::Duration::from_secs(1), result).await.unwrap().unwrap();
            assert_eq!(state.lock().delivery_timeouts, u64::from(timeout_drop));
            drop(held_object);
        }
    }

    #[tokio::test]
    async fn remote_cancel_during_subgroup_drain_is_not_hidden_by_track_fin() {
        use crate::coding::TrackNamespace;
        let (writer, reader) = serve::Track::new(
            TrackNamespace::from_utf8_path("test"), "video").produce();
        let mut groups = writer.subgroups().unwrap();
        let _group = groups.append(1).unwrap();
        drop(groups);
        let TrackReaderMode::Subgroups(subgroups) = reader.mode().await.unwrap() else {
            panic!("subgroups expected");
        };
        let (tx, rx) = tokio::sync::oneshot::channel();
        let forward = ObjectForwarder::forward_subgroups(subgroups,
            async { rx.await.unwrap() }, |_| std::future::pending());
        tokio::pin!(forward);
        assert!(futures::poll!(&mut forward).is_pending());
        tx.send(Err(ServeError::Cancel)).unwrap();
        assert!(matches!(forward.await, Err(SessionError::Serve(ServeError::Cancel))));
    }

    /// One subgroup whose single 5-byte object has only "he" written, forwarded
    /// by the real `forward_subgroups` + `serve_subgroup_objects` into buffers.
    /// Returns the forward future, the still-open object writer (and its
    /// subgroup writer), the track's subgroups writer, and the captured output.
    #[allow(clippy::type_complexity)]
    fn in_flight_subgroup_forward() -> (
        std::pin::Pin<Box<dyn std::future::Future<Output = Result<(), SessionError>>>>,
        serve::SubgroupObjectWriter,
        serve::SubgroupWriter,
        serve::SubgroupsWriter,
        Arc<Mutex<Vec<bytes::BytesMut>>>,
    ) {
        use crate::coding::TrackNamespace;
        let (writer, reader) = serve::Track::new(
            TrackNamespace::from_utf8_path("test"), "pc").produce();
        let mut groups = writer.subgroups().unwrap();
        let mut subgroup = groups.append(1).unwrap();
        let mut object = subgroup.create(5, None).unwrap();
        object.write(bytes::Bytes::from_static(b"he")).unwrap();
        let output = Arc::new(Mutex::new(Vec::new()));
        let sink = output.clone();
        let forward = Box::pin(async move {
            let TrackReaderMode::Subgroups(subgroups) = reader.mode().await? else {
                panic!("subgroups expected");
            };
            let state = State::<ObjectForwarderState>::default();
            ObjectForwarder::forward_subgroups(subgroups, std::future::pending(), |subgroup| {
                let header = data::SubgroupHeader {
                    header_type: data::StreamHeaderType::SubgroupIdExt,
                    track_alias: 42, group_id: subgroup.group_id,
                    subgroup_id: Some(subgroup.subgroup_id),
                    publisher_priority: subgroup.priority,
                };
                let state = state.clone();
                let sink = sink.clone();
                async move {
                    let buffer = ObjectForwarder::serve_subgroup_to_buffer(header, subgroup,
                        state, DeliveryFilter { forward: true, start_location: None,
                                                end_group_id: None },
                        None).await?;
                    sink.lock().unwrap().push(buffer);
                    Ok::<(), SessionError>(())
                }
            }).await
        });
        (forward, object, subgroup, groups, output)
    }

    /// Relay end-of-run race (exp2 tier-4 diagnostic 2026-10-02, relay P1):
    /// the upstream PUBLISH_DONE(TrackEnded) closes the relay's local track
    /// with `Done` (`Subscribe::error(Done)` -> `SubgroupsWriter::close(Done)`)
    /// while the tail of the last object is still arriving. That is the normal
    /// end of the track producer: the in-flight child keeps its own subgroup
    /// and object readers and must forward the complete object. Cancelling it
    /// would drop its stream, which quinn FINs, and the downstream subscriber
    /// reads a truncated object as `wrong size`.
    #[tokio::test]
    async fn producer_done_close_drains_the_in_flight_subgroup() {
        use bytes::{Buf, Bytes};

        use crate::coding::Decode;

        let (mut forward, mut object, subgroup, groups, output) = in_flight_subgroup_forward();
        assert!(futures::poll!(&mut forward).is_pending());
        groups.close(ServeError::Done).unwrap();
        assert!(futures::poll!(&mut forward).is_pending(),
            "a Done-closed track producer must not cancel the in-flight subgroup");
        object.write(Bytes::from_static(b"llo")).unwrap();
        drop(object);
        drop(subgroup);
        tokio::time::timeout(std::time::Duration::from_secs(1), forward)
            .await.expect("drained forward must finish").unwrap();
        let buffers = output.lock().unwrap();
        assert_eq!(buffers.len(), 1);
        let mut buf = buffers[0].clone().freeze();
        let header_type = data::StreamHeaderType::decode(&mut buf).unwrap();
        let _ = data::SubgroupHeader::decode(header_type, &mut buf).unwrap();
        let object = data::SubgroupObjectExt::decode(&mut buf).unwrap();
        assert_eq!(object.payload_length, 5);
        assert_eq!(&buf.copy_to_bytes(object.payload_length)[..], b"hello");
        assert!(!buf.has_remaining());
    }

    /// Only `Done` is the producer's normal end. Any other terminal on the
    /// track (an upstream REQUEST_ERROR / PUBLISH_DONE error code, e.g. the
    /// S3 run-ended code the relay passes through) still fails the forward
    /// at once, exactly as before.
    #[tokio::test]
    async fn producer_error_close_still_fails_the_forward() {
        let (mut forward, object, subgroup, groups, _output) = in_flight_subgroup_forward();
        assert!(futures::poll!(&mut forward).is_pending());
        groups.close(ServeError::Closed(21315)).unwrap();
        let result = tokio::time::timeout(std::time::Duration::from_secs(1), forward)
            .await.expect("an error close must not wait for the child");
        assert!(matches!(result, Err(SessionError::Serve(ServeError::Closed(21315)))),
            "unexpected result {result:?}");
        drop((object, subgroup));
    }

    /// After a `Done` close the in-flight child's own failure is still a
    /// fault: an aborted object, or an object writer that vanishes before its
    /// declared size (upstream stream cut), fails the forward instead of
    /// hanging or passing.
    #[tokio::test]
    async fn child_failure_after_producer_done_close_still_fails_the_forward() {
        for abort in [Some(ServeError::Cancel), Some(ServeError::Size), None] {
            let (mut forward, object, subgroup, groups, _output) =
                in_flight_subgroup_forward();
            assert!(futures::poll!(&mut forward).is_pending());
            groups.close(ServeError::Done).unwrap();
            assert!(futures::poll!(&mut forward).is_pending());
            match abort.clone() {
                Some(cause) => object.abort(cause).unwrap(),
                None => drop(object), // remain > 0: SubgroupObjectWriter::drop -> Size
            }
            let result = tokio::time::timeout(std::time::Duration::from_secs(1), forward)
                .await.expect("child failure must reach the parent");
            assert!(result.is_err(), "child failure after Done was swallowed ({abort:?})");
            assert!(!matches!(result, Err(SessionError::Serve(ServeError::Done))));
            assert!(!matches!(result, Err(SessionError::Serve(ServeError::Cancel))));
            drop(subgroup);
        }
    }

    #[tokio::test]
    async fn object_forwarder_forwards_subgroup_object_to_output() {
        use bytes::{Buf, Bytes};

        use crate::{coding::Decode, coding::TrackNamespace};

        let (track_writer, track_reader) =
            serve::Track::new(TrackNamespace::from_utf8_path("test"), "video").produce();
        let mut subgroups_writer = track_writer.subgroups().unwrap();
        let mut subgroup_writer = subgroups_writer
            .create(serve::Subgroup {
                group_id: 7,
                subgroup_id: 2,
                priority: 9,
            })
            .unwrap();
        subgroup_writer.write(Bytes::from_static(b"hello")).unwrap();
        drop(subgroup_writer);
        drop(subgroups_writer);

        let mut subgroups = match track_reader.mode().await.unwrap() {
            TrackReaderMode::Subgroups(subgroups) => subgroups,
            _ => panic!("expected subgroups mode"),
        };
        let subgroup = subgroups
            .next()
            .await
            .unwrap()
            .expect("subgroup should be available");
        let state = State::<ObjectForwarderState>::default();
        let header = data::SubgroupHeader {
            header_type: data::StreamHeaderType::SubgroupIdExt,
            track_alias: 42,
            group_id: subgroup.group_id,
            subgroup_id: Some(subgroup.subgroup_id),
            publisher_priority: subgroup.priority,
        };

        let output = ObjectForwarder::serve_subgroup_to_buffer(
            header.clone(),
            subgroup,
            state.clone(),
            DeliveryFilter {
                forward: true,
                start_location: None,
                end_group_id: None,
            },
            None,
        )
        .await
        .unwrap();

        assert_eq!(state.lock().stream_count, 1);

        let mut output = output.freeze();
        let header_type = data::StreamHeaderType::decode(&mut output).unwrap();
        let decoded_header = data::SubgroupHeader::decode(header_type, &mut output).unwrap();
        assert_eq!(decoded_header, header);

        let object = data::SubgroupObjectExt::decode(&mut output).unwrap();
        assert_eq!(object.object_id_delta, 0);
        assert!(object.extension_headers.is_empty());
        assert_eq!(object.payload_length, 5);
        assert_eq!(object.status, None);

        let payload = output.copy_to_bytes(object.payload_length);
        assert_eq!(&payload[..], b"hello");
        assert!(!output.has_remaining());
    }

    #[tokio::test]
    async fn delivery_timeout_stops_one_subgroup_without_reopening_it() {
        use crate::coding::TrackNamespace;

        let (track_writer, track_reader) =
            serve::Track::new(TrackNamespace::from_utf8_path("test"), "video").produce();
        let mut subgroups_writer = track_writer.subgroups().unwrap();
        let mut subgroup_writer = subgroups_writer
            .create(serve::Subgroup {
                group_id: 11,
                subgroup_id: 0,
                priority: 1,
            })
            .unwrap();
        // Keep an incomplete object open. The forwarder can encode its header
        // but blocks waiting for payload until the hop-local timeout fires.
        let _object_writer = subgroup_writer.create(5, None).unwrap();

        let mut subgroups = match track_reader.mode().await.unwrap() {
            TrackReaderMode::Subgroups(subgroups) => subgroups,
            _ => panic!("expected subgroups mode"),
        };
        let subgroup = subgroups
            .next()
            .await
            .unwrap()
            .expect("subgroup should be available");
        let state = State::<ObjectForwarderState>::default();
        let header = data::SubgroupHeader {
            header_type: data::StreamHeaderType::SubgroupIdExt,
            track_alias: 42,
            group_id: subgroup.group_id,
            subgroup_id: Some(subgroup.subgroup_id),
            publisher_priority: subgroup.priority,
        };

        let _ = ObjectForwarder::serve_subgroup_to_buffer(
            header,
            subgroup,
            state.clone(),
            DeliveryFilter {
                forward: true,
                start_location: None,
                end_group_id: None,
            },
            Some(std::time::Duration::from_millis(1)),
        )
        .await
        .unwrap();

        let state = state.lock();
        assert_eq!(state.delivery_timeouts, 1);
        // Buffer output has no QUIC stream to reset. Production stream output
        // records this as a reset and calls Writer::reset(0x2).
        assert_eq!(state.delivery_timeout_resets, 0);
        assert_eq!(state.stream_count, 1);
    }

    #[test]
    fn publish_done_code_maps_done_to_track_ended() {
        assert_eq!(
            Subscribed::publish_done_code(&ServeError::Done),
            message::PublishDoneCode::TrackEnded as u64
        );
    }

    #[test]
    fn publish_done_code_passes_through_closed_code() {
        assert_eq!(
            Subscribed::publish_done_code(&ServeError::Closed(0x12)),
            0x12
        );
    }

    #[test]
    fn publish_done_code_maps_other_errors_to_internal() {
        assert_eq!(
            Subscribed::publish_done_code(&ServeError::internal_ctx("test")),
            message::PublishDoneCode::InternalError as u64
        );
    }

    #[test]
    fn request_error_code_maps_rejection_reasons() {
        assert_eq!(
            Subscribed::request_error_code(&ServeError::NotFound),
            RequestErrorCode::DoesNotExist as u64
        );
        assert_eq!(
            Subscribed::request_error_code(&ServeError::Duplicate),
            RequestErrorCode::DuplicateSubscription as u64
        );
        assert_eq!(
            Subscribed::request_error_code(&ServeError::NotImplemented("fetch".to_string())),
            RequestErrorCode::NotSupported as u64
        );
        assert_eq!(
            Subscribed::request_error_code(&ServeError::Cancel),
            RequestErrorCode::Uninterested as u64
        );
        assert_eq!(
            Subscribed::request_error_code(&ServeError::Closed(0x42)),
            0x42
        );
    }

    #[test]
    fn expected_serve_shutdown_is_only_cancel_or_done() {
        assert!(Subscribed::is_expected_serve_shutdown(
            &SessionError::Serve(ServeError::Cancel)
        ));
        assert!(Subscribed::is_expected_serve_shutdown(
            &SessionError::Serve(ServeError::Done)
        ));
        assert!(!Subscribed::is_expected_serve_shutdown(
            &SessionError::Serve(ServeError::NotFound)
        ));
        assert!(!Subscribed::is_expected_serve_shutdown(
            &SessionError::Internal
        ));
    }
    #[tokio::test]
    async fn first_serve_error_is_preserved_over_a_racing_unsubscribe_cancel() {
        use crate::coding::TrackNamespace;
        use bytes::Bytes;
        // Real reader/forwarder path: a payload error (object aborted with
        // Size after producer FIN) ends forwarding first.
        let (writer, reader) = serve::Track::new(
            TrackNamespace::from_utf8_path("test"), "video").produce();
        let mut groups = writer.subgroups().unwrap();
        let mut group = groups.append(1).unwrap();
        let mut object = group.create(5, None).unwrap();
        object.write(Bytes::from_static(b"hi")).unwrap();
        drop(group);
        drop(groups);
        let TrackReaderMode::Subgroups(subgroups) = reader.mode().await.unwrap() else {
            panic!("subgroups expected");
        };
        let (send_state, recv_state) = State::<ObjectForwarderState>::default().split();
        let mut recv = ObjectForwarderRecv { state: recv_state };
        let forward = ObjectForwarder::forward_subgroups(
            subgroups, std::future::pending(), |subgroup| {
                let header = data::SubgroupHeader {
                    header_type: data::StreamHeaderType::SubgroupIdExt,
                    track_alias: 42, group_id: subgroup.group_id,
                    subgroup_id: Some(subgroup.subgroup_id),
                    publisher_priority: subgroup.priority,
                };
                let state = send_state.clone();
                async move {
                    ObjectForwarder::serve_subgroup_to_buffer(header, subgroup, state,
                        DeliveryFilter { forward: true, start_location: None, end_group_id: None },
                        None).await.map(|_| ())
                }
            });
        tokio::pin!(forward);
        assert!(futures::poll!(&mut forward).is_pending());
        object.abort(ServeError::Size).unwrap();
        let res = tokio::time::timeout(std::time::Duration::from_secs(1), forward)
            .await.expect("payload error must end forwarding");
        assert!(matches!(res, Err(SessionError::Serve(ServeError::Size))), "{res:?}");
        // UNSUBSCRIBE lands before the cleanup close: the stored Cancel must
        // not replace the payload error.
        recv.recv_unsubscribe().unwrap();
        let finished = finish_serve(&send_state, res);
        assert!(matches!(finished, Err(SessionError::Serve(ServeError::Size))), "{finished:?}");
        assert!(matches!(send_state.lock().closed, Err(ServeError::Cancel)));
        assert!(send_state.lock().unsubscribed);
    }

    #[test]
    fn finish_serve_stores_the_error_when_nothing_is_stored_and_keeps_it_when_the_watch_is_gone() {
        // Nothing stored: the error is stored and returned.
        let (send_state, recv_state) = State::<ObjectForwarderState>::default().split();
        let res = finish_serve(&send_state, Err(SessionError::Serve(ServeError::Size)));
        assert!(matches!(res, Err(SessionError::Serve(ServeError::Size))));
        assert!(matches!(send_state.lock().closed, Err(ServeError::Size)));
        // Success passes through untouched.
        assert!(finish_serve(&send_state, Ok(())).is_ok());
        drop(recv_state);
        // Watch peer gone (`close` would fail with Done): the first error is
        // still the one returned.
        let (send_state, recv_state) = State::<ObjectForwarderState>::default().split();
        drop(recv_state);
        let res = finish_serve(&send_state, Err(SessionError::Internal));
        assert!(matches!(res, Err(SessionError::Internal)), "{res:?}");
    }

    /// Helper for the race tests: one subgroup with a single complete object,
    /// producer FIN, returned in subgroups mode.
    async fn one_object_track() -> serve::SubgroupsReader {
        use crate::coding::TrackNamespace;
        let (writer, reader) = serve::Track::new(
            TrackNamespace::from_utf8_path("test"), "video").produce();
        let mut groups = writer.subgroups().unwrap();
        let mut group = groups.append(1).unwrap();
        group.write(bytes::Bytes::from_static(b"hello")).unwrap();
        drop(group);
        drop(groups);
        match reader.mode().await.unwrap() {
            TrackReaderMode::Subgroups(subgroups) => subgroups,
            _ => panic!("subgroups expected"),
        }
    }

    fn buffer_child(
        state: &State<ObjectForwarderState>,
    ) -> impl FnMut(serve::SubgroupReader) -> std::pin::Pin<Box<dyn std::future::Future<Output = Result<(), SessionError>> + Send>> + '_ {
        move |subgroup| {
            let header = data::SubgroupHeader {
                header_type: data::StreamHeaderType::SubgroupIdExt,
                track_alias: 42, group_id: subgroup.group_id,
                subgroup_id: Some(subgroup.subgroup_id),
                publisher_priority: subgroup.priority,
            };
            let state = state.clone();
            Box::pin(async move {
                ObjectForwarder::serve_subgroup_to_buffer(header, subgroup, state,
                    DeliveryFilter { forward: true, start_location: None, end_group_id: None },
                    None).await.map(|_| ())
            })
        }
    }

    #[tokio::test]
    async fn unsubscribe_then_dropped_recv_half_is_seen_by_a_child_as_track_level_cancel() {
        // Stage-9 race: UNSUBSCRIBE handling stores Cancel + unsubscribed and
        // drops the recv half BEFORE the child's record_stream_opened path
        // runs (its lock_mut() returns None). The child must resolve to the
        // peer's stored terminal, not to Done / the internal error.
        let mut subgroups = one_object_track().await;
        let subgroup = subgroups.next().await.unwrap().expect("subgroup");
        let (send_state, recv_state) = State::<ObjectForwarderState>::default().split();
        let mut recv = ObjectForwarderRecv { state: recv_state };
        recv.recv_unsubscribe().unwrap();
        drop(recv);
        assert!(send_state.lock_mut().is_none(), "recv half drop must vanish the state");
        assert!(send_state.lock().unsubscribed);
        assert!(matches!(stored_terminal(&send_state), Some(ServeError::Cancel)));
        assert!(matches!(forwarder_state_vanished(&send_state),
            SessionError::Serve(ServeError::Cancel)));

        let header = data::SubgroupHeader {
            header_type: data::StreamHeaderType::SubgroupIdExt,
            track_alias: 42, group_id: subgroup.group_id,
            subgroup_id: Some(subgroup.subgroup_id), publisher_priority: subgroup.priority,
        };
        let res = ObjectForwarder::serve_subgroup_to_buffer(header, subgroup, send_state.clone(),
            DeliveryFilter { forward: true, start_location: None, end_group_id: None }, None).await;
        assert!(matches!(res, Err(SessionError::Serve(ServeError::Cancel))), "{res:?}");
        assert_eq!(send_state.lock().stream_count, 0);

        // Same race through the parent with the `closed` arm still Pending
        // (it lost the poll order): the run must end RemoteClosed (Cancel).
        let subgroups = one_object_track().await;
        let res = tokio::time::timeout(std::time::Duration::from_secs(1),
            ObjectForwarder::forward_subgroups(subgroups, std::future::pending(),
                buffer_child(&send_state)))
            .await.expect("must not hang");
        assert!(matches!(res, Err(SessionError::Serve(ServeError::Cancel))), "{res:?}");

        // Any other stored terminal is surfaced as-is from the vanished site.
        let (send_state, recv_state) = State::<ObjectForwarderState>::default().split();
        close_forwarder_state(&send_state, ServeError::Closed(0x12)).unwrap();
        drop(recv_state);
        let subgroups = one_object_track().await;
        let res = ObjectForwarder::forward_subgroups(subgroups, std::future::pending(),
            buffer_child(&send_state)).await;
        assert!(matches!(res, Err(SessionError::Serve(ServeError::Closed(0x12)))), "{res:?}");
    }

    #[tokio::test]
    async fn pure_watch_loss_with_nothing_stored_is_a_fault_for_a_child() {
        // Recv half dropped without UNSUBSCRIBE: nothing stored, so the child
        // itself yields the internal error (no synthetic Done/Cancel).
        let mut subgroups = one_object_track().await;
        let subgroup = subgroups.next().await.unwrap().expect("subgroup");
        let (send_state, recv_state) = State::<ObjectForwarderState>::default().split();
        drop(recv_state);
        assert!(stored_terminal(&send_state).is_none());
        assert!(is_internal(&forwarder_state_vanished(&send_state)));
        let header = data::SubgroupHeader {
            header_type: data::StreamHeaderType::SubgroupIdExt,
            track_alias: 42, group_id: subgroup.group_id,
            subgroup_id: Some(subgroup.subgroup_id), publisher_priority: subgroup.priority,
        };
        let res = ObjectForwarder::serve_subgroup_to_buffer(header, subgroup, send_state.clone(),
            DeliveryFilter { forward: true, start_location: None, end_group_id: None }, None).await;
        assert!(matches!(&res, Err(e) if is_internal(e)), "{res:?}");
        assert_eq!(send_state.lock().stream_count, 0);

        // Through the parent loop it stays the same fault (no mapping there).
        let subgroups = one_object_track().await;
        let res = ObjectForwarder::forward_subgroups(subgroups, std::future::pending(),
            buffer_child(&send_state)).await;
        assert!(matches!(&res, Err(e) if is_internal(e)), "{res:?}");
    }

    /// Typed check: `internal_ctx` keeps its context in the log only; the
    /// `Internal`/`InternalWithId` variant is the contract.
    fn is_internal(err: &SessionError) -> bool {
        matches!(err, SessionError::Serve(
            ServeError::InternalWithId(_, _) | ServeError::Internal(_)))
    }

    #[tokio::test]
    async fn forward_subgroups_passes_child_errors_through_unchanged() {
        // The parent does no classification: whatever a child returns is the
        // result. Real children never yield a raw Done/Cancel except from the
        // vanished-state site (stored peer terminal), which is exactly the
        // value that must reach the caller unchanged.
        for (injected, expect) in [
            (ServeError::Size, ServeError::Size),
            (ServeError::Closed(0x12), ServeError::Closed(0x12)),
            (ServeError::Cancel, ServeError::Cancel),
            (ServeError::Done, ServeError::Done),
        ] {
            let subgroups = one_object_track().await;
            let injected = injected.clone();
            let res = ObjectForwarder::forward_subgroups(subgroups, std::future::pending(),
                move |_| std::future::ready(Err(SessionError::Serve(injected.clone())))).await;
            assert!(matches!(&res, Err(SessionError::Serve(e)) if *e == expect), "{res:?}");
        }
        let subgroups = one_object_track().await;
        let res = ObjectForwarder::forward_subgroups(subgroups, std::future::pending(),
            |_| std::future::ready(Err(SessionError::Serve(ServeError::internal_ctx("x"))))).await;
        assert!(matches!(&res, Err(e) if is_internal(e)), "{res:?}");
    }

    #[test]
    fn subgroup_reader_error_classifies_cancel_and_done_only() {
        assert!(is_internal(&subgroup_reader_error(ServeError::Cancel)));
        assert!(is_internal(&subgroup_reader_error(ServeError::Done)));
        assert!(matches!(subgroup_reader_error(ServeError::Size),
            SessionError::Serve(ServeError::Size)));
        let reset_code = u64::from(DELIVERY_TIMEOUT_RESET_CODE);
        assert!(matches!(subgroup_reader_error(ServeError::Closed(reset_code)),
            SessionError::Serve(ServeError::Closed(code)) if code == reset_code));
        assert!(matches!(subgroup_reader_error(ServeError::NotFound),
            SessionError::Serve(ServeError::NotFound)));
    }

    /// One subgroup whose single object still awaits payload (so a child
    /// blocks inside the object read), producer FIN. Returns the object
    /// writer to abort/drop and the reader in subgroups mode.
    async fn pending_object_track() -> (serve::SubgroupObjectWriter, serve::SubgroupsReader) {
        use crate::coding::TrackNamespace;
        let (writer, reader) = serve::Track::new(
            TrackNamespace::from_utf8_path("test"), "video").produce();
        let mut groups = writer.subgroups().unwrap();
        let mut group = groups.append(1).unwrap();
        let mut object = group.create(5, None).unwrap();
        object.write(bytes::Bytes::from_static(b"hi")).unwrap();
        drop(group);
        drop(groups);
        match reader.mode().await.unwrap() {
            TrackReaderMode::Subgroups(subgroups) => (object, subgroups),
            _ => panic!("subgroups expected"),
        }
    }

    #[tokio::test(start_paused = true)]
    async fn diagnostic_only_local_expiry_counts_as_timeout() {
        use std::time::Duration;
        for case in ["local", "upstream", "injected", "delayed_eof", "ready_error", "eof_error"] {
            let (mut writer, mut groups) = pending_object_track().await;
            let mut group = groups.next().await.unwrap().unwrap();
            let first = group.next().await.unwrap().unwrap();
            let header = data::SubgroupHeader { header_type: data::StreamHeaderType::SubgroupIdExt,
                track_alias: 42, group_id: group.group_id, subgroup_id: Some(group.subgroup_id),
                publisher_priority: group.priority };
            let state = State::<ObjectForwarderState>::default();
            let mut output = SubgroupOutput::Buffer(bytes::BytesMut::new());
            let link = super::super::diagnostic::Link::for_test();
            let evidence = ForwardEvidence { link: &link, row: serde_json::json!({}),
                inject_reset: case == "injected" };
            let mut permit = None;
            let budget = Duration::from_millis(50);
            let send = ObjectForwarder::serve_subgroup_objects(header, group, first, &mut output,
                state.clone(), None, DeliveryFilter { forward: true, start_location: None,
                    end_group_id: None }, Some(budget), &mut permit, Some(&evidence));
            tokio::pin!(send);
            assert!(futures::poll!(&mut send).is_pending());
            if matches!(case, "delayed_eof" | "eof_error") {
                writer.write(bytes::Bytes::from_static(b"llo")).unwrap();
                assert!(futures::poll!(&mut send).is_pending());
            }
            tokio::time::advance(budget * 2).await;
            match case {
                "ready_error" | "eof_error" => writer.abort(ServeError::Size).unwrap(),
                "upstream" => writer.abort(ServeError::Closed(2)).unwrap(),
                "delayed_eof" => drop(writer),
                _ => (),
            }
            let result = send.await;
            if matches!(case, "ready_error" | "eof_error") {
                assert!(matches!(result, Err(SessionError::Serve(ServeError::Size))), "{case}");
            } else {
                result.unwrap();
            }
            let counts = state.lock();
            assert_eq!(counts.delivery_timeouts, u64::from(case == "local"), "{case}");
            assert_eq!(counts.delivery_timeout_resets, 0); // Buffer has no native stream.
        }
    }

    #[tokio::test]
    async fn real_object_abort_with_stored_unsubscribe_cancel_is_still_a_fault() {
        // Regression (21st review P1): a genuine object abort observed by the
        // child's reader must stay a fault even when a peer UNSUBSCRIBE Cancel
        // is already stored -- with the forwarder state still alive, and with
        // the state vanished as well (recv half dropped) so the child holds
        // BOTH a stored Cancel and a vanished state when it resumes.
        for vanish_state_too in [false, true] {
            let (object, subgroups) = pending_object_track().await;
            let (send_state, recv_state) = State::<ObjectForwarderState>::default().split();
            let mut recv = ObjectForwarderRecv { state: recv_state };
            recv.recv_unsubscribe().unwrap();
            assert!(matches!(stored_terminal(&send_state), Some(ServeError::Cancel)));

            let forward = ObjectForwarder::forward_subgroups(subgroups, std::future::pending(),
                buffer_child(&send_state));
            tokio::pin!(forward);
            // Real child path: header/object encoded, blocked on payload.
            assert!(futures::poll!(&mut forward).is_pending());
            assert_eq!(send_state.lock().stream_count, 1);

            object.abort(ServeError::Cancel).unwrap();
            if vanish_state_too {
                drop(recv);
                assert!(send_state.lock_mut().is_none());
            }
            let res = tokio::time::timeout(std::time::Duration::from_secs(1), forward)
                .await.expect("abort must end forwarding");
            assert!(!matches!(res, Err(SessionError::Serve(ServeError::Cancel))),
                "object abort was normalized to a peer cancel (vanish={vanish_state_too}): {res:?}");
            assert!(matches!(&res, Err(e) if is_internal(e)),
                "object abort must be the typed internal error (vanish={vanish_state_too}): {res:?}");
            // finish_serve keeps the first observed error too.
            let finished = finish_serve(&send_state, res);
            assert!(matches!(&finished, Err(e) if is_internal(e)), "{finished:?}");
        }
    }

    #[tokio::test]
    async fn reader_done_cancel_and_size_with_nothing_stored_are_classified_at_source() {
        // Subgroup writer closed with Done/Cancel before its first object: the
        // child's `next()` yields it; classified as internal at that boundary.
        use crate::coding::TrackNamespace;
        for cause in [ServeError::Done, ServeError::Cancel] {
            let (writer, reader) = serve::Track::new(
                TrackNamespace::from_utf8_path("test"), "video").produce();
            let mut groups = writer.subgroups().unwrap();
            let group = groups.append(1).unwrap();
            drop(groups);
            let TrackReaderMode::Subgroups(subgroups) = reader.mode().await.unwrap() else {
                panic!("subgroups expected");
            };
            let state = State::<ObjectForwarderState>::default();
            let forward = ObjectForwarder::forward_subgroups(subgroups, std::future::pending(),
                buffer_child(&state));
            tokio::pin!(forward);
            assert!(futures::poll!(&mut forward).is_pending()); // waiting for an object
            group.close(cause.clone()).unwrap();
            let res = tokio::time::timeout(std::time::Duration::from_secs(1), forward)
                .await.expect("closed subgroup must end forwarding");
            assert!(matches!(&res, Err(e) if is_internal(e)),
                "subgroup close({cause:?}) must be a fault: {res:?}");
            assert_eq!(state.lock().stream_count, 0);
        }
        // Object writer dropped mid-object: the reader yields Size, which
        // passes through unchanged (not Done/Cancel, not internal).
        let (object, subgroups) = pending_object_track().await;
        let state = State::<ObjectForwarderState>::default();
        let forward = ObjectForwarder::forward_subgroups(subgroups, std::future::pending(),
            buffer_child(&state));
        tokio::pin!(forward);
        assert!(futures::poll!(&mut forward).is_pending());
        drop(object);
        let res = tokio::time::timeout(std::time::Duration::from_secs(1), forward)
            .await.expect("dropped object must end forwarding");
        assert!(matches!(res, Err(SessionError::Serve(ServeError::Size))), "{res:?}");
    }

    #[tokio::test]
    async fn unsubscribe_and_drop_after_the_real_closed_poll_reaches_the_child_as_cancel() {
        // Controlled reproduction of the stage-9 race with the REAL
        // `forwarder_closed` future (the one `ObjectForwarder::closed` uses):
        // the biased `closed` arm is polled Pending in the select iteration,
        // then the child is polled and -- inside that poll, i.e. before the
        // parent can re-poll `closed` -- UNSUBSCRIBE is stored and the recv
        // half dropped. The child then hits the vanished-state site and must
        // yield the stored track-level Cancel, which the parent passes through.
        let subgroups = one_object_track().await;
        let (send_state, recv_state) = State::<ObjectForwarderState>::default().split();
        let mut recv = Some(ObjectForwarderRecv { state: recv_state });
        let child_saw = std::sync::Arc::new(std::sync::Mutex::new(None));
        let child_state = send_state.clone();
        let saw = child_saw.clone();
        let forward = ObjectForwarder::forward_subgroups(subgroups, forwarder_closed(&send_state),
            move |subgroup| {
                let recv = recv.take();
                let state = child_state.clone();
                let saw = saw.clone();
                async move {
                    // First poll of the child: `closed` was already polled
                    // Pending in this iteration.
                    let mut recv = recv.expect("single subgroup");
                    recv.recv_unsubscribe().unwrap();
                    drop(recv);
                    assert!(state.lock_mut().is_none(), "state must have vanished");
                    let header = data::SubgroupHeader {
                        header_type: data::StreamHeaderType::SubgroupIdExt,
                        track_alias: 42, group_id: subgroup.group_id,
                        subgroup_id: Some(subgroup.subgroup_id),
                        publisher_priority: subgroup.priority,
                    };
                    let res = ObjectForwarder::serve_subgroup_to_buffer(header, subgroup, state,
                        DeliveryFilter { forward: true, start_location: None, end_group_id: None },
                        None).await.map(|_| ());
                    *saw.lock().unwrap() = Some(res.clone());
                    res
                }
            });
        tokio::pin!(forward);
        // Drive to completion by manual polling only: no runtime scheduling
        // decision can reorder the arms.
        let res = loop {
            match futures::poll!(&mut forward) {
                std::task::Poll::Ready(res) => break res,
                std::task::Poll::Pending => tokio::task::yield_now().await,
            }
        };
        let child_res = child_saw.lock().unwrap().take().expect("child must have run");
        assert!(matches!(child_res, Err(SessionError::Serve(ServeError::Cancel))),
            "child must observe the stored terminal at the vanished site: {child_res:?}");
        assert!(matches!(res, Err(SessionError::Serve(ServeError::Cancel))), "{res:?}");
        assert_eq!(send_state.lock().stream_count, 0, "record_stream_opened must not have run");
        // The real closed future would have returned the same terminal next.
        assert!(matches!(forwarder_closed(&send_state).await, Err(ServeError::Cancel)));

        // Other interleaving with the real closed future: the child is blocked
        // on payload when UNSUBSCRIBE lands; the biased `closed` arm wins the
        // next poll and cancels the child. Same track-level Cancel.
        let (object, subgroups) = pending_object_track().await;
        let (send_state, recv_state) = State::<ObjectForwarderState>::default().split();
        let mut recv = ObjectForwarderRecv { state: recv_state };
        let forward = ObjectForwarder::forward_subgroups(subgroups, forwarder_closed(&send_state),
            buffer_child(&send_state));
        tokio::pin!(forward);
        assert!(futures::poll!(&mut forward).is_pending());
        assert_eq!(send_state.lock().stream_count, 1);
        recv.recv_unsubscribe().unwrap();
        drop(recv);
        let res = tokio::time::timeout(std::time::Duration::from_secs(1), forward)
            .await.expect("stored Cancel must end forwarding");
        assert!(matches!(res, Err(SessionError::Serve(ServeError::Cancel))), "{res:?}");
        drop(object);
    }
    // Exercise the production gate + object writer + parent scheduler. Only
    // the QUIC sink/ack signal is substituted, allowing deterministic pressure.
    async fn gated_buffer_child(
        mut subgroup: serve::SubgroupReader, state: State<ObjectForwarderState>,
        limiter: Arc<super::super::handoff::Limiter>, timeout: Option<std::time::Duration>,
        admitted: tokio::sync::mpsc::UnboundedSender<(u64, tokio::sync::oneshot::Sender<()>)>,
    ) -> Result<(), SessionError> {
        let header = data::SubgroupHeader { header_type: data::StreamHeaderType::SubgroupIdExt,
            track_alias: 42, group_id: subgroup.group_id, subgroup_id: Some(subgroup.subgroup_id),
            publisher_priority: subgroup.priority };
        let filter = DeliveryFilter { forward: true, start_location: None, end_group_id: None };
        let first = ObjectForwarder::next_allowed_object(&mut subgroup, filter).await?.unwrap();
        let mut permit = match ObjectForwarder::handoff_gate(Some(&limiter), &header, &subgroup,
            &first, &state, &None, timeout).await { Ok(p) => p, Err(()) => return Ok(()) };
        state.lock_mut().unwrap().record_stream_opened();
        let group_id = subgroup.group_id;
        let mut output = SubgroupOutput::Buffer(bytes::BytesMut::new());
        ObjectForwarder::serve_subgroup_objects(header, subgroup, first, &mut output,
            state, None, filter, timeout, &mut permit, None).await?;
        let (tx,rx) = tokio::sync::oneshot::channel();
        admitted.send((group_id,tx)).unwrap();
        if let Some(mut held) = permit { let _ = rx.await; held.release("acked"); }
        Ok(())
    }
    async fn three_object_track() -> serve::SubgroupsReader {
        let (writer, reader) = serve::Track::new(crate::coding::TrackNamespace::from_utf8_path("test"), "pc").produce();
        let mut groups = writer.subgroups().unwrap();
        for _ in 0..3 { let mut group = groups.append(1).unwrap(); group.write(bytes::Bytes::from_static(b"hello")).unwrap(); }
        drop(groups);
        let TrackReaderMode::Subgroups(reader) = reader.mode().await.unwrap() else { panic!() }; reader
    }
    #[tokio::test(start_paused = true)]
    async fn handoff_forwarder_serializes_three_subgroups_both_orders() {
        use super::super::{handoff::Limiter,HandoffLimit,HandoffOrder};
        for order in [HandoffOrder::Fifo,HandoffOrder::NewestFirst] {
            let limiter = Limiter::new(HandoffLimit { max_outstanding_bytes: 5, order });
            let state = State::<ObjectForwarderState>::default();
            let (tx,mut rx) = tokio::sync::mpsc::unbounded_channel();
            let forward = ObjectForwarder::forward_subgroups(three_object_track().await, std::future::pending(),
                |subgroup| gated_buffer_child(subgroup,state.clone(),limiter.clone(),Some(std::time::Duration::from_secs(1)),tx.clone()));
            tokio::pin!(forward);
            let expected = if order == HandoffOrder::Fifo { [0,1,2] } else { [0,2,1] };
            for (index, group) in expected.into_iter().enumerate() {
                assert!(futures::poll!(&mut forward).is_pending());
                let (id,ack) = rx.try_recv().unwrap(); assert_eq!(id,group);
                assert!(rx.try_recv().is_err()); assert_eq!(state.lock().stream_count,index as u64+1);
                ack.send(()).unwrap();
            }
            forward.await.unwrap();
        }
    }
    #[tokio::test(start_paused = true)]
    async fn handoff_forwarder_expiry_records_without_reset_or_open() {
        use super::super::{handoff::Limiter,HandoffLimit,HandoffOrder};
        let limiter = Limiter::new(HandoffLimit { max_outstanding_bytes: 5, order:HandoffOrder::Fifo });
        let state = State::<ObjectForwarderState>::default();
        let (tx,mut rx) = tokio::sync::mpsc::unbounded_channel();
        let forward = ObjectForwarder::forward_subgroups(three_object_track().await, std::future::pending(),
            |subgroup| gated_buffer_child(subgroup,state.clone(),limiter.clone(),Some(std::time::Duration::from_millis(10)),tx.clone()));
        tokio::pin!(forward); assert!(futures::poll!(&mut forward).is_pending());
        let (_,ack) = rx.try_recv().unwrap();
        tokio::time::advance(std::time::Duration::from_millis(11)).await;
        assert!(futures::poll!(&mut forward).is_pending());
        assert_eq!(state.lock().delivery_timeouts,2); assert_eq!(state.lock().delivery_timeout_resets,0);
        assert_eq!(state.lock().stream_count,1); assert!(rx.try_recv().is_err());
        ack.send(()).unwrap(); forward.await.unwrap();
    }
    #[tokio::test(start_paused = true)]
    async fn handoff_forwarder_without_timeout_ignores_limit() {
        use super::super::{handoff::Limiter,HandoffLimit,HandoffOrder};
        let limiter = Limiter::new(HandoffLimit { max_outstanding_bytes: 1, order:HandoffOrder::NewestFirst });
        let state = State::<ObjectForwarderState>::default();
        let (tx,mut rx) = tokio::sync::mpsc::unbounded_channel();
        ObjectForwarder::forward_subgroups(three_object_track().await,std::future::pending(),
            |subgroup| gated_buffer_child(subgroup,state.clone(),limiter.clone(),None,tx.clone())).await.unwrap();
        for _ in 0..3 { assert!(rx.try_recv().is_ok()); }
        assert_eq!(state.lock().stream_count,3); assert_eq!(state.lock().delivery_timeouts,0);
    }


    // Drive real production children explicitly so registration and release order
    // is deterministic, while Quinn runs on localhost and acknowledges real FINs.
    #[tokio::test]
    async fn handoff_production_quic_serializes_acks_and_expires() {
        production_quic_timeout(false).await;
    }

    #[tokio::test]
    async fn publisher_timeout_production_quic_no_subscriber_timeout() {
        production_quic_timeout(true).await;
    }

    async fn production_quic_timeout(publisher_timeout: bool) {
        use super::super::{handoff::Limiter, HandoffLimit, HandoffOrder, RequestId,
            pending_requests::PendingRequests, DataPriorityMapping};
        use moq_native_ietf::{quic, tls};
        use std::time::Duration;
        tokio::time::timeout(Duration::from_secs(15), async {
            for order in [HandoffOrder::Fifo, HandoffOrder::NewestFirst] {
                let fixture = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
                    .join("../moq-relay-ietf/tests/fixtures");
                let server_tls = tls::Args { disable_verify: true,
                    cert: vec![fixture.join("localhost-test-only.crt")],
                    key: vec![fixture.join("localhost-test-only.key")], ..Default::default() }.load().unwrap();
                let client_tls = tls::Args { disable_verify: true, ..Default::default() }.load().unwrap();
                let socket = std::net::UdpSocket::bind("127.0.0.1:0").unwrap();
                let addr = socket.local_addr().unwrap();
                let mut endpoint = quic::Endpoint::new(quic::Config::with_socket(socket, None, server_tls)).unwrap();
                let mut server = endpoint.server.take().unwrap();
                let accept = tokio::spawn(async move { server.accept().await.unwrap() });
                let client_endpoint = quic::Endpoint::new(quic::Config::new("127.0.0.1:0".parse().unwrap(), None, client_tls).unwrap()).unwrap();
                let (client, _, _) = client_endpoint.client.connect(&url::Url::parse(&format!("moqt://{addr}")).unwrap(), None).await.unwrap();
                let (peer, _, _) = accept.await.unwrap();
                let peer_keepalive = peer.clone();
                let receive = tokio::spawn(async move {
                    let mut groups = Vec::new();
                    for _ in 0..3 {
                        let mut stream = peer.accept_uni().await.unwrap();
                        let mut bytes = Vec::new();
                        while let Some(chunk) = stream.read(65536).await.unwrap() { bytes.extend_from_slice(&chunk); }
                        use crate::coding::Decode;
                        let mut cursor = std::io::Cursor::new(&bytes);
                        let kind = data::StreamHeaderType::decode(&mut cursor).unwrap();
                        let header = data::SubgroupHeader::decode(kind, &mut cursor).unwrap();
                        groups.push(header.group_id);
                        assert!(bytes.ends_with(b"hello"));
                    }
                    groups
                });
                let mut publisher = Publisher::new(Default::default(), client, None,
                    RequestId::new(0,100,100,1), PendingRequests::default(), DataPriorityMapping::default());
                publisher.handoff_limiter = Some(Limiter::new(HandoffLimit { max_outstanding_bytes: 5, order }));
                let state = State::<ObjectForwarderState>::default();
                let name = format!("production-handoff-{}-{publisher_timeout}", order.as_str());
                if publisher_timeout {
                    publisher.publisher_delivery_timeouts = vec![(name.clone(), std::num::NonZeroU64::new(5000).unwrap())];
                }
                let track = Arc::new(serve::Track::new(crate::coding::TrackNamespace::from_utf8_path("test"), name.clone()));
                let make = |group_id, age| {
                    let (mut writer, reader) = serve::SubgroupInfo { track: track.clone(), group_id, subgroup_id: 0, priority: 1 }.produce();
                    let object = writer.create_at(5, None, tokio::time::Instant::now() - age).unwrap();
                    drop(writer);
                    let header = data::SubgroupHeader { header_type: data::StreamHeaderType::SubgroupIdExt,
                        track_alias: 42, group_id, subgroup_id: Some(0), publisher_priority: 1 };
                    let forward = ObjectForwarder::serve_subgroup(header, reader, publisher.clone(), state.clone(), None,
                        DeliveryFilter { forward: true, start_location: None, end_group_id: None }, if publisher_timeout { None } else { Some(Duration::from_secs(5)) });
                    (object, Box::pin(forward))
                };
                let (mut first_object, mut first) = make(0, Duration::ZERO);
                assert!(futures::poll!(&mut first).is_pending());
                assert_eq!(state.lock().stream_count,1);
                let (mut a_object, mut a) = make(1, Duration::ZERO);
                a_object.write(bytes::Bytes::from_static(b"hello")).unwrap(); drop(a_object);
                let (mut b_object, mut b) = make(2, Duration::ZERO);
                b_object.write(bytes::Bytes::from_static(b"hello")).unwrap(); drop(b_object);
                assert!(futures::poll!(&mut a).is_pending());
                assert!(futures::poll!(&mut b).is_pending());
                let (mut old_object, mut expired) = make(3, Duration::from_millis(4980));
                old_object.write(bytes::Bytes::from_static(b"hello")).unwrap(); drop(old_object);
                // The object has 20 ms left. A scheduler stall can use that up before this first poll, in which
                // case registration-time expiry completes the future at once; both ways no stream may open.
                let first_poll = futures::poll!(&mut expired);
                assert_eq!(state.lock().stream_count,1, "production gate must prevent waiting streams from opening");
                match first_poll {
                    std::task::Poll::Ready(result) => result.unwrap(),
                    std::task::Poll::Pending => {
                        tokio::time::sleep(Duration::from_millis(30)).await;
                        expired.await.unwrap();
                    }
                }
                { let snapshot = state.lock(); assert_eq!((snapshot.delivery_timeouts, snapshot.delivery_timeout_resets),(1,0)); }
                assert_eq!(state.lock().stream_count,1, "expired waiter must open no stream");
                first_object.write(bytes::Bytes::from_static(b"hello")).unwrap(); drop(first_object);
                first.await.unwrap(); // Production Writer::finish_closed must release via real ACK.
                let (selected, other) = if order == HandoffOrder::Fifo { (&mut a, &mut b) } else { (&mut b, &mut a) };
                assert!(futures::poll!(&mut *other).is_pending());
                assert_eq!(state.lock().stream_count,1);
                selected.await.unwrap();
                assert_eq!(state.lock().stream_count,2);
                other.await.unwrap();
                assert_eq!(state.lock().stream_count,3);
                let expected = if order == HandoffOrder::Fifo { vec![0,1,2] } else { vec![0,2,1] };
                assert_eq!(receive.await.unwrap(), expected);
                assert!(tokio::time::timeout(Duration::from_millis(20), peer_keepalive.accept_uni()).await.is_err(), "no fourth stream on wire");
                let rows: Vec<_> = crate::handoff_trace::TEST_EVENTS.lock().unwrap().iter()
                    .filter(|e| e.track_name == name).cloned().collect();
                let admits: Vec<_> = rows.iter().filter(|e|e.event=="admit").map(|e|e.group_id).collect();
                assert_eq!(admits,expected);
                let closed: Vec<_> = rows.iter().filter(|e|e.event=="closed").collect();
                assert_eq!(closed.len(),3);
                assert!(closed.iter().all(|e|e.outcome=="acked" && e.outstanding_bytes==0 && e.outstanding_subgroups==0));
                assert!(rows.iter().filter(|e|e.event=="admit").all(|e|e.outstanding_bytes==5 && e.outstanding_subgroups==1));
                let expired: Vec<_> = rows.iter().filter(|e|e.event=="wait_expired").collect();
                assert_eq!(expired.len(),1);
                assert_eq!((expired[0].group_id,expired[0].outstanding_bytes,expired[0].waiters),(3,5,2));
            }
        }).await.expect("production loopback finishes within test budget");
    }
    #[tokio::test]
    async fn publisher_timeout_production_write_reset_min_and_haptic_bypass() {
        use super::super::{RequestId, pending_requests::PendingRequests, DataPriorityMapping};
        use moq_native_ietf::{quic, tls};
        use std::time::Duration;
        tokio::time::timeout(Duration::from_secs(15), async {
                let fixture = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
                    .join("../moq-relay-ietf/tests/fixtures");
                let server_tls = tls::Args { disable_verify: true,
                    cert: vec![fixture.join("localhost-test-only.crt")],
                    key: vec![fixture.join("localhost-test-only.key")], ..Default::default() }.load().unwrap();
                let client_tls = tls::Args { disable_verify: true, ..Default::default() }.load().unwrap();
                let socket = std::net::UdpSocket::bind("127.0.0.1:0").unwrap();
                let addr = socket.local_addr().unwrap();
                let mut endpoint = quic::Endpoint::new(quic::Config::with_socket(socket, None, server_tls)).unwrap();
                let mut server = endpoint.server.take().unwrap();
                let accept = tokio::spawn(async move { server.accept().await.unwrap() });
                let client_endpoint = quic::Endpoint::new(quic::Config::new("127.0.0.1:0".parse().unwrap(), None, client_tls).unwrap()).unwrap();
                let (client, _, _) = client_endpoint.client.connect(&url::Url::parse(&format!("moqt://{addr}")).unwrap(), None).await.unwrap();
                let (peer, _, _) = accept.await.unwrap();

            let mut publisher = Publisher::new(Default::default(), client, None,
                RequestId::new(0,100,100,1), PendingRequests::default(), DataPriorityMapping::default());
            // Subscriber-only reference, publisher-only, both min directions, and unconfigured track.
            for (index, (track_name, sub_ms, pub_ms, expires)) in [
                ("pc",Some(60),None,true), ("pc",None,Some(60),true),
                ("pc",Some(60),Some(120),true), ("pc",Some(120),Some(60),true),
                ("haptic",None,Some(60),false),
            ].into_iter().enumerate() {
                publisher.publisher_delivery_timeouts = pub_ms.map(|ms| vec![("pc".into(),std::num::NonZeroU64::new(ms).unwrap())]).unwrap_or_default();
                let track = Arc::new(serve::Track::new(crate::coding::TrackNamespace::from_utf8_path("test"),track_name));
                let (mut writer, reader) = serve::SubgroupInfo {track,group_id:index as u64,subgroup_id:0,priority:1}.produce();
                let mut object = writer.create(5,None).unwrap(); drop(writer);
                let state = State::<ObjectForwarderState>::default();
                let forward = ObjectForwarder::serve_subgroup(data::SubgroupHeader {
                    header_type:data::StreamHeaderType::SubgroupIdExt,track_alias:42,group_id:index as u64,
                    subgroup_id:Some(0),publisher_priority:1}, reader,publisher.clone(),state.clone(),None,
                    DeliveryFilter {forward:true,start_location:None,end_group_id:None},sub_ms.map(Duration::from_millis));
                tokio::pin!(forward);
                if expires {
                    // An ordinary scheduling delay may let the 60 ms deadline pass before the
                    // first poll, so no intermediate Pending state is asserted and the expiry is
                    // awaited with a bound. Which of the two values applies (the smaller one) is
                    // checked exactly by the effective-rule test, not by a wall-clock window here.
                    let done = tokio::time::timeout(Duration::from_secs(5), &mut forward).await
                        .expect("the delivery timeout must complete the forwarder");
                    assert!(matches!(done, Ok(())));
                    { let snapshot = state.lock(); assert_eq!((snapshot.delivery_timeouts,snapshot.delivery_timeout_resets),(1,1)); }
                    let mut stream = peer.accept_uni().await.unwrap();
                    let err = loop { match stream.read(65536).await { Ok(Some(_)) => {}, Ok(None) => panic!("expected reset"), Err(err) => break err } };
                    assert_eq!(format!("{err:?}"), "Read(Reset(2))");
                } else {
                    // No deadline exists for this track, so the forwarder must still be waiting
                    // for the payload however long the test task was delayed.
                    tokio::time::sleep(Duration::from_millis(90)).await;
                    assert!(futures::poll!(&mut forward).is_pending());
                    object.write(bytes::Bytes::from_static(b"hello")).unwrap(); drop(object);
                    forward.await.unwrap();
                    { let snapshot = state.lock(); assert_eq!((snapshot.delivery_timeouts,snapshot.delivery_timeout_resets),(0,0)); }
                    let mut stream = peer.accept_uni().await.unwrap();
                    while stream.read(65536).await.unwrap().is_some() {}
                }
            }
        }).await.expect("write reset loopback within budget");
    }

    #[test]
    fn publisher_timeout_effective_rule_and_zero_rejection() {
        use super::super::publisher::effective_delivery_timeout as effective;
        use std::{num::NonZeroU64, time::Duration};
        let ms = |n| Some(Duration::from_millis(n));
        let configured = vec![("pc".into(), NonZeroU64::new(20).unwrap())];
        assert_eq!(effective(&[], "pc", None), None);
        assert_eq!(effective(&[], "pc", ms(10)), ms(10));
        assert_eq!(effective(&configured, "pc", None), ms(20));
        assert_eq!(effective(&configured, "pc", ms(10)), ms(10));
        assert_eq!(effective(&configured, "pc", ms(30)), ms(20));
        assert_eq!(effective(&configured, "PC", None), None);
        assert!(NonZeroU64::new(0).is_none());
        assert!("0".parse::<NonZeroU64>().is_err());
    }

    #[tokio::test(start_paused = true)]
    async fn publisher_timeout_forwarder_min_expiry_and_unconfigured_bypass() {
        use super::super::{publisher::effective_delivery_timeout, handoff::Limiter, HandoffLimit, HandoffOrder};
        use std::{num::NonZeroU64, time::Duration};
        let configured = vec![("pc".into(), NonZeroU64::new(20).unwrap())];
        for (subscriber, expected) in [(None,20),(Some(10),10),(Some(30),20)] {
            let timeout = effective_delivery_timeout(&configured,"pc",subscriber.map(Duration::from_millis));
            let limiter = Limiter::new(HandoffLimit {max_outstanding_bytes:5,order:HandoffOrder::Fifo});
            let state = State::<ObjectForwarderState>::default();
            let (tx,mut rx) = tokio::sync::mpsc::unbounded_channel();
            let forward = ObjectForwarder::forward_subgroups(three_object_track().await,std::future::pending(),
                |subgroup| gated_buffer_child(subgroup,state.clone(),limiter.clone(),timeout,tx.clone()));
            tokio::pin!(forward);
            assert!(futures::poll!(&mut forward).is_pending());
            let (_, ack) = rx.try_recv().unwrap();
            tokio::time::advance(Duration::from_millis(expected-1)).await;
            assert!(futures::poll!(&mut forward).is_pending());
            assert_eq!(state.lock().delivery_timeouts,0);
            tokio::time::advance(Duration::from_millis(2)).await;
            assert!(futures::poll!(&mut forward).is_pending());
            assert_eq!(state.lock().delivery_timeouts,2);
            assert_eq!(state.lock().delivery_timeout_resets,0);
            assert_eq!(state.lock().stream_count,1);
            ack.send(()).unwrap(); forward.await.unwrap();
        }
        let timeout = effective_delivery_timeout(&configured,"haptic",None);
        let limiter = Limiter::new(HandoffLimit {max_outstanding_bytes:1,order:HandoffOrder::Fifo});
        let state = State::<ObjectForwarderState>::default();
        let (tx,mut rx) = tokio::sync::mpsc::unbounded_channel();
        let groups = three_object_track().await;
        tokio::time::advance(Duration::from_secs(100)).await;
        ObjectForwarder::forward_subgroups(groups,std::future::pending(),
            |subgroup| gated_buffer_child(subgroup,state.clone(),limiter.clone(),timeout,tx.clone())).await.unwrap();
        assert_eq!(state.lock().delivery_timeouts,0);
        assert_eq!(state.lock().stream_count,3);
        for _ in 0..3 { assert!(rx.try_recv().is_ok()); }
    }

}
