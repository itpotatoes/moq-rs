// SPDX-FileCopyrightText: 2024-2026 Cloudflare Inc., Luke Curley, Mike English and contributors
// SPDX-FileCopyrightText: 2023-2024 Luke Curley and contributors
// SPDX-License-Identifier: MIT OR Apache-2.0

use std::{ops, sync::atomic::{AtomicBool, Ordering}};

use crate::{
    coding::{KeyValuePairs, Location, TrackName, TrackNamespace},
    data,
    message::{self, FilterType, GroupOrder, SubscriptionFilter},
    serve::{self, ServeError, TrackWriter, TrackWriterMode},
};

use crate::watch::State;

use super::SessionError;
use super::Subscriber;

#[cfg(test)]
#[path = "subscribe_response_tests.rs"]
pub(crate) mod response_tests;

#[derive(Debug, Clone, Copy)]
pub struct DeliveryFilter {
    pub forward: bool,
    pub start_location: Option<Location>,
    pub end_group_id: Option<u64>,
}

impl DeliveryFilter {
    pub fn allows(&self, group_id: u64, object_id: u64) -> bool {
        if !self.forward {
            return false;
        }

        let location = Location::new(group_id, object_id);
        if let Some(start) = self.start_location {
            if location < start {
                return false;
            }
        }

        if let Some(end_group_id) = self.end_group_id {
            if group_id > end_group_id {
                return false;
            }
        }

        true
    }
}

// TODO rename to SubscriptionInfo when used for Publishes as well?
#[derive(Debug, Clone)]
pub struct SubscribeInfo {
    pub id: u64,
    pub track_namespace: TrackNamespace,
    pub track_name: TrackName,

    /// Subscriber Priority
    pub subscriber_priority: u8,
    pub group_order: GroupOrder,

    /// Forward Flag
    pub forward: bool,

    /// Filter type
    pub filter_type: FilterType,

    /// The starting location for this subscription. Only present for "AbsoluteStart" and "AbsoluteRange" filter types.
    pub start_location: Option<Location>,
    /// End group id, inclusive, for the subscription, if applicable. Only present for "AbsoluteRange" filter type.
    pub end_group_id: Option<u64>,

    /// None means the SUBSCRIPTION_FILTER parameter was omitted and the
    /// subscription is unfiltered per draft-16 §9.2.2.5.
    pub filter: Option<SubscriptionFilter>,

    /// Optional parameters
    pub params: KeyValuePairs,

    /// Hop-local object forwarding budget from DELIVERY_TIMEOUT, in integer
    /// milliseconds. Zero is forbidden by draft-16.
    pub delivery_timeout_ms: Option<u64>,

    // Set to true if this is a track_status request only
    pub track_status: bool,
}

impl SubscribeInfo {
    pub fn new_from_subscribe(msg: &message::Subscribe) -> Result<Self, SessionError> {
        let filter = msg.params.subscription_filter()?;
        let filter_type = filter
            .as_ref()
            .map(|filter| filter.filter_type)
            .unwrap_or(FilterType::AbsoluteStart);
        let start_location = filter.as_ref().and_then(|filter| filter.start_location);
        let end_group_id = filter.as_ref().and_then(|filter| filter.end_group_id);

        let delivery_timeout_ms = msg.params.delivery_timeout()?;
        if delivery_timeout_ms == Some(0) {
            return Err(SessionError::ProtocolViolation(
                "DELIVERY_TIMEOUT must be greater than zero".to_string(),
            ));
        }

        Ok(Self {
            id: msg.id,
            track_namespace: msg.track_namespace.clone(),
            track_name: msg.track_name.clone(),
            subscriber_priority: msg.params.subscriber_priority()?.unwrap_or(128),
            group_order: msg.params.group_order()?.unwrap_or(GroupOrder::Publisher),
            forward: msg.params.forward()?.unwrap_or(true),
            filter_type,
            start_location,
            end_group_id,
            filter,
            params: msg.params.clone(),
            delivery_timeout_ms,
            track_status: false,
        })
    }

    pub fn delivery_filter(&self, largest_location: Option<Location>) -> DeliveryFilter {
        let Some(filter) = &self.filter else {
            return DeliveryFilter {
                forward: self.forward,
                start_location: None,
                end_group_id: None,
            };
        };

        let start_location = match filter.filter_type {
            FilterType::LargestObject => Some(next_object_location(largest_location)),
            FilterType::NextGroupStart => Some(next_group_location(largest_location)),
            FilterType::AbsoluteStart | FilterType::AbsoluteRange => filter.start_location,
        };

        DeliveryFilter {
            forward: self.forward,
            start_location,
            end_group_id: filter.end_group_id,
        }
    }
}

fn next_object_location(largest_location: Option<Location>) -> Location {
    let Some(location) = largest_location else {
        return Location::new(0, 0);
    };

    if let Some(object_id) = location.object_id.checked_add(1) {
        Location::new(location.group_id, object_id)
    } else {
        next_group_location(Some(location))
    }
}

fn next_group_location(largest_location: Option<Location>) -> Location {
    let Some(location) = largest_location else {
        return Location::new(0, 0);
    };

    Location::new(location.group_id.saturating_add(1), 0)
}

/// Cause of an initial SUBSCRIBE resolution. Unlike `ok`, this distinguishes
/// an actual peer refusal from transport closure and explicit local release.
#[derive(Clone, Debug)]
pub enum SubscribeResponse {
    Accepted,
    Refused { code: u64, reason: String },
    Error(ServeError),
    NotSent(ServeError),
    SessionEnded { at_us: u64, cause: String },
    LocalEnd,
}

struct SubscribeState {
    ok: bool,
    track_alias: Option<u64>,
    closed: Result<(), ServeError>,
    response: Option<SubscribeResponse>,
    locally_ended: bool,
}

impl Default for SubscribeState {
    fn default() -> Self {
        Self {
            ok: Default::default(),
            track_alias: None,
            closed: Ok(()),
            response: None,
            locally_ended: false,
        }
    }
}

// Held by the application
#[must_use = "unsubscribe on drop"]
pub struct Subscribe {
    state: State<SubscribeState>,
    subscriber: Subscriber,
    sent: bool,
    queue_error: Option<ServeError>,
    unsubscribed: AtomicBool,

    pub info: SubscribeInfo,
}

impl Subscribe {
    #[cfg(test)]
    pub(super) fn new(
        subscriber: Subscriber,
        request_id: u64,
        track: TrackWriter,
    ) -> (Subscribe, SubscribeRecv) {
        Self::new_with_params(subscriber, request_id, track, KeyValuePairs::default())
            .expect("default SUBSCRIBE parameters must be valid")
    }

    pub(super) fn new_with_params(
        subscriber: Subscriber,
        request_id: u64,
        track: TrackWriter,
        params: KeyValuePairs,
    ) -> Result<(Subscribe, SubscribeRecv), SessionError> {
        let subscribe_message = message::Subscribe {
            id: request_id,
            track_namespace: track.namespace.clone(),
            track_name: track.name.clone(),
            params,
        };
        let info = SubscribeInfo::new_from_subscribe(&subscribe_message)?;

        let (send, recv) = State::default().split();

        let send = Subscribe {
            state: send,
            subscriber,
            sent: false,
            queue_error: None,
            unsubscribed: AtomicBool::new(false),
            info,
        };

        let recv = SubscribeRecv {
            name: track.name.clone(),
            state: recv,
            writer: Some(track.into()),
            retained: false,
        };

        Ok((send, recv))
    }

    /// Queue the prepared request exactly once. Repeated calls are harmless.
    pub fn send_request(&mut self) {
        if self.sent { return; }
        self.sent = true;
        self.subscriber.send_message(message::Subscribe {
            id: self.info.id,
            track_namespace: self.info.track_namespace.clone(),
            track_name: self.info.track_name.clone(),
            params: self.info.params.clone(),
        });
    }

    /// Explicit checked enqueue path. An allocated but unqueued request can be
    /// reported by the application without mistaking it for a peer refusal.
    pub fn send_request_checked(&mut self) -> Result<(), ServeError> {
        if let Some(error) = &self.queue_error { return Err(error.clone()); }
        if self.sent { return Ok(()); }
        let result = self.subscriber.queue_subscribe(message::Subscribe {
            id: self.info.id, track_namespace: self.info.track_namespace.clone(),
            track_name: self.info.track_name.clone(), params: self.info.params.clone(),
        });
        if let Err(error) = &result { self.queue_error = Some(error.clone()); }
        else { self.sent = true; }
        result
    }

    /// Send UNSUBSCRIBE now, but retain the incarnation's receive route until
    /// `release_receive_route` or drop. The caller MUST enforce a bounded drain.
    /// This transport cannot certify both publisher end and all-streams end:
    /// publication forwarding suppresses PUBLISH_DONE after an unsubscribe.
    pub fn unsubscribe_retain_route(&self) {
        if !self.sent || self.unsubscribed.swap(true, Ordering::SeqCst) { return; }
        if let Some(mut state) = self.state.lock_mut() { state.locally_ended = true; }
        let mut subscriber = self.subscriber.clone();
        subscriber.retain_subscribe_route(self.info.id);
        subscriber.send_message(message::Unsubscribe { id: self.info.id });
    }

    /// End an explicitly retained route even when another Arc owns this handle.
    pub fn release_receive_route(&self) {
        self.subscriber.clone().take_subscribe_response(self.info.id,SubscribeResponse::LocalEnd);
    }

    /// Accepted alias on this subscription, for session-bound audits.
    pub fn accepted_alias(&self) -> Option<u64> { self.state.lock().track_alias }

    /// Nonblocking initial result, including an answer recorded before a local
    /// release. A local unsubscribe alone does not resolve a pending waiter:
    /// an acceptance can still be observed during its bounded route retention.
    pub fn response_now(&self) -> Option<SubscribeResponse> {
        if let Some(error) = &self.queue_error { return Some(SubscribeResponse::NotSent(error.clone())); }
        let state = self.state.lock();
        if let Some(response) = &state.response { return Some(response.clone()); }
        let local = state.locally_ended;
        if state.modified().is_none() {
            return Some(if local { SubscribeResponse::LocalEnd } else { SubscribeResponse::Error(ServeError::Done) });
        }
        None
    }

    pub async fn response(&self) -> SubscribeResponse {
        if let Some(error) = &self.queue_error { return SubscribeResponse::NotSent(error.clone()); }
        loop {
            let modified = {
                let state = self.state.lock();
                if let Some(response) = &state.response { return response.clone(); }
                let local = state.locally_ended;
                match state.modified() {
                    Some(modified) => modified,
                    None => return if local { SubscribeResponse::LocalEnd } else { SubscribeResponse::Error(ServeError::Done) },
                }
            };
            modified.await;
        }
    }

    pub async fn closed(&self) -> Result<(), ServeError> {
        loop {
            {
                let state = self.state.lock();
                match state.closed.clone() {
                    Ok(()) => {}
                    Err(ServeError::Done) => return Ok(()),
                    Err(err) => return Err(err),
                }

                match state.modified() {
                    Some(notify) => notify,
                    None => return Ok(()),
                }
            }
            .await;
        }
    }

    pub async fn ok(&self) -> Result<(), ServeError> {
        loop {
            {
                let state = self.state.lock();
                state.closed.clone()?;

                if state.ok {
                    return Ok(());
                }

                match state.modified() {
                    Some(notify) => notify,
                    None => return Err(ServeError::Done),
                }
            }
            .await;
        }
    }
}

impl Drop for Subscribe {
    fn drop(&mut self) {
        if self.sent && !self.unsubscribed.load(Ordering::SeqCst) {
            self.subscriber.send_message(message::Unsubscribe { id: self.info.id });
        }
        self.subscriber.remove_subscribe(self.info.id);
    }
}

impl ops::Deref for Subscribe {
    type Target = SubscribeInfo;

    fn deref(&self) -> &SubscribeInfo {
        &self.info
    }
}

pub(super) struct SubscribeRecv {
    pub(super) name: TrackName,
    state: State<SubscribeState>,
    writer: Option<TrackWriterMode>,
    pub(super) retained: bool,
}

impl SubscribeRecv {
    /// Called while the subscriber owns the route map lock. Only the new
    /// response API observes this state; legacy ok/closed and wire are unchanged.
    pub(super) fn capture_response(&self, response: SubscribeResponse) {
        if let Some(mut state)=self.state.lock_mut() {state.response.get_or_insert(response);}
    }
    pub fn ok(&mut self, alias: u64) -> Result<(), ServeError> {
        let state = self.state.lock();
        if state.ok {
            return Err(ServeError::Duplicate);
        }

        if let Some(mut state) = state.into_mut() {
            state.ok = true;
            state.response.get_or_insert(SubscribeResponse::Accepted);
            state.track_alias = Some(alias);
        }

        Ok(())
    }

    pub fn error(mut self, err: ServeError) -> Result<(), ServeError> {
        // Record the cause before closing the writer (which can itself fail).
        if let Some(mut state) = self.state.lock_mut() {
            let response = if state.locally_ended { SubscribeResponse::LocalEnd }
                else { SubscribeResponse::Error(err.clone()) };
            state.response.get_or_insert(response);
        }
        if let Some(writer) = self.writer.take() {
            writer.close(err.clone())?;
        }

        let state = self.state.lock();
        state.closed.clone()?;

        let mut state = state.into_mut().ok_or(ServeError::Cancel)?;
        state.closed = Err(err);

        Ok(())
    }

    pub fn refused(self, code: u64, reason: String) -> Result<(), ServeError> {
        if let Some(mut state) = self.state.lock_mut() {
            state.response.get_or_insert(SubscribeResponse::Refused { code, reason });
        }
        self.error(ServeError::Closed(code))
    }

    pub fn subgroup(
        &mut self,
        header: data::SubgroupHeader,
    ) -> Result<serve::SubgroupWriter, ServeError> {
        let writer = self.writer.take().ok_or(ServeError::Done)?;

        let mut subgroups = match writer {
            // TODO SLG - understand why both of these are needed, clock demo won't run if I comment out TrackWriteMode::Track
            TrackWriterMode::Track(track) => track.subgroups()?,
            TrackWriterMode::Subgroups(subgroups) => subgroups,
            other => {
                self.writer = Some(other);
                return Err(ServeError::Mode);
            }
        };

        let writer = subgroups.create(serve::Subgroup {
            group_id: header.group_id,
            // When subgroup_id is not present in the header type, it implicitly means subgroup 0
            subgroup_id: header.subgroup_id.unwrap_or(0),
            priority: header.publisher_priority,
        });

        // Restore the track writer even when this one subgroup fails (e.g. a
        // duplicate identity), so subsequent subgroup streams keep serving.
        self.writer = Some(subgroups.into());

        writer
    }

    pub fn datagram(&mut self, datagram: data::Datagram) -> Result<(), ServeError> {
        let writer = self.writer.take().ok_or(ServeError::Done)?;

        match writer {
            TrackWriterMode::Track(track) => {
                // convert Track -> Datagrams writer, write, then put Datagrams back
                let mut datagrams = track.datagrams()?;
                datagrams.write(serve::Datagram {
                    group_id: datagram.group_id,
                    object_id: datagram.object_id.unwrap_or(0),
                    priority: datagram.publisher_priority,
                    payload: datagram.payload.unwrap_or_default(),
                    extension_headers: datagram.extension_headers.unwrap_or_default(),
                })?;
                self.writer = Some(TrackWriterMode::Datagrams(datagrams));
                Ok(())
            }
            TrackWriterMode::Datagrams(mut datagrams) => {
                datagrams.write(serve::Datagram {
                    group_id: datagram.group_id,
                    object_id: datagram.object_id.unwrap_or(0),
                    priority: datagram.publisher_priority,
                    payload: datagram.payload.unwrap_or_default(),
                    extension_headers: datagram.extension_headers.unwrap_or_default(),
                })?;
                self.writer = Some(TrackWriterMode::Datagrams(datagrams));
                Ok(())
            }
            other => {
                // preserve whatever unexpected mode was present, then report error
                self.writer = Some(other);
                Err(ServeError::Mode)
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn initial_response_preserves_peer_cause_across_local_release() {
        for cause in 0..4 {
            let subscriber = Subscriber::new(crate::session::Queue::default(), None,
                crate::session::RequestId::new(0, 100, 100, 0), crate::session::PendingRequests::default());
            let (writer, _reader) = serve::Track::new(TrackNamespace::from_utf8_path("response"), "track").produce();
            let (subscribe, mut recv) = Subscribe::new(subscriber, 1, writer);
            match cause {
                0 => { recv.ok(1).unwrap(); drop(recv); },
                1 => { recv.refused(66, "peer refusal".into()).unwrap(); },
                2 => { recv.error(ServeError::Closed(66)).unwrap(); },
                _ => { recv.error(ServeError::Done).unwrap(); },
            }
            subscribe.release_receive_route();
            match (cause, subscribe.response().await) {
                (0, SubscribeResponse::Accepted) => {},
                (1, SubscribeResponse::Refused { code: 66, reason }) => assert_eq!(reason,"peer refusal"),
                (2, SubscribeResponse::Error(ServeError::Closed(66))) => {},
                (3, SubscribeResponse::Error(ServeError::Done)) => {},
                other => panic!("cause was lost: {other:?}"),
            }
        }
    }

    fn subscribe_info_with(params: KeyValuePairs) -> SubscribeInfo {
        SubscribeInfo::new_from_subscribe(&message::Subscribe {
            id: 0,
            track_namespace: TrackNamespace::from_utf8_path("test"),
            track_name: "track".into(),
            params,
        })
        .unwrap()
    }

    #[test]
    fn omitted_subscription_filter_is_unfiltered() {
        let info = subscribe_info_with(KeyValuePairs::default());
        let filter = info.delivery_filter(Some(Location::new(10, 20)));

        assert!(info.filter.is_none());
        assert!(filter.allows(0, 0));
        assert!(filter.allows(10, 20));
        assert!(filter.allows(100, 0));
    }

    #[test]
    fn largest_object_filter_starts_after_largest_object() {
        let mut params = KeyValuePairs::default();
        params
            .set_subscription_filter(&SubscriptionFilter::largest_object())
            .unwrap();
        let info = subscribe_info_with(params);
        let filter = info.delivery_filter(Some(Location::new(2, 3)));

        assert!(!filter.allows(2, 3));
        assert!(filter.allows(2, 4));
        assert!(filter.allows(3, 0));
    }

    #[test]
    fn next_group_filter_skips_the_retained_current_group() {
        let mut params = KeyValuePairs::default();
        params
            .set_subscription_filter(&SubscriptionFilter::next_group_start())
            .unwrap();
        let info = subscribe_info_with(params);
        let filter = info.delivery_filter(Some(Location::new(2, 3)));

        assert!(!filter.allows(2, 3));
        assert!(!filter.allows(2, 4));
        assert!(filter.allows(3, 0));
    }

    #[test]
    fn absolute_range_filter_limits_start_and_end_group() {
        let mut params = KeyValuePairs::default();
        params
            .set_subscription_filter(&SubscriptionFilter {
                filter_type: FilterType::AbsoluteRange,
                start_location: Some(Location::new(2, 3)),
                end_group_id: Some(4),
            })
            .unwrap();
        let info = subscribe_info_with(params);
        let filter = info.delivery_filter(None);

        assert!(!filter.allows(2, 2));
        assert!(filter.allows(2, 3));
        assert!(filter.allows(4, 10));
        assert!(!filter.allows(5, 0));
    }

    #[test]
    fn delivery_timeout_is_parsed_and_zero_is_rejected() {
        let mut params = KeyValuePairs::default();
        params.set_delivery_timeout(67);
        let info = subscribe_info_with(params);
        assert_eq!(info.delivery_timeout_ms, Some(67));

        let mut zero = KeyValuePairs::default();
        zero.set_delivery_timeout(0);
        let err = SubscribeInfo::new_from_subscribe(&message::Subscribe {
            id: 0,
            track_namespace: TrackNamespace::from_utf8_path("test"),
            track_name: "track".into(),
            params: zero,
        })
        .unwrap_err();
        assert!(matches!(err, SessionError::ProtocolViolation(_)));
    }

    #[test]
    fn forward_false_blocks_delivery() {
        let mut params = KeyValuePairs::default();
        params.set_forward(false);
        let info = subscribe_info_with(params);
        let filter = info.delivery_filter(None);

        assert!(!filter.allows(0, 0));
        assert!(!filter.allows(100, 100));
    }

    #[tokio::test]
    async fn closed_returns_ok_for_track_ended() {
        let rid = crate::session::RequestId::new(0, 100, 100, 0);
        let subscriber = crate::session::Subscriber::new(
            crate::session::Queue::default(),
            None,
            rid,
            crate::session::PendingRequests::default(),
        );
        let (writer, _reader) =
            serve::Track::new(TrackNamespace::from_utf8_path("test"), "track").produce();
        let (subscribe, recv) = Subscribe::new(subscriber, 1, writer);

        recv.error(ServeError::Done).unwrap();

        assert_eq!(subscribe.closed().await, Ok(()));
    }

    #[tokio::test]
    async fn closed_returns_error_for_non_track_ended() {
        let rid = crate::session::RequestId::new(0, 100, 100, 0);
        let subscriber = crate::session::Subscriber::new(
            crate::session::Queue::default(),
            None,
            rid,
            crate::session::PendingRequests::default(),
        );
        let (writer, _reader) =
            serve::Track::new(TrackNamespace::from_utf8_path("test"), "track").produce();
        let (subscribe, recv) = Subscribe::new(subscriber, 1, writer);

        recv.error(ServeError::Closed(message::PublishDoneCode::Expired as u64))
            .unwrap();

        assert!(matches!(
            subscribe.closed().await,
            Err(ServeError::Closed(code)) if code == message::PublishDoneCode::Expired as u64
        ));
    }

    #[tokio::test]
    async fn duplicate_subgroup_leaves_later_streams_serving() {
        let rid = crate::session::RequestId::new(0, 100, 100, 0);
        let subscriber = crate::session::Subscriber::new(
            crate::session::Queue::default(),
            None,
            rid,
            crate::session::PendingRequests::default(),
        );
        let (writer, _reader) =
            serve::Track::new(TrackNamespace::from_utf8_path("test"), "track").produce();
        let (_subscribe, mut recv) = Subscribe::new(subscriber, 1, writer);

        let header = |group_id| data::SubgroupHeader {
            header_type: data::StreamHeaderType::SubgroupZeroId,
            track_alias: 10,
            group_id,
            subgroup_id: Some(0),
            publisher_priority: 128,
        };

        recv.subgroup(header(0)).unwrap();

        // A duplicate subgroup identity is stream-local: it fails this one
        // stream without consuming the track writer.
        assert!(matches!(
            recv.subgroup(header(0)),
            Err(ServeError::Duplicate)
        ));

        // The subscription keeps serving subsequent subgroup streams.
        recv.subgroup(header(1)).unwrap();
    }

    #[tokio::test]
    async fn mode_mismatch_preserves_the_track_writer() {
        let rid = crate::session::RequestId::new(0, 100, 100, 0);
        let subscriber = crate::session::Subscriber::new(
            crate::session::Queue::default(),
            None,
            rid,
            crate::session::PendingRequests::default(),
        );
        let (writer, _reader) =
            serve::Track::new(TrackNamespace::from_utf8_path("test"), "track").produce();
        let (_subscribe, mut recv) = Subscribe::new(subscriber, 1, writer);

        let datagrams = match recv.writer.take().unwrap() {
            TrackWriterMode::Track(track) => track.datagrams().unwrap(),
            _ => unreachable!("fresh subscription starts in track mode"),
        };
        recv.writer = Some(datagrams.into());

        let header = || data::SubgroupHeader {
            header_type: data::StreamHeaderType::SubgroupZeroId,
            track_alias: 10,
            group_id: 0,
            subgroup_id: Some(0),
            publisher_priority: 128,
        };

        // A mode mismatch is stream-local: it must not consume the writer,
        // so a second stream sees Mode again instead of fatal Done.
        assert!(matches!(recv.subgroup(header()), Err(ServeError::Mode)));
        assert!(matches!(recv.subgroup(header()), Err(ServeError::Mode)));
    }
}
