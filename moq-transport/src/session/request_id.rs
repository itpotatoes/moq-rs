// SPDX-FileCopyrightText: 2024-2026 Cloudflare Inc.
// SPDX-License-Identifier: MIT OR Apache-2.0

//! Request ID flow control per draft-ietf-moq-transport-16 §9.1.
//!
//! This module intentionally exposes one cloneable session-level handle,
//! [`RequestId`]. Internally it owns two independent states under one shared
//! allocation:
//!
//! - `send`: outbound request ID allocation and peer-advertised max.
//! - `recv`: inbound request ID validation and our advertised max.
//!
//! The two states use separate mutexes. That keeps outbound allocation from
//! blocking inbound validation while still keeping all request-ID state tied to
//! one session handle.

use std::sync::{Arc, Mutex};

use crate::coding::KeyValuePairs;
use crate::message::{MaxRequestId, RequestsBlocked};
use crate::session::SessionError;

#[derive(Clone, Debug)]
pub struct RequestId {
    inner: Arc<RequestIdInner>,
}

#[derive(Debug)]
struct RequestIdInner {
    #[cfg(all(feature="i1",test))]
    strict_fixture:bool,
    #[cfg(feature = "i1")]
    dispatch: Mutex<()>,
    #[cfg(feature = "i1")]
    failed: std::sync::atomic::AtomicBool,
    #[cfg(feature = "i1")]
    link: std::sync::OnceLock<Arc<super::wiring::Link>>,
    send: Mutex<SendState>,
    recv: Mutex<RecvState>,
}

#[derive(Debug)]
struct SendState {
    next: u64,
    peer_max: u64,
    blocked_sent_for: Option<u64>,
}

#[derive(Debug)]
struct RecvState {
    next_expected: u64,
    our_max: u64,
}

#[derive(Debug, Eq, PartialEq)]
pub enum RequestIdAllocation {
    Allocated(u64),
    Blocked {
        max_request_id: u64,
        should_send_requests_blocked: bool,
    },
}

impl RequestIdAllocation {
    /// Return a REQUESTS_BLOCKED message if this allocation should emit one.
    pub fn requests_blocked(&self) -> Option<RequestsBlocked> {
        match self {
            Self::Blocked {
                max_request_id,
                should_send_requests_blocked: true,
            } => Some(RequestsBlocked {
                max_request_id: *max_request_id,
            }),
            _ => None,
        }
    }
}

impl RequestId {
    #[cfg(feature = "i1")]
    pub(super) fn attach(&self, link: Arc<super::wiring::Link>) -> Result<(), SessionError> {
        let send = self.inner.send.lock().map_err(|_| SessionError::Internal)?;
        let recv = self.inner.recv.lock().map_err(|_| SessionError::Internal)?;
        link.event(serde_json::json!({"kind":"limits","local":recv.our_max,"peer_limit":send.peer_max}));
        if (send.peer_max,recv.our_max)!=(link.request_limit(),link.request_limit()) { return Err(SessionError::TooManyRequests); }
        link.sub_limits(recv.our_max,send.peer_max)?;
        self.inner.link.set(link).map_err(|_|SessionError::Duplicate)
    }
    #[cfg(feature = "i1")]
    #[cfg(test)]
    pub(super) fn dispatch_locked(&self)->bool { self.inner.dispatch.try_lock().is_err() }
    #[cfg(feature = "i1")]
    pub(super) fn link(&self) -> Option<&Arc<super::wiring::Link>> {self.inner.link.get()}

    #[cfg(all(feature="i1",test))]
    pub(super) fn strict_fixture(mut self)->Self{
        Arc::get_mut(&mut self.inner).unwrap().strict_fixture=true;
        self
    }
    #[cfg(feature="i1")]
    pub(super) fn observing(&self)->bool{
        #[cfg(test)]
        if self.inner.strict_fixture{return true;}
        self.link().is_some()
    }

    // Kept only through synchronous enqueue. Never held while awaiting an OK.
    #[cfg(feature = "i1")]
    pub(super) fn dispatch(&self) -> Result<Option<std::sync::MutexGuard<'_, ()>>, SessionError> {
        if !self.observing(){return Ok(None);}
        let guard=self.inner.dispatch.lock().map_err(|_|SessionError::Internal)?;
        if self.failed() {return Err(SessionError::Internal);}
        Ok(Some(guard))
    }
    #[cfg(feature = "i1")]
    pub fn failed(&self) -> bool {self.inner.failed.load(std::sync::atomic::Ordering::Acquire)}
    #[cfg(feature = "i1")]
    pub(super) fn fail(&self) {
        if !self.observing(){return;}
        self.inner.failed.store(true,std::sync::atomic::Ordering::Release);
        if let Some(link)=self.link() { link.revoke("enqueue_failed"); }
    }
    #[cfg(feature = "i1")]
    pub(super) fn enqueue(&self, queue:&mut super::Queue<crate::message::Message>, msg:crate::message::Message)
      -> Result<(),SessionError> {
        self.enqueue_ordered(queue,msg).map(|_|())
    }
    #[cfg(feature = "i1")]
    pub(super) fn enqueue_ordered(&self, queue:&mut super::Queue<crate::message::Message>, msg:crate::message::Message)
      -> Result<Option<super::wiring::sub::Order>,SessionError> {
        if !self.observing(){queue.push(msg).ok();return Ok(None);}
        let link = self.link();
        let _order = link.map(|l| l.queue.lock().unwrap());
        if let Some(l)=link { l.check(&msg,false).inspect_err(|_|self.fail())?; }
        let trace = link.map(|_|msg.clone());
        let (result,order)=if let Some(l)=link{
            l.ordered_action(||queue.try_push(msg)).inspect_err(|_|self.fail())?
        }else{(queue.try_push(msg),None)};
        if let (Some(link),Some(msg))=(link,trace) {
            link.control_at(if result.is_ok() {"enqueue"} else {"enqueue_failed"},&msg,order);
        }
        result.map(|_|order).map_err(|_|{ self.fail(); SessionError::Internal })
    }
    #[cfg(feature = "i1")]
    pub(super) fn issue(&self, queue:&mut super::Queue<crate::message::Message>) -> Result<u64,SessionError> {
        let (allocation,order)=if let Some(l)=self.link(){
            l.ordered_action(||self.allocate())?
        }else{(self.allocate(),None)};
        match allocation? {
            RequestIdAllocation::Allocated(id) => {
                if let Some(link)=self.link(){
                    let mut row=serde_json::json!({"kind":"allocate","id":id});
                    if let Some(o)=order{row["order"]=serde_json::json!(o);}
                    link.event(row);
                }
                Ok(id)
            }
            blocked @ RequestIdAllocation::Blocked { max_request_id,.. } => {
                if let Some(link)=self.link(){
                    let mut row=serde_json::json!({"kind":"refused","limit":max_request_id});
                    if let Some(stamp)=order{row["order"]=serde_json::json!(stamp);}
                    link.event(row);
                    link.revoke("request_limit");
                }
                if let Some(msg)=blocked.requests_blocked(){self.enqueue(queue,msg.into())?;}
                Err(SessionError::TooManyRequests)
            }
        }
    }

    /// Create a request-ID manager for one endpoint in a session.
    ///
    /// `local_first_id` is 0 for clients and 1 for servers.
    /// `peer_max` is the peer-advertised MAX_REQUEST_ID from setup.
    /// `our_max` is the MAX_REQUEST_ID we advertised in setup.
    /// `peer_first_id` is 0 if the peer is client, 1 if the peer is server.
    pub fn new(local_first_id: u64, peer_max: u64, our_max: u64, peer_first_id: u64) -> Self {
        Self {
            inner: Arc::new(RequestIdInner {
                #[cfg(all(feature="i1",test))]
                strict_fixture:false,
                #[cfg(feature = "i1")]
                dispatch: Default::default(),
                #[cfg(feature = "i1")]
                failed: Default::default(),
                #[cfg(feature = "i1")]
                link: Default::default(),
                send: Mutex::new(SendState {
                    next: local_first_id,
                    peer_max,
                    blocked_sent_for: None,
                }),
                recv: Mutex::new(RecvState {
                    next_expected: peer_first_id,
                    our_max,
                }),
            }),
        }
    }

    /// Allocate the next outbound request ID.
    ///
    /// If the peer-advertised budget is exhausted, returns `Blocked` with
    /// `should_send_requests_blocked=true` once per max value.
    pub fn allocate(&self) -> Result<RequestIdAllocation, SessionError> {
        let mut send = self.inner.send.lock().map_err(|_| SessionError::Internal)?;

        if send.next >= send.peer_max {
            let should_send_requests_blocked = if send.blocked_sent_for == Some(send.peer_max) {
                false
            } else {
                send.blocked_sent_for = Some(send.peer_max);
                true
            };

            return Ok(RequestIdAllocation::Blocked {
                max_request_id: send.peer_max,
                should_send_requests_blocked,
            });
        }

        let id = send.next;
        send.next = send
            .next
            .checked_add(2)
            .ok_or(SessionError::TooManyRequests)?;
        send.blocked_sent_for = None;
        Ok(RequestIdAllocation::Allocated(id))
    }

    /// Apply a peer MAX_REQUEST_ID update to the outbound allocator.
    pub fn apply_max_request_id(&self, msg: &MaxRequestId) -> Result<(), SessionError> {
        let mut send = self.inner.send.lock().map_err(|_| SessionError::Internal)?;

        #[cfg(feature = "i1")]
        if self.link().is_some_and(|l|l.request_limit()==8192) {
            return Err(SessionError::RoleViolation);
        }
        if msg.request_id <= send.peer_max {
            return Err(SessionError::ProtocolViolation(
                "MAX_REQUEST_ID must be strictly increasing".to_string(),
            ));
        }

        send.peer_max = msg.request_id;
        send.blocked_sent_for = None;
        Ok(())
    }

    /// Validate an incoming new request ID from the peer.
    pub fn validate_incoming(&self, id: u64) -> Result<(), SessionError> {
        let mut recv = self.inner.recv.lock().map_err(|_| SessionError::Internal)?;

        if id != recv.next_expected {
            return Err(SessionError::InvalidRequestId);
        }

        if id >= recv.our_max {
            return Err(SessionError::TooManyRequests);
        }

        recv.next_expected = recv
            .next_expected
            .checked_add(2)
            .ok_or(SessionError::InvalidRequestId)?;
        Ok(())
    }

    /// Handle REQUESTS_BLOCKED from the peer.
    ///
    /// If the peer has consumed our current advertised maximum and reports that
    /// same maximum as blocked, we currently ignore this. In the future, we may
    /// advertise new incremented MAX_REQUEST_ID.
    pub fn handle_requests_blocked(&self, msg: &RequestsBlocked) -> Result<(), SessionError> {
        let recv = self.inner.recv.lock().map_err(|_| SessionError::Internal)?;
        tracing::warn!(
            "got requests blocked, peer max: {}, configured limit: {}, limit hit: {}, ignoring it",
            msg.max_request_id,
            recv.our_max,
            msg.max_request_id == recv.our_max
        );

        Ok(())
    }
}

/// Extract the MAX_REQUEST_ID value from setup parameters (0 if absent).
pub fn max_request_id_from_params(params: &KeyValuePairs) -> u64 {
    use crate::coding::Value;
    use crate::setup::ParameterType;

    params
        .get(ParameterType::MaxRequestId.into())
        .and_then(|kvp| match &kvp.value {
            Value::IntValue(v) => Some(*v),
            _ => None,
        })
        .unwrap_or(0)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::setup::ParameterType;

    fn client_ids(peer_max: u64, our_max: u64) -> RequestId {
        // local client sends even, peer server sends odd
        RequestId::new(0, peer_max, our_max, 1)
    }

    fn server_ids(peer_max: u64, our_max: u64) -> RequestId {
        // local server sends odd, peer client sends even
        RequestId::new(1, peer_max, our_max, 0)
    }

    #[test]
    fn max_request_id_from_params_uses_draft_default_zero() {
        let params = KeyValuePairs::default();

        assert_eq!(max_request_id_from_params(&params), 0);
    }

    #[test]
    fn max_request_id_from_params_reads_setup_value() {
        let mut params = KeyValuePairs::default();
        params.set_intvalue(ParameterType::MaxRequestId.into(), 42);

        assert_eq!(max_request_id_from_params(&params), 42);
    }

    #[test]
    fn client_allocates_even_ids() {
        let ids = client_ids(10, 10);
        assert_eq!(ids.allocate().unwrap(), RequestIdAllocation::Allocated(0));
        assert_eq!(ids.allocate().unwrap(), RequestIdAllocation::Allocated(2));
        assert_eq!(ids.allocate().unwrap(), RequestIdAllocation::Allocated(4));
    }

    #[test]
    fn server_allocates_odd_ids() {
        let ids = server_ids(10, 10);
        assert_eq!(ids.allocate().unwrap(), RequestIdAllocation::Allocated(1));
        assert_eq!(ids.allocate().unwrap(), RequestIdAllocation::Allocated(3));
        assert_eq!(ids.allocate().unwrap(), RequestIdAllocation::Allocated(5));
    }

    #[test]
    fn allocation_blocks_at_peer_max() {
        let ids = client_ids(4, 10);
        assert_eq!(ids.allocate().unwrap(), RequestIdAllocation::Allocated(0));
        assert_eq!(ids.allocate().unwrap(), RequestIdAllocation::Allocated(2));
        assert_eq!(
            ids.allocate().unwrap(),
            RequestIdAllocation::Blocked {
                max_request_id: 4,
                should_send_requests_blocked: true,
            }
        );
    }

    #[test]
    fn requests_blocked_is_stable_for_same_limit() {
        let ids = client_ids(2, 10);
        assert_eq!(ids.allocate().unwrap(), RequestIdAllocation::Allocated(0));
        let first_block = ids.allocate().unwrap();
        assert_eq!(
            first_block,
            RequestIdAllocation::Blocked {
                max_request_id: 2,
                should_send_requests_blocked: true,
            }
        );
        assert_eq!(first_block.requests_blocked().unwrap().max_request_id, 2);

        let second_block = ids.allocate().unwrap();
        assert_eq!(
            second_block,
            RequestIdAllocation::Blocked {
                max_request_id: 2,
                should_send_requests_blocked: false,
            }
        );
        assert!(second_block.requests_blocked().is_none());
    }

    #[test]
    fn max_request_id_must_increase() {
        let ids = client_ids(10, 10);
        assert!(matches!(
            ids.apply_max_request_id(&MaxRequestId { request_id: 10 })
                .unwrap_err(),
            SessionError::ProtocolViolation(_)
        ));
        assert!(matches!(
            ids.apply_max_request_id(&MaxRequestId { request_id: 9 })
                .unwrap_err(),
            SessionError::ProtocolViolation(_)
        ));
    }

    #[test]
    fn max_request_id_increases_allocation_budget() {
        let ids = client_ids(2, 10);
        assert_eq!(ids.allocate().unwrap(), RequestIdAllocation::Allocated(0));
        assert!(matches!(
            ids.allocate().unwrap(),
            RequestIdAllocation::Blocked { .. }
        ));
        ids.apply_max_request_id(&MaxRequestId { request_id: 10 })
            .unwrap();
        assert_eq!(ids.allocate().unwrap(), RequestIdAllocation::Allocated(2));
        assert_eq!(ids.allocate().unwrap(), RequestIdAllocation::Allocated(4));
    }

    #[test]
    fn validates_client_peer_sequence() {
        let ids = server_ids(10, 10);
        ids.validate_incoming(0).unwrap();
        ids.validate_incoming(2).unwrap();
        ids.validate_incoming(4).unwrap();
    }

    #[test]
    fn validates_server_peer_sequence() {
        let ids = client_ids(10, 10);
        ids.validate_incoming(1).unwrap();
        ids.validate_incoming(3).unwrap();
        ids.validate_incoming(5).unwrap();
    }

    #[test]
    fn rejects_wrong_first_id() {
        let ids = server_ids(10, 10);
        assert!(matches!(
            ids.validate_incoming(2).unwrap_err(),
            SessionError::InvalidRequestId
        ));
    }

    #[test]
    fn rejects_skipped_id() {
        let ids = server_ids(10, 10);
        ids.validate_incoming(0).unwrap();
        assert!(matches!(
            ids.validate_incoming(4).unwrap_err(),
            SessionError::InvalidRequestId
        ));
    }

    #[test]
    fn rejects_repeated_id() {
        let ids = server_ids(10, 10);
        ids.validate_incoming(0).unwrap();
        assert!(matches!(
            ids.validate_incoming(0).unwrap_err(),
            SessionError::InvalidRequestId
        ));
    }

    #[test]
    fn rejects_id_at_our_max() {
        let ids = server_ids(10, 4);
        ids.validate_incoming(0).unwrap();
        ids.validate_incoming(2).unwrap();
        assert!(matches!(
            ids.validate_incoming(4).unwrap_err(),
            SessionError::TooManyRequests
        ));
    }

    #[test]
    fn send_and_receive_state_do_not_block_each_other() {
        let ids = client_ids(10, 10);
        let send_ids = ids.clone();
        let recv_ids = ids.clone();

        assert_eq!(
            send_ids.allocate().unwrap(),
            RequestIdAllocation::Allocated(0)
        );
        recv_ids.validate_incoming(1).unwrap();
        assert_eq!(
            send_ids.allocate().unwrap(),
            RequestIdAllocation::Allocated(2)
        );
        recv_ids.validate_incoming(3).unwrap();
    }
}
