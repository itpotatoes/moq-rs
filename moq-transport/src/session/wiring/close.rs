//! One CONNECT close transaction per I2 link. Calling Session::close at both
//! ends claims both WT error slots locally and discards both peer capsules.
use super::*;
use quinn::{SessionError as Wt, WebTransportError::Closed};
use raw::ConnectionError as Quic;
use std::time::Duration;

#[derive(Default)]
pub(super) struct Proof {
    first: OnceLock<Wt>,
    failed: AtomicBool,
}

impl Proof {
    pub(super) fn fail(&self) {
        self.failed.store(true, Ordering::Release);
    }

    // Keep the first typed peer observation, including a nonzero. A later
    // connection-local notification cannot replace it or clear a conflict.
    pub(super) fn observe(&self, wt: &Wt, raw: Option<&Quic>) {
        let reason = match wt {
            Wt::ConnectionError(Quic::LocallyClosed) => match raw {
                None | Some(Quic::LocallyClosed) => return,
                Some(e) => Wt::ConnectionError(e.clone()),
            },
            e => e.clone(),
        };
        let error = SessionError::from(web_transport::Error::Session(reason.clone()));
        if !error.orderly_receive(raw.cloned(), false) {
            self.fail();
        }
        let _ = self.first.set(reason);
    }

    pub(super) fn confirm(&self, original: &SessionError, wt: Option<&Wt>,
                          raw: Option<Quic>, intent: bool) -> bool {
        let peer = match wt {
            None | Some(Wt::ConnectionError(Quic::LocallyClosed)) => self.first.get().or(wt),
            _ => wt,
        };
        !self.failed.load(Ordering::Acquire) && confirmed_close(original, peer, raw, intent)
    }

    pub(super) fn delivered(&self, relay: bool, initiated: bool, raw: Option<&Quic>) -> bool {
        if self.failed.load(Ordering::Acquire)
            || !matches!(self.first.get(), Some(Wt::WebTransportError(Closed(0, _)))) {
            return false;
        }
        match (relay, initiated, raw) {
            // WT run_recv stores the capsule before locally closing Quinn.
            (true, false, Some(Quic::LocallyClosed)) => true,
            // On the initiating client only a peer HTTP/3 application reply
            // corroborates delivery. WT's EOF fallback has an empty payload.
            (false, true, Some(Quic::ApplicationClosed(c))) =>
                quinn::proto::error_from_http3(c.error_code.into_inner()) == Some(0)
                    && !c.reason.is_empty(),
            _ => false,
        }
    }

    // The mapped code at the initiator comes from the HTTP/3 reply. Keep
    // the typed reason distinct from an actual received CONNECT capsule.
    pub(super) fn evidence(&self) -> Value {
        match self.first.get() {
            Some(Wt::WebTransportError(Closed(code, reason))) => json!({
                "webtransport":code,"length":reason.len(),
                "prefix":&reason.as_bytes()[..reason.len().min(16)]}),
            other => other.map(wt_cause).unwrap_or(Value::Null),
        }
    }
}

impl Link {
    /// After the IO join, keep the native session and meter alive for the
    /// asynchronous capsule transfer. All legs share the original join bound.
    pub async fn finish_i2_connection(&self) -> (u64, Result<()>) {
        let now = self.now();
        let deadline = self.drain + 2_000_000;
        let ready = self.i2_meter() && *self.draining.borrow() && now > self.drain && now < deadline;
        let native = self.native.get();
        let mut completed = false;
        if let Some(s) = native.filter(|_| ready) {
            self.begin_i2_end(s);
            let budget = Duration::from_micros(deadline.saturating_sub(self.now()));
            if let Ok(reason) = tokio::time::timeout(budget, s.closed()).await {
                self.proof.observe(&reason, raw::Connection::close_reason(s).as_ref());
                completed = true;
            }
        }
        let wt = native.and_then(|s| s.close_reason());
        let raw = native.and_then(|s| raw::Connection::close_reason(s));
        if let Some(reason) = &wt {
            self.proof.observe(reason, raw.as_ref());
        }
        let local = self.local_close_us();
        // The WT receive task can close Quinn before the driver has sent
        // its reply. Retain the owner and runtime until the pinned driver
        // has handed it to UDP. Never use this as evidence at the client.
        if self.relay && completed && raw::ConnectionStats::i2_reply_handoff()
            && self.proof.delivered(true, local.is_some(), raw.as_ref()) {
            let s = native.expect("completed native close");
            let remaining = Duration::from_micros(deadline.saturating_sub(self.now()));
            completed = tokio::time::timeout(remaining, async {
                while raw::Connection::stats(s).frame_tx.connection_close == 0 {
                    tokio::time::sleep(Duration::from_millis(1)).await;
                }
            }).await.is_ok();
        }
        let at = self.now();
        let accepted = completed && at <= deadline
            && self.proof.delivered(self.relay, local.is_some(), raw.as_ref());
        self.event(json!({"kind":"connection_end","closed":wt.is_some(),"terminal":at,"local_us":local,
            "close":{"first":self.proof.evidence(),"wt":wt.as_ref().map(wt_cause),
                "quinn":raw.as_ref().map(quinn_cause),"accepted":accepted}}));
        (at, if accepted { Ok(()) } else { Err(SessionError::ProtocolViolation("unproved I2 close".into())) })
    }
}

// The pinned I1 dependency never counts a sent close. The inherent method of
// the prepared I2 delta takes precedence; an I1 build keeps the LIVE3 order.
#[allow(dead_code)]
trait NoHandoff {fn i2_reply_handoff()->bool {false}}
impl NoHandoff for raw::ConnectionStats {}
