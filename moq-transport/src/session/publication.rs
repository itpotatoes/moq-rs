//! Opt-in application-aware publication. Legacy serve paths are unchanged.
//! Byte admission is session-wide and is NOT an end-to-end buffer bound.
use std::{collections::BTreeMap, sync::{Arc, Mutex}, task::{Poll, Waker}, time::Duration};
use super::{DataPriorityMapping, SessionError};

pub const PUBLICATION_LIMIT_BYTES: u64 = 2_000_000;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ObjectClass { Haptic, Control, Base, Enhancement }
impl ObjectClass {
    pub const fn priority(self) -> u8 {
        match self { Self::Haptic => 0, Self::Control => 1, Self::Base => 2, Self::Enhancement => 3 }
    }
    pub const fn quinn_priority(self) -> i32 { DataPriorityMapping::MoqtV2.to_quinn(self.priority()) }
    pub const fn expiry_delay_us(self) -> Option<u64> {
        match self { Self::Haptic | Self::Control => None, Self::Base => Some(75_000), Self::Enhancement => Some(60_000) }
    }
    pub const fn long_lived(self) -> bool { matches!(self, Self::Haptic | Self::Control) }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PublicationMetadata {
    pub class: ObjectClass,
    pub frame: u64,
    pub warmup: bool,
    pub reference_us: u64,
    pub expiry_us: Option<u64>,
    pub track: String,
    pub incarnation: u64,
    pub request: u64,
}
impl PublicationMetadata {
    pub fn validate(&self) -> Result<(), SessionError> {
        let expected = match self.class.expiry_delay_us() {
            Some(delay) => Some(self.reference_us.checked_add(delay).ok_or(SessionError::Internal)?),
            None => None,
        };
        if self.track.is_empty() || self.incarnation == 0 || self.expiry_us != expected {
            return Err(SessionError::Internal);
        }
        Ok(())
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PublicationStage { Waiting, Admitted, Opening, Writing, AckWaiting, Closed }
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum PublicationEvent {
    WaitStart { bytes: u64 },
    WaitEnd { outcome: &'static str, charge: u64 },
    Expiry { stage: PublicationStage, released: u64 },
    Cancellation { stage: PublicationStage, released: u64, waiter_unregistered: bool, retained_quic_bytes: Option<u64> },
    Reset { stage: PublicationStage, released: u64, outcome: &'static str },
    Handoff { bytes: u64 },
    Close { released: u64, outcome: &'static str },
}
/// Implementations use the application's CLOCK_MONOTONIC epoch. Record must
/// enqueue evidence without waiting on network or disk; never call the gate.
pub trait PublicationObserver: Send + Sync + 'static {
    fn now_us(&self) -> u64;
    fn record(&self, object: &PublicationMetadata, event: PublicationEvent);
    /// Optional deterministic test synchronization; no production log row or
    /// scheduling policy is implied by entering a stage.
    fn stage(&self, _object: &PublicationMetadata, _stage: PublicationStage) {}
    /// Telemetry only, immediately before/after the wrapper's combined
    /// allocation-and-header call. Defaults preserve existing observers.
    fn open_begin(&self, _object: &PublicationMetadata) {}
    fn open_return(&self, _object: &PublicationMetadata) {}
    fn open_error(&self, _object: &PublicationMetadata, _session_end: bool) {}
    fn write_begin(&self, _object: &PublicationMetadata) {}
}

#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub struct PublicationBalance {
    pub admitted_bytes: u64,
    pub released_bytes: u64,
    pub outstanding_bytes: u64,
    pub waiters: u64,
    pub streams: u64,
}
struct Waiter { frame: u64, track: String, incarnation: u64, bytes: u64, waker: Option<Waker> }
#[derive(Default)]
struct State {
    next: u64,
    waiting: BTreeMap<u64, Waiter>,
    charged: u64,
    balance: PublicationBalance,
}
#[derive(Default)]
pub struct PublicationSession { state: Mutex<State> }
impl PublicationSession {
    pub fn balance(&self) -> PublicationBalance {
        let s = self.state.lock().unwrap();
        PublicationBalance { waiters: s.waiting.len() as u64, ..s.balance }
    }
    fn selected(s: &State) -> Option<u64> {
        s.waiting.iter().min_by(|(_,a),(_,b)| b.frame.cmp(&a.frame)
            .then_with(|| a.track.as_bytes().cmp(b.track.as_bytes()))
            .then_with(|| a.incarnation.cmp(&b.incarnation))).map(|(id,_)| *id)
    }
    fn fits(s: &State, bytes: u64) -> bool {
        s.charged == 0 || bytes <= PUBLICATION_LIMIT_BYTES.saturating_sub(s.balance.outstanding_bytes)
            && s.balance.outstanding_bytes <= PUBLICATION_LIMIT_BYTES
    }
    fn wake(s: &State) -> Option<Waker> {
        let w = s.waiting.get(&Self::selected(s)?)?;
        if Self::fits(s, w.bytes) { w.waker.clone() } else { None }
    }
    pub(super) fn register(self: &Arc<Self>, metadata: PublicationMetadata, bytes: u64,
        observer: Arc<dyn PublicationObserver>) -> Result<Transfer, SessionError> {
        metadata.validate()?;
        let waiting = metadata.class == ObjectClass::Enhancement;
        let id = {
            let mut s = self.state.lock().unwrap();
            let id = s.next;
            s.next = s.next.checked_add(1).ok_or(SessionError::Internal)?;
            if waiting {
                s.waiting.insert(id, Waiter { frame: metadata.frame, track: metadata.track.clone(),
                    incarnation: metadata.incarnation, bytes, waker: None });
            }
            id
        };
        let transfer = Transfer { session: self.clone(), metadata, observer, id, bytes,
            stage: if waiting { PublicationStage::Waiting } else { PublicationStage::Admitted },
            charge: 0, terminal: false, output: None };
        if waiting { transfer.emit(PublicationEvent::WaitStart { bytes }); }
        Ok(transfer)
    }
    pub(super) fn stream_opened(&self) { self.state.lock().unwrap().balance.streams += 1; }
    pub(super) fn stream_closed(&self) { self.state.lock().unwrap().balance.streams -= 1; }
}

pub(super) struct Transfer {
    pub session: Arc<PublicationSession>,
    pub metadata: PublicationMetadata,
    pub observer: Arc<dyn PublicationObserver>,
    id: u64,
    pub bytes: u64,
    pub stage: PublicationStage,
    charge: u64,
    terminal: bool,
    pub output: Option<PublicationOutput>,
}
/// Dropping a stream is distinct from releasing a byte charge. Transfer owns
/// writing reset; an ACK-waiting drop deliberately leaves retained QUIC bytes
/// unknown rather than claiming they vanished with a permit.
pub(super) struct PublicationOutput {
    pub writer: super::Writer,
    pub session: Arc<PublicationSession>,
}
impl Drop for PublicationOutput {
    fn drop(&mut self) { self.session.stream_closed(); }
}
impl Transfer {
    pub fn emit(&self, event: PublicationEvent) { self.observer.record(&self.metadata, event); }
    pub fn expired(&self) -> bool { self.metadata.expiry_us.is_some_and(|t| self.observer.now_us() >= t) }
    pub async fn expiry_timer(&self) {
        match self.metadata.expiry_us {
            None => std::future::pending::<()>().await,
            Some(expiry) => loop {
                let now = self.observer.now_us();
                if now >= expiry { return; }
                tokio::time::sleep(Duration::from_micros(expiry - now)).await;
            },
        }
    }
    pub async fn admit(&mut self) -> bool {
        if self.expired() { self.expire(); return false; }
        if self.stage != PublicationStage::Waiting { return true; }
        let admitted = tokio::select! {
            biased;
            _ = self.expiry_timer() => false,
            yes = std::future::poll_fn(|cx| {
                let mut s = self.session.state.lock().unwrap();
                s.waiting.get_mut(&self.id).unwrap().waker = Some(cx.waker().clone());
                if self.expired() { return Poll::Ready(false); }
                if PublicationSession::selected(&s) != Some(self.id) || !PublicationSession::fits(&s, self.bytes) {
                    return Poll::Pending;
                }
                s.waiting.remove(&self.id);
                s.charged += 1;
                s.balance.admitted_bytes += self.bytes;
                s.balance.outstanding_bytes += self.bytes;
                let wake = PublicationSession::wake(&s);
                drop(s);
                if let Some(wake) = wake { wake.wake(); }
                Poll::Ready(true)
            }) => yes,
        };
        if admitted {
            self.charge = self.bytes;
            self.stage = PublicationStage::Admitted;
            self.emit(PublicationEvent::WaitEnd { outcome: "admitted", charge: self.charge });
        } else { self.expire(); }
        admitted
    }
    fn release(&mut self) -> u64 {
        let mut s = self.session.state.lock().unwrap();
        s.waiting.remove(&self.id);
        let charge = std::mem::take(&mut self.charge);
        if charge != 0 {
            s.charged -= 1;
            s.balance.outstanding_bytes -= charge;
            s.balance.released_bytes += charge;
        }
        let wake = PublicationSession::wake(&s);
        drop(s);
        if let Some(wake) = wake { wake.wake(); }
        charge
    }
    fn reset_writing(&mut self) {
        if self.stage == PublicationStage::Writing {
            if let Some(output) = self.output.as_mut() {
                output.writer.reset(0x2);
                // One release row owns the charge; the reset row is zero to
                // prevent summing it twice with the terminal cause row.
                self.emit(PublicationEvent::Reset { stage: self.stage, released: 0, outcome: "requested" });
            }
        }
    }
    pub fn expire(&mut self) {
        if self.terminal { return; }
        assert!(!matches!(self.stage, PublicationStage::AckWaiting | PublicationStage::Closed));
        self.reset_writing();
        let released = self.release();
        if self.stage == PublicationStage::Waiting {
            self.emit(PublicationEvent::WaitEnd { outcome: "expired", charge: 0 });
        }
        self.emit(PublicationEvent::Expiry { stage: self.stage, released });
        if self.output.take().is_some() {
            self.emit(PublicationEvent::Close { released: 0, outcome: "reset_requested_local_handle_closed" });
        }
        self.terminal = true;
    }
    pub fn handed_off(&mut self) {
        self.stage = PublicationStage::AckWaiting;
        self.emit(PublicationEvent::Handoff { bytes: self.bytes });
    }
    pub fn close(&mut self, outcome: &'static str) {
        if self.terminal { return; }
        let released = self.release();
        self.emit(PublicationEvent::Close { released, outcome });
        self.stage = PublicationStage::Closed;
        self.terminal = true;
    }
}
impl Drop for Transfer {
    fn drop(&mut self) {
        if self.terminal { return; }
        self.reset_writing();
        let released = self.release();
        let waiting = self.stage == PublicationStage::Waiting;
        if waiting { self.emit(PublicationEvent::WaitEnd { outcome: "cancelled", charge: 0 }); }
        self.emit(PublicationEvent::Cancellation { stage: self.stage, released,
            waiter_unregistered: waiting, retained_quic_bytes: None });
        if self.output.take().is_some() {
            self.emit(PublicationEvent::Close { released: 0, outcome: "local_handle_closed_retained_quic_unknown" });
        }
    }
}

#[cfg(test)]
mod frozen_fixture;
#[cfg(test)]
mod frozen_tests;

#[cfg(test)]
mod tests {
    use super::*;
    use futures::poll;
    struct Trace { now: std::sync::atomic::AtomicU64, events: Mutex<Vec<(PublicationMetadata,PublicationEvent)>> }
    impl PublicationObserver for Trace {
        fn now_us(&self) -> u64 { self.now.load(std::sync::atomic::Ordering::SeqCst) }
        fn record(&self, m: &PublicationMetadata, e: PublicationEvent) { self.events.lock().unwrap().push((m.clone(),e)); }
    }
    fn trace() -> Arc<Trace> { Arc::new(Trace { now: std::sync::atomic::AtomicU64::new(0), events: Mutex::new(Vec::new()) }) }
    fn meta(class: ObjectClass, frame: u64, track: &str, incarnation: u64) -> PublicationMetadata {
        PublicationMetadata { class, frame, track: track.into(), incarnation, request: incarnation*2,
            warmup: false, reference_us: 0, expiry_us: class.expiry_delay_us() }
    }
    #[test]
    fn session_priority_order_and_expiry_contract() {
        let classes = [ObjectClass::Haptic,ObjectClass::Control,ObjectClass::Base,ObjectClass::Enhancement];
        assert_eq!(classes.map(ObjectClass::priority), [0,1,2,3]);
        assert_eq!(classes.map(ObjectClass::quinn_priority), [255,254,253,252]);
        for class in classes {
            let mut m = meta(class, 0, "x", 1); m.validate().unwrap();
            m.expiry_us = Some(123); assert!(m.validate().is_err());
        }
    }
    #[tokio::test]
    async fn waiting_order_is_frame_then_bytewise_name_then_incarnation() {
        let session = Arc::new(PublicationSession::default()); let trace = trace();
        let mut blocker = session.register(meta(ObjectClass::Enhancement,0,"block",1),PUBLICATION_LIMIT_BYTES,trace.clone()).unwrap();
        assert!(blocker.admit().await);
        // No wire group number exists in this interface.
        let mut transfers: Vec<_> = [(11,"t10-v8",1),(10,"t2-v8",1),(11,"t10-v8",2),(11,"t2-v8",2)]
            .into_iter().map(|(f,t,i)| session.register(meta(ObjectClass::Enhancement,f,t,i),PUBLICATION_LIMIT_BYTES,trace.clone()).unwrap()).collect();
        for transfer in &mut transfers { assert!(poll!(Box::pin(transfer.admit())).is_pending()); }
        drop(blocker);
        for selected in [0,2,3,1] {
            assert!(matches!(poll!(Box::pin(transfers[selected].admit())),Poll::Ready(true)));
            transfers[selected].close("acked");
        }
        assert_eq!(session.balance().outstanding_bytes, 0);
        assert_eq!(session.balance().waiters, 0);
    }
    #[tokio::test]
    async fn classes_bypass_full_gate_and_oversize_is_alone() {
      for bytes in [PUBLICATION_LIMIT_BYTES,PUBLICATION_LIMIT_BYTES+1] {
        let s=Arc::new(PublicationSession::default()); let t=trace();
        let mut big=s.register(meta(ObjectClass::Enhancement,0,"big",1),bytes,t.clone()).unwrap();
        assert!(big.admit().await);
        let mut wait=s.register(meta(ObjectClass::Enhancement,1,"wait",1),1,t.clone()).unwrap();
        assert!(poll!(Box::pin(wait.admit())).is_pending());
        for class in [ObjectClass::Base,ObjectClass::Control,ObjectClass::Haptic] {
            let mut bypass=s.register(meta(class,0,"bypass",1),PUBLICATION_LIMIT_BYTES,t.clone()).unwrap();
            assert!(matches!(poll!(Box::pin(bypass.admit())),Poll::Ready(true)));
        }
        assert_eq!(s.balance().outstanding_bytes,bytes);
        drop(big); assert!(wait.admit().await); drop(wait);
        assert_eq!(s.balance().admitted_bytes,s.balance().released_bytes);
      }
    }
    #[tokio::test]
    async fn reference_expiry_and_cancellation_release_every_pre_handoff_stage_once() {
        for stage in [PublicationStage::Waiting,PublicationStage::Admitted,PublicationStage::Opening,PublicationStage::Writing,PublicationStage::AckWaiting] {
            for cancel in [false,true] {
                if !cancel && stage==PublicationStage::AckWaiting { continue; }
                let s=Arc::new(PublicationSession::default()); let t=trace();
                let mut x=s.register(meta(ObjectClass::Enhancement,4,"x",1),42,t.clone()).unwrap();
                if stage!=PublicationStage::Waiting { assert!(x.admit().await); x.stage=stage; }
                if !cancel { t.now.store(60_000, std::sync::atomic::Ordering::SeqCst); assert!(x.expired()); x.expire(); }
                drop(x);
                let b=s.balance(); assert_eq!((b.outstanding_bytes,b.waiters),(0,0)); assert_eq!(b.admitted_bytes,b.released_bytes);
                let events=t.events.lock().unwrap();
                assert_eq!(events.iter().filter(|(_,e)| matches!(e,PublicationEvent::Expiry{..}|PublicationEvent::Cancellation{..})).count(),1);
                assert!(events.iter().any(|(_,e)| match e { PublicationEvent::Expiry{stage:s,..}|PublicationEvent::Cancellation{stage:s,..} => *s==stage, _=>false }));
            }
        }
        // Availability now=60ms cannot reset a ref=0 budget.
        let s=Arc::new(PublicationSession::default()); let t=trace();
        t.now.store(60_000, std::sync::atomic::Ordering::SeqCst);
        let mut x=s.register(meta(ObjectClass::Enhancement,0,"late",1),42,t).unwrap();
        assert!(!x.admit().await); assert_eq!(s.balance().admitted_bytes,0);
    }
}
