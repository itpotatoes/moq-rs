//! `PublicationSender::send` keeps the order register → WaitStart → ordinal →
//! enqueue: a registration the session refuses consumes neither the group
//! ordinal nor the last-frame record, so a corrected same-frame retry is
//! accepted with the ordinal the refused attempt did not take. The sender is
//! built directly; no subscription, stream or socket exists.
use super::*;
use crate::session::{OptionalPolicy, PublicationEvent};
use std::sync::atomic::{AtomicU64, Ordering::SeqCst};

const R: u64 = 1_000_000;
struct Clock { now: AtomicU64, events: std::sync::Mutex<Vec<(PublicationMetadata, PublicationEvent)>> }
impl PublicationObserver for Clock {
    fn now_us(&self) -> u64 { self.now.load(SeqCst) }
    fn record(&self, m: &PublicationMetadata, e: PublicationEvent) { self.events.lock().unwrap().push((m.clone(), e)); }
}
fn sender(session: Arc<PublicationSession>, observer: Arc<Clock>) -> (PublicationSender, mpsc::UnboundedReceiver<Queued>) {
    let (tx, rx) = mpsc::unbounded_channel();
    (PublicationSender { tx, session, observer, track: "t0-v8".into(), request: 2, incarnation: 1,
        class: ObjectClass::Enhancement, next_group: 0, last: None }, rx)
}
fn meta(frame: u64, expiry_us: u64) -> PublicationMetadata {
    PublicationMetadata { class: ObjectClass::Enhancement, frame, warmup: false, reference_us: R, expiry_us: Some(expiry_us),
        track: "t0-v8".into(), incarnation: 1, request: 2 }
}

#[test]
fn a_refused_registration_consumes_neither_the_ordinal_nor_the_last_frame() {
    for (policy, refused_expiry) in [(OptionalPolicy::DEFAULT, R + 59_999), (OptionalPolicy::new(500_000, 15_000).unwrap(), R + 60_000)] {
        let a = policy.expiry_age_us();
        let session = Arc::new(PublicationSession::default());
        session.bind_optional_policy(policy).unwrap();
        let clock = Arc::new(Clock { now: AtomicU64::new(R), events: Default::default() });
        let (mut sender, mut rx) = sender(session.clone(), clock.clone());
        let bytes = || Bytes::from(vec![0u8; 32]);
        // Invalid metadata for this session: refused at registration.
        assert!(matches!(sender.send(meta(5, refused_expiry), bytes(), PublicationHold::None), Err(SessionError::Internal)), "a={a}");
        assert!(rx.try_recv().is_err(), "a={a}: nothing was enqueued");
        assert!(clock.events.lock().unwrap().is_empty(), "a={a}: no WaitStart for a refused registration");
        // The corrected same-frame retry is accepted and takes group 0.
        sender.send(meta(5, R + a), bytes(), PublicationHold::None).unwrap();
        let first = rx.try_recv().unwrap();
        assert_eq!((first.group, first.transfer.metadata.frame), (0, 5), "a={a}");
        sender.send(meta(6, R + a), bytes(), PublicationHold::None).unwrap();
        let second = rx.try_recv().unwrap();
        assert_eq!((second.group, second.transfer.metadata.frame), (1, 6), "a={a}");
        // A real repeat is still refused, and it too consumes nothing.
        assert!(matches!(sender.send(meta(6, R + a), bytes(), PublicationHold::None), Err(SessionError::Duplicate)), "a={a}");
        sender.send(meta(7, R + a), bytes(), PublicationHold::None).unwrap();
        assert_eq!(rx.try_recv().unwrap().group, 2, "a={a}");
        let starts = clock.events.lock().unwrap().iter().filter(|(_, e)| matches!(e, PublicationEvent::WaitStart { .. })).count();
        assert_eq!(starts, 3, "a={a}: one WaitStart per accepted registration");
    }
}
