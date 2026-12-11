//! Run-time pair (c, a) of the optional path: accepted values, bind-once,
//! every cap at equality and ±1 B, the isolated-oversize rule, an exhausted
//! gate waking the next eligible waiter, cancellation, and every age at
//! equality and ±1 µs in each timer path reachable without a connection.
//! A fake clock and no writer: nothing here opens a stream or a socket.
use super::*;
use futures::{poll, task::ArcWake};
use std::{future::Future, sync::atomic::{AtomicU64, AtomicUsize, Ordering::SeqCst}, task::Context};

const R: u64 = 1_000_000;

struct Clock { now: AtomicU64, events: Mutex<Vec<(PublicationMetadata, PublicationEvent)>> }
impl PublicationObserver for Clock {
    fn now_us(&self) -> u64 { self.now.load(SeqCst) }
    fn record(&self, m: &PublicationMetadata, e: PublicationEvent) { self.events.lock().unwrap().push((m.clone(), e)); }
}
impl Clock {
    fn set(&self, now: u64) { self.now.store(now, SeqCst); }
    fn of(&self, track: &str, frame: u64) -> Vec<PublicationEvent> {
        self.events.lock().unwrap().iter().filter(|(m, _)| m.track == track && m.frame == frame).map(|(_, e)| e.clone()).collect()
    }
}
fn clock(now: u64) -> Arc<Clock> { Arc::new(Clock { now: AtomicU64::new(now), events: Mutex::new(Vec::new()) }) }
/// The publisher binary's sequence: bind, read back for the binding row, and
/// the engine's freeze at the start of `run`.
fn bound(c: u64, a: u64) -> Arc<PublicationSession> {
    let s = PublicationSession::default();
    let policy = OptionalPolicy::new(c, a).unwrap();
    s.bind_optional_policy(policy).unwrap();
    assert_eq!(s.optional_policy(), policy);
    assert_eq!(s.freeze_optional_policy(), policy);
    Arc::new(s)
}
fn opt(frame: u64, track: &str, a: u64) -> PublicationMetadata {
    PublicationMetadata { class: ObjectClass::Enhancement, frame, warmup: false, reference_us: R, expiry_us: Some(R + a),
        track: track.into(), incarnation: 1, request: 2 }
}
fn other(class: ObjectClass, frame: u64, track: &str) -> PublicationMetadata {
    let expiry_us = (class == ObjectClass::Base).then_some(R + BASE_EXPIRY_AGE_US);
    PublicationMetadata { class, frame, warmup: false, reference_us: R, expiry_us, track: track.into(), incarnation: 1, request: 2 }
}
struct Count(AtomicUsize);
impl ArcWake for Count { fn wake_by_ref(arc: &Arc<Self>) { arc.0.fetch_add(1, SeqCst); } }
fn counter() -> Arc<Count> { Arc::new(Count(AtomicUsize::new(0))) }
fn woken(c: &Arc<Count>) -> usize { c.0.load(SeqCst) }
fn poll_once(t: &mut Transfer, c: &Arc<Count>) -> Poll<bool> {
    let waker = futures::task::waker(c.clone());
    let mut cx = Context::from_waker(&waker);
    let mut admit = Box::pin(t.admit());
    admit.as_mut().poll(&mut cx)
}
fn settled(s: &PublicationSession) {
    let b = s.balance();
    assert_eq!((b.outstanding_bytes, b.waiters), (0, 0), "{b:?}");
    assert_eq!(b.admitted_bytes, b.released_bytes, "{b:?}");
}
fn waited_and_expired(bytes: u64) -> Vec<PublicationEvent> {
    vec![PublicationEvent::WaitStart { bytes }, PublicationEvent::WaitEnd { outcome: "expired", charge: 0 },
        PublicationEvent::Expiry { stage: PublicationStage::Waiting, released: 0 }]
}

#[test]
fn only_the_listed_values_construct_a_policy() {
    assert_eq!(OPTIONAL_GATE_BYTES_ACCEPTED, [500_000, 1_000_000, 2_000_000]);
    assert_eq!(OPTIONAL_EXPIRY_AGES_US_ACCEPTED, [15_000, 30_000, 45_000, 60_000]);
    for c in OPTIONAL_GATE_BYTES_ACCEPTED {
        for a in OPTIONAL_EXPIRY_AGES_US_ACCEPTED {
            let p = OptionalPolicy::new(c, a).unwrap();
            assert_eq!((p.gate_bytes(), p.expiry_age_us()), (c, a));
            assert_eq!(p.expiry_delay_us(ObjectClass::Enhancement), Some(a));
            assert_eq!(p.expiry_delay_us(ObjectClass::Base), Some(75_000), "base is not a run-time parameter");
            assert_eq!((p.expiry_delay_us(ObjectClass::Haptic), p.expiry_delay_us(ObjectClass::Control)), (None, None));
            assert_eq!(OptionalPolicy::from_options(Some(c), Some(a)).unwrap(), p);
        }
    }
    for bad in [0, 1, 499_999, 500_001, 999_999, 1_000_001, 1_500_000, 1_999_999, 2_000_001, 4_000_000, u64::MAX] {
        assert!(OptionalPolicy::new(bad, 60_000).is_err(), "gate {bad}");
        assert!(OptionalPolicy::from_options(Some(bad), None).is_err(), "gate {bad}");
    }
    for bad in [0, 1, 14_999, 15_001, 29_999, 30_001, 44_999, 45_001, 59_999, 60_001, 75_000, 90_000, u64::MAX] {
        assert!(OptionalPolicy::new(2_000_000, bad).is_err(), "age {bad}");
        assert!(OptionalPolicy::from_options(None, Some(bad)).is_err(), "age {bad}");
    }
    assert_eq!(OptionalPolicy::DEFAULT, OptionalPolicy::new(2_000_000, 60_000).unwrap());
    assert_eq!(OptionalPolicy::from_options(None, None).unwrap(), OptionalPolicy::DEFAULT);
    assert_eq!(OptionalPolicy::default(), OptionalPolicy::DEFAULT);
    assert_eq!(OptionalPolicy::from_options(Some(500_000), None).unwrap(), OptionalPolicy::new(500_000, 60_000).unwrap());
    assert_eq!(OptionalPolicy::from_options(None, Some(15_000)).unwrap(), OptionalPolicy::new(2_000_000, 15_000).unwrap());
    for class in [ObjectClass::Haptic, ObjectClass::Control, ObjectClass::Base, ObjectClass::Enhancement] {
        assert_eq!(class.expiry_delay_us(), OptionalPolicy::DEFAULT.expiry_delay_us(class), "frozen per-class helper");
    }
    assert_eq!(OptionalPolicy::DEFAULT.expiry_us(ObjectClass::Enhancement, u64::MAX - 60_000).unwrap(), Some(u64::MAX));
    assert!(OptionalPolicy::new(2_000_000, 15_000).unwrap().expiry_us(ObjectClass::Enhancement, u64::MAX - 14_999).is_err());
}

#[test]
fn the_pair_binds_once_and_only_before_any_registration() {
    let p = OptionalPolicy::new(500_000, 15_000).unwrap();
    let s = PublicationSession::default();
    assert_eq!(s.optional_policy(), OptionalPolicy::DEFAULT, "an unbound session keeps the frozen defaults");
    s.bind_optional_policy(p).unwrap();
    assert_eq!(s.optional_policy(), p);
    assert!(s.bind_optional_policy(p).is_err(), "a second bind is refused, even with the same pair");
    assert!(s.bind_optional_policy(OptionalPolicy::DEFAULT).is_err());
    assert_eq!(s.freeze_optional_policy(), p);
    assert_eq!(s.optional_policy(), p);
    for class in [ObjectClass::Haptic, ObjectClass::Control, ObjectClass::Base, ObjectClass::Enhancement] {
        let s = Arc::new(PublicationSession::default());
        let used = s.register(with_default_age(other(class, 1, "t0-v8")), 10, clock(R)).unwrap();
        assert!(s.bind_optional_policy(p).is_err(), "{class:?}: a registration fixes the default");
        drop(used);
        assert!(s.bind_optional_policy(p).is_err(), "{class:?}: also after the object is gone");
        assert_eq!(s.optional_policy(), OptionalPolicy::DEFAULT);
    }
    let s = PublicationSession::default();
    assert_eq!(s.freeze_optional_policy(), OptionalPolicy::DEFAULT);
    assert!(s.bind_optional_policy(p).is_err(), "frozen by the engine before the binary bound");
    // A refused registration registers nothing and so does not fix the pair.
    let s = Arc::new(PublicationSession::default());
    assert!(s.register(opt(1, "t0-v8", 15_000), 10, clock(R)).is_err(), "default session refuses r + 15,000");
    s.bind_optional_policy(p).unwrap();
    assert!(s.register(opt(1, "t0-v8", 15_000), 10, clock(R)).is_ok());
}
/// The frozen default expiry for this object's class.
fn with_default_age(mut m: PublicationMetadata) -> PublicationMetadata {
    m.expiry_us = OptionalPolicy::DEFAULT.expiry_us(m.class, m.reference_us).unwrap();
    m
}

#[tokio::test]
async fn every_cap_at_equality_and_one_byte_either_side() {
    for c in OPTIONAL_GATE_BYTES_ACCEPTED {
        for a in [15_000, 60_000] {
            for (bytes, fits) in [(c - 2, true), (c - 1, true), (c, false), (c + 1, false)] {
                let s = bound(c, a); let t = clock(R);
                let mut holder = s.register(opt(1, "t0-v8", a), 1, t.clone()).unwrap();
                assert!(holder.admit().await, "c={c}");
                let mut x = s.register(opt(2, "t1-v8", a), bytes, t.clone()).unwrap();
                let polled = poll_once(&mut x, &counter());
                assert_eq!(polled.is_ready(), fits, "c={c} a={a}: 1 B held + {bytes} B");
                if fits { assert_eq!(s.balance().outstanding_bytes, 1 + bytes, "c={c}"); }
                drop(x); drop(holder);
                settled(&s);
            }
            for bytes in [c - 1, c, c + 1] {
                let s = bound(c, a); let t = clock(R);
                let mut x = s.register(opt(1, "t0-v8", a), bytes, t.clone()).unwrap();
                assert!(x.admit().await, "c={c}: {bytes} B with no charge held");
                assert_eq!(s.balance().outstanding_bytes, bytes, "c={c}");
                x.close("acked");
                assert_eq!(t.of("t0-v8", 1).last(), Some(&PublicationEvent::Close { released: bytes, outcome: "acked" }));
                settled(&s);
            }
        }
    }
}

#[tokio::test]
async fn isolated_oversize_and_an_exhausted_gate_wake_the_next_eligible_waiter() {
    for c in OPTIONAL_GATE_BYTES_ACCEPTED {
        let a = 30_000;
        // Isolated oversize: waits while any charge is held, then enters alone.
        let s = bound(c, a); let t = clock(R);
        let mut small = s.register(opt(1, "t0-v8", a), 1, t.clone()).unwrap();
        assert!(small.admit().await);
        let mut big = s.register(opt(2, "t1-v8", a), c + 1, t.clone()).unwrap();
        let big_w = counter();
        assert!(poll_once(&mut big, &big_w).is_pending(), "c={c}");
        small.close("acked");
        assert_eq!(woken(&big_w), 1, "c={c}");
        assert!(matches!(poll_once(&mut big, &big_w), Poll::Ready(true)), "c={c}");
        let mut tiny = s.register(opt(3, "t2-v8", a), 1, t.clone()).unwrap();
        let tiny_w = counter();
        assert!(poll_once(&mut tiny, &tiny_w).is_pending(), "c={c}: the oversize charge lasts until release");
        big.close("acked");
        assert_eq!(woken(&tiny_w), 1, "c={c}");
        assert!(tiny.admit().await);
        tiny.close("acked");
        settled(&s);
        // Exhausted gate: exactly c held; only the selected (newest) waiter is woken.
        let s = bound(c, a); let t = clock(R);
        let mut full = s.register(opt(0, "t0-v8", a), c, t.clone()).unwrap();
        assert!(full.admit().await, "c={c}: exactly c fits alone");
        let mut older = s.register(opt(4, "t3-v8", a), 1, t.clone()).unwrap();
        let mut newer = s.register(opt(5, "t3-v8", a), 1, t.clone()).unwrap();
        let (older_w, newer_w) = (counter(), counter());
        assert!(poll_once(&mut older, &older_w).is_pending(), "c={c}");
        assert!(poll_once(&mut newer, &newer_w).is_pending(), "c={c}: the gate is exhausted");
        full.close("acked");
        assert_eq!((woken(&older_w), woken(&newer_w)), (0, 1), "c={c}");
        assert!(matches!(poll_once(&mut newer, &newer_w), Poll::Ready(true)), "c={c}");
        assert_eq!(woken(&older_w), 1, "c={c}: the next eligible waiter is woken");
        assert!(matches!(poll_once(&mut older, &older_w), Poll::Ready(true)), "c={c}");
        older.close("acked"); newer.close("acked");
        settled(&s);
    }
}

#[tokio::test]
async fn cancellation_under_every_cap_unregisters_releases_and_wakes() {
    for c in OPTIONAL_GATE_BYTES_ACCEPTED {
        let a = 45_000;
        let s = bound(c, a); let t = clock(R);
        let mut full = s.register(opt(0, "t0-v8", a), c, t.clone()).unwrap();
        assert!(full.admit().await);
        let mut newer = s.register(opt(2, "t1-v8", a), 1, t.clone()).unwrap();
        let mut older = s.register(opt(1, "t1-v8", a), 1, t.clone()).unwrap();
        let older_w = counter();
        assert!(poll_once(&mut newer, &counter()).is_pending());
        assert!(poll_once(&mut older, &older_w).is_pending());
        drop(newer);
        assert_eq!(t.of("t1-v8", 2).last(), Some(&PublicationEvent::Cancellation { stage: PublicationStage::Waiting,
            released: 0, waiter_unregistered: true, retained_quic_bytes: None }), "c={c}");
        assert_eq!((s.balance().waiters, woken(&older_w)), (1, 0), "c={c}: the gate is still exhausted");
        full.stage = PublicationStage::Writing;
        drop(full);
        assert_eq!(t.of("t0-v8", 0).last(), Some(&PublicationEvent::Cancellation { stage: PublicationStage::Writing,
            released: c, waiter_unregistered: false, retained_quic_bytes: None }), "c={c}");
        assert_eq!(woken(&older_w), 1, "c={c}");
        assert!(older.admit().await);
        drop(older);
        settled(&s);
    }
}

#[tokio::test]
async fn every_age_at_equality_and_one_microsecond_either_side() {
    for a in OPTIONAL_EXPIRY_AGES_US_ACCEPTED {
        let c = 500_000;
        let e = R + a;
        // Registration validates r + a; base keeps r + 75,000.
        let s = bound(c, a); let t = clock(R);
        for (expiry, ok) in [(e - 1, false), (e, true), (e + 1, false)] {
            let mut m = opt(1, "t0-v8", a); m.expiry_us = Some(expiry);
            assert_eq!(s.register(m, 10, t.clone()).is_ok(), ok, "a={a}: optional expiry {expiry}");
        }
        if a != 60_000 { assert!(s.register(opt(1, "t0-v8", 60_000), 10, t.clone()).is_err(), "a={a}: the default age is refused"); }
        for (expiry, ok) in [(R + 74_999, false), (R + 75_000, true), (R + 75_001, false), (e, false)] {
            let mut m = other(ObjectClass::Base, 1, "base"); m.expiry_us = Some(expiry);
            assert_eq!(s.register(m, 10, t.clone()).is_ok(), ok, "a={a}: base expiry {expiry}");
        }
        settled(&s);
        // Entry check of the waiting path.
        for (now, enters) in [(e - 1, true), (e, false), (e + 1, false)] {
            let s = bound(c, a); let t = clock(now);
            let mut x = s.register(opt(5, "t3-v8", a), 10, t.clone()).unwrap();
            assert_eq!(x.admit().await, enters, "a={a}: entry at {now}");
            if !enters { assert_eq!(t.of("t3-v8", 5), waited_and_expired(10), "a={a}"); }
            drop(x);
            settled(&s);
        }
        // Waiting timer while the gate is held.
        for fire in [e, e + 1] {
            let s = bound(c, a); let t = clock(R);
            let mut blocker = s.register(opt(4, "block", a), c, t.clone()).unwrap();
            assert!(blocker.admit().await);
            let mut x = s.register(opt(5, "t3-v8", a), 10, t.clone()).unwrap();
            {
                let mut admit = Box::pin(x.admit());
                t.set(e - 1);
                assert!(poll!(admit.as_mut()).is_pending(), "a={a}: one microsecond before expiry");
                t.set(fire);
                assert!(!admit.await, "a={a}: waiting expiry at {fire}");
            }
            assert_eq!(t.of("t3-v8", 5), waited_and_expired(10), "a={a}");
            assert_eq!(s.balance().outstanding_bytes, c, "a={a}");
            drop(x); blocker.close("acked");
            settled(&s);
        }
        // The checks that the open/write path makes after admission and after
        // the payload write (`expired()`), and the release of `expire()`.
        for stage in [PublicationStage::Admitted, PublicationStage::Opening, PublicationStage::Writing] {
            let s = bound(c, a); let t = clock(R);
            let mut x = s.register(opt(6, "t4-v8", a), 10, t.clone()).unwrap();
            assert!(x.admit().await);
            x.stage = stage;
            for (now, expired) in [(e - 1, false), (e, true), (e + 1, true)] {
                t.set(now);
                assert_eq!(x.expired(), expired, "a={a} {stage:?} at {now}");
            }
            x.expire();
            assert_eq!(t.of("t4-v8", 6).last(), Some(&PublicationEvent::Expiry { stage, released: 10 }), "a={a} {stage:?}");
            drop(x);
            settled(&s);
        }
        // Base is unaffected by a; an ACK wait is closed, never expired.
        let s = bound(c, a); let t = clock(R);
        let b = s.register(other(ObjectClass::Base, 7, "base"), 10, t.clone()).unwrap();
        for (now, expired) in [(R + 74_999, false), (R + 75_000, true)] { t.set(now); assert_eq!(b.expired(), expired, "a={a} base"); }
        drop(b);
        t.set(R);
        let mut x = s.register(opt(8, "t5-v8", a), 10, t.clone()).unwrap();
        assert!(x.admit().await);
        x.stage = PublicationStage::Writing;
        x.handed_off();
        t.set(e + 1);
        x.close("acked");
        assert!(!t.of("t5-v8", 8).iter().any(|e| matches!(e, PublicationEvent::Expiry { .. })), "a={a}");
        settled(&s);
    }
}

/// Partial release at equality: with c held as two halves and a third half
/// waiting, releasing one half leaves exactly c/2 outstanding, so the waiter
/// fits at equality and the release must wake it (and only then may it enter).
#[tokio::test]
async fn partial_release_to_equality_wakes_the_selected_waiter_under_every_cap() {
    for c in OPTIONAL_GATE_BYTES_ACCEPTED {
        let a = 30_000;
        for (extra, fits) in [(0, true), (1, false)] {
            let s = bound(c, a); let t = clock(R);
            let mut h1 = s.register(opt(0, "t0-v8", a), c / 2, t.clone()).unwrap();
            assert!(h1.admit().await, "c={c}");
            let mut h2 = s.register(opt(1, "t1-v8", a), c / 2, t.clone()).unwrap();
            assert!(h2.admit().await, "c={c}");
            let mut w = s.register(opt(2, "t2-v8", a), c / 2 + extra, t.clone()).unwrap();
            let w_w = counter();
            assert!(poll_once(&mut w, &w_w).is_pending(), "c={c}: the gate is exhausted");
            h1.close("acked");
            assert_eq!(s.balance().outstanding_bytes, c / 2, "c={c}");
            assert_eq!(woken(&w_w), usize::from(fits), "c={c} +{extra}: a waiter that fits at equality is woken by the partial release");
            assert_eq!(poll_once(&mut w, &w_w).is_ready(), fits, "c={c} +{extra}");
            h2.close("acked");
            assert_eq!(woken(&w_w), 1, "c={c} +{extra}: exactly one wake, by the release it fits after");
            if !fits { assert!(w.admit().await, "c={c}: with no charge held it enters"); }
            w.close("acked");
            settled(&s);
        }
    }
}

/// A waiter parked behind an exhausted gate is woken by its own expiry timer
/// and by nothing else: the gate is never released while it waits. The fake
/// clock decides expiry; the real Tokio sleep in `expiry_timer` must fire and
/// wake the task at e-1 (still pending) and at e or e+1 (expired).
#[tokio::test]
async fn every_age_wakes_a_parked_waiter_by_its_timer_alone() {
    use std::time::Duration;
    for a in OPTIONAL_EXPIRY_AGES_US_ACCEPTED {
        for fire in [0, 1] {
            let c = 500_000;
            let e = R + a;
            let s = bound(c, a); let t = clock(R);
            let mut full = s.register(opt(0, "block", a), c, t.clone()).unwrap();
            assert!(full.admit().await);
            let mut w = s.register(opt(1, "t3-v8", a), 32, t.clone()).unwrap();
            let count = counter();
            let waker = futures::task::waker(count.clone());
            let mut cx = Context::from_waker(&waker);
            let mut admit = Box::pin(w.admit());
            assert!(admit.as_mut().poll(&mut cx).is_pending(), "a={a}");
            assert_eq!(woken(&count), 0, "a={a}: nothing wakes it at registration");
            for (now, last) in [(e - 1, false), (e + fire, true)] {
                t.set(now);
                tokio::time::timeout(Duration::from_secs(2), async {
                    while woken(&count) == 0 { tokio::time::sleep(Duration::from_millis(1)).await; }
                }).await.unwrap_or_else(|_| panic!("a={a}: the expiry timer alone must wake the waiter at {now}"));
                count.0.store(0, SeqCst);
                let polled = admit.as_mut().poll(&mut cx);
                assert_eq!(polled, if last { Poll::Ready(false) } else { Poll::Pending }, "a={a} at {now}");
            }
            drop(admit);
            assert_eq!(t.of("t3-v8", 1), waited_and_expired(32), "a={a}");
            assert_eq!((s.balance().waiters, s.balance().outstanding_bytes), (0, c), "a={a}: the blocker is untouched");
            drop(w); full.close("acked");
            settled(&s);
        }
    }
}
