//! Characterization of the frozen optional (Enhancement) path at 20540ee6:
//! byte gate 2,000,000 B, optional expiry age 60,000 µs, base age 75,000 µs.
//! A fake clock and no writer: nothing here opens a stream or a socket.
//! The bodies below are fixed; `frozen_fixture::sessions()` supplies every way
//! of obtaining a session that must keep this behaviour.
use super::*;
use super::frozen_fixture::sessions;
use futures::{poll, task::ArcWake};
use std::{future::Future, sync::atomic::{AtomicU64, AtomicUsize, Ordering::SeqCst}, task::Context};

const GATE: u64 = 2_000_000;
const OPTIONAL_AGE: u64 = 60_000;
const BASE_AGE: u64 = 75_000;
/// Planned reference instant r of every object below.
const R: u64 = 1_000_000;
/// Expiry instant of an optional object: r + 60,000 µs.
const E: u64 = R + OPTIONAL_AGE;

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

fn meta(class: ObjectClass, frame: u64, track: &str, incarnation: u64, reference_us: u64) -> PublicationMetadata {
    let expiry_us = match class {
        ObjectClass::Haptic | ObjectClass::Control => None,
        ObjectClass::Base => Some(reference_us + BASE_AGE),
        ObjectClass::Enhancement => Some(reference_us + OPTIONAL_AGE),
    };
    PublicationMetadata { class, frame, warmup: false, reference_us, expiry_us, track: track.into(), incarnation, request: 2 * incarnation }
}
fn opt(frame: u64, track: &str) -> PublicationMetadata { meta(ObjectClass::Enhancement, frame, track, 1, R) }

struct Count(AtomicUsize);
impl ArcWake for Count { fn wake_by_ref(arc: &Arc<Self>) { arc.0.fetch_add(1, SeqCst); } }
fn counter() -> Arc<Count> { Arc::new(Count(AtomicUsize::new(0))) }
fn woken(c: &Arc<Count>) -> usize { c.0.load(SeqCst) }
/// One poll of a fresh admit future with a counting waker. Dropping the future
/// cancels its timer; the gate keeps the registered waker, the wake target.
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
fn admitted(bytes: u64) -> Vec<PublicationEvent> {
    vec![PublicationEvent::WaitStart { bytes }, PublicationEvent::WaitEnd { outcome: "admitted", charge: bytes }]
}

#[tokio::test]
async fn grant_bypass_and_close_balance() {
    for (label, make) in sessions() {
        let s = make(); let t = clock(R);
        let mut x = s.register(opt(7, "t0-v8"), 100, t.clone()).unwrap();
        assert_eq!((x.stage, s.balance().waiters), (PublicationStage::Waiting, 1), "{label}");
        assert!(x.admit().await, "{label}");
        assert_eq!((x.stage, x.charge), (PublicationStage::Admitted, 100), "{label}");
        let b = s.balance();
        assert_eq!((b.admitted_bytes, b.outstanding_bytes, b.released_bytes, b.waiters), (100, 100, 0, 0), "{label}");
        // A blocked optional waiter does not hold back base, control or haptic.
        let mut full = s.register(opt(8, "t1-v8"), GATE, t.clone()).unwrap();
        assert!(poll_once(&mut full, &counter()).is_pending(), "{label}");
        for (class, track) in [(ObjectClass::Base, "base"), (ObjectClass::Control, "ctl"), (ObjectClass::Haptic, "haptic")] {
            let mut y = s.register(meta(class, 8, track, 1, R), GATE + 7, t.clone()).unwrap();
            assert_eq!(y.stage, PublicationStage::Admitted, "{label} {track}");
            assert!(matches!(poll_once(&mut y, &counter()), Poll::Ready(true)), "{label} {track}");
            assert_eq!(y.charge, 0, "{label} {track}");
            y.close("acked");
            assert_eq!(t.of(track, 8), vec![PublicationEvent::Close { released: 0, outcome: "acked" }], "{label} {track}");
        }
        assert_eq!(s.balance().outstanding_bytes, 100, "{label}: bypass classes are never charged");
        x.close("acked");
        let mut expected = admitted(100);
        expected.push(PublicationEvent::Close { released: 100, outcome: "acked" });
        assert_eq!(t.of("t0-v8", 7), expected, "{label}");
        assert!(full.admit().await, "{label}");
        assert_eq!(s.balance().outstanding_bytes, GATE, "{label}");
        full.close("acked");
        settled(&s);
    }
}

#[tokio::test]
async fn gate_fit_at_equality_and_one_byte_either_side() {
    for (label, make) in sessions() {
        for (bytes, fits) in [(GATE - 2, true), (GATE - 1, true), (GATE, false)] {
            let s = make(); let t = clock(R);
            let mut holder = s.register(opt(1, "t0-v8"), 1, t.clone()).unwrap();
            assert!(holder.admit().await, "{label}");
            let mut x = s.register(opt(2, "t1-v8"), bytes, t.clone()).unwrap();
            let polled = poll_once(&mut x, &counter());
            assert_eq!(polled.is_ready(), fits, "{label}: 1 B held + {bytes} B");
            if fits {
                assert!(matches!(polled, Poll::Ready(true)), "{label}");
                assert_eq!(s.balance().outstanding_bytes, 1 + bytes, "{label}");
            }
            drop(x); drop(holder);
            settled(&s);
        }
        // With no charge held the cap itself fits and anything larger enters alone.
        for bytes in [GATE, GATE + 1] {
            let s = make(); let t = clock(R);
            let mut x = s.register(opt(1, "t0-v8"), bytes, t.clone()).unwrap();
            assert!(x.admit().await, "{label}: {bytes} B with no charge held");
            drop(x);
            settled(&s);
        }
    }
}

#[tokio::test]
async fn isolated_oversize_enters_only_when_no_charge_is_held() {
    for (label, make) in sessions() {
        let s = make(); let t = clock(R);
        let mut small = s.register(opt(1, "t0-v8"), 1, t.clone()).unwrap();
        assert!(small.admit().await, "{label}");
        let mut big = s.register(opt(2, "t1-v8"), GATE + 1, t.clone()).unwrap();
        let big_waker = counter();
        assert!(poll_once(&mut big, &big_waker).is_pending(), "{label}: a held charge blocks the oversize object");
        small.close("acked");
        assert_eq!(woken(&big_waker), 1, "{label}: release wakes the oversize waiter");
        assert!(matches!(poll_once(&mut big, &big_waker), Poll::Ready(true)), "{label}");
        assert_eq!(s.balance().outstanding_bytes, GATE + 1, "{label}");
        // The oversize charge lasts until release: nothing else enters meanwhile.
        let mut next = s.register(opt(3, "t2-v8"), 1, t.clone()).unwrap();
        let next_waker = counter();
        assert!(poll_once(&mut next, &next_waker).is_pending(), "{label}");
        big.close("acked");
        assert_eq!(woken(&next_waker), 1, "{label}");
        assert!(next.admit().await, "{label}");
        next.close("acked");
        assert_eq!(t.of("t1-v8", 2).last(), Some(&PublicationEvent::Close { released: GATE + 1, outcome: "acked" }), "{label}");
        settled(&s);
    }
}

#[tokio::test]
async fn release_wakes_only_the_selected_waiter_in_frame_track_incarnation_order() {
    for (label, make) in sessions() {
        let s = make(); let t = clock(R);
        let mut blocker = s.register(opt(0, "block"), GATE, t.clone()).unwrap();
        assert!(blocker.admit().await, "{label}");
        // Selection: newest frame, then bytewise track name, then incarnation.
        let spec = [(10, "t2-v8", 1), (11, "t10-v8", 1), (11, "t10-v8", 2), (11, "t2-v8", 1)];
        let mut waiters: Vec<_> = spec.iter()
            .map(|&(f, track, i)| s.register(meta(ObjectClass::Enhancement, f, track, i, R), 10, t.clone()).unwrap()).collect();
        let wakers: Vec<_> = spec.iter().map(|_| counter()).collect();
        for (w, c) in waiters.iter_mut().zip(&wakers) { assert!(poll_once(w, c).is_pending(), "{label}"); }
        blocker.close("acked");
        let order = [1, 2, 3, 0];
        for (step, &i) in order.iter().enumerate() {
            let counts: Vec<_> = wakers.iter().map(woken).collect();
            let expected: Vec<_> = (0..4).map(|j| usize::from(order[..=step].contains(&j))).collect();
            assert_eq!(counts, expected, "{label}: wakes before admission step {step}");
            assert!(matches!(poll_once(&mut waiters[i], &wakers[i]), Poll::Ready(true)), "{label}: step {step}");
        }
        assert_eq!(wakers.iter().map(woken).collect::<Vec<_>>(), vec![1, 1, 1, 1], "{label}");
        for mut w in waiters { w.close("acked"); }
        settled(&s);
    }
}

#[tokio::test]
async fn newest_waiter_that_does_not_fit_holds_back_an_older_one_that_would() {
    for (label, make) in sessions() {
        let s = make(); let t = clock(R);
        let mut holder = s.register(opt(0, "t0-v8"), GATE - 10, t.clone()).unwrap();
        assert!(holder.admit().await, "{label}");
        let mut old = s.register(opt(1, "t1-v8"), 5, t.clone()).unwrap();
        let mut new = s.register(opt(2, "t1-v8"), 20, t.clone()).unwrap();
        let (old_w, new_w) = (counter(), counter());
        assert!(poll_once(&mut old, &old_w).is_pending(), "{label}: the older fitting waiter is not selected");
        assert!(poll_once(&mut new, &new_w).is_pending(), "{label}: the selected waiter does not fit");
        assert_eq!(s.balance().outstanding_bytes, GATE - 10, "{label}");
        holder.close("acked");
        assert_eq!((woken(&old_w), woken(&new_w)), (0, 1), "{label}");
        assert!(poll_once(&mut old, &old_w).is_pending(), "{label}: still not selected");
        assert!(matches!(poll_once(&mut new, &new_w), Poll::Ready(true)), "{label}");
        assert_eq!(woken(&old_w), 1, "{label}: an admission wakes the next fitting waiter");
        assert!(matches!(poll_once(&mut old, &old_w), Poll::Ready(true)), "{label}");
        old.close("acked"); new.close("acked");
        settled(&s);
    }
}

#[tokio::test]
async fn waiting_expiry_at_equality_and_one_microsecond_either_side() {
    for (label, make) in sessions() {
        // Entry check with a free gate.
        for (now, enters) in [(E - 1, true), (E, false), (E + 1, false)] {
            let s = make(); let t = clock(now);
            let mut x = s.register(opt(5, "t3-v8"), 10, t.clone()).unwrap();
            assert_eq!(x.admit().await, enters, "{label}: entry at {now}");
            if !enters { assert_eq!(t.of("t3-v8", 5), waited_and_expired(10), "{label}"); }
            drop(x);
            settled(&s);
        }
        // Waiting timer while the gate is held by another object.
        for fire in [E, E + 1] {
            let s = make(); let t = clock(R);
            let mut blocker = s.register(opt(4, "block"), GATE, t.clone()).unwrap();
            assert!(blocker.admit().await, "{label}");
            let mut x = s.register(opt(5, "t3-v8"), 10, t.clone()).unwrap();
            {
                let mut admit = Box::pin(x.admit());
                t.set(E - 1);
                assert!(poll!(admit.as_mut()).is_pending(), "{label}: one microsecond before expiry");
                t.set(fire);
                assert!(!admit.await, "{label}: waiting expiry at {fire}");
            }
            assert_eq!(t.of("t3-v8", 5), waited_and_expired(10), "{label}");
            let b = s.balance();
            assert_eq!((b.waiters, b.outstanding_bytes), (0, GATE), "{label}: the blocker's charge is untouched");
            drop(x); blocker.close("acked");
            settled(&s);
        }
    }
}

#[tokio::test]
async fn post_admission_expiry_checks_and_release_in_admitted_opening_writing() {
    for (label, make) in sessions() {
        for stage in [PublicationStage::Admitted, PublicationStage::Opening, PublicationStage::Writing] {
            let s = make(); let t = clock(R);
            let mut x = s.register(opt(6, "t4-v8"), 10, t.clone()).unwrap();
            assert!(x.admit().await, "{label}");
            x.stage = stage;
            for (now, expired) in [(E - 1, false), (E, true), (E + 1, true)] {
                t.set(now);
                assert_eq!(x.expired(), expired, "{label} {stage:?} at {now}");
            }
            x.expire();
            x.expire();
            drop(x);
            let mut expected = admitted(10);
            expected.push(PublicationEvent::Expiry { stage, released: 10 });
            assert_eq!(t.of("t4-v8", 6), expected, "{label} {stage:?}: one release, no reset without a writer");
            settled(&s);
        }
        // Base: r + 75,000 µs, never waits, never charged.
        let s = make(); let t = clock(R);
        let mut b = s.register(meta(ObjectClass::Base, 6, "base", 1, R), 10, t.clone()).unwrap();
        for (now, expired) in [(R + BASE_AGE - 1, false), (R + BASE_AGE, true), (R + BASE_AGE + 1, true)] {
            t.set(now);
            assert_eq!(b.expired(), expired, "{label} base at {now}");
        }
        t.set(R + BASE_AGE - 1);
        assert!(b.admit().await, "{label}");
        t.set(R + BASE_AGE);
        assert!(!b.admit().await, "{label}: an expired base is not sent");
        assert_eq!(t.of("base", 6), vec![PublicationEvent::Expiry { stage: PublicationStage::Admitted, released: 0 }], "{label}");
        drop(b);
        // Haptic and control never expire.
        for (class, track) in [(ObjectClass::Haptic, "haptic"), (ObjectClass::Control, "ctl")] {
            let mut h = s.register(meta(class, 6, track, 1, R), 10, t.clone()).unwrap();
            t.set(u64::MAX);
            assert!(!h.expired(), "{label} {track}");
            assert!(h.admit().await, "{label} {track}");
            h.close("acked");
        }
        settled(&s);
    }
}

#[tokio::test]
async fn ack_wait_is_closed_not_expired() {
    for (label, make) in sessions() {
        let s = make(); let t = clock(R);
        let mut x = s.register(opt(9, "t5-v8"), 10, t.clone()).unwrap();
        assert!(x.admit().await, "{label}");
        x.stage = PublicationStage::Writing;
        x.handed_off();
        assert_eq!(x.stage, PublicationStage::AckWaiting, "{label}");
        t.set(E + 1_000);
        assert!(x.expired(), "{label}: the clock has passed expiry");
        let refused = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| x.expire()));
        assert!(refused.is_err(), "{label}: an ACK wait cannot be expired");
        assert_eq!(s.balance().outstanding_bytes, 10, "{label}: the charge lasts until close");
        x.close("acked");
        let mut expected = admitted(10);
        expected.extend([PublicationEvent::Handoff { bytes: 10 }, PublicationEvent::Close { released: 10, outcome: "acked" }]);
        assert_eq!(t.of("t5-v8", 9), expected, "{label}");
        settled(&s);
    }
}

#[tokio::test]
async fn cancellation_releases_once_unregisters_and_wakes_the_next_waiter() {
    for (label, make) in sessions() {
        let s = make(); let t = clock(R);
        let mut blocker = s.register(opt(0, "block"), GATE, t.clone()).unwrap();
        assert!(blocker.admit().await, "{label}");
        let mut x = s.register(opt(1, "t6-v8"), 10, t.clone()).unwrap();
        assert!(poll_once(&mut x, &counter()).is_pending(), "{label}");
        assert_eq!(s.balance().waiters, 1, "{label}");
        drop(x);
        assert_eq!(t.of("t6-v8", 1), vec![PublicationEvent::WaitStart { bytes: 10 },
            PublicationEvent::WaitEnd { outcome: "cancelled", charge: 0 },
            PublicationEvent::Cancellation { stage: PublicationStage::Waiting, released: 0, waiter_unregistered: true, retained_quic_bytes: None }],
            "{label}");
        assert_eq!(s.balance().waiters, 0, "{label}");
        let mut y = s.register(opt(2, "t7-v8"), GATE, t.clone()).unwrap();
        let y_waker = counter();
        assert!(poll_once(&mut y, &y_waker).is_pending(), "{label}");
        blocker.stage = PublicationStage::Opening;
        drop(blocker);
        assert_eq!(t.of("block", 0).last(), Some(&PublicationEvent::Cancellation { stage: PublicationStage::Opening,
            released: GATE, waiter_unregistered: false, retained_quic_bytes: None }), "{label}");
        assert_eq!(woken(&y_waker), 1, "{label}: cancelling a charged transfer wakes the selected waiter");
        assert!(y.admit().await, "{label}");
        drop(y);
        settled(&s);
        for stage in [PublicationStage::Admitted, PublicationStage::Writing, PublicationStage::AckWaiting] {
            let s = make(); let t = clock(R);
            let mut z = s.register(opt(3, "t8-v8"), 10, t.clone()).unwrap();
            assert!(z.admit().await, "{label}");
            z.stage = stage;
            drop(z);
            let mut expected = admitted(10);
            expected.push(PublicationEvent::Cancellation { stage, released: 10, waiter_unregistered: false, retained_quic_bytes: None });
            assert_eq!(t.of("t8-v8", 3), expected, "{label} {stage:?}");
            settled(&s);
        }
    }
}

#[tokio::test]
async fn registration_validates_absolute_expiry_against_the_reference() {
    for (label, make) in sessions() {
        let s = make(); let t = clock(R);
        use ObjectClass::*;
        let cases = [
            (Enhancement, Some(R + OPTIONAL_AGE), true), (Enhancement, Some(R + OPTIONAL_AGE - 1), false),
            (Enhancement, Some(R + OPTIONAL_AGE + 1), false), (Enhancement, None, false),
            (Base, Some(R + BASE_AGE), true), (Base, Some(R + BASE_AGE - 1), false),
            (Base, Some(R + BASE_AGE + 1), false), (Base, None, false),
            (Haptic, None, true), (Haptic, Some(R), false), (Control, None, true), (Control, Some(R + OPTIONAL_AGE), false),
        ];
        for (i, (class, expiry, ok)) in cases.into_iter().enumerate() {
            let mut m = meta(class, i as u64, "t9-v8", 1, R);
            m.expiry_us = expiry;
            let registered = s.register(m, 10, t.clone());
            assert_eq!(registered.is_ok(), ok, "{label}: {class:?} expiry {expiry:?}");
        }
        for (reference_us, ok) in [(u64::MAX - OPTIONAL_AGE + 1, false), (u64::MAX - OPTIONAL_AGE, true)] {
            let mut m = meta(Enhancement, 99, "t9-v8", 1, 0);
            m.reference_us = reference_us;
            m.expiry_us = Some(u64::MAX);
            assert_eq!(s.register(m, 10, t.clone()).is_ok(), ok, "{label}: checked r + a at {reference_us}");
        }
        let mut empty = opt(100, "t9-v8"); empty.track.clear();
        assert!(s.register(empty, 10, t.clone()).is_err(), "{label}");
        let mut zero = opt(101, "t9-v8"); zero.incarnation = 0;
        assert!(s.register(zero, 10, t.clone()).is_err(), "{label}");
        settled(&s);
    }
}
