//! Session-scoped byte gate. Registration and permit ownership are cancellation safe.
use std::{collections::BTreeMap, sync::{Arc, Mutex}, task::{Poll, Waker}};
use crate::handoff_trace::{emit, HandoffEvent};

#[derive(Debug, Clone, Copy, Eq, PartialEq)]
pub enum HandoffOrder { Fifo, NewestFirst }
impl HandoffOrder {
    pub fn as_str(self) -> &'static str { match self { Self::Fifo => "fifo", Self::NewestFirst => "newest-first" } }
}
impl std::str::FromStr for HandoffOrder {
    type Err = String;
    fn from_str(s: &str) -> Result<Self, Self::Err> {
        match s { "fifo" => Ok(Self::Fifo), "newest-first" => Ok(Self::NewestFirst), _ => Err("expected fifo or newest-first".into()) }
    }
}
#[derive(Debug, Clone, Copy, Eq, PartialEq)]
pub struct HandoffLimit { pub max_outstanding_bytes: u64, pub order: HandoffOrder }

struct Waiting { need: u64, group: u64, subgroup: u64, waker: Option<Waker> }
#[derive(Default)]
struct State {
    bytes: u64, subgroups: u64, next: u64, waiters: BTreeMap<u64, Waiting>,
    sequence: u64,
}

/// Only the diagnostic limiter samples a clock. Capture both edges in the
/// same critical section as the balance, without running a logger under lock.
#[derive(Clone, Copy)]
pub(super) struct Change {
    pub sequence: u64,
    pub at_us: u64,
    pub balance: u64,
}
pub(crate) struct Limiter {
    limit: HandoffLimit,
    state: Mutex<State>,
    clock: Option<fn() -> u64>,
}
impl Limiter {
    pub fn new(limit: HandoffLimit) -> Arc<Self> {
        Arc::new(Self { limit, state: Mutex::default(), clock: None })
    }
    pub(super) fn diagnostic(limit: HandoffLimit, clock: fn() -> u64) -> Arc<Self> {
        Arc::new(Self { limit, state: Mutex::default(), clock: Some(clock) })
    }
    fn change(&self, state: &mut State) -> Option<Change> {
        let clock = self.clock?;
        state.sequence += 1;
        Some(Change { sequence: state.sequence, at_us: clock(), balance: state.bytes })
    }
    pub(super) fn maximum(&self) -> u64 { self.limit.max_outstanding_bytes }
    fn selected(&self, s: &State) -> Option<u64> {
        match self.limit.order {
            HandoffOrder::Fifo => s.waiters.keys().next().copied(),
            HandoffOrder::NewestFirst => s.waiters.iter().max_by_key(|(id, w)| (w.group, w.subgroup, **id)).map(|(id, _)| *id),
        }
    }
    fn fits(&self, s: &State, need: u64) -> bool {
        s.subgroups == 0 || need <= self.limit.max_outstanding_bytes.saturating_sub(s.bytes)
            && s.bytes <= self.limit.max_outstanding_bytes
    }
    fn wake(&self, s: &State) -> Option<Waker> {
        let w = s.waiters.get(&self.selected(s)?)?;
        if self.fits(s, w.need) { w.waker.clone() } else { None }
    }
    fn snapshot(s: &State, ev: &mut HandoffEvent) {
        ev.outstanding_bytes = s.bytes; ev.outstanding_subgroups = s.subgroups; ev.waiters = s.waiters.len();
    }
    pub async fn acquire(self: &Arc<Self>, mut ev: HandoffEvent, deadline: tokio::time::Instant) -> Option<Permit> {
        let (id, wake) = {
            let mut s = self.state.lock().unwrap();
            // Timer readiness can lag the deadline by a fraction of a millisecond.
            if tokio::time::Instant::now() >= deadline {
                Self::snapshot(&s, &mut ev);
                let wake = self.wake(&s);
                drop(s);
                ev.event = "wait_expired"; emit(&ev);
                if let Some(w) = wake { w.wake(); }
                return None;
            }
            let id = s.next; s.next += 1;
            s.waiters.insert(id, Waiting { need: ev.need, group: ev.group_id, subgroup: ev.subgroup_id, waker: None });
            (id, self.wake(&s))
        };
        if let Some(w) = wake { w.wake(); }
        let mut registration = Registration { limiter: self.clone(), id, active: true };
        let mut change = None;
        let admitted = tokio::select! {
            biased;
            _ = tokio::time::sleep_until(deadline) => false,
            admitted = std::future::poll_fn(|cx| {
                let mut s = self.state.lock().unwrap();
                s.waiters.get_mut(&id).unwrap().waker = Some(cx.waker().clone());
                if self.selected(&s) != Some(id) || !self.fits(&s, ev.need) { return Poll::Pending; }
                // Recheck under the admission lock, including on capacity-release wakes.
                if tokio::time::Instant::now() >= deadline { return Poll::Ready(false); }
                s.waiters.remove(&id);
                s.bytes += ev.need; s.subgroups += 1;
                change = self.change(&mut s);
                Self::snapshot(&s, &mut ev);
                let wake = self.wake(&s);
                drop(s);
                if let Some(w) = wake { w.wake(); }
                Poll::Ready(true)
            }) => admitted,
        };
        if admitted {
            registration.active = false;
            ev.event = "admit"; emit(&ev);
            Some(Permit { limiter: self.clone(), charged: ev.need, ev, active: true, change })
        } else {
            registration.remove(Some(&mut ev));
            ev.event = "wait_expired"; emit(&ev);
            None
        }
    }
}
struct Registration { limiter: Arc<Limiter>, id: u64, active: bool }
impl Registration {
    fn remove(&mut self, ev: Option<&mut HandoffEvent>) {
        if !self.active { return; }
        self.active = false;
        let mut s = self.limiter.state.lock().unwrap();
        s.waiters.remove(&self.id);
        if let Some(ev) = ev { Limiter::snapshot(&s, ev); }
        let wake = self.limiter.wake(&s); drop(s);
        if let Some(w) = wake { w.wake(); }
    }
}
impl Drop for Registration { fn drop(&mut self) { self.remove(None); } }
pub(crate) struct Permit {
    limiter: Arc<Limiter>, ev: HandoffEvent, charged: u64, active: bool,
    pub(super) change: Option<Change>,
}
impl Permit {
    /// Snapshot taken under the admission lock, before the stream opened.
    pub(super) fn admission(&self) -> (HandoffLimit, u64, u64) {
        (self.limiter.limit, self.charged, self.ev.outstanding_bytes)
    }
    pub fn charge(&mut self, bytes: u64) {
        let mut s = self.limiter.state.lock().unwrap();
        s.bytes += bytes; self.charged += bytes;
    }
    pub fn release(&mut self, outcome: &'static str) {
        if !self.active { return; }
        self.active = false;
        let mut s = self.limiter.state.lock().unwrap();
        s.bytes -= self.charged; s.subgroups -= 1;
        self.change = self.limiter.change(&mut s);
        Limiter::snapshot(&s, &mut self.ev);
        let wake = self.limiter.wake(&s); drop(s);
        self.ev.event = "closed"; self.ev.charged = self.charged; self.ev.outcome = outcome;
        emit(&self.ev);
        if let Some(w) = wake { w.wake(); }
    }
}
impl Drop for Permit { fn drop(&mut self) { self.release("dropped"); } }

#[cfg(test)]
mod tests {
    use super::*;
    use futures::{poll, task::{waker, ArcWake}};
    use std::{sync::atomic::{AtomicUsize, Ordering}, time::Duration};
    fn event(group: u64, subgroup: u64, need: u64) -> HandoffEvent {
        HandoffEvent { track_name: "pc".into(), track_alias: 7, group_id: group,
            subgroup_id: subgroup, event: "", need, charged: 0, outcome: "",
            outstanding_bytes: 0, outstanding_subgroups: 0, waiters: 0 }
    }
    fn deadline() -> tokio::time::Instant { tokio::time::Instant::now() + Duration::from_secs(1) }
    fn limiter(order: HandoffOrder) -> Arc<Limiter> { Limiter::new(HandoffLimit { max_outstanding_bytes: 10, order }) }
    async fn ordering(order: HandoffOrder) {
        let l = limiter(order);
        let mut first = l.acquire(event(0,0,10), deadline()).await.unwrap();
        let mut older = Box::pin(l.acquire(event(1,0,10), deadline()));
        assert!(poll!(&mut older).is_pending());
        let mut newer = Box::pin(l.acquire(event(2,0,10), deadline()));
        assert!(poll!(&mut newer).is_pending());
        first.release("acked");
        let (selected, other) = if order == HandoffOrder::Fifo { (&mut older, &mut newer) } else { (&mut newer, &mut older) };
        assert!(poll!(&mut *other).is_pending());
        let held = selected.await.unwrap();
        assert_eq!(l.state.lock().unwrap().subgroups, 1);
        assert!(poll!(&mut *other).is_pending());
        drop(held);
        let held = other.await.unwrap();
        assert_eq!(l.state.lock().unwrap().subgroups, 1);
        drop(held);
        assert_eq!(l.state.lock().unwrap().bytes, 0);
    }
    #[tokio::test(start_paused = true)] async fn fifo() { ordering(HandoffOrder::Fifo).await; }
    #[tokio::test(start_paused = true)]
    async fn diagnostic_changes_order_equal_clock_samples_and_reverse_releases() {
        let limit = HandoffLimit { max_outstanding_bytes: 10, order: HandoffOrder::Fifo };
        let limiter = Limiter::diagnostic(limit, || 42);
        let stamp = |p: &Permit| {
            let c = p.change.unwrap();
            (c.sequence, c.at_us, c.balance)
        };
        let mut a = limiter.acquire(event(0,0,6), deadline()).await.unwrap();
        let mut b = limiter.acquire(event(1,0,4), deadline()).await.unwrap();
        assert_eq!(stamp(&a), (1,42,6));
        assert_eq!(stamp(&b), (2,42,10));
        b.release("acked");
        a.release("acked");
        assert_eq!(stamp(&b), (3,42,6));
        assert_eq!(stamp(&a), (4,42,0));
    }
    #[tokio::test(start_paused = true)] async fn newest_including_new_arrival() { ordering(HandoffOrder::NewestFirst).await; }
    #[tokio::test(start_paused = true)] async fn newest_ties_register_last() {
        let l = limiter(HandoffOrder::NewestFirst);
        let first = l.acquire(event(0,0,10), deadline()).await.unwrap();
        let mut a = Box::pin(l.acquire(event(1,2,10), deadline())); assert!(poll!(&mut a).is_pending());
        let mut b = Box::pin(l.acquire(event(1,2,10), deadline())); assert!(poll!(&mut b).is_pending());
        drop(first); assert!(poll!(&mut a).is_pending()); drop(b.await.unwrap()); drop(a.await.unwrap());
    }
    #[tokio::test(start_paused = true)] async fn later_charge_and_oversize() {
        let l = limiter(HandoffOrder::Fifo);
        let mut p = l.acquire(event(0,0,11), deadline()).await.unwrap();
        p.charge(7); assert_eq!(l.state.lock().unwrap().bytes, 18);
        let mut wait = Box::pin(l.acquire(event(1,0,1), deadline())); assert!(poll!(&mut wait).is_pending());
        drop(p); let p = wait.await.unwrap(); assert_eq!(l.state.lock().unwrap().bytes, 1); drop(p);
        assert_eq!(l.state.lock().unwrap().bytes, 0);
    }
    #[tokio::test(start_paused = true)] async fn dropped_selected_waiter_unblocks_without_skipping() {
        let l = limiter(HandoffOrder::Fifo);
        let first = l.acquire(event(0,0,5), deadline()).await.unwrap();
        let mut big = Box::pin(l.acquire(event(1,0,10), deadline())); assert!(poll!(&mut big).is_pending());
        let mut small = Box::pin(l.acquire(event(2,0,5), deadline())); assert!(poll!(&mut small).is_pending());
        drop(big); let small = small.await.unwrap(); assert_eq!(l.state.lock().unwrap().bytes,10);
        drop((first,small));
    }
    #[tokio::test(start_paused = true)] async fn waiting_expiry_preserves_charges() {
        let l = limiter(HandoffOrder::Fifo);
        let p = l.acquire(event(0,0,10), deadline()).await.unwrap();
        let mut waiting = Box::pin(l.acquire(event(1,0,10), deadline())); assert!(poll!(&mut waiting).is_pending());
        tokio::time::advance(Duration::from_secs(1)).await;
        assert!(waiting.await.is_none());
        let s = l.state.lock().unwrap(); assert_eq!((s.bytes,s.subgroups,s.waiters.len()),(10,1,0)); drop(s); drop(p);
    }
    struct WakeCount(AtomicUsize);
    impl ArcWake for WakeCount { fn wake_by_ref(me: &Arc<Self>) { me.0.fetch_add(1, Ordering::Relaxed); } }
    #[tokio::test(start_paused = true)] async fn release_wakes_selected_only() {
        use std::{future::Future, task::Context};
        for order in [HandoffOrder::Fifo,HandoffOrder::NewestFirst] {
            let l = limiter(order); let p = l.acquire(event(0,0,10),deadline()).await.unwrap();
            let mut a = Box::pin(l.acquire(event(1,0,10),deadline()));
            let mut b = Box::pin(l.acquire(event(2,0,10),deadline()));
            let wa = Arc::new(WakeCount(AtomicUsize::new(0))); let wb = Arc::new(WakeCount(AtomicUsize::new(0)));
            assert!(a.as_mut().poll(&mut Context::from_waker(&waker(wa.clone()))).is_pending());
            assert!(b.as_mut().poll(&mut Context::from_waker(&waker(wb.clone()))).is_pending());
            drop(p);
            let (yes,no) = if order == HandoffOrder::Fifo { (&wa,&wb) } else { (&wb,&wa) };
            assert_eq!(yes.0.load(Ordering::Relaxed),1); assert_eq!(no.0.load(Ordering::Relaxed),0);
        }
    }
    #[tokio::test(start_paused = true)]
    async fn observer_reports_expiry_accounting_and_all_release_outcomes() {
        struct Observer(Mutex<Vec<HandoffEvent>>);
        impl crate::handoff_trace::HandoffObserver for Observer {
            fn on_handoff(&self, ev: &HandoffEvent) {
                if ev.track_name == "trace-test" { self.0.lock().unwrap().push(ev.clone()); }
            }
        }
        let observer = Arc::new(Observer(Mutex::new(Vec::new())));
        assert!(crate::handoff_trace::set_observer(observer.clone()).is_ok());
        let l = limiter(HandoffOrder::Fifo);
        let make = |group| { let mut ev = event(group,0,10); ev.track_name="trace-test".into(); ev };
        let mut p = l.acquire(make(0),deadline()).await.unwrap();
        p.charge(5);
        assert!(l.acquire(make(1),deadline()).await.is_none());
        p.release("acked");
        for outcome in ["stopped","reset","error","dropped"] {
            let mut p = l.acquire(make(2),deadline()).await.unwrap();
            if outcome != "dropped" { p.release(outcome); }
        }
        let rows = observer.0.lock().unwrap();
        assert_eq!(rows.len(),11);
        assert_eq!((rows[0].event,rows[0].need,rows[0].outstanding_bytes),("admit",10,10));
        assert_eq!((rows[1].event,rows[1].need,rows[1].outstanding_bytes,rows[1].outstanding_subgroups,rows[1].waiters),("wait_expired",10,15,1,0));
        assert_eq!((rows[2].charged,rows[2].outstanding_bytes),(15,0));
        let outcomes: Vec<_> = rows.iter().filter(|e|e.event=="closed").map(|e|e.outcome).collect();
        assert_eq!(outcomes,["acked","stopped","reset","error","dropped"]);
        assert!(rows.iter().all(|e|e.track_alias==7));
    }

    #[tokio::test(start_paused = true)]
    async fn already_past_submillisecond_deadline_must_expire() {
        let l = limiter(HandoffOrder::Fifo);
        let start = tokio::time::Instant::now();
        tokio::time::advance(Duration::from_micros(500)).await;
        let deadline = start + Duration::from_micros(250);
        assert!(deadline < tokio::time::Instant::now());
        let result = l.acquire(event(99,0,10),deadline).await;
        assert!(result.is_none(), "already expired deadline admitted a subgroup");
    }
    #[tokio::test(start_paused = true)]
    async fn expired_waiter_must_not_win_after_release() {
        let l = limiter(HandoffOrder::Fifo);
        let start = tokio::time::Instant::now();
        let held = l.acquire(event(98,0,10),deadline()).await.unwrap();
        let mut waiting = Box::pin(l.acquire(event(99,0,10),start + Duration::from_micros(250)));
        assert!(poll!(&mut waiting).is_pending());
        tokio::time::advance(Duration::from_micros(500)).await;
        drop(held);
        assert!(waiting.await.is_none(), "expired waiter admitted on capacity release");
    }

    #[tokio::test(start_paused = true)]
    async fn expired_deadline_with_exhausted_cooperative_budget() {
        tokio::spawn(async {
            let l = limiter(HandoffOrder::Fifo);
            let expired = tokio::time::Instant::now() - Duration::from_secs(1);
            while tokio::task::coop::has_budget_remaining() {
                tokio::task::consume_budget().await;
            }
            assert!(l.acquire(event(100,0,10),expired).await.is_none(),
                "expired subgroup admitted with exhausted cooperative budget");
        }).await.unwrap();
    }


    #[tokio::test(start_paused = true)]
    async fn release_strictly_before_deadline_admits() {
        let l = limiter(HandoffOrder::Fifo);
        let start = tokio::time::Instant::now();
        let held = l.acquire(event(98,0,10),deadline()).await.unwrap();
        let end = start + Duration::from_micros(750);
        let mut waiting = Box::pin(l.acquire(event(99,0,10),end));
        assert!(poll!(&mut waiting).is_pending());
        tokio::time::advance(Duration::from_micros(500)).await;
        drop(held);
        assert!(tokio::time::Instant::now() < end);
        let permit = waiting.await.expect("unexpired waiter must be admitted");
        assert_eq!((l.state.lock().unwrap().bytes),10);
        drop(permit);
        let s = l.state.lock().unwrap();
        assert_eq!((s.bytes,s.subgroups,s.waiters.len()),(0,0,0));
    }
}
