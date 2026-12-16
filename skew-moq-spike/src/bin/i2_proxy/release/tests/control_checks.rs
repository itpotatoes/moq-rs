// A clock shared by the controller, service and scoped observer. Only
// these tests use this clock. No conclusion depends on host poll latency.
use std::sync::atomic::{AtomicU64,Ordering::SeqCst};
static STEP:AtomicU64=AtomicU64::new(0);
static STEP_LOCK:Mutex<()>=Mutex::new(());
fn virtual_now()->u64{STEP.load(SeqCst)}
fn reached(mut ready:impl FnMut()->bool)->bool{
    let limit=std::time::Instant::now()+LIMIT;
    while !ready() {
        if std::time::Instant::now()>=limit{return false;}
        thread::sleep(Duration::from_micros(250));
    }
    true
}
fn virtual_fence(at:u64)->(PathBuf,Fence) {
    let (dir,mut p)=setup();
    p.clock=virtual_now;
    STEP.store(at,SeqCst);
    (dir,Fence::new(p,T0+21_000_000))
}

#[test]
fn signal_sampling_and_exit() {
    let _guard=STEP_LOCK.lock().unwrap_or_else(|e|e.into_inner());
    let (_,fence)=virtual_fence(T0);
    let signal=Arc::new(capture::Signal::default());
    let (tx,rx)=mpsc::channel();
    let mut c=Control::Worker(signal.clone(),thread::spawn(move||{let _=rx.recv();fence}));
    for state in [0,1,3,4] {
        signal.fixture(state,T0);
        assert_eq!(c.heartbeat(),T0);
        assert_eq!(c.stopped(),state==4);
        for t in [T0-1,T0,T0+19_999,T0+20_000,T0+20_001] {
            assert_eq!(c.sample(t).ok(),(state!=4 && t<=T0+20_000).then_some(state));
        }
    }
    signal.fixture(1,T0);
    tx.send(()).unwrap();
    let Control::Worker(_,h)=&c else{unreachable!()};
    assert!(reached(||h.is_finished()));
    assert!(c.stopped() && c.sample(T0).is_err());
    assert!(c.finish().is_ok());
    assert!(signal.facts().2);
    let c=Control::Worker(signal,thread::spawn(||panic!("worker")));
    assert!(c.finish().is_err());
}

#[test]
fn manual_release_bounds() {
    for delta in [0,1] {
        let (_,p)=setup();
        let mut c=Control::Manual(Fence::new(p,T0+11_000_000));
        set(T0-250_000+delta);
        assert_eq!(c.sample(clock()).ok(),(delta==0).then_some(0));
        let f=c.finish().unwrap();
        assert_eq!(f.stop.is_some(),delta!=0);
    }
    let (dir,p)=setup();
    let mut f=Fence::new(p,T0+11_000_000);
    set(T0-900_000);
    assert!(matches!(f.fenced(clock()),Ok(false)));
    publish(&dir);
    set(clock()+999);
    assert!(matches!(f.fenced(clock()),Ok(false)) && f.released().is_none());
    set(clock()+1);
    assert!(matches!(f.fenced(clock()),Ok(false)) && f.released().is_some());
    set(T0+1);
    ended(&dir,"v0",true);
    ended(&dir,"relay",true);
    assert!(matches!(f.fenced(clock()),Ok(true)));
    assert!(matches!(f.fenced(clock()+1),Ok(true)));
    assert!(f.fenced(T0+11_000_000).is_err());
    for revoked in [Ok(Some(true)),Ok(Some(false)),Err(anyhow!("bad"))] {
        let valid=matches!(revoked,Ok(Some(true)));
        let (dir,p)=setup();
        let mut f=Fence::new(p,T0+11_000_000);
        assert!(f.records(revoked).is_err());
        assert_eq!(matches!(f.stop,Some(Stop::Revoked)),valid);
        assert_eq!(matches!(f.stop,Some(Stop::Fault(_))),!valid);
        assert!(f.fenced(clock()).is_err());
        assert!(!dir.join("proxy.observed").exists());
    }
}

#[test]
fn promotion_and_drain() {
    let _guard=STEP_LOCK.lock().unwrap_or_else(|e|e.into_inner());
    let deadline=T0-250_000;
    let (dir,fence)=handoff_fence(deadline);
    publish(&dir);
    let lock=File::open(dir.join("release.lock")).unwrap();
    lock.lock().unwrap();
    let mut c=Control::start(fence).unwrap();
    let signal=match &c {Control::Worker(s,_)=>s.clone(),_=>unreachable!()};
    assert_eq!(c.heartbeat(),deadline);
    assert_eq!(c.sample(deadline).ok(),Some(0));
    lock.unlock().unwrap();
    assert!(reached(||signal.facts().0==1 || c.stopped()));
    assert_eq!(c.sample(deadline).ok(),Some(1));
    assert_eq!(super::document(&dir.join("proxy.observed"))["at"],deadline);
    advance_after_grant(&dir, || {
        ended(&dir, "relay", true);
        ended(&dir, "v0", true);
    });
    assert!(reached(||signal.facts().1==T0 || c.stopped()));
    assert_eq!(c.sample(T0).ok(),Some(3));
    STEP.store(T0+999,SeqCst);
    assert!(reached(||signal.facts().1==T0+999 || c.stopped()));
    assert_eq!(c.sample(T0+999).ok(),Some(3));
    let result=c.finish().unwrap();
    assert_eq!(result.next,T0+1_000);
    assert!(result.grant.is_some() && result.closed && result.stop.is_none());
    assert!(signal.facts().2);
}

#[test]
fn pending_shutdown_and_withhold() {
    let _guard=STEP_LOCK.lock().unwrap_or_else(|e|e.into_inner());
    for case in ["quit","withheld","inhibited","expired"] {
        let at=T0-250_000;
        let (dir,fence)=virtual_fence(at);
        if case=="withheld"{withhold(&dir,at);}
        if case=="inhibited"{fence.p.decision.inhibit("guard",virtual_now).unwrap();}
        let c=Control::start(fence).unwrap();
        let signal=match &c {Control::Worker(s,_)=>s.clone(),_=>unreachable!()};
        if case=="expired"{STEP.store(at+1,SeqCst);}
        if case!="quit"{assert!(reached(||c.stopped()),"{case}");}
        let f=c.finish().unwrap();
        assert!(f.grant.is_none() && !f.closed);
        assert_eq!(signal.facts().0,if case=="quit"{0}else{4});
        match case{
            "quit"=>assert!(f.stop.is_none()),
            "withheld"=>assert!(matches!(f.stop,Some(Stop::Withheld))),
            _=>assert!(matches!(f.stop,Some(Stop::Fault(_)))),
        }
        assert!(!dir.join("proxy.observed").exists());
    }
}

#[test]
fn revocation_disappears() {
    let _guard=STEP_LOCK.lock().unwrap_or_else(|e|e.into_inner());
    for case in ["removed","changed","revoked","watchdog","ordinary_busy"] {
        let at=T0-900_000;
        let (dir,fence)=handoff_fence(at);
        publish(&dir);
        let mut c=Control::start(fence).unwrap();
        let signal=match &c {Control::Worker(s,_)=>s.clone(),_=>unreachable!()};
        assert!(reached(||signal.facts().0==1 || c.stopped()));
        assert_eq!(c.sample(at).ok(),Some(1));
        let lock=File::open(dir.join("release.lock")).unwrap();
        lock.lock().unwrap();
        let path=dir.join("proxy.revoked");
        if case!="ordinary_busy"{
            let g=if case=="changed"{6}else{1};
            std::fs::write(&path,encode(&json!({"binding":"clock","generation":g,"post":true,"at":at})).unwrap()).unwrap();
        }
        STEP.store(at+1_000,SeqCst);
        assert!(reached(||signal.facts().1==at+1_000 || c.stopped()));
        assert_eq!(signal.facts().0,if case=="ordinary_busy"{1}else{4});
        if case=="removed"{std::fs::remove_file(&path).unwrap();}
        if case=="watchdog"{
            STEP.store(T0+21_000_000,SeqCst);
            let Control::Worker(_,h)=&c else{unreachable!()};
            assert!(reached(||h.is_finished()));
        }
        lock.unlock().unwrap();
        if case!="watchdog"{STEP.store(at+2_000,SeqCst);}
        if case!="ordinary_busy" {
            let Control::Worker(_,h)=&c else{unreachable!()};
            assert!(reached(||h.is_finished()));
            assert!(c.sample(virtual_now()).is_err());
        }
        let f=c.finish().unwrap();
        assert!(f.grant.is_some());
        match case {
            "ordinary_busy"=>assert!(f.stop.is_none()),
            "revoked"=>assert!(matches!(f.stop,Some(Stop::Revoked))),
            _=>assert!(matches!(f.stop,Some(Stop::Fault(_))),"{case}"),
        }
    }
}

#[test]
fn control_sync_outcomes() {
    let _guard=STEP_LOCK.lock().unwrap_or_else(|e|e.into_inner());
    for case in ["pass","inhibit","overdue","failure","panic","post","mismatch"] {
        let at=T0-500_000;
        let (dir,fence)=virtual_fence(at);
        publish(&dir);
        let decision=fence.p.decision.clone();
        let (tx,rx)=mpsc::channel();
        let (resume,gate)=mpsc::channel();
        let gate=Mutex::new(gate);
        let root=dir.clone();
        let other=fresh();
        OBSERVATION_PROBES.lock().unwrap().push((other.clone(),Arc::new(|_|bail!("wrong observer"))));
        OBSERVATION_PROBES.lock().unwrap().push((dir.clone(),Arc::new(move|directory|{
            tx.send((directory,root.join("proxy.observed").exists()))?;
            if directory {
                gate.lock().unwrap().recv_timeout(LIMIT)?;
                match case {
                    "failure"=>bail!("injected directory failure"),
                    "panic"=>panic!("observation lost"),
                    "post"|"mismatch"=>{
                        let generation=if case=="post"{1}else{2};
                        std::fs::write(root.join("proxy.revoked"),encode(&json!({
                            "binding":"clock","generation":generation,"post":true,"at":at
                        }))?)?;
                    }
                    _=>{}
                }
            }
            Ok(())
        })));
        let mut c=Control::start(fence).unwrap();
        let signal=match &c {Control::Worker(s,_)=>s.clone(),_=>unreachable!()};
        let first=rx.recv_timeout(LIMIT);
        let second=rx.recv_timeout(LIMIT);
        STEP.store(at+1_000,SeqCst);
        let progressed=reached(||signal.facts().1==at+1_000 || c.stopped());
        let during=c.sample(at+1_000).ok();
        if case=="inhibit"{decision.inhibit("guard",virtual_now).unwrap();}
        if case=="overdue"{STEP.store(T0-249_999,SeqCst);}
        let early=matches!(case,"inhibit"|"overdue");
        let stopped=early && reached(||c.stopped() && signal.facts().2);
        let before_join=signal.facts();
        let _=resume.send(());
        let ended=reached(||signal.facts().0==1 || c.stopped());
        let terminal=c.finish();
        OBSERVATION_PROBES.lock().unwrap().retain(|(p,_)|p!=&dir && p!=&other);
        assert_eq!(first,Ok((false,false)));
        assert_eq!(second,Ok((true,true)));
        assert!(progressed);
        assert_eq!(during,Some(0));
        assert_eq!(stopped,early);
        if early{assert_eq!((before_join.0,before_join.2),(4,true));}
        assert!(ended);
        let f=terminal.unwrap();
        assert_eq!(f.grant.is_some(),matches!(case,"pass"|"post"),"{case}");
        assert_eq!(signal.facts().0,if case=="pass"{1}else{4});
        match case{
            "pass"=>assert!(f.stop.is_none()),
            "post"=>assert!(matches!(f.stop,Some(Stop::Revoked))),
            _=>assert!(matches!(f.stop,Some(Stop::Fault(_)))),
        }
        assert!(matches!(rx.try_recv(),Err(mpsc::TryRecvError::Disconnected)));
    }
}

#[test]
fn pending_before_deadline() {
    static POLLS: AtomicU64=AtomicU64::new(0);
    static ENTERED: AtomicU64=AtomicU64::new(0);
    fn controlled()->u64 {
        match thread::current().name() {
            Some("proxy-release") if ENTERED.load(SeqCst)!=2=>{
                ENTERED.store(1,SeqCst);
                reached(||ENTERED.load(SeqCst)==2);
            }
            Some("proxy-observe")=>{POLLS.fetch_add(1,SeqCst);}
            _=>{}
        }
        virtual_now()
    }
    let _guard=STEP_LOCK.lock().unwrap_or_else(|e|e.into_inner());
    let at=T0-250_001;
    let (dir,mut fence)=virtual_fence(at);
    fence.p.clock=controlled;
    publish(&dir);
    let lock=File::open(dir.join("release.lock")).unwrap();
    lock.lock().unwrap();
    let mut c=Control::start(fence).unwrap();
    let waiting=reached(||ENTERED.load(SeqCst)==1 || c.stopped());
    let stamp=c.heartbeat();
    ENTERED.store(2,SeqCst);
    let polled=reached(||POLLS.load(SeqCst)>=2 || c.stopped());
    STEP.store(at+1,SeqCst);
    let limit=reached(||c.heartbeat()==at+1 || c.stopped());
    let state=c.sample(at+1).ok();
    drop(lock);
    let resumed=reached(||c.sample(at+1).ok()!=Some(0));
    let f=c.finish().unwrap();
    assert!(waiting);
    assert_eq!(stamp,at);
    assert!(polled && limit);
    assert_eq!(state,Some(0));
    assert!(resumed && f.grant.is_some() && f.stop.is_none());
}

#[test]
fn overdue_candidate() {
    let _guard=STEP_LOCK.lock().unwrap_or_else(|e|e.into_inner());
    let at=T0-500_000;
    let (dir,mut fence)=virtual_fence(at);
    publish(&dir);
    fence.next=T0;
    let done=observer_exit(&dir);
    let mut c=Control::start(fence).unwrap();
    let signal=match &c {Control::Worker(s,_)=>s.clone(),_=>unreachable!()};
    assert_eq!(done.recv_timeout(LIMIT),Err(mpsc::RecvTimeoutError::Disconnected));
    OBSERVATION_PROBES.lock().unwrap().retain(|(p,_)|p!=&dir);
    STEP.store(T0-250_001,SeqCst);
    assert!(reached(||signal.facts().1==T0-250_001 || c.stopped()));
    STEP.store(T0-250_000,SeqCst);
    assert!(reached(||signal.facts().1==T0-250_000 || c.stopped()));
    assert_eq!(c.sample(T0-250_000).ok(),Some(0));
    STEP.store(T0-249_999,SeqCst);
    assert!(reached(||signal.facts().1==T0-249_999 || c.stopped()));
    assert!(c.sample(T0-249_999).is_err());
    let f=c.finish().unwrap();
    assert!(f.grant.is_none() && matches!(f.stop,Some(Stop::Fault(_))));
}

#[test]
fn revoke_before_quit() {
    let _guard=STEP_LOCK.lock().unwrap_or_else(|e|e.into_inner());
    let at=T0-900_000;
    let (dir,fence)=virtual_fence(at);
    publish(&dir);
    let c=Control::start(fence).unwrap();
    let signal=match &c {Control::Worker(s,_)=>s.clone(),_=>unreachable!()};
    assert!(reached(||signal.facts().0==1 || c.stopped()));
    let lock=File::open(dir.join("release.lock")).unwrap();
    lock.lock().unwrap();
    std::fs::write(dir.join("proxy.revoked"),encode(&json!({
        "binding":"clock","generation":1,"post":true,"at":at
    })).unwrap()).unwrap();
    STEP.store(at+1000,SeqCst);
    assert!(reached(||signal.facts().1==at+1000));
    assert_eq!(signal.facts().0,4);
    let join=thread::spawn(move||c.finish());
    assert!(reached(||signal.facts().2));
    // Let the owner do another full busy check after observing quit.
    STEP.store(at+2000,SeqCst);
    assert!(reached(||signal.facts().1==at+2000 || join.is_finished()));
    let busy=signal.facts().1;
    drop(lock);
    STEP.store(at+3000,SeqCst);
    let f=join.join().unwrap().unwrap();
    assert!(busy==at+2000 && f.grant.is_some() && matches!(f.stop,Some(Stop::Revoked)));
}

#[test]
fn manual_stop_causes() {
    for case in ["pending","inhibit","bad","withheld","grant","drain","stopped"] {
        let (dir,p)=setup();
        let mut c=Control::Manual(Fence::new(p,T0+21_000_000));
        set(T0-900_000);
        match case {
            "pending"=>{}
            "inhibit"=>{let Control::Manual(f)=&c else{unreachable!()};
                f.p.decision.inhibit("guard",clock).unwrap();}
            "bad"=>std::fs::write(dir.join("withheld"),b"bad").unwrap(),
            "withheld"=>withhold(&dir,clock()),
            _=>{
                publish(&dir);
                assert_eq!(c.sample(clock()).ok(),Some(1));
                set(T0);
                if case=="stopped"{withhold(&dir,clock());}
                if case=="drain"{ended(&dir,"relay",true);ended(&dir,"v0",true);}
            }
        }
        let state=c.sample(clock()).ok();
        let f=c.finish().unwrap();
        let expected=match case {"pending"=>Some(0),"grant"=>Some(1),"drain"=>Some(3),_=>None};
        assert_eq!(state,expected);
        assert_eq!(matches!(f.stop,Some(Stop::Withheld)),case=="withheld");
        assert_eq!(matches!(f.stop,Some(Stop::Fault(_))),matches!(case,"bad"|"inhibit"|"stopped"));
        assert_eq!(f.grant.is_some(),matches!(case,"grant"|"drain"|"stopped"));
    }
}

// Linking the observation does not finish the directory sync. Keep the
// only sender alive in the poll thread until its thread-local teardown.
fn observer_exit(dir:&Path)->mpsc::Receiver<()> {
    thread_local! {
        static UNTIL_EXIT:std::cell::RefCell<Option<mpsc::Sender<()>>>=const{std::cell::RefCell::new(None)};
    }
    let (tx,rx)=mpsc::channel();
    let tx=Mutex::new(Some(tx));
    OBSERVATION_PROBES.lock().unwrap().push((dir.to_owned(),Arc::new(move|directory|{
        if directory{UNTIL_EXIT.with(|slot|*slot.borrow_mut()=tx.lock().unwrap().take());}
        Ok(())
    })));
    rx
}

#[test]
fn stop_before_join() {
    let _guard=STEP_LOCK.lock().unwrap_or_else(|e|e.into_inner());
    let at=T0-500_000;
    let (dir,fence)=virtual_fence(at);
    publish(&dir);
    let (resume,gate)=mpsc::channel();
    let (ready,wait)=mpsc::channel();
    let gate=Mutex::new(gate);
    OBSERVATION_PROBES.lock().unwrap().push((dir.clone(),Arc::new(move|directory|{
        if directory {
            ready.send(())?;
            gate.lock().unwrap().recv_timeout(3*LIMIT)?;
        }
        Ok(())
    })));
    let c=Control::start(fence).unwrap();
    let Control::Worker(signal,worker)=&c else{unreachable!()};
    assert!(wait.recv_timeout(LIMIT).is_ok());
    STEP.store(T0-249_999,SeqCst);
    let cancelled=reached(||signal.facts().2 || worker.is_finished());
    let before=signal.facts();
    let pending=!worker.is_finished();
    resume.send(()).unwrap();
    let result=c.finish().unwrap();
    OBSERVATION_PROBES.lock().unwrap().retain(|(p,_)|p!=&dir);
    assert!(cancelled && pending);
    assert_eq!((before.0,before.2),(4,true));
    assert!(result.grant.is_none() && matches!(result.stop,Some(Stop::Fault(_))));
}

// A parallel fork can retain a flock past the owner's drop. A Busy check
// consumes the next 1 ms tick, but promotion at the inclusive observation
// deadline cannot advance even 1 us. Synchronize the two handoffs instead.
// Test-owned locks use explicit unlock, which also releases inherited copies.
fn release_barrier(dir: &Path) {
    let lock = File::open(dir.join("release.lock")).unwrap();
    lock.lock().unwrap();
    lock.unlock().unwrap();
}

static HANDOFF: Mutex<Option<PathBuf>> = Mutex::new(None);

fn handoff_fence(at: u64) -> (PathBuf, Fence) {
    // STEP_LOCK serializes the fixtures. Only the controller waits, once,
    // after the observation appears and before its first nonblocking check.
    fn clock() -> u64 {
        if thread::current().name() == Some("proxy-release") {
            let mut pending = HANDOFF.lock().unwrap();
            if let Some(dir) = pending.as_ref().filter(|p| p.join("proxy.observed").exists()) {
                release_barrier(dir);
                *pending = None;
            }
        }
        virtual_now()
    }
    let (dir, mut fence) = virtual_fence(at);
    *HANDOFF.lock().unwrap() = Some(dir.clone());
    fence.p.clock = clock;
    (dir, fence)
}

fn advance_after_grant(dir: &Path, end_senders: impl FnOnce()) {
    // A controller polling too often must still see the T0 records and
    // their clock tick together, so the cadence assertion diagnoses it.
    let _clock = HANDOFF.lock().unwrap();
    release_barrier(dir);
    set(T0);
    end_senders();
    STEP.store(T0, SeqCst);
}
