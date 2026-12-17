//! Poll the production IO set explicitly. No socket or wall-clock sleeps.
use super::*;
use std::{cell::Cell, time::Duration};
use tokio::{sync::oneshot, time::{Instant, advance}};

const D:u64=20_000_000;
thread_local! {static BASE:Cell<Option<Instant>>=const {Cell::new(None)};}
fn clock()->u64{D+BASE.get().map_or(0,|base|base.elapsed().as_micros() as u64)} // Quinn's process-wide test clock also runs on other threads
type Rows=Arc<Mutex<Vec<Value>>>;
fn log(rows:&Rows,kind:&str)->Vec<Value>{
    rows.lock().unwrap().iter().filter(|x|x["kind"]==kind).cloned().collect()
}
fn link(relay:bool,viewer:Option<u8>)->(Arc<Link>,Rows){
    let rows=Rows::default();
    let sink=rows.clone();
    let l=Observer::new(1,clock,Arc::new(move|x|sink.lock().unwrap().push(x)))
        .link(relay,viewer,"127.0.0.1:1".parse().unwrap(),D).unwrap();
    l.configure_i2(sub::Profile::Sub(sub::Start::LargestObject)).unwrap();
    l.enable_i2_meter().unwrap();
    (l,rows)
}
fn session(error:quinn::SessionError)->SessionError{
    web_transport::Error::Session(error).into()
}
fn close(code:u32)->SessionError{
    session(quinn::WebTransportError::Closed(code,"end".into()).into())
}
fn application(code:u64)->raw::ConnectionError{
    raw::ConnectionError::ApplicationClosed(raw::ApplicationClose{
        error_code:code.try_into().unwrap(),reason:bytes::Bytes::from_static(b"end")})
}
fn check(l:&Link,rows:&Rows){
    for work in log(rows,"io_start"){
        for kind in ["io_start","io_end","io_join"]{
            assert_eq!(log(rows,kind).iter().filter(|x|x["work"]==work["work"]).count(),1,"{work} {kind}");
        }
    }
    let tasks=log(rows,"sub_task");
    for birth in tasks.iter().filter(|x|x["action"]=="birth"){
        assert_eq!(tasks.iter().filter(|x|x["id"]==birth["id"] && x["action"]=="free").count(),1);
    }
    assert_eq!(log(rows,"io_stopped")[0]["active"],0);
    assert_eq!(log(rows,"i2_ingress_end")[0]["open"],0);
    assert_eq!(log(rows,"observer_join")[0]["active"],0);
    assert_eq!(l.balances(),[0;3]);
}

async fn order(relay:bool,early:usize,boundary:Option<bool>,late:bool){
    BASE.set(Some(Instant::now()));
    let mut sends=vec![];
    let mut links=vec![];
    let mut joins=vec![];
    for viewer in [None,Some(0),Some(1),Some(2)]{
        let (l,rows)=link(relay,viewer);
        let mut set=IoSet::reserve(l.clone()).unwrap();
        let (tx,rx)=oneshot::channel();
        let (ack,ready)=oneshot::channel();
        set.start("datagrams",async move{ack.send(()).unwrap();Err(rx.await.unwrap())});
        for kind in ["timeouts","control_in","control_out","uni"]{
            set.start(kind,std::future::pending());
        }
        if relay && viewer==Some(0){
            let pump=l.clone();
            set.start("sub_output",async move{pump.run_sub_output().await});
        }
        assert!(futures::poll!(set.children.next()).is_pending());
        ready.await.unwrap();
        sends.push(Some(tx));
        links.push((l,rows));
        joins.push(set);
    }
    advance(Duration::from_millis(1)).await;
    let mut futures=vec![];
    for (set,(l,rows)) in joins.into_iter().zip(&links){
        l.i2_accept_stop(clock(),"drain").unwrap();
        let mut f=Box::pin(set.settle(None,boundary));
        assert!(futures::poll!(&mut f).is_pending());
        assert!(*l.draining.borrow());
        if l.dynamic().is_some() && relay{
            assert!(log(rows,"io_end").iter().any(|x|x["work"]=="sub_output"));
        }
        if !late{
            l.owners_done();
            assert!(futures::poll!(&mut f).is_pending()); // consume owner wake and arm timer
        }
        futures.push(f);
    }
    if late {
        advance(Duration::from_millis(1750)).await;
        for (f,(l,_)) in futures.iter_mut().zip(&links){
            l.owners_done();
            assert!(futures::poll!(f).is_pending());
        }
    }else{
        advance(Duration::from_millis(if boundary.is_some(){100}else{85})).await;
    }
    // Let the paused driver process the timer wheel before making both
    // branches ready. The supervisor itself remains unpolled.
    tokio::task::yield_now().await;
    for tx in sends.iter_mut().take(early){tx.take().unwrap().send(close(0)).unwrap();}
    if boundary.is_none() && !late{
        for (f,(_,rows)) in futures.iter_mut().zip(&links).take(early){
            assert!(futures::poll!(f).is_pending());
            assert!(log(rows,"io_end").iter().any(|x|x["work"]=="datagrams" && x["error"].is_string()));
        }
        advance(Duration::from_millis(15)).await;
    }else if late{advance(Duration::from_millis(49)).await;}
    assert_eq!(clock()-D,if late{1_800_000}else{101_000});
    for (i,mut f) in futures.into_iter().enumerate(){
        let std::task::Poll::Ready(result)=futures::poll!(&mut f) else{panic!("missed settle deadline")};
        let (l,rows)=&links[i];
        check(l,rows);
        let terminal=log(rows,"io_end").into_iter().find(|x|x["work"]=="datagrams").unwrap();
        if i>=early || boundary==Some(true){
            assert_eq!(terminal["cancelled"],true,"{boundary:?} {i} {early} {late} {terminal}");
            if let Some(tx)=sends[i].take(){assert!(tx.send(close(0)).is_err());}
        }else{
            assert!(terminal["error"].is_string());
            assert_eq!(terminal["orderly"],true,"typed terminal retained");
        }
        assert!(result.is_ok(),"orderly close poisoned idle receive: {result:?}");
    }
}

#[tokio::test(start_paused=true)]
async fn close_orders(){
    for relay in [true,false]{
        for early in [0,1,4]{order(relay,early,None,false).await;}
        for timer in [true,false]{order(relay,4,Some(timer),false).await;}
        order(relay,0,None,true).await;
    }
}

async fn outcome(kind:&'static str,e:SessionError,prior:Option<SessionError>,after:bool)->Result<()>{
    BASE.set(Some(Instant::now()));
    let (l,rows)=link(false,None);
    let mut set=IoSet::reserve(l.clone())?;
    let (tx,rx)=oneshot::channel();
    set.start(kind,async move{Err(rx.await.unwrap())});
    assert!(futures::poll!(set.children.next()).is_pending());
    if after{advance(Duration::from_millis(1)).await;}
    l.i2_accept_stop(clock(),"drain")?;
    l.owners_done();
    let mut join=Box::pin(set.settle(prior,None));
    assert!(futures::poll!(&mut join).is_pending());
    tx.send(e).unwrap();
    assert!(futures::poll!(&mut join).is_pending());
    assert_eq!(log(&rows,"io_end").len(),1);
    advance(Duration::from_millis(101)).await;
    let result=join.await;
    check(&l,&rows);
    result
}

#[tokio::test(start_paused=true)]
async fn typed_terminals(){
    for error in [close(7),session(raw::ConnectionError::LocallyClosed.into()),
        session(raw::ConnectionError::TimedOut.into()),SessionError::WrongSize,
        SessionError::ProtocolViolation("closed".into()),crate::coding::DecodeError::More(1).into()]{
        assert!(outcome("datagrams",error,None,true).await.is_err());
    }
    assert!(outcome("datagrams",close(0),None,false).await.is_err(),"inclusive D");
    for kind in ["sub_output","control_out","uni","timeouts"]{
        assert!(outcome(kind,close(0),None,true).await.is_err(),"must retain {kind}");
    }
    let prior=outcome("datagrams",close(0),Some(SessionError::WrongSize),true).await;
    assert!(matches!(prior,Err(SessionError::WrongSize)));
    for code in [0,quinn::proto::error_to_http3(0)]{
        let zero=session(quinn::SessionError::ConnectionError(application(code)));
        assert!(outcome("datagrams",zero,None,true).await.is_ok(),"application zero");
    }
    let read=quinn::ReadError::SessionError(quinn::WebTransportError::Closed(0,"end".into()).into());
    assert!(outcome("control_in",web_transport::Error::Read(read).into(),None,true).await.is_ok());
}

#[test]
fn connect_eof_needs_proof(){
    let ambiguous=session(raw::ConnectionError::LocallyClosed.into());
    let local=Some(raw::ConnectionError::LocallyClosed);
    assert!(!ambiguous.orderly_receive(local.clone(),false));
    assert!(ambiguous.orderly_receive(local,true));
    assert!(ambiguous.orderly_receive(Some(application(0)),false));
    assert!(!ambiguous.orderly_receive(Some(application(7)),true));
    assert!(!close(0).orderly_receive(Some(raw::ConnectionError::TimedOut),false));
    assert!(!close(0).orderly_receive(Some(application(7)),false));
    assert!(!close(9).orderly_receive(Some(application(0)),false));
}

#[tokio::test(start_paused=true)]
async fn pending_controls(){
    for reading in [true,false]{
        BASE.set(Some(Instant::now()));
        let (l,rows)=link(true,None);
        let mut set=IoSet::reserve(l.clone()).unwrap();
        let link=l.clone();
        set.start(if reading{"control_in"}else{"control_out"},async move{
            if reading{
                link.control_read.store(true,Ordering::Release);
                Link::wait(&link.draining).await;
                Err(close(0))
            }else{
                link.control_write.store(true,Ordering::Release);
                std::future::pending().await
            }
        });
        assert!(futures::poll!(set.children.next()).is_pending());
        advance(Duration::from_millis(1)).await;
        l.i2_accept_stop(clock(),"drain").unwrap();
        l.owners_done();
        let mut f=Box::pin(set.settle(None,None));
        assert!(futures::poll!(&mut f).is_pending());
        advance(Duration::from_millis(101)).await;
        let error=f.await.unwrap_err();
        if reading{assert!(matches!(error,SessionError::WebTransport(_)));}
        else{assert!(matches!(error,SessionError::WrongSize));}
        check(&l,&rows);
    }
}

#[tokio::test(start_paused=true)]
async fn owner_timeout(){
    BASE.set(Some(Instant::now()));
    let (l,rows)=link(true,None);
    let mut set=IoSet::reserve(l.clone()).unwrap();
    set.start("datagrams",std::future::pending());
    advance(Duration::from_millis(1)).await;
    l.i2_accept_stop(clock(),"drain").unwrap();
    let mut f=Box::pin(set.settle(None,None));
    assert!(futures::poll!(&mut f).is_pending());
    advance(Duration::from_millis(1799)).await;
    assert!(f.await.is_err(),"owners never signalled");
    check(&l,&rows);
}

#[tokio::test]
async fn intentional_local(){
    let (session,_peer)=super::loopback::endpoints().await;
    BASE.set(Some(Instant::now()-Duration::from_millis(1)));
    let (l,_rows)=link(false,None);
    l.native.set(session).unwrap();
    let local=super::settle_tests::session(raw::ConnectionError::LocallyClosed.into());
    assert!(!l.orderly_idle("datagrams",&close(0)),"no drain");
    l.signal_drain();
    l.finish_i2_connection().await.1.unwrap();
    assert!(l.orderly_idle("datagrams",&local),"intentional local close");
    assert!(l.local_close_us().is_some_and(|at| D < at && at <= clock()));
    assert!(!l.orderly_idle("control_out",&local));
}

#[tokio::test]
async fn late_quinn_proof(){
    for code in [0u32, 7] {
        let (peer,native)=super::loopback::endpoints().await;
        BASE.set(Some(Instant::now()-Duration::from_millis(1)));
        let (l,rows)=link(true,Some(0));
        l.native.set(native).unwrap();
        l.i2_accept_stop(clock(),"drain").unwrap();
        let mut set=IoSet::reserve(l.clone()).unwrap();
        set.start("datagrams",async { Err(session(raw::ConnectionError::LocallyClosed.into())) });
        let mut f=Box::pin(set.settle(None,None));
        assert!(futures::poll!(&mut f).is_pending());
        let first=log(&rows,"io_end");
        assert_eq!(first.len(),1);
        assert!(raw::Connection::close_reason(l.native().unwrap()).is_none());
        peer.close(code,b"end");
        let reason=tokio::time::timeout(Duration::from_secs(1),
            raw::Connection::closed(l.native().unwrap())).await.unwrap();
        assert!(matches!(reason,raw::ConnectionError::LocallyClosed),"{reason:?}");
        assert!(matches!(l.native().unwrap().close_reason(),
            Some(quinn::SessionError::WebTransportError(quinn::WebTransportError::Closed(n,_))) if code==n));
        l.owners_done();
        let result=f.await;
        assert_eq!(result.is_ok(),code==0,"late peer close proof");
        assert_eq!(first[0]["close"]["wt"],"LocallyClosed");
        assert_eq!(first[0]["close"]["draining"],true);
        assert_eq!(first[0]["close"]["quinn"],Value::Null);
        assert_eq!(first[0]["close"]["local_us"],Value::Null);
        assert_eq!(first[0]["close"]["pending"],true);
        let join=&log(&rows,"io_join")[0];
        assert_eq!(join["recheck"]["quinn"],"LocallyClosed");
        assert_eq!(join["recheck"]["wt"]["capsule"],code);
        assert_eq!(join["recheck"]["accepted"],code==0);
        check(&l,&rows);
    }
}

#[test]
fn conflicting_late_causes(){
    let eof=session(raw::ConnectionError::LocallyClosed.into());
    let local=raw::ConnectionError::LocallyClosed;
    let zero=quinn::SessionError::from(quinn::WebTransportError::Closed(0,"end".into()));
    let nonzero=quinn::SessionError::from(quinn::WebTransportError::Closed(1,"error".into()));
    assert!(confirmed_close(&eof,None,Some(application(0)),false));
    assert!(!confirmed_close(&eof,None,None,true));
    assert!(!confirmed_close(&eof,Some(&zero),Some(application(1)),false));
    assert!(!confirmed_close(&eof,Some(&nonzero),Some(application(0)),true));
    assert!(!confirmed_close(&eof,None,Some(local.clone()),false));
    assert!(confirmed_close(&eof,None,Some(local),true));
}

mod live3;
mod live4;
