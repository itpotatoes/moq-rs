//! C11 section 7/7a: producer observation, parked polling, and continued work.
use super::*;
use std::{future::Future,task::{Context as TaskContext,Poll,Wake,Waker}};
struct Noop;
impl Wake for Noop {fn wake(self:Arc<Self>){}}
const SCRATCH:&str="/home/yjlee/Skew_offsync/work_20261201/w_e2e_pkg_d_clar13";
/// pa-fp r3: `#[tokio::test]` builds a runtime with every driver, and Tokio's
/// I/O driver opens a Unix socket pair for its signal registry. These tests
/// need only time: a current-thread runtime with the time driver alone.
fn time_only<F:std::future::Future>(body:F)->F::Output {
    tokio::runtime::Builder::new_current_thread().enable_time().build().unwrap().block_on(body)
}
const CAUSES:[&str;7]=["SIGINT","SIGTERM","session success","session graceful","session error","signal install","signal read"];
fn log(name:&str)->Arc<PublisherLog> {
    let path=PathBuf::from(SCRATCH).join(format!("{name}-{}-{}.jsonl",std::process::id(),crate::now_us()));
    let log=PublisherLog::create(&path,name).unwrap();
    log.open(Row::Opening {source_commit:"a".repeat(40),catalogue_sha256:"b".repeat(64),pose_sha256:"c".repeat(64),
        t0_us:1,arm:Arm::T,host_clock_id:"stop-test".into(),clock:"CLOCK_MONOTONIC".into(),max_request_id:16384,
        policies:EnginePolicies::clarification4()}).unwrap();log
}
fn observe(source:&stop::StopSource,cause:&str)->bool {
    match cause {
        "SIGINT"|"SIGTERM"=>{source.signal(cause,&Ok(()));false},
        "session success"=>{source.session_finished(&Ok(()));false},
        "session graceful"=>{
            let error=SessionError::WebTransport(web_transport::Error::Session(
                web_transport::quinn::SessionError::WebTransportError(
                    web_transport::quinn::WebTransportError::Closed(0,"end of run".into()))));
            assert!(error.is_graceful_close());source.session_finished(&Err(error));false
        },
        "session error"=>{source.session_finished(&Err(SessionError::Internal));true},
        "signal install"|"signal read"=>{source.signal(cause,&Err(std::io::Error::other("injected handler failure")));true},
        _=>unreachable!(),
    }
}

#[test]
fn every_stop_cause_at_release_minus_one_equality_and_plus_one_in_both_poll_orders() {time_only(async {
    let mut failures=Vec::new();
    for cause in CAUSES {for offset in [-1i64,0,1] {for work_first in [false,true] {
        let log=log("stop-boundary");let (source,mut stopped)=stop::channel();
        let before=crate::now_us();let abnormal=observe(&source,cause);let after=crate::now_us();
        let event=stopped.borrow().first().clone();
        assert!(before<=event.at_us && event.at_us<=after,"observation not captured at producer");
        assert_eq!(event.abnormal,abnormal);assert!(!event.cause.is_empty());
        let release=(event.at_us as i64-offset) as u64;
        let accept=tokio::spawn(async move{AcceptorExit {finished_us:release+2,result:Ok(())}});
        while !accept.is_finished(){tokio::task::yield_now().await;}
        let work=async {if !work_first {tokio::time::sleep(Duration::from_millis(1)).await;}Ok(900)};
        let (end,_rx)=watch::channel(false);
        let result=finish_publisher_work(work,accept,&mut stopped,end,&log,||Some(release),||{}).await;
        let clean=log.close(900,true).unwrap();let expected=!abnormal && offset>=0;
        if result.is_ok()!=expected || clean!=expected {
            failures.push(format!("cause={cause}, offset={offset}, work_first={work_first}: {result:?}, clean={clean}"));
        }
    }}}
    assert!(failures.is_empty(),"stop boundary classifications: {failures:?}");
})}

#[test]
fn stop_is_observed_while_remaining_work_finishes_after_acceptor_exit() {time_only(async {
    let mut failures=Vec::new();
    for cause in CAUSES {
        let log=log("stop-after-accept");let (source,mut stopped)=stop::channel();
        let release=crate::now_us()-1;
        let accept=tokio::spawn(async move{AcceptorExit {finished_us:crate::now_us(),result:Ok(())}});
        while !accept.is_finished(){tokio::task::yield_now().await;}
        let (finish,remaining)=tokio::sync::oneshot::channel();
        let work=async {remaining.await.unwrap();Ok(900)};
        let (end,_rx)=watch::channel(false);
        let mut running=Box::pin(finish_publisher_work(work,accept,&mut stopped,end,&log,||Some(release),||{}));
        let waker=Waker::from(Arc::new(Noop));let mut context=TaskContext::from_waker(&waker);
        assert!(matches!(running.as_mut().poll(&mut context),Poll::Pending));
        let abnormal=observe(&source,cause);
        // Acceptor already joined, work deliberately pending: an abnormal stop
        // must be consumed here, without waiting for the work's completion.
        let early=match running.as_mut().poll(&mut context){Poll::Ready(result)=>Some(result),Poll::Pending=>None};
        let interrupted=early.is_some();let _=finish.send(());
        let result=match early {Some(result)=>result,None=>running.await};
        let clean=log.close(900,true).unwrap();
        if interrupted!=abnormal || result.is_err()!=abnormal || clean==abnormal {
            failures.push(format!("{cause}: interrupted={interrupted}, result={result:?}, clean={clean}"));
        }
    }
    assert!(failures.is_empty(),"stop lost during remaining work: {failures:?}");
})}

#[test]
fn a_later_normal_release_cannot_erase_early_or_abnormal_evidence() {time_only(async {
    for abnormal in [false,true] {for reverse in [false,true] {
        let log=log("multiple-stops");let (source,mut stopped)=stop::channel();
        let bad_time=if abnormal {1001}else{999};
        if reverse {source.observe_at(1002,"normal session release",false);}
        source.observe_at(bad_time,"first failure",abnormal);
        if !reverse {source.observe_at(1002,"normal session release",false);}
        let accept=tokio::spawn(async {AcceptorExit {finished_us:1003,result:Ok(())}});
        while !accept.is_finished(){tokio::task::yield_now().await;}
        let (end,_rx)=watch::channel(false);
        let result=finish_publisher_work(async {Ok(900)},accept,&mut stopped,end,&log,||Some(1000),||{}).await;
        assert!(result.is_err());assert!(!log.close(900,true).unwrap());
    }}
})}

#[test]
fn a_stop_captured_inside_the_winning_work_poll_or_during_join_is_not_lost() {time_only(async {
    for during_join in [false,true] {for cause in CAUSES {
        let log=log("stop-during-finish");let (source,mut stopped)=stop::channel();
        let release=crate::now_us()-1;
        let (done,wait)=tokio::sync::oneshot::channel();
        let accept=tokio::spawn(async move {wait.await.unwrap();AcceptorExit {finished_us:crate::now_us(),result:Ok(())}});
        let work=async {if !during_join {observe(&source,cause);}Ok(900)};
        let (end,_rx)=watch::channel(false);
        let mut running=Box::pin(finish_publisher_work(work,accept,&mut stopped,end,&log,||Some(release),||{}));
        let waker=Waker::from(Arc::new(Noop));let mut context=TaskContext::from_waker(&waker);
        assert!(matches!(running.as_mut().poll(&mut context),Poll::Pending));
        if during_join {observe(&source,cause);}
        done.send(()).unwrap();let result=running.await;
        let abnormal=matches!(cause,"session error"|"signal install"|"signal read");
        assert_eq!(result.is_err(),abnormal,"{cause}, during_join={during_join}");
        assert_eq!(log.close(900,true).unwrap(),!abnormal);
    }}
})}
