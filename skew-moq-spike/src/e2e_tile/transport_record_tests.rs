use super::transport_record::*;
use super::{contract::Phase,log::{ObjectKey,SubscriptionKey}};
use moq_transport::session::{ObjectClass,PublicationMetadata,PublicationEvent,PublicationStage};
use serde_json::{Value,json};
use std::{sync::{Arc,Mutex},io::{self,Write},time::Duration};
use super::publisher_log::LogOutput;

/// pa-fp r3: `#[tokio::test]` builds a runtime with every driver, and Tokio's
/// I/O driver opens a Unix socket pair for its signal registry. These tests
/// need only time: a current-thread runtime with the time driver alone.
fn time_only<F:std::future::Future>(body:F)->F::Output {
    tokio::runtime::Builder::new_current_thread().enable_time().build().unwrap().block_on(body)
}
#[derive(Clone,Default)] struct Memory(Arc<Mutex<Vec<u8>>>);
impl Write for Memory {fn write(&mut self,b:&[u8])->io::Result<usize>{self.0.lock().unwrap().extend_from_slice(b);Ok(b.len())}fn flush(&mut self)->io::Result<()>{Ok(())}}
impl LogOutput for Memory {fn sync_all(&mut self)->io::Result<()>{Ok(())}}
impl Memory {fn rows(&self)->Vec<Value>{String::from_utf8(self.0.lock().unwrap().clone()).unwrap().lines().map(|l|serde_json::from_str(l).unwrap()).collect()}}
fn metadata(frame:u64,warmup:bool)->PublicationMetadata {PublicationMetadata {class:ObjectClass::Base,frame,warmup,reference_us:crate::now_us(),expiry_us:None,track:"base".into(),incarnation:1,request:1}}
fn identity(m:&PublicationMetadata)->ObjectKey {ObjectKey {subscription:SubscriptionKey {track:m.track.parse().unwrap(),incarnation:m.incarnation,request:Some(m.request)},phase:if m.warmup {Phase::Warmup}else{Phase::Run},frame:m.frame}}
fn record(memory:Memory,capacity:usize)->Arc<TransportRecord> {TransportRecord::with_output(Box::new(memory),"record-test","publisher",json!({"kind":"config"}),capacity).unwrap()}
async fn finish(r:&TransportRecord){r.finish(true,&SessionTaskEnd::cancelled_at_release(),"not_observed",crate::now_us()+2_000_000).await.unwrap();}

#[test]
fn identities_not_started_and_all_terminal_causes_reconcile() {time_only(async {
    let memory=Memory::default();let r=record(memory.clone(),64);
    for (n,cause) in ["return","expiry","cancellation","error","session_end","not_started","unresolved"].iter().enumerate(){
        let m=metadata(n as u64/2,n%2==0);r.produced(&identity(&m),64,crate::now_us());r.stage(&m,PublicationStage::Opening);
        if *cause!="not_started" {r.open_begin(&m);}
        match *cause {
            "return"=>{r.open_return(&m);r.event(&m,&PublicationEvent::Handoff {bytes:64});r.event(&m,&PublicationEvent::Close {released:0,outcome:"acked"});},
            "error"|"session_end"=>{r.open_error(&m,*cause=="session_end");r.event(&m,&PublicationEvent::Cancellation {stage:PublicationStage::Opening,released:0,waiter_unregistered:false,retained_quic_bytes:None});},
            "expiry"|"not_started"=>r.event(&m,&PublicationEvent::Expiry {stage:PublicationStage::Opening,released:0}),
            "cancellation"=>r.event(&m,&PublicationEvent::Cancellation {stage:PublicationStage::Opening,released:0,waiter_unregistered:false,retained_quic_bytes:None}),
            _=>{},
        }
    }
    finish(&r).await;let rows=memory.rows();let end=&rows.last().unwrap()["row"];
    assert_eq!(end["opens"],json!({"begun":6,"returned":1,"ended_without_stream":{"expiry":1,"cancellation":1,"error":1,"session_end":1},"unresolved":1,"not_started":1}));
    assert_eq!(end["allocation_upper_bound"],7);assert_eq!(end["producer_quiescent"],false);
    let opens:Vec<_>=rows.iter().filter(|r|r["row"]["kind"]=="open").collect();
    assert_eq!(opens[0]["row"]["target"]["object"]["phase"],"warmup");assert_eq!(opens[1]["row"]["target"]["object"]["phase"],"run");
    assert_eq!(opens[0]["row"]["target"]["object"]["frame"],opens[1]["row"]["target"]["object"]["frame"]);
    for (i,row) in rows.iter().enumerate(){assert_eq!(row["seq"],i);}
    assert_eq!(end["rows"],rows.len());assert_eq!(end["dropped_rows"],0);
})}

#[test]
fn per_object_gauges_retire_work_and_persistent_identity_is_first_production() {time_only(async {
    let memory=Memory::default();let r=record(memory.clone(),64);
    let mut first=metadata(0,true);first.class=ObjectClass::Haptic;first.track="haptic".into();
    let mut next=first.clone();next.frame=1;
    r.produced(&identity(&first),40,100);r.produced(&identity(&next),48,110);r.open_begin(&first);
    let a=r.sample_publisher(200);assert_eq!(a["by_class"]["haptic"]["pending_objects"],2);
    assert_eq!(a["by_class"]["haptic"]["pending_bytes"],88);assert_eq!(a["by_class"]["haptic"]["pending_oldest_age_us"],100);
    r.open_return(&first);r.event(&first,&PublicationEvent::Handoff{bytes:40});
    r.stage(&next,PublicationStage::Writing);
    let a=r.sample_publisher(210);assert_eq!(a["by_class"]["haptic"]["in_open_call"],0);
    assert_eq!(a["by_class"]["haptic"]["writing"],1);assert_eq!(a["by_class"]["haptic"]["awaiting_local_close"],1);
    r.event(&next,&PublicationEvent::Handoff{bytes:48});
    let a=r.sample_publisher(220);assert_eq!(a["by_class"]["haptic"]["pending_objects"],0);
    assert!(a["by_class"]["haptic"]["pending_oldest_age_us"].is_null());assert_eq!(a["by_class"]["haptic"]["handed_bytes"],88);
    for m in [&first,&next]{r.event(m,&PublicationEvent::Close {released:0,outcome:"local closed"});}
    let expired=metadata(2,false);r.produced(&identity(&expired),32,100);r.event(&expired,&PublicationEvent::Expiry {stage:PublicationStage::Waiting,released:0});
    assert_eq!(r.sample_publisher(1_000_000)["by_class"]["base"]["pending_objects"],0);
    finish(&r).await;let rows=memory.rows();let open=&rows[1]["row"];
    assert_eq!(open["target"],json!({"persistent":{"subscription":{"track":"haptic","incarnation":1,"request":1},"first":{"phase":"warmup","frame":0}}}));
    assert_eq!(rows.last().unwrap()["row"]["producer_quiescent"],true);
})}

struct Broken;
impl Write for Broken {fn write(&mut self,_:&[u8])->io::Result<usize>{Err(io::Error::other("fixture broken writer"))}fn flush(&mut self)->io::Result<()>{Err(io::Error::other("fixture broken flush"))}}
impl LogOutput for Broken {fn sync_all(&mut self)->io::Result<()>{Err(io::Error::other("fixture broken sync"))}}
#[test]
fn broken_writer_is_failure_and_cannot_certify_an_end() {time_only(async {
    let r=TransportRecord::with_output(Box::new(Broken),"broken","receiver",json!({"kind":"config"}),2).unwrap();
    assert!(r.finish(true,&SessionTaskEnd::observed(100,&Ok::<_,&str>(())),"not_observed",crate::now_us()+1_000_000).await.is_err());
})}

struct Slow {memory:Memory,gate:Arc<(Mutex<bool>,std::sync::Condvar)>}
impl Write for Slow {fn write(&mut self,b:&[u8])->io::Result<usize>{let(lock,cv)=&*self.gate;let mut ready=lock.lock().unwrap();while !*ready {ready=cv.wait(ready).unwrap();}self.memory.write(b)}fn flush(&mut self)->io::Result<()>{Ok(())}}
impl LogOutput for Slow {fn sync_all(&mut self)->io::Result<()>{Ok(())}}
#[test]
fn slow_writer_drops_nonblocking_and_finish_is_bounded() {time_only(async {
    let gate=Arc::new((Mutex::new(false),std::sync::Condvar::new()));let memory=Memory::default();
    let r=TransportRecord::with_output(Box::new(Slow {memory:memory.clone(),gate:gate.clone()}),"slow","publisher",json!({"kind":"config"}),1).unwrap();
    // More rows than the bounded channel and BufWriter can retain.
    for n in 0..2000 {let m=metadata(n,false);r.produced(&identity(&m),64,crate::now_us());r.open_begin(&m);r.open_return(&m);}
    assert!(r.finish(false,&SessionTaskEnd::not_observed(),"not_observed",crate::now_us()+20_000).await.is_err());
    *gate.0.lock().unwrap()=true;gate.1.notify_all();drop(r);
    tokio::time::sleep(Duration::from_millis(20)).await;
})}

#[test]
fn full_queue_records_drops_without_gaps_in_written_sequence() {time_only(async {
    let gate=Arc::new((Mutex::new(false),std::sync::Condvar::new()));let memory=Memory::default();
    let r=TransportRecord::with_output(Box::new(Slow {memory:memory.clone(),gate:gate.clone()}),"overflow","publisher",json!({"kind":"config"}),1).unwrap();
    for n in 0..2000 {let m=metadata(n,false);r.produced(&identity(&m),64,crate::now_us());r.open_begin(&m);r.open_return(&m);r.event(&m,&PublicationEvent::Close {released:0,outcome:"fixture closed"});}
    *gate.0.lock().unwrap()=true;gate.1.notify_all();
    assert!(r.finish(true,&SessionTaskEnd::observed(100,&Ok::<_,&str>(())),"not_observed",crate::now_us()+2_000_000).await.is_err());
    let rows=memory.rows();let end=&rows.last().unwrap()["row"];
    assert_eq!(end["kind"],"end");assert!(end["dropped_rows"].as_u64().unwrap()>0);assert_eq!(end["io_errors"],0);
    for (i,row) in rows.iter().enumerate(){assert_eq!(row["seq"],i);}
    assert_eq!(end["rows"],rows.len());
})}

#[test]
fn amendment_d_preserves_the_observed_result_time_and_error_without_classifying_it() {
    for at in [99,100,101] {
        let observation=SessionTaskObserver::default();
        observation.completed(at,&Err::<(),_>("session closed locally"));
        observation.completed(200,&Ok::<_,&str>(()));
        assert_eq!(serde_json::to_value(observation.end(true)).unwrap(),
            json!({"result":"error","t_us":at,"detail":"session closed locally"}));
    }
    let observation=SessionTaskObserver::default();
    assert_eq!(serde_json::to_value(observation.end(false)).unwrap(),json!({"result":"not_observed","t_us":null,"detail":null}));
    assert_eq!(serde_json::to_value(observation.end(true)).unwrap(),json!({"result":"cancelled_at_release","t_us":null,"detail":null}));
    observation.completed(100,&Ok::<_,&str>(()));
    assert_eq!(serde_json::to_value(observation.end(false)).unwrap(),json!({"result":"ok","t_us":100,"detail":null}));
}

#[test]
fn amendment_d_copies_the_release_row_without_changing_it_or_the_closing_row() {time_only(async {
    use super::{publisher_log::PublisherLog,contract::Arm,log::{Row,LifecyclePoint,EnginePolicies}};
    let transport=Memory::default();let r=record(transport.clone(),64);
    let mut observed=Vec::new();
    for on in [false,true] {
        let memory=Memory::default();let log=PublisherLog::with_output(Box::new(memory.clone()),"release-test").unwrap();
        if on {log.attach_transport(r.clone()).unwrap();}
        log.open(Row::Opening {source_commit:"a".repeat(40),catalogue_sha256:"b".repeat(64),pose_sha256:"c".repeat(64),
            t0_us:4_000_000,arm:Arm::T,host_clock_id:"release-test".into(),clock:"CLOCK_MONOTONIC".into(),
            max_request_id:16384,policies:EnginePolicies::clarification4()}).unwrap();
        log.emit(150,Row::Lifecycle {point:LifecyclePoint::TransportReleased,effective_us:100,identities:Vec::new()});
        assert!(log.close(80,true).unwrap());
        observed.push(memory.rows().into_iter().map(|r|r["row"].clone()).collect::<Vec<_>>());
    }
    assert_eq!(observed[0],observed[1],"transport recording must not change release or closing rows");
    r.finish(true,&SessionTaskEnd::observed(100,&Err::<(),_>("local release")),"observed_local",crate::now_us()+2_000_000).await.unwrap();
    let rows=transport.rows();let end=&rows.last().unwrap()["row"];
    assert_eq!(end["release_t_us"],100,"copy effective_us, not row emission or join time");
    assert_eq!(end["session_task"],json!({"result":"error","t_us":100,"detail":"local release"}));
    let no_release=Memory::default();let r=record(no_release.clone(),64);finish(&r).await;
    assert!(no_release.rows().last().unwrap()["row"]["release_t_us"].is_null());
})}
