//! Credit and header fixtures keep QUIC drivers and acknowledgements running.
use anyhow::{Context,Result};
use bytes::Bytes;
use moq_native_ietf::{quic,tls};
use moq_transport::{coding::TrackNamespace,serve::Track,session::{Session,SessionConfig,DataPriorityMapping,
    ObjectClass,PublicationObserver,PublicationMetadata,PublicationEvent,PublicationStage,PublicationHold}};
use skew_moq::e2e_tile::{endpoint,transport_record::{Recording,process},publisher_log::PublisherLog,
    log::{Row,Production,ObjectKey,SubscriptionKey,EnginePolicies},contract::{Arm,Phase}};
use std::{path::PathBuf,sync::{Arc,Mutex},time::Duration};

const ROOT:&str="/home/yjlee/Skew_offsync/work_20261201/w_e2e_pkg_d_clar13";
const STEP:Duration=Duration::from_secs(10); // fixture liveness, not latency acceptance
fn tls(server:bool)->tls::Config {
    let root=PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../moq-relay-ietf/tests/fixtures");
    tls::Args {disable_verify:true,cert:if server {vec![root.join("localhost-test-only.crt")]}else{vec![]},
        key:if server {vec![root.join("localhost-test-only.key")]}else{vec![]},..Default::default()}.load().unwrap()
}
struct Connections {pub_session:web_transport::Session,sub_session:web_transport::Session,
    publisher:quic::telemetry::Telemetry,receiver:quic::telemetry::Telemetry,
    _client:quic::Endpoint,_server:quic::Endpoint,_acceptor:quic::Server,kind:moq_transport::session::Transport}
async fn connections(limit:u32,raw:bool)->Result<Connections> {
    let start=skew_moq::now_us();
    let socket=std::net::UdpSocket::bind("127.0.0.1:0")?;let addr=socket.local_addr()?;
    let (config,mut rx)=endpoint::receiver(socket,tls(true)).with_max_concurrent_uni_streams(limit).with_telemetry();
    let mut server=quic::Endpoint::new(config)?;let mut acceptor=server.server.take().unwrap();
    let (config,mut tx)=endpoint::publisher(tls(false))?.with_max_concurrent_uni_streams(limit).with_telemetry();
    let client=quic::Endpoint::new(config)?;
    let url=format!("{}://{addr}",if raw {"moqt"}else{"https"}).parse()?;
    let (outgoing,incoming)=tokio::join!(client.client.connect(&url,None),acceptor.accept());
    let (pub_session,_,kind)=outgoing?;let (sub_session,_,_)=incoming.context("accept")?;
    let publisher=tx.recv().await.unwrap();let receiver=rx.recv().await.unwrap();
    assert_eq!(publisher.applied.max_concurrent_uni_streams,limit);assert_eq!(receiver.applied.max_concurrent_uni_streams,limit);
    println!("C13_SETUP {}",serde_json::json!({"limit":limit,"diagnostic":limit==100,"raw":raw,
        "setup_us":skew_moq::now_us()-start,"process_after_setup":process()?,"scope":"both endpoints in this fixture process"}));
    Ok(Connections {pub_session,sub_session,publisher,receiver,_client:client,_server:server,_acceptor:acceptor,kind})
}
fn path(name:&str)->PathBuf {PathBuf::from(ROOT).join(format!("{name}_{}_{}",std::process::id(),skew_moq::now_us()))}

#[tokio::test(flavor="multi_thread",worker_threads=4)]
async fn raw_credit_100_requires_thirteen_finished_reads_and_recovers()->Result<()> {
    let pair=connections(100,true).await?;
    let tx=pair.publisher.fixture_connection();let rx=pair.receiver.fixture_connection();
    let mut held=Vec::new();let mut durations=Vec::new();
    for _ in 0..100 {let before=skew_moq::now_us();let mut stream=tx.open_uni().await?;
        durations.push(skew_moq::now_us()-before);stream.write_all(&[7;32]).await?;stream.finish()?;
        held.push(rx.accept_uni().await?);}
    assert!(101*32<1_250_000 && 101*32<10_000_000,"neither byte window can bind this fixture");
    let pending_enter=skew_moq::now_us();let mut next=Box::pin(tx.open_uni());
    tokio::select! {result=&mut next=>panic!("credit 101 unexpectedly opened: {result:?}"),_=tokio::time::sleep(Duration::from_millis(20))=>{}}
    for stream in held.iter_mut().take(13){assert_eq!(stream.read_to_end(32).await?,vec![7;32]);}
    let mut returned=tokio::time::timeout(STEP,&mut next).await??;durations.push(skew_moq::now_us()-pending_enter);returned.write_all(&[1]).await?;returned.finish()?;
    for stream in held.iter_mut().skip(13){stream.read_to_end(32).await?;}
    assert_eq!(rx.accept_uni().await?.read_to_end(1).await?,vec![1]);
    println!("C13_RAW {}",serde_json::json!({"limit":100,"diagnostic":true,"open_us":durations,
        "freed_before_recovery":13,"max_streams_rx":tx.stats().frame_rx.max_streams_uni}));
    tx.close(0u32.into(),b"fixture complete");Ok(())
}

struct Trace {log:Arc<PublisherLog>,events:Mutex<Vec<(PublicationMetadata,PublicationEvent)>>,notify:tokio::sync::Notify}
impl PublicationObserver for Trace {
    fn now_us(&self)->u64{skew_moq::now_us()}
    fn record(&self,m:&PublicationMetadata,e:PublicationEvent){self.log.record(m,e.clone());self.events.lock().unwrap().push((m.clone(),e));self.notify.notify_one();}
    fn stage(&self,m:&PublicationMetadata,s:PublicationStage){self.log.stage(m,s);}
    fn write_begin(&self,m:&PublicationMetadata){self.log.write_begin(m);}
    fn open_begin(&self,m:&PublicationMetadata){self.log.open_begin(m);}
    fn open_return(&self,m:&PublicationMetadata){self.log.open_return(m);}
    fn open_error(&self,m:&PublicationMetadata,end:bool){self.log.open_error(m,end);}
}
impl Trace {
    async fn terminal(&self,track:&str,frame:u64)->PublicationEvent {
        tokio::time::timeout(STEP,async{loop {let notified=self.notify.notified();
            if let Some((_,e))=self.events.lock().unwrap().iter().find(|(m,e)|m.track==track&&m.frame==frame&&matches!(e,PublicationEvent::Handoff{..}|PublicationEvent::Expiry{..})){return e.clone();}notified.await;
        }}).await.unwrap()
    }
    fn send(&self,sender:&mut moq_transport::session::PublicationSender,track:&str,request:u64,class:ObjectClass,frame:u64){
        let at=skew_moq::now_us();let m=PublicationMetadata {class,frame,warmup:false,reference_us:at,
            expiry_us:class.expiry_delay_us().map(|d|at+d),track:track.into(),incarnation:1,request};
        self.log.emit(at,Row::Production {object:ObjectKey {subscription:SubscriptionKey {track:track.parse().unwrap(),incarnation:1,request:Some(request)},phase:Phase::Run,frame},
            reference_us:at,expiry_us:m.expiry_us,production:Production::Produced {bytes_including_header:32},production_lock_order:frame+1});
        sender.send(m,Bytes::from(vec![7;32]),PublicationHold::None).unwrap();
    }
}

async fn session_fixture(limit:u32,header_block:bool)->Result<()> {
    let pair=connections(limit,false).await?;let native=pair.publisher.fixture_connection().clone();
    let output=path(if header_block {"header"}else{"session"});std::fs::create_dir(&output)?;
    let name=if header_block {"header-fixture"}else{"credit-fixture"};
    let mut recording=Recording::start(&output.join("publisher_transport.jsonl"),name,"publisher",&"b".repeat(40),vec![],pair.publisher)?;
    let log=PublisherLog::create(&output.join("publisher.jsonl"),name)?;log.attach_transport(recording.record.clone())?;
    log.open(Row::Opening {source_commit:"b".repeat(40),catalogue_sha256:"c".repeat(64),pose_sha256:"d".repeat(64),
        t0_us:skew_moq::now_us()+100_000,arm:Arm::T,host_clock_id:"fixture".into(),clock:"CLOCK_MONOTONIC".into(),max_request_id:16384,policies:EnginePolicies::clarification4()})?;
    let trace=Arc::new(Trace {log:log.clone(),events:Mutex::new(Vec::new()),notify:Default::default()});
    let config=SessionConfig {max_request_id:16384,data_priority_mapping:DataPriorityMapping::MoqtV2};
    let (a,b)=tokio::join!(Session::connect_with_config(pair.pub_session,None,pair.kind,config.clone()),Session::accept_with_config(pair.sub_session,None,pair.kind,config));
    let (pub_session,mut publisher,_)=a?;let(sub_session,_,subscriber)=b?;let mut subscriber=subscriber.unwrap();
    let (resume,gate)=tokio::sync::watch::channel(false);
    let pub_task=tokio::spawn(pub_session.run());let sub_task=tokio::spawn(sub_session.run_with_receive_gate(Some(gate)));
    let namespace=TrackNamespace::from_utf8_path(name);let ns=publisher.publish_namespace_open(namespace.clone())?;
    let mut remote=subscriber.published_namespace().await.context("namespace ended")?;remote.ok()?;ns.ok().await?;
    let mut senders=Vec::new();let mut handles=Vec::new();let mut forwards=Vec::new();let mut readers=Vec::new();
    let tracks=if header_block {vec![("base",ObjectClass::Base)]}else{vec![("haptic",ObjectClass::Haptic),("ctl",ObjectClass::Control),("t0-v8",ObjectClass::Enhancement),("base",ObjectClass::Base)]};
    for (track,class) in tracks {
        let(writer,reader)=Track::new(namespace.clone(),track).produce();readers.push(reader);
        let mut sub=subscriber.clone();let req=tokio::spawn(async move{sub.subscribe_open(writer).await});
        let mut incoming=ns.subscribed().await?.unwrap();let id=incoming.info.id;
        let(sender,input)=incoming.accept_publication(class,1,trace.clone(),Arc::new(||{})).await?;
        let handle=req.await??;handle.ok().await?;
        forwards.push(tokio::spawn(incoming.serve_publication(input)));handles.push(handle);senders.push((sender,id,track,class));
    }
    if !header_block {
        for i in 0..2 {let(s,id,t,c)=&mut senders[i];trace.send(s,t,*id,*c,0);assert!(matches!(trace.terminal(t,0).await,PublicationEvent::Handoff{..}));}
        for frame in 0..97 {let(s,id,t,c)=&mut senders[2];trace.send(s,t,*id,*c,frame);assert!(matches!(trace.terminal(t,frame).await,PublicationEvent::Handoff{..}));}
        let(s,id,t,c)=&mut senders[2];let reference_us=skew_moq::now_us();
        let duplicate=PublicationMetadata {class:*c,frame:96,warmup:false,reference_us,expiry_us:Some(reference_us+60_000),track:t.to_string(),incarnation:1,request:*id};
        assert!(matches!(s.send(duplicate,Bytes::from(vec![7;32]),PublicationHold::None),Err(moq_transport::session::SessionError::Duplicate)),
            "no repeated phase/frame may open a second stream");
        assert!(100*128<1_250_000 && 100*128<10_000_000,"payloads and framing cannot fill a byte window");
    } else {native.set_send_window(0);}
    let last=senders.len()-1;let(s,id,t,c)=&mut senders[last];trace.send(s,t,*id,*c,0);
    let terminal=trace.terminal("base",0).await;
    if limit==100||header_block {assert!(matches!(terminal,PublicationEvent::Expiry {stage:PublicationStage::Opening,..}));}
    else {assert!(matches!(terminal,PublicationEvent::Handoff{..}));}
    if header_block {
        // SETTINGS used index 0; the cancelled wrapper allocated index 1
        // before blocking on its header. The next raw allocation is index 2.
        let probe=native.open_uni().await?;assert_eq!(probe.id().index(),2);drop(probe);native.set_send_window(10_000_000);
    }
    resume.send(true)?;
    if limit==100 {let(s,id,t,c)=&mut senders[last];trace.send(s,t,*id,*c,1);assert!(matches!(trace.terminal(t,1).await,PublicationEvent::Handoff{..}),"credit returns after reads resume");}
    drop(senders);drop(handles);drop(remote);drop(ns);
    for forward in forwards {let _=tokio::time::timeout(STEP,forward).await?;}
    let expected_begun=if header_block {1}else if limit==100 {101}else{100};
    if !header_block {
        let probe=tokio::time::timeout(STEP,native.open_uni()).await??;
        // The credit-starved call expires BEFORE allocation; begun is an
        // upper bound, not an exact allocation count. All other calls return.
        let expected_allocated=expected_begun-u64::from(limit==100);
        assert_eq!(probe.id().index(),1+expected_allocated,"SETTINGS plus one allocation per returned call, no retry");drop(probe);
    }
    pub_task.abort();sub_task.abort();let _=pub_task.await;let _=sub_task.await;
    recording.stop(skew_moq::now_us()+2_000_000).await?;
    log.close(0,true)?;recording.record.finish(true,&skew_moq::e2e_tile::transport_record::SessionTaskEnd::cancelled_at_release(),recording.connection_close,skew_moq::now_us()+2_000_000).await?;
    let rows:Vec<serde_json::Value>=std::fs::read_to_string(output.join("publisher_transport.jsonl"))?.lines().map(|l|serde_json::from_str(l).unwrap()).collect();
    let base=rows.iter().find(|r|r["row"]["kind"]=="open"&&r["row"]["class"]=="base"&&r["row"]["target"]["object"]["frame"]==0).unwrap();
    if limit==100||header_block {assert!(base["row"]["return_us"].is_null());assert_eq!(base["row"]["end"]["cause"],"expiry");}
    else {assert!(base["row"]["return_us"].is_u64());}
    let end=&rows.last().unwrap()["row"];assert_eq!(end["opens"]["unresolved"],0);assert_eq!(end["opens"]["not_started"],0);assert_eq!(end["producer_quiescent"],true);
    assert_eq!(end["opens"]["begun"],expected_begun);
    let waits:Vec<_>=rows.iter().filter(|r|r["row"]["kind"]=="open").map(|r|{let x=&r["row"];x["return_us"].as_u64().or_else(||x["end"]["t_us"].as_u64()).unwrap()-x["enter_us"].as_u64().unwrap()}).collect();
    println!("C13_SESSION {}",serde_json::json!({"limit":limit,"diagnostic":limit==100,"header_block":header_block,"directory":output,"open_us":waits}));
    Ok(())
}
#[tokio::test(flavor="multi_thread",worker_threads=4)]
async fn session_credit_100_expires_base_and_65536_hands_it_off()->Result<()> {for limit in [100,65_536]{session_fixture(limit,false).await?;}Ok(())}
#[tokio::test(flavor="multi_thread",worker_threads=4)]
async fn wrapper_cancelled_during_header_counts_the_allocated_unreturned_call()->Result<()> {session_fixture(65_536,true).await}

#[tokio::test(flavor="multi_thread",worker_threads=4)]
async fn record_open_failure_and_sampler_cancellation_do_not_write_a_certifying_end()->Result<()> {
    let pair=connections(65_536,false).await?;
    let missing=path("absent_parent").join("publisher_transport.jsonl");
    assert!(Recording::start(&missing,"file-failure","publisher",&"b".repeat(40),vec![],pair.publisher).is_err());
    let output=path("cancelled_record.jsonl");
    let recording=Recording::start(&output,"cancelled","receiver",&"b".repeat(40),vec![],pair.receiver)?;
    tokio::time::sleep(Duration::from_millis(25)).await;
    drop(recording); // Drop stops/aborts the sampler, releases its handle and disconnects the writer.
    tokio::time::sleep(Duration::from_millis(25)).await;
    let rows:Vec<serde_json::Value>=std::fs::read_to_string(output)?.lines().map(|l|serde_json::from_str(l).unwrap()).collect();
    assert!(rows.iter().all(|r|r["row"]["kind"]!="end"));Ok(())
}


#[tokio::test(flavor="multi_thread",worker_threads=4)]
async fn c13r2_real_forwarder_abort_retains_unobserved_close() -> Result<()> {
    let pair=connections(65536,false).await?;
    let output=path("r2_persistent_cancel");std::fs::create_dir(&output)?;
    let mut recording=Recording::start(&output.join("transport.jsonl"),"close-probe","publisher",&"b".repeat(40),vec![],pair.publisher)?;
    let log=PublisherLog::create(&output.join("publisher.jsonl"),"close-probe")?;log.attach_transport(recording.record.clone())?;
    log.open(Row::Opening{source_commit:"b".repeat(40),catalogue_sha256:"c".repeat(64),pose_sha256:"d".repeat(64),t0_us:skew_moq::now_us()+100_000,arm:Arm::T,host_clock_id:"probe".into(),clock:"CLOCK_MONOTONIC".into(),max_request_id:16384,policies:EnginePolicies::clarification4()})?;
    let trace=Arc::new(Trace{log:log.clone(),events:Mutex::new(Vec::new()),notify:Default::default()});
    let conf=SessionConfig{max_request_id:16384,data_priority_mapping:DataPriorityMapping::MoqtV2};
    let(a,b)=tokio::join!(Session::connect_with_config(pair.pub_session,None,pair.kind,conf.clone()),Session::accept_with_config(pair.sub_session,None,pair.kind,conf));
    let(ps,mut publisher,_)=a?;let(ss,_,subscriber)=b?;let mut subscriber=subscriber.unwrap();
    let pub_task=tokio::spawn(ps.run());let sub_task=tokio::spawn(ss.run());
    let namespace=TrackNamespace::from_utf8_path("close-probe");let ns=publisher.publish_namespace_open(namespace.clone())?;
    let mut remote=subscriber.published_namespace().await.context("namespace")?;remote.ok()?;ns.ok().await?;
    let(writer,_reader)=Track::new(namespace,"haptic").produce();let request=tokio::spawn(async move{subscriber.subscribe_open(writer).await});
    let mut incoming=ns.subscribed().await?.unwrap();let id=incoming.info.id;
    let(mut sender,input)=incoming.accept_publication(ObjectClass::Haptic,1,trace.clone(),Arc::new(||{})).await?;
    let handle=request.await??;handle.ok().await?;
    let forward=tokio::spawn(incoming.serve_publication(input));
    trace.send(&mut sender,"haptic",id,ObjectClass::Haptic,0);
    assert!(matches!(trace.terminal("haptic",0).await,PublicationEvent::Handoff{..}));
    tokio::time::sleep(Duration::from_millis(45)).await;
    forward.abort();let _=forward.await;let aborted_at=skew_moq::now_us();
    tokio::time::sleep(Duration::from_millis(45)).await;
    let events=trace.events.lock().unwrap().clone();
    let closes=events.iter().filter(|(_,e)|matches!(e,PublicationEvent::Close{..})).count();
    let cancels=events.iter().filter(|(_,e)|matches!(e,PublicationEvent::Cancellation{stage:PublicationStage::AckWaiting,..})).count();
    drop(sender);drop(handle);drop(remote);drop(ns);pub_task.abort();sub_task.abort();let _=pub_task.await;let _=sub_task.await;
    recording.stop(skew_moq::now_us()+1_000_000).await?;log.close(0,true)?;
    recording.record.finish(true,&skew_moq::e2e_tile::transport_record::SessionTaskEnd::cancelled_at_release(),recording.connection_close,skew_moq::now_us()+1_000_000).await?;
    let rows:Vec<serde_json::Value>=std::fs::read_to_string(output.join("transport.jsonl"))?.lines().map(|l|serde_json::from_str(l).unwrap()).collect();
    let after:Vec<_>=rows.iter().filter(|r|r["row"]["kind"]=="sample"&&r["row"]["read_start_us"].as_u64().unwrap()>aborted_at).map(|r|r["row"]["publisher"]["by_class"]["haptic"]["awaiting_local_close"].as_u64().unwrap()).collect();
    println!("REVIEW_CLOSE directory={} observed_closes={closes} ack_wait_cancellations={cancels} sampled_after={after:?}",output.display());
    assert_eq!(closes,0);assert_eq!(cancels,1);assert!(!after.is_empty());assert!(after.iter().all(|&n|n==1),"a cancellation is not an observed close");
    Ok(())
}
