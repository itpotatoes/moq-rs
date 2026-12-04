//! Real adapter and process boundaries; only the engine setup reads real poses.
use super::*;
use moq_transport::session::{Session,SessionConfig,DataPriorityMapping};
use std::path::Path;
const SCRATCH:&str="/home/yjlee/Skew_offsync/work_20261201/w_e2e_pkg_d_clar13";

struct Connection {
    publisher:moq_transport::session::Publisher,subscriber:Subscriber,peer:web_transport::Session,
    session_observation:Arc<crate::e2e_tile::transport_record::SessionTaskObserver>,
    ended:watch::Receiver<Option<SessionEnd>>,pub_stopped:crate::e2e_tile::publisher::stop::StopWatch,keep:Vec<Box<dyn std::any::Any+Send>>,
}
async fn connection()->Connection {
    let fixtures=Path::new(env!("CARGO_MANIFEST_DIR")).join("../moq-relay-ietf/tests/fixtures");
    let tls=moq_native_ietf::tls::Args {cert:vec![fixtures.join("localhost-test-only.crt")],
        key:vec![fixtures.join("localhost-test-only.key")],disable_verify:true,..Default::default()}.load().unwrap();
    let socket=std::net::UdpSocket::bind("127.0.0.1:0").unwrap();let addr=socket.local_addr().unwrap();
    let mut endpoint=moq_native_ietf::quic::Endpoint::new(moq_native_ietf::quic::Config::with_socket(socket,None,tls)).unwrap();
    let mut server=endpoint.server.take().unwrap();
    let config=SessionConfig{max_request_id:16384,data_priority_mapping:DataPriorityMapping::MoqtV2};
    let accept=tokio::spawn(async move {
        let (transport,_,kind)=server.accept().await.unwrap();
        let result=Session::accept_with_config(transport,None,kind,config).await.unwrap();(result,server)
    });
    let (transport,_,kind)=endpoint.client.connect(&format!("https://{addr}").parse().unwrap(),None).await.unwrap();
    let peer=transport.clone();
    let (pub_session,publisher,_)=Session::connect_with_config(transport,None,kind,SessionConfig {
        max_request_id:16384,data_priority_mapping:DataPriorityMapping::MoqtV2}).await.unwrap();
    let ((sub_session,_,subscriber),server)=accept.await.unwrap();let subscriber=subscriber.unwrap();
    let (pub_stop,pub_stopped)=crate::e2e_tile::publisher::stop::channel();
    let pub_task=tokio::spawn(async move{let result=pub_session.run().await;pub_stop.session_finished(&result);result});
    let session_observation=Arc::new(crate::e2e_tile::transport_record::SessionTaskObserver::default());
    let (sub_task,ended)=spawn_receiver_session_observed(sub_session,subscriber.clone(),Some(session_observation.clone()));
    Connection {publisher,subscriber,peer,ended,pub_stopped,session_observation,
        keep:vec![Box::new(endpoint),Box::new(server),Box::new(pub_task),Box::new(sub_task)]}
}
#[tokio::test(flavor="multi_thread",worker_threads=4)]
async fn amendment_d_real_receiver_records_completion_before_a_delayed_owner_poll() {
    let mut pair=connection().await;
    pair.peer.close(77,"observed completion fixture");
    tokio::time::timeout(Duration::from_secs(2),async {
        while pair.ended.borrow().is_none(){pair.ended.changed().await.unwrap();}
    }).await.unwrap();
    let original=pair.ended.borrow().clone().unwrap();
    tokio::time::sleep(Duration::from_millis(20)).await;
    let later=crate::now_us();
    let observed=serde_json::to_value(pair.session_observation.end(false)).unwrap();
    assert_eq!(observed["result"],"error");assert_eq!(observed["t_us"],original.at);
    assert_eq!(observed["detail"],original.cause);assert!(original.at<later);
}
fn content()->Arc<Content> {
    Arc::new(Content::load(Path::new("/home/yjlee/Skew_offsync/e2e_tiles_20261201"),
        "4fe8de1342d36f1c4a9621f70383c338a901586c49530f2a1b4844cdd81f091f",
        Path::new("/home/yjlee/바탕화면/Skew/datasets/haptic/kartLeft8k_resynth.wav"),Arm::T).unwrap())
}
async fn adapter(name:&str)->(ReceiverEngine,ReceiverLink,Controller,mpsc::Receiver<Received>,
    web_transport::Session,Vec<Box<dyn std::any::Any+Send>>,PathBuf) {
    let Connection {mut publisher,mut subscriber,peer,ended,mut keep,..}=connection().await;
    let session=format!("{name}-{}",crate::now_us());
    let ns=publisher.publish_namespace_open(TrackNamespace::from_utf8_path(&session)).unwrap();
    let mut remote=subscriber.published_namespace().await.unwrap();remote.ok().unwrap();ns.ok().await.unwrap();
    let content=content();
    let path=Path::new(SCRATCH).join(format!("{session}.jsonl"));let log=PublisherLog::create_receiver(&path,&session).unwrap();
    log.open(Row::Opening {source_commit:"a".repeat(40),catalogue_sha256:content.catalogue_sha256.clone(),
        pose_sha256:"b".repeat(64),t0_us:crate::now_us()+5_000_000,arm:Arm::T,host_clock_id:"synthetic-adapter".into(),
        clock:"CLOCK_MONOTONIC".into(),max_request_id:16384,policies:EnginePolicies::clarification4()}).unwrap();
    let mut engine=ReceiverEngine::new(ReceiverConfig {session:session.clone(),batch:"adapter-test".into(),arm:Arm::T,fixed:false,
        phase_path:PathBuf::new(),pose_path:PathBuf::new(),pose_sha256:"b".repeat(64),source_commit:"a".repeat(40),
        host_clock_id:"synthetic-adapter".into(),setup_timeout:Duration::from_secs(2)},content.clone(),log.clone());
    engine.observe_session_end(ended);
    let (tx,rx)=mpsc::channel(256);
    let mut link=ReceiverLink {subscriber,session:session.clone(),content:content.clone(),tx,prepared:BTreeMap::new(),live:BTreeMap::new(),
        retained:RetainedRoutes::new(u64::MAX),route_error:false,horizon:Arc::new(AtomicU64::new(u64::MAX)),
        pending_answers:Arc::new(AtomicU64::new(0)),tasks:JoinSet::new(),log};
    let mut controller=Controller::new_before_phase(session,Arm::T,false,content.catalogue.clone()).unwrap();
    controller.warmup(crate::now_us(),&mut link).unwrap();engine.flush(&mut controller);
    keep.push(Box::new(remote));
    for _ in 0..3 {keep.push(Box::new(tokio::time::timeout(Duration::from_secs(2),ns.subscribed()).await.unwrap().unwrap().unwrap()));}
    keep.push(Box::new(ns));
    (engine,link,controller,rx,peer,keep,path)
}

fn results(path:&Path)->Vec<serde_json::Value> {
    std::fs::read_to_string(path).unwrap().lines().map(|l|serde_json::from_str::<serde_json::Value>(l).unwrap())
        .filter(|r|r["row"]["kind"]=="request_result").collect()
}

#[tokio::test(flavor="multi_thread",worker_threads=4)]
async fn actual_peer_close_resolves_pending_adapter_inputs_and_rows_before_abort() {
    let (mut engine,mut link,mut controller,mut rx,peer,_keep,path)=adapter("peer-close").await;
    peer.close(77,"test nonlocal connection end");
    tokio::time::timeout(Duration::from_secs(2),async {
        loop {let w=engine.session_ended.as_mut().unwrap();if w.borrow().is_some(){break;}w.changed().await.unwrap();}
    }).await.unwrap();
    let cause=engine.session_ended.as_ref().unwrap().borrow().as_ref().unwrap().cause.clone();
    let result=engine.check_session_end(&mut link,&mut controller,&mut rx).await;
    let before_cleanup=engine.log.measurement_errors();
    controller.shutdown(crate::now_us(),&mut link);engine.flush(&mut controller);link.stop_receiving(crate::now_us());
    tokio::time::timeout(Duration::from_secs(2),async {while link.tasks.join_next().await.is_some(){}}).await.unwrap();
    engine.log.close(0,true).unwrap();
    let rows=results(&path);
    assert!(result.is_err());assert_eq!(rows.len(),3,"pending request rows absent before abort; {path:?}, prior errors={before_cleanup}");
    assert!(rows.iter().all(|r|r["row"]["outcome"]=="error" && r["row"]["detail"].as_str().unwrap().contains(&cause)));
}

#[tokio::test(flavor="multi_thread",worker_threads=4)]
async fn local_ends_deliver_neither_result_inputs_nor_rows_at_actual_adapter() {
    for stop_first in [false,true] {
        let (mut engine,mut link,mut controller,mut rx,peer,_keep,path)=adapter("local-end").await;
        let routes:Vec<_>=link.live.values().map(|r|(r.handle.clone(),r.stop.clone())).collect();
        controller.shutdown(crate::now_us(),&mut link);engine.flush(&mut controller);
        for (handle,stop) in routes {
            if stop_first {let _=stop.send(true);handle.release_receive_route();}
            else {handle.release_receive_route();let _=stop.send(true);}
        }
        tokio::time::timeout(Duration::from_secs(2),async {while link.tasks.join_next().await.is_some(){}}).await.unwrap();
        let mut events=Vec::new();while let Ok(event)=rx.try_recv(){events.push(event);}
        let input=engine.decode(crate::now_us(),events).unwrap();
        let delivered=input.iter().filter(|i|matches!(i,Input::Result{..})).count();
        controller.process_observations(crate::now_us(),input,&mut link).unwrap();engine.flush(&mut controller);
        peer.close(0,"local test finished");engine.log.close(0,true).unwrap();
        assert_eq!((delivered,results(&path).len()),(0,0),
            "forbidden local-end inputs/rows at actual adapter: stop_first={stop_first}, {path:?}");
    }
}

#[tokio::test(flavor="multi_thread",worker_threads=4)]
async fn nonlocal_end_at_or_after_h_is_silent_at_actual_adapter() {
    let (mut engine,mut link,mut controller,mut rx,peer,_keep,path)=adapter("end-after-h").await;
    link.horizon.store(crate::now_us(),Ordering::SeqCst);
    peer.close(77,"finalisation end");
    tokio::time::timeout(Duration::from_secs(2),async {
        loop {let w=engine.session_ended.as_mut().unwrap();if w.borrow().is_some(){break;}w.changed().await.unwrap();}
    }).await.unwrap();
    engine.check_session_end(&mut link,&mut controller,&mut rx).await.unwrap();
    controller.shutdown(crate::now_us(),&mut link);engine.flush(&mut controller);link.stop_receiving(crate::now_us());
    tokio::time::timeout(Duration::from_secs(2),async {while link.tasks.join_next().await.is_some(){}}).await.unwrap();
    let mut events=Vec::new();while let Ok(event)=rx.try_recv(){events.push(event);}
    assert!(engine.decode(crate::now_us(),events).unwrap().is_empty());
    engine.log.close(0,true).unwrap();assert!(results(&path).is_empty());
}

struct CloseEnhancement {peer:web_transport::Session,ended:watch::Receiver<Option<SessionEnd>>}
impl moq_transport::object_trace::Observer for CloseEnhancement {
    fn now_us(&self)->u64{crate::now_us()}
    fn record(&self,_:moq_transport::object_trace::Boundary,_:&Arc<moq_transport::serve::SubgroupObject>,_:u64,_:u64){}
    fn observes_control(&self)->bool{true}
    fn record_control(&self,d:moq_transport::object_trace::ControlDirection,m:moq_transport::object_trace::ControlMessage<'_>,_:u64,_:u64,_:Option<u64>) {
        use moq_transport::object_trace::{ControlDirection,ControlMessage};
        if let (ControlDirection::Received,ControlMessage::Subscribe(s))=(d,m) {
            if s.track_name.to_string().starts_with('t') {
                tokio::task::block_in_place(|| {
                self.peer.close(77,"peer end after genuine opening");
                // Keep this decoded request unanswered until the receiver has
                // captured the real close. QUIC close propagation alone does
                // not prevent this dispatcher from accepting it immediately.
                let until=std::time::Instant::now()+Duration::from_secs(2);
                while self.ended.borrow().is_none() && std::time::Instant::now()<until {
                    std::thread::sleep(Duration::from_millis(1));
                }
                assert!(self.ended.borrow().is_some(),"receiver did not observe the injected peer close");
                });
            }
        }
    }
}

#[tokio::test(flavor="multi_thread",worker_threads=8)]
async fn session_end_child() {
    let Ok(mode)=std::env::var("C11_SESSION_END_MODE") else{return;};
    let directory=PathBuf::from(std::env::var_os("C11_SESSION_END_DIR").unwrap());
    let content=content();
    let Connection {mut publisher,subscriber,peer,ended,pub_stopped,keep:_keep,..}=connection().await;
    let session=format!("session-end-{}",std::process::id());let phase=directory.join("phase.json");
    let log=PublisherLog::create_receiver(&directory.join("receiver.jsonl"),&session).unwrap();
    let mut engine=ReceiverEngine::new(ReceiverConfig {session:session.clone(),batch:"session-end-test".into(),arm:Arm::T,fixed:false,
        phase_path:phase.clone(),pose_path:PathBuf::from("/home/yjlee/Skew_offsync/e2e_tiles_20261201/pose/P1.npy"),
        pose_sha256:"b9b82aeb3e32d70200905c3ce837f2c4739ebf93c998e2ac535d20ad19499052".into(),source_commit:"a".repeat(40),
        host_clock_id:"loopback-session-end".into(),setup_timeout:Duration::from_secs(3)},content.clone(),log.clone());
    engine.observe_session_end(ended.clone());
    let (_stop,stopped)=watch::channel(false);
    let result=if mode=="before_open" {
        let ns=publisher.publish_namespace_open(TrackNamespace::from_utf8_path(&session)).unwrap();
        let closer=async {
            let mut pending=Vec::new();for _ in 0..3 {pending.push(ns.subscribed().await.unwrap().unwrap());}
            peer.close(77,"peer end before genuine opening");
            // Hold the unanswered requests until the engine has seen the session cause.
            tokio::time::sleep(Duration::from_millis(100)).await;
        };
        let (result,())=tokio::join!(engine.run(subscriber,stopped),closer);result
    } else {
        use crate::e2e_tile::publisher::{PublisherEngine,PublisherConfig};
        let created=crate::now_us();let t0=created+4_000_000;
        std::fs::write(&phase,serde_json::to_vec(&serde_json::json!({"schema":"tile-probe-phase-v1","batch_id":"session-end-test",
            "run_id":session,"topology":"direct","arm":"T","frames":1200,"created_us":created,
            "warmup_start_us":created+1_000_000,"t0_us":t0})).unwrap()).unwrap();
        assert!(moq_transport::object_trace::install(Arc::new(CloseEnhancement {peer,ended})).is_ok());
        let pub_log=PublisherLog::create(&directory.join("publisher.jsonl"),&session).unwrap();
        let pub_engine=PublisherEngine::new(PublisherConfig {session:session.clone(),batch:"session-end-test".into(),arm:Arm::T,
            phase_path:phase,source_commit:"a".repeat(40),pose_sha256:engine.config.pose_sha256.clone(),host_clock_id:"loopback-session-end".into(),
            withhold:Vec::new(),setup_timeout:Duration::from_secs(3),process_watchdog:false},content,pub_log.clone());
        let (result,published)=tokio::join!(engine.run(subscriber,stopped),pub_engine.run(publisher,pub_stopped));
        assert!(published.is_err());pub_log.error();pub_log.close(0,true).unwrap();result
    };
    assert!(result.is_err(),"session end did not abort");eprintln!("receiver: {:#}",result.unwrap_err());
    log.error();log.emit(crate::now_us(),Row::Lifecycle {point:LifecyclePoint::Finalized,effective_us:crate::now_us(),identities:Vec::new()});
    let closed=log.close(0,true);
    if mode=="before_open" {assert!(closed.is_err());assert!(engine.finalization.is_none());}
    else {assert!(!closed.unwrap());assert!(engine.finalization.is_some());}
    if let Some(finalization)=engine.finalization {finalization.finish_receiver_and_exit(false,log.measurement_errors());}
    Finalization::receiver_failed_before_phase(&session,log.measurement_errors());
}

#[test]
fn session_end_process_receipts_before_and_after_genuine_opening() {
    for mode in ["before_open","after_open"] {
        let directory=Path::new(SCRATCH).join(format!("process_{mode}_{}_{}",std::process::id(),crate::now_us()));
        std::fs::create_dir(&directory).unwrap();
        let stdout=std::fs::File::create(directory.join("stdout")).unwrap();
        let stderr=std::fs::File::create(directory.join("stderr")).unwrap();
        let mut child=std::process::Command::new(std::env::current_exe().unwrap())
            .args(["--exact","e2e_tile::receiver::end_tests::session_end_child","--nocapture"])
            .env("C11_SESSION_END_MODE",mode).env("C11_SESSION_END_DIR",&directory).stdout(stdout).stderr(stderr).spawn().unwrap();
        let start=std::time::Instant::now();
        while child.try_wait().unwrap().is_none() && start.elapsed()<Duration::from_secs(15){std::thread::sleep(Duration::from_millis(10));}
        let hung=child.try_wait().unwrap().is_none();if hung{child.kill().unwrap();}
        let exit=child.wait().unwrap();assert!(!hung && exit.code()==Some(1),"{mode}: {directory:?}, {exit}");
        let output=std::fs::read_to_string(directory.join("stdout")).unwrap();
        let receipt=output.lines().filter_map(|l|serde_json::from_str::<serde_json::Value>(l).ok())
            .find(|v|v["schema"]=="e2e-finalisation-1").unwrap();
        assert_eq!(receipt["status"],"failed");assert_eq!(receipt["log_complete"],false);
        let text=std::fs::read_to_string(directory.join("receiver.jsonl")).unwrap();
        if mode=="before_open" {assert!(text.is_empty());assert!(receipt["deadline_us"].is_null());}
        else {
            let rows:Vec<serde_json::Value>=text.lines().map(|l|serde_json::from_str(l).unwrap()).collect();
            assert_eq!(rows[0]["row"]["kind"],"opening");assert_eq!(rows.last().unwrap()["row"]["clean"],false);
            let issued:Vec<_>=rows.iter().filter(|r|r["row"]["kind"]=="request_issued").collect();
            assert!(issued.len()>3);
            for issue in issued {
                let answers:Vec<_>=rows.iter().filter(|r|r["row"]["kind"]=="request_result" && r["row"]["subscription"]==issue["row"]["subscription"]).collect();
                assert_eq!(answers.len(),1,"missing or duplicate result: {issue:?}");
                let outcome=answers[0]["row"]["outcome"].as_str().unwrap();assert!(matches!(outcome,"accepted"|"error"));
                if outcome=="error" {assert!(answers[0]["row"]["detail"].as_str().unwrap().contains("peer end after genuine opening"));}
            }
            assert!(rows.iter().filter(|r|r["row"]["kind"]=="request_result" && r["row"]["outcome"]=="error").count()>=6);
        }
        println!("session-end {mode}: {}",directory.display());
    }
}
