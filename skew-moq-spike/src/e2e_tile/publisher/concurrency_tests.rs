use super::*;
use std::sync::atomic::{AtomicBool,AtomicU64,Ordering};
use moq_transport::{serve::Track as WireTrack,session::{Session,SessionConfig,DataPriorityMapping}};

#[tokio::test(flavor="multi_thread",worker_threads=8)]
async fn actual_accept_produce_unsubscribe_keep_the_activation_lock() {
    let content=Arc::new(Content::load(Path::new("/home/yjlee/Skew_offsync/e2e_tiles_20261201"),
        "4fe8de1342d36f1c4a9621f70383c338a901586c49530f2a1b4844cdd81f091f",
        Path::new("/home/yjlee/바탕화면/Skew/datasets/haptic/kartLeft8k_resynth.wav"),Arm::W).unwrap());
    for unsubscribe_first in [false,true] {
        let fixtures=Path::new(env!("CARGO_MANIFEST_DIR")).join("../moq-relay-ietf/tests/fixtures");
        let tls=moq_native_ietf::tls::Args{cert:vec![fixtures.join("localhost-test-only.crt")],
            key:vec![fixtures.join("localhost-test-only.key")],disable_verify:true,..Default::default()}.load().unwrap();
        let socket=std::net::UdpSocket::bind("127.0.0.1:0").unwrap();let addr=socket.local_addr().unwrap();
        let mut endpoint=moq_native_ietf::quic::Endpoint::new(moq_native_ietf::quic::Config::with_socket(socket,None,tls)).unwrap();
        let mut server=endpoint.server.take().unwrap();
        let config=SessionConfig{max_request_id:16384,data_priority_mapping:DataPriorityMapping::MoqtV2};
        let accept=tokio::spawn(async move{
            let (transport,_,kind)=server.accept().await.unwrap();
            Session::accept_with_config(transport,None,kind,config).await.unwrap()
        });
        let (transport,_,kind)=endpoint.client.connect(&format!("https://{addr}").parse().unwrap(),None).await.unwrap();
        let (pub_session,mut publisher,_)=Session::connect_with_config(transport,None,kind,SessionConfig{
            max_request_id:16384,data_priority_mapping:DataPriorityMapping::MoqtV2}).await.unwrap();
        let (sub_session,_,subscriber)=accept.await.unwrap();let mut subscriber=subscriber.unwrap();
        let pub_task=tokio::spawn(pub_session.run());let sub_task=tokio::spawn(sub_session.run());
        let session=format!("activation-race-{}",crate::now_us());
        let path=PathBuf::from("/home/yjlee/Skew_offsync/work_20261201/w_e2e_pkg_d_clar13").join(format!("{session}.jsonl"));
        let log=PublisherLog::create(&path,&session).unwrap();
        let engine=PublisherEngine::new(PublisherConfig{session:session.clone(),batch:"race".into(),arm:Arm::W,
            phase_path:PathBuf::new(),source_commit:"a".repeat(40),pose_sha256:"b".repeat(64),host_clock_id:"race".into(),
            withhold:vec![],setup_timeout:Duration::from_secs(5),process_watchdog:false},content.clone(),log.clone());
        let warmup=crate::now_us()+200_000;
        let timing=PhaseFile{schema:"tile-probe-phase-v1".into(),batch_id:"race".into(),run_id:session.clone(),
            topology:"direct".into(),arm:"W".into(),frames:1200,created_us:0,warmup_start_us:warmup,t0_us:warmup+3_000_000};
        engine.registry.lock().unwrap().phase=Some(timing.clone());
        log.open(Row::Opening{source_commit:"a".repeat(40),catalogue_sha256:content.catalogue_sha256.clone(),
            pose_sha256:"b".repeat(64),t0_us:timing.t0_us,arm:Arm::W,host_clock_id:"race".into(),clock:"CLOCK_MONOTONIC".into(),
            max_request_id:16384,policies:EnginePolicies::clarification4()}).unwrap();
        let namespace=TrackNamespace::from_utf8_path(&session);
        let ns=publisher.publish_namespace_open(namespace.clone()).unwrap();
        let mut remote=subscriber.published_namespace().await.unwrap();remote.ok().unwrap();ns.ok().await.unwrap();
        let (writer,_reader)=WireTrack::new(namespace.clone(),"base").produce();
        let mut next_subscriber=subscriber.clone();
        let params=super::super::wire::SubscriptionBinding::encode(&session,1).unwrap();
        let request=tokio::spawn(async move{subscriber.subscribe_open_with_params(writer,params).await.unwrap()});
        let incoming=ns.subscribed().await.unwrap().unwrap();
        let acquired=engine.registry.acquisitions.clone();let at_stamp=Arc::new(AtomicU64::new(0));
        let release=Arc::new(std::sync::Barrier::new(2));let pause=release.clone();let captured=at_stamp.clone();
        let (tx,mut rx)=tokio::sync::mpsc::unbounded_channel();let stamped=tx.clone();let count=acquired.clone();
        engine.registry.lock().unwrap().on_stamp=Some(Arc::new(move||{
            captured.store(count.load(Ordering::SeqCst),Ordering::SeqCst);
            stamped.send("stamped").unwrap();pause.wait();
        }));
        let retained=Arc::new(AtomicBool::new(false));let kept=retained.clone();
        *engine.boundary.lock().unwrap()=Some(Arc::new(move|point|{
            if point=="activated" {kept.store(acquired.load(Ordering::SeqCst)==at_stamp.load(Ordering::SeqCst),Ordering::SeqCst);}
            if point=="production_attempt"{tx.send("production_attempt").unwrap();}
            if point=="unsubscribe_attempt"{tx.send("unsubscribe_attempt").unwrap();}
        }));
        let accepted=engine.clone();let activation=tokio::spawn(async move{accepted.accept(incoming).await});
        assert_eq!(tokio::time::timeout(Duration::from_secs(5),rx.recv()).await.unwrap(),Some("stamped"));
        let handle=request.await.unwrap();sleep_until(warmup).await;
        let mut handle=Some(handle);
        if unsubscribe_first {drop(handle.take());}
        let produce_engine=engine.clone();let production=tokio::task::spawn_blocking(move||produce_engine.produce(Phase::Warmup,0,false));
        if !unsubscribe_first {drop(handle.take());}
        let mut attempts=Vec::new();
        for _ in 0..2 {attempts.push(tokio::time::timeout(Duration::from_secs(5),rx.recv()).await.unwrap().unwrap());}
        attempts.sort();assert_eq!(attempts,vec!["production_attempt","unsubscribe_attempt"]);
        // Both real paths have attempted the lock while accept still owns it.
        release.wait();
        let forward=activation.await.unwrap().unwrap();let _=forward.await;
        production.await.unwrap().unwrap();
        let registry=engine.registry.lock().unwrap();
        let activated=registry.entries.get(&("base".parse().unwrap(),1))
            .map(|entry|(entry.fact.control.phase,entry.fact.control.first_frame,entry.fact.removed_us.is_some()));
        let produced=registry.next_frames[0];let controls=registry.pending_control.len();drop(registry);
        // C13's lifetime counting bound requires the synchronous observed
        // unsubscribe to remove the old producer before another incarnation.
        assert!(engine.registry.lock().unwrap().entries[&("base".parse().unwrap(),1)].sender.is_none());
        let (writer2,_reader2)=WireTrack::new(namespace,"base").produce();
        let params2=super::super::wire::SubscriptionBinding::encode(&session,2).unwrap();
        let request2=tokio::spawn(async move{next_subscriber.subscribe_open_with_params(writer2,params2).await.unwrap()});
        let incoming2=ns.subscribed().await.unwrap().unwrap();
        *engine.boundary.lock().unwrap()=None;
        let forward2=engine.accept(incoming2).await.unwrap();
        assert_eq!(engine.registry.lock().unwrap().entries.values().filter(|entry|entry.sender.is_some()).count(),1,
            "only the new incarnation owns a producing sender");
        let handle2=request2.await.unwrap();drop(handle2);
        let _=tokio::time::timeout(Duration::from_secs(5),forward2).await.unwrap();
        assert!(engine.registry.lock().unwrap().entries.values().all(|entry|entry.sender.is_none()));
        pub_task.abort();sub_task.abort();let _=pub_task.await;let _=sub_task.await;
        log.close(crate::now_us(),true).unwrap();
        assert!(retained.load(Ordering::SeqCst),"activation released/reacquired its real production mutex after the timestamp");
        assert_eq!(activated,Some((Phase::Warmup,0,true)));assert_eq!(produced,1);assert_eq!(controls,1);
        let rows:Vec<super::super::log::LogRecord>=std::fs::read_to_string(path).unwrap().lines()
            .map(|line|super::super::log::LogRecord::from_json_line(line).unwrap()).collect();
        let activation=rows.iter().position(|r|matches!(r.row,Row::ActivationRegistered{..})).unwrap();
        let snapshot=rows.iter().position(|r|matches!(r.row,Row::PublisherSnapshot{..})).unwrap();
        let production=rows.iter().position(|r|matches!(r.row,Row::Production{..})).unwrap();
        assert!(activation<snapshot && snapshot<production);
    }
}
