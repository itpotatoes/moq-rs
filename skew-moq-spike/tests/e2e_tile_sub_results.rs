//! C11 regressions using the production result boundary.
mod tile_probe_common;
use std::{sync::atomic::AtomicU64,time::Duration};
use moq_transport::{coding::TrackNamespace,serve::{Track,ServeError},session::{Subscribe,Subscribed,SubscribeResponse}};
use skew_moq::e2e_tile::log::RequestOutcome;
use tokio::sync::watch;
type Answer=(RequestOutcome,Option<u64>,String);
fn classify(result:Result<(),ServeError>,local:bool,now:u64,horizon:u64)->Option<Answer> {
    let response=match result {Ok(())=>SubscribeResponse::Accepted,Err(_) if local=>SubscribeResponse::LocalEnd,
        Err(error)=>SubscribeResponse::Error(error)};
    skew_moq::e2e_tile::request_result::classify(response,now,horizon).map(|a|(a.outcome,a.code,a.detail))
}
async fn observe(handle:&Subscribe,stop:&mut watch::Receiver<bool>,horizon:&AtomicU64)->Option<Answer> {
    skew_moq::e2e_tile::request_result::observe(handle,stop,horizon).await.map(|a|(a.outcome,a.code,a.detail))
}
async fn pending(name:&str)->(tile_probe_common::Pair,Subscribe,Subscribed,moq_transport::session::PublishNamespace,moq_transport::session::PublishedNamespace) {
    let mut pair=tile_probe_common::pair(16384,16384).await;
    let namespace=TrackNamespace::from_utf8_path(name);
    let ns=pair.publisher.publish_namespace_open(namespace.clone()).unwrap();
    let mut remote=pair.subscriber.published_namespace().await.unwrap();remote.ok().unwrap();ns.ok().await.unwrap();
    let (writer,_reader)=Track::new(namespace,"base").produce();
    let mut handle=pair.subscriber.prepare_subscribe_with_params(writer,Default::default()).unwrap();handle.send_request();
    let incoming=ns.subscribed().await.unwrap().unwrap();
    (pair,handle,incoming,ns,remote)
}

#[tokio::test(flavor="multi_thread",worker_threads=4)]
async fn timeout_and_supersession_route_end_emit_no_result_in_both_race_orders() {
    let mut failures=Vec::new();
    for cause in ["timeout","supersession"] {for stop_first in [false,true] {
        let (_pair,handle,_incoming,_ns,_remote)=pending(cause).await;
        let (stop,mut stopped)=watch::channel(false);let horizon=AtomicU64::new(u64::MAX);
        handle.unsubscribe_retain_route();
        let result=if stop_first {
            stop.send(true).unwrap();
            let result=observe(&handle,&mut stopped,&horizon).await;
            handle.release_receive_route();result
        } else {
            handle.release_receive_route();
            let result=tokio::time::timeout(Duration::from_secs(2),observe(&handle,&mut stopped,&horizon)).await.unwrap();
            stop.send(true).unwrap();result
        };
        if result.is_some(){failures.push(format!("{cause}, stop_first={stop_first}: {result:?}"));}
    }}
    assert!(failures.is_empty(),"local ends produced rows/controller inputs: {failures:?}");
}

#[tokio::test(flavor="multi_thread",worker_threads=4)]
async fn true_peer_refusal_keeps_its_code() {
    let (_pair,handle,incoming,_ns,_remote)=pending("peer-refusal").await;
    let (_stop,mut stopped)=watch::channel(false);let horizon=AtomicU64::new(u64::MAX);
    incoming.close(ServeError::Closed(0x42)).unwrap();
    let result=tokio::time::timeout(Duration::from_secs(2),observe(&handle,&mut stopped,&horizon)).await.unwrap().unwrap();
    assert_eq!(result.0,RequestOutcome::Refused);assert_eq!(result.1,Some(0x42));
}

#[tokio::test(flavor="multi_thread",worker_threads=4)]
async fn all_49_stored_patterns_have_no_result_after_local_end() {
    let path="/home/yjlee/바탕화면/Skew/analysis_workspace/20261201_e2e_tile_system/pkg_d/fixtures/c11_local_end_patterns.json";
    let fixture:serde_json::Value=serde_json::from_slice(&std::fs::read(path).unwrap()).unwrap();
    let patterns=fixture["patterns"].as_array().unwrap();assert_eq!(patterns.len(),49);
    let mut wrong=Vec::new();
    for (index,pattern) in patterns.iter().enumerate() {
        let ended=pattern["waiter_end_us"].as_u64().unwrap();let expiry=pattern["route_expiry_us"].as_u64().unwrap();
        assert!(ended>=expiry);assert_eq!(expiry,pattern["cut_us"].as_u64().unwrap()+400_000);
        let (_pair,handle,_incoming,_ns,_remote)=pending(&format!("stored-pattern-{index}")).await;
        handle.unsubscribe_retain_route();handle.release_receive_route();
        let response=tokio::time::timeout(Duration::from_secs(2),handle.response()).await.unwrap();
        if skew_moq::e2e_tile::request_result::classify(response,ended,u64::MAX).is_some(){wrong.push(pattern["subscription"].clone());}
    }
    assert!(wrong.is_empty(),"locally ended stored identities produced result rows/inputs: {wrong:?}");
}

#[test]
fn nonlocal_end_is_error_and_finalisation_without_an_answer_is_silent() {
    let answer=classify(Err(ServeError::Done),false,900,1000).unwrap();
    assert_eq!(answer.0,RequestOutcome::Error);assert!(!answer.2.is_empty());
    assert!(classify(Err(ServeError::Done),false,1001,1000).is_none());
    assert_eq!(classify(Ok(()),true,900,1000).unwrap().0,RequestOutcome::Accepted);
}

#[test]
fn queued_acceptance_after_cut_remains_a_peer_answer() {
    assert_eq!(classify(Ok(()),true,850,1000).unwrap().0,RequestOutcome::Accepted);
}

#[tokio::test(flavor="multi_thread",worker_threads=4)]
async fn observed_acceptance_survives_cut_and_ready_stop_in_both_orders() {
    for stop_first in [false,true] {
        let (_pair,handle,mut incoming,_ns,_remote)=pending("late-acceptance").await;
        handle.unsubscribe_retain_route();
        let (_writer,source)=Track::new(incoming.info.track_namespace.clone(),"base").produce();
        incoming.accept(&source).await.unwrap();
        tokio::time::timeout(Duration::from_secs(2),handle.ok()).await.unwrap().unwrap();
        let (stop,mut stopped)=watch::channel(false);let horizon=AtomicU64::new(u64::MAX);
        if stop_first {stop.send(true).unwrap();handle.release_receive_route();}
        let answer=observe(&handle,&mut stopped,&horizon).await;
        assert_eq!(answer.map(|a|a.0),Some(RequestOutcome::Accepted),"stop_first={stop_first}");
        if !stop_first {handle.release_receive_route();stop.send(true).unwrap();}
    }
}

#[tokio::test(flavor="multi_thread",worker_threads=4)]
async fn allocated_request_that_cannot_be_queued_is_local_error() {
    let mut pair=tile_probe_common::pair(16384,16384).await;
    let (writer,_reader)=Track::new(TrackNamespace::from_utf8_path("not-queued"),"base").produce();
    let mut handle=pair.subscriber.prepare_subscribe_with_params(writer,Default::default()).unwrap();
    pair.sub_session.shutdown().await;
    assert!(handle.send_request_checked().is_err());
    let (_stop,mut stopped)=watch::channel(false);let horizon=AtomicU64::new(u64::MAX);
    let answer=tokio::time::timeout(Duration::from_secs(2),observe(&handle,&mut stopped,&horizon)).await.unwrap().unwrap();
    assert_eq!(answer.0,RequestOutcome::LocalError);assert!(!answer.2.is_empty());
}
