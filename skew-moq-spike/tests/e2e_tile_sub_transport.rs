mod tile_probe_common;
use std::{sync::{Arc,Mutex},time::Duration};
use moq_transport::{coding::TrackNamespace,serve::Track};
use skew_moq::e2e_tile::wire::SubscriptionBinding;

#[tokio::test(flavor="multi_thread",worker_threads=4)]
async fn prepared_request_is_observable_before_wire_and_unsent_drop_has_no_wire_effect() {
    let mut pair=tile_probe_common::pair(16384,16384).await;
    let namespace=TrackNamespace::from_utf8_path("prepare-subscribe");
    let ns=pair.publisher.publish_namespace_open(namespace.clone()).unwrap();
    let mut remote=pair.subscriber.published_namespace().await.unwrap();remote.ok().unwrap();ns.ok().await.unwrap();
    let allocations=Arc::new(Mutex::new(Vec::new()));let observed=allocations.clone();
    pair.subscriber.observe_request_allocations(Arc::new(move|a|observed.lock().unwrap().push(a))).unwrap();
    let (writer,_reader)=Track::new(namespace.clone(),"base").produce();
    let mut sent=pair.subscriber.prepare_subscribe_with_params(writer,SubscriptionBinding::encode("prepare-subscribe",1).unwrap()).unwrap();
    assert_eq!(allocations.lock().unwrap().len(),1);
    assert!(tokio::time::timeout(Duration::from_millis(20),ns.subscribed()).await.is_err());
    let id=sent.info.id;
    sent.send_request();sent.send_request();
    let incoming=tokio::time::timeout(Duration::from_secs(2),ns.subscribed()).await.unwrap().unwrap().unwrap();
    assert_eq!(incoming.info.id,id);
    assert_eq!(SubscriptionBinding::decode(&incoming.info.params,"prepare-subscribe").unwrap().incarnation,1);
    assert!(tokio::time::timeout(Duration::from_millis(20),ns.subscribed()).await.is_err());
    let (writer,_second_reader)=Track::new(namespace,"ctl").produce();
    let unsent=pair.subscriber.prepare_subscribe_with_params(writer,SubscriptionBinding::encode("prepare-subscribe",1).unwrap()).unwrap();
    assert!(unsent.info.id>id);
    assert_eq!(allocations.lock().unwrap().len(),2);
    drop(unsent);
    assert!(tokio::time::timeout(Duration::from_millis(20),ns.subscribed()).await.is_err());
    assert!(pair.pub_end.borrow().is_none() && pair.sub_end.borrow().is_none());
    drop(incoming);drop(sent);
}

#[derive(Default)]
struct Handoff(tokio::sync::Notify);
impl moq_transport::session::PublicationObserver for Handoff {
    fn now_us(&self)->u64 {skew_moq::now_us()}
    fn record(&self,_:&moq_transport::session::PublicationMetadata,event:moq_transport::session::PublicationEvent) {
        if matches!(event,moq_transport::session::PublicationEvent::Handoff {..}) {self.0.notify_one();}
    }
}

#[tokio::test(flavor="multi_thread",worker_threads=4)]
async fn handed_off_object_can_be_read_to_completion_after_local_unsubscribe() {
    use moq_transport::session::{ObjectClass,PublicationMetadata,PublicationHold,PublicationStage};
    let mut pair=tile_probe_common::pair(16384,16384).await;
    let namespace=TrackNamespace::from_utf8_path("drain-after-cut");
    let ns=pair.publisher.publish_namespace_open(namespace.clone()).unwrap();
    let mut remote=pair.subscriber.published_namespace().await.unwrap();remote.ok().unwrap();ns.ok().await.unwrap();
    let (writer,reader)=Track::new(namespace,"base").produce();
    let mut subscriber=pair.subscriber.clone();
    let request=tokio::spawn(async move{subscriber.subscribe_open(writer).await.unwrap()});
    let mut incoming=ns.subscribed().await.unwrap().unwrap();let id=incoming.info.id;
    let observer=Arc::new(Handoff::default());
    let (mut sender,queue)=incoming.accept_publication(ObjectClass::Base,1,observer.clone(),Arc::new(||{})).await.unwrap();
    let handle=request.await.unwrap();
    let forward=tokio::spawn(incoming.serve_publication(queue));
    let now=skew_moq::now_us();
    sender.send(PublicationMetadata {class:ObjectClass::Base,frame:0,warmup:false,reference_us:now,expiry_us:Some(now+75_000),
        track:"base".into(),incarnation:1,request:id},bytes::Bytes::from(vec![7;65_536]),PublicationHold::At(PublicationStage::AckWaiting)).unwrap();
    let moq_transport::serve::TrackReaderMode::Subgroups(mut groups)=reader.mode().await.unwrap() else {panic!("subgroups");};
    let mut group=groups.next().await.unwrap().unwrap();
    let mut object=group.next().await.unwrap().unwrap();
    tokio::time::timeout(Duration::from_secs(2),observer.0.notified()).await.unwrap();
    drop(handle);
    // Scheduling the reader after the cut must not fabricate a missing object.
    let mut received=Vec::new();
    while let Some(bytes)=object.read().await.unwrap(){received.extend_from_slice(&bytes);}
    assert_eq!(received,vec![7;65_536]);
    assert!(tokio::time::timeout(Duration::from_secs(2),forward).await.unwrap().unwrap().is_err());
}
