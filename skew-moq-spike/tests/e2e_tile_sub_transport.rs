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
