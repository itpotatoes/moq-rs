//! C10: the first subgroup must still find its route after a local cut.
mod tile_probe_common;
use std::{sync::{Arc,Mutex,Condvar,atomic::{AtomicBool,Ordering}},time::Duration};
use moq_transport::{coding::TrackNamespace,serve::{Track,SubgroupObject},object_trace::{self,Boundary,ControlDirection,ControlMessage},
    session::{Subscribe,ObjectClass,PublicationMetadata,PublicationHold}};

// A bounded test-only gate pauses control dispatch, before the queued UNSUBSCRIBE.
// The publication task and QUIC stream tasks continue independently. No production
// observer blocks; this isolates local-cut < first-subgroup < publisher-cut.
struct Gate { entered:tokio::sync::Notify,release:(Mutex<bool>,Condvar) }
impl Gate {fn release(&self){*self.release.0.lock().unwrap()=true;self.release.1.notify_all();}}
impl object_trace::Observer for Gate {
    fn now_us(&self)->u64 {skew_moq::now_us()}
    fn record(&self,_:Boundary,_:&Arc<SubgroupObject>,_:u64,_:u64){}
    fn observes_control(&self)->bool {true}
    fn record_control(&self,d:ControlDirection,m:ControlMessage<'_>,_:u64,_:u64,_:Option<u64>) {
        if let (ControlDirection::Received,ControlMessage::Subscribe(s))=(d,m) {
            if s.track_name.to_string()=="gate" {
                self.entered.notify_one();
                let lock=self.release.0.lock().unwrap();
                let _=self.release.1.wait_timeout_while(lock,Duration::from_secs(3),|v|!*v).unwrap();
            }
        }
    }
}
struct Release(Arc<Gate>);
impl Drop for Release {fn drop(&mut self){self.0.release();}}
#[derive(Default)]
struct Observer;
impl moq_transport::session::PublicationObserver for Observer {
    fn now_us(&self)->u64 {skew_moq::now_us()}
    fn record(&self,_:&PublicationMetadata,_:moq_transport::session::PublicationEvent){}
}
fn cut(handle:Subscribe)->Option<Subscribe> {handle.unsubscribe_retain_route();Some(handle)}

#[tokio::test(flavor="multi_thread",worker_threads=6)]
async fn first_subgroup_after_cut_before_peer_unsubscribe_is_received_and_logged() {
    let gate=Arc::new(Gate {entered:tokio::sync::Notify::new(),release:(Mutex::new(false),Condvar::new())});
    assert!(object_trace::install(gate.clone()).is_ok());let _release=Release(gate.clone());
    let mut pair=tile_probe_common::pair(16384,16384).await;
    let namespace=TrackNamespace::from_utf8_path("c10-first-after-cut");
    let ns=pair.publisher.publish_namespace_open(namespace.clone()).unwrap();
    let mut remote=pair.subscriber.published_namespace().await.unwrap();remote.ok().unwrap();ns.ok().await.unwrap();
    let (writer,reader)=Track::new(namespace.clone(),"base").produce();
    let mut handle=pair.subscriber.prepare_subscribe_with_params(writer,Default::default()).unwrap();handle.send_request();
    let mut incoming=ns.subscribed().await.unwrap().unwrap();let request=incoming.info.id;
    let peer_cut=Arc::new(AtomicBool::new(false));let observed=peer_cut.clone();
    let (mut sender,queue)=incoming.accept_publication(ObjectClass::Base,1,Arc::new(Observer),Arc::new(move||{observed.store(true,Ordering::SeqCst);})).await.unwrap();
    handle.ok().await.unwrap();let forward=tokio::spawn(incoming.serve_publication(queue));
    let (writer,_)=Track::new(namespace,"gate").produce();
    let mut barrier=pair.subscriber.prepare_subscribe_with_params(writer,Default::default()).unwrap();barrier.send_request();
    tokio::time::timeout(Duration::from_secs(2),gate.entered.notified()).await.unwrap();
    let local_cut=skew_moq::now_us();let retained=cut(handle);
    let now=skew_moq::now_us();let payload=vec![7;4096];
    sender.send(PublicationMetadata {class:ObjectClass::Base,frame:0,warmup:false,reference_us:now,expiry_us:Some(now+75_000),
        track:"base".into(),incarnation:1,request},bytes::Bytes::from(payload.clone()),PublicationHold::None).unwrap();
    let received=tokio::time::timeout(Duration::from_millis(250),async {
        let moq_transport::serve::TrackReaderMode::Subgroups(mut groups)=reader.mode().await.ok()? else {return None;};
        let mut group=groups.next().await.ok()??;let mut object=group.next().await.ok()??;
        let mut bytes=Vec::new();let mut first=None;let mut last=0;
        while let Some(chunk)=object.read().await.ok()? {let at=skew_moq::now_us();first.get_or_insert(at);last=at;bytes.extend_from_slice(&chunk);}
        Some((bytes,first?,last,skew_moq::now_us()))
    }).await.ok().flatten();
    assert!(!peer_cut.load(Ordering::SeqCst));gate.release();
    let (bytes,first,last,completed)=received.expect("first subgroup arriving after local cut must still find the incarnation route");
    assert_eq!(bytes,payload);assert!(local_cut<=first && first<=last && last<=completed);
    use skew_moq::e2e_tile::{contract::Phase,log::*};
    let row=Row::ObjectCompletion {object:ObjectKey {subscription:SubscriptionKey {track:"base".parse().unwrap(),incarnation:1,request:Some(request)},phase:Phase::Run,frame:0},
        bytes_including_header:bytes.len() as u64,first_byte_us:Some(first),last_byte_us:Some(last),completed_us:completed,valid:true,activation_known:true};
    let record=LogRecord {schema:LOG_SCHEMA.into(),session:"c10-first-after-cut".into(),endpoint:Endpoint::Receiver,
        seq:1,processing_ordinal:1,t_us:completed,row};
    let path=std::path::Path::new("/home/yjlee/Skew_offsync/work_20261201/w_e2e_pkg_d_clar13")
        .join(format!("first-after-cut-{}-{completed}.jsonl",std::process::id()));
    use std::io::Write;
    let mut file=std::fs::OpenOptions::new().write(true).create_new(true).open(&path).unwrap();
    file.write_all(record.to_json_line().unwrap().as_bytes()).unwrap();file.sync_all().unwrap();
    let encoded:serde_json::Value=serde_json::from_str(&std::fs::read_to_string(path).unwrap()).unwrap();
    assert_eq!(encoded["row"]["completed_us"],completed);
    assert_eq!(encoded["row"]["first_byte_us"],first);assert_eq!(encoded["row"]["last_byte_us"],last);
    drop(retained);drop(barrier);
    assert!(tokio::time::timeout(Duration::from_secs(2),forward).await.unwrap().unwrap().is_err());
}

async fn prepared_routes(count:usize)->(tile_probe_common::Pair,Vec<Subscribe>,Vec<moq_transport::serve::TrackReader>) {
    let mut pair=tile_probe_common::pair(16384,16384).await;
    let mut handles=Vec::new();let mut readers=Vec::new();
    for i in 0..count {
        let (writer,reader)=Track::new(TrackNamespace::from_utf8_path("c10-route-bound"),format!("route-{i}")).produce();
        let mut handle=pair.subscriber.prepare_subscribe_with_params(writer,Default::default()).unwrap();
        handle.send_request();handles.push(handle);readers.push(reader);
    }
    (pair,handles,readers)
}

#[tokio::test(flavor="multi_thread",worker_threads=4)]
async fn c10_retained_route_bound_is_64_and_the_65th_is_an_error() {
    use skew_moq::e2e_tile::retirement::RetainedRoutes;
    let (_pair,handles,_readers)=prepared_routes(65).await;
    let mut retained=RetainedRoutes::new(u64::MAX);
    for (i,handle) in handles.into_iter().enumerate() {
        let result=cut(handle).map(|route|retained.retain(i,500_000,route));
        if i<64 {assert!(matches!(result,Some(Ok(()))));}
        else {assert!(matches!(result,Some(Err(_))),"65th retained route is a measurement error, never silent eviction");}
    }
    assert_eq!(retained.len(),64);assert_eq!(retained.peak(),64);
}

#[tokio::test(flavor="multi_thread",worker_threads=4)]
async fn c10_route_survives_until_400ms_then_expires_and_horizon_caps_it() {
    use skew_moq::e2e_tile::retirement::RetainedRoutes;
    let (_pair,handles,readers)=prepared_routes(3).await;
    for ((i,handle),reader) in handles.into_iter().enumerate().zip(readers) {
        let horizon=if i==1 {850_000}else{u64::MAX};
        let mut retained=RetainedRoutes::new(horizon);
        if let Some(route)=cut(handle){retained.retain(i,500_000,route).unwrap();}
        if i==2 {retained.set_horizon(875_000);}
        let end=[900_000,850_000,875_000][i];
        assert_eq!(retained.len(),1,"cut must preserve the route");
        assert!(retained.expire(end-1).is_empty());assert_eq!(retained.len(),1);
        drop(retained.expire(end));assert!(retained.is_empty());
        assert!(tokio::time::timeout(Duration::from_secs(1),reader.mode()).await.unwrap().is_err());
    }
}
