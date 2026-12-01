mod tile_probe_common;
use std::{sync::{Arc,Mutex},time::Duration};
use bytes::Bytes;
use moq_transport::{coding::TrackNamespace,serve::Track,session::{PublicationMetadata,PublicationEvent,PublicationStage,
    PublicationObserver,PublicationHold,ObjectClass}};
use tile_probe_common::pair;

#[derive(Default)]
struct Trace { events:Mutex<Vec<PublicationEvent>>,stages:Mutex<Vec<PublicationStage>>,changed:tokio::sync::Notify }
impl PublicationObserver for Trace {
    fn now_us(&self)->u64 {skew_moq::now_us()}
    fn record(&self,_:&PublicationMetadata,event:PublicationEvent){self.events.lock().unwrap().push(event);self.changed.notify_one();}
    fn stage(&self,_:&PublicationMetadata,stage:PublicationStage){self.stages.lock().unwrap().push(stage);self.changed.notify_one();}
}
impl Trace {
    async fn reached(&self,stage:PublicationStage){
        tokio::time::timeout(Duration::from_secs(5),async{loop{
            let notified=self.changed.notified();if self.stages.lock().unwrap().contains(&stage){return;}notified.await;
        }}).await.expect("stage reached");
    }
}

#[tokio::test(flavor="multi_thread",worker_threads=4)]
async fn real_stream_expiry_and_observed_unsubscribe_balance_every_stage() {
  for class in [ObjectClass::Enhancement,ObjectClass::Base] {
    let track=if class==ObjectClass::Base {"base"}else{"t0-v8"};
    for stage in [PublicationStage::Waiting,PublicationStage::Admitted,PublicationStage::Opening,PublicationStage::Writing,PublicationStage::AckWaiting] {
        if class==ObjectClass::Base && stage==PublicationStage::Waiting {continue;}
        for cancel in [false,true] {
            if !cancel && stage==PublicationStage::AckWaiting {continue;}
            let mut pair=pair(16384,16384).await;
            let namespace=TrackNamespace::from_utf8_path("e2e-stage");
            let ns=pair.publisher.publish_namespace_open(namespace.clone()).unwrap();
            let mut remote=pair.subscriber.published_namespace().await.unwrap();remote.ok().unwrap();ns.ok().await.unwrap();
            let (writer,reader)=Track::new(namespace,track).produce();
            let mut subscriber=pair.subscriber.clone();
            let request=tokio::spawn(async move{subscriber.subscribe_open(writer).await.unwrap()});
            let mut incoming=ns.subscribed().await.unwrap().unwrap();
            let req=incoming.info.id;
            let trace=Arc::new(Trace::default());
            let observed=Arc::new(std::sync::atomic::AtomicBool::new(false));let observed_callback=observed.clone();
            let (mut sender,rx)=incoming.accept_publication(class,1,trace.clone(),Arc::new(move||{
                observed_callback.store(true,std::sync::atomic::Ordering::SeqCst);
            })).await.unwrap();
            let handle=request.await.unwrap();
            let forward=tokio::spawn(incoming.serve_publication(rx));
            // Read concurrently so a writing fixture sends a real partial object,
            // and the ACK-wait fixture is not accidentally flow-control limited.
            let partial=Arc::new(tokio::sync::Notify::new());let peer_partial=partial.clone();
            let mut read=tokio::spawn(async move{
                let Ok(moq_transport::serve::TrackReaderMode::Subgroups(mut groups))=reader.mode().await else {return Err(None);};
                let Ok(Some(mut group))=groups.next().await else{return Err(None);};
                let Ok(Some(mut object))=group.next().await else{return Err(None);};
                let mut received=Vec::new();
                loop {match object.read().await {
                    Ok(Some(bytes))=>{received.extend_from_slice(&bytes);peer_partial.notify_one();},
                    Ok(None)=>return Ok(received),Err(e)=>return Err(Some(e))}}
            });
            let now=skew_moq::now_us();
            sender.send(PublicationMetadata{class,frame:12,warmup:false,reference_us:now,
                expiry_us:Some(now+class.expiry_delay_us().unwrap()),track:track.into(),incarnation:1,request:req},Bytes::from(vec![7;4096]),PublicationHold::At(stage)).unwrap();
            trace.reached(stage).await;
            if stage==PublicationStage::Writing {
                tokio::time::timeout(Duration::from_secs(5),partial.notified()).await.expect("peer observed partial object before cancellation");
            }
            if stage==PublicationStage::AckWaiting {
                let received=tokio::time::timeout(Duration::from_secs(5),&mut read).await.unwrap().unwrap();
                assert!(received.as_ref().is_ok_and(|bytes|bytes.len()==4096 && bytes.iter().all(|b|*b==7)),"complete object before ACK-wait cancellation");
            }
            // Completed hand-off ends expiry even if ACK/release is withheld.
            if !cancel || stage==PublicationStage::AckWaiting {tokio::time::sleep(Duration::from_millis(90)).await;}
            drop(handle);
            let result=tokio::time::timeout(Duration::from_secs(5),forward).await.unwrap().unwrap();
            assert!(result.is_err());
            assert!(observed.load(std::sync::atomic::Ordering::SeqCst));
            drop(sender);
            if stage!=PublicationStage::AckWaiting {
                let received=tokio::time::timeout(Duration::from_secs(5),read).await.unwrap().unwrap();
                assert!(received.is_err());
                if stage==PublicationStage::Writing {
                    assert_eq!(received.unwrap_err(),Some(moq_transport::serve::ServeError::Closed(0x2)),
                        "the peer must observe DELIVERY_TIMEOUT reset 0x2, not merely an incomplete object");
                }
            }
            let balance=pair.publisher.publication_session().balance();
            assert_eq!((balance.outstanding_bytes,balance.waiters,balance.streams),(0,0,0),"{stage:?}/{cancel}");
            assert_eq!(balance.admitted_bytes,balance.released_bytes);
            let events=trace.events.lock().unwrap();
            let terminal:Vec<_>=events.iter().filter(|e|matches!(e,PublicationEvent::Expiry{..}|PublicationEvent::Cancellation{..})).collect();
            assert_eq!(terminal.len(),1,"{stage:?}/{cancel}: {events:?}");
            assert!(match terminal[0] {
                PublicationEvent::Cancellation{stage:s,..}=>cancel && *s==stage,
                PublicationEvent::Expiry{stage:s,..}=>!cancel && *s==stage,_=>false
            },"{stage:?}/{cancel}: {events:?}");
            assert_eq!(events.iter().filter(|e|matches!(e,PublicationEvent::Reset{..})).count(),usize::from(stage==PublicationStage::Writing));
            assert_eq!(events.iter().filter(|e|matches!(e,PublicationEvent::Handoff{..})).count(),usize::from(stage==PublicationStage::AckWaiting));
            if stage==PublicationStage::Writing {
                let reset=events.iter().position(|e|matches!(e,PublicationEvent::Reset{..})).unwrap();
                let end=events.iter().position(|e|matches!(e,PublicationEvent::Expiry{..}|PublicationEvent::Cancellation{..})).unwrap();
                assert!(reset<end,"reset request precedes terminal release");
                assert!(matches!(events[reset],PublicationEvent::Reset{stage:PublicationStage::Writing,released:0,outcome:"requested"}));
                let released=match events[end] {PublicationEvent::Expiry{released,..}|PublicationEvent::Cancellation{released,..}=>released,_=>unreachable!()};
                let charge=if class==ObjectClass::Enhancement{4096}else{0};
                assert_eq!(released,charge,"terminal row owns the whole charge");
                let total:u64=events.iter().map(|e|match e {
                    PublicationEvent::Expiry{released,..}|PublicationEvent::Cancellation{released,..}|
                    PublicationEvent::Reset{released,..}|PublicationEvent::Close{released,..}=>*released,_=>0
                }).sum();
                assert_eq!(total,charge,"no second release");
            }
            drop(events);drop(remote);drop(ns);
            pair.pub_session.shutdown().await;pair.sub_session.shutdown().await;
        }
    }
  }
}
