//! Real session admission: independent subscription groups are not frame keys.
mod tile_probe_common;
use std::{sync::{Arc,Mutex},time::Duration};
use bytes::Bytes;
use moq_transport::{coding::TrackNamespace,serve::{Track,TrackReaderMode},session::{
    PublicationMetadata as Meta,PublicationEvent as Event,PublicationStage as Stage,
    PublicationObserver,PublicationHold,PublicationSender,Subscribe,ObjectClass}};

#[derive(Default)]
struct Trace { events:Mutex<Vec<(Meta,Event)>>,changed:tokio::sync::Notify }
impl PublicationObserver for Trace {
    // Freeze the expiry clock for this ordering experiment, not its budget.
    fn now_us(&self)->u64 {0}
    fn record(&self,m:&Meta,e:Event){self.events.lock().unwrap().push((m.clone(),e));self.changed.notify_one();}
}
impl Trace {
    async fn handed(&self,track:&str,inc:u64,frame:u64) {
        tokio::time::timeout(Duration::from_secs(5),async {loop {
            let wake=self.changed.notified();
            if self.events.lock().unwrap().iter().any(|(m,e)|m.track==track && m.incarnation==inc && m.frame==frame && matches!(e,Event::Handoff{..})){break;}
            wake.await;
        }}).await.unwrap();
    }
}
struct Out { track:String,inc:u64,request:u64,sender:PublicationSender,handle:Option<Subscribe> }
impl Out {
    fn send(&mut self,frame:u64,bytes:usize,hold:PublicationHold) {
        self.sender.send(Meta{class:ObjectClass::Enhancement,frame,warmup:false,reference_us:0,expiry_us:Some(60_000),
            track:self.track.clone(),incarnation:self.inc,request:self.request},Bytes::from(vec![7;bytes]),hold).unwrap();
    }
}
#[tokio::test(flavor="multi_thread",worker_threads=6)]
async fn simultaneous_subscriptions_order_by_application_frame_not_wire_group() {
    let mut pair=tile_probe_common::pair(16384,16384).await;
    let namespace=TrackNamespace::from_utf8_path("independent-frames");
    let ns=pair.publisher.publish_namespace_open(namespace.clone()).unwrap();
    let mut remote=pair.subscriber.published_namespace().await.unwrap();remote.ok().unwrap();ns.ok().await.unwrap();
    let trace=Arc::new(Trace::default());let mut outputs=Vec::new();let mut tasks=tokio::task::JoinSet::new();
    let groups_seen=Arc::new(Mutex::new(Vec::new()));
    for (name,inc) in [("block",1),("t0-v8",1),("t1-v8",2),("t2-v8",1)] {
        let (writer,reader)=Track::new(namespace.clone(),name).produce();let mut sub=pair.subscriber.clone();
        let request=tokio::spawn(async move{sub.subscribe_open(writer).await.unwrap()});
        let mut incoming=tokio::time::timeout(Duration::from_secs(5),ns.subscribed()).await.unwrap().unwrap().unwrap();let id=incoming.info.id;
        let (sender,rx)=incoming.accept_publication(ObjectClass::Enhancement,inc,trace.clone(),Arc::new(||{})).await.unwrap();
        let handle=request.await.unwrap();tasks.spawn(async move{let _=incoming.serve_publication(rx).await;});
        let groups=groups_seen.clone();let name=name.to_string();
        tasks.spawn(async move{
            let Ok(TrackReaderMode::Subgroups(mut stream))=reader.mode().await else{return;};
            while let Ok(Some(mut group))=stream.next().await {
                let id=group.group_id;
                while let Ok(Some(mut object))=group.next().await {
                    while let Ok(Some(_))=object.read().await {}
                    groups.lock().unwrap().push((name.clone(),inc,id));
                }
            }
        });
        outputs.push(Out{track:name_from_index(outputs.len()).into(),inc,request:id,sender,handle:Some(handle)});
    }
    // t0's next wire group is 2, whereas all newer-frame competitors use 0.
    for frame in [0,1] {outputs[1].send(frame,32,PublicationHold::None);trace.handed("t0-v8",1,frame).await;}
    tokio::time::timeout(Duration::from_secs(5),async {
        while pair.publisher.publication_session().balance().outstanding_bytes!=0 {tokio::task::yield_now().await;}
    }).await.unwrap();
    outputs[0].send(0,2_000_000,PublicationHold::At(Stage::AckWaiting));trace.handed("block",1,0).await;
    let boundary=trace.events.lock().unwrap().len();
    outputs[1].send(3,2_000_000,PublicationHold::At(Stage::AckWaiting));
    for i in [3,2] {outputs[i].send(100,2_000_000,PublicationHold::At(Stage::AckWaiting));}
    assert_eq!(pair.publisher.publication_session().balance().waiters,3);
    outputs[0].handle.take();
    for (index,frame) in [(2,100),(3,100),(1,3)] {
        trace.handed(&outputs[index].track,outputs[index].inc,frame).await;
        let admitted:Vec<_>=trace.events.lock().unwrap()[boundary..].iter().filter_map(|(m,e)|
            matches!(e,Event::WaitEnd{outcome:"admitted",..}).then_some((m.track.clone(),m.incarnation,m.frame))).collect();
        let expected=[("t1-v8",2,100),("t2-v8",1,100),("t0-v8",1,3)];
        assert_eq!(admitted,expected[..admitted.len()].iter().map(|(t,i,f)|(t.to_string(),*i,*f)).collect::<Vec<_>>());
        tokio::time::timeout(Duration::from_secs(5),async {
            while !groups_seen.lock().unwrap().iter().any(|(t,inc,g)|t==&outputs[index].track && *inc==outputs[index].inc && *g==if index==1{2}else{0}) {
                tokio::task::yield_now().await;
            }
        }).await.unwrap();
        outputs[index].handle.take();
    }
    drop(outputs);tasks.abort_all();while tasks.join_next().await.is_some(){}
    let balance=pair.publisher.publication_session().balance();assert_eq!((balance.outstanding_bytes,balance.waiters,balance.streams),(0,0,0));
    let groups=groups_seen.lock().unwrap();
    assert!(groups.iter().any(|(t,_,g)|t=="t0-v8" && *g==2));
    assert!(groups.iter().any(|(t,_,g)|t=="t1-v8" && *g==0));drop(groups);
    pair.pub_session.shutdown().await;pair.sub_session.shutdown().await;
}
fn name_from_index(index:usize)->&'static str {["block","t0-v8","t1-v8","t2-v8"][index]}
