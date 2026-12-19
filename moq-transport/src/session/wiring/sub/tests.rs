use super::*;
use crate::coding::Decode;
use std::cell::Cell;

pub(in crate::session::wiring) const T:u64=1_000_000;
pub(in crate::session::wiring) const D:u64=T+17_000_000;
pub(in crate::session::wiring) const G:u64=T+4_900_000;
pub(in crate::session::wiring) const BASE:u8=13;
type Rows=Arc<Mutex<Vec<Value>>>;
thread_local! {static NOW:Cell<u64>=const {Cell::new(T)};}
pub(in crate::session::wiring) fn time(t:u64) {NOW.set(t);}
pub(in crate::session::wiring) fn fixture(start:Start)->(Arc<Link>,Rows){
    let rows=Rows::default();
    let recorder=rows.clone();
    let l=Observer::new(5,||NOW.get(),Arc::new(move|row|recorder.lock().unwrap().push(row)))
        .link(true,Some(0),"127.0.0.1:47802".parse().unwrap(),D).unwrap();
    l.configure_i2(Profile::Sub(start)).unwrap();
    l.install_catalogue(Arc::new((0..420).flat_map(|i|(13..=16).map(move |t|((i,t),33))).collect())).unwrap();
    (l,rows)
}

fn decoded(msg:Message)->Message{
    let mut bytes=Vec::new();
    msg.encode(&mut bytes).unwrap();
    Message::decode(&mut &bytes[..]).unwrap()
}
pub(in crate::session::wiring) fn add(l:&Link,id:u64,t:u8,i:usize)->message::SubscribeOk{
    let m=message::Subscribe{id,track_namespace:l.namespace(false),track_name:wire::media_name(t).into(),
        params:l.dynamic().unwrap().params(i).unwrap()};
    let Message::Subscribe(m)=decoded(m.into()) else{panic!()};
    l.control("decoded",&Message::Subscribe(m.clone()));
    l.install_sub(&m).unwrap()
}

fn empty(l:&Link,i:usize,t:u8){
    l.sub_publish((i,t),Publish::IngressRegistered).unwrap();
    l.sub_publish((i,t),Publish::Empty).unwrap();
}
pub(in crate::session::wiring) fn visible(l:&Link,i:usize,t:u8){
    empty(l,i,t);
    l.sub_publish((i,t),Publish::Visible).unwrap();
}
pub(in crate::session::wiring) fn complete(l:&Link,i:usize,t:u8){
    let body=wire::Media{t0:T,tier:t,index:i,length:33}.encode(g(T,i)).unwrap();
    l.sub_publish((i,t),Publish::Complete(body)).unwrap();
    l.sub_publish((i,t),Publish::Validated).unwrap();
}
pub(in crate::session::wiring) fn join(l:&Link,i:usize){
    l.sub_join(i,JoinInput::Catalogue).unwrap();
    l.sub_join(i,JoinInput::Anchor).unwrap();
}
pub(in crate::session::wiring) fn rows(log:&Rows,kind:&str)->Vec<Value>{
    log.lock().unwrap().iter().filter(|v|v["kind"]==kind).cloned().collect()
}

async fn receive(c:&quinn::Session){
    let mut raw=raw::Connection::accept_uni(c).await.unwrap();
    let mut expected=subscribed::diagnostic_prefix().to_vec();
    expected.extend(output::framing(20,147,1,33,true).unwrap());
    expected.extend(wire::Media{t0:T,tier:BASE,index:147,length:33}.encode(G).unwrap());
    assert_eq!(raw.read_to_end(1024).await.unwrap(),expected,"actual old receipt");
}

#[tokio::test]
// FIX1 pre-run pin, W3_REPORT.md lines 1–7 (SHA-256)
// 2772c4dab43c120ef1c517bd347bfacc56f3f57386db2da62dff360998a99310
// Both (a) received and (b) in flight must reject AbsoluteStart on a
// second admission or dispatch. Expect 2 admissions/opens/handoffs vs 1
// for LargestObject, whose lower bound must be (147,1). No branch lock.
async fn negative_reentry(){
    tokio::time::timeout(std::time::Duration::from_secs(10),async{
    for start in [Start::AbsoluteStart,Start::LargestObject] {
        for in_flight in [false,true] {
            let (client,server)=super::super::loopback::endpoints().await;
            time(G-60_000);
            let (l,log)=fixture(start);
            l.native.set(server).unwrap();
            add(&l,20,BASE,145);
            time(G-33_329);
            let (_origin,mut sub,mut controls,viewer_log)=client_mode(start);
            sub.send_message(message::Unsubscribe{id:20}).unwrap();
            time(G+5);
            // The viewer and relay orders are separate. Queued controls
            // cross two later transitions without being coalesced.
            let msg=message::Subscribe{id:22,track_namespace:l.namespace(false),
                track_name:wire::media_name(BASE).into(),params:start.params(147).unwrap()};
            sub.send_message(msg).unwrap();
            let enqueued=rows(&viewer_log,"control");
            assert_eq!(enqueued[0]["at"],G-33_329);
            assert_eq!(enqueued[1]["at"],G+5);
            time(G+2_000);
            join(&l,147);
            visible(&l,147,BASE);
            complete(&l,147,BASE);
            Link::dispatch_sub(l.next_work().unwrap().unwrap()).await.unwrap();
            time(G+18_000);
            if !in_flight {receive(&client).await;}
            assert_eq!(rows(&log,"handoff").len(),1,"old handoff complete");
            time(G+22_000);
            let Message::Unsubscribe(m)=decoded(controls.pop().await.unwrap()) else{panic!()};
            assert_eq!(l.remove_sub(m.id).unwrap().stream_count,1);
            empty(&l,148,BASE);
            visible(&l,146,BASE);
            time(G+23_000);
            let Message::Subscribe(m)=decoded(controls.pop().await.unwrap()) else{panic!()};
            let ok=l.install_sub(&m).unwrap();
            assert_eq!(ok.params.largest_object().unwrap(),Some(Location::new(147,0)));
            let again=l.next_work().unwrap();
            let absolute=start==Start::AbsoluteStart;
            assert_eq!(again.is_some(),absolute,"duplicate dispatch verdict");
            if let Some(work)=again {Link::dispatch_sub(work).await.unwrap();}
            if in_flight {receive(&client).await;}
            let expected=if absolute{2}else{1};
            assert_eq!(rows(&log,"sub_admission").len(),expected,"second admission verdict");
            assert_eq!(rows(&log,"open").len(),expected,"physical opens");
            assert_eq!(rows(&log,"handoff").len(),expected,"physical handoffs");
            assert_eq!(rows(&log,"sub_charge").len(),expected*2,"exact charges");
            assert_eq!(rows(&log,"sub_charge").last().unwrap()["total"],0);
            assert_eq!(rows(&log,"sub_fence")[0]["order"]["at_us"],G+22_000);
            let installs=rows(&log,"sub_install");
            assert_eq!(installs[1]["order"]["at_us"],G+23_000);
            assert_eq!(installs[1]["lower"],json!([147,u8::from(!absolute)]));
            assert_eq!(installs[1]["available"],if absolute{json!([147])}else{json!([])});
            l.join_observers().await.unwrap();
        }
    }
    }).await.unwrap();
}

#[test]
fn frozen_watermark(){
    for start in [Start::AbsoluteStart,Start::LargestObject]{
        for when in 0..=4{
            time(G+40_000);
            let (l,log)=fixture(start);
            if when==4 {visible(&l,149,BASE);}
            if when>=1 {empty(&l,147,BASE);}
            if when>=2 {l.sub_publish((147,BASE),Publish::Visible).unwrap();}
            if when==3 {complete(&l,147,BASE);}
            empty(&l,148,BASE);
            let expected=match when{0|1=>None,4=>Some(149),_=>Some(147)};
            let ok=add(&l,20,BASE,147);
            assert_eq!(ok.params.largest_object().unwrap().map(|p|p.group_id),expected,"visibility snapshot");
            if when==0 {empty(&l,147,BASE);}
            if when<2 {l.sub_publish((147,BASE),Publish::Visible).unwrap();}
            if when!=3 {complete(&l,147,BASE);}
            join(&l,147);
            l.sub_publish((148,BASE),Publish::Visible).unwrap();
            complete(&l,148,BASE);
            join(&l,148);
            visible(&l,146,BASE);
            complete(&l,146,BASE);
            join(&l,146);
            let groups=rows(&log,"sub_admission").into_iter().map(|v|v["key"][0].as_u64().unwrap()).collect::<Vec<_>>();
            let allowed=match (start,when){
                (Start::AbsoluteStart,_)=>vec![147,148],
                (_,0|1)=>vec![147,148,146],
                (_,4)=>vec![],
                _=>vec![148],
            };
            assert_eq!(groups,allowed,"actual admitted groups at {start:?} phase {when}");
            let high=if when==4{149}else{148};
            assert_eq!(rows(&log,"sub_publication").last().unwrap()["high"],json!([high,0]),"late older watermark");
        }
    }
}

pub(in crate::session::wiring) fn client()->(Arc<Link>,Subscriber,Queue<Message>,Rows){
    client_mode(Start::LargestObject)
}
fn client_mode(start:Start)->(Arc<Link>,Subscriber,Queue<Message>,Rows){
    let rows=Rows::default();
    let sink=rows.clone();
    let l=Observer::new(5,||NOW.get(),Arc::new(move|row|sink.lock().unwrap().push(row)))
        .link(false,Some(0),"127.0.0.1:47800".parse().unwrap(),D).unwrap();
    l.configure_i2(Profile::Sub(start)).unwrap();
    let ids=RequestId::new(0,8192,8192,1);
    ids.attach(l.clone()).unwrap();
    let (tx,q)=Queue::default().split();
    let mut viewer=Subscriber::new(tx,None,ids,PendingRequests::default());
    assert_eq!(viewer.sub_allocate().unwrap(),0);
    (l,viewer,q,rows)
}
fn ok(id:u64)->Message {
    message::SubscribeOk{id,track_alias:id,params:Default::default(),track_extensions:Default::default()}.into()
}
fn done(id:u64,n:u64)->Message {
    message::PublishDone{id,status_code:3,stream_count:n,reason:crate::coding::ReasonPhrase("done".into())}.into()
}
fn refused(id:u64)->Message {
    message::RequestError{id,error_code:16,retry_interval:1,reason:crate::coding::ReasonPhrase("refused".into())}.into()
}
fn fixture_stream(id:u64,tier:u8,i:usize,raw:u64)->Reader {
    let (tx,r)=Reader::script(raw);
    let mut buf=output::framing(id,i as u64,1,33,true).unwrap();
    buf.extend(wire::Media{t0:T,tier,index:i,length:33}.encode(g(T,i)).unwrap());
    tx.try_send(buf.into()).unwrap();
    r
}

#[tokio::test]
async fn late_binding(){
    time(T-1);
    let (l,mut viewer,_q,log)=client();
    l.install_catalogue(Arc::new([((2,1),33),((2,2),33),((3,1),33)].into())).unwrap();
    let initial=viewer.sub_decision(0,15,None).unwrap();
    assert_eq!(initial.added[0],(1,2));
    assert_eq!(viewer.sub_allocate().unwrap(),18);
    time(g(T,1)+1);
    let removed=viewer.sub_decision(1,240,None).unwrap();
    assert!(removed.removed.contains(&2));
    time(g(T,2)+1);
    let readd=viewer.sub_decision(2,15,None).unwrap();
    let new=readd.added.iter().find(|(t,_)|*t==1).unwrap().1;
    assert!(new>20);
    l.sub_response(&decoded(ok(2))).unwrap();
    l.sub_response(&decoded(done(2,1))).unwrap();
    l.sub_response(&decoded(refused(4))).unwrap();
    assert!(l.sub_track(4).is_err(),"no data after refusal");
    assert!(l.sub_response(&ok(4)).is_err());
    assert!(l.live());
    viewer.clone().recv_stream(fixture_stream(2,1,2,7)).await.unwrap();
    assert!(viewer.clone().recv_stream(fixture_stream(2,1,3,11)).await.is_err(),"Done count");
    assert_eq!(rows(&log,"sub_validation")[0]["id"],2);
    assert_eq!(rows(&log,"sub_validation")[0]["target"],0);
    assert!(l.rx.lock().unwrap()[&2].life.cancelled);
    assert!(!l.rx.lock().unwrap()[&2].life.closed);
    assert_ne!(l.rx.lock().unwrap()[&2].incarnation,0);
    time(g(T,3)+1);
    let next=viewer.sub_decision(3,15,Some(7)).unwrap();
    assert!(next.added.is_empty(),"old terminal must not release replacement");
    viewer.clone().recv_stream(fixture_stream(new,1,3,15)).await.unwrap();
    assert_eq!(rows(&log,"sub_validation")[1]["response"],Value::Null);
    l.sub_response(&ok(new)).unwrap();
    assert!(viewer.clone().recv_stream(fixture_stream(new,1,2,19)).await.is_err(),"duplicate logical group");
    assert_eq!(rows(&log,"sub_duplicate").len(),1);
    assert!(viewer.sub_retire().is_err());
    time(D+1);
    assert!(viewer.sub_retire().is_err(),"wait for reader joins");
    l.drained_io.send_replace(true);
    assert_eq!(viewer.sub_retire().unwrap(),24);
    assert!(l.sub_track(2).is_err());
    assert!(l.sub_response(&ok(new)).is_err());
    l.sub_response(&ok(6)).expect("audit a first late response without reviving a name");
    assert_eq!(rows(&log,"sub_response").last().unwrap()["retired"],true);
    assert!(l.sub_response(&ok(6)).is_err(),"duplicate late OK");
    assert!(l.sub_track(6).is_err());
    assert!(viewer.sub_retire().is_err(),"only one retirement");
    assert_eq!(rows(&log,"retire").len(),24);
    assert_eq!(l.balances(),[0;3]);
    l.receiver_inventory().unwrap();
}

#[test]
fn vacancy_and_retry(){
    time(T-1);
    let (l,mut viewer,_q,log)=client();
    let setup=viewer.sub_decision(0,15,None).unwrap();
    assert_eq!(setup.desired,(1..=8).collect::<Vec<_>>());
    assert_eq!(viewer.sub_allocate().unwrap(),18);
    time(G);
    assert!(viewer.sub_decision(2,15,None).is_err());
    assert!(viewer.sub_decision(1,15,Some(7)).is_err());
    assert!(viewer.sub_decision(1,15,None).unwrap().added.is_empty());
    assert!(viewer.sub_decision(2,15,None).unwrap().added.is_empty());
    let diff=viewer.sub_decision(3,1<<6,Some(0b10011)).unwrap();
    assert_eq!(diff.desired,vec![1,2,3,4],"retain vacant only, no synthetic first base in T");
    assert_eq!(diff.removed,vec![14,16,10,12],"cyclic removal");
    let diff=viewer.sub_decision(4,0b10011,Some(0b10011)).unwrap();
    assert_eq!(diff.added,vec![(9,20),(10,22)],"only newly occupied");
    l.sub_response(&refused(20)).unwrap();
    assert!(viewer.sub_decision(4,0b10011,Some(0b10011)).is_err());
    let retry=viewer.sub_decision(5,0b10011,Some(0b10011)).unwrap();
    assert_eq!(retry.added,vec![(9,24)],"next wanted index only");
    assert_eq!(viewer.sub_decision(6,0,Some(0b10011)).unwrap().desired.len(),6);
    let fallback=viewer.sub_decision(7,0,None).unwrap();
    assert!(fallback.desired.is_empty());
    assert_eq!(fallback.removed.len(),6);
    assert_eq!(rows(&log,"sub_target").len(),8);
}

#[tokio::test]
async fn maximum_churn(){
    time(T-1);
    let (l,mut viewer,mut q,log)=client();
    let (relay,peer_log)=fixture(Start::LargestObject);
    let peer=RequestId::new(1,8192,8192,0);
    peer.validate_incoming(0).unwrap();
    // Overlap the entire ID churn with pending cancellation, finished
    // but uncollected control work, writers and incoming reader guards.
    let mut join=tokio::task::JoinSet::new();
    let done=join.spawn(async {});
    let retiring=join.spawn(std::future::pending::<()>());
    retiring.abort();
    while !done.is_finished() || !retiring.is_finished(){tokio::task::yield_now().await;}
    let mut control=(0..1024).map(|_|l.task_permit("joining").unwrap()).collect::<Vec<_>>();
    let outgoing=(0..16384).map(|_|l.permit("writer",true).unwrap()).collect::<Vec<_>>();
    let incoming=(0..16384).map(|i|{
        let id=i as u64*4+3;
        assert!(l.reserve_reader(i,id));
        super::super::RawGuard(l.clone(),id,true)
    }).collect::<Vec<_>>();
    let mut removed=BTreeSet::new();
    let mut last=0;
    for i in 0..420 {
        let occupancy=if i%2==0{15}else{240};
        if i>0{time(g(T,i)+1);}
        let diff=viewer.sub_decision(i,occupancy,None).unwrap();
        assert_eq!(diff.added.len(),8);
        assert_eq!(diff.removed.len(),if i==0{0}else{8});
        for &id in &diff.removed{
            let Some(Message::Unsubscribe(m))=q.pop().await else{panic!("old ID first")};
            assert_eq!(m.id,id);
            assert!(removed.insert(id));
            assert_eq!(relay.remove_sub(m.id).unwrap().stream_count,0);
        }
        for &(t,id) in &diff.added{
            let Some(msg)=q.pop().await else{panic!("missing add")};
            let Message::Subscribe(m)=decoded(msg) else{panic!("wire add")};
            assert_eq!((m.id,wire::tier(m.track_name.as_ref()).unwrap()),(id,t));
            assert_eq!(m.params.forward().unwrap(),Some(true));
            assert_eq!(m.params.subscriber_priority().unwrap(),Some(128));
            assert_eq!(SubscribeInfo::new_from_subscribe(&m).unwrap().group_order,GroupOrder::Publisher);
            assert_eq!(m.params.subscription_filter().unwrap(),Some(SubscriptionFilter::largest_object()));
            peer.validate_incoming(id).unwrap();
            assert_eq!(relay.install_sub(&m).unwrap().track_alias,id);
            last=id;
        }
        if i==0{
            assert_eq!(viewer.sub_allocate().unwrap(),18);
            peer.validate_incoming(18).unwrap();
        }
    }
    assert_eq!(last,6722);
    for id in viewer.sub_teardown().unwrap().removed{
        let Some(Message::Unsubscribe(m))=q.pop().await else{panic!("teardown")};
        assert_eq!(m.id,id);
        assert!(removed.insert(id));
        relay.remove_sub(id).unwrap();
    }
    assert!(l.task_permit("replacement").is_err(),"retiring controls still owned");
    assert!(l.permit("extra_writer",true).is_err());
    assert!(!l.reserve_reader(incoming.len(),99999));
    assert_eq!(l.active.lock().unwrap().len(),16384);
    while join.join_next().await.is_some(){
        control.pop();
        assert!(l.task_permit("after_join").is_ok());
    }
    drop((control,outgoing,incoming));
    assert_eq!(rows(&log,"sub_task").len(),2*(16384+1024+2));
    assert_eq!(rows(&log,"rx_end").len(),16384);
    assert_eq!(rows(&peer_log,"sub_install").len(),3360);
    assert_eq!(rows(&peer_log,"sub_fence").len(),3360);
    assert!(rows(&peer_log,"sub_task").is_empty());
    assert_eq!(relay.observer.identities.lock().unwrap().len(),3360);
    assert_eq!(relay.finished.lock().unwrap().len(),3360);
    assert_eq!(removed.len(),3360);
    assert!(removed.contains(&66) && !removed.contains(&18));
    assert_eq!(l.observer.identities.lock().unwrap().len(),3360);
    assert_eq!(rows(&log,"sub_request").len(),6720);
    assert_eq!(rows(&log,"allocate").len(),3362);
    assert!(rows(&log,"revoke").is_empty());
    assert!(l.active.lock().unwrap().is_empty() && l.acks.lock().unwrap().is_empty(),"no parked tasks");
    for expected in (6724..8192).step_by(2){
        assert_eq!(viewer.sub_allocate().unwrap(),expected);
    }
    assert!(viewer.sub_allocate().is_err());
    assert!(viewer.sub_allocate().is_err());
    assert_eq!(rows(&log,"refused").len(),2);
    assert_eq!(rows(&log,"control").iter().filter(|r|r["name"]=="RequestsBlocked").count(),1);
    time(D+1);
    l.drained_io.send_replace(true);
    assert_eq!(viewer.sub_retire().unwrap(),3360);
    assert_eq!(l.balances(),[0;3]);
}

#[test]
fn negotiated_limits(){
    time(T);
    for viewer in [None,Some(0),Some(1),Some(2)] {
        for relay in [true,false] {
            let l=Observer::new(5,||NOW.get(),Arc::new(|_|{}))
                .link(relay,viewer,"127.0.0.1:47800".parse().unwrap(),D).unwrap();
            l.configure_i2(Profile::Sub(Start::LargestObject)).unwrap();
            assert!(RequestId::new(0,100,8192,1).attach(l.clone()).is_err());
            assert!(RequestId::new(0,8192,100,1).attach(l.clone()).is_err());
            let ids=RequestId::new(0,8192,8192,1);
            ids.attach(l.clone()).unwrap();
            assert!(ids.apply_max_request_id(&message::MaxRequestId{request_id:8194}).is_err());
            assert!(ids.validate_incoming(3).is_err());
            assert_eq!(l.report_alias(),if viewer==Some(0){18}else{66});
        }
    }
}

#[tokio::test]
async fn wire_session(){
    tokio::time::timeout(std::time::Duration::from_secs(12),async{
        time(T-1);
        let (c,s)=super::super::loopback::endpoints().await;
        let log=Rows::default();
        let endpoint=|relay,peer|{
            let sink=log.clone();
            let l=Observer::new(5,||NOW.get(),Arc::new(move|row|sink.lock().unwrap().push(row)))
                .link(relay,Some(0),peer,D).unwrap();
            l.configure_i2(Profile::Sub(Start::LargestObject)).unwrap();
            l.install_catalogue(Arc::new((1..=32).map(|t|((3,t),33)).collect())).unwrap();
            l
        };
        let viewer=endpoint(false,c.remote_address());
        let relay=endpoint(true,s.remote_address());
        let (client,server)=tokio::join!(viewer.establish(c),relay.establish(s));
        let (client,mut sender,mut receiver)=client.unwrap();
        let (server,mut media,mut reports)=server.unwrap();
        let client_io=tokio::spawn(client.run());
        let server_io=tokio::spawn(server.run());
        let tick=Track::new(relay.namespace(false),"tick");
        let (writer,_tick_rx)=tick.clone().produce();
        let (_tick_tx,reader)=tick.produce();
        let accept=async{
            let mut handle=media.subscribed().await.unwrap();
            handle.accept(&reader).await.unwrap();
            handle
        };
        let (subscription,_tick)=tokio::join!(receiver.subscribe_open(writer),accept);
        let _tick_subscription=subscription.unwrap();
        let setup=receiver.sub_decision(0,15,None).unwrap();
        assert_eq!(setup.added.last(),Some(&(8,16)));
        viewer.sub_setup_ready().await.unwrap();
        let (writer,reader)=Track::new(viewer.namespace(true),"view.v0").produce();
        let serve=viewer.publish_reports(&mut sender,reader);
        let accept=async{relay.accept_reports(reports.publish_received().await.unwrap()).unwrap()};
        let (published,(_handle,_reader))=tokio::join!(serve,accept);
        let published=published.unwrap();
        assert_eq!(published.id,18);
        for endpoint in [&viewer,&relay] {
            assert!(endpoint.i2_readback(&[1,2,3,4,5,6,9,10]).is_err());
            endpoint.i2_readback(&setup.desired).unwrap();
        }
        assert_eq!(rows(&log,"sub_readback").iter().filter(|v|v["valid"]==true).count(),2);
        let mut reports=writer.subgroups().unwrap();
        let mut group=reports.append(0).unwrap();
        time(g(T,3)+1);
        let mut commits=vec![];
        let report=crate::i1::Report{viewer:0,run:5,j:0,mask:7,sample_us:T,generation_us:T,read_us:0};
        let (stray,_reader)=Track::new(viewer.namespace(true),"view.v0").produce();
        let mut stray=stray.subgroups().unwrap();
        let mut wrong=stray.append(0).unwrap();
        assert!(viewer.i2_report(&mut wrong,report,|_|panic!("wrong FIFO")).is_err());
        viewer.i2_report(&mut group,report,|o|commits.push(o)).unwrap();
        assert_eq!(commits.len(),1);
        assert!(viewer.i2_report(&mut group,report,|_|panic!("duplicate FIFO commit")).is_err());
        drop(group);
        drop(reports);
        published.serve().await.unwrap();
        let _=receiver.sub_decision(1,240,None).unwrap();
        let _=receiver.sub_decision(2,15,None).unwrap();
        let turn=receiver.sub_decision(3,240,None).unwrap();
        let (t,id)=*turn.added.last().unwrap();
        assert_eq!(id,66);
        while !rows(&log,"sub_response").iter().any(|r|r["id"]==66 && r["ok"]==true){
            tokio::task::yield_now().await;
        }
        assert!(relay.live() && viewer.live());
        join(&relay,3);
        visible(&relay,3,t);
        complete(&relay,3,t);
        while rows(&log,"sub_validation").is_empty(){tokio::task::yield_now().await;}
        assert_eq!(rows(&log,"sub_validation")[0]["id"],66);
        assert_eq!(rows(&log,"sub_validation")[0]["valid"],true);
        assert_eq!(rows(&log,"sub_fifo")[0]["id"],18);
        assert!(rows(&log,"lookup").iter().any(|r|r["report"]==true && r["alias"]==18));
        assert!(rows(&log,"lookup").iter().any(|r|r["report"]==false && r["alias"]==66));
        let spans=rows(&log,"sub_poll_span").into_iter().filter(|e|e["session"]==relay.session && e["id"]==66).collect::<Vec<_>>();
        assert_eq!(spans[0]["stage"],"Open");
        assert_eq!(spans[0]["accepted"],0);
        assert!(spans.iter().any(|v|v["stage"]=="Prefix" && v["accepted"].as_u64().unwrap()>0));
        assert_eq!(rows(&log,"sub_fence").len(),24);
        assert_eq!(rows(&log,"sub_install").len(),32);
        assert_eq!(rows(&log,"limits").len(),2);
        assert!(rows(&log,"limits").iter().all(|r|r["local"]==8192 && r["peer_limit"]==8192));
        assert_eq!(rows(&log,"priority").iter().map(|r|r["installed"].as_i64().unwrap()).collect::<Vec<_>>(),vec![255,254]);
        receiver.sub_teardown().unwrap();
        while rows(&log,"sub_response").iter().filter(|e|e["done"].is_array()).count()!=32{tokio::task::yield_now().await;}
        let seq=|row:&Value|row["order"]["seq"].as_u64().expect("source sequence");
        let fifo=rows(&log,"sub_fifo")[0].clone();
        let requests=rows(&log,"sub_request");
        let request=requests.iter().find(|e|e["id"]==66 && e["action"]=="add").unwrap();
        let installs=rows(&log,"sub_install");
        let install=installs.iter().find(|e|e["id"]==66).unwrap();
        let controls=rows(&log,"control");
        let enqueue=controls.iter().filter(|e|e["stage"]=="enqueue" && e["name"]=="Subscribe").last().unwrap();
        let stages=|stage:&str|controls.iter().find(|e|e["hex"]==enqueue["hex"] && e["stage"]==stage).unwrap();
        assert!(controls.iter().all(|r|seq(r)>0));
        assert_eq!(request["order"],enqueue["order"],"stamp actual insertion");
        let removal=requests.iter().find(|e|e["id"]==66 && e["action"]=="remove").unwrap();
        assert!(controls.iter().any(|e|e["order"]==removal["order"] && e["stage"]=="enqueue" && e["name"]=="Unsubscribe"));
        assert!(rows(&log,"allocate").iter().filter(|e|e["session"]==viewer.session).all(|e|seq(e)>0));
        assert_eq!(fifo["order"]["at_us"],install["order"]["at_us"]);
        assert!(seq(&fifo)<seq(enqueue) && seq(enqueue)<seq(stages("dequeue")) && seq(stages("dequeue"))<seq(stages("encoded")));
        assert!(seq(stages("decoded"))<seq(install));
        assert_eq!(rows(&log,"sub_removal").len(),32);
        assert_eq!(spans.last().unwrap()["stage"],"Finish");
        viewer.owners_done();
        relay.owners_done();
        time(D+1);
        raw::Connection::close(viewer.native().unwrap(),0u32.into(),b"test");
        let (a,b)=tokio::join!(client_io,server_io);
        for result in [a,b]{
            let inner=result.unwrap();
            assert!(matches!(inner,Err(SessionError::WebTransport(_))),"explicit shutdown: {inner:?}");
        }
        assert_eq!(receiver.sub_retire().unwrap(),32);
        assert_eq!(rows(&log,"sub_charge").last().unwrap()["total"],0);
        assert_eq!(rows(&log,"sub_task").iter().filter(|v|v["action"]=="birth").count(),
                   rows(&log,"sub_task").iter().filter(|v|v["action"]=="free").count());
    }).await.unwrap();
}

#[test]
fn identity_and_task_limits(){
    time(T);
    let (l,_,_,_)=client();
    let mut leases=(0..1024).map(|_|l.task_permit("joining").unwrap()).collect::<Vec<_>>();
    assert!(l.task_permit("overflow").is_err());
    leases.pop();
    assert!(l.task_permit("after_join").is_ok());
    drop(leases);
    let writers=(0..16384).map(|_|l.permit("writer",true).unwrap()).collect::<Vec<_>>();
    assert!(l.permit("overflow",true).is_err());
    assert!(!l.reserve_reader(16384,7));
    drop(writers);
    let track=Arc::new(Track::new(l.namespace(false),"pc.t0.base"));
    for id in 0..16384 {l.bind(id,&track,false,false).unwrap();}
    assert!(l.bind(16384,&track,false,false).is_err());
    assert_eq!(l.observer.identities.lock().unwrap().len(),16384);
}

#[test]
fn admission_edges(){
    for start in [Start::LargestObject,Start::AbsoluteStart] {
        for (latch,install,validate) in [
            (G+149_999,G+1,G+2), (G+150_000,G+1,G+2),
            (G+150_001,G+1,G+2),
            (G+1,G+150_001,D),
            (G+1,D-1,D-1), (G+1,D,D),
            (G+1,D+1,D+1),
            (G+1,G+1,D+1),
        ] {
            time(G);
            let (l,log)=fixture(start);
            l.sub_join(147,JoinInput::Anchor).unwrap();
            assert!(l.sub_join(147,JoinInput::Catalogue).is_err(),"inclusive cutoff still open");
            if latch<=install{
                time(latch);
                l.sub_join(147,JoinInput::Catalogue).unwrap();
            }
            time(install);
            add(&l,20,BASE,147);
            visible(&l,147,BASE);
            time(validate);
            complete(&l,147,BASE);
            if latch>install{
                time(latch);
                l.sub_join(147,JoinInput::Catalogue).unwrap();
            }
            let a=rows(&log,"sub_admission");
            let allowed=latch<=G+150_000 && validate<=D;
            assert_eq!(a.len(),usize::from(allowed),"J and D inclusive");
            if allowed {assert_eq!(a[0]["order"]["at_us"],latch.max(validate));}
        }

        time(G+1);
        let (l,log)=fixture(start);
        add(&l,20,BASE,147);
        add(&l,22,BASE+1,147);
        visible(&l,147,BASE);
        join(&l,147);
        l.remove_sub(20).unwrap();
        complete(&l,147,BASE);
        assert!(rows(&log,"sub_admission").is_empty(),"fence before validation");
        visible(&l,147,BASE+1);
        complete(&l,147,BASE+1);
        assert_eq!(rows(&log,"sub_admission")[0]["id"],22,"independent enhancement");
        l.sub_stop("disconnect").unwrap();
        assert_eq!(rows(&log,"abandon").len(),1,"queued suffix");
        assert_eq!(rows(&log,"sub_charge").last().unwrap()["jobs"],0);
        assert!(l.next_work().unwrap().is_none());
    }
}

#[test]
fn queued_fence_ordinals(){
    for start in [Start::AbsoluteStart,Start::LargestObject] {
        time(G+40_000);
        let (l,log)=fixture(start);
        add(&l,20,BASE,147);
        for i in [147,148] {
            visible(&l,i,BASE);
            complete(&l,i,BASE);
            join(&l,i);
        }
        l.revoke("reader error");
        let fence=rows(&log,"sub_fence").pop().unwrap();
        assert_eq!(fence["cause"],"cancel","typed withdrawal");
        assert_eq!(rows(&log,"revoke")[0]["cause"],"reader error");
        assert_eq!(rows(&log,"abandon").len(),2);
        let mut seq=fence["order"]["seq"].as_u64().unwrap();
        for row in rows(&log,"sub_charge").iter().filter(|e|e["action"]=="release"){
            seq+=1;
            assert_eq!(row["order"]["seq"],seq,"release ordinal");
            assert_eq!(row["order"]["at_us"],G+40_000);
        }
        assert_eq!(seq,fence["order"]["seq"].as_u64().unwrap()+2);
    }
}

#[test]
fn ordering_and_duplicates(){
    time(G+1);
    let (l,log)=fixture(Start::LargestObject);
    for (id,t) in [(20,14),(22,13),(24,16),(26,15)]{
        add(&l,id,t,147);
        visible(&l,147,t);
        complete(&l,147,t);
    }
    let msg=message::Subscribe{id:28,track_namespace:l.namespace(false),
        track_name:wire::media_name(13).into(),params:Start::LargestObject.params(147).unwrap()};
    assert!(l.install_sub(&msg).is_err(),"already installed name");
    assert!(l.sub_publish((147,13),Publish::Validated).is_err());
    join(&l,147);
    let admissions=rows(&log,"sub_admission");
    assert_eq!(admissions.iter().map(|v|v["id"].as_u64().unwrap()).collect::<Vec<_>>(),vec![22,20,26,24]);
    assert!(admissions.windows(2).all(|p|p[0]["order"]["seq"].as_u64()<p[1]["order"]["seq"].as_u64()));
    assert!(l.sub_join(147,JoinInput::Catalogue).is_err());
    l.remove_sub(20).unwrap();
    assert!(l.remove_sub(20).is_err());
    add(&l,28,14,147);
    assert_eq!(rows(&log,"sub_admission").len(),4,"no replay of cancelled work");
    assert!(l.sub_poll(20,(147,14),None,|_,_|panic!("old reader")).is_err());
    assert!(l.sub_poll(28,(147,14),None,|_,_|panic!("transferred permission")).is_err());
}

#[test]
fn fifo_commit_only(){
    time(T);
    let (l,_v,_q,log)=client();
    let (writer,reader)=Track::new(l.namespace(true),"view.v0").produce();
    l.bind_report(18,&reader).unwrap();
    let mut params=KeyValuePairs::default();
    params.set_forward(true);
    l.control("decoded",&message::PublishOk{id:18,params}.into());
    let mut groups=writer.subgroups().unwrap();
    let mut group=groups.append(0).unwrap();
    drop(reader);
    let r=crate::i1::Report{viewer:0,run:5,j:0,mask:7,sample_us:T,generation_us:T,read_us:0};
    drop(groups);
    assert!(l.i2_report(&mut group,r,|_|panic!("phantom commit")).is_err());
    assert_eq!(rows(&log,"offer").len(),1);
    assert!(rows(&log,"sub_fifo").is_empty());
}

#[tokio::test]
async fn lifecycle_barriers(){
    use crate::i1::{Viewer,gate::Ingress};
    use futures::FutureExt;
    let signals=Arc::new(Mutex::new(Vec::new()));
    time(g(T,4)+1);
    let now=NOW.get();
    let link=|viewer|{
        let l=Observer::new(5,||NOW.get(),Arc::new(|_|{}))
            .link(true,viewer,"127.0.0.1:47800".parse().unwrap(),D).unwrap();
        let captured=signals.clone();
        l.lifecycle_b(BASE,Arc::new(move|k,s|captured.lock().unwrap().push((k,s)))).unwrap();
        l
    };
    let l=link(None);
    let ids=RequestId::new(1,100,100,0);
    ids.attach(l.clone()).unwrap();
    let (tx,mut rx)=Queue::default().split();
    let mut receiver=Subscriber::new(tx,None,ids,PendingRequests::default());
    let (writer,_reader)=Track::new(l.namespace(false),wire::media_name(BASE)).produce();
    l.install_catalogue(Arc::new([((3,BASE),34)].into())).unwrap();
    let mut sub=receiver.clone();
    let mut opening=Box::pin(sub.subscribe_open(writer));
    // Use the real odd ID for tier 13 in this isolated receiver.
    for _ in 0..BASE {receiver.sub_allocate().unwrap();}
    assert!(futures::poll!(&mut opening).is_pending());
    let Some(Message::Subscribe(msg))=rx.pop().await else{panic!()};
    let Message::SubscribeOk(reply)=ok(msg.id) else{panic!()};
    receiver.recv_subscribe_ok(&reply).unwrap();
    let _handle=opening.await.unwrap();
    let (tx,reader)=Reader::script(6);
    let mut receive=Box::pin(receiver.recv_stream(reader));
    let mut bytes=output::framing(27,3,1,34,true).unwrap();
    bytes.extend_from_slice(&[1;32]);
    tx.send(bytes.into()).await.unwrap();
    assert!(futures::poll!(&mut receive).is_pending());
    l.barrier_read_partial(27,4,33);
    l.barrier_read_partial(29,3,33);
    assert_eq!(*signals.lock().unwrap(),vec![((3,BASE),Signal::Visible)]);
    assert_eq!(l.partial_bytes(),None);
    tx.send(vec![2].into()).await.unwrap();
    assert!(futures::poll!(&mut receive).is_pending());
    assert_eq!(*signals.lock().unwrap(),vec![((3,BASE),Signal::Visible),((3,BASE),Signal::Partial)]);
    assert_eq!(l.partial_bytes(),Some(33));
    tx.send(vec![3].into()).await.unwrap();
    drop(tx);
    receive.await.unwrap();

    let (_client,server)=super::super::loopback::endpoints().await;
    let l=link(Some(1));
    l.native.set(server).unwrap();
    let owner=Arc::new(Viewer::new(5,1,T,vec![1;30]).unwrap());
    l.attach_gate(owner.clone()).unwrap();
    let key=(4,BASE);
    let mut data=Ingress::new(key,33).unwrap();
    data.append(&[3;33],now).unwrap();
    data.validate(now,|_|true).unwrap();
    owner.with(|s|{
        let g=s.gate();
        g.register(key,33)?;
        g.freeze(4,now,&[BASE])?;
        g.anchor(12,now)?;
        g.ingress(key,now,data.result().unwrap())
    }).unwrap();
    let track=Arc::new(Track::new(l.namespace(false),wire::media_name(BASE)));
    let (mut writer,mut reader)=serve::Subgroups{track}.produce();
    writer.create(serve::Subgroup{group_id:4,subgroup_id:0,priority:1}).unwrap().write(vec![3;33].into()).unwrap();
    let mut group=reader.next().await.unwrap().unwrap();
    let first=group.next().await.unwrap().unwrap();
    l.offer((26,4,0),"visual",33,None).unwrap();
    let header=crate::data::SubgroupHeader{header_type:crate::data::StreamHeaderType::SubgroupIdExt,
        track_alias:26,group_id:4,subgroup_id:Some(0),publisher_priority:1};
    assert!(l.cancel_lifecycle_v1().is_err());
    let mut send=Box::pin(l.send_group(header,group,first));
    assert!((&mut send).now_or_never().is_none());
    assert_eq!(signals.lock().unwrap().last(),Some(&(key,Signal::OpenBeforePrefix)));
    assert_eq!(l.opened.lock().unwrap()[&26].len(),1);
    l.cancel_lifecycle_v1().unwrap();
    assert!(send.await.is_err());
    owner.with(|s|{
        let c=s.gate().get(key)?;
        assert_eq!((c.prefix,c.application,c.job_releases),(0,0,1));
        Ok(())
    }).unwrap();
}

#[tokio::test]
async fn native_reset_boundary(){
    time(T);
    let (l,_v,_q,_log)=client();
    let track=Arc::new(Track::new(l.namespace(false),"tick"));
    l.bind(0,&track,true,false).unwrap();
    l.lookup(0,7,&track,0).unwrap();
    let reset=serve::ServeError::Closed(SUB_RESET as u64).into();
    assert!(!l.sub_reset(7,&reset),"never excuse a reset on tick");
    for (n,code) in [(0,SUB_RESET),(1,SUB_RESET),(1,0x10c),(1,DRAIN_RESET)] {
        let (c,s)=super::super::loopback::endpoints().await;
        let (l,subscriber,_q,log)=client();
        let mut stream=raw::Connection::open_uni(&s).await.unwrap();
        if n>0 {stream.write_all(&[subscribed::diagnostic_prefix()[0]]).await.unwrap();}
        stream.reset(raw::VarInt::from_u32(code)).unwrap();
        let recv=tokio::time::timeout(std::time::Duration::from_secs(2),
            raw::Connection::accept_uni(&c)).await.unwrap().unwrap();
        let id=u64::from(recv.id());
        assert!(l.reserve_reader(0,id));
        let result=l.clone().raw_task(subscriber,id,MediaReader::new(l.clone(),recv)).await;
        assert_eq!(result.is_ok(),code==SUB_RESET,"only a typed SUB cancellation");
        assert_eq!(rows(&log,"sub_reset").len(),usize::from(code==SUB_RESET));
        assert_eq!(rows(&log,"input_span").last().unwrap()["reset_code"],code);
        assert_eq!(l.balances(),[0;3]);
    }
}

#[tokio::test]
async fn four_session_setup(){
    tokio::time::timeout(std::time::Duration::from_secs(18),async{
        for (profile,pressure) in [
            (Some(Profile::Sub(Start::LargestObject)),false),
            (Some(Profile::Persistent),false),(None,false),(None,true)
        ] {
            time(T-1);
            let log=Rows::default();
            let observe=||{
                let sink=log.clone();
                Observer::new(5,||NOW.get(),Arc::new(move|row|sink.lock().unwrap().push(row)))
            };
            let observer=observe();
            let mut endpoints=vec![];
            let mut io=vec![];
            let mut tracks=vec![];
            let mut publications=vec![];
            let mut namespace=None;
            for viewer in [None,Some(0),Some(1),Some(2)]{
                if pressure && viewer!=Some(0){continue;}
                let (c,s)=super::super::loopback::endpoints().await;
                let client=observe().link(false,viewer,c.remote_address(),D).unwrap();
                let relay=observer.link(true,viewer,s.remote_address(),D).unwrap();
                if let Some(profile)=profile{
                    client.configure_i2(profile).unwrap();
                    relay.configure_i2(profile).unwrap();
                }
                let (a,b)=tokio::join!(client.establish(c),relay.establish(s));
                let (cs,mut cp,mut cr)=a.unwrap();
                let (rs,mut rp,mut rr)=b.unwrap();
                io.push(tokio::spawn(cs.run()));
                io.push(tokio::spawn(rs.run()));
                let (sender,receiver)=if viewer.is_none(){
                    let handle=cp.publish_namespace_open(client.namespace(false)).unwrap();
                    let mut remote=rr.published_namespace().await.unwrap();
                    remote.ok().unwrap();
                    handle.ok().await.unwrap();
                    namespace=Some((handle,remote));
                    (&mut cp,&mut rr)
                }else{(&mut rp,&mut cr)};
                let dynamic=client.dynamic().is_some();
                for tier in 0..=if dynamic{0}else{32}{
                    let track=Track::new(client.namespace(false),wire::media_name(tier));
                    let (writer,rx)=track.clone().produce();
                    let (tx,reader)=track.produce();
                    let accept=async{
                        let mut h=if viewer.is_none() {
                            namespace.as_ref().unwrap().0.subscribed().await.unwrap().unwrap()
                        }else{sender.subscribed().await.unwrap()};
                        h.accept(&reader).await.unwrap();
                        h
                    };
                    let (subscription,h)=tokio::join!(receiver.subscribe_open(writer),accept);
                    tracks.push((subscription.unwrap(),h,rx,tx,reader));
                }
                let mut prebind=vec![];
                if dynamic{
                    prebind=cr.sub_decision(0,15,None).unwrap().desired;
                    client.sub_setup_ready().await.unwrap();
                }
                if let Some(v)=viewer{
                    let (tx,reader)=Track::new(client.namespace(true),format!("view.v{v}")).produce();
                    let accept=async{relay.accept_reports(rr.publish_received().await.unwrap()).unwrap()};
                    let (pub_handle,(h,r))=tokio::join!(client.publish_reports(&mut cp,reader),accept);
                    publications.push((pub_handle.unwrap(),h,r,tx));
                }
                for l in [client,relay] {
                    if profile.is_some(){l.i2_readback(&prebind).unwrap();}
                    let grants=raw::Connection::stats(l.native().unwrap()).a6;
                    assert_eq!(grants[..4],[16384;4]);
                    assert!(l.live());
                    endpoints.push(l);
                }
            }
            let reads=rows(&log,"sub_readback");
            assert_eq!(reads.len(),if profile.is_some(){8}else{0});
            assert!(reads.iter().all(|r|r["valid"]==true && r["grants"]==json!(vec![16384;4])));
            let count:usize=reads.iter().filter(|r|r["relay"]==true).map(|r|
                ["namespace","publish","media"].iter().map(|k|r[*k].as_array().unwrap().len()).sum::<usize>()).sum();
            let slow=matches!(profile,Some(Profile::Sub(_)));
            let total=if pressure{34}else if slow{112}else{136};
            if profile.is_some(){assert_eq!(count,total);}
            let limits=rows(&log,"limits");
            assert_eq!(limits.len(),if pressure{2}else{8});
            let max=if profile.is_some(){8192}else{100};
            assert!(limits.iter().all(|r|r["local"]==max && r["peer_limit"]==max));
            let bindings=rows(&log,"bind");
            assert_eq!(bindings.len(),2*(total-usize::from(!pressure)));
            let decoded=rows(&log,"control").into_iter().filter(|r|r["stage"]=="decoded").collect::<Vec<_>>();
            assert_eq!(decoded.iter().filter(|r|matches!(r["name"].as_str(),
                Some("RequestOk"|"PublishOk"|"SubscribeOk"))).count(),total);
            assert_eq!(publications.iter().map(|(h,_,_,_)|h.id).collect::<Vec<_>>(),
                if pressure{vec![66]}else{vec![if slow{18}else{66},66,66]});
            assert_eq!(tracks.len(),if pressure{33}else if slow{100}else{132});
            assert_eq!(namespace.is_some(),!pressure);
            time(D+1);
            for l in &endpoints{
                l.owners_done();
                if !l.relay {raw::Connection::close(l.native().unwrap(),0u32.into(),b"unit");}
            }
            for result in futures::future::join_all(io).await {
                let inner=result.unwrap();
                assert!(matches!(inner,Err(SessionError::WebTransport(_))),"explicit shutdown: {inner:?}");
            }
            assert!(endpoints.iter().all(|l|l.tasks.lock().unwrap().control==0));
        }
    }).await.unwrap();
}

#[test]
fn ordered_snapshot(){
    time(T);
    let (l,mut v,_q,_log)=client();
    let a=l.i2_ordered(Ok).unwrap();
    v.sub_decision(0,15,None).unwrap();
    let b=l.i2_ordered(Ok).unwrap();
    assert_eq!((a.at_us,b.at_us),(T,T));
    assert_eq!(b.seq,a.seq+18,"target, eight allocations and eight adds share the same order");
    time(T-1);
    assert!(l.i2_ordered(Ok).is_err());
}

#[test]
fn full_copy_bound(){
    // Adversarial store ceiling, even if *all* names are installed. No
    // viewer policy, traffic or data-set inputs participate in this test.
    const MAX:usize=11816;
    let stats=Arc::new(Mutex::new((0,0,0,0)));
    let seen=stats.clone();
    let link=Observer::new(5,||NOW.get(),Arc::new(move|e|{
        if e["kind"]=="sub_charge" {
            let mut s=seen.lock().unwrap();
            if e["action"]=="acquire"{s.0+=1;}else{s.1+=1;}
            s.2=s.2.max(e["jobs"].as_u64().unwrap() as usize);
            s.3=e["total"].as_u64().unwrap() as usize;
        }
    })).link(true,Some(0),"127.0.0.1:47802".parse().unwrap(),D).unwrap();
    link.configure_i2(Profile::Sub(Start::LargestObject)).unwrap();
    let table=|n:usize,size|Arc::new((0..n).map(|i|((i/32,(i%32+1) as u8),size)).collect());
    assert!(link.install_catalogue(table(MAX+1,33)).is_err());
    assert!(link.install_catalogue(table(MAX,262144)).is_err());
    link.install_catalogue(table(MAX,33)).unwrap();
    time(T);
    for t in 1..=32 {add(&link,18+2*t as u64,t,0);}
    for n in 0..MAX {
        let (i,t)=(n/32,(n%32+1) as u8);
        time(g(T,i)+1);
        if t==1{join(&link,i);}
        visible(&link,i,t);
        complete(&link,i,t);
    }
    assert_eq!(*stats.lock().unwrap(),(MAX,0,MAX,33*MAX));
    for t in 1..=32 {
        link.remove_sub(18+2*t as u64).unwrap();
        add(&link,82+2*t as u64,t,0);
    }
    assert_eq!(*stats.lock().unwrap(),(MAX,MAX,MAX,0));
    assert!(link.next_work().unwrap().is_none());
    assert_eq!(link.meter.lock().unwrap().pending(&[]).unwrap()[0][0],0);
}

#[test]
fn prejoin_capacity(){
    for (size,refs) in [(33,160),(262144,8)]{
        time(T);
        let log=Rows::default();
        let sink=log.clone();
        let link=Observer::new(5,||NOW.get(),Arc::new(move|e|sink.lock().unwrap().push(e)))
            .link(true,Some(0),"127.0.0.1:47802".parse().unwrap(),D).unwrap();
        link.configure_i2(Profile::Sub(Start::LargestObject)).unwrap();
        link.install_catalogue(Arc::new((0..=refs).map(|n|((n/32,(n%32+1) as u8),size)).collect())).unwrap();
        for t in 1..=32{add(&link,18+2*t as u64,t,0);}
        for n in 0..refs {
            let (i,t)=(n/32,(n%32+1) as u8);
            time(g(T,i)+1);
            visible(&link,i,t);
            let body=wire::Media{t0:T,tier:t,index:i,length:size}.encode(g(T,i)).unwrap();
            link.sub_publish((i,t),Publish::Complete(body)).unwrap();
            link.sub_publish((i,t),Publish::Validated).unwrap();
        }
        let held=rows(&log,"sub_wait");
        assert_eq!(held.len(),refs);
        assert_eq!(held.last().unwrap()["bytes"],refs*size);
        assert!(rows(&log,"sub_charge").is_empty());
        if refs==8 {
            visible(&link,0,9);
            let body=wire::Media{t0:T,tier:9,index:0,length:size}.encode(T).unwrap();
            link.sub_publish((0,9),Publish::Complete(body)).unwrap();
            assert!(link.sub_publish((0,9),Publish::Validated).is_err());
        }else{
            time(T+150_000);
            join(&link,0);
            assert_eq!(rows(&log,"sub_admission").len(),32);
            assert_eq!(rows(&log,"sub_wait").iter().filter(|e|e["action"]=="activated").count(),32);
            time(g(T,1)+150_001);
            let cut=link.i2_ordered(Ok).unwrap();
            let expired=rows(&log,"sub_wait");
            assert_eq!(expired.last().unwrap()["refs"],96,"release on first post-J advance");
            assert_eq!(expired.last().unwrap()["order"]["seq"],cut.seq);
            join(&link,1);
            assert_eq!(rows(&log,"sub_wait").iter().filter(|e|e["action"]=="expired").count(),32);
            assert_eq!(rows(&log,"sub_admission").len(),32);
        }
        link.sub_stop("cancel").unwrap();
        let released=rows(&log,"sub_wait");
        assert_eq!(released.last().unwrap()["bytes"],0);
        assert_eq!(released.len(),2*refs);
    }
}

include!("fix.rs");
include!("transport_tests.rs");

#[path="meters.rs"] pub(in crate::session::wiring) mod meters;

#[test]
fn preprefix_candidate(){
    for (life_b,relay,v,code,cursor,expected) in [
        (true,false,1,0x10c,0,true),
        (false,false,1,0x10c,0,false),
        (true,true,1,0x10c,0,false),
        (true,false,0,0x10c,0,false),
        (true,false,2,0x10c,0,false),
        (true,false,1,0x10c,1,false),
        (true,false,1,0x10d,0,false),
        (true,false,1,0x10e,0,false),
    ] {
        let l=Observer::new(5,||NOW.get(),Arc::new(|_|{}))
            .link(relay,Some(v),"127.0.0.1:1".parse().unwrap(),D).unwrap();
        l.configure_i2(Profile::Persistent).unwrap();
        l.i2.get().unwrap().life_b.store(life_b,Ordering::Release);
        l.raw_progress(7,cursor);
        let err=SessionError::Serve(serve::ServeError::Closed(code));
        assert_eq!(l.pending_v1_reset(7,&err),expected,"pre-prefix cancellation scope");
    }
}

#[test]
fn endpoint_control_pools(){
    let make=|relay|Observer::new(5,||T,Arc::new(|_|{}))
        .link(relay,None,"127.0.0.1:9000".parse().unwrap(),D).unwrap();
    let plain=make(false);
    let held=(0..256usize).map(|_|plain.task_permit("owner").unwrap()).collect::<Vec<_>>();
    assert!(matches!(plain.task_permit("over"),Err(SessionError::TooManyRequests)));
    let serial=plain.tasks.lock().unwrap().serial;
    assert_eq!(serial,256);
    drop(held);

    let a=make(true);
    let b=make(false);
    let other=a.observer.link(true,Some(1),"127.0.0.1:9001".parse().unwrap(),D).unwrap();
    let mut all=Vec::new();
    for link in [&a,&b,&other]{
        link.configure_i2(Profile::Persistent).unwrap();
        all.extend((1..1024).map(|_|link.task_permit("owner").unwrap()));
        let start=std::sync::Barrier::new(2);
        let winners=std::thread::scope(|scope|{
            let race=|work|{start.wait();link.task_permit(work)};
            let visual=scope.spawn(move ||race("visual"));
            let monitor=race("monitor");
            [visual.join().unwrap(),monitor]
        });
        assert_eq!(winners.iter().filter(|r|matches!(r,Err(SessionError::TooManyRequests))).count(),1);
        all.extend(winners.into_iter().flatten());
        let serial=link.tasks.lock().unwrap().serial;
        assert_eq!(serial,1024);
    }
    for link in [&a,&b,&other]{
        assert!(matches!(link.task_permit("competing"),Err(SessionError::TooManyRequests)));
        let control=link.tasks.lock().unwrap().control;
        assert_eq!(control,1024);
    }
    drop(all);
    assert_eq!(a.tasks.lock().unwrap().control,0);
    assert_eq!(a.task_permit("reuse").unwrap().id,1025);
}
