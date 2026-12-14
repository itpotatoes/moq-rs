use super::*;
use crate::{coding::{Decode,ReasonPhrase},i1::{wire::*,g,Report,Viewer}};
use bytes::BytesMut;
use futures::FutureExt;
use std::sync::atomic::{AtomicU64,Ordering};
const RUN:u64=0x0102030405060708;
const T:u64=1000000;
fn link()->Arc<Link>{
    Observer::new(RUN,||16000000,Arc::new(|_|{})).link(true,Some(0),"127.0.0.1:47802".parse().unwrap(),18000000).unwrap()
}
pub(super) fn record(v:u8,j:usize)->Report{
    let sample_us=g(T,j);
    Report{j,viewer:v,run:RUN,sample_us,mask:32771,generation_us:sample_us+1,read_us:16000000}
}
pub(super) fn publish(v:u8)->message::Publish{
    let mut params=KeyValuePairs::default();params.set_forward(true);
    message::Publish{id:66,track_alias:66,track_namespace:namespace(RUN,true),track_name:format!("view.v{v}").into(),params,track_extensions:Default::default()}
}
fn done(id:u64,n:u64)->message::PublishDone{
    message::PublishDone{id,stream_count:n,status_code:2,reason:ReasonPhrase("done".into())}
}
pub(super) fn incoming(l:&Arc<Link>)->(Subscriber,Queue<Message>){
    let ids=RequestId::new(1,100,100,0);
    ids.attach(l.clone()).unwrap();
    let (tx,rx)=Queue::default().split();
    (Subscriber::new(tx,None,ids,PendingRequests::default()),rx)
}
fn wire_report(v:u8,mutate:bool)->Reader{
    let mut buf=BytesMut::new();
    for i in 0..420{
        let mut frame=output::framing(66,0,0,32,i==0).unwrap();
        if mutate && i==3{frame[0]=1;}
        buf.extend_from_slice(&frame);
        buf.extend_from_slice(&record(v,i).encode());
    }
    Reader::fixture(buf)
}
#[tokio::test]
async fn dual_role_same_alias_and_raw_id_done_before_during_after(){
    let rows=Arc::new(Mutex::new(Vec::new())); let sink=rows.clone();
    let observer=Observer::new(RUN,||16000000,Arc::new(move|r|sink.lock().unwrap().push(r)));
    let mut all=Vec::new();
    for v in 0..3{
        let link=observer.link(true,Some(v),format!("127.0.0.1:{}",47802+v as u16).parse().unwrap(),18000000).unwrap();
        let (mut s,mut q)=incoming(&link);
        link.bind(0,&Arc::new(Track::new(namespace(RUN,false),"tick")),false,false).unwrap();
        let mut encoded=Vec::new();Message::Publish(publish(v)).encode(&mut encoded).unwrap();
        let msg=Message::decode(&mut &encoded[..]).unwrap();
        link.check(&msg,true).unwrap();
        s.recv_message(msg.try_into().unwrap()).unwrap();
        let (h,r)=link.accept_reports(s.publish_received().await.unwrap()).unwrap();
        assert!(matches!(q.pop().await,Some(Message::PublishOk(_))));
        all.push((link,s,r,h,q,v));
    }
    futures::future::join_all(all.into_iter().map(|(l,mut s,r,_h,_q,v)|async move{
        let viewer=Viewer::new(RUN,v,T,vec![65535;420]).unwrap();
        if v==0{s.recv_message(done(66,1).into()).unwrap();}
        let recv=s.clone().recv_stream(wire_report(v,false));
        if v==1 {
            let send_done=async{
                while l.completion.lock().unwrap().len()<419{tokio::task::yield_now().await;}
                assert_eq!(l.completion.lock().unwrap().len(),419);
                s.recv_message(done(66,1).into()).unwrap();
            };
            let (a,_)=tokio::join!(biased;recv,send_done);a.unwrap();
        }else{recv.await.unwrap();}
        if v==2{s.recv_message(done(66,1).into()).unwrap();}
        assert!(s.i1_retire(66).is_err());
        assert_eq!(l.drain_reports(r,T,420,Some(&viewer)).await.unwrap(),420);
        viewer.with(|state|{
            for j in [0,1,3,419]{assert_eq!(state.commits()[j].unwrap().record.encode(),record(v,j).encode());} Ok(())
        }).unwrap();
        s.i1_retire(66).unwrap();
        assert!(s.i1_retire(66).is_err());
        assert!(s.recv_message(done(66,1).into()).is_err());
    })).await;
    let rows=rows.lock().unwrap();
    let ids=rows.iter().filter(|e|e["kind"]=="lookup" && e["stream"]==6 && e["alias"]==66)
        .map(|e|e["session"].as_u64().unwrap()).collect::<BTreeSet<_>>();
    assert_eq!(ids.len(),3);
    assert_eq!(rows.iter().filter(|e|e["kind"]=="report").count(),1260);
}
#[tokio::test]
async fn pressure_commit_without_selector(){
    let rows=Arc::new(Mutex::new(Vec::new()));let sink=rows.clone();
    let l=Observer::new(RUN,||16000000,Arc::new(move|r|sink.lock().unwrap().push(r)))
        .link(true,Some(0),"127.0.0.1:47802".parse().unwrap(),18000000).unwrap();
    let (mut s,mut q)=incoming(&l);
    s.recv_message(publish(0).into()).unwrap();
    let (_h,r)=l.accept_reports(s.publish_received().await.unwrap()).unwrap();
    q.pop().await.unwrap();
    let mut buf=BytesMut::new();
    for j in 0..120{
        buf.extend_from_slice(&output::framing(66,0,0,32,j==0).unwrap());
        buf.extend_from_slice(&record(0,j).encode());
    }
    s.clone().recv_stream(Reader::fixture(buf)).await.unwrap();
    s.recv_message(done(66,1).into()).unwrap();
    assert_eq!(l.pressure_reports(r,T,120).await.unwrap(),120,"pressure drained");
    s.i1_retire(66).unwrap();
    let events=rows.lock().unwrap().clone();
    assert_eq!(events.iter().filter(|r|r["kind"]=="report" && r["commit"]["record"]==r["record"]
                && r["commit"]["commit_us"]==16000000).count(),120);
}

#[tokio::test]
async fn invalid_report_route_wire_delta_and_alias(){
    let l=link();let(mut s,mut q)=incoming(&l);
    assert!(l.check(&publish(1).into(),true).is_err());
    assert!(l.check(&publish(0).into(),false).is_err());
    let mut msg=publish(0);msg.track_alias=2;assert!(l.check(&msg.into(),true).is_err());
    s.recv_message(publish(0).into()).unwrap();
    let (_h,r)=l.accept_reports(s.publish_received().await.unwrap()).unwrap();
    q.pop().await.unwrap();
    assert!(l.lookup(66,7,&r.info,0).is_err());
    assert!(l.lookup(66,6,&Arc::new((*r.info).clone()),0).is_err());
    let e=s.clone().recv_stream(wire_report(0,true)).await.unwrap_err();
    assert!(matches!(e,SessionError::ProtocolViolation(_)));
    assert_eq!(l.completion.lock().unwrap().len(),3);
    assert!(s.recv_message(done(66,0).into()).is_err());
}
#[tokio::test]
async fn handle_drop_fence_and_done_audit(){
    static NOW:AtomicU64=AtomicU64::new(0);
    let l=Observer::new(RUN,||NOW.load(Ordering::SeqCst),Arc::new(|_|{}))
        .link(false,Some(1),"127.0.0.1:47800".parse().unwrap(),100).unwrap();
    let (tx,mut q)=Queue::default().split();
    let ids=RequestId::new(0,100,100,1);ids.attach(l.clone()).unwrap();
    let mut s=Subscriber::new(tx,None,ids,PendingRequests::default());
    let (w,r)=Track::new(namespace(RUN,false),"tick").produce();
    let mut open=s.clone();
    let drive=async{
        assert!(matches!(q.pop().await,Some(Message::Subscribe(_))));
        s.recv_message(message::SubscribeOk{id:0,track_alias:0,params:Default::default(),track_extensions:Default::default()}.into()).unwrap();
    };
    let (h,_)=tokio::join!(open.subscribe_open(w),drive);
    l.lookup(0,7,&r.info,0).unwrap();
    drop(h.unwrap());
    assert!(l.rx.lock().unwrap()[&0].life.cancelled);
    assert!(matches!(q.pop().await,Some(Message::Unsubscribe(_))));
    drop(StreamGuard(s.clone(),0,7));
    s.recv_message(done(0,1).into()).unwrap();
    assert!(s.i1_retire(0).is_err());
    NOW.store(100,Ordering::SeqCst);assert!(s.i1_fence().is_err());
    assert!(r.mode().now_or_never().is_none());
    NOW.store(101,Ordering::SeqCst);s.i1_fence().unwrap();
    assert!(r.mode().await.is_err());
    assert!(s.i1_retire(0).is_err());
    l.drained(0).unwrap();
    s.i1_retire(0).unwrap();
    assert!(l.rx.lock().unwrap()[&0].life.retired);
}
#[test]
fn competing_producers_and_budget(){
    let ordinary=RequestId::new(0,100,100,1);
    let (mut sender,receiver)=Queue::default().split();
    drop(receiver);
    assert!(ordinary.dispatch().unwrap().is_none());
    ordinary.enqueue(&mut sender,message::RequestOk{id:0,params:Default::default()}.into()).unwrap();
    assert!(!ordinary.failed());
    let ids=RequestId::new(0,100,100,1).strict_fixture();
    let (tx,mut rx)=Queue::default().split();
    std::thread::scope(|scope|{
        for _ in 0..2{
            let ids=ids.clone();let mut q=tx.clone();
            scope.spawn(move||for _ in 0..17{
                let _guard=ids.dispatch().unwrap();
                let id=ids.issue(&mut q).unwrap();
                std::thread::yield_now();
                ids.enqueue(&mut q,message::RequestOk{id,params:Default::default()}.into()).unwrap();
            });
        }
    });
    let peer=RequestId::new(1,100,100,0);
    for id in (0..=66).step_by(2){
        let Message::RequestOk(m)=rx.pop().now_or_never().unwrap().unwrap() else{panic!()};
        assert_eq!(id,m.id);peer.validate_incoming(m.id).unwrap();
    }
    assert!(peer.validate_incoming(70).is_err());
    for closed in [false,true] {
        let rid=RequestId::new(0,66,100,1).strict_fixture();
        let (mut tx,rx)=Queue::default().split();
        let mut rx=Some(rx);
        for i in 0..33{assert_eq!(rid.issue(&mut tx).unwrap(),2*i);}
        if closed{drop(rx.take());}
        let err=rid.issue(&mut tx).unwrap_err();
        assert_eq!(rid.failed(),closed);
        if let Some(mut q)=rx{
            assert!(matches!(err,SessionError::TooManyRequests));
            assert!(rid.issue(&mut tx).is_err());
            assert!(matches!(q.pop().now_or_never(),Some(Some(Message::RequestsBlocked(_)))));
            assert!(q.pop().now_or_never().is_none());
        }else{assert!(matches!(err,SessionError::Internal));}
    }
    assert_eq!(RequestId::new(1,100,100,0).issue(&mut Queue::default()).unwrap(),1);
    assert!(CONTROL_STREAM_PRIORITY>DataPriorityMapping::MoqtV2.to_quinn(0));
}
#[tokio::test]
async fn done_failure_survives_cleanup_and_dequeue_is_not_encode(){
    let l=link();
    let ids=RequestId::new(1,100,100,0);ids.attach(l.clone()).unwrap();
    l.opened(2,7,4).unwrap();assert!(l.opened(2,7,5).is_err());
    let n=l.finish_binding(2);assert_eq!(n,1);
    let (mut tx,rx)=Queue::default().split();drop(rx);
    assert!(ids.enqueue(&mut tx,done(2,n).into()).is_err());
    assert_eq!(l.finish_binding(2),1);assert!(!l.live());
    let (mut tx,mut rx)=Queue::default().split();
    let wait=tx.push_notified(Message::PublishDone(done(2,1))).unwrap();
    let msg=rx.pop().await.unwrap();
    wait.await.unwrap();
    let other=link();other.encoded(&msg,false);assert!(!other.live());
}
#[test]
fn all_wire_fixture_bytes_and_mutations(){
    let path="/home/yjlee/바탕화면/Skew/analysis_workspace/20261212_mv_bed/realstack_plan/I1/fixtures_v2_1/wire.json";
    let f:Value=serde_json::from_slice(&std::fs::read(path).unwrap()).unwrap();
    let hex=|b:&[u8]|b.iter().map(|x|format!("{x:02x}")).collect::<String>();
    let media=[Media{tier:1,index:0,length:10071,t0:T}, Media{tier:0,index:3,length:210,t0:T}];
    for (i,m) in media.iter().enumerate(){
        let row=&f["media"][i];let b=m.encode(m.scheduled()).unwrap();
        assert_eq!(b.len(),row["app_B"].as_u64().unwrap() as usize);
        assert_eq!(hex(&b[..32]),row["header_le_hex"].as_str().unwrap().replace(' ',""));
        assert!(b[32..].iter().all(|x|hex(&[*x])==row["repeated_octet_hex"]));
        m.validate(i as u64*3,i as u64*3,&b,16000000).unwrap();
    }
    let b=record(0,3).encode();assert_eq!(hex(&b),f["report"]["record_le_hex"].as_str().unwrap().replace(' ',""));
    for mutation in f["reject_report_mutations"].as_array().unwrap(){
        let mut b=b;let mut wire=3;let mut peer=0;let n=mutation["value"].as_u64().unwrap_or(0);
        let mut len=32;
        match mutation["field"].as_str().unwrap(){
            "length_B"=>len=n as usize,"version"=>b[0]=n as u8,"viewer"=>b[1]=n as u8,"mask_u16"=>b[2..4].copy_from_slice(&(n as u16).to_le_bytes()),
            "object"=>wire=n,"run"=>b[8]^=1,"sample_us"=>b[16..24].copy_from_slice(&n.to_le_bytes()),
            "generation_us"=>b[24..].copy_from_slice(&n.to_le_bytes()),"peer"=>peer=1,_=>panic!()
        }
        let mut stream=Reports::new(RUN,0,T,420).unwrap();
        for i in 0..3{stream.receive(0,i,i,&record(0,i as usize).encode(),1110000).unwrap();}
        assert_eq!(stream.receive(peer,wire,3,&b[..len],1110000).unwrap_err(),mutation["reason"]);
        stream.receive(0,3,3,&record(0,3).encode(),1110000).unwrap();
    }
    for mutation in f["reject_encoded_mutations"].as_array().unwrap(){
        let result=match mutation["field"].as_str().unwrap(){
            "wire_delta"=>{
                let mut frame=output::framing(0,0,0,if mutation["base"]=="tick"{210}else{32},false).unwrap();
                frame[0]=1;
                let header=crate::data::SubgroupObjectExt::decode(&mut &frame[..]).unwrap();
                let id=ordinal(Some(2),header.object_id_delta).unwrap();assert_eq!(id,mutation["decoded_id"]);
                check_id(id,3,true)
            }
            field=>{
                let m=media[(field=="event") as usize];let mut bytes=m.encode(m.scheduled()).unwrap().to_vec();
                if field=="event"{bytes[16..20].fill(0)}else{bytes[32]=13}
                let id=if m.tier==0{3}else{0};
                m.validate(id,id,&bytes,16000000).map(|_|())
            }
        };
        assert_eq!(result.unwrap_err(),mutation["reason"]);
    }
}

#[test]
fn exact_four_connection_request_inventory_and_immutable_roles(){
    let mut counts=[0usize;3];
    for v in [None,Some(0),Some(1),Some(2)]{
        let l=Observer::new(RUN,||0,Arc::new(|_|{})).link(true,v,"127.0.0.1:47801".parse().unwrap(),100).unwrap();
        let client=RequestId::new(0,100,100,1);
        let server=RequestId::new(1,100,100,0);
        let mut q=Queue::default();
        if v.is_none(){
            let id=client.issue(&mut q).unwrap();server.validate_incoming(id).unwrap();
            l.check(&message::PublishNamespace{id,track_namespace:namespace(RUN,false),params:Default::default()}.into(),true).unwrap();
            counts[0]+=1;
        }
        for t in 0..33{
            let (send,recv)=if v.is_some(){(&client,&server)}else{(&server,&client)};
            let id=send.issue(&mut q).unwrap();recv.validate_incoming(id).unwrap();
            let mut params=KeyValuePairs::default();params.set_forward(true);
            let mut req=message::Subscribe{id,track_namespace:namespace(RUN,false),track_name:media_name(t).into(),params};
            l.check(&req.clone().into(),v.is_some()).unwrap();
            req.params.set_forward(false);
            assert!(l.check(&req.into(),v.is_some()).is_err());
            counts[1]+=1;
        }
        if let Some(v)=v{
            let id=client.issue(&mut q).unwrap();assert_eq!(id,66);server.validate_incoming(id).unwrap();
            l.check(&publish(v).into(),true).unwrap();counts[2]+=1;
        }
    }
    assert_eq!(counts,[1,132,3]);
}

use crate::i1::fanout::{Relay,Owner};

#[tokio::test]
async fn namespace_leases_partial_latches_and_sparse_resume(){
    static TIME:AtomicU64=AtomicU64::new(T);
    fn now()->u64{TIME.load(Ordering::SeqCst)}
    let rows=Arc::new(Mutex::new(Vec::new()));let events=rows.clone();
    let obs=Observer::new(RUN,now,Arc::new(move|r|events.lock().unwrap().push(r)));
    let l=obs.link(true,None,"127.0.0.1:47801".parse().unwrap(),T+4_000_000).unwrap();
    let (mut sub,mut control)=incoming(&l);
    let mut peer=sub.clone();
    let mut owner=Owner::new(obs.sink.clone(),now);
    let sizes=BTreeMap::from([((3,7),1082),((3,8),1083),((4,7),120),((5,7),120),((6,7),120)]);
    let shared=Arc::new(Mutex::new(Relay::new(RUN,T,30,sizes,now,obs.sink.clone()).unwrap()));
    let (v0,readers)=shared.lock().unwrap().register(0).unwrap();
    let (v1,_)=shared.lock().unwrap().register(1).unwrap();
    peer.recv_message(message::PublishNamespace{id:0,track_namespace:namespace(RUN,false),params:Default::default()}.into()).unwrap();
    let accept=async{
        assert!(matches!(control.pop().await,Some(Message::RequestOk(_))));
        for tier in 0..33{
            let Some(Message::Subscribe(m))=control.pop().await else{panic!()};
            assert_eq!(m.id,2*tier+1);
            peer.recv_message(message::SubscribeOk{id:m.id,track_alias:m.id,params:Default::default(),track_extensions:Default::default()}.into()).unwrap();
        }
    };
    let (ok,_)=tokio::join!(owner.upstream(l.clone(),&mut sub,shared.clone()),accept);ok.unwrap();
    assert!(owner.upstream(l.clone(),&mut sub,shared.clone()).await.is_err());
    peer.recv_message(message::PublishNamespaceDone{id:0}.into()).unwrap();
    tokio::task::yield_now().await;
    assert_eq!(owner.active(),33);
    assert!(!l.live());
    TIME.store(T+2,Ordering::SeqCst);
    let report=Report{mask:(1<<12)|12,read_us:T+2,..record(0,0)};
    v0.with(|s|s.commit(report,now)).unwrap();
    TIME.store(T+100005,Ordering::SeqCst);
    shared.lock().unwrap().wake().unwrap();
    for j in 0..=9{
        let m=Media{tier:0,index:j,length:tick_len(j),t0:T};
        shared.lock().unwrap().receive((j,0),m.encode(m.scheduled()).unwrap(),now(),j as u64,j as u64).unwrap();
    }
    let (tx,r)=Reader::script(6);
    let receive=tokio::spawn(peer.clone().recv_stream(r));
    let (held,h)=Reader::script(10);
    let enh=tokio::spawn(peer.clone().recv_stream(h));
    let mut base=output::framing(15,3,1,1082,true).unwrap();
    let body=Media{tier:7,index:3,length:1082,t0:T}.encode(T+100000).unwrap();
    base.extend_from_slice(&body[..500]);
    let mut incomplete=output::framing(17,3,1,1083,true).unwrap();incomplete.extend_from_slice(&[1;100]);
    held.send(incomplete.into()).await.unwrap();
    tx.send(base.into()).await.unwrap();
    tokio::task::yield_now().await;
    {
        let evidence=rows.lock().unwrap();
        for raw in [6,10]{
            assert!(evidence.iter().any(|e|e["kind"]=="visible"&&e["stream"]==raw));
            assert!(evidence.iter().any(|e|e["kind"]=="payload"&&e["stream"]==raw&&e["remaining"]!=0&&e["bytes"]!=0));
        }
    }
    v0.with(|s|{
        assert_eq!(s.snapshots()[3].winner,Some(0));
        assert!(s.snapshots()[3].layers.contains(&7));
        assert!(s.gate().join(3)?.activation.is_some());
        assert!(s.gate().get((3,7))?.open.is_none());assert_eq!(s.gate().jobs(),0);Ok(())
    }).unwrap();
    tx.send(body.slice(500..)).await.unwrap();drop(tx);
    receive.await.unwrap().unwrap();tokio::task::yield_now().await;
    let TrackReaderMode::Subgroups(mut groups)=readers[7].mode().await.unwrap() else{panic!()};
    let mut group=groups.next().await.unwrap().unwrap();
    assert_eq!(group.group_id,3);
    assert_eq!(group.read_next().await.unwrap().unwrap(),body);
    v0.with(|s|{assert!(s.gate().get((3,7))?.admit.is_some());assert!(s.gate().get((3,8))?.admit.is_none());Ok(())}).unwrap();
    let (late,_)=shared.lock().unwrap().register(2).unwrap();
    late.with(|s|s.wake(now)).unwrap();
    let ptr=|owner:&Viewer|owner.with(|s|Ok(s.gate().data((3,7)).unwrap().as_ptr() as usize)).unwrap();
    assert_eq!(ptr(&v0),ptr(&v1));assert_eq!(ptr(&v0),ptr(&late));
    drop(held);assert!(enh.await.unwrap().is_err());tokio::task::yield_now().await;
    shared.lock().unwrap().cancel(1).unwrap();
    assert!(shared.lock().unwrap().cancel(1).is_err());
    TIME.store(T+200005,Ordering::SeqCst);
    shared.lock().unwrap().wake().unwrap();
    for j in 10..=18{
        let m=Media{tier:0,index:j,length:tick_len(j),t0:T};
        shared.lock().unwrap().receive((j,0),m.encode(m.scheduled()).unwrap(),now(),j as u64,j as u64).unwrap();
    }
    for (raw,i) in [(14,6),(18,4)]{
        let (tx,r)=Reader::script(raw);
        let mut frame=output::framing(15,i,1,120,true).unwrap();
        let m=Media{tier:7,index:i as usize,length:120,t0:T};
        frame.extend_from_slice(&m.encode(m.scheduled()).unwrap());
        tx.send(frame.into()).await.unwrap();drop(tx);
        peer.clone().recv_stream(r).await.unwrap();
    }
    tokio::task::yield_now().await;
    for i in [6,4]{assert_eq!(groups.next().await.unwrap().unwrap().group_id,i);}
    v1.with(|s|{assert_eq!(s.gate().jobs(),0);assert!(s.gate().get((6,7))?.admit.is_none());Ok(())}).unwrap();
    for v in [0,2]{shared.lock().unwrap().cancel(v).unwrap();}
    assert!(control.pop().now_or_never().is_none());
    let (tx,r)=Reader::script(22);
    let mut frame=output::framing(15,5,1,120,true).unwrap();
    frame.extend_from_slice(&Media{tier:7,index:5,length:120,t0:T}.encode(g(T,5)).unwrap());
    tx.send(frame.into()).await.unwrap();drop(tx);peer.clone().recv_stream(r).await.unwrap();
    for t in 0..33{
        let n=match t{7=>4,8=>1,_=>0};
        peer.recv_message(done(2*t+1,n).into()).unwrap();
    }
    TIME.store(T+4000001,Ordering::SeqCst);
    shared.lock().unwrap().finish().unwrap();
    owner.shutdown(T+6000000).await.unwrap();
    assert!(l.receiver_inventory().is_err());
    for t in 0..33{peer.i1_retire(2*t+1).unwrap();}
    l.receiver_inventory().unwrap();
    for viewer in [&v0,&v1,&late]{
        viewer.with(|s|{assert_eq!(s.gate().jobs(),0);assert_eq!(s.gate().waiting(),(0,0));Ok(())}).unwrap();
    }
    let rows=rows.lock().unwrap();
    assert!(rows.iter().any(|e|e["kind"]=="owner_join" && e["active"]==0 && e["leases"]==0));
    assert!(rows.iter().any(|e|e["cause"]=="namespace closed"));
    assert_eq!(rows.iter().filter(|e|e["kind"]=="lease"&&e["add"]==true).count(),33);
    assert_eq!(rows.iter().filter(|e|e["kind"]=="lease"&&e["add"]==false).count(),33);
    assert!(rows.iter().any(|e|e["kind"]=="validated"&&e["key"]==json!([5,7])));
    assert_eq!(rows.iter().filter(|e|e["kind"]=="retire").count(),33);
    assert!(rows.iter().any(|e|e["kind"]=="receiver_inventory" && e["attested"]==4 && e["reads"]==4));
    for viewer in 0..3{
        for key in [[9,0],[3,7]]{
            assert!(rows.iter().any(|e|e["kind"]=="gate_input" && e["key"]==json!(key) && e["viewer"]==viewer && e["seq"]!=0));
        }
        assert!(rows.iter().any(|e|e["kind"]=="disconnect" && e["viewer"]==viewer && e["seq"]!=0));
    }
    assert_eq!(rows.iter().filter(|e|e["kind"]=="task_end").count(),34);
}
#[tokio::test]
async fn owner_failure_abort_and_join_budget(){
    let rows=Arc::new(Mutex::new(Vec::new()));let sink=rows.clone();
    let mut owner=Owner::new(Arc::new(move|r|sink.lock().unwrap().push(r)),||10);
    let (tx,rx)=tokio::sync::oneshot::channel();
    owner.spawn("second",async move{rx.await}).unwrap();
    owner.spawn("first",async{Err("reset")}).unwrap();
    let lease=owner.spawn("lease",std::future::pending::<std::result::Result<(),&str>>()).unwrap();
    tokio::task::yield_now().await;
    assert_eq!(owner.active(),2);
    lease.abort();
    owner.spawn("later",async move{tx.send(()).map_err(|_|"missing sibling")}).unwrap();
    assert_eq!(owner.shutdown(1000010).await,Err("child failure"));
    let mut stalled=Owner::new(Arc::new(|_|{}),||11);
    stalled.spawn("hung",std::future::pending::<std::result::Result<(),&str>>()).unwrap();
    assert_eq!(stalled.shutdown(11).await,Err("join budget"));
    let r=rows.lock().unwrap();
    assert_eq!(r.iter().filter(|e|e["result"]=="completed").count(),2);
    assert_eq!(r.iter().filter(|e|e["result"]=="aborted").count(),1);
    assert!(r.iter().any(|e|e["result"]=="reset"));
}

#[test]
fn fixture_lifetimes_through_producer_close(){
    let f:Value=serde_json::from_slice(&std::fs::read("/home/yjlee/바탕화면/Skew/analysis_workspace/20261212_mv_bed/realstack_plan/I1/fixtures_v2_1/replay.json").unwrap()).unwrap();
    let cases=f["terminal_cases"].as_array().unwrap();assert_eq!(cases.len(),17);
    for case in cases{
        let mut life=Lifetime::default();
        let mut fence=false;
        let mut fault=None;
        let mut valid=0;
        let mut outcome=false;
        let mut sender=BTreeSet::new();
        for token in case["events"].as_array().unwrap(){
            let token=token.as_str().unwrap();
            let (op,arg)=token.split_once('(').unwrap_or((token,"0"));
            let arg=arg.trim_end_matches(')');
            let n=arg.split("..").next().unwrap().parse().unwrap();
            let result=match op{
                "stream"|"forward"|"partial"|"read_at_D"=>{
                    if op=="forward"{valid+=1;}
                    sender.insert(n);life.begin(n)
                }
                "raw"=>{sender.insert(n);Ok(())}
                "validate"=>{valid+=1;Ok(())}
                "report"=>{
                    assert_eq!(valid,n);valid=arg.split_once("..").unwrap().1.parse::<u64>().unwrap()+1;Ok(())
                }
                "fin"=>life.settle(n),
                "reset"=>{outcome=true;if life.ids.contains(&n){life.settle(n)}else{Ok(())}}
                "done"=>life.end(n,2),
                "D"=>{outcome=true;fence=true;Ok(())}
                "unsubscribe"=>{life.cancelled=true;outcome=true;Ok(())}
                "last_viewer_cancel"=>{outcome=true;Ok(())}
                "close"=>{
                    if life.cancelled && !fence{assert!(!life.can_close(false));fence=true;}
                    life.close(fence)
                }
                "join"=>life.join(),
                "retire"=>life.retire(),
                "mode_done"=>{assert!(life.closed);Ok(())}
                "suppress"|"lookup_failed"|"task_ok"=>Ok(()),
                _=>panic!("{token}")
            };
            if let Err(e)=result{fault.get_or_insert(match e{
                SessionError::Duplicate=>"duplicate_done".into(),
                SessionError::ProtocolViolation(s)=>s,
                _=>e.to_string()
            });}
        }
        if life.done.is_some_and(|(n,_)|n!=sender.len() as u64){fault.get_or_insert("stream_count".into());}
        assert_eq!(valid,case["validated"]);
        assert_eq!(case["expected"],if fault.is_some(){"FAULT"}else if outcome{"OUTCOME"}else{"CLEAN"});
        if let Some(required)=case.get("required_flag"){assert_eq!(fault.unwrap(),*required);}
    }
}

#[tokio::test]
async fn review_short_clean_report_stream() {
    let rows=Arc::new(Mutex::new(Vec::new()));
    let sink=rows.clone();
    let l=Observer::new(RUN,||16000000,Arc::new(move|r|sink.lock().unwrap().push(r)))
        .link(true,Some(0),"127.0.0.1:47802".parse().unwrap(),18000000).unwrap();
    let(mut s,mut q)=incoming(&l);
    s.recv_message(publish(0).into()).unwrap();
    let (_h,r)=l.accept_reports(s.publish_received().await.unwrap()).unwrap();
    q.pop().await.unwrap();
    let mut data=output::framing(66,0,0,32,true).unwrap();
    let framing=data.len();
    data.extend_from_slice(&record(0,0).encode()[..9]);
    let (tx,mut reader)=Reader::script(6);
    reader.observe(l.clone());
    tx.send(data.into()).await.unwrap();
    tx.send(record(0,0).encode()[9..].to_vec().into()).await.unwrap();
    drop(tx);
    s.clone().recv_stream(reader).await.unwrap();
    s.recv_message(done(66,1).into()).unwrap();
    let result=l.drain_reports(r,T,420,None).await;
    let retire=s.i1_retire(66);
    let rows=rows.lock().unwrap();
    let counted=rows.iter().filter(|r|r["kind"]=="input_span").map(|r|r["read"].as_u64().unwrap_or(0)).sum::<u64>();
    let limits=rows.iter().find(|r|r["kind"]=="limits").unwrap();
    assert_eq!((result.is_err(),retire.is_err(),counted,limits["peer_limit"].as_u64()),(true,true,(framing+32) as u64,Some(100)));
}
#[test]
fn review_quinn_grid() {
    let mut checked=0;
    for sent in 0..=16u64 {
        for trim in 0..=sent {
            for lo in 0..=18u64 {
                for hi in lo..=18u64 {
                    let retries=[(0,8.min(sent)),(3.min(sent),10.min(sent)),(12.min(sent),sent)];
                    let acks=[(1.min(sent),4.min(sent)),(6.min(sent),7.min(sent)),(14.min(sent),15.min(sent))];
                    let rr:Vec<_>=retries.iter().copied().filter(|(a,b)|a<b).collect();
                    let aa:Vec<_>=acks.iter().copied().filter(|(a,b)|a<b).collect();
                    let (_,obs)=raw::ConnectionStats::i1_probe(&[],16,sent,trim,&rr,&aa,(lo,hi));
                    let mut want=(0,0);
                    for i in lo..hi.min(16) {
                        if i>=sent{want.0+=1;}
                        else if i>=trim && rr.iter().any(|&(a,b)|a<=i && i<b)
                            && !aa.iter().any(|&(a,b)|a<=i && i<b){want.1+=1;}
                    }
                    assert_eq!(obs,want);
                    checked+=1;
                }
            }
        }
    }
    println!("R4 detached SendBuffer range comparisons {checked}");
}
#[tokio::test]
async fn review_owner_propagation() {
    let mut owner=Owner::new(Arc::new(|_|{}),||10);
    owner.spawn("reports",async{Err("bad content")}).unwrap();
    assert!(owner.shutdown(1000010).await.is_err());
}

#[tokio::test]
async fn actual_origin_and_held_validation() {
    let l=link();
    let (mut s,mut q)=incoming(&l);
    s.recv_message(publish(0).into()).unwrap();
    let (_h,_r)=l.accept_reports(s.publish_received().await.unwrap()).unwrap();
    q.pop().await.unwrap();
    // Replace only the binding. The actual PublishReceivedRecv still owns the original writer.
    let mut table=l.rx.lock().unwrap();
    let r=table.get_mut(&66).unwrap();
    r.track=Arc::new((*r.track).clone());
    drop(table);
    assert!(matches!(s.clone().recv_stream(wire_report(0,false)).await,Err(SessionError::RoleViolation)));
    s.recv_message(done(66,0).into()).unwrap();
    assert!(s.i1_retire(66).is_err());
}
#[test]
fn declared_size_before_allocation(){
    let l=link();
    l.install_catalogue(Arc::new(BTreeMap::from([((3,7),1082)]))).unwrap();
    assert!(l.reserve_visual((3,7),262144).is_err());
    assert!(l.reserve_visual((4,7),1082).is_err());
    l.reserve_visual((3,7),1082).unwrap();
    assert!(l.reserve_visual((3,7),1082).is_err());
    assert_eq!(l.declared.lock().unwrap().1,1082);
}
#[test]
fn reserved_seal_on_consumer_failure(){
    use crate::i1::record::Journal;
    let path=std::env::temp_dir().join(format!("i1-record-{}",uuid::Uuid::new_v4()));
    #[derive(Default)]
    struct TestHash;
    impl crate::i1::record::Hash for TestHash {
        fn update(&mut self,_:&[u8]){}
        fn finish(self)->String{"unused".into()}
    }
    let log=Journal::<TestHash>::start(&path,RUN,"relay").unwrap();
    std::fs::create_dir(path.join("00000.i1")).unwrap();
    (log.sink())(json!({"kind":"receipt","at":2}));
    assert!(log.seal(3,json!({}),"closed").is_err());
    let bytes=std::fs::read(path.join("seal")).unwrap();
    std::fs::remove_dir(path.join("00000.i1")).unwrap();
    std::fs::remove_file(path.join("seal")).unwrap();
    std::fs::remove_dir(path).unwrap();
    let seal:Value=serde_json::from_slice(&bytes).unwrap();
    assert_eq!(seal[0]["status"],"failed");
    assert_eq!(seal[0]["attempted"]["receipt"],1);
}

#[tokio::test]
async fn reject_short_status_3() {
    let rows=Arc::new(Mutex::new(Vec::new()));
    let sink=rows.clone();
    let l=Observer::new(RUN,||16000000,Arc::new(move|r|sink.lock().unwrap().push(r)))
        .link(true,Some(0),"127.0.0.1:47802".parse().unwrap(),18000000).unwrap();
    let(mut s,mut q)=incoming(&l);
    s.recv_message(publish(0).into()).unwrap();
    let (_h,r)=l.accept_reports(s.publish_received().await.unwrap()).unwrap();
    q.pop().await.unwrap();
    let mut data=output::framing(66,0,0,32,true).unwrap();
    let framing=data.len();
    data.extend_from_slice(&record(0,0).encode()[..9]);
    let (tx,mut reader)=Reader::script(6);
    reader.observe(l.clone());
    tx.send(data.into()).await.unwrap();
    tx.send(record(0,0).encode()[9..].to_vec().into()).await.unwrap();
    drop(tx);
    s.clone().recv_stream(reader).await.unwrap();
    let mut msg=done(66,1); msg.status_code=3; s.recv_message(msg.into()).unwrap();
    let result=l.drain_reports(r,T,420,None).await;
    let retire=s.i1_retire(66);
    let rows=rows.lock().unwrap();
    let counted=rows.iter().filter(|r|r["kind"]=="input_span").map(|r|r["read"].as_u64().unwrap_or(0)).sum::<u64>();
    let limits=rows.iter().find(|r|r["kind"]=="limits").unwrap();
    assert_eq!((result.is_err(),retire.is_err(),counted,limits["peer_limit"].as_u64()),(true,true,(framing+32) as u64,Some(100)));
}

#[tokio::test]
async fn reject_short_status_5() {
    let rows=Arc::new(Mutex::new(Vec::new()));
    let sink=rows.clone();
    let l=Observer::new(RUN,||16000000,Arc::new(move|r|sink.lock().unwrap().push(r)))
        .link(true,Some(0),"127.0.0.1:47802".parse().unwrap(),18000000).unwrap();
    let(mut s,mut q)=incoming(&l);
    s.recv_message(publish(0).into()).unwrap();
    let (_h,r)=l.accept_reports(s.publish_received().await.unwrap()).unwrap();
    q.pop().await.unwrap();
    let mut data=output::framing(66,0,0,32,true).unwrap();
    let framing=data.len();
    data.extend_from_slice(&record(0,0).encode()[..9]);
    let (tx,mut reader)=Reader::script(6);
    reader.observe(l.clone());
    tx.send(data.into()).await.unwrap();
    tx.send(record(0,0).encode()[9..].to_vec().into()).await.unwrap();
    drop(tx);
    s.clone().recv_stream(reader).await.unwrap();
    let mut msg=done(66,1); msg.status_code=5; s.recv_message(msg.into()).unwrap();
    let result=l.drain_reports(r,T,420,None).await;
    let retire=s.i1_retire(66);
    let rows=rows.lock().unwrap();
    let counted=rows.iter().filter(|r|r["kind"]=="input_span").map(|r|r["read"].as_u64().unwrap_or(0)).sum::<u64>();
    let limits=rows.iter().find(|r|r["kind"]=="limits").unwrap();
    assert_eq!((result.is_err(),retire.is_err(),counted,limits["peer_limit"].as_u64()),(true,true,(framing+32) as u64,Some(100)));
}

#[tokio::test]
async fn reject_short_status_18() {
    let rows=Arc::new(Mutex::new(Vec::new()));
    let sink=rows.clone();
    let l=Observer::new(RUN,||16000000,Arc::new(move|r|sink.lock().unwrap().push(r)))
        .link(true,Some(0),"127.0.0.1:47802".parse().unwrap(),18000000).unwrap();
    let(mut s,mut q)=incoming(&l);
    s.recv_message(publish(0).into()).unwrap();
    let (_h,r)=l.accept_reports(s.publish_received().await.unwrap()).unwrap();
    q.pop().await.unwrap();
    let mut data=output::framing(66,0,0,32,true).unwrap();
    let framing=data.len();
    data.extend_from_slice(&record(0,0).encode()[..9]);
    let (tx,mut reader)=Reader::script(6);
    reader.observe(l.clone());
    tx.send(data.into()).await.unwrap();
    tx.send(record(0,0).encode()[9..].to_vec().into()).await.unwrap();
    drop(tx);
    s.clone().recv_stream(reader).await.unwrap();
    let mut msg=done(66,1); msg.status_code=18; s.recv_message(msg.into()).unwrap();
    let result=l.drain_reports(r,T,420,None).await;
    let retire=s.i1_retire(66);
    let rows=rows.lock().unwrap();
    let counted=rows.iter().filter(|r|r["kind"]=="input_span").map(|r|r["read"].as_u64().unwrap_or(0)).sum::<u64>();
    let limits=rows.iter().find(|r|r["kind"]=="limits").unwrap();
    assert_eq!((result.is_err(),retire.is_err(),counted,limits["peer_limit"].as_u64()),(true,true,(framing+32) as u64,Some(100)));
}

#[test]
fn endpoint_guards(){
    let mut err=None;
    keep_error(&mut err,Err(SessionError::RoleViolation));
    keep_error(&mut err,Err(SessionError::Internal));
    assert!(matches!(err,Some(SessionError::RoleViolation)));
    let l=link();
    assert!(l.treatment("/",None,Some("moqt-16"),"cubic"));
    assert!(!l.treatment("/x",None,Some("moqt-16"),"cubic"));
    assert!(!l.treatment("/",Some("x"),Some("moqt-16"),"cubic"));
    assert!(!l.treatment("/",None,Some("other"),"cubic"));
    assert!(!l.treatment("/",None,Some("moqt-16"),"bbr"));
    assert!(!l.reserve_reader(16384,6));
    assert!(l.reserve_reader(16383,6));
    assert!(!l.reserve_reader(1,6));
    l.finish_binding(2);
    assert!(l.opened(2,3,0).is_err());
    let ids=RequestId::new(1,100,100,0);
    ids.attach(l.clone()).unwrap();
    let (mut q,_rx)=Queue::default().split();
    assert!(ids.enqueue(&mut q,publish(0).into()).is_err() && ids.failed());
    assert!(!l.live());
}
#[tokio::test]
async fn incoming_route_and_completion(){
    let l=link();
    let(mut s,_q)=incoming(&l);
    let mut b=BytesMut::new();
    Message::Publish(publish(1)).encode(&mut b).unwrap();
    let res=Session::run_recv(Reader::fixture(b),None,Some(s.clone()),None,s.request_id.clone(),
                              PendingRequests::default(),l.session).await;
    assert!(matches!(res,Err(SessionError::RoleViolation)) && !l.live());
    let t=Arc::new(Track::new(namespace(RUN,true),"view.v0"));
    l.bind(66,&t,true,true).unwrap();
    l.lookup(66,6,&t,0).unwrap();
    {
        let mut rx=l.rx.lock().unwrap();
        let r=rx.get_mut(&66).unwrap();
        r.life.settle(6).unwrap();
        r.life.close(true).unwrap();
        r.validated=true;
    }
    l.complete(6,0,T);
    assert!(s.i1_retire(66).is_err());
}

#[test]
fn grants_release_and_reset(){
    let (events,ranges)=raw::ConnectionStats::i1_credit_probe();
    assert_eq!(events.iter().map(|e|e[2]).collect::<Vec<_>>(),[3,3,1,4,1,5]);
    assert_eq!(events[5][6],7);
    assert_eq!(events[1][5..7],[2,1]);
    assert_eq!(events[3][3],2);
    assert_eq!(ranges,vec![[2,0,12,0,0],[6,0,12,0,0]]);
}
#[test]
fn host_epoch(){
    let clock=moq_native_ietf::quic::clock_monotonic_us;
    let host=clock();
    let l=Observer::new(1,clock,Arc::new(|_|{})).link(false,None,"127.0.0.1:47801".parse().unwrap(),host+100).unwrap();
    assert!(l.now()>=host);
    println!("I1_CLOCK {}",l.now());
}

#[test]
fn lag_is_offline_only(){
    for delay in 0..=1 {
        let v=Viewer::new(RUN,0,T,vec![0xffff;30]).unwrap();
        let cutoff=g(T,4);
        v.with(|s|{
            for j in 0..=3 {
                let mut r=record(0,j);
                r.read_us=cutoff;
                s.commit(r,||cutoff+if j==0{0}else{delay})?;
            }
            s.wake(||cutoff+2)?;
            let snap=&s.snapshots()[4];
            assert_eq!(snap.winner,Some(if delay==0{1}else{0}));
            assert_eq!(snap.eligible,if delay==0{vec![0,1]}else{vec![0]});
            Ok(())
        }).unwrap();
    }
}

#[tokio::test]
async fn cancelled_owner_cannot_clear(){
    let mut owner=Owner::new(Arc::new(|_|{}),||10);
    let task=owner.spawn("lease",std::future::pending::<std::result::Result<(),&str>>()).unwrap();
    task.abort();
    assert_eq!(owner.shutdown(1000010).await,Err("join budget"));
}

#[tokio::test]
async fn lite_control_boundary(){
    for (drain,partial,ok) in [(100,false,false),(101,false,false),(99,false,true),(99,true,false)] {
        let l=Observer::new(RUN,||100,Arc::new(|_|{}))
            .link(true,Some(0),"127.0.0.1:47802".parse().unwrap(),drain).unwrap();
        let (s,_q)=incoming(&l);
        let bytes=if partial {BytesMut::from(&[0x80u8][..])}else{BytesMut::new()};
        let res=Session::run_recv(Reader::fixture(bytes),None,Some(s.clone()),None,
            s.request_id.clone(),PendingRequests::default(),l.session).await;
        assert_eq!(res.is_ok(),ok,"strict control boundary");
    }
}

#[tokio::test]
async fn lite_control_read_return() {
    static CLOCK:AtomicU64=AtomicU64::new(0);
    for stamp in [100,99,101] {
        CLOCK.store(stamp,Ordering::SeqCst);
        let log=Arc::new(Mutex::new(Vec::new()));
        let out=log.clone();
        let link=Observer::new(RUN,||CLOCK.load(Ordering::SeqCst),Arc::new(move|r|{
            if r["kind"]=="input_span"{CLOCK.store(101,Ordering::SeqCst);}
            out.lock().unwrap().push(r);
        })).link(true,None,"127.0.0.1:47802".parse().unwrap(),100).unwrap();
        let mut reader=Reader::fixture(BytesMut::new());
        reader.observe(link.clone());
        assert_eq!(reader.control_i1(&link).await.is_ok(),stamp>100,"strict read stamp");
        assert!(Reader::reset_fixture().control_i1(&link).await.is_err(),"reset preserved");
        let rows=log.lock().unwrap();
        assert_eq!(rows[0]["read_at"],stamp,"acquisition event");
        assert_eq!(rows[0]["buffered"],0,"empty boundary");
        if stamp>100 {
            assert_eq!(rows[1]["read_at"],stamp,"EOF evidence");
            assert_eq!(rows[1]["cursor"],0);
        }
    }
}

#[tokio::test]
async fn lite_partial_reader(){
    let log=Arc::new(Mutex::new(Vec::new()));
    let out=log.clone();
    let l=Observer::new(RUN,||16000000,Arc::new(move|r|out.lock().unwrap().push(r)))
        .link(true,Some(0),"127.0.0.1:47802".parse().unwrap(),15999999).unwrap();
    let (s,_q)=incoming(&l);
    assert!(l.reserve_reader(0,6));
    let (tx,reader)=Reader::script(6);
    tx.send(bytes::Bytes::copy_from_slice(&super::super::subscribed::diagnostic_prefix()[..2])).await.unwrap();
    let task=l.clone().raw_task(s,6,reader);
    tokio::pin!(task);
    assert!(futures::poll!(&mut task).is_pending());
    l.signal_drain();
    assert!(matches!(futures::poll!(&mut task),std::task::Poll::Ready(Ok(()))),"drain wake");
    let rows=log.lock().unwrap();
    assert!(rows.iter().any(|r|r["kind"]=="rx_terminal" && r["drain_stop"]==true && r["cursor"]==2),"partial terminal");
    assert!(l.drain_ids.lock().unwrap().contains(&6),"local drain marked");
    assert_eq!(rows.last().unwrap()["kind"],"rx_end","reader retirement");
    assert!(l.active.lock().unwrap().is_empty());
}

#[tokio::test]
async fn lite_in_memory_attestation(){
    let rows=Arc::new(Mutex::new(Vec::new()));
    let sink=rows.clone();
    let l=Observer::new(RUN,||16000000,Arc::new(move|r|sink.lock().unwrap().push(r)))
        .link(false,Some(0),"127.0.0.1:47800".parse().unwrap(),18000000).unwrap();
    let (tx,mut q)=Queue::default().split();
    let ids=RequestId::new(0,100,100,1);ids.attach(l.clone()).unwrap();
    let mut s=Subscriber::new(tx,None,ids,PendingRequests::default());
    let (w,r)=Track::new(namespace(RUN,false),"tick").produce();
    let mut open=s.clone();
    let drive=async{
        assert!(matches!(q.pop().await,Some(Message::Subscribe(_))));
        s.recv_message(message::SubscribeOk{id:0,track_alias:0,params:Default::default(),track_extensions:Default::default()}.into()).unwrap();
    };
    let (handle,_)=tokio::join!(open.subscribe_open(w),drive);
    let _lease=handle.unwrap();
    let media=Media{tier:0,index:0,length:tick_len(0),t0:T};
    let mut data=output::framing(0,0,0,media.length,true).unwrap();
    data.extend_from_slice(&media.encode(T).unwrap());
    let (tx,reader)=Reader::script(7);
    tx.send(data.into()).await.unwrap();
    drop(tx);
    s.clone().recv_stream(reader).await.unwrap();
    s.recv_message(done(0,1).into()).unwrap();
    crate::i1::fanout::attest(l.clone(),r,Arc::new(Default::default()),T,120).await.unwrap();
    s.i1_retire(0).unwrap();
    let log=rows.lock().unwrap();
    assert!(log.iter().any(|r|r["kind"]=="payload" && r["bytes"]==media.length),"payload consumed");
    assert!(log.iter().any(|r|r["kind"]=="attestation" && r["gen"]==T),"tick attested");
    assert_eq!(l.balances(),[0;3],"retired balances");
}

#[tokio::test]
async fn lite_full_prefix(){
    let log=Arc::new(Mutex::new(Vec::new()));
    let out=log.clone();
    let l=Observer::new(RUN,||16000000,Arc::new(move|r|out.lock().unwrap().push(r)))
        .link(true,Some(0),"127.0.0.1:47802".parse().unwrap(),15999999).unwrap();
    let (s,_q)=incoming(&l);
    assert!(l.reserve_reader(0,6));
    let (tx,reader)=Reader::script(6);
    let prefix=super::super::subscribed::diagnostic_prefix();
    let length=prefix.len();
    tx.send(prefix.into()).await.unwrap();
    let task=l.clone().raw_task(s,6,reader);
    tokio::pin!(task);
    assert!(futures::poll!(&mut task).is_pending());
    l.signal_drain();
    assert!(matches!(futures::poll!(&mut task),std::task::Poll::Ready(Ok(()))),"drain wake");
    let rows=log.lock().unwrap();
    assert!(rows.iter().any(|r|r["kind"]=="prefix_read"),"prefix evidence");
    assert!(rows.iter().any(|r|r["kind"]=="rx_terminal" && r["drain_stop"]==true && r["cursor"]==length),"partial terminal");
    assert_eq!(rows.last().unwrap()["kind"],"rx_end","reader retirement");
    assert!(l.active.lock().unwrap().is_empty());
}
