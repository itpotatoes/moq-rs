//! Real WebTransport endpoints using the existing disposable localhost test fixture.
use super::*;
use crate::i1::{g,wire::*};
use moq_native_ietf::{quic,tls};
use std::{path::PathBuf,time::Duration};

const RUN:u64=26;
const T:u64=20_000_000;
fn clock()->u64{35_000_000}
type Rows=Arc<Mutex<Vec<Value>>>;

pub(super) async fn endpoints()->(quinn::Session,quinn::Session){
    routed(|addr|addr).await
}
pub(super) async fn wrapped(route:impl FnOnce(SocketAddr)->SocketAddr, wrap:impl Fn(Udp)->Udp+Send+Sync+'static)->(quinn::Session,quinn::Session){
    raw::ConnectionStats::i1_clock(clock);
    let fixture=PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../moq-relay-ietf/tests/fixtures");
    let server_tls=tls::Args{cert:vec![fixture.join("localhost-test-only.crt")],
        key:vec![fixture.join("localhost-test-only.key")],disable_verify:true,..Default::default()}.load().unwrap();
    let client_tls=tls::Args{disable_verify:true,..Default::default()}.load().unwrap();
    let socket=std::net::UdpSocket::bind("127.0.0.1:0").unwrap();
    let addr=route(socket.local_addr().unwrap());
    let mut server=quic::Endpoint::new(quic::Config::with_socket(socket,None,server_tls)
        .with_socket_wrapper(wrap).with_congestion(quic::CongestionChoice::Cubic)).unwrap().server.unwrap();
    let endpoint=quic::Endpoint::new(quic::Config::new("127.0.0.1:0".parse().unwrap(),None,client_tls).unwrap()).unwrap();
    let url=url::Url::parse(&format!("https://{addr}/")).unwrap();
    let (client,peer)=tokio::join!(endpoint.client.connect_native(&url,Some(addr)),server.accept_native());
    (client.unwrap().0,peer.unwrap().0)
}

fn observed(native:&quinn::Session,relay:bool,v:Option<u8>,rows:&Rows,ids:&Arc<OnceLock<RequestId>>)->Arc<Link>{
    let rows=rows.clone();
    let ids=ids.clone();
    let held=Arc::new(OnceLock::<std::sync::Weak<Link>>::new());
    let probe=held.clone();
    let link=Observer::new(RUN,clock,Arc::new(move|row|{
        if matches!(row["kind"].as_str(),Some("fin"|"offer"|"stats"|"poll"|"reset")){
            let link=probe.get().unwrap().upgrade().unwrap();
            assert!(link.meter.try_lock().is_err(),"unguarded writer boundary");
        }
        if row["kind"]=="allocate" || row["stage"]=="enqueue" && matches!(row["name"].as_str(),Some("Subscribe"|"Publish"|"PublishNamespace")){
            assert!(ids.get().unwrap().dispatch_locked(),"dispatch lock absent at {row}");
        }
        rows.lock().unwrap().push(row);
    })).link(relay,v,native.remote_address(),37_000_000).unwrap();
    held.set(Arc::downgrade(&link)).unwrap();
    link
}

#[tokio::test]
async fn live_namespace_and_encode_failure(){
    tokio::time::timeout(Duration::from_secs(8),async{
        let (c,s)=endpoints().await;
        let rows=Rows::default();
        let ids=Arc::new(OnceLock::new());
        let client=observed(&c,false,None,&rows,&ids);
        let relay=observed(&s,true,None,&rows,&Default::default());
        let (a,b)=tokio::join!(client.establish(c),relay.establish(s));
        let (cs,mut publisher,_)=a.unwrap();
        let (rs,_,mut subscriber)=b.unwrap();
        for link in [&client,&relay]{
            let rows=rows.lock().unwrap();
            let has=|k:&str| rows.iter().any(|e|e["session"]==link.session && e["kind"]==k);
            assert!(has("limits") && has("connection") && has("control_priority"));
            assert!(rows.iter().any(|e|e["session"]==link.session && e["stage"]=="encoded"
                && e["side"]==if link.relay{"server"}else{"client"}));
        }
        ids.set(publisher.request_id.clone()).unwrap();
        let client_io=tokio::spawn(cs.run());
        let server_io=tokio::spawn(rs.run());
        // Exercise the actual producer at the exclusive peer limit and the closed queue branch.
        for closed in [false,true] {
            let (tx,rx)=Queue::default().split();
            let mut rx=Some(rx);
            let ids=RequestId::new(0,66,100,1).strict_fixture();
            let mut sub=Subscriber::new(tx.clone(),None,ids.clone(),PendingRequests::default());
            let mut p=Publisher::new(tx,client.native().unwrap().clone().into(),None,ids.clone(),PendingRequests::default(),DataPriorityMapping::MoqtV2);
            let mut handles=Vec::new();
            for i in 0..33u8{
                let (w,r)=Track::new(namespace(RUN,false),media_name(i)).produce();
                let mut clone=sub.clone();
                let expected=2*i as u64;
                let ack=async{
                    let Message::Subscribe(m)=rx.as_mut().unwrap().pop().await.unwrap() else{panic!()};
                    assert_eq!(m.id,expected);
                    clone.recv_message(message::SubscribeOk{id:expected,track_alias:expected,params:Default::default(),track_extensions:Default::default()}.into()).unwrap();
                };
                let (h,_)=tokio::join!(sub.subscribe_open(w),ack);
                handles.push((h.unwrap(),r));
            }
            if closed{drop(rx.take());}
            for _ in 0..2{
                let (_w,r)=Track::new(namespace(RUN,true),"view.v0").produce();
                assert!(p.publish(r,Default::default()).await.is_err());
            }
            assert_eq!(ids.failed(),closed);
            if let Some(mut q)=rx {
                use futures::FutureExt;
                assert!(matches!(q.pop().await,Some(Message::RequestsBlocked(_))));
                assert!(q.pop().now_or_never().is_none());
            }
        }
        let ns=publisher.publish_namespace_open(namespace(RUN,false)).unwrap();
        let mut remote=subscriber.published_namespace().await.unwrap();
        remote.ok().unwrap();
        ns.ok().await.unwrap();
        // An unencodable nonterminal control must reach the real send loop.
        let bad=Message::RequestOk(message::RequestOk{id:u64::MAX,params:Default::default()});
        let (mut tx,rx)=Queue::default().split();
        tx.push(bad).unwrap();
        let (sender,_)=web_transport::Session::from(client.native().unwrap().clone()).open_bi().await.unwrap();
        assert!(Session::run_send(Writer::new(sender),rx,None,client.session,publisher.request_id.clone()).await.is_err());
        let log=rows.lock().unwrap().clone();
        assert!(log.iter().any(|x|x["stage"]=="encode_failed" && x["name"]=="RequestOk"));
        assert!(log.iter().any(|x|x["cause"]=="encode_failed"));
        drop(log);
        raw::Connection::close(client.native().unwrap(),0u32.into(),b"test");
        let (a,b)=tokio::join!(client_io,server_io);
        assert!(a.is_ok() && b.is_ok());
        for link in [&client,&relay]{
            assert!(link.active.lock().unwrap().is_empty());
            assert!(link.acks.lock().unwrap().is_empty());
            let log=rows.lock().unwrap();
            assert!(log.iter().any(|r|r["session"]==link.session && r["kind"]=="io_stopped" && r["active"]==0));
        }
    }).await.unwrap();
}

#[tokio::test]
async fn live_dual_role_and_ranges(){
    tokio::time::timeout(Duration::from_secs(10),async{
        let (c,s)=endpoints().await;
        let rows=Rows::default();
        let ids=Arc::new(OnceLock::new());
        let client=observed(&c,false,Some(0),&rows,&ids);
        let relay=observed(&s,true,Some(0),&rows,&Default::default());
        let (a,b)=tokio::join!(client.establish(c),relay.establish(s));
        let (cs,mut publisher,mut subscriber)=a.unwrap();
        let (rs,mut forwarder,mut reverse)=b.unwrap();
        ids.set(publisher.request_id.clone()).unwrap();
        let client_io=tokio::spawn(cs.run());
        let server_io=tokio::spawn(rs.run());
        let mut subscriptions=Vec::new();
        for tier in 0..33 {
            let track=Track::new(namespace(RUN,false),media_name(tier));
            let (w,r)=track.clone().produce();
            let (source,reader)=track.clone().produce();
            let accept=async{
                let mut h=forwarder.subscribed().await.unwrap();
                h.accept(&reader).await.unwrap();
                h
            };
            let (sub,h)=tokio::join!(subscriber.subscribe_open(w),accept);
            subscriptions.push((sub.unwrap(),h,r,source,reader));
            if tier==0{
                assert!(subscriber.clone().subscribe_open(track.produce().0).await.is_err());
            }
        }
        let (writer,reader)=Track::new(namespace(RUN,true),"view.v0").produce();
        let serve=client.publish_reports(&mut publisher,reader);
        let accept=async{relay.accept_reports(reverse.publish_received().await.unwrap()).unwrap()};
        let (published,(_h,reader))=tokio::join!(serve,accept);
        let published=published.unwrap();
        let mut groups=writer.subgroups().unwrap();
        let mut group=groups.append(0).unwrap();
        let masks=std::env::var("I1_FIX_MASKS").ok().map(|s|
            s.split(',').map(|n|n.parse::<u16>().unwrap()).collect::<Vec<_>>());
        for j in 0..420usize {
            let report=crate::i1::Report{viewer:0,run:RUN,j,mask:masks.as_ref().map_or(32771u16,|v|v[j]),
                sample_us:g(T,j),generation_us:g(T,j)+1,read_us:0};
            let data=client.enqueue_report(report).unwrap();
            group.write(bytes::Bytes::copy_from_slice(&data)).unwrap();
        }
        client.sample(clock(),true).unwrap();
        assert!(rows.lock().unwrap().iter().any(|x|x["kind"]=="stats" && x["pending"][2][0]==13440));
        drop(group);drop(groups);
        let viewer=crate::i1::Viewer::new(RUN,0,T,vec![1;420]).unwrap();
        let (served,received)=tokio::join!(published.serve(),relay.drain_reports(reader,T,420,Some(&viewer)));
        served.unwrap();
        assert_eq!(received.unwrap(),420);
        reverse.i1_retire(66).unwrap();
        client.join_observers().await.unwrap();
        client.sample(clock(),true).unwrap();
        {
            let events=rows.lock().unwrap().clone();
            let last=events.iter().rev().find(|r|r["kind"]=="stats" && r["session"]==client.session).unwrap();
            assert_eq!(last["pending"][2],json!([0,0,0,0,0]));
            if masks.is_some(){
                for row in &events{
                    let role=if row["session"]==client.session {"v0"}else{"relay"};
                    println!("I1_ROW {role} {row}");
                }
            }
            let open=events.iter().find(|r|r["kind"]=="open" && r["alias"]==66).unwrap();
            let raw=&open["stream"];
            for kind in ["writer_interval","poll","poll_totals","control_offer","control_progress","input_span"]{
                assert!(events.iter().any(|r|r["kind"]==kind),"{kind}");
            }
            for kind in ["raw_accept","prefix_read","lookup","priority","handoff","fin","rx_terminal","rx_end","stopped"]{
                assert!(events.iter().any(|r|r["kind"]==kind && &r["stream"]==raw),"{kind}");
            }
            assert_eq!(events.iter().filter(|r|r["kind"]=="report").count(),420);
            assert_eq!(events.iter().filter(|r|r["kind"]=="report_sample" && r.get("mask").is_none()).count(),420);
            assert!(events.iter().any(|r|r["kind"]=="poll" && r["stage"]=="Application" && r["live"]==true));
            assert_eq!(events.iter().filter(|r|r["kind"]=="generator").count(),420);
            assert!(events.iter().any(|r|r["kind"]=="report_suffix" && r["received"]==420));
            assert!(events.iter().any(|r|r["kind"]=="fence" && r["alias"]==66 && r["count"]==1));
            for stage in ["enqueue","dequeue","encoded","decoded"]{
                assert!(events.iter().any(|r|r["stage"]==stage && r["name"]=="Publish"),"{stage}");
            }
            assert!(events.iter().any(|r|r["kind"]=="quinn_branch" && r["event"][1]!=0 && r["event"][2]==1));
        }
        // No yield between acceptance and snapshot on this current-thread runtime.
        let native=client.native().unwrap();
        let mut pending=raw::Connection::open_uni(native).await.unwrap();
        pending.write_all(&[42;512]).await.unwrap();
        let id=u64::from(pending.id());
        let (_,spans,_,_,_,_)=raw::ConnectionStats::i1_sample(vec![[id,12,490,0,0]],||raw::Connection::stats(native));
        assert_eq!(spans[0][3],478);
        let key=(2,0,0);
        client.offer(key,"visual",478,Some(id)).unwrap();
        client.meter.lock().unwrap().accepted(key,id,12,478).unwrap();
        client.sample(clock(),true).unwrap();
        assert!(rows.lock().unwrap().iter().any(|r|r["kind"]=="pending_range" &&
            r["span"]==json!([id,12,490,478,0])));
        pending.reset(0u32.into()).unwrap();
        raw::Connection::close(native,0u32.into(),b"test");
        let (a,b)=tokio::join!(client_io,server_io);
        assert!(a.unwrap().is_err());
        assert!(b.unwrap().is_err());
        let rows=rows.lock().unwrap().clone();
        for l in [&relay,&client]{
            let count=|kind:&str| rows.iter().filter(|r|r["session"]==l.session && r["kind"]==kind).count();
            assert_eq!((count("io_start"),count("io_end"),count("io_stopped")),(6,6,1));
            assert!(count("observer_join")>=1);
            assert!(l.active.lock().unwrap().is_empty() && l.acks.lock().unwrap().is_empty());
            assert!(rows.iter().any(|x|x["session"]==l.session && x["cause"]=="accept failed"));
        }
    }).await.unwrap();
}

#[tokio::test]
async fn visual_gate_to_native_output(){
    use crate::i1::fanout::{attest,Relay};
    tokio::time::timeout(Duration::from_secs(8),async{
        let (c,s)=endpoints().await;
        let rows=Rows::default();
        let ids=Arc::new(OnceLock::new());
        let client=observed(&c,false,Some(0),&rows,&ids);
        let relay=observed(&s,true,Some(0),&rows,&Default::default());
        let (a,b)=tokio::join!(client.establish(c),relay.establish(s));
        let (cs,_,mut subscriber)=a.unwrap();
        let (rs,mut forwarder,_)=b.unwrap();
        ids.set(subscriber.request_id.clone()).unwrap();
        let client_io=tokio::spawn(cs.run());
        let server_io=tokio::spawn(rs.run());
        let table=BTreeMap::from([((0,1),1082),((0,2),1083)]);
        let t0=clock()-5;
        let mut core=Relay::new(RUN,t0,30,table.clone(),clock,relay.observer.sink.clone()).unwrap();
        let (owner,readers)=core.register(0).unwrap();
        core.connect_output(0,relay.clone()).unwrap();
        client.install_catalogue(Arc::new(table.clone())).unwrap();
        let mut leases=Vec::new();
        let mut writers=Vec::new();
        let mut receivers=Vec::new();
        for (tier,track) in readers.into_iter().take(3).enumerate(){
            let (w,r)=Track::new(namespace(RUN,false),media_name(tier as u8)).produce();
            let accept=async{
                let mut h=forwarder.subscribed().await.unwrap();
                h.accept(&track).await.unwrap();
                h
            };
            let (sub,h)=tokio::join!(subscriber.subscribe_open(w),accept);
            leases.push(sub.unwrap());
            writers.push(tokio::spawn(h.serve_accepted(track)));
            receivers.push(tokio::spawn(attest(client.clone(),r,Arc::new(table.clone()),t0,30)));
        }
        core.wake().unwrap();
        for tier in 1..=2 {
            let media=Media{tier,index:0,length:1081+tier as usize,t0};
            core.receive((0,tier),media.encode(t0).unwrap(),clock(),0,0).unwrap();
        }
        tokio::task::yield_now().await;
        assert!(relay.opened.lock().unwrap().is_empty());
        let tick=Media{tier:0,index:0,length:tick_len(0),t0};
        core.receive((0,0),tick.encode(t0).unwrap(),clock(),0,0).unwrap();
        core.finish().unwrap();
        for w in writers{w.await.unwrap().unwrap();}
        for r in receivers{r.await.unwrap().unwrap();}
        for alias in [0,2,4]{subscriber.i1_retire(alias).unwrap();}
        relay.join_observers().await.unwrap();
        core.audit().unwrap();
        owner.with(|s|{
            let state=s.gate();
            assert_eq!(state.jobs(),0);
            assert_eq!(state.get((0,1))?.application,1082);
            assert_eq!(state.get((0,1))?.job_releases,1);
            Ok(())
        }).unwrap();
        let log=rows.lock().unwrap().clone();
        assert!(log.iter().any(|e|e["kind"]=="gate_poll" && e["data"]["kind"]=="Application"));
        assert!(log.iter().any(|e|e["kind"]=="charge" && e["data"]["add"]==true));
        assert!(log.iter().any(|e|e["kind"]=="clone_state" && e["data"]["job_releases"]==1));
        assert!(log.iter().any(|e|e["kind"]=="priority" && e["installed"]==254));
        assert!(log.iter().any(|e|e["kind"]=="declared" && e["bytes"]==1082));
        assert!(log.iter().any(|e|e["kind"]=="attestation" && e["error"].is_null()));
        raw::Connection::close(client.native().unwrap(),0u32.into(),b"test");
        let (a,b)=tokio::join!(client_io,server_io);
        assert!(a.is_ok() && b.is_ok());
        for link in [&client,&relay]{
            assert!(link.active.lock().unwrap().is_empty());
            assert!(link.acks.lock().unwrap().is_empty());
            let log=rows.lock().unwrap();
            assert!(log.iter().any(|r|r["session"]==link.session && r["kind"]=="io_stopped" && r["active"]==0));
        }
    }).await.unwrap();
}

#[tokio::test]
async fn round_two_prefix_and_cancel(){
    use crate::i1::fanout::Relay;
    tokio::time::timeout(Duration::from_secs(8),async{
        let (c,s)=endpoints().await;
        let rows=Rows::default();
        let ids=Arc::new(OnceLock::new());
        let client=observed(&c,false,Some(0),&rows,&ids);
        let relay=observed(&s,true,Some(0),&rows,&Default::default());
        let (a,b)=tokio::join!(client.establish(c),relay.establish(s));
        let (cs,_,mut subscriber)=a.unwrap();
        let (rs,mut forwarder,_)=b.unwrap();
        ids.set(subscriber.request_id.clone()).unwrap();
        let client_io=tokio::spawn(cs.run());
        let server_io=tokio::spawn(rs.run());
        let table=BTreeMap::from([((0,1),1082),((0,2),1083)]);
        let t0=clock()-5;
        let mut core=Relay::new(RUN,t0,30,table,clock,relay.observer.sink.clone()).unwrap();
        let (owner,readers)=core.register(0).unwrap();
        core.connect_output(0,relay.clone()).unwrap();
        let mut bindings=Vec::new();
        for (tier,track) in readers.into_iter().take(3).enumerate(){
            let (w,r)=Track::new(namespace(RUN,false),media_name(tier as u8)).produce();
            let accept=async{
                let mut h=forwarder.subscribed().await.unwrap();
                h.accept(&track).await.unwrap();
                h
            };
            let (sub,h)=tokio::join!(subscriber.subscribe_open(w),accept);
            bindings.push((sub.unwrap(),h,r,track));
        }
        core.wake().unwrap();
        for tier in 1..=2 {
            let media=Media{tier,index:0,length:1081+tier as usize,t0};
            core.receive((0,tier),media.encode(t0).unwrap(),clock(),0,0).unwrap();
        }
        let tick=Media{tier:0,index:0,length:tick_len(0),t0};
        core.receive((0,0),tick.encode(t0).unwrap(),clock(),0,0).unwrap();
        // The producer has offered work, but its consumers have not yet run.
        relay.sample(clock(),true).unwrap();
        let pending=|| rows.lock().unwrap().iter().rev().find(|r|r["kind"]=="stats"&&r["session"]==relay.session).unwrap()["pending"][0][0].clone();
        println!("N14 before cancellation W={}",pending());
        core.cancel(0).unwrap();
        relay.sample(clock(),true).unwrap();
        assert_eq!(pending(),0,"unclaimed jobs at disconnect");
        drop(bindings);
        relay.sample(clock(),true).unwrap();
        let jobs=owner.with(|s|Ok(s.gate().jobs())).unwrap();
        println!("N14 after cancellation, bindings dropped jobs={jobs} W={} opened={}",pending(),relay.opened.lock().unwrap().len());
        assert_eq!(jobs,0);
        assert_eq!(pending(),0,"unserved visual W");
        assert_eq!(rows.lock().unwrap().iter().filter(|r|r["kind"]=="abandon").count(),3);
        assert!(relay.opened.lock().unwrap().is_empty());
        owner.with(|s|{
            for t in [1,2]{assert_eq!(s.gate().get((0,t))?.job_releases,1);}
            Ok(())
        }).unwrap();
        // New WT raw uni with a deliberately invalid prefix. No media is produced.
        let mut uni=raw::Connection::open_uni(client.native().unwrap()).await.unwrap();
        let id=u64::from(uni.id());
        uni.write_all(&[0xff,0xff,0xff]).await.unwrap();
        uni.finish().unwrap();
        loop{
            if rows.lock().unwrap().iter().any(|r|r["kind"]=="rx_end"&&r["stream"]==id){break;}
            tokio::task::yield_now().await;
        }
        let log=rows.lock().unwrap().clone();
        println!("N15 malformed WT accepted ID {id} terminal {:?} prefix events={} relay.live={}",
            log.iter().find(|r|r["kind"]=="rx_terminal"&&r["stream"]==id).unwrap()["error"],
            log.iter().filter(|r|r["kind"]=="prefix_read"&&r["stream"]==id).count(),relay.live());
        assert!(log.iter().any(|x|x["kind"]=="rx_terminal" && x["stream"]==id && x["class"]=="integrity" && x["error"]=="role violation"));
        assert!(!relay.live());
        assert!(!log.iter().any(|x|x["kind"]=="prefix_read" && x["stream"]==id));
        raw::Connection::close(client.native().unwrap(),0u32.into(),b"test");
        let (a,b)=tokio::join!(client_io,server_io);
        assert!(a.is_ok() && b.is_ok());
        for link in [&client,&relay]{
            assert!(link.active.lock().unwrap().is_empty());
            assert!(link.acks.lock().unwrap().is_empty());
            let log=rows.lock().unwrap();
            assert!(log.iter().any(|r|r["session"]==link.session && r["kind"]=="io_stopped" && r["active"]==0));
        }
    }).await.unwrap();
}

#[tokio::test]
async fn round_two_peer(){
    let (c,_s)=endpoints().await;
    let addr=c.remote_address();
    let mut wrong=addr;
    wrong.set_port(if addr.port()==47802 {47803}else{47802});
    let link=Observer::new(RUN,clock,Arc::new(|_|{})).link(false,Some(0),wrong,37_000_000).unwrap();
    use futures::FutureExt;
    assert!(matches!(link.establish(c).now_or_never(),Some(Err(SessionError::RoleViolation))));
}

pub(super) async fn meter_endpoints()->(quinn::Session,quinn::Session,[Arc<moq_native_ietf::i1_socket::Socket>;2]){
    use moq_native_ietf::i1_socket::Socket;
    let fixture=PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../moq-relay-ietf/tests/fixtures");
    let server_tls=tls::Args{cert:vec![fixture.join("localhost-test-only.crt")],
        key:vec![fixture.join("localhost-test-only.key")],disable_verify:true,..Default::default()}.load().unwrap();
    let client_tls=tls::Args{disable_verify:true,..Default::default()}.load().unwrap();
    let socket=std::net::UdpSocket::bind("127.0.0.1:0").unwrap();
    let addr=socket.local_addr().unwrap();
    let rx=Socket::arm(&socket).unwrap();
    let client_socket=std::net::UdpSocket::bind("127.0.0.1:0").unwrap();
    let tx=Socket::arm(&client_socket).unwrap();
    let (a,b)=(rx.clone(),tx.clone());
    let mut server=quic::Endpoint::new(quic::Config::with_socket(socket,None,server_tls)
        .with_socket_wrapper(move |_|a.clone()).with_congestion(quic::CongestionChoice::Cubic)).unwrap().server.unwrap();
    let endpoint=quic::Endpoint::new(quic::Config::with_socket(client_socket,None,client_tls).with_socket_wrapper(move |_|b.clone())).unwrap();
    let url=url::Url::parse(&format!("https://{addr}/")).unwrap();
    let (client,peer)=tokio::join!(endpoint.client.connect_native(&url,Some(addr)),server.accept_native());
    (client.unwrap().0,peer.unwrap().0,[tx,rx])
}

type Udp=Arc<dyn raw::AsyncUdpSocket>;
pub(super) async fn routed(route:impl FnOnce(SocketAddr)->SocketAddr)->(quinn::Session,quinn::Session){
    wrapped(route, |socket|socket).await
}
