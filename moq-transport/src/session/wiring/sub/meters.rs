//! Pinned V2 block 3 controls. Poll the three current-thread runtimes
//! independently. Only the synthetic clock and the stalled poll are injected.
use super::*;
use std::{path::Path, time::Duration};

thread_local! {static STOP:Cell<Option<usize>>=const{Cell::new(None)};}
pub(in crate::session::wiring) fn stop_at()->Option<usize>{STOP.get()}

type Tail=(u64,u64,Vec<[u64;8]>,u64,[u64;7],[u64;4]);
#[allow(dead_code)]
trait Missing {
    fn i2_enable(_:fn()->u64)->bool {false}
    fn i2_disposals()->(Vec<Tail>,u64){panic!("missing I2 observer")}
}
impl Missing for raw::ConnectionStats {}

#[test]
fn metered_reentry(){
    let dir=std::env::var_os("I2_METER_CASES").map(std::path::PathBuf::from);
    if dir.is_some(){
        // Run this one test in a separate process with the verified I2 delta.
        assert!(raw::ConnectionStats::i2_enable(||NOW.get()));
    }
    for start in [Start::AbsoluteStart,Start::LargestObject]{
        for case in ["received","flight","acquired","prefix","framing","partial"]{
            exercise(start,case,dir.as_deref());
        }
    }
}

fn exercise(start:Start,case:&str,root:Option<&Path>){
    let in_flight=case=="flight";
    let limit=match case{"acquired"=>Some(0),"prefix"=>Some(3),"framing"=>Some(12),"partial"=>Some(19),_=>None};
    STOP.set(limit);
    NOW.set(T-1);
    let runtime=||tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap();
    let io=runtime();
    let client=runtime();
    let server=runtime();
    let rows=Arc::new(Mutex::new(Vec::<Value>::new()));
    let (c,s,sockets)=io.block_on(super::super::super::loopback::meter_endpoints());
    let dir=root.map(|d|d.join(format!("{start:?}-{case}")));
    if let Some(d)=&dir { std::fs::create_dir(d).unwrap(); }
    let journals=dir.as_ref().map(|d|["v0","relay"].map(|role|
        moq_native_ietf::I2Recorder::start_i2(
            &d.join(role),5,role,32<<20,Arc::new(||panic!("lost evidence"))).unwrap()));
    let endpoint=|relay:bool,peer|{
        let send=journals.as_ref().map(|j|j[relay as usize].sink());
        let log=rows.clone();
        let l=Observer::new(5,||NOW.get(),Arc::new(move|e|{
            if e["kind"]=="sub_fence" && e["id"]==20{
                assert_eq!(NOW.get(),G+22_000);
                NOW.set(G+23_000);
            }
            if let Some(j)=&send {j(e.clone());}
            log.lock().unwrap().push(e);
        })).link(relay,Some(0),peer,D).unwrap();
        l.configure_i2(Profile::Sub(start)).unwrap();
        l.enable_i2_meter().unwrap();
        l.install_catalogue(Arc::new([((147,13),33),((148,14),33),((148,13),33)].into())).unwrap();
        l.event(json!({"kind":"i2_monitor_start","established":T-1}));
        l
    };
    let viewer=endpoint(false,c.remote_address());
    let relay=endpoint(true,s.remote_address());
    let (a,b)=io.block_on(async{tokio::join!(viewer.establish(c),relay.establish(s))});
    let (cs,mut cp,mut cr)=a.unwrap();
    let (rs,mut rp,mut rr)=b.unwrap();
    let permits=[&viewer,&relay].map(|l|l.task_permit("session").unwrap());
    let ci=client.spawn(cs.run());
    let ri=server.spawn(rs.run());
    let events=|kind:&str|rows.lock().unwrap().iter().filter(|e|e["kind"]==kind).cloned().collect::<Vec<_>>();
    let step=|rt:&tokio::runtime::Runtime|rt.block_on(async{tokio::time::sleep(Duration::from_millis(1)).await});
    let wait=|rts:&[&tokio::runtime::Runtime],f:&dyn Fn()->bool|{
        for _ in 0..400{
            if f(){return;}
            for rt in rts{step(rt);}
        }
        panic!("timeout waiting for unit-test handler, {:?}",events("io_end"));
    };
    let all=[&io,&server,&client];
    let v=viewer.clone();let r=relay.clone();
    let setup=io.spawn(async move{
        let (w,rx)=Track::new(r.namespace(false),"tick").produce();
        let (tx,reader)=Track::new(r.namespace(false),"tick").produce();
        let (sub,h)=tokio::join!(cr.subscribe_open(w),async{
            let mut h=rp.subscribed().await.unwrap();h.accept(&reader).await.unwrap();h
        });
        let turn=cr.sub_decision(0,15,None).unwrap();v.sub_setup_ready().await.unwrap();
        let (w,rd)=Track::new(v.namespace(true),"view.v0").produce();
        let (p,ph)=tokio::join!(v.publish_reports(&mut cp,rd),async{
            r.accept_reports(rr.publish_received().await.unwrap()).unwrap()
        });
        for l in [r,v]{l.i2_readback(&turn.desired).unwrap();}
        (cr,rr,(rx,tx,reader,sub.unwrap(),h,w,p.unwrap(),ph))
    });
    wait(&all,&||setup.is_finished());
    let (mut cr,mut rr,retain)=io.block_on(setup).unwrap();
    let next=Cell::new(T);
    let advance=|at:u64|{
        assert!(NOW.get()<=at);
        while next.get()<=at{
            NOW.set(next.get());
            for l in [&viewer,&relay]{l.sample(NOW.get(),false).unwrap();}
            next.set(next.get()+10_000);
        }
        NOW.set(at);
    };
    // Synthetic startup and occupancy. Only the relevant V2 b3 raw masks
    // at j = 142, 143, 144 are injected, from the specification's generator.
    for i in 1..145 {
        advance(g(T,i)+1);
        let change=cr.sub_decision(i,15,None).unwrap();
        assert!(change.added.is_empty() && change.removed.is_empty());
    }
    advance(g(T,145)+1);
    let old=cr.sub_decision(145,65535,Some(1216)).unwrap();
    assert!(old.added.contains(&(13,20)));
    advance(G-50_000);
    wait(&all,&||events("sub_response").iter().any(|e|e["id"]==30 && e["ok"]==true));
    advance(G-33_329);
    let remove=cr.sub_decision(146,65535,Some(1408)).unwrap();
    assert!(remove.removed.contains(&20));
    advance(G+5);
    let insert=cr.sub_decision(147,65535,Some(448)).unwrap();
    let new_id=insert.added.iter().find(|p|p.0==13).unwrap().1;
    if in_flight || limit.is_some(){step(&client);}
    advance(G+2_000);
    relay.sub_join(147,JoinInput::Catalogue).unwrap();
    relay.sub_join(147,JoinInput::Anchor).unwrap();
    for step in [Publish::IngressRegistered,Publish::Empty,Publish::Visible,
        Publish::Complete(wire::Media{t0:T,tier:13,index:147,length:33}.encode(G).unwrap()),Publish::Validated]{
        relay.sub_publish((147,13),step).unwrap();
    }
    let paused=limit.is_some();
    wait(&[&server],&||if paused{events("poll").iter().any(|r|r["result"]=="pending" && r["cursor"]==limit.unwrap())}
                       else{events("handoff").len()==1});
    advance(G+18_000);
    if case=="received" {
        wait(&[&io,&client],&||!events("sub_validation").is_empty());
    } else if let Some(n)=limit.filter(|&n|n>0) {
        wait(&[&io,&client],&||events("input_span").iter().any(|r|
            r["cursor"].as_u64().unwrap()+r["read"].as_u64().unwrap_or(0)==n as u64));
    }
    // An empty later subgroup cannot move or erase the older high water.
    empty(&relay,148,13);
    advance(G+22_000);
    wait(&[&io,&server],&||events("sub_install").iter().any(|e|e["id"]==new_id));
    assert_eq!(events("receipt").len(),usize::from(case=="received"));
    let repeated=start==Start::AbsoluteStart;
    let n=1+usize::from(repeated);
    wait(&[&server],&||events("handoff").len()==n-usize::from(paused) &&
        events("sub_charge").last().is_some_and(|e|e["jobs"]==0));
    let install=events("sub_install").into_iter().find(|e|e["id"]==new_id).unwrap();
    assert_eq!(install["order"]["at_us"],G+23_000);
    assert_eq!(install["high"],json!([147,0]));
    assert_eq!(install["lower"],json!([147,2-n]));
    advance(G+24_000);
    wait(&all,&||events("rx_terminal").len()==n);
    assert_eq!(events("sub_admission").iter().map(|e|e["id"].as_u64().unwrap()).collect::<Vec<_>>(),
        if repeated{vec![20,36]}else{vec![20]},"incarnation admissions");
    assert_eq!(events("open").len(),n);
    if let Some(offset)=limit{
        assert_eq!(events("reset")[0]["cursor"],offset);
        assert_eq!(events("sub_reset").len(),1);
    }else{
        let first=events("sub_validation")[0].clone();
        assert_eq!(first["id"],20);
        assert_eq!(first["read"],G+if in_flight{24_000}else{18_000});
        assert_eq!(events("sub_duplicate").len(),n-1);
    }
    // New group on the surviving enhancement. Do not alter the historic
    // group or mask to make target-start look successful.
    advance(g(T,148)+1);
    join(&relay,148);
    visible(&relay,148,14);
    complete(&relay,148,14);
    wait(&all,&||events("sub_validation").iter().any(|e|e["key"]==json!([148,14])));
    assert_eq!(events("sub_charge").len(),2*(n+1));
    assert_eq!(events("sub_charge").last().unwrap()["jobs"],0);
    assert_eq!(events("writer_charge").len(),2*(n+1));
    cr.sub_teardown().unwrap();
    wait(&all,&||events("sub_response").iter().filter(|r|r["done"].is_array()).count()==18
        && events("control").iter().filter(|e|e["stage"]=="encoded").count()==events("control").iter().filter(|e|e["stage"]=="decoded").count());
    wait(&all,&||events("stopped").len()==events("handoff").len());
    // Release both persistent owners while the control writer still lives.
    drop(retain);
    wait(&all,&||events("control").iter().filter(|e|e["name"]=="PublishDone" &&
        e["stage"]=="decoded" && (e["request"]==0 || e["request"]==18)).count()==2);
    advance(D+1);
    for l in [&relay,&viewer]{l.close_i2_inputs().unwrap();}
    wait(&all,&||*relay.drained_io.borrow() && *viewer.drained_io.borrow());
    cr.i1_fence().unwrap();
    rr.i1_fence().unwrap();
    assert_eq!(cr.sub_retire().unwrap(),18);
    viewer.drained(0).unwrap();
    relay.drained(18).unwrap();
    viewer.owners_done();
    relay.owners_done();
    wait(&all,&||ci.is_finished() && ri.is_finished());
    let result=client.block_on(ci).unwrap();
    if !events("sub_duplicate").is_empty(){assert!(matches!(result,Err(SessionError::Duplicate)));}else{result.unwrap();}
    server.block_on(ri).unwrap().unwrap();
    cr.i1_retire(0).unwrap();
    rr.i1_retire(18).unwrap();
    drop((permits,cr,rr));
    for l in [&viewer,&relay]{
        l.receiver_inventory().unwrap();
        assert_eq!(l.balances(),[0;3]);
        raw::Connection::close(l.native().unwrap(),0u32.into(),b"unit");
        l.event(json!({"kind":"connection_end","closed":l.native().unwrap().close_reason().is_some(),"terminal":NOW.get()}));
        l.sample(NOW.get(),true).unwrap();
        l.event(json!({"kind":"i2_monitor_end","terminal":NOW.get()}));
    }
    let sessions=[viewer.session,relay.session];
    drop((viewer,relay,client,server,io));
    let fences=sockets.map(|s|{
        let f=s.cutoff().unwrap();
        assert!(f.stopped && !f.overflow && f.errors==0 && f.truncated==0 && f.drops==s.start().drops);
        f.peers.into_values().next().unwrap()
    });
    if let Some(js)=journals{
        let (mut tails,overflow)=raw::ConnectionStats::i2_disposals();
        assert_eq!((tails.len(),overflow),(2,0));
        for (i,j) in js.into_iter().enumerate(){
            let f=&fences[i];
            let peer=&fences[1-i];
            assert_eq!(f.sent.bytes,peer.read.bytes+peer.unread.bytes);
            assert_eq!(f.sent.datagrams,peer.read.datagrams+peer.unread.datagrams);
            let put=j.sink();
            put(json!({"kind":"socket_cut","at":NOW.get(),"sent":f.sent.bytes,"read":peer.read.bytes,
                "unread":peer.unread.bytes,"packets":f.sent.datagrams,"received":peer.read.datagrams+peer.unread.datagrams}));
            // Resolve each session by its tag-12 observer, never creation order.
            let branches=events("i2_branches");
            let first=branches.iter().find(|e|e["session"]==sessions[i] && e["first"]==1).unwrap();
            let data=first["data"].as_str().unwrap();
            let observer=u64::from_le(u64::from_str_radix(&data[48..64],16).unwrap().swap_bytes());
            let (id,at,tail,lost,counters,udp)=tails.swap_remove(tails.iter().position(|x|x.0==observer).unwrap());
            for batch in tail.chunks(6){
                put(json!({"kind":"i2_tail","at":at,"observer":id,"data":crate::i1::record::packed(batch)}));
            }
            put(json!({"kind":"i2_disposal","at":at,"observer":id,"rows":tail.len(),"lost":lost,"counters":counters,"udp":udp}));
            put(json!({"kind":"i2_disposals","at":at,"overflow":overflow,"expected":1,"seen":1,"ok":true}));
            drop(put);
            j.seal(NOW.get(),json!({}),"closed").unwrap();
        }
    }
    println!("{start:?} {case} g147 admissions={n} handoffs={} sibling=1",n-usize::from(paused));
}
