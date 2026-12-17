//! No media sessions are launched by these tests. The real handshake tests
//! exercise one binding direction at a time and stop before the start barrier.
use super::*;
use std::process::{Command,Stdio};

pub(super) fn plan(role:&str)->Plan{
    Plan{role:role.into(),kind:"lifecycle".into(),profile:"direct".into(),t0_us:now()+20_000_000,
        run:"000000000000001a".into(),pictures:30,ports:BTreeMap::from([(role.into(),0)]),
        peers:BTreeMap::new(),rows:Some(vec![[[5,2];16];15]),phase:Some(10)}
}
type Log=Arc<Mutex<Vec<Value>>>;
fn collect(log:&Log)->Sink{
    let log=log.clone();
    Arc::new(move|row|log.lock().unwrap().push(row))
}
fn process(p:Plan,sink:Sink)->Process{
    let observer=Observer::new(p.number(),now,sink.clone());
    let table=Arc::new(p.table().unwrap());
    let core=(p.role=="relay" && !p.pressure()).then(||Arc::new(Mutex::new(
        Relay::new(p.number(),p.t0_us,p.pictures,(*table).clone(),now,sink.clone()).unwrap())));
    Process{plan:p,observer,core,table,sessions:vec![],owner:Owner::new(sink,now)}
}

#[test]
fn private_projection(){
    let mut doc=json!({"schema":"mv.i1.2","clock":"CLOCK_MONOTONIC","role":"v0","kind":"lifecycle",
        "profile":"direct","pictures":30,"ports":{},"run":"000000000000001a","t0_us":20000000,
        "report_masks":vec![7u16;30]});
    let parse=|doc:&Value,role:&str|{
        let raw=serde_json::to_vec(doc).unwrap();
        let hash=format!("{:x}",Sha256::digest(&raw));
        assert!(projection(&raw,"bad",role).is_err());
        projection(&raw,&hash,role)
    };
    assert_eq!(parse(&doc,"v0").unwrap().1.unwrap(),vec![7;30]);
    assert!(parse(&doc,"shared").is_err());
    assert!(parse(&doc,"v1").is_err());
    doc["role"]=json!("relay");
    assert!(parse(&doc,"relay").is_err());
    doc["role"]=json!("v0");
    doc["report_masks"][3]=json!(1);
    assert!(parse(&doc,"v0").is_err());
    doc["report_masks"][3]=json!(7);
    doc["pictures"]=json!(420);
    assert!(parse(&doc,"v0").is_err());
}

#[test]
fn proxy_route(){
    for role in ["shared","v0","v1","v2"]{
        let mut p=plan(role);
        p.ports.extend([("relay".into(),47800),("proxy".into(),47805)]);
        assert_eq!(p.peer().port(),47800);
        p.profile="step".into();
        assert_eq!(p.peer().port(),if role=="v0"{47805}else{47800});
    }
    let mut p=plan("relay");
    p.kind="pressure".into();
    let table=p.table().unwrap();
    assert_eq!(table.values().sum::<usize>(),14774400);
    assert_eq!(table.len(),900);
    assert_eq!(media::picture(&table,0,31,true).next().unwrap().tier,1);
}

#[tokio::test]
async fn local_catalogue(){
    let mut p=plan("shared");
    p.t0_us=now()-3_000_000;
    let rows=Log::default();
    let sink=collect(&rows);
    let observer=Observer::new(p.number(),now,sink.clone());
    let l=observer.link(false,None,"127.0.0.1:47800".parse().unwrap(),p.drain()).unwrap();
    let mut tracks=Tracks::new(p.number()).unwrap();
    tracks.attach_output(l).unwrap();
    let table=p.table().unwrap();
    media::Work::Media(tracks,None).produce(&p,&table,None,&sink).await.unwrap();
    let log=rows.lock().unwrap();
    assert_eq!(log.iter().filter(|r|r["kind"]=="picture_generation").count(),30);
    let ticks:Vec<_>=log.iter().filter(|r|r["class"]=="tick").collect();
    assert_eq!(ticks.len(),90);
    assert_eq!(ticks[89]["job"],json!([1,0,89]));
    let vis:Vec<_>=log.iter().filter(|r|r["class"]=="visual").collect();
    assert_eq!(vis.len(),960);
    assert_eq!(vis[32]["job"],json!([7,1,0]));
    assert_eq!((vis[32]["n"].as_u64(),vis[33]["n"].as_u64()),(Some(34),Some(35)));
}

#[tokio::test]
async fn local_reports(){
    let mut p=plan("v1");
    p.t0_us=now()-3_000_000;
    let rows=Log::default();
    let sink=collect(&rows);
    let o=Observer::new(p.number(),now,sink.clone());
    let l=o.link(false,Some(1),"127.0.0.1:47800".parse().unwrap(),p.drain()).unwrap();
    let (w,r)=Track::new(wire::namespace(p.number(),true),"view.v1").produce();
    let masks:Vec<_>=(0..30).map(|j|7u16.rotate_left(j)).collect();
    media::Work::Reports(l,w.subgroups().unwrap(),masks.clone()).produce(&p,&Table::new(),None,&sink).await.unwrap();
    let moq_transport::serve::TrackReaderMode::Subgroups(mut groups)=r.mode().await.unwrap() else{panic!()};
    let mut group=groups.next().await.unwrap().unwrap();
    let mut reports=wire::Reports::new(p.number(),1,p.t0_us,30).unwrap();
    for (j,mask) in masks.into_iter().enumerate(){
        let mut obj=group.next().await.unwrap().unwrap();
        let data=obj.read_all().await.unwrap();
        let report=reports.receive(1,j as u64,obj.object_id,&data,now()).unwrap();
        assert_eq!(report.mask,mask);
    }
    let log=rows.lock().unwrap();
    assert_eq!(log.iter().filter(|r|r["kind"]=="offer" && r["class"]=="report").count(),30);
}

#[test]
fn late_ingress(){
    let p=plan("relay");
    let mut empty=Relay::new(26,p.t0_us,30,Table::new(),now,Arc::new(|_|{})).unwrap();
    assert!(!empty.finish_complete().unwrap());
    let mut core=Relay::new(26,p.t0_us,30,p.table().unwrap(),now,Arc::new(|_|{})).unwrap();
    assert!(!core.finish_complete().unwrap());
    for j in 0..90 {
        let tick=wire::Media{tier:0,index:j,length:wire::tick_len(j),t0:p.t0_us};
        let stamp=tick.scheduled();
        core.receive((j,0),tick.encode(stamp).unwrap(),stamp,j as u64,j as u64).unwrap();
    }
    assert!(!core.finish_complete().unwrap());
}

fn anonymous(name:&std::ffi::CStr)->File{
    // SAFETY: a new anonymous file, scoped to this test and its openssl child.
    let fd=unsafe{libc::memfd_create(name.as_ptr(),0)};
    assert!(fd>=3);
    unsafe{File::from_raw_fd(fd)}
}
pub(super) fn disposable()->Result<(File,File)> {
    let cert=anonymous(c"i1-test-cert");
    let key=anonymous(c"i1-test-tls");
    let path=format!("/proc/self/fd/{}",cert.as_raw_fd());
    ensure!(Command::new("openssl").args(["req","-x509","-newkey","ec","-pkeyopt",
        "ec_paramgen_curve:prime256v1","-nodes","-days","1","-subj","/CN=127.0.0.1",
        "-addext","subjectAltName=IP:127.0.0.1","-addext","basicConstraints=critical,CA:FALSE",
        "-keyout",&format!("/proc/self/fd/{}",key.as_raw_fd()),"-out",&path])
        .stderr(Stdio::null()).status()?.success(),"disposable TLS");
    Ok((cert,key))
}

async fn setup(role:&str,pressure:bool)->Result<()>{
    let (cert,key)=disposable()?;
    let path=format!("/proc/self/fd/{}",cert.as_raw_fd());
    let logs=Log::default();
    let sink=collect(&logs);
    let mut a=plan(role);
    let mut b=plan("relay");
    if pressure {for p in [&mut a,&mut b]{p.kind="pressure".into();p.pictures=120;p.t0_us=now()-6_500_000;}}
    let mut client=process(a,sink.clone());
    let mut relay=process(b,sink.clone());
    let (server,rs)=network::endpoint(&relay.plan,&key.as_raw_fd().to_string(),Path::new(&path),&sink)?;
    let (endpoint,cs)=network::endpoint(&client.plan,"-1",Path::new(&path),&sink)?;
    let mut server=server.server.context("listener")?;
    let addr=server.local_addr()?;
    client.plan.ports.insert("relay".into(),addr.port());
    relay.plan.peers.insert(endpoint.client.local_addr()?,role.into());
    let url=format!("https://{addr}/").parse()?;
    let (a,b)=tokio::join!(endpoint.client.connect_native(&url,Some(addr)),server.accept_native());
    let server=b.context("connect")?.0;
    let (source,consumer)=tokio::try_join!(
        client.session(a?.0,(role!="shared").then(||vec![7;if pressure{120}else{30}])),
        async {
            let w=relay.session(server,None).await?;
            ensure!(relay.owner.active()>0,"relay handlers");
            Ok::<_,anyhow::Error>(w)
        }
    )?;
    let upstream=role=="shared";
    assert_eq!(client.sessions[0].aliases().len(),if upstream{0}else{33});
    assert_eq!(relay.sessions[0].aliases().len(),if upstream{33}else{1});
    assert_eq!(client.sessions[0].leases.len(),if upstream{0}else{33},"persistent handles");
    assert_eq!(matches!(source,media::Work::Reports(..)),!upstream);
    assert_eq!(matches!(consumer,media::Work::Controller),!pressure);
    assert!(!rs.snapshot().peers.is_empty() && !cs.snapshot().peers.is_empty());
    let log=logs.lock().unwrap().clone();
    assert_eq!(log.iter().filter(|r|r["kind"]=="socket_arm" && r["requested"]==4194304
        && r["buffers"]==json!([8388608,8388608])).count(),2);
    assert_eq!(log.iter().filter(|r|r["kind"]=="task_start" && r["work"]=="viewer").count(),if upstream{0}else{33});
    assert_eq!(log.iter().filter(|r|r["kind"]=="task_start" && r["work"]=="source").count(),if upstream||pressure{33}else{0});
    assert_eq!(log.iter().filter(|r|r["kind"]=="task_start" && r["work"]==if pressure{"pressure reports"}else{"reports"}).count(),if upstream{0}else{1});
    assert_eq!(log.iter().filter(|r|r["kind"]=="bind").count(),if upstream{66}else{68});
    assert_eq!(log.iter().filter(|r|r["kind"]=="task_start").count(),if upstream{67}else{68});
    assert_eq!(log.iter().filter(|r|r["kind"]=="generator").count(),0);
    let prior=log.iter().filter(|r|r["kind"]=="stats" && r["inventory"]==true).count();
    client.sessions[0].final_sample()?;
    assert_eq!(logs.lock().unwrap().iter().filter(|r|r["kind"]=="stats" && r["inventory"]==true).count(),prior+1,"final inventory");
    // Close empty tracks. A pending future with the correct task label cannot
    // manufacture Done, validator retirement or 33 corresponding releases.
    let mut leases=None;
    if pressure {
        let client_link=client.sessions[0].link.clone();
        let withheld=||Err(anyhow!("fixture withheld"));
        let ((_,a,live),(_,b,_))=tokio::join!(
            client.after_go(source,&cs,withheld()),relay.after_go(consumer,&rs,withheld()));
        assert_eq!(a.unwrap_err().to_string(),"fixture withheld");
        assert_eq!(b.unwrap_err().to_string(),"fixture withheld");
        assert!(tokio::time::timeout(Duration::from_millis(5),client_link.readers_done()).await.is_ok(),
                "reader drain fence");
        leases=Some(live);
    }else{
        drop(source);
        drop(consumer);
        if upstream {let _=relay.owner.shutdown(now()+600_000).await;}
    }
    if pressure || upstream {
        let deadline=now()+600_000;
        while upstream && now()<deadline {
            if logs.lock().unwrap().iter().filter(|r|r["kind"]=="drained").count()==33 {break;}
            sleep(Duration::from_millis(2)).await;
        }
        let rows=logs.lock().unwrap().clone();
        let count=|kind:&str|rows.iter().filter(|r|r["kind"]==kind).count();
        assert_eq!(count("generator"),0);
        assert_eq!(count("fence"),if upstream{33}else{34},"serve termination");
        assert_eq!(count("drained"),33,"readers consumed end");
        for acquired in [false,true]{
            let ids=rows.iter().filter(|r|r["kind"]=="lease" && r["add"]==acquired)
                .map(|r|r["id"].as_u64().unwrap()).collect::<std::collections::BTreeSet<_>>();
            assert_eq!(ids.len(),33,"lease evidence");
        }
        if pressure {
            assert_eq!(leases.unwrap()["viewer_leases"],0,"actual lease retirement");
            assert_eq!(count("io_stopped"),2,"IO joined");
            assert_eq!(count("owner_join"),2,"both owners");
            assert_eq!(count("connection_end"),2,"final endpoints");
            let last=rows.iter().rposition(|r|r["kind"]=="owner_join").unwrap();
            assert!(!rows.iter().any(|r|r["kind"]=="task_end" && r["result"]=="aborted"),"no pending handler");
            assert_eq!(count("retire"),33,"aliases retired");
            assert_eq!(count("receiver_inventory"),1,"positive receiver inventory");
            assert_eq!(count("task_end"),68,"pressure handler returned");
            assert!(rows[last..].iter().filter(|r|r["kind"]=="stats" && r["inventory"]==true).count()>=4,"post owner samples");
        }
    }
    Ok(())
}
#[tokio::test]
async fn upload_setup_only(){
    tokio::time::timeout(Duration::from_secs(3),setup("shared",false)).await.unwrap().unwrap();
}
#[tokio::test]
async fn reverse_setup_only(){
    tokio::time::timeout(Duration::from_secs(3),setup("v1",false)).await.unwrap().unwrap();
}

#[tokio::test]
async fn due_snapshots(){
    let mut p=plan("relay");
    p.t0_us=now()-1_600_000;
    let log=Log::default();
    let sink=collect(&log);
    let mut core=Relay::new(26,p.t0_us,30,Table::new(),now,sink.clone()).unwrap();
    let (_owner,readers)=core.register(0).unwrap();
    for j in 0..90{
        let m=wire::Media{tier:0,index:j,length:wire::tick_len(j),t0:p.t0_us};
        let stamp=now();
        core.receive((j,0),m.encode(stamp).unwrap(),stamp,j as u64,j as u64).unwrap();
    }
    let relay=Arc::new(Mutex::new(core));
    media::Work::Controller.produce(&p,&Table::new(),Some(&relay),&sink).await.unwrap();
    assert_eq!(log.lock().unwrap().iter().filter(|r|r["kind"]=="snapshot").count(),30);
    assert!(readers[0].is_closed());
    media::audit(&relay).unwrap();
    assert_eq!(log.lock().unwrap().iter().filter(|r|r["kind"]=="join_state").count(),30);
}

#[test]
fn socket_export(){
    let mut f=Fence::default(); f.at=88; f.stopped=true;
    let mut counters=moq_native_ietf::i1_socket::Peer::default();
    counters.unread.bytes=91;
    counters.read.datagrams=2;
    counters.sent.bytes=600;
    f.peers.insert("127.0.0.1:47800".parse().unwrap(),counters);
    let log=Log::default();
    network::record(&f,"final",&collect(&log));
    let rows=log.lock().unwrap();
    assert_eq!(rows.len(),1);
    assert_eq!(rows[0]["kind"],"socket_counts");
    assert_eq!(rows[0]["read"][1],2);
    assert_eq!(rows[0]["unread"][0],91);
    assert_eq!(rows[0]["sent"][0],600);
    assert_eq!(rows[0]["stopped"],true);
}

#[test]
fn preserve_failure(){
    let mut status=Ok(());
    retain(&mut status,Err(anyhow!("decode")));
    retain(&mut status,Ok(()));
    retain(&mut status,Err(anyhow!("fence")));
    assert_eq!(status.unwrap_err().to_string(),"decode");
}

#[test]
fn boot_clock(){
    let p=plan("shared");
    let log=Log::default();
    let sink=collect(&log);
    bootstrap(&sink,"test",1,2,3,4,56);
    assert_eq!(p.drain(),p.t0_us+4_000_000);
    ready(&p,&sink,1,p.t0_us-2_000_000).unwrap();
    assert!(ready(&p,&sink,1,p.t0_us-1_999_999).is_err());
    assert!(armed(&p,&sink,"other",p.t0_us-1).is_err());
    assert!(armed(&p,&sink,&p.run,p.t0_us).is_err());
    armed(&p,&sink,&p.run,p.t0_us-1).unwrap();
    let rows=log.lock().unwrap();
    assert_eq!(rows[0]["hash"],"test");
    assert_eq!(rows[0]["read"],3);
    assert_eq!(rows[0]["workers"],2);
    assert_eq!(rows[1]["sessions"],1);
    assert_eq!(rows[3]["t0"],p.t0_us);
}

#[tokio::test]
async fn socket_barrier(){
    let dir=std::env::temp_dir().join(format!("lite-barrier-{}",std::process::id()));
    fs::create_dir(&dir).unwrap();
    File::create_new(dir.join("drain")).unwrap();
    let udp=UdpSocket::bind("127.0.0.1:0").unwrap();
    let sock=Socket::arm(&udp).unwrap();
    sock.fence_destination("127.0.0.1:47800".parse().unwrap()).unwrap();
    let log=Log::default();
    network::settle(&sock,sock.snapshot(),"shared",&collect(&log),now()+2_000_000,&dir).unwrap();
    fs::remove_file(dir.join("drain")).unwrap();
    fs::remove_file(dir.join("shared.quiet")).unwrap();
    fs::remove_dir(dir).unwrap();
    let rows=log.lock().unwrap();
    assert_eq!(rows[0]["phase"],"D");
    assert_eq!(rows[1]["kind"],"quiescent");
    assert_eq!(rows[2]["phase"],"final");
    assert_eq!(rows[2]["stopped"],true);
}

#[tokio::test]
async fn pressure_setup_only(){
    tokio::time::timeout(Duration::from_secs(3),setup("v0",true)).await.unwrap().unwrap();
}

#[tokio::test]
async fn lite_failure_eight(){
    let mut p=plan("shared");
    p.t0_us=now()-5_000_000;
    let log=Log::default();
    let sink=collect(&log);
    let l=Observer::new(26,now,sink.clone()).link(false,None,"127.0.0.1:47800".parse().unwrap(),p.drain()).unwrap();
    let mut table=p.table().unwrap();
    table.insert((8,17),1);
    let mut tracks=Tracks::new(26).unwrap();
    tracks.attach_output(l).unwrap();
    let failed=media::Work::Media(tracks,None).produce(&p,&table,None,&sink).await;
    assert!(failed.is_err(),"production error retained");
    let rows=log.lock().unwrap();
    assert_eq!(rows.iter().filter(|r|r["class"]=="tick").count(),90,"tick join");
    assert_eq!(rows.iter().filter(|r|r["skipped"]==true).count(),22*32,"skipped suffix");
    assert_eq!(rows.iter().filter(|r|r["kind"]=="generator").count(),1050,"ledger");
}

#[tokio::test]
async fn lite_failed_cleanup(){
    let mut p=plan("shared");
    p.t0_us=now()-5_000_000;
    let log=Log::default();
    let sink=collect(&log);
    let udp=UdpSocket::bind("127.0.0.1:0").unwrap();
    let socket=Socket::arm(&udp).unwrap();
    socket.fence_destination("127.0.0.1:47800".parse().unwrap()).unwrap();
    let mut proc=process(p,sink.clone());
    let mut tracks=Tracks::new(26).unwrap();
    let link=proc.observer.link(false,None,"127.0.0.1:47800".parse().unwrap(),proc.plan.drain()).unwrap();
    tracks.attach_output(link).unwrap();
    Arc::make_mut(&mut proc.table).insert((8,17),1);
    proc.owner.spawn("fixture",async{Ok::<_,&str>(())}).unwrap();
    let (cut,mut status,balances)=proc.after_go(media::Work::Media(tracks,None),&socket,Ok(())).await;
    let dir=std::env::temp_dir().join(format!("lite-cleanup-{}",std::process::id()));
    fs::create_dir(&dir).unwrap();
    settle_attempt(&mut status,&socket,cut,"shared",&sink,now(),&dir);
    assert_eq!(status.unwrap_err().to_string(),"schedule","first failure");
    assert_eq!(balances["readers"],0,"observed balances");
    let rows=log.lock().unwrap().clone();
    let count=|kind:&str|rows.iter().filter(|r|r["kind"]==kind).count();
    assert_eq!(count("generator"),1050,"production invoked");
    assert_eq!(count("task_start"),1);
    assert_eq!(count("owner_join"),1,"owner shutdown");
    assert_eq!(count("task_end"),1,"child terminal");
    assert!(rows.iter().any(|r|r["kind"]=="production_end" && r["failed"]==true),"failed production");
    assert!(rows.iter().any(|r|r["kind"]=="settlement_end" && r["failed"]==true && r["prior_error"]==true),"failed settlement");
}

#[tokio::test]
async fn setup_withholding(){
    let dir=std::env::temp_dir().join(format!("i1-withheld-{}",std::process::id()));
    fs::create_dir(&dir).unwrap();
    fs::write(dir.join("withheld"),"one").unwrap();
    let rows=Log::default();
    let sink=collect(&rows);
    let wait=|run|tokio::time::timeout(Duration::from_millis(15),withheld(&dir,run,&sink));
    assert!(wait("other").await.is_err(),"matching run only");
    assert!(wait("one").await.is_ok(),"withholding returned");
    fs::write(dir.join("go"),"one").unwrap();
    assert!(wait("one").await.is_err(),"cannot withhold go");
    assert_eq!(rows.lock().unwrap()[0]["kind"],"setup_withheld","withholding record");
}

#[tokio::test]
async fn cancelled_generator_is_collected(){
    let owner=media::Children::default();
    let (began,start)=tokio::sync::oneshot::channel();
    let (send,wait)=tokio::sync::oneshot::channel::<()>();
    let (ran,effect)=tokio::sync::oneshot::channel();
    let mut parent=Box::pin(media::CHILDREN.scope(owner.clone(),media::join_generators(
        std::future::pending(),async move{
            began.send(()).unwrap();
            wait.await.unwrap();
            ran.send(()).unwrap();
            Ok(())
        })));
    tokio::select!{_=start=>{},_=&mut parent=>panic!("premature generator end")}
    drop(parent);
    let _=send.send(());
    tokio::task::yield_now().await;
    assert!(effect.await.is_err(),"no detached generator effect");
    let jobs=std::mem::take(&mut *owner.lock().unwrap());
    assert_eq!(jobs.len(),1,"single cancelled generator");
    for job in jobs{assert!(job.await.unwrap_err().is_cancelled());}
}

#[tokio::test]
async fn generator_first_failure(){
    let mut finished=false;
    let (tx,rx)=tokio::sync::oneshot::channel();
    let pictures=async{
        rx.await.unwrap();
        tokio::task::yield_now().await;
        finished=true;
        Err(anyhow!("later picture"))
    };
    let ticks=async move{tx.send(()).unwrap();Err(anyhow!("earlier tick"))};
    let first=media::join_generators(pictures,ticks).await;
    assert!(finished,"picture sibling joined");
    assert_eq!(first.unwrap_err().to_string(),"earlier tick","first generator failure");
    let (tx,rx)=tokio::sync::oneshot::channel();
    let pictures=async move{tx.send(()).unwrap();Err(anyhow!("first picture"))};
    let joined=Arc::new(std::sync::atomic::AtomicBool::new(false));
    let witness=joined.clone();
    let ticks=async move{
        rx.await.unwrap();
        sleep(Duration::from_millis(10)).await;
        witness.store(true,std::sync::atomic::Ordering::SeqCst);
        Err(anyhow!("second tick"))
    };
    let first=media::join_generators(pictures,ticks).await;
    assert!(joined.load(std::sync::atomic::Ordering::SeqCst),"tick error joined");
    assert_eq!(first.unwrap_err().to_string(),"first picture","picture failure retained");
    let panic=media::join_generators(async{Ok(())},async{panic!("tick panic")}).await;
    assert!(panic.is_err(),"failed join surfaced");
}

#[tokio::test(flavor="multi_thread",worker_threads=2)]
async fn aligned_ticks_progress_during_picture_hold(){
    let mut p=plan("shared");
    p.t0_us=now()-5_000_000;
    let log=Log::default();
    let record=collect(&log);
    let (tx,rx)=std::sync::mpsc::channel();
    let rx=Mutex::new(rx);
    let (started,hold)=std::sync::mpsc::channel();
    let hold=Mutex::new(hold);
    let sink:Sink=Arc::new(move|row|{
        // After picture zero, outside Tracks. Block this thread until the
        // next two aligned tick offers, even when all pictures are overdue.
        if row["kind"]=="picture_generation" && row["index"]==0 {
            started.send(()).unwrap();
            rx.lock().unwrap().recv_timeout(Duration::from_secs(2)).expect("independent tick progress");
        }
        if row["kind"]=="tick_generation" && row["index"]==3{
            hold.lock().unwrap().recv_timeout(Duration::from_secs(2)).unwrap();
        }
        if row["kind"]=="offer" && row["job"]==json!([1,0,6]){tx.send(()).unwrap();}
        record(row);
    });
    let l=Observer::new(26,now,sink.clone()).link(false,None,"127.0.0.1:47800".parse().unwrap(),p.drain()).unwrap();
    let mut tracks=Tracks::new(26).unwrap();
    tracks.attach_output(l).unwrap();
    let mut table=p.table().unwrap();
    table.insert((8,17),1);
    let status=media::Work::Media(tracks,None).produce(&p,&table,None,&sink).await;
    assert!(status.is_err(),"loaded failure");
    let rows=log.lock().unwrap();
    let ticks:Vec<_>=rows.iter().filter(|r|r["kind"]=="tick_generation").collect();
    assert_eq!(ticks.len(),90,"tick generation ledger");
    for (j,r) in ticks.iter().enumerate(){
        assert_eq!(r["index"],j,"ordered ticks");
        if j%3==0{
            let scheduled=g(p.t0_us,j/3);
            assert_eq!(r["scheduled"],scheduled,"aligned tick schedule");
            assert_eq!(r["slip"],r["at"].as_u64().unwrap()-scheduled,"aligned tick slip");
        }
    }
    let offers:Vec<_>=rows.iter().filter(|r|r["kind"]=="offer" && r["class"]=="tick")
        .map(|r|r["job"][2].as_u64().unwrap()).collect();
    assert_eq!(offers,(0..90).collect::<Vec<_>>(),"ordered offers");
    assert_eq!(rows.iter().filter(|r|r["skipped"]==true).count(),704,"loaded skipped suffix");
}

use i1::dispatch as d;
use std::os::unix::net::UnixDatagram;
use moq_transport::serve::TrackReaderMode;

fn w2_plan(fixture:d::Fixture,arm:Option<d::Arm>)->Arc<d::Plan>{
    let rows=if fixture==d::Fixture::Pressure{vec![]}else{vec![[[101,7];16];15]};
    d::Plan::new(26,1,"a".repeat(64),fixture,arm,&rows,10).unwrap()
}
#[derive(Default)]
struct W2Capture(Mutex<Vec<Value>>);
impl d::Capture for W2Capture {
    fn now(&self)->u64{1_000_001}
    fn record(&self,at:u64,row:Value)->d::Ref{
        let mut log=self.0.lock().unwrap();
        let seq=log.len()+1; log.push(json!([seq,at,"W2",row]));
        d::Ref{role:"source".into(),seq:log.len() as u64}
    }
    fn sha256(&self,data:&[u8])->String{format!("{:x}",Sha256::digest(data))}
}
impl W2Capture{
    fn rows(&self,kind:&str)->Vec<Value>{
        self.0.lock().unwrap().iter().filter(|row|row[3]["kind"]==kind).map(|r|r[3].clone()).collect()
    }
}
#[test]
fn w2_topology(){
    use controller::Setup;
    let p=w2_plan(d::Fixture::LifeA,Some(d::Arm::L1));
    let up=Setup::for_peer(&p,None).unwrap();
    assert!(!up.proxy);
    assert_eq!(up.media.len(),33);
    assert_eq!(up.media[32],(65,32));
    for v in 0..3{
        let c=Setup::for_peer(&p,Some(v)).unwrap();
        assert_eq!((c.publish,c.limit,c.proxy),(Some(66),100,false));
    }
    let p=w2_plan(d::Fixture::Pressure,None);
    assert_eq!((p.count(),p.table().len(),p.table().values().sum::<usize>()),(120,900,14_774_400));
    assert_eq!(p.table().keys().next(),Some(&(30,1)));
    assert_eq!(p.table().keys().last(),Some(&(119,10)));
    assert!(Setup::for_peer(&p,None).is_err());
    assert!(Setup::for_peer(&p,Some(1)).is_err());
    assert!(Setup::for_peer(&p,Some(0)).unwrap().proxy);
    let mut rows=vec![[[0;2];16];15];
    for row in &mut rows{for t in [1,2,5,7,9]{row[t]=[100,3];}}
    let sub=d::Plan::new(26,1,"a".repeat(64),d::Fixture::Concurrent,Some(d::Arm::Sub),&rows,0).unwrap();
    let c=Setup::for_peer(&sub,Some(0)).unwrap();
    assert_eq!((c.proxy,c.publish,c.limit),(true,Some(18),8192));
    assert_eq!(c.media,[(0,0),(2,3),(4,4),(6,5),(8,6),(10,11),(12,12),(14,15),(16,16)]);
    for v in [1,2]{
        let fast=Setup::for_peer(&sub,Some(v)).unwrap();
        assert_eq!((fast.publish,fast.limit,fast.proxy),(Some(66),8192,false));
    }
    assert_ne!(wire::i2_namespace(26,true),wire::i2_namespace(26,false));
    assert_ne!(wire::i2_namespace(26,true),wire::namespace(26,true));
    assert_ne!(wire::i2_namespace(26,false),wire::i2_namespace(27,false));
    assert_eq!(Tracks::i2(26).unwrap().readers[1].namespace,wire::i2_namespace(26,false));
}
#[test]
fn w8_golden_b_channel(){
    let p=w2_plan(d::Fixture::LifeB,Some(d::Arm::L1));
    let (a,b)=UnixDatagram::pair().unwrap();
    let relay=controller::Barrier::new(p.clone(),Arc::new(W2Capture::default()),b).unwrap();
    for (name,bit,partial) in [("visible.bin",1,None),("partial.bin",2,Some(p.table()[&(3,7)]-1))]{
        relay.signal((3,7),partial).unwrap();
        let mut bytes=[0;12];
        assert_eq!(a.recv(&mut bytes).unwrap(),11);
        assert_eq!(&bytes[..8],&p.run.to_le_bytes());
        assert_eq!(&bytes[8..11],&[3,7,bit]);
        release::golden(name,&bytes[..11]);
    }
}
#[tokio::test]
async fn w2_source_split_and_independent_ticks(){
    let p=w2_plan(d::Fixture::LifeB,Some(d::Arm::L1));
    let sink=Arc::new(W2Capture::default());
    let (a,b)=UnixDatagram::pair().unwrap();
    let source=controller::Barrier::new(p.clone(),sink.clone(),a).unwrap();
    let relay=controller::Barrier::new(p.clone(),sink.clone(),b).unwrap();
    let tracks=Tracks::i2(p.run).unwrap();
    let obj=tracks.readers[7].clone();
    let ticks=tracks.readers[0].clone();
    let tracks=Arc::new(Mutex::new(tracks));
    let task=tokio::spawn(controller::source(p.clone(),sink.clone(),tracks,Some(source)));
    let TrackReaderMode::Subgroups(mut groups)=obj.mode().await.unwrap() else{panic!()};
    let mut group=loop{
        let g=groups.next().await.unwrap().unwrap();
        if g.group_id==3{break g;}
    };
    let mut object=group.next().await.unwrap().unwrap();
    assert!(relay.signal((3,8),None).is_err());
    assert!(relay.signal((3,7),Some(0)).is_err());
    assert!(relay.signal((3,7),Some(32)).is_err());
    assert!(relay.signal((3,7),Some(p.table()[&(3,7)])).is_err());
    assert!(relay.signal((3,8),Some(33)).is_err());
    relay.signal((3,7),None).unwrap();
    let chunk=object.read().await.unwrap().unwrap();
    assert_eq!(chunk.len(),object.size-1);
    // Read the actual ordered stream while the picture is blocked.
    tokio::time::timeout(Duration::from_secs(2),async{
        let TrackReaderMode::Subgroups(mut groups)=ticks.mode().await.unwrap() else{panic!()};
        let mut tick=groups.next().await.unwrap().unwrap();
        assert_eq!(tick.group_id,0);
        for j in 0..90{
            let mut object=tick.next().await.unwrap().unwrap();
            assert_eq!(object.object_id,j as u64);
            let bytes=object.read().await.unwrap().unwrap();
            let media=wire::Media{tier:0,index:j,length:wire::tick_len(j),t0:p.t0};
            assert_eq!(bytes,media.encode(1_000_001).unwrap());
        }
        assert_eq!(tick.latest(),Some(89));
    }).await.unwrap();
    assert_eq!(sink.rows("Generation").len(),94);
    assert!(tokio::time::timeout(Duration::from_millis(2),object.read()).await.is_err());
    relay.signal((3,7),Some(chunk.len())).unwrap();
    assert_eq!(object.read().await.unwrap().unwrap().len(),1);
    task.await.unwrap().unwrap();
    let rows=sink.rows("Generation");
    assert_eq!(rows.len(),120);
    let pictures:Vec<_>=rows.iter().filter(|r|r["schedule"]["key"]["media"]=="picture").collect();
    for (i,r) in pictures.iter().enumerate(){
        assert_eq!(r["schedule"]["key"]["index"],i);
        assert_eq!(r["schedule"]["event"],i+1);
        assert_eq!(r["schedule"]["scheduled_us"],p.due(i));
    }
    assert_eq!(sink.rows("Barrier").iter().map(|x|x["signal"].clone()).collect::<Vec<_>>(),
        [json!("visible"),json!("partial"),json!("release_chunk")]);
    let (a,_b)=UnixDatagram::pair().unwrap();
    let direct=w2_plan(d::Fixture::LifeA,Some(d::Arm::L1));
    assert!(controller::Barrier::new(direct,sink.clone(),a).is_err());
}

#[derive(Default)]
struct W2Wire {offers:Vec<(u64,usize,usize)>,decisions:Vec<usize>}
impl controller::ViewerWire for W2Wire{
    fn names(&self)->d::Names{Default::default()}
    fn controls(&mut self,d:&d::Intent,next:&mut dyn FnMut()->i1::Result<d::Order>)->i1::Result<()>{
        assert!(next()?.seq>d.decision.unwrap().seq);
        self.decisions.push(d.version["picture"].as_u64().unwrap() as usize);
        Ok(())
    }
    fn meter(&mut self,id:u64,j:usize,n:usize)->i1::Result<()>{
        self.offers.push((id,j,n));
        if j==1{return Err("offer failed")}
        Ok(())
    }
}
#[tokio::test]
async fn w2_fifo_terminal_progress(){
    let mut f=[[0;2];16];
    f[..5].fill([100,8]);
    let p=d::Plan::new(26,1,"a".repeat(64),d::Fixture::Comparison,Some(d::Arm::Sub),&[f;15],0).unwrap();
    let (writer,reader)=Track::new(wire::i2_namespace(26,true),"view.v0").produce();
    let mut groups=writer.subgroups().unwrap();
    let sink=Arc::new(W2Capture::default());
    let viewer=Arc::new(Mutex::new(controller::Viewer{local:d::Local::new(p.clone(),0,sink.clone()).unwrap(),
        wire:W2Wire::default(),fifo:groups.append(0).unwrap()}));
    {
        let mut v=viewer.lock().unwrap();
        v.sample(0,7).unwrap();
        assert_eq!(v.sample(1,7),Err("offer failed"));
        // The failed meter must fence the FIFO without an external terminal.
        assert_eq!(v.sample(2,7),Err("terminal"));
        assert_eq!(v.fifo.len(),1);
        assert_eq!(v.wire.offers,[(18,0,32),(18,1,32)]);
        v.decision(0).unwrap();
        assert_eq!(v.wire.decisions,[0]);
    }
    let TrackReaderMode::Subgroups(mut reader)=reader.mode().await.unwrap() else{panic!()};
    let mut group=reader.next().await.unwrap().unwrap();
    let value=tokio::time::timeout(Duration::from_secs(1),group.read_next()).await.unwrap().unwrap().unwrap();
    assert_eq!(value.as_ref(),Report{viewer:0,run:26,j:0,mask:7,sample_us:1,generation_us:1_000_001,read_us:0}.encode());
    assert_eq!(group.latest(),Some(0));
    assert_eq!(sink.rows("ReportCommit").len(),1);
    assert_eq!(sink.rows("ReportFailure").len(),2);
    assert_eq!(sink.rows("ReportSample")[1]["fifo"],"failed");
    assert_eq!(sink.rows("ReportSample")[2]["fifo"],"terminal");
    let (w,_reader)=Track::new(wire::i2_namespace(26,true),"view.v0").produce();
    let mut groups=w.subgroups().unwrap();
    let log=Arc::new(Mutex::new(Vec::new()));
    let target=log.clone();
    let clock:d::Sink=Arc::new(controller::Recorder(Arc::new(move|at,x|{
        let mut log=target.lock().unwrap();
        let seq=log.len()+1;
        log.push(json!([seq,at,"W2",x]));
        d::Ref{role:"v0".into(),seq:seq as u64}
    })));
    assert_eq!(clock.sha256(b"abc"),"ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad");
    let local=d::Local::new(p.clone(),0,clock).unwrap();
    let state=Arc::new(Mutex::new(controller::Viewer{local,wire:W2Wire::default(),fifo:groups.append(0).unwrap()}));
    let error=controller::viewer(p,0,state.clone(),vec![7;420]).await.unwrap_err();
    assert_eq!(error.to_string(),"offer failed");
    let v=state.lock().unwrap();
    assert_eq!(v.wire.decisions,(0..420).collect::<Vec<_>>());
    assert_eq!(v.wire.offers,[(18,0,32),(18,1,32)]);
    assert_eq!(v.fifo.len(),1);
    let rows=log.lock().unwrap();
    assert_eq!(rows.iter().filter(|r|r[3]["kind"]=="ReportSample").count(),420);
    if std::env::var_os("W2_EXPORT_SYNTHETIC").is_some(){
        for row in rows.iter(){println!("W2_EVENT {row}");}
    }
}

#[tokio::test]
async fn w2_relay_ports(){
    let sink=Arc::new(W2Capture::default());
    let stamp=1_000_000;
    let mut row=[[0;2];16];
    row[..8].fill([101,2]);
    let p=d::Plan::new(26,stamp,"b".repeat(64),d::Fixture::Comparison,Some(d::Arm::Fresh),&[row;15],0).unwrap();
    let hub=Mutex::new(d::Fanout::new(p.clone(),sink.clone()).unwrap());
    let owner=hub.lock().unwrap().viewer(0).unwrap();
    let record=Report{run:26,viewer:0,j:0,mask:7,sample_us:stamp,generation_us:stamp,read_us:stamp};
    let evidence=|seq|d::Ref{role:"wire".into(),seq};
    let refs=d::Receipt{generation:evidence(1),read:evidence(2),validation:evidence(3)};
    controller::report(&owner,0,0,0,&record.encode(),stamp,refs).await.unwrap();
    let read=|tick:bool|d::Read{stream:2,complete:evidence(4),complete_us:stamp,work:json!({
        "logical":p.key(None,if tick{"tick"}else{"visual"},0,if tick{None}else{Some(1)}),
        "binding":{"session":{"run":"000000000000001a","connection":0,"client_session":1,"relay_session":2},
            "initiator":"relay_to_source","data_direction":"source_to_relay",
            "request":if tick{1}else{3},"alias":if tick{1}else{3},"incarnation":1,
            "track":if tick{"tick"}else{"pc.t0.base"}},
        "attempt_seq":1,"location":{"group":0,"object":0},"subgroup":0})};
    let obj=wire::Media{tier:0,index:0,t0:stamp,length:208};
    let payload=obj.encode(stamp).unwrap();
    let mut sent=Vec::new();
    let mut ticks=controller::TickDriver::new(&hub.lock().unwrap());
    ticks.tick(0,payload,0,0,read(true),|v,_,_|{sent.push(v);Ok(())}).unwrap();
    ticks.finish().await.unwrap();
    assert_eq!(sent,[0,1,2]);
    owner.lock().unwrap().install(|_|Ok(d::Binding{tier:1,request:2,alias:2,incarnation:1,
        client_session:4,relay_session:5,lower:(0,0),install:evidence(5)})).unwrap();
    let media=wire::Media{tier:1,index:0,t0:stamp,length:82};
    hub.lock().unwrap().visual((0,1),media.encode(stamp).unwrap(),0,0,read(false)).unwrap();
    owner.lock().unwrap().cancel(((0,1),1)).unwrap();
    assert_eq!(sink.rows("Intent").len(),3);
    assert_eq!(sink.rows("Intent").iter().find(|r|r["version"]["viewer"]==0).unwrap()["candidate"]["index"],0);
    // Independently encoded with i1.common.encode on the CommitRef array.
    assert_eq!(sink.rows("DecisionTrigger").iter().find(|r|r["version"]["viewer"]==0).unwrap()["history"]["slice_sha256"],
        "ee41e50c1c03bb69a525c8a26ce7f280bf7766bac69bc6e934f857988de8e67e");
    assert_eq!(sink.rows("Charge").len(),2);
    if std::env::var_os("W2_EXPORT_SYNTHETIC").is_some(){
        for row in sink.0.lock().unwrap().iter(){println!("W2_RELAY {row}");}
    }
    let a=w2_plan(d::Fixture::LifeA,Some(d::Arm::L1));
    let clock:d::Sink=Arc::new(controller::Recorder(Arc::new(|_,_|d::Ref{role:"relay".into(),seq:1})));
    let relay=Mutex::new(d::Fanout::new(a.clone(),clock).unwrap());
    controller::relay_roles(a,&relay,|_,_|None).await.unwrap();
    for v in 0..3{
        let owner=relay.lock().unwrap().viewer(v).unwrap();
        assert!(owner.lock().unwrap().intent(29).is_some());
    }
}

#[tokio::test]
async fn w2_barrier_receiver_requires_both_bits(){
    for challenge in ["partial_only","visible_only","duplicate","foreign"]{
        let p=w2_plan(d::Fixture::LifeB,Some(d::Arm::L1));
        let sink=Arc::new(W2Capture::default());
        let (a,b)=UnixDatagram::pair().unwrap();
        let source=controller::Barrier::new(p.clone(),sink.clone(),a).unwrap();
        let tracks=Tracks::i2(p.run).unwrap();
        let reader=tracks.readers[7].clone();
        let task=tokio::spawn(controller::source(p.clone(),sink.clone(),Arc::new(Mutex::new(tracks)),Some(source)));
        let TrackReaderMode::Subgroups(mut groups)=reader.mode().await.unwrap() else{panic!()};
        let mut group=loop{
            let g=groups.next().await.unwrap().unwrap();
            if g.group_id==3{break g}
        };
        let mut object=group.next().await.unwrap().unwrap();
        assert_eq!(object.read().await.unwrap().unwrap().len(),object.size-1);
        let signal=|run:u64,bit:u8|{
            let mut packet=run.to_le_bytes().to_vec();
            packet.extend([3,7,bit]);
            assert_eq!(b.send(&packet).unwrap(),11);
        };
        let first=if challenge=="partial_only"{2}else{1};
        signal(p.run,first);
        assert!(tokio::time::timeout(Duration::from_millis(10),object.read()).await.is_err());
        match challenge{
            "duplicate"=>{signal(p.run,1);signal(p.run,2);}
            "foreign"=>signal(p.run+1,2),
            _=>signal(p.run,3-first),
        }
        let result=tokio::time::timeout(Duration::from_secs(1),task).await.unwrap().unwrap();
        if matches!(challenge,"duplicate"|"foreign"){
            assert_eq!(result.unwrap_err().to_string(),"B signal");
            assert!(sink.rows("Barrier").is_empty());
        }else{
            result.unwrap();
            assert_eq!(object.read().await.unwrap().unwrap().len(),1);
            assert_eq!(sink.rows("Barrier")[0]["signal"],"release_chunk");
        }
    }
}

#[tokio::test]
async fn w2_pressure_controller_reverse_only(){
    let plan=w2_plan(d::Fixture::Pressure,None);
    let log=Arc::new(Mutex::new(Vec::new()));
    let events=log.clone();
    let clock:d::Sink=Arc::new(controller::Recorder(Arc::new(move|at,x|{
        let mut rows=events.lock().unwrap();
        let seq=1+rows.len() as u64;
        rows.push(json!([seq,at,"W2",x]));
        d::Ref{role:"relay".into(),seq}
    })));
    let owner=Mutex::new(d::Relay::new(plan.clone(),0,clock).unwrap());
    for j in 0..120{
        let sample=plan.due(j);
        let b=Report{viewer:0,run:plan.run,j,mask:7,sample_us:sample,generation_us:sample,read_us:sample}.encode();
        let evidence=|seq|d::Ref{role:"wire".into(),seq};
        let k=j as u64;
        let refs=d::Receipt{generation:evidence(3*k+1),read:evidence(3*k+2),validation:evidence(3*k+3)};
        controller::report(&owner,0,k,k,&b,sample,refs).await.unwrap();
    }
    assert_eq!(owner.lock().unwrap().dated().count(),117);
    let rows=log.lock().unwrap();
    assert_eq!(rows.len(),120);
    for (j,row) in rows.iter().enumerate(){
        assert_eq!(row[3]["kind"],"ReportCommit");
        assert_eq!(row[3]["index"],j);
        if std::env::var_os("W2_EXPORT_SYNTHETIC").is_some(){println!("W2_PRESSURE {row}");}
    }
}

fn tick_read(t:u64)->d::Read{
    d::Read{work:Value::Null,stream:2,complete:d::Ref{role:"wire".into(),seq:1},complete_us:t}
}

#[tokio::test]
async fn w2_tick_driver_continues_through_failure(){
    let sink=Arc::new(W2Capture::default());
    let mut row=[[0;2];16];
    row[..8].fill([101,7]);
    let p=d::Plan::new(26,900_000,"a".repeat(64),d::Fixture::Comparison,Some(d::Arm::Fresh),&[row;15],0).unwrap();
    let hub=d::Fanout::new(p.clone(),sink.clone()).unwrap();
    let mut driver=controller::TickDriver::new(&hub);
    let mut sent=vec![];
    // Current-thread runtime: all four ticks submit before any worker runs.
    for j in 0..4{
        let obj=wire::Media{tier:0,index:j,length:wire::tick_len(j),t0:p.t0};
        let result=driver.tick(j,obj.encode(obj.scheduled()).unwrap(),j as u64,j as u64,tick_read(obj.scheduled()),|v,k,_|{
            sent.push((v,k));
            if v==0 && k==0{Err("writer")}else{Ok(())}
        });
        assert_eq!(result.is_err(),j==0);
    }
    assert_eq!(sent.len(),12);
    assert!(sink.rows("Intent").is_empty());
    assert_eq!(driver.finish().await.unwrap_err().to_string(),"writer");
    assert_eq!(sink.rows("Intent").len(),6);
    for v in 0..3{
        assert!(hub.viewer(v).unwrap().lock().unwrap().intent(1).is_some());
    }
}

#[tokio::test]
async fn w2_driver_seals_outside_owner(){
    use std::sync::atomic::{AtomicBool,Ordering::SeqCst};
    struct Cut(u64,AtomicBool,W2Capture);
    impl d::Capture for Cut{
        fn now(&self)->u64{self.0+u64::from(self.1.load(SeqCst))}
        fn record(&self,at:u64,row:Value)->d::Ref{self.2.record(at,row)}
        fn sha256(&self,data:&[u8])->String{self.2.sha256(data)}
    }
    let t=now()+150_000;
    let sink=Arc::new(Cut(t,AtomicBool::new(false),W2Capture::default()));
    let mut row=[[0;2];16];
    row[..8].fill([101,7]);
    let p=d::Plan::new(26,t,"a".repeat(64),d::Fixture::Comparison,Some(d::Arm::Relay),&[row;15],0).unwrap();
    let hub=d::Fanout::new(p,sink.clone()).unwrap();
    let mut driver=controller::TickDriver::new(&hub);
    let obj=wire::Media{tier:0,index:0,length:208,t0:t};
    driver.tick(0,obj.encode(t).unwrap(),0,0,tick_read(t),|_,_,_|Ok(())).unwrap();
    tokio::task::yield_now().await;
    assert!(sink.2.rows("DecisionTrigger").is_empty());
    for v in 0..3{assert!(hub.viewer(v).unwrap().try_lock().is_ok());}
    sink.1.store(true,SeqCst);
    driver.finish().await.unwrap();
    assert_eq!(sink.2.rows("DecisionTrigger").len(),3);
    assert!(sink.2.rows("Intent").iter().all(|x|x["decision"]["at_us"]==t+1));
}

#[tokio::test]
async fn late_shadow_recheck(){
    use std::cell::Cell;
    let mut frame=[[0,0];16];
    frame[0]=[2,1];
    let plan=d::Plan::new(26,1,"a".repeat(64),d::Fixture::Comparison,Some(d::Arm::Fresh),&[frame;15],10).unwrap();
    let rows=Arc::new(Mutex::new(Vec::new()));
    let saved=rows.clone();
    let clock:d::Sink=Arc::new(controller::Recorder(Arc::new(move |_,row|{
        let mut r=saved.lock().unwrap();
        r.push(row);
        d::Ref{role:"relay".into(),seq:r.len() as u64}
    })));
    let owner=Arc::new(Mutex::new(d::Relay::new(plan.clone(),0,clock).unwrap()));
    let attempts=Cell::new(0);
    controller::relay(plan.clone(),owner.clone(),|i|{
        if i!=96{return None}
        attempts.set(attempts.get()+1);
        (attempts.get()==2).then_some(plan.due(i)+150_000)
    }).await.unwrap();
    let log=rows.lock().unwrap();
    let intents:Vec<_>=log.iter().filter(|x|x["kind"]=="Intent").collect();
    assert_eq!(intents.len(),1,"exactly one late proof");
    assert_eq!(intents[0]["version"]["picture"],96);
    assert_eq!(intents[0]["shadow_only"],true);
    assert_eq!(intents[0]["executed"],false);
    assert!(!owner.lock().unwrap().activated(96));
}
