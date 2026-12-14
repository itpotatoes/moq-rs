//! No media sessions are launched by these tests. The real handshake tests
//! exercise one binding direction at a time and stop before the start barrier.
use super::*;
use std::process::{Command,Stdio};

fn plan(role:&str)->Plan{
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
async fn setup(role:&str,pressure:bool)->Result<()>{
    let cert=anonymous(c"i1-test-cert");
    let key=anonymous(c"i1-test-tls");
    let path=format!("/proc/self/fd/{}",cert.as_raw_fd());
    ensure!(Command::new("openssl").args(["req","-x509","-newkey","ec","-pkeyopt",
        "ec_paramgen_curve:prime256v1","-nodes","-days","1","-subj","/CN=127.0.0.1",
        "-addext","subjectAltName=IP:127.0.0.1","-addext","basicConstraints=critical,CA:FALSE",
        "-keyout",&format!("/proc/self/fd/{}",key.as_raw_fd()),"-out",&path])
        .stderr(Stdio::null()).status()?.success(),"disposable TLS");
    let logs=Log::default();
    let sink=collect(&logs);
    let mut a=plan(role);
    let mut b=plan("relay");
    if pressure {for p in [&mut a,&mut b]{p.kind="pressure".into();p.pictures=120;}}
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
        client.session(a?.0,(role!="shared").then(||vec![7;30])),
        async {
            let w=relay.session(server,None).await?;
            ensure!(relay.owner.active()>0,"relay handlers");
            Ok::<_,anyhow::Error>(w)
        }
    )?;
    let upstream=role=="shared";
    assert_eq!(client.sessions[0].aliases().len(),if upstream{0}else{33});
    assert_eq!(relay.sessions[0].aliases().len(),if upstream{33}else{1});
    assert_eq!(client.sessions[0].leases.len(),if upstream{0}else{33});
    assert_eq!(matches!(source,media::Work::Reports(..)),!upstream);
    assert_eq!(matches!(consumer,media::Work::Controller),!pressure);
    assert!(!rs.snapshot().peers.is_empty() && !cs.snapshot().peers.is_empty());
    let log=logs.lock().unwrap().clone();
    assert_eq!(log.iter().filter(|r|r["kind"]=="socket_arm" && r["requested"]==4194304
        && r["buffers"]==json!([8388608,8388608])).count(),2);
    assert_eq!(log.iter().filter(|r|r["kind"]=="task_start" && r["work"]=="viewer").count(),if upstream{0}else{33});
    assert_eq!(log.iter().filter(|r|r["kind"]=="task_start" && r["work"]=="source").count(),if upstream{33}else{0});
    assert_eq!(log.iter().filter(|r|r["kind"]=="task_start" && r["work"]=="reports").count(),if upstream{0}else{1});
    assert_eq!(log.iter().filter(|r|r["kind"]=="bind").count(),if upstream{66}else{68});
    assert_eq!(log.iter().filter(|r|r["kind"]=="task_start").count(),if upstream{67}else{68});
    assert_eq!(log.iter().filter(|r|r["kind"]=="generator").count(),0);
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
