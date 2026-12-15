// RECORD 9. The gauge and the native writer must be joined even on a
// refusal. A sticky trip is observable before the first subsequent sample.
#[test]
fn gauge_write_failure() {
    let _guard=SERIAL.lock().unwrap_or_else(|e|e.into_inner());
    set(T0-3_000_000);
    for fail in [false,true] {
        let dir=fresh();
        if fail{fs::create_dir(dir.join(".v0.gauge")).unwrap();}
        let mut w=Wired::offline(Fake::new(&Log::default()),&dir,"v0",clock,D).unwrap();
        w.resource=Some(7);
        let path=dir.join(if fail{"v0.loss"}else{"v0.gauge"});
        let limit=std::time::Instant::now()+Duration::from_secs(2);
        while !path.exists() && std::time::Instant::now()<limit{std::thread::sleep(Duration::from_millis(1));}
        let result=w.external();
        let status=w.finish(false);
        assert!(path.exists());
        assert_eq!(result.is_err(),fail);
        assert_eq!(status.is_err(),fail);
        assert!(w.gauge.stop.load(SeqCst) && w.gauge.thread.is_none());
        assert!(w.gauge.end().is_err());
        if fail {
            assert_eq!(load(&dir.join("decision.lock"))["state"],"INHIBITED");
            assert_eq!(sealed(&dir)["status"],"failed");
            assert!(fs::metadata(dir.join("v0.completion")).unwrap().len()>0);
        } else {
            let doc=load(&path);
            assert_eq!(doc["role"],"v0");
            assert_eq!(doc["lost"],false);
            assert_eq!(doc["peak_B"],0);
            assert_eq!(doc["high"],0);
            assert!(doc["at"].as_u64().unwrap()>0);
            assert!(!dir.join("v0.loss").exists());
        }
    }
}
#[test]
fn gauge_stop_and_panic() {
    for panic in [false,true] {
        let mut gauge=Gauge{stop:Arc::new(false.into()),thread:Some(std::thread::spawn(move||{
            if panic{panic!("gauge");}
        }))};
        assert_eq!(gauge.end().is_err(),panic);
        assert!(gauge.stop.load(SeqCst) && gauge.thread.is_none());
        assert!(gauge.end().is_err());
    }
}

#[test]
fn seal_readback_tamper() {
    let _guard=SERIAL.lock().unwrap_or_else(|e|e.into_inner());
    set(T0-3_000_000);
    for case in ["good","completion","wrong_role","shared","panic"] {
        let dir=fresh();
        let mut w=Wired::offline(Fake::new(&Log::default()),&dir,"v0",clock,D).unwrap();
        let completion=dir.join("v0.completion");
        let hold=(case=="shared").then(||w.journal.as_ref().unwrap().clone());
        match case {
            "completion"=>fs::write(&completion,b"keep").unwrap(),
            "wrong_role"=>{
                std::os::unix::fs::symlink("v0",dir.join("v1")).unwrap();
                w.name="v1";
            }
            "panic"=>{
                w.gauge.end().unwrap();
                w.gauge.thread=Some(std::thread::spawn(||panic!("lost gauge")));
            }
            _=>{}
        }
        let result=w.finish(false);
        drop(hold);
        assert_eq!(result.is_ok(),case=="good","{case}");
        if case=="completion"{assert_eq!(fs::read(&completion).unwrap(),b"keep");}
        if case=="wrong_role"{assert!(!dir.join("v1.completion").exists());}
        if matches!(case,"good"|"panic") {
            let bytes=fs::read(dir.join("v0/seal")).unwrap();
            let seal=sealed(&dir);
            assert_eq!(seal["status"],if case=="good"{"closed"}else{"failed"});
            let expected=json!({"version":"mv.i2.completion.1","run":RUN,"role":"v0","at":clock(),
                "seal_sha256":sha256(&bytes),"reserved_B":2<<20,"encoded_B":seal["encoded_B"]});
            assert_eq!(fs::read(completion).unwrap(),encode(&expected).unwrap());
        }
    }
}

#[test]
fn cancelled_handshake_inventory() {
    let _guard=SERIAL.lock().unwrap_or_else(|e|e.into_inner());
    let dir=fresh();
    let p=participant(&dir);
    let rt=tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap();
    for offset in [0,1] {
        set(T0-2_000_000+offset);
        let mut polls=0;
        let result=setup_wait(&rt,&p,async{polls+=1;17});
        assert_eq!(polls,usize::from(offset==0));
        if offset==0{assert!(matches!(result,Ok(17)));}
        else{assert!(matches!(result,Err((Some("setup"),_))));}
    }
    set(T0-2_000_000);
    let result=setup_wait(&rt,&p,async{
        set(T0-1_999_999);
        tokio::time::sleep(Duration::from_millis(25)).await;
    });
    assert!(matches!(result,Err((Some("setup"),_))));
    set(T0-2_000_000);
    File::create_new(dir.join("safety-stop.json")).unwrap();
    assert!(matches!(setup_wait(&rt,&p,async{}),Err((None,_))));
}

#[test]
fn endpoint_shutdown_and_disposal() {
    let _guard=SERIAL.lock().unwrap_or_else(|e|e.into_inner());
    set(D+1);
    let (cert,_key)=crate::tests::disposable().unwrap();
    let path=format!("/proc/self/fd/{}",cert.as_raw_fd());
    for (released,live,count) in [(false,false,0),(true,false,0),(true,true,0),(false,false,1),(true,false,1)] {
        let dir=fresh();
        let log=Log::default();
        let mut fake=Fake::new(&log);
        let link=Observer::new(0xc1,clock,Arc::new(|_|{}))
            .link(false,Some(0),"127.0.0.1:1".parse().unwrap(),D+100).unwrap();
        fake.link=Some(link.clone());
        let hold=live.then(||link.clone());
        drop(link);
        let mut w=Wired::offline(fake,&dir,"v0",clock,D).unwrap();
        let records=Arc::new(Mutex::new(Vec::<Value>::new()));
        let out=records.clone();
        let sink:Sink=Arc::new(move|row|out.lock().unwrap().push(row));
        let plan=crate::tests::plan("v0");
        assert_eq!(plan.ports["v0"],0);
        let (q,socket)={
            let _guard=w.runtime().unwrap().enter();
            network::endpoint(&plan,"-1",Path::new(&path),&sink).unwrap()
        };
        w.endpoint=Some((Owned::empty(socket,sink,count),q));
        w.sessions=count;
        File::create_new(dir.join("drain")).unwrap();
        let result=w.finish(released);
        drop(hold);
        let ok=!live && count==0;
        assert_eq!(result.is_ok(),ok,"{released} {live} {count}");
        assert_eq!(dir.join("v0.quiet").exists(),released && ok);
        assert_eq!(sealed(&dir)["status"],if ok{"closed"}else{"failed"});
        assert!(w.endpoint.is_none() && w.runtime.is_none() && w.owner.is_none() && w.journal.is_none());
        let rows=records.lock().unwrap();
        assert_eq!(rows.iter().any(|r|r["kind"]=="i2_disposals"),released && !live);
        assert_eq!(rows.iter().any(|r|r["kind"]=="settlement_end"),released && ok);
        let shard=dir.join("v0/00000.i1");
        let journal=if released && !live{
            assert!(!shard.exists());
            String::new()
        }else{fs::read_to_string(shard).unwrap()};
        assert_eq!(journal.contains("i2_disposals"),!released || live);
        assert_eq!(log.lock().unwrap().iter().any(|s|s=="finish after D true"),released);
    }
}

#[test]
fn barrier_wrong_scope() {
    use std::os::unix::net::UnixDatagram;
    let dir=fresh();
    reserve(&dir);
    let mut d=desc("relay","pressure.v1");
    let (a,b)=UnixDatagram::pair().unwrap();
    use std::os::fd::IntoRawFd;
    let raw=a.into_raw_fd();
    d.fd=raw+1;
    d.tls=raw+2;
    d.barrier_fd=Some(raw);
    let r=Wired::bind(&d,config(json!({"127.0.0.1:47802":"v0"})),&dir);
    // The validation refusal precedes the ownership transfer. The isolated
    // mutant that transfers this descriptor must never double-close it.
    assert_eq!(b.send(b"open").ok(),Some(4));
    // SAFETY: the peer accepted the datagram and raw is its sole endpoint.
    drop(unsafe{UnixDatagram::from_raw_fd(raw)});
    assert!(r.is_err());
    assert!(!dir.join("relay").exists());
}

#[test]
fn relay_owner_dispatches_coverage() {
    let _guard=SERIAL.lock().unwrap_or_else(|e|e.into_inner());
    let dir=fresh();
    set(T0-3_000_000);
    let mut p=participant(&dir);
    let g=BTreeMap::from([("clock".into(),1)]);
    p.ready(&g,&[GRANT]).unwrap();
    set(T0-1_000_000);
    let refs=json!({"v0":sha256(&fs::read(dir.join("v0.ready")).unwrap())});
    let mut doc=json!({"run":RUN,"t0":T0,"manifest":"b".repeat(64),"version":VERSION,
        "ready":refs,"at":clock(),"quota":{}});
    doc["id"]=sha256(&encode(&doc).unwrap()).into();
    fs::write(dir.join("release.staged"),encode(&doc).unwrap()).unwrap();
    release::decision::publish(&dir,clock());
    let release::Poll::Released(grant)=p.poll().unwrap() else{panic!("missing publication")};
    let rows=Arc::new(Mutex::new(Vec::new()));
    let out=rows.clone();
    let mut frames=[[[0usize;2];16];15];
    for row in &mut frames{row[..4].fill([8,2]);}
    let config=json!({"schema":"mv.i2.1","kind":"comparison.v1","role":"relay",
        "run":RUN,"pictures":420,"clock":"CLOCK_MONOTONIC","t0_us":T0,"policy":"FILTER-RELAY",
        "phase":0,"rows":frames,"transport":{"max_request_id":8192}});
    let mut relay=Role::prepare(&config,"d".repeat(64),"relay",None,
        Arc::new(move|v|out.lock().unwrap().push(v)),clock,None).unwrap();
    relay.establish_anchor_fixture();
    let rt=tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap();
    set(T0+17_000_001);
    TEST_SCHEDULE.set(Some(clock()));
    let result=Owner::produce(&mut relay,&rt,&grant,None);
    TEST_SCHEDULE.set(None);
    assert!(result.is_ok(),"{result:?}");
    assert_eq!(Owner::generated(&relay),(0,None));
    assert!(Owner::finish(relay,&rt).is_ok());
    let log=rows.lock().unwrap();
    let mut viewers=log.iter().filter(|r|r["kind"]=="AnchorCoverage")
        .map(|r|(r["viewer"].as_u64().unwrap(),r["picture"].as_u64().unwrap())).collect::<Vec<_>>();
    viewers.sort_unstable();
    assert_eq!(viewers,[(0,0),(1,0),(2,0)]);
    assert_eq!(log.iter().filter(|r|r["kind"]=="ScheduleClose" && r["reason"]=="returned").count(),1);
}

#[test]
fn cancelled_endpoint_child() {
    use std::os::unix::fs::symlink;
    fn advance()->u64 { CLK.fetch_add(1,SeqCst) }
    const CASE:&str="W8_CANCELLED_ENDPOINT_TEST";
    if let Ok(case)=std::env::var(CASE) {
        let dir=std::env::current_dir().unwrap();
        let relay=case=="accept";
        let name=if relay{"relay"}else{"v0"};
        let (cert,key)=crate::tests::disposable().unwrap();
        symlink(format!("/proc/self/fd/{}",cert.as_raw_fd()),dir.join("loopback.pem")).unwrap();
        // This datagram sink never answers. A client may start a synthetic
        // handshake but no transport session or media is established.
        let sink=std::net::UdpSocket::bind((Ipv4Addr::LOCALHOST,0)).unwrap();
        let addr=sink.local_addr().unwrap();
        let mut d=desc(name,"pressure.v1");
        d.t0=now()+5_000_000;
        d.watchdog=d.t0+8_000_000;
        let mut doc=config(json!({addr.to_string():"v0"}));
        doc["t0_us"]=json!(d.t0);
        if relay {
            d.tls=key.as_raw_fd();
        } else {
            doc["role"]=json!(name);
            doc["ports"]=json!({"relay":addr.port(),"v0":0});
            doc["peers"]=json!({});
            doc["report_masks"]=json!(vec![7;120]);
            doc["report_id"]=json!(66);
        }
        assert_eq!(doc["ports"][name],0);
        reserved(&dir,name,None);
        let mut w=Wired::bind(&d,doc,&dir).unwrap();
        let p=Participant::new(&d,vec!["relay".into(),"v0".into()],&dir,advance).unwrap();
        set(d.t0-2_000_000+u64::from(case=="unpolled"));
        let result=w.setup(&p);
        let before=w.sessions;
        let opened=w.endpoint.is_some() && w.resource.is_some();
        let cleanup=w.finish(false);
        let ordinary=matches!(&result,Err((Some("setup"),_)));
        fs::write(dir.join("observed.json"),json!([ordinary,cleanup.is_ok(),opened,before,dir.join("listen.ready").exists(),
            dir.join("upload.ready").exists(),dir.join(format!("{name}.quiet")).exists()]).to_string()).unwrap();
        return;
    }
    for case in ["accept","unpolled","poll"]{
        let dir=fresh();
        let output=std::process::Command::new(std::env::current_exe().unwrap())
            .args(["--exact","i2_glue::tests::cancelled_endpoint_child","--test-threads=1"])
            .env(CASE,case).current_dir(&dir).output().unwrap();
        if !output.status.success(){ eprintln!("child {:?}",String::from_utf8_lossy(&output.stdout)); }
        assert!(output.status.success());
        assert_eq!(load(&dir.join("observed.json")),
            json!([true,true,true,u64::from(case=="poll"),case=="accept",false,false]));
        fs::remove_dir_all(dir.parent().unwrap()).unwrap();
    }
}

#[test]
fn reject_ephemeral_peer() {
    // A real native handshake ends at the role's peer check. A dynamically
    // allocated peer cannot be the planned media peer. No session runs.
    const CASE:&str="W8_EPHEMERAL_HANDSHAKE";
    if let Ok(name)=std::env::var(CASE) {
        let relay=name=="relay";
        let dir=std::env::current_dir().unwrap();
        let (cert,key)=crate::tests::disposable().unwrap();
        let path=format!("/proc/self/fd/{}",cert.as_raw_fd());
        std::os::unix::fs::symlink(&path,dir.join("loopback.pem")).unwrap();
        let runtime=tokio::runtime::Builder::new_multi_thread().worker_threads(1).enable_all().build().unwrap();
        let other=if relay{"v0"}else{"relay"};
        let sink:Sink=Arc::new(|_|{});
        let plan=crate::tests::plan(other);
        assert_eq!(plan.ports[other],0);
        let (mut peer,_socket)={
            let _guard=runtime.enter();
            network::endpoint(&plan,&key.as_raw_fd().to_string(),Path::new(&path),&sink).unwrap()
        };
        let remote=if relay{peer.client.local_addr().unwrap()}else{peer.server.as_ref().unwrap().local_addr().unwrap()};
        assert!(!(47800..47810).contains(&remote.port()));
        let mut d=desc(&name,"pressure.v1");
        d.t0=now()+10_000_000;
        d.watchdog=d.t0+8_000_000;
        let mut doc=config(json!({remote.to_string():"v0"}));
        doc["t0_us"]=json!(d.t0);
        let reserved_port=std::net::UdpSocket::bind((Ipv4Addr::LOCALHOST,0)).unwrap();
        let addr=reserved_port.local_addr().unwrap();
        assert!(!(47800..47810).contains(&addr.port()));
        if relay {
            d.tls=key.as_raw_fd();
            doc["ports"]["relay"]=json!(addr.port());
        } else {
            doc["role"]=json!(name);
            doc["ports"]=json!({"relay":remote.port(),"v0":0});
            doc["peers"]=json!({});
            doc["report_masks"]=json!(vec![7;120]);
            doc["report_id"]=json!(66);
        }
        reserved(&dir,&name,None);
        let mut w=Wired::bind(&d,doc,&dir).unwrap();
        let p=Participant::new(&d,vec!["relay".into(),"v0".into()],&dir,now).unwrap();
        let job=runtime.spawn(async move{
            if relay {
                while !Path::new("listen.ready").exists(){tokio::time::sleep(Duration::from_millis(1)).await;}
                let url=format!("https://{addr}/").parse().unwrap();
                peer.client.connect_native(&url,Some(addr)).await.unwrap().0
            } else {
                peer.server.as_mut().unwrap().accept_native().await.unwrap().0
            }
        });
        drop(reserved_port);
        let result=w.setup(&p);
        let sessions=w.sessions;
        let cleanup=w.finish(false);
        fs::write(dir.join("observed.json"),json!([
            matches!(&result,Err((None,_))),sessions,cleanup.is_ok()
        ]).to_string()).unwrap();
        job.abort();
        return;
    }
    for name in ["relay","v0"]{
        let dir=fresh();
        let child=std::process::Command::new(std::env::current_exe().unwrap())
            .args(["--exact","i2_glue::tests::reject_ephemeral_peer","--test-threads=1"])
            .env(CASE,name).current_dir(&dir).output().unwrap();
        if !child.status.success(){ eprintln!("child {:?}",String::from_utf8_lossy(&child.stdout)); }
        assert!(child.status.success());
        assert_eq!(load(&dir.join("observed.json")),json!([true,1,true]));
        assert!(!dir.join("upload.ready").exists() && !dir.join(format!("{name}.quiet")).exists());
        assert_eq!(load(&dir.join(name).join("seal"))[0]["status"],"closed");
        fs::remove_dir_all(dir.parent().unwrap()).unwrap();
    }
}
