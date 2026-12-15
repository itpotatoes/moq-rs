fn sample_role(name:&'static str,arm:&str,rows:&Rows)->Role {
    let mut frames=[[[0usize;2];16];15];
    for row in &mut frames{row[..4].fill([8,2]);}
    let config=json!({"schema":"mv.i2.1","kind":"comparison.v1","role":name,
        "run":format!("{RUN:016x}"),"pictures":420,"clock":"CLOCK_MONOTONIC","t0_us":T,
        "phase":0,"rows":frames,"transport":{"max_request_id":8192},"policy":arm,"report_id":66});
    let log=rows.clone();
    Role::prepare(&config,"d".repeat(64),name,None,Arc::new(move|v|log.lock().unwrap().push(v)),clock,None).unwrap()
}

#[test]
fn owner_anchor_route() {
    let rows=Rows::default();
    for (name,arm) in [("v0","FULL"),("shared","FULL"),("relay","FULL")] {
        assert!(sample_role(name,arm,&rows).prefix.is_none());
    }
    for arm in ["FILTER-RELAY","FILTER-FRESH"] {
        let role=sample_role("relay",arm,&rows);
        let proof=role.coverage();
        let j=T+150_000;
        TIME.set(j+1);
        assert!(role.prefix.is_some());
        assert!(proof(0,0).is_none());
        let emit=|t,row:Value|{
            let mut r=row;
            r["connection"]=0.into();
            r["session"]=14.into();
            role.sink.record(t,r);
        };
        emit(T,json!({"kind":"i2_arm","since":T}));
        emit(T,json!({"kind":"AnchorReader","active":true}));
        emit(T,json!({"kind":"i2_monitor_start","established":T}));
        emit(T,json!({"kind":"Validation","valid":true,"validated_us":T,
            "receipt":{"complete_us":T,"work":{"job":[1,0,0],"session":14}}}));
        emit(T,json!({"kind":"i2_raw","io_seq":1,"actual":T,"action":"accept"}));
        for t in (T..=j).step_by(10_000) {
            assert!(proof(0,0).is_none());
            emit(t,json!({"kind":"i2_stats","actual":t,"scheduled":t,"duplicate":false,"missed":0,"lost":0,"in_bin":true}));
        }
        assert!(proof(3,0).is_none());
        assert!(proof(0,420).is_none());
        TIME.set(j);
        assert!(proof(0,0).is_none());
        TIME.set(j+1);
        assert_eq!(proof(2,0),Some(j));
        let r=rows.lock().unwrap().last().unwrap().clone();
        assert_eq!(r,json!({"kind":"AnchorCoverage","viewer":2,"picture":0,"session":14,
            "through_us":j,"io_seq":1,"validated_ticks":1,"join_us":j,"at":j+1,"dispatch_seq":22}));
        emit(j+10_000,json!({"kind":"i2_stats","actual":j+10_000,"scheduled":j+10_000,"duplicate":false,
            "missed":0,"lost":0,"in_bin":true}));
        assert!(proof(2,0).is_none());
        TIME.set(j+10_000);
        assert_eq!(proof(2,0),Some(j+10_000));
        TIME.set(T+20_000_000);
        assert!(proof(0,420).is_none());
    }
}

#[test]
fn schedule_duplicate_or_gap() {
    for (name,empty) in [("relay",json!({})),("shared",json!({"picture":0,"tick":0})),("v0",json!({"report":0}))] {
        let rows=Rows::default();
        let role=sample_role(name,"FULL",&rows);
        TIME.set(T+14_000_000);
        role.schedule_close(false);
        let row=rows.lock().unwrap().last().unwrap().clone();
        assert_eq!(row,json!({"kind":"ScheduleClose","version":"mv.i2.schedule.1","slot_id":"d".repeat(64),
            "at":clock(),"dispatch_seq":1,"indices":empty,"horizon_us":T+14_000_000,"t0_us":T,"reason":"error"}));
        assert_eq!(role.generated(),(0,None));
    }
    for indices in [[0,0,1],[0,2,1],[1,0,1],[0,1,2]] {
        let rows=Rows::default();
        let role=sample_role("shared","FULL",&rows);
        for (i,at) in indices.into_iter().zip([T,T+2,T+1]) {
            role.sink.record(at,json!({"kind":"Generation","schedule":{"key":{"media":"tick","index":i}}}));
        }
        role.schedule_close(true);
        assert_eq!(role.generated(),(3,Some(T+2)));
        let row=rows.lock().unwrap().last().unwrap().clone();
        assert_eq!(row["indices"],json!({"picture":0,"tick":if indices==[0,1,2]{Some(3)}else{None}}));
        assert_eq!(row["reason"],"returned");
    }
}

#[tokio::test]
async fn setup_task_panic() {
    for panic in [false,true] {
        let rows=Rows::default();
        let mut role=sample_role("relay","FULL",&rows);
        TIME.set(T-5);
        if panic {
            let h=role.owner.spawn::<&str>("upload",async {
                panic!("setup task")
            }).unwrap();
            while !h.is_finished(){tokio::task::yield_now().await;}
        }
        let ran=Arc::new(AtomicBool::new(false));
        for _ in 0..2 {
            let ran=ran.clone();
            role.owner.spawn("upload",async move{
                ran.store(true,Ordering::Release); Ok::<(),&str>(())
            }).unwrap();
        }
        let result=role.cancel_setup().await;
        assert_eq!(result.is_err(),panic);
        assert!(!ran.load(Ordering::Acquire));
        let records=rows.lock().unwrap().clone();
        assert_eq!(records.last().unwrap(),&json!({"kind":"setup_join","active":0,"leases":0,"panic":panic,"at":T-5}));
        assert_eq!(records.iter().filter(|r|r["kind"]=="task_end").count(),2+usize::from(panic));
    }
}

impl Endpoint {
    // Real socket and cutoff, with no sessions created by this fixture.
    pub(crate) fn empty(socket:Arc<Socket>,sink:Sink,expected:usize)->Self{
        Self{socket,sink,role:"v0".into(),expected}
    }
}

#[tokio::test]
async fn endpoint_disposal_before_quiet() {
    for success in [false,true] {
        for fault in ["none","count","reference","stopped"] {
            let dir=std::env::temp_dir().join(format!("settle-{}",uuid::Uuid::new_v4()));
            fs::create_dir(&dir).unwrap();
            File::create_new(dir.join("drain")).unwrap();
            let rows=Rows::default();
            let out=rows.clone();
            let sink:Sink=Arc::new(move|v|out.lock().unwrap().push(v));
            let udp=UdpSocket::bind("127.0.0.1:0").unwrap();
            let socket=Socket::arm_i2(&udp,now(),now()+3_000_000).unwrap();
            socket.fence_destination(udp.local_addr().unwrap()).unwrap();
            let hold=(fault=="reference").then(||socket.clone());
            if fault=="stopped"{socket.cutoff().unwrap();}
            let n=usize::from(fault=="count");
            let e=Endpoint::empty(socket,sink.clone(),n);
            let cut=e.cut();
            let result=if success{e.after_runtime(cut,now()+4_000_000,&dir)}else{e.cancelled(n,&sink)};
            drop(hold);
            assert_eq!(result.is_ok(),fault=="none","{fault} {success}");
            let log=rows.lock().unwrap();
            assert_eq!(log[0]["kind"],"i2_disposals");
            assert_eq!(log[0]["expected"],n);
            assert_eq!(log[0]["seen"],0);
            assert_eq!(log[0]["ok"],n==0);
            let quiet=success && matches!(fault,"none"|"stopped");
            assert_eq!(dir.join("v0.quiet").exists(),quiet);
            assert_eq!(log.iter().any(|r|r["kind"]=="quiescent"),quiet);
            let final_rows=log.iter().filter(|r|r["phase"]=="final").collect::<Vec<_>>();
            assert_eq!(final_rows.len(),usize::from(fault=="none"));
            if fault=="none" {
                let f=final_rows[0];
                assert_eq!((f["stopped"].as_bool(),f["drops"].as_u64()),(Some(true),Some(0)));
                if success {
                    assert_eq!(log[1]["phase"],"snapshot");
                    assert_eq!(log[2]["kind"],"quiescent");
                    assert_eq!(log[3]["phase"],"final");
                    assert_eq!(log.last().unwrap()["kind"],"settlement_end");
                    assert_eq!(log.last().unwrap()["failed"],false);
                }
            }
        }
    }
}

#[test]
fn arm_sync_collision() {
    use std::os::unix::fs::MetadataExt;
    for (relay,viewer,role,leg,key) in [(false,None,"shared","upload","upload"),
        (true,None,"relay","upload","upload"),(true,Some(2),"relay","2","2/session"),
        (false,Some(1),"v1","1","1/session")] {
        for case in ["min","max","zero","large","dead","tmp","target","lock"] {
            let dir=std::env::temp_dir().join(format!("arm-{}",uuid::Uuid::new_v4()));
            fs::create_dir(&dir).unwrap();
            let l=Observer::new(RUN,||91,Arc::new(|_|{}))
                .link(relay,viewer,"127.0.0.1:1".parse().unwrap(),100).unwrap();
            let path=dir.join(format!("{role}.arm.{leg}"));
            let tmp=dir.join(format!(".{role}.arm.{leg}.tmp"));
            let g=match case{"min"=>1,"max"=>(1<<63)-1,"zero"=>0,"large"=>1<<63,_=>5};
            match case {
                "dead"=>l.revoke("closed"),
                "tmp"=>fs::write(&tmp,b"existing").unwrap(),
                "target"=>fs::write(&path,b"existing").unwrap(),
                "lock"=>fs::create_dir(dir.join("release.lock")).unwrap(),
                _=>{}
            }
            let result=l.arm_release_i2(&dir,g);
            let valid=matches!(case,"min"|"max");
            assert_eq!(result.is_ok(),valid,"{case}");
            assert_eq!(l.release_readback().is_ok(),valid);
            if valid {
                assert_eq!(l.release_readback().unwrap(),(role.into(),key.into(),g));
                assert!(dir.join("release.lock").is_file());
                assert!(!tmp.exists());
                assert_eq!(path.metadata().unwrap().mode()&0o777,0o400);
                assert_eq!(path.metadata().unwrap().nlink(),1);
                let expected=json!({"version":"mv.i2.arm.1","run":format!("{RUN:016x}"),"at":91,
                    "role":role,"binding":key,"generation":g});
                assert_eq!(fs::read(path).unwrap(),crate::release::encode(&expected).unwrap());
            } else if case=="target" {
                assert_eq!(fs::read(path).unwrap(),b"existing");
            } else {
                assert!(!path.exists());
                if case=="tmp"{assert_eq!(fs::read(tmp).unwrap(),b"existing");}
            }
        }
    }
}

#[test]
fn arm_serializes_with_release() {
    let dir=std::env::temp_dir().join(format!("arm-lock-{}",uuid::Uuid::new_v4()));
    fs::create_dir(&dir).unwrap();
    let lock=File::create_new(dir.join("release.lock")).unwrap();
    lock.lock().unwrap();
    let l=Observer::new(RUN,||91,Arc::new(|_|{}))
        .link(true,None,"127.0.0.1:1".parse().unwrap(),100).unwrap();
    let (tx,rx)=std::sync::mpsc::channel();
    let (link,root)=(l.clone(),dir.clone());
    let handle=std::thread::spawn(move||{
        tx.send(false).unwrap();
        let r=link.arm_release_i2(&root,7);
        tx.send(r.is_ok()).unwrap();
    });
    assert!(!rx.recv().unwrap());
    let blocked=rx.recv_timeout(Duration::from_millis(50)).is_err();
    let visible=dir.join("relay.arm.upload").exists() || l.release_readback().is_ok();
    drop(lock);
    handle.join().unwrap();
    assert!(blocked && !visible);
    assert!(l.release_readback().is_ok());
}

#[test]
fn last_anchor_picture() {
    let rows=Rows::default();
    let role=sample_role("relay","FILTER-FRESH",&rows);
    let emit=|t,mut row:Value|{
        row["connection"]=0.into();
        row["session"]=14.into();
        role.sink.record(t,row);
    };
    emit(T,json!({"kind":"i2_arm","since":T}));
    emit(T,json!({"kind":"AnchorReader","active":true}));
    emit(T,json!({"kind":"i2_monitor_start","established":T}));
    let through=T+14_150_000;
    for t in (T..=through).step_by(10_000) {
        emit(t,json!({"kind":"i2_stats","actual":t,"scheduled":t,"duplicate":false,
            "missed":0,"lost":0,"in_bin":true}));
    }
    TIME.set(through+1);
    let proof=role.coverage();
    assert_eq!(proof(2,419),Some(through));
    assert_eq!(proof(2,420),None);
}

impl Role {
    pub(crate) fn establish_anchor_fixture(&self) {
        let emit=|t,mut row:Value|{
            row["connection"]=0.into();
            row["session"]=14.into();
            self.sink.record(t,row);
        };
        let t0=self.plan.t0;
        emit(t0,json!({"kind":"i2_arm","since":t0}));
        emit(t0,json!({"kind":"AnchorReader","active":true}));
        emit(t0,json!({"kind":"i2_monitor_start","established":t0}));
        for t in (t0..=t0+150_000).step_by(10_000){
            emit(t,json!({"kind":"i2_stats","scheduled":t,"actual":t,
                "in_bin":true,"missed":0,"duplicate":false,"lost":0}));
        }
    }
}

#[tokio::test]
async fn cancelled_monitor_panic() {
    let (cert,key)=disposable().unwrap();
    let path=format!("/proc/self/fd/{}",cert.as_raw_fd());
    for failed in ["none","io","monitor"] {
        TIME.set(T-100_000);
        let rows=Rows::default();
        let mut peers=vec![];
        for name in ["relay","v0"]{
            let config=json!({"schema":"mv.i2.1","kind":"pressure.v1","role":name,"run":format!("{RUN:016x}"),
                "pictures":120,"clock":"CLOCK_MONOTONIC","t0_us":T,"phase":0,"report_id":66,
                "dynamic":false,"transport":{"max_request_id":100}});
            let log=rows.clone();
            let sink:Sink=if name=="relay"{Arc::new(|_|{})}else{Arc::new(move|row|log.lock().unwrap().push(row))};
            peers.push(Role::prepare(&config,"d".repeat(64),name,None,sink,clock,None).unwrap());
        }
        let mut v0=peers.pop().unwrap();
        let mut relay=peers.pop().unwrap();
        let sink:Sink=Arc::new(|_|{});
        let (server,_s)=network::endpoint(&plan("relay"),&key.as_raw_fd().to_string(),Path::new(&path),&sink).unwrap();
        let mut server=server.server.unwrap();
        let addr=server.local_addr().unwrap();
        let url=format!("https://{addr}/").parse().unwrap();
        let (endpoint,_c)=network::endpoint(&plan("v0"),"-1",Path::new(&path),&sink).unwrap();
        let peer=endpoint.client.local_addr().unwrap();
        let (a,b)=tokio::join!(endpoint.client.connect_native(&url,Some(addr)),server.accept_native());
        let sessions=(a.unwrap().0,b.unwrap().0);
        let result=tokio::time::timeout(Duration::from_secs(4),async{
            tokio::try_join!(v0.paired(sessions.0,Some(0),addr),relay.paired(sessions.1,Some(0),peer))
        }).await;
        assert!(matches!(result,Ok(Ok(_))));
        let links=crate::i2_glue::Owner::ownership(&v0);
        assert_eq!(links.len(),1);
        assert!(links[0].ptr_eq(&Arc::downgrade(&v0.legs[0].link)));
        let leg=&mut v0.legs[0];
        let lease_ids:Vec<_>=leg.leases.iter().map(|s|s.id).collect();
        assert!(!lease_ids.is_empty());
        // Replace the two outside handles only after collecting the originals.
        // A missed abort now runs the task rather than hanging the test.
        let ran=Arc::new(AtomicU64::new(0));
        for (kind,worker) in [("io",&mut leg.io),("monitor",&mut leg.monitor.1)]{
            let ran=ran.clone();
            let next=tokio::spawn(async move{
                if kind==failed{panic!("setup task");}
                for _ in 0..12 {tokio::task::yield_now().await;}
                ran.fetch_add(1,Ordering::SeqCst);
                Ok(())
            });
            let previous=std::mem::replace(worker,next);
            previous.abort();
            let _=previous.await;
            if kind==failed{while !worker.is_finished(){tokio::task::yield_now().await;}}
        }
        let result=v0.cancel_setup().await;
        assert_eq!(result.is_err(),failed!="none");
        assert_eq!(ran.load(Ordering::SeqCst),0);
        let log=rows.lock().unwrap().clone();
        let removed:Vec<_>=log.iter().filter(|r|r["kind"]=="lease" && r["add"]==false)
            .map(|r|r["id"].as_u64().unwrap()).collect();
        assert_eq!(removed,lease_ids);
        assert_eq!(count(&rows,"setup_join"),1);
        let _=relay.cancel_setup().await;
    }
}

#[tokio::test]
async fn settlement_after_disposal() {
    for case in ["complete","collision","no_drain"] {
        let dir=std::env::temp_dir().join(format!("settlement-{}",uuid::Uuid::new_v4()));
        fs::create_dir(&dir).unwrap();
        let quiet=dir.join("v0.quiet");
        if case=="collision" { fs::write(&quiet,b"old").unwrap(); }
        if case!="no_drain" { File::create_new(dir.join("drain")).unwrap(); }
        let udp=UdpSocket::bind("127.0.0.1:0").unwrap();
        let t0=now();
        let socket=Socket::arm_i2(&udp,t0,t0+3_000_000).unwrap();
        let addr=udp.local_addr().unwrap();
        socket.fence_destination(addr).unwrap();
        let rows=Rows::default();
        let out=rows.clone();
        let path=quiet.clone();
        let sink:Sink=Arc::new(move|mut r|{
            r["quiet"]=json!(path.exists());
            out.lock().unwrap().push(r)
        });
        let before=socket.snapshot();
        let result=network::settle(&socket,before,"v0",&sink,now(),&dir);
        assert_eq!(result.is_ok(),case=="complete");
        assert_eq!(fs::read(quiet).ok().as_deref(),Some(if case=="collision"{&b"old"[..]}else{&b""[..]}));
        let rows=rows.lock().unwrap();
        let kinds=rows.iter().map(|v|v["kind"].as_str().unwrap_or("")).collect::<Vec<_>>();
        if case=="complete" {
            assert_eq!(kinds,["socket_counts","quiescent","socket_counts","i2_socket_D","i2_socket_end"]);
            assert_eq!(rows[2]["phase"],"final");
            assert_eq!(rows[2]["stopped"],true);
            assert!(rows[2..].iter().all(|r|r["quiet"]==true));
            assert_eq!(rows[3]["D"],t0+3_000_000);
            assert_eq!(rows[3]["t0"],t0);
            assert_eq!(rows[3]["peer"],addr.to_string());
            assert_eq!(rows[4]["stopped"],true);
            assert_eq!(rows[4]["peers"],1);
        } else { assert_eq!(kinds,["socket_counts","quiescent"]); }
        assert_eq!(rows[0]["phase"],"snapshot");
        assert_eq!(rows[1]["quiet"],case=="collision");
        assert!(rows[1]["at"].as_u64().unwrap()>=t0);
        fs::remove_dir_all(dir).unwrap();
    }
}
