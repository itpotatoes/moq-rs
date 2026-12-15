#[test]
fn writer_limits_and_prefix() {
    let d = tmp();
    assert_eq!(BUDGET,67_108_864);
    assert_eq!(RESERVE,262_144);
    assert_eq!(Ordered::CAPACITY,229_376);
    assert!(std::mem::size_of::<(usize,Op)>()<=128);
    assert!(Writer::open(&d.join("closed"),&d.join("proxy.loss"),RESERVE).is_err());
    let mut stage = Writer::udp(&d);
    assert_eq!(stage.budget, BUDGET-RESERVE);
    assert_eq!(stage.loss,d.join("proxy.loss"));
    assert!(stage.auxiliary("finish",b"x").is_err());
    assert!(stage.auxiliary("proxy.0000",b"x").is_err());
    stage.auxiliary("settings",b"first").unwrap();
    assert!(stage.auxiliary("settings",b"next").is_err());
    assert_eq!(std::fs::read(d.join("settings")).unwrap(),b"first");
    stage.emit(1,Op::Done(11,12)).unwrap();
    assert_eq!(stage.written,[0,1]);
    assert!(stage.emit(3,Op::Done(12,13)).is_err());
    assert!(stage.failed);
    assert!(stage.marker.is_some());
    assert_eq!(stage.durable,[0,1]);
    assert!(stage.auxiliary("after",b"x").is_err());
    assert!(stage.seal(&Journal{attempted:[0,2],persisted:[0,1]},4,13).is_err());
    let raw = std::fs::read(d.join("proxy.loss")).unwrap();
    assert_eq!(raw, b"[\"mv.i2.loss.1\",\"0000000000000004\",\"proxy\",13,[0,2],[0,1],2,1]\n");
}

#[test]
fn proxy_writer_panic() {
    let d=tmp();
    crate::participant::decision::init(&d);
    let gate=crate::participant::decision::Decision::open(&d,"0000000000000004").unwrap();
    let trip=Arc::new(Trip::new(gate.clone(),"proxy",||11));
    let w=Writer::open(&d.join("proxy"),&d.join("proxy.loss"),BUDGET).unwrap();
    let worker=Ordered::spawn(w,trip.clone(),None,1,||panic!("writer gone")).unwrap();
    assert!(worker.seal(&Journal::default(),4,11).is_err());
    assert!(trip.failed());
    assert!(gate.running().is_err());
}

#[test]
fn writer_loss_without_next_offer() {
    let d=tmp();
    crate::participant::decision::init(&d);
    let gate=crate::participant::decision::Decision::open(&d,"0000000000000004").unwrap();
    let trip=Arc::new(Trip::new(gate.clone(),"proxy",||11));
    let w=Writer::open(&d.join("proxy"),&d.join("proxy.loss"),BUDGET).unwrap();
    let worker=Ordered::start(w,trip.clone(),None).unwrap();
    worker.emit(2,Op::Done(11,12)).unwrap();
    let until=std::time::Instant::now()+std::time::Duration::from_secs(2);
    while !worker.worker.is_finished() && std::time::Instant::now()<until { std::thread::yield_now(); }
    assert!(worker.worker.is_finished());
    assert!(trip.failed());
    assert!(gate.running().is_err());
    assert!(worker.seal(&Journal{attempted:[0,1],persisted:[0,0]},4,11).is_err());
    assert_eq!(std::fs::read(d.join("proxy.loss")).unwrap(),
        b"[\"mv.i2.loss.1\",\"0000000000000004\",\"proxy\",11,[0,1],[0,0],1,1]\n");
}

#[test]
fn unwritable_guard_pipe() {
    use std::io::Read;
    use std::os::fd::OwnedFd;
    for problem in ["none","closed","read_only","absent"] {
        let d=tmp();
        crate::participant::decision::init(&d);
        let gate=crate::participant::decision::Decision::open(&d,"0000000000000004").unwrap();
        let trip=Arc::new(Trip::new(gate.clone(),"proxy",||11));
        let (reader,writer)=std::io::pipe().unwrap();
        let mut reader=Some(reader);
        let mut w=Writer::open(&d.join("rows"),&d.join("loss"),BUDGET).unwrap();
        std::fs::create_dir(d.join("loss")).unwrap();
        w.trip=Some(trip.clone());
        w.fallback=match problem{
            "absent"=>None,
            "read_only"=>Some(File::open(d.join("decision.lock")).unwrap()),
            _=>{
                if problem=="closed"{drop(reader.take());}
                Some(File::from(OwnedFd::from(writer)))
            }
        };
        let status=w.seal(&Journal{attempted:[0,1],persisted:[0,0]},4,11);
        assert!(status.is_err());
        assert!(trip.failed() && gate.running().is_err());
        let io_error=status.unwrap_err().downcast_ref::<std::io::Error>().is_some();
        assert_eq!(io_error,matches!(problem,"closed"|"read_only"));
        if problem=="none" {
            let mut bytes=Vec::new();
            reader.take().unwrap().read_to_end(&mut bytes).unwrap();
            assert_eq!(bytes,b"[\"mv.i2.loss.1\",\"0000000000000004\",\"proxy\",11,[0,1],[0,0],1,1]\n");
        }
    }
}

#[test]
fn ordered_join_and_prefix() {
    for fault in ["none","bad_order","after_trip"] {
        let d=tmp();
        crate::participant::decision::init(&d);
        let gate=crate::participant::decision::Decision::open(&d,"0000000000000004").unwrap();
        let trip=Arc::new(Trip::new(gate,"proxy",||11));
        let w=Writer::open(&d.join("proxy"),&d.join("proxy.loss"),BUDGET).unwrap();
        let (tx,rx)=mpsc::channel();
        let worker=Ordered::spawn(w,trip.clone(),None,4,move||{
            rx.recv_timeout(std::time::Duration::from_secs(2)).unwrap();
        }).unwrap();
        let mut j=Journal::default();
        if fault=="after_trip"{trip.trigger();}
        for n in 1..=3 {
            let i=if fault=="bad_order" && n==2{4}else{n};
            let accepted=worker.emit(i,Op::Done(n as u64,n as u64+1));
            assert_eq!(accepted.is_ok(),fault!="after_trip");
            j.attempted[1]+=1;
            if accepted.is_ok(){j.persisted[1]+=1;}
        }
        tx.send(()).unwrap();
        let result=worker.seal(&j,4,11);
        assert_eq!(result.is_ok(),fault=="none");
        assert_eq!(trip.failed(),fault!="none");
        let path=d.join("proxy/proxy.0000");
        if fault=="after_trip"{assert!(!path.exists());}
        else {
            let n=if fault=="none"{3}else{1};
            let expected:Vec<u8>=(1..=n).flat_map(|i|operation_line(i,&Op::Done(i as u64,i as u64+1)).unwrap()).collect();
            assert_eq!(std::fs::read(path).unwrap(),expected);
            if fault=="none"{assert_eq!(result.unwrap(),(3,expected.len() as u64,1));}
        }
        if fault!="none" {
            let raw=std::fs::read(d.join("proxy.loss")).unwrap();
            let prefix=usize::from(fault=="bad_order");
            assert_eq!(serde_json::from_slice::<serde_json::Value>(&raw).unwrap(),
                serde_json::json!(["mv.i2.loss.1","0000000000000004","proxy",11,[0,3],[0,prefix],prefix+1,3-prefix]));
        }
    }
}

#[test]
fn writer_reserve_and_marker() {
    let d=tmp();
    for size in [RESERVE,RESERVE+1,BUDGET,BUDGET+1] {
        let dir=d.join(size.to_string());
        let r=Writer::open(&dir,&d.join("loss"),size);
        assert_eq!(r.is_ok(),size>RESERVE && size<=BUDGET);
        if let Ok(mut w)=r {
            assert_eq!(w.budget,size-RESERVE);
            assert!(Writer::open(&dir,&d.join("loss"),size).is_err());
            assert!(w.auxiliary("settings",b"x").is_ok());
            assert_eq!(w.auxiliary("capture",b"x").is_ok(),size>RESERVE+1);
        }
    }
    let mut w=Writer::open(&d.join("media"),&d.join("proxy.loss"),BUDGET).unwrap();
    assert!(w.emit(1,Op::Done(2,3)).is_ok());
    assert!(w.emit(3,Op::Done(3,4)).is_err());
    assert!(w.failed && w.marker.is_some());
    std::fs::rename(d.join("proxy.loss"),d.join("first")).unwrap();
    assert!(w.emit(2,Op::Done(4,5)).is_err());
    assert!(!d.join("proxy.loss").exists());
    assert!(w.seal(&Journal{attempted:[0,3],persisted:[0,1]},4,15).is_err());
    assert_eq!(std::fs::read(d.join("first")).unwrap(),b"[\"mv.i2.loss.1\",\"0000000000000004\",\"proxy\",15,[0,3],[0,1],2,2]\n");
    assert!(!d.join("proxy.loss").exists());
}
