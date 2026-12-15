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
