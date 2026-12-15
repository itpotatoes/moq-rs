// A1 takes a prefix of one upstream session, never a later recovered suffix.
const T: u64 = 200_000;
fn event(kind:&str) -> Value {
    json!({"kind":kind,"connection":0,"session":4,"since":T,"established":T,"active":true,
        "io_seq":1,"action":"accept","actual":T,"at":T,"scheduled":T,"duplicate":false,
        "in_bin":true,"missed":0,"lost":0,"valid":true,"validated_us":T,
        "receipt":{"work":{"session":4,"job":[1,0,0]},"complete_us":T}})
}

#[test]
fn anchor_sequence_and_session() {
    for (kind,field,value) in [
        ("i2_arm","/since",json!(T+1)),("i2_monitor_start","/established",json!(T+1)),
        ("AnchorReader","/at",json!(T+1)),("AnchorReader","/active",json!(false)),
        ("i2_raw","/session",json!(3)),("i2_raw","/io_seq",json!(2)),
        ("i2_raw","/actual",json!(T+1)),("i2_raw","/action",json!("abort")),
        ("Validation","/receipt/work/session",json!(3)),("Validation","/receipt/work/job/2",json!(1)),
        ("Validation","/valid",json!(false)),("Validation","/receipt/complete_us",json!(T+1)),
    ] {
        let mut p = Prefix::default();
        for step in ["i2_arm","i2_monitor_start","AnchorReader","i2_raw","Validation"] {
            let mut row = event(step);
            if kind==step {
                *row.pointer_mut(field).unwrap()=value.clone();
                assert!(p.observe(T,&row).is_none(),"{kind} {field}");
            }
            let good = event(step);
            if step=="AnchorReader" {assert!(p.observe(T,&event("Validation")).is_none());}
            assert!(p.observe(T,&good).is_some(),"{step}");
            assert!(p.observe(T,&good).is_none(),"{step} repeated");
        }
        assert_eq!((p.session,p.reader,p.established,p.raw,p.ticks),(Some(4),true,true,1,1));
        let mut picture=event("Validation");
        picture["receipt"]["work"]["job"][0]=0.into();
        assert!(p.observe(T,&picture).is_some());
        assert_eq!(p.ticks,1);
        let mut downstream=event("i2_arm");
        downstream["connection"]=1.into();
        assert!(p.observe(T,&downstream).is_some());
    }
}

#[test]
fn anchor_grid_edges() {
    let mut p = Prefix::default();
    assert!(p.observe(T,&event("i2_arm")).is_some());
    let mut monitor = event("i2_monitor_start");
    monitor["established"]=(T-19_999).into();
    assert!(p.observe(T,&monitor).is_some());
    assert_eq!(p.next,Some(T-10_000));
    let mut row=event("i2_stats");
    row["inventory"]=true.into();
    assert!(p.observe(T,&row).is_some());
    assert_eq!(p.next,Some(T-10_000));
    row["inventory"]=false.into();
    row["scheduled"]=(T-10_000).into();
    row["actual"]=(T-1).into();
    assert!(p.observe(T,&event("AnchorReader")).is_some());
    assert!(p.observe(T,&row).is_some());
    assert_eq!((p.next,p.through),(Some(T),None));
    for (field,value) in [("scheduled",json!(T-1)),("actual",json!(T-1)),("actual",json!(T+10_000)),
        ("at",json!(T-1)),("duplicate",json!(true)),("missed",json!(1)),("lost",json!(1)),
        ("in_bin",json!(false))] {
        let mut invalid=event("i2_stats");
        if field=="actual" {invalid["at"]=(T+10_000).into();}
        invalid[field]=value;
        assert!(p.observe(T,&invalid).is_none(),"{field}");
    }
    assert!(p.observe(T,&event("i2_stats")).is_some());
    assert_eq!((p.next,p.through),(Some(T+10_000),Some(T)));
    let mut unready=Prefix{session:Some(4),next:Some(T),..Default::default()};
    assert!(unready.observe(T,&event("i2_stats")).is_some());
    assert_eq!(unready.through,None);
}

#[test]
fn anchor_loss_then_recovery() {
    for kind in ["skipped_samples","i2_accept_stop","i2_monitor_end","revoke","AnchorReader","i2_stats"] {
        let rows=Arc::new(Mutex::new(Vec::new()));
        let out=rows.clone();
        let state=Arc::new(Mutex::new(Prefix::default()));
        let emit=Prefix::wrap(state.clone(),T,Arc::new(move|r|out.lock().unwrap().push(r)));
        let mut sent=vec![json!({"kind":"Generation","connection":0})];
        for step in ["i2_arm","i2_monitor_start","AnchorReader","i2_raw","Validation","i2_stats"] {
            sent.push(event(step));
        }
        for row in &sent {emit(row.clone());}
        {
            let p=state.lock().unwrap();
            assert_eq!((p.broken,p.through,p.raw,p.ticks),(false,Some(T),1,1));
        }
        let mut stop=event(kind);
        stop["active"]=false.into();
        emit(stop.clone());
        sent.push(stop);
        let mut later=event("i2_stats");
        for key in ["at","actual","scheduled"] {later[key]=(T+10_000).into();}
        emit(later.clone());
        sent.push(later);
        let p=state.lock().unwrap();
        assert_eq!((p.broken,p.through),(true,Some(T)),"{kind}");
        assert_eq!(*rows.lock().unwrap(),sent);
    }
}
