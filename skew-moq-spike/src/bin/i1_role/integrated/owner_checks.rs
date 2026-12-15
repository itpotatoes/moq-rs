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
        let records=rows.lock().unwrap();
        assert_eq!(records.last().unwrap(),&json!({"kind":"setup_join","active":0,"leases":0,"panic":panic,"at":T-5}));
        assert_eq!(records.iter().filter(|r|r["kind"]=="task_end").count(),2+usize::from(panic));
    }
}
