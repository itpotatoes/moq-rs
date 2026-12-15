use std::sync::atomic::{AtomicUsize,Ordering::SeqCst};

fn root()->PathBuf {
    std::env::temp_dir().join(format!("native-loss-{}",uuid::Uuid::new_v4()))
}

#[test]
fn first_loss_callback() {
    for (cause,why) in [("schema","quota or schema"),("clock","quota or schema"),
        ("cap","quota or schema"),("closed","quota or schema"),("budget","reservation"),
        ("width","width"),("disconnected","queue")] {
        let hits=Arc::new(AtomicUsize::new(0));
        let h=hits.clone();
        let mut s=State::<1792>{budget:4<<20,inhibit:Some(Arc::new(move||{h.fetch_add(1,SeqCst);})),
            ..Default::default()};
        let (tx,rx)=mpsc::sync_channel(1);
        let mut v=json!({"at":77,"kind":"event"});
        let mut cap=10;
        match cause {
            "schema"=>v["kind"]=Value::Null,"clock"=>v["at"]=Value::Null,
            "cap"=>cap=0,"closed"=>s.closed=true,"budget"=>s.budget=RESERVE as u64,
            "width"=>v["body"]="x".repeat(1792).into(),"disconnected"=>drop(rx),
            _=>unreachable!()
        }
        s.put(&tx,"relay",cap,v);
        assert_eq!(hits.load(SeqCst),1,"{cause}");
        let stamp=(cause!="clock").then_some(77);
        let expected=json!([1,stamp,"relay",why]);
        assert_eq!(s.loss.as_ref(),Some(&expected));
        s.put(&tx,"relay",cap,json!({"at":76,"kind":"second"}));
        assert_eq!(hits.load(SeqCst),1);
        assert_eq!(s.loss.as_ref(),Some(&expected));
        assert_eq!((s.n,s.encoded,s.slots.len()),(2,0,0));
    }
    // If synchronous inhibition unwinds, local evidence cannot predate it.
    let mut s=State::<1792>{inhibit:Some(Arc::new(||panic!("callback"))),..Default::default()};
    let r=std::panic::catch_unwind(std::panic::AssertUnwindSafe(||s.lose(Some(1),"shared","width")));
    assert!(r.is_err() && s.loss.is_none());
}

#[test]
fn native_and_legacy_callbacks() {
    for native in [false,true] {
        let d=root();
        let hits=Arc::new(AtomicUsize::new(0));
        let h=hits.clone();
        let count=Arc::new(move||{h.fetch_add(1,SeqCst);});
        if native {
            let j=Journal::<TestHash,1792>::reserved(&d,4,"relay",4<<20,count,||{}).unwrap();
            assert!(j.state.lock().unwrap().inhibit.is_some());
            j.sink()(json!({"at":4}));
            assert_eq!(hits.load(SeqCst),1);
            j.sink()(json!({"at":2}));
            assert_eq!(hits.load(SeqCst),1);
            let mut sealed=None;
            assert!(j.seal_with(5,json!({}),"closed",|v|sealed=Some(v.clone())).is_err());
            let seal=sealed.unwrap();
            assert_eq!(seal["earliest_loss_us"],2);
            assert_eq!(seal["first_loss"],json!([1,4,"relay","quota or schema"]));
            assert_eq!(seal["lost"],2);
            assert_eq!(seal["status"],"failed");
        } else {
            let j=Journal::<TestHash>::reserved(&d,4,"relay",0,count,||{}).unwrap();
            assert!(j.state.lock().unwrap().inhibit.is_none());
            j.sink()(json!({"at":4}));
            assert_eq!(hits.load(SeqCst),1);
            j.sink()(json!({"at":2}));
            assert!(j.seal(5,json!({}),"closed").is_ok());
        }
        assert_eq!(hits.load(SeqCst),1);
    }
}

#[test]
fn writer_error_without_next_producer() {
    for kind in ["success","panic","collision","legacy"] {
        let d=root();
        let hits=Arc::new(AtomicUsize::new(0));
        let h=hits.clone();
        let stop=Arc::new(move||{h.fetch_add(1,SeqCst);});
        if kind=="legacy" {
            let j=Journal::<TestHash>::reserved(&d,4,"relay",0,stop,||panic!("writer lost")).unwrap();
            assert!(j.seal(8,json!({}),"closed").is_err());
            assert_eq!(hits.load(SeqCst),0);
            continue;
        }
        let j=Journal::<TestHash,1792>::reserved(&d,4,"relay",4<<20,stop,move||{
            if kind=="panic"{panic!("writer lost");}
        }).unwrap();
        if kind=="collision" {
            File::create_new(d.join("00000.i1")).unwrap();
            j.sink()(json!({"at":2,"kind":"input"}));
        }
        if kind!="success"{
            let end=std::time::Instant::now()+std::time::Duration::from_secs(2);
            while !j.writer.is_finished() && std::time::Instant::now()<end {thread::yield_now();}
            assert!(j.writer.is_finished());
            assert_eq!(hits.load(SeqCst),1);
        }
        assert_eq!(j.seal(8,json!({}),"closed").is_ok(),kind=="success");
        assert_eq!(hits.load(SeqCst),usize::from(kind!="success"));
    }
}

#[test]
fn seal_sync_failure() {
    for kind in ["ok","file","directory","failed"] {
        let d=root();
        let mut j=Journal::<TestHash,1792>::start_i2(&d,4,"relay",4<<20,Arc::new(||{})).unwrap();
        if kind=="file"{j.reserve=File::open(d.join("seal")).unwrap();}
        if kind=="directory"{std::fs::rename(&d,root()).unwrap();}
        let status=if kind=="failed"{"failed"}else{"closed"};
        let mut retained=None;
        let result=j.seal_with(10,json!({}),status,|v|{
            retained=Some((v.clone(),std::fs::read(d.join("seal")).ok()));
        });
        assert_eq!(result.is_ok(),kind=="ok","{kind}");
        assert_eq!(retained.is_some(),matches!(kind,"ok"|"failed"));
        if let Some((doc,bytes))=retained {
            assert_eq!(doc["status"],status);
            assert_eq!(bytes.unwrap(),encode(&json!([doc,"unused"])));
        }
    }
}
