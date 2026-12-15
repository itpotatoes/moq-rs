use crate::tests::udp_tests::{controls,fresh,intent,read};

fn argv(stage:&str,deadline:&str)->Vec<String>{
    ["i2_proxy","--i2-udp",stage,deadline].map(String::from).into()
}
fn work()->Vec<String>{argv("light","64500000")}
fn early()->u64{20_500_000}

#[test]
fn exact_request_and_header(){
    for (label,profile) in [("Ample",Profile::Ample),("Step",Profile::Step),("I1-pressure",Profile::Pressure)] {
        for attempt in [1,2] {
            let d=controls(&fresh(),label,attempt);
            let run=if attempt==1{"12345678abcdef00"}else{"0123456789abcdef"};
            let slot=read(&d.join("reserved"))["binding"]["attempt"]["slot"].clone();
            let id=sha256(&encode(&json!(["mv.i2.1","Slot",slot])).unwrap());
            for (i,(name,stage)) in [("light",Stage::Light),("saturated",Stage::Saturated),
                ("preload",Stage::Preload),("peak",Stage::Peak)].into_iter().enumerate() {
                let dir=intent(&d,i);
                let r=request(&argv(name,"64500000"),&dir,||64_499_999).unwrap();
                assert_eq!((r.stage,r.profile,r.deadline),(stage,profile,64_500_000));
                assert_eq!(r.run,u64::from_str_radix(run,16).unwrap());
                assert_eq!(r.pin,"f".repeat(64));
                assert_eq!(r.header,json!({"clock":"CLOCK_MONOTONIC","version":"mv.i2.1",
                    "record_version":"mv.i2.records.2","fixture":"udp-suite.v1","role":format!("proxy.{name}"),
                    "slot_id":id,"run":run,"manifest_sha256":"d".repeat(64)}));
            }
        }
    }
}

#[test]
fn control_identity_and_width() {
    let dir=fresh();
    let path=dir.join("reserved");
    for n in [65_535,65_536,65_537,65_538] {
        let value=json!("x".repeat(n-3));
        let raw=encode(&value).unwrap();
        assert_eq!(raw.len(),n);
        std::fs::write(&path,&raw).unwrap();
        assert_eq!(control(&path).is_ok(),n<=65_536);
    }
    for raw in ["{}","{}\n\n"," {}\n","{ \"x\":1}\n","{\"z\":0,\"a\":0}\n"] {
        std::fs::write(&path,raw).unwrap();
        assert!(control(&path).is_err());
    }
    std::fs::write(&path,"{}\n").unwrap();
    let link=dir.join("alias");
    std::os::unix::fs::symlink(&path,&link).unwrap();
    assert!(control(&link).is_err());
    assert_eq!(control(&path).unwrap(),json!({}));
    assert!(control(&dir).is_err());
}

#[test]
fn work_cursor_and_spent_controls() {
    let d=controls(&fresh(),"Step",1);
    let dir=intent(&d,0);
    assert!(request(&work(),&dir,early).is_ok());
    for args in [vec![],work()[..3].to_vec(),[work(),vec!["extra".into()]].concat(),
        argv("light","064500000"),argv("light","+64500000"),argv("light","64500001"),
        argv("light","64499999"),argv("light","x"),argv("media","64500000")] {
        assert!(request(&args,&dir,early).is_err());
    }
    assert!(request(&work(),&dir,||64_500_000).is_err());
    assert!(request(&work(),&dir,||20_499_999).is_err());
    let wrong=d.join("peak");
    std::fs::create_dir(&wrong).unwrap();
    assert!(request(&work(),&wrong,early).is_err());
    for path in [d.join("light.return"),d.join("checked"),d.join("outcome"),dir.join("other")] {
        File::create_new(&path).unwrap();
        assert!(request(&work(),&dir,early).is_err());
        std::fs::remove_file(path).unwrap();
    }
    for (name,prior) in [("reserved",20_000_000),("started",20_000_100),("light.intent",20_000_200)] {
        let path=d.join(name);
        let raw=std::fs::read(&path).unwrap();
        let mut doc=read(&path);
        std::fs::remove_file(&path).unwrap();
        assert!(request(&work(),&dir,early).is_err());
        for (value,ok) in [(json!(prior),true),(json!(prior-1),false),(json!("0"),false),(json!(64_500_000),false)] {
            doc["at"]=value;
            std::fs::write(&path,encode(&doc).unwrap()).unwrap();
            assert_eq!(request(&work(),&dir,early).is_ok(),ok,"{name} {}",doc["at"]);
        }
        std::fs::write(path,raw).unwrap();
    }
}

#[test]
fn binding_scope_and_retry() {
    for attempt in [1,2] {
        let dir=controls(&fresh(),"Step",attempt);
        let stage=intent(&dir,0);
        let path=dir.join("reserved");
        let saved=read(&path);
        for (key,val) in [
            ("/binding/attempt/run",json!("12345678abcdef0")),
            ("/binding/attempt/run",json!("12345678ABCDEFAA")),
            ("/binding/attempt/number",json!("1")),("/binding/attempt/manifest_sha256",json!("a".repeat(63))),
            ("/binding/attempt/slot/fixture",json!("comparison.v1")),("/binding/attempt/slot/version",json!("old")),
            ("/binding/attempt/slot/arm",json!("SUB")),("/binding/attempt/slot/block",json!(0)),
            ("/binding/attempt/slot/speed",json!(1)),("/binding/attempt/slot/inherited_manifest_sha256",json!("a".repeat(64))),
            ("/binding/root",json!(".")),("/binding/preflight/0",json!(4194303)),
            ("/binding/preflight/1",json!(8388607)),("/binding/permission",json!("1".repeat(63))),
            ("/binding/previous",if attempt==1{json!("a".repeat(64))}else{Value::Null}),
            ("/binding/start",json!(u64::MAX)),("/binding/start",json!("20000000")),
            ("/binding/deadline",json!(64_500_000)),("/event/kind",json!("Suite2")),
            ("/event/suite_try",json!(3-attempt)),("/event/stage",json!("light")),
            ("/event/status",json!("started")),("/event/profile",json!("Ample")),
            ("/event/protocol_sha256",Value::Null),("/event/evidence_sha256",json!("a".repeat(64))),
            ("/stages/0/event",Value::Null),("/stages/1/stage",json!("light")),
        ] {
            let mut doc=saved.clone();
            if let Some(v)=doc.pointer_mut(key){*v=val;}else{doc["stages"][0]["event"]=val;}
            std::fs::write(&path,encode(&doc).unwrap()).unwrap();
            assert!(request(&work(),&stage,early).is_err(),"{key}");
        }
        std::fs::write(&path,encode(&saved).unwrap()).unwrap();
        for name in ["started","light.intent"] {
            let path=dir.join(name);
            let good=read(&path);
            let mut bad=good.clone();
            bad["event"]["status"]="reserved".into();
            std::fs::write(&path,encode(&bad).unwrap()).unwrap();
            assert!(request(&work(),&stage,early).is_err());
            std::fs::write(path,encode(&good).unwrap()).unwrap();
        }
        // A malformed protocol is repeated consistently so only its shape is wrong.
        for name in ["reserved","started","light.intent"] {
            let file=dir.join(name);
            let mut doc=read(&file);
            doc["event"]["protocol_sha256"]="short".into();
            if name=="reserved" {
                doc["binding"]["protocol"]="short".into();
                for v in doc["stages"].as_array_mut().unwrap(){v["protocol_sha256"]="short".into();}
            }
            std::fs::write(file,encode(&doc).unwrap()).unwrap();
        }
        assert!(request(&work(),&stage,early).is_err());
    }
    for (profile,attempt) in [("Step",0),("Step",3),("step",1)] {
        let dir=controls(&fresh(),profile,attempt);
        let stage=intent(&dir,0);
        if attempt!=1 {
            let path=dir.join("reserved");
            let mut value=read(&path);
            value["binding"]["previous"]=json!("b".repeat(64));
            std::fs::write(path,encode(&value).unwrap()).unwrap();
        }
        assert!(request(&work(),&stage,early).is_err());
    }
    for to in ["Ample/1","Step/2"] {
        let root=fresh();
        let dir=controls(&root,"Step",1);
        let _=intent(&dir,0);
        std::fs::create_dir_all(root.join(to).parent().unwrap()).unwrap();
        std::fs::rename(dir,root.join(to)).unwrap();
        assert!(request(&work(),&root.join(to).join("light"),early).is_err());
    }
}

#[test]
fn failure_before_next_offer() {
    struct Monitor(Vec<usize>);
    impl Endpoints for Monitor {
        fn now(&self)->u64{17}
        fn write(&mut self,s:usize,d:&[u8])->Result<usize>{self.0.push(s);Ok(d.len())}
        fn read(&mut self,i:usize)->Result<crate::link::Read>{self.0.push(i);Ok(crate::link::Read::Empty)}
    }
    let failed=AtomicBool::new(false);
    let mut m=Checked{io:Monitor(vec![]),failed:&failed};
    assert_eq!(m.now(),17);
    assert_eq!(m.write(1,b"ok").unwrap(),2);
    assert!(m.read(0).is_ok());
    failed.store(true,Ordering::Release);
    assert!(m.read(1).is_err());
    assert!(m.write(0,b"stop").is_err());
    assert_eq!(m.io.0,[1,0]);
}

#[test]
fn ordered_observation_files() {
    let dir=fresh();
    let mut writer=Writer::udp(&dir);
    for name in ["tx","rx"] {
        let rows:Vec<_>=(0..65_537).map(|i|if name=="tx"{
            Observation::Tx(i,1,96,20,21,22)
        }else{Observation::Rx(i,1,96,31)}).collect();
        assert!(save(&mut writer,name,&rows).is_ok());
        for (i,chunk) in rows.chunks(65_536).enumerate() {
            let path=dir.join(format!("{name}.{i:04}"));
            let raw=std::fs::read(path).unwrap();
            let lines:Vec<_>=raw.split_inclusive(|&c|c==10).collect();
            assert_eq!(lines.len(),chunk.len());
            for n in [0,chunk.len()-1] {
                assert_eq!(lines[n],encode(&json!(chunk[n])).unwrap());
            }
        }
        assert!(save(&mut writer,name,&rows[..1]).is_err());
    }
}
