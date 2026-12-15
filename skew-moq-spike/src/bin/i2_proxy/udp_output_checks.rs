#[test]
fn udp_output_and_return() {
    for fault in ["","joined"] {
        let suite=controls(&fresh(),"Step",1);
        let dir=intent(&suite,0);
        let output=invoke_fault(&dir,TIMES[0],&["light",WORK],fault);
        assert!(output.status.success(),"{}",String::from_utf8_lossy(&output.stderr));
        let out=String::from_utf8(output.stdout).unwrap();
        let line=out.lines().find_map(|s|s.find('{').map(|i|&s[i..])).unwrap();
        let doc:Value=serde_json::from_str(line).unwrap();
        let process=doc["process"].as_str().unwrap();
        assert!(process.len()==16 && process.bytes().all(|c|c.is_ascii_hexdigit() && !c.is_ascii_uppercase()));
        let start=20_500_000u64;
        let epoch=start+250_000;
        let through=doc["through"].as_u64().unwrap();
        assert!(through>=epoch+59*25_000+160_000);
        let stop=through+if fault=="joined"{5}else{0};
        let settings=fs::read(dir.join("settings")).unwrap();
        let plan=Plan::new(crate::link::Profile::Step,crate::link::Stage::Light,epoch);
        assert_eq!(settings,encode(&json!(plan)).unwrap());
        let file=|key:&str|fs::read_to_string(dir.join(format!("{key}.0000"))).unwrap_or_default();
        let (tx,rx,ops)=(file("tx"),file("rx"),file("proxy"));
        assert_eq!(tx.lines().count(),60);
        assert_eq!(rx.lines().count(),60);
        assert!(ops.lines().count()>120 && ops.ends_with('\n'));
        for (i,(sent,received)) in tx.lines().zip(rx.lines()).enumerate() {
            let t=epoch+i as u64*25_000;
            let sent:Value=serde_json::from_str(sent).unwrap();
            let received:Value=serde_json::from_str(received).unwrap();
            assert_eq!(sent,json!({"tx":[i+1,i%2,96,t,t,t]}));
            assert_eq!(received["rx"][0],i+1);
            assert_eq!(received["rx"][1],i%2);
            assert_eq!(received["rx"][2],96);
        }
        let slot=read(&suite.join("reserved"))["binding"]["attempt"]["slot"].clone();
        let id=crate::participant::sha256(&encode(&json!(["mv.i2.1","Slot",slot])).unwrap());
        let sockets=[47810u64,47811,47812].map(|port|json!([{
            "port":port,"requested":4194304,"readback":8388608,"overflow":1,
            "inode":start+port,"drops":0,"at":start
        },[start+port,0,if port==47812{through}else{stop}]]));
        let expected=json!({"header":{"clock":"CLOCK_MONOTONIC","version":"mv.i2.1",
            "record_version":"mv.i2.records.2","fixture":"udp-suite.v1","role":"proxy.light",
            "slot_id":id,"run":"12345678abcdef00","manifest_sha256":"d".repeat(64)},
            "pin":"f".repeat(64),"process":process,"start":start,"through":through,"stop":stop,
            "rows":{"proxy":ops.lines().count(),"tx":60,"rx":60},"sockets":sockets,
            "lost":0,"truncated":0,"eagain":true});
        assert_eq!(doc,expected);
        assert!(out.contains(std::str::from_utf8(&encode(&expected).unwrap()).unwrap()));
        assert_eq!(dir.read_dir().unwrap().count(),4);
    }
}

#[test]
fn udp_refuses_partial_outputs() {
    for failure in ["tx.0000","rx.0000","journal","endpoint","cut","short","panic","excess"] {
        let dir=intent(&controls(&fresh(),"Step",1),0);
        let result=invoke_fault(&dir,TIMES[0],&["light",WORK],failure);
        assert!(!result.status.success(),"{failure}");
        assert!(!String::from_utf8_lossy(&result.stdout).contains("\"header\""));
        assert!(dir.join("settings").exists());
        if failure.ends_with(".0000") {
            assert_eq!(fs::read(dir.join(failure)).unwrap(),b"prior");
            assert_eq!(dir.join("rx.0000").exists(),failure=="rx.0000");
        }
        if failure=="journal" {
            assert!(dir.join("proxy.loss").is_file());
            assert_eq!(read(&dir.join("proxy.loss"))[1],"12345678abcdef00");
        }
    }
}

#[test]
fn udp_epoch_boundary() {
    for (at,settings) in [(64_250_000,false),(64_250_001,false),(64_249_999,true)]{
        let dir=intent(&controls(&fresh(),"Step",1),0);
        let out=invoke_fault(&dir,at,&["light",WORK],"short");
        assert!(!out.status.success());
        assert_eq!(dir.join("settings").is_file(),settings);
    }
}

#[test]
fn udp_commit_requires_delivery() {
    for fault in ["late","closed"] {
        let dir=intent(&controls(&fresh(),"Step",1),0);
        let out=invoke_fault(&dir,TIMES[0],&["light",WORK],fault);
        assert!(!out.status.success(),"{fault}");
        assert!(!String::from_utf8_lossy(&out.stdout).contains("\"header\""));
        assert_eq!(fs::read_to_string(dir.join("tx.0000")).unwrap().lines().count(),60);
        assert_eq!(fs::read_to_string(dir.join("rx.0000")).unwrap().lines().count(),60);
        assert!(dir.join("proxy.0000").is_file() && !dir.join("proxy.loss").exists());
    }
}
