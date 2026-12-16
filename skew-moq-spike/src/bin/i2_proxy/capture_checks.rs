fn document(path: &Path) -> serde_json::Value {
    serde_json::from_slice(&std::fs::read(path).unwrap()).unwrap()
}

#[test]
fn proxy_main_refuses_without_descriptor() {
    // The libtest arguments lack a media descriptor. A skipped route must
    // never succeed, regardless of the wording of the parser error.
    assert!(crate::main().is_err());
}

#[test]
fn proxy_entry_finish_route() {
    use moq_native_ietf::quic::clock_monotonic_us as now;
    for corrupt in [false,true] {
        let d = fresh();
        let mut desc = descriptor();
        desc.t0 = now()+10_000_000;
        desc.watchdog = desc.t0+21_000_000;
        let plan = Plan::new(Profile::Ample,Stage::Media,desc.t0);
        let p = Participant::new(&desc,vec!["relay".into(),"v0".into(),"proxy".into()],&d,now).unwrap();
        let at = now();
        withhold(&d,at);
        let mut doc = document(&d.join("withheld"));
        doc["t0"] = desc.t0.into();
        std::fs::write(d.join("withheld"),encode(&doc).unwrap()).unwrap();
        let mut sock = Socket::empty_fixture(&plan).unwrap();
        let inode = sock.arm.inode;
        if corrupt { sock.arm.inode += 1; }
        let result = serve(p,&plan,&desc,&handoff("Ample"),capture::Environment::fixture(),|_|Ok(sock));
        assert_eq!(result.is_ok(),!corrupt);
        assert_eq!(d.join("proxy.closed").exists(),!corrupt);
        assert_eq!(d.join("proxy.facts").exists(),!corrupt);
        assert!(d.join("proxy.arm").exists());
        assert!(!d.join("proxy.end").exists());
        if !corrupt {
            let f = document(&d.join("proxy.facts"));
            assert_eq!(f["finish"][0],inode);
            assert_eq!(f["finish"][1],0);
            assert_eq!(f["status"],"withheld");
            assert!(f["through"].as_u64() <= f["finish"][2].as_u64());
        }
        let open = std::fs::read_dir("/proc/self/fd").unwrap().flatten()
            .filter_map(|entry|std::fs::read_link(entry.path()).ok())
            .any(|p|p == PathBuf::from(format!("socket:[{inode}]")));
        assert!(!open);
    }
}

#[test]
fn capture_replay_fields() {
    use std::os::unix::fs::MetadataExt;
    let dir = fresh();
    proxy_only(&dir);
    set(T0-2_500_000);
    let plan = Plan::new(Profile::Ample,Stage::Media,T0);
    let mut io = Memory::new(&dir,T0+17_000_000);
    io.inputs = vec![(T0-10_000,0);50];
    io.inputs.push((T0+1,1));
    let outcome = forward(participant(&dir,"proxy"),&plan,T0+21_000_000,io,&handoff("Ample"),(5,7),0xb2);
    assert!(outcome.is_ok());
    let d = |file:&str| document(&dir.join(file));
    assert!(dir.join("proxy/settings").exists() && dir.join("proxy.facts").exists() && dir.join("proxy.arm").exists());
    assert_eq!(d("proxy/settings"),json!(plan));
    let arm = json!({"at":T0-2_500_000,"inode":7,"port":47805,"drops":0,"overflow":1,
        "requested":4_194_304,"readback":8_388_608});
    let process = "0011223344556677";
    assert_eq!(d("proxy.arm"),json!({"version":"mv.i2.proxy.arm.1","run":RUN,"role":"proxy",
        "arm":arm,"process":process}));
    let ready = d("proxy.ready");
    assert_eq!(ready["generations"],json!({"armed":5,"clock":T0-2_500_000,
        "qualified":generation(&handoff("Ample")),"recorder":dir.join("proxy").metadata().unwrap().ino(),
        "resource":7}));
    let mut counts = [0usize;2];
    let mut n = 0;
    let raw = std::fs::read(dir.join("proxy/proxy.0000")).unwrap();
    for line in raw.split_inclusive(|&c|c==10) {
        n += 1;
        let v:serde_json::Value = serde_json::from_slice(line).unwrap();
        assert_eq!(v[0],n);
        let name = v[1].as_object().unwrap().keys().next().unwrap().as_str();
        counts[usize::from(!matches!(name,"input"|"debit"|"send"))] += 1;
    }
    assert_eq!(counts[0],51*2+50);
    let bytes = raw.len()+std::fs::read(dir.join("proxy/settings")).unwrap().len();
    // A wake may cross D. Through must be the last empty return, not D.
    let last:serde_json::Value=serde_json::from_slice(raw.split_inclusive(|&c|c==10).last().unwrap()).unwrap();
    let end = last[1]["done"][1].as_u64().unwrap();
    assert!(end >= T0+17_000_000 && end < T0+17_020_000);
    assert_eq!(d("proxy.facts"),json!({"version":"mv.i2.proxy.facts.1","run":RUN,"role":"proxy",
        "process":process,"arm":arm,"start":T0-2_500_000,"through":end,"stop":end,"finish":[7,0,end],
        "rows":n,"bytes":bytes,"shards":1,"attempted":counts,"persisted":counts,"lost":0,
        "truncated":0,"eagain":true,"granted_sends_after_t0":51,"discarded":[0,0,0,0],"status":"done"}));
    assert!(dir.join("proxy.end").exists());
    assert_eq!(d("proxy.end"),json!({"run":RUN,"role":"proxy","at":end,"released":true,"generated":51}));
}

#[test]
fn capture_arm_and_cutoff_errors() {
    use crate::socket::Arm;
    for fault in ["port","inode","drops","overflow","request","readback","arm_time","cut",
        "reuse","loss","early","future","deadline","changed","ok"] {
        let d = fresh();
        proxy_only(&d);
        let now = T0-2_500_000;
        set(now);
        withhold(&d,now);
        let p = participant(&d,"proxy");
        let plan = Plan::new(Profile::Ample,Stage::Media,T0);
        let deadline = T0+21_000_000;
        let mut arm = Arm {at:now, inode:7, port:plan.ports[2], drops:0, overflow:1,
            requested:4_194_304,readback:8_388_608};
        let mut invalid = true;
        match fault {
            "port"=>arm.port+=1, "inode"=>arm.inode=0, "drops"=>arm.drops=1,
            "overflow"=>arm.overflow=0, "request"=>arm.requested-=1, "readback"=>arm.readback-=1,
            "arm_time"=>{ arm.at+=1; invalid=false; }, _=>invalid=false,
        }
        let inode = arm.inode;
        let mut cut = false;
        let mut io = Memory::new(&d,u64::MAX);
        io.publish = false;
        let result = capture::forward(p,&plan,deadline,io,&handoff("Ample"),5,arm,capture::Environment::fixture(),|_|{
            cut = true;
            assert!(!d.join("proxy.closed").exists() && !d.join("proxy.facts").exists());
            if fault=="cut" { bail!("empty check"); }
            if fault=="changed" { std::fs::remove_file(d.join("v0.closed"))?; }
            if fault=="deadline" { set(deadline); }
            let finish = match fault { "early"=>now-1,"future"=>now+1,_=>now };
            Ok(((),(inode+u64::from(fault=="reuse"),u64::from(fault=="loss"),finish)))
        });
        assert_eq!(cut,!invalid);
        assert_eq!(result.is_ok(),fault=="ok");
        assert_eq!(d.join("proxy.arm").exists(),!invalid);
        assert_eq!(d.join("proxy.facts").exists(),fault=="ok");
        assert_eq!(d.join("proxy.closed").exists(),fault=="ok");
        assert!(!d.join("proxy.end").exists());
    }
}

#[test]
fn sender_identity_time() {
    let dir = fresh();
    set(T0+5);
    std::fs::File::create_new(dir.join("v0.quiet")).unwrap();
    let mut doc = json!({"run":RUN,"role":"v0","at":clock(),"released":true,"generated":1,"through_us":T0});
    for (key,value,ok) in [("at",json!(T0),true),("at",json!(T0-1),false),("at",json!(T0+6),false),
        ("through_us",json!(T0-1),false),("through_us",json!(T0+5),true),("through_us",json!(T0+6),false),
        ("role",json!("relay"),false),("run",json!("0000000000000001"),false),("released",json!(false),false),
        ("generated",json!(false),false),("extra",json!(1),false)] {
        let mut record = doc.clone();
        record[key] = value;
        std::fs::write(dir.join("v0.end"),encode(&record).unwrap()).unwrap();
        assert_eq!(matches!(sender(&dir,RUN,"v0",T0,clock),Ok(true)),ok);
    }
    doc.as_object_mut().unwrap().remove("through_us");
    doc["generated"]=0.into();
    doc["at"]=(T0-1).into();
    std::fs::write(dir.join("v0.end"),encode(&doc).unwrap()).unwrap();
    assert!(sender(&dir,RUN,"v0",T0,clock).is_err());
    std::fs::write(dir.join("v0.end"),serde_json::to_vec(&doc).unwrap()).unwrap();
    assert!(matches!(sender(&dir,RUN,"v0",T0,clock),Ok(false)));
}

#[test]
fn sender_shutdown_matrix() {
    set(T0-1);
    for key in ["relay","v0"] {
        for cause in ["bind","handshake","setup","withheld","other"] {
            let d = fresh();
            let p = participant(&d,"proxy");
            withhold(&d,clock());
            let path = d.join(format!("{key}.closed"));
            let mut doc = document(&path);
            doc["cause"]=cause.into();
            std::fs::write(&path,encode(&doc).unwrap()).unwrap();
            assert_eq!(matches!(capture::withheld_senders(&p),Ok(true)),cause!="other");
        }
        for marker in ["observed","end"] {
            let d = fresh();
            let p = participant(&d,"proxy");
            withhold(&d,clock());
            std::fs::File::create_new(d.join(format!("{key}.{marker}"))).unwrap();
            assert!(capture::withheld_senders(&p).is_err());
        }
        for (field,val) in [("at",json!(T0)),("at",json!("x")),("role",json!("wrong")),
            ("run",json!("abc")),("released",json!(true)),("generated",json!(1))] {
            let d = fresh();
            let p = participant(&d,"proxy");
            withhold(&d,clock());
            let path = d.join(format!("{key}.closed"));
            let mut doc = document(&path);
            doc[field] = val;
            std::fs::write(&path,encode(&doc).unwrap()).unwrap();
            assert!(capture::withheld_senders(&p).is_err());
        }
    }
    for kind in ["valid","future","clock","foreign","two","absent"] {
        let d = fresh();
        let p = participant(&d,"proxy");
        withhold(&d,clock());
        if kind!="two" { std::fs::remove_file(d.join("v0.closed")).unwrap(); }
        if kind=="absent" { std::fs::remove_file(d.join("relay.closed")).unwrap(); }
        let mut doc=json!({"version":"mv.i2.unstarted.1","run":RUN,"role":"v0","at":clock()});
        match kind {
            "future"=>doc["at"]=T0.into(),"clock"=>doc["at"]=false.into(),
            "foreign"=>doc["role"]="relay".into(),_=>{}
        }
        p.atomic("proxy.unstarted",&doc).unwrap();
        match kind {
            "absent"=>assert!(matches!(capture::withheld_senders(&p),Ok(false))),
            "valid"=>assert!(matches!(capture::withheld_senders(&p),Ok(true))),
            _=>assert!(capture::withheld_senders(&p).is_err()),
        }
    }
}

#[test]
fn suite_retry_fields() {
    for (profile,name) in [(Profile::Step,"Step"),(Profile::Pressure,"I1-pressure")] {
        let plan = Plan::new(profile,Stage::Media,T0);
        for attempt in [1,2] {
            let mut h:serde_json::Value=serde_json::from_slice(&handoff("Step")).unwrap();
            h["service"] = if profile==Profile::Pressure {
                serde_json::from_str(PRESSURE).unwrap()
            } else { h["service"].clone() };
            h["binding"]["attempt"]["slot"]["profile"]=name.into();
            h["event"]["profile"]=name.into();
            h["event"]["suite_try"]=attempt.into();
            h["binding"]["attempt"]["number"]=attempt.into();
            if attempt==2 { h["binding"]["previous"]=json!("a".repeat(64)); }
            assert!(qualified(&encode(&h).unwrap(),&plan).is_ok());
            for (field,wrong) in [
                ("/binding/attempt/manifest_sha256",json!("a")),
                ("/binding/attempt/run",json!("777777777777777")),
                ("/binding/attempt/run",json!("777777777777777X")),
                ("/binding/attempt/number",json!(3-attempt)),
                ("/binding/attempt/slot/profile",json!("Ample")),
                ("/binding/attempt/slot/version",json!("old")),
                ("/binding/attempt/slot/fixture",json!("comparison.v1")),
                ("/binding/attempt/slot/arm",json!("FULL")),
                ("/binding/attempt/slot/block",json!(1)),
                ("/binding/attempt/slot/speed",json!("V1")),
                ("/binding/attempt/slot/inherited_manifest_sha256",json!("d".repeat(64))),
                ("/binding/previous",if attempt==1 {json!("a".repeat(64))} else {json!(null)}),
                ("/binding/start",json!(u64::MAX)), ("/binding/deadline",json!(65000001)),
                ("/binding/preflight/0",json!(0)), ("/binding/preflight/1",json!(1)),
                ("/binding/root",json!("relative")),
            ] {
                let mut bad = h.clone();
                *bad.pointer_mut(field).unwrap() = wrong;
                assert!(qualified(&encode(&bad).unwrap(),&plan).is_err());
            }
            h["binding"]["attempt"]["extra"]=true.into();
            assert!(qualified(&encode(&h).unwrap(),&plan).is_err());
        }
    }
}

#[test]
fn pressure_capture() {
    let d=fresh();
    proxy_only(&d);
    set(T0-2_500_000);
    let plan=Plan::new(Profile::Pressure,Stage::Media,T0);
    let mut h:serde_json::Value=serde_json::from_slice(&handoff("Step")).unwrap();
    h["binding"]["attempt"]["slot"]["profile"]=json!("I1-pressure");
    h["event"]["profile"]=json!("I1-pressure");
    h["service"]=service(&plan);
    let mut wrong=h.clone();
    wrong["binding"]["attempt"]["run"]=json!(RUN);
    let invoke = |doc:&serde_json::Value|forward(participant(&d,"proxy"),&plan,T0+11_000_000,
        Memory::new(&d,T0+6_000_000),&encode(doc).unwrap(),(5,7),0xb2);
    assert!(invoke(&wrong).is_err());
    assert!(!d.join("proxy").exists());
    assert!(invoke(&h).is_ok());
    let facts = document(&d.join("proxy.facts"));
    assert_eq!(facts["through"],T0+7_000_000);
    assert_eq!(facts["status"],"done");
}

#[test]
fn loss_pipe_identity() {
    use std::os::fd::{AsRawFd, IntoRawFd};
    let id = "0123456789abcdef";
    for kind in ["read","file","collision","decimal","uppercase","short","valid"] {
        let (d,p)=setup();
        let mut desc=descriptor();
        let (read,write)=std::io::pipe().unwrap();
        let file=std::fs::File::create(d.join("plain")).unwrap();
        let fd=match kind {
            "read"=>read.into_raw_fd(), "file"=>file.into_raw_fd(), _=>write.into_raw_fd(),
        };
        // Own exactly one raw descriptor, including on a rejected parse.
        assert_eq!(unsafe { libc::fcntl(fd,libc::F_SETFL,libc::O_NONBLOCK) },0);
        desc.fd=if kind=="collision" {fd} else {fd+1};
        let raw=if kind=="decimal" {format!("0{fd}")} else {fd.to_string()};
        let value=match kind { "uppercase"=>id.to_uppercase(), "short"=>id[1..].to_string(), _=>id.to_string() };
        let parsed=capture::Environment::parse(&p,&desc,value,raw);
        if parsed.is_err() {
            // SAFETY: a rejected descriptor stayed with this test.
            use std::os::fd::FromRawFd;
            let owned=unsafe{ std::fs::File::from_raw_fd(fd) };
            assert_eq!(owned.as_raw_fd(),fd);
        }
        assert_eq!(parsed.is_ok(),kind=="valid");
        if kind!="valid" {
            let reason = if matches!(kind,"uppercase"|"short") { "I2_PROXY_PROCESS" } else { "I2_LOSS_FD" };
            assert_eq!(document(&d.join("proxy.fault")),json!({"version":"mv.i2.proxy.fault.1",
                "run":RUN,"role":"proxy","at":clock(),"reason":reason}));
        }
    }
}

#[test]
fn post_grant_inhibit() {
    for kind in ["before","after","missing_lock","withhold","malformed","busy","revoking"] {
        let (d,p)=setup();
        let mut f=Fence::new(p,T0+21_000_000);
        if kind=="before" {
            assert!(f.check().is_err());
            assert!(matches!(f.stop,Some(Stop::Fault(_))));
            continue;
        }
        publish(&d);
        set(T0-900_000);
        assert!(!f.fenced(clock()).unwrap());
        let path=d.join("release.lock");
        match kind {
            "after"=>{ f.p.decision.inhibit("guard",clock).unwrap(); },
            "missing_lock"=>std::fs::remove_file(path).unwrap(),
            "withhold"=>withhold(&d,clock()),
            "malformed"=>std::fs::write(d.join("proxy.revoked"),b"bad").unwrap(),
            _=>{
                let lock=std::fs::File::open(path).unwrap();
                lock.lock().unwrap();
                if kind=="revoking" { std::fs::File::create_new(d.join("proxy.revoked")).unwrap(); }
                let state=f.check();
                assert_eq!(matches!(state,Ok(Check::Busy)),kind=="busy");
                assert_eq!(matches!(state,Ok(Check::Revoking)),kind=="revoking");
                continue;
            }
        }
        assert!(f.check().is_err());
        if kind!="missing_lock" { assert!(matches!(f.stop,Some(Stop::Fault(_)))); }
    }
}

#[test]
fn media_descriptor_child() {
    if std::env::var_os("W8_MEDIA_DESCRIPTOR_UNIT").is_none() { return; }
    use std::{io::{Write,Seek},os::fd::{IntoRawFd,FromRawFd}};
    let path = std::env::current_dir().unwrap();
    let mut d = json!({"schema":"mv.i2.1","clock":"CLOCK_MONOTONIC","role":"proxy","run":RUN,
        "kind":"concurrent.v1","t0_us":T0,"limits":{"watchdog_us":21_000_000},
        "profile":"Ample","ports":{"relay":47800,"v0":47802,"proxy":47805},
        "server":47800,"client":47802,"release_path":path.join("release.json")});
    d["config_id"]=sha256(&encode(&d).unwrap()).into();
    let raw=encode(&d).unwrap();
    // SAFETY: the owned test-only memfd contains this synthetic projection.
    let fd=unsafe{libc::memfd_create(c"projection".as_ptr(),libc::MFD_ALLOW_SEALING)};
    assert!(fd>=3);
    let mut file=unsafe{std::fs::File::from_raw_fd(fd)};
    file.write_all(&raw).unwrap();
    file.rewind().unwrap();
    let flags=libc::F_SEAL_WRITE|libc::F_SEAL_GROW|libc::F_SEAL_SHRINK|libc::F_SEAL_SEAL;
    assert_eq!(unsafe{libc::fcntl(fd,libc::F_ADD_SEALS,flags)},0);
    let argv=["i2_proxy","--i2","proxy",RUN,"concurrent.v1",&T0.to_string(),&file.into_raw_fd().to_string(),
        &sha256(&raw),&"cd".repeat(32),"-1",&(T0+21_000_000).to_string(),&"ef".repeat(32)].map(String::from);
    assert!(entry(&argv,||T0-3_000_000).is_err());
}

#[test]
fn media_entry_environment() {
    for (handoff_ok, process, expected) in [(false,"bad",None),(true,"bad",Some("I2_PROXY_PROCESS")),
        (true,"0011223344556677",Some("I2_LOSS_FD"))] {
        let d=fresh();
        let bytes=if handoff_ok {handoff("Ample")} else {minimal("Ample")};
        std::fs::write(d.join("handoff.json"),bytes).unwrap();
        let status=std::process::Command::new(std::env::current_exe().unwrap())
            .args(["--exact","release::tests::media_descriptor_child"])
            .env("W8_MEDIA_DESCRIPTOR_UNIT","1").env("I2_PROXY_PROCESS",process)
            .env("I2_LOSS_FD","invalid").current_dir(&d).output().unwrap();
        assert!(status.status.success());
        assert_eq!(d.join("proxy.fault").exists(),expected.is_some());
        if let Some(reason)=expected { assert_eq!(document(&d.join("proxy.fault"))["reason"],reason); }
        assert!(!d.join("proxy.arm").exists() && !d.join("proxy").exists());
    }
}

#[test]
fn proxy_socket_readback() {
    let plan = Plan::new(Profile::Ample,Stage::Media,T0);
    let mut sock = Socket::empty_fixture(&plan).unwrap();
    assert!(sock.finish().is_ok());
    sock.arm.inode += 1;
    assert!(sock.finish().is_err());
}

#[test]
fn relay_last_sender() {
    let (d,p) = setup();
    let mut f = Fence::new(p,T0+21_000_000);
    publish(&d);
    set(T0-900_000);
    assert!(!f.fenced(clock()).unwrap());
    set(T0+15_000_000);
    ended(&d,"v0",true);
    assert!(!f.fenced(clock()).unwrap());
    ended(&d,"relay",true);
    set(clock()+2_000);
    assert!(f.fenced(clock()).unwrap());
}

#[test]
fn fence_at_each_media_send() {
    struct One { at:u64, delivered:bool, sends:usize }
    impl Port for One {
        fn now(&self)->u64 {self.at}
        fn receive(&mut self)->Result<Read>{
            if self.delivered{return Ok(Read::Empty);}
            self.delivered=true;
            Ok(Read::Packet(1,crate::probes::payload(1,1,100),self.at))
        }
        fn poll(&mut self,request:u64)->Result<(u64,u64,u64,crate::link::Wake)> {
            let start=self.at;
            self.at=request;
            Ok((start,request-start,request,crate::link::Wake::Timer))
        }
        fn send(&mut self,_:usize,data:&[u8])->Result<usize>{
            self.sends+=1;
            self.at+=1;
            Ok(data.len())
        }
    }
    for (stage,error) in [(Stage::Light,false),(Stage::Media,false),(Stage::Media,true)]{
        let plan=Plan::new(Profile::Ample,stage,T0);
        let mut io=One{at:T0-1,delivered:false,sends:0};
        let due=io.at+10_000;
        let mut calls=0;
        let mut done=false;
        let mut sends=0;
        let mut j=Journal::default();
        let result=crate::link::drive(&mut io,&plan,T0+40_000,&mut j,|at|{
            if at==due {
                calls+=1;
                if error && calls==2{bail!("stopped between service and send");}
            }
            Ok(if stage==Stage::Media{at==due && calls==2}else{at>=due})
        },|_,op|{
            if matches!(op,Op::Send(..)){sends+=1;}
            done|=matches!(op,Op::Done(..));
            Ok(())
        });
        assert_eq!(result.is_err(),error);
        assert_eq!(calls,if stage==Stage::Media{2}else{1});
        assert_eq!(io.sends,usize::from(!error));
        assert_eq!(sends,io.sends);
        assert_eq!(done,!error);
    }
}

#[test]
fn discard_until_empty() {
    use crate::socket::Arm;
    struct Pending<'a> { case:&'a str, count:&'a std::cell::Cell<usize>, dir:PathBuf, at:u64, deadline:u64 }
    impl Port for Pending<'_> {
        fn now(&self)->u64 {
            if self.case=="watchdog" && self.count.get()>=1 {self.deadline}else{self.at}
        }
        fn receive(&mut self)->Result<Read>{
            self.count.set(self.count.get()+1);
            match self.count.get() {
                1=>Ok(Read::Interrupted),
                2 if self.case=="overflow"=>bail!("socket overflow"),
                2=>Ok(Read::Packet(0,vec![0;13],self.at)),
                3=>{
                    std::fs::rename(self.dir.join("pending"),self.dir.join("v0.closed"))?;
                    if self.case=="sender"{set(self.deadline);}
                    Ok(Read::Empty)
                }
                4=>Ok(Read::Interrupted),
                5=>Ok(Read::Packet(1,vec![0;17],self.at)),
                6=>Ok(Read::Empty),
                _=>bail!("read beyond empty"),
            }
        }
        fn poll(&mut self,_:u64)->Result<(u64,u64,u64,crate::link::Wake)>{bail!("poll")}
        fn send(&mut self,_:usize,_:&[u8])->Result<usize>{bail!("send")}
    }
    for (case,expected) in [("pass",6),("overflow",2),("watchdog",1),("sender",3)] {
        let dir=fresh();
        proxy_only(&dir);
        let at=T0-2_500_000;
        let deadline=T0+21_000_000;
        set(at);
        withhold(&dir,at);
        std::fs::rename(dir.join("v0.closed"),dir.join("pending")).unwrap();
        let plan=Plan::new(Profile::Ample,Stage::Media,T0);
        let arm=Arm{port:plan.ports[2],inode:7,at,requested:4_194_304,readback:8_388_608,overflow:1,drops:0};
        let count=std::cell::Cell::new(0);
        let io=Pending{case,count:&count,dir:dir.clone(),at,deadline};
        let p=participant(&dir,"proxy");
        let result=capture::forward(p,&plan,deadline,io,&handoff("Ample"),5,arm,
            capture::Environment::fixture(),|_|Ok(((),(7,0,at))));
        assert_eq!(count.get(),expected,"{case}");
        assert_eq!(result.is_ok(),case=="pass","{case}");
        assert_eq!(dir.join("proxy.closed").exists(),case=="pass");
        assert_eq!(dir.join("proxy.facts").exists(),case=="pass");
        assert!(!dir.join("proxy.end").exists());
        if case=="pass"{
            let f=document(&dir.join("proxy.facts"));
            assert_eq!(f["discarded"],json!([0,0,2,30]));
            assert_eq!(f["status"],"withheld");
            assert_eq!(f["eagain"],true);
            assert_eq!(document(&dir.join("proxy.closed"))["cause"],"withheld");
        }
    }
}

#[test]
fn retained_revoked_discard() {
    let dir=fresh();
    proxy_only(&dir);
    set(T0-2_500_000);
    let at=T0-100_000;
    let mut port=Memory::new(&dir,u64::MAX);
    port.revoke_at=Some(at);
    port.inputs=vec![(at,0),(at+1,1)];
    let plan=Plan::new(Profile::Ample,Stage::Media,T0);
    let result=forward(participant(&dir,"proxy"),&plan,T0+21_000_000,port,&handoff("Ample"),(5,7),0xb2);
    assert!(result.is_ok());
    let f=document(&dir.join("proxy.facts"));
    assert_eq!(f["status"],"revoked");
    assert_eq!(f["discarded"],json!([1,100,1,100]));
    assert_eq!(f["granted_sends_after_t0"],0);
    assert_eq!(document(&dir.join("proxy.end"))["generated"],0);
    assert!(!std::fs::read_to_string(dir.join("decision.lock")).unwrap().contains("INHIBITED"));
    assert!(!dir.join("proxy.closed").exists());
}

#[test]
fn failed_proxy_terminal() {
    for case in ["drive","facts","close","ok"] {
        let d=fresh();
        proxy_only(&d);
        set(T0-2_500_000);
        let mut io=Memory::new(&d,u64::MAX);
        io.publish=false;
        if case=="drive" { io.inputs.push((clock(),2)); }
        else { withhold(&d,clock()); }
        if case=="facts" { std::fs::create_dir(d.join("proxy.facts")).unwrap(); }
        // Collide with the late close, after the zero-production observation.
        let p=participant(&d,"proxy");
        let plan=Plan::new(Profile::Ample,Stage::Media,T0);
        let arm=crate::socket::Arm{port:plan.ports[2],inode:7,at:clock(),requested:4_194_304,
            readback:8_388_608,overflow:1,drops:0};
        let mut cut=false;
        let result=capture::forward(p,&plan,T0+21_000_000,io,&handoff("Ample"),5,arm,
            capture::Environment::fixture(),|_|{
                cut=true;
                if case=="close"{std::fs::create_dir(d.join("proxy.closed"))?;}
                Ok(((),(7,0,clock())))
            });
        assert_eq!(cut,case!="drive");
        assert_eq!(result.is_ok(),case=="ok");
        assert_eq!(d.join("proxy.facts").is_file(),matches!(case,"ok"|"close"));
        assert_eq!(d.join("proxy.closed").is_file(),case=="ok");
        assert!(!d.join("proxy.end").exists());
        let veto=std::fs::read_to_string(d.join("decision.lock")).unwrap();
        assert_eq!(veto.contains("INHIBITED"),case=="drive");
    }
}
