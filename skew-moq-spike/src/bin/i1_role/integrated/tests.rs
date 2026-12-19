use super::*;
use super::super::tests::{disposable,plan};
use std::cell::Cell;

const T:u64=20_000_000;
const RUN:u64=0x1234567890abcdef;
thread_local!{ static TIME:Cell<u64>=const{Cell::new(T-100_000)}; }
fn clock()->u64{TIME.get()}
type Rows=Arc<Mutex<Vec<Value>>>;
fn count(rows:&Rows,kind:&str)->usize{rows.lock().unwrap().iter().filter(|r|r["kind"]==kind).count()}
async fn wait(rows:&Rows,kind:&str,n:usize){
    if tokio::time::timeout(Duration::from_secs(2),async{
        while count(rows,kind)<n{tokio::task::yield_now().await;}
    }).await.is_err(){
        let rows=rows.lock().unwrap();
        let mut counts=BTreeMap::new();
        for row in rows.iter(){
            *counts.entry(row["kind"].as_str().unwrap()).or_insert(0)+=1;
            if row["error"].is_string() || row["kind"]=="revoke" || row["kind"]=="task_end"{eprintln!("{row}");}
        }
        let message=format!("missing {kind} {n}: {counts:?}");
        drop(rows);
        panic!("{message}")
    }
}

#[tokio::test]
async fn w8_d2_schedule_close()->Result<()> {
    let rows=Rows::default();
    let log=rows.clone();
    let mut frames=[[[0usize;2];16];15];
    for row in &mut frames{row[..4].fill([8,2]);}
    let projection=json!({"schema":"mv.i2.1","kind":"comparison.v1","role":"relay",
        "run":format!("{RUN:016x}"),"pictures":420,"clock":"CLOCK_MONOTONIC","t0_us":T,
        "phase":0,"rows":frames,"transport":{"max_request_id":8192},"policy":"FULL"});
    let mut role=Role::prepare(&projection,"d".repeat(64),"relay",None,Arc::new(move|v| log.lock().unwrap().push(v)),clock,None)?;
    TIME.set(T+17_000_001);
    role.production(None,|_,_|None).await?;
    assert_eq!(role.generated(),(0,None));
    assert_eq!(count(&rows,"ScheduleClose"),1,"no independent relay schedule fence");
    Ok(())
}
#[test]
fn w8_d2_viewer_stamps()->Result<()>{
    let mut frames=[[[0usize;2];16];15];
    for row in &mut frames{row[..4].fill([8,2]);}
    // Public viewer fields after i2.plan projection and the W8 mask split.
    let config=json!({"schema":"mv.i2.1","kind":"comparison.v1","role":"v0","report_id":66,
        "run":format!("{RUN:016x}"),"pictures":420,"clock":"CLOCK_MONOTONIC","t0_us":T,
        "phase":0,"dynamic":false,"rows":frames,"transport":{"max_request_id":8192}});
    for outcome in ["returned","error","unclosed"]{
        let dir=std::env::temp_dir().join(format!("w8-viewer-{}",uuid::Uuid::new_v4()));
        fs::create_dir(&dir)?;
        let j=JournalOwner::open(&dir.join("v0"),RUN,"v0",4<<20,&mut Budget(0))?;
        let role=Role::prepare(&config,"d".repeat(64),"v0",None,j.sink(),clock,None)?;
        for i in 0..420{
            let at=if i==419 && outcome=="unclosed"{T+14_000_001}else{T+i as u64*1_000_000/30};
            TIME.set(at);
            role.plan.generation(&role.sink,Some(0),"report",i,at);
        }
        assert_eq!(role.generated(),(420,Some(if outcome=="unclosed"{T+14_000_001}else{T+13_966_666})));
        TIME.set(T+14_450_000);
        if outcome!="unclosed"{role.schedule_close(outcome=="returned");}
        drop(role);
        j.seal(clock(),json!({}),"closed")?;
        let raw=fs::read_to_string(dir.join("v0/00000.i1"))?;
        let close=raw.lines().find(|s|s.contains("ScheduleClose"));
        if outcome=="unclosed"{assert!(close.is_none());continue;}
        let row=close.context("viewer fence")?;
        let doc:Value=serde_json::from_str(row)?;
        assert_eq!(doc[4]["indices"],json!({"report":420}));
        assert_eq!(doc[4]["reason"],outcome);
        crate::release::golden(&format!("viewer-{outcome}.row"),format!("{row}\n").as_bytes());
        if outcome=="returned"{
            crate::release::golden("report.row",format!("{}\n",raw.lines().nth(420).unwrap()).as_bytes());
        }
    }
    Ok(())
}
#[test]
fn w8_d2_real_stamps()->Result<()>{
    let dir=std::env::temp_dir().join(format!("w8-schedule-{}",uuid::Uuid::new_v4()));
    fs::create_dir(&dir)?;
    let j=JournalOwner::open(&dir.join("shared"),RUN,"shared",4<<20,&mut Budget(0))?;
    let mut frames=[[[0usize;2];16];15];
    for row in &mut frames{row[..4].fill([8,2]);}
    let config=json!({"schema":"mv.i2.1","kind":"comparison.v1","role":"shared",
        "run":format!("{RUN:016x}"),"pictures":420,"clock":"CLOCK_MONOTONIC","t0_us":T,
        "phase":0,"rows":frames,"transport":{"max_request_id":8192}});
    let role=Role::prepare(&config,"d".repeat(64),"shared",None,j.sink(),clock,None)?;
    for tick in 0..1260{
        let at=T+tick as u64*1_000_000/90;
        TIME.set(at);
        if tick%3==0{role.plan.generation(&role.sink,None,"picture",tick/3,at);}
        role.plan.generation(&role.sink,None,"tick",tick,at);
    }
    assert_eq!(role.generated(),(1680,Some(T+13_988_888)));
    TIME.set(T+14_450_000);
    role.schedule_close(true);
    assert_eq!(role.generated(),(1680,Some(T+13_988_888)));
    drop(role);
    j.seal(clock(),json!({}),"closed")?;
    let file=fs::read_to_string(dir.join("shared/00000.i1"))?;
    let lines:Vec<_>=file.lines().collect();
    let at=|n:usize|serde_json::from_str::<Value>(lines[n]).unwrap();
    assert_eq!(at(1677)[1],T+13_966_666);
    assert_eq!(at(1681)[2],"ScheduleClose");
    assert_eq!(at(1681)[4]["indices"],json!({"picture":420,"tick":1260}));
    assert_eq!(at(1681)[4]["horizon_us"],T+14_000_000);
    for (n,name) in [(1677,"picture.row"),(1680,"tick.row"),(1681,"schedule.row")]{
        crate::release::golden(name,format!("{}\n",lines[n]).as_bytes());
    }
    let j=JournalOwner::open(&dir.join("relay"),RUN,"relay",4<<20,&mut Budget(0))?;
    TIME.set(T-1);
    let l=Observer::new(RUN,clock,j.sink()).link(true,None,"127.0.0.1:47801".parse()?,T+17_000_000)?;
    l.enable_i2_meter()?;
    TIME.set(T+5_000_000);
    l.i2_accept_stop(clock(),"closed")?;
    drop(l);
    j.seal(clock(),json!({}),"closed")?;
    let file=fs::read_to_string(dir.join("relay/00000.i1"))?;
    let row=file.lines().find(|s|s.contains("i2_accept_stop")).unwrap();
    crate::release::golden("terminal.row",format!("{row}\n").as_bytes());
    Ok(())
}
#[tokio::test]
async fn w8_a05_partial_tasks()->Result<()>{
    let dir=std::env::temp_dir().join(format!("w8-partial-{}",uuid::Uuid::new_v4()));
    fs::create_dir(&dir)?;
    let j=JournalOwner::open(&dir.join("relay"),RUN,"relay",4<<20,&mut Budget(0))?;
    let mut frames=[[[0usize;2];16];15];
    for row in &mut frames{row[..4].fill([8,2]);}
    let config=json!({"schema":"mv.i2.1","kind":"comparison.v1","role":"relay",
        "run":format!("{RUN:016x}"),"pictures":420,"clock":"CLOCK_MONOTONIC","t0_us":T,
        "phase":0,"rows":frames,"transport":{"max_request_id":8192},"policy":"FULL"});
    let mut role=Role::prepare(&config,"d".repeat(64),"relay",None,j.sink(),clock,None)?;
    TIME.set(T-3_000_000);
    let held=Arc::new(());
    let owner=held.clone();
    checked(role.owner.spawn("upload",async move{
        let _owner=owner;
        std::future::pending::<std::result::Result<(),&str>>().await
    }))?;
    assert_eq!(role.owner.active(),1);
    role.cancel_setup().await?;
    assert_eq!(Arc::strong_count(&held),1);
    let seal=j.seal(clock(),json!({}),"closed")?;
    assert_eq!(seal["lost"],0);
    let file=fs::read_to_string(dir.join("relay/00000.i1"))?;
    let row=file.lines().find(|s|s.contains("setup_join")).context("join")?;
    assert_eq!(serde_json::from_str::<Value>(row)?[4]["active"],0);
    crate::release::golden("setup_join.row",format!("{row}\n").as_bytes());
    Ok(())
}

#[tokio::test]
async fn w8_b08_actual_callback()->Result<()>{
    for arm in ["FILTER-RELAY","FILTER-FRESH"]{
        for gap in ["none","grid","io","validation","reader"]{
            let rows=Rows::default();
            let log=rows.clone();
            let mut frames=[[[0usize;2];16];15];
            for row in &mut frames{row[..4].fill([8,2]);}
            let config=json!({"schema":"mv.i2.1","kind":"comparison.v1","role":"relay",
                "run":format!("{RUN:016x}"),"pictures":420,"clock":"CLOCK_MONOTONIC","t0_us":T,
                "phase":0,"rows":frames,"transport":{"max_request_id":8192},"policy":arm});
            let dir=std::env::temp_dir().join(format!("w8-proof-{}",uuid::Uuid::new_v4()));
            fs::create_dir(&dir)?;
            let journal=JournalOwner::open(&dir.join("relay"),RUN,"relay",4<<20,&mut Budget(0))?;
            let raw=journal.sink();
            let role=Role::prepare(&config,"d".repeat(64),"relay",None,Arc::new(move|r|{
                raw(r.clone());log.lock().unwrap().push(r)
            }),clock,None)?;
            let proof=role.coverage();
            TIME.set(T-1);
            let l=role.observer.link(true,None,"127.0.0.1:47801".parse()?,T+17_000_000)?;
            l.enable_i2_meter()?;
            l.event(json!({"kind":"i2_monitor_start","established":T-1}));
            if gap!="reader"{l.event(json!({"kind":"AnchorReader","active":true}));}
            if gap!="io"{l.i2_raw(2,"accept",clock(),0,0,"ok")?;}
            if gap=="io"{l.event(json!({"kind":"i2_raw","io_seq":2,"actual":clock(),"action":"accept"}));}
            if gap=="validation"{role.sink.record(clock(),json!({"kind":"Validation","valid":false,
                "receipt":{"work":{"session":l.session,"job":[1,0,0]}}}));}
            let j=T+150_000;
            for t in (T..=j).step_by(10_000){
                if t==T+90_000 && gap=="grid"{continue;}
                TIME.set(t);
                l.event(json!({"kind":"i2_stats","scheduled":t,"actual":t,"in_bin":true,
                    "missed":0,"lost":0,"duplicate":false,"inventory":false}));
            }
            for at in [j-1,j]{TIME.set(at); assert!(proof(0,0).is_none());}
            TIME.set(j+1);
            for v in 0..3{
                let witness=proof(v,0);
                assert_eq!(witness,if gap=="none"{Some(j)}else{None},"{arm} {gap}");
                let gate=checked(role.hub.as_ref().unwrap().lock().unwrap().viewer(v))?;
                let mut gate=gate.lock().unwrap();
                let shadow=checked(gate.shadow(0,witness))?;
                assert_eq!(shadow.is_some(),gap=="none");
                assert!(checked(gate.shadow(0,witness))?.is_none());
                assert!(!gate.activated(0) && gate.intent(0).is_none() && gate.next_open().is_none());
            }
            drop(proof);
            drop(l);
            drop(role);
            let seal=journal.seal(clock(),json!({}),"closed")?;
            assert_eq!(seal["lost"],0);
            let file=fs::read_to_string(dir.join("relay/00000.i1"))?;
            assert_eq!(file.lines().filter(|s|s.contains("AnchorCoverage")).count(),if gap=="none"{3}else{0});
            if arm=="FILTER-RELAY" && gap=="none"{
                for kind in ["AnchorReader","AnchorCoverage"]{
                    let row=file.lines().find(|s|s.contains(kind)).context("sealed A1 witness")?;
                    crate::release::golden(&format!("{kind}.row"),format!("{row}\n").as_bytes());
                }
            }
            let log=rows.lock().unwrap();
            let intents:Vec<_>=log.iter().filter(|r|r["kind"]=="Intent").collect();
            assert_eq!(intents.len(),if gap=="none"{3}else{0});
            assert!(intents.iter().all(|r|r["executed"]==false && r["shadow_only"]==true && r["decision"].is_null()));
        }
    }
    Ok(())
}

struct Budget(u64);
impl Reservations for Budget{
    fn reserve_native(&mut self,_:&str,n:u64)->Result<()>{ensure!(self.0==0,"duplicate");self.0=n;Ok(())}
    fn extend_native(&mut self,_:&str,n:u64)->Result<()>{ensure!(n>self.0 && n<=16<<20,"quota");self.0=n;Ok(())}
}

// Cumulative visual receipt fence used by the six-picture SUB production fixture.
fn prefix_visuals(viewer:usize,i:usize)->usize{
    let per_refresh=if viewer==0{6}else{7};
    8*(i+1).min(3)+per_refresh*i.saturating_sub(2)
}

#[test]
fn w8_prefix_viewer_admissions(){
    // I2 §2.1. Four occupied tiles at startup. The masks 7 and 14 select
    // three tiles, with one adjacent occupied base for each fast viewer.
    let expected=[[8,8,8,6,6,6],[8,8,8,7,7,7],[8,8,8,7,7,7]];
    for (v,admissions) in expected.into_iter().enumerate(){
        for i in 0..6{
            assert_eq!(prefix_visuals(v,i),admissions[..=i].iter().sum::<usize>(),
                "admission fence v{v} picture {i}");
        }
    }
}

#[tokio::test]
async fn all_arms()->Result<()>{
    use d::Arm::*;
    let (cert,key)=disposable()?;
    let path=format!("/proc/self/fd/{}",cert.as_raw_fd());
    let root=std::env::var_os("INT2A_SYNTHETIC").map(std::path::PathBuf::from);
    for (arm,branch) in [Full,AllBase,Blind,L1,L6,L30,Relay,Fresh,Sub,Sub].into_iter()
        .zip([None,None,None,None,None,None,None,None,Some(Start::AbsoluteStart),Some(Start::LargestObject)]){
        TIME.set(T-100_000);
        let name=branch.map_or_else(||format!("{arm:?}"),|s|format!("{s:?}"));
        let reentry=std::env::var_os("I2_TEST_REENTRY").is_some();
        if reentry && arm!=Sub{continue;}
        let dir=root.as_ref().map(|r|r.join(&name));
        let slot=match &dir{Some(p)=>fs::read_to_string(p.join("slot"))?,None=>"d".repeat(64)};
        let mut rows=[[[0usize;2];16];15];
        for row in &mut rows{row[..4].fill([8,2]);}
        let roles=["relay","shared","v0","v1","v2"];
        let mut journals=vec![];
        let logs:Vec<Rows>=(0..5).map(|_|Rows::default()).collect();
        let mut owners=vec![];
        for (i,role) in roles.into_iter().enumerate(){
            let log=logs[i].clone();
            let journal=if let Some(dir)=&dir{
                let mut b=Budget(0);
                let journal=JournalOwner::open(&dir.join(role),RUN,role,2<<20,&mut b)?;
                journal.extend(16<<20,&mut b)?;
                let sink=journal.sink();
                journals.push(journal);
                Some(sink)
            }else{None};
            let emit=Arc::new(move|v:Value|{
                if let Some(s)=&journal{s(v.clone());}
                log.lock().unwrap().push(v);
            });
            let dynamic=arm==Sub && role=="v0";
            let mut projection=json!({"schema":"mv.i2.1","kind":"comparison.v1","role":role,
                "run":format!("{RUN:016x}"),"pictures":420,"clock":"CLOCK_MONOTONIC","t0_us":T,
                "phase":0,"rows":rows,"transport":{"max_request_id":8192}});
            if role=="relay"{projection["policy"]=json!(arm);}
            if role.starts_with('v'){
                projection["dynamic"]=json!(dynamic);
                projection["report_id"]=json!(if dynamic{18}else{66});
            }
            if let Some(p)=dir.as_ref().map(|d|d.join(format!("{role}.json"))).filter(|p|p.is_file()){
                projection=serde_json::from_slice(&fs::read(p)?)?;
            }
            owners.push(Role::prepare(&projection,slot.clone(),role,if dynamic||role=="relay"{branch}else{None},emit,clock,None)?);
        }
        let (head,clients)=owners.split_first_mut().unwrap();
        let no_log:Sink=Arc::new(|_|{});
        let (server,_socket)=network::endpoint(&plan("relay"),&key.as_raw_fd().to_string(),Path::new(&path),&no_log)?;
        let mut server=server.server.context("listener")?;
        let addr=server.local_addr()?;
        let url=format!("https://{addr}/").parse()?;
        let mut endpoints=vec![];
        for client in clients.iter_mut(){
            let v=viewer(client.role)?;
            let (endpoint,socket)=network::endpoint(&plan(client.role),"-1",Path::new(&path),&no_log)?;
            let peer=endpoint.client.local_addr()?;
            let (a,b)=tokio::join!(endpoint.client.connect_native(&url,Some(addr)),server.accept_native());
            tokio::time::timeout(Duration::from_secs(4),async{
                tokio::try_join!(client.paired(a?.0,v,addr),head.paired(b.context("peer")?.0,v,peer))
            }).await.context("paired setup")??;
            endpoints.push((endpoint,socket));
        }
        assert_eq!(head.legs[0].leases.len(),33);
        assert_eq!(count(&logs[0],"sub_readback"),4);
        let readback=readback_golden(arm,head,clients); assert!(readback.is_ok(),"{readback:?}");
        if reentry && std::env::var_os("I2_TEST_PRODUCTION").is_some(){
            // Poll all five production entries with a common synthetic
            // clock. Advance only after each FIFO and writer cohort drains.
            TIME.set(T+1);
            super::super::TEST_SCHEDULE.set(Some(T+1));
            {
                let [source,v0,v1,v2]=clients else{panic!("owner inventory")};
                let mut masks=vec![7;420];
                masks[..6].copy_from_slice(&[7,14,7,14,7,14]);
                let due:Vec<_>=(0..6).map(|i|head.plan.due(i)+1).collect();
                // Delay only the source picture future on refreshes. The
                // independent tick producer and all controls keep running.
                let pictures=async{
                    let mut owner=std::pin::pin!(source.production(None,|_,_|None));
                    std::future::poll_fn(|cx|{
                        let expected=if clock()>=due[5]{12}else if clock()>=due[4]{10}else{8};
                        if count(&logs[0],"sub_install")<expected{
                            cx.waker().wake_by_ref();
                            return std::task::Poll::Pending;
                        }
                        owner.as_mut().poll(cx)
                    }).await
                };
                let producers=async{
                    tokio::join!(head.production(None,|_,_|None),pictures,
                        v0.production(Some(masks.clone()),|_,_|None),
                        v1.production(Some(masks.clone()),|_,_|None),
                        v2.production(Some(masks),|_,_|None))
                };
                tokio::select!{
                    _=producers=>panic!("producer left the epoch"),
                    _=async{
                        for (i,t) in due.iter().copied().enumerate(){
                            TIME.set(t);
                            super::super::TEST_SCHEDULE.set(Some(t));
                            wait(&logs[0],"ReportCommit",3*(i+1)).await;
                            wait(&logs[0],"GateInput",24*(i+1)).await;
                            wait(&logs[0],"Join",3*(i+1)).await;
                            wait(&logs[2],"sub_validation",prefix_validations(i)).await;
                            for (v,log) in logs[2..].iter().enumerate(){
                                wait(log,"receipt",prefix_receipts(v,i)).await;
                            }
                            if i>=4{wait(&logs[0],"sub_install",8+2*(i-3)).await;}
                        }
                    }=>{}
                }
            }
            super::super::TEST_SCHEDULE.set(None);
            assert_eq!(count(&logs[0],"production_start"),3,"three relay clocks");
            assert_eq!(count(&logs[0],"sub_admission"),42,"startup and changed SUB names");
            let admitted = prefix_admissions(&logs[0].lock().unwrap());
            assert_eq!(
                admitted,
                [
                    [8, 8, 8, 6, 6, 6],
                    [8, 8, 8, 7, 7, 7],
                    [8, 8, 8, 7, 7, 7],
                ]
            );
            for (v, log) in logs[2..].iter().enumerate() {
                let received = count(log, "receipt");
                assert_eq!(
                    received,
                    admitted_receipts(&admitted[v]),
                    "advance before v{v} writers drained"
                );
            }
            for client in clients.iter(){
                assert_eq!(client.children.lock().unwrap().len(),1,"producer retained for join");
            }
            TIME.set(T+17_000_001);
            let mut tasks=tokio::task::JoinSet::new();
            let ready=Arc::new(tokio::sync::Barrier::new(owners.len()));
            for role in owners{
                let fence=ready.clone();
                tasks.spawn(role.finish(async move{fence.wait().await;}));
            }
            let mut stops=0;
            while let Some(res)=tasks.join_next().await{
                if let Err(e)=res?{assert_eq!(e.to_string(),"cancelled generator");stops+=1;}
            }
            assert_eq!(stops,4,"cancelled producer collection");
            for log in &logs{
                let rows=log.lock().unwrap();
                for row in rows.iter().filter(|r|r["work"]=="generator" || r["work"]=="relay_clock"){
                    assert_eq!(rows.iter().filter(|x|x["kind"]=="sub_task" && x["id"]==row["id"]
                        && x["session"]==row["session"] && x["action"]=="free").count(),1,"producer release");
                }
            }
            for journal in journals{journal.seal(clock(),json!({}),"closed")?;}
            continue;
        }
        let graph=head.hub.as_ref().unwrap();
        for v in 0..3{
            let l=&clients[v+1].legs[0].link;
            assert_eq!(l.report_alias(),if arm==Sub && v==0{18}else{66});
            assert_eq!(count(&logs[v+2],"sub_readback"),1);
        }
        #[cfg(debug_assertions)]
        let selection=selector_probe(&logs[0],arm,&head.plan)?;
        // A synthetic prefix only. No go signal or controller release.
        TIME.set(T+1);
        for (v,client) in clients[1..].iter().enumerate(){
            let mut viewer=client.state.as_ref().unwrap().lock().unwrap();
            assert_eq!(viewer.sample(0,7),Ok(()),"initial FIFO commitment");
            if arm==Sub && v==0{checked(viewer.decision(0))?;}
            if !matches!(arm,Relay|Fresh){
                checked(graph.lock().unwrap().viewer(v as u8).unwrap().lock().unwrap().scheduled(0))?;
            }
        }
        wait(&logs[0],"ReportCommit",3).await;
        let source=&clients[0];
        let tracks=source.source.as_ref().unwrap();
        assert_eq!(source.generated(),(0,None),"no generation before production");
        for (tier,length) in [(0,wire::tick_len(0)),(1,36)]{
            let stamp=clock();
            source.plan.generation(&source.sink,None,if tier==0{"tick"}else{"picture"},0,stamp);
            media::emit(tracks,wire::Media{tier,index:0,length,t0:T},stamp)?;
        }
        assert_eq!(source.generated(),(2,Some(clock())),"generated count and last generation time");
        assert_eq!(head.generated(),(0,None),"the relay generates no media");
        wait(&logs[0],"Join",3).await;
        wait(&logs[0],"GateInput",3).await;
        for (i,log) in logs[2..].iter().enumerate(){
            wait(log,"receipt",2).await;
            if arm==Sub && i==0{wait(log,"sub_validation",1).await;}
            else{wait(log,"attestation",2).await;}
            assert_eq!(count(log,"sub_fifo"),1);
            assert_eq!(count(log,"ReportCommit"),1);
            assert_eq!(count(log,"i2_report_binding"),1);
            let events=log.lock().unwrap().clone();
            let first=|kind:&str|events.iter().find(|e|e["kind"]==kind).unwrap();
            assert_eq!(first("sub_fifo")["order"]["seq"],first("ReportCommit")["order"]["seq"],"FIFO ordinal");
            assert_eq!(first("sub_fifo")["order"]["at_us"],first("ReportCommit")["order"]["at_us"],"FIFO clock");
        }
        assert_eq!(count(&logs[0],"Admission")+count(&logs[0],"sub_admission"),3);
        assert_eq!(count(&logs[0],"Anchor"),3);
        if matches!(arm,Relay|Fresh){
            // Startup gives the same choice on either path. Inspect the
            // actual trigger before considering delivery or final intent.
            let log=logs[0].lock().unwrap().clone();
            for a in log.iter().filter(|x|x["kind"]=="Anchor"){
                let t=log.iter().find(|x|x["kind"]=="DecisionTrigger" &&
                    x["version"]["viewer"]==a["viewer"]).unwrap();
                assert_eq!(t["site"],"anchor","scheduled choice at anchor");
                assert_eq!(t["anchor"],json!({"role":"relay","seq":a["dispatch_seq"]}));
                assert_eq!(t["order"]["at_us"],a["order"]["at_us"]);
                assert_eq!(t["order"]["seq"],a["order"]["seq"].as_u64().unwrap()+1);
                assert_eq!(t["version"]["version_seq"],t["order"]["seq"]);
                assert_eq!(t["cutoff"],if arm==Fresh{"F"}else{"R"});
                assert_eq!(t["cutoff_us"],if arm==Fresh{a["order"]["at_us"].clone()}else{json!(T)});
            }
        }
        #[cfg(debug_assertions)]
        if let Some((calls,cached))=selection{
            d::probe::observe(None);
            let calls=calls.lock().unwrap().clone();
            assert_eq!(calls.len(),3,"actual anchor selector calls");
            for v in 0..3{
                let call=calls.iter().find(|e|e["viewer"]==v).unwrap();
                assert_eq!(call["arm"],json!(arm));
                assert_eq!(call["input"],call["at_selection"],"selector preceded trigger");
                assert_eq!(call["layers"],cached[v],"identical scheduled L1 layers");
            }
        }
        // A bypass can still deliver the bytes. Require the actual application
        // poll to have retired W2's job before any shutdown cleanup can run.
        for v in 0..3{
            let gate=graph.lock().unwrap().viewer(v).unwrap();
            let pending=gate.lock().unwrap().jobs();
            assert_eq!(pending,0,"gate still owns a delivered object");
        }
        for l in &logs{
            assert!(count(l,"i2_raw")>0 || count(l,"open")>=2);
            assert_eq!(count(l,"i2_monitor_start"),count(l,"sub_readback"));
        }
        if reentry{
            for i in 1..=5 {
                TIME.set(head.plan.due(i)+1);
                for (v,client) in clients[1..].iter().enumerate(){
                    let mut view=client.state.as_ref().unwrap().lock().unwrap();
                    checked(view.sample(i,if i%2==0{7}else{14}))?;
                    if v==0{checked(view.decision(i))?;}
                    checked(graph.lock().unwrap().viewer(v as u8).unwrap().lock().unwrap().scheduled(i))?;
                }
                wait(&logs[0],"ReportCommit",(i+1)*3).await;
                if i>=4 {wait(&logs[0],"sub_install",8+(i-3)*2).await;}
                let stamp=clock();
                source.plan.generation(&source.sink,None,"picture",i,stamp);
                for tier in 1..=8{
                    media::emit(tracks,wire::Media{tier,index:i,length:36,t0:T},stamp)?;
                }
                wait(&logs[0],"GateInput",3*(1+i*8)).await;
                for j in 3*i-2..=3*i{
                    source.plan.generation(&source.sink,None,"tick",j,stamp);
                    media::emit(tracks,wire::Media{tier:0,index:j,length:wire::tick_len(j),t0:T},stamp)?;
                }
                wait(&logs[0],"Join",3*(1+i)).await;
                let visuals=1+8*i.min(2)+6*i.saturating_sub(2);
                wait(&logs[2],"sub_validation",visuals).await;
                for log in &logs[3..]{wait(log,"receipt",visuals+3*i+1).await;}
                wait(&logs[0],"ReportCommit",3*(i+1)).await;
            }
            assert_eq!(count(&logs[0],"sub_admission"),35);
            let eligible=logs[0].lock().unwrap().iter().filter(|e|e["kind"]=="sub_offer" && e["state"]=="eligible").count();
            assert_eq!(eligible,35,"eligible re-entry");
        }
        // A terminal writer is an intentional negative control. Sampling must
        // continue with a distinct failure proof for each later opportunity.
        for client in &clients[1..]{
            client.state.as_ref().unwrap().lock().unwrap().local.terminal();
        }
        for j in (if reentry{6}else{1})..420{
            TIME.set(head.plan.due(j)+1);
            for (v,client) in clients[1..].iter().enumerate(){
                let mut viewer=client.state.as_ref().unwrap().lock().unwrap();
                assert_eq!(viewer.sample(j,7),Err("terminal"));
                if j<=3 && arm==Sub && v==0{checked(viewer.decision(j))?;}
                if j<=3 && !matches!(arm,Relay|Fresh){
                    checked(graph.lock().unwrap().viewer(v as u8).unwrap().lock().unwrap().scheduled(j))?;
                }
            }
            if j==3 && arm==Sub{
                wait(&logs[0],"sub_removal",2).await;
                wait(&logs[2],"sub_response",10).await;
            }
        }
        for client in &mut clients[1..]{client.state.take();}
        if reentry{wait(&logs[0],"report_suffix",3).await;}
        clients[0].source.as_ref().unwrap().lock().unwrap().finish();
        // Only the upstream producer closes. The relay must propagate tick
        // FIN before drain even though its visual clocks still own Tracks.
        let expected=if reentry{108}else{6};
        assert!(tokio::time::timeout(Duration::from_secs(2),async{
            // Reentry can finish more visual streams than the minimum.
            // Wait for the three particular tick streams before inspecting
            // their terminals, even if those visuals already meet the count.
            let complete=||{
                let rows=logs[0].lock().unwrap();
                rows.iter().filter(|r|r["kind"]=="fin").count()>=expected && (1..=3).all(|connection|{
                    rows.iter().any(|open|open["kind"]=="open" && open["connection"]==connection && open["alias"]==0
                        && rows.iter().any(|end|end["kind"]=="fin" && end["connection"]==connection && end["stream"]==open["stream"]))
                })
            };
            while !complete(){tokio::task::yield_now().await;}
        }).await.is_ok(),"missing relay FIN before D");
        for connection in 1..=3 {
            let rows=logs[0].lock().unwrap();
            let tick=rows.iter().find(|r|r["kind"]=="open" && r["connection"]==connection && r["alias"]==0).unwrap();
            let terminals:Vec<_>=rows.iter().filter(|r|r["connection"]==connection && r["stream"]==tick["stream"]
                && (r["kind"]=="fin" || r["kind"]=="reset")).collect();
            assert_eq!(terminals.len(),1,"one tick terminal");
            assert_eq!(terminals[0]["ok"],true,"relay tick FIN before D");
        }
        for log in &logs[2..]{wait(log,"fin",1).await;}
        wait(&logs[1],"fin",if reentry{42}else{2}).await;
        TIME.set(head.plan.drain()+1);
        let mut tasks=tokio::task::JoinSet::new();
        let ready=Arc::new(tokio::sync::Barrier::new(owners.len()));
        for role in owners{
            let fence=ready.clone();
            tasks.spawn(role.finish(async move{fence.wait().await;}));
        }
        let mut result=Ok(());
        while let Some(res)=tasks.join_next().await{retain(&mut result,res?);}
        if result.is_err(){
            for (i,log) in logs.iter().enumerate(){
                for r in log.lock().unwrap().iter().filter(|r|r["kind"]=="task_end" && r["result"]!="completed" || r["kind"]=="revoke" || r["error"].is_string()).take(4){
                    eprintln!("{}: {r}",roles[i]);
                }
            }
        }
        result?;
        for l in &logs{
            assert_eq!(count(l,"receiver_inventory"),count(l,"sub_readback"));
            assert_eq!(count(l,"i2_ingress_end"),count(l,"sub_readback"));
            assert_eq!(count(l,"i2_monitor_end"),count(l,"sub_readback"));
        }
        for (i,l) in logs.iter().enumerate(){
            let rows=l.lock().unwrap();
            let born=|name:&str|rows.iter().filter(|x|x["kind"]=="sub_task" && x["work"]==name).count();
            assert_eq!(born("monitor"),if i==0{4}else{1},"monitor permit");
            assert_eq!(born("anchor"),if i==0{3}else{0},"anchor permits");
        }
        let reader=logs[0].lock().unwrap().iter()
            .filter(|r|r["kind"]=="AnchorReader")
            .map(|r|(r["connection"].as_u64(),r["active"].as_bool()))
            .collect::<Vec<_>>();
        let expected=if matches!(arm,Relay|Fresh){vec![(Some(0),Some(true)),(Some(0),Some(false))]}else{vec![]};
        assert_eq!(reader,expected,"{arm:?} reader must bracket upstream tier zero");
        for j in journals{
            assert!(!j.lost());
            j.seal(clock(),json!({}),"closed")?;
        }
    }
    Ok(())
}

#[test]
fn inclusive_catalogue_latch() -> Result<()>{
    let logs:Rows=Default::default();
    let logs2=logs.clone();
    let sink:Sink=Arc::new(move|r|{
        if r["kind"]=="sub_join" && r["latched"]==true {TIME.set(T+150001);}
        logs2.lock().unwrap().push(r)
    });
    let mut frames=[[[0usize,0];16];15]; for row in &mut frames{row[..4].fill([8,2]);}
    let p=checked(d::Plan::new(RUN,T,"b".repeat(64),d::Fixture::Comparison,Some(d::Arm::Sub),&frames,0))?;
    let capture:d::Sink=Arc::new(Capture{clock,role:"relay".into(),emit:sink.clone(),records:0.into(),order:0.into(),made:Default::default()});
    let observer=Observer::new(RUN,clock,sink);
    let l=observer.link(true,Some(0),"127.0.0.1:47805".parse().unwrap(),p.drain())?;
    l.prepare_i2(&p,Some(Start::LargestObject))?;
    l.share_dispatch_order(capture.clone())?;
    let hub=checked(d::Fanout::new(p.clone(),capture))?;
    let leg=checked(hub.viewer(0))?;
    checked(leg.lock().unwrap().attach_sub(&l))?;
    TIME.set(T+2);
    let input=checked(wire::Media{tier:0,index:0,length:wire::tick_len(0),t0:T}.encode(T))?;
    let read=d::Read{work:json!({}),stream:7,complete:d::Ref{role:"relay".into(),seq:1},complete_us:T+1};
    checked(hub.tick(0,input,0,0,read,|_,_,_|Ok(())))?;
    TIME.set(T+150000);
    let result=leg.lock().unwrap().scheduled(0);
    assert_eq!(clock(),T+150001,"J advanced after latch");
    assert_eq!(result,Ok(()));
    let orders:Vec<_>=logs.lock().unwrap().iter().filter(|x|x["kind"]=="Join" || x["kind"]=="CatalogueCommit")
        .map(|x|x["order"].clone()).collect();
    assert_eq!(orders.len(),2);
    assert_eq!(orders[1]["at_us"],T+150000,"Join retained J");
    assert_eq!(orders[1]["seq"].as_u64(),Some(orders[0]["seq"].as_u64().unwrap()+1),"reserved Join order");
    assert!(leg.lock().unwrap().activated(0));
    assert!(logs.lock().unwrap().iter().any(|x|x["kind"]=="sub_join" && x["latched"]==true &&
        x["order"]["at_us"]==T+150000));
    Ok(())
}

// Observe the selector itself. A cached L1 result can pass layer, trigger
// and even version readback checks while bypassing computation entirely.
#[cfg(debug_assertions)]
fn selector_probe(log:&Rows,arm:d::Arm,p:&d::Plan)->Result<Option<(Rows,Vec<Value>)>>{
    if !matches!(arm,d::Arm::Relay|d::Arm::Fresh){return Ok(None);}
    let row=checked(p.row(0))?;
    let cached=(0..3).map(|v|json!(d::members(d::Arm::L1,v,0,row,None,"startup").0)).collect();
    let calls=Rows::default();
    let (log,record)=(log.clone(),calls.clone());
    d::probe::observe(Some(Box::new(move|mut call|{
        let events=log.lock().unwrap();
        if let Some(t)=events.iter().find(|e|e["kind"]=="DecisionTrigger" &&
                e["version"]["viewer"]==call["viewer"] && e["version"]["picture"]==call["picture"]){
            call["at_selection"]=json!([t["version"],{"role":"relay","seq":t["dispatch_seq"]}]);
        }
        record.lock().unwrap().push(call);
    })));
    Ok(Some((calls,cached)))
}

#[cfg(all(debug_assertions,feature="i2-offline"))]
mod joined;

/// `i2.entry.release.keys(slot, role)` for every comparison arm (Step V1):
/// (key count, sessions, first 16 hex of SHA-256 of the compact sorted JSON
/// list), from `tmp_w8rs/keys_golden2.py`. Arm-independent except SUB.
fn golden(arm:d::Arm,role:&str)->(usize,usize,&'static str){
    match (arm==d::Arm::Sub,role){
        (false,"relay")=>(148,4,"05f976ca9da930eb"),(true,"relay")=>(124,4,"b6a8fcd2eaa102d1"),
        (_,"shared")=>(39,1,"980aae9adfa97eb1"),
        (false,"v0")=>(40,1,"3106259bb8da3f51"),(true,"v0")=>(17,1,"28ccf183b9e8c0f4"),
        (_,"v1")=>(40,1,"bd10cc97abbe7ac5"),(_,"v2")=>(40,1,"ba93c350294cb7b9"),
        _=>panic!("role"),
    }
}
fn external()->BTreeMap<String,u64>{BTreeMap::from([("clock".into(),11),("recorder".into(),12),("resource".into(),13)])}
/// W8 readback accessor: armed live generations for exactly the Python keys.
fn readback_golden(arm:d::Arm,head:&Role,clients:&[Role])->Result<()>{
    let dir=std::env::temp_dir().join(format!("w8-readback-{}",uuid::Uuid::new_v4()));
    fs::create_dir(&dir)?;
    for (i,owner) in std::iter::once(head).chain(clients).enumerate(){
        ensure!(matches!(owner.readback(&external()),Err(Unready::Defect(_))),"unarmed readback");
        let generation=0x5eed_0000+i as u64;
        owner.arm_interlock(&dir,generation)?;
        let Ok((keys,grants))=owner.readback(&external()) else{anyhow::bail!("live readback {}",owner.role)};
        let names:Vec<&String>=keys.keys().collect();
        let digest=format!("{:x}",Sha256::digest(serde_json::to_vec(&names)?));
        let (n,sessions,sha)=golden(arm,owner.role);
        ensure!((keys.len(),grants.len(),&digest[..16])==(n,sessions,sha),"{arm:?} {} keys",owner.role);
        ensure!(grants.iter().all(|g|*g==[16384;4]),"read-back grants");
        for (k,v) in &keys{
            let want=match k.as_str(){"clock"=>11,"recorder"=>12,"resource"=>13,_=>generation};
            ensure!(*v==want,"{k}");
        }
        let mut short=external();
        short.remove("recorder");
        ensure!(matches!(owner.readback(&short),Err(Unready::Defect(_))),"binding generations");
    }
    // The directory stays: a later revocation of an armed leg records there.
    Ok(())
}

/// W8 readback accessor on the one-session pressure pair: the Python key set,
/// then a revoked session reads back as `Unlive`, never as a generation.
#[tokio::test]
async fn readback_unlive()->Result<()>{
    let (cert,key)=disposable()?;
    let path=format!("/proc/self/fd/{}",cert.as_raw_fd());
    TIME.set(T-100_000);
    let mut owners=vec![];
    for role in ["relay","v0"]{
        let mut projection=json!({"schema":"mv.i2.1","kind":"pressure.v1","role":role,"run":format!("{RUN:016x}"),
            "pictures":120,"clock":"CLOCK_MONOTONIC","t0_us":T,"phase":0,"transport":{"max_request_id":100}});
        if role=="v0"{projection["dynamic"]=json!(false);projection["report_id"]=json!(66);}
        owners.push(Role::prepare(&projection,"d".repeat(64),role,None,Arc::new(|_|{}),clock,None)?);
    }
    let [relay,v0]=&mut owners[..] else{panic!("pair")};
    let no_log:Sink=Arc::new(|_|{});
    let (server,_s)=network::endpoint(&plan("relay"),&key.as_raw_fd().to_string(),Path::new(&path),&no_log)?;
    let mut server=server.server.context("listener")?;
    let addr=server.local_addr()?;
    let url=format!("https://{addr}/").parse()?;
    let (endpoint,_c)=network::endpoint(&plan("v0"),"-1",Path::new(&path),&no_log)?;
    let peer=endpoint.client.local_addr()?;
    let (a,b)=tokio::join!(endpoint.client.connect_native(&url,Some(addr)),server.accept_native());
    tokio::time::timeout(Duration::from_secs(4),async{
        tokio::try_join!(v0.paired(a?.0,Some(0),addr),relay.paired(b.context("peer")?.0,Some(0),peer))
    }).await.context("paired setup")??;
    let dir=std::env::temp_dir().join(format!("w8-unlive-{}",uuid::Uuid::new_v4()));
    fs::create_dir(&dir)?;
    for (owner,generation) in [(&*relay,21u64),(&*v0,23)]{
        owner.arm_interlock(&dir,generation)?;
        let Ok((keys,grants))=owner.readback(&external()) else{panic!("pressure readback {}",owner.role)};
        let names:Vec<&String>=keys.keys().collect();
        let digest=format!("{:x}",Sha256::digest(serde_json::to_vec(&names)?));
        // keys(PRESSURE, relay) == keys(PRESSURE, v0): 40 keys, one session.
        assert_eq!((keys.len(),grants.len(),&digest[..16]),(40,1,"3106259bb8da3f51"),"{}",owner.role);
        assert_eq!(keys["0/session"],generation);
    }
    v0.legs[0].link.revoke("end");
    assert!(matches!(v0.readback(&external()),Err(Unready::Unlive(_))),"revoked session read back");
    let revoked:Value=serde_json::from_slice(&fs::read(dir.join("v0.revoked"))?)?;
    assert_eq!((revoked["binding"].as_str(),revoked["generation"].as_u64()),(Some("0/session"),Some(23)));
    assert!(relay.readback(&external()).is_ok(),"the relay's own session stays live");
    Ok(())
}

include!("owner_checks.rs");
include!("prefix_checks.rs");

#[tokio::test]
async fn missing_native_close_fails()->Result<()>{
    TIME.set(T+1);
    for relay in [true,false]{
        let l=Observer::new(RUN,clock,Arc::new(|_|{}))
            .link(relay,None,"127.0.0.1:1".parse()?,T)?;
        l.enable_i2_meter()?;
        l.close_i2_inputs()?;
        let (tx,rx)=tokio::sync::oneshot::channel();
        let joined=Arc::new(AtomicU64::new(0));
        let end=joined.clone();
        let task=tokio::spawn(async move{
            end.store(rx.await.unwrap(),Ordering::Release);
            Ok(())
        });
        let outcome=finish_leg(&l,(tx,task)).await;
        assert!(outcome.is_err(),"missing close proof must fail the role");
        assert_eq!(joined.load(Ordering::Acquire),T+1,"monitor joined on failure");
    }
    Ok(())
}

#[cfg(all(debug_assertions,feature="i2-offline"))]
mod live5;
