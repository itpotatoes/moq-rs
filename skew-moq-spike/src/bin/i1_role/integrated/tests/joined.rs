//! Run in its own test process. Quinn's observation clock is process-wide.
use super::*;
use crate::{TEST_ANCHORS,TEST_SCHEDULE,TEST_TICKS};
use moq_transport::session::wiring::offline::{DRIVER,Pause};

const ROLES:[&str;5]=["relay","shared","v0","v1","v2"];
const D:u64=T+17_000_000;
type Tail=(u64,u64,Vec<[u64;8]>,u64,[u64;7],[u64;4]);
#[allow(dead_code)]
trait Missing {
    fn i2_enable(_:fn()->u64)->bool {false}
    fn i2_disposals()->(Vec<Tail>,u64){panic!("missing I2 observer")}
}
impl Missing for raw::ConnectionStats {}

struct Reservation;
impl Reservations for Reservation{
    fn reserve_native(&mut self,_:&str,n:u64)->Result<()> {ensure!(n<=256<<20,"test budget");Ok(())}
    fn extend_native(&mut self,_:&str,_:u64)->Result<()> {unreachable!()}
}

#[derive(Default)]
struct Progress {
    counts:BTreeMap<String,usize>,
    samples:usize,
    requests:usize,
    decoded:usize,
    done:usize,
    old:usize,
    validated:usize,
    released:usize,
    errors:Vec<Value>,
}
impl Progress {
    fn see(&mut self,x:&Value){
        let kind=x["kind"].as_str().unwrap();
        *self.counts.entry(kind.into()).or_default()+=1;
        if kind=="i2_stats" && x["scheduled"].as_u64().unwrap()>=T && !x["inventory"].as_bool().unwrap(){self.samples+=1;}
        if kind=="control" && x["connection"]==1 && (x["name"]=="Subscribe" && x["request"]!=0 || x["name"]=="Unsubscribe"){
            if x["stage"]=="encoded"{self.requests+=1;}
            if x["stage"]=="decoded"{self.decoded+=1;}
        }
        if kind=="control" && x["stage"]=="decoded" && x["name"]=="PublishDone"{self.done+=1;}
        if kind=="handoff" && x["alias"]==20 && x["job"][1]==147{self.old+=1;}
        if kind=="sub_validation" && x["key"]==json!([147,13]) && x["id"]==20{self.validated+=1;}
        if kind=="sub_fence" && x["id"]==20{self.released+=1;}
        if kind=="revoke" || x["error"].is_string() || kind=="task_end" && x["result"]!="completed"{
            if self.errors.len()<5{self.errors.push(x.clone());}
        }
    }
    fn n(&self,k:&str)->usize{*self.counts.get(k).unwrap_or(&0)}
}
type Logs=Vec<Arc<Mutex<Progress>>>;
async fn reached(logs:&Logs,label:&str,done:impl Fn()->bool){
    if tokio::time::timeout(Duration::from_secs(6),async{
        while !done(){tokio::task::yield_now().await;}
    }).await.is_err(){
        for log in logs{let p=log.lock().unwrap();eprintln!("{:?} {:?} {} {} {}",p.counts,p.errors,p.requests,p.decoded,p.samples);}
        panic!("missing {label} at {}",clock())
    }
}
fn pause(f:impl FnOnce(&mut Pause)){
    let mut p=DRIVER.get().unwrap();
    f(&mut p);
    DRIVER.set(Some(p));
}
async fn schedule(logs:&Logs,plan:&d::Plan,case:&str,repeat:bool,early_link:&Arc<Link>,early_tracks:Option<Output>){
    let sub=plan.arm()==Some(d::Arm::Sub);
    let a1=matches!(plan.arm(),Some(d::Arm::Fresh|d::Arm::Relay));
    let n=|v:usize,k:&str|logs[v].lock().unwrap().n(k);
    let mut grid=T;
    let mut visual=0;
    let mut tick=0;
    for i in 0..420 {
        let at=plan.due(i);
        if i%50==0{eprintln!("picture {i}");}
        let q=sub && i==147;
        pause(|p|{
            p.report=[true;3];
            p.control=sub;
            if q {p.downstream=true;}
            p.fifo=sub && i>=418;
            if sub && i==146 {p.stop=Some((28,(146,21),if case=="received"{19}else{3}));}
        });
        advance(logs,&mut grid,at+if q{5}else if sub && i==146{4}else{1}).await;
        let blocked=sub && i==418;
        reached(logs,"FIFO",|| (2..5).all(|v|n(v,if v==2 && sub && i>=418{"sub_fifo"}else{"handoff"})>=i+1)).await;
        if sub{
            reached(logs,"controls encoded",||n(2,"i2_decision")>i &&
                {let sent=logs[2].lock().unwrap().requests;sent==n(2,"sub_request")}).await;
        }
        if sub && i==419{
            pause(|p|p.fifo=false);
            reached(logs,"two commits",||n(2,"handoff")==420).await;
        }
        let target=3*(i+1);
        let partial=usize::from(sub && i>=146);
        let miss=a1 && (96..=100).contains(&i) || matches!(plan.arm(),Some(d::Arm::L6|d::Arm::L30)) && (33..=37).contains(&i);
        let first=if q{2000}else{10001};
        advance(logs,&mut grid,at+first).await;
        if sub && !(146..=147).contains(&i){
            pause(|p|p.report=[false;3]);
            pause(|p|p.control=false);
            reached(logs,"control delivery",||logs[0].lock().unwrap().decoded==n(2,"sub_request")).await;
        }
        let early=if a1{i%3}else{3};
        if !q && !blocked {
            pause(|p|p.report=[early==0,early==1,early==2]);
            reached(logs,"before anchor",||n(0,"ReportCommit")>=target-usize::from(a1)).await;
        }
        if !miss {
            let stagger=a1 && (6..=8).contains(&i);
            if stagger{TEST_ANCHORS.set(1);}
            TEST_TICKS.set(3*i+1);
            if stagger{
                for v in 1..=2{
                    reached(logs,"staggered anchor",||n(0,"Anchor")==target-3+v).await;
                    advance(logs,&mut grid,at+first+v as u64).await;
                    TEST_ANCHORS.set(v+1);
                }
            }
            reached(logs,"anchor",||n(0,"Anchor")>=target).await;
        }
        if q {
            reached(logs,"old delivery",||n(0,"GateInput")==3*(visual+plan.row(i).unwrap().lengths.iter().filter(|&&x|x>0).count()) && n(0,"handoff")+partial==3*(3*i+1)+n(0,"Admission")+n(0,"sub_admission")).await;
            advance(logs,&mut grid,at+18000).await;
            if case=="received"{
                pause(|p|p.downstream=false);
                reached(logs,"old receipt",||logs[2].lock().unwrap().validated==1).await;
            }
            pause(|p|p.report=[false;3]);
            advance(logs,&mut grid,at+22000).await;
            pause(|p|p.control=false);
            reached(logs,"old fence",||logs[0].lock().unwrap().released==1).await;
            assert_eq!(logs[2].lock().unwrap().validated,usize::from(case=="received"));
            advance(logs,&mut grid,at+23000).await;
            pause(|p|p.control=false);
            reached(logs,"replacement",||logs[0].lock().unwrap().decoded==n(2,"sub_request")).await;
            advance(logs,&mut grid,at+24000).await;
            pause(|p|p.downstream=false);
            reached(logs,"late old receipt",||logs[2].lock().unwrap().validated==1).await;
        }
        pause(|p|p.report=[false;3]);
        reached(logs,"report commit",||n(0,"ReportCommit")==target-usize::from(blocked)).await;
        if !miss{reached(logs,"join",||n(0,"Join")==target).await;}
        visual+=plan.row(i).unwrap().lengths.iter().filter(|&&x|x>0).count();
        reached(logs,"validation",||n(0,"GateInput")==3*visual).await;
        advance(logs,&mut grid,at+26000).await;
        if !miss{
            tick=target;
            TEST_TICKS.set(tick);
        }
        reached(logs,"source ticks",||n(1,"handoff")==visual+tick).await;
        reached(logs,"tick receipts",||n(0,"Validation")==visual+tick).await;
        let ads=n(0,"Admission")+n(0,"sub_admission");
        reached(logs,"handoffs",||n(0,"handoff")+partial==3*tick+ads).await;
        reached(logs,"receipts",||(2..5).map(|v|n(v,"receipt")).sum::<usize>()+partial+2*usize::from(repeat && i>=147)==3*tick+ads).await;
    }
    advance(logs,&mut grid,T+14_450_000).await;
    reached(logs,"report suffix",||n(0,"report_suffix")==3).await;
    if repeat {
        pause(|p|p.deferred=[None;2]);
        reached(logs,"duplicate",||n(2,"sub_duplicate")==2).await;
    }
    if sub{
        early_tracks.unwrap().lock().unwrap().finish();
        reached(logs,"before close",||logs[3].lock().unwrap().done==33).await;
        advance(logs,&mut grid,D-1000).await;
        raw::Connection::close(early_link.native().unwrap(),0u32.into(),b"test terminal");
        reached(logs,"irreversible terminal",||n(3,"i2_accept_stop")>0).await;
    }
    advance(logs,&mut grid,D+1).await;
}
async fn advance(logs:&Logs,grid:&mut u64,end:u64){
    assert!(end>=clock());
    while *grid<=end{
        TIME.set(*grid);
        let expected=((*grid-T)/10000+1) as usize;
        reached(logs,"meter grid",||logs.iter().enumerate().all(|(i,l)|
            {let p=l.lock().unwrap();p.samples>=expected*(if i==0{4}else{1})})).await;
        *grid+=10000;
    }
    TIME.set(end);
    TEST_SCHEDULE.set(Some(end));
    tokio::task::yield_now().await;
}

#[test]
fn production_slot()->Result<()>{
    let Some(root)=std::env::var_os("I2_JOINED") else{return Ok(())};
    let dir=Path::new(&root);
    let case=fs::read_to_string(dir.join("case"))?;
    let slot=fs::read_to_string(dir.join("slot"))?;
    let start=match fs::read_to_string(dir.join("branch"))?.as_str(){
        "LargestObject"=>Some(Start::LargestObject),"AbsoluteStart"=>Some(Start::AbsoluteStart),""=>None,_=>panic!("branch")
    };
    let sub=start.is_some();
    assert!(raw::ConnectionStats::i2_enable(clock),"prepared Quinn required");
    let (cert,key)=disposable()?;
    let path=format!("/proc/self/fd/{}",cert.as_raw_fd());
    let runtime=tokio::runtime::Builder::new_current_thread().enable_all().build()?;
    TIME.set(if sub{T-10001}else{T-1});
    DRIVER.set(Some(Pause::default()));
    let mut owners=vec![];
    let mut journals=vec![];
    let mut masks=vec![];
    let logs:Logs=(0..5).map(|_|Arc::default()).collect();
    for (i,role) in ROLES.into_iter().enumerate(){
        let doc:Value=serde_json::from_slice(&fs::read(dir.join(format!("{role}.json")))?)?;
        if i>=2{masks.push(serde_json::from_slice::<Vec<u16>>(&fs::read(dir.join(format!("{role}.masks")))?)?);}
        let journal=JournalOwner::open(&dir.join(role),RUN,role,256<<20,&mut Reservation)?;
        let sink=journal.sink();
        journals.push(journal);
        let log=logs[i].clone();
        let emit=Arc::new(move|x:Value|{
            log.lock().unwrap().see(&x);
            if sub && i==0 && x["kind"]=="open" && x["group"]==147 && x["connection"]==1 && (x["alias"]==36 || x["alias"]==38){
                pause(|p|p.deferred[usize::from(x["alias"]==38)]=x["stream"].as_u64());
            }
            if i==2 && sub && x["kind"]=="sub_request" && x["action"]=="add" && x["id"]==2{pause(|p|p.control=true);}
            if i==0 && x["kind"]=="sub_fence" && x["id"]==20{pause(|p|p.control=true);}
            sink(x);
        });
        let s=if i==0 || i==2{start}else{None};
        owners.push(Role::prepare(&doc,slot.clone(),role,s,emit,clock,None)?);
    }
    let mut sockets=vec![];
    let mut retained=vec![];
    runtime.block_on(async{
        let (head,clients)=owners.split_first_mut().unwrap();
        let no_log:Sink=Arc::new(|_|{});
        let (server,socket)=network::endpoint(&plan("relay"),&key.as_raw_fd().to_string(),Path::new(&path),&no_log)?;
        sockets.push(socket);
        let mut server=server.server.context("listener")?;
        let addr=server.local_addr()?;
        let url=format!("https://{addr}/").parse()?;
        let mut endpoints=vec![];
        for client in clients.iter_mut(){
            let v=viewer(client.role)?;
            let (endpoint,socket)=network::endpoint(&plan(client.role),"-1",Path::new(&path),&no_log)?;
            sockets.push(socket);
            let peer=endpoint.client.local_addr()?;
            let (a,b)=tokio::join!(endpoint.client.connect_native(&url,Some(addr)),server.accept_native());
            let setup=async{tokio::try_join!(client.paired(a?.0,v,addr),head.paired(b.context("peer")?.0,v,peer))};
            if sub && v==Some(0){
                let drive=async{
                    reached(&logs,"prebind",||logs[2].lock().unwrap().requests==8).await;
                    TIME.set(T-1);
                    pause(|p|p.control=false);
                };
                tokio::join!(setup,drive).0?;
            }else{setup.await?;}
            endpoints.push(endpoint);
        }
        for r in std::iter::once(&*head).chain(clients.iter()){
            retained.push(r.legs.iter().map(|l|l.link.clone()).collect::<Vec<_>>());
        }
        let p=head.plan.clone();
        let [source,v0,v1,v2]=clients else{unreachable!()};
        let [a,b,c]:[_;3]=masks.try_into().unwrap();
        TEST_SCHEDULE.set(Some(clock()));
        TEST_TICKS.set(0);
        let evidence=logs[0].clone();
        let early_tracks=head.outputs.lock().unwrap().get(&1).cloned();
        let producers=async{
            tokio::try_join!(head.production(None,move|_,i|{
                (i==96 && evidence.lock().unwrap().n("Anchor")>=3*97).then_some(clock())
            }),source.production(None,|_,_|None),
                v0.production(Some(a),|_,_|None),v1.production(Some(b),|_,_|None),v2.production(Some(c),|_,_|None))
        };
        tokio::join!(producers,schedule(&logs,&p,&case,start==Some(Start::AbsoluteStart),&retained[3][0],early_tracks)).0?;
        assert!(head.hub.as_ref().unwrap().lock().unwrap().complete());
        let mut tasks=tokio::task::JoinSet::new();
        let ready=Arc::new(tokio::sync::Barrier::new(owners.len()));
        if sub{pause(|p|p.control=true);}
        for role in owners{
            let fence=ready.clone();
            tasks.spawn(role.finish(async move{fence.wait().await;}));
        }
        if sub{
            reached(&logs,"teardown",||logs[2].lock().unwrap().requests==2*logs[0].lock().unwrap().n("sub_install")).await;
            TIME.set(D+10001);
            pause(|p|p.control=false);
        }
        let mut failures=[0;2];
        while let Some(res)=tasks.join_next().await{
            if let Err(e)=res?{
                eprintln!("finish {e:#}");
                let message=format!("{e:#}");
                let duplicate=message.contains("duplicate");
                ensure!(sub && (duplicate || message.contains("connection error: closed")),"unexpected error {e:#}");
                failures[usize::from(duplicate)]+=1;
            }
        }
        assert_eq!(failures,[2*usize::from(sub),usize::from(start==Some(Start::AbsoluteStart))]);
        Ok::<_,anyhow::Error>(())
    })?;
    drop(runtime);
    let fences=sockets.iter().map(|s|s.cutoff()).collect::<std::io::Result<Vec<_>>>()?;
    for (i,(links,journal)) in retained.into_iter().zip(journals).enumerate(){
        let count=links.len();
        for l in &links{assert_eq!(l.balances(),[0;3]);}
        drop(links);
        let sink=journal.sink();
        let f=&fences[i];
        ensure!(f.stopped && !f.overflow && f.errors==0 && f.truncated==0 && f.drops==sockets[i].start().drops,"socket cut");
        for (addr,peer) in &f.peers{
            sink(json!({"kind":"socket_cut","at":clock(),"peer":addr.port(),"sent":peer.sent.bytes,
                "read":peer.read.bytes,"unread":peer.unread.bytes,"packets":peer.sent.datagrams,
                "received":peer.read.datagrams+peer.unread.datagrams}));
        }
        let out:Sink=Arc::new(move|mut row|{row["at"]=json!(clock());sink(row);});
        network::disposals(raw::ConnectionStats::i2_disposals(),count,&out)?;
        drop(out);
        journal.seal(clock(),json!({}),"closed")?;
    }
    Ok(())
}
