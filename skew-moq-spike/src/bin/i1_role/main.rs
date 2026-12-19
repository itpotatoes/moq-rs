//! One process per role. A6-style loopback bootstrap, I1-only session handlers.
use anyhow::{anyhow, ensure, Context, Result};
use moq_native_ietf::{i1_socket::{Fence,Socket,Traffic},quic::{self,clock_monotonic_us as now},tls,I1Hash};
use moq_transport::{
    coding::KeyValuePairs, i1::{self, fanout::{self,Owner,Relay,Table,Tracks},g,record::Journal,wire,Report},
    serve::{Track,SubgroupsWriter}, session::{wiring::{Link,Observer,Sink},PublishNamespace,Subscribe,Subscriber}
};
use serde::Deserialize;
use serde_json::{json,Value};
use sha2::{Digest,Sha256};
use std::{collections::BTreeMap,fs::{self,File},io::Read, net::{Ipv4Addr,SocketAddr,UdpSocket},
    os::fd::{AsRawFd,FromRawFd},path::Path,sync::{Arc,Mutex},time::Duration};
use tokio::{task::JoinHandle,time::sleep};
use web_transport::quinn::{self,quinn as raw};

#[cfg(test)] mod tests;
pub mod controller;
pub mod integrated;
mod media;
mod network;

fn checked<T>(r:i1::Result<T>)->Result<T>{r.map_err(|e|anyhow!(e))}
#[cfg(test)]
thread_local!{static TEST_SCHEDULE:std::cell::Cell<Option<u64>>=const{std::cell::Cell::new(None)};}
#[cfg(test)]
thread_local!{static TEST_ANCHORS:std::cell::Cell<usize>=const{std::cell::Cell::new(3)};}
#[cfg(test)]
thread_local!{static TEST_TICKS:std::cell::Cell<usize>=const{std::cell::Cell::new(usize::MAX)};}
async fn until(target:u64){
    #[cfg(test)]
    if TEST_SCHEDULE.get().is_some(){
        while TEST_SCHEDULE.get().is_none_or(|limit|target>limit){tokio::task::yield_now().await;}
        return;
    }
    while now()<target {sleep(Duration::from_micros(target.saturating_sub(now()))).await;}
}

#[derive(Deserialize)]
struct Plan {
    run:String,role:String,kind:String,profile:String,t0_us:u64,pictures:usize,
    ports:BTreeMap<String,u16>,#[serde(default)] peers:BTreeMap<SocketAddr,String>,
    rows:Option<Vec<[[usize;2];16]>>,phase:Option<usize>,
}
impl Plan {
    fn number(&self)->u64 {u64::from_str_radix(&self.run,16).unwrap()}
    fn end(&self)->u64 {g(self.t0_us,self.pictures)}
    fn drain(&self)->u64 {self.end()+3_000_000}
    fn pressure(&self)->bool {self.kind=="pressure"}
    fn address(&self,name:&str)->SocketAddr {(Ipv4Addr::LOCALHOST,self.ports[name]).into()}
    fn peer(&self)->SocketAddr {
        self.address(if self.profile=="step" && self.role=="v0" {"proxy"}else{"relay"})
    }
    fn table(&self)->Result<Table>{
        if self.pressure(){return Ok((30..120).flat_map(|i|(1..=10).map(move|t|((i,t),16416))).collect());}
        checked(fanout::catalogue(self.rows.as_ref().context("rows")?,self.phase.context("phase")?,self.pictures))
    }
}
fn viewer(role:&str)->Result<Option<u8>> {
    Ok(match role {"shared"=>None,"v0"=>Some(0),"v1"=>Some(1),"v2"=>Some(2),_=>anyhow::bail!("peer role")})
}
// The launcher checks the closed schema and seals each descriptor. Verify the
// exact projection before use and detach private samples from the media plan.
fn projection(bytes:&[u8],pin:&str,role:&str)->Result<(Plan,Option<Vec<u16>>)>{
    ensure!(bytes.len()<=65536 && format!("{:x}",Sha256::digest(bytes))==pin,"role digest");
    let mut doc:Value=serde_json::from_slice(bytes)?;
    let masks=doc.as_object_mut().context("projection")?.remove("report_masks")
        .map(serde_json::from_value::<Vec<u16>>).transpose()?;
    ensure!(doc["schema"]=="mv.i1.2" && doc["clock"]=="CLOCK_MONOTONIC","schema");
    let p:Plan=serde_json::from_value(doc)?;
    ensure!(p.role==role && p.run.len()==16 && u64::from_str_radix(&p.run,16).is_ok(),"identity");
    ensure!(matches!((p.kind.as_str(),p.pictures,p.profile.as_str()),
        ("lifecycle",30,"direct")|("smoke",420,"direct"|"step")|("pressure",120,"step")),"schedule");
    ensure!(role.starts_with('v')==masks.is_some() && masks.as_ref().is_none_or(|m|
        m.len()==p.pictures && m.iter().all(|v|v.count_ones()==3)),"private reports");
    Ok((p,masks))
}

fn bootstrap(sink:&Sink,pin:&str,start:u64,opened:u64,read:u64,parsed:u64,size:usize) {
    sink(json!({"kind":"bootstrap","at":now(),"start":start,"opened":opened,"read":read,"parsed":parsed,
        "count":1,"bytes":size,"hash":pin,"clock":"CLOCK_MONOTONIC","workers":2}));
}

fn ready(p:&Plan,sink:&Sink,sessions:usize,at:u64)->Result<()> {
    sink(json!({"kind":"ready","at":at,"sessions":sessions}));
    ensure!(at<=p.t0_us-2_000_000,"late setup");
    Ok(())
}

fn armed(p:&Plan,sink:&Sink,run:&str,at:u64)->Result<()> {
    ensure!(run==p.run && at<p.t0_us,"wrong or late attempt");
    sink(json!({"kind":"armed","at":at,"t0":p.t0_us}));
    Ok(())
}

struct Session {
    link:Arc<Link>, sub:Subscriber, io:JoinHandle<Result<(),moq_transport::session::SessionError>>,
    leases:Vec<Subscribe>,
}
impl Session {
    fn final_sample(&self)->Result<()> {
        self.link.sample(now(),true)?;
        Ok(())
    }
    fn release(&mut self){
        for lease in self.leases.drain(..) {
            let id=lease.id;
            drop(lease);
            self.link.event(json!({"kind":"lease","id":id,"add":false}));
        }
    }
    fn aliases(&self)->Vec<u64>{
        match (self.link.relay,self.link.viewer){
            (true,None)=>(1..66).step_by(2).collect(),
            (true,Some(_))=>vec![66],
            (false,Some(_))=>(0..66).step_by(2).collect(),
            (false,None)=>vec![],
        }
    }
}
// A failed IO branch must still leave a post-D audit and a failed seal.
fn retain(first:&mut Result<()>, next:Result<()>) {
    if first.is_ok() { *first=next; }
}
struct Process {
    plan:Plan, observer:Arc<Observer>, table:Arc<Table>,
    sessions:Vec<Session>, owner:Owner, core:Option<Arc<Mutex<Relay>>>,
}
impl Process {
    async fn session(&mut self,native:quinn::Session,masks:Option<Vec<u16>>)->Result<media::Work>{
        let p=&self.plan;
        let server=p.role=="relay";
        let peer=native.remote_address();
        let role=if server {p.peers.get(&peer).context("peer tuple")?.as_str()}else{
            ensure!(peer==p.peer(),"unexpected relay");
            &p.role
        };
        let v=viewer(role)?;
        let link=self.observer.link(server,v,peer,p.drain())?;
        let (io,mut publisher,mut sub)=link.establish(native).await?;
        let io=tokio::spawn(io.run());
        let mut leases=vec![];
        let work=match (server,v) {
            (true,_) if !p.pressure()=>{
                let core=self.core.as_ref().unwrap().clone();
                if v.is_none(){
                    self.owner.upstream(link.clone(),&mut sub,core).await?;

                }else{
                    self.owner.downstream(link.clone(),&mut publisher,&mut sub,core).await?;
                }
                media::Work::Controller
            }
            (false,Some(id))=>{
                link.install_catalogue(self.table.clone())?;
                for tier in 0..33 {
                    let (writer,reader)=Track::new(wire::namespace(p.number(),false),wire::media_name(tier)).produce();
                    let mut params=KeyValuePairs::default();
                    params.set_forward(true);
                    let lease=sub.subscribe_open_with_params(writer,params).await?;
                    link.event(json!({"kind":"lease","id":lease.id,"add":true}));
                    leases.push(lease);
                    checked(self.owner.spawn("viewer",fanout::attest(link.clone(),reader,self.table.clone(),p.t0_us,p.pictures)))?;
                }
                let (writer,reader)=Track::new(wire::namespace(p.number(),true),format!("view.v{id}")).produce();
                let reports=link.publish_reports(&mut publisher,reader).await?;
                checked(self.owner.spawn("publish",reports.serve()))?;
                media::Work::Reports(link.clone(),writer.subgroups()?,masks.context("reports")?)
            }
            _=>{
                let mut tracks=checked(Tracks::new(p.number()))?;
                checked(tracks.attach_output(link.clone()))?;
                let ns=if !server {
                    let announcement=publisher.publish_namespace_open(wire::namespace(p.number(),false))?;
                    announcement.ok().await?;
                    Some(announcement)
                }else{None};
                for reader in std::mem::take(&mut tracks.readers){
                    let mut h=match &ns {
                        Some(a)=>a.subscribed().await?,
                        None=>publisher.subscribed().await,
                    }.context("early subscription end")?;
                    h.accept(&reader).await?;
                    checked(self.owner.spawn("source",h.serve_accepted(reader)))?;
                }
                if server {
                    let (h,r)=link.accept_reports(sub.publish_received().await.context("report")?)?;
                    let l=link.clone();
                    let (t,n)=(p.t0_us,p.pictures);
                    checked(self.owner.spawn("pressure reports",async move{
                        let res=l.pressure_reports(r,t,n).await;
                        drop(h);
                        res.map(|_|())
                    }))?;
                }
                media::Work::Media(tracks,ns)
            }
        };
        self.sessions.push(Session{link,sub,io,leases});
        Ok(work)
    }
    async fn run(mut self,mut endpoint:quic::Endpoint,masks:Option<Vec<u16>>,socket:&Socket)->Result<(Fence,Result<()>,Value)>{
        let work=if let Some(server)=endpoint.server.as_mut(){
            File::create_new("listen.ready")?;
            let mut work=media::Work::Controller;
            for _ in 0..self.plan.peers.len(){
                let (native,_,_)=server.accept_native().await.context("accept")?;
                work=self.session(native,None).await?;
                if self.sessions.last().unwrap().link.viewer.is_none(){
                    File::create_new("upload.ready")?;
                }
            }
            work
        }else{
            let addr=self.plan.peer();
            let url=format!("https://{addr}/").parse()?;
            let (native,_,_)=endpoint.client.connect_native(&url,Some(addr)).await?;
            self.session(native,masks).await?
        };
        let p=&self.plan;
        ensure!(self.sessions.iter().all(|s|s.link.live() && !s.io.is_finished()),"early session loss");
        for s in &self.sessions { s.link.sample(now(),true)?; }
        ready(p,&self.observer.sink,self.sessions.len(),now())?;
        File::create_new(format!("{}.ready",p.role))?;
        while !Path::new("go").exists(){
            ensure!(now()<p.t0_us && self.sessions.iter().all(|s|s.link.live() && !s.io.is_finished()),"setup withheld");
            sleep(Duration::from_millis(5)).await;
        }
        let release=fs::read_to_string("go").context("release")
            .and_then(|run|armed(p,&self.observer.sink,&run,now()));
        Ok(self.after_go(work,socket,release).await)
    }
    async fn after_go(mut self,work:media::Work,socket:&Socket,mut status:Result<()>)->(Fence,Result<()>,Value){
        let p=&self.plan;
        if status.is_ok(){
            status=work.produce(p,&self.table,self.core.as_ref(),&self.observer.sink).await;
        }else{drop(work);}
        (self.observer.sink)(json!({"kind":"production_end","at":now(),"failed":status.is_err()}));
        until(p.drain()+1).await;
        let d=socket.snapshot();
        if let Some(core)=&self.core {retain(&mut status,checked(core.lock().unwrap().finish()));}
        for s in &mut self.sessions{
            let wait=Duration::from_micros((p.drain()+1_000_000).saturating_sub(now()));
            retain(&mut status,tokio::time::timeout(wait,s.link.readers_done()).await.context("reader drain"));
            retain(&mut status,s.sub.i1_fence().map_err(Into::into));
        }
        retain(&mut status,checked(self.owner.shutdown(p.drain()+1_700_000).await));
        for s in &self.sessions {s.link.owners_done();}
        for s in &mut self.sessions {
            let budget=Duration::from_micros((p.drain()+2_000_000).saturating_sub(now()));
            if tokio::time::timeout(budget,async{
                let io=(&mut s.io).await.context("IO task").and_then(|r|r.context("IO branch"));
                retain(&mut status,io);
            }).await.is_err(){
                s.io.abort();
                let _=(&mut s.io).await;
                retain(&mut status,Err(anyhow!("IO deadline")));
            }
            for alias in s.aliases(){
                retain(&mut status,s.sub.i1_retire(alias).map_err(Into::into));
            }
            s.release();
            retain(&mut status,s.link.join_observers().await.map_err(Into::into));
            retain(&mut status,s.link.receiver_inventory().map_err(Into::into));
        }
        if let Some(core)=&self.core {retain(&mut status,media::audit(core));}
        // Let the peer finish D and its final control reads before closing.
        until(p.drain()+400_000).await;
        if p.role!="relay"{
            for s in &self.sessions {if let Ok(native)=s.link.native(){raw::Connection::close(native,0u32.into(),b"end");}}
        }
        until(p.drain()+800_000).await;
        for s in &self.sessions {
            let Ok(native)=s.link.native() else{retain(&mut status,Err(anyhow!("missing connection")));continue};
            if native.close_reason().is_none(){raw::Connection::close(native,0u32.into(),b"end");}
            retain(&mut status,s.final_sample());
            s.link.event(json!({"kind":"connection_end","closed":native.close_reason().is_some()}));
        }
        let mut sums=[0;3];
        for s in &self.sessions{
            for (total,live) in sums.iter_mut().zip(s.link.balances()){*total+=live;}
        }
        let leases=self.sessions.iter().map(|s|s.leases.len()).sum::<usize>();
        let balances=json!({"readers":sums[0],"validations":sums[1],"aliases":sums[2],"viewer_leases":leases});
        (d,status,balances)
    }
}

fn settle_attempt(status:&mut Result<()>,socket:&Socket,cut:Fence,role:&str,sink:&Sink,deadline:u64,dir:&Path){
    let result=network::settle(socket,cut,role,sink,deadline,dir);
    sink(json!({"kind":"settlement_end","at":now(),"failed":result.is_err(),"prior_error":status.is_err()}));
    retain(status,result);
}

async fn withheld(dir:&Path,run:&str,sink:&Sink){
    loop {
        if dir.join("go").exists() {std::future::pending::<()>().await;}
        if fs::read_to_string(dir.join("withheld")).as_deref().ok()==Some(run) && !dir.join("go").exists(){
            sink(json!({"kind":"setup_withheld","run":run,"at":now()}));
            return;
        }
        sleep(Duration::from_millis(5)).await;
    }
}

fn main()->Result<()>{
    let start=now();
    let args:Vec<_>=std::env::args().collect();
    if let Some(i2)=i2_glue::route(&args,start){return i2;}
    ensure!(args.len()==6,"usage: i1_role ROLE PROJECTION_FD SHA256 TLS_FD WATCHDOG_US");
    let role= ["shared","relay","v0","v1","v2"].into_iter().find(|s|*s==args[1]).context("role")?;
    let deadline=args[5].parse::<u64>()?;
    ensure!(deadline>start && (deadline - start) <= 45_000_000,"watchdog");
    std::thread::spawn(move|| {
        std::thread::sleep(Duration::from_micros(deadline.saturating_sub(now())));
        std::process::exit(124);
    });
    let fd=args[2].parse::<i32>()?;
    ensure!(fd>=3,"descriptor");
    let opened=now();
    let flags=libc::F_SEAL_WRITE|libc::F_SEAL_GROW|libc::F_SEAL_SHRINK|libc::F_SEAL_SEAL;
    // SAFETY: F_GET_SEALS does not take an additional argument.
    ensure!(unsafe{libc::fcntl(fd,libc::F_GET_SEALS)}==flags,"unsealed projection");
    let mut bytes=vec![];
    // SAFETY: this inherited sealed descriptor is consumed only by this role.
    unsafe {File::from_raw_fd(fd)}.take(65537).read_to_end(&mut bytes)?;
    let read=now();
    let (plan,masks)=projection(&bytes,&args[3],role)?;
    let size=bytes.len();
    drop(bytes);
    let parsed=now();
    ensure!(deadline==plan.drain()+4_000_000 && Path::new(&plan.run)==std::env::current_dir()?.file_name().context("run")?,"run binding");
    let journal=checked(Journal::<I1Hash>::start(Path::new(role),plan.number(),role))?;
    let sink=journal.sink();
    bootstrap(&sink,&args[3],start,opened,read,parsed,size);
    let runtime=tokio::runtime::Builder::new_multi_thread().worker_threads(2).enable_all().build()?;
    let mut balances=json!({"readers":null,"validations":null,"aliases":null,"viewer_leases":null});
    let result:Result<()>= (||{
        let table=Arc::new(plan.table()?);
        let observer=Observer::new(plan.number(),now,sink.clone());
        let core=if role=="relay" && !plan.pressure(){
            Some(Arc::new(Mutex::new(checked(Relay::new(plan.number(),plan.t0_us,plan.pictures,(*table).clone(),now,sink.clone()))?)))
        }else{None};
        let (endpoint,socket)={
            let _guard=runtime.enter();
            network::endpoint(&plan,&args[4],Path::new("loopback.pem"),&sink)?
        };
        let process=Process{plan,table,observer,core,owner:Owner::new(sink.clone(),now),sessions:vec![]};
        let run=process.plan.run.clone();
        let d=runtime.block_on(async{
            tokio::select!{
                biased;
                result=process.run(endpoint,masks,&socket)=>Some(result),
                _=withheld(Path::new("."),&run,&sink)=>None,
            }
        });
        drop(runtime);
        let Some(result)=d else{return Ok(())};
        let (cut,mut status,observed)=result?;
        balances=observed;
        settle_attempt(&mut status,&socket,cut,role,&sink,deadline,Path::new("."));
        status
    })();
    drop(sink);
    let ok=result.is_ok();
    if let Err(ref e)=result{eprintln!("{role}: {e:#}");}
    let seal=checked(journal.seal(now(),balances,if ok{"closed"}else{"failed"}))?;
    ensure!(seal["lost"]==0,"journal lost events: {}",seal["first_loss"]);
    result
}
// W8 I2 participant protocol. Appended so registered sites keep their lines.
mod release;
// W8 binding of the participant stages to the W2 role owner. Appended so
// registered sites keep their lines. `release::run` orders the stages.
mod i2_glue {
    use super::*;
    use super::integrated::{Endpoint as Owned,JournalOwner,Reservations,Role};
    use super::release::{Descriptor,Grant,Native,Participant,Readback,Refusal,Stages,Unready};
    use moq_transport::session::{SessionError,wiring::sub::Start};
    use std::{collections::BTreeSet,path::PathBuf};

    /// The native role budget is the launcher's W4 ledger charge, recorded
    /// before spawn as `<role>.reserved`, and its media-stage extension, charged
    /// under the release barrier and recorded as `<role>.extend`. Nothing is
    /// charged here.
    struct Recorded{dir:PathBuf,run:String}
    impl Recorded{
        /// `budget_B` and `media_B` of this attempt's role (absent `media_B`:
        /// no extension). Any other reading is a refusal before the journal.
        fn native(&self,role:&str)->Result<Native>{
            let raw=fs::read(self.dir.join(format!("{role}.reserved"))).context("native reservation not bound to the W4 ledger")?;
            let doc:Value=serde_json::from_slice(&raw)?;
            ensure!(doc["role"]==role,"reservation role");
            ensure!(doc["run"]==self.run.as_str(),"reservation run");
            let budget=doc["budget_B"].as_u64().context("reservation budget")?;
            let media=match doc.get("media_B"){None=>budget,Some(m)=>m.as_u64().context("media reservation")?};
            ensure!(media>=budget,"media reservation below the setup budget");
            Ok(Native{budget,media})
        }
    }
    impl Reservations for Recorded{
        fn reserve_native(&mut self,role:&str,bytes:u64)->Result<()>{
            ensure!(self.native(role)?.budget==bytes,"native reservation");
            Ok(())
        }
        /// Only the extension the launcher charged and recorded as `<role>.extend`.
        fn extend_native(&mut self,role:&str,bytes:u64)->Result<()>{
            let raw=fs::read(self.dir.join(format!("{role}.extend"))).context("no extension without a launcher charge")?;
            let doc:Value=serde_json::from_slice(&raw)?;
            ensure!(doc["to_B"].as_u64()==Some(bytes),"extension not charged by the launcher");
            Ok(())
        }
    }

    /// The guard's file channel: `<role>.gauge` (queue peak bytes and slots,
    /// sticky loss) replaced every 100 ms, and a sticky `<role>.loss` marker.
    struct Gauge{stop:Arc<std::sync::atomic::AtomicBool>,thread:Option<std::thread::JoinHandle<()>>}
    impl Gauge{
        fn start(journal:Arc<JournalOwner>,dir:PathBuf,role:&'static str)->Self{
            use std::sync::atomic::{AtomicBool,Ordering};
            let stop=Arc::new(AtomicBool::new(false));
            let flag=stop.clone();
            let thread=std::thread::spawn(move||{
                let mut marked=false;
                while !flag.load(Ordering::Acquire){
                    let (peak,high,_,lost)=journal.watermark();
                    let lost=lost||journal.lost();
                    if lost && !marked{marked=File::create_new(dir.join(format!("{role}.loss"))).is_ok();}
                    let tmp=dir.join(format!(".{role}.gauge"));
                    let doc=json!({"role":role,"peak_B":peak,"high":high,"lost":lost,"at":now()});
                    if fs::write(&tmp,serde_json::to_vec(&doc).unwrap_or_default()).and_then(|_|fs::rename(&tmp,dir.join(format!("{role}.gauge")))).is_err(){
                        journal.trip();
                        let _=File::create_new(dir.join(format!("{role}.loss")));
                    }
                    std::thread::sleep(Duration::from_millis(100));
                }
            });
            Self{stop,thread:Some(thread)}
        }
        fn end(&mut self)->Result<()>{
            self.stop.store(true,std::sync::atomic::Ordering::Release);
            self.thread.take().context("gauge already joined")?.join().map_err(|_|anyhow!("gauge panic"))
        }
    }

    /// The `--i2` entry: the release driver over the W2 role owner. `None`
    /// keeps the I1 command.
    pub(crate) fn route(args:&[String],start:u64)->Option<Result<()>>{
        args.get(1).is_some_and(|a|a=="--i2").then(||release::role_entry(args,start,now,Wired::bind))
    }

    /// What the stages need from the W2 role owner. `Role` is the production
    /// owner; the seam lets the release sequence run offline on an inert owner.
    pub(crate) trait Owner:Sized{
        /// Open the endpoint and connect every planned session (relay: markers).
        fn connect(w:&mut Wired<Self>,p:&Participant)->std::result::Result<(),Refusal>;
        fn arm(&self,dir:&Path,generation:u64)->Result<()>;
        fn readback(&self,external:&BTreeMap<String,u64>)->std::result::Result<Readback,Unready>;
        fn produce(&mut self,rt:&tokio::runtime::Runtime,grant:&Grant,masks:Option<Vec<u16>>)->Result<()>;
        fn generated(&self)->(u64,Option<u64>);
        /// Released teardown, only after D.
        fn finish(self,rt:&tokio::runtime::Runtime)->Result<()>;
        fn ownership(&self)->Vec<std::sync::Weak<Link>>{vec![]}
        fn cancel(self,rt:&tokio::runtime::Runtime)->Result<()>{
            let _guard=rt.enter();
            drop(self);
            Ok(())
        }
    }

    pub struct Wired<O=Role>{
        runtime:Option<tokio::runtime::Runtime>,journal:Option<Arc<JournalOwner>>,gauge:Gauge,owner:Option<O>,
        endpoint:Option<(Owned,quic::Endpoint)>,config:Value,masks:Option<Vec<u16>>,name:&'static str,
        tls:String,drain:u64,clock:fn()->u64,peers:BTreeMap<SocketAddr,String>,sessions:usize,
        stamp:u64,resource:Option<u64>,dir:PathBuf,native:Native,charges:Recorded,
    }

    /// The relay's planned peers: one per session, each a distinct planned
    /// role. Malformed or incomplete rosters are defects, refused before any socket.
    fn roster(name:&str,config:&Value)->Result<BTreeMap<SocketAddr,String>>{
        let mut doc=config.clone();
        if doc["profile"].is_null(){doc["profile"]=json!("direct");}
        // The exact conversion `integrated::Endpoint::open` performs.
        let plan:Plan=serde_json::from_value(doc).context("endpoint plan")?;
        if name!="relay"{
            ensure!(plan.peers.is_empty(),"client peers");
            return Ok(plan.peers);
        }
        let expected=if config["kind"]=="pressure.v1"{vec![Some(0)]}else{vec![None,Some(0),Some(1),Some(2)]};
        let mut seen=plan.peers.values().map(|r|viewer(r)).collect::<Result<Vec<_>>>()?;
        seen.sort();
        ensure!(seen==expected,"peer roster");
        Ok(plan.peers)
    }

    impl Wired<Role>{
        /// Every refusal here precedes the journal, the gauge and any socket.
        pub fn bind(d:&Descriptor,mut config:Value,dir:&Path)->Result<Self>{
            let name=["shared","relay","v0","v1","v2"].into_iter().find(|r|*r==d.role).context("role")?;
            ensure!(config["kind"]==d.fixture && config["run"]==d.run && config["t0_us"]==d.t0,"projection context");
            ensure!(config["limits"]["control_tasks"].as_u64()==Some(
                moq_transport::session::wiring::sub::I2_CONTROL_TASKS as u64),"I2 control task limit");
            d.validate_barrier()?;
            // SAFETY: Python passes one owned connected endpoint to this role only.
            // The detached prepare gets a duplicate dropped before any writer starts.
            let barrier=d.barrier_fd.map(|fd|unsafe{std::os::unix::net::UnixDatagram::from_raw_fd(fd)});
            let masks=config.as_object_mut().context("projection")?.remove("report_masks")
                .map(serde_json::from_value::<Vec<u16>>).transpose()?;
            ensure!(name.starts_with('v')==masks.is_some(),"private reports");
            // SUB start branch locked to LargestObject (SUB_START_LOCK, 2026-12-15).
            let sub=config["dynamic"]==true || (name=="relay" && config["policy"]=="SUB");
            let start=sub.then_some(Start::LargestObject);
            let mut charges=Recorded{dir:dir.into(),run:d.run.clone()};
            let native=charges.native(name)?;
            let run=u64::from_str_radix(&d.run,16)?;
            let pictures=config["pictures"].as_u64().context("pictures")?;
            let drain=config["t0_us"].as_u64().context("t0")?.checked_add(pictures*1_000_000/30+3_000_000).context("drain")?;
            let peers=roster(name,&config)?;
            // The role owner's own projection checks, with a detached sink.
            let detached:Sink=Arc::new(|_|{});
            Role::prepare(&config,d.slot.clone(),name,start,detached,now,
                barrier.as_ref().map(|s|s.try_clone()).transpose()?)?;
            let runtime=tokio::runtime::Builder::new_multi_thread().worker_threads(2).enable_all().build()?;
            let journal=Arc::new(JournalOwner::bound(&dir.join(name),run,name,native.budget,&mut charges,now)?);
            let mut gauge=Gauge::start(journal.clone(),dir.into(),name);
            #[cfg(test)] tests::late_prepare(dir,&mut config);
            match Role::prepare(&config,d.slot.clone(),name,start,journal.sink(),now,barrier){
                Ok(role)=>Ok(Self{runtime:Some(runtime),journal:Some(journal),gauge,owner:Some(role),endpoint:None,config,
                    masks,name,tls:d.tls.to_string(),drain,clock:now,peers,sessions:0,stamp:0,resource:None,dir:dir.into(),native,charges}),
                Err(e)=>{
                    let joined=gauge.end();
                    let sealed=Arc::try_unwrap(journal).map_err(|_|anyhow!("journal still shared"))
                        .and_then(|j|seal_native(j,dir,name,now,"failed"));
                    Err(e.context(format!("role preparation after the journal opened, gauge {:?}, seal {:?}",joined.err(),sealed.err())))
                }
            }
        }
    }
    impl<O:Owner> Wired<O>{
        fn port(&self,name:&str)->Result<u16>{
            Ok(u16::try_from(self.config["ports"][name].as_u64().context("port")?)?)
        }
        fn runtime(&self)->Result<&tokio::runtime::Runtime>{self.runtime.as_ref().context("runtime")}
        /// Binding-owned generations: the arm instant, the journal and the socket.
        fn external(&self)->Result<BTreeMap<String,u64>>{
            use std::os::unix::fs::MetadataExt;
            ensure!(!self.journal.as_ref().context("journal")?.lost(),"sticky native loss");
            let recorder=fs::metadata(self.dir.join(self.name))?.ino();
            Ok(BTreeMap::from([("clock".into(),self.stamp),("recorder".into(),recorder),
                ("resource".into(),self.resource.context("no endpoint")?)]))
        }
    }

    /// An ordinary bind refusal is only a planned address in use; anything
    /// else in opening (configuration, instrumentation, material) is a defect.
    pub(crate) fn bind_cause(e:&anyhow::Error)->Option<&'static str>{
        e.chain().any(|c|c.downcast_ref::<std::io::Error>().is_some_and(|io|io.kind()==std::io::ErrorKind::AddrInUse)).then_some("bind")
    }
    /// An ordinary handshake refusal is a failed connection or session with
    /// the peer; local configuration and contract violations are defects.
    pub(crate) fn handshake_cause(e:&anyhow::Error)->Option<&'static str>{
        e.chain().any(|c|c.downcast_ref::<raw::ConnectionError>().is_some()
            || matches!(c.downcast_ref::<SessionError>(),Some(SessionError::WebTransport(_)))).then_some("handshake")
    }

    fn setup_wait<T>(runtime:&tokio::runtime::Runtime,p:&Participant,work:impl std::future::Future<Output=T>)
        ->std::result::Result<T,Refusal>{
        runtime.block_on(async{
            tokio::pin!(work);
            loop{
                if let Some(cause)=p.setup_stop().map_err(|e|(None,e))?{
                    return Err((Some(cause),anyhow!("setup cancelled: {cause}")));
                }
                tokio::select!{
                    biased;
                    value=&mut work=>return Ok(value),
                    _=tokio::time::sleep(Duration::from_millis(2))=>{}
                }
            }
        })
    }
    fn seal_native(journal:JournalOwner,dir:&Path,role:&str,clock:fn()->u64,status:&str)->Result<()>{
        let mut retained=None;
        let result=journal.seal_with(clock(),json!({}),status,|seal|retained=Some(seal.clone()));
        let Some(seal)=retained else{
            result?;
            anyhow::bail!("missing native seal");
        };
        let raw=fs::read(dir.join(role).join("seal"))?;
        let stored:Value=serde_json::from_slice(&raw)?;
        ensure!(stored==json!([seal,release::sha256(&release::encode(&seal)?)]) &&
            release::encode(&stored)?==raw && seal["id"][2]==role,"native seal readback");
        release::atomic(dir,&format!("{role}.completion"),&json!({
            "version":"mv.i2.completion.1","run":seal["id"][1],"role":role,"at":clock(),
            "seal_sha256":release::sha256(&raw),"reserved_B":seal["reserved_B"],"encoded_B":seal["encoded_B"]
        }))?;
        result.map(drop)
    }
    impl Owner for Role{
        fn connect(w:&mut Wired<Role>,p:&Participant)->std::result::Result<(),Refusal>{
            let sink=w.journal.as_ref().context("journal").map_err(|e|(None,e))?.sink();
            let opened={
                let _guard=w.runtime().map_err(|e|(None,e))?.enter();
                Owned::open(&w.config,&w.tls,Path::new("loopback.pem"),sink)
            };
            let (owned,endpoint)=opened.map_err(|e|(bind_cause(&e),e))?;
            w.resource=Some(owned.resource().max(1));
            // Owned from here on: `finish` disposes of it after any later refusal.
            w.endpoint=Some((owned,endpoint));
            let via=if w.name=="v0" && w.config["ports"].get("proxy").is_some(){"proxy"}else{"relay"};
            let port=w.port(via).map_err(|e|(None,e))?;
            let runtime=w.runtime.as_ref().context("runtime").map_err(|e|(None,e))?;
            let role=w.owner.as_mut().context("role").map_err(|e|(None,e))?;
            let (_,endpoint)=w.endpoint.as_mut().unwrap();
            if w.name=="relay"{
                p.mark("listen.ready").map_err(|e|(None,e))?;
                let hub=w.peers.len()>1;
                let mut seen=BTreeSet::new();
                for _ in 0..w.peers.len(){
                    let accepted=setup_wait(runtime,p,async{endpoint.server.as_mut()?.accept_native().await})?;
                    // A failed peer handshake is retried by the listener; only a closed one returns.
                    let native=accepted.context("listener closed").map_err(|e|(None,e))?.0;
                    w.sessions+=1;
                    let peer=w.peers.get(&native.remote_address()).cloned().context("unplanned peer").map_err(|e|(None,e))?;
                    let v=viewer(&peer).map_err(|e|(None,e))?;
                    if !seen.insert(v){return Err((None,anyhow!("repeated connection {peer}")));}
                    if hub && seen.len()==1 && v.is_some(){return Err((None,anyhow!("upstream first")));}
                    setup_wait(runtime,p,role.connect(native,v))?.map_err(|e|(handshake_cause(&e),e))?;
                    if v.is_none(){p.mark("upload.ready").map_err(|e|(None,e))?;}
                }
            }else{
                let addr:SocketAddr=(Ipv4Addr::LOCALHOST,port).into();
                let url=format!("https://{addr}/").parse().map_err(|e:url::ParseError|(None,e.into()))?;
                // A cancelled in-flight client connection still owns a Quinn observer.
                let connecting=async{
                    w.sessions+=1;
                    endpoint.client.connect_native(&url,Some(addr)).await
                };
                let native=setup_wait(runtime,p,connecting)?.map_err(|e|(handshake_cause(&e),e))?.0;
                let v=viewer(w.name).map_err(|e|(None,e))?;
                setup_wait(runtime,p,role.connect(native,v))?.map_err(|e|(handshake_cause(&e),e))?;
            }
            Ok(())
        }
        fn arm(&self,dir:&Path,generation:u64)->Result<()>{self.arm_interlock(dir,generation)}
        fn readback(&self,external:&BTreeMap<String,u64>)->std::result::Result<Readback,Unready>{Role::readback(self,external)}
        fn produce(&mut self,rt:&tokio::runtime::Runtime,grant:&Grant,masks:Option<Vec<u16>>)->Result<()>{
            let covered=self.coverage();
            rt.block_on(Role::produce(self,grant,masks,covered))
        }
        fn generated(&self)->(u64,Option<u64>){Role::generated(self)}
        fn finish(self,rt:&tokio::runtime::Runtime)->Result<()>{rt.block_on(Role::finish(self,async{}))}
        fn ownership(&self)->Vec<std::sync::Weak<Link>>{self.weak_links()}
        fn cancel(self,rt:&tokio::runtime::Runtime)->Result<()>{rt.block_on(self.cancel_setup())}
    }

    impl<O:Owner> Stages for Wired<O>{
        fn setup(&mut self,p:&Participant)->std::result::Result<(),Refusal>{O::connect(self,p)}
        fn arm(&mut self,dir:&Path)->std::result::Result<(),Refusal>{
            let generation=(uuid::Uuid::new_v4().as_u64_pair().0>>1)|1;
            self.stamp=(self.clock)().max(1);
            let owner=self.owner.as_ref().context("role").map_err(|e|(None,e))?;
            owner.arm(dir,generation).map_err(|e|{
                // A protocol revocation before arming is an ordinary setup loss;
                // any other arming failure is a defect.
                let external=self.external().unwrap_or_default();
                (matches!(owner.readback(&external),Err(Unready::Unlive(_))).then_some("setup"),e)
            })
        }
        fn readback(&mut self)->std::result::Result<Readback,Unready>{
            let external=self.external().map_err(Unready::Defect)?;
            self.owner.as_ref().ok_or_else(||Unready::Defect(anyhow!("role")))?.readback(&external)
        }
        fn produce(&mut self,grant:&Grant)->Result<(u64,Option<u64>)>{
            let masks=self.masks.take();
            let runtime=self.runtime.as_ref().context("runtime")?;
            let owner=self.owner.as_mut().context("role")?;
            owner.produce(runtime,grant,masks)?;
            Ok(owner.generated())
        }
        fn native(&self)->Option<Native>{Some(self.native)}
        /// The W2 hook: the launcher's charge, then the writer's reservation.
        fn extend(&mut self,to:u64)->Result<()>{
            self.journal.as_ref().context("journal")?.extend(to,&mut self.charges)
        }
        fn finish(&mut self,released:bool)->Result<()>{
            let mut status=Ok(());
            let mut cut=None;
            let links=self.owner.as_ref().map(Owner::ownership).unwrap_or_default();
            if let (Some(owner),Some(runtime))=(self.owner.take(),self.runtime.as_ref()){
                if released{
                    // The role owner finishes only after D: keep its sessions until then.
                    while (self.clock)()<=self.drain{std::thread::sleep(Duration::from_millis(2));}
                    cut=self.endpoint.as_ref().map(|(owned,_)|owned.cut());
                    retain(&mut status,owner.finish(runtime));
                }else{
                    retain(&mut status,owner.cancel(runtime));
                }
            }
            let (owned,endpoint)=self.endpoint.take().unzip();
            if let Some(runtime)=self.runtime.take(){
                {let _guard=runtime.enter();drop(endpoint);}
                // Join the runtime before any quiescence or disposal record.
                let started=std::time::Instant::now();
                drop(runtime); // shutdown_timeout can detach still-active workers
                if started.elapsed()>Duration::from_millis(500){
                    retain(&mut status,Err(anyhow!("runtime join timeout")));
                }
                if !links.iter().all(|l|l.strong_count()==0){
                    retain(&mut status,Err(anyhow!("live session ownership")));
                }
            }
            if let Some(owned)=owned{
                let sink=self.journal.as_ref().map(|j|j.sink());
                match (cut,sink){
                    (Some(cut),_) if status.is_ok()=>retain(&mut status,owned.after_runtime(cut,self.drain+4_000_000,&self.dir)),
                    (_,Some(sink))=>retain(&mut status,owned.cancelled(self.sessions,&sink)),
                    (_,None)=>retain(&mut status,Err(anyhow!("no journal for disposal evidence"))),
                }
            }
            #[cfg(all(test, feature = "i2-offline"))]
            if released && status.is_ok() && joined::active() {
                retain(&mut status, joined::settle(self));
            }
            retain(&mut status,self.gauge.end());
            if let Some(j)=self.journal.take(){
                let ok=status.is_ok();
                match Arc::try_unwrap(j){
                    Ok(j)=>retain(&mut status,seal_native(j,&self.dir,self.name,self.clock,if ok{"closed"}else{"failed"})),
                    Err(_)=>retain(&mut status,Err(anyhow!("journal still shared"))),
                }
            }
            status
        }
    }

    #[cfg(all(test, feature = "i2-offline"))]
    pub(crate) mod joined;

    /// An inert binding over a real native journal: no socket, no session.
    #[cfg(test)]
    impl<O:Owner> Wired<O>{
        pub(crate) fn offline(owner:O,dir:&Path,name:&'static str,clock:fn()->u64,drain:u64)->Result<Self>{
            fs::write(dir.join(format!("{name}.reserved")),json!({"role":name,"run":"00000000000000c1","budget_B":2u64<<20}).to_string())?;
            Self::reserved(owner,dir,name,clock,drain)
        }
        /// As `offline`, over the `<role>.reserved` already in `dir`.
        pub(crate) fn reserved(owner:O,dir:&Path,name:&'static str,clock:fn()->u64,drain:u64)->Result<Self>{
            let mut charges=Recorded{dir:dir.into(),run:"00000000000000c1".into()};
            let native=charges.native(name)?;
            let journal=Arc::new(JournalOwner::bound(&dir.join(name),0xc1,name,native.budget,&mut charges,clock)?);
            let gauge=Gauge::start(journal.clone(),dir.into(),name);
            let runtime=tokio::runtime::Builder::new_multi_thread().worker_threads(1).enable_all().build()?;
            Ok(Self{runtime:Some(runtime),journal:Some(journal),gauge,owner:Some(owner),endpoint:None,config:json!({}),
                masks:None,name,tls:"-1".into(),drain,clock,peers:BTreeMap::new(),sessions:0,stamp:0,resource:None,dir:dir.into(),native,charges})
        }
    }

    #[cfg(test)]
    mod tests{
        use super::*;
        use super::super::release::{run,GRANT,VERSION,sha256,encode};
        use std::sync::atomic::{AtomicU64,Ordering::SeqCst};
        const RUN:&str="00000000000000c1";
        const T0:u64=1_020_000_000;
        const D:u64=T0+4_000_000;
        static CLK:AtomicU64=AtomicU64::new(0);
        static SERIAL:Mutex<()>=Mutex::new(());
        fn clock()->u64{CLK.load(SeqCst)}
        fn set(t:u64){CLK.store(t,SeqCst)}
        fn fresh()->PathBuf{
            let d=std::env::temp_dir().join(format!("w8-glue-{}",uuid::Uuid::new_v4())).join(RUN);
            fs::create_dir_all(&d).unwrap();
            use std::os::unix::fs::OpenOptionsExt;
            fs::OpenOptions::new().create_new(true).write(true).mode(0o600).open(d.join("decision.lock")).unwrap();d
        }
        fn desc(role:&str,fixture:&str)->Descriptor{Descriptor{role:role.into(),run:RUN.into(),fixture:fixture.into(),t0:T0,
            fd:5,barrier_fd:None,projection:"a".repeat(64),manifest:"b".repeat(64),tls:if role=="relay"{6}else{-1},watchdog:T0+8_000_000,slot:"d".repeat(64)}}
        #[test]
        fn w8_b01_real_owners(){
            use std::os::{fd::IntoRawFd,unix::net::UnixDatagram};
            let (relay,shared)=UnixDatagram::pair().unwrap();
            let d=fresh();
            for (name,socket) in [("relay",relay),("shared",shared)]{
                reserved(&d,name,Some(SETUP));
                let mut descriptor=desc(name,"lifecycle-B.v1");
                descriptor.fd=300;
                if name=="relay"{descriptor.tls=301;}
                descriptor.barrier_fd=Some(socket.into_raw_fd());
                let mut p=json!({"schema":"mv.i2.1","clock":"CLOCK_MONOTONIC","run":RUN,"role":name,
                    "limits":{"control_tasks":1024},"kind":"lifecycle-B.v1","t0_us":T0,"pictures":30,"policy":"FILTER-L1","phase":10,
                    "ports":{"relay":47800,"shared":47801,"v0":47802,"v1":47803,"v2":47804},
                    "rows":vec![[[101,7];16];15],"transport":{"max_request_id":100}});
                if name=="relay"{p["peers"]=json!({"127.0.0.1:47801":"shared","127.0.0.1:47802":"v0",
                    "127.0.0.1:47803":"v1","127.0.0.1:47804":"v2"});}
                let mut w=Wired::bind(&descriptor,p,&d).unwrap();
                w.finish(false).unwrap();
            }
        }
        #[test]
        fn projected_control_limit(){
            for value in [None,Some(json!(256)),Some(json!(1023)),Some(json!(1025)),
                          Some(json!(true)),Some(json!("1024")),Some(json!(1024.0))] {
                let dir=fresh();
                reserve(&dir);
                let mut doc=config(json!({"127.0.0.1:47802":"v0"}));
                doc["limits"]=value.map_or(json!({}),|v|json!({"control_tasks":v}));
                let err=Wired::bind(&desc("relay","pressure.v1"),doc,&dir).err();
                assert_eq!(err.map(|e|e.to_string()).as_deref(),Some("I2 control task limit"));
                assert!(untouched(&dir));
            }
        }
        fn config(peers:Value)->Value{json!({"schema":"mv.i2.1","clock":"CLOCK_MONOTONIC","run":RUN,"role":"relay","kind":"pressure.v1",
            "limits":{"control_tasks":1024},"t0_us":T0,"pictures":120,"ports":{"relay":0},"transport":{"max_request_id":100},"profile":"I1-pressure","peers":peers})}
        fn reserve(d:&Path){fs::write(d.join("relay.reserved"),br#"{"role":"relay","run":"00000000000000c1","budget_B":2097152}"#).unwrap();}
        fn untouched(d:&Path)->bool{
            std::thread::sleep(Duration::from_millis(150));
            !d.join("relay").exists() && !d.join("relay.gauge").exists() && !d.join("relay.loss").exists()
        }
        /// F8: every refusal of the binding precedes the journal, the gauge and any socket.
        #[test]
        fn refusals_precede_side_effects(){
            let good=json!({"127.0.0.1:47802":"v0"});
            let d=fresh();
            assert!(Wired::bind(&desc("relay","pressure.v1"),config(good.clone()),&d).is_err(),"missing reservation");
            assert!(untouched(&d));
            reserve(&d);
            assert!(Wired::bind(&desc("relay","lifecycle-B.v1"),config(good.clone()),&d).is_err(),"lifecycle B");
            let mut bad=config(good.clone());
            bad["pictures"]=json!(119);
            assert!(Wired::bind(&desc("relay","pressure.v1"),bad,&d).is_err(),"projection the role owner refuses");
            assert!(Wired::bind(&desc("relay","pressure.v1"),config(json!({})),&d).is_err(),"empty roster");
            assert!(Wired::bind(&desc("relay","pressure.v1"),config(json!({"bad":"v0"})),&d).is_err(),"malformed peer");
            assert!(Wired::bind(&desc("relay","pressure.v1"),config(json!({"127.0.0.1:47802":"v1"})),&d).is_err(),"unplanned role");
            assert!(untouched(&d),"journal or gauge before a refusal");
            // Control: the sound projection binds, with its journal and gauge, and closes them.
            let mut w=Wired::bind(&desc("relay","pressure.v1"),config(good),&d).unwrap();
            assert!(d.join("relay").is_dir());
            w.finish(false).unwrap();
            let gauge=fs::read(d.join("relay.gauge")).unwrap();
            std::thread::sleep(Duration::from_millis(150));
            assert_eq!(fs::read(d.join("relay.gauge")).unwrap(),gauge,"gauge stopped with the binding");
        }

        /// `--i2` routes to the release driver (which refuses this descriptor
        /// before any watchdog or side effect); the I1 command keeps its path.
        #[test]
        fn entry_routing(){
            let routed=route(&["i1_role".into(),"--i2".into(),"v0".into()],now());
            assert!(matches!(routed,Some(Err(_))),"--i2 not routed to the release driver");
            assert!(route(&["i1_role".into(),"v0".into(),"5".into()],now()).is_none(),"I1 command routed to I2");
        }

        /// F7: only a positively identified cause is ordinary.
        #[test]
        fn refusal_classes(){
            let in_use=anyhow::Error::from(std::io::Error::from(std::io::ErrorKind::AddrInUse)).context("bind");
            assert_eq!(bind_cause(&in_use),Some("bind"));
            let missing=anyhow::Error::from(std::io::Error::from(std::io::ErrorKind::NotFound)).context("tls material");
            assert_eq!(bind_cause(&missing),None);
            let Err(plan)=serde_json::from_value::<Plan>(config(json!({"bad":"v0"}))).map_err(anyhow::Error::from) else{panic!("peer address")};
            assert_eq!(bind_cause(&plan),None,"malformed peer address");
            let closed=anyhow::Error::from(raw::ConnectionError::TimedOut).context("connect");
            assert_eq!(handshake_cause(&closed),Some("handshake"));
            for e in [anyhow::Error::from(SessionError::RoleViolation),anyhow!("upstream first"),anyhow!("repeated connection")]{
                assert_eq!(handshake_cause(&e),None,"{e}");
            }
        }

        type Log=Arc<Mutex<Vec<String>>>;
        struct Fake{log:Log,connect:Option<Option<&'static str>>,arm:Option<bool>,armed:std::cell::Cell<u64>,link:Option<Arc<Link>>}
        impl Fake{
            fn new(log:&Log)->Self{Self{log:log.clone(),connect:None,arm:None,armed:Default::default(),link:None}}
            fn note(&self,s:String){self.log.lock().unwrap().push(s);}
        }
        impl Drop for Fake{fn drop(&mut self){self.note("drop".into());}}
        impl Owner for Fake{
            fn connect(w:&mut Wired<Fake>,_:&Participant)->std::result::Result<(),Refusal>{
                let f=w.owner.as_ref().unwrap();
                f.note("connect".into());
                w.resource=Some(77);
                match f.connect{Some(cause)=>Err((cause,anyhow!("connect refused"))),None=>Ok(())}
            }
            fn arm(&self,_:&Path,generation:u64)->Result<()>{
                self.note("arm".into());
                if self.arm.is_some(){anyhow::bail!("setup inventory");}
                self.armed.set(generation);
                Ok(())
            }
            fn readback(&self,external:&BTreeMap<String,u64>)->std::result::Result<Readback,Unready>{
                self.note("readback".into());
                match self.arm{
                    Some(true)=>return Err(Unready::Unlive(anyhow!("revoked"))),
                    Some(false)=>return Err(Unready::Defect(anyhow!("io ended"))),
                    None=>{}
                }
                let mut out=BTreeMap::from([("0/session".to_string(),self.armed.get()),("writer".to_string(),self.armed.get())]);
                out.extend(external.iter().map(|(k,v)|(k.clone(),*v)));
                Ok((out,vec![GRANT]))
            }
            fn produce(&mut self,_:&tokio::runtime::Runtime,grant:&Grant,_:Option<Vec<u16>>)->Result<()>{
                assert!(grant.due(clock()));
                self.note("produce".into());
                Ok(())
            }
            fn generated(&self)->(u64,Option<u64>){(7,Some(T0))}
            fn finish(self,_:&tokio::runtime::Runtime)->Result<()>{
                self.note(format!("finish after D {}",clock()>D));
                Ok(())
            }
            fn ownership(&self)->Vec<std::sync::Weak<Link>>{
                self.link.iter().map(Arc::downgrade).collect()
            }
        }
        fn participant(d:&Path)->Participant{
            Participant::new(&desc("v0","lifecycle-A.v1"),vec!["v0".into()],d,clock).unwrap()
        }
        /// The launcher: publish after v0.ready (stage, link), then t0, then past D after the end record.
        fn launcher(d:PathBuf)->std::thread::JoinHandle<()>{
            std::thread::spawn(move||{
                let until=std::time::Instant::now()+Duration::from_secs(10);
                let wait=|name:&str|while !d.join(name).exists() && std::time::Instant::now()<until{std::thread::sleep(Duration::from_millis(1));};
                wait("v0.ready");
                set(T0-1_000_000);
                let refs=json!({"v0":sha256(&fs::read(d.join("v0.ready")).unwrap())});
                let mut doc=json!({"run":RUN,"t0":T0,"manifest":"b".repeat(64),"version":VERSION,"ready":refs,"at":T0-1_000_000,"quota":{}});
                doc["id"]=json!(sha256(&encode(&doc).unwrap()));
                fs::write(d.join("release.staged"),encode(&doc).unwrap()).unwrap();
                release::decision::publish(&d,T0-1_000_000);
                wait("v0.observed");
                set(T0);
                wait("v0.end");
                std::thread::sleep(Duration::from_millis(20));
                set(D+1);
            })
        }

        /// The W2 accessors through the glue: arm, readback, ready, poll,
        /// produce, end and the released finish, offline on an inert owner.
        #[test]
        fn offline_release_sequence(){
            let _serial=SERIAL.lock().unwrap_or_else(|e|e.into_inner());
            let d=fresh();
            set(T0-3_000_000);
            let log=Log::default();
            let mut w=Wired::offline(Fake::new(&log),&d,"v0",clock,D).unwrap();
            let mut p=participant(&d);
            let l=launcher(d.clone());
            run(&mut p,&mut w).unwrap();
            l.join().unwrap();
            assert_eq!(*log.lock().unwrap(),["connect","arm","readback","readback","produce","finish after D true","drop"]);
            use std::os::unix::fs::MetadataExt;
            let ready:Value=serde_json::from_slice(&fs::read(d.join("v0.ready")).unwrap()).unwrap();
            let g=&ready["generations"];
            assert_eq!((g["recorder"].as_u64(),g["resource"].as_u64(),g["clock"].as_u64()),
                (Some(fs::metadata(d.join("v0")).unwrap().ino()),Some(77),Some(T0-3_000_000)));
            assert!(g["0/session"].as_u64().is_some_and(|x|x>0) && g["0/session"]==g["writer"]);
            let end:Value=serde_json::from_slice(&fs::read(d.join("v0.end")).unwrap()).unwrap();
            assert_eq!((end["generated"].as_u64(),end["through_us"].as_u64()),(Some(7),Some(T0)),"production count accessor");
            assert!(w.journal.is_none() && w.runtime.is_none() && w.owner.is_none(),"journal sealed, runtime joined");
        }

        /// F9: a refusal disposes of the owner without the released teardown,
        /// joins the runtime, seals the journal, then the ordinary seal; an
        /// arming failure is ordinary only with an unlive (revoked) session.
        #[test]
        fn refusal_cleanup(){
            let _serial=SERIAL.lock().unwrap_or_else(|e|e.into_inner());
            for (connect,arm,cause) in [(Some(Some("handshake")),None,Some("handshake")),(Some(None),None,None),
                (None,Some(true),Some("setup")),(None,Some(false),None)]{
                let d=fresh();
                set(T0-3_000_000);
                let log=Log::default();
                let mut fake=Fake::new(&log);
                (fake.connect,fake.arm)=(connect,arm);
                let mut w=Wired::offline(fake,&d,"v0",clock,D).unwrap();
                let r=run(&mut participant(&d),&mut w);
                let entries=log.lock().unwrap().clone();
                assert!(entries.contains(&"drop".to_string()) && !entries.iter().any(|e|e.starts_with("finish")),"refused owner not disposed without the released teardown: {entries:?}");
                assert!(w.journal.is_none() && w.runtime.is_none() && w.owner.is_none());
                match cause{
                    Some(c)=>{
                        r.unwrap();
                        let closed:Value=serde_json::from_slice(&fs::read(d.join("v0.closed")).unwrap()).unwrap();
                        assert_eq!(closed["cause"],c);
                    }
                    None=>{assert!(r.is_err() && !d.join("v0.closed").exists(),"defect sealed as ordinary");}
                }
                assert!(!d.join("v0.ready").exists());
            }
        }

        // ---- native reservation extension (RECORD 6, decision 1)
        const SETUP:u64=2<<20;
        const MEDIA:u64=4<<20;
        const LEDGER:&str="7b7b7b7b7b7b7b7b7b7b7b7b7b7b7b7b7b7b7b7b7b7b7b7b7b7b7b7b7b7b7b7b";
        /// The launcher's write: temporary file, then rename.
        fn put(d:&Path,name:&str,doc:&Value){
            fs::write(d.join(format!(".{name}.launcher")),encode(doc).unwrap()).unwrap();
            fs::rename(d.join(format!(".{name}.launcher")),d.join(name)).unwrap();
        }
        fn reserved(d:&Path,role:&str,media:Option<u64>){
            let mut doc=json!({"role":role,"run":RUN,"budget_B":SETUP,"bound_B":SETUP/2,"rows":10});
            if let Some(m)=media{doc["media_B"]=json!(m);}
            put(d,&format!("{role}.reserved"),&doc);
        }
        fn extension(role:&str,to:u64)->Value{json!({"role":role,"run":RUN,"from_B":SETUP,"to_B":to,"ledger":LEDGER})}
        fn sealed(d:&Path)->Value{
            let doc:Value=serde_json::from_slice(&fs::read(d.join("v0/seal")).unwrap()).unwrap();
            doc[0].clone()
        }

        /// `<role>.reserved`: absent `media_B` is no extension; a present one is an
        /// integer at least `budget_B`; the run is this attempt's. A refusal
        /// precedes the journal and the gauge; a bound role carries its reservation.
        #[test]
        fn native_reservation_document(){
            let d=fresh();
            let r=Recorded{dir:d.clone(),run:RUN.into()};
            let base=json!({"role":"relay","run":RUN,"budget_B":SETUP,"bound_B":SETUP/2,"rows":10});
            let with=|k:&str,v:Value|{let mut x=base.clone();x[k]=v;x};
            for (name,doc,expected) in [
                ("absent media_B",base.clone(),Some(Native{budget:SETUP,media:SETUP})),
                ("media_B",with("media_B",json!(MEDIA)),Some(Native{budget:SETUP,media:MEDIA})),
                ("media_B below budget_B",with("media_B",json!(SETUP-1)),None),
                ("media_B not an integer",with("media_B",json!(MEDIA.to_string())),None),
                ("another run",with("run",json!("00000000000000a2")),None),
            ]{
                let _=fs::remove_file(d.join("relay.reserved"));
                put(&d,"relay.reserved",&doc);
                assert_eq!(r.native("relay").ok(),expected,"{name}");
            }
            let good=json!({"127.0.0.1:47802":"v0"});
            let d=fresh();
            put(&d,"relay.reserved",&with("media_B",json!(SETUP-1)));
            assert!(Wired::bind(&desc("relay","pressure.v1"),config(good.clone()),&d).is_err(),"media share below the setup budget");
            assert!(untouched(&d),"journal or gauge before a reservation refusal");
            let d=fresh();
            put(&d,"relay.reserved",&with("media_B",json!(MEDIA)));
            let mut w=Wired::bind(&desc("relay","pressure.v1"),config(good),&d).unwrap();
            assert_eq!(Stages::native(&w),Some(Native{budget:SETUP,media:MEDIA}),"bound reservation");
            w.finish(false).unwrap();
        }

        /// The writer enforces `budget_B` before the extension and `to_B` after
        /// it, on the encoded bytes: an overflow is a sticky sealed loss (Q14).
        /// The W2 hook extends only the size the launcher recorded as charged.
        #[test]
        fn writer_budget_then_extension(){
            const RESERVE:u64=1<<20;    // record.rs: seal reserve, then both shard ends per 65,536 rows
            let pad="p".repeat(1000);
            let row=|n:u64|{
                let len=serde_json::to_vec(&json!([n,n,"probe","v0",{"pad":pad}])).unwrap().len() as u64+1;
                (json!({"kind":"probe","at":n,"pad":pad}),len)
            };
            let fits=|n:u64,encoded:u64,len:u64,budget:u64|RESERVE+2*1792*n.div_ceil(65536)+encoded+len<=budget;
            // Fill up to `budget` without a loss; return the first row that does not fit.
            let fill=|sink:&Sink,j:&JournalOwner,n:&mut u64,encoded:&mut u64,budget:u64|loop{
                let (doc,len)=row(*n+1);
                if !fits(*n+1,*encoded,len,budget){return (doc,len);}
                sink(doc);
                *n+=1;*encoded+=len;
                assert!(!j.watermark().3 && j.watermark().2==*encoded,"row {n} within {budget} B refused");
            };
            // Before the extension: the first row past budget_B is lost, and the loss is sticky.
            let d=fresh();
            reserved(&d,"v0",Some(MEDIA));
            let mut charges=Recorded{dir:d.clone(),run:RUN.into()};
            let j=JournalOwner::open(&d.join("v0"),0xc1,"v0",SETUP,&mut charges).unwrap();
            let sink=j.sink();
            let (mut n,mut encoded)=(0,0);
            let (over,_)=fill(&sink,&j,&mut n,&mut encoded,SETUP);
            sink(over);
            assert!(j.watermark().3 && j.lost(),"row past budget_B admitted");
            sink(json!({"kind":"probe","at":1}));
            put(&d,"v0.extend",&extension("v0",MEDIA));
            assert!(j.extend(MEDIA,&mut charges).is_err(),"extension after a loss");
            drop(sink);
            assert!(j.seal(9,json!({}),"closed").is_err());
            let seal=sealed(&d);
            assert_eq!((seal["first_loss"][0].as_u64(),seal["first_loss"][3].as_str(),seal["lost"].as_u64(),seal["reserved_B"].as_u64(),
                seal["encoded_B"].as_u64()),(Some(n+1),Some("reservation"),Some(2),Some(SETUP),Some(encoded)),"sealed loss before the extension");
            // After the extension: accepted up to to_B, the first row past it is lost.
            let d=fresh();
            reserved(&d,"v0",Some(MEDIA));
            let mut charges=Recorded{dir:d.clone(),run:RUN.into()};
            let j=JournalOwner::open(&d.join("v0"),0xc1,"v0",SETUP,&mut charges).unwrap();
            let sink=j.sink();
            let (mut n,mut encoded)=(0,0);
            fill(&sink,&j,&mut n,&mut encoded,SETUP);
            assert!(j.extend(MEDIA,&mut charges).is_err(),"extension without the launcher's record");
            put(&d,"v0.extend",&extension("v0",MEDIA));
            assert!(j.extend(2*MEDIA,&mut charges).is_err(),"extension the launcher did not charge");
            j.extend(MEDIA,&mut charges).unwrap();
            let before=n;
            let (over,_)=fill(&sink,&j,&mut n,&mut encoded,MEDIA);
            assert!(n>before && encoded+RESERVE+2*1792>SETUP,"rows past budget_B after the extension");
            sink(over);
            assert!(j.watermark().3,"row past to_B admitted");
            drop(sink);
            assert!(j.seal(9,json!({}),"closed").is_err());
            let seal=sealed(&d);
            assert_eq!((seal["first_loss"][0].as_u64(),seal["first_loss"][3].as_str(),seal["reserved_B"].as_u64(),seal["encoded_B"].as_u64()),
                (Some(n+1),Some("reservation"),Some(MEDIA),Some(encoded)),"sealed loss after the extension");
            // The admitted bytes are the rows on disk, between the shard header and trailer.
            let shard=fs::read(d.join("v0/00000.i1")).unwrap();
            let lines:Vec<&[u8]>=shard.split_inclusive(|b|*b==b'\n').collect();
            assert_eq!(lines.len() as u64,n+2);
            assert_eq!(lines[1..lines.len()-1].iter().map(|l|l.len() as u64).sum::<u64>(),encoded,"encoded bytes on disk");
        }

        /// The launcher after `v0.ready`: with `extend`, write it under the held
        /// release lock and wait for the acknowledgement (missing: withhold), then
        /// publish; then t0 after the observation and past D after the end record.
        fn native_launcher(d:PathBuf,extend:Option<Value>)->std::thread::JoinHandle<()>{
            std::thread::spawn(move||{
                let until=std::time::Instant::now()+Duration::from_secs(10);
                let wait=|name:&str,limit:std::time::Instant|{while !d.join(name).exists() && std::time::Instant::now()<limit{std::thread::sleep(Duration::from_millis(1));} d.join(name).exists()};
                if !wait("v0.ready",until){return;}
                set(T0-1_200_000);
                let lock=fs::OpenOptions::new().create(true).append(true).open(d.join("release.lock")).unwrap();
                lock.lock().unwrap();
                // The commit's precheck under the lock: a role polling now meets a busy lock.
                std::thread::sleep(Duration::from_millis(100));
                let meta=json!({"run":RUN,"t0":T0,"manifest":"b".repeat(64),"version":VERSION});
                if let Some(body)=extend{
                    put(&d,"v0.extend",&body);
                    if !wait("v0.extended",std::time::Instant::now()+Duration::from_secs(3)){
                        let mut w=meta;w["at"]=json!(T0-1_000_000);
                        fs::write(d.join("withheld"),encode(&w).unwrap()).unwrap();
                        return;
                    }
                }
                set(T0-1_000_000);
                let mut doc=meta;
                doc["ready"]=json!({"v0":sha256(&fs::read(d.join("v0.ready")).unwrap())});
                doc["at"]=json!(T0-1_000_000);
                doc["quota"]=json!({});
                doc["id"]=json!(sha256(&encode(&doc).unwrap()));
                fs::write(d.join("release.staged"),encode(&doc).unwrap()).unwrap();
                release::decision::publish(&d,T0-1_000_000);
                drop(lock);
                if !wait("v0.observed",until){return;}
                set(T0);
                wait("v0.end",until);
                std::thread::sleep(Duration::from_millis(20));
                set(D+1);
            })
        }

        /// Through the glue with a real journal: the extension is applied to the
        /// writer and acknowledged before production; without `media_B` none is
        /// needed; a required one never applied stops production as a fault.
        #[test]
        fn extension_glue_sequence(){
            let _serial=SERIAL.lock().unwrap_or_else(|e|e.into_inner());
            for which in ["extended","absent_media","missing_extension"]{
                let d=fresh();
                set(T0-3_000_000);
                reserved(&d,"v0",(which!="absent_media").then_some(MEDIA));
                let log=Log::default();
                let mut w=Wired::reserved(Fake::new(&log),&d,"v0",clock,D).unwrap();
                let mut p=participant(&d);
                let l=native_launcher(d.clone(),(which=="extended").then(||extension("v0",MEDIA)));
                let r=run(&mut p,&mut w);
                l.join().unwrap();
                let produced=log.lock().unwrap().iter().any(|e|e=="produce");
                assert_eq!((r.is_ok(),produced),(which!="missing_extension",which!="missing_extension"),"{which}: {r:?}");
                let (generated,to)=match which{"extended"=>(7,MEDIA),"absent_media"=>(7,SETUP),_=>(0,SETUP)};
                let end=load(&d.join("v0.end"));
                assert_eq!((end["generated"].as_u64(),sealed(&d)["reserved_B"].as_u64()),(Some(generated),Some(to)),"{which}: production count and journal reservation");
                assert_eq!(d.join("v0.extended").exists(),which=="extended");
                assert!(!d.join("v0.closed").exists());
            }
        }
        #[test]
        fn w8_a01_sticky_before_gauge() {
            let d=fresh();
            reserved(&d,"v0",Some(SETUP));
            let mut w=Wired::reserved(Fake::new(&Log::default()),&d,"v0",clock,D).unwrap();
            let j=w.journal.as_ref().unwrap();
            (j.sink())(json!({"kind":"malformed"}));
            assert!(j.lost());
            let data=fs::read(d.join("decision.lock")).unwrap_or_default();
            let _=w.finish(false);
            assert!(!data.is_empty(),"local journal lost, publication still OPEN");
            assert_eq!(serde_json::from_slice::<Value>(&data).unwrap()["state"],"INHIBITED");
        }
        #[test]
        fn w8_a05_missing_peer() {
            let _guard=SERIAL.lock().unwrap();
            for withheld in [true,false] {
                let d=fresh();
                let mut w=Wired::offline(Fake::new(&Log::default()),&d,"v0",clock,D).unwrap();
                let p=participant(&d);
                set(T0-2_000_000);
                let q=d.clone();
                let other=std::thread::spawn(move||{
                    std::thread::sleep(Duration::from_millis(8));
                    if withheld{
                        put(&q,"withheld",&json!({"version":VERSION,"run":RUN,"manifest":"b".repeat(64),"t0":T0,"at":clock()}));
                    }else{set(T0-1_999_999);}
                });
                let (reason,_)=setup_wait(w.runtime().unwrap(),&p,std::future::pending::<()>()).unwrap_err();
                other.join().unwrap();
                assert_eq!(reason,Some(if withheld{"withheld"}else{"setup"}));
                w.finish(false).unwrap();
                p.close_generator(reason.unwrap()).unwrap();
                assert_eq!(load(&d.join("v0.closed"))["generated"],0);
                assert_eq!(sealed(&d)["lost"],0);
            }
            let src=include_str!("main.rs").split("impl Owner for Role{").nth(1).unwrap().split("fn arm(").next().unwrap();
            assert!(!src.contains("runtime.block_on("),"setup waits unconditionally for missing peer");
        }
        #[test]
        fn w8_a16_gauge_failure(){
            let d=fresh();
            let mut w=Wired::offline(Fake::new(&Log::default()),&d,"v0",clock,D).unwrap();
            w.gauge.stop.store(true,SeqCst);
            w.gauge.thread.take().unwrap().join().unwrap();
            w.gauge.thread=Some(std::thread::spawn(||panic!("gauge failed")));
            assert!(w.finish(false).is_err(),"worker panic accepted as clean join");
        }
        #[test]
        fn w8_a16_runtime_stall() {
            let d=fresh();
            let mut w=Wired::offline(Fake::new(&Log::default()),&d,"v0",clock,D).unwrap();
            let (tx,rx)=std::sync::mpsc::channel();
            let done=Arc::new(std::sync::atomic::AtomicBool::new(false));
            let flag=done.clone();
            w.runtime().unwrap().spawn_blocking(move||{
                tx.send(()).unwrap();
                std::thread::sleep(Duration::from_millis(850));
                flag.store(true,SeqCst);
            });
            rx.recv().unwrap();
            let r=w.finish(false);
            assert!(done.load(SeqCst) && r.is_err(),"require actual join and failure on timeout");
        }
        #[test]
        fn w8_b02_failed_completion(){
            let _guard=SERIAL.lock().unwrap();
            set(T0-2_000_000);
            let d=fresh();
            let mut w=Wired::offline(Fake::new(&Log::default()),&d,"v0",clock,D).unwrap();
            (w.journal.as_ref().unwrap().sink())(json!({"kind":"bad"}));
            assert!(w.finish(false).is_err());
            let file=d.join("v0/seal");
            let bytes=fs::read(file).unwrap();
            let seal:Value=serde_json::from_slice(&bytes).unwrap();
            assert_eq!(seal[0]["status"],"failed");
            assert!(!d.join("v0.closed").exists());
            assert!(d.join("v0.completion").exists(),"durable failure digest discarded");
            assert_eq!(load(&d.join("v0.completion"))["seal_sha256"],sha256(&bytes));
            release::golden("failed.seal",&bytes);
            release::golden("failed.completion",&fs::read(d.join("v0.completion")).unwrap());
        }
        #[test]
        fn w8_b02_completion() {
            let _guard=SERIAL.lock().unwrap();
            set(T0-1_150_000);
            let d=fresh();
            reserved(&d,"v0",Some(MEDIA));
            let mut w=Wired::reserved(Fake::new(&Log::default()),&d,"v0",clock,D).unwrap();
            put(&d,"v0.extend",&extension("v0",MEDIA));
            w.extend(MEDIA).unwrap();
            w.finish(false).unwrap();
            assert!(d.join("v0.completion").exists(),"native seal digest discarded");
            release::golden("v0.completion",&fs::read(d.join("v0.completion")).unwrap());
            release::golden("v0.seal",&fs::read(d.join("v0/seal")).unwrap());
            let c=load(&d.join("v0.completion"));
            assert_eq!(c["seal_sha256"],sha256(&fs::read(d.join("v0/seal")).unwrap()));
            assert_eq!(c["reserved_B"],MEDIA);
            assert_eq!(c["encoded_B"],sealed(&d)["encoded_B"]);
        }
        fn load(p:&Path)->Value{serde_json::from_slice(&fs::read(p).unwrap()).unwrap()}
        include!("glue_checks.rs");
        include!("late_prepare.rs");
    }
}
