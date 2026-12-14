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
mod media;
mod network;

fn checked<T>(r:i1::Result<T>)->Result<T>{r.map_err(|e|anyhow!(e))}
async fn until(target:u64){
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
                    leases.push(sub.subscribe_open_with_params(writer,params).await?);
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
                        let res=l.drain_reports(r,t,n,None).await;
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
    async fn run(mut self,mut endpoint:quic::Endpoint,masks:Option<Vec<u16>>,socket:&Socket)->Result<(Fence,Result<()>)>{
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
        armed(p,&self.observer.sink,&fs::read_to_string("go")?,now())?;
        work.produce(p,&self.table,self.core.as_ref(),&self.observer.sink).await?;
        until(p.drain()+1).await;
        let d=socket.snapshot();
        let mut status=Ok(());
        if let Some(core)=&self.core {retain(&mut status,checked(core.lock().unwrap().finish()));}
        for s in &mut self.sessions{
            let io=(&mut s.io).await.context("IO task").and_then(|r|r.context("IO branch"));
            retain(&mut status,io);
            retain(&mut status,s.sub.i1_fence().map_err(Into::into));
        }
        retain(&mut status,checked(self.owner.shutdown(p.drain()+1_700_000).await));
        for s in &mut self.sessions {
            for alias in s.aliases(){
                retain(&mut status,s.sub.i1_retire(alias).map_err(Into::into));
            }
            s.leases.clear();
            retain(&mut status,s.link.join_observers().await.map_err(Into::into));
            retain(&mut status,s.link.receiver_inventory().map_err(Into::into));
        }
        if let Some(core)=&self.core {retain(&mut status,media::audit(core));}
        // Let the peer finish D and its final control reads before closing.
        until(p.drain()+400_000).await;
        if p.role!="relay"{
            for s in &self.sessions {raw::Connection::close(s.link.native()?,0u32.into(),b"end");}
        }
        until(p.drain()+800_000).await;
        for s in &self.sessions {
            let native=s.link.native()?;
            if native.close_reason().is_none(){raw::Connection::close(native,0u32.into(),b"end");}
            retain(&mut status,s.link.sample(now(),true).map_err(Into::into));
            s.link.event(json!({"kind":"connection_end","closed":native.close_reason().is_some()}));
        }
        Ok((d,status))
    }
}

fn main()->Result<()>{
    let start=now();
    let args:Vec<_>=std::env::args().collect();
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
        let d=runtime.block_on(process.run(endpoint,masks,&socket));
        drop(runtime);
        let (cut,mut status)=d?;
        retain(&mut status,network::settle(&socket,cut,role,&sink,deadline,Path::new(".")));
        status
    })();
    drop(sink);
    let ok=result.is_ok();
    if let Err(ref e)=result{eprintln!("{role}: {e:#}");}
    let seal=checked(journal.seal(now(),json!({"readers":u8::from(!ok),"validations":u8::from(!ok),
        "aliases":u8::from(!ok)}),if ok{"closed"}else{"failed"}))?;
    ensure!(seal["lost"]==0,"journal lost events: {}",seal["first_loss"]);
    result
}
