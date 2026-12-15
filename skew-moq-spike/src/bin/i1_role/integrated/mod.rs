//! I2 role owners. The I1 command never selects this path. W8 supplies
//! reviewed descriptors, peer roster, interlock, clock and release.
use super::*;
use moq_transport::{
    i1::{dispatch as d, record::I2Journal},
    serve::{SubgroupWriter,TrackReader,TrackReaderMode},
    session::{PublishedNamespace,Publisher,SessionError,wiring::sub::{self,Start,Signal}},
};
use std::sync::atomic::{AtomicBool,AtomicU64,Ordering};
use std::os::unix::net::UnixDatagram;
use std::future::Future;
use bytes::Bytes;
use controller::{ViewerWire,Viewer,Setup,Barrier,TickDriver};
mod data;
mod coverage;
#[cfg(test)] mod tests;

/// There is deliberately no constructor or grant in the common packages.
pub use crate::release::Grant as Release;
pub trait Reservations {
    fn reserve_native(&mut self,role:&str,bytes:u64)->Result<()>;
    fn extend_native(&mut self,role:&str,bytes:u64)->Result<()>;
}
pub struct JournalOwner {
    trip:Option<Arc<crate::release::decision::Trip>>,
    journal:I2Journal<I1Hash>,role:&'static str,lost:Arc<AtomicBool>,
}
impl JournalOwner {
    pub fn open(root:&Path,run:u64,role:&'static str,budget:u64,charges:&mut impl Reservations)->Result<Self>{
        Self::create(root,run,role,budget,charges,None)
    }
    pub fn bound(root:&Path,run:u64,role:&'static str,budget:u64,charges:&mut impl Reservations,clock:fn()->u64)->Result<Self>{
        use crate::release::decision::{Decision,Trip};
        let gate=Decision::open(root.parent().context("attempt")?,&format!("{run:016x}"))?;
        gate.healthy(false)?;
        Self::create(root,run,role,budget,charges,Some(Arc::new(Trip::new(gate,role,clock))))
    }
    fn create(root:&Path,run:u64,role:&'static str,budget:u64,charges:&mut impl Reservations,
        trip:Option<Arc<crate::release::decision::Trip>>)->Result<Self>{
        charges.reserve_native(role,budget)?;
        let decision=trip.clone();
        let lost=Arc::new(AtomicBool::new(false));
        let stop=lost.clone();
        let journal=checked(I2Journal::<I1Hash>::start_i2(root,run,role,budget,Arc::new(move||{
            if let Some(t)=&decision{t.trigger();}
            stop.store(true,Ordering::Release);
        })))?;
        Ok(Self{journal,role,lost,trip})
    }
    pub fn extend(&self,new_budget:u64,charges:&mut impl Reservations)->Result<()>{
        charges.extend_native(self.role,new_budget)?;
        checked(self.journal.extend_i2(new_budget))
    }
    pub fn sink(&self)->Sink{self.journal.sink()}
    pub fn trip(&self){if let Some(t)=&self.trip{t.trigger();}}
    pub fn lost(&self)->bool{self.lost.load(Ordering::Acquire)||self.trip.as_ref().is_some_and(|t|t.failed())}
    pub fn watermark(&self)->(usize,usize,u64,bool){self.journal.watermark()}
    pub fn seal(self,through:u64,balances:Value,status:&str)->Result<Value>{
        self.seal_with(through,balances,status,|_|{})
    }
    pub fn seal_with(self,through:u64,balances:Value,status:&str,retained:impl FnOnce(&Value))->Result<Value>{
        let watermark=self.journal.watermark();
        let ok=!watermark.3 && !self.lost();
        let seal=checked(self.journal.seal_with(through,balances,if ok{status}else{"failed"},retained))?;
        ensure!(ok && seal["lost"]==0 && seal["status"]==status &&
            seal["bytes_high"]==watermark.0 && seal["high"]==watermark.1 &&
            seal["encoded_B"]==watermark.2,"unsettled native journal");
        Ok(seal)
    }
}

struct Capture {
    clock:fn()->u64,role:String,emit:Sink,records:Mutex<u64>,order:AtomicU64,made:Arc<Made>,
}
impl d::Capture for Capture{
    fn now(&self)->u64{(self.clock)()}
    // Reserve consecutive suborders for one serialized transition. Even
    // cancellation of every visual lease needs < 2*11816 + 2*160 rows.
    fn ordered(&self,_:u64)->(u64,u64){
        let _guard=self.records.lock().unwrap();
        (self.now(),self.order.fetch_add(65536,Ordering::Relaxed)+1)
    }
    fn trigger_sequence(&self,anchor:u64)->u64{anchor+1}
    fn record(&self,at:u64,mut row:Value)->d::Ref{
        // W2 has its own dense sequence so native observer batches can interleave
        // without renumbering CommitRef dictionaries or changing their hashes.
        let mut n=self.records.lock().unwrap();
        *n+=1;
        row["at"]=json!(at);
        row["dispatch_seq"]=json!(*n);
        self.made.note(&row,at);(self.emit)(row);
        d::Ref{role:self.role.clone(),seq:*n}
    }
    fn sha256(&self,data:&[u8])->String{format!("{:x}",Sha256::digest(data))}
}

struct Controls {
    link:Arc<Link>,sub:Subscriber,prebind:sub::Change,
}
impl ViewerWire for Controls {
    fn decision_link(&self)->Option<Arc<Link>>{Some(self.link.clone())}
    fn names(&self)->d::Names{self.link.sub_names().expect("SUB viewer only")}
    fn controls(&mut self,intent:&d::Intent,next:&mut dyn FnMut()->i1::Result<d::Order>)->i1::Result<()>{
        let i=intent.version["picture"].as_u64().ok_or("decision index")? as usize;
        let change;
        let actual=if i==0{&self.prebind}else{
            change=self.sub.sub_decision(i,intent.occupied,intent.mask).map_err(|_|"SUB enqueue")?;
            &change
        };
        if intent.desired.as_ref()!=Some(&actual.desired){return Err("desired name divergence")}
        if i!=0{
            let mut expected=Vec::new();
            for action in &intent.changes{
                next()?;
                expected.push(match *action{d::Change::Remove{request,..}=>(0,request),d::Change::Add(t)=>(t,0)});
            }
            let wire=actual.removed.iter().map(|&id|(0,id)).chain(actual.added.iter().map(|&(t,_)|(t,0)));
            if wire.ne(expected){return Err("subscription delta divergence")}
        }
        self.link.i2_ordered(|order|{
            self.link.event(json!({"kind":"i2_decision","version":intent.version,"order":order,
                "removed":actual.removed,"added":actual.added}));
            Ok(())
        }).map_err(|_|"decision witness")?;
        Ok(())
    }
    fn meter(&mut self,publish:u64,j:usize,length:usize)->i1::Result<()>{
        if publish!=self.link.report_alias() || length!=32 || j>=420{return Err("PUBLISH route")}
        Ok(())
    }
    fn enqueue(&mut self,id:u64,j:usize,bytes:&Bytes,fifo:&mut SubgroupWriter)->Option<i1::Result<d::Order>>{
        Some((||{
            self.meter(id,j,bytes.len())?;
            let report=Report{run:self.link.observer.run,viewer:self.link.viewer.ok_or("viewer")?,j,
                mask:u16::from_le_bytes(bytes[2..4].try_into().unwrap()),
                sample_us:u64::from_le_bytes(bytes[16..24].try_into().unwrap()),
                generation_us:u64::from_le_bytes(bytes[24..32].try_into().unwrap()),read_us:0};
            if report.encode()!=bytes[..]{return Err("FIFO identity")}
            let mut committed=None;
            self.link.i2_report(fifo,report,|o|committed=Some(d::Order{
                at_us:o.at_us,seq:o.seq,domain:"viewer"})).map_err(|_|"PUBLISH FIFO")?;
            committed.ok_or("uncommitted FIFO")
        })())
    }
}
type Gate=Arc<Mutex<d::Relay>>;
type Output=Arc<Mutex<Tracks>>;
type Monitor=(tokio::sync::oneshot::Sender<u64>,JoinHandle<std::result::Result<(),SessionError>>);
struct Leg {
    link:Arc<Link>,sub:Subscriber,io:JoinHandle<std::result::Result<(),SessionError>>,
    leases:Vec<Subscribe>, monitor:Monitor,dynamic:bool,
}
pub struct Role {
    prefix:Option<Arc<Mutex<coverage::Prefix>>>,
    plan:Arc<d::Plan>,start:Option<Start>,role:&'static str,observer:Arc<Observer>,
    sink:d::Sink,owner:Owner,legs:Vec<Leg>,permits:Vec<sub::TaskPermit>,made:Arc<Made>,
    hub:Option<Arc<Mutex<d::Fanout>>>,outputs:Arc<Mutex<BTreeMap<u8,Output>>>,
    source:Option<Output>, state:Option<Arc<Mutex<Viewer<Controls>>>>,
    namespace:Option<PublishNamespace>,incoming:Option<PublishedNamespace>,
    barrier:Option<Arc<Barrier>>,
    children:media::Children,
}
impl Role {
    /// Consume W1's verified, detached projection. The publisher and fast
    /// viewers never need the relay policy or the private reporter sequence.
    pub fn prepare(config:&Value,slot:String,role:&'static str,start:Option<Start>,sink:Sink,
        clock:fn()->u64,barrier:Option<UnixDatagram>)->Result<Self>{
        use d::{Fixture::*,Arm};
        ensure!(config["schema"]=="mv.i2.1" && config["role"]==role && config["clock"]=="CLOCK_MONOTONIC"
            && config.get("report_masks").is_none(),"detached role");
        let fixture=match config["kind"].as_str(){
            Some("comparison.v1")=>Comparison,Some("concurrent.v1")=>Concurrent,
            Some("lifecycle-A.v1")=>LifeA,Some("lifecycle-B.v1")=>LifeB,Some("pressure.v1")=>Pressure,
            _=>anyhow::bail!("media fixture")
        };
        let run=u64::from_str_radix(config["run"].as_str().context("run")?,16)?;
        let arm=if fixture==Pressure{None}else if role=="relay"{Some(serde_json::from_value(config["policy"].clone())?)}
            else if config["dynamic"]==true{Some(Arm::Sub)}
            else if matches!(fixture,LifeA|LifeB){Some(Arm::L1)}
            else{Some(Arm::Full)}; // no selector executes on these public-only ports
        let frames:Vec<[[usize;2];16]>=if fixture==Pressure{vec![]}else{serde_json::from_value(config["rows"].clone())?};
        let plan=checked(d::Plan::new(run,config["t0_us"].as_u64().context("epoch")?,slot,fixture,arm,
            &frames,config["phase"].as_u64().unwrap_or(0) as usize))?;
        ensure!(config["pictures"]==plan.count() && config["transport"]["max_request_id"]==plan.limit()
            && (arm==Some(Arm::Sub))==start.is_some(),"projection mismatch");
        if role!="relay"{
            if let Some(v)=viewer(role)?{ensure!(config["report_id"]==checked(plan.setup(v))?.1,"report request");}
            else{ensure!(fixture!=Pressure,"pressure source");}
        }
        let prefix=(role=="relay" && matches!(arm,Some(Arm::Relay|Arm::Fresh))).then(||Arc::new(Mutex::new(coverage::Prefix::default())));
        let sink=match &prefix{Some(p)=>coverage::Prefix::wrap(p.clone(),plan.t0,sink),None=>sink};
        let observer=Observer::new(run,clock,sink.clone());
        let made=Arc::<Made>::default();let capture:d::Sink=Arc::new(Capture{clock,role:role.into(),emit:sink.clone(),records:0.into(),order:0.into(),made:made.clone()});
        let hub=if role=="relay" && fixture!=Pressure{
            Some(Arc::new(Mutex::new(checked(d::Fanout::new(plan.clone(),capture.clone()))?)))
        }else{None};
        ensure!(barrier.is_some()==(fixture==LifeB && matches!(role,"shared"|"relay")),"B channel");
        let barrier=barrier.map(|s|Barrier::new(plan.clone(),capture.clone(),s).map(Arc::new)).transpose()?;
        Ok(Self{prefix,plan,start,role,observer,sink:capture,owner:Owner::new(sink,clock),hub,made,
            legs:vec![],permits:vec![],outputs:Default::default(),source:None,state:None,barrier,
            namespace:None,incoming:None,children:Default::default()})
    }

    fn spawn<E:std::fmt::Display+Send+'static>(&mut self,l:&Arc<Link>,name:&'static str,
        task:impl Future<Output=std::result::Result<(),E>>+Send+'static)->Result<()>{
        let permit=l.task_permit(name)?;
        checked(self.owner.spawn(name,task))?;
        self.permits.push(permit);
        Ok(())
    }

    pub async fn connect(&mut self,native:quinn::Session,v:Option<u8>)->Result<()>{
        let setup=Setup::for_peer(&self.plan,v)?;
        let port=if setup.proxy{47805}else if self.role=="relay"{v.map_or(47801,|id|47802+u16::from(id))}else{47800};
        self.paired(native,v,(Ipv4Addr::LOCALHOST,port).into()).await
    }

    async fn paired(&mut self,native:quinn::Session,v:Option<u8>,peer:SocketAddr)->Result<()>{
        ensure!(!self.legs.iter().any(|s|s.link.viewer==v),"repeated connection");
        let relay=self.role=="relay";
        ensure!(native.remote_address()==peer && (relay || viewer(self.role)?==v),"unplanned peer");
        ensure!(self.hub.is_none() || v.is_none() || self.legs.first().is_some_and(|s|
            s.link.viewer.is_none() && s.leases.len()==33),"upstream first");
        let setup=Setup::for_peer(&self.plan,v)?;
        let l=self.observer.link(relay,v,peer,self.plan.drain())?;
        l.prepare_i2(&self.plan,self.start)?;
        l.share_dispatch_order(self.sink.clone())?;
        if relay && matches!(v,None|Some(1)){
            if let Some(b)=self.barrier.clone(){
                let weak=Arc::downgrade(&l);
                let tier=checked(self.plan.row(3))?.layers(3).next().context("B tier")?;
                l.lifecycle_b(tier,Arc::new(move|key,signal|{
                    if let Some(l)=weak.upgrade(){
                        let result=match signal{
                            Signal::Visible=>b.signal(key,None),
                            Signal::Partial=>l.partial_bytes().context("partial").and_then(|n|b.signal(key,Some(n))),
                            Signal::OpenBeforePrefix=>Ok(())
                        };
                        if result.is_err(){l.revoke("barrier");}
                    }
                }))?;
            }
        }
        let (io,mut publisher,mut sub)=l.establish(native).await?;
        // Separate from the IO meter. This task survives the IO joins.
        self.permits.push(l.task_permit("monitor")?);
        self.permits.push(l.task_permit("session")?);
        let monitor=l.start_i2_monitor(l.now())?;
        let dynamic=setup.publish==Some(18);
        self.legs.push(Leg{link:l.clone(),sub:sub.clone(),io:tokio::spawn(io.run()),leases:vec![],monitor,dynamic});
        if relay==v.is_none(){
            self.subscribe(l.clone(),&mut sub,&mut publisher,&setup).await?;
        }else{
            self.serve(l.clone(),&mut sub,&mut publisher,&setup).await?;
        }
        let public=if dynamic{setup.media.iter().skip(1).map(|x|x.1).collect()}else{vec![]};
        // Responder can return from enqueue before the writer records encoded.
        l.await_i2_readback(&public).await?;
        Ok(())
    }

    pub fn arm_interlock(&self,dir:&Path,generation:u64)->Result<()>{
        let expected=if self.role=="relay" && self.hub.is_some(){4}else{1};
        ensure!(self.legs.len()==expected && self.legs.iter().all(|s|s.link.live()&&!s.io.is_finished()),"setup inventory");
        for s in &self.legs{s.link.arm_release_i2(dir,generation)?;}
        Ok(())
    }

    async fn subscribe(&mut self,l:Arc<Link>,sub:&mut Subscriber,publisher:&mut Publisher,setup:&Setup)->Result<()>{
        if l.relay{
            let mut ns=sub.published_namespace().await.context("missing namespace")?;
            ensure!(ns.request_id==0 && ns.namespace==wire::i2_namespace(self.plan.run,false),"source namespace");
            ns.ok()?;
            self.incoming=Some(ns);
        }
        for &(id,tier) in &setup.media{
            if setup.publish==Some(18) && tier!=0{continue}
            let (tx,rx)=Track::new(l.namespace(false),wire::media_name(tier)).produce();
            let lease=sub.subscribe_open(tx).await?;
            ensure!(lease.id==id,"lease");
            l.event(json!({"kind":"lease","id":id,"add":true}));
            self.legs.last_mut().unwrap().leases.push(lease);
            if let Some(hub)=&self.hub{
                if tier==0{
                    // TickDriver keeps three ordered consumers through finish.
                    for _ in 0..3{self.permits.push(l.task_permit("anchor")?);}
                }
                let driver=(tier==0).then(||TickDriver::new(&hub.lock().unwrap()));
                let upload=data::upload(l.clone(),rx,hub.clone(),driver,self.outputs.clone(),self.sink.clone(),tier);
                if tier==0 && self.prefix.is_some(){
                    let input=l.clone();
                    l.event(json!({"kind":"AnchorReader","active":true}));
                    self.spawn(&l,"upload",async move{
                        let result=upload.await;
                        input.event(json!({"kind":"AnchorReader","active":false}));
                        result
                    })?;
                }else{self.spawn(&l,"upload",upload)?;}
            }else{
                self.spawn(&l,"attest",fanout::attest(l.clone(),rx,Arc::new(self.plan.table().clone()),
                    self.plan.t0,self.plan.count()))?;
            }
        }
        if let Some(v)=l.viewer{
            let prebind=if setup.publish==Some(18){
                let change=sub.sub_decision(0,checked(self.plan.row(0))?.occupied,None)?;
                ensure!(change.added.iter().map(|&(t,id)|(id,t)).eq(setup.media.iter().skip(1).copied()),"prebind");
                l.sub_setup_ready().await?;
                change
            }else{sub::Change{desired:vec![],added:vec![],removed:vec![]}};
            let (writer,reader)=Track::new(l.namespace(true),format!("view.v{v}")).produce();
            let published=l.publish_reports(publisher,reader).await?;
            ensure!(Some(published.id)==setup.publish,"PUBLISH");
            l.bind_i2_report(published.id,published.id,published.id+1)?;
            let mut groups=writer.subgroups()?;
            let state=Arc::new(Mutex::new(Viewer{local:checked(d::Local::new(self.plan.clone(),v,self.sink.clone()))?,
                wire:Controls{link:l.clone(),sub:sub.clone(),prebind},fifo:groups.append(0)?}));
            self.state=Some(state.clone());
            let weak=Arc::downgrade(&state);
            self.spawn(&l,"PUBLISH",async move{
                let result=published.serve().await;
                if result.is_err(){
                    if let Some(state)=weak.upgrade(){
                        // A stream error alone does not identify a particular report.
                        state.lock().unwrap().local.terminal();
                    }
                }
                result
            })?;
        }
        Ok(())
    }

    async fn serve(&mut self,l:Arc<Link>,sub:&mut Subscriber,publisher:&mut Publisher,setup:&Setup)->Result<()>{
        let mut tracks=checked(Tracks::i2(self.plan.run))?;
        checked(tracks.attach_output(l.clone()))?;
        let gate=if let Some(v)=l.viewer{
            if let Some(h)=&self.hub{
                let gate=checked(h.lock().unwrap().viewer(v))?;
                if setup.publish==Some(18){
                    checked(gate.lock().unwrap().attach_sub(&l))?;
                    self.legs.iter().find(|x|x.link.viewer.is_none()).context("upload first")?
                        .link.attach_sub_publication(&l)?;
                }else{l.attach_i2_gate(gate.clone())?;}
                Some(gate)
            }else{Some(Arc::new(Mutex::new(checked(d::Relay::new(self.plan.clone(),v,self.sink.clone()))?)))}
        }else{
            let ns=publisher.publish_namespace_open(l.namespace(false))?;
            ns.ok().await?;
            self.namespace=Some(ns);
            None
        };
        for (tier,reader) in std::mem::take(&mut tracks.readers).into_iter().enumerate(){
            if setup.publish==Some(18) && tier!=0{continue}
            let mut h=match &self.namespace{
                Some(ns)=>ns.subscribed().await?,
                None=>publisher.subscribed().await,
            }.context("early end")?;
            let id=h.info.id;
            ensure!(setup.media[tier]==(id,tier as u8),"request order");
            h.accept(&reader).await?;
            if tier>0 && self.hub.is_some(){
                // A relay cannot learn the client's process-local Session ID.
                // Pair this local binding with the peer readback in normalization.
                checked(gate.as_ref().unwrap().lock().unwrap().install(|order|{
                    l.event(json!({"kind":"PersistentInstall","id":id,"order":order}));
                    let install=d::Ref{role:"persistent".into(),seq:id+1};
                    Ok(d::Binding{tier:tier as u8,request:id,alias:id,incarnation:id+1,
                        client_session:l.session,relay_session:l.session,lower:(0,0),install})
                }))?;
            }
            self.spawn(&l,"serve",h.serve_accepted(reader))?;
        }
        let tracks=Arc::new(Mutex::new(tracks));
        if let Some(g)=gate{
            let (handle,reader)=l.accept_reports(sub.publish_received().await.context("PUBLISH")?)?;
            if self.hub.is_some(){
                self.outputs.lock().unwrap().insert(l.viewer.unwrap(),tracks.clone());
                if setup.publish!=Some(18){
                    self.spawn(&l,"pump",data::pump(g.clone(),tracks.clone()))?;
                }
            }else{self.source=Some(tracks);}
            let (link,sink)=(l.clone(),self.sink.clone());
            self.spawn(&l,"reports",async move{
                let result=data::reports(link,reader,g,sink).await;
                drop(handle);
                result
            })?;
        }else{self.source=Some(tracks);}
        Ok(())
    }

    pub async fn produce(&mut self,_release:&Release,masks:Option<Vec<u16>>,
        covered:impl Fn(u8,usize)->Option<u64>+Send+Sync+'static)->Result<()>{
        self.production(masks,covered).await
    }
    async fn production(&mut self,masks:Option<Vec<u16>>,
        covered:impl Fn(u8,usize)->Option<u64>+Send+Sync+'static)->Result<()>{
        let result=media::CHILDREN.scope(self.children.clone(),self.run_producers(masks,covered)).await;
        self.schedule_close(result.is_ok());
        result
    }

    fn schedule_close(&self,ok:bool){
        // The loop return is independent of both the last Generation and
        // the later transport shutdown. W5 checks each scheduled index.
        let horizon=self.plan.due(self.plan.count());
        let mut indices=self.made.indices.lock().unwrap().clone();
        let scopes:&[&str]=if self.hub.is_some(){&[]}
            else if self.role.starts_with('v'){&["report"]}else{&["picture","tick"]};
        for name in scopes{indices.entry(name.to_string()).or_insert(Some(0));}
        self.sink.record(self.sink.now(),json!({"kind":"ScheduleClose","version":"mv.i2.schedule.1",
            "slot_id":self.plan.slot,"t0_us":self.plan.t0,"horizon_us":horizon,"indices":indices,
            "reason":if ok{"returned"}else{"error"}}));
    }
    async fn run_producers(&mut self,masks:Option<Vec<u16>>,
        covered:impl Fn(u8,usize)->Option<u64>+Send+Sync+'static)->Result<()>{
        // One spawned generator per source/viewer, or one relay clock
        // per downstream leg. The other generator runs inline.
        for leg in &self.legs{
            if self.hub.is_none() || leg.link.viewer.is_some(){
                let name=if self.hub.is_some(){"relay_clock"}else{"generator"};
                leg.link.event(json!({"kind":"production_start","owner":name}));
                self.permits.push(leg.link.task_permit(name)?);
            }
        }
        let p=self.plan.clone();
        if let Some(state)=&self.state{
            let result=controller::viewer(p.clone(),viewer(self.role)?.context("viewer")?,state.clone(),masks.context("reporter")?).await;
            until(p.due(p.count())+450_000).await;
            self.state.take();
            result
        }else if let Some(hub)=&self.hub{
            controller::relay_roles(p,hub,covered).await
        }else{
            let b=self.barrier.take().map(|b|Arc::try_unwrap(b).map_err(|_|anyhow!("shared barrier"))).transpose()?;
            controller::source(p,self.sink.clone(),self.source.clone().context("producer")?,b).await
        }
    }

    pub fn weak_links(&self)->Vec<std::sync::Weak<Link>>{
        self.legs.iter().map(|s|Arc::downgrade(&s.link)).collect()
    }

    pub async fn cancel_setup(mut self)->Result<()>{
        // Nothing was released. Abort the partial setup tree, then wait for
        // the IO and monitor handles which are outside the task owner.
        let mut result=Ok(());
        for s in &self.legs {
            s.io.abort();
            s.monitor.1.abort();
        }
        retain(&mut result,checked(self.owner.cancel_setup().await));
        for s in self.legs{
            for lease in s.leases{
                s.link.event(json!({"kind":"lease","id":lease.id,"add":false}));
                drop(lease);
            }
            for joined in [s.io.await,s.monitor.1.await]{
                if let Err(e)=joined{if !e.is_cancelled(){retain(&mut result,Err(e.into()));}}
            }
        }
        self.permits.clear();
        result
    }

    pub async fn finish(mut self,close_after:impl Future<Output=()>)->Result<()>{
        let d=self.plan.drain();
        ensure!(self.sink.now()>d,"early shutdown");
        let mut status=Ok(());
        let children=std::mem::take(&mut *self.children.lock().unwrap());
        for child in children{
            let _=child.await;
            retain(&mut status,Err(anyhow!("cancelled generator")));
        }
        self.state.take();
        self.namespace.take();
        self.incoming.take();
        for out in self.outputs.lock().unwrap().values(){out.lock().unwrap().finish();}
        if let Some(out)=self.source.take(){out.lock().unwrap().finish();}
        for leg in &mut self.legs{
            let l=&leg.link;
            retain(&mut status,l.close_i2_inputs().map_err(Into::into));
            if leg.dynamic{
                if l.relay{retain(&mut status,l.sub_stop("terminal").map_err(Into::into));}
                else{retain(&mut status,leg.sub.sub_teardown().map(drop).map_err(Into::into));}
            }
            if let (Some(h),Some(v))=(&self.hub,l.viewer){
                let gate=h.lock().unwrap().viewer(v).unwrap();
                retain(&mut status,checked(gate.lock().unwrap().disconnect()).map(drop));
            }
            let wait=Duration::from_micros((d+1_000_000).saturating_sub(l.now()));
            retain(&mut status,tokio::time::timeout(wait,l.readers_done()).await.context("reader drain"));
            retain(&mut status,leg.sub.i1_fence().map_err(Into::into));
        }
        retain(&mut status,checked(self.owner.shutdown(d+1_700_000).await));
        for leg in &mut self.legs{
            if leg.dynamic && !leg.link.relay{
                retain(&mut status,leg.sub.sub_retire().map(drop).map_err(Into::into));
            }
            leg.link.owners_done();
        }
        let mut closing=Vec::new();
        for mut leg in self.legs{
            let l=leg.link;
            let budget=Duration::from_micros((d+2_000_000).saturating_sub(l.now()));
            match tokio::time::timeout(budget,&mut leg.io).await{
                Ok(r)=>retain(&mut status,r.context("IO join").and_then(|x|x.context("session"))),
                Err(_)=>{leg.io.abort();let _=leg.io.await;retain(&mut status,Err(anyhow!("IO timeout")));}
            }
            let mut ids=leg.leases.iter().map(|s|s.id).collect::<Vec<_>>();
            if l.relay && l.viewer.is_some(){ids.push(l.report_alias());}
            for id in ids{retain(&mut status,leg.sub.i1_retire(id).map_err(Into::into));}
            for lease in leg.leases{l.event(json!({"kind":"lease","add":false,"id":lease.id}));drop(lease);}
            // Session::run normally joins these. A cancelled IO task may
            // leave observers for the role to collect.
            if l.has_observers(){retain(&mut status,l.join_observers().await.map_err(Into::into));}
            retain(&mut status,l.receiver_inventory().map_err(Into::into));
            closing.push((l,leg.monitor));
        }
        close_after.await;
        for (l,monitor) in closing{
            if let Ok(s)=l.native(){
                if s.close_reason().is_none(){raw::Connection::close(s,0u32.into(),b"end");}
                let at=l.now();
                l.event(json!({"kind":"connection_end","closed":s.close_reason().is_some(),"terminal":at}));
                retain(&mut status,monitor.0.send(at).map_err(|_|anyhow!("monitor stopped")));
            }else{drop(monitor.0);retain(&mut status,Err(anyhow!("no native")));}
            retain(&mut status,monitor.1.await.context("monitor join").and_then(|r|r.context("monitor")));
        }
        self.permits.clear();
        status
    }
}

/// Socket ownership outlives the runtime, including unsuccessful attempts.
pub struct Endpoint {
    socket:Arc<Socket>,sink:Sink,role:String,expected:usize,
}
impl Endpoint{
    pub fn open(config:&Value,fd:&str,cert:&Path,sink:Sink)->Result<(Self,quic::Endpoint)>{
        let mut doc=config.clone();
        if doc["profile"].is_null(){doc["profile"]=json!("direct");}
        let p:Plan=serde_json::from_value(doc)?;
        let (endpoint,socket)=network::endpoint_i2(&p,fd,cert,&sink)?;
        Ok((Self{socket,sink,role:p.role,expected:p.peers.len().max(1)},endpoint))
    }
    pub fn cancelled(self,sessions:usize,sink:&Sink)->Result<()>{
        network::after_runtime(sessions,sink)?;
        ensure!(Arc::strong_count(&self.socket)==1,"live setup socket");
        let f=self.socket.cutoff()?;
        network::record(&f,"final",sink);
        ensure!(f.stopped && !f.overflow && f.errors==0 && f.truncated==0 &&
            f.drops==self.socket.start().drops,"setup socket loss");
        Ok(())
    }
    pub fn cut(&self)->Fence{self.socket.snapshot()}
    pub fn after_runtime(self,cut:Fence,deadline:u64,dir:&Path)->Result<()>{
        network::after_runtime(self.expected,&self.sink)?;
        ensure!(Arc::strong_count(&self.socket)==1,"live socket reference");
        let mut status=Ok(());
        settle_attempt(&mut status,&self.socket,cut,&self.role,&self.sink,deadline,dir);
        status
    }
}

// W8 owner change (MV/I2-W8-FIXRS): the live readback and the production count
// the release driver needs. Appended so registered sites keep their lines.
// Read-only; no policy, gate, schedule or media behaviour changes.
/// Generation records seen by this role's capture: count and last generation time.
#[derive(Default)]
pub struct Made{count:AtomicU64,last:AtomicU64,indices:Mutex<BTreeMap<String,Option<u64>>>}
impl Made{
    fn note(&self,row:&Value,at:u64){
        if row["kind"]=="Generation"{
            let key=&row["schedule"]["key"];
            let mut indices=self.indices.lock().unwrap();
            let n=indices.entry(key["media"].as_str().unwrap_or("").into()).or_insert(Some(0));
            *n=n.filter(|v|Some(*v)==key["index"].as_u64()).map(|v|v+1);
            self.count.fetch_add(1,Ordering::AcqRel);
            self.last.fetch_max(at,Ordering::AcqRel);
        }
    }
}
pub use crate::release::{Readback,Unready};
impl Role {
    /// The generated count and the last generation time, for `Participant::end`.
    pub fn generated(&self)->(u64,Option<u64>){
        let n=self.made.count.load(Ordering::Acquire);
        (n,(n>0).then(||self.made.last.load(Ordering::Acquire)))
    }
    /// A live nonzero generation for exactly `i2.entry.release.keys(slot, role)`
    /// and one read-back grant per session. Session keys (`upload`,
    /// `{v}/session`) are each leg's `Link::release_readback`. Every per-object
    /// key of a leg (`up/<id>`, `namespace`, `{v}/<id>`, `{v}/publish_ok`,
    /// `{v}/sink`) carries that leg's armed generation: W3 verified those OKs
    /// at setup and revokes the leg on any pre-production loss of them. `writer`
    /// and `policy` carry the role's common armed generation; `clock`,
    /// `recorder` and `resource` belong to the binding and are passed in.
    /// A leg that is not live is `Unlive`; anything else that fails is a defect.
    pub fn readback(&self,external:&BTreeMap<String,u64>)->std::result::Result<Readback,Unready>{
        let defect=|e:anyhow::Error|Unready::Defect(e);
        let expected=if self.role=="relay" && self.hub.is_some(){4}else{1};
        if self.legs.len()!=expected{return Err(defect(anyhow!("setup inventory {}",self.legs.len())));}
        if let Some(leg)=self.legs.iter().find(|leg|!leg.link.live()){
            return Err(Unready::Unlive(anyhow!("session {:?} revoked",leg.link.viewer)));
        }
        if self.legs.iter().any(|leg|leg.io.is_finished()){return Err(defect(anyhow!("session IO ended")));}
        let mut out=BTreeMap::new();
        let mut grants=Vec::new();
        let mut armed=None;
        for leg in &self.legs{
            let l=&leg.link;
            let (role,key,generation)=l.release_readback().map_err(|e|defect(anyhow!(e)))?;
            let session=l.viewer.map_or("upload".to_string(),|v|format!("{v}/session"));
            if role!=self.role || key!=session || !(1..1<<63).contains(&generation){
                return Err(defect(anyhow!("binding identity {role} {key}")));
            }
            if *armed.get_or_insert(generation)!=generation{return Err(defect(anyhow!("mixed armed generations")));}
            let setup=Setup::for_peer(&self.plan,l.viewer).map_err(defect)?;
            // Subscriptions this role holds itself: every planned OK, or the
            // first only for a SUB viewer whose other tiers are prebound.
            let held:Vec<u64>=leg.leases.iter().map(|s|s.id).collect();
            let subscriber=l.relay==l.viewer.is_none();
            let planned:Vec<u64>=setup.media.iter().take(if leg.dynamic{1}else{setup.media.len()}).map(|m|m.0).collect();
            if held!=if subscriber{planned}else{vec![]}{return Err(defect(anyhow!("held subscriptions {key}")));}
            let prefix=l.viewer.map_or("up".to_string(),|v|v.to_string());
            out.insert(session,generation);
            for &(id,_) in &setup.media{out.insert(format!("{prefix}/{id}"),generation);}
            if l.viewer.is_some(){
                out.insert(format!("{prefix}/publish_ok"),generation);
                out.insert(format!("{prefix}/sink"),generation);
            }else{out.insert("namespace".into(),generation);}
            let a6=raw::Connection::stats(l.native().map_err(|e|defect(anyhow!(e)))?).a6;
            grants.push([a6[0],a6[1],a6[2],a6[3]]);
        }
        let generation=armed.ok_or_else(||defect(anyhow!("no session")))?;
        out.insert("writer".into(),generation);
        if (self.role=="relay" && self.hub.is_some()) || (self.role!="relay" && self.start.is_some()){
            out.insert("policy".into(),generation);
        }
        if external.keys().map(String::as_str).ne(["clock","recorder","resource"]) ||
            !external.values().all(|g|(1..1<<63).contains(g)){
            return Err(defect(anyhow!("binding generations")));
        }
        out.extend(external.iter().map(|(k,v)|(k.clone(),*v)));
        Ok((out,grants))
    }
}
impl Endpoint{
    /// The resource generation: the armed UDP socket's inode.
    pub fn resource(&self)->u64{self.socket.start().inode}
}

#[cfg(all(test, feature = "i2-offline"))]
mod joined;
