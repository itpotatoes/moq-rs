//! One relay-owned upstream lease per track. No downstream request can
//! create another upload or release the upstream producer.
use super::{gate::{Ingress,IngressResult,Key,Validated},wire::{self,Media},Result,Viewer};
use crate::{serve::{Subgroup,SubgroupWriter,SubgroupsWriter,Track,TrackReader,TrackReaderMode,ServeError},
    session::{wiring::{Link,lengths,Sink},Subscribe,Subscriber,SessionError}};
use bytes::Bytes;
use futures::{stream::FuturesUnordered,StreamExt};
use serde_json::json;
use std::{collections::{BTreeMap,BTreeSet},sync::{Arc,Mutex},future::Future,time::Duration};

pub type Table=BTreeMap<Key,usize>;
pub fn catalogue(rows:&[[[usize;2];16]],phase:usize,count:usize)->Result<Table>{
    if rows.len()!=15 || phase>=15 || !matches!(count,30|420){return Err("table");}
    let mut all=Table::new();
    for i in 0..count{
        let mut sum=0;
        for (t,&[b,_]) in rows[(phase+i)%15].iter().enumerate(){
            if b==0{continue;}
            if !(2..=262144).contains(&b){return Err("payload");}
            sum+=b+64;
            all.insert((i,1+2*t as u8),b/2+32);
            all.insert((i,2+2*t as u8),b-b/2+32);
        }
        if sum==0 || sum>262144{return Err("picture");}
    }
    if all.len()>11816 || all.values().sum::<usize>()+264320>96*1024*1024{return Err("store");}
    Ok(all)
}

pub struct Tracks{
    pub readers:Vec<TrackReader>,
    writers:Vec<SubgroupsWriter>,
    tick:Option<SubgroupWriter>,
    ticks:usize,
    emitted:BTreeSet<Key>,
    output:Option<Arc<Link>>,
}
impl Tracks {
    pub fn new(run:u64)->Result<Self>{
        Self::with_namespace(wire::namespace(run,false))
    }
    pub fn i2(run:u64)->Result<Self>{
        Self::with_namespace(wire::i2_namespace(run,false))
    }
    fn with_namespace(namespace:crate::coding::TrackNamespace)->Result<Self>{
        let mut tracks=Self{readers:Vec::new(),writers:Vec::new(),tick:None,ticks:0,emitted:BTreeSet::new(),output:None};
        for tier in 0..33 {
            let (w,r)=Track::new(namespace.clone(),wire::media_name(tier)).produce();
            tracks.writers.push(w.subgroups().map_err(|_|"writer")?);
            tracks.readers.push(r);
        }
        Ok(tracks)
    }
    pub fn attach_output(&mut self,link:Arc<Link>)->Result<()>{
        if self.output.is_some() || self.ticks!=0 || !self.emitted.is_empty(){return Err("late attachment");}
        self.output=Some(link);Ok(())
    }
    pub fn visual(&mut self,key:Key,body:Bytes)->Result<()>{
        if key.1==0 || key.1>32 || key.0>=420 || self.emitted.len()>=11816 || !self.emitted.insert(key){return Err("duplicate visual");}
        if let Some(l)=&self.output{
            l.enqueue_object((key.1 as u64*2+u64::from(!l.relay),key.0 as u64,0),"visual",body.len()).map_err(|_|"visual meter")?;
        }
        self.writers.get_mut(key.1 as usize).ok_or("closed")?
            .create(Subgroup{group_id:key.0 as u64,subgroup_id:0,priority:1}).map_err(|_|"group")?
            .write(body).map_err(|_|"visual")
    }
    pub fn tick(&mut self,j:usize,body:Bytes)->Result<()>{
        if j!=self.ticks || j>=1260 || body.len()!=wire::tick_len(j){return Err("tick order");}
        if let Some(l)=&self.output{
            l.enqueue_object((u64::from(!l.relay),0,j as u64),"tick",body.len()).map_err(|_|"tick meter")?;
        }
        if self.tick.is_none(){
            self.tick=Some(self.writers.first_mut().ok_or("closed")?.append(0).map_err(|_|"tick stream")?);
        }
        self.tick.as_mut().unwrap().write(body).map_err(|_|"tick")?;
        self.ticks+=1;Ok(())
    }
    pub fn account_skipped(&self,count:usize,table:&Table) {
        if let Some(link)=&self.output {
            let side=u64::from(!link.relay);
            for j in 0..3*count {link.skipped((side,0,j as u64));}
            for &(i,tier) in table.keys(){link.skipped((tier as u64*2+side,i as u64,0));}
        }
    }
    /// Finish the single FIFO subgroup independently of the visual producers.
    pub fn finish_tick(&mut self){self.tick.take();}
    pub fn finish(&mut self){self.finish_tick();self.writers.clear();}
}
struct Clone {
    owner:Arc<Viewer>,tracks:Tracks,live:bool
}
pub struct Relay {
    run:u64,t0:u64,count:usize,table:Table,clock:fn()->u64,sink:Sink,
    viewers:BTreeMap<u8,Clone>,store:BTreeMap<Key,IngressResult>,
    ticks:Vec<Bytes>,generations:BTreeMap<usize,u64>,
}
// Capture the actual inputs while holding the same viewer mutex as freeze and commit.
fn input(g:&mut super::gate::Gate,v:u8,key:Key,at:u64,visual:Option<IngressResult>,sink:&Sink)->Result<()>{
    let valid=match visual{
        None=>{g.anchor(key.0,at)?;true}
        Some(value)=>{let valid=value.is_ok();g.ingress(key,at,value)?;valid}
    };
    sink(json!({"kind":if valid{"gate_input"}else{"gate_failed"},"viewer":v,"key":key,"at":at,"seq":g.sequence()}));
    Ok(())
}
impl Relay {
    pub fn new(run:u64,t0:u64,count:usize,table:Table,clock:fn()->u64,sink:Sink)->Result<Self>{
        if !matches!(count,30|420) || table.len()>11816 || table.iter().any(|(&(i,t),&b)|i>=count||!(1..=32).contains(&t)||!(33..=262144).contains(&b))
            || table.values().sum::<usize>()+264320>96*1024*1024{return Err("catalogue");}
        Ok(Self{run,t0,count,table,clock,sink,viewers:Default::default(),store:Default::default(),
            ticks:vec![],generations:Default::default()})
    }
    pub fn register(&mut self,v:u8)->Result<(Arc<Viewer>,Vec<TrackReader>)>{
        if self.viewers.contains_key(&v){return Err("duplicate viewer");}
        let mut rows=vec![0u16;self.count];
        for &(i,t) in self.table.keys(){rows[i]|=1<<((t-1)/2);}
        let owner=Arc::new(Viewer::new(self.run,v,self.t0,rows)?);
        let mut tracks=Tracks::new(self.run)?;
        owner.with(|s|{
            for (&key,&size) in &self.table{
                let (prefix,frame)=lengths(2*key.1 as u64,key.0 as u64,size).map_err(|_|"frame")?;
                s.gate().register_framed(key,size,prefix,frame)?;
            }
            for (j,tick) in self.ticks.iter().enumerate(){
                tracks.tick(j,tick.clone())?;
                if j%3==0{input(s.gate(),v,(j,0),(self.clock)(),None,&self.sink)?;}
            }
            for (&key,r) in &self.store{input(s.gate(),v,key,(self.clock)(),Some(r.clone()),&self.sink)?;}
            Ok(())
        })?;
        let readers=tracks.readers.clone();
        self.viewers.insert(v,Clone{owner:owner.clone(),tracks,live:true});
        Ok((owner,readers))
    }
    pub(crate) fn connect_output(&mut self,v:u8,link:Arc<Link>)->Result<()>{
        let c=self.viewers.get_mut(&v).ok_or("viewer")?;
        if link.viewer!=Some(v) || link.observer.run!=self.run{return Err("wrong viewer");}
        link.attach_gate(c.owner.clone()).map_err(|_|"gate")?;
        c.tracks.attach_output(link)
    }
    pub fn cancel(&mut self,v:u8)->Result<()>{
        let clone=self.viewers.get_mut(&v).ok_or("viewer")?;
        if !clone.live{return Err("duplicate cancellation");}
        clone.live=false;
        clone.owner.with(|s|{
            let at=(self.clock)();
            let g=s.gate();
            g.disconnect(at)?;
            (self.sink)(json!({"kind":"disconnect","viewer":v,"at":at,"seq":g.sequence()}));
            Ok(())
        })?;
        if let Some(l)=&clone.tracks.output {l.cancel_queued(None);}
        clone.tracks.finish();
        Ok(())
    }
    fn dispatch(clone:&mut Clone)->Result<()>{
        if !clone.live{return Ok(());}
        clone.owner.with(|s|{
            for (key,bytes) in s.gate().ready_bytes(){
                if !clone.tracks.emitted.contains(&key){clone.tracks.visual(key,bytes)?;}
            }
            Ok(())
        })
    }
    pub fn wake(&mut self)->Result<()>{
        for c in self.viewers.values_mut(){
            c.owner.with(|s|{
                let prior=s.snapshots().len();
                s.wake(self.clock)?;
                for snapshot in &s.snapshots()[prior..] {
                    let mut bitmap=[0u32;14];
                    for &j in &snapshot.eligible{bitmap[j/32]|=1<<(j%32);}
                    let mut data=serde_json::to_value(snapshot).map_err(|_|"snapshot")?;
                    data["eligible"]=json!(bitmap);
                    (self.sink)(json!({"kind":"snapshot","at":snapshot.freeze,"data":data}));
                }
                Ok(())
            })?;
            Self::dispatch(c)?;
        }
        Ok(())
    }
    fn distribute(&mut self,key:Key,value:IngressResult)->Result<()>{
        if self.store.contains_key(&key){return Err("duplicate ingress");}
        self.store.insert(key,value.clone());
        let mut first=None;
        for (&v,c) in &mut self.viewers{
            if let Err(e)=c.owner.with(|s|input(s.gate(),v,key,(self.clock)(),Some(value.clone()),&self.sink))
                .and_then(|()|Self::dispatch(c)){first.get_or_insert(e);}
        }
        first.map_or(Ok(()),Err)
    }
    pub fn reset(&mut self,key:Key)->Result<()>{
        if self.store.contains_key(&key){return Ok(());}
        let mut ingress=Ingress::new(key,*self.table.get(&key).ok_or("unplanned")?)?;
        ingress.reset((self.clock)())?;
        self.distribute(key,ingress.result().ok_or("reset")?)
    }
    pub fn receive(&mut self,key:Key,body:Bytes,read:u64,wire:u64,local:u64)->Result<()>{
        let (i,t)=key;
        let length=if t==0{wire::tick_len(i)}else{*self.table.get(&key).ok_or("unplanned")?};
        let media=Media{tier:t,index:i,length,t0:self.t0};
        if t==0{
            if i!=self.ticks.len() || i>=self.count*3{return Err("tick sequence");}
            let generation=media.validate(wire,local,&body,read)?;
            self.ticks.push(body.clone());
            (self.sink)(json!({"kind":"validated","key":key,"gen":generation,"read":read,"at":(self.clock)()}));
            for c in self.viewers.values_mut().filter(|c|c.live){c.tracks.tick(i,body.clone())?;}
            if i%3==0{
                for (&v,c) in &mut self.viewers{
                    c.owner.with(|s|input(s.gate(),v,(i,0),(self.clock)(),None,&self.sink))?;
                    Self::dispatch(c)?;
                }
            }
            Ok(())
        }else{
            if self.store.contains_key(&key){return Err("duplicate ingress");}
            let (data,generation)=match Validated::attest(media,body,wire,local,read,self.clock){
                Ok(valid)=>valid,Err(e)=>{self.reset(key)?;return Err(e);}
            };
            if *self.generations.entry(i).or_insert(generation)!=generation{self.reset(key)?;return Err("picture generation");}
            (self.sink)(json!({"kind":"validated","key":key,"gen":generation,"read":read,"at":(self.clock)()}));
            self.distribute(key,Ok(data))
        }
    }
    /// After drain and writer settlement, snapshot the actual transition ledger.
    pub fn audit(&self)->Result<()>{
        for (&viewer,c) in &self.viewers{
            c.owner.with(|s|{
                let at=(self.clock)();
                let g=s.gate();
                for i in 0..self.count{
                    if let Ok(join)=g.join(i){
                        (self.sink)(json!({"kind":"join_state","viewer":viewer,"index":i,"at":at,"data":join}));
                    }
                }
                for (key,data) in g.inventory(){
                    // Live evidence has no proof of absence. Keep sealed negatives in fixtures only.
                    let mut data=serde_json::to_value(data).map_err(|_|"clone")?;
                    if !data["at_d"].is_null(){data["at_d"]["result"]=data["at_d"]["unsealed"].clone();}
                    (self.sink)(json!({"kind":"clone_state","viewer":viewer,"key":key,"at":at,"data":data}));
                }
                for charge in &g.charges{
                    (self.sink)(json!({"kind":"charge","viewer":viewer,"at":charge.at,"data":charge}));
                }
                (self.sink)(json!({"kind":"balance","viewer":viewer,"at":at,
                    "jobs":g.jobs(),"waiting":g.waiting(),"inversions":g.inversions}));
                Ok(())
            })?;
        }
        Ok(())
    }
    /// Close early only if every scheduled input has a durable result.
    pub fn finish_complete(&mut self)->Result<bool>{
        if self.ticks.len()!=3*self.count || self.store.len()!=self.table.len(){return Ok(false);}
        self.finish()?;
        Ok(true)
    }
    pub fn finish(&mut self)->Result<()>{
        for c in self.viewers.values_mut(){
            c.owner.with(|s|{s.gate().advance((self.clock)())?;Ok(())})?;
            c.tracks.finish();
        }
        Ok(())
    }
}

/// Read each subgroup independently, including a new one after a reset.
/// Keeping this upstream consumer alive is independent of downstream interest.
pub async fn consume(link:Arc<Link>,reader:TrackReader,relay:Arc<Mutex<Relay>>)->std::result::Result<(),SessionError>{
    let id=2*wire::tier(reader.name.as_ref()).map_err(|_|SessionError::RoleViolation)? as u64+1;
    consume_media(link.clone(),reader,Some(relay),None).await?;
    link.drained(id)
}

/// A receiving viewer has no selector, truth table or future report input.
pub async fn attest(link:Arc<Link>,reader:TrackReader,table:Arc<Table>,t0:u64,count:usize)
    ->std::result::Result<(),SessionError>{
    if link.relay || link.viewer.is_none() || !matches!(count,30|120|420){return Err(SessionError::RoleViolation);}
    let id=2*wire::tier(reader.name.as_ref()).map_err(|_|SessionError::RoleViolation)? as u64;
    link.install_catalogue(table.clone())?;
    consume_media(link.clone(),reader,None,Some((table,t0,count))).await?;
    link.drained(id)
}
async fn consume_media(link:Arc<Link>,reader:TrackReader,relay:Option<Arc<Mutex<Relay>>>,viewer:Option<(Arc<Table>,u64,usize)>)
    ->std::result::Result<(),SessionError>{
    let tier=wire::tier(reader.name.as_ref()).map_err(|_|SessionError::RoleViolation)?;
    let mut groups=match reader.mode().await{
        Ok(TrackReaderMode::Subgroups(g))=>g,
        Err(ServeError::Done)=>return Ok(()),
        _=>return Err(SessionError::RoleViolation)
    };
    let mut children=FuturesUnordered::new();
    let mut done=false;
    let mut error=None;
    while !done || !children.is_empty(){
        tokio::select!{
            group=groups.next(),if !done=>match group{
                Ok(Some(mut g))=>{
                    let (link,relay,viewer)=(link.clone(),relay.clone(),viewer.clone());
                    if children.len()>=16384{return Err(SessionError::TooManyRequests);}
                    children.push(async move{
                        let key=(g.group_id as usize,tier);
                        let mut count=0;
                        loop{
                            let mut object=match g.next().await{
                                Ok(Some(obj))=>obj,
                                Ok(None) if count>0=>return Ok::<(),&'static str>(()),
                                _=>{
                                    if let Some(r)=&relay{if tier!=0 {r.lock().unwrap().reset(key)?;}}
                                    return Ok(());
                                }
                            };
                            let body=match object.read().await{
                                Ok(Some(b)) if b.len()==object.size=>b,
                                _=>{
                                    if let Some(r)=&relay{if tier!=0 {r.lock().unwrap().reset(key)?;}}
                                    link.event(json!({"kind":"partial_reset","key":key}));
                                    return Ok(());
                                }
                            };
                            let (stream,wire,read)=link.read_stamp(&object).map_err(|_|"receipt")?;
                            let k=if tier==0{(count,0)}else{key};
                            if let Some(r)=&relay{
                                r.lock().unwrap().receive(k,body,read,wire,object.object_id)?;
                            }else if let Some((table,t0,n))=&viewer{
                                if k.0>=if tier==0{n*3}else{*n}{return Err("index");}
                                let length=if tier==0{wire::tick_len(k.0)}else{*table.get(&k).ok_or("unplanned")?};
                                let m=Media{tier,index:k.0,length,t0:*t0};
                                let valid=m.validate(wire,object.object_id,&body,read);
                                link.event(json!({"kind":"attestation","object":wire,"stream":stream,
                                    "read":read,"gen":valid.as_ref().ok(),"error":valid.as_ref().err()}));
                                valid?;
                            }else{return Err("receiver");}
                            link.attested();
                            count+=1;
                        }
                    });
                }
                Ok(None)|Err(ServeError::Done)=>done=true,
                Err(e)=>{error=Some(SessionError::Serve(e));done=true;}
            },
            Some(res)=children.next(),if !children.is_empty()=>{
                if let Err(reason)=res{error=Some(SessionError::ProtocolViolation(String::from(reason)));}
            }
        }
    }
    error.map_or(Ok(()),Err)
}

/// An explicit, bounded owner for namespace, lease, handler and stream work.
/// Each future is born before spawn and settled on success, failure or abort.
pub struct Owner {
    tasks:tokio::task::JoinSet<bool>,ledger:Arc<Mutex<BTreeSet<u64>>>,
    serial:u64,sink:Sink,clock:fn()->u64,leases:Vec<Subscribe>
}
struct Guard{ledger:Arc<Mutex<BTreeSet<u64>>>,id:u64,sink:Sink,clock:fn()->u64,result:String}
impl Drop for Guard{
    fn drop(&mut self){
        let mut ledger=self.ledger.lock().unwrap();
        assert!(ledger.remove(&self.id));
        (self.sink)(json!({"kind":"task_end","id":self.id,"after":ledger.len(),"at":(self.clock)(),"result":self.result}));
    }
}
impl Owner{
    pub fn new(sink:Sink,clock:fn()->u64)->Self{
        Self{tasks:Default::default(),ledger:Default::default(),serial:0,sink,clock,leases:vec![]}
    }
    pub fn spawn<E:std::fmt::Display+Send+'static>(&mut self,kind:&'static str,f:impl Future<Output=std::result::Result<(),E>>+Send+'static)->Result<tokio::task::AbortHandle>{
        let mut ledger=self.ledger.lock().unwrap();
        if ledger.len()>=256{return Err("task capacity");}
        self.serial+=1;
        let id=self.serial;ledger.insert(id);
        (self.sink)(json!({"kind":"task_start","work":kind,"id":id,"after":ledger.len(),"at":(self.clock)()}));
        let guard=Guard{ledger:self.ledger.clone(),id,sink:self.sink.clone(),clock:self.clock,result:"aborted".into()};
        Ok(self.tasks.spawn(async move{
            let mut guard=guard;
            let result=f.await;
            let failed=result.is_err();
            guard.result=result.map_or_else(|e|e.to_string(),|_|"completed".into());
            drop(guard);
            failed
        }))
    }
    pub async fn upstream(&mut self,link:Arc<Link>,subscriber:&mut Subscriber,relay:Arc<Mutex<Relay>>)->std::result::Result<(),SessionError>{
        if !self.leases.is_empty(){return Err(SessionError::Duplicate);}
        link.install_catalogue(Arc::new(relay.lock().unwrap().table.clone()))?;
        let mut ns=subscriber.published_namespace().await.ok_or(SessionError::Internal)?;
        if ns.namespace!=wire::namespace(link.observer.run,false){return Err(SessionError::RoleViolation);}
        ns.ok()?;
        let namespace_link=link.clone();
        self.spawn("namespace",async move{
            let result=ns.closed().await;
            namespace_link.revoke("namespace closed");
            result
        }).map_err(|_|SessionError::Internal)?;
        for tier in 0..33{
            let (w,r)=Track::new(wire::namespace(link.observer.run,false),wire::media_name(tier)).produce();
            let mut params=crate::coding::KeyValuePairs::default();params.set_forward(true);
            let h=subscriber.subscribe_open_with_params(w,params).await?;
            link.event(json!({"kind":"lease","id":h.id,"add":true}));
            self.leases.push(h);
            self.spawn("ingest",consume(link.clone(),r,relay.clone())).map_err(|_|SessionError::Internal)?;
        }
        Ok(())
    }
    pub fn active(&self)->usize{self.ledger.lock().unwrap().len()}
    /// I2 pre-release cancellation. A failed handshake is allowed here,
    /// but a detached task or panic cannot support an ordinary close.
    pub async fn cancel_setup(mut self)->Result<()>{
        self.tasks.abort_all();
        let mut panic=false;
        while let Some(join)=self.tasks.join_next().await{
            if let Err(e)=join{panic|=e.is_panic();}
        }
        self.leases.clear();
        (self.sink)(json!({"kind":"setup_join","active":self.active(),"leases":self.leases.len(),
            "panic":panic,"at":(self.clock)()}));
        if panic || self.active()!=0{return Err("partial setup join");}
        Ok(())
    }
    pub async fn shutdown(mut self,deadline:u64)->Result<()>{
        let budget=Duration::from_micros(deadline.saturating_sub((self.clock)()));
        let mut panicked=false;
        let mut cancelled=false;
        let mut failed=false;
        let joined=tokio::time::timeout(budget,async{
            while let Some(res)=self.tasks.join_next().await{match res{Ok(bad)=>failed|=bad,Err(e)=>{panicked|=e.is_panic();cancelled|=e.is_cancelled();}}}
        }).await;
        if joined.is_err(){
            self.tasks.abort_all();
            while let Some(res)=self.tasks.join_next().await{match res{Ok(bad)=>failed|=bad,Err(e)=>panicked|=e.is_panic()}}
        }
        for h in self.leases.drain(..){
            (self.sink)(json!({"kind":"lease","id":h.id,"add":false,"at":(self.clock)()}));drop(h);
        }
        (self.sink)(json!({"kind":"owner_join","at":(self.clock)(),"active":self.active(),
            "leases":self.leases.len(),"panic":panicked,"cancelled":cancelled,"failed":failed,"timeout":joined.is_err()}));
        if failed{return Err("child failure");}
        if self.active()!=0||panicked||cancelled||joined.is_err()||(self.clock)()>deadline{return Err("join budget");}
        Ok(())
    }
}
impl Owner {
    /// One application relay session. The reverse path never enters an
    /// announcement registry. All 33 readers already exist before acceptance.
    pub async fn downstream(&mut self,link:Arc<Link>,p:&mut crate::session::Publisher,s:&mut Subscriber,
        relay:Arc<Mutex<Relay>>)->std::result::Result<(),SessionError>{
        let v=link.viewer.ok_or(SessionError::RoleViolation)?;
        let (viewer,readers,t0,n)={
            let mut r=relay.lock().unwrap();
            let (viewer,readers)=r.register(v).map_err(|_|SessionError::Internal)?;
            r.connect_output(v,link.clone()).map_err(|_|SessionError::Internal)?;
            (viewer,readers,r.t0,r.count)
        };
        for reader in readers{
            let mut h=p.subscribed().await.ok_or(SessionError::Internal)?;
            h.accept(&reader).await?;
            self.spawn("downstream",h.serve_accepted(reader)).map_err(|_|SessionError::Internal)?;
        }
        let (h,reader)=link.accept_reports(s.publish_received().await.ok_or(SessionError::Internal)?)?;
        self.spawn("reports",async move{
            let result=link.drain_reports(reader,t0,n,Some(&viewer)).await;
            drop(h);
            result.map(|_|())
        }).map_err(|_|SessionError::Internal)?;
        Ok(())
    }
}

impl Tracks {
    /// Open the real one-object subgroup and detach the final byte. The
    /// caller releases the tracks mutex before waiting for the B signals.
    pub fn partial_visual(&mut self,key:Key,body:Bytes)
        ->Result<(crate::serve::SubgroupObjectWriter,Bytes)> {
        if key.0!=3 || !(1..=32).contains(&key.1) || body.len()<=33 ||
            self.emitted.len()>=11816 || !self.emitted.insert(key){return Err("partial identity");}
        if let Some(l)=&self.output {
            l.enqueue_object((key.1 as u64*2+1,3,0),"visual",body.len()).map_err(|_|"visual meter")?;
        }
        let mut group=self.writers.get_mut(key.1 as usize).ok_or("closed")?
            .create(Subgroup{group_id:3,subgroup_id:0,priority:1}).map_err(|_|"group")?;
        let mut object=group.create(body.len(),None).map_err(|_|"object")?;
        let split=body.len()-1;
        object.write(body.slice(..split)).map_err(|_|"partial")?;
        Ok((object,body.slice(split..)))
    }
}
