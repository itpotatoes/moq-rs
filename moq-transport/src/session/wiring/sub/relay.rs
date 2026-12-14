use super::*;
use crate::{coding::ReasonPhrase, data, serve::{Subgroup,Subgroups,SubgroupsReader,SubgroupsWriter}};
use bytes::Bytes;
use std::task::Waker;

#[derive(Default)]
pub(super) struct Relay {
    tracks:BTreeMap<u8,Serving>,
    readers:BTreeMap<u64,ReaderState>,
    joins:BTreeMap<usize,Join>,
    ready:VecDeque<Work>,
    jobs:BTreeMap<(u64,usize),Charge>,
    // Only references to validated shared objects count here. Never clone
    // the ingress payload into the pre-join queue.
    waiting:BTreeMap<Key,(u64,usize)>,
    waiting_bytes:usize,
    outstanding:usize,
    attempt:u64,
    closed:bool,
}

#[derive(Default)]
struct Join { catalogue:bool, anchor:bool, latched:bool }

struct Serving {
    writer: SubgroupsWriter,
    reader: SubgroupsReader,
    groups:BTreeMap<usize,Publication>,
    active:Option<u64>,
    seq:u64,
}

enum Publication {
    Registered,
    Empty(serve::SubgroupWriter),
    Visible(serve::SubgroupObjectWriter),
    Complete,
    Validated,
}
impl Publication {
    fn visible(&self)->bool{!matches!(self,Self::Registered|Self::Empty(_))}
}

struct ReaderState {
    tier:u8,
    filter:DeliveryFilter,
    install:Order,
    fence:Option<Order>,
    removed:bool,
    opens:u64,
    admitted:BTreeSet<usize>,
}

pub(in crate::session::wiring) struct Work { id:u64, key:Key, group:serve::SubgroupReader }
struct Charge {attempt:u64, bytes:usize, waker:Option<Waker>}

impl Serving {
    fn new(l:&Link,tier:u8)->Self{
        let track=Arc::new(Track::new(l.namespace(false),wire::media_name(tier)));
        let (writer,reader)=Subgroups{track}.produce();
        Self{writer,reader,groups:Default::default(),active:None,seq:0}
    }
    fn high(&self)->Option<Location> {self.reader.latest().map(|(g,o)|Location::new(g,o))}
    fn next(&mut self)->u64 {self.seq+=1;self.seq}
}
fn location(loc:Option<Location>)->Option<(u64,u64)>{loc.map(|p|(p.group_id,p.object_id))}

impl Relay {
    fn wait(&mut self,l:&Link,key:Key,id:u64,n:usize,order:Order)->Result<()>{
        if order.at_us>g(l.t0(),key.0)+150_000 || self.waiting.contains_key(&key){return Ok(());}
        let pictures=self.waiting.keys().map(|k|k.0).chain([key.0]).collect::<BTreeSet<_>>();
        if pictures.len()>5 || self.waiting.len()>=160 || self.waiting_bytes+n>2*1024*1024 {
            return Err(SessionError::TooManyRequests);
        }
        self.waiting.insert(key,(id,n));
        self.waiting_bytes+=n;
        self.wait_event(l,key,id,"acquire",order);
        Ok(())
    }
    fn wait_event(&self,l:&Link,key:Key,id:u64,action:&str,order:Order){
        l.event(json!({"kind":"sub_wait","id":id,"key":key,"action":action,"order":order,
            "refs":self.waiting.len(),"bytes":self.waiting_bytes}));
    }
    fn unwait(&mut self,l:&Link,key:Key,why:&str,order:Order){
        if let Some((id,n))=self.waiting.remove(&key){
            self.waiting_bytes-=n;
            self.wait_event(l,key,id,why,order);
        }
    }
    pub(super) fn expire(&mut self,l:&Link,order:Order){
        while let Some(&key)=self.waiting.keys().next(){
            if order.at_us<=g(l.t0(),key.0)+150_000{break;}
            self.unwait(l,key,"expired",order);
        }
    }
    fn permitted(&self,id:u64,(i,t):Key)->bool {
        self.readers.get(&id).is_some_and(|r|r.tier==t && r.fence.is_none() &&
            r.filter.allows(i as u64,0) && r.admitted.contains(&i)) &&
            self.jobs.contains_key(&(id,i))
    }
    fn release(&mut self,l:&Link,id:u64,i:usize,order:Order)->Result<()>{
        let c=self.jobs.remove(&(id,i)).ok_or(SessionError::Internal)?;
        self.outstanding-=c.bytes;
        l.event(json!({"kind":"sub_charge","action":"release","id":id,"group":i,
            "attempt":c.attempt,"bytes":c.bytes,"order":order,"jobs":self.jobs.len(),"total":self.outstanding}));
        Ok(())
    }
}

impl State {
    // Called inside the same transition that completed the last prerequisite.
    // History is per reader, deliberately never a logical replay suppressor.
    fn admit(&mut self,l:&Link,(i,t):Key,at:u64,clock:&mut Clock)->Result<()>{
        let r=&mut self.relay;
        let Some(track)=r.tracks.get(&t) else{return Ok(())};
        let Some(id)=track.active else{return Ok(())};
        let reader=r.readers.get(&id).ok_or(SessionError::Internal)?;
        if !matches!(track.groups.get(&i),Some(Publication::Validated)) ||
            reader.fence.is_some() ||
            !reader.filter.allows(i as u64,0) || reader.admitted.contains(&i) || !l.live() {
            return Ok(());
        }
        let n=l.visual_size((i,t))?;
        if !r.joins.get(&i).is_some_and(|j|j.latched) {
            let order=clock.next(at)?;
            return self.relay.wait(l,(i,t),id,n,order);
        }
        let group=track.reader.retained_visual(i as u64).ok_or(SessionError::Internal)?;
        let order=clock.next(at)?;
        if order.at_us>l.drain || order.at_us<g(l.t0(),i){return Ok(());}
        let r=&mut self.relay;
        if r.jobs.len()>=11816 || r.outstanding+n>96*1024*1024{return Err(SessionError::TooManyRequests);}
        let reader=r.readers.get_mut(&id).unwrap();
        reader.admitted.insert(i);
        r.attempt+=1;
        let attempt=r.attempt;
        r.outstanding+=n;
        r.jobs.insert((id,i),Charge{attempt,bytes:n,waker:None});
        // Charge before the meter can publish its offer. A failed reservation
        // leaves no phantom reader history or dispatchable job.
        if let Err(error)=l.offer((id,i as u64,0),"visual",n,None){
            r.jobs.remove(&(id,i));
            r.outstanding-=n;
            reader.admitted.remove(&i);
            return Err(error);
        }
        l.event(json!({"kind":"sub_offer","state":"eligible","id":id,"group":i,"tier":t,"order":order}));
        let order=clock.next(at)?;
        r.ready.push_back(Work{id,key:(i,t),group});
        l.event(json!({"kind":"sub_offer","state":"offered","id":id,"group":i,"tier":t,"order":order}));
        let order=clock.next(at)?;
        l.event(json!({"kind":"sub_admission","id":id,"key":[i,t],"attempt":attempt,"install":reader.install,"order":order}));
        let order=clock.next(at)?;
        l.event(json!({"kind":"sub_charge","action":"acquire","id":id,"group":i,"attempt":attempt,
            "bytes":n,"order":order,"jobs":r.jobs.len(),"total":r.outstanding}));
        l.port(true)?.ready.notify_one();
        Ok(())
    }

    fn withdraw(&mut self,l:&Link,id:u64,cause:&str,order:Order,clock:&mut Clock)->Result<u64>{
        let r=&mut self.relay;
        let reader=r.readers.get_mut(&id).ok_or(SessionError::InvalidRequestId)?;
        if reader.fence.is_some(){return Err(SessionError::Duplicate);}
        reader.fence=Some(order);
        let track=r.tracks.get_mut(&reader.tier).unwrap();
        if track.active.take()!=Some(id){return Err(SessionError::Internal);}
        l.event(json!({"kind":"sub_fence","id":id,"cause":cause,"track_seq":track.next(),"order":order}));
        let count=l.finish_binding(id);
        reader.opens=count;
        let waiting=r.waiting.iter().filter_map(|(&k,&(owner,_))|(owner==id).then_some(k)).collect::<Vec<_>>();
        for key in waiting {r.unwait(l,key,"fenced",order);}
        let mut removed=Vec::new();
        r.ready.retain(|w|{if w.id==id {removed.push(w.key.0);false}else{true}});
        for i in removed {r.release(l,id,i,clock.next(order.at_us)?)?;}
        for (_,job) in r.jobs.range_mut((id,0)..=(id,usize::MAX)){
            if let Some(w)=job.waker.take(){w.wake();}
        }
        Ok(count)
    }
}

impl Link {
    pub(super) fn visual_size(&self,key:Key)->Result<usize>{
        self.catalogue.get().and_then(|c|c.get(&key)).copied().ok_or(SessionError::WrongSize)
    }

    /// The actual decoded SUBSCRIBE handler. LargestObject has no target
    /// field on the wire. Join its viewer target by request in replay.
    pub(in crate::session) fn install_sub(&self,m:&message::Subscribe)->Result<message::SubscribeOk>{
        let p=self.port(true)?;
        let start=p.start.unwrap();
        let (tier,info)=start.decode(m)?;
        if m.track_namespace!=self.namespace(false){return Err(SessionError::RoleViolation);}
        let mut s=p.state.lock().unwrap();
        if s.relay.closed || !self.live(){return Err(SessionError::RoleViolation);}
        if s.relay.readers.contains_key(&m.id){return Err(SessionError::Duplicate);}
        let track=s.relay.tracks.entry(tier).or_insert_with(||Serving::new(self,tier));
        if track.active.is_some(){return Err(SessionError::Duplicate);}
        let high=track.high();
        let filter=info.delivery_filter(high);
        let mut params=KeyValuePairs::default();
        if let Some(loc)=high {params.set_largest_object(loc)?;}
        let (available,skipped):(Vec<_>,Vec<_>)=track.groups.iter().filter(|(_,v)|v.visible())
            .map(|(&i,_)|i).partition(|&i|filter.allows(i as u64,0));
        let mut clock=p.clock.lock().unwrap();
        let order=clock.begin(self)?;
        self.bind(m.id,&track.reader.info,false,false)?;
        s.relay.expire(self,order);
        let r=&mut s.relay;
        let track=r.tracks.get_mut(&tier).unwrap();
        track.active=Some(m.id);
        r.readers.insert(m.id,ReaderState{tier,filter,install:order,fence:None,removed:false,opens:0,admitted:Default::default()});
        let mut install=json!({"kind":"sub_install","id":m.id,"tier":tier,"start":start,
            "requested":location(info.start_location),"high":location(high),"lower":location(filter.start_location),
            "track_seq":track.next(),"order":order,"available":available,"skipped":skipped});
        // At late re-entry 420 decimal group numbers can overflow the
        // native line. Preserve the exact partition as two fixed bitmaps.
        if available.len()+skipped.len()>300 {
            for (name,groups) in [("available",&available),("skipped",&skipped)] {
                let mut bits=[0u32;14];
                for &i in groups { bits[i/32]|=1<<(i%32); }
                install[name]=json!({"bits":bits});
            }
        }
        for i in available {s.admit(self,(i,tier),order.at_us,&mut clock)?;}
        self.event(install);
        Ok(message::SubscribeOk{id:m.id,track_alias:m.id,params,track_extensions:Default::default()})
    }

    pub(in crate::session) fn remove_sub(&self,id:u64)->Result<message::PublishDone>{
        let mut s=self.port(true)?.state.lock().unwrap();
        let mut clock=self.port(true)?.clock.lock().unwrap();
        let order=clock.begin(self)?;
        s.relay.expire(self,order);
        let reader=s.relay.readers.get_mut(&id).ok_or(SessionError::InvalidRequestId)?;
        if std::mem::replace(&mut reader.removed,true){return Err(SessionError::Duplicate);}
        let prior=reader.fence;
        let count=if prior.is_some(){reader.opens}else{s.withdraw(self,id,"removal",order,&mut clock)?};
        self.event(json!({"kind":"sub_removal","id":id,"order":order,"prior_fence":prior,"opens":count}));
        Ok(message::PublishDone{id,stream_count:count,status_code:message::PublishDoneCode::SubscriptionEnded.into(),
            reason:ReasonPhrase("unsubscribed".into())})
    }

    /// W2 supplies the raw registration, then the serving-track transitions.
    /// Body must be the shared immutable allocation. No relay view input.
    pub fn sub_publish(&self,key:Key,step:Publish)->Result<()>{
        self.publish_order(key,step).map(|_|())
    }
    pub(crate) fn publish_order(&self,key:Key,step:Publish)->Result<Order>{
        let (i,t)=key;
        let n=self.visual_size(key)?;
        let mut s=self.port(true)?.state.lock().unwrap();
        let mut clock=self.port(true)?.clock.lock().unwrap();
        let order=clock.begin(self)?;
        s.relay.expire(self,order);
        let track=s.relay.tracks.entry(t).or_insert_with(||Serving::new(self,t));
        let previous=track.groups.get_mut(&i);
        let (next,label)=match (previous,step) {
            (None,Publish::IngressRegistered)=>(Publication::Registered,"ingress_registered"),
            (Some(Publication::Registered),Publish::Empty)=>(Publication::Empty(track.writer.create(
                Subgroup{group_id:i as u64,subgroup_id:0,priority:1})?),"empty_subgroup"),
            (Some(Publication::Empty(group)),Publish::Visible)=>(Publication::Visible(group.create(n,None)?),"visible"),
            (Some(Publication::Visible(obj)),Publish::Complete(body)) if body.len()==n=>{
                obj.write(body)?;
                (Publication::Complete,"complete")
            }
            (Some(Publication::Complete),Publish::Validated)=>(Publication::Validated,"validated"),
            _=>return Err(SessionError::ProtocolViolation("publication order or size".into())),
        };
        let loc=next.visible().then_some((i,0));
        track.groups.insert(i,next);
        let publication=json!({"kind":"sub_publication","key":key,"stage":label,"order":order,
            "location":loc,"high":location(track.high()),"track_seq":track.next()});
        if label=="visible" {
            if let Some(id)=track.active {
                let allowed=s.relay.readers[&id].filter.allows(i as u64,0);
                let available=clock.next(order.at_us)?;
                self.event(json!({"kind":"sub_offer","id":id,"group":i,"order":available,
                    "state":if allowed{"available"}else{"skipped"}}));
            }
        }
        let gate=if label=="validated"{clock.next(order.at_us)?}else{order};
        let result=s.admit(self,key,order.at_us,&mut clock);
        self.event(publication);
        result.map(|_|gate)
    }

    /// Record C_i (strictly after g) or the validated anchor registration.
    /// Both are public inputs. A closed join can never be revived.
    pub fn sub_join(&self,i:usize,input:JoinInput)->Result<Order>{
        if i>=420{return Err(SessionError::WrongSize);}
        let mut s=self.port(true)?.state.lock().unwrap();
        let mut clock=self.port(true)?.clock.lock().unwrap();
        let order=clock.begin(self)?;
        s.relay.expire(self,order);
        let due=g(self.t0(),i);
        let j=s.relay.joins.entry(i).or_default();
        let field=match input {
            JoinInput::Catalogue if order.at_us>due=>&mut j.catalogue,
            JoinInput::Anchor if order.at_us>=due=>&mut j.anchor,
            _=>return Err(SessionError::RoleViolation),
        };
        if std::mem::replace(field,true){return Err(SessionError::Duplicate);}
        j.latched=j.anchor && j.catalogue && order.at_us<=due+150_000;
        let latched=j.latched;
        clock.next(order.at_us)?; // W2 Join follows A/C before any dispatch
        if latched {
            for t in cyclic(i) {s.relay.unwait(self,(i,t),"activated",order);}
            for t in cyclic(i) {s.admit(self,(i,t),order.at_us,&mut clock)?;}
        }
        self.event(json!({"kind":"sub_join","group":i,"input":input,"order":order,"latched":latched}));
        Ok(order)
    }
}

pub enum Publish {IngressRegistered,Empty,Visible,Complete(Bytes),Validated}
#[derive(Clone,Copy,serde::Serialize)]
pub enum JoinInput {Catalogue,Anchor}

pub(super) fn cyclic(i:usize)->impl Iterator<Item=u8>{
    (0..32).map(move|x|((2*i+x)%32+1) as u8)
}

pub(in crate::session::wiring) struct Lease {
    link:Arc<Link>,
    id:u64,
    i:usize,
}
impl Drop for Lease {
    fn drop(&mut self){
        let l=&self.link;
        let mut state=l.port(true).unwrap().state.lock().unwrap();
        let released=state.stamp(l).and_then(|o|state.relay.release(l,self.id,self.i,o));
        drop(state);
        if released.is_err(){l.revoke("sub_release");}
    }
}

impl Link {
    pub(in crate::session::wiring) fn sub_poll<T>(&self,id:u64,key:Key,waker:Option<Waker>,
        op:impl FnOnce(Order,&mut meter::Meter)->T)->Result<T>{
        let mut s=self.port(true)?.state.lock().unwrap();
        // Expiring old waits may emit rows. Sample permission after those
        // callbacks, immediately before the physical operation.
        if !s.relay.waiting.is_empty(){s.stamp(self)?;}
        let mut meter=self.meter.lock().unwrap();
        let order=self.control_order()?.ok_or(SessionError::Internal)?;
        if order.at_us>self.drain || !self.live() || !s.relay.permitted(id,key){
            return Err(serve::ServeError::Cancel.into());
        }
        let charge=s.relay.jobs.get_mut(&(id,key.0)).unwrap();
        charge.waker=waker;
        let result=op(order,&mut meter);
        self.event(json!({"kind":"sub_permission","order":order,"attempt":charge.attempt,"id":id,"key":key}));
        Ok(result)
    }

    // A queued lease can be withdrawn after dequeue but before first poll.
    // Serialize the meter claim too, so it cannot race queued abandonment.
    pub(in crate::session::wiring) fn claim_sub(&self,id:u64,key:Key,size:usize)->Result<()>{
        let s=self.port(true)?.state.lock().unwrap();
        if !s.relay.permitted(id,key){return Err(serve::ServeError::Cancel.into());}
        self.begin_output((id,key.0 as u64,0),"visual",size,None)
    }

    pub(in crate::session::wiring) fn next_work(self:&Arc<Self>)->Result<Option<(Lease,Work)>>{
        let mut s=self.port(true)?.state.lock().unwrap();
        Ok(s.relay.ready.pop_front().map(|w|(Lease{link:self.clone(),id:w.id,i:w.key.0},w)))
    }

    pub(super) async fn dispatch_sub((lease,mut work):(Lease,Work))->Result<()> {
        let l=&lease.link;
        let first=work.group.next().await?.ok_or(SessionError::WrongSize)?;
        let header=data::SubgroupHeader{header_type:data::StreamHeaderType::SubgroupIdExt,track_alias:work.id,
            group_id:work.key.0 as u64,subgroup_id:Some(0),publisher_priority:1};
        let result=l.send_group(header,work.group,first).await;
        if let Err(error)=&result {
            let mut s=l.port(true)?.state.lock().unwrap();
            let order=s.stamp(l)?;
            let withdrawn=!s.relay.permitted(work.id,work.key) || order.at_us>l.drain || *l.draining.borrow();
            if withdrawn && matches!(error,SessionError::Serve(serve::ServeError::Cancel)){
                l.event(json!({"kind":"sub_cancel","id":work.id,"key":work.key,"order":order}));
                return Ok(());
            }
            let stop=match error {SessionError::Serve(serve::ServeError::Closed(code))=>Some(*code),_=>None};
            l.event(json!({"kind":"sub_writer_terminal","id":work.id,"key":work.key,"order":order,
                "class":error_class(error),"error":error.to_string(),"stop":stop,"withdrawn":withdrawn}));
            if stop.is_some(){return Ok(());}
        }
        result
    }

    /// Fence all installed readers before waking blocked writers at shutdown.
    pub fn sub_stop(&self,cause:&'static str)->Result<()>{
        if !matches!(cause,"terminal"|"disconnect"|"cancel"|"reset"){return Err(SessionError::RoleViolation);}
        self.stop_readers(cause,false)
    }

    pub(in crate::session::wiring) fn revoke_sub(&self,cause:&str){
        if self.stop_readers(cause,true).is_err(){
            self.event(json!({"kind":"sub_fence_error","cause":cause}));
        }
    }

    fn stop_readers(&self,cause:&str,revoke:bool)->Result<()>{
        let p=self.port(true)?;
        let mut s=p.state.lock().unwrap();
        let mut clock=p.clock.lock().unwrap();
        if revoke{self.revoke_binding();}
        let order=clock.begin(self)?;
        let at=order.at_us;
        s.relay.closed=true;
        s.relay.expire(self,order);
        let active=s.relay.tracks.values().filter_map(|t|t.active).collect::<Vec<_>>();
        for id in active {
            // A local revocation cancels permission. The original diagnostic
            // remains on revoke. Never infer a peer reset from an IO error.
            let cause=if revoke{"cancel"}else{cause};
            let terminal=clock.next(at)?;
            self.event(json!({"kind":"sub_terminal","id":id,"cause":cause,"order":terminal}));
            s.withdraw(self,id,cause,clock.next(at)?,&mut clock)?;
        }
        if revoke{self.event(json!({"kind":"revoke","cause":cause,"order":order}));}
        Ok(())
    }

    /// One pump per SUB relay session, surviving ingress producer close.
    pub(in crate::session) async fn run_sub_output(self:&Arc<Self>)->Result<()>{
        let p=self.port(true)?;
        let mut writing=FuturesUnordered::new();
        let mut first=None;
        loop {
            while let Some(work)=self.next_work()? {
                writing.push(Self::dispatch_sub(work));
            }
            tokio::select!{
                biased;
                _=Self::wait(&self.draining)=>break,
                Some(res)=writing.next(),if !writing.is_empty()=>keep_error(&mut first,res),
                _=p.ready.notified()=>{}
            }
        }
        first.map_or(Ok(()),Err)
    }
}

#[cfg(test)]
#[test]
fn rejected_offer(){
    use super::tests::{add,fixture,join,time,visible,BASE,G};
    time(G+1);
    let (l,_log)=fixture(Start::LargestObject);
    join(&l,147);
    add(&l,20,BASE,147);
    visible(&l,147,BASE);
    l.offer((20,147,0),"visual",33,None).unwrap();
    l.sub_publish((147,BASE),Publish::Complete(Bytes::from_static(&[0;33]))).unwrap();
    assert!(matches!(l.sub_publish((147,BASE),Publish::Validated),Err(SessionError::TooManyRequests)));
    let state=l.port(true).unwrap().state.lock().unwrap();
    assert!(state.relay.jobs.is_empty() && state.relay.ready.is_empty());
    assert!(state.relay.readers[&20].admitted.is_empty());
    assert_eq!(state.relay.outstanding,0);
}
