use super::*;
use choice::{Choice,Site,Slice};
use output::Output;
use reports::History;

#[derive(Default)]
struct Picture {
    anchor:Option<Ref>,pending:Option<Choice>,intent:Option<Intent>,catalogue:Option<Ref>,
    join:Option<Ref>,closed:bool,shadow:bool,
}
impl Picture {
    fn enabled(&self,t:u8)->bool{
        !self.closed && (self.catalogue.is_some()||self.intent.as_ref().is_some_and(|s|s.layers.contains(&t)))
    }
}
pub struct Relay {
    plan:Arc<Plan>,v:u8,arm:Arm,line:Line,history:History,wire:wire::Reports,
    fence:Option<u64>,next:usize,expiry:usize,held:Option<Slice>,
    pictures:Vec<Picture>,video:BTreeMap<Key,Option<(Bytes,Ref)>>,pub(super) out:Output,
}
impl Relay {
    pub fn new(plan:Arc<Plan>,v:u8,sink:Sink)->Result<Self>{
        let arm=plan.arm.ok_or("pressure has no selector")?;
        let history=History::new(plan.clone(),v)?;
        let wire=wire::Reports::new(plan.run,v,plan.t0,plan.count())?;
        let pictures=(0..plan.count()).map(|_|Picture::default()).collect();
        Ok(Self{plan,v,arm,line:Line::new(sink,"relay"),history,wire,fence:None,
            next:0,expiry:0,held:None,pictures,video:BTreeMap::new(),out:Output::default()})
    }
    pub fn intent(&self,i:usize)->Option<&Intent>{self.pictures.get(i)?.intent.as_ref()}
    pub fn activated(&self,i:usize)->bool{self.pictures.get(i).is_some_and(|p|p.join.is_some())}
    pub fn waiting(&self)->(usize,usize){self.out.waiting()}
    pub fn jobs(&self)->usize{self.out.jobs()}
    /// Subscribe before inspecting next_open. A pending writer also checks
    /// work(id) after changes, so a fence or D wakes a blocked open.
    pub fn output_changes(&self)->tokio::sync::watch::Receiver<u64>{self.out.changed.subscribe()}
    pub fn next_open(&self)->Option<JobId>{self.out.next()}
    pub fn work(&self,id:JobId)->Option<&Work>{self.out.work(id)}
    pub fn inversions(&self)->usize{self.out.inversions}

    // Buffer the immutable Intent until execution is known. Its embedded
    // decision clock and event time stay at the original freeze.
    fn settle(&mut self,i:usize,at:u64,activated:bool)->Result<()>{
        let p=&mut self.pictures[i];
        let decision=p.catalogue.clone().or_else(||p.intent.as_ref().map(|s|s.emit(&self.line,activated)));
        let order=self.line.at(at)?;
        let record=self.line.emit(at,json!({"kind":"Join","viewer":self.v,"picture":i,
            "anchor":p.anchor,"decision_or_catalogue":decision,"order":order,
            "state":if activated{"activated"}else{"missed_J"},"bound_us":self.plan.due(i)+150_000}));
        if activated{p.join=Some(record)}else{
            p.closed=true;
            if self.out.waiting().0>0 {self.out.retire(&mut self.line,|id|id.0.0!=i)?;}
        }
        Ok(())
    }
    fn expire(&mut self,at:u64)->Result<()>{
        while self.expiry<self.pictures.len() && at>self.plan.due(self.expiry)+150_000{
            let i=self.expiry;
            if !self.activated(i){self.settle(i,at,false)?;}
            self.expiry+=1;
        }
        if at>self.plan.drain() && !self.out.closed {self.close()?;}
        Ok(())
    }
    /// Every ordered event drains strictly earlier absolute deadlines.
    pub fn advance(&mut self)->Result<Order>{
        let at=self.line.stamp()?.at_us;
        self.expire(at)?;
        self.line.at(at)
    }
    fn resolve(&mut self,key:Key)->Result<()>{
        let p=&self.pictures[key.0];
        if !p.enabled(key.1) || self.line.last.at_us>self.plan.drain(){return Ok(())}
        if let Some(Some((body,validation)))=self.video.get(&key){
            self.out.resolve(&mut self.line,&self.plan,self.v,key,body,validation,p.join.as_ref())?;
        }
        Ok(())
    }
    fn join(&mut self,i:usize,at:u64)->Result<()>{
        let p=&self.pictures[i];
        if p.closed{return Ok(())}
        if p.anchor.is_some() && (p.catalogue.is_some()||p.intent.is_some()) && p.join.is_none(){
            self.settle(i,at,true)?;
        }
        for tier in cyclic(i){self.resolve((i,tier))?;}
        Ok(())
    }

    /// G and C are the only scheduled actions. One transition per lock.
    pub fn scheduled(&mut self,i:usize)->Result<()>{
        if self.arm.anchor() || i!=self.next || i>=self.pictures.len(){return Err("scheduled path")}
        let at=self.advance()?;
        if at.at_us<=self.plan.due(i){return Err("unsealed")}
        self.next+=1;
        if self.arm.public(self.v){
            let order=self.line.stamp()?;
            self.expire(order.at_us)?;
            self.pictures[i].catalogue=Some(self.line.emit(order.at_us,json!({"kind":"CatalogueCommit",
                "viewer":0,"picture":i,"scheduled_us":self.plan.due(i),"occupied":self.plan.row(i)?.occupied,"order":order})));
            self.join(i,order.at_us)
        }else{
            let c=Choice::capture(&self.history,&mut self.line,i,Site::Scheduled,&mut self.held)?;
            self.decide(i,c)
        }
    }
    fn decide(&mut self,i:usize,c:Choice)->Result<()>{
        let intent=c.decide(&mut self.line,self.plan.row(i)?,None)?;
        let at=intent.decision.ok_or("missing commit")?.at_us;
        self.expire(at)?;
        let p=&mut self.pictures[i];
        if p.closed{intent.emit(&self.line,false);}
        p.intent=Some(intent);
        self.join(i,at)
    }
    /// W3 passes the validated tick's raw and validation refs. A1 starts
    /// here even if its computation cannot finish until after J.
    pub(super) fn anchor(&mut self,i:usize,read:&Ref,validated:&Ref)->Result<bool>{
        let order=self.advance()?;
        if i>=self.pictures.len() || order.at_us<self.plan.due(i) || self.pictures[i].anchor.is_some(){return Err("anchor")}
        let anchor=self.line.emit(order.at_us,json!({"kind":"Anchor","viewer":self.v,"picture":i,
            "read":read,"validated":validated,"order":order}));
        if order.at_us==self.plan.due(i){self.fence=Some(order.at_us);}
        self.pictures[i].anchor=Some(anchor.clone());
        if self.arm.anchor() && !self.pictures[i].closed {
            self.pictures[i].pending=Some(Choice::capture(&self.history,&mut self.line,i,Site::Anchor(anchor),&mut None)?);
            return Ok(true)
        }
        self.join(i,order.at_us)?;
        Ok(false)
    }
    pub fn finish_anchor(&mut self,i:usize)->Result<()>{
        let c=self.pictures.get_mut(i).and_then(|p|p.pending.take()).ok_or("no anchor trigger")?;
        self.decide(i,c)
    }
    /// The owner calls this only with continuous input coverage through J.
    /// Never infer nonarrival from an absent journal record.
    pub fn shadow(&mut self,i:usize,covered_through:Option<u64>)->Result<Option<Intent>>{
        self.advance()?;
        let p=self.pictures.get_mut(i).ok_or("picture")?;
        let j=self.plan.due(i)+150_000;
        if !self.arm.anchor() || !p.closed || p.pending.is_some() || p.intent.is_some() || p.shadow ||
            covered_through.is_none_or(|t|t<j || t>self.line.last.at_us){return Ok(None)}
        let c=Choice::capture(&self.history,&mut self.line,i,Site::Missed,&mut None)?;
        let intent=c.decide(&mut self.line,self.plan.row(i)?,None)?;
        intent.emit(&self.line,false);
        p.shadow=true;
        Ok(Some(intent))
    }

    /// Live decode enforces ordered wire IDs. On a same-g fence the caller
    /// retains the whole input, releases the lock and retries after g.
    pub fn receive_report(&mut self,peer:u8,wire:u64,local:u64,bytes:&[u8],read_us:u64,refs:Receipt)->Result<CommitResult>{
        if let Some(t)=self.deferred(){return Ok(t)}
        let report=match self.wire.receive(peer,wire,local,bytes,read_us){
            Ok(r)=>r,
            Err(e)=>{
                self.history.failure(&self.line,wire.min((self.plan.count()-1) as u64) as usize,
                    "validation",e,Some(&refs.read));
                return Err(e)
            }
        };
        self.commit(report,refs)
    }
    fn deferred(&self)->Option<CommitResult>{
        self.fence.filter(|&t|self.line.sink.now()<=t).map(|t|CommitResult::DeferredUntil(t+1))
    }
    /// Offline out-of-order and duplicate injection still uses the same
    /// validated insertion, first-commit index and A fence as live decode.
    pub fn fixture_report(&mut self,r:Report,refs:Receipt)->Result<CommitResult>{
        if let Some(t)=self.deferred(){return Ok(t)}
        self.commit(r,refs)
    }
    fn commit(&mut self,r:Report,refs:Receipt)->Result<CommitResult>{
        self.advance()?;
        self.history.insert(&self.line,r,refs.generation,refs.validation,Some(refs.read))
    }
    pub(super) fn ingress(&mut self,key:Key,body:Option<Bytes>,validation:Ref)->Result<()>{
        let order=self.advance()?;
        if self.video.contains_key(&key) {return Err("duplicate ingress")}
        self.line.emit(order.at_us,json!({"kind":"GateInput","key":self.plan.key(Some(self.v),"visual",key.0,Some(key.1)),
            "order":order,"validation":validation,"valid":body.is_some()}));
        self.video.insert(key,body.map(|b|(b,validation)));
        self.resolve(key)
    }
    /// For a batch that has no prior order, first fence every cancellation,
    /// then process the ready inputs and only then attempt nonblocking polls.
    pub fn simultaneous<T>(&mut self,fences:&[(u8,u64)],
        inputs:impl FnOnce(&mut Self)->Result<()>,
        polls:impl FnOnce(&mut Self)->Result<T>)->Result<T>{
        for &(tier,incarnation) in fences{self.fence(tier,incarnation)?;}
        inputs(self)?;
        polls(self)
    }
    /// W3 publishes under the same serialization, including its track sequence.
    pub fn install(&mut self,make:impl FnOnce(Order)->Result<Binding>)->Result<()>{
        let b=make(self.advance()?)?;
        let tier=b.tier;
        if !self.arm.public(self.v) && (b.request!=2*tier as u64 || b.lower!=(0,0)){return Err("persistent binding")}
        self.out.install(b,self.plan.limit())?;
        for i in 0..self.plan.count(){self.resolve((i,tier))?;}
        Ok(())
    }
    pub fn fence(&mut self,tier:u8,incarnation:u64)->Result<Order>{
        let order=self.advance()?;
        if !self.out.active.get(&tier).is_some_and(|b|b.incarnation==incarnation){return Err("inactive binding")}
        self.out.active.remove(&tier);
        self.out.retire(&mut self.line,|id|id.1!=incarnation)?;
        self.out.forget(incarnation);
        Ok(order)
    }
    fn close(&mut self)->Result<()>{
        self.out.closed=true;
        self.out.changed.send_replace(self.line.last.seq);
        self.out.retire(&mut self.line,|_|false)
    }
    pub fn disconnect(&mut self)->Result<Order>{
        let order=self.advance()?;
        self.close()?;
        Ok(order)
    }
    pub fn cancel(&mut self,id:JobId)->Result<()>{
        self.advance()?;
        if self.work(id).is_none(){return Err("no job")}
        self.out.finish(&mut self.line,id)
    }
    pub fn poll(&mut self,id:JobId,stage:Poll,op:impl FnOnce(Order,&Work)->PollResult)->Result<bool>{
        self.poll_b(id,stage,op,|_|Err("B requires cancellation port"))
    }
    /// W3 supplies the nonblocking raw cancellation and session fence.
    /// The owner remains locked between raw acquisition and cancellation.
    pub fn poll_b(&mut self,id:JobId,stage:Poll,op:impl FnOnce(Order,&Work)->PollResult,
        cancel_v1:impl FnOnce(JobId)->Result<()>)->Result<bool>{
        self.advance()?;
        // Expiration and its journal writes can themselves cross D.
        if self.line.stamp()?.at_us>self.plan.drain(){
            self.close()?;
            return Ok(false)
        }
        let acquired=self.out.poll(&mut self.line,id,stage,op)?;
        if let Some(at)=acquired{
            if self.plan.fixture==Fixture::LifeB && self.v==1 && id.0.0>=4 && at<=self.plan.drain(){
                let key=self.plan.key(Some(1),"visual",id.0.0,Some(id.0.1));
                self.line.emit(at,json!({"kind":"Barrier","opportunity":key,"signal":"open_before_prefix"}));
                self.close()?;
                cancel_v1(id)?;
                self.line.emit(self.line.sink.now(),json!({"kind":"Barrier","opportunity":key,"signal":"cancel_v1"}));
                return Ok(true)
            }
        }
        Ok(false)
    }
}
