use super::*;
use choice::{Choice,Site,Slice};
use output::Output;
use reports::History;
use crate::session::wiring::{Link,sub::JoinInput};

#[derive(Default)]
struct Picture {
    anchor:Option<Ref>,pending:Option<(Ref,Order)>,intent:Option<Intent>,catalogue:Option<Ref>,
    join:Option<Ref>,closed:bool,shadow:bool,
}
impl Picture {
    fn enabled(&self,t:u8)->bool{
        !self.closed && (self.catalogue.is_some()||self.intent.as_ref().is_some_and(|s|s.layers.contains(&t)))
    }
}
pub struct Relay {
    serving:Option<std::sync::Weak<Link>>,
    plan:Arc<Plan>,v:u8,arm:Option<Arm>,line:Line,history:History,wire:wire::Reports,
    pub(super) tick_live:Arc<std::sync::Mutex<bool>>,
    ready:Option<(usize,u64)>,fence:Option<u64>,next:usize,expiry:usize,held:Option<Slice>,
    pictures:Vec<Picture>,video:BTreeMap<Key,Option<(Bytes,Ref)>>,pub(super) out:Output,
}
impl Relay {
    pub fn new(plan:Arc<Plan>,v:u8,sink:Sink)->Result<Self>{
        let arm=plan.arm;
        // Pressure terminates only the ordered reverse stream. It has
        // neither a gate schedule nor a trigger or synthetic policy.
        let history=History::new(plan.clone(),v)?;
        let wire=wire::Reports::new(plan.run,v,plan.t0,plan.count())?;
        let pictures=(0..if arm.is_some(){plan.count()}else{0}).map(|_|Picture::default()).collect();
        Ok(Self{serving:None,plan,v,arm,line:Line::new(sink,"relay"),history,wire,fence:None,ready:None,tick_live:Arc::new(std::sync::Mutex::new(true)),
            next:0,expiry:0,held:None,pictures,video:BTreeMap::new(),out:Output::default()})
    }
    pub fn attach_sub(&mut self,link:&Arc<Link>)->Result<()>{
        if self.arm!=Some(Arm::Sub) || self.v!=0 || !link.relay || link.viewer!=Some(0)
            || self.serving.is_some() || self.next!=0 {return Err("SUB owner")}
        self.serving=Some(Arc::downgrade(link));
        Ok(())
    }
    // W3 owns the actual registration for a dynamic reader. W2 projects
    // this same transition, including the reserved successor for Join.
    fn prerequisite(&mut self,i:usize,input:JoinInput,prior:Order)->Result<Order>{
        let Some(weak)=&self.serving else{return Ok(prior)};
        let link=weak.upgrade().ok_or("SUB detached")?;
        let o=link.sub_join(i,input).map_err(|_|"SUB registration")?;
        self.line.accept(o.at_us,o.seq)
    }
    pub fn dated(&self)->impl Iterator<Item=Dated>+'_{self.history.dated()}
    pub fn intent(&self,i:usize)->Option<&Intent>{self.pictures.get(i)?.intent.as_ref()}
    pub fn activated(&self,i:usize)->bool{self.pictures.get(i).is_some_and(|p|p.join.is_some())}
    pub fn waiting(&self)->(usize,usize){self.out.waiting()}
    pub fn disconnected(&self)->bool{self.out.closed}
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
        let activated=activated && !self.out.closed;
        let p=&mut self.pictures[i];
        // Reject stale settlement before emitting either half of the pair.
        let order=self.line.at(at)?;
        let decision=p.catalogue.clone().or_else(||p.intent.as_ref().map(|s|s.emit(&self.line,activated)));
        let record=self.line.emit(at,json!({"kind":"Join","viewer":self.v,"picture":i,
            "anchor":p.anchor,"decision_or_catalogue":decision,"order":order,
            "state":if activated{"activated"}else if self.out.closed{"cancelled"}else{"missed_J"},"bound_us":self.plan.due(i)+150_000}));
        if activated{p.join=Some(record)}else{
            p.closed=true;
            if self.out.waiting().0>0 {self.out.retire(&mut self.line,|id|id.0.0!=i)?;}
        }
        Ok(())
    }
    fn overdue(&self,at:u64)->bool{
        self.expiry<self.pictures.len() && at>self.plan.due(self.expiry)+150_000
    }
    fn expire(&mut self,at:u64)->Result<()>{
        while self.overdue(at){
            let i=self.expiry;
            if !self.activated(i) && !self.pictures[i].closed{self.settle(i,at,false)?;}
            self.expiry+=1;
        }
        if at>self.plan.drain() && !self.out.closed {self.close()?;}
        Ok(())
    }
    pub(super) fn needs_drain(&self,at:u64)->bool{
        self.ready.is_some() || self.overdue(at) ||
            (!self.out.closed && at>self.plan.drain())
    }
    // The second prerequisite already latched at A. Flush that transition
    // before any later action on this owner, including expiry or a fence.
    pub(super) fn flush_anchor(&mut self)->Result<()>{
        if let Some((i,at))=self.ready.take(){self.join(i,at)?;}
        Ok(())
    }
    /// Never spend a pre-expiry timestamp on a subsequent transition.
    pub fn advance(&mut self)->Result<Order>{
        self.flush_anchor()?;
        let mut at=self.line.stamp()?.at_us;
        while self.needs_drain(at){
            self.expire(at)?;
            at=self.line.stamp()?.at_us;
        }
        self.line.at(at)
    }
    fn resolve(&mut self,key:Key,ready:Order)->Result<()>{
        let p=&self.pictures[key.0];
        if !p.enabled(key.1) || self.line.last.at_us>self.plan.drain(){return Ok(())}
        if let Some(Some((body,validation)))=self.video.get(&key){
            self.out.resolve(&mut self.line,&self.plan,self.v,key,body,validation,p.join.as_ref(),ready)?;
        }
        Ok(())
    }
    fn join(&mut self,i:usize,at:u64)->Result<()>{
        let p=&self.pictures[i];
        if p.closed{return Ok(())}
        if p.anchor.is_some() && (p.catalogue.is_some()||p.intent.is_some()) && p.join.is_none(){
            self.settle(i,at,at<=self.plan.due(i)+150_000)?;
            if self.pictures[i].closed{return Ok(())}
        }
        let ready=self.line.last;
        for tier in cyclic(i){self.resolve((i,tier),ready)?;}
        Ok(())
    }

    /// G and C are the only scheduled actions. One transition per lock.
    pub fn scheduled(&mut self,i:usize)->Result<()>{
        let arm=self.arm.ok_or("no selector")?;
        if arm.anchor() || i!=self.next || i>=self.pictures.len(){return Err("scheduled path")}
        let at=self.advance()?;
        if at.at_us<=self.plan.due(i){return Err("unsealed")}
        self.next+=1;
        let result=if arm.public(self.v){
            let order=if self.serving.is_some(){self.prerequisite(i,JoinInput::Catalogue,at)?}else{self.advance()?};
            self.pictures[i].catalogue=Some(self.line.emit(order.at_us,json!({"kind":"CatalogueCommit",
                "viewer":0,"picture":i,"scheduled_us":self.plan.due(i),"occupied":self.plan.row(i)?.occupied,"order":order})));
            self.join(i,order.at_us)
        }else{
            let c=Choice::capture(&self.history,&mut self.line,i,Site::Scheduled,&mut self.held)?;
            self.decide(i,c)
        };
        result
    }
    fn decide(&mut self,i:usize,c:Choice)->Result<()>{
        let mut intent=c.decide(&mut self.line,self.plan.row(i)?,None)?;
        intent.decision=Some(self.advance()?);
        let at=intent.decision.ok_or("missing commit")?.at_us;
        let p=&mut self.pictures[i];
        if p.closed{intent.emit(&self.line,false);}
        p.intent=Some(intent);
        self.join(i,at)
    }
    /// W3 passes the validated tick's raw and validation refs. A1 starts
    /// here even if its computation cannot finish until after J.
    pub(super) fn anchor(&mut self,i:usize,read:&Ref,validated:&Ref)->Result<bool>{
        let order=self.advance()?;
        self.register(i,read,validated,order)
    }
    pub(super) fn try_anchor(&mut self,i:usize,read:&Ref,validated:&Ref)->Result<Option<bool>>{
        // stamp commits time. The queued continuation still owns an
        // earlier Join, so let Registration::register drain it first.
        if self.ready.is_some(){return Ok(None)}
        let order=self.line.stamp()?;
        if self.needs_drain(order.at_us){return Ok(None)}
        self.register(i,read,validated,order).map(Some)
    }
    fn register(&mut self,i:usize,read:&Ref,validated:&Ref,order:Order)->Result<bool>{
        if i>=self.pictures.len() || order.at_us<self.plan.due(i) || self.pictures[i].anchor.is_some(){return Err("anchor")}
        let order=self.prerequisite(i,JoinInput::Anchor,order)?;
        let anchor=self.line.emit(order.at_us,json!({"kind":"Anchor","viewer":self.v,"picture":i,
            "read":read,"validated":validated,"order":order}));
        if order.at_us==self.plan.due(i){self.fence=Some(order.at_us);}
        self.pictures[i].anchor=Some(anchor.clone());
        let arm=self.arm.ok_or("no selector")?;
        if arm.anchor() && !self.pictures[i].closed {
            // First entries are immutable. The order fixes both eligibility
            // and high water without serializing any history.
            // Reserve a distinct trigger ordinal in this same critical section.
            self.line.last.seq=self.line.sink.trigger_sequence(order.seq);
            let trigger=self.line.last;
            self.pictures[i].pending=Some((anchor,trigger));
            return Ok(true)
        }
        let p=&self.pictures[i];
        if !p.closed && (p.intent.is_some() || p.catalogue.is_some()){
            self.ready=Some((i,order.at_us));
        }

        Ok(false)
    }
    /// Caller must release the owner before awaiting this inclusive cut.
    pub fn seal_after(&self,i:usize)->Option<u64>{
        if self.arm==Some(Arm::Relay) && self.line.sink.now()<=self.plan.due(i){
            Some(self.plan.due(i)+1)
        }else{None}
    }
    pub fn finish_anchor(&mut self,i:usize)->Result<()>{
        if i>=self.pictures.len(){return Err("picture")}
        if self.seal_after(i).is_some(){return Err("unsealed")}
        let (anchor,order)=self.pictures[i].pending.take().ok_or("no anchor trigger")?;
        let c=Choice::capture(&self.history,&mut self.line,i,Site::Anchor(anchor,order),&mut None)?;
        self.decide(i,c)
    }
    /// The owner calls this only with continuous input coverage through J.
    /// Never infer nonarrival from an absent journal record.
    pub fn shadow(&mut self,i:usize,covered_through:Option<u64>)->Result<Option<Intent>>{
        self.advance()?;
        let p=self.pictures.get_mut(i).ok_or("picture")?;
        let j=self.plan.due(i)+150_000;
        if !self.arm.is_some_and(Arm::anchor) || !p.closed || p.pending.is_some() || p.intent.is_some() || p.shadow ||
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
                if e=="sequence" {
                    if let Ok(r)=self.wire.rejected_identity(peer,bytes,read_us){
                        self.advance()?;
                        self.history.sequence_fault(&self.line,r,refs);
                        return Err(e)
                    }
                }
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
        let order=if let (Some(link),Some(_))=(&self.serving,&body){
            let port=link.upgrade().ok_or("SUB detached")?;
            let o=port.publish_order(key,crate::session::wiring::sub::Publish::Validated)
                .map_err(|_|"SUB validation")?;
            self.line.accept(o.at_us,o.seq)?
        }else{order};
        self.line.emit(order.at_us,json!({"kind":"GateInput","key":self.plan.key(Some(self.v),"visual",key.0,Some(key.1)),
            "order":order,"validation":validation,"valid":body.is_some()}));
        self.video.insert(key,body.map(|b|(b,validation)));
        self.resolve(key,order)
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
        let arm=self.arm.ok_or("no reader")?;
        let order=self.advance()?;
        if self.out.closed{return Err("closed")}
        let b=make(order)?;
        self.advance()?;
        let tier=b.tier;
        if !arm.public(self.v) && (b.request!=2*tier as u64 || b.lower!=(0,0)){return Err("persistent binding")}
        self.out.install(b,self.plan.limit())?;
        for i in 0..self.plan.count(){self.resolve((i,tier),order)?;}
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
        *self.tick_live.lock().map_err(|_|"tick permission")?=false;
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

#[test]
fn stale_settlement_writes_nothing(){
    use std::sync::atomic::{AtomicUsize,Ordering::SeqCst};
    #[derive(Default)]
    struct Log(AtomicUsize);
    impl Capture for Log {
        fn now(&self)->u64{20_000_001}
        fn record(&self,_:u64,_:Value)->Ref{
            Ref{role:"relay".into(),seq:self.0.fetch_add(1,SeqCst) as u64}
        }
        fn sha256(&self,_:&[u8])->String{"a".repeat(64)}
    }
    let log=Arc::new(Log::default());
    let mut frame=[[0;2];16];
    frame[..12].fill([201,1]);
    let plan=Plan::new(1,20_000_000,"a".repeat(64),Fixture::Comparison,Some(Arm::Full),
        &[frame;15],0).unwrap();
    let mut relay=Relay::new(plan,1,log.clone()).unwrap();
    relay.scheduled(0).unwrap();
    let before=log.0.load(SeqCst);
    assert_eq!(relay.settle(0,20_000_000,true),Err("clock regression"));
    assert_eq!(log.0.load(SeqCst),before,"irreversible record before order validation");
}
