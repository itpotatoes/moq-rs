//! I2 role entry points after a verified release. No CLI or implicit release.
//! W3 owns session setup and actual writer/reader tasks. W8 owns authorization.
use super::{checked,media,now,retain,until,wire,Tracks};
use anyhow::{ensure,Context,Result};
use bytes::Bytes;
use moq_transport::{i1::{self,dispatch::*},serve::SubgroupWriter};
use serde_json::{json,Value};
use sha2::{Digest,Sha256};
use std::{sync::{Arc,Mutex},time::Duration};
mod barrier;
pub use barrier::Barrier;

/// W4 allocates the journal sequence even when a row cannot be persisted.
pub struct Recorder(pub Arc<dyn Fn(u64,Value)->Ref+Send+Sync>);
impl Capture for Recorder{
    fn now(&self)->u64{now()}
    fn record(&self,at:u64,row:Value)->Ref{(self.0)(at,row)}
    fn sha256(&self,data:&[u8])->String{format!("{:x}",Sha256::digest(data))}
}

/// Session setup order. A source never learns any viewer's membership.
#[derive(Debug,PartialEq,Eq)]
pub struct Setup{
    pub proxy:bool,pub media:Vec<(u64,u8)>,pub publish:Option<u64>,pub limit:u64
}
impl Setup{
    pub fn for_peer(p:&Plan,v:Option<u8>)->Result<Self>{
        let (media,publish)=match v{
            None=>{
                ensure!(p.fixture()!=Fixture::Pressure,"no upstream");
                ((0..33).map(|tier|(2*tier as u64+1,tier)).collect(),None)
            }
            Some(v)=>{
                let (tiers,id)=checked(p.setup(v))?;
                (tiers.into_iter().enumerate().map(|(n,t)|(2*n as u64,t)).collect(),Some(id))
            }
        };
        Ok(Self{proxy:v==Some(0) && !matches!(p.fixture(),Fixture::LifeA|Fixture::LifeB),
            media,publish,limit:p.limit()})
    }
}

/// Synchronous W3 controls and W4 meter hooks under the Local lock.
/// Queuing never awaits an OK. E includes pending names and excludes terminals.
pub trait ViewerWire:Send+'static{
    fn decision_link(&self)->Option<Arc<moq_transport::session::wiring::Link>>{None}
    fn names(&self)->Names;
    fn enqueue(&mut self,_id:u64,_j:usize,_bytes:&Bytes,_fifo:&mut SubgroupWriter)->Option<i1::Result<Order>>{None}
    fn controls(&mut self,intent:&Intent,next:&mut dyn FnMut()->i1::Result<Order>)->i1::Result<()>;
    fn meter(&mut self,publish:u64,j:usize,length:usize)->i1::Result<()>;
}
pub struct Viewer<W> {
    pub local:Local,pub wire:W,pub fifo:SubgroupWriter,
}
impl<W:ViewerWire> Viewer<W>{
    pub fn sample(&mut self,j:usize,mask:u16)->i1::Result<()>{
        self.local.sample_ordered(j,mask,|id,j,bytes|{
            if let Some(result)=self.wire.enqueue(id,j,&bytes,&mut self.fifo){return result.map(Some);}
            self.wire.meter(id,j,bytes.len())?;
            self.fifo.write(bytes).map(|_|None).map_err(|_|"FIFO")
        })
    }
    pub fn decision(&mut self,i:usize)->i1::Result<Intent>{
        let link=self.wire.decision_link();
        let _transition=link.as_ref().map(|l|l.decision_guard());
        let names=self.wire.names();
        self.local.decision(i,&names,|intent,order|self.wire.controls(intent,order))
    }
}
/// Producer errors never terminate the schedule or the decision task.
/// Caller keeps FIFO and session ownership through the close target.
pub async fn viewer<W:ViewerWire>(p:Arc<Plan>,v:u8,state:Arc<Mutex<Viewer<W>>>,masks:Vec<u16>)->Result<()>{
    ensure!(masks.len()==p.count(),"private projection");
    let sub=checked(p.setup(v))?.1==18;
    let local=state.clone();
    let schedule=p.clone();
    let reports=async move{
        let mut status=Ok(());
        for (j,mask) in masks.into_iter().enumerate(){
            until(schedule.due(j)).await;
            retain(&mut status,checked(local.lock().unwrap().sample(j,mask)));
        }
        status
    };
    let controls=async {
        let mut status=Ok(());
        if sub{
            for i in 0..p.count(){
                until(p.due(i)+1).await;
                retain(&mut status,checked(state.lock().unwrap().decision(i)).map(drop));
            }
        }
        status
    };
    media::join_generators(controls,reports).await
}

/// Source or the one-session pressure producer. Tracks are attached by W3
/// before release. Picture serialization never holds the tick lock on await.
pub async fn source(p:Arc<Plan>,sink:Sink,tracks:Arc<Mutex<Tracks>>,barrier:Option<Barrier>)->Result<()>{
    ensure!(barrier.is_some()==(p.fixture()==Fixture::LifeB),"B channel scope");
    ensure!(barrier.as_ref().is_none_or(|b|b.bound_to(&p)),"foreign B channel");
    let (t,count)=(p.t0,p.count());
    let record=sink.clone();
    let plan=p.clone();
    let ticks=tracks.clone();
    let tick_task=async move{
        let mut status=Ok(());
        for j in 0..3*count{
            let obj=wire::Media{tier:0,index:j,length:wire::tick_len(j),t0:t};
            until(obj.scheduled()).await;
            #[cfg(test)]
            if super::TEST_SCHEDULE.get().is_some(){
                while j>=super::TEST_TICKS.get(){tokio::task::yield_now().await;}
            }
            let stamp=record.now();
            plan.generation(&record,None,"tick",j,stamp);
            retain(&mut status,media::emit(&ticks,obj,stamp));
        }
        status
    };
    let pictures=async{
        let mut status=Ok(());
        for i in 0..count{
            until(p.due(i)).await;
            let stamp=sink.now();
            p.generation(&sink,None,"picture",i,stamp);
            for obj in media::picture(p.table(),t,i,p.fixture()==Fixture::Pressure){
                let key=(i,obj.tier);
                let result=if let Some(b)=barrier.as_ref().filter(|b|b.matches(key)){
                    match checked(obj.encode(stamp)){
                        Ok(bytes)=>b.hold(&tracks,key,bytes).await,
                        Err(e)=>Err(e)
                    }
                }else{media::emit(&tracks,obj,stamp)};
                retain(&mut status,result);
            }
        }
        status
    };
    let status=media::join_generators(pictures,tick_task).await;
    until(p.due(count)+450_000).await;
    let mut tracks=tracks.lock().unwrap();
    if status.is_err(){tracks.account_skipped(count,p.table());}
    tracks.finish();
    status
}

/// W3 calls on each ordered report. Never sleep holding a relay mutex.
pub async fn report(relay:&Mutex<Relay>,v:u8,wire:u64,local:u64,bytes:&[u8],read:u64,refs:Receipt)->Result<()>{
    loop {
        let result=checked(relay.lock().unwrap().receive_report(v,wire,local,bytes,read,refs.clone()))?;
        match result{
            CommitResult::DeferredUntil(t)=>until(t).await,
            _=>return Ok(())
        }
    }
}
/// One ordered W3 consumer, independent of the visual store. No tick waits
/// for a previous anchor's computation. There is at most one queued item
/// per scheduled picture per viewer. Join all owners, including on error.
pub struct TickDriver {
    #[cfg(test)]
    siblings:Vec<Arc<Mutex<Relay>>>,
    input:Arc<Mutex<Ticks>>,
    queues:Vec<tokio::sync::mpsc::Sender<(usize,Registration)>>,
    tasks:tokio::task::JoinSet<Result<()>>,
    status:Result<()>,
}
impl TickDriver {
    pub fn new(hub:&Fanout)->Self{
        let input=hub.tick_input();
        let mut tasks=tokio::task::JoinSet::new();
        let mut queues=Vec::new();
        for _viewer in 0..3{
            let (tx,mut rx)=tokio::sync::mpsc::channel::<(usize,Registration)>(420);
            queues.push(tx);
            tasks.spawn(async move{
                let mut status=Ok(());
                while let Some((i,registration))=rx.recv().await{
                    #[cfg(test)]
                    while _viewer>=super::TEST_ANCHORS.get(){tokio::task::yield_now().await;}
                    retain(&mut status,continue_anchor(i,registration).await);
                }
                status
            });
        }
        Self{input,queues,tasks,status:Ok(()),
            #[cfg(test)]
            siblings:(0..3).map(|v|hub.viewer(v).unwrap()).collect(),
        }
    }
    pub fn tick(&mut self,j:usize,bytes:Bytes,wire:u64,local:u64,read:Read,
        forward:impl FnMut(u8,usize,Bytes)->i1::Result<()>)->Result<()>{
        // Exercise the real try_lock miss. Release contention before
        // queuing the deferred registrations, without holding across await.
        #[cfg(test)]
        let _busy=self.siblings.iter().skip(super::TEST_ANCHORS.get())
            .map(|s|s.lock().unwrap()).collect::<Vec<_>>();
        let (work,writers)=checked(self.input.lock().unwrap().submit(j,bytes,wire,local,read,forward))?;
        retain(&mut self.status,checked(writers));
        for (v,registration) in work.into_iter().enumerate(){
            if self.queues[v].try_send((j/3,registration)).is_err(){
                retain(&mut self.status,Err(anyhow::anyhow!("anchor queue")));
            }
        }
        checked(writers)
    }
    pub async fn finish(self)->Result<()>{
        drop(self.queues);
        settle(self.tasks,self.status).await
    }
}

async fn continue_anchor(i:usize,registration:Registration)->Result<()>{
    if let Some(owner)=checked(registration.register())?{
        let wait=owner.lock().unwrap().seal_after(i);
        if let Some(t)=wait{until(t).await;}
        checked(owner.lock().unwrap().finish_anchor(i))?;
    }
    Ok(())
}

async fn settle(mut tasks:tokio::task::JoinSet<Result<()>>,mut status:Result<()>)->Result<()>{
    while let Some(result)=tasks.join_next().await{
        retain(&mut status,result.context("viewer task").and_then(|r|r));
    }
    status
}

/// Absolute G and J wakeups continue after a writer exits. SUB installation
/// stays available to D. Negative coverage is supplied independently by W4.
pub async fn relay(p:Arc<Plan>,owner:Arc<Mutex<Relay>>,covered:impl Fn(usize)->Option<u64>)->Result<()>{
    let a1=matches!(p.arm(),Some(Arm::Relay|Arm::Fresh));
    let mut events=Vec::new();
    for i in 0..p.count(){
        if !a1{events.push((p.due(i)+1,i,false));}
        events.push((p.due(i)+150_001,i,true));
    }
    events.sort_unstable();
    let mut unresolved=Vec::new();
    for (at,i,expiry) in events{
        until(at).await;
        if !expiry{checked(owner.lock().unwrap().scheduled(i))?;}
        else if a1{
            let proof=covered(i);
            let mut gate=owner.lock().unwrap();
            if checked(gate.shadow(i,proof))?.is_none() && !gate.activated(i) && gate.intent(i).is_none(){
                unresolved.push(i);
            }
        }else{checked(owner.lock().unwrap().advance())?;}
    }
    until(p.drain()+1).await;
    // A late diagnostic anchor or continuous receive coverage can arrive
    // after the expiry callback. Never backdate or execute a missed choice.
    for i in unresolved{
        let proof=covered(i);
        checked(owner.lock().unwrap().shadow(i,proof))?;
    }
    checked(owner.lock().unwrap().advance())?;
    Ok(())
}

/// W8 release callback for a prepared four-session relay. No dependency
/// between viewer clocks, and all three owners settle even on one failure.
pub async fn relay_roles(p:Arc<Plan>,hub:&Mutex<Fanout>,
    covered:impl Fn(u8,usize)->Option<u64>+Send+Sync+'static)->Result<()>{
    let owners={
        let hub=hub.lock().unwrap();
        [checked(hub.viewer(0))?,checked(hub.viewer(1))?,checked(hub.viewer(2))?]
    };
    let mut tasks=tokio::task::JoinSet::new();
    let covered=Arc::new(covered);
    for (v,owner) in owners.into_iter().enumerate(){
        let (p,covered)=(p.clone(),covered.clone());
        tasks.spawn(async move{relay(p,owner,|i|covered(v as u8,i)).await});
    }
    settle(tasks,Ok(())).await
}
