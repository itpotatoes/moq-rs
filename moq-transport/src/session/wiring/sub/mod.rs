//! Opt-in I2 bindings. The ordinary I1 paths keep their original setup.
//! Only a SUB viewer-0 session has a dynamic visual plane. A single owner
//! multiplexes its controls and raw streams. No waiting worker per name.
use super::*;
use crate::{coding::{Location, TrackNamespace}, i1::{g, gate::Key}, message::{FilterType, GroupOrder, SubscriptionFilter}, serve};
use std::collections::VecDeque;

mod relay;
mod viewer;
mod input;
mod setup;
pub(in crate::session) use input::MediaReader;
mod barrier;
pub use barrier::Signal;
pub(super) use barrier::Barrier;
pub use viewer::Change;
#[cfg(test)]
pub(super) mod tests;

#[derive(Debug,Clone,Copy,Eq,PartialEq,serde::Serialize)]
pub enum Start { AbsoluteStart, LargestObject }

#[derive(Debug,Clone,Copy,Eq,PartialEq)]
pub enum Profile {
    Persistent,
    Sub(Start),
}

impl Start {
    fn params(self, target:usize)->Result<KeyValuePairs>{
        if target>=420 {return Err(SessionError::WrongSize);}
        let mut p=KeyValuePairs::default();
        p.set_forward(true);
        p.set_subscriber_priority(128);
        p.set_subscription_filter(&match self {
            Self::AbsoluteStart=>SubscriptionFilter{filter_type:FilterType::AbsoluteStart,
                start_location:Some(Location::new(target as u64,0)),end_group_id:None},
            Self::LargestObject=>SubscriptionFilter::largest_object(),
        })?;
        p.set_group_order(GroupOrder::Publisher);
        Ok(p)
    }

    pub(super) fn decode(self,m:&message::Subscribe)->Result<(u8,SubscribeInfo)> {
        let t=wire::tier(m.track_name.as_ref()).map_err(|_|SessionError::RoleViolation)?;
        let info=SubscribeInfo::new_from_subscribe(m)?;
        let target=info.start_location.map_or(0,|p|p.group_id as usize);
        if t==0 || m.id==0 || m.id==18 || m.id%2!=0 || m.id>6722 || m.params!=self.params(target)? {
            return Err(SessionError::RoleViolation);
        }
        Ok((t,info))
    }
}

pub(super) struct Port {
    life_b:AtomicBool,
    decision:Mutex<()>,
    start: Option<Start>,
    count:usize,
    state: Mutex<State>,
    clock: Mutex<Clock>,
    setup:Mutex<setup::Setup>,
    ready: tokio::sync::Notify,
}

#[derive(Default)]
struct Clock { sequence:u64, last_us:u64, shared:Option<crate::i1::dispatch::Sink> }

#[derive(Default)]
pub(super) struct State {
    relay:relay::Relay,
    viewer:viewer::Viewer,
    reports:usize,
    retired:bool,
}

#[derive(Clone,Copy,Debug,serde::Serialize)]
pub struct Order {
    pub at_us:u64,
    pub seq:u64,
}

impl Clock {
    fn begin(&mut self,l:&Link)->Result<Order>{
        if let Some(s)=&self.shared{
            let (at_us,seq)=s.ordered(self.sequence);
            if at_us<self.last_us || seq<=self.sequence{return Err(SessionError::Internal);}
            self.last_us=at_us;
            self.sequence=seq;
            return Ok(Order{at_us,seq});
        }
        self.next(l.now())
    }
    fn next(&mut self,at_us:u64)->Result<Order>{
        if at_us<self.last_us{return Err(SessionError::Internal);}
        self.last_us=at_us;
        self.sequence+=1;
        Ok(Order{at_us,seq:self.sequence})
    }
}

impl State {
    fn stamp(&mut self,l:&Link)->Result<Order>{
        let order=l.control_order()?.ok_or(SessionError::RoleViolation)?;
        self.relay.expire(l,order);
        Ok(order)
    }
}

impl Link {
    /// Call once before establish on *both* sides. The caller supplies the
    /// reviewed mode. No runtime negotiation or performance-based fallback.
    pub fn configure_i2(&self,profile:Profile)->Result<()>{
        if self.native.get().is_some() || self.barrier.get().is_some() || self.drain<17_000_000 {return Err(SessionError::RoleViolation);}
        let start=match (profile,self.viewer) {
            (Profile::Sub(s),Some(0))=>Some(s),
            _=>None,
        };
        self.i2.set(Port{life_b:false.into(),decision:Default::default(),start,count:420,clock:Default::default(),setup:Default::default(),state:Default::default(),ready:Default::default()}).map_err(|_|SessionError::Duplicate)
    }

    // Queue, FIFO and gate operations take this short endpoint order at
    // the operation itself. Never hold it across a suspension.
    pub(in crate::session) fn control_order(&self)->Result<Option<Order>>{
        self.i2.get().map(|p|p.clock.lock().unwrap().begin(self)).transpose()
    }
    pub(in crate::session) fn ordered_action<T>(&self,action:impl FnOnce()->T)->Result<(T,Option<Order>)>{
        let mut clock=self.i2.get().map(|p|p.clock.lock().unwrap());
        let result=action();
        let order=clock.as_mut().map(|c|c.begin(self)).transpose()?;
        Ok((result,order))
    }

    pub(in crate::session) async fn dequeue(&self,q:&mut Queue<Message>)->Result<Option<Message>>{
        use std::future::{Future,poll_fn};
        let pop=q.pop();
        tokio::pin!(pop);
        poll_fn(|cx|{
            let _queue=self.queue.lock().unwrap();
            let mut clock=self.i2.get().map(|p|p.clock.lock().unwrap());
            let msg=std::task::ready!(pop.as_mut().poll(cx));
            let order=clock.as_mut().map(|c|c.begin(self)).transpose()?;
            drop(clock);
            if let Some(m)=&msg {self.control_at("dequeue",m,order);}
            std::task::Poll::Ready(Ok(msg))
        }).await
    }

    pub(super) fn output_guard(&self)->Option<std::sync::MutexGuard<'_,State>>{
        self.port(true).ok().map(|p|p.state.lock().unwrap())
    }

    pub fn request_limit(&self)->u64 {if self.i2.get().is_some_and(|p|p.count==420){8192}else{100}}
    pub fn report_alias(&self)->u64 {if self.dynamic().is_some(){18}else{66}}

    pub fn namespace(&self,report:bool)->TrackNamespace {
        if self.i2.get().is_none(){return wire::namespace(self.observer.run,report);}
        TrackNamespace::from_utf8_path(&format!("i2/{:016x}/{}",self.observer.run,if report{"reports"}else{"media"}))
    }

    pub(in crate::session) fn dynamic(&self)->Option<Start>{self.i2.get()?.start}
    fn port(&self,relay:bool)->Result<&Port>{
        self.i2.get().filter(|p|p.start.is_some() && self.relay==relay).ok_or(SessionError::RoleViolation)
    }
    pub fn sub_destination(&self)->Option<Arc<Link>>{self.serving.get()?.upgrade()}
    pub fn i2_count(&self)->usize{self.i2.get().unwrap().count}
    pub fn i2_epoch(&self)->u64 {self.t0()}
    fn t0(&self)->u64 {self.drain-(self.i2.get().map_or(420,|p|p.count) as u64*1_000_000/30+3_000_000)}

    pub fn prepare_i2(&self,plan:&crate::i1::dispatch::Plan,start:Option<Start>)->Result<()>{
        use crate::i1::dispatch::Arm;
        if self.observer.run!=plan.run || self.drain!=plan.drain() || self.native.get().is_some()
            || self.viewer.is_some_and(|v|v>=plan.viewer_count()) ||
            (plan.arm()==Some(Arm::Sub))!=start.is_some(){return Err(SessionError::RoleViolation);}
        if plan.count()==420{
            self.configure_i2(start.map_or(Profile::Persistent,Profile::Sub))?;
        }else{
            self.i2.set(Port{life_b:(plan.fixture()==crate::i1::dispatch::Fixture::LifeB).into(),decision:Default::default(),start:None,count:plan.count(),clock:Default::default(),setup:Default::default(),
                state:Default::default(),ready:Default::default()}).map_err(|_|SessionError::Duplicate)?;
        }
        self.install_catalogue(Arc::new(plan.table().clone()))?;
        self.enable_i2_meter()
    }

    pub fn attach_i2_gate(&self,gate:Arc<Mutex<crate::i1::dispatch::Relay>>)->Result<()>{
        if !self.relay || self.viewer.is_none() || self.dynamic().is_some() || self.i2.get().is_none(){
            return Err(SessionError::RoleViolation);
        }
        self.dispatch.set(gate).map_err(|_|SessionError::Duplicate)
    }
    pub fn share_dispatch_order(&self,sink:crate::i1::dispatch::Sink)->Result<()>{
        let mut clock=self.i2.get().ok_or(SessionError::RoleViolation)?.clock.lock().unwrap();
        if clock.sequence!=0 || clock.shared.is_some(){return Err(SessionError::Duplicate);}
        clock.shared=Some(sink);
        Ok(())
    }
    pub fn attach_sub_publication(&self,down:&Arc<Link>)->Result<()>{
        if !self.relay || self.viewer.is_some() || !Arc::ptr_eq(&self.observer,&down.observer){
            return Err(SessionError::RoleViolation);
        }
        down.port(true)?;
        self.serving.set(Arc::downgrade(down)).map_err(|_|SessionError::Duplicate)
    }
    pub fn decision_guard(&self)->std::sync::MutexGuard<'_,()>{
        self.i2.get().unwrap().decision.lock().unwrap()
    }
    pub fn sub_names(&self)->Result<BTreeMap<u8,u64>>{
        Ok(self.port(false)?.state.lock().unwrap().viewer.names())
    }

    /// Synchronous W2 order port. Callbacks must not suspend or re-enter.
    pub fn i2_ordered<T>(&self,apply:impl FnOnce(Order)->Result<T>)->Result<T>{
        let mut s=self.i2.get().ok_or(SessionError::RoleViolation)?.state.lock().unwrap();
        apply(s.stamp(self)?)
    }
}
pub use relay::{JoinInput, Publish};


impl Link {
    pub(in crate::session) fn sub_control(&self,msg:&Message)->bool {
        if self.dynamic().is_none(){return false;}
        let id=match msg {
            Message::Subscribe(m)=>m.id,
            Message::SubscribeOk(m)=>m.id,
            Message::Unsubscribe(m)=>m.id,
            Message::RequestError(m)=>m.id,
            Message::PublishDone(m)=>m.id,
            _=>return false,
        };
        id!=0 && id!=self.report_alias()
    }
}

/// S3 control/track permits per local I2 session, held through join.
pub const I2_CONTROL_TASKS: usize = 1024;

#[derive(Default)]
pub(super) struct Tasks {
    serial:u64,
    control:usize,
    outgoing:usize,
}

/// Hold a control permit through join, including cancelling and ending.
/// A uni handler holds its permit until its direct future is dropped.
pub struct TaskPermit {
    link:Arc<Link>,
    id:u64,
    outgoing:bool,
}

impl Link {
    pub fn task_permit(self:&Arc<Self>,kind:&'static str)->Result<TaskPermit>{
        self.permit(kind,false)
    }
    pub(super) fn permit(self:&Arc<Self>,kind:&'static str,outgoing:bool)->Result<TaskPermit>{
        let mut t=self.tasks.lock().unwrap();
        let (live,limit)=if outgoing{(&mut t.outgoing,16384)}
            else if self.i2.get().is_some(){(&mut t.control,I2_CONTROL_TASKS)}
            else{(&mut t.control,256)};
        if *live>=limit{return Err(SessionError::TooManyRequests);}
        *live+=1;
        let count=*live;
        t.serial+=1;
        let id=t.serial;
        if self.i2.get().is_some(){
            self.event(json!({"kind":"sub_task","action":"birth","work":kind,"id":id,"uni":outgoing,"count":count}));
        }
        Ok(TaskPermit{link:self.clone(),id,outgoing})
    }
}
impl Drop for TaskPermit {
    fn drop(&mut self){
        let mut t=self.link.tasks.lock().unwrap();
        let live=if self.outgoing{&mut t.outgoing}else{&mut t.control};
        *live-=1;
        if self.link.i2.get().is_some(){
            self.link.event(json!({"kind":"sub_task","action":"free","id":self.id,"uni":self.outgoing,"count":*live}));
        }
    }
}

// Distinct from drain, generic output failure and delivery timeout.
pub(super) const SUB_RESET:u32=0x10e;
impl Link {
    // Only provisional. W4 must reconcile the native read_error and stream
    // with the sealed relay's cancellation, exact object and incarnation.
    pub(super) fn pending_v1_reset(&self,raw:u64,error:&SessionError)->bool{
        matches!(error,SessionError::Serve(serve::ServeError::Closed(0x10c))) &&
            self.i2.get().is_some_and(|p|p.life_b.load(Ordering::Acquire)) &&
            !self.relay && self.viewer==Some(1) &&
            self.cursors.lock().unwrap().get(&raw).copied().unwrap_or_default()==0
    }
    pub(super) fn sub_reset(&self,raw:u64,error:&SessionError)->bool{
        self.dynamic().is_some() && !self.relay &&
            matches!(error,SessionError::Serve(serve::ServeError::Closed(c)) if *c==SUB_RESET as u64) &&
            !self.rx.lock().unwrap().get(&0).is_some_and(|tick|tick.life.ids.contains(&raw))
    }
}

#[cfg(test)]
impl Link {
    pub(super) fn admission_busy(&self)->bool {
        matches!(self.port(true).unwrap().state.try_lock(),Err(std::sync::TryLockError::WouldBlock))
    }
}
