//! Opt-in I2 bindings. The ordinary I1 paths keep their original setup.
//! Only a SUB viewer-0 session has a dynamic visual plane. A single owner
//! multiplexes its controls and raw streams. No waiting worker per name.
use super::*;
use crate::{coding::{Location, TrackNamespace}, i1::{g, gate::Key}, message::{FilterType, GroupOrder, SubscriptionFilter}, serve};
use std::collections::VecDeque;

mod relay;
#[cfg(test)]
mod tests;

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
    start: Option<Start>,
    state: Mutex<State>,
    ready: tokio::sync::Notify,
}

#[derive(Default)]
struct State {
    sequence:u64,
    last_us:u64,
    relay:relay::Relay,
}

#[derive(Clone,Copy,Debug,serde::Serialize)]
pub struct Order {
    pub at_us:u64,
    pub seq:u64,
}

impl State {
    fn stamp(&mut self,l:&Link)->Result<Order>{
        let at_us=l.now();
        if at_us<self.last_us{return Err(SessionError::Internal);}
        self.last_us=at_us;
        self.sequence+=1;
        Ok(Order{at_us,seq:self.sequence})
    }
}

impl Link {
    /// Call once before establish on *both* sides. The caller supplies the
    /// reviewed mode. No runtime negotiation or performance-based fallback.
    pub fn configure_i2(&self,profile:Profile)->Result<()>{
        if self.native.get().is_some() || self.drain<17_000_000 {return Err(SessionError::RoleViolation);}
        let start=match (profile,self.viewer) {
            (Profile::Sub(s),Some(0))=>Some(s),
            _=>None,
        };
        self.i2.set(Port{start,state:Default::default(),ready:Default::default()}).map_err(|_|SessionError::Duplicate)
    }

    pub fn request_limit(&self)->u64 {if self.i2.get().is_some(){8192}else{100}}
    pub fn report_alias(&self)->u64 {if self.dynamic().is_some(){18}else{66}}

    pub fn namespace(&self,report:bool)->TrackNamespace {
        if self.i2.get().is_none(){return wire::namespace(self.observer.run,report);}
        TrackNamespace::from_utf8_path(&format!("i2/{:016x}/{}",self.observer.run,if report{"reports"}else{"media"}))
    }

    pub(in crate::session) fn dynamic(&self)->Option<Start>{self.i2.get()?.start}
    fn port(&self,relay:bool)->Result<&Port>{
        self.i2.get().filter(|p|p.start.is_some() && self.relay==relay).ok_or(SessionError::RoleViolation)
    }
    fn t0(&self)->u64 {self.drain-17_000_000}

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
