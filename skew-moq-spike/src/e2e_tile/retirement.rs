//! Bounded receive-route ownership, separate from the 40 active subscriptions.
use anyhow::{ensure,Result};
use std::collections::BTreeMap;
pub const ROUTE_LIMIT:usize=64;
pub const ROUTE_DRAIN_US:u64=400_000;

pub struct RetainedRoutes<K,T> {routes:BTreeMap<K,(u64,T)>,horizon:u64,peak:usize}
impl<K:Ord+Clone,T> RetainedRoutes<K,T> {
    pub fn new(horizon:u64)->Self {Self {routes:BTreeMap::new(),horizon,peak:0}}
    pub fn len(&self)->usize {self.routes.len()}
    pub fn is_empty(&self)->bool {self.routes.is_empty()}
    pub fn peak(&self)->usize {self.peak}
    pub fn set_horizon(&mut self,horizon:u64) {
        self.horizon=horizon;
        for (deadline,_) in self.routes.values_mut(){*deadline=(*deadline).min(horizon);}
    }
    /// The caller sends UNSUBSCRIBE before inserting and treats failure as a
    /// measurement error. Ownership cannot exceed the registered 64-route cap.
    pub fn retain(&mut self,key:K,cut_us:u64,route:T)->Result<()> {
        ensure!(!self.routes.contains_key(&key),"duplicate retained receive route");
        ensure!(self.routes.len()<ROUTE_LIMIT,"retained receive route limit exceeded");
        self.routes.insert(key,(cut_us.saturating_add(ROUTE_DRAIN_US).min(self.horizon),route));
        self.peak=self.peak.max(self.routes.len());Ok(())
    }
    pub fn expire(&mut self,now:u64)->Vec<T> {
        let due:Vec<_>=self.routes.iter().filter(|(_, (deadline,_))|*deadline<=now).map(|(key,_)|key.clone()).collect();
        due.into_iter().map(|key|self.routes.remove(&key).unwrap().1).collect()
    }
}
