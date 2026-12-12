//! External diagnostics. Nothing here is available to a chooser.
use crate::*;
use serde::{Serialize,Deserialize};
use std::collections::BTreeMap;

#[derive(Debug,Clone,Default,PartialEq,Eq,Serialize,Deserialize)]
pub struct Coverage {
    pub terminal_lag_us: Option<u64>, pub closed_interval_bytes:u64,
    pub closed_interval_objects:u64, pub covered:bool, pub unserved:u64,
}

#[derive(Debug,Clone,Default,PartialEq,Eq,Serialize,Deserialize)]
pub struct LayerStats {
    pub probes:u64, pub fitting:u64, pub eligible:u64, pub eligible_fitting:u64,
    pub chosen:u64, pub max_wait_us:u64,
}

#[derive(Debug,Clone,Default,PartialEq,Eq,Serialize,Deserialize)]
pub struct Diagnostics {
    pub mandatory:[Coverage;2], pub optional_by_layer:[LayerStats;2],
    pub open_attempts:u64, pub starts:u64, pub accepted_prefixes:u64,
    pub max_pending_writes:usize,
    /// Keys retired from the queue without admission (expired, cancelled or
    /// shut down), per class, and their longest enqueue-to-retirement wait.
    /// Admitted waits are reported separately in `Summary.max_wait_us`.
    pub censored:[u64;3], pub censored_wait_us:[u64;3],
}

pub(crate) struct Monitor {
    schedule:BTreeMap<u32,(Class,u64,u32)>,
    writing:std::collections::BTreeSet<PermitId>,
    queued:BTreeMap<u32,u64>,
    stats:Diagnostics,
}

impl Monitor {
    pub fn new(plan:&Plan) -> Self {
        let schedule=plan.objects.iter().map(|x|
            (x.part.id,(x.part.class(),x.release_us,x.part.w))).collect();
        Self {schedule,writing:Default::default(),queued:Default::default(),stats:Diagnostics::default()}
    }

    pub fn transition(&mut self,b:&Batch) {
        for action in &b.actions {
            match action {
                Action::Open(_) => self.stats.open_attempts+=1,
                Action::Start(k) => {
                    self.stats.starts+=1;
                    self.writing.insert(*k);
                    self.stats.max_pending_writes=self.stats.max_pending_writes.max(self.writing.len());
                }
                Action::AcceptedPrefix(..) => self.stats.accepted_prefixes+=1,
                Action::Completion(k,..) => {self.writing.remove(k);}
                Action::Enqueue(id) => {self.queued.insert(*id,b.t_us);}
                Action::Retire(id,end) => {
                    let (class,release,_) = self.schedule[id];
                    if let Some(since) = self.queued.remove(id) {
                        let j = class as usize;
                        self.stats.censored[j] += 1;
                        self.stats.censored_wait_us[j] = self.stats.censored_wait_us[j].max(b.t_us-since);
                    }
                    if class==Class::Optional {continue}
                    let c=&mut self.stats.mandatory[class as usize];
                    if matches!(end,End::Settled(_)) {
                        c.terminal_lag_us=Some(c.terminal_lag_us.unwrap_or(0).max(b.t_us-release));
                    } else { c.unserved+=1; }
                }
                _ => {}
            }
        }
    }

    pub fn decision(&mut self,d:&Decision) {
        if let Some(a)=d.recommended {self.queued.remove(&a.token.id);}
        if let Some(e)=d.evaluations.get(d.driver as usize) {
            for c in &e.candidates {
                let s=&mut self.stats.optional_by_layer[c.part.layer as usize-1];
                s.probes+=1;
                s.fitting+=c.fit as u64;
                s.eligible+=c.eligible as u64;
                s.eligible_fitting+=(c.eligible && c.fit) as u64;
                s.chosen+=(e.choice.chosen==Some(c.part.id)) as u64;
                s.max_wait_us=s.max_wait_us.max(d.t_us-self.schedule[&c.part.id].1);
            }
        }
    }

    /// For each mandatory class use the maximum observed release-to-terminal
    /// lag as L. A closed interval includes both endpoints, even if L is zero.
    pub fn finish(&mut self,pools:Pools) -> Diagnostics {
        for (index,c) in self.stats.mandatory.iter_mut().enumerate() {
            let Some(lag)=c.terminal_lag_us else {continue};
            let mut times:Vec<_>=self.schedule.values().filter(|x|x.0 as usize==index)
                .map(|x|(x.1,x.2 as u64)).collect();
            times.sort_unstable();
            let (mut start,mut bytes)=(0,0);
            for (i,&(t,w)) in times.iter().enumerate() {
                bytes+=w;
                while t-times[start].0>lag {
                    bytes-=times[start].1;
                    start+=1;
                }
                c.closed_interval_bytes=c.closed_interval_bytes.max(bytes);
                c.closed_interval_objects=c.closed_interval_objects.max((i+1-start) as u64);
            }
            let p=pools[index];
            c.covered=c.unserved==0 && p.bytes>=c.closed_interval_bytes &&
                p.objects.min(p.streams) as u64>=c.closed_interval_objects;
        }
        self.stats.clone()
    }
}
