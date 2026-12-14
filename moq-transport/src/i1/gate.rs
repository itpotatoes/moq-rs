//! Synchronous transitions only. Poll callbacks must be nonblocking and run
//! under the viewer lock. There is no ability to wait on ingress from a tick.
use super::{g, Result};
use serde::Serialize;
use std::collections::{BTreeMap, BTreeSet};
use bytes::Bytes;

pub type Key = (usize, u8); // picture, visual tier
type Rank = (u64, usize, usize, u64, Key);

/// One declared-size store upstream of fan-out. Only an intact validated
/// store can yield a handle. Late registrants get the same allocation.
pub struct Ingress {
    key: Key,
    size: usize,
    buf: Vec<u8>,
    last: u64,
    complete: Option<u64>,
    terminal: Option<IngressResult>,
}

pub type IngressResult = std::result::Result<Validated, Failure>;

/// The source owns both terminal transitions. A viewer cannot manufacture
/// a failure or substitute its own attachment time for the source timestamp.
#[derive(Clone)]
pub struct Failure {
    key: Key,
    size: usize,
    at: u64,
    pub cause: &'static str,
}

#[derive(Clone)]
pub struct Validated {
    key: Key,
    bytes: Bytes,
    complete: u64,
    valid: u64,
}

impl Validated {
    pub(super) fn shared_bytes(&self) -> Bytes { self.bytes.clone() }
    pub(super) fn attest(media:super::wire::Media, body:Bytes, wire:u64, local:u64, complete:u64,
                         clock:impl FnOnce()->u64)->Result<(Self,u64)> {
        let generation=media.validate(wire,local,&body,complete)?;
        let valid=clock();
        if valid<complete {return Err("validation order");}
        Ok((Self{key:(media.index,media.tier),bytes:body,complete,valid},generation))
    }
}
impl Ingress {
    pub fn new(key: Key, size: usize) -> Result<Self> {
        if !(33..=262144).contains(&size) {return Err("declared visual length");}
        Ok(Self {key, size, buf:Vec::with_capacity(size), last:0, complete:None, terminal:None})
    }
    pub fn append(&mut self, bytes: &[u8], stamp: u64) -> Result<()> {
        if self.terminal.is_some() || self.complete.is_some() || bytes.len() > self.size-self.buf.len() {
            return Err("invalid ingress span");
        }
        self.advance(stamp)?;
        self.buf.extend_from_slice(bytes);
        if self.buf.len() == self.size {self.complete = Some(stamp);}
        Ok(())
    }
    pub fn validate(&mut self, stamp: u64, attest: impl FnOnce(&[u8])->bool) -> Result<()> {
        let complete = self.complete.ok_or("incomplete")?;
        if self.terminal.is_some() {return Err("validation order");}
        self.advance(stamp)?;
        if !attest(&self.buf) {
            self.fail("content");
            return Err("content");
        }
        self.terminal = Some(Ok(Validated {key:self.key, bytes:Bytes::from(std::mem::take(&mut self.buf)),
                                           complete, valid:stamp}));
        Ok(())
    }
    fn advance(&mut self, stamp: u64) -> Result<()> {
        if stamp < self.last {return Err("source clock regression");}
        self.last = stamp;
        Ok(())
    }
    fn fail(&mut self, cause: &'static str) {
        self.terminal = Some(Err(Failure {key:self.key, size:self.size, at:self.last, cause}));
    }
    pub fn reset(&mut self, stamp: u64) -> Result<()> {
        self.advance(stamp)?;
        if self.complete.is_none() && self.terminal.is_none() {
            self.fail("ingress_incomplete");
        }
        Ok(())
    }
    pub fn result(&self) -> Option<IngressResult> { self.terminal.clone() }
}

#[derive(Default, Serialize)]
pub struct Join {
    pub version: Option<(u64, u8, usize)>,
    pub version_seq: Option<u64>,
    pub freeze: Option<u64>,
    pub anchor: Option<u64>,
    pub activation: Option<u64>,
    pub closed: bool,
    pub first_byte: Option<u64>,
}

/// Frozen before post-D callbacks. A crossing poll remains in the physical log.
#[derive(Serialize)]
pub struct AtDrain {
    pub result: &'static str,
    pub unsealed: &'static str,
    pub opened: bool,
    pub cursor: usize,
}

#[derive(Default, Serialize)]
pub struct CloneState {
    pub size: usize,
    pub selected: Option<bool>,
    pub complete: Option<u64>,
    pub valid: Option<u64>,
    pub failed_at: Option<u64>,
    pub at_d: Option<AtDrain>,
    #[serde(skip)]
    prefix_len: usize,
    #[serde(skip)]
    framing_len: usize,
    pub charge: Option<u64>,
    pub release: Option<u64>,
    pub earliest: Option<u64>,
    pub admit: Option<u64>,
    pub open: Option<u64>,
    pub first: Option<u64>,
    pub first_app: Option<u64>,
    pub handoff: Option<u64>,
    pub prefix: usize,
    pub framing: usize,
    pub application: usize,
    pub cancel: Option<u64>,
    pub stopped: bool,
    pub job_releases: usize,
    pub job_release_seq: Option<u64>,
    pub job_release_at: Option<u64>,
    #[serde(skip)]
    data: Option<Validated>,
    #[serde(skip)]
    rank: Option<Rank>,
}

#[derive(Copy, Clone, Debug, Serialize, PartialEq, Eq)]
pub enum Poll { Open, Prefix, Framing, Application }

#[derive(Serialize)]
pub struct PollRecord {
    pub key: Key,
    pub seq: u64,
    pub kind: Poll,
    pub start: u64,
    pub end: u64,
    pub cursor: usize,
    pub accepted: usize, // Open is 0 or 1
    pub crossing: bool,
}

#[derive(Serialize)]
pub struct Balance {
    pub seq: u64,
    pub at: u64,
    pub key: Key,
    pub add: bool,
    pub size: usize,
    pub refs: usize,
    pub bytes: usize,
}

pub struct Gate {
    run: u64,
    viewer: u8,
    t0: u64,
    drain: u64,
    last: u64,
    seq: u64,
    joins: BTreeMap<usize, Join>,
    clones: BTreeMap<Key, CloneState>,
    declared_bytes: usize,
    deadlines: BTreeSet<(u64,usize)>,
    waiting: BTreeSet<Key>,
    bytes: usize,
    ready: BTreeSet<Rank>,
    jobs: usize,
    drained: bool,
    pub charges: Vec<Balance>,
    pub polls: Vec<PollRecord>,
    crossing: Option<(Key,usize)>,
    waiters: BTreeMap<Key,std::task::Waker>,
    pub inversions: usize,
}

impl Gate {
    pub fn new(t0: u64, drain: u64) -> Self {
        Self::for_viewer(0, 0, t0, drain)
    }

    pub fn for_viewer(run: u64, viewer: u8, t0: u64, drain: u64) -> Self {
        Self {run,viewer,t0,drain,last:t0,seq:0, joins:BTreeMap::new(),clones:BTreeMap::new(),declared_bytes:0,
            deadlines:BTreeSet::new(), waiting:BTreeSet::new(),bytes:0,
            ready:BTreeSet::new(),jobs:0,drained:false,charges:vec![],polls:vec![],inversions:0,crossing:None,waiters:Default::default()}
    }

    pub fn register(&mut self, key: Key, size: usize) -> Result<()> {
        // Synthetic adapter sizes only. A wire writer supplies its encoded lengths.
        self.register_framed(key, size, 1, 4)
    }

    pub fn register_framed(&mut self, key: Key, size: usize, prefix_len: usize, framing_len: usize) -> Result<()> {
        if prefix_len == 0 || framing_len == 0 || prefix_len > 262144 || framing_len > 262144
            || key.0 >= 420 || !(1..=32).contains(&key.1) || !(33..=262144).contains(&size)
            || self.clones.len() >= 11816 || self.clones.contains_key(&key) || self.seq != 0
            || self.declared_bytes + size > 96*1024*1024 {
            return Err("invalid catalogue");
        }
        self.declared_bytes += size;
        self.joins.entry(key.0).or_default();
        self.deadlines.insert((g(self.t0,key.0)+150000,key.0));
        self.clones.insert(key, CloneState {size,prefix_len,framing_len,..Default::default()});
        Ok(())
    }

    pub fn get(&self, key: Key) -> Result<&CloneState> {self.clones.get(&key).ok_or("unknown clone")}
    pub fn join(&self, i: usize) -> Result<&Join> {self.joins.get(&i).ok_or("unknown picture")}
    pub fn waiting(&self) -> (usize,usize) {(self.waiting.len(),self.bytes)}
    pub fn next_open(&self) -> Option<Key> {self.ready.first().map(|rank|rank.4)}
    pub(crate) fn sequence(&self)->u64{self.seq}
    pub fn jobs(&self) -> usize {self.jobs}
    pub fn data(&self, key: Key) -> Option<&[u8]> {
        self.clones.get(&key)?.data.as_ref().map(|v|v.bytes.as_ref())
    }

    pub(super) fn ready_bytes(&self)->impl Iterator<Item=(Key,Bytes)>+'_ {
        self.ready.iter().filter_map(|rank|{
            let key=rank.4;
            self.clones.get(&key)?.data.as_ref().map(|v|(key,v.bytes.clone()))
        })
    }
    pub fn inventory(&self)->impl Iterator<Item=(Key,&CloneState)>+'_ {
        self.clones.iter().map(|(k,v)|(*k,v))
    }
    pub fn disconnect(&mut self,now:u64)->Result<()>{
        self.advance(now)?;
        for key in self.clones.keys().copied().collect::<Vec<_>>(){
            let c=self.clones.get_mut(&key).unwrap();
            if !c.stopped && c.handoff.is_none(){c.cancel.get_or_insert(now);}
            self.finish(key);
        }
        Ok(())
    }
    fn release_wait(&mut self, key: Key) {
        if self.waiting.remove(&key) {
            let c = self.clones.get_mut(&key).unwrap();
            self.bytes -= c.size;
            c.release = Some(self.seq);
            self.charges.push(Balance {seq:self.seq,at:self.last,key,add:false,size:c.size,
                                       refs:self.waiting.len(),bytes:self.bytes});
        }
    }
    pub(crate) fn wait_writer(&mut self,key:Key,waker:&std::task::Waker) {
        self.waiters.insert(key,waker.clone());
    }
    fn finish(&mut self, key: Key) {
        if let Some(w)=self.waiters.remove(&key){w.wake();}
        self.release_wait(key);
        let c = self.clones.get_mut(&key).unwrap();
        if let Some(rank) = c.rank.take() {self.ready.remove(&rank);}
        if c.admit.is_some() && c.job_releases == 0 {
            c.job_releases += 1;
            c.job_release_seq = Some(self.seq);
            c.job_release_at = Some(self.last);
            self.jobs -= 1;
        }
        c.data = None;
    }

    pub fn advance(&mut self, now: u64) -> Result<u64> {
        if now < self.last {return Err("clock regression");}
        self.last = now;
        while let Some(&(deadline,i)) = self.deadlines.first() {
            if deadline >= now {break;}
            self.deadlines.pop_first();
            if self.joins[&i].activation.is_none() {
                self.seq += 1;
                self.joins.get_mut(&i).unwrap().closed = true;
                for key in self.keys(i) {self.finish(key);}
            }
        }
        if now > self.drain && !self.drained {
            self.drained = true;
            self.seq += 1;
            for key in self.clones.keys().copied().collect::<Vec<_>>() {
                let c = self.clones.get_mut(&key).unwrap();
                c.stopped = c.handoff.is_none_or(|t| t > self.drain) && c.cancel.is_none();
                let opened = c.open.is_some_and(|t| t <= self.drain);
                let cursor = self.crossing.filter(|(k,_)|*k==key)
                    .map_or(c.prefix+c.framing+c.application, |(_,before)|before);
                let result = self.disposition(key, true)?;
                let unsealed = self.disposition(key, false)?;
                self.clones.get_mut(&key).unwrap().at_d = Some(AtDrain {result,unsealed,opened,cursor});
                self.finish(key);
            }
        }
        self.seq += 1;
        Ok(self.seq)
    }

    fn keys(&self,i:usize) -> Vec<Key> {
        self.clones.range((i,1)..=(i,32)).map(|(&k,_)|k).collect()
    }

    pub fn freeze(&mut self, i:usize, now:u64, layers:&[u8]) -> Result<u64> {
        if i >= 420 || now <= g(self.t0,i) {return Err("early freeze");}
        let seq = self.advance(now)?;
        let join = self.joins.entry(i).or_default();
        if join.freeze.is_some() {return Err("second freeze");}
        join.version = Some((self.run, self.viewer, i));
        join.version_seq = Some(seq);
        join.freeze = Some(now);
        join.closed |= now > g(self.t0,i)+150000;
        for key in self.keys(i) {
            self.clones.get_mut(&key).unwrap().selected = Some(layers.contains(&key.1));
        }
        self.resolve_picture(i,now)?;
        Ok(seq)
    }

    /// Only validated anchor ticks enter the join. Forwarding ticks is independent.
    pub fn anchor(&mut self, j:usize, now:u64) -> Result<()> {
        if j>=1260 || j%3 != 0 || now < g(self.t0,j/3) {return Err("anchor identity");}
        self.advance(now)?;
        let join = self.joins.entry(j/3).or_default();
        if join.anchor.is_some() {return Err("second anchor");}
        join.anchor = Some(now);
        self.resolve_picture(j/3,now)
    }

    fn resolve_picture(&mut self, i:usize, now:u64) -> Result<()> {
        let join = self.joins.get_mut(&i).unwrap();
        if !join.closed && join.freeze.is_some() && join.anchor.is_some() && now<=g(self.t0,i)+150000 {
            join.activation = Some(now);
        }
        for key in self.keys(i) {self.resolve(key,now)?;}
        Ok(())
    }

    pub fn ingress(&mut self, key:Key, now:u64, result:IngressResult) -> Result<()> {
        let c = self.get(key)?;
        if c.failed_at.is_some() || c.valid.is_some() {return Err("duplicate ingress");}
        let (source, size, first, ready) = match &result {
            Ok(v) => (v.key, v.bytes.len(), v.complete, v.valid),
            Err(f) => (f.key, f.size, f.at, f.at),
        };
        if source != key || size != c.size || first < g(self.t0,key.0) || ready > now {
            return Err("invalid ingress");
        }
        self.advance(now)?;
        let c = self.clones.get_mut(&key).ok_or("unknown clone")?;
        match result {
            Ok(v) => {
                c.complete=Some(v.complete);
                c.valid=Some(now);
                c.data=Some(v);
            },
            Err(f) => c.failed_at=Some(f.at),
        }
        self.resolve(key,now)
    }

    fn resolve(&mut self, key:Key, now:u64) -> Result<()> {
        let join = &self.joins[&key.0];
        let c = self.clones.get_mut(&key).unwrap();
        if join.closed || c.cancel.is_some() || c.failed_at.is_some() || c.selected == Some(false) || self.drained {
            self.finish(key);
            return Ok(());
        }
        if c.admit.is_some() || c.selected.is_none() || c.valid.is_none() {return Ok(());}
        if let Some(active) = join.activation {
            let earliest = active.max(c.valid.unwrap());
            self.release_wait(key);
            let c = self.clones.get_mut(&key).unwrap();
            c.earliest=Some(earliest);
            c.admit=Some(now);
            let ordinal=(key.1 as usize-1+32-2*(key.0%16))%32;
            let rank=(earliest,key.0,ordinal,self.seq,key);
            c.rank=Some(rank);
            self.ready.insert(rank);
            self.jobs+=1;
        } else if !self.waiting.contains(&key) {
            let pictures = self.waiting.iter().map(|k|k.0).chain([key.0]).collect::<BTreeSet<_>>();
            if pictures.len()>5 || self.waiting.len()>=160 || self.bytes+c.size>2*1024*1024 {
                return Err("pre-anchor capacity");
            }
            self.waiting.insert(key);
            self.bytes+=c.size;
            c.charge=Some(self.seq);
            self.charges.push(Balance {seq:self.seq,at:self.last,key,add:true,size:c.size,
                                       refs:self.waiting.len(),bytes:self.bytes});
        }
        Ok(())
    }

    pub fn cancel(&mut self, key:Key, now:u64) -> Result<()> {
        self.advance(now)?;
        let c=self.clones.get_mut(&key).ok_or("unknown clone")?;
        if !c.stopped && c.handoff.is_none() {c.cancel.get_or_insert(now);}
        self.finish(key);
        Ok(())
    }

    /// False means no poll was issued. A poll which crosses D still owns its result.
    pub fn poll(&mut self,key:Key,kind:Poll,start:u64,op:impl FnOnce()->(usize,u64)) -> Result<bool> {
        let seq=self.advance(start)?;
        let c=self.get(key)?;
        if self.drained || c.cancel.is_some() || c.admit.is_none() || c.handoff.is_some() {
            return Ok(false);
        }
        let (next, remaining) = if c.open.is_none() {
            (Poll::Open, 1)
        } else if c.prefix < c.prefix_len {
            (Poll::Prefix, c.prefix_len-c.prefix)
        } else if c.framing < c.framing_len {
            (Poll::Framing, c.framing_len-c.framing)
        } else {
            (Poll::Application, c.size-c.application)
        };
        if kind != next {return Ok(false);}
        if kind==Poll::Open && self.next_open()!=Some(key) {self.inversions+=1;}
        let c=self.clones.get_mut(&key).unwrap();
        let cursor=c.prefix+c.framing+c.application;
        let (accepted,end)=op();
        if end < start || accepted > remaining {return Err("poll result");}
        self.last=end;
        if end>self.drain {self.crossing=Some((key,cursor));}
        self.polls.push(PollRecord {key,seq,kind,start,end,cursor,accepted,crossing:end>self.drain});
        if accepted==0 {return Ok(true);}
        if kind==Poll::Open {
            c.open=Some(end);
            self.ready.remove(&c.rank.take().unwrap());
        } else {
            c.first.get_or_insert(end);
            self.joins.get_mut(&key.0).unwrap().first_byte.get_or_insert(end);
            match kind {
                Poll::Prefix => c.prefix+=accepted,
                Poll::Framing => c.framing+=accepted,
                Poll::Application => {
                    c.first_app.get_or_insert(end);
                    c.application+=accepted;
                    if c.application==c.size {
                        c.handoff=Some(end);
                        self.finish(key);
                    }
                }
                _ => unreachable!(),
            }
        }
        Ok(true)
    }

    /// Caller supplies independent proof of absence through D.
    pub fn disposition(&self,key:Key,sealed:bool) -> Result<&'static str> {
        let c=self.get(key)?;
        if let Some(cut) = &c.at_d {
            return Ok(if sealed { cut.result } else { cut.unsealed });
        }
        let j=self.join(key.0)?;
        if j.freeze.is_some_and(|f| f>g(self.t0,key.0)+150000) {return Ok("missed_decision");}
        if c.cancel.is_some() {
            return Ok(if c.admit.is_none() {"cancelled"} else if c.open.is_none() {"cancel_open"}
                else if c.first.is_none() {"cancel_write"} else {"cancel_partial"});
        }
        if c.failed_at.is_some() {return Ok("ingress_incomplete");}
        if c.selected==Some(false) {return Ok("suppress");}
        if j.activation.is_none() {
            if j.closed && j.freeze.is_some() {
                if j.anchor.is_some_and(|a|a<=self.drain) {return Ok("anchor_late");}
                if self.drained && sealed {return Ok("anchor_missing");}
            }
            return Ok("unknown");
        }
        if c.stopped {
            if !sealed && c.valid.is_none() {return Ok("unknown");}
            return Ok("drain_stop");
        }
        if c.admit.is_some() {return Ok("admit");}
        Ok("unknown")
    }
}
