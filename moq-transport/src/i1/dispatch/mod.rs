//! I2 v3 production handlers. Each endpoint is an independent synchronous owner.
//! A caller sharing an owner must hold its mutex for exactly one transition.
//! No callbacks may block, re-enter the owner, or wait for another endpoint.
use super::{fanout::{catalogue, Table}, g, gate::{Key, Poll, Validated}, policy::{self,Class,Eligible}, wire, Report, Result};
use bytes::Bytes;
use serde::{Deserialize, Serialize};
use serde_json::{json,Value};
use std::{collections::{BTreeMap,BTreeSet}, sync::Arc};

mod choice;
mod reports;
mod relay;
mod output;
mod ingress;
#[cfg(debug_assertions)]
pub use choice::probe;
pub use choice::{Intent, Names, Change, members};
pub use reports::{Local, Receipt, CommitResult, Dated};
pub use output::{Binding, JobId, PollResult, Work};
pub use relay::Relay;
pub use ingress::{Fanout,Read,Ticks,Registration};

/// The W4 sink allocates a Ref even on loss. Its clock is read at the actual
/// transition. No journal index is ever compared with a policy sequence.
pub trait Capture: Send+Sync {
    fn now(&self)->u64;
    fn ordered(&self,last:u64)->(u64,u64){(self.now(),last+1)}
    // A private W2 clock coalesces A and its trigger. A shared journal
    // reserves a distinct ordinal under the same viewer lock.
    fn trigger_sequence(&self,anchor:u64)->u64 {anchor}
    fn record(&self,at_us:u64,record:Value)->Ref;
    fn sha256(&self,canonical:&[u8])->String;
}
pub type Sink = Arc<dyn Capture>;
#[derive(Clone,Debug,PartialEq,Eq,Serialize)]
pub struct Ref { pub role:String, pub seq:u64 }
#[derive(Clone,Copy,Debug,PartialEq,Eq,Serialize)]
pub struct Order { pub at_us:u64, pub seq:u64, pub domain:&'static str }
struct Line {sink:Sink, last:Order}
impl Line {
    fn new(sink:Sink,domain:&'static str)->Self{
        Self{sink,last:Order{at_us:0,seq:0,domain}}
    }
    fn at(&mut self,at:u64)->Result<Order>{
        if at<self.last.at_us{return Err("clock regression")}
        self.last.at_us=at;
        self.last.seq+=1;
        Ok(self.last)
    }
    fn stamp(&mut self)->Result<Order>{
        let (at,seq)=self.sink.ordered(self.last.seq);
        self.accept(at,seq)
    }
    fn accept(&mut self,at_us:u64,seq:u64)->Result<Order>{
        if at_us<self.last.at_us || seq<=self.last.seq{return Err("clock regression")}
        self.last=Order{at_us,seq,domain:self.last.domain};
        Ok(self.last)
    }
    fn emit(&self,at:u64,record:Value)->Ref {self.sink.record(at,record)}
}

#[derive(Debug,Clone,Copy,Deserialize,Serialize,PartialEq,Eq)]
pub enum Arm {
    #[serde(rename="FULL")] Full,
    #[serde(rename="ALLBASE")] AllBase,
    #[serde(rename="BLIND")] Blind,
    #[serde(rename="SUB")] Sub,
    #[serde(rename="FILTER-L1")] L1,
    #[serde(rename="FILTER-L6")] L6,
    #[serde(rename="FILTER-L30")] L30,
    #[serde(rename="FILTER-RELAY")] Relay,
    #[serde(rename="FILTER-FRESH")] Fresh,
}
impl Arm {
    fn anchor(self)->bool {matches!(self,Self::Relay|Self::Fresh)}
    fn public(self,v:u8)->bool {v==0 && self==Self::Sub}
    fn ignores(self,v:u8)->bool {v==0 && matches!(self,Self::Full|Self::AllBase|Self::Blind)}
    fn span(self,v:u8)->usize{
        match (self,v){(Self::L6,0)=>6,(Self::L30,0)=>30,_=>1}
    }
}

#[derive(Clone,Debug,Default)]
pub struct Row {
    pub occupied:u16,
    pub points:[usize;16],
    /// Gross lengths, indexed by tier minus one.
    pub lengths:[usize;32],
}
impl Row {
    pub fn layers(&self,i:usize)->impl Iterator<Item=u8>+'_ {
        cyclic(i).filter(|&t| self.occupied & tile(t) != 0)
    }
}
fn tile(tier:u8)->u16 {1<<((tier-1)/2)}
fn cyclic(i:usize)->impl Iterator<Item=u8>{(0..32).map(move|k|1+((2*(i%16)+k)%32) as u8)}

#[derive(Clone,Copy,PartialEq,Eq,Debug)]
pub enum Fixture {LifeA, LifeB, Pressure, Concurrent, Comparison}

#[derive(Clone)]
pub struct Plan {
    pub run:u64, pub t0:u64, pub slot:String,
    fixture:Fixture, arm:Option<Arm>, rows:Vec<Row>, table:Table,
}
impl Plan {
    pub fn new(run:u64,t0:u64,slot:String,fixture:Fixture,arm:Option<Arm>,
        frames:&[[[usize;2];16]],phase:usize)->Result<Arc<Self>>{
        if t0>u64::MAX-25_000_000 || slot.len()!=64 || !slot.bytes().all(|c|c.is_ascii_hexdigit()&&!c.is_ascii_uppercase()){
            return Err("identity")
        }
        let count=match (fixture,arm){
            (Fixture::LifeA|Fixture::LifeB,Some(Arm::L1)) if phase==10=>30,
            (Fixture::Pressure,None) if frames.is_empty()=>120,
            (Fixture::Concurrent,Some(Arm::Full|Arm::Sub)) if phase==0=>420,
            (Fixture::Comparison,Some(_))=>420,
            _=>return Err("fixture")
        };
        let pressure=fixture==Fixture::Pressure;
        let table=if pressure{
            (30..120).flat_map(|i|(1..=10).map(move |t|((i,t),16_416))).collect()
        }else{
            if frames.iter().flatten().any(|&[b,p]|(b==0)!=(p==0)){return Err("points")}
            catalogue(frames,phase,count)?
        };
        let mut rows=vec![Row::default();count];
        for (&(i,t),&size) in &table{
            let k=(t-1) as usize;
            rows[i].occupied|=tile(t);
            rows[i].lengths[k]=size;
            if !pressure {rows[i].points[k/2]=frames[(phase+i)%15][k/2][1];}
        }
        if arm==Some(Arm::Sub) && rows[0].occupied.count_ones()<4{return Err("SUB setup")}
        Ok(Arc::new(Self{run,t0,slot,fixture,arm,rows,table}))
    }
    pub fn fixture(&self)->Fixture{self.fixture}
    pub fn arm(&self)->Option<Arm>{self.arm}
    pub fn count(&self)->usize{self.rows.len()}
    pub fn table(&self)->&Table{&self.table}
    pub fn row(&self,i:usize)->Result<&Row>{self.rows.get(i).ok_or("picture")}
    pub fn due(&self,i:usize)->u64{g(self.t0,i)}
    pub fn drain(&self)->u64{self.due(self.count())+3_000_000}
    pub fn limit(&self)->u64{if self.count()==420{8192}else{100}}
    pub fn viewer_count(&self)->u8{if self.arm.is_none(){1}else{3}}
    pub fn setup(&self,v:u8)->Result<(Vec<u8>,u64)>{
        if v>=self.viewer_count(){return Err("viewer")}
        if self.arm==Some(Arm::Sub)&&v==0{
            Ok((std::iter::once(0).chain(self.rows[0].layers(0).take(8)).collect(),18))
        }else{Ok(((0..=32).collect(),66))}
    }
    pub fn key(&self,viewer:Option<u8>,media:&str,index:usize,tier:Option<u8>)->Value{
        json!({"slot_id":self.slot,"viewer":viewer,"media":media,"index":index,"tier":tier})
    }
    pub fn generation(&self,sink:&Sink,v:Option<u8>,media:&str,i:usize,at:u64)->Ref{
        let pts=i as u64*1_000_000/if media=="tick"{90}else{30};
        let event=if media=="tick"{if i%3==0{i/3+1}else{0}}else{i+1};
        sink.record(at,json!({"kind":"Generation","generated_us":at,"reason":"generated","schedule":{
            "key":self.key(v,media,i,None),"t0_us":self.t0,"pts_us":pts,"scheduled_us":self.t0+pts,
            "event":event,"deadline_us":self.t0+pts+150_000}}))
    }
}
