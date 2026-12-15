//! Single-owner transaction loop. Native records preserve syscall intervals
//! in addition to the W1 fields. No packet body enters the journal.
use anyhow::{ensure, Result};
use serde::Serialize;
use std::collections::VecDeque;
use crate::probes::marker;

const UNIT: u64 = 8_000_000;
const FULL: u64 = 4096 * UNIT;
const DELAY: u64 = 10_000;
const LIMIT: usize = 1 << 20;
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize)]
pub enum Profile { Ample, Step, #[serde(rename="I1-pressure")] Pressure }
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize)]
#[serde(rename_all="lowercase")]
pub enum Stage { Light, Saturated, Preload, Peak, Media }

#[derive(Clone, Debug, Serialize, PartialEq, Eq)]
pub struct Plan {
    pub profile: Profile,
    pub stage: Stage,
    pub t0: u64,
    pub rate: u64,
    pub edges: VecDeque<(u64,u64)>,
    pub limit: usize,
    pub ports: [u16;3],
}
impl Plan {
    pub fn check(&self)->Result<()> {
        ensure!(self.t0>0 && self.t0<=u64::MAX-45_000_000 && *self==Self::new(self.profile,self.stage,self.t0),"profile drift");
        Ok(())
    }
    pub fn new(profile: Profile, stage: Stage, t0: u64) -> Self {
        let (high,low,limit) = match profile {
            Profile::Pressure => (66_000_000,13_600_000,85_000),
            Profile::Ample => (78_290_712,78_290_712,262_144),
            Profile::Step => (78_290_712,32_621_130,262_144),
        };
        let media = stage==Stage::Media;
        let ports = if media {[47800,47802,47805]} else {[47810,47811,47812]};
        let rate = if matches!(stage,Stage::Light | Stage::Preload) || (media && profile==Profile::Pressure) {low} else {high};
        let mut edges = VecDeque::new();
        if high!=low {
            match stage {
                Stage::Saturated => edges.extend([(t0+2_300_000,low),(t0+4_700_000,high)]),
                Stage::Preload => edges.push_back((t0+500_000,high)),
                Stage::Media if profile==Profile::Step => edges.extend([(t0+3_000_000,low),(t0+9_000_000,high)]),
                _ => (),
            }
        }
        Self {profile,stage,t0,rate,edges,limit,ports}
    }
}

// Sequence is the W4 attempted ordinal. A record takes <256 serialized bytes
// even at full u64 width. The writer must fail closed on full, never wait.
#[derive(Debug,Serialize,Clone,PartialEq,Eq)]
#[serde(rename_all="lowercase")]
pub enum Op {
    Input(u64,u64,usize,u64,usize,usize,usize,u64,bool), // decision,receipt,side,id,len,before,after,admission,drop
    Debit(u64,u64,usize,usize,u64,u64,u64), // at,id,before,after,credit,eligible,rate
    Send(u64,u64,usize,u64,usize,u64), // decision,return,side,id,len,due
    Edge(u64,u64,u64,usize,u64), // applied,planned,new rate,backlog,credit at edge
    Poll(u64,u64,u64,u64,u64,u64,Wake), // EAGAIN decision,decision,request,recheck,timeout,return,cause
    Interrupt(u64,u64), // interrupted nonblocking receive
    Done(u64,u64), // final EAGAIN decision,return
}
#[derive(Debug,Serialize,Clone,Copy,PartialEq,Eq)]
#[serde(rename_all="lowercase")]
pub enum Wake { Input, Timer, Interrupt, Recheck }

pub enum Read { Empty, Interrupted, Packet(usize,Vec<u8>,u64) }
pub trait Port {
    fn now(&self)->u64;
    fn receive(&mut self)->Result<Read>;
    fn send(&mut self,side:usize,data:&[u8])->Result<usize>;
    fn poll(&mut self,request:u64)->Result<(u64,u64,u64,Wake)>;
}

#[derive(Default)]
pub struct Journal {
    pub attempted: [usize;2],
    pub persisted: [usize;2],
}
/// Same compact encoding as the operation reader, including its newline.
pub fn operation_line(index:usize, op:&Op)->Result<Vec<u8>>{
    let mut line=serde_json::to_vec(&(index,op))?;
    line.push(b'\n');
    ensure!(line.len()<=256,"proxy operation width");
    Ok(line)
}

impl Journal {
    /// Failure-only seal for the supervisor's reserved path. A failed emit
    /// poisons both classes. Every subsequent attempt belongs to the suffix.
    pub fn loss_seal(&self,run:u64,through:u64)->Result<Option<Vec<u8>>>{
        if self.attempted==self.persisted{return Ok(None);}
        let last=self.persisted.iter().sum::<usize>();
        let lost=self.attempted.iter().sum::<usize>()-last;
        let mut raw=serde_json::to_vec(&("mv.i2.loss.1",format!("{run:016x}"),"proxy",through,
            self.attempted,self.persisted,last+1,lost))?;
        raw.push(b'\n');
        Ok(Some(raw))
    }

    fn append(&mut self, op:Op, emit:&mut impl FnMut(usize,Op)->Result<()>) -> Result<()> {
        let class = usize::from(!matches!(op,Op::Input(..)|Op::Debit(..)|Op::Send(..)));
        let intact=self.attempted==self.persisted;
        self.attempted[class]+=1;
        ensure!(intact,"proxy journal already lost");
        ensure!(self.attempted[class]<=LIMIT,"proxy record ceiling");
        emit(self.attempted.iter().sum(),op)?;
        self.persisted[class]+=1;
        Ok(())
    }
}

struct Packet { id:u64, data:Vec<u8> }
#[derive(Default)]
struct Flight { bytes:usize, pending:VecDeque<(u64,Packet)> }
impl Flight {
    fn push(&mut self,at:u64,p:Packet)->Result<()> {
        let total = self.bytes+p.data.len();
        ensure!(self.pending.len()<16384 && total<=16<<20,"propagation capacity");
        self.bytes=total;
        self.pending.push_back((at+DELAY,p));
        Ok(())
    }
}

struct Bucket {
    credit:u64, last:u64, rate:u64, steps:VecDeque<(u64,u64)>,
}
impl Bucket {
    fn fill(&mut self,at:u64) {
        let accrued=(at-self.last).saturating_mul(self.rate);
        self.credit=FULL.min(self.credit.saturating_add(accrued));
        self.last=at;
    }
    fn eligible(&self,n:usize)->u64 {
        let mut remaining=(n as u64*UNIT).saturating_sub(self.credit);
        let (mut from,mut rate)=(self.last,self.rate);
        for &(edge,new) in &self.steps {
            let span = remaining.div_ceil(rate);
            if from+span<=edge {return from+span;}
            remaining-=(edge-from)*rate;
            from=edge;
            rate=new;
        }
        from+remaining.div_ceil(rate)
    }
    fn deadline(&self,at:u64,head:Option<u64>,flights:&[Flight;2])->u64 {
        let mut wake=at+10_000;
        if let Some(&(edge,_))=self.steps.front(){wake=wake.min(edge);}
        if let Some(t)=head {wake=wake.min(t);}
        for path in flights {
            if let Some((due,_))=path.pending.front(){wake=wake.min(*due);}
        }
        wake
    }
}

fn live(t:u64,watchdog:u64)->Result<u64>{
    ensure!(t<watchdog,"proxy watchdog");
    Ok(t)
}

/// W8 supplies a nonblocking generation/stop callback. True means both
/// senders have been fenced. Drain queued, propagated and unread input first.
pub fn drive(io:&mut impl Port, plan:&Plan, watchdog:u64, journal:&mut Journal,
    fenced:impl FnMut(u64)->Result<bool>,emit:impl FnMut(usize,Op)->Result<()>)->Result<()> {
    drive_measured(io,plan,watchdog,journal,&mut 0,fenced,emit)
}

pub fn drive_measured(io:&mut impl Port, plan:&Plan, watchdog:u64, journal:&mut Journal,
    origin:&mut u64,mut fenced:impl FnMut(u64)->Result<bool>,mut emit:impl FnMut(usize,Op)->Result<()>)->Result<()> {
    plan.check()?;
    ensure!(journal.attempted==journal.persisted,"unsealed prior error");
    let start=io.now();
    *origin=start;
    ensure!(start<plan.t0 && plan.t0<watchdog && watchdog<=plan.t0+45_000_000,"epoch");
    let mut bucket=Bucket{last:start,credit:FULL,rate:plan.rate,steps:plan.edges.clone()};
    let mut fifo:VecDeque<Packet>=VecDeque::new();
    let mut flight=[Flight::default(),Flight::default()];
    let (mut queued,mut seq,mut eligible)=(0,0,None);
    let mut closing=false;
    loop {
        closing |= fenced(live(io.now(),watchdog)?)?;
        let t=live(io.now(),watchdog)?;
        if let Some(&(edge,rate))=bucket.steps.front(){
            if edge<=t {
                bucket.fill(edge);
                bucket.rate=rate;
                bucket.steps.pop_front();
                journal.append(Op::Edge(t,edge,rate,queued,bucket.credit),&mut emit)?;
                continue;
            }
        }
        bucket.fill(t);
        if let Some(due)=eligible {
            if due<=t {
                let p=fifo.pop_front().unwrap();
                let cost=p.data.len() as u64*UNIT;
                ensure!(bucket.credit>=cost,"credit");
                bucket.credit-=cost;
                let before=queued;
                queued-=p.data.len();
                let id=p.id;
                flight[0].push(t,p)?;
                journal.append(Op::Debit(t,id,before,queued,bucket.credit,due,bucket.rate),&mut emit)?;
                eligible=fifo.front().map(|p|bucket.eligible(p.data.len()));
                continue;
            }
        }
        let next=flight.iter().enumerate().filter_map(|(side,f)|f.pending.front().map(|(at,_)|(*at,side))).min();
        if let Some((due,side))=next.filter(|(due,_)|*due<=t) {
            let path=&mut flight[side];
            let (_,packet)=path.pending.pop_front().unwrap();
            let check=live(io.now(),watchdog)?;
            if plan.stage==Stage::Media {closing|=fenced(check)?;}
            let n=io.send(side,&packet.data)?;
            let sent=live(io.now(),watchdog)?;
            ensure!(n==packet.data.len(),"short send");
            path.bytes-=n;
            journal.append(Op::Send(t,sent,side,packet.id,n,due),&mut emit)?;
            continue;
        }
        live(io.now(),watchdog)?;
        let read=io.receive()?;
        let returned=live(io.now(),watchdog)?;
        match read {
            Read::Packet(side,data,rx)=>{
                ensure!(t<=rx && rx<=returned,"receipt clock");
                let n=data.len();
                ensure!(side<2 && (1..=4096).contains(&n),"invalid datagram");
                seq+=1;
                let id=if plan.stage==Stage::Media {seq} else {marker(&data,side)?};
                let before=if side==0 {queued} else {0};
                let drop=side==0 && queued+n>plan.limit;
                // A nonblocking recv may straddle an edge. Its pre-existing
                // backlog and old-rate credit precede this admission.
                while let Some(&(edge,rate))=bucket.steps.front().filter(|(at,_)|*at<=rx){
                    bucket.fill(edge);
                    bucket.rate=rate;
                    bucket.steps.pop_front();
                    let applied=live(io.now(),watchdog)?;
                    journal.append(Op::Edge(applied,edge,rate,queued,bucket.credit),&mut emit)?;
                }
                bucket.fill(rx);
                let admission=live(io.now(),watchdog)?;
                let p=Packet{id,data};
                if side==1 {flight[1].push(rx,p)?;}
                else if !drop {
                    if fifo.is_empty(){eligible=Some(bucket.eligible(n));}
                    queued+=n;
                    fifo.push_back(p);
                }
                journal.append(Op::Input(t,rx,side,id,n,before,if side==0{queued}else{0},admission,drop),&mut emit)?;
                continue;
            }
            Read::Interrupted=>{journal.append(Op::Interrupt(t,returned),&mut emit)?;continue;}
            Read::Empty=>(),
        }
        if closing && queued==0 && next.is_none() {
            journal.append(Op::Done(t,returned),&mut emit)?;
            live(io.now(),watchdog)?;
            return Ok(());
        }
        let decision=live(io.now(),watchdog)?;
        let request=bucket.deadline(decision,eligible,&flight);
        // Never program a shorter service wake to fit the supervisor's wall.
        // If this wait would consume it, abort before sleeping.
        live(request,watchdog)?;
        let (check,timeout,returned,cause)=io.poll(request)?;
        live(returned,watchdog)?;
        journal.append(Op::Poll(t,decision,request,check,timeout,returned,cause),&mut emit)?;
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn bounds_and_evidence() {
        let mut f=Flight::default();
        let push=|f:&mut Flight,n|f.push(0,Packet{id:1,data:vec![0;n]});
        f.bytes=(16<<20)-1;
        assert!(push(&mut f,1).is_ok());
        assert!(push(&mut f,1).is_err());
        let mut f=Flight::default();
        for _ in 0..16384 {assert!(push(&mut f,1).is_ok());}
        assert!(push(&mut f,1).is_err());

        let mut journal=Journal::default();
        let mut sink=|_,_|Ok(());
        let op=Op::Send(u64::MAX,u64::MAX,1,u64::MAX,4096,u64::MAX);
        assert!(journal.append(op.clone(),&mut sink).is_ok());
        assert_eq!(journal.persisted,[1,0]);
        journal.attempted[0]=(1<<20)-1;
        journal.persisted[0]=journal.attempted[0];
        assert!(journal.append(op.clone(),&mut sink).is_ok());
        assert!(journal.append(op,&mut sink).is_err());
        assert!(journal.append(Op::Done(1,1),&mut |_,_|anyhow::bail!("full")).is_err());
        assert_eq!((journal.attempted[1],journal.persisted[1]),(1,0));
        let u=u64::MAX;
        let wide=[Op::Poll(u,u,u,u,u,u,Wake::Interrupt),
                  Op::Input(u,u,1,u,4096,262144,262144,u,false),
                  Op::Debit(u,u,262144,262144,u,u,u)];
        for row in wide {
            let line=operation_line(usize::MAX,&row).unwrap();
            assert!(line.len()<=256 && line.last()==Some(&b'\n'));
        }
    }
    #[test]
    fn sticky_proxy_loss(){
        let mut j=Journal::default();
        let mut sink=|_,_|Ok(());
        assert!(j.loss_seal(5,8).unwrap().is_none());
        j.append(Op::Interrupt(1,2),&mut sink).unwrap();
        assert!(j.append(Op::Send(2,3,1,1,20,2),&mut |_,_|anyhow::bail!("full")).is_err());
        assert!(j.append(Op::Done(4,5),&mut sink).is_err(),"suffix must remain lost");
        let seal=j.loss_seal(5,8).unwrap().unwrap();
        assert_eq!(seal,b"[\"mv.i2.loss.1\",\"0000000000000005\",\"proxy\",8,[1,2],[0,1],2,2]\n");
    }

    #[test]
    fn split_credit() {
        let mut b=Bucket{credit:0,last:0,rate:13600000,steps:VecDeque::from([(100,66000000)])};
        assert_eq!(b.eligible(1200),225);
        assert_eq!(b.deadline(0,Some(225),&Default::default()),100);
        b.fill(100);
        assert_eq!(b.credit,1360000000);
        b.fill(1_000_000);
        assert_eq!(b.credit,4096*8000000);
    }
}
