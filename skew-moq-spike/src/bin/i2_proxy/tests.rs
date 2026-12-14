use super::{link::*,probes::*};
use anyhow::Result;
use std::{collections::VecDeque,fs::File,io::{Write,BufWriter},path::Path};

const T:u64=21_000_000;
#[derive(Default)]
struct Virtual {
    at:u64,
    offers:VecDeque<(u64,usize,Vec<u8>)>,
    received:Vec<Observation>,
    interrupt:bool,
}
impl Port for Virtual {
    fn now(&self)->u64 {self.at}
    fn receive(&mut self)->Result<Read> {
        if self.offers.front().is_some_and(|r|r.0<=self.at){
            let (_,side,p)=self.offers.pop_front().unwrap();
            return Ok(Read::Packet(side,p));
        }
        Ok(Read::Empty)
    }
    fn send(&mut self,side:usize,p:&[u8])->Result<usize>{
        self.received.push(Observation::Rx(marker(p,side)?,side,p.len(),self.at));
        Ok(p.len())
    }
    fn poll(&mut self,request:u64)->Result<(u64,u64,u64,Wake)>{
        let start=self.at;
        let mut cause=Wake::Timer;
        self.at=request;
        if self.interrupt {
            self.interrupt=false;
            cause=Wake::Interrupt;
            self.at=start;
        }else if let Some(&(at,_,_))=self.offers.front().filter(|x|x.0<request){
            cause=Wake::Input;
            self.at=at;
        }
        Ok((start,request-start,self.at,cause))
    }
}
fn save(path:&Path,name:&str,rows:impl Iterator<Item=impl serde::Serialize>){
    let mut f=BufWriter::new(File::create_new(path.join(name)).unwrap());
    for row in rows {serde_json::to_writer(&mut f,&row).unwrap();writeln!(f).unwrap();}
    f.flush().unwrap();
}
fn run(plan:&Plan,dir:Option<&Path>)->(Vec<Op>,Vec<Observation>) {
    let mut io=Virtual{at:plan.t0-1000,interrupt:true,..Default::default()};
    let mut tx=Vec::new();
    let mut end=plan.t0;
    for i in 0.. {
        let Some((offset,side,n))=offer(plan,i) else{break};
        let id=i as u64+1;
        end=plan.t0+offset;
        tx.push(Observation::Tx(id,side,n,end,end,end));
        io.offers.push_back((end,side,payload(id,side,n)));
    }
    if plan.stage==Stage::Media {
        for (i,(offset,side)) in [(0,0),(30_000,1),(3_100_000,0),(if plan.profile==Profile::Pressure {3_900_000}else{9_100_000},0)].into_iter().enumerate(){
            io.offers.push_back((T+offset,side,payload(i as u64+1,side,1200)));
        }
        end=T+if plan.profile==Profile::Pressure {7_000_000} else {17_000_000};
    }
    let mut ops=Vec::new();
    let mut journal=Journal::default();
    drive(&mut io,plan,plan.t0+20_000_000,&mut journal,|t|Ok(t>=end+160_000),
        |seq,op|{assert_eq!(seq,ops.len()+1);ops.push(op);Ok(())}).unwrap();
    assert_eq!(journal.attempted,journal.persisted);
    assert_eq!(journal.persisted.iter().sum::<usize>(),ops.len());
    assert!(matches!(ops.last(),Some(Op::Done(..))));
    if let Some(path)=dir{
        std::fs::create_dir(path).unwrap();
        save(path,"settings",std::iter::once(plan));
        save(path,"proxy",ops.iter().enumerate().map(|(i,op)|(i+1,op)));
        save(path,"tx",tx.iter());
        if plan.stage!=Stage::Media {save(path,"rx",io.received.iter());}
    }
    (ops,io.received)
}

#[test]
fn synthetic_suites(){
    let dest=std::env::var_os("W6_SYNTHETIC_DIR");
    for p in [Profile::Pressure,Profile::Ample,Profile::Step] {
        let mut total=0;
        for stage in [Stage::Light,Stage::Saturated,Stage::Preload,Stage::Peak,Stage::Media] {
            let offset=match stage {Stage::Light|Stage::Media=>0,Stage::Saturated=>2_000_000,Stage::Preload=>10_000_000,Stage::Peak=>11_000_000};
            let plan=Plan::new(p,stage,T+offset);
            let path=dest.as_ref().map(|dir|Path::new(dir).join(format!("{p:?}-{stage:?}")));
            let (ops,rx)=run(&plan,path.as_deref());
            let inputs=ops.iter().filter(|o|matches!(o,Op::Input(..))).count();
            let dropped=ops.iter().filter(|o|matches!(o,Op::Input(_,_,_,_,_,_,_,true))).count();
            assert_eq!(inputs,rx.len()+dropped);
            assert_eq!(ops.iter().filter(|o|matches!(o,Op::Edge(..))).count(),plan.edges.len());
            if stage==Stage::Media {assert_eq!(inputs,4);continue;}
            if stage==Stage::Saturated {assert!(dropped>0);}
            if stage==Stage::Peak {assert_eq!(dropped>0,p==Profile::Pressure);}
            total+=inputs;
        }
        assert_eq!(total,if p==Profile::Pressure {76374} else {76566});
    }
}
#[test]
fn settings_and_offers(){
    let step=Plan::new(Profile::Step,Stage::Media,T);
    assert_eq!((step.rate,step.limit,step.ports),(78_290_712,262_144,[47800,47802,47805]));
    assert_eq!(step.edges,[(T+3_000_000,32_621_130),(T+9_000_000,78_290_712)]);
    let mut wrong=step.clone();
    wrong.limit=85000;
    assert!(wrong.check().is_err());
    let mut p=Plan::new(Profile::Pressure,Stage::Media,T);
    assert_eq!((p.rate,p.limit,p.edges.len()),(13_600_000,85_000,0));
    p=Plan::new(Profile::Pressure,Stage::Saturated,T);
    assert_eq!((p.rate,p.ports),(66_000_000,[47810,47811,47812]));
    assert_eq!(p.edges,[(T+2_300_000,13_600_000),(T+4_700_000,66_000_000)]);
    assert_eq!(offer(&p,69999),Some((6999900,0,1200)));
    p=Plan::new(Profile::Ample,Stage::Preload,T);
    assert_eq!((p.rate,p.edges.len()),(78_290_712,0));
    assert_eq!(offer(&p,1),Some((60_000,0,4096)));
    assert_eq!(offer(&p,385),Some((480_000,0,1000)));
    p=Plan::new(Profile::Step,Stage::Preload,T);
    assert_eq!(p.edges,[(T+500_000,78_290_712)]);
    assert_eq!(offer(&Plan::new(Profile::Step,Stage::Peak,T),6119),Some((966666,0,1200)));
    assert_eq!(offer(&Plan::new(Profile::Step,Stage::Light,T),59),Some((1475000,1,96)));
}
#[test]
fn credit_and_ties(){
    let plan=Plan::new(Profile::Pressure,Stage::Preload,T);
    let (ops,_)=run(&plan,None);
    assert!(ops.contains(&Op::Input(T+480000,T+480000,0,91,1000,84000,85000,false)));
    assert!(ops.contains(&Op::Input(T+480000,T+480000,0,92,1000,85000,85000,true)));
    assert!(ops.contains(&Op::Debit(T+480000,3,1000,0,3096*8000000,T+480000,13600000)));
    assert!(ops.contains(&Op::Edge(T+500000,T+500000,66000000,51000,96*8000000)));
    assert!(ops.contains(&Op::Debit(T+500110,41,51000,50000,28000000,T+500110,66000000)));
    assert!(ops.contains(&Op::Send(T+10000,T+10000,0,1,4096,T+10000)));
    let sent:Vec<_>=ops.iter().filter_map(|op|match op {
        Op::Send(_,_,_,id,_,_) => Some(*id),
        _ => None,
    }).collect();
    assert_eq!(sent,(1..=91).collect::<Vec<_>>(),"propagation FIFO");
    assert!(ops.contains(&Op::Poll(T-1000,T-1000,T+9000,T-1000,10000,T-1000,Wake::Interrupt)));
    let mut io=Virtual{at:T-1000,..Default::default()};
    for (i,(offset,side,n)) in [(490000,1,96),(500000,0,4096),(500000,0,1200)].into_iter().enumerate(){
        io.offers.push_back((T+offset,side,payload(i as u64+1,side,n)));
    }
    let mut rows=vec![];
    drive(&mut io,&plan,T+600000,&mut Journal::default(),|t|Ok(t>T+510000),|_,op|{rows.push(op);Ok(())}).unwrap();
    let edge=rows.iter().position(|o|matches!(o,Op::Edge(..))).unwrap();
    assert!(matches!(rows[edge+1],Op::Send(_,_,1,1,96,_)));
    assert!(rows.contains(&Op::Debit(T+500146,3,1200,0,36000000,T+500146,66000000)));
}
#[test]
fn low_deadline(){
    let p=Plan::new(Profile::Pressure,Stage::Light,T);
    let mut io=Virtual{at:T-1,..Default::default()};
    for (i,n) in [4096,1200,1200,1200].into_iter().enumerate(){
        io.offers.push_back((T,0,payload(i as u64+1,0,n)));
    }
    let mut ops=vec![];
    let result=drive(&mut io,&p,T+50000,&mut Journal::default(),|t|Ok(t>T+1000),|_,op|{ops.push(op);Ok(())});
    assert!(result.is_ok(), "no early debit: {result:?}");
    assert!(ops.contains(&Op::Poll(T,T,T+706,T,706,T+706,Wake::Timer)));
    assert!(ops.contains(&Op::Debit(T+1412,3,2400,1200,3200000,T+1412,13600000)));
    assert!(ops.contains(&Op::Poll(T+1412,T+1412,T+2118,T+1412,706,T+2118,Wake::Timer)));
    assert!(ops.contains(&Op::Poll(T+2118,T+2118,T+10000,T+2118,7882,T+10000,Wake::Timer)));
}
#[test]
fn limits_and_failures(){
    let plan=Plan::new(Profile::Step,Stage::Media,T);
    for n in [0,4097] {
        let mut io=Virtual{at:T-1,..Default::default()};
        io.offers.push_back((T,1,vec![0;n]));
        let result=drive(&mut io,&plan,T+50000,&mut Journal::default(),|_|Ok(false),|_,_|Ok(()));
        assert!(result.is_err(), "input must be checked until fenced");
        let err=result.unwrap_err();
        assert_eq!(err.to_string(),"invalid datagram");
    }
    let mut io=Virtual{at:T-1,..Default::default()};
    let mut journal=Journal{attempted:[0,1<<20],persisted:[0,1<<20]};
    let err=drive(&mut io,&plan,T+50000,&mut journal,|_|Ok(false),|_,_|Ok(())).unwrap_err();
    assert_eq!(err.to_string(),"proxy record ceiling");
    assert_eq!(journal.attempted[1],journal.persisted[1]+1);
    let mut io=Virtual{at:T-1,..Default::default()};
    let err=drive(&mut io,&plan,T+50000,&mut Journal::default(),|_|Ok(false),|_,_|Ok(())).unwrap_err();
    assert_eq!(err.to_string(),"proxy watchdog");
    assert_eq!(io.at,T+59_999);
}
#[derive(Default)]
struct Echo {at:u64,rx:VecDeque<(usize,Vec<u8>)>,wrong:bool}
impl Endpoints for Echo{
    fn now(&self)->u64{self.at}
    fn write(&mut self,side:usize,p:&[u8])->Result<usize>{
        self.rx.push_back((side,p.to_vec()));
        Ok(p.len()-self.wrong as usize)
    }
    fn read(&mut self,index:usize)->Result<Read>{
        self.at+=100;
        if self.rx.front().is_some_and(|x|x.0!=index){
            let (side,p)=self.rx.pop_front().unwrap();
            return Ok(Read::Packet(side,p))
        }
        Ok(Read::Empty)
    }
}
#[test]
fn endpoint_actions(){
    let plan=Plan::new(Profile::Step,Stage::Light,1000);
    let mut io=Echo::default();
    let mut rows=vec![];
    let result=collect(&mut io,&plan,2_000_000,||Ok(true),|o|{rows.push(o);Ok(())});
    assert!(result.is_ok(),"probe markers must round-trip: {result:?}");
    assert_eq!(rows.len(),120);
    assert_eq!(rows[0],Observation::Tx(1,0,96,1000,1000,1000));
    assert_eq!(rows[1],Observation::Rx(1,0,96,1200));
    assert_eq!(rows[118],Observation::Tx(60,1,96,1476000,1476000,1476000));
    assert_eq!(io.at,1636200);
    let mut fenced=0;
    let mut io=Echo::default();
    collect(&mut io,&plan,2_000_000,||{fenced+=1;Ok(fenced==2)},|_|Ok(())).unwrap();
    assert_eq!(fenced,2);
    assert_eq!(collect(&mut Echo::default(),&plan,900,||Ok(false),|_|Ok(())).unwrap_err().to_string(),"suite wall");
    let mut io=Echo{wrong:true,..Default::default()};
    assert!(collect(&mut io,&plan,2000,||Ok(true),|_|Ok(())).unwrap_err().to_string().contains("short"));
    let x=payload(77,1,96);
    assert_eq!(&x[..11],&[77,0,0,0,0,0,0,0,96,0,1]);
    assert!(marker(&x,0).is_err());
    assert!(marker(&x[..95],1).is_err());
    assert!(marker(&payload(0,0,96),0).is_err());
}
