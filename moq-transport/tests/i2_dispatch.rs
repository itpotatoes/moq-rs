#![cfg(feature="i1")]
//! Hand vectors exercise the production ports, with no network or media roles.
use bytes::Bytes;
use moq_transport::i1::{dispatch::*,g,gate::Poll,wire,Report};
use serde_json::{json,Value};
use std::sync::{Arc,Mutex,atomic::{AtomicU64,Ordering::SeqCst}};

const T:u64=20_000_000;
const RUN:u64=26;
const ARMS:[Arm;9]=[Arm::Full,Arm::AllBase,Arm::Blind,Arm::Sub,Arm::L1,Arm::L6,Arm::L30,Arm::Relay,Arm::Fresh];
fn due(i:usize)->u64{g(T,i)}
fn frames(n:usize)->Vec<[[usize;2];16]>{
    let mut f=[[0;2];16];
    for t in 0..n{f[t]=[201,1+t];}
    vec![f;15]
}
fn plan(arm:Arm)->Arc<Plan>{
    Plan::new(RUN,T,"a".repeat(64),Fixture::Comparison,Some(arm),&frames(12),0).unwrap()
}
fn r(seq:u64)->Ref{Ref{role:"wire".into(),seq}}
fn refs()->Receipt{Receipt{generation:r(1),read:r(2),validation:r(3)}}
fn report(v:u8,j:usize,mask:u16)->Report{
    Report{run:RUN,viewer:v,j,mask,sample_us:due(j),generation_us:due(j),read_us:due(j)}
}
fn binding(tier:u8,id:u64)->Binding{
    Binding{tier,request:2*id,alias:2*id,incarnation:id,client_session:7,relay_session:8,lower:(0,0),install:r(4)}
}
#[derive(Default)]
struct Clock{now:AtomicU64,rows:Mutex<Vec<(u64,Value)>>,digests:Mutex<Vec<Vec<u8>>>}
impl Capture for Clock{
    fn now(&self)->u64{self.now.load(SeqCst)}
    fn record(&self,at:u64,row:Value)->Ref{
        let mut rows=self.rows.lock().unwrap();
        rows.push((at,row));
        Ref{role:"relay".into(),seq:rows.len() as u64}
    }
    fn sha256(&self,data:&[u8])->String{
        self.digests.lock().unwrap().push(data.to_vec());
        "a".repeat(64) // role tests check the production SHA-256 provider
    }
}
impl Clock{
    fn at(&self,t:u64){self.now.store(t,SeqCst)}
    fn rows(&self,k:&str)->Vec<Value>{
        self.rows.lock().unwrap().iter().filter(|(_,x)|x["kind"]==k).map(|(_,x)|x.clone()).collect()
    }
}
struct Rig{p:Arc<Plan>,clock:Arc<Clock>,hub:Fanout,tick:usize}
impl Rig{
    fn new(arm:Arm)->Self{Self::with(plan(arm))}
    fn with(p:Arc<Plan>)->Self{
        let clock=Arc::new(Clock::default());
        clock.at(T-1);
        let hub=Fanout::new(p.clone(),clock.clone()).unwrap();
        Self{p,clock,hub,tick:0}
    }
    fn viewer(&self,v:u8)->Arc<Mutex<Relay>>{self.hub.viewer(v).unwrap()}
    fn commit(&self,v:u8,j:usize,mask:u16){
        assert_eq!(self.viewer(v).lock().unwrap().fixture_report(report(v,j,mask),refs()).unwrap(),CommitResult::First);
    }
    fn read(&self)->Read{Read{work:Value::Null,stream:1,complete:r(2),complete_us:self.clock.now()}}
    fn through(&mut self,i:usize)->[bool;3]{
        let mut pending=[false;3];
        while self.tick<=3*i{
            let j=self.tick;
            let obj=wire::Media{tier:0,index:j,t0:T,length:wire::tick_len(j)};
            let bytes=obj.encode(obj.scheduled()).unwrap();
            let mut forwarded=Vec::new();
            pending=self.hub.tick(j,bytes.clone(),j as u64,j as u64,self.read(),|v,k,b|{
                assert_eq!((k,&b),(j,&bytes));forwarded.push(v);Ok(())
            }).unwrap();
            if self.p.fixture()!=Fixture::LifeB{assert_eq!(forwarded,vec![0,1,2]);}
            if j<3*i{self.finish(j/3,pending);}
            self.tick+=1;
        }
        pending
    }
    fn finish(&self,i:usize,pending:[bool;3]){
        for (v,do_it) in pending.into_iter().enumerate(){
            if do_it{self.viewer(v as u8).lock().unwrap().finish_anchor(i).unwrap();}
        }
    }
    fn visual(&mut self,i:usize,t:u8){
        let m=wire::Media{tier:t,index:i,t0:T,length:self.p.table()[&(i,t)]};
        self.hub.visual((i,t),m.encode(due(i)).unwrap(),0,0,self.read()).unwrap();
    }
    fn schedule(&self,i:usize){
        for v in 0..3{self.viewer(v).lock().unwrap().scheduled(i).unwrap();}
    }
    fn past(&mut self,i:usize){
        for k in 0..i{
            self.clock.at(due(k)+1);
            if !matches!(self.p.arm(),Some(Arm::Fresh|Arm::Relay)){self.schedule(k)}
            let pending=self.through(k);self.finish(k,pending);
        }
    }
}

#[test]
fn all_triggers_and_physical_paths(){
    for arm in ARMS{
        let mut rig=Rig::new(arm);
        let anchor=matches!(arm,Arm::Fresh|Arm::Relay);
        for v in 0..3{
            let owner=rig.viewer(v);
            let mut s=owner.lock().unwrap();
            for tier in 1..=24{s.install(|_|Ok(binding(tier,tier as u64))).unwrap();}
        }
        if anchor {
            rig.clock.at(T+1);
            assert!(rig.viewer(0).lock().unwrap().scheduled(0).is_err());
        }
        rig.past(3);
        rig.clock.at(due(3));
        for v in 0..3{rig.commit(v,0,7);}
        rig.clock.at(due(3)+1);
        if anchor{
            for v in 0..3{
                let owner=rig.viewer(v);
                let mut s=owner.lock().unwrap();
                assert!(s.scheduled(3).is_err());
                assert!(s.intent(3).is_none());
            }
            assert_eq!(rig.clock.rows("DecisionTrigger").len(),9);
        }else{rig.schedule(3);}
        for t in (1..=24).rev(){rig.visual(3,t);}
        rig.clock.at(due(3)+3);
        for v in 0..3{rig.commit(v,2,0b111000);}
        rig.clock.at(due(3)+4);
        let pending=rig.through(3);
        assert_eq!(pending,[anchor;3]);
        rig.clock.at(due(3)+5);
        rig.finish(3,pending);
        for v in 0..3{
            let owner=rig.viewer(v);
            let mut s=owner.lock().unwrap();
            assert!(s.activated(3));
            let expected:Vec<u8>=match (arm,v){
                (Arm::Sub,0)=>{
                    assert!(s.intent(3).is_none());
                    assert_eq!(rig.clock.rows("CatalogueCommit").len(),4);
                    (7..=24).chain(1..=6).collect()
                }
                (Arm::Full|Arm::AllBase,0)=>(7..=24).chain(1..=6).collect(),
                (Arm::Blind,0)=>(19..=24).collect(),
                (Arm::Fresh,0)=>(7..=12).collect(),
                (Arm::Fresh,_)=>vec![7,8,9,10,11,12,13,5],
                (_,0)=>(1..=6).collect(),
                _=>vec![7,1,2,3,4,5,6],
            };
            if let Some(intent)=s.intent(3){
                assert_eq!(intent.layers,expected,"{arm:?} v{v}");
                assert_eq!(intent.decision.unwrap().at_us,due(3)+if anchor{5}else{1});
                let rows=rig.clock.rows("DecisionTrigger");
                let trigger=rows.iter().find(|x|x["version"]==intent.version).unwrap();
                assert_eq!(trigger["site"],if anchor{"anchor"}else{"scheduled"});
                assert_eq!(trigger["order"]["at_us"],due(3)+if anchor{4}else{1});
                if anchor{assert_eq!(trigger["history"]["eligible_words"][0],if arm==Arm::Fresh{5}else{1});}
                if matches!(arm,Arm::Full|Arm::Blind|Arm::AllBase)&&v==0{
                    assert!(intent.winner.is_none() && trigger["history"].is_null());
                }
            }
            assert_eq!(s.jobs(),expected.len());
            for t in 1..=24{
                assert_eq!(s.work(((3,t),t as u64)).is_some(),expected.contains(&t));
            }
            for tier in expected{
                let id=((3,tier),tier as u64);
                assert_eq!(s.next_open(),Some(id));
                for stage in [Poll::Open,Poll::Prefix,Poll::Framing,Poll::Application]{
                    let mut called=false;
                    s.poll(id,stage,|_,w|{
                        called=true;
                        assert_eq!(w.physical["logical"]["tier"],tier);
                        assert_eq!(w.stage,stage);
                        assert_eq!(w.stream,if stage==Poll::Open{None}else{Some(99)});
                        if stage==Poll::Open{PollResult::Acquired(99)}else{PollResult::Progress(w.remaining)}
                    }).unwrap();
                    assert!(called);
                }
            }
            assert_eq!((s.jobs(),s.inversions(),s.waiting()),(0,0,(0,0)));
        }
        let records=rig.clock.rows("Admission");
        assert!(!records.is_empty());
        for row in &records{assert_eq!(row["order"]["at_us"],due(3)+if anchor{5}else{4});}
        let charges=rig.clock.rows("Charge");
        assert_eq!(charges.iter().filter(|r|r["action"]=="release").count()*2,charges.len());
        assert!(rig.clock.rows("Intent").iter().all(|row|row["executed"]==true));
    }
}

#[test]
fn selection_edges_and_current_row(){
    let mut f=frames(6);
    f[3][0]=[2,8]; f[3][1]=[16256,7];f[3][2]=[1_000,8];f[3][3]=[2,8];
    // 33, 8160, skip. Make the next cheaper layer fit exactly.
    f[3][1][0]=16188;
    let p=Plan::new(RUN,T,"a".repeat(64),Fixture::Comparison,Some(Arm::Blind),&f,0).unwrap();
    let row=p.row(3).unwrap();
    assert_eq!(row.lengths[3],8126);
    assert_eq!(row.points[3],8);
    let choose=|a,i,r:&Row|members(a,0,i,r,None,"missing").0;
    assert_eq!(choose(Arm::AllBase,3,row),[7,8,9,11,1,2,3,4,5]);
    assert_eq!(choose(Arm::AllBase,0,row),[1,2,3,4,5,7,8,9,11]);
    assert_eq!(choose(Arm::Blind,3,row),[7,8,1,2,5,6]);
    assert_eq!(choose(Arm::Blind,2,row),[5,6,7,8,9,10,11,12]);
    let mut other=row.clone();
    other.lengths.fill(20000);
    assert_eq!(choose(Arm::AllBase,3,&other),[7,9,11,1,3,5]);
    other.points[4]=8;
    assert_eq!(members(Arm::Blind,0,3,&other,Some(7),"ignored").0,[7,8,1,2,5,6]);
    other.points[4]=9;
    assert_eq!(choose(Arm::Blind,3,&other),[9,10,1,2,5,6]);
    assert_eq!(members(Arm::L1,0,4,row,Some(7<<10),"dated"),(vec![9],"first_base"));
    let edge=Row{occupied:1<<15,..Default::default()};
    assert_eq!(members(Arm::L1,1,3,&edge,Some(7),"dated"),(vec![31],"dated"));
    for arm in ARMS{
        assert!(choose(arm,3,&Row::default()).is_empty());
    }
    let mut bad=frames(6);
    bad[0]=[[0;2];16];
    assert!(Plan::new(RUN,T,"a".repeat(64),Fixture::Comparison,Some(Arm::Full),&bad,0).is_err());
    bad=frames(6);
    bad[0][1]=[10,0];
    assert!(Plan::new(RUN,T,"a".repeat(64),Fixture::Comparison,Some(Arm::Full),&bad,0).is_err());
}

#[test]
fn same_microsecond_fence_and_ties(){
    for arm in ARMS{
        let mut rig=Rig::new(arm);
        rig.past(4);
        rig.clock.at(due(4));
        for v in 0..3{rig.commit(v,0,7);}
        let pending=rig.through(4);
        for v in 0..3{
            let owner=rig.viewer(v);
            let mut s=owner.lock().unwrap();
            assert_eq!(s.fixture_report(report(v,1,56),refs()).unwrap(),CommitResult::DeferredUntil(due(4)+1));
        }
        rig.clock.at(due(4)+1);
        for v in 0..3{rig.commit(v,1,56);}
        if pending[0]{rig.finish(4,pending)}else{rig.schedule(4)}
        for v in 0..3{
            if v==0 && matches!(arm,Arm::Blind|Arm::Full|Arm::AllBase|Arm::Sub){continue}
            let owner=rig.viewer(v);
            let expected=if v==0 && matches!(arm,Arm::L6|Arm::L30){None}else{Some(0)};
            assert_eq!(owner.lock().unwrap().intent(4).unwrap().winner,expected);
        }
        let commits=rig.clock.rows("ReportCommit");
        assert_eq!(commits.len(),6);
        assert_eq!(commits[3]["order"]["at_us"],due(4)+1);
    }
    for early in [true,false]{
        let mut rig=Rig::new(Arm::Fresh);
        rig.past(4);
        rig.clock.at(due(4)+1);
        for v in 0..3{rig.commit(v,1,7);if early{rig.commit(v,4,56);}}
        let pending=rig.through(4);
        if !early{for v in 0..3{rig.commit(v,4,56);}}
        rig.clock.at(due(4)+2);
        rig.finish(4,pending);
        for v in 0..3{
            let owner=rig.viewer(v);
            let s=owner.lock().unwrap();
            assert_eq!(s.intent(4).unwrap().winner,Some(if early{4}else{1}));
            assert_eq!(s.intent(4).unwrap().reason,if early{"lag0"}else{"dated_recovery"});
        }
    }
}

#[test]
fn dated_recovery_and_startup(){
    for arm in [Arm::Fresh,Arm::Relay,Arm::L1]{
        for age in [0,1,2,6,7]{
            let mut rig=Rig::new(arm);
            rig.clock.at(T);
            for v in 0..3{rig.commit(v,0,7);}
            rig.past(9);
            rig.clock.at(due(9)+1);
            for v in 0..3{rig.commit(v,9-age,56);}
            if arm==Arm::L1{rig.schedule(9);}
            rig.clock.at(due(9)+2);
            let pending=rig.through(9);
            rig.clock.at(due(10));
            for v in 0..3{rig.commit(v,10,7);}
            rig.finish(9,pending);
            for v in 0..3{
                let owner=rig.viewer(v);
                let s=owner.lock().unwrap();
                for i in 0..3{
                    let start=s.intent(i).unwrap();
                    assert_eq!(start.winner,None);
                    assert_eq!(start.reason,"startup");
                    assert_eq!(start.layers.len(),if v==0{8}else{24});
                    if arm==Arm::Fresh{assert_eq!(start.candidate,Some(0));}
                }
                let d=s.intent(9).unwrap();
                assert_eq!(d.winner,if arm==Arm::Fresh && age<=6{Some(9-age)}else{None});
                if arm==Arm::Fresh{
                    assert_eq!(d.reason,match age{0=>"lag0",1=>"lag1",2=>"lag2",6=>"dated_recovery",_=>"stale"});
                }
            }
        }
    }
}

#[test]
fn late_join_shadow_and_unknown(){
    for arm in [Arm::Relay,Arm::Fresh]{
        for (a,delay,mask) in [(149999,0,7<<9),(150000,0,7<<9),(150001,0,7<<9),(150001,0,7<<8),(150000,1,7<<9)]{
            let mut rig=Rig::new(arm);
            let i=96;
            let j=due(i)+150000;
            rig.clock.at(due(i));
            for v in 0..3{
                rig.commit(v,i-3,mask);
                rig.viewer(v).lock().unwrap().install(|_|Ok(binding(19,19))).unwrap();
            }
            rig.visual(i,19);
            rig.clock.at(due(i)+a);
            let pending=rig.through(i);
            rig.clock.at(due(i)+a+delay);
            rig.finish(i,pending);
            for v in 0..3{
                let owner=rig.viewer(v);
                let mut s=owner.lock().unwrap();
                assert_eq!(s.activated(i),a+delay<=150000);
                assert_eq!(s.jobs(),usize::from(a+delay<=150000));
                assert!(s.shadow(i,None).unwrap().is_none());
                let shadow=s.shadow(i,Some(j)).unwrap();
                if a>150000{
                    let d=shadow.unwrap();
                    assert_eq!(d.decision,None);
                    assert_eq!(d.version["basis"],"no_anchor");
                    assert!(s.intent(i).is_none());
                    assert!(s.shadow(i,Some(j)).unwrap().is_none());
                    if v==0{
                        let bases:Vec<_>=d.layers.into_iter().filter(|x|x%2==1).map(|x|x/2).collect();
                        assert_eq!(bases,if mask==7<<9{vec![9,10,11]}else{vec![8,9,10]});
                    }
                }else{
                    assert!(shadow.is_none());
                    assert_eq!(s.intent(i).unwrap().decision.unwrap().at_us,due(i)+a+delay);
                }
            }
            let rows=rig.clock.rows("Intent");
            assert_eq!(rows.len(),3);
            for row in rows{
                assert_eq!(row["shadow_only"],a>150000);
                assert_eq!(row["executed"],a+delay<=150000);
            }
        }
        let rig=Rig::new(arm);
        rig.clock.at(T+150001);
        let owner=rig.viewer(0);
        let mut s=owner.lock().unwrap();
        assert!(s.shadow(0,Some(T+149999)).unwrap().is_none());
        let d=s.shadow(0,Some(T+150000)).unwrap().unwrap();
        assert_eq!(d.reason,"startup");
        assert_eq!(d.layers.len(),8);
    }
}

#[test]
fn holds_are_raw_and_survive_missed_refresh(){
    for (arm,span,count,last) in [(Arm::L1,1,417,419),(Arm::L6,6,70,417),(Arm::L30,30,14,393)]{
        let mut f=frames(12);
        f[4][0]=[0,0];
        let p=Plan::new(RUN,T,"a".repeat(64),Fixture::Comparison,Some(arm),&f,0).unwrap();
        let clock=Arc::new(Clock::default());
        let mut s=Relay::new(p,0,clock.clone()).unwrap();
        for i in 0..420{
            clock.at(clock.now().max(due(i)+1));
            if i==0{s.fixture_report(report(0,0,7),refs()).unwrap();}
            if i==3{clock.at(due(i)+150001);}
            if i==3+span+1{s.fixture_report(report(0,i-3,56),refs()).unwrap();}
            clock.at(clock.now().max(if (4..=7).contains(&i){due(3)+150001}else{0}));
            s.scheduled(i).unwrap();
        }
        assert!(!s.activated(3));
        if span>1{
            assert_eq!(s.intent(4).unwrap().layers,[3,4,5,6]);
            assert_eq!(s.intent(5).unwrap().layers,[1,2,3,4,5,6]);
            assert_eq!(s.intent(2+span).unwrap().winner,Some(0));
            assert_eq!(s.intent(4+span).unwrap().reason,"stale");
            assert_eq!(s.intent(4+span).unwrap().mask,None);
        }
        let rows=clock.rows("DecisionTrigger");
        assert_eq!(rows.len(),420);
        assert_eq!(rows.iter().skip(3).filter(|r|r["refresh"]==r["version"]["picture"]).count(),count);
        assert_eq!(rows[419]["refresh"],last);
        assert_eq!(rows[419]["cutoff_us"],due(last));
        assert_eq!(rows[3]["history"],rows[2+span]["history"]);
    }
}

#[test]
fn tail_and_immutable_history(){
    for arm in [Arm::Fresh,Arm::Relay]{
        let mut rig=Rig::new(arm);
        rig.clock.at(due(417));
        for v in 0..3{
            rig.commit(v,414,7);
            rig.commit(v,411,56);
            rig.commit(v,417,7<<9);
        }
        for i in 417..420{
            rig.clock.at(due(i)+1);
            if i==418{for v in 0..3{rig.commit(v,418,7<<6);}}
            let pending=rig.through(i);
            rig.finish(i,pending);
            for v in 0..3{
                let owner=rig.viewer(v);
                let s=owner.lock().unwrap();
                let d=s.intent(i).unwrap();
                assert_eq!(d.winner,Some(if arm==Arm::Fresh{i.min(418)}else{414}));
            }
        }
        let bytes=rig.clock.digests.lock().unwrap();
        let raw=bytes.last().unwrap();
        assert_eq!(raw.last(),Some(&b'\n'));
        let refs:Vec<Value>=serde_json::from_slice(raw).unwrap();
        assert_eq!(refs.iter().map(|r|r["index"].as_u64().unwrap()).collect::<Vec<_>>(),[411,414,417,418]);
    }
}

#[test]
fn ordered_wire_and_first_valid(){
    let rig=Rig::new(Arm::L1);
    let owner=rig.viewer(0);
    let mut s=owner.lock().unwrap();
    rig.clock.at(due(4));
    let good=report(0,0,7);
    assert!(s.receive_report(0,1,1,&report(0,1,7).encode(),due(4),refs()).is_err());
    assert!(s.receive_report(1,0,0,&good.encode(),due(4),refs()).is_err());
    assert_eq!(s.receive_report(0,0,0,&good.encode(),due(4),refs()),Ok(CommitResult::First));
    rig.clock.at(due(4)+1);
    assert_eq!(s.fixture_report(good,refs()),Ok(CommitResult::Duplicate));
    assert!(s.fixture_report(report(0,0,56),refs()).is_err());
    assert!(s.fixture_report(report(0,1,0),refs()).is_err());
    for i in 0..=4{s.scheduled(i).unwrap();}
    assert_eq!(s.intent(4).unwrap().winner,Some(0));
    assert_eq!(s.intent(4).unwrap().mask,Some(7));
    let c=rig.clock.rows("ReportCommit");
    assert_eq!(c.len(),2);
    assert_eq!(c[1]["first"]["order"],c[0]["order"]);
    assert_eq!(rig.clock.rows("ReportFailure").len(),4);
}

#[test]
fn fifo_commit_and_retained_names(){
    let mut f=frames(8);
    f[4][1]=[0,0];
    f[5][0]=[0,0];f[5][1]=[0,0];f[5][2]=[0,0];
    let p=Plan::new(RUN,T,"a".repeat(64),Fixture::Comparison,Some(Arm::Sub),&f,0).unwrap();
    let clock=Arc::new(Clock::default());
    let mut local=Local::new(p.clone(),0,clock.clone()).unwrap();
    let mut live:Names=(1..=8).map(|t|(t,2*t as u64)).collect();
    for i in 0..12{
        clock.at(due(i));
        if i==3{local.terminal();}
        let result=local.sample(i,7,|id,j,bytes|{
            assert_eq!((id,j),(18,i));
            assert_eq!(bytes.as_ref(),report(0,i,7).encode());
            clock.at(due(i)+1);
            if i==1{Err("enqueue")}else{Ok(())}
        });
        assert_eq!(result.is_ok(),matches!(i,0|2));
        clock.at(due(i)+2);
        if i==5{live.remove(&6);}
        let d=local.decision(i,&live,|d,stamp|{assert!(stamp()?.seq>d.decision.unwrap().seq);Ok(())}).unwrap();
        let names=d.desired.clone().unwrap();
        if i==0{assert_eq!(names,(1..=8).collect::<Vec<_>>());assert!(d.changes.is_empty());}
        if i==3{
            assert_eq!(d.winner,Some(0));
            assert_eq!(d.changes,vec![Change::Remove{tier:7,request:14},Change::Remove{tier:8,request:16},
                Change::Remove{tier:9,request:18},Change::Remove{tier:10,request:20},
                Change::Remove{tier:11,request:22},Change::Remove{tier:12,request:24},
                Change::Add(1),Change::Add(2),Change::Add(3),Change::Add(4)]);
        }
        if i==4{
            assert_eq!(d.winner,Some(0));
            assert_eq!(names,[1,2,3,4,5,6]);
            assert_eq!(d.layers,[1,2,5,6]);
        }
        if i==5{
            assert_eq!(d.winner,Some(2));
            assert_eq!(d.layers,[11]);
            assert_eq!(names,[1,2,3,4,5]);
        }
        if i==9{assert_eq!(d.reason,"stale");assert_eq!(names,d.layers);}
        live=names.into_iter().map(|t|(t,t as u64*2)).collect();
    }
    let commits=clock.rows("ReportCommit");
    assert_eq!(commits.len(),2);
    assert_eq!(commits[0]["order"]["at_us"],T+1);
    assert_eq!(clock.rows("Generation").len(),12);
    assert_eq!(clock.rows("ReportSample").len(),12);
    assert_eq!(clock.rows("ReportFailure").len(),10);
    assert_eq!(clock.rows("Intent")[5]["unreachable"],json!([11]));
}
#[test]
fn sub_public_latch_and_reentry(){
    let mut rig=Rig::new(Arm::Sub);
    let owner=rig.viewer(0);
    rig.clock.at(T+1);
    rig.schedule(0);
    rig.visual(0,20);
    rig.through(0);
    let mut s=owner.lock().unwrap();
    assert!(s.activated(0));
    assert_eq!(s.jobs(),0);
    rig.clock.at(T+150001);
    let mut wake=s.output_changes();
    s.install(|_|Ok(binding(20,1))).unwrap();
    assert!(wake.has_changed().unwrap());
    wake.borrow_and_update();
    let id=((0,20),1);
    assert_eq!(s.next_open(),Some(id));
    assert_eq!(rig.clock.rows("Admission")[0]["order"]["at_us"],T+150001);
    s.poll(id,Poll::Open,|_,_|PollResult::Pending).unwrap();
    s.simultaneous(&[(20,1)],|s|{
        assert_eq!(s.jobs(),0);
        Ok(())
    },|s|s.poll(id,Poll::Open,|_,_|panic!("cancelled open"))).unwrap();
    assert!(wake.has_changed().unwrap());
    s.install(|_|Ok(Binding{lower:(0,1),..binding(20,2)})).unwrap();
    assert_eq!(s.jobs(),0);
    s.fence(20,2).unwrap();
    s.install(|_|Ok(binding(20,3))).unwrap();
    s.poll(id,Poll::Open,|_,_|panic!("old identity")).unwrap();
    let new=((0,20),3);
    assert_eq!(s.next_open(),Some(new));
    s.poll(new,Poll::Open,|_,_|PollResult::Acquired(77)).unwrap();
    assert_eq!(s.work(new).unwrap().stream,Some(77));
    s.fence(20,3).unwrap();
    s.poll(new,Poll::Prefix,|_,_|panic!("fenced prefix")).unwrap();
    assert_eq!(rig.clock.rows("Admission").len(),2);
    assert_eq!(rig.clock.rows("Charge").len(),4);
    assert!(s.install(|_|Ok(binding(20,3))).is_err());
    assert_eq!(s.jobs(),0);
}

#[test]
fn inclusive_d_and_once_only_ingress(){
    let mut rig=Rig::new(Arm::Full);
    let owner=rig.viewer(0);
    for tier in 1..=4{owner.lock().unwrap().install(|_|Ok(binding(tier,tier as u64))).unwrap();}
    rig.clock.at(T);
    rig.through(0);
    rig.clock.at(T+1);
    rig.schedule(0);
    assert!(rig.hub.visual((0,1),Bytes::from_static(b"partial"),0,0,rig.read()).is_err());
    rig.hub.reset((0,1),r(8)).unwrap();
    rig.hub.reset((0,4),r(8)).unwrap();
    rig.clock.at(rig.p.drain());
    rig.visual(0,2);
    rig.hub.reset((0,2),r(8)).unwrap();
    assert!(rig.hub.visual((0,2),Bytes::new(),0,0,rig.read()).is_err());
    let id=((0,2),2);
    {
        let mut s=owner.lock().unwrap();
        assert_eq!(s.jobs(),1);
        s.poll(id,Poll::Open,|_,_|PollResult::Acquired(1)).unwrap();
        for stage in [Poll::Prefix,Poll::Framing]{s.poll(id,stage,|_,w|PollResult::Progress(w.remaining)).unwrap();}
        s.poll(id,Poll::Application,|start,_|{
            assert_eq!(start.at_us,rig.p.drain());
            rig.clock.at(start.at_us+1);
            PollResult::Progress(1)
        }).unwrap();
        assert_eq!(s.work(id).unwrap().remaining,rig.p.table()[&(0,2)]-1);
        s.poll(id,Poll::Application,|_,_|panic!("post-D")).unwrap();
        assert_eq!(s.jobs(),0);
    }
    rig.visual(0,3);
    assert_eq!(rig.clock.rows("GateInput").len(),12);
    assert_eq!(rig.clock.rows("Admission").len(),1);
    assert_eq!(rig.clock.rows("Charge").len(),2);
}

#[test]
fn pre_anchor_capacity_and_release(){
    let p=Plan::new(RUN,T,"a".repeat(64),Fixture::LifeA,Some(Arm::L1),&frames(16),10).unwrap();
    let mut rig=Rig::with(p);
    let owner=rig.viewer(1);
    for tier in 1..=32{owner.lock().unwrap().install(|_|Ok(binding(tier,tier as u64))).unwrap();}
    for i in 0..6{
        rig.clock.at(due(i)+1);
        rig.schedule(i);
        for t in 1..=32{rig.visual(i,t);}
        let n=(i+1).min(5);
        assert_eq!(owner.lock().unwrap().waiting(),(32*n,16*265*n));
    }
    assert_eq!(owner.lock().unwrap().jobs(),0);
    owner.lock().unwrap().disconnect().unwrap();
    assert_eq!(owner.lock().unwrap().waiting(),(0,0));
    assert_eq!(rig.clock.rows("Charge").len(),384);
}

#[test]
fn lifecycle_cancel_and_siblings(){
    for kind in [Fixture::LifeA,Fixture::LifeB]{
        let p=Plan::new(RUN,T,"a".repeat(64),kind,Some(Arm::L1),&frames(8),10).unwrap();
        let mut rig=Rig::with(p);
        for v in 0..3{
            for tier in [1,2]{rig.viewer(v).lock().unwrap().install(|_|Ok(binding(tier,tier as u64))).unwrap();}
        }
        rig.past(4);
        for i in 4..30{
            rig.clock.at(due(i));
            for v in 0..3{rig.commit(v,i-3,7);}
            rig.clock.at(due(i)+1);
            rig.schedule(i);
            rig.through(i);
            rig.visual(i,1);
            rig.visual(i,2);
            for v in 0..3{
                let owner=rig.viewer(v);
                let mut s=owner.lock().unwrap();
                let id=((i,1),1);
                if kind==Fixture::LifeB && v==1 && i>4{assert_eq!(s.jobs(),0);continue}
                assert!(s.work(id).is_some());
                let cancel=kind==Fixture::LifeB && v==1;
                assert!(!s.poll(id,Poll::Open,|_,_|PollResult::Pending).unwrap());
                let mut cancelled=false;
                assert_eq!(s.poll_b(id,Poll::Open,|_,_|PollResult::Acquired(44),|key|{
                    assert_eq!(key,id);
                    cancelled=true;
                    Ok(())
                }).unwrap(),cancel);
                assert_eq!(cancelled,cancel);
                if cancel{
                    assert_eq!(s.jobs(),0);
                    s.poll(id,Poll::Prefix,|_,_|panic!("prefix before cancellation")).unwrap();
                }else{
                    s.poll(id,Poll::Prefix,|_,_|PollResult::Progress(1)).unwrap();
                    assert_eq!(s.work(id).unwrap().cursor,1);
                }
            }
        }
        let b=rig.clock.rows("Barrier");
        if kind==Fixture::LifeB{
            assert_eq!(b.len(),2);
            assert_eq!(b[0]["signal"],"open_before_prefix");
            assert_eq!(b[1]["signal"],"cancel_v1");
        }else{assert!(b.is_empty());}
    }
}

#[test]
fn stagger_and_independent_fast_inputs(){
    for arm in [Arm::Relay,Arm::Fresh]{
        for slow in [7,448]{
            let mut rig=Rig::new(arm);
            rig.past(5);
            rig.clock.at(due(5));
            for v in 0..3{rig.commit(v,2,if v==0{slow}else{7});}
            rig.clock.at(due(5)+1);
            for v in 0..3{rig.commit(v,4,56);}
            for j in 13..=15{
                let obj=wire::Media{tier:0,index:j,t0:T,length:wire::tick_len(j)};
                let pending=rig.hub.tick(j,obj.encode(obj.scheduled()).unwrap(),j as u64,j as u64,rig.read(),|v,_,_|{
                    if j==15{rig.clock.at(due(5)+2+v as u64);}
                    Ok(())
                }).unwrap();
                if j==15{
                    rig.clock.at(due(6));
                    // The hidden suffix is available at execution, never at A.
                    for v in 0..3{rig.commit(v,6,slow);}
                    rig.finish(5,pending);
                }
            }
            let triggers=rig.clock.rows("DecisionTrigger");
            for v in 0..3{
                let owner=rig.viewer(v);
                let s=owner.lock().unwrap();
                let d=s.intent(5).unwrap();
                let event=triggers.iter().find(|x|x["version"]==d.version).unwrap();
                assert_eq!(event["order"]["at_us"],due(5)+2+v as u64);
                assert_eq!(event["cutoff_us"],if arm==Arm::Fresh{due(5)+2+v as u64}else{due(5)});
                assert_eq!(d.winner,Some(if arm==Arm::Fresh{4}else{2}));
                if v>0{
                    assert_eq!(d.mask,Some(if arm==Arm::Fresh{56}else{7}));
                    assert_eq!(d.layers.len(),if arm==Arm::Fresh{8}else{7});
                }
            }
        }
    }
}

#[test]
fn malformed_and_ordered_cancel(){
    let mut rig=Rig::new(Arm::Full);
    let owner=rig.viewer(0);
    owner.lock().unwrap().install(|_|Ok(binding(1,1))).unwrap();
    rig.clock.at(T+1);
    rig.schedule(0);
    rig.through(0);
    rig.visual(0,1);
    let id=((0,1),1);
    let mut s=owner.lock().unwrap();
    s.poll(id,Poll::Open,|_,_|PollResult::Acquired(3)).unwrap();
    s.poll(id,Poll::Prefix,|_,_|PollResult::Progress(1)).unwrap();
    assert_eq!(s.work(id).unwrap().cursor,1);
    s.cancel(id).unwrap();
    assert!(s.cancel(id).is_err());
    s.poll(id,Poll::Prefix,|_,_|panic!("write after cancellation")).unwrap();
    let charges=rig.clock.rows("Charge");
    assert_eq!(charges.len(),2);
    assert_eq!(charges[0]["charge_id"],charges[1]["charge_id"]);
    assert_eq!(charges[0]["bytes_B"],132);
    assert_eq!(charges[0]["action"],"acquire");
    assert_eq!(charges[1]["action"],"release");
    assert_eq!(rig.clock.rows("GateInput")[0]["valid"],true);
    assert_eq!(rig.clock.rows("Anchor").len(),3);
    assert_eq!(rig.clock.rows("Validation").len(),2);
    assert_eq!(rig.clock.rows("Join").len(),3);
    assert_eq!(rig.clock.rows("Join")[0]["state"],"activated");
}

#[test]
fn r_trigger_has_uncached_history_even_when_choice_agrees(){
    let mut rig=Rig::new(Arm::Relay);
    rig.past(3);
    rig.clock.at(due(3));
    rig.commit(0,0,7);
    rig.clock.at(due(3)+1);
    let owner=rig.viewer(0);
    assert!(owner.lock().unwrap().scheduled(3).is_err());
    assert_eq!(rig.clock.rows("DecisionTrigger").len(),9);
    rig.clock.at(due(3)+2);
    rig.commit(0,1,7);
    let high=rig.clock.rows("ReportCommit")[1]["order"]["seq"].clone();
    let pending=rig.through(3);
    assert_eq!(rig.clock.rows("DecisionTrigger")[9]["history"]["high_water_seq"],high);
    assert_eq!(rig.clock.rows("DecisionTrigger")[9]["history"]["eligible_words"][0],1);
    assert_eq!(rig.clock.rows("DecisionTrigger")[9]["cutoff"],"R");
    rig.clock.at(due(3)+3);
    rig.finish(3,pending);
    let s=owner.lock().unwrap();
    let d=s.intent(3).unwrap();
    assert_eq!(d.winner,Some(0));
    assert_eq!(d.decision.unwrap().at_us,due(3)+3);
    assert_eq!(d.layers,[1,2,3,4,5,6]);
}

#[test]
fn missed_refresh_and_future_index(){
    let mut rig=Rig::new(Arm::Fresh);
    rig.past(4);
    rig.clock.at(due(5));
    rig.commit(0,5,7<<6);
    rig.commit(0,2,56);
    let pending=rig.through(4);
    rig.finish(4,pending);
    let owner=rig.viewer(0);
    let s=owner.lock().unwrap();
    let d=s.intent(4).unwrap();
    assert_eq!(d.winner,Some(2));
    assert_eq!(d.reason,"lag2");
}

#[test]
fn deadline_cancellation_and_late_install(){
    let mut rig=Rig::new(Arm::Sub);
    rig.clock.at(T+1);
    rig.schedule(0);
    rig.visual(0,1);
    rig.clock.at(T+150001);
    rig.through(0);
    let owner=rig.viewer(0);
    let mut s=owner.lock().unwrap();
    s.install(|_|Ok(binding(1,1))).unwrap();
    assert!(!s.activated(0));
    assert_eq!(s.jobs(),0);
    assert!(rig.clock.rows("Admission").is_empty());
}

#[test]
fn local_twelve_relay_eleven_on_the_same_reports(){
    // Each sender commit is real in its own FIFO. Index 12 reaches the
    // relay a microsecond too late. No echo, feedback or report ACK.
    let sub=plan(Arm::Sub);
    let clock=Arc::new(Clock::default());
    let mut local=Local::new(sub,0,clock.clone()).unwrap();
    let mut relay=Relay::new(plan(Arm::L1),0,clock.clone()).unwrap();
    let mut records=Vec::new();
    let live=Names::new();
    for i in 0..=16{
        clock.at(due(i));
        let offered=local.sample(i,if i==12{56}else{7},|_,_,b|{records.push(b);Ok(())});
        assert_eq!(offered.is_ok(),i<=13);
        if i<12{relay.receive_report(0,i as u64,i as u64,&records[i],due(i),refs()).unwrap();}
        if i==13{local.send_failed(13,r(99));}
        clock.at(due(i)+1);
        let _=local.decision(i,&live,|d,_|{
            if i==15{assert_eq!(d.winner,Some(12));assert_eq!(d.mask,Some(56));}
            if i==16{assert_eq!(d.winner,Some(13));}
            Ok(())
        }).unwrap();
        if i==15{relay.receive_report(0,12,12,&records[12],clock.now(),refs()).unwrap();}
        relay.scheduled(i).unwrap();
    }
    assert_eq!(relay.intent(16).unwrap().winner,Some(12));
    assert_eq!(relay.intent(15).unwrap().winner,Some(11));
    assert_eq!(relay.intent(15).unwrap().mask,Some(7));
}
