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
            if self.p.fixture()==Fixture::LifeB && j>12{
                assert_eq!(forwarded,[0,2]);
            }else{assert_eq!(forwarded,[0,1,2]);}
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
            let (timely,commit)=(a+delay<=150000,if a>150000{Value::Null}else{json!(due(i)+a+delay)});
            assert_eq!(rig.clock.rows("Intent").len(),3);
            for v in 0..3{
                let (joins,intents)=settled(&rig,v,i);
                assert_eq!(joins,[json!([if timely{"activated"}else{"missed_J"},j,due(i)+a+delay,if timely{json!([true,true,true])}else{Value::Null}])]);
                assert_eq!(intents,[json!([a>150000,timely,commit])]);}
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
            if i==419{for v in 0..3{rig.commit(v,416,7);rig.commit(v,419,56);}}
            let pending=rig.through(i);
            rig.finish(i,pending);
            for v in 0..3{
                let owner=rig.viewer(v);
                let s=owner.lock().unwrap();
                let d=s.intent(i).unwrap();
                assert_eq!(d.winner,Some(if arm==Arm::Fresh{i}else{414}));
            }
        }
        let bytes=rig.clock.digests.lock().unwrap();
        let raw=bytes.last().unwrap();
        assert_eq!(raw.last(),Some(&b'\n'));
        let refs:Vec<Value>=serde_json::from_slice(raw).unwrap();
        assert_eq!(refs.iter().map(|r|r["index"].as_u64().unwrap()).collect::<Vec<_>>(),[411,414,416,417,418,419]);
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

        let result=local.sample(i,7,|id,j,bytes|{
            assert_eq!((id,j),(18,i));
            assert_eq!(bytes.as_ref(),report(0,i,7).encode());
            clock.at(due(i)+1);
            if i==1{Err("enqueue")}else{Ok(())}
        });
        assert_eq!(result.is_ok(),i==0);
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
            assert_eq!(d.winner,Some(0));
            assert_eq!(d.layers,[11]);
            assert_eq!(names,[1,2,3,4,5]);
        }
        if i==9{assert_eq!(d.reason,"stale");assert_eq!(names,d.layers);}
        live=names.into_iter().map(|t|(t,t as u64*2)).collect();
    }
    let commits=clock.rows("ReportCommit");
    assert_eq!(commits.len(),1);
    assert_eq!(commits[0]["order"]["at_us"],T+1);
    assert_eq!(clock.rows("Generation").len(),12);
    assert_eq!(clock.rows("ReportSample").len(),12);
    assert_eq!(clock.rows("ReportFailure").len(),11);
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
        for i in 0..30{
            rig.clock.at(due(i));
            for v in 0..3{
                if kind==Fixture::LifeB && v==1 && i>4{continue}
                let data=report(v,i,7).encode();
                let result=rig.viewer(v).lock().unwrap().receive_report(v,i as u64,i as u64,&data,due(i),refs());
                assert_eq!(result,Ok(CommitResult::First));
            }
            rig.clock.at(due(i)+1);
            rig.schedule(i);
            rig.through(i);
            if i<4{continue}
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
        for j in 88..90{
            let obj=wire::Media{tier:0,index:j,t0:T,length:wire::tick_len(j)};
            rig.clock.at(obj.scheduled());
            let mut sent=vec![];
            rig.hub.tick(j,obj.encode(obj.scheduled()).unwrap(),j as u64,j as u64,rig.read(),|v,k,data|{
                assert_eq!((k,data),(j,obj.encode(obj.scheduled())?));
                sent.push(v);Ok(())
            }).unwrap();
            assert_eq!(sent,if kind==Fixture::LifeB{vec![0,2]}else{vec![0,1,2]});
        }
        for v in [0,2]{
            let indices:Vec<_>=rig.clock.rows("ReportCommit").into_iter().filter(|x|x["viewer"]==v)
                .map(|x|x["index"].as_u64().unwrap()).collect();
            assert_eq!(indices,(0..30).collect::<Vec<_>>());
        }
        let b=rig.clock.rows("Barrier");
        if kind==Fixture::LifeB{
            let cancelled:Vec<_>=rig.clock.rows("Join").into_iter().filter(|x|x["viewer"]==1 && x["picture"].as_u64().unwrap()>4).collect();
            assert_eq!(cancelled.len(),25);
            assert!(cancelled.iter().all(|x|x["state"]=="cancelled"));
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
    rig.clock.at(due(3)+3);
    rig.finish(3,pending);
    assert_eq!(rig.clock.rows("DecisionTrigger")[9]["history"]["high_water_seq"],high);
    assert_eq!(rig.clock.rows("DecisionTrigger")[9]["history"]["eligible_words"][0],1);
    assert_eq!(rig.clock.rows("DecisionTrigger")[9]["cutoff"],"R");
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

struct Cost {
    clock:Arc<Clock>, kind:&'static str,
}
impl Capture for Cost{
    fn now(&self)->u64{self.clock.now()}
    fn record(&self,at:u64,row:Value)->Ref{
        if self.kind=="release" && row["kind"]=="Charge" && row["resource"]=="waiting" && row["action"]=="release"{
            self.clock.at(due(420)+3_000_001);
        }
        let charge=row["kind"]==self.kind;
        let record=self.clock.record(at,row);
        if charge{self.clock.now.fetch_add(1,SeqCst);}
        record
    }
    fn sha256(&self,data:&[u8])->String{
        if self.kind=="hash"{self.clock.now.fetch_add(1,SeqCst);}
        self.clock.sha256(data)
    }
}
fn with_cost(arm:Arm,kind:&'static str)->Rig{
    let p=plan(arm);
    let clock=Arc::new(Clock::default());
    let sink=Arc::new(Cost{clock:clock.clone(),kind});
    let hub=Fanout::new(p.clone(),sink).unwrap();
    Rig{p,clock,hub,tick:0}
}

#[test]
fn expiry_rechecks_commit_and_registration(){
    let rig=with_cost(Arm::L1,"Join");
    let owner=rig.viewer(0);
    let mut relay=owner.lock().unwrap();
    rig.clock.at(due(5));
    for j in 0..=2{
        relay.receive_report(0,j as u64,j as u64,&report(0,j,7).encode(),due(5),refs()).unwrap();
    }
    assert_eq!(rig.clock.rows("ReportCommit")[0]["order"]["at_us"],due(5)+1);
    for i in 0..=5{relay.scheduled(i).unwrap();}
    assert_eq!(relay.intent(5).unwrap().winner,None);

    // Already late for J(0). Its record takes us strictly past J(1).
    let mut rig=with_cost(Arm::L1,"Join");
    rig.clock.at(T);
    rig.through(0);
    let j=due(1)+150_000;
    rig.clock.at(j);
    rig.through(1);
    let anchors=rig.clock.rows("Anchor");
    assert_eq!(anchors[3]["order"]["at_us"],j+2);
    assert!(rig.clock.rows("Join").iter().any(|x|x["viewer"]==0 && x["picture"]==1 && x["state"]=="missed_J"));
}

#[test]
fn no_install_or_admission_across_d(){
    let mut rig=with_cost(Arm::Sub,"Join");
    rig.clock.at(T+1);
    rig.schedule(0);rig.visual(0,1);rig.through(0);
    let owner=rig.viewer(0);
    let mut s=owner.lock().unwrap();
    rig.clock.at(due(419)+149_000);
    s.advance().unwrap();
    rig.clock.at(rig.p.drain());
    assert!(s.install(|_|panic!("late callback")).is_err());
    assert_eq!(rig.clock.now(),rig.p.drain()+1);
    assert!(rig.clock.rows("Admission").is_empty());

    let mut rig=Rig::new(Arm::Sub);
    rig.clock.at(T+1);
    rig.schedule(0);rig.visual(0,1);rig.through(0);
    let owner=rig.viewer(0);
    let mut s=owner.lock().unwrap();
    rig.clock.at(rig.p.drain());
    assert!(s.install(|order|{
        assert_eq!(order.at_us,rig.p.drain());
        rig.clock.at(order.at_us+1);
        Ok(binding(1,1))
    }).is_err());
    assert_eq!(s.jobs(),0);

    // Two previously latched groups become ready on one installation.
    let mut rig=with_cost(Arm::Sub,"Admission");
    rig.past(2);
    rig.visual(0,1);rig.visual(1,1);
    rig.clock.at(rig.p.drain());
    rig.viewer(0).lock().unwrap().install(|_|Ok(binding(1,1))).unwrap();
    let admissions=rig.clock.rows("Admission");
    assert_eq!(admissions.len(),1);
    assert_eq!(admissions[0]["order"]["at_us"],rig.p.drain());
}

#[test]
fn tick_before_policy_and_visual_work(){
    for arm in [Arm::Full,Arm::Relay,Arm::Fresh]{
        let mut rig=with_cost(arm,if arm==Arm::Full{"Admission"}else{"hash"});
        if arm==Arm::Full{
            for v in 0..3{rig.viewer(v).lock().unwrap().install(|_|Ok(binding(1,1))).unwrap();}
            rig.clock.at(T+1);
            rig.schedule(0);rig.visual(0,1);
        }
        rig.clock.at(T+150_000);
        let data=wire::Media{tier:0,index:0,length:208,t0:T}.encode(T).unwrap();
        let mut starts=Vec::new();
        let pending=rig.hub.tick(0,data,0,0,rig.read(),|v,_,_|{
            starts.push((v,rig.clock.now()-T));Ok(())
        }).unwrap();
        assert_eq!(starts,[(0,150000),(1,150000),(2,150000)]);
        assert_eq!(pending,[arm!=Arm::Full;3]);
        for v in 0..3{
            assert_eq!(rig.clock.rows("Anchor")[v]["order"]["at_us"],T+150000);
            assert_eq!(rig.viewer(v as u8).lock().unwrap().activated(0),arm==Arm::Full);
        }
        if arm!=Arm::Full{
            assert!(rig.clock.digests.lock().unwrap().is_empty());
            rig.finish(0,pending);
            assert_eq!(rig.clock.digests.lock().unwrap().len(),3);
            assert!(rig.clock.rows("Intent").iter().all(|x|x["executed"]==false));
        }
    }
}

#[test]
fn contended_owner_and_writer_fault_do_not_stop_fast_ticks(){
    let rig=Rig::new(Arm::Fresh);
    rig.clock.at(T);
    let input=rig.hub.tick_input();
    let owner=rig.viewer(0);
    let busy=owner.lock().unwrap();
    let data=wire::Media{tier:0,index:0,length:208,t0:T}.encode(T).unwrap();
    let mut sent=Vec::new();
    let (work,status)=input.lock().unwrap().submit(0,data,0,0,rig.read(),|v,_,_|{
        sent.push(v); if v==0{Err("writer")}else{Ok(())}
    }).unwrap();
    assert_eq!(status,Err("writer"));
    assert_eq!(sent,[0,1,2]);
    assert_eq!(rig.clock.rows("Anchor").len(),2);
    drop(busy);
    rig.clock.at(T+1);
    for r in work{r.register().unwrap().unwrap().lock().unwrap().finish_anchor(0).unwrap();}
    let anchors=rig.clock.rows("Anchor");
    assert_eq!(anchors[2]["viewer"],0);
    assert_eq!(anchors[2]["order"]["at_us"],T+1);
    assert_eq!(rig.clock.rows("Intent").len(),3);
}

#[test]
fn terminal_cancels_execution_and_late_tick_submission(){
    for arm in [Arm::L1,Arm::Relay,Arm::Fresh]{
        let mut rig=Rig::new(arm);
        rig.past(3);
        rig.clock.at(due(3));rig.commit(0,0,7);
        let owner=rig.viewer(0);
        owner.lock().unwrap().disconnect().unwrap();
        rig.clock.at(due(3)+1);
        if arm==Arm::L1{rig.schedule(3);}
        for j in 7..=9{
            let m=wire::Media{tier:0,index:j,length:wire::tick_len(j),t0:T};
            let pending=rig.hub.tick(j,m.encode(m.scheduled()).unwrap(),j as u64,j as u64,
                rig.read(),|v,_,_|{assert_ne!(v,0);Ok(())}).unwrap();
            if j==9{rig.finish(3,pending);}
        }
        let intent=rig.clock.rows("Intent").into_iter().find(|x|x["version"]["viewer"]==0 && x["version"]["picture"]==3).unwrap();
        assert_eq!(intent["winner"]["index"],0);
        assert_eq!(intent["executed"],false);
        assert!(!owner.lock().unwrap().activated(3));
        let joins=rig.clock.rows("Join");
        let join=joins.iter().find(|x|x["viewer"]==0 && x["picture"]==3).unwrap();
        assert_eq!(join["state"],"cancelled");
        assert!(!join["anchor"].is_null());
    }
    let rig=Rig::new(Arm::Full);
    rig.clock.at(rig.p.drain());
    let mut sent=Vec::new();
    for j in 0..=3{
        let m=wire::Media{tier:0,index:j,length:wire::tick_len(j),t0:T};
        rig.hub.tick(j,m.encode(m.scheduled()).unwrap(),j as u64,j as u64,rig.read(),|v,k,_|{
            sent.push((v,k));rig.clock.at(rig.p.drain()+1);Ok(())
        }).unwrap();
    }
    assert_eq!(sent,[(0,0)]);
    assert_eq!(rig.clock.rows("Validation").len(),4);
    assert_eq!(rig.clock.rows("Anchor").len(),6);
}

#[test]
fn live_sequence_faults_preserve_first_identity(){
    let rig=Rig::new(Arm::L1);
    let owner=rig.viewer(0);
    let mut s=owner.lock().unwrap();
    rig.clock.at(due(3));
    let good=report(0,0,7).encode();
    assert_eq!(s.receive_report(0,0,0,&good,due(3),refs()),Ok(CommitResult::First));
    rig.clock.at(due(3)+1);
    for (k,mask) in [(1,7),(2,56)]{
        let evidence=Receipt{read:r(10+k),..refs()};
        assert_eq!(s.receive_report(0,k,k,&report(0,0,mask).encode(),due(3),evidence),Err("sequence"));
    }
    let c=rig.clock.rows("ReportCommit");
    assert_eq!(c.len(),2);
    assert_eq!(c[1]["first"],json!({"record":{"role":"relay","seq":1},"index":0,"order":c[0]["order"]}));
    assert_eq!(c[1]["receipt"],json!(r(11)));
    let failures=rig.clock.rows("ReportFailure");
    assert_eq!(failures.len(),3);
    for k in 0..2{
        assert_eq!(failures[k]["index"],0);
        assert_eq!(failures[k]["reason"],"sequence");
        assert_eq!(failures[k]["evidence"],json!(r(11+k as u64)));
    }
    assert_eq!(failures[2]["reason"],"conflict");
    assert_eq!(failures[2]["evidence"],c[1]["first"]["record"]);
    for i in 0..=3{s.scheduled(i).unwrap();}
    assert_eq!(s.intent(3).unwrap().mask,Some(7));
    assert_eq!(rig.clock.rows("DecisionTrigger")[3]["history"]["high_water_seq"],c[0]["order"]["seq"]);
    assert_eq!(s.receive_report(0,1,1,&report(0,1,7).encode(),due(3),refs()),Ok(CommitResult::First));
}

#[test]
fn relay_waits_to_seal_after_g(){
    for arm in [Arm::Relay,Arm::Fresh]{
        let mut rig=Rig::new(arm);
        rig.past(3);
        rig.clock.at(due(3));
        for v in 0..3{rig.commit(v,0,7);}
        let pending=rig.through(3);
        assert_eq!(pending,[true;3]);
        for v in 0..3{
            let owner=rig.viewer(v);
            let mut s=owner.lock().unwrap();
            if arm==Arm::Relay{
                assert_eq!(s.seal_after(3),Some(due(3)+1));
                assert_eq!(s.finish_anchor(3),Err("unsealed"));
                assert!(s.intent(3).is_none());
            }else{
                assert_eq!(s.seal_after(3),None);
                s.finish_anchor(3).unwrap();
            }
        }
        if arm==Arm::Relay{
            assert_eq!(rig.clock.rows("DecisionTrigger").len(),9);
            rig.clock.at(due(3)+1);
            for v in 0..3{rig.commit(v,1,56);}
            rig.finish(3,pending);
        }
        let triggers=rig.clock.rows("DecisionTrigger");
        let commits=rig.clock.rows("ReportCommit");
        for v in 0..3{
            let owner=rig.viewer(v);
            let s=owner.lock().unwrap();
            let intent=s.intent(3).unwrap();
            assert_eq!(intent.decision.unwrap().at_us,due(3)+u64::from(arm==Arm::Relay));
            assert_eq!(triggers[9+v as usize]["order"],rig.clock.rows("Anchor")[9+v as usize]["order"]);
            assert_eq!(triggers[9+v as usize]["history"]["high_water_seq"],commits[v as usize]["order"]["seq"]);
        }
    }
}

#[test]
fn pressure_has_only_ordered_history(){
    let p=Plan::new(RUN,T,"a".repeat(64),Fixture::Pressure,None,&[],10).unwrap();
    let clock=Arc::new(Clock::default());
    assert!(Relay::new(p.clone(),1,clock.clone()).is_err());
    let mut relay=Relay::new(p,0,clock.clone()).unwrap();
    assert!(relay.scheduled(0).is_err());
    assert!(relay.install(|_|panic!("pressure gate")).is_err());
    assert!(relay.dated().all(|d|d.timely().is_none()));
    for j in 0..120{
        let at=due(j+3)+u64::from(j==1);
        clock.at(at);
        let refs=Receipt{read:r(100+j as u64),..refs()};
        let b=report(0,j,7).encode();
        assert_eq!(relay.receive_report(0,j as u64,j as u64,&b,due(j),refs),Ok(CommitResult::First));
    }
    let commits=clock.rows("ReportCommit");
    assert_eq!(commits.len(),120);
    for (j,c) in commits.iter().enumerate(){
        assert_eq!(c["index"],j);
        assert_eq!(c["receipt"],json!(r(100+j as u64)));
        assert_eq!(c["validation"],json!(r(3)));
        assert_eq!(c["generation"],json!(r(1)));
    }
    let rows:Vec<_>=relay.dated().collect();
    assert_eq!(rows.len(),117);
    for (j,d) in rows.iter().enumerate(){
        assert_eq!((d.j,d.cutoff_us,d.read_us,d.timely()),(j,due(j+3),Some(due(j)),Some(j!=1)));
    }
    assert_eq!(clock.rows.lock().unwrap().len(),120);
    assert_eq!(relay.jobs(),0);
}

#[test]
fn full_startup_layers(){
    let mut rig=Rig::new(Arm::Full);
    rig.past(3);
    for i in 0..3{
        let expected:Vec<_>=(1+2*i as u8..=24).chain(1..1+2*i as u8).collect();
        for v in 0..3{
            let owner=rig.viewer(v);
            let s=owner.lock().unwrap();
            assert_eq!(s.intent(i).unwrap().layers,expected);
        }
    }
}

#[test]
fn shadow_is_final_before_late_anchor(){
    for arm in [Arm::Relay,Arm::Fresh]{
        let mut rig=Rig::new(arm);
        rig.past(3);
        rig.clock.at(due(3));
        for v in 0..3{
            rig.commit(v,0,7);
            rig.viewer(v).lock().unwrap().install(|_|Ok(binding(1,1))).unwrap();
        }
        rig.visual(3,1);
        let j=due(3)+150000;
        rig.clock.at(j+1);
        for v in 0..3{assert!(rig.viewer(v).lock().unwrap().shadow(3,Some(j)).unwrap().is_some());}
        let pending=rig.through(3);
        assert_eq!(pending,[false;3]);
        for v in 0..3{
            let owner=rig.viewer(v);
            let mut s=owner.lock().unwrap();
            assert!(s.finish_anchor(3).is_err());
            assert!(s.intent(3).is_none() && !s.activated(3));
            assert_eq!(s.jobs(),0);
            let rows:Vec<_>=rig.clock.rows("Intent").into_iter()
                .filter(|x|x["version"]["viewer"]==v && x["version"]["picture"]==3).collect();
            assert_eq!(rows.len(),1);
            assert!(rows[0]["decision"].is_null());
            assert_eq!(rows[0]["shadow_only"],true);
        }
        assert_eq!(rig.clock.rows("DecisionTrigger").len(),12);
        assert!(rig.clock.rows("Admission").is_empty());
    }
}

#[test]
fn public_after_anchor_inclusive_and_next_binding(){
    for delay in [150000,150001]{
        let mut rig=Rig::new(Arm::Sub);
        rig.clock.at(T);rig.through(0);rig.visual(0,1);
        rig.clock.at(T+delay);rig.schedule(0);
        let owner=rig.viewer(0);
        {
            let mut s=owner.lock().unwrap();
            assert_eq!(s.activated(0),delay==150000);
            rig.clock.at(T+150002);
            s.install(|_|Ok(binding(1,1))).unwrap();
            assert_eq!(s.work(((0,1),1)).is_some(),delay==150000);
        }
        rig.schedule(1);rig.through(1);rig.visual(1,1);
        assert!(owner.lock().unwrap().work(((1,1),1)).is_some());
    }
}

#[cfg(debug_assertions)]
#[test]
fn actual_selector_call_is_bound_to_anchor(){
    for arm in [Arm::Relay,Arm::Fresh]{
        let mut rig=Rig::new(arm);
        rig.past(3);
        let observed=Arc::new(Mutex::new(Vec::new()));
        let trace=observed.clone();
        let clock=rig.clock.clone();
        probe::observe(Some(Box::new(move|call|{
            let triggers=clock.rows("DecisionTrigger");
            let version=&call["input"][0];
            let trigger=triggers.iter().find(|x|&x["version"]==version).expect("pre-A selector");
            assert_eq!(trigger["site"],"anchor");
            assert_eq!(trigger["version"]["version_seq"],trigger["order"]["seq"]);
            assert_eq!(clock.rows("Anchor")[9+call["viewer"].as_u64().unwrap() as usize]["order"],trigger["order"]);
            trace.lock().unwrap().push((clock.now(),call));
        })));
        rig.clock.at(due(3));
        for v in 0..3{rig.commit(v,0,7);}
        // A cached L1 choice and the real R choice have identical layers.
        rig.clock.at(due(3)+1);
        for v in 0..3{rig.commit(v,1,7);}
        assert!(observed.lock().unwrap().is_empty());
        rig.clock.at(due(3)+2);
        let pending=rig.through(3);
        assert!(observed.lock().unwrap().is_empty());
        rig.clock.at(due(3)+3);
        rig.finish(3,pending);
        probe::observe(None);
        let calls=observed.lock().unwrap();
        assert_eq!(calls.len(),3);
        for (v,(at,call)) in calls.iter().enumerate(){
            let owner=rig.viewer(v as u8);
            let s=owner.lock().unwrap();
            let d=s.intent(3).unwrap();
            assert_eq!(*at,d.decision.unwrap().at_us);
            assert_eq!(call["input"],json!([d.version,d.trigger]));
            assert_eq!(call["arm"],json!(arm));
            assert_eq!(call["viewer"],v);
            assert_eq!(call["picture"],3);
            assert_eq!(call["mask"],7);
            assert_eq!(call["layers"],json!(d.layers));
            assert_eq!(call["reason"],d.reason);
        }
    }
}

#[test]
fn admission_after_wait_charge_must_resample(){
    let mut rig=with_cost(Arm::Full,"release");
    let owner=rig.viewer(0);
    owner.lock().unwrap().install(|_|Ok(binding(1,1))).unwrap();
    rig.clock.at(T+1);
    rig.schedule(0);rig.visual(0,1);
    assert_eq!(owner.lock().unwrap().waiting().0,1);
    rig.through(0);
    assert_eq!(rig.clock.now(),rig.p.drain()+1);
    assert!(rig.clock.rows("Admission").is_empty());
    assert_eq!(owner.lock().unwrap().waiting(),(0,0));

    let mut rig=with_cost(Arm::Full,"GateInput");
    let owner=rig.viewer(0);
    owner.lock().unwrap().install(|_|Ok(binding(1,1))).unwrap();
    rig.clock.at(T+1);
    rig.schedule(0);
    rig.clock.at(T+150000);
    rig.visual(0,1);
    assert_eq!(owner.lock().unwrap().waiting(),(0,0));
    assert!(rig.clock.rows("Charge").is_empty());
}

#[test]
fn local_commit_at_fifo_before_sample_record(){
    let clock=Arc::new(Clock::default());
    let sink=Arc::new(Cost{clock:clock.clone(),kind:"ReportSample"});
    let mut viewer=Local::new(plan(Arm::Sub),0,sink).unwrap();
    clock.at(due(3));
    viewer.sample(0,7,|_,_,_|Ok(())).unwrap();
    assert_eq!(clock.rows("ReportCommit")[0]["order"]["at_us"],due(3));
    for i in 0..=3{
        let d=viewer.decision(i,&Names::new(),|_,_|Ok(())).unwrap();
        assert_eq!(d.winner.is_some(),i==3);
    }
}

#[cfg(debug_assertions)]
#[test]
fn equal_dated_layers_still_require_a_new_call(){
    let mut rig=Rig::new(Arm::Relay);
    rig.past(2);
    rig.clock.at(due(3));
    for v in 0..3{rig.commit(v,0,7);}
    // A delayed previous continuation runs after g(3). Even though G(3)
    // is knowable now, the next R must compute its own layers at A(3).
    rig.clock.at(due(3)+1);
    let pending=rig.through(2);
    rig.finish(2,pending);
    for v in 0..3{rig.commit(v,1,7);}
    let observed=Arc::new(Mutex::new(Vec::new()));
    let trace=observed.clone();
    probe::observe(Some(Box::new(move|call|trace.lock().unwrap().push(call))));
    rig.clock.at(due(3)+2);
    let pending=rig.through(3);
    rig.finish(3,pending);
    probe::observe(None);
    let calls=observed.lock().unwrap();
    for v in 0..3{
        let owner=rig.viewer(v);
        let s=owner.lock().unwrap();
        let d=s.intent(3).unwrap();
        assert_eq!(d.winner,Some(0));
        assert_eq!(d.layers,if v==0{vec![1,2,3,4,5,6]}else{vec![7,1,2,3,4,5,6]});
        assert_eq!(rig.clock.rows("DecisionTrigger")[9+v as usize]["history"]["high_water_seq"],
            rig.clock.rows("ReportCommit")[3+v as usize]["order"]["seq"]);
    }
    assert_eq!(calls.len(),3);
    assert!(calls.iter().all(|c|c["arm"]=="FILTER-RELAY" && c["picture"]==3));
}

#[test]
fn fifo_one_microsecond_late_is_excluded(){
    let clock=Arc::new(Clock::default());
    let mut viewer=Local::new(plan(Arm::Sub),0,clock.clone()).unwrap();
    clock.at(due(3)+1);
    viewer.sample(0,7,|_,_,_|Ok(())).unwrap();
    for i in 0..=3{
        assert_eq!(viewer.decision(i,&Names::new(),|_,_|Ok(())).unwrap().winner,None);
    }
}

/// One viewer's final joins of picture i as [state, bound, join time, inputs]
/// and its Intent rows as [shadow_only, executed, decision]. Pending joins are
/// not final. Values stay JSON so a missing field fails the caller's assertion;
/// this helper computes and never asserts.
///
/// inputs: on an activation only (Spec 88, 90, 430; contracts/dispatch.py
/// Join.check; replay/work.py join replay), whether the join cites this
/// viewer's own unique Anchor row and its unique actual (non-shadow) Intent
/// row, and whether both prerequisite orders lie within the bound and precede
/// the join. Null on a miss: either citation is legal there.
/// decision: a shadow must carry the field as an explicit null (Spec 94); a
/// non-shadow gives its commit time.
fn settled(rig:&Rig,v:u8,i:usize)->(Vec<Value>,Vec<Value>){
    let rows:Vec<(Value,Value)>=rig.clock.rows.lock().unwrap().iter().enumerate()
        .map(|(n,(_,x))|(json!({"role":"relay","seq":n+1}),x.clone())).collect();
    let anchors:Vec<&(Value,Value)>=rows.iter().filter(|(_,x)|x["kind"]=="Anchor" && x["viewer"]==v && x["picture"]==i).collect();
    let intents:Vec<&(Value,Value)>=rows.iter()
        .filter(|(_,x)|x["kind"]=="Intent" && x["version"]["viewer"]==v && x["version"]["picture"]==i).collect();
    let actual:Vec<&(Value,Value)>=intents.iter().copied().filter(|(_,x)|x["shadow_only"]==false).collect();
    let stamp=|o:&Value|Some((o["at_us"].as_u64()?,o["seq"].as_u64()?));
    let joins=rows.iter().filter(|(_,x)|x["kind"]=="Join" && x["viewer"]==v && x["picture"]==i && x["state"]!="pending")
        .map(|(_,x)|{
            let inputs=match (x["state"]=="activated",anchors.as_slice(),actual.as_slice()){
                (false,_,_)=>Value::Null,
                (true,[(anchor,a)],[(decision,d)])=>{
                    let ordered=match (stamp(&a["order"]),stamp(&d["decision"]),stamp(&x["order"]),x["bound_us"].as_u64()){
                        (Some(p),Some(q),Some(t),Some(b))=>p<t && q<t && p.0<=b && q.0<=b,
                        _=>false,
                    };
                    json!([x["anchor"]==*anchor,x["decision_or_catalogue"]==*decision,ordered])
                }
                (true,_,_)=>json!("no unique anchor and actual intent"),
            };
            json!([x["state"],x["bound_us"],x["order"]["at_us"],inputs])
        }).collect();
    let intents=intents.iter().map(|(_,x)|{
        let d=x.get("decision").cloned().unwrap_or(json!("absent"));
        json!([x["shadow_only"],x["executed"],if x["shadow_only"]==true{d}else{d["at_us"].clone()}])
    }).collect();
    (joins,intents)
}

#[test]
fn delayed_consecutive_anchors() {
    let mut rig = Rig::new(Arm::Full);
    rig.clock.at(T + 1);
    rig.schedule(0);
    rig.clock.at(due(1) + 1);
    rig.schedule(1);
    let input = rig.hub.tick_input();
    let mut delayed = Vec::new();
    let mut forwards = Vec::new();
    for j in 0..=3 {
        rig.clock.at(due(1) + 2 + j as u64);
        let media = wire::Media{tier:0, index:j, t0:T, length:wire::tick_len(j)};
        let (work,status) = input.lock().unwrap().submit(j, media.encode(media.scheduled()).unwrap(),
            j as u64, j as u64, rig.read(), |v,k,_| { forwards.push((k,v)); Ok(()) }).unwrap();
        status.unwrap();
        delayed.extend(work);
    }
    assert_eq!(forwards.len(), 12);
    assert_eq!(delayed.len(), 6);
    // A visual may acquire each owner before either queued continuation.
    let first = wire::Media{tier:1,index:0,t0:T,length:rig.p.table()[&(0,1)]};
    let result = rig.hub.visual((0,1), first.encode(T).unwrap(), 0, 0, rig.read());
    assert_eq!(result, Ok(()), "visual fanout crossed a pending anchor");
    for work in delayed { assert!(work.register().unwrap().is_none()); }
    rig.visual(1, 1);
    rig.clock.at(due(1) + 150_001);
    for v in 0..3 {
        rig.viewer(v).lock().unwrap().advance().unwrap();
        for i in 0..2 {
            let intents = rig.clock.rows("Intent");
            let joins = rig.clock.rows("Join");
            let intent:Vec<_> = intents.iter().filter(|x| x["version"]["viewer"]==v && x["version"]["picture"]==i).collect();
            let join:Vec<_> = joins.iter().filter(|x| x["viewer"]==v && x["picture"]==i).collect();
            assert_eq!((intent.len(),join.len()), (1,1), "exactly one settlement");
            assert_eq!(intent[0]["executed"], true);
            assert_eq!(join[0]["state"], "activated");
            assert_eq!(rig.clock.rows("GateInput").iter().filter(|x| x["key"]["viewer"]==v && x["key"]["index"]==i).count(), 1);
            if i==0 { assert_eq!(join[0]["order"]["at_us"], due(1)+2, "original anchor time"); }
        }
    }
}
