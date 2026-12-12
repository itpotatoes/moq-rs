#![allow(dead_code)]
use mv_chooser::*;
use mv_chooser::sim::{Script,Change};

pub fn part(id:u32, layer:i8, w:u32) -> Part {
    Part {id,i:id,layer,q:0,n:30,m:100,w,y:w,r:0,deadline:250000,
          expiry:if layer<=0 {400000} else {250000},ready:true}
}
pub fn at(mut p:Part,r:u64) -> Part {
    p.r=r;
    p.deadline+=r;
    p.expiry+=r;
    p
}
pub fn plan(parts:&[Part]) -> Plan {
    let objects = parts.iter().map(|&p|Item { part:p,split_m:(p.layer>=0).then_some(1),release_us:p.r,event:0,
        source_frame:None,source_sha256:None }).collect();
    Plan {schema:"synthetic".into(),layout:"test".into(),block:2,first:0,end_exclusive:1,
        optional_expiry_us:250000,ladder_sha256:String::new(),pack_sha256:String::new(),
        manifest_sha256:String::new(),objects}
}
pub fn pool(bytes:u64,objects:u32) -> Pool { Pool{bytes,objects,streams:objects} }
pub fn script() -> Script {
    let mut script:Script = serde_json::from_str(include_str!("../../fixtures/EMULATION ONLY.json")).unwrap();
    script.stimuli.clear();
    script.driver=Arm::PR;
    script.end_ms=10;
    script.calendar=vec![Change{ms:0,bytes_per_100ms:10000}];
    script.profile.pools=[pool(10,1),pool(40,1),pool(1000,1)];
    script.profile.opening8=vec![16000;3];
    script.profile.initial=rates(0,2000,2000);
    script
}
pub fn init(parts:&[Part], cfg:&Script) -> State {
    let p=plan(parts);
    State::new(cfg.context.clone(),profile_for(cfg,&p),&p,cfg.driver).unwrap()
}
pub fn batch(s:&mut State,t:u64,e:&[Event]) -> Vec<Step> {
    apply_batch(s,t,e).unwrap();
    let mut rows=vec![];
    while s.active() {rows.push(step(s).unwrap());s.check().unwrap()}
    rows
}
/// Writer evidence for a successful whole-object write of w bytes.
pub fn done(k:PermitId,w:u32) -> Vec<Event> {
    vec![Event::Open(k),Event::Start(k),Event::Prefix(k,w),Event::Finish(k,Terminal::Success)]
}
pub fn token(steps:&[Step],i:usize) -> PermitId {steps[i].decision.recommended.unwrap().token}
pub fn rates(t:u64,p:u32,f:u32) -> Rates {Rates{sample_us:t,p0:Rate::integer(p),fast:Rate::integer(f)}}
pub fn report(seq:u64,t:u64,p8:u32) -> Snapshot {
    Snapshot {epoch:7,seq,sample_us:t,complete_us:t,
        lanes:[125,150,220].into_iter().enumerate().map(|(i,z)|Lane{slot:i as u8,rate8:p8,z}).collect()}
}
pub fn signals(p:u32,f:u32) -> Signals<'static> {
    Signals {p0:Rate::integer(p),fast:Rate::integer(f),opening8:&[16000;3],snapshot:None}
}
pub fn eval(arm:Arm,t:u64,parts:&[Part],s:Signals<'_>) -> Evaluation {
    evaluate(arm,t,parts,u64::MAX,s).unwrap()
}
/// Profile pinned to one synthetic plan's digest.
pub fn profile_for(cfg:&Script, plan:&Plan) -> Profile {
    Profile {plan_sha256:sha256(&json_bytes(plan).unwrap()),..cfg.profile.clone()}
}
/// The EMULATION ONLY simulator with the profile pinned to this plan.
pub fn simulate(plan:&Plan, cfg:&Script) -> Result<audit::Completed> {
    mv_chooser::sim::run(plan,&Script{profile:profile_for(cfg,plan),..cfg.clone()})
}
