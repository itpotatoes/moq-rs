//! Clarification-8 deterministic fluid link, using real catalogue byte sizes.
//! All poses here are synthetic formulas, never a stored pose schedule.
use anyhow::Result;
use skew_moq::e2e_tile::{contract::{Arm,Catalogue,Class,ControlRecord,Phase,Track,CONTROL_VERSION},
    controller::{Completion,Controller,Emission,Input,Link},log::*};
use skew_moq::e2e_tile::setup::HeldPose;
use std::{collections::BTreeMap,fs::{File,OpenOptions},io::{BufWriter,Write},path::PathBuf};

const T0:u64=1_000_000;
const DELAY:u64=25_000;
const STOP:u64=T0+40_366_666;
// Remaining bit amounts use 1e8 units/bit. Capacity is hundredths of bit/s;
// capacity * integer microseconds is therefore in the same exact units.
const BIT_UNITS:u128=100_000_000;
const CATALOGUE:&str="/home/yjlee/Skew_offsync/e2e_tiles_20261201/catalogue/catalogue.json";
const SCRATCH:&str="/home/yjlee/Skew_offsync/work_20261201/w_e2e_pkg_d_clar13";
type Key=(Track,u64);
fn key(s:&SubscriptionKey)->Key {(s.track.clone(),s.incarnation)}

#[derive(Clone)]
enum Event {Subscribe(SubscriptionKey),Unsubscribe(SubscriptionKey),Arrival(Job)}
#[derive(Clone)]
struct Job {object:ObjectKey,control:Option<ControlRecord>,reference:u64,bytes:u64,remaining:u128,expiry:Option<u64>}
impl Job {
    fn order(&self)->(Class,u64,Track,u64) {
        let class=if self.control.is_some(){Class::Control}else{self.object.subscription.track.class()};
        (class,if class==Class::Enhancement{u64::MAX-self.object.frame}else{self.reference},
            self.object.subscription.track.clone(),self.object.subscription.incarnation)
    }
}
#[derive(Default)]
struct MockLink {next:u64,events:BTreeMap<u64,Vec<Event>>}
impl MockLink {fn event(&mut self,at:u64,e:Event){self.events.entry(at).or_default().push(e);}}
impl Link for MockLink {
    fn allocate(&mut self,_:&Track,_:u64)->Result<u64>{let id=self.next;self.next+=2;Ok(id)}
    fn subscribe(&mut self,at:u64,s:&SubscriptionKey)->Result<()>{self.event(at+DELAY,Event::Subscribe(s.clone()));Ok(())}
    fn unsubscribe(&mut self,at:u64,s:&SubscriptionKey){self.event(at+DELAY,Event::Unsubscribe(s.clone()));}
}
#[derive(Clone,Copy,PartialEq,Debug)]
enum Scenario {Ample,Step,Moving}
struct Summary {changes:Vec<(u64,usize)>,max_live:usize,requests:u64,failures:Vec<String>,path:PathBuf}
fn now_slot(at:u64)->usize {(((at-T0+1)*30-1)/1_000_000).min(1400) as usize}
fn row_trace(writer:&mut BufWriter<File>,rows:Vec<Emission>,changes:&mut Vec<(u64,usize)>,arm:Arm)->Result<()> {
    for e in rows {
        let record=LogRecord {schema:LOG_SCHEMA.into(),session:"mock-c8".into(),endpoint:Endpoint::Receiver,
            seq:e.ordinal,processing_ordinal:e.ordinal,t_us:e.at,row:e.row};
        record.validate()?;
        if let Row::EpochDecision {rung,applied:true,..}=&record.row {
            let r=skew_moq::e2e_tile::contract::actions(arm).iter().position(|x|*x==rung.as_str()).unwrap();
            if changes.last().is_none_or(|(_,last)|*last!=r){changes.push((e.at-T0,r));}
        }
        writer.write_all(serde_json::to_string(&record)?.as_bytes())?;writer.write_all(b"\n")?;
    }
    Ok(())
}
fn offer(queue:&mut Vec<Job>,object:ObjectKey,control:Option<ControlRecord>,reference:u64,bytes:u64) {
    let expiry=if control.is_some(){None}else{object.subscription.track.class().absolute_expiry_us(reference).unwrap()};
    queue.push(Job {object,control,reference,bytes,remaining:bytes as u128*8*BIT_UNITS,expiry});
}
fn simulate(arm:Arm,scenario:Scenario)->Result<Summary> {
    let (cat,hash)=Catalogue::read(CATALOGUE)?;
    let r=cat.actions.actions.iter().find(|a|a.action=="(v8,4)").unwrap().mean_mbit_s;
    let scarce_mbit=1.10*(r+0.1512);
    let scarce_units=(scarce_mbit*1e6*100.0).round() as u128;
    let path=PathBuf::from(SCRATCH).join(format!("mock_{arm:?}_{scenario:?}_{}_{}",std::process::id(),skew_moq::now_us()));
    std::fs::create_dir(&path)?;
    let mut writer=BufWriter::new(OpenOptions::new().create_new(true).write(true).open(path.join("controller.jsonl"))?);
    let mut ctl=Controller::new("mock-c8".into(),arm,T0,false,cat.clone())?;
    let mut link=MockLink::default();ctl.warmup(T0-500_000,&mut link)?;
    let mut changes=Vec::new();row_trace(&mut writer,ctl.drain_rows(),&mut changes,arm)?;
    let mut active:BTreeMap<Key,SubscriptionKey>=BTreeMap::new();
    let mut queue:Vec<Job>=Vec::new();let mut pending_ctl=Vec::new();let mut control_index=[0u64;2];
    let (mut frame,mut tick,mut epoch)=(0u64,0u64,0u64);let mut at=T0-500_000;
    let mut expired=0u64;let mut offered_bytes=0u64;let mut served_bytes=0u64;
    while at<=STOP {
        // Fully served objects were removed before this instant. At expiry the
        // remaining fraction is lost; completion exactly at the bound succeeds.
        queue.retain(|j|{if j.expiry.is_some_and(|d|d<=at){expired+=1;false}else{true}});
        let mut events=link.events.remove(&at).unwrap_or_default();
        events.sort_by_key(|e|match e {Event::Unsubscribe(s)=>(0,key(s)),Event::Subscribe(s)=>(1,key(s)),Event::Arrival(j)=>(2,key(&j.object.subscription))});
        let mut inputs=Vec::new();
        for event in events {
            match event {
                Event::Unsubscribe(s)=>{active.remove(&key(&s));queue.retain(|j|j.object.subscription!=s);},
                Event::Subscribe(s)=>{
                    active.insert(key(&s),s.clone());
                    let phase=if at<T0{Phase::Warmup}else{Phase::Run};
                    let rate=if s.track.as_str()=="haptic"{90}else{30};
                    let first_frame=if phase==Phase::Warmup || s.track.as_str()=="ctl"{0}
                        else{((at-T0)*rate).div_ceil(1_000_000)};
                    pending_ctl.push(ControlRecord {version:CONTROL_VERSION.into(),session:"mock-c8".into(),request:s.request.unwrap(),
                        incarnation:s.incarnation,track:s.track,first_frame,phase});
                },
                Event::Arrival(j)=>{
                    if let Some(c)=j.control {inputs.push(Input::Activation(c));}
                    inputs.push(Input::Completion(Completion {object:j.object,bytes:j.bytes,first_us:at,last_us:at,completed_us:at,valid:true}));
                },
            }
        }
        if let Some(control_sub)=active.values().find(|s|s.track.as_str()=="ctl") {
            for c in std::mem::take(&mut pending_ctl) {
                let p=usize::from(c.phase==Phase::Run);let bytes=c.encode()?.len() as u64+32;
                let object=ObjectKey {subscription:control_sub.clone(),phase:c.phase,frame:control_index[p]};control_index[p]+=1;
                offer(&mut queue,object,Some(c),at,bytes);offered_bytes+=bytes;
            }
        }
        let pose=if epoch<400 && at==T0+epoch*100_000 {
            let azimuth_deg=0.37+if scenario==Scenario::Moving{22.5*epoch as f64}else{0.0};epoch+=1;
            Some(HeldPose {slot:now_slot(at),azimuth_deg})
        }else{None};
        ctl.process(at,inputs,pose,&mut link)?;
        row_trace(&mut writer,ctl.drain_rows(),&mut changes,arm)?;
        if tick<3600 && at==T0+tick*1_000_000/90 {
            for s in active.values().filter(|s|s.track.as_str()=="haptic") {
                offer(&mut queue,ObjectKey {subscription:s.clone(),phase:Phase::Run,frame:tick},None,at,210);offered_bytes+=210;
            }
            tick+=1;
        }
        if frame<1200 && at==T0+frame*1_000_000/30 {
            for s in active.values().filter(|s|matches!(s.track.class(),Class::Base|Class::Enhancement)) {
                let bytes=cat.payload((frame%300) as usize,&s.track)?.bytes+32;
                offer(&mut queue,ObjectKey {subscription:s.clone(),phase:Phase::Run,frame},None,at,bytes);offered_bytes+=bytes;
            }
            frame+=1;
        }
        if at==STOP{break;}
        let rate=if scenario==Scenario::Step && (T0+10_000_000..T0+20_000_000).contains(&at){scarce_units}else{100_000_000_000};
        let mut next=STOP;
        if let Some(t)=ctl.next_timer(){next=next.min(t);}
        if let Some(t)=link.events.keys().next(){next=next.min(*t);}
        if frame<1200{next=next.min(T0+frame*1_000_000/30);}
        if tick<3600{next=next.min(T0+tick*1_000_000/90);}
        for change in [T0+10_000_000,T0+20_000_000]{if change>at{next=next.min(change);}}
        for j in &queue{if let Some(expiry)=j.expiry{next=next.min(expiry);}}
        queue.sort_by_key(Job::order);
        if let Some(j)=queue.first(){next=next.min(at+j.remaining.div_ceil(rate) as u64);}
        assert!(next>at,"fixture stalled at {at}");
        let mut budget=(next-at) as u128*rate;
        // All finishes in the final microsecond share its integer observation
        // time. Unused service within it continues to the next priority object,
        // preserving fluid capacity instead of losing a rounded us per object.
        while budget>0 && !queue.is_empty() {
            let used=budget.min(queue[0].remaining);queue[0].remaining-=used;budget-=used;
            if queue[0].remaining==0 {
                let j=queue.remove(0);served_bytes+=j.bytes;link.event(next+DELAY,Event::Arrival(j));
            }
        }
        at=next;
    }
    writer.flush()?;
    let top=skew_moq::e2e_tile::contract::actions(arm).len()-1;
    let top_at=changes.iter().find(|(_,r)|*r==top).map(|(t,_)|*t);
    let mut failures=Vec::new();
    if scenario==Scenario::Ample || scenario==Scenario::Moving {
        let limit=if scenario==Scenario::Moving{8_000_000}else if arm==Arm::W{1_000_000}else{5_000_000};
        if top_at.is_none_or(|t|t>limit){failures.push(format!("top entry {top_at:?} exceeds F10 {limit} us"));}
        if let Some(t)=top_at{if changes.iter().any(|(at,r)|*at>t && *r!=top){failures.push("left top on ample link".into());}}
    }
    if scenario==Scenario::Step && arm==Arm::T {
        let at_deadline=changes.iter().rev().find(|(t,_)|*t<=11_500_000).unwrap().1;
        if at_deadline>5{failures.push(format!("rung {at_deadline} above (v8,4) at 11.5 s"));}
        let base_time:u64=changes.iter().enumerate().filter(|(_,(_,r))|*r==0)
            .map(|(i,(t,_))|changes.get(i+1).map_or(40_000_000,|(next,_)|*next)-t).sum();
        if base_time>1_000_000{failures.push(format!("B total {base_time} us exceeds 1 s"));}
        if !changes.iter().any(|(t,r)|*t>=20_000_000 && *t<=34_000_000 && *r==top){failures.push("no return to top by 34 s".into());}
    }
    assert!(ctl.max_live()<=40);assert!(ctl.allocation_uses()<4096);
    let receipt=serde_json::json!({"schema":"e2e-controller-fixture-1","arm":format!("{arm:?}"),"scenario":format!("{scenario:?}"),
        "catalogue_sha256":hash,"visual_r_mbit_s":r,"scarce_capacity_mbit_s":scarce_mbit,"scarce_hundredth_bit_s":scarce_units,
        "changes_us_rung":changes,"top_entry_us":top_at,"failures":failures,"max_live_subscriptions":ctl.max_live(),
        "receiver_allocations":ctl.allocation_uses(),"offered_bytes":offered_bytes,"fully_served_bytes":served_bytes,"expired_objects":expired});
    let mut f=OpenOptions::new().write(true).create_new(true).open(path.join("summary.json"))?;
    serde_json::to_writer_pretty(&mut f,&receipt)?;writeln!(f)?;
    println!("fixture {arm:?} {scenario:?}: {}",path.display());println!("{receipt}");
    Ok(Summary {changes,max_live:ctl.max_live(),requests:ctl.allocation_uses(),failures,path})
}

#[test]
fn clarification8_f10_literal_expectations()->Result<()> {
    let mut failures=Vec::new();
    for (arm,scenario) in [(Arm::W,Scenario::Ample),(Arm::T,Scenario::Ample),(Arm::T,Scenario::Step),(Arm::W,Scenario::Step),(Arm::T,Scenario::Moving)] {
        let s=simulate(arm,scenario)?;
        assert!(!s.changes.is_empty());assert!(s.max_live<=40 && s.requests<4096);
        for failure in s.failures{failures.push(format!("{arm:?} {scenario:?}: {failure}; trace {}",s.path.display()));}
    }
    assert!(failures.is_empty(),"Frozen F10 failures (never tune thresholds):\n{}",failures.join("\n"));
    Ok(())
}
