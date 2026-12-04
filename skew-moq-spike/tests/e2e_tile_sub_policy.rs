//! Boundary checks independent of the real-catalogue F10 service fixture.
mod e2e_tile_catalogue_fixture;
use anyhow::Result;
use skew_moq::e2e_tile::{contract::{Arm,Catalogue,ControlRecord,Phase,CONTROL_VERSION},
    controller::{Completion,Controller,Input,Link},log::*};

const T0:u64=1_000_000;
const ISSUE:u64=500_000;
#[derive(Default)]
struct ManualLink {next:u64,issued:Vec<SubscriptionKey>,issued_at:Vec<u64>,cuts:Vec<(u64,SubscriptionKey)>}
impl Link for ManualLink {
    fn allocate(&mut self,_:&skew_moq::e2e_tile::contract::Track,_:u64)->Result<u64>{let n=self.next;self.next+=2;Ok(n)}
    fn subscribe(&mut self,at:u64,s:&SubscriptionKey)->Result<()>{
        anyhow::ensure!(!self.issued.iter().any(|old|old.track==s.track && !self.cuts.iter().any(|(_,cut)|cut==old)),
            "counting bound requires one live incarnation per track");
        self.issued.push(s.clone());self.issued_at.push(at);Ok(())
    }
    fn unsubscribe(&mut self,at:u64,s:&SubscriptionKey){self.cuts.push((at,s.clone()));}
}
fn start()->Result<(Controller,ManualLink)> {
    let cat=Catalogue::decode(e2e_tile_catalogue_fixture::SYNTHETIC_CATALOGUE.as_bytes())?.0;
    let mut c=Controller::new("synthetic-policy".into(),Arm::T,T0,false,cat)?;
    let mut l=ManualLink::default();c.warmup(ISSUE,&mut l)?;c.drain_rows();Ok((c,l))
}
fn activation(s:&SubscriptionKey)->Input {
    Input::Activation(ControlRecord {version:CONTROL_VERSION.into(),session:"synthetic-policy".into(),request:s.request.unwrap(),
        incarnation:s.incarnation,track:s.track.clone(),first_frame:0,phase:Phase::Warmup})
}
fn completion(s:&SubscriptionKey,frame:u64,at:u64)->Input {
    Input::Completion(Completion {object:ObjectKey {subscription:s.clone(),phase:Phase::Warmup,frame},bytes:40,
        first_us:at,last_us:at,completed_us:at,valid:true})
}
#[test]
fn activation_and_completion_win_over_same_instant_timeout()->Result<()> {
    let (mut c,mut l)=start()?;let at=ISSUE+300_000;
    let mut inputs=Vec::new();
    for s in l.issued.iter().rev(){inputs.push(completion(s,0,at));inputs.push(activation(s));}
    c.process(at,inputs,None,&mut l)?;
    let rows=c.drain_rows();
    assert_eq!(rows.iter().filter(|e|matches!(e.row,Row::ActivationReceived{..})).count(),3);
    assert!(rows[..3].iter().all(|e|matches!(e.row,Row::ActivationReceived{..})));
    assert!(rows[3..].iter().all(|e|matches!(e.row,Row::ObjectCompletion {activation_known:true,..})));
    assert!(c.initial_ready());assert!(l.cuts.is_empty());Ok(())
}
#[test]
fn preactivation_buffer_applies_original_times_and_order()->Result<()> {
    let (mut c,mut l)=start()?;let s=l.issued[0].clone();
    c.process(600_000,vec![completion(&s,0,599_990),completion(&s,1,599_995)],None,&mut l)?;
    let retained=c.drain_rows();
    assert_eq!(retained.iter().filter(|e|matches!(e.row,Row::PreActivationBuffer {disposition:BufferDisposition::Retained,..})).count(),2);
    c.process(700_000,vec![activation(&s)],None,&mut l)?;
    let rows=c.drain_rows();let applied:Vec<_>=rows.iter().filter_map(|e|match &e.row {
        Row::PreActivationBuffer {disposition:BufferDisposition::Applied,original_completed_us,arrival_ordinal,occupancy_before,occupancy_after,..}
            =>Some((*original_completed_us,*arrival_ordinal,*occupancy_before,*occupancy_after)),_=>None}).collect();
    assert_eq!(applied.len(),2);assert_eq!(applied[0].0,599_990);assert_eq!(applied[1].0,599_995);
    assert!(applied[0].1<applied[1].1);assert_eq!((applied[0].2,applied[0].3),(2,1));assert_eq!((applied[1].2,applied[1].3),(1,0));Ok(())
}
#[test]
fn buffer_limit_is_per_incarnation_and_overflow_is_an_error()->Result<()> {
    let (mut c,mut l)=start()?;
    let inputs=l.issued.iter().flat_map(|s|(0..64).map(move|frame|completion(s,frame,600_000))).collect();
    c.process(600_000,inputs,None,&mut l)?;
    let retained=c.drain_rows();assert_eq!(retained.iter().filter(|e|matches!(e.row,Row::PreActivationBuffer {disposition:BufferDisposition::Retained,..})).count(),192);
    let extra=completion(&l.issued[0],64,600_001);
    assert!(c.process(600_001,vec![extra],None,&mut l).is_err());
    assert!(c.drain_rows().iter().any(|e|matches!(e.row,Row::PreActivationBuffer {disposition:BufferDisposition::Overflow,occupancy_before:64,occupancy_after:64,cumulative_overflow:1,..})));Ok(())
}
#[test]
fn timeout_drops_control_buffer_and_late_activation_never_reopens()->Result<()> {
    let (mut c,mut l)=start()?;let s=l.issued[0].clone();
    c.process(600_000,vec![completion(&s,0,600_000)],None,&mut l)?;c.drain_rows();
    c.process(800_000,vec![],None,&mut l)?;
    let rows=c.drain_rows();assert_eq!(l.cuts.len(),3);
    assert!(rows.iter().any(|e|matches!(e.row,Row::PreActivationBuffer {disposition:BufferDisposition::Dropped,reason:BufferReason::ActivationTimeout,control_accounted:false,..})));
    c.process(800_001,vec![activation(&s)],None,&mut l)?;
    assert!(matches!(c.drain_rows().as_slice(),[e] if matches!(e.row,Row::ActivationReceived {disposition:ActivationDisposition::IgnoredClosed,..})));
    assert_eq!(c.live_count(),0);Ok(())
}

use std::collections::BTreeMap;
use skew_moq::e2e_tile::{contract::{Class,Track},controller::Emission,setup::HeldPose};
struct Harness {
    c:Controller,l:ManualLink,cat:Catalogue,events:BTreeMap<u64,Vec<Input>>,history:Vec<Emission>,
    known:BTreeMap<(Track,u64),ControlRecord>,handled:usize,now:u64,
    activation_delay:Option<u64>,deliver_enh:bool,azimuth:f64,
}
impl Harness {
    fn new(fixed:bool)->Result<Self> {
        Self::for_arm(fixed,Arm::T)
    }
    fn for_arm(fixed:bool,arm:Arm)->Result<Self> {
        let cat=Catalogue::decode(e2e_tile_catalogue_fixture::SYNTHETIC_CATALOGUE.as_bytes())?.0;
        let mut c=Controller::new("synthetic-policy".into(),arm,T0,fixed,cat.clone())?;
        let mut l=ManualLink::default();c.warmup(ISSUE,&mut l)?;
        let mut h=Self {c,l,cat,events:BTreeMap::new(),history:Vec::new(),known:BTreeMap::new(),handled:0,
            now:ISSUE,activation_delay:Some(25_000),deliver_enh:true,azimuth:0.37};
        h.after()?;Ok(h)
    }
    fn event(&mut self,at:u64,input:Input){self.events.entry(at).or_default().push(input);}
    fn after(&mut self)->Result<()> {
        while self.handled<self.l.issued.len() {
            let s=self.l.issued[self.handled].clone();let issued=self.l.issued_at[self.handled];self.handled+=1;
            if let Some(delay)=self.activation_delay {
                let phase=if issued<T0{Phase::Warmup}else{Phase::Run};
                let first_frame=if phase==Phase::Warmup{0}else{((issued+25_000-T0)*30).div_ceil(1_000_000)};
                self.event(issued+delay,Input::Activation(ControlRecord {version:CONTROL_VERSION.into(),session:"synthetic-policy".into(),
                    request:s.request.unwrap(),incarnation:s.incarnation,track:s.track.clone(),first_frame,phase}));
                if phase==Phase::Warmup {self.event(issued+delay,completion(&s,0,issued+delay));}
            }
        }
        let rows=self.c.drain_rows();
        for e in &rows {if let Row::ReceiverSnapshot {frame,reference_us,requests,..}=&e.row {
            for request in requests {
                let s=&request.subscription;
                if !matches!(s.track.class(),Class::Base|Class::Enhancement) || !self.deliver_enh && s.track.class()==Class::Enhancement {continue;}
                if self.known.get(&(s.track.clone(),s.incarnation)).is_none_or(|c|c.phase!=Phase::Warmup && c.first_frame>*frame){continue;}
                let at=reference_us+20_000;let bytes=self.cat.payload((*frame%300) as usize,&s.track)?.bytes+32;
                self.event(at,Input::Completion(Completion {object:ObjectKey {subscription:s.clone(),phase:Phase::Run,frame:*frame},bytes,
                    first_us:at,last_us:at,completed_us:at,valid:true}));
            }
        }}
        self.history.extend(rows);Ok(())
    }
    fn advance(&mut self,end:u64)->Result<()> {
        while self.now<end {
            let at=self.c.next_timer().unwrap_or(end).min(*self.events.keys().next().unwrap_or(&end)).min(end);
            let inputs=self.events.remove(&at).unwrap_or_default();
            for input in &inputs {if let Input::Activation(c)=input {self.known.insert((c.track.clone(),c.incarnation),c.clone());}}
            let pose=if at>=T0 && (at-T0)%100_000==0 && at<T0+40_000_000 {
                Some(HeldPose {slot:(((at-T0+1)*30-1)/1_000_000) as usize,azimuth_deg:self.azimuth})
            }else{None};
            self.c.process(at,inputs,pose,&mut self.l)?;self.now=at;self.after()?;
        }
        Ok(())
    }
}
#[test]
fn fixed_top_starts_at_t0_after_base_only_warmup()->Result<()> {
    let mut h=Harness::new(true)?;h.advance(T0-1)?;
    assert_eq!(h.c.rung(),0);assert_eq!(h.l.issued.len(),3);
    h.advance(T0)?;assert_eq!(h.c.rung(),8);assert_eq!(h.c.live_count(),15);
    h.deliver_enh=false;h.advance(T0+500_000)?;assert_eq!(h.c.rung(),8);Ok(())
}
#[test]
fn failure_rolls_back_immediately_once_and_cancels_other_entrants()->Result<()> {
    let mut h=Harness::new(false)?;h.advance(T0+200_000)?;h.activation_delay=None;h.advance(T0+300_000)?;
    assert_eq!(h.c.rung(),1);let entrant=h.l.issued[3].clone();
    h.event(T0+310_000,Input::Result {subscription:entrant,outcome:RequestOutcome::Refused,code:Some(0x42),detail:"synthetic refusal".into()});
    h.advance(T0+310_000)?;
    assert_eq!(h.c.rung(),0);assert_eq!(h.c.hold_us(),1_000_000);
    assert_eq!(h.c.live_count(),3);assert_eq!(h.l.cuts.len(),6);
    assert!(h.history.iter().any(|e|matches!(e.row,Row::RequestResult {outcome:RequestOutcome::Refused,code:Some(0x42),..})));
    assert!(h.history.iter().any(|e|matches!(&e.row,Row::TransactionClose {
        outcome:TransactionOutcome::FailedProbe,cuts,..} if cuts.len()==6)),
        "the refusing entrant and all five cancelled peers each need a terminal cut");
    assert!(h.c.target().iter().all(|t|t.class()!=Class::Enhancement));
    h.advance(T0+700_000)?;assert_eq!(h.c.hold_us(),1_000_000);assert_eq!(h.l.cuts.len(),6);Ok(())
}
#[test]
fn activation_timeout_rolls_back_before_the_same_epoch_without_redoubling()->Result<()> {
    let mut h=Harness::new(false)?;h.advance(T0+200_000)?;h.activation_delay=None;h.advance(T0+600_000)?;
    assert_eq!(h.c.rung(),0);assert_eq!(h.c.hold_us(),1_000_000);
    assert_eq!(h.history.iter().filter(|e|matches!(e.row,Row::Timeout {..})).count(),1);
    assert_eq!(h.l.cuts.len(),6);Ok(())
}

#[test]
fn observed_request_errors_use_the_same_failed_probe_rollback()->Result<()> {
    for outcome in [RequestOutcome::Error,RequestOutcome::LocalError] {
        let mut h=Harness::new(false)?;h.advance(T0+200_000)?;h.activation_delay=None;h.advance(T0+300_000)?;
        let subscription=h.l.issued[3].clone();
        h.event(T0+310_000,Input::Result {subscription,outcome,code:None,detail:"synthetic request error".into()});
        h.advance(T0+310_000)?;
        assert_eq!(h.c.rung(),0);assert_eq!(h.c.hold_us(),1_000_000);
        assert_eq!(h.c.live_count(),3);
        assert!(h.history.iter().any(|e|matches!(&e.row,Row::TransactionClose {
            outcome:TransactionOutcome::FailedProbe,cuts,..} if cuts.len()==6)));
    }
    Ok(())
}
#[test]
fn maturity_counters_retain_cancelled_obligations()->Result<()> {
    let mut h=Harness::new(true)?;h.advance(T0)?;h.deliver_enh=false;h.advance(T0+60_000)?;
    let denominator:u64=h.history.iter().filter_map(|e|match &e.row {
        Row::ObligationCreated {object,bytes_including_header,..} if object.frame==1 && object.subscription.track.class()==Class::Enhancement=>Some(*bytes_including_header),_=>None}).sum();
    assert!(denominator>0);
    h.c.shutdown(T0+60_000,&mut h.l);h.after()?;h.advance(T0+133_333)?;
    assert!(h.history.iter().any(|e|matches!(e.row,Row::MatureFrameEvaluation {frame:1,outcome:FrameOutcome::Failure,obligation_bytes,timely_bytes:0,..} if obligation_bytes==denominator)));
    Ok(())
}

#[test]
fn c4a3_leaving_last_frame_never_arrives_but_target_is_complete()->Result<()> {
    let mut h=Harness::for_arm(false,Arm::W)?;
    h.advance(T0+940_000)?;
    let leaving=h.l.issued.iter().find(|s|s.track.as_str()=="w-v7").unwrap().clone();
    for inputs in h.events.values_mut() {
        inputs.retain(|e|!matches!(e,Input::Completion(c) if c.object.subscription==leaving && c.object.frame==28));
    }
    h.advance(T0+1_033_333)?;
    assert!(h.l.cuts.iter().any(|(at,s)|*s==leaving && *at==T0+953_333),"last reference before the cut is frame 28");
    assert!(h.history.iter().any(|e|matches!(&e.row,Row::ObligationCreated {object,target_member:false,..}
        if object.frame==28 && object.subscription==leaving)));
    let target_bytes=h.cat.payload(28,&"w-v8".parse()?)?.bytes+32;
    assert!(h.history.iter().any(|e|matches!(e.row,Row::MatureFrameEvaluation {
        frame:28,outcome:FrameOutcome::Success,obligation_bytes,timely_bytes,..}
        if obligation_bytes==target_bytes && timely_bytes==target_bytes)),
        "retiring w-v7 is neither demanded nor received in the control ratio; this also fixes starved frame 28");
    Ok(())
}

#[test]
fn c13_one_live_incarnation_per_track_during_superseded_moving_arcs()->Result<()> {
    let mut h=Harness::new(true)?;
    for epoch in 0..400 {h.azimuth=(epoch%16) as f64*22.5+0.37;h.advance(T0+epoch*100_000)?;}
    assert!(h.l.issued.iter().any(|s|s.incarnation>2),"exercise repeated retirement and re-subscription");
    assert!(h.l.issued.len()<4096);Ok(())
}

#[test]
fn c4a3_target_cancelled_at_reference_plus_90ms_still_fails()->Result<()> {
    let mut h=Harness::for_arm(true,Arm::W)?;h.advance(T0)?;h.deliver_enh=false;
    let reference=T0+33_333;h.advance(reference+90_000)?;
    let target=h.l.issued.iter().find(|s|s.track.as_str()=="w-v8").unwrap().clone();
    h.c.shutdown(reference+90_000,&mut h.l);h.after()?;h.advance(reference+100_000)?;
    assert!(h.l.cuts.iter().any(|(at,s)|*s==target && *at==reference+90_000));
    let bytes=h.cat.payload(1,&target.track)?.bytes+32;
    assert!(h.history.iter().any(|e|matches!(e.row,Row::MatureFrameEvaluation {
        frame:1,outcome:FrameOutcome::Failure,obligation_bytes,timely_bytes:0,..} if obligation_bytes==bytes)),
        "F06: cancelling a demanded object cannot remove its frozen bytes");
    Ok(())
}

#[test]
fn c4a3_surplus_only_frames_are_base_only_and_do_not_certify_step_up()->Result<()> {
    let mut h=Harness::new(false)?;h.advance(T0+2_700_000)?;
    assert_eq!(h.c.rung(),5);
    // The v8 target activates promptly but only starts at frame 85. Frames
    // 81..84 still have active v7 obligations, all of them retiring surplus.
    for inputs in h.events.values_mut() {for input in inputs {
        if let Input::Activation(control)=input {
            if control.track.class()==Class::Enhancement {control.first_frame=85;}
        }
    }}
    h.advance(T0+3_300_000)?;
    assert!(h.history.iter().any(|e|matches!(&e.row,Row::ObligationCreated {object,target_member:false,..}
        if object.frame==82 && object.subscription.track.class()==Class::Enhancement)));
    assert!(h.history.iter().any(|e|matches!(e.row,Row::MatureFrameEvaluation {
        frame:82,outcome:FrameOutcome::Success,obligation_bytes:0,timely_bytes:0,..})),
        "even timely surplus contributes zero numerator and denominator");
    assert_eq!(h.c.rung(),5,"the window still contains base-only frames, not 15 positive successes");
    h.advance(T0+3_400_000)?;assert_eq!(h.c.rung(),6,"15 target-positive frames now certify step up");
    Ok(())
}

#[test]
fn c4a3_later_target_change_cannot_reclassify_a_frozen_target_miss()->Result<()> {
    let mut h=Harness::new(true)?;h.advance(T0+340_000)?;
    let next="(v8,10)".parse::<skew_moq::e2e_tile::contract::Action>()?.subscribed_tracks(Arm::T,180.37)?;
    for inputs in h.events.values_mut() {
        inputs.retain(|e|!matches!(e,Input::Completion(c) if c.object.frame==10
            && c.object.subscription.track.class()==Class::Enhancement && !next.contains(&c.object.subscription.track)));
    }
    h.azimuth=180.37;h.advance(T0+433_333)?;
    assert_eq!(h.c.target(),next);
    let frozen:u64=h.history.iter().filter_map(|e|match &e.row {
        Row::ObligationCreated {object,target_member:true,bytes_including_header,..}
            if object.frame==10 && object.subscription.track.class()==Class::Enhancement=>Some(*bytes_including_header),_=>None}).sum();
    assert!(h.history.iter().any(|e|matches!(e.row,Row::MatureFrameEvaluation {
        frame:10,outcome:FrameOutcome::Failure,obligation_bytes,..} if obligation_bytes==frozen)),
        "membership comes from ref_i, not from the target at maturity");
    Ok(())
}
#[test]
fn activation_after_maturity_never_revises_a_skipped_frame()->Result<()> {
    let mut h=Harness::new(true)?;h.advance(T0-1)?;h.activation_delay=Some(150_000);h.advance(T0+200_000)?;
    let evaluations:Vec<_>=h.history.iter().filter(|e|matches!(e.row,Row::MatureFrameEvaluation {frame:1,..})).collect();
    assert_eq!(evaluations.len(),1);
    assert!(matches!(&evaluations[0].row,Row::MatureFrameEvaluation {outcome:FrameOutcome::Skipped,unresolved_at_maturity,..} if !unresolved_at_maturity.is_empty()));
    assert_eq!(evaluations[0].at,T0+133_333);Ok(())
}
#[test]
fn supersession_cannot_renew_a_leavers_deadline()->Result<()> {
    let mut h=Harness::new(true)?;h.advance(T0+300_000)?;h.activation_delay=Some(250_000);h.azimuth=22.87;h.advance(T0+400_000)?;
    let member=h.history.iter().rev().find_map(|e|match &e.row {
        Row::TransactionOpen {leaving,..} if !leaving.is_empty()=>Some(leaving[0].clone()),_=>None}).unwrap();
    assert_eq!(member.first_retirement_deadline_us,Some(T0+600_000));
    h.azimuth=45.37;h.advance(T0+610_000)?;
    assert!(h.l.cuts.iter().any(|(at,s)|*at==T0+600_000 && *s==member.subscription));Ok(())
}
#[test]
fn reversing_retirement_reuses_the_same_incarnation()->Result<()> {
    let mut h=Harness::new(true)?;h.advance(T0+300_000)?;h.activation_delay=Some(250_000);h.azimuth=22.87;h.advance(T0+400_000)?;
    let member=h.history.iter().rev().find_map(|e|match &e.row {
        Row::TransactionOpen {leaving,..} if !leaving.is_empty()=>Some(leaving[0].clone()),_=>None}).unwrap();
    h.azimuth=0.37;h.advance(T0+610_000)?;
    assert!(h.c.live_keys().contains(&member.subscription));
    assert_eq!(h.l.issued.iter().filter(|s|s.track==member.subscription.track).count(),1);
    assert!(!h.l.cuts.iter().any(|(_,s)|*s==member.subscription));Ok(())
}
#[test]
fn delayed_epoch_keeps_nominal_snapshot_and_actual_request_time_distinct()->Result<()> {
    let mut h=Harness::new(true)?;h.advance(T0-1)?;
    h.c.process_elapsed_timer(T0,&mut h.l)?;h.after()?;
    assert!(h.c.epoch_pending());assert_eq!(h.c.rung(),0);
    h.c.process(T0+10,vec![],Some(HeldPose {slot:0,azimuth_deg:0.37}),&mut h.l)?;h.after()?;
    assert_eq!(h.c.rung(),8);
    assert!(h.history.iter().any(|e|matches!(&e.row,Row::ReceiverSnapshot {frame:0,target,..} if target.len()==3)));
    assert!(h.l.issued_at.iter().skip(3).all(|t|*t==T0+10));Ok(())
}

#[test]
fn late_timeout_side_effects_are_observed_now_without_renewing_deadline()->Result<()> {
    let (mut c,mut l)=start()?;
    c.process_elapsed_timer(ISSUE+300_000,&mut l)?;
    assert!(l.cuts.is_empty());
    assert!(c.next_timer().is_none_or(|t|t>ISSUE+300_000));
    c.process_observations(ISSUE+300_017,vec![],&mut l)?;
    assert_eq!(l.cuts.len(),3);
    assert!(l.cuts.iter().all(|(t,_)|*t==ISSUE+300_017));
    assert!(c.drain_rows().iter().filter(|e|matches!(e.row,Row::Timeout {..})).all(|e|
        matches!(e.row,Row::Timeout {deadline_us,..} if deadline_us==ISSUE+300_000) && e.at==ISSUE+300_017));
    Ok(())
}

#[test]
fn c10_activation_after_elapsed_deadline_cannot_defeat_timeout()->Result<()> {
    let (mut c,mut l)=start()?;
    c.process_elapsed_timer(800_000,&mut l)?;
    let inputs=l.issued.iter().map(activation).collect();
    c.process_observations(800_017,inputs,&mut l)?;
    assert_eq!(l.cuts.len(),3,"500000 issuance: 800017 activation is after the 800000 deadline");
    assert!(l.cuts.iter().all(|(at,_)|*at==800_017),"cuts use processing time");
    assert!(!c.initial_ready());
    let rows=c.drain_rows();
    assert_eq!(rows.iter().filter(|e|matches!(e.row,Row::Timeout {deadline_us:800_000,..}) && e.at==800_017).count(),3);
    assert_eq!(rows.iter().filter(|e|matches!(e.row,Row::ActivationReceived {disposition:ActivationDisposition::IgnoredClosed,..})).count(),3);
    Ok(())
}

#[test]
fn c10_activation_equal_to_elapsed_deadline_still_wins()->Result<()> {
    let (mut c,mut l)=start()?;
    c.process_elapsed_timer(800_000,&mut l)?;
    let inputs=l.issued.iter().map(activation).collect();
    c.process_observations(800_000,inputs,&mut l)?;
    assert!(l.cuts.is_empty());assert!(c.initial_ready());
    assert!(!c.drain_rows().iter().any(|e|matches!(e.row,Row::Timeout {..})));
    Ok(())
}

#[test]
fn c10_late_probe_activation_rolls_back_at_processing_time()->Result<()> {
    let mut h=Harness::new(false)?;
    h.advance(T0+200_000)?;h.activation_delay=None;h.advance(T0+300_000)?;
    let entrants=h.l.issued[3..].to_vec();
    while h.c.next_timer().is_some_and(|t|t<=T0+600_000) {
        let at=h.c.next_timer().unwrap();h.c.process_elapsed_timer(at,&mut h.l)?;
    }
    h.c.process_observations(T0+600_017,entrants.iter().map(activation).collect(),&mut h.l)?;
    assert_eq!(h.c.rung(),0);assert_eq!(h.c.hold_us(),1_000_000);
    assert_eq!(h.l.cuts.len(),6);
    assert!(h.l.cuts.iter().all(|(at,_)|*at==T0+600_017));
    Ok(())
}

#[test]
fn c10_missing_base_fails_despite_complete_enhancement_obligations()->Result<()> {
    let mut h=Harness::new(true)?;h.advance(T0+40_000)?;
    for events in h.events.values_mut() {
        events.retain(|e|!matches!(e,Input::Completion(c) if c.object.subscription.track.as_str()=="base" && c.object.frame==1));
    }
    h.advance(T0+133_333)?;
    assert!(h.history.iter().any(|e|matches!(e.row,Row::MatureFrameEvaluation {
        frame:1,outcome:FrameOutcome::Failure,obligation_bytes,timely_bytes,..} if obligation_bytes>0 && timely_bytes==obligation_bytes)),
        "a complete enhancement numerator cannot replace the base prerequisite");
    Ok(())
}

#[test]
fn c10_first_completion_after_transaction_deadline_closes_by_deadline()->Result<()> {
    for late in [0,17] {
        let mut h=Harness::new(true)?;h.advance(T0)?;h.deliver_enh=false;h.advance(T0+199_999)?;
        let entrants=h.l.issued[3..].to_vec();
        h.c.process_elapsed_timer(T0+200_000,&mut h.l)?;
        h.c.drain_rows();
        let at=T0+200_000+late;
        let inputs=entrants.iter().map(|s|Input::Completion(Completion {
            object:ObjectKey {subscription:s.clone(),phase:Phase::Run,frame:1},bytes:40,
            first_us:at,last_us:at,completed_us:at,valid:true})).collect();
        h.c.process_observations(at,inputs,&mut h.l)?;
        let rows=h.c.drain_rows();
        let close=rows.iter().position(|e|matches!(e.row,Row::TransactionClose {..})).unwrap();
        let completion=rows.iter().position(|e|matches!(e.row,Row::ObjectCompletion {..})).unwrap();
        if late==0 {
            assert!(matches!(rows[close].row,Row::TransactionClose {outcome:TransactionOutcome::Ready,..}));
            assert!(completion<close);
        } else {
            assert!(matches!(rows[close].row,Row::TransactionClose {outcome:TransactionOutcome::Deadline,..}),
                "first completion observed 17 us after deadline cannot turn it into ready");
            assert!(close<completion);assert_eq!(rows[close].at,at);
        }
    }
    Ok(())
}

#[test]
fn c10_ontime_activation_is_accepted_even_when_processing_is_late()->Result<()> {
    for observed in [799_999,800_000] {
        let (mut c,mut l)=start()?;c.process_elapsed_timer(800_000,&mut l)?;
        let inputs=l.issued.iter().map(|s|match activation(s) {
            Input::Activation(control)=>Input::ActivationObserved {control,completed_us:observed},_=>unreachable!(),
        }).collect();
        c.process_observations(800_017,inputs,&mut l)?;
        assert!(c.initial_ready());assert!(l.cuts.is_empty());
        assert!(!c.drain_rows().iter().any(|e|matches!(e.row,Row::Timeout {..})));
    }
    Ok(())
}

#[test]
fn c10_delayed_maturity_uses_actual_completion_stamp()->Result<()> {
    let mut h=Harness::new(true)?;h.advance(T0+40_000)?;
    let mut deferred=Vec::new();
    for events in h.events.values_mut() {
        let mut keep=Vec::new();
        for input in std::mem::take(events) {
            if matches!(&input,Input::Completion(c) if c.object.frame==1){deferred.push(input);}else{keep.push(input);}
        }
        *events=keep;
    }
    h.advance(T0+133_332)?;
    h.c.process_elapsed_timer(T0+133_333,&mut h.l)?;
    h.c.process_observations(T0+133_350,deferred,&mut h.l)?;
    assert!(h.c.drain_rows().iter().any(|e|matches!(e.row,Row::MatureFrameEvaluation {frame:1,outcome:FrameOutcome::Success,..})));
    Ok(())
}

#[test]
fn review_buffered_ontime_completion_and_queued_activation_close_ready()->Result<()> {
    let mut h=Harness::new(true)?;h.advance(T0)?;h.deliver_enh=false;
    let entrants=h.l.issued[3..].to_vec();
    for events in h.events.values_mut(){events.retain(|e|!matches!(e,Input::Activation(c) if entrants.iter().any(|s|s.track==c.track && s.incarnation==c.incarnation)));}
    for s in &entrants {h.event(T0+50_000,Input::Completion(Completion {
        object:ObjectKey {subscription:s.clone(),phase:Phase::Run,frame:1},bytes:40,
        first_us:T0+50_000,last_us:T0+50_000,completed_us:T0+50_000,valid:true}));}
    h.advance(T0+199_999)?;h.c.process_elapsed_timer(T0+200_000,&mut h.l)?;h.c.drain_rows();
    let inputs=entrants.iter().map(|s|Input::ActivationObserved {control:ControlRecord {
        version:CONTROL_VERSION.into(),session:"synthetic-policy".into(),request:s.request.unwrap(),
        incarnation:s.incarnation,track:s.track.clone(),first_frame:1,phase:Phase::Run},completed_us:T0+199_999}).collect();
    h.c.process_observations(T0+200_017,inputs,&mut h.l)?;
    let rows=h.c.drain_rows();
    let path=format!("/home/yjlee/Skew_offsync/work_20261201/w_e2e_pkg_d_clar13/buffered_deadline_rows_{}_{}.json",std::process::id(),skew_moq::now_us());
    std::fs::write(path,serde_json::to_vec_pretty(&rows.iter().map(|e|(e.at,&e.row)).collect::<Vec<_>>())?)?;
    assert!(rows.iter().any(|e|matches!(e.row,Row::TransactionClose {outcome:TransactionOutcome::Ready,..})),
        "a queued on-time activation binds an already buffered on-time complete object before the transaction deadline");
    Ok(())
}
