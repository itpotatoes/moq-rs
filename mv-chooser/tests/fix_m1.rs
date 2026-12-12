// Review M1: an opportunity is a change of the decision state, compared after
// the whole batch, or a prediction that flips because time passed.
mod common;
use common::*;
use mv_chooser::*;
use Event::*;

#[test]
fn m1_round_trip_inside_one_batch_is_not_an_opportunity() {
    let mut cfg=script();
    cfg.profile.initial=rates(0,0,0);
    let mut s=init(&[part(0,1,1000)],&cfg);
    assert_eq!(batch(&mut s,0,&[]).len(),1);
    assert!(batch(&mut s,2,&[Rates(rates(1,2000,2000)),Rates(rates(2,0,0))]).is_empty());
}
#[test]
fn m1_conflicting_rate_sample_at_an_installed_sample_time_is_rejected() {
    let mut cfg=script();
    cfg.profile.initial=rates(0,0,0);
    let mut s=init(&[part(0,1,1000)],&cfg);
    batch(&mut s,0,&[]);
    let b=apply_batch(&mut s,1,&[Rates(rates(0,2000,2000))]).unwrap();
    assert_eq!(b.actions,[Action::RejectRates(0)]);
    assert!(!b.changed);
}
#[test]
fn m1_gate_flip_without_input_is_an_opportunity_at_its_first_failing_microsecond() {
    // w=y=1000 B, p0=fast=opening=2000 B/100ms, live rates 0: X=t+125000.
    // Opening lanes (125,150,220 ms) last pass at 0, 25000, 95000. Scalar at 125000.
    let mut cfg=script();
    cfg.driver=Arm::GI;
    let mut s=init(&[part(1,1,1000)],&cfg);
    let first=batch(&mut s,0,&[Report(report(1,0,0))]);
    assert_eq!(first.len(),1);
    assert_eq!(s.next_wake(),Some(1));
    let mut seen=vec![];
    while let Some(w)=s.next_wake() {
        for row in batch(&mut s,w,&[]) {
            let d=row.decision;
            if d.opportunity {
                assert!(d.recommended.is_none());
                seen.push((w,d.evaluations[Arm::PR as usize].choice.chosen,
                           d.evaluations[Arm::GS as usize].candidates[0].matched));
            }
        }
    }
    assert_eq!(seen,[(1,Some(1),Some(2)),(25001,Some(1),Some(1)),(95001,Some(1),Some(0)),
                     (125001,None,Some(0))]);
}

#[test]
fn m1_last_passing_instant_agrees_with_the_gate_at_both_sides() {
    // t <= last passes, last+1 fails, for scalar and lane predictions alike,
    // including 125000/125001 and the 1999.999 B/100ms sub-microsecond case.
    let rates=[Rate::integer(1),Rate::integer(999),Rate::integer(2000),Rate{num:1999999,den:1000},
               Rate::integer(7919),Rate{num:250001,den:3},Rate::integer(0)];
    let mut checked=0;
    for w in [1u32,208,1000,11603,57011] {
        let p=part(0,1,w);
        for &p0 in &rates { for &fast in &rates {
            let s=Signals{p0,fast,..signals(1,1)};
            let last=last_passing_us(p,p0,fast,p.deadline).unwrap();
            let passes=|t:u64|eval(Arm::PR,t,&[p],s).candidates[0].scalar.as_ref().unwrap().passes;
            match last {
                None => assert!(!passes(0)),
                Some(l) => {
                    assert!(passes(l) && !passes(l+1));
                    if l>0 {assert!(passes(l-1));}
                    checked+=1;
                }
            }
        }}
    }
    assert!(checked>40);
    let p=part(0,1,1000);
    assert_eq!(last_passing_us(p,Rate::integer(2000),Rate::integer(2000),p.deadline).unwrap(),Some(125000));
    // 1999.999 makes X exceed 125 ms by a fraction of a microsecond at t=0.
    assert_eq!(last_passing_us(p,Rate{num:1999999,den:1000},Rate::integer(2000),125000).unwrap(),None);
    assert_eq!(last_passing_us(p,Rate::integer(2000),Rate::integer(2000),125000).unwrap(),Some(0));
}
#[test]
fn m1_flipped_names_the_boundary_and_quiet_time_is_not_an_opportunity() {
    let mut cfg=script();
    cfg.driver=Arm::GI;
    let mut s=init(&[part(1,1,1000)],&cfg);
    batch(&mut s,0,&[Report(report(1,0,0))]);
    let b=apply_batch(&mut s,1,&[]).unwrap();
    assert!(b.changed);
    assert_eq!(b.flipped,[Flip{id:1,predicate:Predicate::Opening(0),passes:false}]);
    while s.active() {step(&mut s).unwrap();}
    // No prediction changes between 1 and 25000.
    for t in [2,500,25000] {
        let b=apply_batch(&mut s,t,&[]).unwrap();
        assert!(!b.changed && b.flipped.is_empty() && !s.active());
    }
    assert_eq!(s.next_wake(),Some(25001));
}
#[test]
fn m1_report_round_trip_inside_one_batch_is_not_an_opportunity() {
    let mut cfg=script();
    cfg.driver=Arm::GI;
    let mut s=init(&[part(1,1,1000)],&cfg);
    batch(&mut s,0,&[Report(report(1,0,16000))]);
    let rows=batch(&mut s,0,&[Report(report(2,0,0)),Report(report(3,0,16000))]);
    assert!(rows.is_empty());
}
#[test]
fn m1_no_prediction_wake_for_non_fitting_parts_or_behind_mandatory_work() {
    // After the newest 1000 B part is admitted, 500 B remain: the older part
    // cannot fit, so its gate (last pass 125000) is not a wake, only its purge.
    let mut cfg=script();
    cfg.profile.pools[2]=pool(1500,2);
    let mut s=init(&[part(0,1,1000),part(1,1,1000)],&cfg);
    let r=batch(&mut s,0,&[]);
    assert_eq!((token(&r,0).id,r[1].decision.reason),(1,Reason::NoCredit));
    assert_eq!(s.next_wake(),Some(250001));
    // A blocked base keeps optional predictions out of the decision state.
    let mut s=init(&[part(0,0,40),part(1,0,40),part(2,1,10)],&script());
    let r=batch(&mut s,0,&[]);
    assert_eq!(r.last().unwrap().decision.reason,Reason::MandatoryBlocked);
    assert_eq!(s.next_wake(),Some(250001));
    // Once the base settles, the optional is counted and its gate wake appears.
    let k=token(&r,0);
    let r=batch(&mut s,10,&[Finish(k,Terminal::NoRoute)]);
    assert!(r.iter().any(|x|x.decision.recommended.is_some_and(|a|a.token.id==1)));
}
#[test]
fn m1_mandatory_credit_return_is_a_state_transition() {
    let mut s=init(&[part(0,-1,10),part(1,-1,10),part(2,1,10)],&script());
    let r=batch(&mut s,0,&[]);
    assert_eq!(r.last().unwrap().decision.reason,Reason::MandatoryBlocked);
    let k=token(&r,0);
    assert!(apply_batch(&mut s,5,&[Open(k),Start(k)]).is_ok_and(|b|!b.changed));
    let b=apply_batch(&mut s,6,&[Prefix(k,10),Finish(k,Terminal::Success)]).unwrap();
    assert!(b.changed);
}
