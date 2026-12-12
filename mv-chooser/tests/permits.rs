mod common;
use common::*;
use mv_chooser::*;
use Event::*;
use Terminal::{Success,Reset,TaskDrop};

#[test]
fn overload_100_opt_then_tick_10_base_40_and_reject_101() {
    let mut cfg=script();
    cfg.profile.pools[2]=pool(100,1);
    let parts=[part(0,1,100),at(part(1,-1,10),1),at(part(2,0,40),1)];
    let mut s=init(&parts,&cfg);
    let a=token(&batch(&mut s,0,&[]),0);
    let rows=batch(&mut s,1,&[Open(a)]);
    assert_eq!([token(&rows,0).id,token(&rows,1).id],[1,2]);
    // Full balance is 150, not 100. All 3 are held and control remains separate.
    assert_eq!(s.balances(),[pool(0,0);3]);
    assert_eq!(s.outstanding(),3);
    let oversized=plan(&[part(0,1,101)]);
    assert!(State::new(cfg.context,cfg.profile,&oversized,Arm::PR).is_err());
}
#[test]
fn blocked_second_tick_allows_base_but_holds_optional() {
    let cfg=script();
    let parts=[part(0,-1,10),part(1,-1,10),part(2,0,40),part(3,1,10)];
    let mut s=init(&parts,&cfg);
    let rows=batch(&mut s,0,&[]);
    assert_eq!([token(&rows,0).id,token(&rows,1).id],[0,2]);
    assert_eq!(rows[2].decision.reason,Reason::MandatoryBlocked);
    assert!(rows.iter().all(|r|r.decision.evaluations.is_empty() && !r.decision.opportunity));
    let next=batch(&mut s,1,&done(token(&rows,0),10));
    assert_eq!([token(&next,0).id,token(&next,1).id],[1,3]);
}
#[test]
fn oldest_tick_then_oldest_base_with_missed_wake_and_same_time_return() {
    let mut cfg=script();
    cfg.profile.pools[1]=pool(80,2);
    let mut s=init(&[part(6,-1,10),at(part(5,0,40),1),at(part(1,0,40),2),at(part(3,-1,10),3)],&cfg);
    let k=token(&batch(&mut s,0,&[]),0);
    let b=apply_batch(&mut s,3,&[vec![Rates(rates(3,42,99))],done(k,10)].concat()).unwrap();
    assert_eq!(b.event_indices,[1,2,3,4,0]);
    assert_eq!(b.actions[3],Action::Completion(k,Success,10));
    let mut order=vec![];
    while s.active(){if let Some(a)=step(&mut s).unwrap().decision.recommended {order.push(a.token.id)}}
    assert_eq!(order,[3,5,1]);
}
#[test]
fn optional_slot_stall_and_nonborrowable_shared_wire_limit() {
    let mut cfg=script();
    cfg.profile.pools[2]=Pool{bytes:3000,objects:3,streams:1};
    let mut s=init(&[part(0,1,10),part(1,1,10),at(part(2,-1,10),10)],&cfg);
    let a=batch(&mut s,0,&[]);
    let opt=token(&a,0);
    assert_eq!(a[1].decision.reason,Reason::NoCredit);
    // No observed Start for either job. A shared transport stall can outlast admission.
    let tick=token(&batch(&mut s,10,&[Open(opt)]),0);
    assert_eq!(tick.id,2);
    batch(&mut s,11,&[Open(tick)]);
    batch(&mut s,500000,&[]);
    assert_eq!(s.outstanding(),2);
    assert!(s.drain().is_err());
}
#[test]
fn mandatory_starvation_expiry_when_all_service_is_taken() {
    let cfg=script();
    let mut s=init(&[part(0,0,40),part(1,0,40),part(2,2,90)],&cfg);
    let r=batch(&mut s,0,&[]);
    assert_eq!(r.last().unwrap().decision.reason,Reason::MandatoryBlocked);
    assert_eq!(s.next_wake(),Some(250001));
    let b=apply_batch(&mut s,250001,&[]).unwrap();
    assert!(b.actions.contains(&Action::Retire(2,End::Expired)));
}
#[test]
fn higher_rank_can_starve_older_optional_until_expiry() {
    let mut s=init(&[part(0,1,10),part(1,1,10),at(part(2,1,10),100000),
                     at(part(3,1,10),200000)],&script());
    let mut k=token(&batch(&mut s,0,&[]),0);
    for (t,id) in [(100000,2),(200000,3)] {
        k=token(&batch(&mut s,t,&done(k,10)),0);
        assert_eq!(k.id,id);
    }
    let b=apply_batch(&mut s,250001,&done(k,10)).unwrap();
    assert!(b.actions.contains(&Action::Retire(0,End::Expired)));
    s.drain().unwrap();
}
#[test]
fn overlap_reverses_start_and_completion_without_reversing_admission() {
    let mut cfg=script();
    cfg.profile.pools[2]=pool(300,2);
    let mut s=init(&[part(0,1,100),part(1,2,100)],&cfg);
    let r=batch(&mut s,0,&[]);
    let (a,b)=(token(&r,0),token(&r,1));
    assert_eq!((a.id,b.id),(1,0));
    let u=apply_batch(&mut s,1,&[Open(a),Open(b),Start(b),Prefix(b,100),Finish(b,Success),Start(a),Prefix(a,100),Finish(a,Success)]).unwrap();
    let order:Vec<_>=u.actions.iter().filter_map(|x|if let Action::Start(k)=x{Some(k.id)}else{None}).collect();
    assert_eq!(order,[0,1]);
    s.drain().unwrap();
}
#[test]
fn fitting_lower_rank_and_unconstrained_winner() {
    let mut cfg=script();
    cfg.profile.pools[2]=pool(100,2);
    let mut s=init(&[part(0,1,60),at(part(2,2,80),1),at(part(1,1,40),1)],&cfg);
    batch(&mut s,0,&[]);
    // 100-60=40. Newest 80 cannot fit, older 40 can.
    let r=batch(&mut s,1,&[]);
    let c=&r[0].decision.evaluations[0].choice;
    assert_eq!((c.chosen,c.unconstrained),(Some(1),Some(2)));
    assert_eq!(s.balances()[2],pool(0,0));
}
#[test]
fn exact_once_all_nine_terminals_and_transactional_duplicate_returns() {
    let cfg=script();
    for end in [Success,Terminal::LocalFailure,Terminal::Skip,Terminal::NoRoute,Terminal::OpenError,
                Terminal::Timeout,Reset,TaskDrop,Terminal::Shutdown] {
        let mut s=init(&[part(1,1,100)],&cfg);
        let k=token(&batch(&mut s,0,&[]),0);
        let held=s.balances();
        assert!(apply_batch(&mut s,1,&[Finish(k,end),Finish(k,end)]).is_err());
        assert_eq!(s.balances(),held);
        assert!(apply_batch(&mut s,1,&[Finish(PermitId{membership:8,..k},end)]).is_err());
        assert!(apply_batch(&mut s,1,&[Finish(PermitId{generation:8,..k},end)]).is_err());
        batch(&mut s,1,&if end==Success {done(k,100)} else {vec![Finish(k,end)]});
        assert!(apply_batch(&mut s,2,&[Finish(k,end)]).is_err());
        assert_eq!(s.balances(),cfg.profile.pools);
        assert_eq!(s.retired(),1);
        s.drain().unwrap();
    }
}
#[test]
fn replacement_during_open_and_old_generation_rejected() {
    let mut cfg=script();
    let p=[part(0,1,100)];
    let mut old=init(&p,&cfg);
    let k=token(&batch(&mut old,0,&[]),0);
    batch(&mut old,1,&[Open(k)]);
    assert!(apply_batch(&mut old,2,&[Cancel(0)]).is_err());
    let b=apply_batch(&mut old,2,&[CancelPermit(k)]).unwrap();
    assert_eq!(b.actions,[Action::StopRequested(k,Stop::Cancel)]);
    assert!(old.drain().is_err());
    let b=apply_batch(&mut old,3,&[Finish(k,TaskDrop)]).unwrap();
    assert!(b.actions.contains(&Action::Completion(k,TaskDrop,0)));
    old.drain().unwrap();
    cfg.context.generation+=1;
    let mut new=init(&p,&cfg);
    let next=token(&batch(&mut new,0,&[]),0);
    assert!(apply_batch(&mut new,3,&[Finish(k,Success)]).is_err());
    assert_ne!(next,k);
    assert_eq!(new.outstanding(),1);
}
#[test]
fn shutdown_without_start_including_unreleased_and_reset_after_prefix() {
    let mut s=init(&[part(0,1,500),at(part(1,0,10),20)],&script());
    let k=token(&batch(&mut s,0,&[]),0);
    let b=apply_batch(&mut s,1,&[Shutdown]).unwrap();
    assert!(b.actions.contains(&Action::StopRequested(k,Stop::Shutdown)));
    assert!(b.actions.contains(&Action::Retire(1,End::Shutdown)));
    assert!(s.drain().is_err() && !s.closed());
    let b=apply_batch(&mut s,2,&[Finish(k,Terminal::Shutdown)]).unwrap();
    assert!(b.actions.contains(&Action::Completion(k,Terminal::Shutdown,0)));
    s.drain().unwrap();
    assert!(s.closed() && apply_batch(&mut s,3,&[]).is_err());
    let mut s=init(&[part(0,1,500)],&script());
    let k=token(&batch(&mut s,0,&[]),0);
    let b=apply_batch(&mut s,1,&[Open(k),Start(k),Prefix(k,132),Finish(k,Reset)]).unwrap();
    assert!(b.actions.contains(&Action::Completion(k,Reset,132)));
    assert!(b.actions.contains(&Action::CreditReturn(k,Class::Optional,500)));
    s.drain().unwrap();
}
#[test]
fn gap_then_older_group_and_missing_final_group() {
    let mut s=init(&[Part{ready:false,..part(0,1,100)},part(1,1,100),
                    Part{ready:false,..part(2,1,100)}],&script());
    let a=token(&batch(&mut s,0,&[]),0);
    assert_eq!(a.id,1);
    let b=token(&batch(&mut s,1,&[vec![Ready(0)],done(a,100)].concat()),0);
    assert_eq!(b.id,0);
    let r=batch(&mut s,2,&done(b,100));
    assert_eq!(r[0].decision.reason,Reason::NotReady);
    assert!(s.drain().is_err());
    let last=apply_batch(&mut s,250001,&[]).unwrap();
    assert!(last.actions.contains(&Action::Retire(2,End::Expired)));
    s.drain().unwrap();
}
#[test]
fn all_masked_silent_timer_missed_wake_no_idle_spin() {
    let mut cfg=script();
    cfg.profile.initial=rates(0,0,0);
    let mut s=init(&[part(0,1,10)],&cfg);
    let r=batch(&mut s,0,&[]);
    assert_eq!(r.len(),1);
    assert!(r[0].decision.opportunity);
    assert_eq!(r[0].decision.reason,Reason::Masked);
    for t in [0,1,200,1000,250000] {
        assert!(batch(&mut s,t,&[Rates(rates(t,0,0))]).is_empty());
        assert_eq!(s.next_wake(),Some(250001));
    }
    assert!(apply_batch(&mut s,10,&[]).is_err());
    let b=apply_batch(&mut s,300000,&[]).unwrap();
    assert!(b.actions.contains(&Action::Retire(0,End::Expired)));
    assert_eq!(s.next_wake(),None);
    s.drain().unwrap();
}
#[test]
fn first_report_just_before_at_after_release_and_zero_then_recover() {
    for arrival in [99,100,101] {
        let mut cfg=script();
        cfg.driver=Arm::GI;
        let mut s=init(&[at(part(0,1,100),100)],&cfg);
        let e=Report(report(1,arrival,0));
        if arrival<100 {batch(&mut s,arrival,std::slice::from_ref(&e));}
        let events=if arrival==100 {vec![e.clone()]} else {vec![]};
        let r=batch(&mut s,100,&events);
        assert_eq!(r[0].decision.startup,arrival>100);
        assert_eq!(r[0].decision.recommended.is_some(),arrival>100);
        if arrival<=100 {
            let rr=batch(&mut s,102,&[Report(report(2,102,16000))]);
            assert_eq!(token(&rr,0).id,0);
        } else {
            batch(&mut s,101,&[e]);
            assert_eq!(s.outstanding(),1);
        }
    }
}
#[test]
fn stale_reversed_wrong_epoch_duplicate_incomplete_or_future_lanes() {
    let mut cfg=script();
    cfg.driver=Arm::GI;
    let mut s=init(&[part(0,1,1000)],&cfg);
    let mut newer=report(2,10,0);
    newer.lanes.reverse();
    batch(&mut s,10,&[Report(newer.clone())]);
    let mut dup=report(3,11,16000);
    dup.lanes[1].slot=0;
    let mut short=report(4,11,16000);
    short.lanes.pop();
    let wrong=Snapshot{epoch:99,..report(5,11,16000)};
    for snap in [newer,report(1,5,16000),dup,short,wrong,report(6,12,16000),report(7,9,16000)] {
        let b=apply_batch(&mut s,11,&[Report(snap)]).unwrap();
        assert!(matches!(&b.actions[..],[Action::RejectReport(..)]));
        assert!(!b.changed);
    }
    let r=batch(&mut s,12,&[Report(report(8,12,16000))]);
    assert_eq!(token(&r,0).id,0);
}
#[test]
fn latest_max_precedes_delayed_vector() {
    let mut cfg=script();
    cfg.driver=Arm::GI;
    let mut s=init(&[part(0,1,1000)],&cfg);
    batch(&mut s,0,&[Report(report(1,0,0))]);
    let r=batch(&mut s,10,&[Rates(rates(10,2000,0))]);
    assert_eq!(r[0].decision.evaluations[0].choice.chosen,None);
    let snap=Snapshot{complete_us:19,..report(2,5,16000)};
    let r=batch(&mut s,20,&[Report(snap)]);
    assert_eq!(r[0].decision.report.as_ref().unwrap().age_us,15);
    assert_eq!(r[0].decision.evaluations[0].choice.chosen,None);
    assert_eq!(token(&r,0).id,0);
}
#[test]
fn probe_cannot_spend_and_shadow_cannot_commit() {
    let cfg=script();
    let mut s=init(&[part(0,1,1000),part(1,2,1000)],&cfg);
    apply_batch(&mut s,0,&[]).unwrap();
    let d=probe(&s).unwrap();
    assert_eq!(d,probe(&s).unwrap());
    let k=d.recommended.unwrap().token;
    assert_eq!(d.evaluations[1].choice.chosen,Some(0));
    assert!(commit(&mut s,0,PermitId{id:0,..k}).is_err());
    assert_eq!(s.balances(),cfg.profile.pools);
    commit(&mut s,1,k).unwrap();
    assert_eq!(s.outstanding(),1);
}
#[test]
fn bounded_plan_and_pool_caps_are_required() {
    for j in 0..4 {
        let mut cfg=script();
        if j<3 {cfg.profile.pools[j].objects=0} else {cfg.profile.control.streams=0}
        assert!(State::new(cfg.context,cfg.profile,&plan(&[]),Arm::PR).is_err());
    }
    let cfg=script();
    let a=part(0,1,90);
    for p in [vec![a,a],vec![Part{y:80,..a}],vec![Part{expiry:3,..a}]] {
        assert!(State::new(cfg.context.clone(),cfg.profile.clone(),&plan(&p),Arm::PR).is_err());
    }
}
