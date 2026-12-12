mod common;
use common::*;
use mv_chooser::{audit::*,sim::*,*};
use serde_json::Value;
use std::collections::BTreeSet;

fn counts(output:&Completed,l:Arm,r:Arm) -> &Counts {
    &output.summary.census.pairs.iter().find(|p|p.left==l && p.right==r).unwrap().counts
}
fn lines(log:&[u8]) -> impl Iterator<Item=Value> + '_ {
    std::str::from_utf8(log).unwrap().lines().map(|l|serde_json::from_str(l).unwrap())
}
fn small() -> Plan {plan(&[part(0,1,100),part(1,2,100)])}

#[test]
fn identical_startup_policies_zero_divergence_every_driver_replays() {
    for arm in [Arm::N2,Arm::SN] {
        let mut cfg=script();
        cfg.driver=arm;
        assert!(simulate(&small(),&cfg).is_err());
    }
    for arm in DRIVING_ARMS {
        let mut cfg=script();
        cfg.driver=arm;
        let out=simulate(&small(),&cfg).unwrap();
        let c=counts(&out,Arm::PR,Arm::GI);
        assert_eq!((c.denominator,c.same_nonnull,c.different,c.rank_flips),(2,2,0,0));
        assert_eq!(out.summary.census.driver,arm);
        assert_eq!(replay(&out.log).unwrap(),out.summary);
    }
}
#[test]
fn deliberately_reversed_two_item_rank_recovered_and_unrelated_gate_excluded() {
    // Equal n,M,y. PR orders [1,0]. B2 doubles only layer 1, so [0,1].
    // Only ordinal zero has two common eligible items.
    let out=simulate(&small(),&script()).unwrap();
    let c=counts(&out,Arm::PR,Arm::B2);
    assert_eq!((c.different_nonnull,c.two_fitting,c.two_common,c.eligible_sets_differ),(1,1,1,0));
    assert_eq!((c.rank_flips,c.inverted_pairs,c.common_winner_changes),(1,1,1));
    assert_eq!(c.first_flip.as_ref().unwrap().ordinal,0);
}
#[test]
fn singleton_gate_only_with_idle_driver_and_zero_support() {
    let mut cfg=script();
    cfg.driver=Arm::GI;
    cfg.stimuli.push(Stimulus{ms:0,events:vec![Event::Report(report(1,0,0))]});
    let out=simulate(&plan(&[part(0,1,100)]),&cfg).unwrap();
    let c=counts(&out,Arm::PR,Arm::GI);
    assert_eq!((c.denominator,c.left_only,c.different,c.rank_flips,c.two_common),(1,1,1,0,0));
    assert_eq!(out.summary.census.driver_idle,1);
    let zero=simulate(&plan(&[part(0,-1,10)]),&cfg).unwrap();
    assert_eq!(zero.summary.census.opportunities,0);
    assert_eq!(zero.summary.census.pairs.len(),15);
    assert!(zero.summary.census.pairs.iter().all(|p|p.counts==Counts::default()));
}
#[test]
fn all_masked_both_idle_and_duplicate_observations_do_not_inflate_support() {
    let mut cfg=script();
    cfg.profile.initial=rates(0,0,0);
    for ms in 1..10 {
        cfg.stimuli.push(Stimulus{ms,events:vec![Event::Rates(rates(ms as u64*1000,0,0))]});
    }
    let out=simulate(&small(),&cfg).unwrap();
    assert_eq!((out.summary.census.opportunities,out.summary.census.all_masked),(1,1));
    assert!(out.summary.census.pairs.iter().all(|p|p.counts.both_idle==1));
}
#[test]
fn proof_of_tie_and_duplicate_opportunity_rejection() {
    let mut s=init(&[part(0,1,10),part(1,1,10)],&script());
    let d=&batch(&mut s,0,&[])[0].decision;
    let mut c=Census::new(Arm::PR);
    c.observe(d).unwrap();
    assert_eq!(c.pairs[0].counts.ties,1);
    assert_eq!(c.pairs[0].counts.different,0);
    assert!(c.observe(d).is_err());
    let mut missing=d.clone();
    missing.evaluations.pop();
    assert!(Census::new(Arm::PR).observe(&missing).is_err());
}
#[test]
fn every_simulator_row_labelled_all_keys_retired_permits_balanced() {
    let p=plan(&[part(0,-1,10),part(1,0,40),part(2,1,100),part(3,2,100)]);
    let out=simulate(&p,&script()).unwrap();
    let mut retired=BTreeSet::new();
    let mut granted=BTreeSet::new();
    let mut returned=BTreeSet::new();
    for (n,row) in lines(&out.log).enumerate() {
        assert_eq!(row["row"],n);
        assert_eq!(row["mode"],"verification");
        assert_eq!(row["label"],LABEL);
        assert_eq!(row["service"],"synthetic_timer");
        assert_eq!(row["network_result"],false);
        assert_eq!(row["score_eligible"],false);
        let payload=&row["payload"];
        if row["kind"]=="batch" {
            for action in payload["transition"]["actions"].as_array().unwrap() {
                if let Some(k)=action["Retire"][0].as_u64() {assert!(retired.insert(k));}
                if let Some(k)=action["CreditReturn"][0]["serial"].as_u64() {assert!(returned.insert(k));}
            }
        } else if row["kind"]=="decision" {
            for a in payload["arms"].as_array().unwrap() {
                if let Some(k)=a["permit"]["serial"].as_u64() {
                    assert_eq!(a["role"],"driver");
                    assert!(granted.insert(k));
                }
            }
        }
    }
    assert_eq!(retired,BTreeSet::from([0,1,2,3]));
    assert_eq!(granted,returned);
    assert_eq!(out.summary.outstanding,0);
    assert_eq!(out.summary.balance,script().profile.pools);
}
#[test]
fn replay_rejects_chosen_shadow_missing_line_truncation_and_wrong_summary() {
    let out=simulate(&small(),&script()).unwrap();
    let text=std::str::from_utf8(&out.log).unwrap();
    assert_eq!(replay(&out.log).unwrap(),out.summary);
    for (from,to) in [(r#""chosen":1"#,r#""chosen":0"#),
                      (r#""role":"shadow","chosen":0"#,r#""role":"shadow","chosen":null"#),
                      (r#""denominator":2"#,r#""denominator":3"#)] {
        assert!(text.contains(from));
        assert!(replay(text.replacen(from,to,1).as_bytes()).is_err());
    }
    let missing=text.lines().enumerate().filter(|(n,_)|*n!=2)
        .map(|(_,l)|l).collect::<Vec<_>>().join("\n")+"\n";
    assert!(replay(missing.as_bytes()).is_err());
    assert!(replay(&out.log[..out.log.len()-1]).is_err());
}
#[test]
fn event_journal_replays_from_inputs_without_timer_or_service_file() {
    let cfg=script();
    let h=Header {context:cfg.context.clone(),driver:cfg.driver,profile:profile_for(&cfg,&small()),plan:small(),script:None};
    let mut j=Journal::new(&h).unwrap();
    let (_,a)=j.batch(&Input{now_us:0,trigger:"release".into(),events:vec![]}).unwrap();
    let k=a[0].token;
    assert!(j.state().drain().is_err());
    j.batch(&Input{now_us:1,trigger:"close".into(),
        events:vec![Event::Open(k),Event::Finish(k,Terminal::OpenError),Event::Shutdown]}).unwrap();
    let out=j.complete(None).unwrap();
    assert_eq!(replay(&out.log).unwrap(),out.summary);
}
#[test]
fn poisoned_report_columns_leave_driver_history_identical() {
    for arm in [Arm::PR,Arm::B2,Arm::GS] {
        let history=|poison:bool| {
            let mut cfg=script();
            cfg.driver=arm;
            let mut r=report(1,0,if poison {u32::MAX}else{0});
            if poison && arm!=Arm::GS {for lane in &mut r.lanes {lane.z=250;}}
            cfg.stimuli.push(Stimulus{ms:0,events:vec![Event::Report(r)]});
            let out=simulate(&small(),&cfg).unwrap();
            lines(&out.log).filter(|r|r["kind"]=="decision")
                .map(|r|r["payload"]["step"]["decision"]["recommended"].clone()).collect::<Vec<_>>()
        };
        let clean=history(false);
        assert!(clean.iter().any(|v|!v.is_null()));
        assert_eq!(history(true),clean);
    }
}
#[test]
fn zero_service_burst_changing_rate_and_same_time_completions() {
    let mut cfg=script();
    cfg.end_ms=3;
    cfg.calendar[0].bytes_per_100ms=0;
    let out=simulate(&small(),&cfg).unwrap();
    assert_eq!(out.summary.timer.unwrap().debited,0);
    cfg.calendar.push(Change{ms:2,bytes_per_100ms:25000});
    let out=simulate(&small(),&cfg).unwrap();
    // One burst of 250 B in slot 2. Two 100 B objects, 50 B burned.
    let t=out.summary.timer.unwrap();
    assert_eq!((t.grants,t.debited,t.idle),(250,200,50));
    let returns:Vec<_>=lines(&out.log).filter(|r|r["kind"]=="debit")
        .map(|r|r["payload"]["virtual_return_us"].as_u64().unwrap()).collect();
    assert_eq!(returns,[2000,2000]);
}
#[test]
fn cumulative_fraction_no_idle_credit_or_concurrent_capacity_multiplication() {
    let mut cfg=script();
    cfg.end_ms=3;
    cfg.profile.pools[2]=pool(2000,2);
    cfg.calendar[0].bytes_per_100ms=150;
    let busy=simulate(&small(),&cfg).unwrap().summary.timer.unwrap();
    // floor(3*1.5)=4 bytes total across two concurrent reservations.
    assert_eq!(busy.debited,4);
    let late=simulate(&plan(&[at(part(0,1,100),1000)]),&cfg).unwrap().summary.timer.unwrap();
    assert_eq!((late.debited,late.idle,late.discarded_hundredths),(3,1,50));
    cfg.end_ms=2;
    let shorter=simulate(&plan(&[at(part(0,1,100),1000)]),&cfg).unwrap().summary.timer.unwrap();
    assert_eq!(shorter.debited,1);
}
#[test]
fn timer_first_callback_first_duplicate_cancellation_and_empty_drain() {
    let mut cfg=script();
    let k=PermitId{generation:1,membership:7,id:1,serial:1};
    let late=Stimulus{ms:1,events:vec![Event::Finish(k,Terminal::Reset)]};
    cfg.stimuli=vec![late.clone()];
    assert!(simulate(&small(),&cfg).is_err()); // timer already returned at t=0
    cfg.calendar[0].bytes_per_100ms=5000;
    let early=simulate(&small(),&cfg).unwrap(); // fail after 50 B, no second return
    assert_eq!(early.summary.timer.unwrap().returns,2);
    cfg.stimuli.push(late);
    assert!(simulate(&small(),&cfg).is_err());
    // A bare ID cannot cancel committed work. A keyed request is confirmed by
    // the emulated writer with its own terminal and the 50 B prefix it wrote.
    cfg.stimuli=vec![Stimulus{ms:1,events:vec![Event::Cancel(1)]}];
    assert!(simulate(&small(),&cfg).is_err());
    cfg.stimuli=vec![Stimulus{ms:1,events:vec![Event::CancelPermit(k)]}];
    let cancelled=simulate(&small(),&cfg).unwrap();
    assert_eq!(cancelled.summary.outstanding,0);
    let text=String::from_utf8(cancelled.log).unwrap();
    assert!(text.contains(r#"{"StopRequested":[{"generation":1,"membership":7,"id":1,"serial":1},"Cancel"]}"#));
    assert!(text.contains(r#"{"Completion":[{"generation":1,"membership":7,"id":1,"serial":1},"TaskDrop",50]}"#));
    let empty=simulate(&plan(&[]),&script()).unwrap();
    assert_eq!((empty.summary.decisions,empty.summary.outstanding),(0,0));
}
#[test]
fn no_silent_missing_or_unreleased_key_and_permutation_invariant_decisions() {
    let cfg=script();
    let p=small();
    let mut reversed=p.clone();
    reversed.objects.reverse();
    let a=simulate(&p,&cfg).unwrap();
    let b=simulate(&reversed,&cfg).unwrap();
    let rows=|log:&[u8]|lines(log).filter(|r|r["kind"]=="decision")
        .map(|r|r["payload"].clone()).collect::<Vec<_>>();
    assert_eq!(rows(&a.log),rows(&b.log));
    assert_eq!(a.summary.census,b.summary.census);
    assert_eq!(replay(&b.log).unwrap(),b.summary);
    let mut missing=cfg;
    missing.stimuli.push(Stimulus{ms:1,events:vec![Event::Ready(99)]});
    assert!(simulate(&p,&missing).is_err());
}
#[test]
fn closed_mandatory_interval_counts_both_endpoints() {
    let mut cfg=script();
    cfg.calendar[0].bytes_per_100ms=500;
    // First tick completes at t=1000. Two consecutive 10-byte releases at
    // 0 and 1000 demand 20 bytes in the closed interval despite reuse.
    let p=plan(&[part(0,-1,10),at(part(1,-1,10),1000)]);
    let out=simulate(&p,&cfg).unwrap();
    let c=&out.summary.diagnostics.mandatory[0];
    assert_eq!((c.closed_interval_bytes,c.closed_interval_objects),(20,2));
    assert!(!c.covered);
    assert_eq!(out.summary.timer.unwrap().positive_debits,4);
}
#[test]
fn denied_reads_have_no_side_effect_and_leave_a_replayable_audit() {
    let mut cfg=script();
    cfg.stimuli.push(Stimulus{ms:0,events:vec![
        Event::Report(report(1,0,0)),Event::CheckAccess(Arm::B2,Field::RawRates),
        Event::CheckAccess(Arm::GS,Field::RawCutoffs),Event::CheckAccess(Arm::GI,Field::Grant),
        Event::CheckAccess(Arm::PR,Field::MatchedCount),Event::CheckAccess(Arm::GI,Field::MatchedCount)]});
    let out=simulate(&small(),&cfg).unwrap();
    let row=lines(&out.log).find(|r|r["kind"]=="decision").unwrap();
    assert_eq!(row["payload"]["denied_reads"].as_array().unwrap().len(),4);
    assert_eq!(out.summary,replay(&out.log).unwrap());
    cfg.stimuli[0].events.truncate(1);
    assert_eq!(simulate(&small(),&cfg).unwrap().summary.census,out.summary.census);
}
#[test]
fn rationally_equivalent_observation_does_not_create_opportunity() {
    let mut cfg=script();
    cfg.profile.initial=rates(0,1,1);
    let same=Rate {num:4,den:4};
    cfg.stimuli.push(Stimulus{ms:1,events:vec![Event::Rates(Rates{sample_us:1000,p0:same,fast:same})]});
    assert_eq!(simulate(&small(),&cfg).unwrap().summary.census.opportunities,1);
}

#[test]
fn injected_reverse_over_three_eligible_parts_finds_three_inversions() {
    let p=plan(&[part(0,1,100),part(1,1,100),part(2,1,100)]);
    let out=simulate(&p,&script()).unwrap();
    let row=lines(&out.log).find(|r|r["kind"]=="decision").unwrap();
    let d:Decision=serde_json::from_value(row["payload"]["step"]["decision"].clone()).unwrap();
    let left=&d.evaluations[0].choice;
    let mut right=left.clone();
    right.order.reverse();
    right.chosen=right.order.first().copied();
    let mut c=Counts::default();
    c.add(&d,3,left,&right).unwrap();
    assert_eq!((c.different_nonnull,c.rank_flips,c.inverted_pairs),(1,1,3));
}
