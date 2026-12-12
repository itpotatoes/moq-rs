mod common;
use common::*;
use mv_chooser::*;
use Arm::*;

#[test]
fn newest_first_not_fifo_and_ties_follow_i_layer_part() {
    // Both score 2*30/(100*1000), so frame 1 precedes 0. Oldest-first flips this.
    let mut p = vec![part(0,1,1000),part(1,1,1000)];
    let s = Signals {snapshot:Some((&[16000;3],&[125,150,220])),..signals(2000,2000)};
    for arm in ARMS {assert_eq!(eval(arm,0,&p,s).choice.order,[1,0]);}
    p.push(Part{i:1,q:1,..part(2,1,1000)});
    p.push(Part{i:1,n:60,..part(3,2,1000)});
    let e=eval(B2,0,&p,s);
    assert_eq!(e.choice.order,[1,2,3,0]);
    assert!(e.choice.tied);
}

#[test]
fn same_frame_corelease_density_gains_and_ordinary() {
    let a=part(0,1,1000);
    let b=Part{i:0,n:50,..part(1,2,1000)};
    let s=Signals{snapshot:Some((&[16000;3],&[125;3])),..signals(2000,2000)};
    // 2*30 > 50 for B2. 3*30 < 3*50 for GI. Ordinary uses layer 1.
    for (arm,id) in [(PR,0),(B2,0),(GS,1),(GI,1),(N2,0),(SN,1)] {
        assert_eq!(eval(arm,0,&[b,a],s).choice.chosen,Some(id));
    }
}
#[test]
fn partial_y_changes_rank_but_keeps_full_private_leg() {
    let a=part(0,1,1000);
    let mut b=part(1,2,1000);
    let s=signals(2000,2000);
    // Full scores are 60/100000 and 30/100000. With y=100 the latter becomes 30/10000.
    assert_eq!(eval(B2,0,&[a,b],s).choice.chosen,Some(0));
    b.y=100;
    let e=eval(B2,0,&[a,b],s);
    assert_eq!(e.choice.chosen,Some(1));
    // X=25000+5000+50000=80000 exactly. The private leg is not 5000.
    let pred=e.candidates[1].scalar.as_ref().unwrap();
    assert_eq!(pred.legs_us,Duration::Fraction{num:55000*4000000,den:4000000});
}
#[test]
fn live_max_and_propagation_flip_and_zero_n_recovers() {
    let a=part(0,1,1000);
    // X=25000+100000+100000=225000: S passes, N=0 even at 220 ms.
    // Lowering fast to 500 changes X to 325000: S fails.
    for arm in [PR,B2,GS,GI,SN,N2] {
        assert_eq!(eval(arm,0,&[a],signals(1000,1000)).choice.chosen,Some(0));
        assert_eq!(eval(arm,0,&[a],signals(1000,500)).choice.chosen,None);
    }
    let s=Signals{snapshot:Some((&[8000;3],&[125,150,220])),..signals(1000,1000)};
    assert_eq!(eval(GI,0,&[a],s).candidates[0].matched,Some(0));
    assert_eq!(eval(GI,0,&[a],s).choice.chosen,None);
    assert_eq!(eval(SN,0,&[a],s).choice.chosen,Some(0));
    let faster=Signals{snapshot:Some((&[16000;3],&[125,150,220])),..s};
    // X=175000, only the 220 lane counts. GI has no extra S veto.
    let e=eval(GI,0,&[a],Signals{fast:Rate::integer(0),..faster});
    assert_eq!((e.candidates[0].matched,e.choice.chosen),(Some(1),Some(0)));
}
#[test]
fn exact_cutoff_minus_equal_plus_one_and_submicrosecond() {
    let a=part(0,1,1000);
    let s=Signals{snapshot:Some((&[16000;3],&[125,150,220])),..signals(2000,2000)};
    // X=125000 at t=0, inclusive. At t=25000, X=150000.
    for (t,n) in [(0,3),(1,2),(24999,2),(25000,2),(25001,1),(95000,1),(95001,0)] {
        assert_eq!(eval(GI,t,&[a],s).candidates[0].matched,Some(n));
    }
    // p0=1999.999 B/100ms adds about .025 us past 125 ms.
    let slow=Signals{p0:Rate{num:1999999,den:1000},..s};
    assert_eq!(eval(GI,0,&[a],slow).candidates[0].matched,Some(2));
    for (t,ok) in [(124999,true),(125000,true),(125001,false)] {
        assert_eq!(eval(PR,t,&[a],s).choice.chosen.is_some(),ok);
    }
}
#[test]
fn zero_leg_conventions_and_finished_y_rejection() {
    assert_eq!(transfer(0,Rate::integer(0)).unwrap(),Duration::Fraction{num:0,den:1});
    assert_eq!(transfer(1,Rate::integer(0)).unwrap(),Duration::Infinite);
    let a=part(0,1,1000);
    for s in [signals(0,2000),signals(2000,0)] {
        assert_eq!(eval(PR,0,&[a],s).choice.chosen,None);
    }
    assert!(evaluate(PR,0,&[Part{y:0,..a}],1000,signals(1,1)).is_err());
    assert!(evaluate(B2,0,&[Part{layer:3,..a}],1000,signals(1,1)).is_err());
    assert!(serde_json::from_str::<Lane>(r#"{"slot":0,"z":125,"rate8":4294967296}"#).is_err());
}
#[test]
fn matched_lane_permutation_duplicate_values_and_unequal_priors() {
    let a=part(0,1,1000);
    // At t=0 X is 125, 175, infinity ms. Two fast lanes count iff
    // the 175 ms prediction is matched with 220, not 150.
    let s=Signals {opening8:&[16000,8000,0],
        snapshot:Some((&[16000,16000,0],&[125,150,220])),..signals(2000,1)};
    assert_eq!(eval(GS,0,&[a],s).candidates[0].matched,Some(1));
    assert_eq!(eval(GI,0,&[a],s).candidates[0].matched,Some(2));
    let perm=Signals {opening8:&[0,16000,8000],
        snapshot:Some((&[0,16000,16000],&[220,125,150])),..s};
    for arm in [GS,GI,N2,SN] {
        let n=|x|eval(arm,0,&[a],x).candidates[0].matched;
        assert_eq!(n(s),n(perm));
    }
    let mismatched=Signals {snapshot:Some((&[16000,8000,0],&[125,220,150])),..s};
    assert_eq!(eval(GI,0,&[a],mismatched).candidates[0].matched,Some(2));
}
#[test]
fn monotone_n_under_each_single_positive_rate() {
    for lane in 0..3 {
        let mut prev=0;
        for rate in 1..30000 {
            let mut live=[8000,16000,4000];
            live[lane]=rate;
            let s=Signals{snapshot:Some((&live,&[125,150,220])),..signals(2000,0)};
            let n=eval(GI,0,&[part(0,1,1000)],s).candidates[0].matched.unwrap();
            assert!(n>=prev);
            prev=n;
        }
    }
}
#[test]
fn very_close_unequal_fractions_and_transitivity() {
    // (k-1)/k exceeds (k-2)/(k-1) by 1/(k*(k-1)), below binary64 resolution.
    let k=u32::MAX;
    let a=Part{n:k-1,m:k,..part(0,1,1)};
    let b=Part{n:k-2,m:k-1,..part(1,1,1)};
    assert_eq!(eval(B2,0,&[a,b],signals(1,1)).choice.chosen,Some(0));
    let fractions:Vec<_>=(0..20).map(|i|Score{num:u64::MAX-i,den:u64::MAX-i/2}).collect();
    for &x in &fractions {for &y in &fractions {for &z in &fractions {
        if x.compare(y).is_le() && y.compare(z).is_le(){assert!(x.compare(z).is_le())}
    }}}
}
#[test]
fn overflow_bounds_and_candidate_iteration_invariance() {
    let max=u32::MAX;
    let a=Part{n:max,m:max,..part(0,1,max)};
    let b=part(1,2,1);
    let c=part(2,1,5);
    let s=Signals{snapshot:Some((&[max;3],&[250;3])),..signals(max,max)};
    for arm in ARMS {
        let e=eval(arm,0,&[a,b,c],s);
        for parts in [[c,b,a],[b,c,a],[a,c,b],[b,a,c],[c,a,b]] {
            assert_eq!(eval(arm,0,&parts,s),e);
        }
    }
    let tiny=Rate{num:max,den:max};
    assert!(eval(B2,0,&[a],Signals{p0:tiny,fast:tiny,..s}).choice.order.is_empty());
    assert!(Part{r:u64::MAX,..a}.check().is_err());
    assert!(evaluate(GI,0,&[a,a],u64::MAX,s).is_err());
}
#[test]
fn no_denied_fields_reach_blind_or_prior_rank() {
    let p=[part(1,1,1000),part(2,2,30)];
    let s=Signals {snapshot:Some((&[16000;3],&[125;3])),..signals(2000,2000)};
    // Malformed columns trap any use by the broker. The picker has no column accessor.
    for arm in [PR,B2] {
        assert_eq!(eval(arm,0,&p,s),eval(arm,0,&p,Signals{
            snapshot:Some((&[],&[0,255])),opening8:&[],..s}));
    }
    assert_eq!(eval(GS,0,&p,s),eval(GS,0,&p,Signals{snapshot:Some((&[],&[125;3])),..s}));
    assert_eq!(eval(GI,0,&p,s),eval(GI,0,&p,Signals{opening8:&[],fast:Rate{num:0,den:0},..s}));
    assert!(evaluate(GI,0,&p,2000,Signals{snapshot:Some((&[],&[125;3])),..s}).is_err());
}
#[test]
fn no_selection_before_ready_after_expiry_or_before_release() {
    let p=part(0,1,1);
    let s=signals(100,100);
    assert_eq!(eval(B2,0,&[Part{ready:false,..p}],s).choice.chosen,None);
    assert_eq!(eval(B2,1,&[Part{expiry:0,..p}],s).choice.chosen,None);
    assert!(evaluate(PR,0,&[at(p,1)],1000,s).is_err());
}
#[test]
fn n2_keeps_density_at_startup_and_sn_keeps_zero_scores() {
    let p=[part(0,1,1000),part(1,2,1000)];
    let s=signals(2000,2000);
    for (arm,id) in [(N2,0),(B2,0),(SN,1),(GS,1),(GI,1)] {
        assert_eq!(eval(arm,0,&p,s).choice.chosen,Some(id));
    }
    let sn=eval(SN,0,&p,Signals{snapshot:Some((&[0;3],&[150;3])),..s});
    assert_eq!(sn.choice.chosen,Some(1));
    assert!(sn.choice.tied);
}

#[test]
fn density_gain_is_specific_to_layer_one_and_common_positive_scaling_preserves_order() {
    let a = part(0,1,100);
    let b = part(1,2,100);
    assert_eq!(density(a,4).unwrap().num,120);
    assert_eq!(density(b,4).unwrap().num,30);
    assert!(density(b,0).is_err());
    let p = [a,b];
    let s = Signals{snapshot:Some((&[16000],&[150])),..signals(2000,2000)};
    let doubled = Signals{snapshot:Some((&[16000,16000],&[150,150])),..s};
    assert_eq!(eval(GI,0,&p,s).choice,eval(GI,0,&p,doubled).choice);
}
