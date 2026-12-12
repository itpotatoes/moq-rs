// Stage 2a: the read-only wake listing used to log missed boundaries agrees
// with next_wake and changes nothing.
mod common;
use common::*;
use mv_chooser::*;
use Event::*;

#[test]
fn wakes_until_lists_the_same_boundaries_next_wake_visits_and_is_side_effect_free() {
    // Same scenario as m1_gate_flip: opening flips at 1, 25001, 95001, scalar at 125001.
    let mut cfg=script();
    cfg.driver=Arm::GI;
    let mut s=init(&[part(1,1,1000)],&cfg);
    batch(&mut s,0,&[Report(report(1,0,0))]);
    let before=format!("{s:?}");
    let listed=s.wakes_until(200000).unwrap();
    assert_eq!(format!("{s:?}"),before);
    assert_eq!(listed.first().copied(),s.next_wake());
    assert_eq!(listed,[1,25001,95001,125001]);
    assert_eq!(s.wakes_until(250001).unwrap(),[1,25001,95001,125001,250001]);
    assert_eq!(s.wakes_until(25000).unwrap(),[1]);
    assert!(s.wakes_until(0).unwrap().is_empty());
}
