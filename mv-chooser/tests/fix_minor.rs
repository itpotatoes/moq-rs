// Review m1-m3: censored waits, one denial record per request, purge and
// installation before exposure.
mod common;
use common::*;
use mv_chooser::{audit::*,sim::*,*};
use Event::*;

#[test]
fn minor1_expired_wait_is_reported_as_censored() {
    let cfg=script();
    let p=plan(&[part(0,-1,10),part(1,-1,10),part(2,1,100)]);
    let h=Header{context:cfg.context.clone(),profile:profile_for(&cfg,&p),plan:p,driver:Arm::PR,script:None};
    let mut j=Journal::new(&h).unwrap();
    let (_,a)=j.batch(&Input{now_us:0,trigger:"release".into(),events:vec![]}).unwrap();
    j.batch(&Input{now_us:250001,trigger:"expiry".into(),events:vec![]}).unwrap();
    j.batch(&Input{now_us:260001,trigger:"stop".into(),events:vec![Finish(a[0].token,Terminal::Reset),Shutdown]}).unwrap();
    let out=j.complete(None).unwrap();
    let v=serde_json::to_value(&out.summary).unwrap();
    assert_eq!(v["diagnostics"]["censored_wait_us"][2],250001);
    assert_eq!(v["diagnostics"]["censored"][2],1);
}
#[test]
fn minor2_each_denied_read_is_projected_once() {
    let mut cfg=script();
    cfg.stimuli=vec![Stimulus{ms:0,events:vec![
        Report(report(1,0,16000)),CheckAccess(Arm::PR,Field::RawRates),
        CheckAccess(Arm::B2,Field::RawCutoffs),CheckAccess(Arm::GS,Field::RawRates),
        CheckAccess(Arm::GI,Field::Fast),CheckAccess(Arm::GI,Field::MatchedCount)]}];
    let p=plan(&[part(1,1,100)]);
    cfg.profile=profile_for(&cfg,&p);
    let data=run(&p,&cfg).unwrap();
    let rows:Vec<serde_json::Value>=std::str::from_utf8(&data.log).unwrap().lines()
        .map(|l|serde_json::from_str(l).unwrap()).collect();
    let denials=rows.iter().filter(|r|r["kind"]=="batch")
        .flat_map(|r|r["payload"]["transition"]["actions"].as_array().unwrap())
        .filter(|x|x.get("DeniedRead").is_some()).count();
    let projected:usize=rows.iter().filter(|r|r["kind"]=="decision")
        .map(|r|r["payload"]["denied_reads"].as_array().unwrap().len()).sum();
    assert_eq!((denials,projected),(4,4));
}
#[test]
fn minor3_purge_and_installation_precede_release() {
    let mut c=script();
    c.driver=Arm::GI;
    let mut s=init(&[part(1,1,15),at(part(2,1,15),250001)],&c);
    batch(&mut s,0,&[Report(report(5,0,0))]);
    let b=apply_batch(&mut s,250001,&[Report(report(6,250001,16000)),Report(report(4,0,0))]).unwrap();
    let at=|x:&Action|b.actions.iter().position(|a|a==x).unwrap();
    assert!(at(&Action::Retire(1,End::Expired))<at(&Action::Release(2)));
    assert!(at(&Action::InstallReport(6))<at(&Action::Release(2)));
}
#[test]
fn minor3_part_released_after_a_missed_wake_is_purged_before_any_probe() {
    let mut s=init(&[part(0,1,10)],&script());
    let b=apply_batch(&mut s,250001,&[]).unwrap();
    assert_eq!(b.actions,[Action::Release(0),Action::Enqueue(0),Action::Retire(0,End::Expired)]);
    assert!(!b.changed && !s.active());
    s.drain().unwrap();
}
