// Review M4: registration values are required inputs; shadow arms cannot drive.
mod common;
use common::*;
use mv_chooser::*;

const OLD_PROFILE: &str = r#"{"pools":[{"bytes":4200,"objects":20,"streams":20},{"bytes":96000,"objects":8,"streams":8},{"bytes":60000,"objects":1,"streams":1}],"control":{"bytes":512,"objects":8,"streams":8},"expiry_us":250000,"opening8":[800000,2000000,400000],"initial":{"sample_us":0,"p0":{"num":210000,"den":1},"fast":{"num":250000,"den":1}},"p0_source":"synthetic scalar","fast_source":"synthetic anonymous maximum"}"#;

#[test]
fn m4_profile_without_registration_inputs_does_not_parse() {
    assert!(serde_json::from_str::<Profile>(OLD_PROFILE).is_err());
}
#[test]
fn m4_shadow_only_arms_are_not_drivers() {
    let c=script();
    let p=plan(&[part(0,1,1000)]);
    let profile=profile_for(&c,&p);
    State::new(c.context.clone(),profile.clone(),&p,Arm::PR).unwrap();
    for a in [Arm::N2,Arm::SN] {
        assert!(State::new(c.context.clone(),profile.clone(),&p,a).is_err());
    }
}

#[test]
fn m4_mandatory_lifetime_is_the_registered_input_not_a_constant() {
    let mut c=script();
    let tick=Part{expiry:399999,..part(0,-1,10)};
    let p=plan(&[tick]);
    c.profile=profile_for(&c,&p);
    assert!(State::new(c.context.clone(),c.profile.clone(),&p,Arm::PR).is_err());
    c.profile.mandatory_expiry_us=399999;
    let mut s=State::new(c.context.clone(),c.profile.clone(),&p,Arm::PR).unwrap();
    apply_batch(&mut s,0,&[]).unwrap();
    while s.active() {step(&mut s).unwrap();}
    assert_eq!(s.outstanding(),1);
    c.profile.mandatory_expiry_us=0;
    assert!(State::new(c.context,c.profile,&p,Arm::PR).is_err());
}
#[test]
fn m4_declared_rule_constants_must_match_the_compiled_version() {
    let c=script();
    let p=plan(&[part(0,1,1000)]);
    let base=profile_for(&c,&p);
    State::new(c.context.clone(),base.clone(),&p,Arm::PR).unwrap();
    let mut variants=vec![];
    let mut d=base.clone(); d.declared.forecast_us=25001; variants.push(d);
    let mut d=base.clone(); d.declared.horizon_us=249999; variants.push(d);
    let mut d=base.clone(); d.declared.cutoff_ms=[125,249]; variants.push(d);
    let mut d=base.clone(); d.declared.inequality="X<edge,expire>=r+life".into(); variants.push(d);
    let mut d=base.clone(); d.declared.rules="CutB-v0".into(); variants.push(d);
    let mut d=base.clone(); d.declared.opportunity="any-change".into(); variants.push(d);
    let mut d=base.clone(); d.declared.settlement="local".into(); variants.push(d);
    let mut d=base.clone(); d.declared.rate_samples="last-wins".into(); variants.push(d);
    for d in variants {
        assert!(State::new(c.context.clone(),d,&p,Arm::PR).is_err());
    }
    let mut v=serde_json::to_value(&base).unwrap();
    v["declared"].as_object_mut().unwrap().remove("forecast_us");
    assert!(serde_json::from_value::<Profile>(v).is_err());
}
#[test]
fn m4_driver_population_and_stage2a_single_optional_slot() {
    let c=script();
    let p=plan(&[part(0,1,1000)]);
    let base=profile_for(&c,&p);
    for drivers in [vec![Arm::PR,Arm::N2],vec![Arm::PR,Arm::PR],vec![]] {
        let d=Profile{drivers,..base.clone()};
        assert!(State::new(c.context.clone(),d,&p,Arm::PR).is_err());
    }
    let only_gi=Profile{drivers:vec![Arm::GI],..base.clone()};
    assert!(State::new(c.context.clone(),only_gi.clone(),&p,Arm::PR).is_err());
    State::new(c.context.clone(),only_gi,&p,Arm::GI).unwrap();
    let f:sim::Script=serde_json::from_str(include_str!("../fixtures/EMULATION ONLY.json")).unwrap();
    validate_stage2a(&f.profile,Arm::GI).unwrap();
    assert!(validate_stage2a(&f.profile,Arm::SN).is_err());
    let mut two=f.profile.clone();
    two.pools[2].objects=2;
    assert!(validate_stage2a(&two,Arm::GI).is_err());
}
