// Review M3: a plan that differs from the frozen ledger cannot be used.
use mv_chooser::{sim::Script,*};
use std::sync::OnceLock;

const ROOT: &str = "/home/yjlee/Skew_offsync/work_20261201";
fn ladder() -> &'static content::Ladder {
    static METADATA: OnceLock<content::Ladder> = OnceLock::new();
    METADATA.get_or_init(|| {
        let read = |path:&str|std::fs::read(format!("{ROOT}/{path}")).unwrap();
        content::Ladder::validate(&read("w_density_ladder/ladder_objects.csv"),
            &read("w_density_layers_pack/objects.csv"),&read("w_density_ladder/manifest.json")).unwrap()
    })
}
fn fixture() -> Script { serde_json::from_str(include_str!("../fixtures/EMULATION ONLY.json")).unwrap() }

#[test]
fn m3_dropped_altered_swapped_or_duplicated_ledger_entries_are_rejected() {
    let canonical=ladder().plan(2,0,120,250000,400000).unwrap();
    assert_eq!(sha256(&json_bytes(&canonical).unwrap()),
               "55801736e5b297b0e6569ccdc6ec92b90c5050401ebe09262a842ca73e0d61b7");
    let f=fixture();
    State::new(f.context.clone(),f.profile.clone(),&canonical,Arm::PR).unwrap();
    let mut dropped=canonical.clone();
    dropped.objects.remove(360);
    dropped.objects[360].event=777;
    dropped.objects[360].part.w=1;
    dropped.objects[360].part.y=1;
    let mut swapped=canonical.clone();
    swapped.objects.swap(400,401);
    let mut duplicated=canonical.clone();
    duplicated.objects.push(canonical.objects[500].clone());
    for bad in [dropped,swapped,duplicated] {
        assert!(State::new(f.context.clone(),f.profile.clone(),&bad,Arm::PR).is_err());
    }
}

#[test]
fn m3_ledger_regeneration_rejects_every_mutation_and_a_wrong_pin() {
    const PIN: &str = "55801736e5b297b0e6569ccdc6ec92b90c5050401ebe09262a842ca73e0d61b7";
    let canonical=ladder().plan(2,0,120,250000,400000).unwrap();
    ladder().verify(&canonical,400000,PIN).unwrap();
    assert!(ladder().verify(&canonical,399999,PIN).is_err());
    assert!(ladder().verify(&canonical,400000,&PIN.replace('5',"6")).is_err());
    let mut variants=vec![];
    let mut x=canonical.clone(); x.objects.remove(360); variants.push(x);
    let mut x=canonical.clone(); x.objects[361].event=777; variants.push(x);
    let mut x=canonical.clone(); x.objects[361].part.w=1; x.objects[361].part.y=1; variants.push(x);
    let mut x=canonical.clone(); x.objects.swap(0,1); variants.push(x);
    let mut x=canonical.clone(); x.objects.push(canonical.objects[0].clone()); variants.push(x);
    let mut x=canonical.clone(); x.objects[400].release_us+=1000; variants.push(x);
    let mut x=canonical.clone(); x.objects[400].part.n+=1; variants.push(x);
    for v in &variants {
        let e=ladder().verify(v,400000,PIN).unwrap_err();
        assert!(e.contains("frozen ledger"),"{e}");
    }
}
#[test]
fn m3_registered_schema_needs_its_pins_and_unknown_schemas_are_rejected() {
    let f=fixture();
    let canonical=ladder().plan(2,0,120,250000,400000).unwrap();
    for (schema,pin) in [("mv-plan-1",String::new()),("other",canonical.ladder_sha256.clone())] {
        let p=Plan{schema:schema.into(),ladder_sha256:pin,..canonical.clone()};
        let profile=Profile{plan_sha256:sha256(&json_bytes(&p).unwrap()),..f.profile.clone()};
        assert!(State::new(f.context.clone(),profile,&p,Arm::PR).is_err());
    }
}
#[test]
fn m3_cli_verify_plan_accepts_canonical_and_rejects_dropped_entry() {
    let dir=std::env::temp_dir().join(format!("m3cli-{}",std::process::id()));
    std::fs::create_dir_all(&dir).unwrap();
    let canonical=ladder().plan(2,0,120,250000,400000).unwrap();
    let mut dropped=canonical.clone();
    dropped.objects.remove(360);
    let bin=env!("CARGO_BIN_EXE_mv_chooser");
    let mut codes=vec![];
    for (name,p) in [("good.json",&canonical),("dropped.json",&dropped)] {
        let path=dir.join(name);
        std::fs::write(&path,json_bytes(p).unwrap()).unwrap();
        let st=std::process::Command::new(bin).args(["verify-plan",ROOT,path.to_str().unwrap(),"400000",
            "55801736e5b297b0e6569ccdc6ec92b90c5050401ebe09262a842ca73e0d61b7"]).output().unwrap();
        codes.push(st.status.code());
        std::fs::remove_file(&path).unwrap();
    }
    std::fs::remove_dir(&dir).unwrap();
    assert_eq!(codes,[Some(0),Some(1)]);
}
