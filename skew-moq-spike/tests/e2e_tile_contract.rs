use skew_moq::e2e_tile::{contract::*, pose::*};

#[path = "e2e_tile_catalogue_fixture.rs"]
mod fixture;

fn npy(header: &str, version: u8) -> Vec<u8> {
    let prefix = if version == 1 { 10 } else { 12 };
    let mut h = header.to_owned();
    while (prefix + h.len() + 1) % 64 != 0 { h.push(' '); }
    h.push('\n');
    let mut bytes = b"\x93NUMPY".to_vec();
    bytes.extend([version, 0]);
    if version == 1 { bytes.extend((h.len() as u16).to_le_bytes()); }
    else { bytes.extend((h.len() as u32).to_le_bytes()); }
    bytes.extend(h.bytes());
    for i in 0..POSE_SAMPLES { bytes.extend((i as f64 * -0.25).to_le_bytes()); }
    bytes
}
const HEADER: &str = "{'descr': '<f8', 'fortran_order': False, 'shape': (1401,), }";

#[test]
fn inherited_header_and_exact_anchor_timebase_unchanged() {
    let bytes = skew_moq::pack_header(0x11,0x3322,0x77665544,0xffeeddccbbaa9988,0x44332211,0xccbbaa9988776655,0x10203040);
    assert_eq!(bytes,[1,17,34,51,68,85,102,119,136,153,170,187,204,221,238,255,17,34,51,68,85,102,119,136,153,170,187,204,64,48,32,16]);
    for i in 0..1200 {
        assert_eq!(skew_moq::timestamp_us(i,30),skew_moq::timestamp_us(3*i,90));
    }
}

#[test]
fn pose_every_exact_boundary_and_hold() {
    let t0 = 1_000_000;
    for version in [1,2,3] {
        let pose = PoseSchedule::from_npy(&npy(HEADER, version), t0).unwrap();
        assert_eq!(pose.len(), 1401);
        assert_eq!(pose.azimuth_at(0).slot, 0);
        for s in 0..1401usize {
            let time = t0 + s as u64 * 1_000_000 / 30;
            let held = pose.azimuth_at(time);
            assert_eq!(held.slot, s);
            assert_eq!(held.azimuth_deg, s as f64 * -0.25);
            if s > 0 { assert_eq!(pose.azimuth_at(time - 1).slot, s - 1); }
            assert_eq!(pose.azimuth_at(time + 1).slot, s);
        }
        assert_eq!(pose.azimuth_at(u64::MAX).slot, 1400);
        assert!(valid_sha256(pose.sha256()));
    }
}

#[test]
fn pose_rejects_malformed_formats_without_values_in_errors() {
    for h in [HEADER.replace("<f8", ">f8"), HEADER.replace("<f8", "=f8"), HEADER.replace("<f8", "<f4"),
        HEADER.replace("False", "True"), HEADER.replace("1401", "1400"), HEADER.replace("(1401,)", "(1,1401)"),
        HEADER.replace("(1401,)", "(1401)"), HEADER.replace("shape", "descr"), HEADER.replace("shape", "unknown"),
        format!("{HEADER} execute()"), HEADER.replace("False", "Falsehood")] {
        assert!(PoseSchedule::from_npy(&npy(&h,1), 0).is_err());
    }
    let valid = npy(HEADER,1);
    for cut in [0,5,9,20,valid.len()-1] { assert!(PoseSchedule::from_npy(&valid[..cut],0).is_err()); }
    let mut extra = valid.clone(); extra.push(0);
    assert!(PoseSchedule::from_npy(&extra,0).is_err());
    for value in [f64::NAN, f64::INFINITY, f64::NEG_INFINITY] {
        let mut bytes = valid.clone(); let end = bytes.len();
        bytes[end-8..].copy_from_slice(&value.to_le_bytes());
        assert!(PoseSchedule::from_npy(&bytes,0).is_err());
    }
    for (index, value) in [(0,0), (6,4), (7,1), (8,255), (9,255), (127,0)] {
        let mut bytes = valid.clone(); bytes[index] = value;
        assert!(PoseSchedule::from_npy(&bytes,0).is_err());
    }
    let reordered = "{\"shape\": (1401,), \"fortran_order\": False, \"descr\": \"<f8\"}";
    assert!(PoseSchedule::from_npy(&npy(reordered,2), 0).is_ok());
}

#[test]
fn track_names_actions_precedence_expiry() {
    for s in ["haptic", "ctl", "base", "w-v7", "w-v8"] { assert_eq!(s.parse::<Track>().unwrap().to_string(),s); }
    for k in 0..16 { for q in [7,8] { assert!(format!("t{k}-v{q}").parse::<Track>().is_ok()); } }
    for s in ["t16-v8", "t01-v8", "t-1-v7", "w-v6", "w2-v8", "t0-v6", "haptic ", ""] { assert!(s.parse::<Track>().is_err()); }
    assert!(Class::Haptic < Class::Control && Class::Control < Class::Base && Class::Base < Class::Enhancement);
    for c in [Class::Haptic, Class::Control] { assert_eq!(c.absolute_expiry_us(u64::MAX).unwrap(),None); }
    assert_eq!(Class::Base.absolute_expiry_us(7).unwrap(),Some(75_007));
    assert_eq!(Class::Enhancement.absolute_expiry_us(7).unwrap(),Some(60_007));
    assert!(Class::Base.absolute_expiry_us(u64::MAX).is_err());
    assert!(Class::Enhancement.uses_admission()); assert!(!Class::Base.uses_admission());
    assert_eq!(actions(Arm::T), T_ACTIONS); assert_eq!(actions(Arm::W), W_ACTIONS);
    for s in T_ACTIONS {
        let action: Action = s.parse().unwrap();
        let tracks = action.subscribed_tracks(Arm::T,14.95).unwrap();
        assert!(tracks.windows(2).all(|w| w[0] < w[1]));
        assert!(tracks.contains(&"ctl".parse().unwrap()));
        assert_eq!(tracks.len(), if s == "B" { 3 } else { s[4..s.len()-1].parse::<usize>().unwrap()+5 });
    }
    assert_eq!("w-v8".parse::<Action>().unwrap().subscribed_tracks(Arm::W,0.).unwrap().len(),4);
    assert!("w-v8".parse::<Action>().unwrap().subscribed_tracks(Arm::T,0.).is_err());
    assert!("(v7,5)".parse::<Action>().is_err());
    assert!(arc(f64::NAN,4).is_err()); assert!(arc(0.,5).is_err());
}

#[test]
fn control_roundtrip_and_version_guard() {
    let ctl = ControlRecord { version: CONTROL_VERSION.into(), session: "synthetic-session".into(), request: 16,
        incarnation: 2, track: "t15-v8".parse().unwrap(), first_frame: 1199, phase: Phase::Run };
    assert_eq!(ControlRecord::decode(&ctl.encode().unwrap()).unwrap(),ctl);
    let mut unknown = ctl.clone(); unknown.version = "e2e-ctl-2".into();
    assert!(unknown.encode().is_err());
    assert!(ControlRecord::decode(&serde_json::to_vec(&unknown).unwrap()).is_err());
    let mut value = serde_json::to_value(&ctl).unwrap(); value["surprise"] = true.into();
    assert!(ControlRecord::decode(&serde_json::to_vec(&value).unwrap()).is_err());
    value.as_object_mut().unwrap().remove("surprise"); value["request"] = (MAX_REQUEST_ID+1).into();
    assert!(ControlRecord::decode(&serde_json::to_vec(&value).unwrap()).is_err());
}

#[test]
fn synthetic_exporter_catalogue_and_guards() {
    let (cat,hash) = Catalogue::decode(fixture::SYNTHETIC_CATALOGUE.as_bytes()).unwrap();
    assert_eq!(cat.frames.len(),300); assert!(valid_sha256(&hash));
    assert_eq!(cat.payload(0,&"t0-v8".parse().unwrap()).unwrap().bytes,0);
    assert_eq!(cat.payload(299,&"w-v7".parse().unwrap()).unwrap().bytes,56);
    assert!(cat.payload(300,&"base".parse().unwrap()).is_err());
    assert!(cat.payload(0,&"ctl".parse().unwrap()).is_err());
    for (key, value) in [("schema",serde_json::json!("e2e-cat-2")), ("hidden_index",serde_json::json!(17)),
        ("header_bytes",serde_json::json!(0)), ("label_centres_deg",serde_json::json!([0.0]))] {
        let mut v: serde_json::Value = serde_json::from_str(fixture::SYNTHETIC_CATALOGUE).unwrap();
        v[key] = value;
        assert!(Catalogue::decode(&serde_json::to_vec(&v).unwrap()).is_err());
    }
    let mut v: serde_json::Value = serde_json::from_str(fixture::SYNTHETIC_CATALOGUE).unwrap();
    v["frames"][0]["tiles"]["v8"][0]["sha256"] = "bad".into();
    assert!(Catalogue::decode(&serde_json::to_vec(&v).unwrap()).is_err());
}

/// Opt-in read-only acceptance: emits ONLY counts and hashes, never a sample.
#[test]
#[ignore = "explicit real-format check; no dataset required by synthetic suite"]
fn real_pose_format_counts_and_hashes() {
    let root = std::env::var("E2E_POSE_DIR").expect("set E2E_POSE_DIR explicitly");
    for name in ["P1", "P2"] {
        let pose = PoseSchedule::read(std::path::Path::new(&root).join(format!("{name}.npy")),0).unwrap();
        println!("{name}: elements={} sha256={}",pose.len(),pose.sha256());
    }
}

#[test]
#[ignore = "explicit existing-catalogue compatibility check"]
fn real_catalogue_format() {
    let path = std::env::var("E2E_CATALOGUE_PATH").expect("set E2E_CATALOGUE_PATH explicitly");
    let (cat, hash) = Catalogue::read(path).unwrap();
    println!("catalogue: frames={} actions={} sha256={hash}",cat.frames.len(),cat.actions.actions.len());
}
