use skew_moq::e2e_tile::{contract::{ControlRecord, Phase, CONTROL_VERSION}, wire::*};

#[test]
fn receiver_incarnation_survives_local_failure_gap() {
    let mut registry = IncarnationRegistry::default();
    let track: skew_moq::e2e_tile::contract::Track = "t3-v8".parse().unwrap();
    for incarnation in [1, 3, 9] {
        let params = SubscriptionBinding::encode("s", incarnation).unwrap();
        assert_eq!(registry.observe(track.clone(), &params, "s").unwrap(), incarnation);
        assert!(registry.observe(track.clone(), &params, "s").is_err());
    }
    assert!(registry.observe(track.clone(), &SubscriptionBinding::encode("wrong", 10).unwrap(), "s").is_err());
    assert!(registry.observe(track.clone(), &Default::default(), "s").is_err());
    assert!(SubscriptionBinding::encode("s", 0).is_err());
    for raw in [r#"{"version":"bad","session":"s","incarnation":10}"#,
        r#"{"version":"e2e-sub-1","session":"s","incarnation":10,"extra":0}"#,
        r#"{"version":"e2e-sub-1","session":"s","incarnation":0}"#] {
        let mut params = moq_transport::coding::KeyValuePairs::default();
        params.set_bytesvalue(SUBSCRIPTION_PARAMETER, raw.as_bytes().to_vec());
        assert!(registry.observe(track.clone(), &params, "s").is_err());
    }
    assert_eq!(registry.observe(track, &SubscriptionBinding::encode("s", 10).unwrap(), "s").unwrap(), 10);
}

#[test]
fn control_round_trip_preserves_header_and_reserved_slot_domains() {
    let record = ControlRecord { version: CONTROL_VERSION.into(), session: "s".into(), request: 4,
        incarnation: 3, track: "haptic".parse().unwrap(), first_frame: 270, phase: Phase::Run };
    for phase in [Phase::Warmup, Phase::Run] {
        let bytes = encode_control(&record, phase, 5, 123456).unwrap();
        let (h, p, i, r) = decode_control(&bytes).unwrap();
        assert_eq!((h.version,h.track_id,h.tier,h.pts_us,h.event_id,h.gen_ts_us), (1,2,0,0,0,123456));
        assert_eq!((p,i,r), (phase,5,record.clone()));
        assert_eq!(bytes.len(), 32 + record.encode().unwrap().len());
        for offset in [0, 1, 2, 8, 16, 28] {
            let mut bad = bytes.clone(); bad[offset] ^= 1;
            assert!(decode_control(&bad).is_err(), "offset {offset}");
        }
    }
}

#[test]
fn registered_tiers_and_all_anchor_headers_are_unchanged() {
    for (name, expected) in [("base",4),("w-v7",3),("w-v8",2),("t15-v7",3),("t0-v8",2),("haptic",0)] {
        let track = name.parse().unwrap();
        assert_eq!(tier(&track), expected);
        let bytes = encode_media(&track, Phase::Warmup, 4, 900, &[1,2,3]).unwrap();
        let (h,phase,index,payload) = decode_media(&track, &bytes).unwrap();
        assert_eq!((h.tier,phase,index,payload), (expected,Phase::Warmup,4,&[1,2,3][..]));
        assert_eq!(&bytes[..4], &[1, if name == "haptic" {1} else {0}, expected as u8, 0]);
    }
    for i in 0..1200 {
        let pc = encode_media(&"base".parse().unwrap(), Phase::Run, i, 0, &[]).unwrap();
        let hp = encode_media(&"haptic".parse().unwrap(), Phase::Run, 3*i, 0, &[]).unwrap();
        assert_eq!(&pc[8..20], &hp[8..20]);
    }
}
