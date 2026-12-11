//! Publisher-side derivation under every accepted (c, a): the freezing
//! boundary of `run` (`freeze_optional`) and the per-object derivation of
//! `produce_locked` (`derive_object`). In memory only: no socket, no file.
//! The synthetic samples are written by the publisher binary's tests, which
//! drive the binary's own binding function from parsed argv.
use super::*;
use crate::e2e_tile::optional_policy::OptionalBinding;
use moq_transport::session::{PublicationSession, OPTIONAL_EXPIRY_AGES_US_ACCEPTED, OPTIONAL_GATE_BYTES_ACCEPTED};

/// Synthetic phase: t0 = 4,000,000 µs; run frame 10 at 30 fps has the planned
/// reference r = t0 + 10 * 1,000,000 / 30 = 4,333,333 µs.
const T0: u64 = 4_000_000;
fn r_frame_10() -> u64 {
    let timing = PhaseFile { schema: "tile-probe-phase-v1".into(), batch_id: "synthetic".into(), run_id: "synthetic".into(),
        topology: "direct".into(), arm: "T".into(), frames: 1200, created_us: 0, warmup_start_us: T0 - 3_000_000, t0_us: T0 };
    reference(&timing, Phase::Run, 10, false)
}
fn key(track: &str) -> ObjectKey {
    ObjectKey { subscription: SubscriptionKey { track: track.parse().unwrap(), incarnation: 2, request: Some(16) }, phase: Phase::Run, frame: 10 }
}

#[test]
fn every_pair_derives_row_and_metadata_expiry_with_one_function() {
    let r = r_frame_10();
    assert_eq!(r, 4_333_333);
    for c in OPTIONAL_GATE_BYTES_ACCEPTED {
        for a in OPTIONAL_EXPIRY_AGES_US_ACCEPTED {
            let policy = OptionalBinding::from_cli(Some(c), Some(a)).unwrap().policy;
            let session = PublicationSession::default();
            session.bind_optional_policy(policy).unwrap();
            let slot = std::sync::OnceLock::new();
            assert_eq!(freeze_optional(&slot, &session).unwrap(), policy);
            assert!(freeze_optional(&slot, &session).is_err(), "the engine freezes once");
            assert!(session.bind_optional_policy(OptionalPolicy::DEFAULT).is_err(), "no bind after the freeze");
            for (track, expected) in [("haptic", None), ("ctl", None), ("base", Some(r + 75_000)), ("t0-v8", Some(r + a)),
                ("t15-v7", Some(r + a)), ("w-v7", Some(r + a)), ("w-v8", Some(r + a))] {
                let object = key(track);
                let (row, m) = derive_object(&object, r, &slot).unwrap();
                assert_eq!((row, m.expiry_us), (expected, expected), "c={c} a={a} {track}");
                assert_eq!(m, metadata(&object, r, policy), "c={c} a={a} {track}");
                m.validate_with(session.optional_policy()).unwrap();
                let tile = track.starts_with('t') || track.starts_with('w');
                assert_eq!(m.validate().is_ok(), !tile || a == 60_000, "c={c} a={a} {track}: a session bound elsewhere refuses it");
            }
            assert!(derive_object(&key("t0-v8"), u64::MAX - a + 1, &slot).is_err(), "a={a}: checked r + a");
            assert_eq!(derive_object(&key("t0-v8"), u64::MAX - a, &slot).unwrap().0, Some(u64::MAX));
            assert_eq!(Class::Base.absolute_expiry_us_with(r, policy).unwrap(), Class::Base.absolute_expiry_us(r).unwrap());
        }
    }
}
