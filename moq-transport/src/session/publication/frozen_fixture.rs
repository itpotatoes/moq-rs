//! Session factories for `frozen_tests`. The characterization bodies live in
//! `frozen_tests.rs` and are never edited; this fixture lists every way of
//! obtaining a publication session that must reproduce the frozen behaviour.
use super::*;

pub(super) type Factory = fn() -> Arc<PublicationSession>;

fn unbound() -> Arc<PublicationSession> { Arc::new(PublicationSession::default()) }
fn bound(gate_bytes: Option<u64>, expiry_age_us: Option<u64>) -> Arc<PublicationSession> {
    let session = PublicationSession::default();
    session.bind_optional_policy(OptionalPolicy::from_options(gate_bytes, expiry_age_us).unwrap()).unwrap();
    Arc::new(session)
}
/// Both publisher options omitted: the binary binds the defaults.
fn options_omitted() -> Arc<PublicationSession> { bound(None, None) }
/// Both publisher options given explicitly at their defaults.
fn explicit_defaults() -> Arc<PublicationSession> { bound(Some(2_000_000), Some(60_000)) }
/// The call sequence of the publisher binary and engine on its session: bind
/// the command-line pair, read it back for the binding row, then the engine's
/// freeze at the start of `run`.
fn binary_sequence(gate_bytes: Option<u64>, expiry_age_us: Option<u64>) -> Arc<PublicationSession> {
    let session = PublicationSession::default();
    let policy = OptionalPolicy::from_options(gate_bytes, expiry_age_us).unwrap();
    session.bind_optional_policy(policy).unwrap();
    assert_eq!(session.optional_policy(), policy);
    assert_eq!(session.freeze_optional_policy(), policy);
    Arc::new(session)
}
fn binary_options_omitted() -> Arc<PublicationSession> { binary_sequence(None, None) }
fn binary_explicit_defaults() -> Arc<PublicationSession> { binary_sequence(Some(2_000_000), Some(60_000)) }
fn frozen_after_use() -> Arc<PublicationSession> {
    let session = PublicationSession::default();
    session.freeze_optional_policy();
    Arc::new(session)
}

pub(super) fn sessions() -> Vec<(&'static str, Factory)> {
    vec![
        ("unbound session (frozen 20540ee6 construction)", unbound),
        ("options omitted: bound (2,000,000 B, 60,000 us)", options_omitted),
        ("explicit defaults: bound (2,000,000 B, 60,000 us)", explicit_defaults),
        ("unbound then frozen by the engine", frozen_after_use),
        ("options omitted: bind, read back, freeze (the binary's sequence)", binary_options_omitted),
        ("explicit defaults: bind, read back, freeze (the binary's sequence)", binary_explicit_defaults),
    ]
}
