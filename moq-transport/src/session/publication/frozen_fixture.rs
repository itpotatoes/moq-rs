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
    ]
}
