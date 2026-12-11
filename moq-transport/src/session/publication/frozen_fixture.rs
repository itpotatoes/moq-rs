//! Session factories for `frozen_tests`. The characterization bodies live in
//! `frozen_tests.rs` and are never edited; this fixture lists every way of
//! obtaining a publication session that must reproduce the frozen behaviour.
use super::*;

pub(super) type Factory = fn() -> Arc<PublicationSession>;

fn unbound() -> Arc<PublicationSession> { Arc::new(PublicationSession::default()) }

pub(super) fn sessions() -> Vec<(&'static str, Factory)> {
    vec![("unbound session (frozen 20540ee6 construction)", unbound)]
}
