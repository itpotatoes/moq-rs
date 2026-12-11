//! Derivation adapters for `frozen_tests`. The characterization bodies are
//! never edited; this fixture lists every way the publisher derives the expiry
//! of a production row and the metadata it sends for the same object.
use super::*;
use moq_transport::session::PublicationSession;

pub(super) type Derive = Box<dyn Fn(&ObjectKey, u64) -> Result<(Option<u64>, PublicationMetadata)>>;

/// The engine path: a session bound with the command-line pair, read back,
/// then frozen by `freeze_optional` (the first statement of `run`), and
/// `derive_object` (what `produce_locked` calls) on that frozen slot.
fn engine(gate_bytes: Option<u64>, expiry_age_us: Option<u64>) -> Derive {
    let session = PublicationSession::default();
    let binding = crate::e2e_tile::optional_policy::OptionalBinding::from_cli(gate_bytes, expiry_age_us).unwrap();
    session.bind_optional_policy(binding.policy).unwrap();
    assert_eq!(session.optional_policy(), binding.policy);
    let slot = std::sync::OnceLock::new();
    freeze_optional(&slot, &session).unwrap();
    Box::new(move |key: &ObjectKey, reference_us: u64| derive_object(key, reference_us, &slot))
}
/// An unbound session frozen by the engine: the default pair.
fn engine_unbound() -> Derive {
    let slot = std::sync::OnceLock::new();
    freeze_optional(&slot, &PublicationSession::default()).unwrap();
    Box::new(move |key: &ObjectKey, reference_us: u64| derive_object(key, reference_us, &slot))
}

pub(super) fn derivations() -> Vec<(&'static str, Derive)> {
    vec![
        ("default-only helper (Class::absolute_expiry_us) with the default policy", Box::new(|key: &ObjectKey, reference_us: u64| {
            let expiry = key.subscription.track.class().absolute_expiry_us(reference_us)?;
            Ok((expiry, metadata(key, reference_us, OptionalPolicy::DEFAULT)))
        })),
        ("engine, options omitted (bind, read back, freeze, derive_object)", engine(None, None)),
        ("engine, explicit defaults (bind, read back, freeze, derive_object)", engine(Some(2_000_000), Some(60_000))),
        ("engine, unbound session frozen to the default", engine_unbound()),
        ("engine, never ran: derive_object on an empty slot", Box::new(|key: &ObjectKey, reference_us: u64|
            derive_object(key, reference_us, &std::sync::OnceLock::new()))),
    ]
}
