//! Derivation adapters for `frozen_tests`. The characterization bodies are
//! never edited; this fixture lists every way the publisher derives the expiry
//! of a production row and the metadata it sends for the same object.
use super::*;

pub(super) type Derive = Box<dyn Fn(&ObjectKey, u64) -> Result<(Option<u64>, PublicationMetadata)>>;

/// The engine path: `self.optional()` is the policy frozen from the session.
fn engine(policy: OptionalPolicy) -> Derive {
    Box::new(move |key: &ObjectKey, reference_us: u64| {
        let expiry = key.subscription.track.class().absolute_expiry_us_with(reference_us, policy)?;
        Ok((expiry, metadata(key, reference_us, policy)))
    })
}
fn cli(gate_bytes: Option<u64>, expiry_age_us: Option<u64>) -> OptionalPolicy {
    crate::e2e_tile::optional_policy::OptionalBinding::from_cli(gate_bytes, expiry_age_us).unwrap().policy
}

pub(super) fn derivations() -> Vec<(&'static str, Derive)> {
    vec![
        ("default-only helper (Class::absolute_expiry_us) with the default policy", Box::new(|key: &ObjectKey, reference_us: u64| {
            let expiry = key.subscription.track.class().absolute_expiry_us(reference_us)?;
            Ok((expiry, metadata(key, reference_us, OptionalPolicy::DEFAULT)))
        })),
        ("engine, options omitted", engine(cli(None, None))),
        ("engine, explicit defaults", engine(cli(Some(2_000_000), Some(60_000)))),
        ("engine, unbound session frozen to the default", engine(OptionalPolicy::DEFAULT)),
    ]
}
