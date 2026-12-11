//! Derivation adapters for `frozen_tests`. The characterization bodies are
//! never edited; this fixture lists every way the publisher derives the expiry
//! of a production row and the metadata it sends for the same object.
use super::*;

pub(super) type Derive = Box<dyn Fn(&ObjectKey, u64) -> Result<(Option<u64>, PublicationMetadata)>>;

pub(super) fn derivations() -> Vec<(&'static str, Derive)> {
    vec![("frozen 20540ee6 derivation", Box::new(|key: &ObjectKey, reference_us: u64| {
        let expiry = key.subscription.track.class().absolute_expiry_us(reference_us)?;
        Ok((expiry, metadata(key, reference_us)))
    }))]
}
