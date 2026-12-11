//! Publisher options for the optional path's pair (c, a): exact CLI parsing,
//! the once-validated binding and its `optional_policy_binding` row.
//! No socket and no file: the binary emits the row and binds the session.
use anyhow::{anyhow, Result};
use moq_transport::session::{OptionalPolicy, OPTIONAL_EXPIRY_AGES_US_ACCEPTED, OPTIONAL_GATE_BYTES_ACCEPTED};
use super::log::{Row, OPTIONAL_BINDING_VERSION};

/// `--optional-gate-bytes`: exactly "500000", "1000000" or "2000000".
pub fn parse_gate_bytes(text: &str) -> std::result::Result<u64, String> {
    exact(text, &OPTIONAL_GATE_BYTES_ACCEPTED, "optional gate bytes")
}
/// `--optional-expiry-age-us`: exactly "15000", "30000", "45000" or "60000".
pub fn parse_expiry_age_us(text: &str) -> std::result::Result<u64, String> {
    exact(text, &OPTIONAL_EXPIRY_AGES_US_ACCEPTED, "optional expiry age (us)")
}
/// Canonical decimal spelling only: no sign, padding, separator or exponent.
fn exact(text: &str, accepted: &[u64], what: &str) -> std::result::Result<u64, String> {
    accepted.iter().copied().find(|value| value.to_string() == text).ok_or_else(|| format!("{what} must be exactly one of {}",
        accepted.iter().map(u64::to_string).collect::<Vec<_>>().join(", ")))
}

/// The run's validated, immutable optional pair and whether each value was
/// present on the command line.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct OptionalBinding { pub policy: OptionalPolicy, pub gate_explicit: bool, pub expiry_explicit: bool }
impl OptionalBinding {
    /// `None` = option omitted, which takes the frozen default.
    pub fn from_cli(gate_bytes: Option<u64>, expiry_age_us: Option<u64>) -> Result<Self> {
        let policy = OptionalPolicy::from_options(gate_bytes, expiry_age_us)
            .map_err(|_| anyhow!("optional gate {gate_bytes:?} B or expiry age {expiry_age_us:?} us not accepted"))?;
        Ok(Self { policy, gate_explicit: gate_bytes.is_some(), expiry_explicit: expiry_age_us.is_some() })
    }
    pub fn row(&self) -> Row {
        Row::OptionalPolicyBinding { binding_version: OPTIONAL_BINDING_VERSION.into(),
            optional_gate_bytes: self.policy.gate_bytes(), optional_expiry_age_us: self.policy.expiry_age_us(),
            gate_explicit: self.gate_explicit, expiry_explicit: self.expiry_explicit }
    }
}
