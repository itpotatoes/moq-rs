//! Publisher options for the optional path's pair (c, a): exact CLI parsing,
//! the once-validated binding, and the `optional_policy_binding` row built
//! from the pair read back from the bound session. No socket and no file: the
//! binary binds the session and supplies the row to its log's reserved head.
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
    /// The `optional_policy_binding` row for the pair `bound` read back from the
    /// session (never this binding's own command-line pair) and this binding's
    /// two presence flags.
    pub fn row_for(&self, bound: OptionalPolicy) -> Row {
        Row::OptionalPolicyBinding { binding_version: OPTIONAL_BINDING_VERSION.into(),
            optional_gate_bytes: bound.gate_bytes(), optional_expiry_age_us: bound.expiry_age_us(),
            gate_explicit: self.gate_explicit, expiry_explicit: self.expiry_explicit }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::e2e_tile::log::{Endpoint, LogRecord, LOG_SCHEMA};

    #[test]
    fn parsers_accept_only_the_canonical_listed_values() {
        for (text, value) in [("500000", 500_000), ("1000000", 1_000_000), ("2000000", 2_000_000)] {
            assert_eq!(parse_gate_bytes(text), Ok(value));
            assert!(parse_expiry_age_us(text).is_err());
        }
        for (text, value) in [("15000", 15_000), ("30000", 30_000), ("45000", 45_000), ("60000", 60_000)] {
            assert_eq!(parse_expiry_age_us(text), Ok(value));
            assert!(parse_gate_bytes(text).is_err());
        }
        for bad in ["", " ", "0", "499999", "500001", "1500000", "2000001", "+500000", "0500000", "500000 ", " 500000",
            "500_000", "5e5", "500000.0", "-500000", "0x7A120", "18446744073709551616"] {
            assert!(parse_gate_bytes(bad).is_err(), "gate {bad:?}");
        }
        for bad in ["", "0", "14999", "15001", "59999", "60001", "75000", "+15000", "015000", "15_000", "15000.0", "-15000"] {
            assert!(parse_expiry_age_us(bad).is_err(), "age {bad:?}");
        }
        assert_eq!(parse_gate_bytes("1"), Err("optional gate bytes must be exactly one of 500000, 1000000, 2000000".into()));
        assert_eq!(parse_expiry_age_us("1"), Err("optional expiry age (us) must be exactly one of 15000, 30000, 45000, 60000".into()));
    }

    #[test]
    fn binding_records_presence_and_serializes_through_the_log_codec() {
        let cases = [(None, None, 2_000_000, 60_000), (Some(2_000_000), Some(60_000), 2_000_000, 60_000),
            (Some(500_000), Some(15_000), 500_000, 15_000), (Some(1_000_000), None, 1_000_000, 60_000), (None, Some(45_000), 2_000_000, 45_000)];
        for (gate, age, c, a) in cases {
            let binding = OptionalBinding::from_cli(gate, age).unwrap();
            assert_eq!((binding.policy.gate_bytes(), binding.policy.expiry_age_us()), (c, a));
            assert_eq!((binding.gate_explicit, binding.expiry_explicit), (gate.is_some(), age.is_some()));
            let record = LogRecord { schema: LOG_SCHEMA.into(), session: "synthetic".into(), endpoint: Endpoint::Publisher,
                seq: 2, processing_ordinal: 2, t_us: 7, row: binding.row_for(binding.policy) };
            let line = record.to_json_line().unwrap();
            assert_eq!(LogRecord::from_json_line(&line).unwrap(), record);
            let value: serde_json::Value = serde_json::from_str(&line).unwrap();
            assert_eq!(value["row"], serde_json::json!({"kind": "optional_policy_binding", "binding_version": "pa-fp-1",
                "optional_gate_bytes": c, "optional_expiry_age_us": a, "gate_explicit": gate.is_some(), "expiry_explicit": age.is_some()}));
            let receiver = LogRecord { endpoint: Endpoint::Receiver, ..record };
            assert!(receiver.to_json_line().is_err(), "the binding row is publisher-only");
        }
        // The row reports the pair it is given (the read-back), not the binding's own.
        let omitted = OptionalBinding::from_cli(None, None).unwrap();
        let other = OptionalPolicy::new(500_000, 15_000).unwrap();
        let Row::OptionalPolicyBinding { optional_gate_bytes, optional_expiry_age_us, gate_explicit, expiry_explicit, .. } = omitted.row_for(other)
            else { panic!("binding row") };
        assert_eq!((optional_gate_bytes, optional_expiry_age_us, gate_explicit, expiry_explicit), (500_000, 15_000, false, false));
        assert_eq!(OptionalBinding::from_cli(None, None).unwrap().policy, OptionalBinding::from_cli(Some(2_000_000), Some(60_000)).unwrap().policy);
        for (gate, age) in [(Some(1), None), (None, Some(1)), (Some(2_000_001), Some(60_000)), (Some(500_000), Some(75_000))] {
            assert!(OptionalBinding::from_cli(gate, age).is_err(), "{gate:?} {age:?}");
        }
    }
}
