//! Live sample-and-hold only; deliberately no indexing, iterator or interpolation API.
use anyhow::{bail, ensure, Result};
use sha2::{Digest, Sha256};
use std::{io::Read, path::Path};

pub const POSE_SAMPLES: usize = 1_401;
const MAX_HEADER: usize = 16_384;

/// A live observer cannot request a display deadline or enumerate future slots.
///
/// ```compile_fail
/// use skew_moq::e2e_tile::pose::PoseSchedule;
/// fn future(schedule: &PoseSchedule) {
///     let _ = schedule.azimuth_at(u64::MAX);
/// }
/// ```
pub struct PoseSchedule {
    values: Box<[f64; POSE_SAMPLES]>,
    t0_us: u64,
    sha256: String,
    // Only constructors bind this clock; production callers cannot inject time.
    observation_clock: Box<dyn Fn() -> u64 + Send + Sync>,
}

// No Debug/Serialize: a real schedule must never be exposed by diagnostics.
pub struct HeldPose {
    pub slot: usize,
    pub azimuth_deg: f64,
}

impl PoseSchedule {
    pub fn read(path: impl AsRef<Path>, t0_us: u64) -> Result<Self> {
        let mut bytes = Vec::new();
        std::fs::File::open(path)?.take((MAX_HEADER + 12 + POSE_SAMPLES * 8 + 1) as u64)
            .read_to_end(&mut bytes)?;
        Self::from_npy(&bytes, t0_us)
    }

    pub fn from_npy(bytes: &[u8], t0_us: u64) -> Result<Self> {
        ensure!(bytes.len() >= 10 && &bytes[..6] == b"\x93NUMPY", "invalid NPY magic/length");
        let (prefix, len) = match (bytes[6], bytes[7]) {
            (1, 0) => (10, u16::from_le_bytes(bytes[8..10].try_into()?) as usize),
            (2 | 3, 0) if bytes.len() >= 12 =>
                (12, u32::from_le_bytes(bytes[8..12].try_into()?) as usize),
            _ => bail!("unsupported NPY version"),
        };
        ensure!(len > 0 && len <= MAX_HEADER, "invalid NPY header length");
        let end = prefix + len;
        ensure!(end % 16 == 0 && bytes.len() == end + POSE_SAMPLES * 8,
            "NPY alignment or exact payload length mismatch");
        let header = &bytes[prefix..end];
        ensure!(header.last() == Some(&b'\n') && header.is_ascii(), "invalid NPY header encoding/terminator");
        validate_header(std::str::from_utf8(&header[..len - 1])?)?;
        let mut values = Box::new([0.0; POSE_SAMPLES]);
        for (i, raw) in bytes[end..].chunks_exact(8).enumerate() {
            let value = f64::from_le_bytes(raw.try_into()?);
            ensure!(value.is_finite(), "nonfinite pose value (value suppressed)");
            values[i] = value;
        }
        Ok(Self { values, t0_us, sha256: format!("{:x}", Sha256::digest(bytes)),
            observation_clock: Box::new(crate::now_us) })
    }

    pub fn len(&self) -> usize { POSE_SAMPLES }
    pub fn is_empty(&self) -> bool { false }
    pub fn sha256(&self) -> &str { &self.sha256 }

    /// Observe the trusted host CLOCK_MONOTONIC clock once. No sample exists
    /// before the bound epoch t0; the last sample holds after its reference.
    pub fn sample_now(&self) -> Option<HeldPose> {
        self.azimuth_at((self.observation_clock)())
    }

    // Timestamp lookup is private: live consumers cannot supply display deadlines.
    fn azimuth_at(&self, t_us: u64) -> Option<HeldPose> {
        let delta = t_us.checked_sub(self.t0_us)? as u128;
        let slot = (((delta + 1) * 30 - 1) / 1_000_000).min(1400) as usize;
        Some(HeldPose { slot, azimuth_deg: self.values[slot] })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::{Arc, atomic::{AtomicU64, Ordering}};

    fn synthetic(t0_us: u64) -> (PoseSchedule, Arc<AtomicU64>) {
        let clock = Arc::new(AtomicU64::new(0));
        let bound = Arc::clone(&clock);
        let mut values = Box::new([0.0; POSE_SAMPLES]);
        for (i, value) in values.iter_mut().enumerate() { *value = sample(i); }
        (PoseSchedule { values, t0_us, sha256: "synthetic".into(),
            observation_clock: Box::new(move || bound.load(Ordering::SeqCst)) }, clock)
    }

    fn sample(slot: usize) -> f64 { (slot * slot) as f64 * 0.25 + (slot % 2) as f64 * 100.0 }

    #[test]
    fn live_clock_withholds_pre_epoch_and_never_looks_ahead() {
        let (pose, clock) = synthetic(1_000_000);
        for t in [0, 999_999] {
            clock.store(t, Ordering::SeqCst);
            assert!(pose.sample_now().is_none());
        }
        clock.store(1_000_000, Ordering::SeqCst);
        let first = pose.sample_now().unwrap();
        assert_eq!((first.slot, first.azimuth_deg), (0, sample(0)));
        // Repeated observations at the same trusted time cannot reveal future slots.
        for _ in 0..1401 { assert_eq!(pose.sample_now().unwrap().slot, 0); }
    }

    #[test]
    fn live_hold_values_at_every_boundary_and_interior() {
        let t0 = 1_000_000;
        let (pose, clock) = synthetic(t0);
        for slot in 0..POSE_SAMPLES {
            let reference = t0 + slot as u64 * 1_000_000 / 30;
            for offset in [0, 1, 12_345, 30_000] {
                clock.store(reference + offset, Ordering::SeqCst);
                let held = pose.sample_now().unwrap();
                assert_eq!((held.slot, held.azimuth_deg), (slot, sample(slot)));
            }
            if slot > 0 {
                clock.store(reference - 1, Ordering::SeqCst);
                let held = pose.sample_now().unwrap();
                assert_eq!((held.slot, held.azimuth_deg), (slot - 1, sample(slot - 1)));
            }
        }
        clock.store(u64::MAX, Ordering::SeqCst);
        let last = pose.sample_now().unwrap();
        assert_eq!((last.slot, last.azimuth_deg), (1400, sample(1400)));
    }
}

// A small grammar, not eval or a permissive substring match. Only the three NPY
// dictionary keys are accepted, each once, with a one-element tuple shape.
fn validate_header(header: &str) -> Result<()> {
    struct Parser<'a>(&'a str);
    impl Parser<'_> {
        fn ws(&mut self) { self.0 = self.0.trim_start_matches(' '); }
        fn token(&mut self, token: &str) -> Result<()> {
            self.ws();
            ensure!(self.0.starts_with(token), "invalid NPY header grammar");
            self.0 = &self.0[token.len()..];
            Ok(())
        }
        fn quoted(&mut self) -> Result<String> {
            self.ws();
            let quote = self.0.chars().next().unwrap_or('\0');
            ensure!(quote == '\'' || quote == '"', "invalid NPY string");
            self.0 = &self.0[1..];
            let end = self.0.find(quote).ok_or_else(|| anyhow::anyhow!("invalid NPY string"))?;
            let value = self.0[..end].to_owned();
            self.0 = &self.0[end + 1..];
            Ok(value)
        }
    }
    let mut p = Parser(header);
    p.token("{")?;
    let mut seen = [false; 3];
    for field in 0..3 {
        let key = p.quoted()?;
        p.token(":")?;
        let index = match key.as_str() {
            "descr" => { ensure!(p.quoted()? == "<f8", "pose must be little-endian float64"); 0 }
            "fortran_order" => { p.token("False")?; 1 }
            "shape" => { p.token("(")?; p.token("1401")?; p.token(",")?; p.token(")")?; 2 }
            _ => bail!("unexpected NPY header key"),
        };
        ensure!(!seen[index], "duplicate NPY header key");
        seen[index] = true;
        if field < 2 { p.token(",")?; }
    }
    p.ws();
    if p.0.starts_with(',') { p.token(",")?; }
    p.token("}")?;
    p.ws();
    ensure!(p.0.is_empty() && seen.iter().all(|s| *s), "invalid NPY header suffix");
    Ok(())
}
