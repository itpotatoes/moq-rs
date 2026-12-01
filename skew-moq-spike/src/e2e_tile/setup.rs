//! Trusted run setup owns loading, epoch issuance and one-time reader binding.
//! Policy code receives only `BoundPoseReader`; no engine or phase protocol lives here.
use anyhow::{bail, ensure, Result};
use sha2::{Digest, Sha256};
use std::{io::Read, path::Path};

pub const POSE_SAMPLES: usize = 1_401;
const MAX_HEADER: usize = 16_384;

/// Opaque epoch, issued only by this module after the strict future-time guard.
/// No Clone/Copy/serde/From conversion exists. The accessor is for log binding only.
///
/// ```compile_fail
/// use skew_moq::e2e_tile::setup::RunEpoch;
/// let _ = RunEpoch::new(0);
/// ```
/// ```compile_fail
/// use skew_moq::e2e_tile::setup::RunEpoch;
/// let _ = RunEpoch { t0_us: 0 };
/// ```
/// ```compile_fail
/// use skew_moq::e2e_tile::setup::RunEpoch;
/// let _: RunEpoch = 0u64.into();
/// ```
/// ```compile_fail
/// use skew_moq::e2e_tile::setup::RunEpoch;
/// fn requires_clone<T: Clone>() {}
/// requires_clone::<RunEpoch>();
/// ```
pub struct RunEpoch { t0_us: u64 }
impl RunEpoch {
    fn new(t0_us: u64) -> Self { Self { t0_us } }
    pub fn t0_us(&self) -> u64 { self.t0_us }
}

/// Loaded but unbound data has no sampling or value-access API and is not Clone.
/// Loading belongs in run setup, never receiver policy code.
/// ```compile_fail
/// use skew_moq::e2e_tile::setup::{bind_run, LoadedPoseSchedule};
/// fn reuse(schedule: LoadedPoseSchedule) {
///     let _ = bind_run(u64::MAX, schedule);
///     let _ = bind_run(u64::MAX, schedule);
/// }
/// ```
/// ```compile_fail
/// use skew_moq::e2e_tile::setup::LoadedPoseSchedule;
/// fn requires_clone<T: Clone>() {}
/// requires_clone::<LoadedPoseSchedule>();
/// ```
/// ```compile_fail
/// use skew_moq::e2e_tile::setup::LoadedPoseSchedule;
/// fn sample_unbound(schedule: &LoadedPoseSchedule) { let _ = schedule.sample_now(); }
/// ```
pub struct LoadedPoseSchedule {
    values: Box<[f64; POSE_SAMPLES]>,
    sha256: String,
}
impl LoadedPoseSchedule {
    pub fn read(path: impl AsRef<Path>) -> Result<Self> {
        let mut bytes = Vec::new();
        std::fs::File::open(path)?.take((MAX_HEADER + 12 + POSE_SAMPLES * 8 + 1) as u64)
            .read_to_end(&mut bytes)?;
        decode_pose_schedule(&bytes)
    }
    pub fn from_npy(bytes: &[u8]) -> Result<Self> { decode_pose_schedule(bytes) }
    pub fn len(&self) -> usize { POSE_SAMPLES }
    pub fn is_empty(&self) -> bool { false }
    pub fn sha256(&self) -> &str { &self.sha256 }
}

fn decode_pose_schedule(bytes: &[u8]) -> Result<LoadedPoseSchedule> {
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
    Ok(LoadedPoseSchedule { values, sha256: format!("{:x}", Sha256::digest(bytes)) })
}

/// Bind the externally agreed phase-control epoch before it starts, consuming
/// the loaded schedule. On refusal only a static error is returned: no values,
/// clock readings or logs are emitted here. The returned t0 belongs in Opening.
/// ```compile_fail
/// use skew_moq::e2e_tile::setup::{bind_run_with_clock, LoadedPoseSchedule};
/// fn forge_clock(schedule: LoadedPoseSchedule) {
///     let _ = bind_run_with_clock(0, schedule, Box::new(|| u64::MAX));
/// }
/// ```
pub fn bind_run(t0_us: u64, schedule: LoadedPoseSchedule) -> Result<(BoundPoseReader, u64)> {
    bind_run_with_clock(t0_us, schedule, Box::new(crate::now_us))
}

fn bind_run_with_clock(t0_us: u64, schedule: LoadedPoseSchedule,
    observation_clock: Box<dyn Fn() -> u64 + Send + Sync>) -> Result<(BoundPoseReader, u64)> {
    let observed_us = observation_clock();
    ensure!(t0_us > observed_us, "run epoch binding refused: t0 must be strictly in the future");
    let epoch = RunEpoch::new(t0_us);
    let logged_t0 = epoch.t0_us();
    Ok((BoundPoseReader { schedule, epoch, observation_clock }, logged_t0))
}

/// A bound reader cannot be rebuilt, rebound, cloned or given a lookup timestamp.
/// The `pose::PoseSchedule` alias preserves its name, not the removed constructors.
/// ```compile_fail
/// use skew_moq::e2e_tile::pose::PoseSchedule;
/// fn future(schedule: &PoseSchedule) { let _ = schedule.azimuth_at(u64::MAX); }
/// ```
/// ```compile_fail
/// use skew_moq::e2e_tile::pose::PoseSchedule;
/// fn rebase_bytes(bytes: &[u8]) { let _ = PoseSchedule::from_npy(bytes, 0); }
/// ```
/// ```compile_fail
/// use skew_moq::e2e_tile::pose::PoseSchedule;
/// fn rebase_file(path: &std::path::Path) { let _ = PoseSchedule::read(path, 0); }
/// ```
/// ```compile_fail
/// use skew_moq::e2e_tile::setup::{bind_run, BoundPoseReader};
/// fn rebind(reader: BoundPoseReader) { let _ = bind_run(u64::MAX, reader); }
/// ```
/// ```compile_fail
/// use skew_moq::e2e_tile::setup::BoundPoseReader;
/// fn requires_clone<T: Clone>() {}
/// requires_clone::<BoundPoseReader>();
/// ```
pub struct BoundPoseReader {
    schedule: LoadedPoseSchedule,
    epoch: RunEpoch,
    observation_clock: Box<dyn Fn() -> u64 + Send + Sync>,
}

// No Debug/Serialize: a real schedule must never be exposed by diagnostics.
pub struct HeldPose { pub slot: usize, pub azimuth_deg: f64 }

impl BoundPoseReader {
    pub fn len(&self) -> usize { POSE_SAMPLES }
    pub fn is_empty(&self) -> bool { false }
    pub fn sha256(&self) -> &str { self.schedule.sha256() }
    pub fn bound_t0_us(&self) -> u64 { self.epoch.t0_us() }
    pub fn sample_now(&self) -> Option<HeldPose> { self.azimuth_at((self.observation_clock)()) }

    fn azimuth_at(&self, t_us: u64) -> Option<HeldPose> {
        let delta = t_us.checked_sub(self.epoch.t0_us())? as u128;
        let slot = (((delta + 1) * 30 - 1) / 1_000_000).min(1400) as usize;
        Some(HeldPose { slot, azimuth_deg: self.schedule.values[slot] })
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

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::{Arc, atomic::{AtomicU64, Ordering}};

    fn sample(slot: usize) -> f64 {
        0.375 + (slot * slot) as f64 * 0.25 + (slot % 2) as f64 * 100.0
    }

    fn synthetic_npy(version: u8) -> Vec<u8> {
        let prefix = if version == 1 { 10 } else { 12 };
        let mut header = "{'descr': '<f8', 'fortran_order': False, 'shape': (1401,), }".to_owned();
        while (prefix + header.len() + 1) % 64 != 0 { header.push(' '); }
        header.push('\n');
        let mut bytes = b"\x93NUMPY".to_vec();
        bytes.extend([version, 0]);
        if version == 1 { bytes.extend((header.len() as u16).to_le_bytes()); }
        else { bytes.extend((header.len() as u32).to_le_bytes()); }
        bytes.extend(header.bytes());
        for slot in 0..POSE_SAMPLES { bytes.extend(sample(slot).to_le_bytes()); }
        bytes
    }

    fn synthetic(t0_us: u64, version: u8) -> (BoundPoseReader, Arc<AtomicU64>) {
        let clock = Arc::new(AtomicU64::new(0));
        let bound = Arc::clone(&clock);
        let loaded = LoadedPoseSchedule::from_npy(&synthetic_npy(version)).unwrap();
        let (pose, recorded_t0) = bind_run_with_clock(t0_us, loaded,
            Box::new(move || bound.load(Ordering::SeqCst))).unwrap();
        assert_eq!(recorded_t0, pose.bound_t0_us());
        (pose, clock)
    }

    #[test]
    fn live_clock_withholds_pre_epoch_and_never_looks_ahead() {
        let (pose, clock) = synthetic(1_000_000, 1);
        for time in [0, 999_999] {
            clock.store(time, Ordering::SeqCst);
            assert!(pose.sample_now().is_none());
        }
        clock.store(1_000_000, Ordering::SeqCst);
        let first = pose.sample_now().unwrap();
        assert_eq!((first.slot, first.azimuth_deg), (0, sample(0)));
        for _ in 0..1401 { assert_eq!(pose.sample_now().unwrap().slot, 0); }
    }

    fn assert_held_values(pose: &BoundPoseReader, clock: &AtomicU64, t0: u64) {
        assert!(pose.sample_now().is_none());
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

    #[test]
    fn live_hold_values_at_every_boundary_and_interior() {
        let t0 = 1_000_000;
        let (pose, clock) = synthetic(t0, 1);
        assert_held_values(&pose, &clock, t0);
    }

    #[test]
    fn decoded_npy_values_are_held_for_versions_1_2_3() {
        // The parsed schedule, not directly initialized samples, reaches the
        // bound reader; zeroing the decoder cannot bypass these assertions.
        for version in [1, 2, 3] {
            let t0 = 1_000_000;
            let (pose, clock) = synthetic(t0, version);
            assert_held_values(&pose, &clock, t0);
        }
    }

    #[test]
    fn binding_requires_strict_future_epoch() {
        let now = 1_000_000;
        for t0 in [0, now - 1, now] {
            let loaded = LoadedPoseSchedule::from_npy(&synthetic_npy(1)).unwrap();
            let result = bind_run_with_clock(t0, loaded, Box::new(move || now));
            assert!(result.is_err(), "accepted a past or equal epoch");
        }
        let loaded = LoadedPoseSchedule::from_npy(&synthetic_npy(1)).unwrap();
        let (reader, recorded_t0) = bind_run_with_clock(now + 1, loaded, Box::new(move || now)).unwrap();
        assert_eq!(recorded_t0, now + 1);
        assert_eq!(reader.bound_t0_us(), recorded_t0);
        assert!(reader.sample_now().is_none());
    }

    #[test]
    fn all_public_loading_paths_reject_epoch_rebasing() {
        use std::io::Write;
        let raw = synthetic_npy(1);
        let directory = std::env::var_os("E2E_TEST_SCRATCH")
            .map(std::path::PathBuf::from).unwrap_or_else(std::env::temp_dir);
        let path = directory.join(format!("synthetic_pose_setup_{}.npy", std::process::id()));
        let mut file = std::fs::OpenOptions::new().write(true).create_new(true).open(&path).unwrap();
        file.write_all(&raw).unwrap();
        drop(file);
        let from_bytes = LoadedPoseSchedule::from_npy(&raw).unwrap();
        let from_file = LoadedPoseSchedule::read(&path).unwrap();
        std::fs::remove_file(&path).unwrap();
        let bytes_refused = bind_run(0, from_bytes).is_err();
        let file_refused = bind_run(0, from_file).is_err();
        assert!(bytes_refused && file_refused, "a public loading path allowed epoch rebasing");
        let future = LoadedPoseSchedule::from_npy(&raw).unwrap();
        let (reader, recorded_t0) = bind_run(u64::MAX, future).unwrap();
        assert_eq!(reader.bound_t0_us(), recorded_t0);
        assert!(reader.sample_now().is_none());
    }

    #[test]
    fn epoch_and_loader_are_confined_to_setup_source() {
        fn visit(dir: &Path, own: &Path) {
            for entry in std::fs::read_dir(dir).unwrap() {
                let path = entry.unwrap().path();
                if path.is_dir() { visit(&path, own); }
                else if path.extension().is_some_and(|ext| ext == "rs") && path != own {
                    let text = std::fs::read_to_string(&path).unwrap();
                    for restricted in ["RunEpoch", "LoadedPoseSchedule", "decode_pose_schedule", "bind_run_with_clock", "setup::*"] {
                        assert!(!text.contains(restricted), "setup authority referenced outside setup: {} ({restricted})", path.display());
                    }
                }
            }
        }
        let source = Path::new(env!("CARGO_MANIFEST_DIR")).join("src");
        let own = source.join("e2e_tile/setup.rs");
        visit(&source, &own);
        let contents = std::fs::read_to_string(&own).unwrap();
        let production: String = contents.split("#[cfg(test)]").next().unwrap().lines()
            .filter(|line| !line.trim_start().starts_with("//")).collect::<Vec<_>>().join("\n");
        assert_eq!(production.matches("RunEpoch::new(").count(), 1);
        assert!(production.contains("    fn new(t0_us: u64) -> Self"), "epoch constructor must remain module-private");
        assert_eq!(production.matches("fn decode_pose_schedule(").count(), 1);
        assert!(production.contains("\nfn decode_pose_schedule("), "decoder must remain module-private");
    }
}
