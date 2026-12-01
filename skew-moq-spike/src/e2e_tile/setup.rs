//! Trusted run setup owns loading, epoch issuance and one-time reader binding.
//! Policy code receives only `BoundPoseReader`; no engine or phase protocol lives here.
use anyhow::{bail, ensure, Result};
use sha2::{Digest, Sha256};
use std::{io::Read, path::Path, sync::Mutex};

pub const POSE_SAMPLES: usize = 1_401;
const MAX_HEADER: usize = 16_384;
// No reset, including in tests: a successful bind consumes this process's run.
static COMMITTED_EPOCH: Mutex<Option<u64>> = Mutex::new(None);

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
struct RunEpoch { t0_us: u64 }
impl RunEpoch {
    fn new(t0_us: u64) -> Self { Self { t0_us } }
    fn t0_us(&self) -> u64 { self.t0_us }
}

/// Loaded but unbound data has no sampling or value-access API and is not Clone.
/// Loading belongs in run setup, never receiver policy code.
/// ```compile_fail
/// use skew_moq::e2e_tile::setup::LoadedPoseSchedule;
/// fn load_bytes(raw: &[u8]) { let _ = LoadedPoseSchedule::from_npy(raw); }
/// ```
/// ```compile_fail
/// use skew_moq::e2e_tile::setup::LoadedPoseSchedule;
/// fn load_file(path: &std::path::Path) { let _ = LoadedPoseSchedule::read(path); }
/// ```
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
struct LoadedPoseSchedule {
    values: Box<[f64; POSE_SAMPLES]>,
    sha256: String,
}
impl LoadedPoseSchedule {
    fn read(path: impl AsRef<Path>) -> Result<Self> {
        let mut bytes = Vec::new();
        std::fs::File::open(path)?.take((MAX_HEADER + 12 + POSE_SAMPLES * 8 + 1) as u64)
            .read_to_end(&mut bytes)?;
        decode_pose_schedule(&bytes)
    }
    #[cfg(test)]
    fn from_npy(bytes: &[u8]) -> Result<Self> { decode_pose_schedule(bytes) }
    fn sha256(&self) -> &str { &self.sha256 }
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

/// Load and bind the externally agreed epoch, once per process (clarification 5).
/// The first successful call commits the epoch even after its reader is dropped.
/// Failed loading or a nonfuture epoch does not consume the bind. Every later
/// call after success is refused before opening its path. The clock is read
/// after loading; t0 must still be strictly in the future at that observation.
/// The returned t0 / reader.bound_t0_us() belongs in Row::Opening.t0_us. The
/// later analyzer must compare it with the run ledger's agreed epoch.
/// Entry-point honesty about the agreed t0 and separate processes are conventions;
/// no receiver engine, log emission or cross-row analyzer is implemented here.
/// ```compile_fail
/// use skew_moq::e2e_tile::setup::{bind_run_with_clock, LoadedPoseSchedule};
/// fn forge_clock(schedule: LoadedPoseSchedule) {
///     let _ = bind_run_with_clock(0, schedule, Box::new(|| u64::MAX));
/// }
/// ```
pub fn bind_run(path: impl AsRef<Path>, t0_us: u64) -> Result<(BoundPoseReader, u64)> {
    let mut committed = COMMITTED_EPOCH.lock()
        .map_err(|_| anyhow::anyhow!("run epoch binding refused: setup lock poisoned"))?;
    ensure!(committed.is_none(), "run epoch binding refused: process already bound");
    let schedule = LoadedPoseSchedule::read(path)?;
    let bound = bind_run_with_clock(t0_us, schedule, Box::new(crate::now_us))?;
    *committed = Some(bound.1);
    Ok(bound)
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

    fn npy(header: &str, version: u8) -> Vec<u8> {
        let prefix = if version == 1 { 10 } else { 12 };
        let mut h = header.to_owned();
        while (prefix + h.len() + 1) % 64 != 0 { h.push(' '); }
        h.push('\n');
        let mut bytes = b"\x93NUMPY".to_vec();
        bytes.extend([version, 0]);
        if version == 1 { bytes.extend((h.len() as u16).to_le_bytes()); }
        else { bytes.extend((h.len() as u32).to_le_bytes()); }
        bytes.extend(h.bytes());
        for i in 0..POSE_SAMPLES { bytes.extend((i as f64 * -0.25).to_le_bytes()); }
        bytes
    }
    const HEADER: &str = "{'descr': '<f8', 'fortran_order': False, 'shape': (1401,), }";

    #[test]
    fn pose_formats_bind_live_clock_and_withhold_future_epoch() {
        for version in [1, 2, 3] {
            let schedule = LoadedPoseSchedule::from_npy(&npy(HEADER, version)).unwrap();
            let (pose, bound_t0) = bind_run_with_clock(u64::MAX, schedule, Box::new(|| 0)).unwrap();
            assert_eq!(bound_t0, pose.bound_t0_us());
            assert_eq!(pose.len(), 1401);
            assert!(pose.sample_now().is_none());
            assert!(crate::e2e_tile::contract::valid_sha256(pose.sha256()));
        }
    }

    #[test]
    fn pose_rejects_malformed_formats_without_values_in_errors() {
        for h in [HEADER.replace("<f8", ">f8"), HEADER.replace("<f8", "=f8"), HEADER.replace("<f8", "<f4"),
            HEADER.replace("False", "True"), HEADER.replace("1401", "1400"), HEADER.replace("(1401,)", "(1,1401)"),
            HEADER.replace("(1401,)", "(1401)"), HEADER.replace("shape", "descr"), HEADER.replace("shape", "unknown"),
            format!("{HEADER} execute()"), HEADER.replace("False", "Falsehood")] {
            assert!(LoadedPoseSchedule::from_npy(&npy(&h,1)).is_err());
        }
        let valid = npy(HEADER,1);
        for cut in [0,5,9,20,valid.len()-1] { assert!(LoadedPoseSchedule::from_npy(&valid[..cut]).is_err()); }
        let mut extra = valid.clone(); extra.push(0);
        assert!(LoadedPoseSchedule::from_npy(&extra).is_err());
        for value in [f64::NAN, f64::INFINITY, f64::NEG_INFINITY] {
            let mut bytes = valid.clone(); let end = bytes.len();
            bytes[end-8..].copy_from_slice(&value.to_le_bytes());
            assert!(LoadedPoseSchedule::from_npy(&bytes).is_err());
        }
        for (index, value) in [(0,0), (6,4), (7,1), (8,255), (9,255), (127,0)] {
            let mut bytes = valid.clone(); bytes[index] = value;
            assert!(LoadedPoseSchedule::from_npy(&bytes).is_err());
        }
        let reordered = "{\"shape\": (1401,), \"fortran_order\": False, \"descr\": \"<f8\"}";
        assert!(LoadedPoseSchedule::from_npy(&npy(reordered,2)).is_ok());
    }

    /// Opt-in read-only acceptance: emits ONLY counts and hashes, never a sample.
    #[test]
    #[ignore = "explicit real-format check; no dataset required by synthetic suite"]
    fn real_pose_format_counts_and_hashes() {
        let root = std::env::var("E2E_POSE_DIR").expect("set E2E_POSE_DIR explicitly");
        for name in ["P1", "P2"] {
            let pose = LoadedPoseSchedule::read(std::path::Path::new(&root).join(format!("{name}.npy"))).unwrap();
            println!("{name}: elements={} sha256={}",POSE_SAMPLES,pose.sha256());
        }
    }

    // No production singleton is reset or replaced. Each child exercises the
    // real public entry and CLOCK_MONOTONIC in a fresh OS process. Only private
    // decoder/hold unit tests above use this module's private clock injection.
    #[test]
    fn public_process_binding_is_single_use() {
        const CHILD: &str = "E2E_POSE_SINGLE_BIND_CHILD";
        let Some(mode) = std::env::var_os(CHILD) else {
            for mode in ["warmup", "failures", "concurrent"] {
                let output = std::process::Command::new(std::env::current_exe().unwrap())
                    .args(["--exact", "e2e_tile::setup::tests::public_process_binding_is_single_use", "--nocapture"])
                    .env(CHILD, mode).output().unwrap();
                assert!(output.status.success(), "{mode} child failed: {} {}",
                    String::from_utf8_lossy(&output.stdout), String::from_utf8_lossy(&output.stderr));
            }
            return;
        };
        use std::io::Write;
        let directory = std::env::var_os("E2E_TEST_SCRATCH")
            .map(std::path::PathBuf::from).unwrap_or_else(std::env::temp_dir);
        let path = directory.join(format!("single_bind_{}.npy", std::process::id()));
        let missing = path.with_extension("absent");
        let mut file = std::fs::OpenOptions::new().write(true).create_new(true).open(&path).unwrap();
        file.write_all(&synthetic_npy(1)).unwrap(); drop(file);
        match mode.to_str().unwrap() {
            "warmup" => {
                let agreed_t0 = crate::now_us() + 3_000_000;
                let (first, bound_t0) = bind_run(&path, agreed_t0).unwrap();
                assert_eq!(bound_t0, agreed_t0);
                assert_eq!(first.bound_t0_us(), agreed_t0);
                let earlier = bind_run(&path, crate::now_us() + 10_000);
                assert_already_bound(earlier);
                std::thread::sleep(std::time::Duration::from_millis(50));
                assert!(first.sample_now().is_none());
                assert_already_bound(bind_run(&path, agreed_t0));
                assert_already_bound(bind_run(&path, u64::MAX));
                drop(first);
                assert_already_bound(bind_run(&path, 0));
                assert_already_bound(bind_run(&missing, u64::MAX));
            }
            "failures" => {
                assert!(bind_run(&missing, u64::MAX).is_err());
                std::fs::write(&path, b"not NPY").unwrap();
                assert!(bind_run(&path, u64::MAX).is_err());
                std::fs::write(&path, synthetic_npy(2)).unwrap();
                for t0 in [0, crate::now_us()] { assert!(bind_run(&path, t0).is_err()); }
                let (pose, t0) = bind_run(&path, u64::MAX).unwrap();
                assert_eq!(t0, pose.bound_t0_us());
                assert!(pose.sample_now().is_none());
                assert_already_bound(bind_run(&path, t0));
            }
            "concurrent" => {
                let barrier = Arc::new(std::sync::Barrier::new(8));
                let mut threads = Vec::new();
                for _ in 0..8 {
                    let barrier = Arc::clone(&barrier);
                    let path = path.clone();
                    threads.push(std::thread::spawn(move || {
                        barrier.wait();
                        match bind_run(path, u64::MAX) {
                            Ok((reader, t0)) => { assert_eq!(reader.bound_t0_us(), t0); true }
                            Err(error) => { assert_eq!(error.to_string(), "run epoch binding refused: process already bound"); false }
                        }
                    }));
                }
                assert_eq!(threads.into_iter().map(|thread| thread.join().unwrap() as usize).sum::<usize>(), 1);
                assert_already_bound(bind_run(&path, u64::MAX));
            }
            _ => panic!("unknown subprocess mode"),
        }
        std::fs::remove_file(path).unwrap();
    }

    fn assert_already_bound(result: Result<(BoundPoseReader, u64)>) {
        let error = match result { Ok(_) => panic!("a second process bind succeeded"), Err(error) => error };
        assert_eq!(error.to_string(), "run epoch binding refused: process already bound");
    }

    #[test]
    fn opening_roundtrip_preserves_bound_epoch() {
        use crate::e2e_tile::{contract::{Arm, MAX_REQUEST_ID}, log::*};
        let (reader, _) = synthetic(1_000_000, 3);
        let opening = Row::Opening {
            source_commit: "84df74dd12f4fc3e9fa1d81efc5b8d2905b44c64".into(),
            catalogue_sha256: "a".repeat(64), pose_sha256: reader.sha256().into(),
            t0_us: reader.bound_t0_us(), arm: Arm::T, host_clock_id: "synthetic-host".into(),
            clock: "CLOCK_MONOTONIC".into(), max_request_id: MAX_REQUEST_ID,
            policies: EnginePolicies::clarification4(),
        };
        let value = serde_json::to_value(&opening).unwrap();
        assert_eq!(value["t0_us"], 1_000_000);
        assert_eq!(serde_json::from_value::<Row>(value).unwrap(), opening);
    }

    // A conservative token gate, not a Rust compiler: comments and literals are
    // opaque, raw identifiers are normalized, and unregistered source expansion
    // is rejected at its call site (even for non-.rs targets). New harmless
    // expansions must be reviewed and explicitly registered here.
    #[derive(Debug, PartialEq, Eq)]
    enum Token { Word(String), Literal(String), Punct(char) }
    impl Token {
        fn word(&self, value: &str) -> bool { matches!(self, Self::Word(s) if s == value) }
        fn punct(&self, value: char) -> bool { *self == Self::Punct(value) }
    }

    fn tokens(source: &str) -> Vec<Token> {
        let b = source.as_bytes();
        let mut out = Vec::new();
        let mut i = 0;
        while i < b.len() {
            if b[i].is_ascii_whitespace() { i += 1; continue; }
            if b[i..].starts_with(b"//") {
                while i < b.len() && b[i] != b'\n' { i += 1; }
                continue;
            }
            if b[i..].starts_with(b"/*") {
                i += 2;
                let mut depth = 1;
                while i < b.len() && depth > 0 {
                    if b[i..].starts_with(b"/*") { depth += 1; i += 2; }
                    else if b[i..].starts_with(b"*/") { depth -= 1; i += 2; }
                    else { i += 1; }
                }
                continue;
            }
            // Raw strings, including byte/C prefixes. Their contents are not code.
            let raw = if b[i..].starts_with(b"br") || b[i..].starts_with(b"cr") { i + 1 } else { i };
            if b[raw] == b'r' {
                let mut quote = raw + 1;
                while quote < b.len() && b[quote] == b'#' { quote += 1; }
                if quote < b.len() && b[quote] == b'"' {
                    let hashes = quote - raw - 1;
                    let start = quote + 1;
                    i = start;
                    while i < b.len() && !(b[i] == b'"' && b.get(i+1..i+1+hashes)
                        .is_some_and(|tail| tail.iter().all(|c| *c == b'#'))) { i += 1; }
                    out.push(Token::Literal(source[start..i].into()));
                    i = (i + 1 + hashes).min(b.len());
                    continue;
                }
            }
            if b[i] == b'"' {
                let start = i + 1;
                i = start;
                while i < b.len() && b[i] != b'"' {
                    if b[i] == b'\\' { i += 1; }
                    i = (i + 1).min(b.len());
                }
                out.push(Token::Literal(source[start..i].into()));
                i = (i + 1).min(b.len());
                continue;
            }
            // Skip character literals; leave lifetimes as punctuation + name.
            if b[i] == b'\'' {
                let mut end = i + 1;
                if b.get(end) == Some(&b'\\') { end += 2; }
                else if end < b.len() { end += source[end..].chars().next().unwrap().len_utf8(); }
                if b.get(end) == Some(&b'\'') { i = end + 1; continue; }
            }
            if b[i].is_ascii_alphabetic() || b[i] == b'_' {
                if b[i..].starts_with(b"r#") { i += 2; }
                let start = i;
                while i < b.len() && (b[i].is_ascii_alphanumeric() || b[i] == b'_') { i += 1; }
                out.push(Token::Word(source[start..i].into()));
            } else {
                let ch = source[i..].chars().next().unwrap();
                out.push(Token::Punct(ch));
                i += ch.len_utf8();
            }
        }
        out
    }

    fn source_gate(text: &str, file: &str) -> bool {
        let ts = tokens(text);
        let mut setup_declarations = 0;
        for (i, token) in ts.iter().enumerate() {
            if ["RunEpoch", "LoadedPoseSchedule", "decode_pose_schedule", "bind_run_with_clock", "COMMITTED_EPOCH"]
                .iter().any(|name| token.word(name)) { return false; }
            if ["include", "include_str", "include_bytes"].iter().any(|name| token.word(name))
                && ts.get(i+1).is_some_and(|t| t.punct('!')) { return false; }
            if token.word("mod") && ts.get(i+1).is_some_and(|t| t.word("setup")) {
                setup_declarations += 1;
                if file != "src/e2e_tile/mod.rs" || setup_declarations > 1
                    || !ts.get(i+2).is_some_and(|t| t.punct(';')) { return false; }
            }
            if token.word("use") {
                let end = ts[i..].iter().position(|t| t.punct(';')).map(|n| i+n).unwrap_or(ts.len());
                let clause = &ts[i..end];
                if clause.iter().any(|t| t.word("setup")) && (clause.iter().any(|t| t.punct('*'))
                    || clause.windows(2).any(|w| w[0].word("setup") && w[1].word("as"))) { return false; }
            }
            if token.punct('#') && ts.get(i+1).is_some_and(|t| t.punct('[')) {
                let mut depth = 1;
                let mut end = i + 2;
                while end < ts.len() && depth > 0 {
                    if ts[end].punct('[') { depth += 1; }
                    if ts[end].punct(']') { depth -= 1; }
                    end += 1;
                }
                let attr = &ts[i+2..end.saturating_sub(1)];
                if attr.iter().any(|t| t.word("path")) {
                    let allowed = match file {
                        "src/bin/tile_probe_pub.rs" | "src/bin/tile_probe_sub.rs" => Some("../tile_probe/mod.rs"),
                        "tests/tile_probe_common/mod.rs" => Some("../../src/tile_probe/mod.rs"),
                        "tests/e2e_tile_contract.rs" | "tests/e2e_tile_review_fixes.rs" => Some("e2e_tile_catalogue_fixture.rs"),
                        _ => None,
                    };
                    if !allowed.is_some_and(|path| attr == [Token::Word("path".into()), Token::Punct('='), Token::Literal(path.into())]) {
                        return false;
                    }
                }
            }
        }
        true
    }

    #[test]
    fn source_gate_rejects_the_compilable_expansion_probes() {
        // The seven misses from R1c. Exported aliases and macros now fail Rust
        // privacy too; their outside-module use alone cannot recover authority.
        for probe in [
            "pub use super::setup :: *;",
            "pub use super::setup::{*};",
            "use super::setup as origin; pub use origin::*;",
            "include!(\"review_loader.inc\");",
            "#[path=\"setup.rs\"] pub mod mirrored_setup;",
            "mod setup;",
            "mod setup { }",
            "pub use super::r#setup /* whitespace */ :: {*};",
            "include /* comment */ ! (concat!(\"pose\", \".inc\"));",
            "#[cfg_attr(any(), path = \"setup.rs\")] mod mirror;",
            "include_bytes!(\"pose.npy\");",
            "include_str!(\"pose.txt\");",
        ] { assert!(!source_gate(probe, "src/e2e_tile/probe.rs"), "source gate missed {probe}"); }
        assert!(!source_gate("pub mod setup; pub mod setup;", "src/e2e_tile/mod.rs"));
        assert!(source_gate("pub mod setup;", "src/e2e_tile/mod.rs"));
        assert!(source_gate("pub use super::setup::{BoundPoseReader as PoseSchedule, HeldPose, POSE_SAMPLES};", "src/e2e_tile/pose.rs"));
        assert!(source_gate("// include!(\"pose.inc\");\nlet s = r###\"mod setup;\"###; /* #[path=\"setup.rs\"] */", "src/ordinary.rs"));
    }

    #[test]
    fn epoch_and_loader_are_confined_to_setup_source() {
        fn visit(dir: &Path, root: &Path, own: &Path) {
            for entry in std::fs::read_dir(dir).unwrap() {
                let path = entry.unwrap().path();
                assert!(!path.is_symlink(), "unreviewed source symlink: {}", path.display());
                if path.is_dir() { visit(&path, root, own); }
                else if path.extension().is_some_and(|ext| ext == "rs" || ext == "inc") && path != own {
                    let relative = path.strip_prefix(root).unwrap().to_str().unwrap();
                    let text = std::fs::read_to_string(&path).unwrap();
                    assert!(source_gate(&text, relative), "setup authority/source expansion outside setup: {relative}");
                }
            }
        }
        let root = Path::new(env!("CARGO_MANIFEST_DIR"));
        let own = root.join("src/e2e_tile/setup.rs");
        for name in ["src", "tests", "examples", "benches"] {
            let path = root.join(name);
            if path.exists() { visit(&path, root, &own); }
        }
        let build = root.join("build.rs");
        if build.exists() { assert!(source_gate(&std::fs::read_to_string(build).unwrap(), "build.rs")); }
        let contents = std::fs::read_to_string(&own).unwrap();
        let production = contents.split("\n#[cfg(test)]\nmod tests").next().unwrap();
        let production: String = production.lines().filter(|line| !line.trim_start().starts_with("//"))
            .collect::<Vec<_>>().join("\n");
        assert_eq!(production.matches("RunEpoch::new(").count(), 1);
        assert!(production.contains("\nstruct RunEpoch "));
        assert!(production.contains("    fn new(t0_us: u64) -> Self"));
        assert!(production.contains("\nstruct LoadedPoseSchedule "));
        assert!(production.contains("    fn read(path:"));
        assert!(production.contains("\nfn decode_pose_schedule("));
        assert!(production.contains("\nfn bind_run_with_clock("));
        assert_eq!(production.matches("pub fn bind_run(").count(), 1);
    }

}
