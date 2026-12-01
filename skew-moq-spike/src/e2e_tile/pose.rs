//! Live sample-and-hold only; deliberately no indexing, iterator or interpolation API.
use anyhow::{bail, ensure, Result};
use sha2::{Digest, Sha256};
use std::{io::Read, path::Path};

pub const POSE_SAMPLES: usize = 1_401;
const MAX_HEADER: usize = 16_384;

pub struct PoseSchedule {
    values: Box<[f64; POSE_SAMPLES]>,
    t0_us: u64,
    sha256: String,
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
        Ok(Self { values, t0_us, sha256: format!("{:x}", Sha256::digest(bytes)) })
    }

    pub fn len(&self) -> usize { POSE_SAMPLES }
    pub fn is_empty(&self) -> bool { false }
    pub fn sha256(&self) -> &str { &self.sha256 }

    /// Latest s with floor(s*1e6/30) <= t-t0, including the rounded-down boundary.
    /// Before t0, slot zero holds; after slot 1400, that last slot holds.
    pub fn azimuth_at(&self, t_us: u64) -> HeldPose {
        let delta = t_us.saturating_sub(self.t0_us) as u128;
        let slot = (((delta + 1) * 30 - 1) / 1_000_000).min(1400) as usize;
        HeldPose { slot, azimuth_deg: self.values[slot] }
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
