//! Clarifications 1–3: names, fixed actions, exact arcs, catalogue and ctl data.
use anyhow::{bail, ensure, Result};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::{collections::BTreeMap, fmt, path::Path, str::FromStr};
use moq_transport::session::{ObjectClass, OptionalPolicy};

pub const HEADER_BYTES: u64 = 32;
pub const MAX_REQUEST_ID: u64 = 16_384;
pub const ACCEPTANCE_ALLOCATION_LIMIT: u64 = 4_096; // strictly fewer, per direction
pub const CONTROL_VERSION: &str = "e2e-ctl-1";
pub const CATALOGUE_VERSION: &str = "e2e-cat-1";
pub const LABEL_CENTRES: [f64; 16] = [14.95,37.45,59.95,82.45,104.95,127.45,149.95,172.45,
    194.95,217.45,239.95,262.45,284.95,307.45,329.95,352.45];

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(try_from = "String", into = "String")]
pub struct Track(String);
impl TryFrom<String> for Track {
    type Error = anyhow::Error;
    fn try_from(name: String) -> Result<Self> {
        let fixed = matches!(name.as_str(), "haptic" | "ctl" | "base" | "w-v7" | "w-v8");
        let tile = (0..16).any(|k| name == format!("t{k}-v7") || name == format!("t{k}-v8"));
        ensure!(fixed || tile, "invalid e2e track name");
        Ok(Self(name))
    }
}
impl From<Track> for String { fn from(t: Track) -> Self { t.0 } }
impl FromStr for Track { type Err = anyhow::Error; fn from_str(s: &str) -> Result<Self> { s.to_owned().try_into() } }
impl fmt::Display for Track { fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result { f.write_str(&self.0) } }
impl Track {
    pub fn as_str(&self) -> &str { &self.0 }
    pub fn class(&self) -> Class {
        match self.0.as_str() { "haptic" => Class::Haptic, "ctl" => Class::Control,
            "base" => Class::Base, _ => Class::Enhancement }
    }
}

/// Declaration order is precedence, highest first; numeric transport priorities
/// are deliberately left to package (c)'s moqt-v2 session-interface proof.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Class { Haptic, Control, Base, Enhancement }
impl Class {
    /// Frozen default ages only (optional 60,000 µs). The publisher path uses
    /// [`Self::absolute_expiry_us_with`] with the session's bound policy.
    pub fn absolute_expiry_us(self, reference_us: u64) -> Result<Option<u64>> {
        self.absolute_expiry_us_with(reference_us, OptionalPolicy::DEFAULT)
    }
    /// The transport's one checked derivation r + age, which also validates
    /// the metadata at registration.
    pub fn absolute_expiry_us_with(self, reference_us: u64, policy: OptionalPolicy) -> Result<Option<u64>> {
        policy.expiry_us(self.object_class(), reference_us).map_err(|_| anyhow::anyhow!("expiry overflow"))
    }
    pub fn object_class(self) -> ObjectClass {
        match self { Self::Haptic => ObjectClass::Haptic, Self::Control => ObjectClass::Control,
            Self::Base => ObjectClass::Base, Self::Enhancement => ObjectClass::Enhancement }
    }
    pub fn uses_admission(self) -> bool { self == Self::Enhancement }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum Arm { T, W }
pub const T_ACTIONS: [&str; 9] = ["B", "(v7,4)", "(v7,6)", "(v7,8)", "(v7,10)", "(v8,4)", "(v8,6)", "(v8,8)", "(v8,10)"];
pub const W_ACTIONS: [&str; 3] = ["B", "w-v7", "w-v8"];
pub fn actions(arm: Arm) -> &'static [&'static str] { match arm { Arm::T => &T_ACTIONS, Arm::W => &W_ACTIONS } }

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(try_from = "String", into = "String")]
pub struct Action(String);
impl TryFrom<String> for Action {
    type Error = anyhow::Error;
    fn try_from(s: String) -> Result<Self> {
        ensure!(T_ACTIONS.contains(&s.as_str()) || W_ACTIONS.contains(&s.as_str()), "invalid action");
        Ok(Self(s))
    }
}
impl From<Action> for String { fn from(a: Action) -> Self { a.0 } }
impl FromStr for Action { type Err = anyhow::Error; fn from_str(s: &str) -> Result<Self> { s.to_owned().try_into() } }
impl Action {
    pub fn as_str(&self) -> &str { &self.0 }
    pub fn subscribed_tracks(&self, arm: Arm, azimuth: f64) -> Result<Vec<Track>> {
        ensure!(actions(arm).contains(&self.as_str()), "action not in arm");
        ensure!(azimuth.is_finite(), "nonfinite azimuth");
        let mut tracks = vec!["haptic".parse()?, "ctl".parse()?, "base".parse()?];
        if self.0.starts_with('w') { tracks.push(self.0.parse()?); }
        else if self.0 != "B" {
            let q = &self.0[1..3];
            let n: usize = self.0[4..self.0.len()-1].parse()?;
            for k in arc(azimuth, n)?.subscribed { tracks.push(format!("t{k}-{q}").parse()?); }
        }
        tracks.sort(); // exact bytewise track-name order, not numeric label order
        Ok(tracks)
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ArcSet { pub core: Vec<u8>, pub subscribed: Vec<u8> }

// Exact decimal arithmetic for Fraction(str(azimuth)) % 360 in the exporter.
// Binary f64 subtraction/epsilon ties alter selections at neighbouring floats.
// 324 fractional places cover every finite f64's shortest decimal string.
const DIGITS: usize = 328;
#[derive(Clone, PartialEq, Eq)]
struct Decimal([u8; DIGITS]);
impl Ord for Decimal { fn cmp(&self, other: &Self) -> std::cmp::Ordering { self.0.iter().rev().cmp(other.0.iter().rev()) } }
impl PartialOrd for Decimal { fn partial_cmp(&self, other: &Self) -> Option<std::cmp::Ordering> { Some(self.cmp(other)) } }
impl Decimal {
    fn hundredths(value: u32) -> Self {
        let mut d = Self([0; DIGITS]);
        let mut v = value;
        let mut i = 322;
        while v > 0 { d.0[i] = (v % 10) as u8; v /= 10; i += 1; }
        d
    }
    fn sub(&self, smaller: &Self) -> Self {
        debug_assert!(self >= smaller);
        let mut result = Self([0; DIGITS]);
        let mut borrow = 0i16;
        for i in 0..DIGITS {
            let v = self.0[i] as i16 - smaller.0[i] as i16 - borrow;
            result.0[i] = v.rem_euclid(10) as u8;
            borrow = i16::from(v < 0);
        }
        result
    }
    fn angle(value: f64) -> Result<Self> {
        ensure!(value.is_finite(), "nonfinite azimuth");
        let text = value.abs().to_string();
        let (mantissa, exponent) = match text.split_once('e') {
            Some((m, e)) => (m, e.parse::<i32>()?), None => (text.as_str(), 0),
        };
        let point = mantissa.find('.').unwrap_or(mantissa.len()) as i32 + exponent;
        let digits: Vec<_> = mantissa.bytes().filter(|b| *b != b'.').map(|b| b - b'0').collect();
        let mut integer = 0u32;
        for position in 0..point.max(0) as usize { integer = (integer * 10 + digits.get(position).copied().unwrap_or(0) as u32) % 360; }
        let mut result = Self::hundredths(integer * 100);
        for (i, digit) in digits.iter().enumerate() {
            let power = point - 1 - i as i32;
            if power < 0 {
                ensure!(power >= -324, "unsupported decimal precision");
                result.0[(324 + power) as usize] = *digit;
            }
        }
        if value.is_sign_negative() && result != Self([0; DIGITS]) { result = Self::hundredths(36_000).sub(&result); }
        Ok(result)
    }
}

pub fn arc(azimuth: f64, n: usize) -> Result<ArcSet> {
    ensure!([4, 6, 8, 10].contains(&n), "invalid arc width");
    let a = Decimal::angle(azimuth)?;
    let circle = Decimal::hundredths(36_000);
    let mut ranked = Vec::new();
    for k in 0..16u8 {
        let c = Decimal::hundredths(1495 + 2250 * k as u32);
        let d = if a >= c { a.sub(&c) } else { c.sub(&a) };
        let wrapped = circle.sub(&d);
        ranked.push((d.min(wrapped), k));
    }
    ranked.sort();
    let mut core: Vec<_> = ranked[..n].iter().map(|(_, k)| *k).collect();
    core.sort();
    let mut subscribed = core.clone();
    for k in &core {
        for neighbour in [(k + 15) % 16, (k + 1) % 16] {
            if !subscribed.contains(&neighbour) { subscribed.push(neighbour); }
        }
    }
    subscribed.sort();
    ensure!(subscribed.len() == n + 2, "noncontiguous arc");
    Ok(ArcSet { core, subscribed })
}

/// Phase-local zero-based indices; warm-up stays disjoint from scored identities.
/// Drain is a lifecycle state, not another scored frame namespace.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Phase { Warmup, Run }

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ControlRecord {
    pub version: String,
    pub session: String,
    pub request: u64,
    #[serde(deserialize_with = "positive_incarnation", serialize_with = "serialize_incarnation")]
    pub incarnation: u64,
    pub track: Track,
    pub first_frame: u64,
    pub phase: Phase,
}
impl ControlRecord {
    pub fn validate(&self) -> Result<()> {
        ensure!(self.version == CONTROL_VERSION, "unknown control version");
        ensure!(!self.session.is_empty(), "empty session identity");
        ensure!(self.request <= MAX_REQUEST_ID, "request exceeds frozen credit");
        ensure!(self.incarnation > 0, "incarnations start at one");
        Ok(())
    }
    pub fn encode(&self) -> Result<Vec<u8>> { self.validate()?; Ok(serde_json::to_vec(self)?) }
    pub fn decode(bytes: &[u8]) -> Result<Self> { let r: Self = serde_json::from_slice(bytes)?; r.validate()?; Ok(r) }
}

pub(crate) fn positive_incarnation<'de, D: serde::Deserializer<'de>>(d: D) -> Result<u64, D::Error> {
    let value = u64::deserialize(d)?;
    if value == 0 { return Err(serde::de::Error::custom("incarnations start at one")); }
    Ok(value)
}
pub(crate) fn serialize_incarnation<S: serde::Serializer>(value: &u64, s: S) -> Result<S::Ok, S::Error> {
    if *value == 0 { return Err(serde::ser::Error::custom("incarnations start at one")); }
    s.serialize_u64(*value)
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Payload { pub path: String, pub bytes: u64, pub sha256: String }
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct FrameCatalogue {
    pub frame: usize, pub tiles: BTreeMap<String, Vec<Payload>>, pub base: Payload,
    pub inputs: BTreeMap<String, Payload>,
}
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ActionRate {
    pub action: String, pub object_count: u64, pub mean_payload_bytes: f64, pub mean_mbit_s: f64,
    #[serde(default)] pub sets: Vec<String>,
    #[serde(default)] pub per_frame_payload_bytes: Vec<u64>,
    #[serde(default)] pub per_frame_uniform_mean_payload_bytes: Vec<f64>,
}
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct SubscribedSetRate {
    pub id: String, pub version: String, pub n: usize, pub subscribed_labels: Vec<u8>,
    pub object_count: u64, pub per_frame_payload_bytes: Vec<u64>, pub mean_payload_bytes: f64,
}
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ActionRates { pub averaging: String, pub actions: Vec<ActionRate>, pub subscribed_sets: Vec<SubscribedSetRate>, pub strictly_increasing: bool }
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Catalogue {
    pub schema: String, pub frames: Vec<FrameCatalogue>, pub label_centres_deg: Vec<f64>,
    pub hidden_index: u8, pub point_record_bytes: u64, pub header_bytes: u64,
    pub frame_order: Vec<usize>, pub actions: ActionRates,
}
pub fn valid_sha256(hash: &str) -> bool { hash.len() == 64 && hash.bytes().all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b)) }
impl Catalogue {
    /// Read only this JSON; payload paths are descriptors, never opened here.
    pub fn read(path: impl AsRef<Path>) -> Result<(Self, String)> { Self::decode(&std::fs::read(path)?) }
    pub fn decode(bytes: &[u8]) -> Result<(Self, String)> {
        let cat: Self = serde_json::from_slice(bytes)?;
        cat.validate()?;
        Ok((cat, format!("{:x}", Sha256::digest(bytes))))
    }
    pub fn payload(&self, frame: usize, track: &Track) -> Result<&Payload> {
        let f = self.frames.get(frame).ok_or_else(|| anyhow::anyhow!("content frame outside 0..300"))?;
        let name = track.as_str();
        let missing = || anyhow::anyhow!("missing catalogue payload; validate catalogue before use");
        match name {
            "base" => Ok(&f.base), "w-v7" => f.inputs.get("v7").ok_or_else(missing), "w-v8" => f.inputs.get("v8").ok_or_else(missing),
            "haptic" | "ctl" => bail!("track has no geometry catalogue payload"),
            _ => { let (tile, quality) = name.split_once('-').ok_or_else(missing)?;
                f.tiles.get(quality).and_then(|tiles| tiles.get(tile[1..].parse::<usize>().ok()?)).ok_or_else(missing) }
        }
    }
    pub fn validate(&self) -> Result<()> {
        ensure!(self.schema == CATALOGUE_VERSION, "unknown catalogue version");
        ensure!(self.hidden_index == 16 && self.point_record_bytes == 8 && self.header_bytes == HEADER_BYTES, "catalogue byte/index convention mismatch");
        ensure!(self.label_centres_deg == LABEL_CENTRES, "label centres differ from exporter contract");
        ensure!(self.frames.len() == 300 && self.frame_order == (0..300).collect::<Vec<_>>(), "invalid content frame ordering");
        for (i, f) in self.frames.iter().enumerate() {
            ensure!(f.frame == i, "frame index mismatch");
            for q in ["v7", "v8"] {
                ensure!(f.tiles.get(q).is_some_and(|t| t.len() == 16), "invalid tile census");
            }
            for q in ["v6", "v7", "v8"] { ensure!(f.inputs.contains_key(q), "missing whole-frame input"); }
            for p in std::iter::once(&f.base).chain(f.tiles.values().flatten()).chain(f.inputs.values()) {
                ensure!(p.bytes % 8 == 0 && valid_sha256(&p.sha256) && !p.path.is_empty(), "invalid payload descriptor");
            }
        }
        ensure!(self.actions.actions.len() == 9 && self.actions.subscribed_sets.len() == 128, "invalid action census");
        for (row, expected) in self.actions.actions.iter().zip(T_ACTIONS) {
            ensure!(row.action == expected && row.mean_payload_bytes.is_finite() && row.mean_payload_bytes >= 32.0
                && row.mean_mbit_s.is_finite() && (row.mean_mbit_s - row.mean_payload_bytes * 30.0 * 8.0 / 1e6).abs() < 1e-8,
                "invalid action rate/order");
            ensure!(if expected == "B" { row.per_frame_payload_bytes.len() == 300 && row.object_count == 1 }
                else { row.sets.len() == 16 && row.per_frame_uniform_mean_payload_bytes.len() == 300 }, "invalid per-frame action rates");
        }
        let mut ids = std::collections::BTreeSet::new();
        for s in &self.actions.subscribed_sets {
            ensure!(ids.insert(&s.id) && ["v7", "v8"].contains(&s.version.as_str()) && [4,6,8,10].contains(&s.n), "invalid subscribed set identity");
            ensure!(s.subscribed_labels.len() == s.n + 2 && s.subscribed_labels.iter().all(|k| *k < 16)
                && s.subscribed_labels.windows(2).all(|w| w[0] < w[1]) && s.object_count == s.n as u64 + 3,
                "invalid subscribed labels");
            ensure!(s.per_frame_payload_bytes.len() == 300 && s.mean_payload_bytes.is_finite(), "invalid set rates");
        }
        for row in &self.actions.actions { for id in &row.sets { ensure!(ids.contains(id), "unresolved action set"); } }
        self.validate_rates()?;
        Ok(())
    }

    fn validate_rates(&self) -> Result<()> {
        // The JSON is a consumer subset: it must not be reserialized as the full
        // ownership catalogue. All rate fields exposed by this subset are checked.
        let add = |a: u64, b: u64| a.checked_add(b).ok_or_else(|| anyhow::anyhow!("catalogue byte count overflow"));
        let close = |actual: f64, expected: f64| -> Result<()> {
            // Rounding allowance only (eight binary64 ulps at this magnitude),
            // never a tolerance on integral byte counts or object membership.
            ensure!(actual.is_finite() && (actual - expected).abs() <=
                expected.abs().max(1.0) * f64::EPSILON * 8.0, "catalogue mean/rate mismatch");
            Ok(())
        };
        let mut base_bytes = Vec::with_capacity(300);
        for frame in &self.frames {
            let input = &frame.inputs["v6"];
            ensure!(frame.base.bytes == input.bytes && frame.base.sha256 == input.sha256,
                "base descriptor differs from v6 input");
            base_bytes.push(add(frame.base.bytes, HEADER_BYTES)?);
        }
        let sets: BTreeMap<_, _> = self.actions.subscribed_sets.iter().map(|s| (s.id.as_str(), s)).collect();
        for quality in ["v7", "v8"] {
            for width in [4usize, 6, 8, 10] {
                for start in 0..16u8 {
                    let id = format!("{quality}_n{width}_start{start}");
                    let set = sets.get(id.as_str()).ok_or_else(|| anyhow::anyhow!("missing canonical subscribed set"))?;
                    let mut labels: Vec<u8> = (0..width+2).map(|j| (start + j as u8) % 16).collect();
                    labels.sort();
                    ensure!(set.version == quality && set.n == width && set.subscribed_labels == labels
                        && set.object_count == width as u64 + 3, "set identity/membership mismatch");
                    let mut total = 0u128;
                    for (i, frame) in self.frames.iter().enumerate() {
                        let mut bytes = base_bytes[i];
                        for label in &labels {
                            bytes = add(bytes, add(frame.tiles[quality][*label as usize].bytes, HEADER_BYTES)?)?;
                        }
                        ensure!(set.per_frame_payload_bytes[i] == bytes, "set byte count differs from payload descriptors");
                        total += bytes as u128;
                    }
                    close(set.mean_payload_bytes, total as f64 / 300.0)?;
                }
            }
        }
        // Uniform-azimuth action rates must use exactly the exporter's 360 views.
        let mut weights = BTreeMap::new();
        for width in [4usize, 6, 8, 10] {
            let mut counts = [0u64; 16];
            for azimuth in 0..360 {
                let labels = arc(azimuth as f64, width)?.subscribed;
                let start = labels.iter().find(|k| !labels.contains(&((*k + 15) % 16)))
                    .ok_or_else(|| anyhow::anyhow!("noncontiguous arc"))?;
                counts[*start as usize] += 1;
            }
            weights.insert(width, counts);
        }
        for (index, action) in self.actions.actions.iter().enumerate() {
            let mean = if index == 0 {
                ensure!(action.sets.is_empty() && action.object_count == 1 &&
                    action.per_frame_payload_bytes == base_bytes && action.per_frame_uniform_mean_payload_bytes.is_empty(),
                    "base action byte/object counts mismatch");
                base_bytes.iter().map(|b| *b as u128).sum::<u128>() as f64 / 300.0
            } else {
                let quality = if index <= 4 { "v7" } else { "v8" };
                let width = [4usize, 6, 8, 10][(index-1)%4];
                let expected: std::collections::BTreeSet<_> = (0..16).map(|start| format!("{quality}_n{width}_start{start}")).collect();
                let actual: std::collections::BTreeSet<_> = action.sets.iter().cloned().collect();
                ensure!(actual.len() == 16 && actual == expected && action.object_count == width as u64 + 3
                    && action.per_frame_payload_bytes.is_empty(), "action/version/width/set association mismatch");
                let counts = &weights[&width];
                let mut total = 0u128;
                for frame in 0..300 {
                    let mut weighted = 0u128;
                    for (start, weight) in counts.iter().enumerate() {
                        let id = format!("{quality}_n{width}_start{start}");
                        weighted += sets[id.as_str()].per_frame_payload_bytes[frame] as u128 * *weight as u128;
                    }
                    close(action.per_frame_uniform_mean_payload_bytes[frame], weighted as f64 / 360.0)?;
                    total += weighted;
                }
                total as f64 / (300.0 * 360.0)
            };
            close(action.mean_payload_bytes, mean)?;
            close(action.mean_mbit_s, mean * 30.0 * 8.0 / 1e6)?;
        }
        ensure!(self.actions.strictly_increasing == self.actions.actions.windows(2)
            .all(|w| w[0].mean_mbit_s < w[1].mean_mbit_s), "incorrect increasing-rate flag");
        Ok(())
    }
}
