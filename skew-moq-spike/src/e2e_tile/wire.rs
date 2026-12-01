//! Shared publisher/receiver wire bindings from clarification 7.
use anyhow::{ensure, Context, Result};
use moq_transport::coding::{KeyValuePairs, Value};
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;
use super::contract::{ControlRecord, Phase, Track};

pub const SUBSCRIPTION_PARAMETER: u64 = 0xE2E1;
pub const SUBSCRIPTION_VERSION: &str = "e2e-sub-1";
pub const CONTROL_TRACK_BYTE: u8 = 2;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SubscriptionBinding {
    pub version: String,
    pub session: String,
    pub incarnation: u64,
}
impl SubscriptionBinding {
    pub fn encode(session: &str, incarnation: u64) -> Result<KeyValuePairs> {
        ensure!(!session.is_empty() && incarnation > 0, "invalid subscription identity");
        let value = Self { version: SUBSCRIPTION_VERSION.into(), session: session.into(), incarnation };
        let mut params = KeyValuePairs::default();
        params.set_bytesvalue(SUBSCRIPTION_PARAMETER, serde_json::to_vec(&value)?);
        Ok(params)
    }
    pub fn decode(params: &KeyValuePairs, session: &str) -> Result<Self> {
        ensure!(params.0.iter().filter(|p| p.key == SUBSCRIPTION_PARAMETER).count() == 1,
            "missing or duplicate e2e subscription binding");
        let Value::BytesValue(bytes) = &params.get(SUBSCRIPTION_PARAMETER).unwrap().value else {
            anyhow::bail!("subscription binding is not bytes");
        };
        let value: Self = serde_json::from_slice(bytes)?;
        ensure!(value.version == SUBSCRIPTION_VERSION && !session.is_empty()
            && value.session == session && value.incarnation > 0, "invalid subscription binding");
        Ok(value)
    }
}

/// One registry per application session. Call under the production lock, in
/// observed request order; a refused duplicate must never change its high-water mark.
#[derive(Default)]
pub struct IncarnationRegistry(BTreeMap<Track, u64>);
impl IncarnationRegistry {
    pub fn observe(&mut self, track: Track, params: &KeyValuePairs, session: &str) -> Result<u64> {
        let binding = SubscriptionBinding::decode(params, session)?;
        ensure!(binding.incarnation > *self.0.get(&track).unwrap_or(&0), "nonincreasing incarnation");
        self.0.insert(track, binding.incarnation);
        Ok(binding.incarnation)
    }
}

/// Registered sender mapping, not voxel depth as a new wire value:
/// moq_sender.rs TierReplay::frames and s3np::{PC_TIER_NORMAL,RECOVERY,CRITICAL}.
pub fn tier(track: &Track) -> u16 {
    match track.as_str() {
        "haptic" | "ctl" => crate::HAPTIC_TIER_FULL,
        "base" => crate::s3np::PC_TIER_CRITICAL,
        name if name.ends_with("-v7") => crate::s3np::PC_TIER_RECOVERY,
        _ => crate::s3np::PC_TIER_NORMAL,
    }
}
fn sequence(phase: Phase, ordinal: u64) -> Result<u32> {
    ensure!(ordinal < u64::from(crate::WARMUP_SEQ_FLAG), "object ordinal overflow");
    Ok(ordinal as u32 | if phase == Phase::Warmup { crate::WARMUP_SEQ_FLAG } else { 0 })
}

pub fn encode_control(record: &ControlRecord, phase: Phase, ordinal: u64, generated_us: u64) -> Result<Vec<u8>> {
    let payload = record.encode()?;
    let mut bytes = crate::pack_header(CONTROL_TRACK_BYTE, 0, sequence(phase, ordinal)?,
        0, 0, generated_us, u32::try_from(payload.len())?).to_vec();
    bytes.extend_from_slice(&payload);
    Ok(bytes)
}
pub fn decode_control(bytes: &[u8]) -> Result<(crate::Header, Phase, u64, ControlRecord)> {
    let h = crate::unpack_header(bytes).context("short control header")?;
    ensure!(h.version == 1 && h.track_id == CONTROL_TRACK_BYTE && h.tier == 0
        && h.pts_us == 0 && h.event_id == 0 && bytes.len() == crate::HDR + h.payload_len as usize,
        "invalid control header");
    let phase = if h.seq & crate::WARMUP_SEQ_FLAG != 0 { Phase::Warmup } else { Phase::Run };
    let ordinal = u64::from(h.seq & crate::WARMUP_SEQ_MASK);
    Ok((h, phase, ordinal, ControlRecord::decode(&bytes[crate::HDR..])?))
}

pub fn encode_media(track: &Track, phase: Phase, index: u64, generated_us: u64, payload: &[u8]) -> Result<Vec<u8>> {
    ensure!(track.as_str() != "ctl", "control uses its own codec");
    let haptic = track.as_str() == "haptic";
    let pts = crate::timestamp_us(index, if haptic { 90 } else { 30 });
    let event = if haptic { if index % 3 == 0 { index / 3 + 1 } else { 0 } } else { index + 1 };
    let mut bytes = crate::pack_header(if haptic { crate::TRACK_HAPTIC } else { crate::TRACK_PC },
        tier(track), sequence(phase, index)?, pts, u32::try_from(event)?, generated_us,
        u32::try_from(payload.len())?).to_vec();
    bytes.extend_from_slice(payload);
    Ok(bytes)
}

pub fn decode_media<'a>(track: &Track, bytes: &'a [u8]) -> Result<(crate::Header, Phase, u64, &'a [u8])> {
    ensure!(track.as_str() != "ctl", "control uses its own codec");
    let h = crate::unpack_header(bytes).context("short media header")?;
    let phase = if h.seq & crate::WARMUP_SEQ_FLAG != 0 { Phase::Warmup } else { Phase::Run };
    let index = u64::from(h.seq & crate::WARMUP_SEQ_MASK);
    let haptic = track.as_str() == "haptic";
    let event = if haptic { if index % 3 == 0 { index / 3 + 1 } else { 0 } } else { index + 1 };
    ensure!(h.version == 1 && h.track_id == if haptic { 1 } else { 0 }
        && h.tier == tier(track) && h.pts_us == crate::timestamp_us(index, if haptic { 90 } else { 30 })
        && u64::from(h.event_id) == event && bytes.len() == crate::HDR + h.payload_len as usize,
        "invalid media header");
    Ok((h, phase, index, &bytes[crate::HDR..]))
}
