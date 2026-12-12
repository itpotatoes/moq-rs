//! Per-object content from the crate plan (critique §12): exact sizes per key,
//! the unchanged 32-byte `<BBHIQIQI` header, deterministic filler with its own
//! hash, and the registered source digest kept separately.
use super::super::plan::{hash, Kind, Opportunity, Plan as BedPlan};
use crate::{unpack_header, HDR};
use anyhow::{ensure, Context, Result};
use mv_chooser::Plan;
use serde_json::{json, Value};
use std::collections::BTreeMap;

/// One planned key in both namings.
#[derive(Debug)]
pub(in crate::mv) struct Entry {
    pub id: u32,
    pub row: Opportunity,
    /// Crate-relative scheduled release (first allowed integer ms).
    pub release_us: u64,
    /// Crate-relative expiry (the key is purged strictly after it).
    pub expiry_us: u64,
    pub source_sha256: Option<String>,
}

pub(in crate::mv) struct Content {
    pub by_id: BTreeMap<u32, Entry>,
    pub seed: u64,
}

fn kind(layer: i8) -> Result<Kind> {
    Ok(match layer {
        -1 => Kind::Tick,
        0 => Kind::Pc0,
        1 => Kind::Pc1,
        2 => Kind::Pc2,
        _ => anyhow::bail!("invalid layer {layer}"),
    })
}

/// The bed opportunity for one key, built through its own serde schema so
/// the first step's row type and its header/filler code stay unchanged.
pub(in crate::mv) fn opportunity(run_id: &str, kind: Kind, index: u32, t0_us: u64, bytes: u32, seed: u64) -> Result<Opportunity> {
    let pts_us = kind.pts(index);
    let event = match kind {
        Kind::Tick if index % 3 == 0 => index / 3 + 1,
        Kind::Tick => 0,
        _ => index + 1,
    };
    let mut row: Opportunity = serde_json::from_value(json!({
        "rec":"mv_opportunity", "run_id":run_id, "kind":kind, "index":index, "track":kind,
        "group":u64::from(index), "object":0, "ref_us":t0_us + pts_us, "bytes":bytes,
        "payload_sha256":"", "pts_us":pts_us, "event_id":event,
    }))?;
    row.payload_sha256 = hash(&row.payload(seed));
    Ok(row)
}

impl Content {
    /// Map every crate key to its bed identity and check that both agree on
    /// time, event and order. Any disagreement fails before release. The
    /// filler seed is the bound profile's (S5, CR5); the bed plan must carry
    /// the same value.
    pub fn new(plan: &Plan, bed: &BedPlan, run_id: &str, t0_us: u64, seed: u64) -> Result<Self> {
        ensure!(bed.seed == seed, "bed plan filler seed {} differs from the bound profile seed {seed}", bed.seed);
        let frames = plan.end_exclusive.checked_sub(plan.first).context("frame range")?;
        let mut by_id = BTreeMap::new();
        let mut by_key = BTreeMap::new();
        for item in &plan.objects {
            let p = item.part;
            let kind = kind(p.layer)?;
            let index = if kind == Kind::Tick { p.id } else { p.i };
            if kind != Kind::Tick {
                ensure!(p.id == 360 + 3 * p.i + p.layer as u32, "crate id {} is not 360+3i+l", p.id);
            }
            ensure!(kind.pts(index) == p.r, "reference time of {} {index} differs from the crate", kind.name());
            let row = opportunity(run_id, kind, index, t0_us, p.w, seed)?;
            ensure!(row.event_id == item.event, "event of {} {index} differs from the crate", kind.name());
            ensure!(item.release_us == p.r.div_ceil(1000) * 1000, "release is not the first integer ms");
            ensure!(by_key.insert((kind, row.group), p.id).is_none(), "duplicate bed key");
            by_id.insert(p.id, Entry { id: p.id, row, release_us: item.release_us, expiry_us: p.expiry,
                source_sha256: item.source_sha256.clone() });
        }
        ensure!(by_id.len() == plan.objects.len() && frames == 120 && by_key.len() == 720,
            "expected 360 ticks and 120 frames of three parts");
        Ok(Self { by_id, seed })
    }

    /// Ledger row for sinks: the first step's fields plus the per-object
    /// crate id and the separately kept source digest.
    pub fn ledger_row(&self, e: &Entry) -> Result<Value> {
        let mut row = serde_json::to_value(&e.row)?;
        row["crate_id"] = json!(e.id);
        row["source_sha256"] = json!(e.source_sha256);
        row["filler"] = json!("deterministic seed/kind/index block; payload_sha256 covers the filler body only");
        Ok(row)
    }

    /// Construct the exact object bytes and check them before any subgroup
    /// can become visible: total length w, header identity, filler hash.
    pub fn bytes(&self, e: &Entry) -> Result<(Vec<u8>, Vec<u8>)> {
        let row = &e.row;
        let header = row.header(row.ref_us);
        let body = row.payload(self.seed);
        ensure!(HDR + body.len() == row.bytes as usize, "object {} length differs from w", e.id);
        let h = unpack_header(&header).context("header decode")?;
        ensure!(h.seq == row.index && h.pts_us == row.pts_us && h.event_id == row.event_id
            && h.gen_ts_us == row.ref_us && h.payload_len as usize == body.len(),
            "object {} header identity", e.id);
        ensure!(hash(&body) == row.payload_sha256, "object {} filler hash", e.id);
        Ok((header.to_vec(), body))
    }
}
