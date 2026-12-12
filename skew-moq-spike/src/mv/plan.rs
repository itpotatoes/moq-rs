use super::Common;
use crate::{
    pack_header, timestamp_us, HAPTIC_RATE_HZ_V5, HAPTIC_TIER_FULL, HDR, PC_RATE_HZ_V5,
    TRACK_HAPTIC, TRACK_PC,
};
use anyhow::{ensure, Context, Result};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::{
    collections::BTreeMap,
    fs::File,
    io::{BufRead, BufReader, Read, Write},
};

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub(super) enum Kind {
    Tick,
    Pc0,
    Pc1,
    Pc2,
}

pub(super) const TRACKS: [Kind; 4] = [Kind::Tick, Kind::Pc0, Kind::Pc1, Kind::Pc2];
pub(super) const DEADLINE_US: u64 = 250_000;

impl Kind {
    pub fn name(self) -> &'static str {
        match self {
            Self::Tick => "tick",
            Self::Pc0 => "pc0",
            Self::Pc1 => "pc1",
            Self::Pc2 => "pc2",
        }
    }

    pub fn rate(self) -> u64 {
        if self == Self::Tick {
            HAPTIC_RATE_HZ_V5
        } else {
            PC_RATE_HZ_V5
        }
    }

    pub fn pts(self, index: u32) -> u64 {
        timestamp_us(u64::from(index), self.rate())
    }

    fn wire(self) -> (u8, u16) {
        match self {
            Self::Tick => (TRACK_HAPTIC, HAPTIC_TIER_FULL),
            Self::Pc0 => (TRACK_PC, 0),
            Self::Pc1 => (TRACK_PC, 1),
            Self::Pc2 => (TRACK_PC, 2),
        }
    }

    fn event(self, index: u32) -> u32 {
        match self {
            Self::Tick if index % 3 == 0 => index / 3 + 1,
            Self::Tick => 0,
            _ => index + 1,
        }
    }
}

#[derive(Deserialize)]
pub(super) struct Plan {
    run_id: String,
    frames: u32,
    fps: u64,
    tick_hz: u64,
    pub bytes: BTreeMap<Kind, u32>,
    pub seed: u64,
    pub drain_us: u64,
}

#[derive(Serialize, Deserialize, Debug, PartialEq, Eq)]
pub(super) struct Opportunity {
    rec: String,
    run_id: String,
    pub kind: Kind,
    pub index: u32,
    track: Kind,
    pub group: u64,
    object: u64,
    pub ref_us: u64,
    pub bytes: u32,
    pub payload_sha256: String,
    pub pts_us: u64,
    pub event_id: u32,
}

pub(super) type Ledger = BTreeMap<(Kind, u64), Opportunity>;

pub(super) fn hash(payload: &[u8]) -> String {
    format!("{:x}", Sha256::digest(payload))
}

impl Opportunity {
    pub fn header(&self, generated_us: u64) -> [u8; HDR] {
        let (track, tier) = self.kind.wire();
        pack_header(
            track,
            tier,
            self.index,
            self.pts_us,
            self.event_id,
            generated_us,
            self.bytes - HDR as u32,
        )
    }

    // Repeat one seed- and identity-specific block. The varying generation
    // timestamp belongs only to the header, outside this commitment.
    pub fn payload(&self, seed: u64) -> Vec<u8> {
        let block = Sha256::new()
            .chain_update(seed.to_le_bytes())
            .chain_update(self.kind.name())
            .chain_update(self.index.to_le_bytes())
            .finalize();
        let len = self.bytes as usize - HDR;
        let mut bytes = block.repeat(len.div_ceil(block.len()));
        bytes.truncate(len);
        bytes
    }
}

impl Plan {
    pub fn load(common: &Common) -> Result<Self> {
        let plan: Self = serde_json::from_reader(File::open(&common.plan)?)?;
        plan.validate(&common.run_id, common.t0_us)?;
        Ok(plan)
    }

    pub fn validate(&self, run_id: &str, t0_us: u64) -> Result<()> {
        ensure!(self.run_id == run_id, "plan run_id mismatch");
        ensure!(
            self.fps == PC_RATE_HZ_V5 && self.tick_hz == HAPTIC_RATE_HZ_V5,
            "expected 30/90 Hz"
        );
        ensure!(
            self.frames > 0 && self.frames.checked_mul(3).is_some(),
            "invalid frame count"
        );
        for track in TRACKS {
            ensure!(
                self.bytes.get(&track).is_some_and(|&size| size as usize >= HDR),
                "missing or short {} object size", track.name()
            );
        }
        self.end_us(t0_us, self.drain_us.max(DEADLINE_US))?;
        Ok(())
    }

    pub fn end_us(&self, t0_us: u64, drain_us: u64) -> Result<u64> {
        t0_us.checked_add(Kind::Pc0.pts(self.frames))
            .and_then(|t| t.checked_add(drain_us))
            .context("run end overflow")
    }

    // Canonical release order resolves the four opportunities at each anchor.
    pub fn opportunities(&self, t0_us: u64) -> impl Iterator<Item = Opportunity> + '_ {
        let order = (0..self.frames).flat_map(|i| [
            (Kind::Tick, 3 * i),
            (Kind::Pc0, i),
            (Kind::Pc1, i),
            (Kind::Pc2, i),
            (Kind::Tick, 3 * i + 1),
            (Kind::Tick, 3 * i + 2),
        ]);
        order.map(move |(kind, index)| {
            let pts_us = kind.pts(index);
            let mut row = Opportunity {
                rec: "mv_opportunity".to_owned(),
                run_id: self.run_id.clone(),
                kind,
                index,
                track: kind,
                group: u64::from(index),
                object: 0,
                ref_us: t0_us + pts_us,
                bytes: self.bytes[&kind],
                payload_sha256: String::new(),
                pts_us,
                event_id: kind.event(index),
            };
            row.payload_sha256 = hash(&row.payload(self.seed));
            row
        })
    }

    pub fn write_ledger(&self, t0_us: u64, mut out: impl Write) -> Result<Vec<Opportunity>> {
        let mut rows = Vec::new();
        for row in self.opportunities(t0_us) {
            serde_json::to_writer(&mut out, &row)?;
            out.write_all(b"\n")?;
            rows.push(row);
        }
        out.flush()?;
        Ok(rows)
    }

    pub fn read_ledger(&self, t0_us: u64, file: impl Read) -> Result<Ledger> {
        let mut ledger = Ledger::new();
        for line in BufReader::new(file).lines() {
            let row: Opportunity = serde_json::from_str(&line?)?;
            ensure!(
                ledger.insert((row.kind, row.group), row).is_none(),
                "duplicate opportunity"
            );
        }
        ensure!(ledger.len() == self.frames as usize * 6, "incomplete ledger");
        for expected in self.opportunities(t0_us) {
            ensure!(
                ledger.get(&(expected.kind, expected.group)) == Some(&expected),
                "ledger disagrees with plan at {} {}", expected.kind.name(), expected.index
            );
        }
        Ok(ledger)
    }
}
