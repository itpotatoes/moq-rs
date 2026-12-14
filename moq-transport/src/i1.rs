//! I1 offline-testable handler state. One owner per viewer. The clock is sampled
//! inside the viewer lock. No background timers, protocol IO or async locking.
pub mod dispatch;
pub mod gate;
pub mod record;
pub mod fanout;
mod policy;
pub mod wire;

use gate::Gate;
use policy::{Class, Eligible};
use serde::{Deserialize, Serialize};
use std::sync::Mutex;

pub type Result<T> = std::result::Result<T, &'static str>;

pub fn g(t0: u64, i: usize) -> u64 {
    t0 + i as u64 * 1_000_000 / 30
}

/// Normalized complete record after wire and binding validation.
#[derive(Debug, Copy, Clone, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct Report {
    pub run: u64,
    pub viewer: u8,
    pub j: usize,
    pub mask: u16,
    pub sample_us: u64,
    pub generation_us: u64,
    pub read_us: u64,
}

#[derive(Clone, Copy, Serialize)]
pub struct Commit {
    pub record: Report,
    pub seq: u64,
    pub commit_us: u64,
    pub first_index: usize,
    pub first_us: u64,
}

#[derive(Clone, Serialize)]
pub struct Snapshot {
    pub run: u64,
    pub viewer: u8,
    pub index: usize,
    pub cutoff: u64,
    pub freeze: u64,
    pub seq: u64,
    pub high_water: u64,
    pub eligible: Vec<usize>,
    pub candidate: Option<Commit>,
    pub winner: Option<usize>,
    pub frames: Option<usize>,
    pub freeze_age: Option<u64>,
    pub occupied: u16,
    pub reason: &'static str,
    pub layers: Vec<u8>,
}

pub struct Viewer(Mutex<State>);

pub struct State {
    run: u64,
    viewer: u8,
    t0: u64,
    rows: Vec<u16>,
    history: Vec<Option<Commit>>,
    pub duplicates: usize,
    pub conflicts: usize,
    high_water: u64,
    snapshots: Vec<Snapshot>,
    gate: Gate,
}

impl Viewer {
    pub fn new(run: u64, viewer: u8, t0: u64, rows: Vec<u16>) -> Result<Self> {
        if viewer > 2 || !matches!(rows.len(), 30 | 420) || t0 > u64::MAX-25_000_000 {
            return Err("viewer schedule");
        }
        let drain = g(t0, rows.len()) + 3_000_000;
        Ok(Self(Mutex::new(State {
            run, viewer, t0, history: vec![None;rows.len()], rows,
            duplicates: 0, conflicts: 0, high_water: 0, snapshots: Vec::new(),
            gate: Gate::for_viewer(run, viewer, t0, drain),
        })))
    }

    /// Use a monotonic clock (or virtual clock in tests) at the linearization point.
    pub fn with<T>(&self, f: impl FnOnce(&mut State) -> Result<T>) -> Result<T> {
        let mut state = self.0.lock().map_err(|_| "poisoned viewer")?;
        f(&mut state)
    }
}

impl State {
    pub fn snapshots(&self) -> &[Snapshot] { &self.snapshots }
    pub fn commits(&self) -> &[Option<Commit>] { &self.history }
    pub fn gate(&mut self) -> &mut Gate { &mut self.gate }

    pub fn commit(&mut self, r: Report, now: impl FnOnce() -> u64) -> Result<bool> {
        if r.run != self.run || r.viewer != self.viewer || r.j >= self.rows.len()
            || r.mask.count_ones() != 3 || r.sample_us != g(self.t0,r.j)
            || r.generation_us < r.sample_us || r.generation_us > r.read_us {
            return Err("invalid report");
        }
        let stamp = now();
        if stamp < r.read_us {return Err("commit precedes read");}
        let seq = self.gate.advance(stamp)?;
        if let Some(first) = self.history[r.j] {
            self.duplicates += 1;
            if (first.record.mask, first.record.generation_us) != (r.mask, r.generation_us) {
                self.conflicts += 1;
                return Err("conflicting report");
            }
            return Ok(false);
        }
        self.history[r.j] = Some(Commit {record:r, seq, commit_us:stamp, first_index:r.j+3,
                                        first_us:g(self.t0,r.j+3)});
        self.high_water = seq;
        Ok(true)
    }

    /// Process every due index, even after disconnect or a late wake. Re-sample
    /// per snapshot. Eligibility is always dated at the scheduled cutoff.
    pub fn wake(&mut self, mut now: impl FnMut() -> u64) -> Result<()> {
        while self.snapshots.len() < self.rows.len() {
            let i = self.snapshots.len();
            let cutoff = g(self.t0,i);
            let freeze = now();
            if freeze <= cutoff { self.gate.advance(freeze)?; break; }
            let eligible: Vec<_> = self.history[..i.saturating_sub(2)].iter()
                .flatten().filter(|c| c.commit_us <= cutoff).map(|c| c.record.j).collect();
            let candidate = eligible.last().and_then(|&j| self.history[j]);
            let projection = candidate.map(|c| Eligible {index:c.record.j, mask:c.record.mask});
            let class = if self.viewer == 0 {Class::Slow} else {Class::Fast};
            let occupied = self.rows[i];
            let selection = policy::select(class, i, occupied, projection);
            let seq = self.gate.freeze(i, freeze, &selection.layers)?;
            self.snapshots.push(Snapshot {run:self.run, viewer:self.viewer, index:i, cutoff,
                seq, freeze, high_water:self.high_water, eligible, candidate,
                winner:selection.winner, frames:selection.winner.map(|j| i-j),
                freeze_age:selection.winner.map(|j| freeze-g(self.t0,j)),
                occupied, reason:selection.reason, layers:selection.layers});
        }
        Ok(())
    }
}
