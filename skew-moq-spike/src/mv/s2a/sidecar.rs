//! Create-only sidecar evidence next to the decision journal: wake, callback,
//! exposure, state and failure rows, plus an exact, flushed mirror of every
//! submitted batch input (so a failed drain still leaves every input).
//!
//! Audit budget (S7/S8): once bound, every write is checked before it is
//! made against `cap` minus a final reserve; the journal's buffered bytes
//! count too. The first breach is returned as an error and switches the
//! sidecar to the reserve, which only cleanup and final rows may use. A
//! breach of the reserve itself is a hard error.
use anyhow::{bail, Context, Result};
use mv_chooser::audit::Input;
use serde_json::{json, Value};
use std::{
    fs::File,
    io::{BufWriter, Write},
    path::Path,
};

pub(in crate::mv) struct Budget {
    pub cap: u64,
    pub final_reserve: u64,
}

pub(in crate::mv) struct Sidecar {
    run_id: String,
    events: File,
    torn: bool,
    inputs: BufWriter<File>,
    /// Sidecar bytes written (events and inputs), including pre-bind rows.
    bytes: u64,
    /// Bytes the decision journal holds (set by its owner after each batch).
    journal_bytes: u64,
    budget: Option<Budget>,
    reserve_mode: bool,
}

fn create(path: &Path) -> Result<BufWriter<File>> {
    let file = File::create_new(path).with_context(|| format!("create {}", path.display()))?;
    Ok(BufWriter::new(file))
}

impl Sidecar {
    pub fn new(run_id: &str, events: &Path, inputs: &Path) -> Result<Self> {
        Ok(Self { run_id: run_id.to_owned(), events: File::create_new(events)?, torn: false, inputs: create(inputs)?, bytes: 0,
            journal_bytes: 0, budget: None, reserve_mode: false })
    }

    /// Bind the audit cap (from the bound profile). Rows written before it
    /// (start, bind refusal) are counted but were not capped.
    pub fn set_budget(&mut self, budget: Budget) {
        self.budget = Some(budget);
    }

    pub fn set_journal_bytes(&mut self, bytes: u64) {
        self.journal_bytes = bytes;
    }

    /// Total audit bytes: sidecar rows, input mirror and the journal.
    pub fn total(&self) -> u64 {
        self.bytes + self.journal_bytes
    }

    /// Remaining bytes before the final reserve (None when unbudgeted).
    pub fn remaining_normal(&self) -> Option<u64> {
        self.budget.as_ref().map(|b| b.cap.saturating_sub(b.final_reserve).saturating_sub(self.total()))
    }

    pub fn reserve_mode(&self) -> bool {
        self.reserve_mode
    }

    /// From now on only cleanup and final rows are written (they may use the reserve).
    pub fn enter_reserve(&mut self) {
        self.reserve_mode = true;
    }

    /// Check a write of `len` bytes (plus `extra` journal bytes) before it is made.
    pub fn admit(&mut self, len: u64) -> Result<()> {
        let Some(b) = &self.budget else { return Ok(()) };
        let after = self.total() + len;
        if !self.reserve_mode && after > b.cap.saturating_sub(b.final_reserve) {
            self.reserve_mode = true;
            bail!("audit storage cap: {after} B would pass the cap {} minus the final reserve {}", b.cap, b.final_reserve);
        }
        if after > b.cap {
            bail!("audit storage cap exhausted including the final reserve ({after} > {} B)", b.cap);
        }
        Ok(())
    }

    pub fn row(&mut self, mut row: Value) -> Result<()> {
        row["run_id"] = json!(self.run_id);
        row["label"] = json!(super::LABEL);
        let mut line = serde_json::to_vec(&row)?;
        line.push(b'\n');
        self.admit(line.len() as u64)?;
        self.append(&line)
    }

    // Budget admission is atomic. File writes are not. Never retry a possibly
    // torn line or append an apparently successful footer behind one.
    fn append(&mut self, line: &[u8]) -> Result<()> {
        if self.torn {
            bail!("event file previously failed");
        }
        if let Err(e) = self.events.write_all(line) {
            self.torn = true;
            return Err(e.into());
        }
        self.bytes += line.len() as u64;
        Ok(())
    }

    /// Reserve the batch first. Remove only the accepted prefix on I/O failure.
    pub fn write_pending(&mut self, rows: &mut Vec<Value>) -> Result<()> {
        let mut lines = Vec::with_capacity(rows.len());
        let mut total = 0u64;
        for row in rows.iter() {
            let mut row = row.clone();
            row["run_id"] = json!(self.run_id);
            row["label"] = json!(super::LABEL);
            let mut line = serde_json::to_vec(&row)?;
            line.push(b'\n');
            total += line.len() as u64;
            lines.push(line);
        }
        self.admit(total)?;
        for (i, line) in lines.iter().enumerate() {
            if let Err(e) = self.append(line) {
                rows.drain(..i);
                return Err(e);
            }
        }
        rows.clear();
        Ok(())
    }

    /// One mirror row per submitted batch input, carrying the run identity
    /// (T1: every evidence file names its run).
    pub fn input(&mut self, batch: u64, input: &Input) -> Result<()> {
        let line = serde_json::to_vec(&json!({"batch":batch, "run_id":self.run_id, "input":input}))?;
        self.admit(line.len() as u64 + 1)?;
        self.inputs.write_all(&line)?;
        self.inputs.write_all(b"\n")?;
        self.inputs.flush()?;
        self.bytes += line.len() as u64 + 1;
        Ok(())
    }

    pub fn flush(&mut self) -> Result<()> {
        self.events.flush()?;
        self.inputs.flush()?;
        Ok(())
    }
}
