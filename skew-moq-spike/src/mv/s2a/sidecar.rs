//! Create-only sidecar evidence next to the decision journal: wake, callback,
//! exposure, state and failure rows, plus an exact, flushed mirror of every
//! submitted batch input (so a failed drain still leaves every input).
use anyhow::{Context, Result};
use mv_chooser::audit::Input;
use serde_json::{json, Value};
use std::{
    fs::File,
    io::{BufWriter, Write},
    path::Path,
};

pub(in crate::mv) struct Sidecar {
    run_id: String,
    events: BufWriter<File>,
    inputs: BufWriter<File>,
    bytes: u64,
}

fn create(path: &Path) -> Result<BufWriter<File>> {
    let file = File::create_new(path).with_context(|| format!("create {}", path.display()))?;
    Ok(BufWriter::new(file))
}

impl Sidecar {
    pub fn new(run_id: &str, events: &Path, inputs: &Path) -> Result<Self> {
        Ok(Self { run_id: run_id.to_owned(), events: create(events)?, inputs: create(inputs)?, bytes: 0 })
    }

    pub fn row(&mut self, mut row: Value) -> Result<()> {
        row["run_id"] = json!(self.run_id);
        row["label"] = json!(super::LABEL);
        let line = serde_json::to_vec(&row)?;
        self.events.write_all(&line)?;
        self.events.write_all(b"\n")?;
        self.bytes += line.len() as u64 + 1;
        Ok(())
    }

    pub fn input(&mut self, batch: u64, input: &Input) -> Result<()> {
        let line = serde_json::to_vec(&json!({"batch":batch, "input":input}))?;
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

    pub fn bytes(&self) -> u64 {
        self.bytes
    }
}
