//! W8 native proxy journal writer: the bounded `emit` that W6 `link::drive`
//! calls. W6 framing (`[seq,op]`, LF, at most 256 B per row, 65,536 rows per
//! shard `proxy.NNNN`) under the W4 proxy category ceiling. Fails closed and
//! sticky on a full budget, a sequence break or an I/O error; never waits on
//! a queue. A failure leaves `proxy.loss` for the guard and the audit.
use crate::link::{operation_line, Journal, Op};
use anyhow::{ensure, Context, Result};
use std::{fs::{File, OpenOptions}, io::{BufWriter, Write}, os::unix::fs::OpenOptionsExt, path::{Path, PathBuf}};

/// W4 `storage.LIMITS["proxy"]` (64 MiB), the proxy's whole retained category.
pub const BUDGET: u64 = 64 << 20;
const SHARD: u64 = 65_536;

pub struct Writer {
    dir: PathBuf, loss: PathBuf, file: Option<BufWriter<File>>, rows: u64, bytes: u64, budget: u64,
    failed: bool, shards: u64,
}

impl Writer {
    /// A fresh directory: one attempt, one writer. `loss` is the failure marker path.
    pub fn open(dir: &Path, loss: &Path, budget: u64) -> Result<Self> {
        ensure!(budget <= BUDGET && budget > 0, "proxy budget");
        std::fs::create_dir(dir).context("proxy journal directory")?;
        Ok(Self { dir: dir.into(), loss: loss.into(), file: None, rows: 0, bytes: 0, budget, failed: false, shards: 0 })
    }

    fn write(&mut self, seq: usize, op: &Op) -> Result<()> {
        ensure!(!self.failed, "proxy journal already lost");
        ensure!(seq as u64 == self.rows + 1, "proxy journal sequence");
        let line = operation_line(seq, op)?;
        ensure!(self.bytes + line.len() as u64 <= self.budget, "proxy journal budget");
        if self.rows % SHARD == 0 {
            if let Some(mut f) = self.file.take() { f.flush()?; f.get_ref().sync_all()?; }
            let name = self.dir.join(format!("proxy.{:04}", self.shards));
            let f = OpenOptions::new().write(true).create_new(true).mode(0o600).open(name)?;
            self.file = Some(BufWriter::new(f));
            self.shards += 1;
        }
        self.file.as_mut().context("shard")?.write_all(&line)?;
        self.rows += 1;
        self.bytes += line.len() as u64;
        Ok(())
    }

    /// The `emit` callback. Any failure is sticky and marks `proxy.loss` once.
    pub fn emit(&mut self, seq: usize, op: Op) -> Result<()> {
        let r = self.write(seq, &op);
        if r.is_err() && !self.failed {
            self.failed = true;
            // Keep the persisted prefix on disk as failed evidence.
            if let Some(f) = self.file.as_mut() { let _ = f.flush(); }
            let _ = File::create_new(&self.loss);
        }
        r
    }

    /// Flush and seal: rows, bytes, shards. A lost journal writes the W6
    /// failure-only seal into the loss marker instead and refuses.
    pub fn seal(mut self, journal: &Journal, run: u64, through: u64) -> Result<(u64, u64, u64)> {
        if let Some(mut f) = self.file.take() { f.flush()?; f.get_ref().sync_all()?; }
        File::open(&self.dir)?.sync_all()?;
        if let Some(raw) = journal.loss_seal(run, through)? {
            self.failed = true;
            let mut f = OpenOptions::new().create(true).append(true).open(&self.loss)?;
            f.write_all(&raw)?;
            f.sync_all()?;
        }
        ensure!(!self.failed && self.rows == journal.persisted.iter().sum::<usize>() as u64, "proxy journal loss");
        Ok((self.rows, self.bytes, self.shards))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn tmp() -> PathBuf {
        let d = std::env::temp_dir().join(format!("w8-pj-{}", uuid::Uuid::new_v4()));
        std::fs::create_dir(&d).unwrap();
        d
    }

    #[test]
    fn bounded_emit() {
        let d = tmp();
        let mut w = Writer::open(&d.join("proxy"), &d.join("proxy.loss"), 4096).unwrap();
        let op = Op::Done(1, 2);
        w.emit(1, op.clone()).unwrap();
        assert!(w.emit(3, op.clone()).is_err(), "sequence break");
        assert!(w.failed && d.join("proxy.loss").exists());
        assert!(w.emit(2, op.clone()).is_err(), "sticky");
        let raw = std::fs::read(d.join("proxy/proxy.0000")).unwrap();
        assert_eq!(raw, operation_line(1, &op).unwrap());
        std::fs::remove_dir_all(&d).unwrap();

        // Budget: the row that would exceed it is refused, never truncated.
        let d = tmp();
        let line = operation_line(1, &op).unwrap().len() as u64;
        let mut w = Writer::open(&d.join("proxy"), &d.join("proxy.loss"), 2 * line).unwrap();
        w.emit(1, op.clone()).unwrap();
        w.emit(2, op.clone()).unwrap();
        assert!(w.emit(3, op.clone()).is_err() && d.join("proxy.loss").exists());
        assert!(Writer::open(&d.join("proxy"), &d.join("x"), 1).is_err(), "fresh directory only");
        assert!(Writer::open(&d.join("other"), &d.join("x"), BUDGET + 1).is_err(), "W4 ceiling");
        std::fs::remove_dir_all(&d).unwrap();
    }
}
