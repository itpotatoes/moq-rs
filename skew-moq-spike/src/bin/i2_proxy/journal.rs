//! W8 native proxy journal writer: the bounded `emit` that W6 `link::drive`
//! calls. W6 framing (`[seq,op]`, LF, at most 256 B per row, 65,536 rows per
//! shard `proxy.NNNN`) under the W4 proxy category ceiling. Fails closed and
//! sticky on a full budget, a sequence break or an I/O error; never waits on
//! a queue. A failure leaves `proxy.loss` for the guard and the audit.
use crate::participant::decision::Trip;
use std::sync::{Arc,mpsc};
use crate::link::{operation_line, Journal, Op};
use anyhow::{ensure, Context, Result};
use std::{fs::{File, OpenOptions}, io::{BufWriter, Write}, os::unix::fs::OpenOptionsExt, path::{Path, PathBuf}};

/// W4 `storage.LIMITS["proxy"]` (64 MiB), the proxy's whole retained category.
pub const BUDGET: u64 = 64 << 20;
/// Space for capture, facts, markers and allocation rounding on up to 32 shards.
pub const RESERVE: u64 = 256 << 10;
const SHARD: u64 = 65_536;

pub struct Writer {
    dir: PathBuf, loss: PathBuf, file: Option<BufWriter<File>>, rows: u64, bytes: u64, budget: u64,
    failed: bool, shards: u64,
    fallback: Option<File>, marker:Option<File>, trip:Option<Arc<Trip>>,
    /// Rows written per W6 class (data, other), and rows known durable on disk.
    written: [usize; 2], durable: [usize; 2],
}

/// W6's row classes: forwarded data (input, debit, send) and the rest.
fn class(op: &Op) -> usize { usize::from(!matches!(op, Op::Input(..) | Op::Debit(..) | Op::Send(..))) }

impl Writer {
    /// A fresh directory: one attempt, one writer. `loss` is the failure marker
    /// path. `budget` bounds every file of the category directory: rows,
    /// auxiliary files and the `RESERVE` kept for the final record.
    pub fn open(dir: &Path, loss: &Path, budget: u64) -> Result<Self> {
        ensure!(budget <= BUDGET && budget > RESERVE, "proxy budget");
        std::fs::create_dir(dir).context("proxy journal directory")?;
        Ok(Self::in_directory(dir, loss, budget))
    }

    /// Only W6 conduct creates its empty stage directory before the spawn.
    pub fn udp(dir: &Path) -> Self {
        Self::in_directory(dir, &dir.join("proxy.loss"), BUDGET)
    }

    fn in_directory(dir: &Path, loss: &Path, budget: u64) -> Self {
        Self { dir: dir.into(), loss: loss.into(), file: None, rows: 0, bytes: 0, budget: budget - RESERVE,
            failed: false, shards: 0, fallback:None, marker:None, trip:None, written: [0; 2], durable: [0; 2] }
    }

    /// An auxiliary file of the category (e.g. `settings`), counted in the budget.
    pub fn auxiliary(&mut self, name: &str, data: &[u8]) -> Result<()> {
        ensure!(!self.failed && name != "finish" && !name.starts_with("proxy."), "proxy auxiliary file");
        ensure!(self.bytes + data.len() as u64 <= self.budget, "proxy journal budget");
        let mut f = OpenOptions::new().write(true).create_new(true).mode(0o600).open(self.dir.join(name))?;
        f.write_all(data)?;
        f.sync_all()?;
        self.bytes += data.len() as u64;
        Ok(())
    }

    fn sync(&mut self) -> Result<()> {
        if let Some(f) = self.file.as_mut() { f.flush()?; f.get_ref().sync_all()?; }
        File::open(&self.dir)?.sync_all()?;
        self.durable = self.written;
        Ok(())
    }

    fn write(&mut self, seq: usize, op: &Op) -> Result<()> {
        ensure!(!self.failed, "proxy journal already lost");
        ensure!(seq as u64 == self.rows + 1, "proxy journal sequence");
        let line = operation_line(seq, op)?;
        ensure!(self.bytes + line.len() as u64 <= self.budget, "proxy journal budget");
        if self.rows % SHARD == 0 {
            self.sync()?;
            let name = self.dir.join(format!("proxy.{:04}", self.shards));
            let f = OpenOptions::new().write(true).create_new(true).mode(0o600).open(name)?;
            self.file = Some(BufWriter::new(f));
            self.shards += 1;
        }
        self.file.as_mut().context("shard")?.write_all(&line)?;
        self.rows += 1;
        self.bytes += line.len() as u64;
        self.written[class(op)] += 1;
        Ok(())
    }

    /// The `emit` callback. Any failure is sticky and marks `proxy.loss` once.
    pub fn emit(&mut self, seq: usize, op: Op) -> Result<()> {
        let r = self.write(seq, &op);
        if r.is_err() && !self.failed {
            if let Some(t)=&self.trip {t.trigger();}
            self.failed = true;
            // Keep the persisted prefix on disk as failed evidence.
            if self.sync().is_err() { self.durable = self.durable.min(self.written); }
            self.marker=File::create_new(&self.loss).ok();
        }
        r
    }

    /// Flush and seal: rows, bytes (rows and auxiliary files), shards. Any loss,
    /// including a failed final flush or sync, writes the W6 failure-only seal
    /// with the first lost sequence and count into the loss marker, and refuses.
    pub fn seal(mut self, journal: &Journal, run: u64, through: u64) -> Result<(u64, u64, u64)> {
        let synced = self.sync();
        let intact = synced.is_ok() && !self.failed && journal.attempted == journal.persisted
            && self.written == journal.persisted;
        if !intact {
            // Persisted means durable: what the last successful sync covered.
            if let Some(t)=&self.trip {t.trigger();}
            let durable = self.durable;
            let lost = Journal { attempted: journal.attempted, persisted: durable };
            let raw = lost.loss_seal(run, through)?.context("proxy journal loss without a lost row")?;
            let marked = (|| -> Result<()> {
                let mut f=match self.marker.take(){Some(f)=>f,None=>File::create_new(&self.loss)?};
                f.write_all(&raw)?;
                f.sync_all()?;
                File::open(self.loss.parent().context("loss directory")?)?.sync_all()?;
                Ok(())
            })();
            if let Err(e) = marked {
                // Exactly one PIPE_BUF-bounded nonblocking write. The guard
                // owns the independent reserve and syncs it after receiving.
                let pipe=self.fallback.as_mut().context("no proxy loss drain")?;
                ensure!(raw.len()<=512 && pipe.write(&raw)?==raw.len(),"loss scope unproved: {e:#}");
            }
            synced?;
            anyhow::bail!("proxy journal loss");
        }
        ensure!(self.rows == journal.persisted.iter().sum::<usize>() as u64, "proxy journal loss");
        Ok((self.rows, self.bytes, self.shards))
    }
}

/// Service enqueues complete operations only. The consumer owns encoding,
/// file rotation, buffered writes and sync. No media callback flushes a shard.
pub struct Ordered {
    tx:mpsc::SyncSender<(usize,Op)>,
    worker:std::thread::JoinHandle<Writer>,
    trip:Arc<Trip>,
}
impl Ordered {
    // Each 1792-byte W4 slot covers seven complete W6 operations. Queue
    // values inline (no packet body) and charge the full wire bound even
    // though the in-memory representation is smaller.
    pub(crate) const CAPACITY:usize=32768*(1792/256);
    const SIZE_CHECK:()=assert!(std::mem::size_of::<(usize,Op)>()<=128);
    pub fn start(writer:Writer,trip:Arc<Trip>,fallback:Option<File>)->Result<Self>{
        let ()=Self::SIZE_CHECK;
        Self::spawn(writer,trip,fallback,Self::CAPACITY,||{})
    }
    pub(crate) fn spawn(mut writer:Writer,trip:Arc<Trip>,fallback:Option<File>,slots:usize,
        before:impl FnOnce()+Send+'static)->Result<Self>{
        let (tx,rx)=mpsc::sync_channel(slots);
        writer.trip=Some(trip.clone());
        writer.fallback=fallback;
        let worker=std::thread::Builder::new().name("proxy-journal".into()).spawn(move||{
            before();
            for (seq,op) in rx{
                if writer.emit(seq,op).is_err(){break;}
            }
            writer
        })?;
        Ok(Self{tx,worker,trip})
    }
    pub fn emit(&self,seq:usize,op:Op)->Result<()>{
        if self.trip.failed() || self.tx.try_send((seq,op)).is_err(){
            self.trip.trigger();
            anyhow::bail!("proxy queue or writer loss");
        }
        Ok(())
    }
    pub fn seal(self,j:&Journal,run:u64,through:u64)->Result<(u64,u64,u64)>{
        drop(self.tx);
        let w=self.worker.join().map_err(|_|{
            self.trip.trigger();
            anyhow::anyhow!("proxy writer panic")
        })?;
        w.seal(j,run,through)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn w8_b06_double_loss(){
        use std::io::Read;
        let d=tmp();
        let (mut reader,writer)=std::io::pipe().unwrap();
        let mut w=Writer::open(&d.join("proxy"),&d.join("proxy.loss"),BUDGET).unwrap();
        w.fallback=Some(File::from(std::os::fd::OwnedFd::from(writer)));
        w.emit(1,Op::Done(1,2)).unwrap();
        let (file,buf)=w.file.take().unwrap().into_parts();
        drop(file);
        let mut f=BufWriter::new(File::open(d.join("proxy/proxy.0000")).unwrap());
        f.write_all(&buf.unwrap()).unwrap();
        w.file=Some(f);
        std::fs::create_dir(d.join("proxy.loss")).unwrap();
        assert!(w.seal(&Journal{attempted:[0,1],persisted:[0,1]},4,11).is_err());

        let mut raw=Vec::new();
        reader.read_to_end(&mut raw).unwrap();
        assert!(!raw.is_empty(),"loss scope only on stderr");
        crate::participant::golden("proxy.loss",&raw);
        assert_eq!(serde_json::from_slice::<serde_json::Value>(&raw).unwrap(),
            serde_json::json!(["mv.i2.loss.1","0000000000000004","proxy",11,[0,1],[0,0],1,1]));
    }
    #[test]
    fn w8_b07_planned_burst(){
        // i2.capture.burst.census("proxy", 1792). Freeze the consumer
        // before its first operation, then drain the ordered prefix.
        let n=2*16384*5+32;
        let d=tmp();
        crate::participant::decision::init(&d);
        let gate=crate::participant::decision::Decision::open(&d,"0000000000000004").unwrap();
        let trip=Arc::new(Trip::new(gate,"proxy",||11));
        let w=Writer::open(&d.join("proxy"),&d.join("proxy.loss"),BUDGET).unwrap();
        let (tx,rx)=mpsc::channel();
        let worker=Ordered::spawn(w,trip.clone(),None,Ordered::CAPACITY,move||{
            let _=rx.recv_timeout(std::time::Duration::from_secs(10));
        }).unwrap();
        let mut admitted=0;
        for i in 1..=n{
            if worker.emit(i,Op::Interrupt(i as u64,i as u64)).is_err(){break;}
            admitted+=1;
        }
        tx.send(()).unwrap();
        let sealed=worker.seal(&Journal{attempted:[0,n],persisted:[0,admitted]},4,n as u64);
        assert_eq!(admitted,n,"bounded proxy burst");
        assert!(!trip.failed());
        assert_eq!(sealed.unwrap().2,3);
        assert!(Ordered::CAPACITY*256<=32768*1792);
    }
    #[test]
    fn w8_b07_stalled_writer(){
        let d=tmp();
        crate::participant::decision::init(&d);
        let gate=crate::participant::decision::Decision::open(&d,"0000000000000004").unwrap();
        let trip=Arc::new(Trip::new(gate,"proxy",||11));
        let w=Writer::open(&d.join("proxy"),&d.join("proxy.loss"),BUDGET).unwrap();
        let (tx,rx)=mpsc::channel();
        let worker=Ordered::spawn(w,trip.clone(),None,1,move||{
            rx.recv_timeout(std::time::Duration::from_secs(2)).unwrap();
        }).unwrap();
        worker.emit(1,Op::Done(1,2)).unwrap();
        assert!(worker.emit(2,Op::Done(2,3)).is_err() && trip.failed());
        tx.send(()).unwrap();
        assert!(worker.seal(&Journal{attempted:[0,2],persisted:[0,1]},4,11).is_err());
        let raw=std::fs::read(d.join("proxy.loss")).unwrap();
        assert_eq!(serde_json::from_slice::<serde_json::Value>(&raw).unwrap(),
            serde_json::json!(["mv.i2.loss.1","0000000000000004","proxy",11,[0,2],[0,1],2,1]));
    }
    fn tmp() -> PathBuf {
        let d = std::env::temp_dir().join(format!("w8-pj-{}", uuid::Uuid::new_v4()));
        std::fs::create_dir(&d).unwrap();
        d
    }

    #[test]
    fn bounded_emit() {
        let d = tmp();
        let mut w = Writer::open(&d.join("proxy"), &d.join("proxy.loss"), RESERVE + 4096).unwrap();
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
        let mut w = Writer::open(&d.join("proxy"), &d.join("proxy.loss"), RESERVE + 2 * line).unwrap();
        w.emit(1, op.clone()).unwrap();
        w.emit(2, op.clone()).unwrap();
        assert!(w.emit(3, op.clone()).is_err() && d.join("proxy.loss").exists());
        assert!(Writer::open(&d.join("proxy"), &d.join("x"), RESERVE + 1).is_err(), "fresh directory only");
        assert!(Writer::open(&d.join("other"), &d.join("x"), BUDGET + 1).is_err(), "W4 ceiling");
        std::fs::remove_dir_all(&d).unwrap();
    }

    /// F6 (Q14): a failed final flush still leaves the loss seal with the first
    /// lost sequence and count; a budget refusal seals the same way.
    #[test]
    fn final_flush_loss() {
        use crate::link::{Plan, Stage, Profile, Port, Read, Wake, drive};
        struct End;
        impl Port for End {
            fn now(&self) -> u64 { 10 }
            fn receive(&mut self) -> Result<Read> { Ok(Read::Empty) }
            fn send(&mut self, _: usize, _: &[u8]) -> Result<usize> { unreachable!() }
            fn poll(&mut self, _: u64) -> Result<(u64, u64, u64, Wake)> { unreachable!() }
        }
        let plan = Plan::new(Profile::Ample, Stage::Media, 100);
        let d = tmp();
        let mut w = Writer::open(&d.join("proxy"), &d.join("proxy.loss"), RESERVE + 4096).unwrap();
        let mut j = Journal::default();
        drive(&mut End, &plan, 200, &mut j, |_| Ok(true), |i, x| w.emit(i, x)).unwrap();
        // The final buffered row reaches a read-only handle on the same shard.
        let (file, buf) = w.file.take().unwrap().into_parts();
        drop(file);
        let mut f = BufWriter::new(File::open(d.join("proxy/proxy.0000")).unwrap());
        f.write_all(&buf.unwrap()).unwrap();
        w.file = Some(f);
        assert!(w.seal(&j, 4, 11).is_err(), "a failed final flush sealed as intact");
        assert!(d.join("proxy.loss").exists(), "no loss seal after a failed final flush");
        let v: serde_json::Value = serde_json::from_slice(&std::fs::read(d.join("proxy.loss")).unwrap()).unwrap();
        assert_eq!(v, serde_json::json!(["mv.i2.loss.1", "0000000000000004", "proxy", 11, [0, 1], [0, 0], 1, 1]));
        std::fs::remove_dir_all(&d).unwrap();
        // Budget: the refused row is the first lost.
        let d = tmp();
        let mut w = Writer::open(&d.join("proxy"), &d.join("proxy.loss"), RESERVE + 1).unwrap();
        let mut j = Journal::default();
        assert!(drive(&mut End, &plan, 200, &mut j, |_| Ok(true), |i, x| w.emit(i, x)).is_err());
        assert!(w.seal(&j, 4, 11).is_err());
        let raw = std::fs::read(d.join("proxy.loss")).unwrap();
        let v: serde_json::Value = serde_json::from_slice(&raw).unwrap();
        assert_eq!((v[6].as_u64(), v[7].as_u64()), (Some(1), Some(1)));
        std::fs::remove_dir_all(&d).unwrap();
    }

    /// F15: the budget bounds every file of the category: rows, settings and the final record.
    #[test]
    fn category_budget() {
        let d = tmp();
        let row = Op::Done(1, 2);
        let size = operation_line(1, &row).unwrap().len() as u64;
        let mut w = Writer::open(&d.join("proxy"), &d.join("proxy.loss"), RESERVE + size).unwrap();
        w.auxiliary("settings", b"{}").unwrap();
        assert!(w.emit(1, row.clone()).is_err(), "settings and row over the budget");
        std::fs::remove_dir_all(&d).unwrap();
        let d = tmp();
        let mut w = Writer::open(&d.join("proxy"), &d.join("proxy.loss"), RESERVE + size + 2).unwrap();
        w.auxiliary("settings", b"{}").unwrap();
        w.emit(1, row).unwrap();
        let (rows, bytes, shards) = w.seal(&Journal { attempted: [0, 1], persisted: [0, 1] }, 4, 11).unwrap();
        assert_eq!((rows, bytes, shards), (1, size + 2, 1));
        assert!(!d.join("proxy/finish").exists());
        assert!(RESERVE >= (32 + 1) * 4096 + 65536, "rounding and metadata allowance");
        let total = std::fs::read_dir(d.join("proxy")).unwrap().map(|f| f.unwrap().metadata().unwrap().len()).sum::<u64>();
        assert!(total == size + 2, "category {total} B");
        std::fs::remove_dir_all(&d).unwrap();
    }

    include!("journal_checks.rs");
}
