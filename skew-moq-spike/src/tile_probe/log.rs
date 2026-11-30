//! Tile probe (P-T): JSON-lines sink.
//!
//! One writer thread per file. Producers never do I/O and never wait for the
//! disk: a row is stamped, counted and queued in one short step under the
//! enqueue lock, so the order of the queue, and therefore of the file, is the
//! order of the enqueue stamps. Every queued row is written with that stamp
//! as its last key `q`.
//!
//! * Ordinary rows are bounded: when `capacity` rows wait, a further row is
//!   refused and counted (`dropped`). Lifecycle rows (`row_flush`) are never
//!   refused; they keep their place in the order and the file is flushed as
//!   soon as the writer reaches them. Behind a backlog that takes as long as
//!   writing the backlog.
//! * The writer flushes at least once per `flush_interval` and writes a
//!   heartbeat before every periodic flush: `committed_us` (every row whose
//!   enqueue stamp is below it stands before this heartbeat in the file),
//!   `backlog`, `io_errors`, `valid`. These are DIAGNOSTICS: `q` and
//!   `committed_us` are enqueue times, a row is stamped by its producer
//!   before it is queued, and so no bound of what a cut file holds follows
//!   from them (design amendment 4, point 1: absence is concluded only from
//!   a log that was closed cleanly).
//! * Validity is sticky (amendment 4, point 2). After the first failed
//!   write, flush or sync the log is invalid for the rest of the run: the
//!   committed mark stays at the last value that was flushed without error
//!   (it never passes a row that was not written), and every later heartbeat
//!   and the closing row say `valid:false` with the error count.
//! * `close` is one step with respect to producers: a row is either queued
//!   before the close, and then written, or it is counted in `after_close`.
//!   Closing order: flush, sync, then the closing row `log_end` with the
//!   counts so far, then a flush. Nothing is synced after the closing row,
//!   so it never claims fewer errors than happened before it; if its own
//!   write or flush fails, it is kept out of the file and the summary of the
//!   close (`closed:false`) is the evidence.

use std::fs::{File, OpenOptions};
use std::io::{self, BufWriter, Write};
use std::path::Path;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::mpsc::{channel, Receiver, RecvTimeoutError, Sender};
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::{Duration, Instant};

use moq_transport::serve::SubgroupObject;

/// What the writer thread accepts.
pub enum Msg {
    /// One complete JSON object, without the trailing newline.
    Row(String),
    /// One transport object-boundary observation; formatted by the writer
    /// thread so that the transport callback does no formatting.
    Object {
        boundary: &'static str,
        object: Arc<SubgroupObject>,
        alias: u64,
        t_us: u64,
        received: Option<usize>,
    },
    Flush,
    Close,
}

struct Queued {
    /// Stamp taken under the enqueue lock; non-decreasing in queue order.
    t_enq: u64,
    /// Flush the file once this message was written.
    flush: bool,
    msg: Msg,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct LogSummary {
    /// Rows written to the file without error (heartbeats and `log_end` excluded).
    pub rows: u64,
    /// Ordinary rows refused because `capacity` rows were waiting.
    pub dropped: u64,
    /// Failed writes, flushes and syncs, the closing row's own included.
    pub io_errors: u64,
    /// Rows offered after the close: never written. Not zero means that
    /// something still produced rows after the log was declared complete.
    pub after_close: u64,
    /// The closing row was written and flushed without error.
    pub closed: bool,
}

impl LogSummary {
    /// Nothing refused, no I/O error, nothing offered late, and closed.
    pub fn complete(&self) -> bool {
        self.dropped == 0 && self.io_errors == 0 && self.after_close == 0 && self.closed
    }
}

/// The file behind a log: the writer thread's only way to the disk. A trait
/// so that a test can make a write, a flush or a sync fail.
pub trait LogFile: Send {
    /// One complete line, its newline included.
    fn write_line(&mut self, line: &[u8]) -> io::Result<()>;
    fn flush(&mut self) -> io::Result<()>;
    fn sync(&mut self) -> io::Result<()>;
    /// Give the file up without writing what is still buffered.
    fn abandon(self: Box<Self>);
}

struct Disk(BufWriter<File>);

impl LogFile for Disk {
    fn write_line(&mut self, line: &[u8]) -> io::Result<()> {
        self.0.write_all(line)
    }

    fn flush(&mut self) -> io::Result<()> {
        self.0.flush()
    }

    fn sync(&mut self) -> io::Result<()> {
        self.0.get_ref().sync_all()
    }

    fn abandon(self: Box<Self>) {
        // `into_parts` does not flush: a closing row whose flush failed must
        // not reach the file later, when the buffer would be dropped.
        let _ = self.0.into_parts();
    }
}

/// What producers and the writer thread share.
struct Shared {
    /// The enqueue lock; its value is "closed". Stamp, count and send are one
    /// step under it; the writer takes it to read a consistent watermark.
    gate: Mutex<bool>,
    /// Messages queued and not yet taken by the writer.
    queued: AtomicU64,
    dropped: AtomicU64,
    after_close: AtomicU64,
}

impl Shared {
    fn gate(&self) -> MutexGuard<'_, bool> {
        self.gate.lock().unwrap_or_else(|poisoned| poisoned.into_inner())
    }
}

struct Inner {
    /// Dropped with the last handle: the writer then ends on its own.
    tx: Sender<Queued>,
    shared: Arc<Shared>,
    capacity: u64,
    thread: Mutex<Option<std::thread::JoinHandle<WriterEnd>>>,
    /// Held for the whole close, so that a second caller waits for the first.
    summary: Mutex<Option<LogSummary>>,
}

/// Cloneable handle of one log file.
#[derive(Clone)]
pub struct LogSink {
    inner: Arc<Inner>,
}

/// JSON string literal (with quotes) of `text`.
pub fn js(text: &str) -> String {
    serde_json::to_string(text).unwrap_or_else(|_| "\"\"".to_string())
}

/// `null` or the number.
pub fn opt(value: Option<u64>) -> String {
    match value {
        Some(value) => value.to_string(),
        None => "null".to_string(),
    }
}

/// JSON array of numbers.
pub fn arr<T: std::fmt::Display>(values: &[T]) -> String {
    let mut out = String::with_capacity(2 + values.len() * 4);
    out.push('[');
    for (index, value) in values.iter().enumerate() {
        if index > 0 {
            out.push(',');
        }
        out.push_str(&value.to_string());
    }
    out.push(']');
    out
}

fn object_row(boundary: &str, object: &SubgroupObject, alias: u64, t_us: u64, received: Option<usize>) -> String {
    format!(
        "{{\"k\":\"trc\",\"b\":\"{boundary}\",\"track\":{},\"alias\":{alias},\"group\":{},\"subgroup\":{},\"object\":{},\"size\":{},\"bytes\":{},\"t\":{t_us}}}",
        js(&object.group.track.name.to_string_lossy()),
        object.group.group_id,
        object.group.subgroup_id,
        object.object_id,
        object.size,
        opt(received.map(|value| value as u64)),
    )
}

/// What the writer thread reports when it ends.
struct WriterEnd {
    rows: u64,
    io_errors: u64,
    closed: bool,
}

struct Writer {
    file: Box<dyn LogFile>,
    /// One line at a time, so that a row is one write.
    line: Vec<u8>,
    rows: u64,
    /// Failed writes, flushes and syncs. Above zero the log is invalid for
    /// the rest of the run.
    io_errors: u64,
    /// Enqueue stamp of the last message that was written without error.
    last_written_enq: u64,
    /// The committed mark of the last heartbeat that was written and flushed
    /// without error while the log was valid. An invalid log reports this
    /// value for good: the mark never passes a row that was not written.
    safe_commit: u64,
}

impl Writer {
    fn write(&mut self) -> bool {
        match self.file.write_line(&self.line) {
            Ok(()) => true,
            Err(_) => {
                self.io_errors += 1;
                false
            }
        }
    }

    /// A line the writer forms itself (`hb`, `log_end`).
    fn put_line(&mut self, line: &str) -> bool {
        self.line.clear();
        self.line.extend_from_slice(line.as_bytes());
        self.line.push(b'\n');
        self.write()
    }

    /// A queued row, with its enqueue stamp appended as the last key `q`.
    fn put_row(&mut self, row: &str, t_enq: u64) {
        self.line.clear();
        match row.strip_suffix('}') {
            Some(body) => {
                self.line.extend_from_slice(body.as_bytes());
                let _ = write!(self.line, ",\"q\":{t_enq}}}");
            }
            // Not an object: written as it is (nothing in the probe does this).
            None => self.line.extend_from_slice(row.as_bytes()),
        }
        self.line.push(b'\n');
        if self.write() {
            self.rows += 1;
            self.last_written_enq = t_enq;
        }
    }

    fn take(&mut self, item: Queued) -> (bool, bool) {
        let mut flush = item.flush;
        let mut close = false;
        match item.msg {
            Msg::Row(row) => self.put_row(&row, item.t_enq),
            Msg::Object { boundary, object, alias, t_us, received } => {
                let row = object_row(boundary, &object, alias, t_us, received);
                self.put_row(&row, item.t_enq);
            }
            Msg::Flush => flush = true,
            Msg::Close => close = true,
        }
        (flush, close)
    }

    fn flush(&mut self) -> bool {
        match self.file.flush() {
            Ok(()) => true,
            Err(_) => {
                self.io_errors += 1;
                false
            }
        }
    }

    /// The heartbeat and its flush. A valid log reads a fresh committed
    /// mark; an invalid one repeats the last mark it could vouch for.
    fn heartbeat(&mut self, shared: &Shared) {
        let (committed, backlog) = if self.io_errors == 0 {
            watermark(shared, self.last_written_enq)
        } else {
            (self.safe_commit, shared.queued.load(Ordering::SeqCst))
        };
        let beat = format!(
            "{{\"k\":\"hb\",\"t\":{},\"rows\":{},\"dropped\":{},\"backlog\":{backlog},\"committed_us\":{committed},\"io_errors\":{},\"valid\":{}}}",
            skew_moq::now_us(),
            self.rows,
            shared.dropped.load(Ordering::SeqCst),
            self.io_errors,
            self.io_errors == 0
        );
        let written = self.put_line(&beat);
        let flushed = self.flush();
        if written && flushed && self.io_errors == 0 {
            self.safe_commit = committed;
        }
    }
}

/// `(committed_us, backlog)`, read under the enqueue lock. With an empty
/// queue every row stamped so far was taken and written by the caller, so the
/// present instant is the mark; otherwise it is the stamp of the last row
/// written (stamps do not decrease along the queue).
fn watermark(shared: &Shared, last_written_enq: u64) -> (u64, u64) {
    let _gate = shared.gate();
    let backlog = shared.queued.load(Ordering::SeqCst);
    let committed = if backlog == 0 { skew_moq::now_us() } else { last_written_enq };
    (committed, backlog)
}

fn writer_loop(
    file: Box<dyn LogFile>,
    rx: Receiver<Queued>,
    shared: Arc<Shared>,
    flush_interval: Duration,
    stall_per_row: Duration,
) -> WriterEnd {
    let mut writer =
        Writer { file, line: Vec::with_capacity(512), rows: 0, io_errors: 0, last_written_enq: 0, safe_commit: 0 };
    // Heartbeats are periodic on their own; a flush on request does not move them.
    let mut last_beat = Instant::now();
    let mut open = true;
    while open {
        let wait = flush_interval.saturating_sub(last_beat.elapsed());
        let mut flush_now = false;
        match rx.recv_timeout(wait) {
            Ok(item) => {
                shared.queued.fetch_sub(1, Ordering::SeqCst);
                let (flush, close) = writer.take(item);
                flush_now = flush;
                open = !close;
                if !stall_per_row.is_zero() {
                    std::thread::sleep(stall_per_row); // tests only: a writer that falls behind
                }
            }
            Err(RecvTimeoutError::Timeout) => {}
            Err(RecvTimeoutError::Disconnected) => open = false,
        }
        if !open {
            break;
        }
        if last_beat.elapsed() >= flush_interval {
            writer.heartbeat(&shared); // flushes
            last_beat = Instant::now();
        } else if flush_now {
            writer.flush();
        }
    }
    // `Close` is the last message by construction; after a disconnect (every
    // handle dropped without a close) whatever is still queued is written.
    while let Ok(item) = rx.try_recv() {
        shared.queued.fetch_sub(1, Ordering::SeqCst);
        writer.take(item);
    }
    // Everything before the closing row is flushed and synced first, so that
    // the closing row states every error that happened before it.
    writer.flush();
    if writer.file.sync().is_err() {
        writer.io_errors += 1;
    }
    let end = format!(
        "{{\"k\":\"log_end\",\"t\":{},\"rows\":{},\"dropped\":{},\"io_errors\":{},\"valid\":{}}}",
        skew_moq::now_us(),
        writer.rows,
        shared.dropped.load(Ordering::SeqCst),
        writer.io_errors,
        writer.io_errors == 0
    );
    let closed = writer.put_line(&end) && writer.flush();
    if !closed {
        // Its own write or flush failed: the row must not reach the file
        // later with a count that is no longer true.
        writer.file.abandon();
    }
    WriterEnd { rows: writer.rows, io_errors: writer.io_errors, closed }
}

impl LogSink {
    /// Create-only: an existing file is never overwritten.
    pub fn create(path: &Path, capacity: usize, flush_interval: Duration) -> std::io::Result<Self> {
        Self::create_inner(path, capacity, flush_interval, Duration::ZERO)
    }

    /// Tests: a writer that sleeps after every message, so that it falls behind.
    #[cfg(test)]
    pub fn create_stalled(path: &Path, capacity: usize, flush_interval: Duration, stall_per_row: Duration) -> std::io::Result<Self> {
        Self::create_inner(path, capacity, flush_interval, stall_per_row)
    }

    /// Tests: a file whose writes, flushes or sync fail as `faults` says.
    #[cfg(test)]
    pub fn create_faulty(path: &Path, capacity: usize, flush_interval: Duration, faults: Arc<tests::Faults>) -> std::io::Result<Self> {
        let file = OpenOptions::new().write(true).create_new(true).open(path)?;
        let file = Box::new(tests::Faulty { inner: Disk(BufWriter::with_capacity(1 << 20, file)), faults });
        Self::start(file, capacity, flush_interval, Duration::ZERO)
    }

    fn create_inner(path: &Path, capacity: usize, flush_interval: Duration, stall_per_row: Duration) -> std::io::Result<Self> {
        let file = OpenOptions::new().write(true).create_new(true).open(path)?;
        Self::start(Box::new(Disk(BufWriter::with_capacity(1 << 20, file))), capacity, flush_interval, stall_per_row)
    }

    fn start(file: Box<dyn LogFile>, capacity: usize, flush_interval: Duration, stall_per_row: Duration) -> std::io::Result<Self> {
        let (tx, rx) = channel::<Queued>();
        let shared = Arc::new(Shared {
            gate: Mutex::new(false),
            queued: AtomicU64::new(0),
            dropped: AtomicU64::new(0),
            after_close: AtomicU64::new(0),
        });
        let for_thread = shared.clone();
        let handle = std::thread::Builder::new()
            .name("tile-probe-log".to_string())
            .spawn(move || writer_loop(file, rx, for_thread, flush_interval, stall_per_row))?;
        let inner = Arc::new(Inner {
            tx,
            shared,
            capacity: capacity.max(16) as u64,
            thread: Mutex::new(Some(handle)),
            summary: Mutex::new(None),
        });
        Ok(Self { inner })
    }

    /// Stamp, count and queue in one step. `keep`: never refused for a full
    /// queue. Returns whether the message was queued.
    fn offer(&self, msg: Msg, flush: bool, keep: bool) -> bool {
        let shared = &self.inner.shared;
        let closed = shared.gate();
        if *closed {
            shared.after_close.fetch_add(1, Ordering::SeqCst);
            return false;
        }
        if !keep && shared.queued.load(Ordering::SeqCst) >= self.inner.capacity {
            shared.dropped.fetch_add(1, Ordering::SeqCst);
            return false;
        }
        let item = Queued { t_enq: skew_moq::now_us(), flush, msg };
        shared.queued.fetch_add(1, Ordering::SeqCst);
        if self.inner.tx.send(item).is_err() {
            // The writer thread is gone (it never leaves before a close).
            shared.queued.fetch_sub(1, Ordering::SeqCst);
            shared.dropped.fetch_add(1, Ordering::SeqCst);
            return false;
        }
        true
    }

    /// Offer one row; never blocks on I/O. Refused and counted when
    /// `capacity` rows wait.
    pub fn row(&self, row: String) {
        self.offer(Msg::Row(row), false, false);
    }

    /// A lifecycle row the runner waits for: never refused, written in its
    /// place of the order, and the file is flushed when the writer reaches it.
    pub fn row_flush(&self, row: String) {
        self.offer(Msg::Row(row), true, true);
    }

    /// Offer one transport object-boundary observation; never blocks on I/O.
    pub fn object(&self, boundary: &'static str, object: &Arc<SubgroupObject>, alias: u64, t_us: u64, received: Option<usize>) {
        self.offer(Msg::Object { boundary, object: object.clone(), alias, t_us, received }, false, false);
    }

    /// Ask for a flush once everything queued so far was written. Not a row:
    /// after the close it is ignored and not counted.
    pub fn flush(&self) {
        let shared = &self.inner.shared;
        let closed = shared.gate();
        if *closed {
            return;
        }
        shared.queued.fetch_add(1, Ordering::SeqCst);
        let item = Queued { t_enq: skew_moq::now_us(), flush: true, msg: Msg::Flush };
        if self.inner.tx.send(item).is_err() {
            shared.queued.fetch_sub(1, Ordering::SeqCst);
        }
    }

    /// Ordinary rows refused so far because the queue was full.
    pub fn dropped(&self) -> u64 {
        self.inner.shared.dropped.load(Ordering::SeqCst)
    }

    /// Rows offered after the close so far.
    pub fn after_close(&self) -> u64 {
        self.inner.shared.after_close.load(Ordering::SeqCst)
    }

    /// Messages queued and not yet taken by the writer.
    pub fn backlog(&self) -> u64 {
        self.inner.shared.queued.load(Ordering::SeqCst)
    }

    /// Write everything queued, flush, sync, write the `log_end` row, flush
    /// it and join the writer thread. One step with respect to producers: a
    /// row offered later is counted in `after_close`. Idempotent; the summary
    /// of a later call carries the `after_close` count of that moment.
    pub fn close(&self) -> LogSummary {
        let mut slot = self.inner.summary.lock().unwrap_or_else(|poisoned| poisoned.into_inner());
        if let Some(summary) = *slot {
            return LogSummary { after_close: self.after_close(), ..summary };
        }
        {
            let mut closed = self.inner.shared.gate();
            if !*closed {
                *closed = true;
                self.inner.shared.queued.fetch_add(1, Ordering::SeqCst);
                let close = Queued { t_enq: skew_moq::now_us(), flush: false, msg: Msg::Close };
                if self.inner.tx.send(close).is_err() {
                    self.inner.shared.queued.fetch_sub(1, Ordering::SeqCst);
                }
            }
            // The enqueue lock is released here, before the join: the writer
            // takes it at every heartbeat.
        }
        let handle = self.inner.thread.lock().unwrap_or_else(|poisoned| poisoned.into_inner()).take();
        let lost = WriterEnd { rows: 0, io_errors: 1, closed: false };
        let end = match handle {
            Some(handle) => handle.join().unwrap_or(lost),
            None => lost,
        };
        let summary = LogSummary {
            rows: end.rows,
            dropped: self.dropped(),
            io_errors: end.io_errors,
            after_close: self.after_close(),
            closed: end.closed,
        };
        *slot = Some(summary);
        summary
    }
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::AtomicBool;

    use super::*;

    /// Which calls of a test file fail. Every fault is one shot: the storage
    /// "recovers" afterwards, which is the case a sticky state is for.
    #[derive(Default)]
    pub struct Faults {
        /// Fail the write of the first line that contains this text.
        pub write_containing: Mutex<Option<String>>,
        /// Fail the first flush that follows a line containing this text.
        pub flush_after: Mutex<Option<String>>,
        /// Fail the next sync.
        pub sync: AtomicBool,
        armed_flush: AtomicBool,
    }

    pub struct Faulty {
        pub inner: Disk,
        pub faults: Arc<Faults>,
    }

    fn injected(what: &str) -> io::Error {
        io::Error::other(format!("injected {what} failure"))
    }

    impl LogFile for Faulty {
        fn write_line(&mut self, line: &[u8]) -> io::Result<()> {
            let text = String::from_utf8_lossy(line);
            let mut fail = self.faults.write_containing.lock().unwrap();
            if fail.as_ref().is_some_and(|marker| text.contains(marker.as_str())) {
                *fail = None;
                return Err(injected("write"));
            }
            drop(fail);
            let mut after = self.faults.flush_after.lock().unwrap();
            if after.as_ref().is_some_and(|marker| text.contains(marker.as_str())) {
                *after = None;
                self.faults.armed_flush.store(true, Ordering::SeqCst);
            }
            self.inner.write_line(line)
        }

        fn flush(&mut self) -> io::Result<()> {
            if self.faults.armed_flush.swap(false, Ordering::SeqCst) {
                return Err(injected("flush"));
            }
            self.inner.flush()
        }

        fn sync(&mut self) -> io::Result<()> {
            if self.faults.sync.swap(false, Ordering::SeqCst) {
                return Err(injected("sync"));
            }
            self.inner.sync()
        }

        fn abandon(self: Box<Self>) {
            Box::new(self.inner).abandon();
        }
    }

    fn temp(name: &str) -> std::path::PathBuf {
        std::env::temp_dir().join(format!(
            "tile-probe-log-{name}-{}-{}.jsonl",
            std::process::id(),
            skew_moq::now_us()
        ))
    }

    /// Complete lines only: a cut file may end inside a row.
    fn parse(text: &str) -> Vec<serde_json::Value> {
        let complete = match text.rfind('\n') {
            Some(end) => &text[..end],
            None => "",
        };
        complete
            .lines()
            .map(|line| serde_json::from_str(line).unwrap_or_else(|e| panic!("bad row {line}: {e}")))
            .collect()
    }

    fn lines(path: &Path) -> Vec<serde_json::Value> {
        parse(&std::fs::read_to_string(path).unwrap())
    }

    fn num(row: &serde_json::Value, key: &str) -> u64 {
        row[key].as_u64().unwrap_or_else(|| panic!("no integer '{key}' in {row}"))
    }

    /// The file as it is once it satisfies `ready` (a handshake on what the
    /// writer has flushed, bounded; no fixed sleep).
    fn file_when(path: &Path, what: &str, ready: impl Fn(&[serde_json::Value]) -> bool) -> String {
        let deadline = Instant::now() + Duration::from_secs(20);
        loop {
            let text = std::fs::read_to_string(path).unwrap();
            if ready(&parse(&text)) {
                return text;
            }
            assert!(Instant::now() < deadline, "the file never showed: {what}");
            std::thread::sleep(Duration::from_millis(2));
        }
    }

    fn beats(rows: &[serde_json::Value]) -> Vec<&serde_json::Value> {
        rows.iter().filter(|row| row["k"] == "hb").collect()
    }

    const CLEAN: LogSummary = LogSummary { rows: 0, dropped: 0, io_errors: 0, after_close: 0, closed: true };

    #[test]
    fn rows_are_written_in_order_with_their_enqueue_stamp_and_the_log_ends_with_log_end() {
        let path = temp("order");
        let sink = LogSink::create(&path, 1024, Duration::from_millis(50)).unwrap();
        let before = skew_moq::now_us();
        for index in 0..100u64 {
            sink.row(format!("{{\"k\":\"x\",\"i\":{index}}}"));
        }
        let after = skew_moq::now_us();
        let summary = sink.close();
        assert_eq!(summary, LogSummary { rows: 100, ..CLEAN });
        assert!(summary.complete());
        assert_eq!(sink.close(), summary, "close is idempotent");
        let rows = lines(&path);
        let data: Vec<&serde_json::Value> = rows.iter().filter(|row| row["k"] == "x").collect();
        assert_eq!(data.iter().map(|row| num(row, "i")).collect::<Vec<_>>(), (0..100).collect::<Vec<_>>());
        // `q` is the enqueue stamp: inside the offering interval and never decreasing.
        let stamps: Vec<u64> = data.iter().map(|row| num(row, "q")).collect();
        assert!(stamps.windows(2).all(|pair| pair[0] <= pair[1]));
        assert!(before <= stamps[0] && stamps[99] <= after);
        let last = rows.last().unwrap();
        assert_eq!(last["k"], "log_end");
        assert_eq!((num(last, "rows"), num(last, "dropped"), num(last, "io_errors"), last["valid"].as_bool()), (100, 0, 0, Some(true)));
        std::fs::remove_file(path).unwrap();
    }

    #[test]
    fn create_refuses_an_existing_file() {
        let path = temp("create-only");
        let sink = LogSink::create(&path, 16, Duration::from_millis(50)).unwrap();
        sink.close();
        assert!(LogSink::create(&path, 16, Duration::from_millis(50)).is_err());
        std::fs::remove_file(path).unwrap();
    }

    #[test]
    fn rows_after_close_are_counted_apart_and_not_written() {
        let path = temp("after-close");
        let sink = LogSink::create(&path, 16, Duration::from_millis(50)).unwrap();
        sink.row("{\"k\":\"x\"}".to_string());
        assert_eq!(sink.close(), LogSummary { rows: 1, ..CLEAN });
        sink.row("{\"k\":\"late\"}".to_string());
        sink.row_flush("{\"k\":\"late\"}".to_string());
        assert_eq!((sink.dropped(), sink.after_close()), (0, 2), "a late row is not a queue drop");
        let later = sink.close();
        assert_eq!(later.after_close, 2, "a later summary carries the late rows");
        assert!(!later.complete(), "and is no longer the summary of a complete log");
        let rows = lines(&path);
        assert!(rows.iter().all(|row| row["k"] != "late"));
        assert_eq!(rows.last().unwrap()["k"], "log_end");
        std::fs::remove_file(path).unwrap();
    }

    #[test]
    fn an_idle_heartbeat_commits_up_to_its_own_instant() {
        let path = temp("heartbeat");
        let sink = LogSink::create(&path, 16, Duration::from_millis(20)).unwrap();
        sink.row_flush("{\"k\":\"x\"}".to_string());
        // Readable before the close: the flushes already happened.
        let before = parse(&file_when(&path, "two heartbeats after the row", |rows| {
            rows.iter().position(|row| row["k"] == "x").is_some_and(|at| beats(&rows[at..]).len() >= 2)
        }));
        let x = before.iter().find(|row| row["k"] == "x").expect("the lifecycle row was flushed");
        let after_row: Vec<&serde_json::Value> = beats(&before).into_iter().filter(|beat| num(beat, "t") > num(x, "q")).collect();
        assert!(after_row.len() >= 2, "periodic heartbeats");
        for beat in &after_row {
            assert_eq!((num(beat, "backlog"), num(beat, "io_errors"), beat["valid"].as_bool()), (0, 0, Some(true)));
            assert!(num(beat, "committed_us") > num(x, "q"), "nothing waits: committed up to the heartbeat");
            assert!(num(beat, "committed_us") <= num(beat, "t"), "read before the heartbeat's own instant");
        }
        let all = beats(&before);
        assert!(all.windows(2).all(|pair| num(pair[0], "committed_us") <= num(pair[1], "committed_us")));
        sink.close();
        std::fs::remove_file(path).unwrap();
    }

    /// F01: a writer that is behind. What a forced termination would leave is
    /// the file as it is read while the backlog exists. The heartbeat's `t`
    /// is then later than rows that are not in the file, and `committed_us`
    /// is not. (A diagnostic of the queue; no bound of event times.)
    #[test]
    fn behind_a_backlog_the_heartbeat_commits_only_what_the_file_holds() {
        let path = temp("backlog");
        let sink =
            LogSink::create_stalled(&path, 4096, Duration::from_millis(20), Duration::from_millis(2)).unwrap();
        for index in 0..300u64 {
            sink.row(format!("{{\"k\":\"x\",\"i\":{index}}}"));
        }
        // The file at the "termination": a heartbeat that says rows waited, with rows before it.
        let cut = file_when(&path, "a heartbeat with a backlog after some rows", |rows| {
            rows.iter().any(|row| row["k"] == "x") && beats(rows).last().is_some_and(|beat| num(beat, "backlog") > 0)
        });
        let summary = sink.close();
        assert_eq!((summary.rows, summary.dropped), (300, 0));
        let whole = lines(&path);
        let cut_rows = parse(&cut);
        let held: std::collections::BTreeSet<u64> =
            cut_rows.iter().filter(|row| row["k"] == "x").map(|row| num(row, "i")).collect();
        let beat = cut_rows.iter().rev().find(|row| row["k"] == "hb").expect("a heartbeat was flushed");
        assert!(num(beat, "backlog") > 0, "the heartbeat says that rows waited");
        let absent: Vec<&serde_json::Value> =
            whole.iter().filter(|row| row["k"] == "x" && !held.contains(&num(row, "i"))).collect();
        assert!(!absent.is_empty(), "rows were queued and not in the file");
        let first_absent = absent.iter().map(|row| num(row, "q")).min().unwrap();
        // Read as a bound, `hb.t` would call rows "missing" that were only queued.
        assert!(num(beat, "t") > first_absent, "hb.t lies beyond rows that the file does not hold");
        // The mark does not: nothing enqueued before it is absent, and
        // everything enqueued before it stands before the heartbeat.
        assert!(num(beat, "committed_us") <= first_absent);
        let position = cut_rows.iter().position(|row| std::ptr::eq(row, beat)).unwrap();
        for row in whole.iter().filter(|row| row["k"] == "x" && num(row, "q") < num(beat, "committed_us")) {
            let at = cut_rows.iter().position(|held| held["k"] == "x" && held["i"] == row["i"]);
            assert!(at.is_some_and(|at| at < position), "row {row} is committed by the heartbeat");
        }
        std::fs::remove_file(path).unwrap();
    }

    /// F01: a lifecycle row is never refused; an ordinary row is, and is counted.
    #[test]
    fn a_full_queue_refuses_ordinary_rows_and_never_a_lifecycle_row() {
        let path = temp("full");
        let sink = LogSink::create_stalled(&path, 16, Duration::from_millis(20), Duration::from_millis(1)).unwrap();
        for index in 0..400u64 {
            sink.row(format!("{{\"k\":\"x\",\"i\":{index}}}"));
            if index % 8 == 0 {
                sink.row_flush(format!("{{\"k\":\"life\",\"i\":{index}}}"));
            }
        }
        let summary = sink.close();
        let rows = lines(&path);
        let life: Vec<u64> = rows.iter().filter(|row| row["k"] == "life").map(|row| num(row, "i")).collect();
        assert_eq!(life, (0..400).step_by(8).collect::<Vec<_>>(), "every lifecycle row, in order");
        let ordinary = rows.iter().filter(|row| row["k"] == "x").count() as u64;
        assert!(summary.dropped > 0, "the queue was full");
        assert!(!summary.complete(), "a log that refused rows is not complete");
        assert_eq!(ordinary + summary.dropped, 400, "written or counted, nothing else");
        assert_eq!(summary.rows, ordinary + 50);
        let end = rows.last().unwrap();
        assert_eq!((end["k"].as_str(), num(end, "dropped")), (Some("log_end"), summary.dropped));
        // File order is enqueue order for both kinds together.
        let stamps: Vec<u64> = rows.iter().filter(|row| row["q"].is_u64()).map(|row| num(row, "q")).collect();
        assert!(stamps.windows(2).all(|pair| pair[0] <= pair[1]));
        std::fs::remove_file(path).unwrap();
    }

    /// F05: producers racing the close. Every offered row is written before
    /// `log_end` or counted; none vanishes and none follows `log_end`.
    #[test]
    fn a_close_racing_producers_loses_no_row_silently() {
        for round in 0..20 {
            let path = temp(&format!("race-{round}"));
            let sink = LogSink::create(&path, 1 << 16, Duration::from_millis(20)).unwrap();
            let offered = Arc::new(AtomicU64::new(0));
            let producers: Vec<_> = (0..4)
                .map(|thread| {
                    let (sink, offered) = (sink.clone(), offered.clone());
                    std::thread::spawn(move || {
                        for index in 0..3_000u64 {
                            sink.row(format!("{{\"k\":\"x\",\"th\":{thread},\"i\":{index}}}"));
                            offered.fetch_add(1, Ordering::SeqCst);
                        }
                    })
                })
                .collect();
            std::thread::sleep(Duration::from_micros(300 + 100 * round));
            let summary = sink.close();
            for producer in producers {
                producer.join().unwrap();
            }
            let rows = lines(&path);
            let written = rows.iter().filter(|row| row["k"] == "x").count() as u64;
            assert_eq!(rows.last().unwrap()["k"], "log_end", "nothing follows log_end");
            assert_eq!(summary.rows, written);
            assert_eq!(
                written + sink.dropped() + sink.after_close(),
                offered.load(Ordering::SeqCst),
                "round {round}: written, refused or counted as late"
            );
            std::fs::remove_file(path).unwrap();
        }
    }

    /// N02: one row cannot be written and the storage recovers. The log is
    /// invalid from then on: the committed mark stays at the value of the
    /// last valid heartbeat, which was formed before the missing row was
    /// taken, and every later heartbeat, the closing row and the summary say
    /// that the log is invalid.
    #[test]
    fn a_failed_row_write_freezes_the_committed_mark_and_makes_the_log_invalid_for_good() {
        let path = temp("write-fault");
        let faults = Arc::new(Faults::default());
        let sink = LogSink::create_faulty(&path, 1024, Duration::from_millis(20), faults.clone()).unwrap();
        for index in 0..5u64 {
            sink.row(format!("{{\"k\":\"x\",\"i\":{index}}}"));
        }
        file_when(&path, "a heartbeat after row 4", |rows| {
            rows.iter().position(|row| row["k"] == "x" && row["i"] == 4).is_some_and(|at| !beats(&rows[at..]).is_empty())
        });
        *faults.write_containing.lock().unwrap() = Some("\"i\":7,".to_string());
        for index in 5..10u64 {
            sink.row(format!("{{\"k\":\"x\",\"i\":{index}}}"));
        }
        // The storage has "recovered": rows 8 and 9 and later heartbeats are written.
        file_when(&path, "two heartbeats after row 9", |rows| {
            rows.iter().position(|row| row["k"] == "x" && row["i"] == 9).is_some_and(|at| beats(&rows[at..]).len() >= 2)
        });
        let summary = sink.close();
        let rows = lines(&path);
        std::fs::remove_file(&path).unwrap();

        let present: Vec<u64> = rows.iter().filter(|row| row["k"] == "x").map(|row| num(row, "i")).collect();
        assert_eq!(present, vec![0, 1, 2, 3, 4, 5, 6, 8, 9], "row 7 is the one that is missing");
        let at = |index: u64| rows.iter().position(|row| row["k"] == "x" && row["i"] == index).unwrap();
        // Every valid heartbeat was formed before the failure, so it stands
        // before row 8; every heartbeat after row 8 is invalid, for good.
        let last_valid = rows.iter().rposition(|row| row["k"] == "hb" && row["valid"] == true).expect("a valid heartbeat");
        assert!(last_valid < at(8), "a heartbeat called the log valid after a row was lost");
        let vouched = num(&rows[last_valid], "committed_us");
        assert!(vouched <= num(&rows[at(8)], "q"));
        let invalid: Vec<&serde_json::Value> = beats(&rows[at(8)..]);
        assert!(invalid.len() >= 2);
        for beat in &invalid {
            assert_eq!((beat["valid"].as_bool(), num(beat, "io_errors")), (Some(false), 1), "{beat}");
            // Rows 8 and 9 stand in the file, yet the mark has not moved
            // past the gap: it is the mark of the last valid heartbeat.
            assert_eq!(num(beat, "committed_us"), vouched, "the committed mark moved in an invalid log: {beat}");
        }
        let end = rows.last().unwrap();
        assert_eq!((end["k"].as_str(), num(end, "io_errors"), end["valid"].as_bool(), num(end, "rows")), (Some("log_end"), 1, Some(false), 9));
        assert_eq!(summary, LogSummary { rows: 9, io_errors: 1, ..CLEAN });
        assert!(!summary.complete());
    }

    /// N02: a failed flush has the same lasting effect.
    #[test]
    fn a_failed_flush_makes_the_log_invalid_for_good() {
        let path = temp("flush-fault");
        let faults = Arc::new(Faults::default());
        *faults.flush_after.lock().unwrap() = Some("\"i\":2,".to_string());
        let sink = LogSink::create_faulty(&path, 1024, Duration::from_millis(20), faults).unwrap();
        for index in 0..3u64 {
            sink.row(format!("{{\"k\":\"x\",\"i\":{index}}}"));
        }
        let seen = parse(&file_when(&path, "two invalid heartbeats", |rows| {
            beats(rows).iter().filter(|beat| beat["valid"] == false).count() >= 2
        }));
        let invalid: Vec<&serde_json::Value> = beats(&seen).into_iter().filter(|beat| beat["valid"] == false).collect();
        assert!(invalid.iter().all(|beat| num(beat, "io_errors") == 1));
        assert!(invalid.windows(2).all(|pair| pair[0]["committed_us"] == pair[1]["committed_us"]), "the mark does not move any more");
        let summary = sink.close();
        let rows = lines(&path);
        std::fs::remove_file(&path).unwrap();
        let end = rows.last().unwrap();
        assert_eq!((end["k"].as_str(), num(end, "io_errors"), end["valid"].as_bool()), (Some("log_end"), 1, Some(false)));
        assert_eq!(summary, LogSummary { rows: 3, io_errors: 1, ..CLEAN });
    }

    /// N02: the sync happens before the closing row is formed, so a failed
    /// sync is in the closing row itself, not only in the summary.
    #[test]
    fn a_failed_sync_is_stated_by_the_closing_row_and_the_summary() {
        let path = temp("sync-fault");
        let faults = Arc::new(Faults::default());
        faults.sync.store(true, Ordering::SeqCst);
        let sink = LogSink::create_faulty(&path, 1024, Duration::from_millis(50), faults).unwrap();
        sink.row("{\"k\":\"x\",\"i\":0}".to_string());
        let summary = sink.close();
        let rows = lines(&path);
        std::fs::remove_file(&path).unwrap();
        let end = rows.last().unwrap();
        assert_eq!((end["k"].as_str(), num(end, "io_errors"), end["valid"].as_bool()), (Some("log_end"), 1, Some(false)));
        assert_eq!(summary, LogSummary { rows: 1, io_errors: 1, ..CLEAN });
        assert!(!summary.complete());
    }

    /// N02: a closing row whose own write or flush fails does not stand in
    /// the file with a count that is no longer true; the summary of the
    /// close is then the evidence.
    #[test]
    fn a_closing_row_that_cannot_be_written_or_flushed_is_not_in_the_file() {
        for (name, write_fault) in [("end-write-fault", true), ("end-flush-fault", false)] {
            let path = temp(name);
            let faults = Arc::new(Faults::default());
            let marker = Some("\"k\":\"log_end\"".to_string());
            if write_fault {
                *faults.write_containing.lock().unwrap() = marker;
            } else {
                *faults.flush_after.lock().unwrap() = marker;
            }
            let sink = LogSink::create_faulty(&path, 1024, Duration::from_millis(50), faults).unwrap();
            sink.row("{\"k\":\"x\",\"i\":0}".to_string());
            let summary = sink.close();
            let rows = lines(&path);
            std::fs::remove_file(&path).unwrap();
            assert!(rows.iter().any(|row| row["k"] == "x"), "{name}: the row before the close is in the file");
            assert!(rows.iter().all(|row| row["k"] != "log_end"), "{name}: a closing row that claims zero errors: {rows:?}");
            assert_eq!(summary, LogSummary { rows: 1, io_errors: 1, closed: false, ..CLEAN }, "{name}");
            assert!(!summary.complete());
        }
    }

    #[test]
    fn json_helpers() {
        assert_eq!(js("a\"b"), "\"a\\\"b\"");
        assert_eq!(opt(None), "null");
        assert_eq!(opt(Some(7)), "7");
        assert_eq!(arr::<u64>(&[]), "[]");
        assert_eq!(arr(&[1u64, 2, 3]), "[1,2,3]");
    }
}
