//! Tile probe (P-T): JSON-lines sink with a committed-prefix watermark.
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
//! * The writer flushes at least once per `flush_interval` (B8: at least once
//!   per second) and writes a heartbeat before every periodic flush. The
//!   heartbeat's `t` is the writer's clock and is NOT a bound of what the
//!   file holds. Its `committed_us` is: every row whose enqueue stamp is
//!   below it stands before this heartbeat in the file (unless it was counted
//!   in `dropped`). `backlog` is the number of rows that waited at that
//!   moment (B4, censoring after a forced termination).
//! * `close` is one step with respect to producers: a row is either queued
//!   before the close, and then written, or it is counted in `after_close`.
//!   The last row of a cleanly closed log is `log_end`; a file without it was
//!   cut by a forced termination.

use std::fs::{File, OpenOptions};
use std::io::{BufWriter, Write};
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
    /// Rows written to the file (heartbeats and `log_end` excluded).
    pub rows: u64,
    /// Ordinary rows refused because `capacity` rows were waiting.
    pub dropped: u64,
    pub io_errors: u64,
    /// Rows offered after the close: never written. Not zero means that
    /// something still produced rows after the log was declared complete.
    pub after_close: u64,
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
    thread: Mutex<Option<std::thread::JoinHandle<(u64, u64)>>>,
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

struct Counts {
    rows: u64,
    io_errors: u64,
}

/// A line the writer forms itself (`hb`, `log_end`).
fn put_line(file: &mut BufWriter<File>, line: &str, counts: &mut Counts) {
    if file.write_all(line.as_bytes()).and_then(|()| file.write_all(b"\n")).is_err() {
        counts.io_errors += 1;
    }
}

/// A queued row, with its enqueue stamp appended as the last key `q`.
fn put_row(file: &mut BufWriter<File>, row: &str, t_enq: u64, counts: &mut Counts) {
    let written = match row.strip_suffix('}') {
        Some(body) => write!(file, "{body},\"q\":{t_enq}}}\n"),
        // Not an object: written as it is (nothing in the probe does this).
        None => writeln!(file, "{row}"),
    };
    match written {
        Ok(()) => counts.rows += 1,
        Err(_) => counts.io_errors += 1,
    }
}

/// `(committed_us, backlog)`, read under the enqueue lock. With an empty
/// queue every row stamped so far was taken and written by the caller, so the
/// present instant is the watermark; otherwise it is the stamp of the last
/// row written (stamps do not decrease along the queue).
fn watermark(shared: &Shared, last_written_enq: u64) -> (u64, u64) {
    let _gate = shared.gate();
    let backlog = shared.queued.load(Ordering::SeqCst);
    let committed = if backlog == 0 { skew_moq::now_us() } else { last_written_enq };
    (committed, backlog)
}

fn writer_loop(
    mut file: BufWriter<File>,
    rx: Receiver<Queued>,
    shared: Arc<Shared>,
    flush_interval: Duration,
    stall_per_row: Duration,
) -> (u64, u64) {
    let mut counts = Counts { rows: 0, io_errors: 0 };
    // Heartbeats are periodic on their own; a flush on request does not move them.
    let mut last_beat = Instant::now();
    let mut last_written_enq = 0u64;
    let mut open = true;
    while open {
        let wait = flush_interval.saturating_sub(last_beat.elapsed());
        let mut flush_now = false;
        match rx.recv_timeout(wait) {
            Ok(item) => {
                shared.queued.fetch_sub(1, Ordering::SeqCst);
                flush_now = item.flush;
                match item.msg {
                    Msg::Row(row) => put_row(&mut file, &row, item.t_enq, &mut counts),
                    Msg::Object { boundary, object, alias, t_us, received } => {
                        let row = object_row(boundary, &object, alias, t_us, received);
                        put_row(&mut file, &row, item.t_enq, &mut counts);
                    }
                    Msg::Flush => flush_now = true,
                    Msg::Close => open = false,
                }
                last_written_enq = item.t_enq;
                if !stall_per_row.is_zero() {
                    std::thread::sleep(stall_per_row); // tests only: a writer that falls behind
                }
            }
            Err(RecvTimeoutError::Timeout) => {}
            Err(RecvTimeoutError::Disconnected) => open = false,
        }
        let periodic = last_beat.elapsed() >= flush_interval;
        if open && periodic {
            let (committed, backlog) = watermark(&shared, last_written_enq);
            let beat = format!(
                "{{\"k\":\"hb\",\"t\":{},\"rows\":{},\"dropped\":{},\"backlog\":{backlog},\"committed_us\":{committed}}}",
                skew_moq::now_us(),
                counts.rows,
                shared.dropped.load(Ordering::SeqCst)
            );
            put_line(&mut file, &beat, &mut counts);
            last_beat = Instant::now();
        }
        if open && (periodic || flush_now) && file.flush().is_err() {
            counts.io_errors += 1;
        }
    }
    // `Close` is the last message by construction; after a disconnect (every
    // handle dropped without a close) whatever is still queued is written.
    while let Ok(item) = rx.try_recv() {
        shared.queued.fetch_sub(1, Ordering::SeqCst);
        match item.msg {
            Msg::Row(row) => put_row(&mut file, &row, item.t_enq, &mut counts),
            Msg::Object { boundary, object, alias, t_us, received } => {
                let row = object_row(boundary, &object, alias, t_us, received);
                put_row(&mut file, &row, item.t_enq, &mut counts);
            }
            Msg::Flush | Msg::Close => {}
        }
    }
    let end = format!(
        "{{\"k\":\"log_end\",\"t\":{},\"rows\":{},\"dropped\":{},\"io_errors\":{}}}",
        skew_moq::now_us(),
        counts.rows,
        shared.dropped.load(Ordering::SeqCst),
        counts.io_errors
    );
    put_line(&mut file, &end, &mut counts);
    if file.flush().is_err() {
        counts.io_errors += 1;
    }
    if file.get_ref().sync_all().is_err() {
        counts.io_errors += 1;
    }
    (counts.rows, counts.io_errors)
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

    fn create_inner(path: &Path, capacity: usize, flush_interval: Duration, stall_per_row: Duration) -> std::io::Result<Self> {
        let file = OpenOptions::new().write(true).create_new(true).open(path)?;
        let (tx, rx) = channel::<Queued>();
        let shared = Arc::new(Shared {
            gate: Mutex::new(false),
            queued: AtomicU64::new(0),
            dropped: AtomicU64::new(0),
            after_close: AtomicU64::new(0),
        });
        let for_thread = shared.clone();
        let handle = std::thread::Builder::new().name("tile-probe-log".to_string()).spawn(move || {
            writer_loop(BufWriter::with_capacity(1 << 20, file), rx, for_thread, flush_interval, stall_per_row)
        })?;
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

    /// Write everything queued, the `log_end` row, flush, sync and join the
    /// writer thread. One step with respect to producers: a row offered
    /// later is counted in `after_close`. Idempotent; the summary of a later
    /// call carries the `after_close` count of that moment.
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
        let (rows, io_errors) = match handle {
            Some(handle) => handle.join().unwrap_or((0, 1)),
            None => (0, 1),
        };
        let summary = LogSummary { rows, dropped: self.dropped(), io_errors, after_close: self.after_close() };
        *slot = Some(summary);
        summary
    }
}

#[cfg(test)]
mod tests {
    use super::*;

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
        assert_eq!(summary, LogSummary { rows: 100, dropped: 0, io_errors: 0, after_close: 0 });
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
        assert_eq!((num(last, "rows"), num(last, "dropped"), num(last, "io_errors")), (100, 0, 0));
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
        assert_eq!(sink.close(), LogSummary { rows: 1, dropped: 0, io_errors: 0, after_close: 0 });
        sink.row("{\"k\":\"late\"}".to_string());
        sink.row_flush("{\"k\":\"late\"}".to_string());
        assert_eq!((sink.dropped(), sink.after_close()), (0, 2), "a late row is not a queue drop");
        assert_eq!(sink.close().after_close, 2, "a later summary carries the late rows");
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
        std::thread::sleep(Duration::from_millis(120));
        // Readable before the close: the flush already happened.
        let before = lines(&path);
        let x = before.iter().find(|row| row["k"] == "x").expect("the lifecycle row was flushed");
        let beats: Vec<&serde_json::Value> = before.iter().filter(|row| row["k"] == "hb").collect();
        assert!(beats.len() >= 2, "periodic heartbeats");
        for beat in &beats {
            assert_eq!(num(beat, "backlog"), 0);
            assert!(num(beat, "committed_us") > num(x, "q"), "nothing waits: committed up to the heartbeat");
            assert!(num(beat, "committed_us") <= num(beat, "t"), "read before the heartbeat's own instant");
        }
        assert!(beats.windows(2).all(|pair| num(pair[0], "committed_us") <= num(pair[1], "committed_us")));
        sink.close();
        std::fs::remove_file(path).unwrap();
    }

    /// F01: a writer that is behind. What a forced termination would leave is
    /// the file as it is read while the backlog exists. The heartbeat's `t`
    /// is then later than rows that are not in the file, and `committed_us`
    /// is not.
    #[test]
    fn behind_a_backlog_the_heartbeat_commits_only_what_the_file_holds() {
        let path = temp("backlog");
        let sink =
            LogSink::create_stalled(&path, 4096, Duration::from_millis(20), Duration::from_millis(2)).unwrap();
        for index in 0..300u64 {
            sink.row(format!("{{\"k\":\"x\",\"i\":{index}}}"));
        }
        std::thread::sleep(Duration::from_millis(250));
        let cut = std::fs::read_to_string(&path).unwrap(); // the file at the "termination"
        assert!(sink.backlog() > 0, "the writer is still behind");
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
        // The watermark does not: nothing enqueued before it is absent, and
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

    #[test]
    fn json_helpers() {
        assert_eq!(js("a\"b"), "\"a\\\"b\"");
        assert_eq!(opt(None), "null");
        assert_eq!(opt(Some(7)), "7");
        assert_eq!(arr::<u64>(&[]), "[]");
        assert_eq!(arr(&[1u64, 2, 3]), "[1,2,3]");
    }
}
