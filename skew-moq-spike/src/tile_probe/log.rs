//! Tile probe (P-T): bounded JSON-lines sink.
//!
//! One writer thread per file. Producers never block and never do I/O: a row
//! is offered with `try_send`; a full queue drops the row and counts it. The
//! thread flushes at least once per `flush_interval` (B8: at least once per
//! second) and writes a heartbeat row at every periodic flush, so the instant
//! up to which the file is complete is in the file itself (B4, censoring).
//! The last row of a cleanly closed log is `log_end` with the drop count; a
//! file without it was cut by a forced termination.

use std::fs::{File, OpenOptions};
use std::io::{BufWriter, Write};
use std::path::Path;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::mpsc::{sync_channel, Receiver, RecvTimeoutError, SyncSender, TrySendError};
use std::sync::{Arc, Mutex};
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

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct LogSummary {
    /// Rows written to the file (heartbeats and `log_end` excluded).
    pub rows: u64,
    /// Rows refused because the queue was full or already closed.
    pub dropped: u64,
    pub io_errors: u64,
}

struct Inner {
    tx: SyncSender<Msg>,
    dropped: Arc<AtomicU64>,
    closed: AtomicBool,
    thread: Mutex<Option<std::thread::JoinHandle<(u64, u64)>>>,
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

fn put(file: &mut BufWriter<File>, line: &str, count: bool, rows: &mut u64, io_errors: &mut u64) {
    match file.write_all(line.as_bytes()).and_then(|()| file.write_all(b"\n")) {
        Ok(()) => {
            if count {
                *rows += 1;
            }
        }
        Err(_) => *io_errors += 1,
    }
}

fn writer_loop(
    mut file: BufWriter<File>,
    rx: Receiver<Msg>,
    dropped: Arc<AtomicU64>,
    flush_interval: Duration,
) -> (u64, u64) {
    let mut rows = 0u64;
    let mut io_errors = 0u64;
    let mut last_flush = Instant::now();
    let mut open = true;
    while open {
        let wait = flush_interval.saturating_sub(last_flush.elapsed());
        let mut flush_now = false;
        match rx.recv_timeout(wait) {
            Ok(Msg::Row(row)) => put(&mut file, &row, true, &mut rows, &mut io_errors),
            Ok(Msg::Object { boundary, object, alias, t_us, received }) => {
                let row = object_row(boundary, &object, alias, t_us, received);
                put(&mut file, &row, true, &mut rows, &mut io_errors);
            }
            Ok(Msg::Flush) => flush_now = true,
            Ok(Msg::Close) | Err(RecvTimeoutError::Disconnected) => open = false,
            Err(RecvTimeoutError::Timeout) => {}
        }
        let periodic = last_flush.elapsed() >= flush_interval;
        if open && periodic {
            let beat = format!(
                "{{\"k\":\"hb\",\"t\":{},\"rows\":{rows},\"dropped\":{}}}",
                skew_moq::now_us(),
                dropped.load(Ordering::SeqCst)
            );
            put(&mut file, &beat, false, &mut rows, &mut io_errors);
        }
        if open && (periodic || flush_now) {
            if file.flush().is_err() {
                io_errors += 1;
            }
            last_flush = Instant::now();
        }
    }
    // Everything that was queued before the close is still written.
    while let Ok(msg) = rx.try_recv() {
        match msg {
            Msg::Row(row) => put(&mut file, &row, true, &mut rows, &mut io_errors),
            Msg::Object { boundary, object, alias, t_us, received } => {
                let row = object_row(boundary, &object, alias, t_us, received);
                put(&mut file, &row, true, &mut rows, &mut io_errors);
            }
            Msg::Flush | Msg::Close => {}
        }
    }
    let end = format!(
        "{{\"k\":\"log_end\",\"t\":{},\"rows\":{rows},\"dropped\":{},\"io_errors\":{io_errors}}}",
        skew_moq::now_us(),
        dropped.load(Ordering::SeqCst)
    );
    put(&mut file, &end, false, &mut rows, &mut io_errors);
    if file.flush().is_err() {
        io_errors += 1;
    }
    if file.get_ref().sync_all().is_err() {
        io_errors += 1;
    }
    (rows, io_errors)
}

impl LogSink {
    /// Create-only: an existing file is never overwritten.
    pub fn create(path: &Path, capacity: usize, flush_interval: Duration) -> std::io::Result<Self> {
        let file = OpenOptions::new().write(true).create_new(true).open(path)?;
        let (tx, rx) = sync_channel::<Msg>(capacity.max(16));
        let dropped = Arc::new(AtomicU64::new(0));
        let for_thread = dropped.clone();
        let handle = std::thread::Builder::new()
            .name("tile-probe-log".to_string())
            .spawn(move || writer_loop(BufWriter::with_capacity(1 << 20, file), rx, for_thread, flush_interval))?;
        let inner = Arc::new(Inner {
            tx,
            dropped,
            closed: AtomicBool::new(false),
            thread: Mutex::new(Some(handle)),
            summary: Mutex::new(None),
        });
        Ok(Self { inner })
    }

    fn offer(&self, msg: Msg) {
        if self.inner.closed.load(Ordering::SeqCst) {
            self.inner.dropped.fetch_add(1, Ordering::SeqCst);
            return;
        }
        match self.inner.tx.try_send(msg) {
            Ok(()) => {}
            Err(TrySendError::Full(_)) | Err(TrySendError::Disconnected(_)) => {
                self.inner.dropped.fetch_add(1, Ordering::SeqCst);
            }
        }
    }

    /// Offer one row; never blocks.
    pub fn row(&self, row: String) {
        self.offer(Msg::Row(row));
    }

    /// Offer one row and ask for an immediate flush (lifecycle rows the
    /// runner waits for).
    pub fn row_flush(&self, row: String) {
        self.offer(Msg::Row(row));
        self.offer(Msg::Flush);
    }

    /// Offer one transport object-boundary observation; never blocks.
    pub fn object(&self, boundary: &'static str, object: &Arc<SubgroupObject>, alias: u64, t_us: u64, received: Option<usize>) {
        self.offer(Msg::Object { boundary, object: object.clone(), alias, t_us, received });
    }

    pub fn flush(&self) {
        self.offer(Msg::Flush);
    }

    pub fn dropped(&self) -> u64 {
        self.inner.dropped.load(Ordering::SeqCst)
    }

    /// Write everything queued, the `log_end` row, flush, sync and join the
    /// writer thread. Idempotent; later rows are counted as dropped.
    pub fn close(&self) -> LogSummary {
        if let Some(summary) = *self.inner.summary.lock().unwrap() {
            return summary;
        }
        self.inner.closed.store(true, Ordering::SeqCst);
        // A blocking send: the close itself must not be dropped.
        let _ = self.inner.tx.send(Msg::Close);
        let handle = self.inner.thread.lock().unwrap().take();
        let (rows, io_errors) = match handle {
            Some(handle) => handle.join().unwrap_or((0, 1)),
            None => (0, 1),
        };
        let summary = LogSummary { rows, dropped: self.dropped(), io_errors };
        *self.inner.summary.lock().unwrap() = Some(summary);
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

    fn lines(path: &Path) -> Vec<serde_json::Value> {
        std::fs::read_to_string(path)
            .unwrap()
            .lines()
            .map(|line| serde_json::from_str(line).unwrap_or_else(|e| panic!("bad row {line}: {e}")))
            .collect()
    }

    #[test]
    fn rows_are_written_in_order_and_the_log_ends_with_log_end() {
        let path = temp("order");
        let sink = LogSink::create(&path, 1024, Duration::from_millis(50)).unwrap();
        for index in 0..100u64 {
            sink.row(format!("{{\"k\":\"x\",\"i\":{index}}}"));
        }
        let summary = sink.close();
        assert_eq!(summary, LogSummary { rows: 100, dropped: 0, io_errors: 0 });
        assert_eq!(sink.close(), summary, "close is idempotent");
        let rows = lines(&path);
        let data: Vec<u64> = rows.iter().filter(|row| row["k"] == "x").map(|row| row["i"].as_u64().unwrap()).collect();
        assert_eq!(data, (0..100).collect::<Vec<_>>());
        let last = rows.last().unwrap();
        assert_eq!(last["k"], "log_end");
        assert_eq!((last["rows"].as_u64(), last["dropped"].as_u64(), last["io_errors"].as_u64()), (Some(100), Some(0), Some(0)));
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
    fn rows_after_close_are_counted_as_dropped_not_written() {
        let path = temp("after-close");
        let sink = LogSink::create(&path, 16, Duration::from_millis(50)).unwrap();
        sink.row("{\"k\":\"x\"}".to_string());
        assert_eq!(sink.close().rows, 1);
        sink.row("{\"k\":\"late\"}".to_string());
        assert_eq!(sink.dropped(), 1);
        assert!(lines(&path).iter().all(|row| row["k"] != "late"));
        std::fs::remove_file(path).unwrap();
    }

    #[test]
    fn a_heartbeat_is_written_at_every_periodic_flush() {
        let path = temp("heartbeat");
        let sink = LogSink::create(&path, 16, Duration::from_millis(20)).unwrap();
        sink.row_flush("{\"k\":\"x\"}".to_string());
        std::thread::sleep(Duration::from_millis(120));
        // Readable before the close: the flush already happened.
        let before = lines(&path);
        assert!(before.iter().any(|row| row["k"] == "x"));
        assert!(before.iter().any(|row| row["k"] == "hb" && row["t"].is_u64()));
        sink.close();
        std::fs::remove_file(path).unwrap();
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
