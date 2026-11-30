//! Tile probe (P-T): one frame as many subscription-scoped tile tracks, with
//! a moving subscription window. NON-EVIDENCE probe code; never part of a
//! registered arm. Frozen design: `DESIGN_v2_PT.md` with
//! `DESIGN_v2_PT_amendment_1.md` (Skew repository,
//! `analysis_workspace/20261130_testbed_groundwork/`); `B*` = amendment.
//!
//! This module is pulled into `tile_probe_pub`, `tile_probe_sub` and the
//! probe's test files by path; `lib.rs` does not know it.
//!
//! * [`run_publisher`]: answers every SUBSCRIBE itself with a new, empty
//!   track (no history can be replayed), and two clocks write frame `i` /
//!   vibration tick `k` into every incarnation whose activation is not after
//!   the nominal instant.
//! * [`run_subscriber`]: the vibration track and the initial window before
//!   warm-up, then the window schedule; a probe-local registry refuses a name
//!   that is live or pending before the transport is called (the transport
//!   consumes a request identifier before it rejects a duplicate, and the
//!   next request then ends the session).
#![allow(dead_code)]

pub mod log;
pub mod schedule;
pub mod trace;

#[cfg(test)]
mod tests;

use std::collections::{BTreeMap, HashMap};
use std::future::Future;
use std::path::PathBuf;
use std::pin::Pin;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::task::Poll;
use std::time::Duration;

use anyhow::{bail, ensure, Context, Result};
use bytes::Bytes;
use moq_transport::coding::{KeyValuePairs, TrackNamespace};
use moq_transport::serve::{
    ServeError, SubgroupReader, SubgroupWriter, SubgroupsWriter, Track, TrackReader, TrackReaderMode,
};
use moq_transport::session::{
    PublishNamespace, PublishedNamespace, Publisher, Session, SessionError, Subscribe, Subscribed, Subscriber,
};
use skew_moq::{
    is_warmup_seq, now_us, pack_header, pcm_tick_payload, timestamp_us, unpack_header, warmup_seq,
    HAPTIC_TIER_FULL, HDR, PCM_SAMPLE_RATE_HZ, TRACK_HAPTIC, TRACK_PC, VERSION,
};
use tokio::sync::watch;
use tokio::task::{JoinHandle, JoinSet};

use self::log::{arr, js, opt, LogSink, LogSummary};
use self::schedule::{
    filler_body, parse_phase, parse_track, tile_payload_ok, tile_tag, track_name, Phase, Plan, RunIdent,
    GATE_LEAD_US, HAPTIC_PRIORITY, HAPTIC_TRACK, PC_PRIORITY, PC_TIER, TAG_BYTES,
};
use self::trace::ProbeTrace;

pub const PUB_SCHEMA: &str = "tile-probe-pub-v1";
pub const SUB_SCHEMA: &str = "tile-probe-sub-v1";

/// Exit codes of both binaries. 2 = usage: clap's own code, also returned
/// for arguments the binary itself refuses (before any log exists).
pub const EXIT_OK: i32 = 0;
pub const EXIT_USAGE: i32 = 2;
pub const EXIT_LEDGER: i32 = 10;
pub const EXIT_SETUP: i32 = 11;
pub const EXIT_PHASE: i32 = 12;
pub const EXIT_SESSION_ENDED: i32 = 13;
pub const EXIT_LOG: i32 = 14;
pub const EXIT_SIGNAL: i32 = 15;
pub const EXIT_INTERNAL: i32 = 16;

/// How an engine ended. Transport failures are outcomes: the logs are
/// flushed and closed in every case.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum EndCause {
    /// The plan ran to its end.
    Completed,
    /// Session or namespace could not be set up.
    SetupFailed,
    /// The phase file was absent, invalid or observed late.
    PhaseFailed,
    /// The session ended before the planned end.
    SessionEnded,
    /// Stop signal.
    Stopped,
}

impl EndCause {
    pub fn as_str(self) -> &'static str {
        match self {
            EndCause::Completed => "completed",
            EndCause::SetupFailed => "setup_failed",
            EndCause::PhaseFailed => "phase_failed",
            EndCause::SessionEnded => "session_ended",
            EndCause::Stopped => "stopped",
        }
    }

    pub fn exit_code(self) -> i32 {
        match self {
            EndCause::Completed => EXIT_OK,
            EndCause::SetupFailed => EXIT_SETUP,
            EndCause::PhaseFailed => EXIT_PHASE,
            EndCause::SessionEnded => EXIT_SESSION_ENDED,
            EndCause::Stopped => EXIT_SIGNAL,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, clap::ValueEnum)]
pub enum Topology {
    /// The publisher connects to the subscriber (the subscriber listens).
    Direct,
    /// Both connect to the relay.
    Relay,
}

impl Topology {
    pub fn as_str(self) -> &'static str {
        match self {
            Topology::Direct => "direct",
            Topology::Relay => "relay",
        }
    }
}

/// A stop flag set by the first SIGTERM or SIGINT.
pub fn stop_on_signals() -> Result<watch::Receiver<bool>> {
    use tokio::signal::unix::{signal, SignalKind};
    let mut terminate = signal(SignalKind::terminate()).context("install the SIGTERM handler")?;
    let mut interrupt = signal(SignalKind::interrupt()).context("install the SIGINT handler")?;
    let (tx, rx) = watch::channel(false);
    tokio::spawn(async move {
        tokio::select! {
            _ = terminate.recv() => {}
            _ = interrupt.recv() => {}
        }
        let _ = tx.send(true);
        // Keep the sender alive: a dropped sender would look like "never".
        std::future::pending::<()>().await;
    });
    Ok(rx)
}

/// The task that runs the MoQ session: its end is observed on that task
/// (clones of the publisher or subscriber keep the connection objects alive,
/// so their state is no evidence of the end), and an engine stops and joins
/// it before its final rows (`shutdown`).
#[derive(Clone)]
pub struct SessionWatch {
    ended: watch::Receiver<Option<String>>,
    task: tokio::task::AbortHandle,
}

impl SessionWatch {
    pub fn spawn(session: Session) -> Self {
        Self::of_task(tokio::spawn(session.run())).0
    }

    /// Watch a session task somebody else spawned (tests keep its error).
    pub fn of_task(task: JoinHandle<Result<(), SessionError>>) -> (Self, watch::Receiver<Option<String>>) {
        let (tx, rx) = watch::channel(None);
        let abort = task.abort_handle();
        tokio::spawn(async move {
            // Published only when the session task is gone, however it ended.
            let text = match task.await {
                Ok(Ok(())) => "session run returned".to_string(),
                Ok(Err(error)) => error.to_string(),
                Err(error) if error.is_cancelled() => "session stopped by its owner".to_string(),
                Err(error) => format!("session task failed: {error}"),
            };
            let _ = tx.send(Some(text));
        });
        (Self { ended: rx.clone(), task: abort }, rx)
    }

    pub fn ended_now(&self) -> Option<String> {
        self.ended.borrow().clone()
    }

    pub async fn ended(&mut self) -> String {
        loop {
            if let Some(text) = self.ended.borrow_and_update().clone() {
                return text;
            }
            if self.ended.changed().await.is_err() {
                return "session task vanished".to_string();
            }
        }
    }

    /// Stop the session task and wait until it is gone. The session runs as
    /// one task without detached children, so no transport callback of this
    /// session runs after this returned: the engine's final rows are final.
    pub async fn shutdown(&mut self) -> String {
        self.task.abort();
        self.ended().await
    }
}

/// Resolves when the stop flag is set; never if its sender is gone.
pub async fn stopped(stop: &mut watch::Receiver<bool>) {
    loop {
        if *stop.borrow_and_update() {
            return;
        }
        if stop.changed().await.is_err() {
            std::future::pending::<()>().await;
        }
    }
}

/// Session set-up (connect or accept, then SETUP): bounded by `limit` and
/// ended at once by a stop signal, which wins even against a ready result.
/// The error carries the cause and the detail of the `end` row.
pub async fn establish_or_stop<T>(
    stop: &watch::Receiver<bool>,
    limit: Duration,
    establish: impl Future<Output = Result<T>>,
) -> std::result::Result<T, (EndCause, String)> {
    let mut stop = stop.clone();
    tokio::select! {
        biased;
        _ = stopped(&mut stop) => Err((EndCause::Stopped, "stop during session set-up".to_string())),
        result = tokio::time::timeout(limit, establish) => match result {
            Ok(Ok(value)) => Ok(value),
            Ok(Err(error)) => Err((EndCause::SetupFailed, format!("{error:#}"))),
            Err(_) => Err((EndCause::SetupFailed, "no session in time".to_string())),
        },
    }
}

/// A time-out flag as a duration: a finite number of seconds above zero and
/// at most one day, so that it is representable and adding it to an instant
/// cannot overflow (F08). The binaries check it before the log is created;
/// a refused value is a usage error.
pub fn timeout_arg(name: &str, seconds: f64) -> Result<Duration> {
    ensure!(seconds.is_finite() && seconds > 0.0, "{name} takes a finite number of seconds above zero, not {seconds}");
    let duration = Duration::try_from_secs_f64(seconds).map_err(|error| anyhow::anyhow!("{name}: {error}"))?;
    ensure!(!duration.is_zero(), "{name} is below one nanosecond");
    ensure!(duration <= Duration::from_secs(86_400), "{name} must not exceed 86400 s");
    Ok(duration)
}

/// What is wrong with a closed log, if anything. The exit status of a
/// completed run comes from this final summary, not from an earlier count.
pub fn log_incomplete(summary: &LogSummary) -> Option<String> {
    if summary.complete() {
        return None;
    }
    Some(format!(
        "{} rows refused by a full queue, {} I/O errors, {} rows offered after the close, closing row {}",
        summary.dropped,
        summary.io_errors,
        summary.after_close,
        if summary.closed { "written" } else { "NOT written" }
    ))
}

/// How a process that has created its log ends (amendment 4, point 2).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ProcessEnd {
    /// The exit status of the process.
    pub exit_code: i32,
    /// The summary line for stdout: one JSON object, without the newline.
    pub line: String,
}

/// The exit status and the summary line of a process from its cause and
/// from the summary of the close of its log. A failure or stop cause keeps
/// its own code and the line additionally says that the log is incomplete;
/// a run that otherwise completed (code 0) exits 14 with an incomplete log.
/// `run`: the engine's counters as a JSON object, `null` when no engine ran.
pub fn process_end(binary: &str, cause: &str, cause_code: i32, detail: &str, summary: &LogSummary, run: &str) -> ProcessEnd {
    let log_complete = summary.complete();
    let exit_code = if cause_code == EXIT_OK && !log_complete { EXIT_LOG } else { cause_code };
    let line = format!(
        "{{\"k\":\"summary\",\"binary\":{},\"cause\":{},\"detail\":{},\"cause_code\":{cause_code},\"exit_code\":{exit_code},\"log_complete\":{log_complete},\"log\":{{\"rows\":{},\"dropped\":{},\"io_errors\":{},\"after_close\":{},\"closed\":{}}},\"run\":{run}}}",
        js(binary),
        js(cause),
        js(detail),
        summary.rows,
        summary.dropped,
        summary.io_errors,
        summary.after_close,
        summary.closed
    );
    ProcessEnd { exit_code, line }
}

/// The one way out of a binary once its log exists: close the log, write
/// the summary line to stdout and return the exit status. Neither write can
/// panic (a closed stdout or stderr must not turn the end into exit 101).
pub fn close_and_summarise(binary: &str, sink: &LogSink, cause: &str, cause_code: i32, detail: &str, run: &str) -> i32 {
    use std::io::Write;
    let summary = sink.close();
    let end = process_end(binary, cause, cause_code, detail, &summary, run);
    {
        let mut out = std::io::stdout().lock();
        let _ = writeln!(out, "{}", end.line);
        let _ = out.flush();
    }
    if let Some(problem) = log_incomplete(&summary) {
        let _ = writeln!(std::io::stderr(), "[{binary}] log incomplete: {problem}");
    }
    end.exit_code
}

pub async fn sleep_until_us(target_us: u64) {
    loop {
        let now = now_us();
        if now >= target_us {
            return;
        }
        tokio::time::sleep(Duration::from_micros(target_us - now)).await;
    }
}

/// The clock of the subscriber's horizon decisions. Exactly three places
/// read it: the stamp that ends a read, the timer that ends reading, and the
/// controller's horizon step. In the binaries it is the monotonic clock
/// (`now_us`, at the same code points as before); a test can hold it at an
/// instant.
pub type Clock = Arc<dyn Fn() -> u64 + Send + Sync>;

pub fn monotonic_clock() -> Clock {
    Arc::new(now_us)
}

/// Resolves once `clock` has PASSED `instant` (it reads a later value);
/// never while it still reads `instant` itself.
pub async fn wait_past(clock: &Clock, instant: u64) {
    loop {
        let now = clock();
        if now > instant {
            return;
        }
        tokio::time::sleep(Duration::from_micros((instant - now).saturating_add(1))).await;
    }
}

/// Places at which a test can hold an engine (to force an interleaving that
/// scheduling alone only produces by chance).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum HookPoint {
    /// Publisher, under the production lock: the head chunk of a tile object
    /// was written and its last chunk was not (the object is in mid-flight).
    TileHead { ti: u16, up: u64, warmup: bool, idx: u64 },
    /// Publisher, under the production lock: a tile object was written in
    /// full; the stamp after the write is not taken yet.
    TileWritten { ti: u16, up: u64, warmup: bool, idx: u64 },
    /// Publisher, under the production lock: a tick step begins.
    TickLocked { warmup: bool, idx: u64 },
    /// Publisher: the forwarder of an upstream incarnation returned; the
    /// incarnation is not removed yet.
    ForwardReturned { up: u64 },
    /// Subscriber: a ready request is about to be recorded.
    Settle,
    /// Subscriber: a read was completed and stamped; its row is not written yet.
    ReadStamped { ti: Option<u16>, seq: u32 },
    /// Subscriber: an acquired read has ended (completed, failed, or
    /// overtaken by the end of reading) and its one terminal stamp is taken;
    /// it is not classified yet.
    ReadEnded { ti: Option<u16>, object: u64 },
}

/// Test hooks of an engine. Outside test builds this type is empty and
/// `fire` does nothing: the binaries carry no hook.
#[derive(Clone, Default)]
pub struct Hooks {
    #[cfg(test)]
    pub on: Option<Arc<dyn Fn(HookPoint) + Send + Sync>>,
}

impl Hooks {
    #[inline]
    fn fire(&self, _point: HookPoint) {
        #[cfg(test)]
        if let Some(on) = &self.on {
            on(_point);
        }
    }
}

/// Where `t0` comes from: the runner's phase file, or a fixed value (tests).
#[derive(Debug, Clone)]
pub enum PhaseSource {
    File { path: PathBuf, timeout: Duration },
    Fixed(Phase),
}

fn read_stable(path: &std::path::Path) -> Result<Vec<u8>> {
    let before = std::fs::metadata(path).context("stat the phase file")?;
    let bytes = std::fs::read(path).context("read the phase file")?;
    let after = std::fs::metadata(path).context("stat the phase file again")?;
    ensure!(
        before.len() == after.len() && before.modified().ok() == after.modified().ok() && bytes.len() as u64 == after.len(),
        "the phase file changed while it was read (it must be published by rename)"
    );
    Ok(bytes)
}

/// Wait for the phase. A file must be observed before its warm-up start.
pub async fn wait_phase(source: &PhaseSource, plan: &Plan, ident: &RunIdent) -> Result<Phase> {
    match source {
        PhaseSource::Fixed(phase) => Ok(*phase),
        PhaseSource::File { path, timeout } => {
            let deadline = tokio::time::Instant::now() + *timeout;
            loop {
                if path.exists() {
                    let phase = parse_phase(&read_stable(path)?, plan, ident)?;
                    ensure!(
                        now_us() <= phase.warmup_start_us,
                        "the phase file was observed after its warm-up start"
                    );
                    return Ok(phase);
                }
                if tokio::time::Instant::now() >= deadline {
                    bail!("no phase file within {} s", timeout.as_secs_f64());
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        }
    }
}

/// CPU time and peak resident memory of this process (B8).
pub fn rusage_json() -> String {
    let mut usage: libc::rusage = unsafe { std::mem::zeroed() };
    // SAFETY: `usage` is a valid, writable rusage; RUSAGE_SELF is always valid.
    let rc = unsafe { libc::getrusage(libc::RUSAGE_SELF, &mut usage) };
    if rc != 0 {
        return "null".to_string();
    }
    let micros = |tv: libc::timeval| tv.tv_sec as u64 * 1_000_000 + tv.tv_usec as u64;
    format!(
        "{{\"utime_us\":{},\"stime_us\":{},\"maxrss_kb\":{}}}",
        micros(usage.ru_utime),
        micros(usage.ru_stime),
        usage.ru_maxrss
    )
}

fn phase_name(warmup: bool) -> &'static str {
    if warmup {
        "warmup"
    } else {
        "run"
    }
}

// ============================================================ publisher

pub struct PubConfig {
    pub ident: RunIdent,
    pub plan: Plan,
    pub namespace: TrackNamespace,
    /// Raw 16-bit 8 kHz PCM of the registered waveform.
    pub haptic_pcm: Arc<Vec<u8>>,
    pub phase: PhaseSource,
    /// Bound for the peer's answer to PUBLISH_NAMESPACE.
    pub setup_timeout: Duration,
    /// Live incarnations are kept open this long after the end of the
    /// content (the subscriber reads for `read_tail_us`); then the publisher
    /// closes them itself. Must stay below `exit_tail_us`.
    pub end_grace_us: u64,
    /// After the final close: time for the last control messages to leave
    /// before the session task is stopped and joined.
    pub linger: Duration,
    pub hooks: Hooks,
}

#[derive(Debug, Clone)]
pub struct PubReport {
    pub cause: EndCause,
    pub detail: String,
    pub frames_done: u64,
    pub ticks_done: u64,
    pub subscribes_seen: u64,
    pub tile_objects: u64,
    pub haptic_objects: u64,
}

impl PubReport {
    /// The counters of the summary line.
    pub fn json(&self) -> String {
        format!(
            "{{\"frames_done\":{},\"ticks_done\":{},\"subscribes_seen\":{},\"tile_objects\":{},\"haptic_objects\":{}}}",
            self.frames_done, self.ticks_done, self.subscribes_seen, self.tile_objects, self.haptic_objects
        )
    }
}

#[derive(Default)]
struct IncStats {
    /// First index written per phase: [warm-up, run].
    first: [Option<u64>; 2],
    first_write_us: [Option<u64>; 2],
    objects: [u64; 2],
    payload_bytes: u64,
    header_bytes: u64,
}

impl IncStats {
    fn note(&mut self, warmup: bool, index: u64, t_write: u64, payload: u64) {
        let slot = if warmup { 0 } else { 1 };
        if self.first[slot].is_none() {
            self.first[slot] = Some(index);
            self.first_write_us[slot] = Some(t_write);
        }
        self.objects[slot] += 1;
        self.payload_bytes += payload;
        self.header_bytes += HDR as u64;
    }
}

struct Inc {
    up: u64,
    track: String,
    ti: Option<u16>,
    req: u64,
    sess: u64,
    t_act: u64,
    subgroups: SubgroupsWriter,
    /// The vibration track's one long-lived subgroup.
    long: Option<SubgroupWriter>,
    stats: IncStats,
    /// A write failed: production for this incarnation has stopped.
    failed: Option<String>,
}

#[derive(Default)]
struct Registry {
    /// (track index, upstream incarnation) -> live tile incarnation.
    tiles: BTreeMap<(u16, u64), Inc>,
    haptic: BTreeMap<u64, Inc>,
    /// Nominal instant of the last frame / tick a clock started, with its row identity.
    last_frame: Option<(u64, bool, u64)>,
    last_tick: Option<(u64, bool, u64)>,
    /// Set at the end: nothing is registered any more.
    closed: bool,
}

struct PubCtx {
    plan: Plan,
    namespace: TrackNamespace,
    sink: LogSink,
    trace: Option<Arc<ProbeTrace>>,
    hooks: Hooks,
    /// The production lock: every write, every activation and every removal
    /// of an incarnation happens under it.
    registry: Mutex<Registry>,
    next_up: AtomicU64,
    live: AtomicU64,
    tasks: AtomicU64,
    subscribes_seen: AtomicU64,
    tile_objects: AtomicU64,
    haptic_objects: AtomicU64,
}

/// The end of an upstream incarnation. `t_observed` is read under the
/// production lock in the step that removes the incarnation, so it is the
/// observation of the end and the exclusion from production at once
/// (`t_removed` repeats it): no object of this incarnation has a write time
/// after it.
fn inc_end_row(inc: &Inc, cause: &str, detail: &str, t_observed: u64) -> String {
    format!(
        "{{\"k\":\"inc_end\",\"up\":{},\"track\":{},\"ti\":{},\"req\":{},\"sess\":{},\"cause\":\"{cause}\",\"detail\":{},\"t_observed\":{t_observed},\"t_removed\":{t_observed},\"first_idx_warmup\":{},\"first_write_warmup\":{},\"first_seq_run\":{},\"first_write_run\":{},\"objects_warmup\":{},\"objects_run\":{},\"payload_bytes\":{},\"header_bytes\":{},\"write_failed\":{}}}",
        inc.up,
        js(&inc.track),
        opt(inc.ti.map(u64::from)),
        inc.req,
        inc.sess,
        js(detail),
        opt(inc.stats.first[0]),
        opt(inc.stats.first_write_us[0]),
        opt(inc.stats.first[1]),
        opt(inc.stats.first_write_us[1]),
        inc.stats.objects[0],
        inc.stats.objects[1],
        inc.stats.payload_bytes,
        inc.stats.header_bytes,
        match &inc.failed {
            Some(text) => js(text),
            None => "null".to_string(),
        },
    )
}

/// The first object an upstream incarnation wrote in a phase (B3: the
/// phase-specific `first_seq`; `idx` is the frame or tick index, `seq` the
/// header value, which carries the high bit in warm-up).
fn first_row(inc: &Inc, phase: &str, seq: u32, index: u64, t_write: u64) -> String {
    format!(
        "{{\"k\":\"first\",\"up\":{},\"track\":{},\"ti\":{},\"req\":{},\"sess\":{},\"phase\":\"{phase}\",\"seq\":{seq},\"idx\":{index},\"t_write\":{t_write}}}",
        inc.up,
        js(&inc.track),
        opt(inc.ti.map(u64::from)),
        inc.req,
        inc.sess
    )
}

/// One tile object: its own group (subgroup 0) and so its own stream. The
/// object becomes visible to the forwarder with the `append`; `mid` runs
/// between the head chunk and the last chunk (test hook).
fn write_tile(
    subgroups: &mut SubgroupsWriter,
    head: Vec<u8>,
    filler: Bytes,
    mid: impl FnOnce(),
) -> Result<(u64, u64, u64), ServeError> {
    let total = head.len() + filler.len();
    let mut subgroup = subgroups.append(PC_PRIORITY)?;
    let ids = (subgroup.group_id, subgroup.subgroup_id);
    let mut object = subgroup.create(total, None)?;
    let object_id = object.object_id;
    object.write(Bytes::from(head))?;
    mid();
    if !filler.is_empty() {
        object.write(filler)?;
    }
    Ok((ids.0, ids.1, object_id))
}

/// One vibration object on the incarnation's long-lived subgroup.
fn write_tick_object(inc: &mut Inc, bytes: Vec<u8>) -> Result<(u64, u64, u64), ServeError> {
    if inc.long.is_none() {
        inc.long = Some(inc.subgroups.append(HAPTIC_PRIORITY)?);
    }
    let subgroup = inc.long.as_mut().expect("just created");
    let ids = (subgroup.group_id, subgroup.subgroup_id);
    let mut object = subgroup.create(bytes.len(), None)?;
    let object_id = object.object_id;
    object.write(Bytes::from(bytes))?;
    Ok((ids.0, ids.1, object_id))
}

/// Write frame `index` into every eligible tile incarnation, ascending track index.
fn write_frame(ctx: &PubCtx, filler: &Bytes, warmup: bool, index: u64, nominal: u64) {
    let plan = &ctx.plan;
    let seq = if warmup { warmup_seq(index).unwrap_or(u32::MAX) } else { index as u32 };
    let pts = timestamp_us(index, plan.pc_rate_hz);
    let event_id = (index + 1) as u32;
    let phase = phase_name(warmup);
    let mut rows = Vec::new();
    let (mut eligible, mut written) = (Vec::new(), Vec::new());
    let t_start;
    {
        let mut registry = ctx.registry.lock().unwrap();
        t_start = now_us();
        registry.last_frame = Some((nominal, warmup, index));
        for ((ti, up), inc) in registry.tiles.iter_mut() {
            // Eligibility is the rule alone: activation not after the nominal instant.
            if inc.t_act > nominal {
                continue;
            }
            eligible.push(*up);
            if inc.failed.is_some() {
                continue;
            }
            let t_gen = now_us();
            let header = pack_header(TRACK_PC, PC_TIER, seq, pts, event_id, t_gen, plan.tile_bytes);
            let mut head = Vec::with_capacity(HDR + TAG_BYTES);
            head.extend_from_slice(&header);
            head.extend_from_slice(&tile_tag(*ti, plan.subscribed, seq));
            // B4: the write time is read immediately BEFORE the object
            // becomes visible to the forwarder (the append of its group), so
            // neither a forwarding start nor a reception can precede it.
            let t_write = now_us();
            let (ti_now, up_now) = (*ti, *up);
            let mid = || ctx.hooks.fire(HookPoint::TileHead { ti: ti_now, up: up_now, warmup, idx: index });
            match write_tile(&mut inc.subgroups, head, filler.clone(), mid) {
                Ok((group, subgroup, object)) => {
                    ctx.hooks.fire(HookPoint::TileWritten { ti: *ti, up: *up, warmup, idx: index });
                    // After the last chunk was handed over (no bound of the write time).
                    let t_written = now_us();
                    written.push(*up);
                    inc.stats.note(warmup, index, t_write, plan.tile_bytes as u64);
                    if inc.stats.objects[if warmup { 0 } else { 1 }] == 1 {
                        rows.push(first_row(inc, phase, seq, index, t_write));
                    }
                    rows.push(format!(
                        "{{\"k\":\"obj\",\"phase\":\"{phase}\",\"track\":{},\"ti\":{ti},\"up\":{up},\"req\":{},\"sess\":{},\"seq\":{seq},\"idx\":{index},\"pts_us\":{pts},\"event_id\":{event_id},\"group\":{group},\"subgroup\":{subgroup},\"object\":{object},\"size\":{},\"t_gen\":{t_gen},\"t_write\":{t_write},\"t_written\":{t_written}}}",
                        js(&inc.track),
                        inc.req,
                        inc.sess,
                        plan.tile_bytes,
                    ));
                }
                Err(error) => {
                    inc.failed = Some(error.to_string());
                    rows.push(format!(
                        "{{\"k\":\"write_err\",\"phase\":\"{phase}\",\"track\":{},\"ti\":{ti},\"up\":{up},\"req\":{},\"sess\":{},\"seq\":{seq},\"idx\":{index},\"t\":{},\"error\":{}}}",
                        js(&inc.track),
                        inc.req,
                        inc.sess,
                        now_us(),
                        js(&error.to_string())
                    ));
                }
            }
        }
    }
    ctx.tile_objects.fetch_add(written.len() as u64, Ordering::Relaxed);
    rows.push(format!(
        "{{\"k\":\"frame\",\"phase\":\"{phase}\",\"seq\":{seq},\"idx\":{index},\"nominal_us\":{nominal},\"t_start\":{t_start},\"late_us\":{},\"t_done\":{},\"eligible\":{},\"written\":{}}}",
        t_start.saturating_sub(nominal),
        now_us(),
        arr(&eligible),
        arr(&written),
    ));
    for row in rows {
        ctx.sink.row(row);
    }
}

/// Write vibration tick `index` (registered slicing and identity) into every
/// eligible vibration incarnation.
fn write_tick(ctx: &PubCtx, pcm: &[u8], warmup: bool, index: u64, nominal: u64) {
    let plan = &ctx.plan;
    let seq = if warmup { warmup_seq(index).unwrap_or(u32::MAX) } else { index as u32 };
    // Registered identity: an anchor tick 3 i carries frame i's pts and event id.
    let (pts, event_id) = if index % 3 == 0 {
        (timestamp_us(index / 3, plan.pc_rate_hz), (index / 3 + 1) as u32)
    } else {
        (timestamp_us(index, plan.haptic_rate_hz), 0)
    };
    let phase = phase_name(warmup);
    let payload = match pcm_tick_payload(pcm, index, PCM_SAMPLE_RATE_HZ, plan.haptic_rate_hz) {
        Ok(payload) => payload,
        Err(error) => {
            ctx.sink.row(format!(
                "{{\"k\":\"write_err\",\"phase\":\"{phase}\",\"track\":\"haptic\",\"ti\":null,\"up\":null,\"req\":null,\"sess\":null,\"seq\":{seq},\"idx\":{index},\"t\":{},\"error\":{}}}",
                now_us(),
                js(&format!("{error:#}"))
            ));
            return;
        }
    };
    let mut rows = Vec::new();
    let (mut eligible, mut written) = (Vec::new(), Vec::new());
    let t_start;
    {
        let mut registry = ctx.registry.lock().unwrap();
        ctx.hooks.fire(HookPoint::TickLocked { warmup, idx: index });
        t_start = now_us();
        registry.last_tick = Some((nominal, warmup, index));
        for (up, inc) in registry.haptic.iter_mut() {
            if inc.t_act > nominal {
                continue;
            }
            eligible.push(*up);
            if inc.failed.is_some() {
                continue;
            }
            let t_gen = now_us();
            let header =
                pack_header(TRACK_HAPTIC, HAPTIC_TIER_FULL, seq, pts, event_id, t_gen, payload.len() as u32);
            let mut bytes = Vec::with_capacity(HDR + payload.len());
            bytes.extend_from_slice(&header);
            bytes.extend_from_slice(&payload);
            // B4: read immediately before the object becomes visible to the forwarder.
            let t_write = now_us();
            match write_tick_object(inc, bytes) {
                Ok((group, subgroup, object)) => {
                    let t_written = now_us();
                    written.push(*up);
                    inc.stats.note(warmup, index, t_write, payload.len() as u64);
                    if inc.stats.objects[if warmup { 0 } else { 1 }] == 1 {
                        rows.push(first_row(inc, phase, seq, index, t_write));
                    }
                    rows.push(format!(
                        "{{\"k\":\"obj\",\"phase\":\"{phase}\",\"track\":\"haptic\",\"ti\":null,\"up\":{up},\"req\":{},\"sess\":{},\"seq\":{seq},\"idx\":{index},\"pts_us\":{pts},\"event_id\":{event_id},\"group\":{group},\"subgroup\":{subgroup},\"object\":{object},\"size\":{},\"t_gen\":{t_gen},\"t_write\":{t_write},\"t_written\":{t_written}}}",
                        inc.req,
                        inc.sess,
                        payload.len(),
                    ));
                }
                Err(error) => {
                    inc.failed = Some(error.to_string());
                    rows.push(format!(
                        "{{\"k\":\"write_err\",\"phase\":\"{phase}\",\"track\":\"haptic\",\"ti\":null,\"up\":{up},\"req\":{},\"sess\":{},\"seq\":{seq},\"idx\":{index},\"t\":{},\"error\":{}}}",
                        inc.req,
                        inc.sess,
                        now_us(),
                        js(&error.to_string())
                    ));
                }
            }
        }
    }
    ctx.haptic_objects.fetch_add(written.len() as u64, Ordering::Relaxed);
    rows.push(format!(
        "{{\"k\":\"tick\",\"phase\":\"{phase}\",\"seq\":{seq},\"idx\":{index},\"nominal_us\":{nominal},\"t_start\":{t_start},\"late_us\":{},\"eligible\":{},\"written\":{}}}",
        t_start.saturating_sub(nominal),
        arr(&eligible),
        arr(&written),
    ));
    for row in rows {
        ctx.sink.row(row);
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum ClockKind {
    Frames,
    Ticks,
}

/// One clock: warm-up then run. It never skips a planned index; a late write
/// is made and its lateness is in the row (B8). Returns the indices written
/// (warm-up included) before a halt.
async fn run_clock(
    ctx: Arc<PubCtx>,
    phase: Phase,
    kind: ClockKind,
    pcm: Arc<Vec<u8>>,
    filler: Bytes,
    mut halt: watch::Receiver<bool>,
) -> u64 {
    let plan = ctx.plan.clone();
    let (warm, run) = match kind {
        ClockKind::Frames => (plan.warmup_frames, plan.frames),
        ClockKind::Ticks => (plan.warmup_ticks(), plan.haptic_ticks()),
    };
    let mut done = 0u64;
    for (warmup, base, count) in [(true, phase.warmup_start_us, warm), (false, phase.t0_us, run)] {
        for index in 0..count {
            let nominal = base
                + match kind {
                    ClockKind::Frames => plan.frame_offset_us(index),
                    ClockKind::Ticks => plan.tick_offset_us(index),
                };
            tokio::select! {
                biased;
                _ = stopped(&mut halt) => return done,
                _ = sleep_until_us(nominal) => {}
            }
            match kind {
                ClockKind::Frames => write_frame(&ctx, &filler, warmup, index, nominal),
                ClockKind::Ticks => write_tick(&ctx, &pcm, warmup, index, nominal),
            }
            done += 1;
        }
    }
    done
}

enum TrackKind {
    Haptic,
    Tile(u16),
}

/// One upstream incarnation: a new, empty track for exactly this SUBSCRIBE.
async fn serve_incarnation(ctx: Arc<PubCtx>, mut subscribed: Subscribed, kind: TrackKind, name: String, t_seen: u64) {
    let up = ctx.next_up.fetch_add(1, Ordering::SeqCst);
    let req = subscribed.info.id;
    let sess = subscribed.trace_session();
    let t_learnt = ctx.trace.as_ref().and_then(|trace| trace.take_learnt(sess, req));
    let ti = match kind {
        TrackKind::Haptic => None,
        TrackKind::Tile(index) => Some(index),
    };
    // The probe subscriber sends neither a delivery timeout nor a start
    // filter; what a SUBSCRIBE carried is recorded, never silently applied.
    ctx.sink.row(format!(
        "{{\"k\":\"sub\",\"up\":{up},\"track\":{},\"ti\":{},\"req\":{req},\"sess\":{sess},\"t_learnt\":{},\"t_seen\":{t_seen},\"delivery_timeout_ms\":{},\"start_filter\":{}}}",
        js(&name),
        opt(ti.map(u64::from)),
        opt(t_learnt),
        opt(subscribed.info.delivery_timeout_ms),
        subscribed.info.filter.is_some(),
    ));
    let accept_err = |error: String| {
        format!(
            "{{\"k\":\"accept_err\",\"up\":{up},\"track\":{},\"ti\":{},\"req\":{req},\"sess\":{sess},\"t\":{},\"error\":{}}}",
            js(&name),
            opt(ti.map(u64::from)),
            now_us(),
            js(&error)
        )
    };
    let (writer, reader) = Track::new(ctx.namespace.clone(), name.as_str()).produce();
    if let Err(error) = subscribed.accept(&reader).await {
        ctx.sink.row(accept_err(error.to_string()));
        return;
    }
    let t_accept_done = now_us();
    // B2: initialise the subgroup writer at once, so that a cancellation is
    // noticed even if no object is ever written; then activate. No await
    // between the two.
    let subgroups = match writer.subgroups() {
        Ok(subgroups) => subgroups,
        Err(error) => {
            ctx.sink.row(accept_err(error.to_string()));
            return;
        }
    };
    let inc = Inc {
        up,
        track: name.clone(),
        ti,
        req,
        sess,
        t_act: 0,
        subgroups,
        long: None,
        stats: IncStats::default(),
        failed: None,
    };
    let (t_act, registered) = activate(&ctx, inc, now_us);
    ctx.sink.row_flush(format!(
        "{{\"k\":\"act\",\"up\":{up},\"track\":{},\"ti\":{},\"req\":{req},\"sess\":{sess},\"t_accept_done\":{t_accept_done},\"t_act\":{t_act},\"registered\":{registered}}}",
        js(&name),
        opt(ti.map(u64::from)),
    ));
    if registered {
        ctx.live.fetch_add(1, Ordering::SeqCst);
    }
    // Forwarding runs until the peer's UNSUBSCRIBE is observed (track-level
    // Cancel), the track ends, or the session fails.
    let result = subscribed.serve_accepted(reader).await;
    let t_returned = now_us();
    ctx.hooks.fire(HookPoint::ForwardReturned { up });
    let (cause, detail) = match &result {
        Ok(()) | Err(SessionError::Serve(ServeError::Done)) => ("track_done", String::new()),
        Err(SessionError::Serve(ServeError::Cancel)) => ("cancel_observed", String::new()),
        Err(error) => ("forward_error", error.to_string()),
    };
    // B2: the observation of the end and the exclusion from production are
    // ONE boundary. The stamp is read under the production lock in the step
    // that removes the incarnation: a clock that holds the lock finishes its
    // write first (its write time is then not after this stamp), and no
    // write into this incarnation can follow. Tile and vibration alike.
    let removed = {
        let mut registry = ctx.registry.lock().unwrap();
        let t_observed = now_us();
        let inc = match ti {
            Some(index) => registry.tiles.remove(&(index, up)),
            None => registry.haptic.remove(&up),
        };
        inc.map(|inc| (inc, t_observed))
    };
    if let Some((inc, t_observed)) = removed {
        ctx.live.fetch_sub(1, Ordering::SeqCst);
        ctx.sink.row(inc_end_row(&inc, cause, &detail, t_observed));
    }
    // `t` is the return of the forwarder, read before the lock was taken.
    ctx.sink.row(format!(
        "{{\"k\":\"fwd_end\",\"up\":{up},\"track\":{},\"ti\":{},\"req\":{req},\"sess\":{sess},\"t\":{t_returned},\"result\":\"{cause}\",\"detail\":{}}}",
        js(&name),
        opt(ti.map(u64::from)),
        js(&detail)
    ));
}

/// The activation stamp of an incarnation, read under the production lock.
/// The eligibility rule is "activation not after the nominal instant". A
/// clock step that already ran has fixed its eligible and written sets
/// without this incarnation, so the stamp must lie after that step's nominal
/// instant: the clock is read again until it does (at most the rest of one
/// microsecond, because a step only runs once its nominal instant is
/// reached). No stamp is adjusted; rule and recorded sets always agree.
fn activation_stamp(last_step_nominal: Option<u64>, mut clock: impl FnMut() -> u64) -> u64 {
    loop {
        let stamp = clock();
        match last_step_nominal {
            Some(nominal) if stamp <= nominal => std::hint::spin_loop(),
            _ => return stamp,
        }
    }
}

/// Register an incarnation for production; returns its activation stamp and
/// whether it was registered (not after the registry was closed).
fn activate(ctx: &PubCtx, mut inc: Inc, clock: impl FnMut() -> u64) -> (u64, bool) {
    let mut registry = ctx.registry.lock().unwrap();
    let last = match inc.ti {
        Some(_) => registry.last_frame,
        None => registry.last_tick,
    };
    let t_act = activation_stamp(last.map(|(nominal, _, _)| nominal), clock);
    if registry.closed {
        return (t_act, false);
    }
    inc.t_act = t_act;
    match inc.ti {
        Some(index) => registry.tiles.insert((index, inc.up), inc),
        None => registry.haptic.insert(inc.up, inc),
    };
    (t_act, true)
}

/// Answer every SUBSCRIBE of the namespace; owns the namespace handle and
/// every incarnation task. Returns only when `end` is set, and then only
/// after every incarnation task is gone: what still ran is aborted and
/// JOINED, so the last rows of the forwarders are written before the
/// engine's final rows (F05).
async fn accept_loop(ctx: Arc<PubCtx>, publish: PublishNamespace, mut end: watch::Receiver<bool>) {
    let mut tasks: JoinSet<()> = JoinSet::new();
    let mut open = true;
    loop {
        tokio::select! {
            biased;
            _ = stopped(&mut end) => {
                tasks.shutdown().await;
                return;
            }
            next = publish.subscribed(), if open => {
                let subscribed = match next {
                    Ok(Some(subscribed)) => subscribed,
                    ended => {
                        // The namespace is gone (peer cancel or session end): no
                        // further SUBSCRIBE reaches this loop, but the live
                        // incarnations keep being served and recorded.
                        let detail = match ended {
                            Err(error) => format!("namespace closed: {error}"),
                            _ => "namespace state dropped".to_string(),
                        };
                        ctx.sink.row_flush(format!(
                            "{{\"k\":\"ns_end\",\"t\":{},\"detail\":{}}}",
                            now_us(),
                            js(&detail)
                        ));
                        open = false;
                        continue;
                    }
                };
                let t_seen = now_us();
                ctx.subscribes_seen.fetch_add(1, Ordering::SeqCst);
                let name = subscribed.info.track_name.to_string_lossy().into_owned();
                let kind = if name == HAPTIC_TRACK {
                    Some(TrackKind::Haptic)
                } else {
                    parse_track(&name).filter(|index| *index < ctx.plan.universe).map(TrackKind::Tile)
                };
                match kind {
                    Some(kind) => {
                        ctx.tasks.fetch_add(1, Ordering::SeqCst);
                        let ctx = ctx.clone();
                        tasks.spawn(async move {
                            serve_incarnation(ctx.clone(), subscribed, kind, name, t_seen).await;
                            ctx.tasks.fetch_sub(1, Ordering::SeqCst);
                        });
                    }
                    None => {
                        ctx.sink.row(format!(
                            "{{\"k\":\"refuse\",\"track\":{},\"req\":{},\"sess\":{},\"t\":{t_seen},\"reason\":\"unknown_track\"}}",
                            js(&name),
                            subscribed.info.id,
                            subscribed.trace_session()
                        ));
                        let _ = subscribed.close(ServeError::not_found_ctx(format!(
                            "tile probe publishes haptic and pc-t000..pc-t{:03} only",
                            ctx.plan.universe - 1
                        )));
                    }
                }
            }
            Some(_) = tasks.join_next(), if !tasks.is_empty() => {}
            _ = std::future::pending::<()>(), if !open && tasks.is_empty() => {}
        }
    }
}

fn pub_end_row(report: &PubReport, ctx: Option<&PubCtx>, sink: &LogSink) {
    let trace = ctx
        .and_then(|ctx| ctx.trace.as_ref())
        .map(|trace| trace.counts_json())
        .unwrap_or_else(|| "null".to_string());
    sink.row_flush(format!(
        "{{\"k\":\"end\",\"t\":{},\"cause\":\"{}\",\"detail\":{},\"exit_code\":{},\"frames_done\":{},\"ticks_done\":{},\"subscribes_seen\":{},\"tile_objects\":{},\"haptic_objects\":{},\"trace_counts\":{trace},\"rows_dropped\":{},\"rusage\":{}}}",
        now_us(),
        report.cause.as_str(),
        js(&report.detail),
        report.cause.exit_code(),
        report.frames_done,
        report.ticks_done,
        report.subscribes_seen,
        report.tile_objects,
        report.haptic_objects,
        sink.dropped(),
        rusage_json(),
    ));
}

/// The publisher engine. The caller owns the session task (through
/// `session`) and the log sink; the sink is not closed here.
pub async fn run_publisher(
    cfg: PubConfig,
    mut publisher: Publisher,
    mut session: SessionWatch,
    mut stop: watch::Receiver<bool>,
    sink: LogSink,
    trace: Option<Arc<ProbeTrace>>,
) -> PubReport {
    let mut report = PubReport {
        cause: EndCause::Completed,
        detail: String::new(),
        frames_done: 0,
        ticks_done: 0,
        subscribes_seen: 0,
        tile_objects: 0,
        haptic_objects: 0,
    };
    let fail = |mut report: PubReport, cause: EndCause, detail: String, sink: &LogSink| {
        report.cause = cause;
        report.detail = detail;
        pub_end_row(&report, None, sink);
        report
    };

    // 1. Namespace.
    let publish = match publisher.publish_namespace_open(cfg.namespace.clone()) {
        Ok(publish) => publish,
        Err(error) => {
            session.shutdown().await;
            return fail(report, EndCause::SetupFailed, format!("PUBLISH_NAMESPACE: {error}"), &sink);
        }
    };
    let answered = tokio::select! {
        biased;
        _ = stopped(&mut stop) => Err((EndCause::Stopped, "stop before the namespace was answered".to_string())),
        text = session.ended() => Err((EndCause::SetupFailed, format!("session ended before the namespace was answered: {text}"))),
        result = tokio::time::timeout(cfg.setup_timeout, publish.ok()) => match result {
            Ok(Ok(())) => Ok(()),
            Ok(Err(error)) => Err((EndCause::SetupFailed, format!("namespace refused: {error}"))),
            Err(_) => Err((EndCause::SetupFailed, "no answer to PUBLISH_NAMESPACE in time".to_string())),
        },
    };
    if let Err((cause, detail)) = answered {
        drop(publish);
        session.shutdown().await;
        return fail(report, cause, detail, &sink);
    }
    sink.row_flush(format!(
        "{{\"k\":\"ready\",\"t\":{},\"components\":[\"session\",\"namespace_ok\"]}}",
        now_us()
    ));

    // 2. Subscriptions are answered from now on.
    let ctx = Arc::new(PubCtx {
        plan: cfg.plan.clone(),
        namespace: cfg.namespace.clone(),
        sink: sink.clone(),
        trace,
        hooks: cfg.hooks.clone(),
        registry: Mutex::new(Registry::default()),
        next_up: AtomicU64::new(0),
        live: AtomicU64::new(0),
        tasks: AtomicU64::new(0),
        subscribes_seen: AtomicU64::new(0),
        tile_objects: AtomicU64::new(0),
        haptic_objects: AtomicU64::new(0),
    });
    let (accept_end, accept_end_rx) = watch::channel(false);
    let accept = tokio::spawn(accept_loop(ctx.clone(), publish, accept_end_rx));
    let mut early: Option<(EndCause, String)> = None;

    // 3. Phase.
    let phase = tokio::select! {
        biased;
        _ = stopped(&mut stop) => Err((EndCause::Stopped, "stop before the phase was known".to_string())),
        text = session.ended() => Err((EndCause::SessionEnded, format!("session ended before the phase was known: {text}"))),
        result = wait_phase(&cfg.phase, &cfg.plan, &cfg.ident) => result.map_err(|error| (EndCause::PhaseFailed, format!("{error:#}"))),
    };
    let phase = match phase {
        Ok(phase) => Some(phase),
        Err(pair) => {
            early = Some(pair);
            None
        }
    };

    if let Some(phase) = phase {
        sink.row_flush(format!(
            "{{\"k\":\"phase\",\"t\":{},\"created_us\":{},\"warmup_start_us\":{},\"t0_us\":{},\"end_us\":{},\"read_horizon_us\":{},\"exit_deadline_us\":{}}}",
            now_us(),
            phase.created_us,
            phase.warmup_start_us,
            phase.t0_us,
            phase.t0_us + cfg.plan.duration_us(),
            phase.t0_us + cfg.plan.read_horizon_offset_us(),
            phase.t0_us + cfg.plan.exit_offset_us(),
        ));

        // 4. Clocks.
        let (halt_tx, halt_rx) = watch::channel(false);
        let filler = filler_body(cfg.plan.tile_bytes);
        let frames = tokio::spawn(run_clock(
            ctx.clone(),
            phase,
            ClockKind::Frames,
            cfg.haptic_pcm.clone(),
            filler.clone(),
            halt_rx.clone(),
        ));
        let ticks = tokio::spawn(run_clock(ctx.clone(), phase, ClockKind::Ticks, cfg.haptic_pcm.clone(), filler, halt_rx));
        let both = async {
            let frames = frames.await.unwrap_or(0);
            let ticks = ticks.await.unwrap_or(0);
            (frames, ticks)
        };
        tokio::pin!(both);
        let (frames_done, ticks_done) = tokio::select! {
            biased;
            _ = stopped(&mut stop) => {
                early = Some((EndCause::Stopped, "stop during generation".to_string()));
                let _ = halt_tx.send(true);
                (&mut both).await
            }
            text = session.ended() => {
                early = Some((EndCause::SessionEnded, format!("session ended during generation: {text}")));
                let _ = halt_tx.send(true);
                (&mut both).await
            }
            done = &mut both => done,
        };
        report.frames_done = frames_done;
        report.ticks_done = ticks_done;
        sink.row_flush(format!(
            "{{\"k\":\"gen_end\",\"t\":{},\"frames_done\":{frames_done},\"ticks_done\":{ticks_done},\"live\":{}}}",
            now_us(),
            ctx.live.load(Ordering::SeqCst)
        ));

        // 5. Keep the live incarnations open while the subscriber still reads:
        // ending a track here would send PUBLISH_DONE at control priority,
        // which can overtake the last objects. Leave when every incarnation
        // was cancelled, when the session ended, or at the bound.
        if early.is_none() {
            let content_end = phase.t0_us + cfg.plan.duration_us();
            let deadline = content_end + cfg.end_grace_us;
            let detail = loop {
                let now = now_us();
                if now >= content_end && ctx.live.load(Ordering::SeqCst) == 0 {
                    break "every incarnation ended";
                }
                if now >= deadline {
                    break "end bound reached with live incarnations";
                }
                if session.ended_now().is_some() {
                    break "session ended after the end of generation";
                }
                tokio::select! {
                    biased;
                    _ = stopped(&mut stop) => {
                        early = Some((EndCause::Stopped, "stop after generation".to_string()));
                        break "stop";
                    }
                    _ = tokio::time::sleep(Duration::from_millis(20)) => {}
                }
            };
            if early.is_none() {
                report.detail = detail.to_string();
            }
        }
    }

    // 6. Close: nothing is registered any more; the remaining incarnations
    // end here (their writers drop, the forwarders finish what was written).
    let (remaining, t_close): (Vec<Inc>, u64) = {
        let mut registry = ctx.registry.lock().unwrap();
        registry.closed = true;
        let mut all: Vec<Inc> = std::mem::take(&mut registry.tiles).into_values().collect();
        all.extend(std::mem::take(&mut registry.haptic).into_values());
        // Read under the production lock, like every other exclusion.
        (all, now_us())
    };
    for inc in &remaining {
        ctx.live.fetch_sub(1, Ordering::SeqCst);
        sink.row(inc_end_row(inc, "closed_at_end", "", t_close));
    }
    drop(remaining);
    // Bounded: let the forwarders finish what was written and the incarnation
    // tasks record their ends. A first stop signal ends every final wait (F09).
    let mut stop_late = false;
    let settle = tokio::time::Instant::now() + Duration::from_millis(300);
    while ctx.tasks.load(Ordering::SeqCst) > 0 && tokio::time::Instant::now() < settle && session.ended_now().is_none() {
        tokio::select! {
            biased;
            _ = stopped(&mut stop) => {
                stop_late = true;
                break;
            }
            _ = tokio::time::sleep(Duration::from_millis(10)) => {}
        }
    }
    // F05, quiescence before the final rows: the accept loop aborts what is
    // left and joins every incarnation task (their forwarders report their
    // last boundaries while they are dropped); the last control messages get
    // `linger` to leave; then the session task is stopped and joined. After
    // that nothing in this process produces a row of this engine.
    let _ = accept_end.send(true);
    let _ = accept.await;
    if !stop_late && session.ended_now().is_none() {
        tokio::select! {
            biased;
            _ = stopped(&mut stop) => stop_late = true,
            _ = tokio::time::sleep(cfg.linger) => {}
        }
    }
    session.shutdown().await;
    if early.is_none() && (stop_late || *stop.borrow()) {
        early = Some((EndCause::Stopped, "stop during the final wait".to_string()));
    }

    if let Some((cause, detail)) = early {
        report.cause = cause;
        report.detail = detail;
    }
    report.subscribes_seen = ctx.subscribes_seen.load(Ordering::SeqCst);
    report.tile_objects = ctx.tile_objects.load(Ordering::SeqCst);
    report.haptic_objects = ctx.haptic_objects.load(Ordering::SeqCst);
    pub_end_row(&report, Some(ctx.as_ref()), &sink);
    report
}

// ============================================================ subscriber

pub struct SubConfig {
    pub ident: RunIdent,
    pub plan: Plan,
    pub namespace: TrackNamespace,
    pub phase: PhaseSource,
    /// `direct` topology: wait for the publisher's PUBLISH_NAMESPACE, answer
    /// it and hold the handle (in `relay` the relay does this).
    pub answer_namespace: bool,
    /// Bound for the namespace announce and for the acknowledgement of the
    /// initial subscriptions before the `ready` row is written.
    pub setup_timeout: Duration,
    /// After the final drops: time for the UNSUBSCRIBEs to leave before the
    /// session task is stopped and joined.
    pub linger: Duration,
    /// The clock of the horizon decisions (`monotonic_clock()` in a binary).
    pub clock: Clock,
    pub hooks: Hooks,
}

#[derive(Debug, Clone)]
pub struct SubReport {
    pub cause: EndCause,
    pub detail: String,
    pub requests: u64,
    pub acknowledged: u64,
    pub request_errors: u64,
    pub refused_local: u64,
    pub pending_at_departure: u64,
    pub rx_tile_run: u64,
    pub rx_haptic_run: u64,
    pub rx_warmup: u64,
    pub rx_errors: u64,
    pub bad_objects: u64,
    /// Every read that was acquired (an object taken from a stream). Each
    /// ends in exactly one of the four classes below, from one terminal
    /// stamp: `rx_acquired = rx_logged + rx_failed + rx_after_horizon + rx_cut`.
    pub rx_acquired: u64,
    /// Logged as a receive row (`rx`, or `rx_bad` for an invalid header).
    pub rx_logged: u64,
    /// Logged as an error row (`rx_err` with its object).
    pub rx_failed: u64,
    /// Completed after the read horizon: counted, no row.
    pub rx_after_horizon: u64,
    /// Overtaken by the end of reading (still in flight, or failed when
    /// reading had ended or the horizon was passed): counted, no row.
    pub rx_cut: u64,
}

impl SubReport {
    /// The counters of the summary line.
    pub fn json(&self) -> String {
        format!(
            "{{\"requests\":{},\"acknowledged\":{},\"request_errors\":{},\"refused_local\":{},\"pending_at_departure\":{},\"rx_tile_run\":{},\"rx_haptic_run\":{},\"rx_warmup\":{},\"rx_errors\":{},\"bad_objects\":{},\"rx_acquired\":{},\"rx_logged\":{},\"rx_failed\":{},\"rx_after_horizon\":{},\"rx_cut\":{}}}",
            self.requests,
            self.acknowledged,
            self.request_errors,
            self.refused_local,
            self.pending_at_departure,
            self.rx_tile_run,
            self.rx_haptic_run,
            self.rx_warmup,
            self.rx_errors,
            self.bad_objects,
            self.rx_acquired,
            self.rx_logged,
            self.rx_failed,
            self.rx_after_horizon,
            self.rx_cut
        )
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum IdState {
    Unknown,
    Known { req: u64, sess: Option<u64> },
    Never,
}

struct SubCounters {
    tile_warmup: Vec<AtomicU64>,
    tile_run: Vec<AtomicU64>,
    haptic_warmup: AtomicU64,
    haptic_run: AtomicU64,
    payload_bytes: AtomicU64,
    header_bytes: AtomicU64,
    rx_errors: AtomicU64,
    bad_objects: AtomicU64,
    /// The census of acquired reads (amendment 4, point 4): every acquired
    /// read is counted in `acquired` and then in exactly one of `logged`,
    /// `failed`, `after_horizon`, `cut`.
    acquired: AtomicU64,
    logged: AtomicU64,
    failed: AtomicU64,
    after_horizon: AtomicU64,
    cut: AtomicU64,
}

impl SubCounters {
    fn new(universe: u16) -> Self {
        Self {
            tile_warmup: (0..universe).map(|_| AtomicU64::new(0)).collect(),
            tile_run: (0..universe).map(|_| AtomicU64::new(0)).collect(),
            haptic_warmup: AtomicU64::new(0),
            haptic_run: AtomicU64::new(0),
            payload_bytes: AtomicU64::new(0),
            header_bytes: AtomicU64::new(0),
            rx_errors: AtomicU64::new(0),
            bad_objects: AtomicU64::new(0),
            acquired: AtomicU64::new(0),
            logged: AtomicU64::new(0),
            failed: AtomicU64::new(0),
            after_horizon: AtomicU64::new(0),
            cut: AtomicU64::new(0),
        }
    }
}

/// What the readers of one downstream incarnation share.
struct DrainEnv {
    sink: LogSink,
    counters: Arc<SubCounters>,
    hooks: Hooks,
    /// The clock of the terminal stamp of a read.
    clock: Clock,
    /// The absolute read horizon (`u64::MAX` until the phase is known). A
    /// read whose stamp is at or before it is logged whatever the controller
    /// does meanwhile; a read stamped after it is never admitted (B4).
    horizon_us: Arc<AtomicU64>,
    /// Set when reading ends. Readers leave at their next wait and are then
    /// joined; they are never aborted, so nothing is lost between a stamp
    /// and its row.
    halt: watch::Receiver<bool>,
    filler: Bytes,
    subscribed: u16,
    inc: Option<u64>,
    track: String,
    ti: Option<u16>,
    id: watch::Receiver<IdState>,
}

/// Request identifier and session of the incarnation as known now.
fn id_now(id: &watch::Receiver<IdState>) -> (Option<u64>, Option<u64>) {
    match *id.borrow() {
        IdState::Known { req, sess } => (Some(req), sess),
        IdState::Unknown | IdState::Never => (None, None),
    }
}

async fn known_id(id: &mut watch::Receiver<IdState>) -> (Option<u64>, Option<u64>) {
    loop {
        match *id.borrow_and_update() {
            IdState::Known { req, sess } => return (Some(req), sess),
            IdState::Never => return (None, None),
            IdState::Unknown => {}
        }
        if id.changed().await.is_err() {
            return (None, None);
        }
    }
}

/// Read one subgroup stream to its end. A tile subgroup holds one object; the
/// vibration subgroup is read in order.
///
/// Every read that is acquired (an object taken from the stream) ends in
/// exactly one class (amendment 4, point 4), decided from ONE terminal stamp
/// `t_end`, read immediately after the read returned or was overtaken, and
/// from one look at the end of reading taken right after it:
/// * completed, `t_end` at or before the horizon: a receive row (`rx`, or
///   `rx_bad` for an invalid header) with `t_recv = t_end`, written whatever
///   the controller does meanwhile;
/// * completed, `t_end` after the horizon: counted (`after_horizon`);
/// * failed while reading went on and the horizon was not passed: an error
///   row (`rx_err`) with `t = t_end`;
/// * overtaken by the end of reading (still in flight, or failed when
///   reading had ended or the horizon was passed): counted (`cut`).
/// Every wait before the stamp ends when reading ends; nothing after the
/// stamp can be interrupted.
async fn read_subgroup(env: Arc<DrainEnv>, mut subgroup: SubgroupReader) {
    let (group, sub_id) = (subgroup.group_id, subgroup.subgroup_id);
    let mut id = env.id.clone();
    let mut halt = env.halt.clone();
    let error_row = |object: Option<u64>, t: u64, error: &ServeError| {
        let (req, sess) = id_now(&env.id);
        format!(
            "{{\"k\":\"rx_err\",\"track\":{},\"ti\":{},\"inc\":{},\"req\":{},\"sess\":{},\"group\":{group},\"subgroup\":{sub_id},\"object\":{},\"t\":{t},\"error\":{}}}",
            js(&env.track),
            opt(env.ti.map(u64::from)),
            opt(env.inc),
            opt(req),
            opt(sess),
            opt(object),
            js(&error.to_string())
        )
    };
    loop {
        let next = tokio::select! {
            biased;
            _ = stopped(&mut halt) => return,
            next = subgroup.next() => next,
        };
        let mut object = match next {
            Ok(Some(object)) => object,
            Ok(None) => return,
            Err(error) => {
                // The stream failed before a further object was acquired: no
                // read, so nothing of the census; a row while reading goes on.
                let t = (env.clock)();
                if !*halt.borrow() && t <= env.horizon_us.load(Ordering::SeqCst) {
                    env.counters.rx_errors.fetch_add(1, Ordering::Relaxed);
                    env.sink.row(error_row(None, t, &error));
                }
                return;
            }
        };
        let object_id = object.object_id;
        env.counters.acquired.fetch_add(1, Ordering::Relaxed);
        let read = tokio::select! {
            biased;
            _ = stopped(&mut halt) => None,
            read = object.read_all() => Some(read),
        };
        let t_end = (env.clock)();
        env.hooks.fire(HookPoint::ReadEnded { ti: env.ti, object: object_id });
        let reading_ended = *halt.borrow();
        let past_horizon = t_end > env.horizon_us.load(Ordering::SeqCst);
        let bytes = match read {
            None => {
                env.counters.cut.fetch_add(1, Ordering::Relaxed);
                return;
            }
            Some(Err(error)) => {
                if reading_ended || past_horizon {
                    env.counters.cut.fetch_add(1, Ordering::Relaxed);
                } else {
                    env.counters.failed.fetch_add(1, Ordering::Relaxed);
                    env.counters.rx_errors.fetch_add(1, Ordering::Relaxed);
                    env.sink.row(error_row(Some(object_id), t_end, &error));
                }
                return;
            }
            Some(Ok(_)) if past_horizon => {
                // B4: completed after the read horizon. Not admitted, whatever
                // the controller's scheduling; nothing later on this stream is.
                env.counters.after_horizon.fetch_add(1, Ordering::Relaxed);
                return;
            }
            Some(Ok(bytes)) => bytes,
        };
        let t_recv = t_end;
        env.counters.logged.fetch_add(1, Ordering::Relaxed);
        let header = unpack_header(&bytes).filter(|header| {
            header.version == VERSION
                && bytes.len() == HDR + header.payload_len as usize
                && header.track_id == if env.ti.is_some() { TRACK_PC } else { TRACK_HAPTIC }
        });
        env.hooks.fire(HookPoint::ReadStamped { ti: env.ti, seq: header.as_ref().map(|header| header.seq).unwrap_or(u32::MAX) });
        // From here to the row nothing depends on the controller: the read is
        // logged even if reading has ended meanwhile. The identifier is
        // waited for (it is known at once when the observer is installed);
        // the controller releases this wait when it drops the subscription.
        let (req, sess) = known_id(&mut id).await;
        let Some(header) = header else {
            env.counters.bad_objects.fetch_add(1, Ordering::Relaxed);
            env.sink.row(format!(
                "{{\"k\":\"rx_bad\",\"track\":{},\"ti\":{},\"inc\":{},\"req\":{},\"sess\":{},\"group\":{group},\"subgroup\":{sub_id},\"object\":{object_id},\"bytes\":{},\"t_recv\":{t_recv},\"reason\":\"header\"}}",
                js(&env.track),
                opt(env.ti.map(u64::from)),
                opt(env.inc),
                opt(req),
                opt(sess),
                bytes.len()
            ));
            continue;
        };
        let warmup = is_warmup_seq(header.seq);
        let ok = match env.ti {
            Some(ti) => tile_payload_ok(&bytes[HDR..], ti, env.subscribed, header.seq, &env.filler),
            None => true,
        };
        if !ok {
            env.counters.bad_objects.fetch_add(1, Ordering::Relaxed);
        }
        let counter = match (env.ti, warmup) {
            (Some(ti), true) => env.counters.tile_warmup.get(ti as usize),
            (Some(ti), false) => env.counters.tile_run.get(ti as usize),
            (None, true) => Some(&env.counters.haptic_warmup),
            (None, false) => Some(&env.counters.haptic_run),
        };
        if let Some(counter) = counter {
            counter.fetch_add(1, Ordering::Relaxed);
        }
        env.counters.payload_bytes.fetch_add(header.payload_len as u64, Ordering::Relaxed);
        env.counters.header_bytes.fetch_add(HDR as u64, Ordering::Relaxed);
        env.sink.row(format!(
            "{{\"k\":\"rx\",\"phase\":\"{}\",\"track\":{},\"ti\":{},\"inc\":{},\"req\":{},\"sess\":{},\"seq\":{},\"pts_us\":{},\"event_id\":{},\"group\":{group},\"subgroup\":{sub_id},\"object\":{object_id},\"size\":{},\"t_gen\":{},\"t_recv\":{t_recv},\"ok\":{ok}}}",
            phase_name(warmup),
            js(&env.track),
            opt(env.ti.map(u64::from)),
            opt(env.inc),
            opt(req),
            opt(sess),
            header.seq,
            header.pts_us,
            header.event_id,
            header.payload_len,
            header.gen_ts_us,
        ));
    }
}

/// Everything one downstream incarnation receives, until its track ends or
/// reading ends. Its readers are its children and are joined before it
/// returns: no reader outlives this task.
async fn drain_incarnation(env: Arc<DrainEnv>, reader: TrackReader) {
    let mut halt = env.halt.clone();
    let end_row = |end: &str, detail: &str| {
        let (req, sess) = id_now(&env.id);
        format!(
            "{{\"k\":\"track_end\",\"track\":{},\"ti\":{},\"inc\":{},\"req\":{},\"sess\":{},\"t\":{},\"end\":\"{end}\",\"detail\":{}}}",
            js(&env.track),
            opt(env.ti.map(u64::from)),
            opt(env.inc),
            opt(req),
            opt(sess),
            now_us(),
            js(detail)
        )
    };
    let mode = tokio::select! {
        biased;
        _ = stopped(&mut halt) => {
            env.sink.row(end_row("reading_ended", "no stream before reading ended"));
            return;
        }
        mode = reader.mode() => mode,
    };
    let mut subgroups = match mode {
        Ok(TrackReaderMode::Subgroups(subgroups)) => subgroups,
        Ok(_) => {
            env.sink.row(end_row("error", "not a subgroup track"));
            return;
        }
        Err(error) => {
            // Done: the subscription was dropped (or refused) before any stream.
            let end = if matches!(error, ServeError::Done | ServeError::Cancel) { "no_stream" } else { "error" };
            env.sink.row(end_row(end, &error.to_string()));
            return;
        }
    };
    let mut readers: JoinSet<()> = JoinSet::new();
    let (end, detail) = loop {
        tokio::select! {
            biased;
            _ = stopped(&mut halt) => break ("reading_ended", String::new()),
            next = subgroups.next() => match next {
                Ok(Some(subgroup)) => {
                    readers.spawn(read_subgroup(env.clone(), subgroup));
                }
                Ok(None) => break ("fin", String::new()),
                Err(ServeError::Done) => break ("fin", "done".to_string()),
                Err(ServeError::Cancel) => break ("cancel", String::new()),
                Err(error) => break ("error", error.to_string()),
            },
            Some(_) = readers.join_next(), if !readers.is_empty() => {}
        }
    };
    // Streams already bound to this incarnation complete, fail or leave when
    // reading ends, each on its own; all of them are joined here.
    while readers.join_next().await.is_some() {}
    env.sink.row(end_row(end, &detail));
}

type SubFuture = Pending<Result<Subscribe, ServeError>>;

type Pending<T> = Pin<Box<dyn Future<Output = T> + Send>>;

/// Poll once with the caller's waker; the SUBSCRIBE is queued inside this
/// first poll, so calling it in ascending track index fixes the wire order.
/// A result comes with the instant at which the poll returned it.
async fn poll_once<T>(future: &mut Pending<T>) -> Option<(T, u64)> {
    std::future::poll_fn(|cx| match future.as_mut().poll(cx) {
        Poll::Ready(value) => Poll::Ready(Some((value, now_us()))),
        Poll::Pending => Poll::Ready(None),
    })
    .await
}

/// Completed requests, in the order of the pending list, each with the
/// instant at which its future returned `Ready` (F07: the stamp of the
/// answer belongs to the poll, not to the later handling of the batch).
async fn poll_pending<T>(pending: &mut Vec<(String, Pending<T>)>) -> Vec<(String, T, u64)> {
    std::future::poll_fn(|cx| {
        let mut done = Vec::new();
        let mut index = 0;
        while index < pending.len() {
            match pending[index].1.as_mut().poll(cx) {
                Poll::Ready(result) => {
                    let t_ready = now_us();
                    let (name, _) = pending.remove(index);
                    done.push((name, result, t_ready));
                }
                Poll::Pending => index += 1,
            }
        }
        if done.is_empty() {
            Poll::Pending
        } else {
            Poll::Ready(done)
        }
    })
    .await
}

/// A live or pending name of the probe registry.
struct Entry {
    inc: Option<u64>,
    ti: Option<u16>,
    enter: u64,
    t_req: u64,
    req: Option<u64>,
    sess: Option<u64>,
    id_tx: watch::Sender<IdState>,
    /// `Some` = acknowledged; `None` = the request is still in `pending`.
    handle: Option<Subscribe>,
}

/// Outcome of one request attempt (tests read it).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Issued {
    /// The SUBSCRIBE was queued.
    Requested,
    /// Refused by the probe registry before the transport was called.
    RefusedLocal,
    /// The transport refused at once (for example the request-id budget).
    Failed,
}

/// The subscriber's request side: the probe registry, the pending requests
/// (owned here, so a departure drops them synchronously) and the readers.
pub struct SubController {
    plan: Plan,
    namespace: TrackNamespace,
    subscriber: Subscriber,
    sink: LogSink,
    trace: Option<Arc<ProbeTrace>>,
    hooks: Hooks,
    clock: Clock,
    registry: HashMap<String, Entry>,
    pending: Vec<(String, SubFuture)>,
    drains: Vec<JoinHandle<()>>,
    counters: Arc<SubCounters>,
    /// The absolute read horizon the readers compare their own stamp with.
    horizon_us: Arc<AtomicU64>,
    /// Reading ended: set by the horizon timer once the horizon is passed,
    /// or by `finish`.
    halt: Arc<watch::Sender<bool>>,
    halt_rx: watch::Receiver<bool>,
    horizon_timer: Option<JoinHandle<()>>,
    filler: Bytes,
    requests: u64,
    acknowledged: u64,
    request_errors: u64,
    refused_local: u64,
    pending_at_departure: u64,
}

impl SubController {
    pub fn new(plan: Plan, namespace: TrackNamespace, subscriber: Subscriber, sink: LogSink, trace: Option<Arc<ProbeTrace>>) -> Self {
        let counters = Arc::new(SubCounters::new(plan.universe));
        let filler = filler_body(plan.tile_bytes);
        let (halt, halt_rx) = watch::channel(false);
        Self {
            plan,
            namespace,
            subscriber,
            sink,
            trace,
            hooks: Hooks::default(),
            clock: monotonic_clock(),
            registry: HashMap::new(),
            pending: Vec::new(),
            drains: Vec::new(),
            counters,
            horizon_us: Arc::new(AtomicU64::new(u64::MAX)),
            halt: Arc::new(halt),
            halt_rx,
            horizon_timer: None,
            filler,
            requests: 0,
            acknowledged: 0,
            request_errors: 0,
            refused_local: 0,
            pending_at_departure: 0,
        }
    }

    pub fn with_hooks(mut self, hooks: Hooks) -> Self {
        self.hooks = hooks;
        self
    }

    pub fn with_clock(mut self, clock: Clock) -> Self {
        self.clock = clock;
        self
    }

    /// Fix the absolute read horizon (B4). The readers compare the stamp of
    /// every completed read with it themselves; a timer ends reading once
    /// the clock has passed the horizon, so that no reader waits on for the
    /// controller. Reading is never ended AT the horizon, neither by this
    /// timer nor by the controller's horizon step (`past_horizon`): a read
    /// stamped exactly at it is still admitted (amendment 4, point 3).
    pub fn set_horizon(&mut self, horizon_us: u64) {
        self.horizon_us.store(horizon_us, Ordering::SeqCst);
        let (halt, clock) = (self.halt.clone(), self.clock.clone());
        if let Some(timer) = self.horizon_timer.replace(tokio::spawn(async move {
            wait_past(&clock, horizon_us).await;
            let _ = halt.send(true);
        })) {
            timer.abort();
        }
    }

    /// The controller's own wait at the end of a complete plan: until the
    /// clock has passed the horizon. An early stop does not come here.
    pub fn past_horizon(&self) -> impl Future<Output = ()> + Send + 'static {
        let (clock, horizon_us) = (self.clock.clone(), self.horizon_us.load(Ordering::SeqCst));
        async move { wait_past(&clock, horizon_us).await }
    }

    pub fn is_live(&self, name: &str) -> bool {
        self.registry.get(name).is_some_and(|entry| entry.handle.is_some())
    }

    pub fn is_pending(&self, name: &str) -> bool {
        self.registry.get(name).is_some_and(|entry| entry.handle.is_none())
    }

    pub fn pending_len(&self) -> usize {
        self.pending.len()
    }

    /// Request `name`. The probe registry refuses a name that is live or
    /// pending BEFORE the transport is called (B2). Otherwise the request
    /// future is polled once here, which queues the SUBSCRIBE.
    pub async fn issue(&mut self, name: &str, inc: Option<u64>, ti: Option<u16>, switch: u64) -> Issued {
        if let Some(entry) = self.registry.get(name) {
            self.refused_local += 1;
            self.sink.row(format!(
                "{{\"k\":\"err\",\"track\":{},\"ti\":{},\"inc\":{},\"switch\":{switch},\"t\":{},\"kind\":\"refused_local\",\"error\":\"name is {}\",\"code\":null,\"req\":null,\"sess\":null}}",
                js(name),
                opt(ti.map(u64::from)),
                opt(inc),
                now_us(),
                if entry.handle.is_some() { "live" } else { "pending" }
            ));
            return Issued::RefusedLocal;
        }
        let (writer, reader) = Track::new(self.namespace.clone(), name).produce();
        // Identity of this request's track for the observer lookup (an
        // address, kept as a number so that the future stays `Send`).
        let track_key = Arc::as_ptr(&writer.info) as usize;
        let mut subscriber = self.subscriber.clone();
        // No start filter and no delivery timeout (design section 1).
        let mut future: SubFuture =
            Box::pin(async move { subscriber.subscribe_open_with_params(writer, KeyValuePairs::default()).await });
        let t_req = now_us();
        let first = poll_once(&mut future).await;
        self.requests += 1;
        let link = self.trace.as_ref().and_then(|trace| trace.take_link(track_key));
        let (id_tx, id_rx) = watch::channel(match link {
            Some((sess, req)) => IdState::Known { req, sess: Some(sess) },
            None => IdState::Unknown,
        });
        let req = link.map(|(_, req)| req);
        self.sink.row(format!(
            "{{\"k\":\"req\",\"track\":{},\"ti\":{},\"inc\":{},\"switch\":{switch},\"t_req\":{t_req},\"req\":{},\"sess\":{}}}",
            js(name),
            opt(ti.map(u64::from)),
            opt(inc),
            opt(req),
            opt(link.map(|(sess, _)| sess)),
        ));
        let env = Arc::new(DrainEnv {
            sink: self.sink.clone(),
            counters: self.counters.clone(),
            hooks: self.hooks.clone(),
            clock: self.clock.clone(),
            horizon_us: self.horizon_us.clone(),
            halt: self.halt_rx.clone(),
            filler: self.filler.clone(),
            subscribed: self.plan.subscribed,
            inc,
            track: name.to_string(),
            ti,
            id: id_rx,
        });
        self.drains.push(tokio::spawn(drain_incarnation(env, reader)));
        let entry = Entry { inc, ti, enter: switch, t_req, req, sess: link.map(|(sess, _)| sess), id_tx, handle: None };
        match first {
            None => {
                self.registry.insert(name.to_string(), entry);
                self.pending.push((name.to_string(), future));
                Issued::Requested
            }
            Some((result, t_ready)) => {
                self.registry.insert(name.to_string(), entry);
                if self.settle(name.to_string(), result, true, t_ready) {
                    Issued::Requested
                } else {
                    Issued::Failed
                }
            }
        }
    }

    /// Record the answer of one request; true = acknowledged. `immediate`:
    /// the transport refused inside the first poll, before anything was sent
    /// (an exhausted request-identifier budget shows up this way, as a
    /// generic internal error; its reason text is in the tracing log only).
    /// `t_ready` is the instant at which the request's future returned its
    /// result to the poll (F07); it is the `t_ok` of an acknowledgement.
    fn settle(&mut self, name: String, result: Result<Subscribe, ServeError>, immediate: bool, t_ready: u64) -> bool {
        let Some(entry) = self.registry.get_mut(&name) else {
            // The request left the registry meanwhile; a handle that still
            // arrives is dropped (UNSUBSCRIBE).
            return false;
        };
        match result {
            Ok(handle) => {
                let t_ok = t_ready;
                let id = handle.id;
                let matches_link = entry.req.is_none_or(|req| req == id);
                if entry.req.is_none() {
                    let _ = entry.id_tx.send(IdState::Known { req: id, sess: None });
                }
                entry.req = Some(id);
                self.acknowledged += 1;
                self.sink.row(format!(
                    "{{\"k\":\"ok\",\"track\":{},\"ti\":{},\"inc\":{},\"t_ok\":{t_ok},\"t_req\":{},\"req\":{id},\"sess\":{},\"id_matches_request\":{matches_link}}}",
                    js(&name),
                    opt(entry.ti.map(u64::from)),
                    opt(entry.inc),
                    entry.t_req,
                    opt(entry.sess)
                ));
                entry.handle = Some(handle);
                true
            }
            Err(error) => {
                let code = match &error {
                    ServeError::Closed(code) => Some(*code),
                    _ => None,
                };
                self.request_errors += 1;
                self.sink.row(format!(
                    "{{\"k\":\"err\",\"track\":{},\"ti\":{},\"inc\":{},\"switch\":{},\"t\":{t_ready},\"kind\":\"{}\",\"error\":{},\"code\":{},\"req\":{},\"sess\":{}}}",
                    js(&name),
                    opt(entry.ti.map(u64::from)),
                    opt(entry.inc),
                    entry.enter,
                    if immediate { "request_failed_immediate" } else { "request_failed" },
                    js(&error.to_string()),
                    opt(code),
                    opt(entry.req),
                    opt(entry.sess)
                ));
                if entry.req.is_none() {
                    let _ = entry.id_tx.send(IdState::Never);
                }
                // The name is free again: the transport released it with the error.
                self.registry.remove(&name);
                false
            }
        }
    }

    pub fn on_answers(&mut self, done: Vec<(String, Result<Subscribe, ServeError>, u64)>) {
        for (name, result, t_ready) in done {
            self.hooks.fire(HookPoint::Settle);
            self.settle(name, result, false, t_ready);
        }
    }

    /// Poll the pending requests until none is left or `timeout` passed;
    /// returns how many are still pending.
    pub async fn wait_answers(&mut self, timeout: Duration) -> usize {
        let deadline = tokio::time::Instant::now() + timeout;
        while !self.pending.is_empty() {
            tokio::select! {
                biased;
                _ = tokio::time::sleep_until(deadline) => break,
                done = poll_pending(&mut self.pending) => self.on_answers(done),
            }
        }
        self.pending.len()
    }

    /// The request identifier of a live or pending name, once known.
    pub fn request_id(&self, name: &str) -> Option<u64> {
        self.registry.get(name).and_then(|entry| entry.req)
    }

    /// Stop reading and drop everything (used by callers that drive the
    /// controller themselves).
    pub async fn shutdown(&mut self, cause: &str) {
        self.finish(cause).await;
    }

    /// Drop the subscription of `name` now: a live handle sends UNSUBSCRIBE;
    /// a request still unacknowledged is dropped here too and classified
    /// `request_pending_at_departure` (B2). Returns the state it was in.
    pub fn depart(&mut self, name: &str, switch: Option<u64>, cause: &str) -> &'static str {
        let Some(entry) = self.registry.remove(name) else {
            self.sink.row(format!(
                "{{\"k\":\"drop\",\"track\":{},\"ti\":{},\"inc\":null,\"switch\":{},\"t\":{},\"state\":\"absent\",\"cause\":\"{cause}\",\"req\":null,\"sess\":null}}",
                js(name),
                opt(parse_track(name).map(u64::from)),
                opt(switch),
                now_us()
            ));
            return "absent";
        };
        let state = if entry.handle.is_some() { "live" } else { "pending" };
        let cause = if state == "pending" && cause == "scheduled" {
            self.pending_at_departure += 1;
            "request_pending_at_departure"
        } else {
            cause
        };
        self.sink.row(format!(
            "{{\"k\":\"drop\",\"track\":{},\"ti\":{},\"inc\":{},\"switch\":{},\"t\":{},\"state\":\"{state}\",\"cause\":\"{cause}\",\"req\":{},\"sess\":{}}}",
            js(name),
            opt(entry.ti.map(u64::from)),
            opt(entry.inc),
            opt(switch),
            now_us(),
            opt(entry.req),
            opt(entry.sess)
        ));
        if entry.handle.is_none() {
            // Dropping the future drops the transport handle inside it: the
            // name is released and UNSUBSCRIBE is queued, synchronously.
            if let Some(index) = self.pending.iter().position(|(pending, _)| pending == name) {
                drop(self.pending.remove(index));
            }
            if entry.req.is_none() {
                let _ = entry.id_tx.send(IdState::Never);
            }
        }
        drop(entry);
        state
    }

    /// One switch: every entering SUBSCRIBE first (ascending index, each
    /// actually polled), then every leaving subscription dropped (ascending
    /// index), without waiting for acknowledgements (design section 2, B2).
    pub async fn switch(&mut self, switch: u64, nominal: u64, by_enter: &HashMap<(u64, u16), u64>) {
        let t_start = now_us();
        let (enter, leave) = (self.plan.entering(switch), self.plan.leaving(switch));
        for ti in &enter {
            let inc = by_enter.get(&(switch, *ti)).copied();
            self.issue(&track_name(*ti), inc, Some(*ti), switch).await;
        }
        for ti in &leave {
            self.depart(&track_name(*ti), Some(switch), "scheduled");
        }
        self.sink.row(format!(
            "{{\"k\":\"switch\",\"j\":{switch},\"nominal_us\":{nominal},\"t_start\":{t_start},\"late_us\":{},\"t_done\":{},\"enter\":{},\"leave\":{}}}",
            t_start.saturating_sub(nominal),
            now_us(),
            arr(&enter),
            arr(&leave)
        ));
    }

    /// The inputs of the warm-up pass rule (B8), written once and flushed.
    fn gate_row(&self, session_alive: bool) {
        let window = self.plan.window(0);
        let unacked: Vec<u16> = window.iter().copied().filter(|ti| !self.is_live(&track_name(*ti))).collect();
        let tile_counts: Vec<u64> = window
            .iter()
            .map(|ti| self.counters.tile_warmup[*ti as usize].load(Ordering::Relaxed))
            .collect();
        let with_warmup = tile_counts.iter().filter(|count| **count > 0).count();
        let haptic_acked = self.is_live(HAPTIC_TRACK);
        let haptic_warmup = self.counters.haptic_warmup.load(Ordering::Relaxed);
        let pass = session_alive && haptic_acked && unacked.is_empty() && haptic_warmup > 0 && with_warmup > 0;
        self.sink.row_flush(format!(
            "{{\"k\":\"gate\",\"t\":{},\"session_alive\":{session_alive},\"haptic_acked\":{haptic_acked},\"tiles_expected\":{},\"tiles_acked\":{},\"tiles_unacked\":{},\"haptic_warmup_objects\":{haptic_warmup},\"tile_tracks\":{},\"tile_warmup_objects\":{},\"tiles_with_warmup\":{with_warmup},\"tiles_without_warmup\":{},\"pass\":{pass}}}",
            now_us(),
            window.len(),
            window.len() - unacked.len(),
            arr(&unacked),
            arr(&window),
            arr(&tile_counts),
            window.len() - with_warmup,
        ));
    }

    /// End reading, drop everything that is live or pending, and JOIN every
    /// reader (F02, F05). Readers are told to leave and leave at their next
    /// wait; a read that was already stamped is logged first. The departures
    /// release every reader that waits for its request identifier. No reader
    /// is aborted, and none is left when this returns.
    async fn finish(&mut self, cause: &str) {
        let _ = self.halt.send(true);
        let mut names: Vec<String> = self.registry.keys().cloned().collect();
        names.sort();
        for name in names {
            self.depart(&name, None, cause);
        }
        self.pending.clear();
        for drain in self.drains.drain(..) {
            let _ = drain.await;
        }
        if let Some(timer) = self.horizon_timer.take() {
            timer.abort();
            let _ = timer.await;
        }
    }

    fn report(&self, cause: EndCause, detail: String) -> SubReport {
        let sum = |list: &[AtomicU64]| list.iter().map(|count| count.load(Ordering::Relaxed)).sum::<u64>();
        SubReport {
            cause,
            detail,
            requests: self.requests,
            acknowledged: self.acknowledged,
            request_errors: self.request_errors,
            refused_local: self.refused_local,
            pending_at_departure: self.pending_at_departure,
            rx_tile_run: sum(&self.counters.tile_run),
            rx_haptic_run: self.counters.haptic_run.load(Ordering::Relaxed),
            rx_warmup: sum(&self.counters.tile_warmup) + self.counters.haptic_warmup.load(Ordering::Relaxed),
            rx_errors: self.counters.rx_errors.load(Ordering::Relaxed),
            bad_objects: self.counters.bad_objects.load(Ordering::Relaxed),
            rx_acquired: self.counters.acquired.load(Ordering::Relaxed),
            rx_logged: self.counters.logged.load(Ordering::Relaxed),
            rx_failed: self.counters.failed.load(Ordering::Relaxed),
            rx_after_horizon: self.counters.after_horizon.load(Ordering::Relaxed),
            rx_cut: self.counters.cut.load(Ordering::Relaxed),
        }
    }
}

/// `direct` topology: answer the publisher's PUBLISH_NAMESPACE and return the
/// handle (dropping it would cancel the namespace).
pub async fn answer_namespace(subscriber: &mut Subscriber, namespace: &TrackNamespace, timeout: Duration) -> Result<PublishedNamespace> {
    let deadline = tokio::time::Instant::now() + timeout;
    loop {
        let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
        ensure!(!remaining.is_zero(), "the publisher did not announce its namespace in time");
        match tokio::time::timeout(remaining, subscriber.published_namespace()).await {
            Ok(Some(mut announced)) => {
                if &announced.info.namespace != namespace {
                    continue; // dropped = refused; keep waiting for ours
                }
                announced.ok().context("answer PUBLISH_NAMESPACE")?;
                return Ok(announced);
            }
            Ok(None) => bail!("the session ended before the namespace was announced"),
            Err(_) => continue,
        }
    }
}

enum Step {
    Gate,
    Switch(u64),
    Horizon,
}

/// The subscriber engine. The caller owns the session task (through
/// `session`) and the log sink; the sink is not closed here.
pub async fn run_subscriber(
    cfg: SubConfig,
    mut subscriber: Subscriber,
    mut session: SessionWatch,
    mut stop: watch::Receiver<bool>,
    sink: LogSink,
    trace: Option<Arc<ProbeTrace>>,
) -> SubReport {
    let plan = cfg.plan.clone();
    let end_row = |report: &SubReport, sink: &LogSink, trace: &Option<Arc<ProbeTrace>>, counters: Option<&SubCounters>| {
        sink.row_flush(format!(
            "{{\"k\":\"end\",\"t\":{},\"cause\":\"{}\",\"detail\":{},\"exit_code\":{},\"requests\":{},\"acknowledged\":{},\"request_errors\":{},\"refused_local\":{},\"pending_at_departure\":{},\"rx_tile_run\":{},\"rx_haptic_run\":{},\"rx_warmup\":{},\"rx_errors\":{},\"bad_objects\":{},\"rx_acquired\":{},\"rx_logged\":{},\"rx_failed\":{},\"rx_after_horizon\":{},\"rx_cut\":{},\"payload_bytes\":{},\"header_bytes\":{},\"trace_counts\":{},\"rows_dropped\":{},\"rusage\":{}}}",
            now_us(),
            report.cause.as_str(),
            js(&report.detail),
            report.cause.exit_code(),
            report.requests,
            report.acknowledged,
            report.request_errors,
            report.refused_local,
            report.pending_at_departure,
            report.rx_tile_run,
            report.rx_haptic_run,
            report.rx_warmup,
            report.rx_errors,
            report.bad_objects,
            report.rx_acquired,
            report.rx_logged,
            report.rx_failed,
            report.rx_after_horizon,
            report.rx_cut,
            counters.map(|c| c.payload_bytes.load(Ordering::Relaxed)).unwrap_or(0),
            counters.map(|c| c.header_bytes.load(Ordering::Relaxed)).unwrap_or(0),
            trace.as_ref().map(|trace| trace.counts_json()).unwrap_or_else(|| "null".to_string()),
            sink.dropped(),
            rusage_json(),
        ));
    };

    // 0. Namespace (direct topology only).
    let _announce = if cfg.answer_namespace {
        let answered = tokio::select! {
            biased;
            _ = stopped(&mut stop) => Err((EndCause::Stopped, "stop before the namespace was announced".to_string())),
            text = session.ended() => Err((EndCause::SetupFailed, format!("session ended before the namespace was announced: {text}"))),
            result = answer_namespace(&mut subscriber, &cfg.namespace, cfg.setup_timeout) => result.map_err(|error| (EndCause::SetupFailed, format!("{error:#}"))),
        };
        match answered {
            Ok(handle) => {
                sink.row(format!("{{\"k\":\"ns_ok\",\"t\":{}}}", now_us()));
                Some(handle)
            }
            Err((cause, detail)) => {
                session.shutdown().await;
                let report = SubController::new(plan, cfg.namespace.clone(), subscriber, sink.clone(), trace.clone())
                    .report(cause, detail);
                end_row(&report, &sink, &trace, None);
                return report;
            }
        }
    } else {
        None
    };

    let mut control = SubController::new(plan.clone(), cfg.namespace.clone(), subscriber, sink.clone(), trace.clone())
        .with_hooks(cfg.hooks.clone())
        .with_clock(cfg.clock.clone());
    let incarnations = plan.incarnations();
    let by_enter: HashMap<(u64, u16), u64> = incarnations
        .iter()
        .enumerate()
        .map(|(index, inc)| ((inc.enter, inc.track), index as u64))
        .collect();

    // 1. The vibration track, then the initial window in ascending index;
    // they persist into the measured phase (B3).
    control.issue(HAPTIC_TRACK, None, None, 0).await;
    for (index, inc) in incarnations.iter().enumerate().filter(|(_, inc)| inc.enter == 0) {
        control.issue(&track_name(inc.track), Some(index as u64), Some(inc.track), 0).await;
    }

    let mut early: Option<(EndCause, String)> = None;

    // 2. Acknowledgements of the initial subscriptions, bounded; then `ready`.
    let setup_deadline = tokio::time::Instant::now() + cfg.setup_timeout;
    while early.is_none() && control.pending_len() > 0 {
        tokio::select! {
            biased;
            _ = stopped(&mut stop) => early = Some((EndCause::Stopped, "stop during set-up".to_string())),
            text = session.ended() => early = Some((EndCause::SessionEnded, format!("session ended during set-up: {text}"))),
            _ = tokio::time::sleep_until(setup_deadline) => break,
            done = poll_pending(&mut control.pending) => control.on_answers(done),
        }
    }
    if early.is_none() {
        let expected = 1 + plan.subscribed as u64;
        let live = control.registry.values().filter(|entry| entry.handle.is_some()).count() as u64;
        sink.row_flush(format!(
            "{{\"k\":\"ready\",\"t\":{},\"expected\":{expected},\"acknowledged\":{live},\"pending\":{},\"complete\":{}}}",
            now_us(),
            control.pending_len(),
            live == expected
        ));
    }

    // 3. Phase.
    let mut phase = None;
    if early.is_none() {
        let waiting = wait_phase(&cfg.phase, &plan, &cfg.ident);
        tokio::pin!(waiting);
        loop {
            tokio::select! {
                biased;
                _ = stopped(&mut stop) => { early = Some((EndCause::Stopped, "stop before the phase was known".to_string())); break; }
                text = session.ended() => { early = Some((EndCause::SessionEnded, format!("session ended before the phase was known: {text}"))); break; }
                result = &mut waiting => {
                    match result {
                        Ok(value) => phase = Some(value),
                        Err(error) => early = Some((EndCause::PhaseFailed, format!("{error:#}"))),
                    }
                    break;
                }
                done = poll_pending(&mut control.pending) => control.on_answers(done),
            }
        }
    }

    // 4. The timeline: gate inputs, switches, horizon.
    if let Some(phase) = phase {
        sink.row_flush(format!(
            "{{\"k\":\"phase\",\"t\":{},\"created_us\":{},\"warmup_start_us\":{},\"t0_us\":{},\"end_us\":{},\"read_horizon_us\":{},\"exit_deadline_us\":{}}}",
            now_us(),
            phase.created_us,
            phase.warmup_start_us,
            phase.t0_us,
            phase.t0_us + plan.duration_us(),
            phase.t0_us + plan.read_horizon_offset_us(),
            phase.t0_us + plan.exit_offset_us(),
        ));
        // B4: the read horizon is an absolute instant, known to every reader from now on.
        control.set_horizon(phase.t0_us + plan.read_horizon_offset_us());
        let mut steps: Vec<(u64, Step)> = vec![(phase.t0_us.saturating_sub(GATE_LEAD_US), Step::Gate)];
        for switch in 1..=plan.switches() {
            steps.push((phase.t0_us + plan.switch_offset_us(switch), Step::Switch(switch)));
        }
        steps.push((phase.t0_us + plan.read_horizon_offset_us(), Step::Horizon));
        'steps: for (at, step) in steps {
            // The horizon step is the normal end of reading: the controller
            // waits until the clock has PASSED the horizon, so that a read
            // which completes at exactly that instant is still admitted
            // (amendment 4, point 3). A stop or a session end stays immediate.
            let at_horizon = matches!(step, Step::Horizon);
            loop {
                let reached = {
                    let past = control.past_horizon();
                    async move {
                        if at_horizon {
                            past.await
                        } else {
                            sleep_until_us(at).await
                        }
                    }
                };
                tokio::select! {
                    biased;
                    _ = stopped(&mut stop) => { early = Some((EndCause::Stopped, "stop during the run".to_string())); break 'steps; }
                    text = session.ended() => { early = Some((EndCause::SessionEnded, format!("session ended before the read horizon: {text}"))); break 'steps; }
                    _ = reached => break,
                    done = poll_pending(&mut control.pending) => control.on_answers(done),
                }
            }
            match step {
                Step::Gate => control.gate_row(session.ended_now().is_none()),
                Step::Switch(switch) => control.switch(switch, at, &by_enter).await,
                Step::Horizon => sink.row(format!("{{\"k\":\"horizon\",\"t\":{},\"nominal_us\":{at}}}", now_us())),
            }
        }
    }

    // 5. End: stop reading, drop everything, let the UNSUBSCRIBEs leave.
    let (cause, detail) = early.unwrap_or((EndCause::Completed, "read horizon reached".to_string()));
    let drop_cause = match cause {
        EndCause::Completed => "horizon",
        EndCause::Stopped => "stop",
        EndCause::SessionEnded => "session_end",
        EndCause::SetupFailed | EndCause::PhaseFailed => "abort",
    };
    control.finish(drop_cause).await;
    // Time for the UNSUBSCRIBEs to leave. A first stop signal ends this wait
    // and is reported (F09).
    let mut stop_late = false;
    if session.ended_now().is_none() {
        tokio::select! {
            biased;
            _ = stopped(&mut stop) => stop_late = true,
            _ = tokio::time::sleep(cfg.linger) => {}
        }
    }
    // F05, quiescence before the final rows: the readers were joined by
    // `finish`; now the session task is stopped and joined. After that
    // nothing in this process produces a row of this engine.
    session.shutdown().await;
    let (cause, detail) = if cause == EndCause::Completed && (stop_late || *stop.borrow()) {
        (EndCause::Stopped, "stop during the final wait".to_string())
    } else {
        (cause, detail)
    };
    let report = control.report(cause, detail);
    end_row(&report, &sink, &trace, Some(&control.counters));
    report
}
