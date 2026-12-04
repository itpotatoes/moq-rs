//! In-process harness of the tile-probe (P-T) tests: real moq-transport
//! sessions over QUIC on 127.0.0.1 (ports chosen by the OS), the publisher
//! as QUIC client and the subscriber as QUIC server (the `direct` topology).
//! TLS: the test-only self-signed certificate committed under
//! `moq-relay-ietf/tests/fixtures/` (verification is also disabled).
//!
//! The request maximum of each side is a parameter (the shared relay helpers
//! fix 100). Nothing here certifies the pinned relay binary.
#![allow(dead_code)]

#[path = "../../src/tile_probe/mod.rs"]
pub mod tile_probe;

use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use moq_native_ietf::{quic, tls};
use moq_transport::coding::TrackNamespace;
use moq_transport::session::{DataPriorityMapping, Publisher, Session, SessionConfig, Subscriber};
use serde_json::Value;
use skew_moq::now_us;
use tokio::sync::watch;

pub use tile_probe::log::LogSink;
pub use tile_probe::schedule::{Phase, Plan, RunIdent};
pub use tile_probe::{
    run_publisher, run_subscriber, EndCause, HookPoint, Hooks, PhaseSource, PubConfig, PubReport, SessionWatch, SubConfig,
    SubReport,
};

/// Liveness bound of a test step; never a measurement.
pub const STEP: Duration = Duration::from_secs(20);

fn fixture(name: &str) -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../moq-relay-ietf/tests/fixtures").join(name)
}

fn tls_config(server: bool) -> tls::Config {
    let mut args = tls::Args {
        root: vec![fixture("localhost-test-only.crt")],
        disable_verify: true,
        ..Default::default()
    };
    if server {
        args.cert = vec![fixture("localhost-test-only.crt")];
        args.key = vec![fixture("localhost-test-only.key")];
    }
    args.load().expect("test TLS config")
}

/// One publisher session and one subscriber session, connected.
pub struct Pair {
    pub publisher: Publisher,
    pub subscriber: Subscriber,
    pub pub_session: SessionWatch,
    pub sub_session: SessionWatch,
    /// `Some(text)` once the publisher-side session task ended.
    pub pub_end: watch::Receiver<Option<String>>,
    pub sub_end: watch::Receiver<Option<String>>,
    _keep: Vec<Box<dyn std::any::Any + Send>>,
}

/// `pub_max` is the request maximum the PUBLISHER advertises, i.e. the
/// budget of the subscriber's requests; `sub_max` the other direction.
pub async fn pair(pub_max: u64, sub_max: u64) -> Pair {
    configured_pair(pub_max, sub_max, false).await
}

/// Only pilot regressions opt into the same endpoint settings as its binaries.
pub async fn pilot_pair(pub_max: u64, sub_max: u64) -> Pair {
    configured_pair(pub_max, sub_max, true).await
}

async fn configured_pair(pub_max: u64, sub_max: u64, pilot: bool) -> Pair {
    let socket = std::net::UdpSocket::bind("127.0.0.1:0").unwrap();
    let addr = socket.local_addr().unwrap();
    let config = if pilot {skew_moq::e2e_tile::endpoint::receiver(socket, tls_config(true))}
        else {quic::Config::with_socket(socket, None, tls_config(true))};
    let mut server_endpoint = quic::Endpoint::new(config).unwrap();
    let mut server = server_endpoint.server.take().expect("server side");
    let sub_config = SessionConfig { max_request_id: sub_max, data_priority_mapping: DataPriorityMapping::MoqtV2 };
    let accept = tokio::spawn(async move {
        let (session, _path, transport) = server.accept().await.expect("an inbound session");
        let (session, _publisher, subscriber) =
            Session::accept_with_config(session, None, transport, sub_config).await.expect("SETUP (accept)");
        (session, subscriber.expect("subscriber role"), server)
    });
    let config = if pilot {skew_moq::e2e_tile::endpoint::publisher(tls_config(false)).unwrap()}
        else {quic::Config::new("127.0.0.1:0".parse().unwrap(), None, tls_config(false)).unwrap()};
    let client_endpoint = quic::Endpoint::new(config).unwrap();
    let url = url::Url::parse(&format!("https://{addr}")).unwrap();
    let (session, _cid, transport) =
        tokio::time::timeout(STEP, client_endpoint.client.connect(&url, None)).await.expect("connect in time").expect("connect");
    let pub_config = SessionConfig { max_request_id: pub_max, data_priority_mapping: DataPriorityMapping::MoqtV2 };
    let (pub_session, publisher, _subscriber) =
        tokio::time::timeout(STEP, Session::connect_with_config(session, None, transport, pub_config))
            .await
            .expect("SETUP in time")
            .expect("SETUP (connect)");
    let (sub_session, subscriber, server) = tokio::time::timeout(STEP, accept).await.expect("accept in time").unwrap();
    let (pub_session, pub_end) = SessionWatch::of_task(tokio::spawn(pub_session.run()));
    let (sub_session, sub_end) = SessionWatch::of_task(tokio::spawn(sub_session.run()));
    Pair {
        publisher,
        subscriber,
        pub_session,
        sub_session,
        pub_end,
        sub_end,
        _keep: vec![Box::new(server_endpoint), Box::new(client_endpoint), Box::new(server)],
    }
}

pub fn temp_log(name: &str) -> PathBuf {
    std::env::temp_dir().join(format!("tile-probe-test-{name}-{}-{}.jsonl", std::process::id(), now_us()))
}

/// Every row of a log; a row that is not JSON fails the test.
pub fn rows(path: &Path) -> Vec<Value> {
    std::fs::read_to_string(path)
        .unwrap_or_else(|e| panic!("read {}: {e}", path.display()))
        .lines()
        .map(|line| serde_json::from_str(line).unwrap_or_else(|e| panic!("bad row {line}: {e}")))
        .collect()
}

pub fn kind<'a>(rows: &'a [Value], k: &str) -> Vec<&'a Value> {
    rows.iter().filter(|row| row["k"] == k).collect()
}

/// Wait (bounded) until the log holds a row that satisfies `found`.
pub async fn wait_row(path: &Path, what: &str, found: impl Fn(&Value) -> bool) -> Value {
    let deadline = tokio::time::Instant::now() + STEP;
    loop {
        if let Ok(text) = std::fs::read_to_string(path) {
            for line in text.lines() {
                if let Ok(row) = serde_json::from_str::<Value>(line) {
                    if found(&row) {
                        return row;
                    }
                }
            }
        }
        assert!(tokio::time::Instant::now() < deadline, "no row in time: {what}");
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
}

/// A small plan: 30/90 Hz, 15-frame switch period, 15 warm-up frames (the
/// gate inputs are written 250 ms before `t0`, so the warm-up must be longer).
pub fn small_plan(subscribed: u16, universe: u16, step: u16, frames: u64, tile_bytes: u32) -> Plan {
    let plan = Plan {
        subscribed,
        universe,
        step,
        frames,
        warmup_frames: 15,
        pc_rate_hz: 30,
        haptic_rate_hz: 90,
        switch_period_frames: 15,
        tile_bytes,
        read_tail_us: 1_000_000,
        exit_tail_us: 3_000_000,
    };
    plan.validate().expect("valid test plan");
    plan
}

pub fn ident(arm: &str) -> RunIdent {
    RunIdent { batch_id: "test-batch".into(), run_id: format!("test-{arm}"), topology: "direct".into(), arm: arm.into() }
}

pub fn namespace(arm: &str) -> TrackNamespace {
    TrackNamespace::from_utf8_path(&format!("test-{arm}"))
}

/// Warm-up starts `lead_ms` from now.
pub fn phase_in(plan: &Plan, lead_ms: u64) -> Phase {
    let created = now_us();
    let warmup_start_us = created + lead_ms * 1_000;
    Phase { created_us: created, warmup_start_us, t0_us: warmup_start_us + plan.warmup_us() }
}

/// One second of a synthetic 8 kHz 16-bit waveform (cyclic).
pub fn pcm() -> Arc<Vec<u8>> {
    Arc::new((0..8_000u32).flat_map(|sample| ((sample % 2_000) as i16).to_le_bytes()).collect())
}

pub fn pub_config(arm: &str, plan: &Plan, phase: PhaseSource) -> PubConfig {
    PubConfig {
        ident: ident(arm),
        plan: plan.clone(),
        namespace: namespace(arm),
        haptic_pcm: pcm(),
        phase,
        setup_timeout: STEP,
        end_grace_us: 2_000_000,
        linger: Duration::from_millis(100),
        hooks: Hooks::default(),
    }
}

pub fn sub_config(arm: &str, plan: &Plan, phase: PhaseSource) -> SubConfig {
    SubConfig {
        ident: ident(arm),
        plan: plan.clone(),
        namespace: namespace(arm),
        phase,
        answer_namespace: true,
        setup_timeout: STEP,
        linger: Duration::from_millis(100),
        clock: tile_probe::monotonic_clock(),
        hooks: Hooks::default(),
    }
}

pub struct RunOut {
    pub pub_report: PubReport,
    pub sub_report: SubReport,
    pub pub_rows: Vec<Value>,
    pub sub_rows: Vec<Value>,
}

/// Both engines over one pair, to their own ends; `stop_after` sets the stop
/// flag of both after that long (the bounded-stop test).
pub async fn run_pair(arm: &str, plan: Plan, lead_ms: u64, stop_after: Option<Duration>) -> RunOut {
    run_pair_with(arm, plan, lead_ms, stop_after, Hooks::default(), Hooks::default()).await
}

pub async fn run_pair_with(
    arm: &str,
    plan: Plan,
    lead_ms: u64,
    stop_after: Option<Duration>,
    pub_hooks: Hooks,
    sub_hooks: Hooks,
) -> RunOut {
    let pair = pair(4_096, 4_096).await;
    let phase = PhaseSource::Fixed(phase_in(&plan, lead_ms));
    let (pub_path, sub_path) = (temp_log(&format!("{arm}-pub")), temp_log(&format!("{arm}-sub")));
    let pub_sink = LogSink::create(&pub_path, 1 << 16, Duration::from_millis(20)).unwrap();
    let sub_sink = LogSink::create(&sub_path, 1 << 16, Duration::from_millis(20)).unwrap();
    let (stop_tx, stop_rx) = watch::channel(false);
    let publisher = tokio::spawn(run_publisher(
        PubConfig { hooks: pub_hooks, ..pub_config(arm, &plan, phase.clone()) },
        pair.publisher.clone(),
        pair.pub_session.clone(),
        stop_rx.clone(),
        pub_sink.clone(),
        None,
    ));
    let subscriber = tokio::spawn(run_subscriber(
        SubConfig { hooks: sub_hooks, ..sub_config(arm, &plan, phase) },
        pair.subscriber.clone(),
        pair.sub_session.clone(),
        stop_rx,
        sub_sink.clone(),
        None,
    ));
    if let Some(after) = stop_after {
        tokio::time::sleep(after).await;
        stop_tx.send(true).unwrap();
    }
    let bound = Duration::from_micros(plan.warmup_us() + plan.exit_offset_us()) + STEP;
    let sub_report = tokio::time::timeout(bound, subscriber).await.expect("subscriber engine ends").unwrap();
    let pub_report = tokio::time::timeout(bound, publisher).await.expect("publisher engine ends").unwrap();
    // The engines are quiescent when they return: the close finds nothing
    // lost, and nothing is offered to a closed log afterwards (F05).
    for sink in [&pub_sink, &sub_sink] {
        let summary = sink.close();
        assert_eq!((summary.io_errors, summary.dropped, summary.after_close), (0, 0, 0));
    }
    tokio::time::sleep(Duration::from_millis(50)).await;
    assert_eq!((pub_sink.after_close(), sub_sink.after_close()), (0, 0), "a row was offered after an engine had returned");
    let out = RunOut { pub_report, sub_report, pub_rows: rows(&pub_path), sub_rows: rows(&sub_path) };
    let _ = std::fs::remove_file(pub_path);
    let _ = std::fs::remove_file(sub_path);
    drop(stop_tx);
    drop(pair);
    out
}

/// How long a hold waits between two nudges of the runtime.
const HOLD_SLICE: Duration = Duration::from_millis(2);

/// Test hooks of one engine: gates, watches and pauses at hook points.
///
/// A hook runs on a runtime worker inside an engine task. A gate or a pause
/// blocks that thread, so it tells the runtime first (`block_in_place`):
/// otherwise the task the engine has just woken (the forwarder of the object
/// it wrote) stays parked in that worker's private slot until the thread
/// returns, and nothing of the track is forwarded meanwhile. Tests that use
/// gates or pauses therefore need the multi-thread runtime.
///
/// While an engine thread is held under the engine's lock, a second engine
/// task can block on that lock and take its worker thread with it. If that
/// was the last worker awake, nothing drives the runtime's timers and sockets
/// until the hold ends (the other workers sleep and nothing wakes them). The
/// hold therefore nudges the runtime every two milliseconds with an empty
/// task, which wakes a sleeping worker; that worker then waits on the driver.
#[derive(Default)]
pub struct HookSet {
    actions: Vec<Box<dyn Fn(HookPoint) + Send + Sync>>,
}

/// The engine thread that reaches the gated point reports it and then waits
/// (bounded) until the test releases it. One shot: the first match only.
pub struct Gate {
    reached: tokio::sync::mpsc::UnboundedReceiver<HookPoint>,
    released: Arc<(std::sync::Mutex<bool>, std::sync::Condvar)>,
    /// The engine thread gave up waiting: the interleaving the test wanted
    /// was not held. Recorded by the hook (which must not panic: it runs
    /// under the engine's lock) and asserted by the test task in `release`.
    timed_out: Arc<std::sync::atomic::AtomicBool>,
}

impl Gate {
    pub async fn reached(&mut self) -> HookPoint {
        tokio::time::timeout(STEP, self.reached.recv()).await.expect("the gate is reached in time").expect("the hook is alive")
    }

    fn open(&self) {
        *self.released.0.lock().unwrap() = true;
        self.released.1.notify_all();
    }

    /// Let the engine go on. Fails the test if the gate had already given up.
    pub fn release(&self) {
        self.open();
        assert!(
            !self.timed_out.load(std::sync::atomic::Ordering::SeqCst),
            "the gate timed out before it was released: the engine was not held for the whole interleaving"
        );
    }
}

impl Drop for Gate {
    fn drop(&mut self) {
        self.open(); // a failing test must not hold an engine thread
    }
}

impl HookSet {
    /// Hold the engine at the first point that matches until the gate is released.
    pub fn gate(&mut self, matches: impl Fn(&HookPoint) -> bool + Send + Sync + 'static) -> Gate {
        let (tx, rx) = tokio::sync::mpsc::unbounded_channel();
        let released = Arc::new((std::sync::Mutex::new(false), std::sync::Condvar::new()));
        let armed = std::sync::atomic::AtomicBool::new(true);
        let state = released.clone();
        let timed_out = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let gave_up = timed_out.clone();
        self.actions.push(Box::new(move |point| {
            if matches(&point) && armed.swap(false, std::sync::atomic::Ordering::SeqCst) {
                let _ = tx.send(point);
                let runtime = tokio::runtime::Handle::current();
                tokio::task::block_in_place(|| {
                    // Bounded: a test that forgets the release fails, it does not hang.
                    let deadline = std::time::Instant::now() + Duration::from_secs(15);
                    let mut released = state.0.lock().unwrap();
                    while !*released {
                        if std::time::Instant::now() >= deadline {
                            gave_up.store(true, std::sync::atomic::Ordering::SeqCst);
                            break;
                        }
                        released = state.1.wait_timeout(released, HOLD_SLICE).unwrap().0;
                        drop(runtime.spawn(async {})); // keep the runtime's driver attended
                    }
                });
            }
        }));
        Gate { reached: rx, released, timed_out }
    }

    /// Report every point that matches; the engine is not held.
    pub fn watch(
        &mut self,
        matches: impl Fn(&HookPoint) -> bool + Send + Sync + 'static,
    ) -> tokio::sync::mpsc::UnboundedReceiver<HookPoint> {
        let (tx, rx) = tokio::sync::mpsc::unbounded_channel();
        self.actions.push(Box::new(move |point| {
            if matches(&point) {
                let _ = tx.send(point);
            }
        }));
        rx
    }

    /// Sleep at every point that matches.
    pub fn pause(&mut self, matches: impl Fn(&HookPoint) -> bool + Send + Sync + 'static, pause: Duration) {
        self.actions.push(Box::new(move |point| {
            if matches(&point) {
                let runtime = tokio::runtime::Handle::current();
                tokio::task::block_in_place(|| {
                    let end = std::time::Instant::now() + pause;
                    while std::time::Instant::now() < end {
                        std::thread::sleep(HOLD_SLICE.min(end.saturating_duration_since(std::time::Instant::now())));
                        drop(runtime.spawn(async {})); // keep the runtime's driver attended
                    }
                });
            }
        }));
    }

    pub fn build(self) -> Hooks {
        let actions = self.actions;
        Hooks {
            on: Some(Arc::new(move |point| {
                for action in &actions {
                    action(point);
                }
            })),
        }
    }
}

/// The next point a `watch` reports, bounded.
pub async fn watched(rx: &mut tokio::sync::mpsc::UnboundedReceiver<HookPoint>, what: &str) -> HookPoint {
    tokio::time::timeout(STEP, rx.recv()).await.unwrap_or_else(|_| panic!("no hook point in time: {what}")).expect("the hook is alive")
}

/// N04: the subscriber's `end` row accounts for every acquired read once,
/// and the logged class is the receive rows of the log.
pub fn assert_receive_census(rows: &[Value]) {
    let end = kind(rows, "end")[0];
    assert_eq!(
        u(end, "rx_acquired"),
        u(end, "rx_logged") + u(end, "rx_failed") + u(end, "rx_after_horizon") + u(end, "rx_cut"),
        "an acquired read is in no class, or in two: {end}"
    );
    assert_eq!(u(end, "rx_logged"), (kind(rows, "rx").len() + kind(rows, "rx_bad").len()) as u64);
    let failed = kind(rows, "rx_err").iter().filter(|row| row["object"].is_u64()).count();
    assert_eq!(u(end, "rx_failed"), failed as u64);
}

/// F05: the `end` row of an engine is its last row; only `log_end` follows.
pub fn assert_end_is_last(rows: &[Value]) {
    let position = rows.iter().position(|row| row["k"] == "end").expect("an end row");
    let after: Vec<&Value> = rows[position + 1..].iter().filter(|row| row["k"] != "hb").collect();
    assert_eq!(after.len(), 1, "rows after the end row: {after:?}");
    assert_eq!(after[0]["k"], "log_end");
    // File order is enqueue order.
    let stamps: Vec<u64> = rows.iter().filter_map(|row| row["q"].as_u64()).collect();
    assert!(stamps.windows(2).all(|pair| pair[0] <= pair[1]), "q decreases along the file");
}

pub fn u(row: &Value, key: &str) -> u64 {
    row[key].as_u64().unwrap_or_else(|| panic!("row lacks the integer '{key}': {row}"))
}

pub fn s<'a>(row: &'a Value, key: &str) -> &'a str {
    row[key].as_str().unwrap_or_else(|| panic!("row lacks the string '{key}': {row}"))
}
