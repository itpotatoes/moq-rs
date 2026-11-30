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
    run_publisher, run_subscriber, EndCause, PhaseSource, PubConfig, PubReport, SessionWatch, SubConfig, SubReport,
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
    let socket = std::net::UdpSocket::bind("127.0.0.1:0").unwrap();
    let addr = socket.local_addr().unwrap();
    let mut server_endpoint = quic::Endpoint::new(quic::Config::with_socket(socket, None, tls_config(true))).unwrap();
    let mut server = server_endpoint.server.take().expect("server side");
    let sub_config = SessionConfig { max_request_id: sub_max, data_priority_mapping: DataPriorityMapping::MoqtV2 };
    let accept = tokio::spawn(async move {
        let (session, _path, transport) = server.accept().await.expect("an inbound session");
        let (session, _publisher, subscriber) =
            Session::accept_with_config(session, None, transport, sub_config).await.expect("SETUP (accept)");
        (session, subscriber.expect("subscriber role"), server)
    });
    let client_endpoint =
        quic::Endpoint::new(quic::Config::new("127.0.0.1:0".parse().unwrap(), None, tls_config(false)).unwrap()).unwrap();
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
    let pair = pair(4_096, 4_096).await;
    let phase = PhaseSource::Fixed(phase_in(&plan, lead_ms));
    let (pub_path, sub_path) = (temp_log(&format!("{arm}-pub")), temp_log(&format!("{arm}-sub")));
    let pub_sink = LogSink::create(&pub_path, 1 << 16, Duration::from_millis(20)).unwrap();
    let sub_sink = LogSink::create(&sub_path, 1 << 16, Duration::from_millis(20)).unwrap();
    let (stop_tx, stop_rx) = watch::channel(false);
    let publisher = tokio::spawn(run_publisher(
        pub_config(arm, &plan, phase.clone()),
        pair.publisher.clone(),
        pair.pub_session.clone(),
        stop_rx.clone(),
        pub_sink.clone(),
        None,
    ));
    let subscriber = tokio::spawn(run_subscriber(
        sub_config(arm, &plan, phase),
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
    assert_eq!(pub_sink.close().io_errors, 0);
    assert_eq!(sub_sink.close().io_errors, 0);
    let out = RunOut { pub_report, sub_report, pub_rows: rows(&pub_path), sub_rows: rows(&sub_path) };
    let _ = std::fs::remove_file(pub_path);
    let _ = std::fs::remove_file(sub_path);
    drop(stop_tx);
    drop(pair);
    out
}

pub fn u(row: &Value, key: &str) -> u64 {
    row[key].as_u64().unwrap_or_else(|| panic!("row lacks the integer '{key}': {row}"))
}

pub fn s<'a>(row: &'a Value, key: &str) -> &'a str {
    row[key].as_str().unwrap_or_else(|| panic!("row lacks the string '{key}': {row}"))
}
