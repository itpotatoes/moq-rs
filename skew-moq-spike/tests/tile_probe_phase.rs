//! Tile probe (P-T): the phase-file protocol and the publisher's refusals.
//!
//! The runner's order is ledger -> manifest -> phase file: both endpoints
//! are started and ready first, then the phase file gives the warm-up start
//! and `t0`. A file observed after its warm-up start ends the attempt.
mod tile_probe_common;

use std::path::Path;
use std::time::Duration;

use moq_transport::coding::KeyValuePairs;
use moq_transport::serve::{ServeError, Track};
use serde_json::json;
use tile_probe_common::tile_probe::answer_namespace;
use tile_probe_common::tile_probe::schedule::PHASE_SCHEMA;
use tile_probe_common::*;
use tokio::sync::watch;

struct Both {
    pub_path: std::path::PathBuf,
    sub_path: std::path::PathBuf,
    pub_sink: LogSink,
    sub_sink: LogSink,
    publisher: tokio::task::JoinHandle<PubReport>,
    subscriber: tokio::task::JoinHandle<SubReport>,
    _pair: Pair,
    _stop: watch::Sender<bool>,
}

async fn start(arm: &str, plan: &Plan, phase_path: &Path, timeout: Duration) -> Both {
    let pair = pair(4_096, 4_096).await;
    let source = PhaseSource::File { path: phase_path.to_path_buf(), timeout };
    let (pub_path, sub_path) = (temp_log(&format!("{arm}-pub")), temp_log(&format!("{arm}-sub")));
    let pub_sink = LogSink::create(&pub_path, 1 << 16, Duration::from_millis(10)).unwrap();
    let sub_sink = LogSink::create(&sub_path, 1 << 16, Duration::from_millis(10)).unwrap();
    let (stop, stop_rx) = watch::channel(false);
    let publisher = tokio::spawn(run_publisher(
        pub_config(arm, plan, source.clone()),
        pair.publisher.clone(),
        pair.pub_session.clone(),
        stop_rx.clone(),
        pub_sink.clone(),
        None,
    ));
    let subscriber = tokio::spawn(run_subscriber(
        sub_config(arm, plan, source),
        pair.subscriber.clone(),
        pair.sub_session.clone(),
        stop_rx,
        sub_sink.clone(),
        None,
    ));
    Both { pub_path, sub_path, pub_sink, sub_sink, publisher, subscriber, _pair: pair, _stop: stop }
}

impl Both {
    async fn finish(self) -> (PubReport, SubReport, Vec<serde_json::Value>, Vec<serde_json::Value>) {
        let sub_report = tokio::time::timeout(STEP, self.subscriber).await.expect("subscriber ends").unwrap();
        let pub_report = tokio::time::timeout(STEP, self.publisher).await.expect("publisher ends").unwrap();
        self.pub_sink.close();
        self.sub_sink.close();
        let out = (pub_report, sub_report, rows(&self.pub_path), rows(&self.sub_path));
        let _ = std::fs::remove_file(&self.pub_path);
        let _ = std::fs::remove_file(&self.sub_path);
        out
    }
}

/// Publish by rename, as the runner must.
fn publish_phase(path: &Path, arm: &str, plan: &Plan, created_us: u64, warmup_start_us: u64) {
    let body = json!({
        "schema": PHASE_SCHEMA, "batch_id": "test-batch", "run_id": format!("test-{arm}"),
        "topology": "direct", "arm": arm, "frames": plan.frames,
        "created_us": created_us, "warmup_start_us": warmup_start_us,
        "t0_us": warmup_start_us + plan.warmup_us(),
    });
    let tmp = path.with_extension("tmp");
    std::fs::write(&tmp, serde_json::to_vec(&body).unwrap()).unwrap();
    std::fs::rename(&tmp, path).unwrap();
}

fn phase_path(name: &str) -> std::path::PathBuf {
    std::env::temp_dir().join(format!("tile-probe-test-{name}-{}-{}.phase.json", std::process::id(), skew_moq::now_us()))
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn both_endpoints_are_ready_first_and_then_follow_the_phase_file() {
    let plan = small_plan(2, 2, 0, 15, 64);
    let path = phase_path("phase-ok");
    let both = start("phaseok", &plan, &path, STEP).await;
    // What the runner waits for before it publishes the phase file.
    wait_row(&both.pub_path, "publisher ready", |row| row["k"] == "ready").await;
    let ready = wait_row(&both.sub_path, "subscriber ready", |row| row["k"] == "ready").await;
    assert_eq!((ready["complete"].as_bool(), u(&ready, "acknowledged"), u(&ready, "expected")), (Some(true), 3, 3));
    let created = skew_moq::now_us();
    // One second of lead: the file must be observed before its warm-up start.
    let warmup_start = created + 1_000_000;
    publish_phase(&path, "phaseok", &plan, created, warmup_start);

    let (pub_report, sub_report, pub_rows, sub_rows) = both.finish().await;
    let _ = std::fs::remove_file(&path);
    assert_eq!((pub_report.cause, sub_report.cause), (EndCause::Completed, EndCause::Completed));
    for rows in [&pub_rows, &sub_rows] {
        let phase = kind(rows, "phase");
        assert_eq!(phase.len(), 1);
        assert_eq!(u(phase[0], "warmup_start_us"), warmup_start);
        assert_eq!(u(phase[0], "t0_us"), warmup_start + plan.warmup_us());
        assert_eq!(u(phase[0], "read_horizon_us"), u(phase[0], "t0_us") + plan.read_horizon_offset_us());
        assert!(u(phase[0], "t") <= warmup_start, "observed before its warm-up start");
    }
    // The clocks follow the file: nominal instants of the first warm-up and run frames.
    let frames = kind(&pub_rows, "frame");
    let first = |phase: &str| frames.iter().find(|row| row["phase"] == phase && row["idx"] == 0).map(|row| u(row, "nominal_us"));
    assert_eq!(first("warmup"), Some(warmup_start));
    assert_eq!(first("run"), Some(warmup_start + plan.warmup_us()));
    assert_eq!(sub_report.rx_tile_run, 2 * 15);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_phase_file_observed_after_its_warm_up_start_ends_the_attempt() {
    let plan = small_plan(2, 2, 0, 15, 64);
    let path = phase_path("phase-late");
    let both = start("phaselate", &plan, &path, STEP).await;
    wait_row(&both.sub_path, "subscriber ready", |row| row["k"] == "ready").await;
    // Valid in itself (lead 250 ms), but its warm-up start is already past.
    let now = skew_moq::now_us();
    publish_phase(&path, "phaselate", &plan, now - 1_000_000, now - 500_000);
    let (pub_report, sub_report, pub_rows, sub_rows) = both.finish().await;
    let _ = std::fs::remove_file(&path);
    assert_phase_failure(&pub_report, &sub_report);
    for (rows, cause) in [(&pub_rows, pub_report.cause), (&sub_rows, sub_report.cause)] {
        let end = kind(rows, "end");
        let expected = if cause == EndCause::PhaseFailed { ("phase_failed", 12) } else { ("session_ended", 13) };
        assert_eq!((s(end[0], "cause"), u(end[0], "exit_code")), expected);
        assert!(kind(rows, "phase").is_empty() && kind(rows, "obj").is_empty() && kind(rows, "rx").is_empty());
        assert_eq!(rows.last().unwrap()["k"], "log_end");
    }
    assert!(kind(&sub_rows, "drop").iter().all(|row| row["cause"] == "abort" || row["cause"] == "session_end"));
}

/// The contract of a failed phase: the side that reads the file ends with
/// `phase_failed` (12). Its peer normally does the same on its own reading;
/// if the first side's session is gone before that, the peer ends with
/// `session_ended` (13) instead. At least one side reports the phase.
fn assert_phase_failure(pub_report: &PubReport, sub_report: &SubReport) {
    let causes = [pub_report.cause, sub_report.cause];
    assert!(causes.contains(&EndCause::PhaseFailed), "{causes:?}");
    assert!(causes.iter().all(|cause| matches!(cause, EndCause::PhaseFailed | EndCause::SessionEnded)), "{causes:?}");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn no_phase_file_within_the_bound_ends_the_attempt() {
    let plan = small_plan(2, 2, 0, 15, 64);
    let path = phase_path("phase-absent");
    let both = start("phaseabsent", &plan, &path, Duration::from_millis(400)).await;
    let (pub_report, sub_report, _, _) = both.finish().await;
    assert_phase_failure(&pub_report, &sub_report);
    // The publisher began to wait first, so its own bound expires first.
    assert_eq!(pub_report.cause, EndCause::PhaseFailed);
    assert!(pub_report.detail.contains("no phase file"), "{}", pub_report.detail);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_publisher_refuses_names_outside_its_universe_and_keeps_serving() {
    let plan = small_plan(8, 8, 0, 15, 64);
    let mut pair = pair(4_096, 4_096).await;
    let path = temp_log("refuse-pub");
    let sink = LogSink::create(&path, 1 << 12, Duration::from_millis(10)).unwrap();
    let (stop, stop_rx) = watch::channel(false);
    let engine = tokio::spawn(run_publisher(
        pub_config("refuse", &plan, PhaseSource::Fixed(phase_in(&plan, 600_000))),
        pair.publisher.clone(),
        pair.pub_session.clone(),
        stop_rx,
        sink.clone(),
        None,
    ));
    let _announce = answer_namespace(&mut pair.subscriber, &namespace("refuse"), STEP).await.expect("namespace");
    for name in ["pc-t008", "video", "pc-t8"] {
        let (writer, _reader) = Track::new(namespace("refuse"), name).produce();
        let error = tokio::time::timeout(STEP, pair.subscriber.subscribe_open_with_params(writer, KeyValuePairs::default()))
            .await
            .expect("an answer in time")
            .err()
            .unwrap_or_else(|| panic!("'{name}' must be refused"));
        assert!(matches!(error, ServeError::Closed(_)), "{name}: {error}");
    }
    let (writer, _reader) = Track::new(namespace("refuse"), "pc-t007").produce();
    let handle = tokio::time::timeout(STEP, pair.subscriber.subscribe_open_with_params(writer, KeyValuePairs::default()))
        .await
        .expect("an answer in time")
        .expect("a name inside the universe is served");
    assert!(pair.pub_session.ended_now().is_none() && pair.sub_session.ended_now().is_none());
    drop(handle);
    stop.send(true).unwrap();
    let report = tokio::time::timeout(STEP, engine).await.expect("publisher ends").unwrap();
    sink.close();
    let rows = rows(&path);
    let _ = std::fs::remove_file(&path);
    assert_eq!(report.subscribes_seen, 4);
    assert_eq!(kind(&rows, "refuse").len(), 3);
    assert_eq!(kind(&rows, "sub").len(), 1);
}
