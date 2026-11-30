//! Tile probe (P-T): the probe-local transport observer in the SUBSCRIBER
//! role. One test only: the observer is process-global.
//!
//! With the observer every request row carries its request identifier at
//! request time (bound inside the first poll of the request), and every
//! receive row carries request identifier and session (B3).
mod tile_probe_common;

use std::collections::HashMap;
use std::time::Duration;

use tile_probe_common::tile_probe::trace::{ProbeTrace, Role};
use tile_probe_common::*;
use tokio::sync::watch;

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_subscriber_log_carries_request_identifiers_from_the_request_on() {
    let plan = small_plan(4, 6, 2, 45, 64);
    let pair = pair(4_096, 4_096).await;
    let phase = PhaseSource::Fixed(phase_in(&plan, 500));
    let (pub_path, sub_path) = (temp_log("trace-sub-pub"), temp_log("trace-sub"));
    let pub_sink = LogSink::create(&pub_path, 1 << 16, Duration::from_millis(20)).unwrap();
    let sub_sink = LogSink::create(&sub_path, 1 << 16, Duration::from_millis(20)).unwrap();
    let trace = ProbeTrace::new(Role::Subscriber, sub_sink.clone());
    trace.install().expect("the only observer of this process");
    let (_stop_tx, stop_rx) = watch::channel(false);
    let publisher = tokio::spawn(run_publisher(
        pub_config("tracesub", &plan, phase.clone()),
        pair.publisher.clone(),
        pair.pub_session.clone(),
        stop_rx.clone(),
        pub_sink.clone(),
        None,
    ));
    let subscriber = tokio::spawn(run_subscriber(
        sub_config("tracesub", &plan, phase),
        pair.subscriber.clone(),
        pair.sub_session.clone(),
        stop_rx,
        sub_sink.clone(),
        Some(trace),
    ));
    let sub_report = tokio::time::timeout(STEP, subscriber).await.expect("subscriber ends").unwrap();
    let pub_report = tokio::time::timeout(STEP, publisher).await.expect("publisher ends").unwrap();
    assert_eq!((pub_report.cause, sub_report.cause), (EndCause::Completed, EndCause::Completed));
    pub_sink.close();
    sub_sink.close();
    let rows = rows(&sub_path);
    let _ = std::fs::remove_file(&pub_path);
    let _ = std::fs::remove_file(&sub_path);

    // Request rows: identifier and session known at request time; the
    // acknowledgement confirms the same identifier.
    let reqs = kind(&rows, "req");
    assert_eq!(reqs.len(), 1 + 4 + 2 * 2);
    let mut req_of_track_inc: HashMap<(String, Option<u64>), u64> = HashMap::new();
    for row in &reqs {
        assert!(row["req"].is_u64() && row["sess"].is_u64(), "{row}");
        req_of_track_inc.insert((s(row, "track").to_string(), row["inc"].as_u64()), u(row, "req"));
    }
    for row in kind(&rows, "ok") {
        assert_eq!(row["id_matches_request"], true);
        assert_eq!(req_of_track_inc[&(s(row, "track").to_string(), row["inc"].as_u64())], u(row, "req"));
        assert!(u(row, "t_ok") >= u(row, "t_req"));
    }
    // Identifiers are issued in request order (ascending track index at a switch).
    let ids: Vec<u64> = reqs.iter().map(|row| u(row, "req")).collect();
    assert!(ids.windows(2).all(|pair| pair[1] == pair[0] + 2), "{ids:?}");

    // Receive rows: request identifier and session on every row.
    let rx = kind(&rows, "rx");
    assert!(!rx.is_empty());
    for row in &rx {
        assert!(row["req"].is_u64() && row["sess"].is_u64(), "{row}");
        assert_eq!(req_of_track_inc[&(s(row, "track").to_string(), row["inc"].as_u64())], u(row, "req"));
    }

    // Control observations of this session: SUBSCRIBE written, SUBSCRIBE_OK decoded.
    let ctl = kind(&rows, "ctl");
    for row in &reqs {
        let id = u(row, "req");
        let sent = ctl.iter().find(|c| c["msg"] == "subscribe_sent" && c["req"] == id).expect("subscribe_sent");
        assert!(u(sent, "t_begin") >= u(row, "t_req"), "written after the application asked");
        assert!(ctl.iter().any(|c| c["msg"] == "subscribe_ok_received" && c["req"] == id));
    }
    assert_eq!(kind(&rows, "link").len(), reqs.len());
    // Normal receive completions are counted, not logged row by row.
    let end = &kind(&rows, "end")[0];
    assert_eq!(u(&end["trace_counts"], "receive_complete"), rx.len() as u64);
    assert!(kind(&rows, "trc").iter().all(|row| row["b"] != "receive_complete"));
}
