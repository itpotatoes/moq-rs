//! Tile probe (P-T): quiescence of the subscriber engine at a forced end
//! (review F05). One test only: the transport observer is process-global.
//!
//! The subscriber is stopped while a tile object is half-sent (its reader is
//! inside that object, the stream is open). When the engine returns, its
//! readers and its session task are gone: the publisher then completes the
//! object, and nothing of the subscriber's session may follow the `end` row.
mod tile_probe_common;

use std::time::Duration;

use tile_probe_common::tile_probe::trace::{ProbeTrace, Role};
use tile_probe_common::*;
use tokio::sync::watch;

const RECEIVE: [&str; 4] = ["receive_registered", "receive_complete", "receive_timeout", "receive_interrupted"];

fn receive_counts(trace: &ProbeTrace) -> Vec<u64> {
    let counts: serde_json::Value = serde_json::from_str(&trace.counts_json()).unwrap();
    RECEIVE.iter().map(|name| u(&counts, name)).collect()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_stopped_subscriber_is_quiescent_before_its_final_rows() {
    let plan = small_plan(1, 1, 0, 300, 2 * 1024 * 1024);
    let mut hooks = HookSet::default();
    let mut gate = hooks.gate(|point| matches!(point, HookPoint::TileHead { warmup: false, idx: 3, .. }));
    let pair = pair(4_096, 4_096).await;
    let phase = PhaseSource::Fixed(phase_in(&plan, 500));
    let (pub_path, sub_path) = (temp_log("quiesce-pub"), temp_log("quiesce-sub"));
    let pub_sink = LogSink::create(&pub_path, 1 << 16, Duration::from_millis(20)).unwrap();
    let sub_sink = LogSink::create(&sub_path, 1 << 16, Duration::from_millis(20)).unwrap();
    let trace = ProbeTrace::new(Role::Subscriber, sub_sink.clone());
    trace.install().expect("the only observer of this process");
    let (pub_stop, pub_stop_rx) = watch::channel(false);
    let (sub_stop, sub_stop_rx) = watch::channel(false);
    let publisher = tokio::spawn(run_publisher(
        PubConfig { hooks: hooks.build(), ..pub_config("quiesce", &plan, phase.clone()) },
        pair.publisher.clone(),
        pair.pub_session.clone(),
        pub_stop_rx,
        pub_sink.clone(),
        None,
    ));
    let subscriber = tokio::spawn(run_subscriber(
        sub_config("quiesce", &plan, phase),
        pair.subscriber.clone(),
        pair.sub_session.clone(),
        sub_stop_rx,
        sub_sink.clone(),
        Some(trace.clone()),
    ));

    // The producer is held inside run frame 3; the subscriber's transport
    // has taken that object's header and waits for its last bytes.
    gate.reached().await;
    let deadline = tokio::time::Instant::now() + STEP;
    loop {
        let counts = receive_counts(&trace);
        if counts[0] > counts[1] {
            break;
        }
        assert!(tokio::time::Instant::now() < deadline, "the held object never reached the subscriber: {counts:?}");
        tokio::time::sleep(Duration::from_millis(5)).await;
    }

    sub_stop.send(true).unwrap();
    let sub_report = tokio::time::timeout(STEP, subscriber).await.expect("the subscriber engine ends").unwrap();
    assert_eq!(sub_report.cause, EndCause::Stopped);
    assert!(sub_report.rx_cut >= 1, "a reader was inside the held object: {sub_report:?}");
    let at_return = receive_counts(&trace);

    // The publisher goes on and completes the object.
    gate.release();
    tokio::time::sleep(Duration::from_millis(300)).await;
    assert_eq!(receive_counts(&trace), at_return, "a receive callback ran after the subscriber engine had returned");
    // The publisher ends on its own when it sees the session gone; the stop
    // flag only bounds the test if it does not.
    let _ = pub_stop.send(true);
    tokio::time::timeout(STEP, publisher).await.expect("the publisher engine ends").unwrap();
    pub_sink.close();
    let summary = sub_sink.close();
    assert_eq!((summary.io_errors, summary.dropped), (0, 0));
    let rows = rows(&sub_path);
    let _ = std::fs::remove_file(&pub_path);
    let _ = std::fs::remove_file(&sub_path);

    // Every downstream incarnation reported its end, and the teardown of the
    // open streams is in the log, all before the `end` row.
    let end = rows.iter().position(|row| row["k"] == "end").expect("an end row");
    let reqs = kind(&rows[..end], "req");
    assert_eq!(kind(&rows[..end], "track_end").len(), reqs.len());
    assert!(kind(&rows[..end], "trc").iter().any(|row| row["b"] == "receive_interrupted"), "the open streams ended at the teardown");
    let counts = &rows[end]["trace_counts"];
    assert_eq!(RECEIVE.iter().map(|name| u(counts, name)).collect::<Vec<_>>(), at_return, "the end row holds the final counts");
    // After the `end` row: nothing of the subscriber's own session. (The
    // observer is process-global, so control rows of the publisher's session,
    // which lives in this test process too, may follow; they carry its `sess`.)
    let own = u(reqs[0], "sess");
    for row in &rows[end + 1..] {
        let foreign_control = row["k"] == "ctl" && row["sess"].as_u64() != Some(own);
        assert!(row["k"] == "hb" || row["k"] == "log_end" || foreign_control, "a row of the subscriber after its end row: {row}");
    }
}
