//! Tile probe (P-T): cancellation and stop.
//!
//! * UNSUBSCRIBE before the first object and in mid-object: a clean end on
//!   both sides and no new production after the publisher observed the
//!   cancellation. It is NOT asserted that no complete object arrives
//!   afterwards: bytes already handed to QUIC still go out (B1, B9).
//! * Stop: both engines end within a bound and close their logs; session
//!   set-up (before the engines exist) ends at once on a stop as well.
mod tile_probe_common;

use std::time::Duration;

use moq_transport::coding::KeyValuePairs;
use moq_transport::serve::{Track, TrackReaderMode};
use tile_probe_common::tile_probe::answer_namespace;
use tile_probe_common::*;
use tokio::sync::watch;

struct PubOnly {
    pair: Pair,
    path: std::path::PathBuf,
    sink: LogSink,
    stop: watch::Sender<bool>,
    engine: tokio::task::JoinHandle<PubReport>,
    _announce: moq_transport::session::PublishedNamespace,
}

/// The publisher engine alone; the test plays the subscriber by hand.
async fn publisher_only(arm: &str, plan: &Plan, phase: Phase) -> PubOnly {
    let mut pair = pair(4_096, 4_096).await;
    let path = temp_log(&format!("{arm}-pub"));
    let sink = LogSink::create(&path, 1 << 16, Duration::from_millis(10)).unwrap();
    let (stop, stop_rx) = watch::channel(false);
    let engine = tokio::spawn(run_publisher(
        pub_config(arm, plan, PhaseSource::Fixed(phase)),
        pair.publisher.clone(),
        pair.pub_session.clone(),
        stop_rx,
        sink.clone(),
        None,
    ));
    let announce = answer_namespace(&mut pair.subscriber, &namespace(arm), STEP).await.expect("namespace");
    PubOnly { pair, path, sink, stop, engine, _announce: announce }
}

impl PubOnly {
    async fn finish(self) -> (PubReport, Vec<serde_json::Value>) {
        self.stop.send(true).unwrap();
        let report = tokio::time::timeout(STEP, self.engine).await.expect("publisher engine ends").unwrap();
        self.sink.close();
        let rows = rows(&self.path);
        let _ = std::fs::remove_file(&self.path);
        (report, rows)
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn unsubscribe_before_the_first_object_is_noticed_and_the_name_is_reusable() {
    let plan = small_plan(2, 2, 0, 30, 64);
    // The warm-up starts far in the future: no object exists during this test.
    let mut setup = publisher_only("early", &plan, phase_in(&plan, 600_000)).await;
    let ns = namespace("early");

    let (writer, _reader) = Track::new(ns.clone(), "pc-t000").produce();
    let first = tokio::time::timeout(STEP, setup.pair.subscriber.subscribe_open_with_params(writer, KeyValuePairs::default()))
        .await
        .expect("answer in time")
        .expect("SUBSCRIBE_OK");
    let first_id = first.id;
    drop(first); // UNSUBSCRIBE before any object was written

    // The publisher initialised the subgroup writer at activation, so the
    // cancellation is observed although the track never carried an object.
    let end = wait_row(&setup.path, "inc_end of the first incarnation", |row| {
        row["k"] == "inc_end" && row["req"] == first_id
    })
    .await;
    assert_eq!(end["cause"], "cancel_observed");
    assert_eq!((u(&end, "objects_warmup"), u(&end, "objects_run")), (0, 0));
    assert!(end["first_seq_run"].is_null() && end["first_idx_warmup"].is_null());

    // Clean on both sides: sessions alive, and the same name is accepted again.
    assert!(setup.pair.pub_session.ended_now().is_none() && setup.pair.sub_session.ended_now().is_none());
    let (writer, _reader2) = Track::new(ns, "pc-t000").produce();
    let second = tokio::time::timeout(STEP, setup.pair.subscriber.subscribe_open_with_params(writer, KeyValuePairs::default()))
        .await
        .expect("answer in time")
        .expect("reuse after a clean departure");
    assert_eq!(second.id, first_id + 2, "one request identifier per request");
    wait_row(&setup.path, "activation of the second incarnation", |row| row["k"] == "act" && row["req"] == second.id).await;
    drop(second);

    let (report, rows) = setup.finish().await;
    assert_eq!(report.cause, EndCause::Stopped);
    assert_eq!(report.subscribes_seen, 2);
    assert!(kind(&rows, "obj").is_empty(), "nothing was produced");
    assert_eq!(kind(&rows, "act").len(), 2);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn unsubscribe_in_mid_object_ends_cleanly_and_stops_production() {
    // One tile of 2 MB per frame: an object is still in transfer when its
    // first bytes are read.
    let plan = small_plan(1, 1, 0, 300, 2 * 1024 * 1024);
    let mut setup = publisher_only("mid", &plan, phase_in(&plan, 500)).await;
    let ns = namespace("mid");

    let (writer, reader) = Track::new(ns.clone(), "pc-t000").produce();
    let handle = tokio::time::timeout(STEP, setup.pair.subscriber.subscribe_open_with_params(writer, KeyValuePairs::default()))
        .await
        .expect("answer in time")
        .expect("SUBSCRIBE_OK");
    let first_id = handle.id;
    let TrackReaderMode::Subgroups(mut subgroups) = tokio::time::timeout(STEP, reader.mode()).await.expect("a stream in time").unwrap()
    else {
        panic!("subgroup track expected");
    };
    let mut subgroup = tokio::time::timeout(STEP, subgroups.next()).await.expect("subgroup in time").unwrap().expect("a subgroup");
    let mut object = tokio::time::timeout(STEP, subgroup.next()).await.expect("object in time").unwrap().expect("an object");
    let chunk = tokio::time::timeout(STEP, object.read()).await.expect("bytes in time").unwrap().expect("a first chunk");
    assert!(!chunk.is_empty() && chunk.len() < object.size, "the object is not complete yet");
    drop(handle); // UNSUBSCRIBE in mid-object
    drop((object, subgroup, subgroups, reader));

    let end = wait_row(&setup.path, "inc_end of the cancelled incarnation", |row| {
        row["k"] == "inc_end" && row["req"] == first_id
    })
    .await;
    assert_eq!(end["cause"], "cancel_observed");
    let (up, removed) = (u(&end, "up"), u(&end, "t_removed"));

    // Clean on both sides: sessions alive; a new subscription of the same
    // name is a new incarnation that starts at a later frame.
    assert!(setup.pair.pub_session.ended_now().is_none() && setup.pair.sub_session.ended_now().is_none());
    let (writer, reader) = Track::new(ns, "pc-t000").produce();
    let again = tokio::time::timeout(STEP, setup.pair.subscriber.subscribe_open_with_params(writer, KeyValuePairs::default()))
        .await
        .expect("answer in time")
        .expect("SUBSCRIBE_OK for the return");
    let TrackReaderMode::Subgroups(mut subgroups) = tokio::time::timeout(STEP, reader.mode()).await.expect("a stream in time").unwrap()
    else {
        panic!("subgroup track expected");
    };
    let mut subgroup = tokio::time::timeout(STEP, subgroups.next()).await.expect("subgroup in time").unwrap().expect("a subgroup");
    let bytes = tokio::time::timeout(STEP, subgroup.read_next()).await.expect("object in time").unwrap().expect("a whole object");
    let header = skew_moq::unpack_header(&bytes).expect("header");
    let second_id = again.id;
    drop(again);

    let (report, rows) = setup.finish().await;
    assert_eq!(report.cause, EndCause::Stopped);
    // No new production after the observed cancellation: nothing was written
    // into the cancelled incarnation after it left the registry.
    let old: Vec<_> = kind(&rows, "obj").into_iter().filter(|row| row["up"] == up).collect();
    assert!(!old.is_empty());
    assert!(old.iter().all(|row| u(row, "t_write") <= removed));
    // The return is a new upstream incarnation whose first object is the one received first.
    let second = kind(&rows, "inc_end").into_iter().find(|row| row["req"] == second_id).expect("second incarnation ended");
    assert_ne!(u(second, "up"), up);
    let first_of_second = if skew_moq::is_warmup_seq(header.seq) {
        second["first_idx_warmup"].as_u64().map(|idx| idx | (1 << 31))
    } else {
        second["first_seq_run"].as_u64()
    };
    assert_eq!(first_of_second, Some(header.seq as u64), "the first object of the return is its incarnation's first");
    assert!(header.gen_ts_us >= removed, "generated after the first incarnation was removed");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_stop_ends_both_engines_within_a_bound_and_closes_the_logs() {
    // Forty seconds of content; the stop arrives during the run.
    let plan = small_plan(4, 8, 1, 1_200, 64);
    let out = run_pair("stop", plan, 300, Some(Duration::from_millis(1_500))).await;
    assert_eq!(out.pub_report.cause, EndCause::Stopped);
    assert_eq!(out.sub_report.cause, EndCause::Stopped);
    for rows in [&out.pub_rows, &out.sub_rows] {
        let end = kind(rows, "end");
        assert_eq!(end.len(), 1);
        assert_eq!((s(end[0], "cause"), u(end[0], "exit_code")), ("stopped", 15));
        assert_eq!(rows.last().unwrap()["k"], "log_end", "the log was closed");
    }
    // The subscriber dropped everything it held and said why.
    let drops = kind(&out.sub_rows, "drop");
    assert!(drops.iter().any(|row| row["cause"] == "stop"));
    assert!(drops.iter().all(|row| row["cause"] == "stop" || row["cause"] == "scheduled"));
    // The publisher stopped its clocks before the planned end.
    assert!(out.pub_report.frames_done < 1_200 + 6);
}

/// Both binaries wrap connect/accept and SETUP in `establish_or_stop`: its
/// outcomes decide the `end` row and the exit code before any engine runs.
#[tokio::test]
async fn session_set_up_ends_on_a_stop_on_its_bound_and_on_an_error() {
    use tile_probe_common::tile_probe::establish_or_stop;
    let never = || std::future::pending::<anyhow::Result<u8>>();
    let (stop_tx, stop) = watch::channel(false);

    assert_eq!(establish_or_stop(&stop, STEP, async { Ok(7u8) }).await.ok(), Some(7));
    let refused = establish_or_stop(&stop, STEP, async { Err::<u8, _>(anyhow::anyhow!("refused").context("connect")) })
        .await
        .err()
        .expect("an error is a set-up failure");
    assert_eq!((refused.0, refused.1.as_str()), (EndCause::SetupFailed, "connect: refused"));
    let late = establish_or_stop(&stop, Duration::from_millis(50), never()).await.err().expect("the bound holds");
    assert_eq!((late.0, late.1.as_str()), (EndCause::SetupFailed, "no session in time"));
    assert_eq!((late.0.as_str(), late.0.exit_code()), ("setup_failed", 11));

    // A stop while the set-up is waiting ends it without waiting for the bound.
    let waiting = tokio::spawn({
        let stop = stop.clone();
        async move { establish_or_stop(&stop, STEP, never()).await }
    });
    tokio::time::sleep(Duration::from_millis(50)).await;
    assert!(!waiting.is_finished());
    stop_tx.send(true).unwrap();
    let stopped = tokio::time::timeout(STEP, waiting).await.expect("ended by the stop").unwrap().err().expect("stopped");
    assert_eq!((stopped.0, stopped.0.as_str(), stopped.0.exit_code()), (EndCause::Stopped, "stopped", 15));
    // A stop that is already set wins even against a result that is ready.
    let already = establish_or_stop(&stop, STEP, async { Ok(1u8) }).await.err().expect("stop first");
    assert_eq!(already.0, EndCause::Stopped);
}
