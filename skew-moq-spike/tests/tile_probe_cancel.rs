//! Tile probe (P-T): cancellation and stop.
//!
//! * UNSUBSCRIBE before the first object and in mid-object: a clean end on
//!   both sides and no new production after the publisher observed the
//!   cancellation. It is NOT asserted that no complete object arrives
//!   afterwards: bytes already handed to QUIC still go out (B1, B9).
//! * The observation of a cancellation and the exclusion from production are
//!   one boundary (`t_observed`, read under the production lock): a
//!   cancellation that arrives while a clock holds that lock is forced with a
//!   gate, for a tile object in mid-flight and for a vibration tick.
//! * Stop: both engines end within a bound and close their logs; session
//!   set-up (before the engines exist) ends at once on a stop as well.
mod tile_probe_common;

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::Duration;

use moq_transport::coding::KeyValuePairs;
use moq_transport::serve::{Track, TrackReaderMode};
use tile_probe_common::tile_probe::{answer_namespace, Clock};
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
    publisher_only_with(arm, plan, phase, Hooks::default()).await
}

async fn publisher_only_with(arm: &str, plan: &Plan, phase: Phase, hooks: Hooks) -> PubOnly {
    publisher_only_cfg(PubConfig { hooks, ..pub_config(arm, plan, PhaseSource::Fixed(phase)) }, arm).await
}

async fn publisher_only_cfg(config: PubConfig, arm: &str) -> PubOnly {
    let mut pair = pair(4_096, 4_096).await;
    let path = temp_log(&format!("{arm}-pub"));
    let sink = LogSink::create(&path, 1 << 16, Duration::from_millis(10)).unwrap();
    let (stop, stop_rx) = watch::channel(false);
    let engine = tokio::spawn(run_publisher(
        config,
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
        // The engine is quiescent when it returns (F05): the close loses
        // nothing, nothing is offered afterwards, and `end` is the last row.
        let summary = self.sink.close();
        assert_eq!((summary.io_errors, summary.dropped, summary.after_close), (0, 0, 0));
        tokio::time::sleep(Duration::from_millis(50)).await;
        assert_eq!(self.sink.after_close(), 0, "a row was offered after the engine had returned");
        let rows = rows(&self.path);
        let _ = std::fs::remove_file(&self.path);
        assert_end_is_last(&rows);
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

/// Every object row of one upstream incarnation, and its two end rows.
fn incarnation_rows(rows: &[serde_json::Value], up: u64) -> (Vec<&serde_json::Value>, &serde_json::Value, &serde_json::Value) {
    let objects = kind(rows, "obj").into_iter().filter(|row| row["up"] == up).collect();
    let end = kind(rows, "inc_end").into_iter().find(|row| row["up"] == up).expect("inc_end");
    let forward = kind(rows, "fwd_end").into_iter().find(|row| row["up"] == up).expect("fwd_end");
    (objects, end, forward)
}

/// B2 at one boundary: nothing of the incarnation was written after
/// `t_observed`, which is also the removal; the forwarder had returned before.
fn assert_one_boundary(objects: &[&serde_json::Value], end: &serde_json::Value, forward: &serde_json::Value) {
    let observed = u(end, "t_observed");
    assert_eq!(u(end, "t_removed"), observed, "observation and exclusion are one stamp");
    assert!(u(forward, "t") <= observed, "the forwarder returned before the boundary");
    for row in objects {
        assert!(u(row, "t_write") <= u(row, "t_written"));
        assert!(u(row, "t_written") <= observed, "an object was still written after the observed cancellation: {row}");
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn unsubscribe_in_mid_object_ends_cleanly_and_stops_production() {
    // One tile of 2 MB per frame. The producer is held between the head
    // chunk and the last chunk of run frame 2, so that object is in
    // mid-flight for certain: its last bytes do not exist yet, whatever the
    // transport has buffered.
    let plan = small_plan(1, 1, 0, 300, 2 * 1024 * 1024);
    let mut hooks = HookSet::default();
    let mut gate = hooks.gate(|point| matches!(point, HookPoint::TileHead { warmup: false, idx: 2, .. }));
    let mut returned = hooks.watch(|point| matches!(point, HookPoint::ForwardReturned { .. }));
    let mut setup = publisher_only_with("mid", &plan, phase_in(&plan, 500), hooks.build()).await;
    let ns = namespace("mid");

    let (writer, reader) = Track::new(ns.clone(), "pc-t000").produce();
    let handle = tokio::time::timeout(STEP, setup.pair.subscriber.subscribe_open_with_params(writer, KeyValuePairs::default()))
        .await
        .expect("answer in time")
        .expect("SUBSCRIBE_OK");
    let first_id = handle.id;
    let HookPoint::TileHead { up, .. } = gate.reached().await else { panic!("the gate is the tile head") };
    let TrackReaderMode::Subgroups(mut subgroups) = tokio::time::timeout(STEP, reader.mode()).await.expect("a stream in time").unwrap()
    else {
        panic!("subgroup track expected");
    };
    // Read every object up to the gated one; that one delivers its head and
    // nothing more (the header inside the head names it).
    let size = skew_moq::HDR + plan.tile_bytes as usize;
    let (mut gated, held) = loop {
        let mut subgroup = tokio::time::timeout(STEP, subgroups.next()).await.expect("subgroup in time").unwrap().expect("a subgroup");
        let mut object = tokio::time::timeout(STEP, subgroup.next()).await.expect("object in time").unwrap().expect("an object");
        assert_eq!(object.size, size);
        let mut bytes = Vec::new();
        while bytes.len() < skew_moq::HDR {
            let chunk = tokio::time::timeout(STEP, object.read()).await.expect("bytes in time").unwrap().expect("a chunk");
            bytes.extend_from_slice(&chunk);
        }
        let header = skew_moq::unpack_header(&bytes).expect("header");
        if header.seq == 2 {
            break (object, bytes.len());
        }
        while bytes.len() < size {
            let chunk = tokio::time::timeout(STEP, object.read()).await.expect("bytes in time").unwrap().expect("a chunk");
            bytes.extend_from_slice(&chunk);
        }
    };
    // Tag included, the head is 40 bytes; the 2 MB that follow were not written.
    assert!(held <= skew_moq::HDR + 8 && held < size, "only the head exists: {held} of {size} bytes");

    drop(handle); // UNSUBSCRIBE in mid-object, while the producer is held
    // Subscriber side: the object reader ends within a bound, incomplete.
    let mut received = held;
    let terminal = loop {
        match tokio::time::timeout(STEP, gated.read()).await.expect("the object reader ends in time") {
            Ok(Some(chunk)) => received += chunk.len(),
            other => break other,
        }
    };
    assert!(received < size, "the object was never completed ({received} of {size} bytes): {terminal:?}");
    // Publisher side: the forwarder returns while the clock still holds the
    // production lock inside the object; only then the producer goes on.
    assert_eq!(watched(&mut returned, "forwarder of the cancelled incarnation").await, HookPoint::ForwardReturned { up });
    gate.release();

    let end = wait_row(&setup.path, "inc_end of the cancelled incarnation", |row| {
        row["k"] == "inc_end" && row["req"] == first_id
    })
    .await;
    assert_eq!((end["cause"].as_str(), u(&end, "up")), (Some("cancel_observed"), up));
    let observed = u(&end, "t_observed");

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
    // No new production after the observed cancellation, at one boundary.
    let (objects, end, forward) = incarnation_rows(&rows, up);
    assert_one_boundary(&objects, end, forward);
    // The race was real: the held object was finished after the forwarder
    // had returned, which is the instant that used to be called "observed".
    let last = objects.iter().find(|row| row["phase"] == "run" && row["idx"] == 2).expect("the held object was written");
    assert!(u(last, "t_written") > u(forward, "t"), "the held object ended after the forwarder's return");
    assert!(u(last, "t_write") < u(forward, "t"), "and it was begun before");
    assert!(objects.iter().all(|row| row["phase"] == "warmup" || u(row, "idx") <= 2), "nothing later was produced");
    // The return is a new upstream incarnation whose first object is the one received first.
    let second = kind(&rows, "inc_end").into_iter().find(|row| row["req"] == second_id).expect("second incarnation ended");
    assert_ne!(u(second, "up"), up);
    let first_of_second = if skew_moq::is_warmup_seq(header.seq) {
        second["first_idx_warmup"].as_u64().map(|idx| idx | (1 << 31))
    } else {
        second["first_seq_run"].as_u64()
    };
    assert_eq!(first_of_second, Some(header.seq as u64), "the first object of the return is its incarnation's first");
    assert!(header.gen_ts_us >= observed, "generated after the first incarnation was excluded");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_cancellation_that_races_a_vibration_tick_is_excluded_at_the_same_boundary() {
    // The tick clock is held under the production lock at the start of run
    // tick 6; the vibration subscription is dropped meanwhile.
    let plan = small_plan(1, 1, 0, 300, 64);
    let mut hooks = HookSet::default();
    let mut gate = hooks.gate(|point| matches!(point, HookPoint::TickLocked { warmup: false, idx: 6 }));
    let mut returned = hooks.watch(|point| matches!(point, HookPoint::ForwardReturned { .. }));
    let mut setup = publisher_only_with("hrace", &plan, phase_in(&plan, 500), hooks.build()).await;

    let (writer, _reader) = Track::new(namespace("hrace"), "haptic").produce();
    let handle = tokio::time::timeout(STEP, setup.pair.subscriber.subscribe_open_with_params(writer, KeyValuePairs::default()))
        .await
        .expect("answer in time")
        .expect("SUBSCRIBE_OK");
    let id = handle.id;
    gate.reached().await;
    drop(handle); // UNSUBSCRIBE while the clock owns the production lock
    let HookPoint::ForwardReturned { up } = watched(&mut returned, "forwarder of the vibration incarnation").await else {
        panic!("a forwarder return")
    };
    gate.release();
    let end = wait_row(&setup.path, "inc_end of the vibration incarnation", |row| row["k"] == "inc_end" && row["req"] == id).await;
    assert_eq!((end["cause"].as_str(), u(&end, "up")), (Some("cancel_observed"), up));

    let (_, rows) = setup.finish().await;
    let (objects, end, forward) = incarnation_rows(&rows, up);
    assert!(objects.iter().all(|row| row["track"] == "haptic"));
    assert_one_boundary(&objects, end, forward);
    // The race was real: tick 6 was written after the forwarder had returned
    // (the transport does not refuse a vibration object of a cancelled
    // track), and still not after the boundary. Nothing follows it.
    let raced = objects.iter().find(|row| row["phase"] == "run" && row["idx"] == 6).expect("tick 6 was written");
    assert!(u(raced, "t_write") > u(forward, "t"), "tick 6 was written after the forwarder's return");
    assert!(objects.iter().all(|row| row["phase"] == "warmup" || u(row, "idx") <= 6), "no tick after the boundary");
}

/// F05: the publisher's final rows wait for every incarnation task. One
/// task is held right after its forwarder returned; the engine is stopped
/// meanwhile and does not end before that task is done.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn the_publisher_joins_its_incarnation_tasks_before_its_final_rows() {
    let plan = small_plan(1, 1, 0, 300, 64);
    let mut hooks = HookSet::default();
    let mut gate = hooks.gate(|point| matches!(point, HookPoint::ForwardReturned { .. }));
    let mut setup = publisher_only_with("join", &plan, phase_in(&plan, 300), hooks.build()).await;

    let (writer, _reader) = Track::new(namespace("join"), "pc-t000").produce();
    let handle = tokio::time::timeout(STEP, setup.pair.subscriber.subscribe_open_with_params(writer, KeyValuePairs::default()))
        .await
        .expect("answer in time")
        .expect("SUBSCRIBE_OK");
    let id = handle.id;
    wait_row(&setup.path, "activation", |row| row["k"] == "act" && row["req"] == id).await;
    drop(handle);
    let HookPoint::ForwardReturned { up } = gate.reached().await else { panic!("a forwarder return") };

    setup.stop.send(true).unwrap();
    // Handshake: the stop was processed up to the close of the registry (the
    // engine itself excluded the held incarnation); what follows is the join.
    wait_row(&setup.path, "the engine closed the held incarnation", |row| {
        row["k"] == "inc_end" && row["up"] == up && row["cause"] == "closed_at_end"
    })
    .await;
    // A margin for an engine that would NOT wait (it would write its end row now).
    tokio::time::sleep(Duration::from_millis(300)).await;
    assert!(!setup.engine.is_finished(), "the engine ended while one of its incarnation tasks was still running");
    assert!(std::fs::read_to_string(&setup.path).unwrap().lines().all(|line| !line.contains("\"k\":\"end\"")), "an end row before the task was joined");
    gate.release();

    let (report, rows) = setup.finish().await;
    assert_eq!(report.cause, EndCause::Stopped);
    // The held task wrote its row before the engine's final row.
    let forward = rows.iter().position(|row| row["k"] == "fwd_end" && row["up"] == up).expect("the held task reported its forwarder");
    let end = rows.iter().position(|row| row["k"] == "end").unwrap();
    assert!(forward < end);
    // The engine itself had excluded the incarnation when it closed.
    let closed = kind(&rows, "inc_end").into_iter().find(|row| row["up"] == up).expect("inc_end");
    assert_eq!(closed["cause"], "closed_at_end");
    assert!(u(&rows[forward], "t") <= u(closed, "t_observed"));
}

/// F02 / F05: a read that was completed and stamped is logged although the
/// controller ends reading meanwhile, and the engine's final rows wait for
/// that reader. One reader is held between its stamp and its row.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn the_subscriber_joins_its_readers_before_its_final_rows() {
    let plan = small_plan(2, 2, 0, 300, 64);
    let mut hooks = HookSet::default();
    let mut gate = hooks.gate(|point| matches!(point, HookPoint::ReadStamped { ti: Some(0), seq: 5 }));
    let pair = pair(4_096, 4_096).await;
    let phase = PhaseSource::Fixed(phase_in(&plan, 400));
    let (pub_path, sub_path) = (temp_log("readers-pub"), temp_log("readers-sub"));
    let pub_sink = LogSink::create(&pub_path, 1 << 16, Duration::from_millis(10)).unwrap();
    let sub_sink = LogSink::create(&sub_path, 1 << 16, Duration::from_millis(10)).unwrap();
    let (stop, stop_rx) = watch::channel(false);
    let publisher = tokio::spawn(run_publisher(
        pub_config("readers", &plan, phase.clone()),
        pair.publisher.clone(),
        pair.pub_session.clone(),
        stop_rx.clone(),
        pub_sink.clone(),
        None,
    ));
    let subscriber = tokio::spawn(run_subscriber(
        SubConfig { hooks: hooks.build(), ..sub_config("readers", &plan, phase) },
        pair.subscriber.clone(),
        pair.sub_session.clone(),
        stop_rx,
        sub_sink.clone(),
        None,
    ));

    gate.reached().await; // (tile 0, run frame 5) is read and stamped; its row is not written yet
    stop.send(true).unwrap(); // the controller moves on: reading ends
    // Handshake: the stop was processed up to the drops; what follows is the join.
    wait_row(&sub_path, "the drops of the stop", |row| row["k"] == "drop" && row["cause"] == "stop").await;
    // A margin for an engine that would NOT wait (it would write its end row now).
    tokio::time::sleep(Duration::from_millis(300)).await;
    assert!(!subscriber.is_finished(), "the engine ended while a reader still held a stamped read");
    assert!(kind(&rows(&sub_path), "end").is_empty(), "an end row before the reader was joined");
    gate.release();

    let sub_report = tokio::time::timeout(STEP, subscriber).await.expect("the subscriber engine ends").unwrap();
    tokio::time::timeout(STEP, publisher).await.expect("the publisher engine ends").unwrap();
    pub_sink.close();
    let summary = sub_sink.close();
    assert_eq!((summary.io_errors, summary.dropped, summary.after_close), (0, 0, 0));
    tokio::time::sleep(Duration::from_millis(50)).await;
    assert_eq!(sub_sink.after_close(), 0, "a row was offered after the engine had returned");
    let rows = rows(&sub_path);
    let _ = std::fs::remove_file(&pub_path);
    let _ = std::fs::remove_file(&sub_path);
    assert_eq!(sub_report.cause, EndCause::Stopped);
    assert_end_is_last(&rows);
    // The stamped read was not lost, and it stands before the final row.
    let held = rows
        .iter()
        .position(|row| row["k"] == "rx" && row["ti"] == 0 && row["phase"] == "run" && row["seq"] == 5)
        .expect("the stamped read was logged");
    assert!(held < rows.iter().position(|row| row["k"] == "end").unwrap());
    // Its stamp precedes the end of reading, which the `drop` rows mark.
    let first_drop = kind(&rows, "drop").iter().filter(|row| row["cause"] == "stop").map(|row| u(row, "t")).min().expect("stop drops");
    assert!(u(&rows[held], "t_recv") <= first_drop);
    assert_eq!(kind(&rows, "track_end").len(), kind(&rows, "req").len(), "every reader reported its end");
}

/// N03: at a complete plan the controller ends reading only once the clock
/// has passed the horizon. The subscriber's clock is held at exactly the
/// horizon while the publisher, on a longer plan, keeps sending: reads keep
/// completing at that very instant and are admitted, and reading does not
/// end. Only when the clock moves on does the controller end it.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn at_a_complete_plan_reading_ends_only_after_the_clock_has_passed_the_horizon() {
    let sub_plan = small_plan(1, 1, 0, 30, 64);
    let pub_plan = small_plan(1, 1, 0, 300, 64);
    let pair = pair(4_096, 4_096).await;
    let phase = phase_in(&sub_plan, 400);
    let horizon = phase.t0_us + sub_plan.read_horizon_offset_us();
    // The monotonic clock, except that it stays AT the horizon while held.
    let hold = Arc::new(AtomicBool::new(true));
    let clock: Clock = {
        let hold = hold.clone();
        Arc::new(move || {
            let now = skew_moq::now_us();
            if hold.load(Ordering::SeqCst) && now >= horizon {
                horizon
            } else {
                now
            }
        })
    };
    let (pub_path, sub_path) = (temp_log("equal-pub"), temp_log("equal-sub"));
    let pub_sink = LogSink::create(&pub_path, 1 << 16, Duration::from_millis(10)).unwrap();
    let sub_sink = LogSink::create(&sub_path, 1 << 16, Duration::from_millis(10)).unwrap();
    let (stop, stop_rx) = watch::channel(false);
    let publisher = tokio::spawn(run_publisher(
        pub_config("equal", &pub_plan, PhaseSource::Fixed(phase)),
        pair.publisher.clone(),
        pair.pub_session.clone(),
        stop_rx.clone(),
        pub_sink.clone(),
        None,
    ));
    let subscriber = tokio::spawn(run_subscriber(
        SubConfig { clock, ..sub_config("equal", &sub_plan, PhaseSource::Fixed(phase)) },
        pair.subscriber.clone(),
        pair.sub_session.clone(),
        stop_rx,
        sub_sink.clone(),
        None,
    ));

    // Positive evidence, no sleep of a fixed length: receive rows stamped at
    // exactly the horizon keep appearing (they can only complete once the
    // real clock has reached the horizon, where the clock is held), and no
    // row of the end of reading exists.
    let at_horizon = |rows: &[serde_json::Value]| rows.iter().filter(|row| row["k"] == "rx" && row["t_recv"] == horizon).count();
    let wait_for = |wanted: usize| {
        let sub_path = sub_path.clone();
        async move {
            let deadline = tokio::time::Instant::now() + STEP;
            loop {
                let seen = rows(&sub_path);
                if at_horizon(&seen) >= wanted {
                    return seen;
                }
                assert!(
                    kind(&seen, "horizon").is_empty() && kind(&seen, "drop").is_empty(),
                    "reading ended while the clock still read the horizon ({} receive rows at the horizon)",
                    at_horizon(&seen)
                );
                assert!(tokio::time::Instant::now() < deadline, "no receive rows at the horizon in time");
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        }
    };
    let first = wait_for(20).await;
    let more = wait_for(at_horizon(&first) + 20).await;
    assert!(kind(&more, "horizon").is_empty() && kind(&more, "drop").is_empty(), "reading ended at the horizon instant");
    assert!(!subscriber.is_finished());

    hold.store(false, Ordering::SeqCst); // the clock passes the horizon
    let sub_report = tokio::time::timeout(STEP, subscriber).await.expect("the subscriber engine ends").unwrap();
    let _ = stop.send(true); // the publisher has seen the session end; the flag only bounds the test
    tokio::time::timeout(STEP, publisher).await.expect("the publisher engine ends").unwrap();
    pub_sink.close();
    assert!(sub_sink.close().complete());
    let rows = rows(&sub_path);
    let _ = std::fs::remove_file(&pub_path);
    let _ = std::fs::remove_file(&sub_path);

    assert_eq!((sub_report.cause, sub_report.detail.as_str()), (EndCause::Completed, "read horizon reached"));
    let step = kind(&rows, "horizon");
    assert_eq!((step.len(), u(step[0], "nominal_us")), (1, horizon));
    assert!(u(step[0], "t") > horizon, "the controller's step ran after the horizon had passed");
    assert!(at_horizon(&rows) >= 40);
    assert!(rows.iter().all(|row| row["t_recv"].as_u64().is_none_or(|t_recv| t_recv <= horizon)), "no receive row beyond the horizon");
    assert!(kind(&rows, "drop").iter().all(|row| row["cause"] == "horizon"));
    assert_receive_census(&rows);
    assert_end_is_last(&rows);
}

/// F09: a stop signal during the publisher's final wait is honoured and
/// reported, although the plan had run to its end.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_stop_during_the_publishers_final_wait_is_reported() {
    let plan = small_plan(1, 1, 0, 15, 64);
    let config = PubConfig { linger: Duration::from_secs(10), ..pub_config("late", &plan, PhaseSource::Fixed(phase_in(&plan, 200))) };
    let setup = publisher_only_cfg(config, "late").await;
    // Nobody subscribes: after the last frame nothing is live and the engine
    // is in its final wait (ten seconds here).
    let done = wait_row(&setup.path, "end of generation", |row| row["k"] == "gen_end").await;
    assert_eq!((u(&done, "frames_done"), u(&done, "live")), (15 + plan.warmup_frames, 0));
    tokio::time::sleep(Duration::from_millis(150)).await;
    assert!(!setup.engine.is_finished());
    let (report, rows) = setup.finish().await; // sets the stop flag
    assert_eq!((report.cause, report.detail.as_str()), (EndCause::Stopped, "stop during the final wait"));
    let end = kind(&rows, "end");
    assert_eq!((s(end[0], "cause"), u(end[0], "exit_code")), ("stopped", 15));
    assert_eq!(report.frames_done, 15 + plan.warmup_frames, "the plan itself was complete");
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
