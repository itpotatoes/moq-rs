//! Tile probe (P-T): the probe-local transport observer in the PUBLISHER
//! role. One test only: the observer is process-global.
//!
//! A forwarding start is the per-object event of the transport hook: for the
//! first object of a stream it lies after the stream was opened and its
//! WebTransport header written, and before the MoQ subgroup and object
//! headers (B5). It is not a count of streams.
//!
//! Causality of the write time (B4): `t_write` is read before the object
//! becomes visible to the forwarder, so no forwarding start and no reception
//! of that object can precede it. Two objects are held after their write
//! (test gate) until the subscriber has logged their reception, which puts
//! forwarding and reception before the stamp that follows the write
//! (`t_written`, the former meaning of `t_write`) without any fixed pause.
mod tile_probe_common;

use std::collections::{BTreeSet, HashMap};
use std::time::Duration;

use tile_probe_common::tile_probe::trace::{ProbeTrace, Role};
use tile_probe_common::*;
use tokio::sync::watch;

const HELD: [u64; 2] = [3, 7];

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn the_publisher_log_carries_forwarding_boundaries_and_subscribe_times() {
    let plan = small_plan(2, 2, 0, 15, 64);
    let mut hooks = HookSet::default();
    let mut gates: Vec<Gate> = HELD
        .iter()
        .map(|held| {
            let held = *held;
            hooks.gate(move |point| matches!(point, HookPoint::TileWritten { ti: 0, warmup: false, idx, .. } if *idx == held))
        })
        .collect();
    let pair = pair(4_096, 4_096).await;
    let phase = PhaseSource::Fixed(phase_in(&plan, 500));
    let (pub_path, sub_path) = (temp_log("trace-pub"), temp_log("trace-pub-sub"));
    let pub_sink = LogSink::create(&pub_path, 1 << 16, Duration::from_millis(20)).unwrap();
    let sub_sink = LogSink::create(&sub_path, 1 << 16, Duration::from_millis(20)).unwrap();
    let trace = ProbeTrace::new(Role::Publisher, pub_sink.clone());
    trace.install().expect("the only observer of this process");
    let (_stop_tx, stop_rx) = watch::channel(false);
    let publisher = tokio::spawn(run_publisher(
        PubConfig { hooks: hooks.build(), ..pub_config("tracepub", &plan, phase.clone()) },
        pair.publisher.clone(),
        pair.pub_session.clone(),
        stop_rx.clone(),
        pub_sink.clone(),
        Some(trace),
    ));
    let subscriber = tokio::spawn(run_subscriber(
        sub_config("tracepub", &plan, phase),
        pair.subscriber.clone(),
        pair.sub_session.clone(),
        stop_rx,
        sub_sink.clone(),
        None,
    ));
    // Each held object is released only when its reception is in the
    // subscriber's log: a handshake, not a pause that might be too short.
    for (gate, held) in gates.iter_mut().zip(HELD) {
        gate.reached().await;
        wait_row(&sub_path, "reception of the held object", |row| {
            row["k"] == "rx" && row["ti"] == 0 && row["phase"] == "run" && row["seq"] == held
        })
        .await;
        gate.release();
    }
    let sub_report = tokio::time::timeout(STEP, subscriber).await.expect("subscriber ends").unwrap();
    let pub_report = tokio::time::timeout(STEP, publisher).await.expect("publisher ends").unwrap();
    assert_eq!((pub_report.cause, sub_report.cause), (EndCause::Completed, EndCause::Completed));
    pub_sink.close();
    sub_sink.close();
    let sub_rows = rows(&sub_path);
    let rows = rows(&pub_path);
    let _ = std::fs::remove_file(&pub_path);
    let _ = std::fs::remove_file(&sub_path);

    // SUBSCRIBE received: the transport's decode instant is the `t_learnt`
    // of the `sub` row and precedes the application's own sight of it.
    let subs = kind(&rows, "sub");
    assert_eq!(subs.len(), 3);
    for row in &subs {
        assert!(u(row, "t_learnt") <= u(row, "t_seen"));
        assert!(row["sess"].is_u64());
    }
    let received: BTreeSet<u64> =
        kind(&rows, "ctl").iter().filter(|row| row["msg"] == "subscribe_received").map(|row| u(row, "req")).collect();
    assert_eq!(received, subs.iter().map(|row| u(row, "req")).collect::<BTreeSet<_>>());
    assert!(kind(&rows, "ctl").iter().any(|row| row["msg"] == "subscribe_ok_sent" && row["t_begin"].is_u64()));

    // Every object the publisher wrote has one forwarding start and one
    // "accepted by QUIC" row with its group / subgroup / object identity.
    let boundary = |name: &str| -> BTreeSet<(String, u64, u64, u64)> {
        kind(&rows, "trc")
            .iter()
            .filter(|row| row["b"] == name)
            .map(|row| (s(row, "track").to_string(), u(row, "group"), u(row, "subgroup"), u(row, "object")))
            .collect()
    };
    let written: BTreeSet<(String, u64, u64, u64)> = kind(&rows, "obj")
        .iter()
        .map(|row| (s(row, "track").to_string(), u(row, "group"), u(row, "subgroup"), u(row, "object")))
        .collect();
    assert_eq!(written.len(), kind(&rows, "obj").len(), "one incarnation per track: identities are unique");
    assert_eq!(boundary("forward_start"), written);
    assert_eq!(boundary("forward_accepted"), written);
    // One row of each boundary per object, not merely the same set.
    for name in ["forward_start", "forward_accepted"] {
        assert_eq!(kind(&rows, "trc").iter().filter(|row| row["b"] == name).count(), written.len(), "{name}");
    }
    // The vibration track: many forwarding starts on ONE group (one stream);
    // tile tracks: one group per object.
    let haptic_groups: BTreeSet<u64> =
        written.iter().filter(|(track, ..)| track == "haptic").map(|(_, group, ..)| *group).collect();
    assert_eq!(haptic_groups.len(), 1);
    let tile_groups = written.iter().filter(|(track, ..)| track == "pc-t000").count();
    assert_eq!(tile_groups, kind(&rows, "obj").iter().filter(|row| row["track"] == "pc-t000").count());
    for row in kind(&rows, "trc") {
        assert!(row["t"].is_u64() && row["alias"].is_u64() && row["size"].is_u64());
    }
    let end = &kind(&rows, "end")[0];
    assert_eq!(u(&end["trace_counts"], "forward_start"), written.len() as u64);

    // Causality (B4). One session and one incarnation per track here, so
    // (track, group, subgroup, object) names an object in all three sources.
    let key = |row: &serde_json::Value| (s(row, "track").to_string(), u(row, "group"), u(row, "subgroup"), u(row, "object"));
    let instant = |source: &[&serde_json::Value], field: &str| -> HashMap<(String, u64, u64, u64), u64> {
        source.iter().map(|row| (key(row), u(row, field))).collect()
    };
    let starts: Vec<&serde_json::Value> = kind(&rows, "trc").into_iter().filter(|row| row["b"] == "forward_start").collect();
    let (start, received) = (instant(&starts, "t"), instant(&kind(&sub_rows, "rx"), "t_recv"));
    let mut paused = 0;
    for row in kind(&rows, "obj") {
        let (t_gen, t_write, t_written) = (u(row, "t_gen"), u(row, "t_write"), u(row, "t_written"));
        let (t_start, t_recv) = (start[&key(row)], received[&key(row)]);
        assert!(t_gen <= t_write && t_write <= t_written, "{row}");
        assert!(t_write <= t_start, "forwarding started before the write time: {row}");
        assert!(t_write <= t_recv, "received before the write time: {row}");
        if row["track"] == "pc-t000" && row["phase"] == "run" && HELD.contains(&u(row, "idx")) {
            paused += 1;
            // The stamp after the write is no bound: forwarding and
            // reception both happened while the producer was held before it.
            assert!(t_start < t_written && t_recv < t_written, "{row}");
        }
    }
    assert_eq!(paused, HELD.len());
    // F11: a boundary row has no phase and no frame identity of its own; it
    // joins to exactly one object row by (alias = request identifier, track,
    // group, subgroup, object), which carries them.
    let objects: HashMap<(String, u64, u64, u64), &serde_json::Value> = kind(&rows, "obj").into_iter().map(|row| (key(row), row)).collect();
    assert_eq!(objects.len(), kind(&rows, "obj").len());
    for row in kind(&rows, "trc") {
        let object = objects.get(&key(row)).unwrap_or_else(|| panic!("a boundary row without its object row: {row}"));
        assert_eq!(u(row, "alias"), u(object, "req"), "{row}");
        assert_eq!(u(row, "size") as usize, skew_moq::HDR + u(object, "size") as usize);
    }
    assert_end_is_last(&rows);
    // The first-write fields carry the same stamp as the object row.
    for first in kind(&rows, "first") {
        let object = kind(&rows, "obj")
            .into_iter()
            .find(|row| row["up"] == first["up"] && row["phase"] == first["phase"] && row["idx"] == first["idx"])
            .expect("the first object of the phase");
        assert_eq!(u(first, "t_write"), u(object, "t_write"));
    }
}
