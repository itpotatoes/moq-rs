//! Tile probe (P-T): both engines over a real in-process session.
//!
//! Logical facts only (identities, counts, orders, causes); no wall-clock
//! threshold is asserted. Unstressed loopback: nothing here is a measurement.
mod tile_probe_common;

use std::collections::{BTreeMap, BTreeSet, HashMap};

use serde_json::Value;
use tile_probe_common::*;

/// Publisher rows of one run, indexed.
struct PubView {
    /// request id -> upstream incarnation.
    up_of_req: HashMap<u64, u64>,
    /// upstream incarnation -> its `inc_end` row.
    end_of_up: HashMap<u64, Value>,
    /// (up, seq) of every run-phase tile object written.
    written: BTreeSet<(u64, u64)>,
}

fn pub_view(rows: &[Value]) -> PubView {
    let up_of_req = kind(rows, "sub").iter().map(|row| (u(row, "req"), u(row, "up"))).collect();
    let end_of_up = kind(rows, "inc_end").iter().map(|row| (u(row, "up"), (*row).clone())).collect();
    let written = kind(rows, "obj")
        .iter()
        .filter(|row| row["phase"] == "run" && row["track"] != "haptic")
        .map(|row| (u(row, "up"), u(row, "seq")))
        .collect();
    PubView { up_of_req, end_of_up, written }
}

/// F11: the identity keys every row kind carries (present on every row of
/// the kind; `null` where the row has no such identity).
const KEYS: &[(&str, &[&str])] = &[
    ("sub", &["up", "track", "ti", "req", "sess"]),
    ("act", &["up", "track", "ti", "req", "sess"]),
    ("first", &["up", "track", "ti", "req", "sess", "phase", "seq", "idx"]),
    ("obj", &["up", "track", "ti", "req", "sess", "phase", "seq", "idx", "pts_us", "event_id", "group", "subgroup", "object"]),
    ("inc_end", &["up", "track", "ti", "req", "sess"]),
    ("fwd_end", &["up", "track", "ti", "req", "sess"]),
    ("req", &["track", "ti", "inc", "req", "sess", "switch"]),
    ("ok", &["track", "ti", "inc", "req", "sess"]),
    ("drop", &["track", "ti", "inc", "req", "sess", "switch"]),
    ("rx", &["track", "ti", "inc", "req", "sess", "phase", "seq", "pts_us", "event_id", "group", "subgroup", "object"]),
    ("track_end", &["track", "ti", "inc", "req", "sess"]),
];

fn assert_identity_keys(rows: &[Value]) {
    for (k, keys) in KEYS {
        for row in kind(rows, k) {
            let object = row.as_object().unwrap();
            for key in *keys {
                assert!(object.contains_key(*key), "row kind '{k}' lacks the key '{key}': {row}");
            }
        }
    }
    // Every queued row carries its enqueue stamp; the writer's own rows do not.
    for row in rows {
        assert_eq!(row["q"].is_u64(), row["k"] != "hb" && row["k"] != "log_end", "{row}");
    }
}

fn assert_closed_cleanly(out: &RunOut) {
    assert_eq!(out.pub_report.cause, EndCause::Completed, "{}", out.pub_report.detail);
    assert_eq!(out.sub_report.cause, EndCause::Completed, "{}", out.sub_report.detail);
    for rows in [&out.pub_rows, &out.sub_rows] {
        assert_end_is_last(rows);
        assert_identity_keys(rows);
        let last = rows.last().unwrap();
        assert_eq!(last["k"], "log_end");
        assert_eq!((u(last, "dropped"), u(last, "io_errors")), (0, 0));
        let end = kind(rows, "end");
        assert_eq!(end.len(), 1);
        assert_eq!((s(end[0], "cause"), u(end[0], "exit_code")), ("completed", 0));
        assert!(end[0]["rusage"]["maxrss_kb"].as_u64().is_some());
        for beat in kind(rows, "hb") {
            assert!(beat["t"].is_u64() && beat["committed_us"].is_u64() && beat["backlog"].is_u64(), "{beat}");
        }
    }
    // Every downstream incarnation has its end row: the readers were joined,
    // none was cut off before it could report (F05).
    assert_eq!(kind(&out.sub_rows, "track_end").len(), kind(&out.sub_rows, "req").len());
    let end = &kind(&out.sub_rows, "end")[0];
    assert_eq!((u(end, "rx_after_horizon"), u(end, "rx_cut")), (0, 0), "nothing was in flight at the horizon here");
    assert_receive_census(&out.sub_rows);
    // The controller's horizon step ran after the clock had passed the horizon.
    let horizon = kind(&out.sub_rows, "horizon")[0];
    assert!(u(horizon, "t") > u(horizon, "nominal_us"), "{horizon}");
    for beat in kind(&out.sub_rows, "hb") {
        assert_eq!((beat["valid"].as_bool(), u(beat, "io_errors")), (Some(true), 0));
    }
}

/// F11, the join that gives a receive row its upstream incarnation in the
/// `direct` topology: one session, so the request identifier is common, and
/// (request, group, subgroup, object) names one object the publisher wrote.
fn assert_rx_joins_to_obj(out: &RunOut) {
    let mut written: HashMap<(u64, u64, u64, u64), &Value> = HashMap::new();
    for row in kind(&out.pub_rows, "obj") {
        let key = (u(row, "req"), u(row, "group"), u(row, "subgroup"), u(row, "object"));
        assert!(written.insert(key, row).is_none(), "the join key is not unique: {row}");
    }
    let up_of_req: HashMap<u64, u64> = kind(&out.pub_rows, "sub").iter().map(|row| (u(row, "req"), u(row, "up"))).collect();
    for row in kind(&out.sub_rows, "rx") {
        let object = written
            .get(&(u(row, "req"), u(row, "group"), u(row, "subgroup"), u(row, "object")))
            .unwrap_or_else(|| panic!("a receive row without its object row: {row}"));
        assert_eq!((object["track"].as_str(), u(object, "seq"), u(object, "t_gen")), (row["track"].as_str(), u(row, "seq"), u(row, "t_gen")));
        assert_eq!(u(object, "up"), up_of_req[&u(row, "req")], "the upstream incarnation of the request");
        assert!(u(object, "t_write") <= u(row, "t_recv"), "received before it was written: {row}");
    }
}

/// Row format of the receiver rows (B3: phase, track, downstream
/// incarnation, request identifier, frame identity, group/subgroup/object).
fn assert_rx_row_format(row: &Value, session_known: bool) {
    for key in ["seq", "pts_us", "event_id", "group", "subgroup", "object", "size", "t_gen", "t_recv", "req"] {
        assert!(row[key].is_u64(), "integer '{key}' in {row}");
    }
    assert!(row["phase"] == "warmup" || row["phase"] == "run");
    assert!(row["track"].is_string());
    assert_eq!(row["ok"], true);
    assert!(u(row, "t_recv") >= u(row, "t_gen"), "one monotonic clock");
    if row["track"] == "haptic" {
        assert!(row["inc"].is_null() && row["ti"].is_null());
    } else {
        assert!(row["inc"].is_u64() && row["ti"].is_u64());
    }
    assert_eq!(row["sess"].is_u64(), session_known);
    assert_eq!(row["phase"] == "warmup", u(row, "seq") >= (1 << 31), "warm-up rows carry the high-bit sequence");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_moving_window_delivers_only_objects_of_each_new_incarnation() {
    // S = 4 of N = 6, two tracks per switch: a track that left returns one
    // switch later, so tracks 0 and 1 are subscribed twice within 60 frames.
    let plan = small_plan(4, 6, 2, 60, 64);
    assert_eq!(plan.switches(), 3);
    let out = run_pair("window", plan.clone(), 600, None).await;
    assert_closed_cleanly(&out);
    assert_rx_joins_to_obj(&out);
    let publisher = pub_view(&out.pub_rows);

    // Requests: the vibration track, the initial window, two per switch; no error.
    let reqs = kind(&out.sub_rows, "req");
    assert_eq!(reqs.len(), 1 + 4 + 3 * 2);
    assert!(kind(&out.sub_rows, "err").is_empty(), "no request error");
    assert_eq!(kind(&out.sub_rows, "ok").len(), reqs.len(), "every request acknowledged");
    assert_eq!(kind(&out.pub_rows, "sub").len(), reqs.len(), "one upstream SUBSCRIBE per downstream request (direct)");
    let ready = kind(&out.sub_rows, "ready");
    assert_eq!((ready.len(), ready[0]["complete"].as_bool()), (1, Some(true)));

    // Downstream incarnation -> (request time, request id).
    let t_req: HashMap<u64, u64> =
        reqs.iter().filter(|row| row["inc"].is_u64()).map(|row| (u(row, "inc"), u(row, "t_req"))).collect();
    let req_of_inc: HashMap<u64, u64> =
        kind(&out.sub_rows, "ok").iter().filter(|row| row["inc"].is_u64()).map(|row| (u(row, "inc"), u(row, "req"))).collect();
    let ledger = plan.incarnations();
    assert_eq!(t_req.len(), ledger.len());

    let mut per_inc: BTreeMap<u64, Vec<u64>> = BTreeMap::new();
    let mut seen = BTreeSet::new();
    for row in kind(&out.sub_rows, "rx") {
        assert_rx_row_format(row, false);
        if row["track"] == "haptic" || row["phase"] == "warmup" {
            continue;
        }
        let (inc, seq, req) = (u(row, "inc"), u(row, "seq"), u(row, "req"));
        assert_eq!(req, req_of_inc[&inc], "the row's request id is its incarnation's");
        assert_eq!(u(row, "ti"), ledger[inc as usize].track as u64);
        assert!(seen.insert((inc, seq)), "no duplicate of (incarnation, frame)");
        // Only objects of the new incarnation: the publisher wrote exactly
        // this frame into the upstream incarnation of this request, the frame
        // is not older than that incarnation's first frame, and it was
        // generated after this incarnation was requested.
        let up = publisher.up_of_req[&req];
        assert!(publisher.written.contains(&(up, seq)), "received but never written: inc {inc} seq {seq}");
        let first = u(&publisher.end_of_up[&up], "first_seq_run");
        assert!(seq >= first, "stale object: seq {seq} < first_seq {first}");
        assert!(u(row, "t_gen") >= t_req[&inc], "generated before its incarnation was requested");
        // Frames of an incarnation lie in its residence (enter switch onward).
        assert!(seq >= ledger[inc as usize].enter * 15);
        per_inc.entry(inc).or_default().push(seq);
    }
    // Every incarnation that stays at least one whole epoch delivered something.
    for (inc, entry) in ledger.iter().enumerate() {
        assert!(per_inc.contains_key(&(inc as u64)), "incarnation {inc} ({entry:?}) delivered nothing");
    }
    // Tracks 0 and 1: two downstream incarnations each, with disjoint frames.
    for track in [0u16, 1] {
        let incs: Vec<u64> =
            ledger.iter().enumerate().filter(|(_, inc)| inc.track == track).map(|(index, _)| index as u64).collect();
        assert_eq!(incs.len(), 2);
        let (first, second) = (&per_inc[&incs[0]], &per_inc[&incs[1]]);
        assert!(first.iter().max() < second.iter().min(), "the return starts after the first residence");
    }

    // The initial subscriptions persist from warm-up into the run (B3).
    for inc in 0..4u64 {
        let phases: BTreeSet<&str> = kind(&out.sub_rows, "rx")
            .iter()
            .filter(|row| row["inc"] == inc)
            .map(|row| s(row, "phase"))
            .collect();
        assert_eq!(phases, BTreeSet::from(["run", "warmup"]), "incarnation {inc}");
    }

    // The vibration track is complete and in order (unstressed loopback).
    let haptic: Vec<u64> = kind(&out.sub_rows, "rx")
        .iter()
        .filter(|row| row["track"] == "haptic" && row["phase"] == "run")
        .map(|row| u(row, "seq"))
        .collect();
    assert_eq!(haptic, (0..plan.haptic_ticks()).collect::<Vec<_>>());

    // Publisher: every planned frame has its row, none skipped; what was
    // written is a subset of what was eligible; a cancelled incarnation is
    // never written after the observation of its end (no new production
    // after the observed cancellation).
    let frames = kind(&out.pub_rows, "frame");
    let run_idx: Vec<u64> = frames.iter().filter(|row| row["phase"] == "run").map(|row| u(row, "idx")).collect();
    assert_eq!(run_idx, (0..60).collect::<Vec<_>>());
    assert_eq!(frames.iter().filter(|row| row["phase"] == "warmup").count() as u64, plan.warmup_frames);
    for row in &frames {
        let eligible: BTreeSet<u64> = row["eligible"].as_array().unwrap().iter().map(|v| v.as_u64().unwrap()).collect();
        let written: Vec<u64> = row["written"].as_array().unwrap().iter().map(|v| v.as_u64().unwrap()).collect();
        assert!(written.iter().all(|up| eligible.contains(up)));
    }
    let mut cancelled = 0;
    for (up, end) in &publisher.end_of_up {
        // One boundary: the observation of the end is the exclusion.
        let observed = u(end, "t_observed");
        assert_eq!(u(end, "t_removed"), observed);
        for row in kind(&out.pub_rows, "obj").iter().filter(|row| row["up"] == *up) {
            assert!(u(row, "t_write") <= u(row, "t_written"));
            assert!(u(row, "t_written") <= observed, "object written after the observed end of its incarnation");
        }
        if end["cause"] == "cancel_observed" {
            cancelled += 1;
        }
    }
    // Six scheduled departures (two per switch) were observed as cancellations.
    assert!(cancelled >= 6, "cancellations observed: {cancelled}");
    assert_eq!(kind(&out.sub_rows, "drop").iter().filter(|row| row["cause"] == "scheduled").count(), 6);
    assert_eq!(kind(&out.sub_rows, "gate").len(), 1);
    assert_eq!(kind(&out.sub_rows, "gate")[0]["pass"], true);
    assert_eq!(kind(&out.sub_rows, "switch").len(), 3);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn eight_subscribes_and_eight_unsubscribes_are_issued_together_in_order() {
    // The w32 shape: 32 of 64, eight tracks per switch; two switches.
    let plan = small_plan(32, 64, 8, 45, 16);
    assert_eq!(plan.switches(), 2);
    let out = run_pair("eight", plan.clone(), 800, None).await;
    assert_closed_cleanly(&out);
    assert!(kind(&out.sub_rows, "err").is_empty(), "no request error, no local refusal");
    let acknowledged: BTreeSet<u64> =
        kind(&out.sub_rows, "ok").iter().filter(|row| row["inc"].is_u64()).map(|row| u(row, "inc")).collect();
    let publisher = pub_view(&out.pub_rows);

    for switch in 1..=2u64 {
        let position = |k: &str| -> Vec<(usize, u64)> {
            out.sub_rows
                .iter()
                .enumerate()
                .filter(|(_, row)| row["k"] == k && row["switch"] == switch)
                .map(|(index, row)| (index, u(row, "ti")))
                .collect::<Vec<_>>()
        };
        // `drop` rows name the track; map it back to its index.
        let drops: Vec<(usize, u64)> = out
            .sub_rows
            .iter()
            .enumerate()
            .filter(|(_, row)| row["k"] == "drop" && row["switch"] == switch)
            .map(|(index, row)| (index, s(row, "track")[4..].parse::<u64>().unwrap()))
            .collect();
        let reqs = position("req");
        assert_eq!((reqs.len(), drops.len()), (8, 8));
        let entering: Vec<u64> = plan.entering(switch).iter().map(|ti| *ti as u64).collect();
        let leaving: Vec<u64> = plan.leaving(switch).iter().map(|ti| *ti as u64).collect();
        assert_eq!(reqs.iter().map(|(_, ti)| *ti).collect::<Vec<_>>(), entering, "requests in ascending index");
        assert_eq!(drops.iter().map(|(_, ti)| *ti).collect::<Vec<_>>(), leaving, "drops in ascending index");
        // Every SUBSCRIBE is issued before the first subscription is dropped.
        assert!(reqs.iter().map(|(index, _)| *index).max() < drops.iter().map(|(index, _)| *index).min());
        // All eight requests of this switch were acknowledged.
        for row in out.sub_rows.iter().filter(|row| row["k"] == "req" && row["switch"] == switch) {
            assert!(acknowledged.contains(&u(row, "inc")));
        }
        // The eight departures of this switch ended as observed cancellations.
        for row in out.sub_rows.iter().filter(|row| row["k"] == "drop" && row["switch"] == switch) {
            assert_eq!((s(row, "state"), s(row, "cause")), ("live", "scheduled"));
            let up = publisher.up_of_req[&u(row, "req")];
            assert_eq!(publisher.end_of_up[&up]["cause"], "cancel_observed");
        }
    }
    assert_eq!(kind(&out.pub_rows, "sub").len(), 1 + 32 + 2 * 8);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_static_window_receives_every_frame_of_every_tile() {
    let plan = small_plan(4, 4, 0, 30, 2_048);
    let out = run_pair("static", plan.clone(), 600, None).await;
    assert_closed_cleanly(&out);
    assert_rx_joins_to_obj(&out);
    let mut got: BTreeMap<u64, BTreeSet<u64>> = BTreeMap::new();
    for row in kind(&out.sub_rows, "rx").iter().filter(|row| row["track"] != "haptic" && row["phase"] == "run") {
        assert!(got.entry(u(row, "ti")).or_default().insert(u(row, "seq")));
        assert_eq!((u(row, "size"), u(row, "subgroup"), u(row, "object")), (2_048, 0, 0));
        // Header identity of frame i: pts = floor(i * 1e6 / 30), event id = i + 1.
        let seq = u(row, "seq");
        assert_eq!((u(row, "pts_us"), u(row, "event_id")), (seq * 1_000_000 / 30, seq + 1));
    }
    assert_eq!(got.len(), 4);
    assert!(got.values().all(|frames| *frames == (0..30).collect::<BTreeSet<_>>()));
    // No switch, no departure before the horizon; every incarnation ended at the horizon.
    assert!(kind(&out.sub_rows, "switch").is_empty());
    assert!(kind(&out.sub_rows, "drop").iter().all(|row| row["cause"] == "horizon"));
    // Bytes from the probe's own logs: 32-byte header + filler per object.
    let end = &kind(&out.sub_rows, "end")[0];
    assert_eq!(u(end, "rx_tile_run"), 4 * 30);
    assert_eq!(u(end, "rx_haptic_run"), 90);
    let objects = kind(&out.sub_rows, "rx").len() as u64;
    assert_eq!(u(end, "header_bytes"), 32 * objects);
}

/// Full-rate smoke check of the largest static arm (64 tiles of 7,146 bytes
/// at 30 Hz, about 110 Mbit/s of application payload) for three seconds on
/// the loopback. Opt-in (`--ignored`): it loads the machine and proves
/// nothing about the shaped testbed; it only shows that the engines and the
/// log queue keep up at the planned object rate.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
#[ignore = "full-rate smoke check; run on request with --ignored"]
async fn full_rate_s64_smoke() {
    let plan = small_plan(64, 64, 0, 90, 7_146);
    let out = run_pair("s64rate", plan.clone(), 1_500, None).await;
    assert_closed_cleanly(&out);
    let frames: Vec<&Value> = kind(&out.pub_rows, "frame").into_iter().filter(|row| row["phase"] == "run").collect();
    assert_eq!(frames.len(), 90);
    assert!(frames.iter().all(|row| row["written"].as_array().unwrap().len() == 64));
    let late: Vec<u64> = frames.iter().map(|row| u(row, "late_us")).collect();
    let received = kind(&out.sub_rows, "rx").iter().filter(|row| row["phase"] == "run" && row["track"] != "haptic").count();
    let delays: Vec<u64> = kind(&out.sub_rows, "rx")
        .iter()
        .filter(|row| row["phase"] == "run" && row["track"] != "haptic")
        .map(|row| u(row, "t_recv") - u(row, "t_gen"))
        .collect();
    println!(
        "s64 smoke: frames 90, tile objects received {received} of {}, frame lateness max {} us, tile delay max {} us, rusage pub {} sub {}",
        64 * 90,
        late.iter().max().unwrap(),
        delays.iter().max().unwrap_or(&0),
        kind(&out.pub_rows, "end")[0]["rusage"],
        kind(&out.sub_rows, "end")[0]["rusage"],
    );
    assert_eq!(received, 64 * 90, "unstressed loopback: every tile object arrives");
}
