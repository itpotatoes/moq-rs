use super::{
    plan::{hash, Kind, Plan, DEADLINE_US, TRACKS},
    receive::read_track,
    viewer::marker_target,
    Common, Viewer,
};
use crate::{now_us, unpack_header, HDR};
use bytes::Bytes;
use clap::Parser;
use moq_transport::{
    coding::{TrackNamespace, Value},
    serve::{ServeError, Subgroup, Track},
};

const T0: u64 = 1_000_000_000_000;

fn viewer(extra: &[&str]) -> Viewer {
    Viewer::try_parse_from([
        "mv_sub", "--relay-url", "moqt://127.0.0.1:46100", "--namespace", "skew-mv-unit",
        "--run-id", "unit", "--run-dir", ".", "--plan", "plan.json", "--t0-us", "1000000000000",
        "--viewer", "2", "--incarnation", "1", "--setting-ms", "220", "--hold-ms", "143",
    ].into_iter().chain(extra.iter().copied())).unwrap()
}

pub(super) fn plan() -> Plan {
    serde_json::from_value(serde_json::json!({
        "run_id":"unit", "frames":120, "fps":30, "tick_hz":90,
        "bytes":{"tick":210, "pc0":65, "pc1":127, "pc2":256}, "seed":17, "drain_us":1500000,
    })).unwrap()
}

#[test]
fn namespace_uses_the_launchers_components() {
    let mut args = Common::try_parse_from([
        "mv_pub", "--relay-url", "https://127.0.0.1:46100/", "--namespace", "skew-mv-unit",
        "--run-id", "unit", "--run-dir", ".", "--plan", "plan.json", "--t0-us", "1000000000000",
    ]).unwrap();
    assert_eq!(args.validate().unwrap(), TrackNamespace::from_utf8_path("skew-mv-unit"));
    args.namespace = "invalid//path".into();
    assert!(args.validate().is_err());
}

#[test]
fn declaration_bytes_on_every_track() {
    let args = viewer(&[]);
    let decl = args.declaration().unwrap();
    let hex: String = decl.iter().map(|b| format!("{b:02x}")).collect();
    assert_eq!(hex, "4d5641310102000001000000dc0000008f00000000000000");
    for kind in TRACKS {
        let params = args.params(kind).unwrap();
        assert_eq!(params.0.len(), 2);
        let filter = params.subscription_filter().unwrap().unwrap();
        assert_eq!(filter.start_location.unwrap().group_id, 0);
        assert_eq!(filter.start_location.unwrap().object_id, 0);
        assert_eq!(filter.end_group_id, None);
        assert_eq!(params.get(0xE2A3).unwrap().value, Value::BytesValue(decl.to_vec()));
    }
}

#[test]
fn rejoin_filters_cached_history_and_preserves_the_exact_boundary() {
    let leaving = viewer(&["--leave-rel-us", "1500000"]);
    let joining = viewer(&["--join-rel-us", "2200000"]);
    for kind in TRACKS {
        let left = leaving.params(kind).unwrap().subscription_filter().unwrap().unwrap();
        let joined = joining.params(kind).unwrap().subscription_filter().unwrap().unwrap();
        let multiplier = if kind == Kind::Tick {3} else {1};
        assert_eq!(left.end_group_id, Some(45 * multiplier - 1));
        assert_eq!(joined.start_location.unwrap().group_id, 66 * multiplier);
    }
}

#[test]
fn golden_references_and_fixture_cutoffs() {
    let r = T0 + Kind::Pc1.pts(40);
    assert_eq!(r, 1_000_001_333_333);
    assert_eq!(r + DEADLINE_US, 1_000_001_583_333);
    assert_eq!(T0 + Kind::Tick.pts(120), r);
    assert_eq!(T0 + Kind::Pc2.pts(119), 1_000_003_966_666);
    assert_eq!(T0 + Kind::Tick.pts(359), 1_000_003_988_888);
    for i in 0..120 { assert_eq!(Kind::Pc0.pts(i), Kind::Tick.pts(3*i)); }
    let x = r + 140_000;
    assert_eq!(x, 1_000_001_473_333);
    let limits = [125, 150, 220].map(|ms| r + ms * 1000);
    assert_eq!(limits, [1_000_001_458_333, 1_000_001_483_333, 1_000_001_553_333]);
    assert_eq!(limits.map(|limit| x <= limit), [false, true, true]);
    assert_eq!(r + 125_000, limits[0]);
}

#[test]
fn marker_uses_own_hold_and_inclusive_cutoff() {
    let e = T0 + Kind::Tick.pts(120);
    assert_eq!(marker_target(e, 1_000_001_337_333, 73), Some(1_000_001_406_333));
    assert_eq!(marker_target(e, 1_000_001_583_334, 73), None);
    assert_eq!(marker_target(e, e + 250_000, 73), Some(e + 250_000));
    assert_eq!(marker_target(e, e + 1, 0), Some(e + 1));
}

#[test]
fn ledger_is_deterministic_complete_and_bound_to_seed_and_epoch() {
    let mut p = plan();
    p.validate("unit", T0).unwrap();
    let mut a = Vec::new();
    let mut b = Vec::new();
    let rows = p.write_ledger(T0, &mut a).unwrap();
    p.write_ledger(T0, &mut b).unwrap();
    assert_eq!(a, b);
    assert_eq!(rows.len(), 720);
    assert!(rows.windows(2).all(|w| w[0].ref_us <= w[1].ref_us));
    let ledger = p.read_ledger(T0, a.as_slice()).unwrap();
    assert_eq!(ledger.len(), 720);
    assert!(p.read_ledger(T0+1, a.as_slice()).is_err());
    p.seed += 1;
    assert!(p.read_ledger(T0, a.as_slice()).is_err());
    assert!(p.validate("other", T0).is_err());
    assert!(p.validate("unit", u64::MAX).is_err());
    p.bytes.insert(Kind::Tick, 31);
    assert!(p.validate("unit", T0).is_err());
}

#[test]
fn headers_and_body_per_kind() {
    let p = plan();
    for row in p.opportunities(T0) {
        let head = row.header(T0+42);
        assert_eq!(head.len(), 32);
        let h = unpack_header(&head).unwrap();
        let i = row.index;
        let (track, tier, event, rate) = match row.kind {
            Kind::Tick => (1, 0, if i % 3 == 0 { i/3+1 } else { 0 }, 90),
            Kind::Pc0 => (0, 0, i+1, 30),
            Kind::Pc1 => (0, 1, i+1, 30),
            Kind::Pc2 => (0, 2, i+1, 30),
        };
        assert_eq!((h.version, h.track_id, h.tier, h.seq, h.event_id), (1, track, tier, i, event));
        assert_eq!(h.gen_ts_us, T0+42);
        assert_eq!(h.pts_us, u64::from(i)*1_000_000/rate);
        assert_eq!(h.payload_len as usize + HDR, p.bytes[&row.kind] as usize);
        assert_eq!(row.group, u64::from(i));
        assert_eq!(hash(&row.payload(p.seed)), row.payload_sha256);
    }
}

#[tokio::test]
async fn reset_is_partial_and_the_next_group_still_completes() {
    let (writer, reader) = Track::new(TrackNamespace::from_utf8_path("unit"), "pc1").produce();
    let mut groups = writer.subgroups().unwrap();
    for group_id in [4, 6] {
        let mut group = groups.create(Subgroup { group_id, subgroup_id:0, priority:1 }).unwrap();
        let mut obj = group.create(4, None).unwrap();
        obj.write(Bytes::from_static(b"ab")).unwrap();
        if group_id == 4 {
            obj.abort(ServeError::Closed(2)).unwrap();
        } else {
            obj.write(Bytes::from_static(b"cd")).unwrap();
        }
    }
    drop(groups);
    let (tx, mut rx) = tokio::sync::mpsc::channel(2);
    read_track(Kind::Pc1, reader, 4, now_us()+1_000_000, tx).await.unwrap();
    let mut receipts = [rx.recv().await.unwrap(), rx.recv().await.unwrap()];
    receipts.sort_by_key(|r| r.group);
    assert_eq!(receipts[0].bytes, 2);
    assert!(receipts[0].partial.is_some());
    let full = &receipts[1];
    assert_eq!(full.group, 6);
    assert!(full.partial.is_none());
    assert_eq!(full.data, b"abcd");
    assert!(full.first_byte_us.unwrap() <= full.last_byte_us.unwrap());
    assert!(full.last_byte_us.unwrap() <= full.end_us);
}

async fn held_receipt(hold_past_stop: bool, reset: bool) {
    let (w, r) = Track::new(TrackNamespace::from_utf8_path("unit"), "tick").produce();
    let mut groups = w.subgroups().unwrap();
    let mut group = groups.create(Subgroup { group_id: 0, subgroup_id: 0, priority: 0 }).unwrap();
    let mut object = group.create(4, None).unwrap();
    object.write(Bytes::from_static(b"abcd")).unwrap();
    drop(group);
    drop(groups);
    let stop = now_us() + if hold_past_stop { 50_000 } else { 1_000_000 };
    let (tx, mut rx) = tokio::sync::mpsc::channel(2);
    let task = tokio::spawn(read_track(Kind::Tick, r, 4, stop, tx));
    super::until(if hold_past_stop { stop + 20_000 } else { now_us() + 30_000 }).await;
    if reset {
        object.abort(ServeError::Closed(2)).unwrap();
    } else {
        drop(object);
    }
    task.await.unwrap().unwrap();
    let r = rx.recv().await.unwrap();
    assert_eq!(r.data, b"abcd");
    let last = r.last_byte_us.unwrap();
    println!("last={last} completion={} horizon={stop} partial={:?}", r.end_us, r.partial);
    assert!(last < stop && r.partial.is_none());
    assert_eq!(r.end_us, last);
    if hold_past_stop {
        assert_eq!((r.terminal, r.final_us), ("unconfirmed", None));
    } else {
        assert_eq!(r.terminal, if reset { "reset" } else { "end" });
        assert!(r.final_us.unwrap() > last);
    }
}

#[tokio::test]
async fn held_writer_cannot_move_completion() {
    held_receipt(false, false).await;
}

#[tokio::test]
async fn terminal_after_horizon_preserves_full_object() {
    held_receipt(true, false).await;
}

#[tokio::test]
async fn reset_after_last_byte_is_full() {
    held_receipt(false, true).await;
}

#[tokio::test]
async fn expired_epoch_accounts_for_every_unattempted_opportunity() {
    let dir = std::env::temp_dir().join(format!("mv-late-{}-{}", std::process::id(), now_us()));
    std::fs::create_dir(&dir).unwrap();
    let plan = dir.join("plan.json");
    std::fs::write(&plan, serde_json::json!({
        "run_id":"late","frames":1,"fps":30,"tick_hz":90,"seed":17,"drain_us":300000,
        "bytes":{"tick":210,"pc0":65,"pc1":127,"pc2":256},
    }).to_string()).unwrap();
    let args = Common::try_parse_from([
        "mv_pub", "--relay-url", "https://127.0.0.1:46988", "--bind", "127.0.0.1:46989",
        "--namespace", "skew-mv-unit", "--run-id", "late", "--run-dir", dir.to_str().unwrap(),
        "--plan", plan.to_str().unwrap(), "--t0-us", "1",
    ]).unwrap();
    assert!(super::publish(args).await.is_err());
    let log = std::fs::read_to_string(dir.join("pub.jsonl")).unwrap();
    let rows: Vec<serde_json::Value> = log.lines().map(|s| serde_json::from_str(s).unwrap()).collect();
    assert_eq!(rows.len(), 7);
    for row in &rows[..6] {
        assert_eq!(row["rec"], "mv_pub");
        assert_eq!(row["status"], "error");
        assert!(row["reason"].is_string());
        for key in ["enqueue_us", "late_us", "first_write_us", "last_write_us"] {
            assert!(row.get(key).unwrap().is_null());
        }
    }
    assert_eq!(rows[6]["rec"], "mv_pub_done");
    assert_eq!(rows[6]["status"], "error");
    assert_eq!(rows[6]["errors"], 6);
    assert!(rows[6]["first_error"].is_string());
}

#[tokio::test]
async fn shutdown_preserves_a_ready_error_and_joins_pending_workers() {
    let mut set = tokio::task::JoinSet::new();
    let finished = set.spawn(async { anyhow::bail!("early failure") });
    set.spawn(std::future::pending());
    while !finished.is_finished() { tokio::task::yield_now().await; }
    assert_eq!(super::stop_workers(&mut set).await.unwrap_err().to_string(), "early failure");
    assert!(set.is_empty());
    set.spawn(std::future::pending());
    super::stop_workers(&mut set).await.unwrap();
    assert!(set.is_empty());
}
