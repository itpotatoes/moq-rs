//! Stage-2a plain sink against an in-process fault peer (carried requirements
//! CR1–CR5). localhost, unshaped — wiring check, not a result.
//!
//! The peer plays the relay: it accepts the sink's four subscriptions and
//! writes crafted subgroup streams. Every test drives the real `sink()` and
//! asserts only on its return value and its JSONL rows, so the same file
//! compiles at 23a312e (where it must fail) and at the head (where it must
//! pass). Each check is printed before the final assertion, so a run shows
//! every check, not only the first failure.
//!
//! Ports (127.0.0.1 only): 47200–47209 and 47215–47218 and 47280–47285, two per test.
//! Hooks are process-global, so the tests take one lock and reset them.
use super::{
    plan::{Kind, Opportunity, Plan, TRACKS},
    sink, Sink,
};
use crate::now_us;
use clap::Parser;
use moq_native_ietf::{quic, tls};
use moq_transport::{
    coding::Encode,
    data::{StreamHeaderType, SubgroupHeader, SubgroupObject},
    serve::{Track, TrackWriter},
    session::{Session, SubgroupAudit, Subscribed},
};
use serde_json::{json, Value};
use std::{
    collections::BTreeMap,
    fs,
    path::{Path, PathBuf},
    sync::{atomic::{AtomicUsize, Ordering}, Arc},
    time::Duration,
};
use tokio::time::{sleep, timeout};

static SERIAL: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

fn reset_hooks() {
    use super::sink::test_hooks as h;
    *h::STALL_ON.lock().unwrap() = None;
    h::FAIL_RECEIPT_ROW.store(0, Ordering::SeqCst);
    h::RECEIPT_ROWS.store(0, Ordering::SeqCst);
    h::STREAM_TASK_BOUND.store(0, Ordering::SeqCst);
    h::FAULT_CAP.store(0, Ordering::SeqCst);
}

fn tls_config(server: bool) -> tls::Config {
    let fixtures = Path::new(env!("CARGO_MANIFEST_DIR")).join("../moq-relay-ietf/tests/fixtures");
    let mut args = tls::Args { disable_verify: true, ..Default::default() };
    if server {
        args.root = vec![fixtures.join("localhost-test-only.crt")];
        args.cert = vec![fixtures.join("localhost-test-only.crt")];
        args.key = vec![fixtures.join("localhost-test-only.key")];
    }
    args.load().unwrap()
}

struct Bed {
    case: String,
    dir: PathBuf,
    rows: Vec<Opportunity>,
    seed: u64,
    t0: u64,
    port: u16,
    horizon_rel_us: u64,
}

impl Bed {
    fn new(case: &str, port: u16, lead_us: u64, horizon_rel_us: u64) -> Self {
        let dir = std::env::temp_dir().join(format!("mv-sinkcr-{case}-{}-{}", std::process::id(), now_us()));
        fs::create_dir(&dir).unwrap();
        let config = json!({
            "run_id":case, "frames":120, "fps":30, "tick_hz":90, "seed":17, "drain_us":400000,
            "bytes":{"tick":210, "pc0":65, "pc1":127, "pc2":256},
        });
        fs::write(dir.join("plan.json"), config.to_string()).unwrap();
        let plan: Plan = serde_json::from_value(config).unwrap();
        let t0 = now_us() + lead_us;
        let rows = plan.write_ledger(t0, fs::File::create_new(dir.join("ledger.jsonl")).unwrap()).unwrap();
        Self { case: case.to_owned(), dir, rows, seed: plan.seed, t0, port, horizon_rel_us }
    }

    fn args(&self, subscribe_deadline_rel_us: i64) -> Sink {
        Sink::try_parse_from([
            "mv_sink".to_owned(), "--relay-url".into(), format!("https://127.0.0.1:{}", self.port),
            "--bind".into(), format!("127.0.0.1:{}", self.port + 1),
            "--namespace".into(), "skew-mv-unit".into(), "--run-id".into(), self.case.clone(),
            "--run-dir".into(), self.dir.to_str().unwrap().into(),
            "--plan".into(), self.dir.join("plan.json").to_str().unwrap().into(),
            "--t0-us".into(), self.t0.to_string(), "--sink".into(), "0".into(),
            "--ledger".into(), self.dir.join("ledger.jsonl").to_str().unwrap().into(),
            "--out".into(), "sink.jsonl".into(), "--horizon-rel-us".into(), self.horizon_rel_us.to_string(),
            "--subscribe-deadline-rel-us".into(), subscribe_deadline_rel_us.to_string(),
        ]).unwrap()
    }

    fn row(&self, kind: Kind, group: u64) -> &Opportunity {
        self.rows.iter().find(|r| r.kind == kind && r.group == group).unwrap()
    }

    /// The planned object of this key: 32-byte header plus seeded body.
    fn object(&self, kind: Kind, group: u64) -> Vec<u8> {
        let row = self.row(kind, group);
        let mut data = row.header(row.ref_us).to_vec();
        data.extend(row.payload(self.seed));
        data
    }

    fn rows_out(&self) -> (Vec<Value>, usize) {
        let raw = fs::read(self.dir.join("sink.jsonl")).unwrap_or_default();
        let mut torn = 0;
        let mut out = Vec::new();
        for line in raw.split(|&b| b == b'\n').filter(|l| !l.is_empty()) {
            match serde_json::from_slice(line) {
                Ok(v) => out.push(v),
                Err(_) => torn += 1,
            }
        }
        (out, torn)
    }
}

fn subgroup_header(alias: u64, group: u64) -> Vec<u8> {
    let mut wire = Vec::new();
    SubgroupHeader {
        header_type: StreamHeaderType::SubgroupId, track_alias: alias,
        group_id: group, subgroup_id: Some(0), publisher_priority: 0,
    }.encode(&mut wire).unwrap();
    wire
}

fn object_header(delta: u64, len: usize) -> Vec<u8> {
    let mut wire = Vec::new();
    SubgroupObject { object_id_delta: delta, payload_length: len, status: None }.encode(&mut wire).unwrap();
    wire
}

async fn write_all(stream: &mut web_transport::SendStream, bytes: &[u8]) -> bool {
    let mut left = bytes;
    while !left.is_empty() {
        if stream.write_buf(&mut left).await.is_err() {
            return false;
        }
    }
    true
}

/// The relay side: accepts the sink's connection and its four subscriptions
/// (tick, pc0, pc1, pc2, in that order). `before_tick_ok` runs after the
/// tick SUBSCRIBE arrives and before it is accepted; `after_tick_ok` right
/// after.
struct Peer {
    raw: web_transport::Session,
    aliases: BTreeMap<Kind, u64>,
    _subs: Vec<Subscribed>,
    _writers: Vec<TrackWriter>,
    network: tokio::task::JoinHandle<Result<(), moq_transport::session::SessionError>>,
}

async fn accept_peer(
    server: &mut quic::Server,
    late_alias_stream: bool,
) -> (Peer, Option<web_transport::SendStream>) {
    let (raw, _, transport) = server.accept().await.unwrap();
    let (session, publisher, _) = Session::accept(raw.clone(), None, transport).await.unwrap();
    let mut publisher = publisher.unwrap();
    let network = tokio::spawn(session.run());
    let mut subs = Vec::new();
    let mut writers = Vec::new();
    let mut aliases = BTreeMap::new();
    let mut held = None;
    for kind in TRACKS {
        let mut sub = publisher.subscribed().await.unwrap();
        assert_eq!(sub.info.track_name.as_ref(), kind.name().as_bytes());
        let alias = sub.info.id;
        if late_alias_stream && kind == Kind::Tick {
            // CR3: the stream names its alias before SUBSCRIBE_OK makes the
            // alias known to the sink, then ends before the group field.
            let mut stream = raw.open_uni().await.unwrap();
            let mut wire = subgroup_header(alias, 0);
            wire.truncate(2);
            assert!(write_all(&mut stream, &wire).await);
            sleep(Duration::from_millis(40)).await;
            held = Some(stream);
        }
        let (writer, reader) = Track::new(sub.info.track_namespace.clone(), sub.info.track_name.clone()).produce();
        sub.accept(&reader).await.unwrap();
        aliases.insert(kind, alias);
        subs.push(sub);
        writers.push(writer);
    }
    (Peer { raw, aliases, _subs: subs, _writers: writers, network }, held)
}

impl Peer {
    async fn stream(&self, kind: Kind, group: u64) -> web_transport::SendStream {
        let mut stream = self.raw.open_uni().await.unwrap();
        assert!(write_all(&mut stream, &subgroup_header(self.aliases[&kind], group)).await);
        stream
    }

    /// Like `send`, but tolerates a session the sink has already closed.
    async fn try_send(&self, bed: &Bed, kind: Kind, group: u64) -> bool {
        let data = bed.object(kind, group);
        let Ok(mut stream) = self.raw.open_uni().await else { return false };
        let mut wire = subgroup_header(self.aliases[&kind], group);
        wire.extend(object_header(0, data.len()));
        wire.extend(&data);
        write_all(&mut stream, &wire).await && stream.finish().is_ok()
    }

    /// One complete object of this key, then FIN.
    async fn send(&self, bed: &Bed, kind: Kind, group: u64) {
        let data = bed.object(kind, group);
        let mut stream = self.stream(kind, group).await;
        let mut wire = object_header(0, data.len());
        wire.extend(&data);
        assert!(write_all(&mut stream, &wire).await);
        stream.finish().unwrap();
    }
}

fn server(port: u16) -> quic::Server {
    let addr = format!("127.0.0.1:{port}");
    quic::Endpoint::new(quic::Config::new(addr.parse().unwrap(), None, tls_config(true)).unwrap())
        .unwrap().server.unwrap()
}

fn find<'a>(rows: &'a [Value], rec: &str, kind: &str, group: u64) -> Vec<&'a Value> {
    rows.iter().filter(|r| r["rec"] == rec && r["kind"] == kind && r["group"] == group).collect()
}

fn footer(rows: &[Value]) -> Value {
    rows.iter().rev().find(|r| r["rec"] == "s2a_sink_done").cloned().unwrap_or(Value::Null)
}

/// Print every check, then fail if any check failed.
fn verdict(case: &str, checks: Vec<(&str, bool, String)>) {
    let mut failed = Vec::new();
    for (name, ok, detail) in &checks {
        println!("CHECK {case} {name}: {} {detail}", if *ok { "PASS" } else { "FAIL" });
        if !ok {
            failed.push(*name);
        }
    }
    assert!(failed.is_empty(), "{case}: failed checks {failed:?}");
}

fn lines_before_footer(bed: &Bed) -> usize {
    let raw = fs::read(bed.dir.join("sink.jsonl")).unwrap_or_default();
    let lines: Vec<&[u8]> = raw.split(|&b| b == b'\n').filter(|l| !l.is_empty()).collect();
    lines.len().saturating_sub(1)
}

/// Positive control: six valid objects with FIN. No fault may be invented;
/// every receipt carries its confirmed wire end; the task ends are stamped.
#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn sink_cr_control_run_is_clean() {
    let _serial = SERIAL.lock().await;
    reset_hooks();
    let bed = Bed::new("control", 47202, 300_000, 700_000);
    let mut srv = server(bed.port);
    let task = tokio::spawn(sink(bed.args(200_000)));
    let (peer, _) = timeout(Duration::from_secs(5), accept_peer(&mut srv, false)).await.unwrap();
    super::until(bed.t0 + 20_000).await;
    for (kind, group) in [(Kind::Tick, 0), (Kind::Tick, 1), (Kind::Tick, 2), (Kind::Pc0, 0), (Kind::Pc1, 0), (Kind::Pc2, 0)] {
        peer.send(&bed, kind, group).await;
    }
    let result = timeout(Duration::from_secs(10), task).await.unwrap().unwrap();
    peer.network.abort();
    let (rows, torn) = bed.rows_out();
    let foot = footer(&rows);
    let rx: Vec<&Value> = rows.iter().filter(|r| r["rec"] == "s2a_rx").collect();
    let tasks: Vec<&Value> = rows.iter().filter(|r| r["rec"] == "s2a_sink_task_end").collect();
    println!("control dir={} result={result:?}", bed.dir.display());
    verdict("control", vec![
        ("status_ok", result.is_ok() && foot["status"] == "ok", format!("{result:?} {}", foot["status"])),
        ("six_receipts_end", rx.len() == 6 && rx.iter().all(|r| r["terminal"] == "end" && r["hdr_ok"] == true
            && r["hash_ok"] == true), format!("{}", rx.len())),
        ("cr2_every_end_confirmed_fin", !rx.is_empty() && rx.iter().all(|r| r["wire_end"] == "fin"),
            format!("{:?}", rx.iter().map(|r| r["wire_end"].clone()).collect::<Vec<_>>())),
        ("no_fault_rows", rows.iter().all(|r| r["class"] != "fault") && foot["faults"] == 0,
            format!("faults={}", foot["faults"])),
        ("cr1_task_ends_excused", tasks.len() == 5 && tasks.iter().all(|t| t["class"] == "excused" && t["end_us"].is_u64()),
            format!("{}", tasks.len())),
        ("cr4_rows_written", torn == 0 && foot["rows_written"] == lines_before_footer(&bed) as u64,
            format!("rows_written={} lines={}", foot["rows_written"], lines_before_footer(&bed))),
        ("cr4_streams_accounted", foot["streams"]["unaccounted"] == 0 && foot["streams"]["accepted"] == 6,
            format!("{}", foot["streams"])),
    ]);
}

/// One run, many faults on separate keys (CR2, CR3, CR4 out-of-plan, CR5).
#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn sink_cr_wire_faults_are_run_faults_and_outcomes_keep_their_end() {
    let _serial = SERIAL.lock().await;
    reset_hooks();
    let bed = Bed::new("faults", 47200, 400_000, 1_600_000);
    let mut srv = server(bed.port);
    let task = tokio::spawn(sink(bed.args(300_000)));
    let (peer, held) = timeout(Duration::from_secs(5), accept_peer(&mut srv, true)).await.unwrap();
    // CR3: FIN 40 ms after the tick SUBSCRIBE_OK, before the group field.
    sleep(Duration::from_millis(40)).await;
    let mut held = held.unwrap();
    held.finish().unwrap();
    super::until(bed.t0 + 20_000).await;
    let gap = || sleep(Duration::from_millis(15));
    let tick = |g| bed.object(Kind::Tick, g);
    // A: confirmed FIN.
    peer.send(&bed, Kind::Tick, 0).await;
    gap().await;
    // B: a complete object, then one byte of a next object header, then FIN.
    let mut s = peer.stream(Kind::Tick, 1).await;
    let mut wire = object_header(0, tick(1).len());
    wire.extend(tick(1));
    wire.push(0);
    assert!(write_all(&mut s, &wire).await);
    s.finish().unwrap();
    gap().await;
    // C: a second complete object on the same stream.
    let mut s = peer.stream(Kind::Tick, 2).await;
    let mut wire = object_header(0, tick(2).len());
    wire.extend(tick(2));
    wire.extend(object_header(0, tick(2).len()));
    wire.extend(tick(2));
    assert!(write_all(&mut s, &wire).await);
    s.finish().unwrap();
    gap().await;
    // F: tick 3 twice. The repeat is rejected on its object header; its body
    // follows 60 ms later. A STOP_SENDING here would stop a relay's write.
    peer.send(&bed, Kind::Tick, 3).await;
    sleep(Duration::from_millis(30)).await;
    let repeat_start = now_us();
    let mut s = peer.stream(Kind::Tick, 3).await;
    assert!(write_all(&mut s, &object_header(0, tick(3).len())).await);
    sleep(Duration::from_millis(60)).await;
    let body_ok = write_all(&mut s, &tick(3)).await;
    let finish_ok = s.finish().is_ok();
    let stopped = timeout(Duration::from_millis(400), s.closed()).await;
    let repeat_stopped = !body_ok || !finish_ok || matches!(stopped, Ok(Ok(Some(_))));
    gap().await;
    // The track keeps being observed after the rejection.
    peer.send(&bed, Kind::Tick, 4).await;
    // D: an object cut short by FIN, then a valid next group.
    let pc0 = bed.object(Kind::Pc0, 0);
    let mut s = peer.stream(Kind::Pc0, 0).await;
    let mut wire = object_header(0, pc0.len());
    wire.extend(&pc0[..30]);
    assert!(write_all(&mut s, &wire).await);
    s.finish().unwrap();
    gap().await;
    peer.send(&bed, Kind::Pc0, 1).await;
    // E: reset with code 2 inside the body; E2: after the full body;
    // E3: reset with code 7 inside the body; then a valid group.
    for (group, cut, code) in [(0u64, Some(50usize), 2u32), (1, None, 2), (2, Some(50), 7)] {
        let data = bed.object(Kind::Pc1, group);
        let mut s = peer.stream(Kind::Pc1, group).await;
        let mut wire = object_header(0, data.len());
        wire.extend(&data[..cut.unwrap_or(data.len())]);
        assert!(write_all(&mut s, &wire).await);
        sleep(Duration::from_millis(25)).await;
        s.reset(code);
        gap().await;
    }
    peer.send(&bed, Kind::Pc1, 3).await;
    peer.send(&bed, Kind::Pc2, 0).await;
    // G: 21 out-of-plan tick groups.
    for g in 1000..1021u64 {
        let data = tick(0);
        let mut s = peer.stream(Kind::Tick, g).await;
        let mut wire = object_header(0, data.len());
        wire.extend(&data);
        assert!(write_all(&mut s, &wire).await);
        s.finish().unwrap();
    }
    let result = timeout(Duration::from_secs(15), task).await.unwrap().unwrap();
    peer.network.abort();
    let (rows, torn) = bed.rows_out();
    let foot = footer(&rows);
    println!("faults dir={} result={result:?} repeat_stopped={repeat_stopped} body_ok={body_ok} finish_ok={finish_ok} stopped={stopped:?}",
        bed.dir.display());
    let rx = |k: &str, g: u64| find(&rows, "s2a_rx", k, g);
    let partial = |k: &str, g: u64| find(&rows, "s2a_rx_partial", k, g);
    let one = |v: Vec<&Value>| if v.len() == 1 { v[0].clone() } else { Value::Null };
    let h = rows.iter().filter(|r| (r["rec"] == "s2a_rx_interrupt" || r["rec"] == "s2a_stream_end")
        && r["group"].is_null()).cloned().collect::<Vec<_>>();
    let a = one(rx("tick", 0));
    let b = one(rx("tick", 1));
    let c = one(rx("tick", 2));
    let f = rx("tick", 3);
    let d = one(partial("pc0", 0));
    let e = one(partial("pc1", 0));
    let e2 = one(rx("pc1", 1));
    let e3 = one(partial("pc1", 2));
    let oop = rows.iter().filter(|r| r["rec"] == "s2a_rx" && r["group"].as_u64().is_some_and(|g| g >= 1000)).count();
    let errors = |reason: &str, g: u64| rows.iter().filter(|r| r["rec"] == "s2a_rx_error" && r["reason"] == reason
        && r["group"] == g).count();
    verdict("faults", vec![
        ("status_error", result.is_err() && foot["status"] == "error", format!("{} {}", foot["status"], foot["reason"])),
        ("cr3_alias_resolved_when_known", h.iter().any(|r| r["track"] == "tick" && r["class"] == "fault"),
            format!("{h:?}")),
        ("cr2_confirmed_fin", a["terminal"] == "end" && a["wire_end"] == "fin" && a["class"] != "fault",
            format!("{a}")),
        ("cr2_malformed_suffix_is_a_fault", b["bytes"] == 210 && b["terminal"] == "malformed_suffix"
            && b["class"] == "fault", format!("{b}")),
        ("cr2_second_object_not_a_clean_end", c["bytes"] == 210 && c["terminal"] != "end" && c["class"] == "fault"
            && errors("second object", 2) == 1, format!("{c}")),
        ("cr5_first_observation_kept", f.len() == 1 && f[0]["completed_us"].as_u64().is_some_and(|t| t < repeat_start)
            && errors("repeated group", 3) == 1, format!("{f:?}")),
        ("cr5_rejected_stream_drained_not_stopped", !repeat_stopped,
            format!("body_ok={body_ok} finish_ok={finish_ok} stopped={stopped:?}")),
        ("cr5_track_observation_continues", one(rx("tick", 4))["terminal"] == "end"
            && one(rx("pc0", 1))["terminal"] == "end" && one(rx("pc1", 3))["terminal"] == "end"
            && one(rx("pc2", 0))["terminal"] == "end", String::new()),
        ("cr2_truncated_object_is_a_fault", d["wire_end"] == "truncated" && d["class"] == "fault", format!("{d}")),
        ("cr2_reset_code_2_is_an_outcome", e["wire_end"] == "reset" && e["reset_code"] == 2 && e["class"] == "outcome"
            && e2["terminal"] == "reset" && e2["reset_code"] == 2 && e2["class"] == "outcome",
            format!("{e} {e2}")),
        ("cr2_other_reset_code_is_a_fault", e3["wire_end"] == "reset" && e3["reset_code"] == 7 && e3["class"] == "fault",
            format!("{e3}")),
        ("cr4_out_of_plan_bounded", oop == 16 && foot["out_of_plan"]["stored"] == 16
            && foot["out_of_plan"]["dropped"] == 5, format!("rows={oop} footer={}", foot["out_of_plan"])),
        ("cr1_task_ends_stamped", rows.iter().filter(|r| r["rec"] == "s2a_sink_task_end" && r["end_us"].is_u64()).count() == 5,
            String::new()),
        ("cr4_rows_written", torn == 0 && foot["rows_written"] == lines_before_footer(&bed) as u64,
            format!("rows_written={} lines={}", foot["rows_written"], lines_before_footer(&bed))),
        ("cr4_streams_accounted", foot["streams"]["unaccounted"] == 0, format!("{}", foot["streams"])),
    ]);
}

/// CR1: the relay session ends 100 ms before the horizon while the recorder
/// is stalled across the horizon; the failure must not be discarded.
#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn sink_cr_session_failure_before_the_horizon_is_kept() {
    let _serial = SERIAL.lock().await;
    reset_hooks();
    let bed = Bed::new("stall", 47204, 300_000, 300_000);
    *super::sink::test_hooks::STALL_ON.lock().unwrap() = Some(("tick", 0, 400));
    let mut srv = server(bed.port);
    let task = tokio::spawn(sink(bed.args(200_000)));
    let (peer, _) = timeout(Duration::from_secs(5), accept_peer(&mut srv, false)).await.unwrap();
    super::until(bed.t0 + 50_000).await;
    peer.send(&bed, Kind::Tick, 0).await;
    super::until(bed.t0 + 200_000).await;
    let closed_at = now_us();
    peer.raw.close(1, "peer closes before the horizon");
    let result = timeout(Duration::from_secs(10), task).await.unwrap().unwrap();
    peer.network.abort();
    reset_hooks();
    let (rows, _) = bed.rows_out();
    let foot = footer(&rows);
    let horizon = bed.t0 + bed.horizon_rel_us;
    let session = rows.iter().find(|r| r["rec"] == "s2a_sink_task_end" && r["task"] == "session").cloned()
        .unwrap_or(Value::Null);
    println!("stall dir={} result={result:?} closed_at={closed_at} horizon={horizon}", bed.dir.display());
    verdict("stall", vec![
        ("status_error", result.is_err() && foot["status"] == "error", format!("{} {}", foot["status"], foot["reason"])),
        ("cr1_session_end_stamped_in_task_before_horizon", session["how"] == "own" && session["class"] == "fault"
            && session["end_us"].as_u64().is_some_and(|t| t >= closed_at && t < horizon), format!("{session}")),
        ("cr1_first_fault_kept", foot["first_fault"]["t_us"].as_u64().is_some_and(|t| t < horizon),
            format!("{}", foot["first_fault"])),
    ]);
}

/// CR4: the third receipt row fails to write. Counts must cover written
/// rows only and the footer must say so.
#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn sink_cr_rows_are_counted_only_after_a_successful_write() {
    let _serial = SERIAL.lock().await;
    reset_hooks();
    super::sink::test_hooks::FAIL_RECEIPT_ROW.store(3, Ordering::SeqCst);
    let bed = Bed::new("rowfail", 47206, 300_000, 600_000);
    let mut srv = server(bed.port);
    let task = tokio::spawn(sink(bed.args(200_000)));
    let (peer, _) = timeout(Duration::from_secs(5), accept_peer(&mut srv, false)).await.unwrap();
    super::until(bed.t0 + 20_000).await;
    for g in 0..5 {
        peer.try_send(&bed, Kind::Tick, g).await;
        sleep(Duration::from_millis(10)).await;
    }
    let result = timeout(Duration::from_secs(10), task).await.unwrap().unwrap();
    peer.network.abort();
    reset_hooks();
    let (rows, torn) = bed.rows_out();
    let foot = footer(&rows);
    let rx_rows = rows.iter().filter(|r| r["rec"] == "s2a_rx").count() as u64;
    println!("rowfail dir={} result={result:?}", bed.dir.display());
    verdict("rowfail", vec![
        ("status_error", result.is_err() && foot["status"] == "error", format!("{} {}", foot["status"], foot["reason"])),
        ("cr4_footer_rx_equals_written_rows", foot["totals"]["rx"] == rx_rows,
            format!("footer rx={} rows={rx_rows}", foot["totals"]["rx"])),
        ("cr4_rows_written", torn == 0 && foot["rows_written"] == lines_before_footer(&bed) as u64,
            format!("rows_written={} lines={}", foot["rows_written"], lines_before_footer(&bed))),
        ("cr4_write_failure_named", foot["reason"].as_str().is_some_and(|r| r.contains("injected row write failure")),
            format!("{}", foot["reason"])),
    ]);
}

/// CR4: concurrent stream tasks are bounded (here 3): two of five streams
/// held open at once are refused and counted, never waited for.
#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn sink_cr_concurrent_stream_tasks_are_bounded() {
    let _serial = SERIAL.lock().await;
    reset_hooks();
    super::sink::test_hooks::STREAM_TASK_BOUND.store(3, Ordering::SeqCst);
    let bed = Bed::new("bound", 47208, 300_000, 700_000);
    let mut srv = server(bed.port);
    let task = tokio::spawn(sink(bed.args(200_000)));
    let (peer, _) = timeout(Duration::from_secs(5), accept_peer(&mut srv, false)).await.unwrap();
    super::until(bed.t0 + 20_000).await;
    let mut open = Vec::new();
    for g in 0..5u64 {
        let data = bed.object(Kind::Tick, g);
        let mut s = peer.stream(Kind::Tick, g).await;
        let mut wire = object_header(0, data.len());
        wire.extend(&data);
        assert!(write_all(&mut s, &wire).await);
        open.push(s);
        sleep(Duration::from_millis(10)).await;
    }
    sleep(Duration::from_millis(250)).await;
    for s in &mut open {
        let _ = s.finish();
    }
    let result = timeout(Duration::from_secs(10), task).await.unwrap().unwrap();
    peer.network.abort();
    reset_hooks();
    let (rows, _) = bed.rows_out();
    let foot = footer(&rows);
    let rx_rows = rows.iter().filter(|r| r["rec"] == "s2a_rx").count();
    println!("bound dir={} result={result:?}", bed.dir.display());
    verdict("bound", vec![
        ("status_error", result.is_err() && foot["status"] == "error", format!("{} {}", foot["status"], foot["reason"])),
        ("cr4_refused_counted", foot["stream_tasks"]["refused"] == 2 && foot["stream_tasks"]["bound"] == 3,
            format!("{}", foot["stream_tasks"])),
        ("cr4_three_receipts", rx_rows == 3, format!("{rx_rows}")),
    ]);
}

/// CR4: fault rows have their own bounded storage (here 3) with an exact
/// count and a dropped count.
#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn sink_cr_fault_storage_is_bounded_with_a_dropped_count() {
    let _serial = SERIAL.lock().await;
    reset_hooks();
    super::sink::test_hooks::FAULT_CAP.store(3, Ordering::SeqCst);
    let bed = Bed::new("faultcap", 47217, 300_000, 700_000);
    let mut srv = server(bed.port);
    let task = tokio::spawn(sink(bed.args(200_000)));
    let (peer, _) = timeout(Duration::from_secs(5), accept_peer(&mut srv, false)).await.unwrap();
    super::until(bed.t0 + 20_000).await;
    for _ in 0..7 {
        peer.send(&bed, Kind::Tick, 0).await;
        sleep(Duration::from_millis(10)).await;
    }
    let result = timeout(Duration::from_secs(10), task).await.unwrap().unwrap();
    peer.network.abort();
    reset_hooks();
    let (rows, _) = bed.rows_out();
    let foot = footer(&rows);
    let errors = rows.iter().filter(|r| r["rec"] == "s2a_rx_error").count();
    println!("faultcap dir={} result={result:?}", bed.dir.display());
    verdict("faultcap", vec![
        ("status_error", result.is_err() && foot["status"] == "error", format!("{} {}", foot["status"], foot["reason"])),
        ("cr4_fault_rows_bounded", errors == 3 && foot["fault_rows_dropped"] == 3 && foot["faults"] == 6,
            format!("rows={errors} dropped={} faults={}", foot["fault_rows_dropped"], foot["faults"])),
    ]);
}

#[derive(Default)]
struct CountAudit {
    interrupts: AtomicUsize,
}

impl SubgroupAudit for CountAudit {
    fn admit(&self, _: &moq_transport::coding::TrackName, _: u64, _: u64, _: u64, _: bool) -> bool {
        true
    }

    fn interrupted(&self, _: Option<&moq_transport::coding::TrackName>, _: Option<u64>, reason: &str) {
        println!("interrupted: {reason}");
        self.interrupts.fetch_add(1, Ordering::SeqCst);
    }
}

/// CR3: interruption evidence covers a stream from acceptance. The receive
/// gate holds an accepted, header-only stream unread; the session then ends.
#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn sink_cr_an_accepted_stream_dropped_before_its_first_read_is_reported() {
    let _serial = SERIAL.lock().await;
    let mut srv = server(47215);
    let audit = Arc::new(CountAudit::default());
    let client_audit = audit.clone();
    let client = tokio::spawn(async move {
        let config = quic::Config::new("127.0.0.1:47216".parse().unwrap(), None, tls_config(false)).unwrap();
        let endpoint = quic::Endpoint::new(config).unwrap();
        let url = url::Url::parse("https://127.0.0.1:47215").unwrap();
        let (session, _, transport) = endpoint.client.connect(&url, None).await.unwrap();
        let (session, _, subscriber) = Session::connect(session, None, transport).await.unwrap();
        subscriber.audit_subgroups(client_audit).unwrap();
        let (_open, gate) = tokio::sync::watch::channel(false);
        let run = session.run_with_receive_gate(Some(gate));
        let _ = run.await;
        drop(endpoint);
    });
    let (raw, _, transport) = timeout(Duration::from_secs(5), srv.accept()).await.unwrap().unwrap();
    let (session, _, _) = Session::accept(raw.clone(), None, transport).await.unwrap();
    let network = tokio::spawn(session.run());
    let mut stream = raw.open_uni().await.unwrap();
    let mut wire = subgroup_header(9, 4);
    wire.truncate(3);
    assert!(write_all(&mut stream, &wire).await);
    sleep(Duration::from_millis(200)).await;
    client.abort();
    let _ = client.await;
    sleep(Duration::from_millis(50)).await;
    network.abort();
    let n = audit.interrupts.load(Ordering::SeqCst);
    verdict("unpolled", vec![("cr3_reported_from_acceptance", n == 1, format!("interrupts={n}"))]);
}

// Review-only experiments using the same peer as the sink fixtures.
#[tokio::test(flavor="multi_thread", worker_threads=3)]
async fn rvs_edges() {
    let _serial = SERIAL.lock().await;
    for (case, port) in [("emptybody",47280), ("resetonly",47282), ("rejectedtail",47284)] {
        reset_hooks();
        let bed=Bed::new(case,port,350_000,800_000);
        let mut srv=server(bed.port);
        let task=tokio::spawn(sink(bed.args(200_000)));
        let (peer,_) = timeout(Duration::from_secs(5),accept_peer(&mut srv,false)).await.unwrap();
        super::until(bed.t0+20_000).await;
        let mut s=peer.stream(Kind::Tick,0).await;
        match case {
            "emptybody"=>{
                // Delta 0, payload length 0, explicit NormalObject status 0.
                assert!(write_all(&mut s, &[0,0,0]).await);
                s.finish().unwrap();
            }
            "resetonly"=>{
                let data=bed.object(Kind::Tick,0);
                let mut buf=object_header(0,data.len());
                buf.extend(&data);
                assert!(write_all(&mut s,&buf).await);
                sleep(Duration::from_millis(35)).await;
                s.reset(2);
            }
            _=>{
                // A refused ID 7, followed by a reset during discard.
                let mut buf=object_header(7,210);
                buf.extend([0;50]);
                assert!(write_all(&mut s,&buf).await);
                sleep(Duration::from_millis(35)).await;
                s.reset(7);
                // One byte of a new header then reset after a full object.
                let mut s=peer.stream(Kind::Tick,2).await;
                let data=bed.object(Kind::Tick,2);
                let mut buf=object_header(0,data.len());
                buf.extend(&data);
                buf.push(0);
                assert!(write_all(&mut s,&buf).await);
                sleep(Duration::from_millis(40)).await;
                s.reset(9);
            }
        }
        sleep(Duration::from_millis(50)).await;
        peer.send(&bed,Kind::Tick,1).await;
        let result=timeout(Duration::from_secs(12),task).await.unwrap().unwrap();
        peer.network.abort();
        let (rows, torn)=bed.rows_out();
        let foot=footer(&rows);
        assert_eq!(torn,0);
        assert!(rows.iter().any(|r|r["rec"]=="s2a_rx" && r["group"]==1 && r["terminal"]=="end"));
        assert_eq!(result.is_ok(),case=="resetonly");
        match case {
            "emptybody" => assert!(rows.iter().any(|r|r["rec"]=="s2a_rx_error"
                && r["declared_bytes"]==0 && r["planned_bytes"]==210)),
            "resetonly" => assert!(rows.iter().any(|r|r["reset_code"]==2 && r["class"]=="outcome")),
            _ => {
                let err=rows.iter().find(|r|r["reason"]=="nonzero object").unwrap();
                let discard=rows.iter().find(|r|r["rec"]=="s2a_discard" && r["stream"]==err["stream"]).unwrap();
                assert_eq!(discard["discarded"]["bytes"],50);
                assert_eq!(discard["discarded"]["reset_code"],7);
                assert!(discard["discarded"]["end_us"].as_u64().unwrap()>=err["t_us"].as_u64().unwrap());
                assert!(rows.iter().any(|r|r["group"]==2 && r["reset_code"]==9 && r["class"]=="fault"));
            }
        }
        println!("RVS {case} dir={} result={result:?} torn={torn} status={} totals={}",bed.dir.display(),foot["status"],foot["totals"]);
        for r in rows.iter().filter(|r| r.get("stream").is_some()) {
            println!("RVS {case} {}",r);
        }
    }
}

// Twenty-five real streams stall inside their headers. Every queued reader
// emits one stream_end fault at cancellation, including an unreserved reader.
#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn feedback_stalled_header_permits() {
    use super::rpath::{origin::Origin, config};
    let _serial = SERIAL.lock().await;
    let mut srv = server(47286);
    let audit = Origin::new(now_us(), "cap", &"a".repeat(64), 1, config()).unwrap();
    let a = audit.clone();
    let client = tokio::spawn(async move {
        let cfg = quic::Config::new("127.0.0.1:47287".parse().unwrap(), None, tls_config(false)).unwrap();
        let endpoint = quic::Endpoint::new(cfg).unwrap();
        let url = url::Url::parse("https://127.0.0.1:47286").unwrap();
        let (raw, _, transport) = endpoint.client.connect(&url, None).await.unwrap();
        let (session, _, sub) = Session::connect(raw, None, transport).await.unwrap();
        sub.audit_subgroups(a).unwrap();
        let _ = session.run().await;
        drop(endpoint);
    });
    timeout(Duration::from_secs(5), async {
        let (raw, _, transport) = srv.accept().await.unwrap();
        let (session, _, _) = Session::accept(raw.clone(), None, transport).await.unwrap();
        let network = tokio::spawn(session.run());
        let mut held = Vec::new();
        for _ in 0..25 {
            let mut stream = raw.open_uni().await.unwrap();
            assert!(write_all(&mut stream, &subgroup_header(9, 4)[..1]).await);
            held.push(stream);
        }
        while audit.finish().1["attempts"] != 25 { sleep(Duration::from_millis(5)).await; }
        let before = audit.finish().1;
        client.abort();
        let _ = client.await;
        let after = audit.finish().1;
        network.abort();
        let _ = network.await;
        let readers = after["faults"].as_u64().unwrap() - before["faults"].as_u64().unwrap();
        println!("127.0.0.1:47286/47287 stalled=25 readers={readers} peak={} drained={}", before["peak"], after["pending"]);
        assert_eq!(before["faults"], 1);
        assert_eq!(before["peak"], 24);
        assert_eq!(before["pending"].as_array().unwrap().len(), 24);
        assert_eq!(after["pending"], json!([]));
        assert_eq!(readers, 24);
    }).await.unwrap();
}
