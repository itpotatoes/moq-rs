// SPDX-License-Identifier: MIT OR Apache-2.0

//! MV-A relay acceptance with independent transport clients and a real
//! signal-driven relay child. UDP ports start at 46200, or 46500 with MV_INT_PORTS.

use std::{
    collections::{HashMap, HashSet},
    fs::{self, File},
    path::{Path, PathBuf},
    sync::{Arc, Mutex},
    time::Duration,
};

use moq_native_ietf::{quic, tls};
use moq_transport::{
    coding::{KeyValuePairs, Location, TrackNamespace},
    message::{FilterType, RequestErrorCode, SubscriptionFilter},
    serve::{Subgroup, Track, TrackReader, TrackReaderMode},
    session::{Publisher, Session, Subscribe, SubscribeResponse, Subscriber},
};
use serde_json::{json, Value};
use tokio::{
    process::{Child, Command},
    task::{JoinHandle, JoinSet},
    time::{sleep, timeout},
};

const TRACKS: [&str; 4] = ["tick", "pc0", "pc1", "pc2"];
const SIZE: [usize; 4] = [210, 11_000, 30_000, 50_000];
const SETTINGS: [i32; 3] = [125, 150, 220];
const HOLDS: [u32; 3] = [0, 73, 143];
const DECL: u64 = 0xE2A3;

// Precomputed with the pinned skew-moq-spike::pack_header, using a synthetic
// generation epoch of 10^12 us. 360 ticks, then 120 frames per layer.
// The relay and its clients do not need a dependency on the endpoint crate.
const HEADERS: &[u8; 720 * 32] = include_bytes!("fixtures/mv-a-headers.bin");

fn payload(channel: usize, group: u64) -> Vec<u8> {
    let row = [0, 360, 480, 600][channel] + group as usize;
    let mut bytes = HEADERS[32 * row..32 * (row+1)].to_vec();
    bytes.resize(SIZE[channel], row as u8);
    bytes
}

fn now() -> u64 {
    let mut ts = libc::timespec { tv_sec: 0, tv_nsec: 0 };
    // SAFETY: ts points to valid storage for the system call.
    assert_eq!(unsafe { libc::clock_gettime(libc::CLOCK_MONOTONIC, &mut ts) }, 0);
    ts.tv_sec as u64 * 1_000_000 + ts.tv_nsec as u64 / 1_000
}

async fn until(target_us: u64) {
    sleep(Duration::from_micros(target_us.saturating_sub(now()))).await;
}

fn declaration(viewer: u8, incarnation: u32) -> KeyValuePairs {
    let mut value = b"MVA1".to_vec();
    value.extend_from_slice(&[1, viewer, 0, 0]);
    value.extend_from_slice(&incarnation.to_le_bytes());
    value.extend_from_slice(&SETTINGS[viewer as usize].to_le_bytes());
    value.extend_from_slice(&HOLDS[viewer as usize].to_le_bytes());
    value.extend_from_slice(&[0; 4]);
    let mut params = KeyValuePairs::new();
    params.set_bytesvalue(DECL, value);
    params
}

fn fixture(name: &str) -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures").join(name)
}

fn audit(dir: &Path) -> Vec<Value> {
    fs::read_to_string(dir.join("relay_audit.jsonl")).unwrap()
        .split_terminator('\n').map(|s| serde_json::from_str(s).unwrap()).collect()
}

struct Bed {
    child: Child,
    dir: PathBuf,
    namespace: TrackNamespace,
    url: url::Url,
    t0: u64,
    port: u16,
}

impl Bed {
    async fn start(case: &str, port: u16, frames: u64) -> Self {
        let dir = std::env::temp_dir().join(format!("mv-rl-{case}-{}-{}", std::process::id(), now()));
        fs::create_dir(&dir).unwrap();
        let ns = format!("skew-mv-{case}");
        fs::write(dir.join("plan.json"), json!({
            "run_id": case, "frames": frames, "fps": 30, "tick_hz": 90,
            "bytes": {"tick":210,"pc0":11000,"pc1":30000,"pc2":50000},
            "seed": 20261212, "drain_us": 1500000
        }).to_string()).unwrap();
        let offset = if case == "equal" { 125_000 } else { 140_000 };
        let frame = if case == "early" { 0 } else { 40 };
        fs::write(dir.join("fixture.json"), json!({
            "run_id": case, "entries": [{"track":"pc1","frame":frame,"pred_offset_us":offset}]
        }).to_string()).unwrap();
        let addr = format!("127.0.0.1:{port}");
        let t0 = now() + 900_000;
        let policy = if matches!(case, "pf" | "equal" | "early") { "pf" } else { "pass" };
        // Same public test-only localhost fixture as tests/common.
        let mut child = Command::new(env!("CARGO_BIN_EXE_moq-relay-ietf"))
            .args(["--bind", &addr, "--mv-run-id", case, "--mv-namespace", &ns,
                   "--mv-expect-viewers", "3", "--mv-policy", policy,
                   "--mv-t0-us", &t0.to_string()])
            .arg("--mv-run-dir").arg(&dir)
            .arg("--mv-fixture").arg(dir.join("fixture.json"))
            .arg("--coordinator-file").arg(dir.join("coordinator.json"))
            .arg("--tls-root").arg(fixture("localhost-test-only.crt"))
            .arg("--tls-cert").arg(fixture("localhost-test-only.crt"))
            .arg("--tls-key").arg(fixture("localhost-test-only.key"))
            .env("RUST_LOG", "warn")
            .stdout(File::create(dir.join("relay.stdout")).unwrap())
            .stderr(File::create(dir.join("relay.stderr")).unwrap())
            .kill_on_drop(true).spawn().unwrap();
        eprintln!("case={case} dir={} relay={addr}", dir.display());
        while !dir.join("relay_audit.jsonl").exists() {
            assert!(child.try_wait().unwrap().is_none(), "relay exited during startup");
            sleep(Duration::from_millis(5)).await;
        }
        Self {
            child, dir, namespace: TrackNamespace::from_utf8_path(&ns),
            url: url::Url::parse(&format!("https://{addr}")).unwrap(),
            t0, port,
        }
    }

    async fn stop(&mut self) {
        let pid = self.child.id().unwrap();
        // SAFETY: the child is ours and has not been reaped.
        assert_eq!(unsafe { libc::kill(pid as libc::pid_t, libc::SIGTERM) }, 0);
        assert!(self.child.wait().await.unwrap().success());
    }

    async fn peer(&mut self) -> Peer {
        self.port += 1;
        let config = tls::Args {
            root: vec![fixture("localhost-test-only.crt")], disable_verify: true, ..Default::default()
        }.load().unwrap();
        let addr = format!("127.0.0.1:{}", self.port);
        let endpoint = quic::Endpoint::new(quic::Config::new(
            addr.parse().unwrap(), None, config,
        ).unwrap()).unwrap();
        let (raw, _, transport) = endpoint.client.connect(&self.url, None).await.unwrap();
        let (session, publisher, subscriber) = Session::connect(raw.clone(), None, transport)
            .await.unwrap();
        let signal_test = self.namespace == TrackNamespace::from_utf8_path("skew-mv-early");
        let task = tokio::spawn(async move {
            if let Err(err) = session.run().await {
                if !err.is_graceful_close() && !signal_test {
                    eprintln!("{addr} unexpected client session end: {err:?}");
                }
            }
        });
        Peer { raw, publisher, subscriber, task, _endpoint: endpoint }
    }
}

struct Peer {
    raw: web_transport::Session,
    publisher: Publisher,
    subscriber: Subscriber,
    task: JoinHandle<()>,
    _endpoint: quic::Endpoint,
}

impl Drop for Peer {
    fn drop(&mut self) {
        self.raw.close(0, "test end");
        self.task.abort();
    }
}

async fn refused(peer: &mut Peer, ns: &TrackNamespace, track: &str, params: KeyValuePairs) {
    let (writer, _reader) = Track::new(ns.clone(), track).produce();
    let mut request = peer.subscriber.prepare_subscribe_with_params(writer, params).unwrap();
    request.send_request();
    let response = request.response().await;
    assert!(matches!(response, SubscribeResponse::Refused { code, .. }
        if code == RequestErrorCode::NotSupported as u64), "{response:?}");
    // response() is captured before the writer is closed. Keep both halves
    // alive through that close before issuing a retry on the same session.
    assert!(request.closed().await.is_err());
}

// (viewer, incarnation, channel, group)
type Key = (u8, u32, usize, u64);
type Received = Arc<Mutex<HashMap<Key, u64>>>;

struct Viewer {
    _peer: Peer,
    subscriptions: Vec<Subscribe>,
    reads: JoinSet<()>,
}

impl Viewer {
    async fn join(bed: &mut Bed, viewer: u8, inc: u32, received: &Received, case: &str) -> Self {
        let negative = case == "pass" && viewer == 0;
        let mut peer = bed.peer().await;
        let mut subscriptions = Vec::new();
        let mut reads = JoinSet::new();
        if negative {
            refused(&mut peer, &bed.namespace, "tick", KeyValuePairs::new()).await;
            let mut short = KeyValuePairs::new();
            short.set_bytesvalue(DECL, vec![0; 23]);
            refused(&mut peer, &bed.namespace, "tick", short).await;
        }
        for (channel, track) in TRACKS.into_iter().enumerate() {
            if negative && channel == 1 {
                refused(&mut peer, &bed.namespace, track, declaration(1, 1)).await;
                for offset in [12, 16] {
                    let mut changed = declaration(0, 1);
                    let moq_transport::coding::Value::BytesValue(bytes) = &mut changed.0[0].value
                        else { unreachable!() };
                    bytes[offset] += 1;
                    refused(&mut peer, &bed.namespace, track, changed).await;
                }
            }
            let (writer, reader) = Track::new(bed.namespace.clone(), track).produce();
            let mut params = declaration(viewer, inc);
            if viewer == 1 && matches!(case, "rejoin" | "replace") {
                let scale = if channel == 0 { 3 } else { 1 };
                let (start, end) = if case == "rejoin" { (66, 45) } else { (5, 5) };
                params.set_subscription_filter(&SubscriptionFilter {
                    filter_type: if inc == 1 { FilterType::AbsoluteRange } else { FilterType::AbsoluteStart },
                    start_location: Some(Location::new(if inc == 1 { 0 } else { start * scale }, 0)),
                    end_group_id: (inc == 1).then_some(end * scale - 1),
                }).unwrap();
            }
            if case == "filter" && viewer == 2 && track == "pc1" {
                params.set_subscription_filter(&SubscriptionFilter {
                    filter_type: FilterType::AbsoluteStart,
                    start_location: Some(Location::new(5, 0)),
                    end_group_id: None,
                }).unwrap();
            }
            let sub = peer.subscriber.subscribe_open_with_params(writer, params)
                .await.unwrap();
            subscriptions.push(sub);
            reads.spawn(read(reader, viewer, inc, channel, received.clone()));
        }
        Self { _peer: peer, subscriptions, reads }
    }

    async fn close(mut self) {
        self.reads.abort_all();
        while let Some(result) = self.reads.join_next().await {
            if let Err(err) = result { assert!(err.is_cancelled(), "{err}"); }
        }
        self._peer.raw.close(0, "viewer leaves");
        let _ = (&mut self._peer.task).await;
    }
}

async fn read(reader: TrackReader, viewer: u8, inc: u32, channel: usize, received: Received) {
    let Ok(TrackReaderMode::Subgroups(mut groups)) = reader.mode().await else {
        panic!("no subgroups")
    };
    while let Ok(Some(mut group)) = groups.next().await {
        assert_eq!(group.subgroup_id, 0);
        let mut object = group.next().await.unwrap().unwrap();
        assert_eq!(object.object_id, 0);
        let bytes = object.read_all().await.unwrap();
        let at = now();
        let key = (viewer, inc, channel, group.group_id);
        assert_eq!(bytes.len(), SIZE[channel]);
        assert!(bytes.as_ref() == payload(channel, group.group_id), "content {key:?}");
        assert!(received.lock().unwrap().insert(key, at).is_none(), "duplicate {key:?}");
        assert!(group.next().await.unwrap().is_none());
    }
}

async fn await_count(received: &Received, target: usize) {
    let result = timeout(Duration::from_secs(3), async {
        while received.lock().unwrap().len() < target {
            sleep(Duration::from_millis(5)).await;
        }
    }).await;
    assert!(result.is_ok(), "only {} of {target} received", received.lock().unwrap().len());
}

fn key(row: &Value) -> Key {
    let viewer = row["viewer"].as_u64().unwrap() as u8;
    let inc = row["incarnation"].as_u64().unwrap() as u32;
    let channel = TRACKS.iter().position(|&name| row["track"] == name).unwrap();
    let frame = row["frame"].as_u64().unwrap();
    assert_eq!(row["group"], frame);
    (viewer, inc, channel, frame)
}

fn check(bed: &Bed, case: &str, received: &HashMap<Key, u64>, expected: &HashSet<Key>) {
    assert_eq!(received.keys().copied().collect::<HashSet<_>>(), *expected);
    let rows = audit(&bed.dir);
    let mut ready = 0;
    let mut lost = 0;
    let mut rejected = HashSet::new();
    let mut replaced = 0;
    let mut accepted = HashMap::new();
    let mut handoffs = HashSet::new();
    let mut terminal = HashSet::new();
    let mut ordinal = 0;
    let mut defer = None;
    let mut skip = None;
    let held = (0, 1, 2, if case == "early" { 0 } else { 40 });
    for row in &rows {
        assert_eq!(row["run_id"], case);
        let at = row["t_us"].as_u64().unwrap();
        match row["rec"].as_str().unwrap() {
            "mv_decl" => match row["status"].as_str().unwrap() {
                "accepted" => {
                    let viewer = row["viewer"].as_u64().unwrap() as usize;
                    assert_eq!(row["setting_ms"], SETTINGS[viewer]);
                    assert_eq!(row["hold_ms"], HOLDS[viewer]);
                    let link = (row["session"].as_u64().unwrap(), row["request_id"].as_u64().unwrap());
                    assert!(accepted.insert(link, (row["viewer"].clone(), row["incarnation"].clone(),
                                                 row["track"].clone())).is_none());
                }
                "rejected" => { rejected.insert(row["reason"].as_str().unwrap()); }
                "replaced" => {
                    assert_eq!(row["viewer"], 1);
                    assert_eq!(row["incarnation"], 1);
                    replaced += 1;
                }
                _ => panic!("unexpected declaration {row}"),
            },
            "mv_source_open" | "mv_source_lost" => {
                assert!(row["source_id"].is_u64());
                assert!(TRACKS.iter().any(|&track| row["track"] == track));
            }
            "mv_session_limits" => {
                assert_eq!(row["initial_max_streams_uni"], 100);
                assert_eq!(row["peer_uni_source"], "mv_a_default");
            }
            "mv_sub_bound" => {
                let link = (row["session"].as_u64().unwrap(), row["request_id"].as_u64().unwrap());
                assert!(accepted.contains_key(&link));
            }
            "mv_ready_lost" => {
                lost += 1;
                assert_eq!(lost, ready);
            }
            "mv_ready" => {
                assert_eq!(lost, ready);
                ready += 1;
                if ready == 1 { assert!(at <= bed.t0 - 200_000); }
                assert_eq!(row["viewers"], 3);
                assert_eq!(row["upstream_subs"], 4);
                assert_eq!(row["downstream_subs"], 12);
            }
            "mv_handoff" | "mv_decision" => {
                let link = (row["session"].as_u64().unwrap(), row["request_id"].as_u64().unwrap());
                assert_eq!(accepted[&link], (row["viewer"].clone(), row["incarnation"].clone(),
                                            row["track"].clone()));
                let k = key(row);
                if row["rec"] == "mv_handoff" {
                    assert!(handoffs.insert(k));
                    assert_eq!(row["status"], "ok");
                    assert_eq!(row["bytes_written"], row["bytes"]);
                    assert!(row["open_wait_us"].is_u64());
                    assert_eq!(row["bytes"], SIZE[k.2]);
                    let first = row["first_write_us"].as_u64().unwrap();
                    let last = row["final_us"].as_u64().unwrap();
                    assert!(first <= last && last <= at);
                    continue;
                }
                ordinal += 1;
                assert_eq!(row["ordinal"], ordinal);
                let r = bed.t0 + k.3 * 1_000_000 / 30;
                assert_eq!(row["ref_us"], r);
                assert_eq!(row["cutoff_ms"], SETTINGS[k.0 as usize]);
                if matches!(case, "pf" | "equal" | "early") && k.2 == 2 && k.3 == held.3 {
                    assert_eq!(row["pred_us"], r + if case == "equal" {125_000} else {140_000});
                } else {
                    assert_eq!(row.get("pred_us"), Some(&Value::Null));
                }
                match row["decision"].as_str().unwrap() {
                    "defer" => {
                        assert!(matches!(case, "pf" | "early"));
                        assert_eq!(k, held);
                        assert!(defer.replace(at).is_none());
                    }
                    "error" if case == "early" => {
                        assert_eq!(k, held);
                        assert_eq!(row["reason"], "shutdown_before_expiry");
                        assert!(terminal.insert(k));
                    }
                    "skip_expired" => {
                        assert_eq!((case, k), ("pf", held));
                        assert!(at > r + 250_000);
                        assert!(skip.replace(at).is_none());
                        assert!(terminal.insert(k));
                    }
                    "forward" => { assert!(terminal.insert(k)); }
                    _ => panic!("unexpected decision {row}"),
                }
            }
            "mv_relay_done" => assert_eq!(Some(row), rows.last()),
            _ => panic!("unexpected row {row}"),
        }
    }
    assert_eq!(ready, if matches!(case, "rejoin" | "replace") {2} else {1});
    assert_eq!(lost, ready);
    assert_eq!(accepted.len(), if matches!(case, "rejoin" | "replace") {16} else {12});
    assert_eq!(replaced, if case == "replace" {4} else {0});
    if case == "pass" {
        assert_eq!(rejected, HashSet::from(["missing", "length", "conflict", "stale_incarnation"]));
    } else if case == "rejoin" {
        assert_eq!(rejected, HashSet::from(["stale_incarnation"]));
    } else {
        assert!(rejected.is_empty());
    }
    assert_eq!(handoffs, expected.iter().filter(|k| k.2 != 0).copied().collect());
    let mut uppers: HashSet<_> = expected.iter().filter(|k| k.2 >= 2).copied().collect();
    let forwarded = uppers.len();
    if case == "early" {
        assert!(defer.is_some());
        uppers.insert(held);
    }
    if case == "pf" {
        uppers.insert(held);
        let start = defer.unwrap();
        let end = skip.unwrap();
        assert!(start < end);
        // All four tracks progressed at the held viewer before the terminal
        // skip. Both other viewers completed that very copy in the interval.
        for (ch, group) in [(0, 123), (1, 41), (2, 41), (3, 41)] {
            let time = received[&(0, 1, ch, group)];
            assert!((start..end).contains(&time), "channel {ch} did not progress during defer");
        }
        for viewer in [1, 2] {
            assert!(received[&(viewer, 1, 2, 40)] < end);
        }
    }
    assert_eq!(terminal, uppers);
    let footer = rows.last().unwrap();
    assert_eq!(footer["rec"], "mv_relay_done");
    assert_eq!(footer["decisions"], uppers.len());
    assert_eq!(footer["decision_events"], ordinal);
    assert_eq!(footer["forward_decisions"], forwarded);
    assert_eq!(footer["skipped"], usize::from(case == "pf"));
    assert_eq!(footer["handoffs_ok"], handoffs.len());
    assert_eq!(footer["errors"], usize::from(case == "early"));
    assert_eq!(footer["rejected"], match case { "pass" => 6, "rejoin" => 1, _ => 0 });
    assert_eq!(footer["overflow"], 0);
    eprintln!("{case} receipts={} up=4 ready={ready} rejections={} replaced={replaced} {footer}",
              received.len(), footer["rejected"]);
}

async fn exercise(case: &str, port: u16, frames: u64) {
    let mut bed = Bed::start(case, port, frames).await;
    let mut origin = bed.peer().await;
    let publish = origin.publisher.publish_namespace_open(bed.namespace.clone()).unwrap();
    publish.ok().await.unwrap();
    let received = Received::default();
    let mut viewers = Vec::new();
    for viewer in 0..3 {
        viewers.push(Some(Viewer::join(&mut bed, viewer, 1, &received, case).await));
    }
    if case == "pass" {
        refused(&mut bed.peer().await, &bed.namespace, "pc0", declaration(1, 1)).await;
    }

    let mut writers = HashMap::new();
    let mut serving = JoinSet::new();
    for _ in TRACKS {
        let mut sub = publish.subscribed().await.unwrap().unwrap();
        assert!(sub.params.0.is_empty(), "upstream inherited viewer parameters");
        let name = sub.track_name.to_string_lossy().into_owned();
        let (writer, reader) = Track::new(bed.namespace.clone(), sub.track_name.clone()).produce();
        assert!(writers.insert(name, writer.subgroups().unwrap()).is_none());
        if writers.len() == 4 {
            // Withhold the final upstream OK while all downstream OKs exist.
            sleep(Duration::from_millis(25)).await;
            assert!(!audit(&bed.dir).iter().any(|r| r["rec"] == "mv_ready"));
        }
        sub.accept(&reader).await.unwrap();
        serving.spawn(sub.serve_accepted(reader));
    }
    until(bed.t0 - 200_000).await;
    assert!(audit(&bed.dir).iter().any(|r| r["rec"] == "mv_ready"));
    let mut expected = HashSet::new();
    let mut inc = [1, 1, 1];
    for j in 0..frames*3 {
        until(bed.t0 + j * 1_000_000 / 90).await;
        if case == "rejoin" && j == 135 {
            await_count(&received, expected.len()).await;
            viewers[1].take().unwrap().close().await;
            inc[1] = 0;
            sleep(Duration::from_millis(25)).await;
            let mut stale = declaration(1, 1);
            stale.set_subscription_filter(&SubscriptionFilter {
                filter_type: FilterType::AbsoluteStart, start_location: Some(Location::new(66, 0)),
                end_group_id: None,
            }).unwrap();
            refused(&mut bed.peer().await, &bed.namespace, "pc0", stale).await;
        }
        if (case == "rejoin" && j == 198) || (case == "replace" && j == 15) {
            await_count(&received, expected.len()).await;
            let next = Viewer::join(&mut bed, 1, 2, &received, case).await;
            if let Some(old) = viewers[1].take() {
                for sub in &old.subscriptions {
                    let _ = sub.closed().await;
                }
                old.close().await;
            }
            viewers[1] = Some(next);
            inc[1] = 2;
        }
        for (channel, name) in TRACKS.into_iter().enumerate() {
            if channel > 0 && j % 3 != 0 { continue; }
            let group = if channel == 0 {j} else {j/3};
            let mut stream = writers.get_mut(name).unwrap().create(Subgroup {
                group_id: group, subgroup_id: 0, priority: 1,
            }).unwrap();
            stream.write(payload(channel, group).into()).unwrap();
            for (viewer, &incarnation) in inc.iter().enumerate() {
                if incarnation == 0 { continue; }
                if case == "pf" && (viewer, channel, group) == (0, 2, 40) { continue; }
                if case == "early" && (viewer, channel, group) == (0, 2, 0) { continue; }
                if case == "filter" && viewer == 2 && channel == 2 && group < 5 { continue; }
                expected.insert((viewer as u8, incarnation, channel, group));
            }
        }
    }
    await_count(&received, expected.len()).await;
    // Keep all sessions open through a quiet drain, catching extra objects
    // or a second upstream SUBSCRIBE while either other viewer is active.
    if case == "early" {
        // Stop the relay with live clients and a pending decision before D.
        bed.stop().await;
    } else {
        assert!(timeout(Duration::from_millis(200), publish.subscribed()).await.is_err());
    }
    for viewer in viewers.into_iter().flatten() { viewer.close().await; }
    drop(writers);
    drop(publish);
    serving.shutdown().await;
    drop(origin);
    if case != "early" { bed.stop().await; }
    check(&bed, case, &received.lock().unwrap(), &expected);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn mv_relay_loopback() {
    let offset = if std::env::var_os("MV_INT_PORTS").is_some() { 300 } else { 0 };
    for (name, port, frames) in [
        ("early", 46260, 1), ("filter", 46250, 12),
        ("pass", 46200, 120), ("pf", 46210, 120), ("equal", 46220, 50),
        ("rejoin", 46230, 120), ("replace", 46240, 12),
    ] {
        // A narrow, serial test reservation can reuse ports across cases.
        let port = if std::env::var("MV_INT_PORTS").as_deref() == Ok("46950") {
            46950 + (port - 46200) % 40
        } else if std::env::var("MV_INT_PORTS").as_deref() == Ok("46800") {
            46800 + (port - 46200) % 40
        } else if std::env::var("MV_INT_PORTS").as_deref() == Ok("47250") {
            // Stage 2a reservation 47250-47289.
            47250 + (port - 46200) % 40
        } else { port + offset };
        timeout(Duration::from_secs(15), exercise(name, port, frames))
            .await.unwrap_or_else(|_| panic!("{name} did not complete"));
    }
}
