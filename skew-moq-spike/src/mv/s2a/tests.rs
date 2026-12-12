//! Real-task tests of stage-2a settlement: real moq-transport forwarders over
//! a local raw-QUIC connection (127.0.0.1, ports 47220–47299), one test at a
//! time. The peer runs on its own runtime thread so it can be frozen.
use super::{
    content::{opportunity, Content, Entry},
    owner::{Applied, Owner},
    sidecar::Sidecar,
    ticket::{self, Claims, Note, Policy},
};
use super::super::plan::Kind;
use crate::now_us;
use moq_native_ietf::{quic, tls};
use moq_transport::{
    coding::{KeyValuePairs, TrackNamespace},
    serve::{Track, TrackReaderMode},
    session::{DataPriorityMapping, Session, SessionConfig},
};
use mv_chooser::{
    audit::{Header, Journal}, json_bytes, sha256, Action, Arm, Context, Declared, Event, Item, Part,
    Plan, Pool, Profile, Rate, Rates, Terminal,
};
use clap::Parser;
use std::{
    collections::{BTreeMap, BTreeSet, VecDeque},
    path::Path,
    sync::Arc,
    time::Duration,
};
use tokio::sync::{mpsc, Notify};

const T0: u64 = 1_000_000;

fn fixture_tls() -> tls::Config {
    let fixtures = Path::new(env!("CARGO_MANIFEST_DIR")).join("../moq-relay-ietf/tests/fixtures");
    tls::Args {
        root: vec![fixtures.join("localhost-test-only.crt")],
        cert: vec![fixtures.join("localhost-test-only.crt")],
        key: vec![fixtures.join("localhost-test-only.key")],
        disable_verify: true,
        ..Default::default()
    }.load().unwrap()
}

fn part(kind: Kind, frame: u32, w: u32) -> (Part, Kind) {
    let layer = match kind { Kind::Pc0 => 0, Kind::Pc1 => 1, Kind::Pc2 => 2, Kind::Tick => -1 };
    let r = kind.pts(frame);
    let id = if kind == Kind::Tick { frame } else { 360 + 3 * frame + layer as u32 };
    let life = if layer > 0 { 250_000 } else { 400_000 };
    (Part { id, i: if kind == Kind::Tick { frame / 3 } else { frame }, layer: layer as i8, q: 0,
            n: 30, m: 100, w, y: w, r, deadline: r + 250_000, expiry: r + life, ready: true }, kind)
}

/// A synthetic owner over the given parts (crate schema `synthetic`).
fn owner_for<'a>(parts: &[(Part, Kind)], optional_bytes: u64, sidecar: &'a mut Sidecar,
                 claims: Claims, wake: Arc<Notify>) -> Owner<'a> {
    let objects: Vec<Item> = parts.iter().map(|(p, _)| Item { part: *p, split_m: Some(1),
        release_us: p.r.div_ceil(1000) * 1000, event: if p.layer < 0 { 0 } else { p.i + 1 },
        source_frame: None, source_sha256: None }).collect();
    let plan = Plan { schema: "synthetic".into(), layout: "test".into(), block: 2, first: 0, end_exclusive: 2,
        optional_expiry_us: 250_000, ladder_sha256: String::new(), pack_sha256: String::new(),
        manifest_sha256: String::new(), objects };
    let pool = |bytes, objects| Pool { bytes, objects, streams: objects };
    let profile = Profile {
        pools: [pool(840, 4), pool(24_000, 2), pool(optional_bytes, 1)], control: pool(4096, 1),
        expiry_us: 250_000, mandatory_expiry_us: 400_000, opening8: vec![16_000; 3],
        initial: Rates { sample_us: 0, p0: Rate::integer(2_000_000), fast: Rate::integer(2_000_000) },
        p0_source: "test".into(), fast_source: "test".into(), drivers: vec![Arm::PR],
        plan_sha256: sha256(&json_bytes(&plan).unwrap()),
        declared: Declared { rules: mv_chooser::RULES.into(), inequality: mv_chooser::INEQUALITY.into(),
            forecast_us: 25_000, horizon_us: 250_000, cutoff_ms: [125, 250],
            opportunity: mv_chooser::OPPORTUNITY.into(), settlement: mv_chooser::SETTLEMENT.into(),
            rate_samples: mv_chooser::RATE_SAMPLES.into() },
    };
    let context = Context { run: "test".into(), attempt: 1, process: "p".into(), hop: "h".into(),
        connection: "c".into(), session: "s".into(), request: "r".into(), generation: 1, membership: 7 };
    let journal = Journal::new(&Header { context, driver: Arm::PR, profile, plan, script: None }).unwrap();
    let mut by_id = BTreeMap::new();
    for (p, kind) in parts {
        let index = if *kind == Kind::Tick { p.id } else { p.i };
        let row = opportunity("test", *kind, index, T0, p.w, 17).unwrap();
        by_id.insert(p.id, Entry { id: p.id, row, release_us: p.r.div_ceil(1000) * 1000, expiry_us: p.expiry,
            source_sha256: None });
    }
    Owner {
        journal, content: Arc::new(Content { by_id, seed: 17 }), claims, wake, writers: BTreeMap::new(),
        settled: BTreeMap::new(), tracks: BTreeMap::new(), routes: BTreeSet::new(), sidecar,
        caps: super::profile::Caps { queue_keys: 64, unsettled_writers: 16, unsettled_writer_bytes: 1 << 30,
            track_history_bytes: 1 << 30, audit_bytes: 1 << 30, drain_us: 1_000_000 },
        rates: VecDeque::new(), reports: VecDeque::new(), horizon_us: 10_000_000, early_stop_us: None,
        shutdown_sent: false, cancels: BTreeSet::new(), queue: BTreeMap::new(), buffered: Vec::new(),
        last_batch_us: None, high_queue: 0, high_writers: 0, high_unsettled_bytes: 0, history_bytes: 0,
        anomalies: 0, batches: 0, faults: Vec::new(), orphans: Vec::new(), t0_us: T0,
    }
}

fn sidecar_dir(name: &str) -> std::path::PathBuf {
    let dir = std::env::temp_dir().join(format!("s2a-{name}-{}-{}", std::process::id(), now_us()));
    std::fs::create_dir(&dir).unwrap();
    dir
}

fn sidecar(name: &str) -> Sidecar {
    let dir = sidecar_dir(name);
    Sidecar::new("test", &dir.join("events.jsonl"), &dir.join("inputs.jsonl")).unwrap()
}

fn faults(owner: &Owner<'_>) -> Vec<String> {
    owner.faults.iter().map(|f| f.what.clone()).collect()
}

enum PeerCmd { Freeze(u64), Close }

/// A subscriber peer on its own thread and runtime. It subscribes to the
/// named tracks (optionally with a delivery timeout) and drains everything.
fn spawn_peer(port: u16, uni: Option<u32>, tracks: Vec<&'static str>, timeout_ms: Option<u64>)
    -> mpsc::UnboundedSender<PeerCmd> {
    let (tx, mut rx) = mpsc::unbounded_channel();
    let (ready_tx, ready_rx) = std::sync::mpsc::channel();
    std::thread::spawn(move || {
        let rt = tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap();
        rt.block_on(async move {
            let mut cfg = quic::Config::new(format!("127.0.0.1:{port}").parse().unwrap(), None, fixture_tls()).unwrap();
            if let Some(u) = uni { cfg = cfg.with_max_concurrent_uni_streams(u); }
            let mut server = quic::Endpoint::new(cfg).unwrap().server.unwrap();
            ready_tx.send(()).unwrap();
            let (raw, _, transport) = server.accept().await.unwrap();
            let keep = raw.clone();
            let (session, _, subscriber) = Session::accept(raw, None, transport).await.unwrap();
            let mut subscriber = subscriber.unwrap();
            tokio::spawn(session.run());
            let ns = TrackNamespace::from_utf8_path("skew-mv-s2a-test");
            let mut handles = Vec::new();
            for name in tracks {
                let (w, r) = Track::new(ns.clone(), name).produce();
                let mut params = KeyValuePairs::default();
                if let Some(ms) = timeout_ms { params.set_delivery_timeout(ms); }
                handles.push(subscriber.subscribe_open_with_params(w, params).await.unwrap());
                tokio::spawn(async move {
                    let TrackReaderMode::Subgroups(mut groups) = r.mode().await.unwrap() else { return };
                    while let Ok(Some(mut group)) = groups.next().await {
                        tokio::spawn(async move {
                            while let Ok(Some(mut o)) = group.next().await { let _ = o.read_all().await; }
                        });
                    }
                });
            }
            while let Some(cmd) = rx.recv().await {
                match cmd {
                    PeerCmd::Freeze(ms) => std::thread::sleep(Duration::from_millis(ms)),
                    PeerCmd::Close => { keep.close(1, "peer closed"); tokio::time::sleep(Duration::from_millis(50)).await; break }
                }
            }
            drop(handles);
        });
    });
    ready_rx.recv().unwrap();
    tx
}

/// Our publisher side: explicit profile, raw QUIC, announce, accept and
/// serve each named track with the owner's claim policy.
async fn connect(port: u16, send_window: u64, owner: &mut Owner<'_>, kinds: &[Kind])
    -> (quic::Endpoint, tokio::task::JoinSet<()>) {
    let profile = quic::TransportProfile { congestion: quic::CongestionChoice::Cubic, send_window,
        stream_receive_window: 1_250_000, receive_window: 16_777_216, max_concurrent_uni_streams: 100,
        max_concurrent_bidi_streams: 100, segmentation_offload: false };
    let cfg = quic::Config::new(format!("127.0.0.1:{}", port + 1).parse().unwrap(), None, fixture_tls())
        .unwrap().with_transport_profile(profile);
    let endpoint = quic::Endpoint::new(cfg).unwrap();
    let url = format!("moqt://127.0.0.1:{port}").parse().unwrap();
    let (raw, _, transport) = endpoint.client.connect(&url, None).await.unwrap();
    let config = SessionConfig { max_request_id: 4096, data_priority_mapping: DataPriorityMapping::MoqtV2 };
    let (session, mut publisher, _) = Session::connect_with_config(raw, None, transport, config).await.unwrap();
    let ns = TrackNamespace::from_utf8_path("skew-mv-s2a-test");
    let announcement = publisher.publish_namespace_open(ns.clone()).unwrap();
    let mut tasks = tokio::task::JoinSet::new();
    tasks.spawn(async move { let _ = session.run().await; });
    let mut readers = BTreeMap::new();
    for kind in kinds {
        let (writer, reader) = Track::new(ns.clone(), kind.name()).produce();
        readers.insert(kind.name(), (*kind, reader));
        owner.tracks.insert(*kind, writer.subgroups().unwrap());
    }
    for _ in kinds {
        let mut sub = announcement.subscribed().await.unwrap().unwrap();
        let (kind, reader) = readers.remove(sub.info.track_name.to_string_lossy().as_ref()).unwrap();
        sub.accept(&reader).await.unwrap();
        owner.routes.insert(kind);
        let policy = Arc::new(Policy { claims: owner.claims.clone() });
        tasks.spawn(async move { let _ = sub.serve_accepted_live(reader, Some(policy)).await; });
    }
    tasks.spawn(async move { let _keep = (announcement, publisher); std::future::pending::<()>().await });
    (endpoint, tasks)
}

/// A routed local track with no forwarder; the returned reader keeps it open.
fn local_track(owner: &mut Owner<'_>, kind: Kind) -> moq_transport::serve::TrackReader {
    let (writer, reader) = Track::new(TrackNamespace::from_utf8_path("x"), kind.name()).produce();
    owner.tracks.insert(kind, writer.subgroups().unwrap());
    owner.routes.insert(kind);
    reader
}

fn completions(a: &Applied) -> Vec<(u32, Terminal, u32)> {
    a.actions.iter().filter_map(|x| match x {
        Action::Completion(k, t, n) => Some((k.id, *t, *n)),
        _ => None,
    }).collect()
}

/// Wake on writer callbacks until `done` holds; returns every applied batch.
async fn run_until(owner: &mut Owner<'_>, t: &mut u64, mut done: impl FnMut(&Owner<'_>) -> bool) -> Vec<Applied> {
    let mut out = Vec::new();
    for _ in 0..400 {
        if done(owner) { return out; }
        let wake = owner.wake.clone();
        let _ = tokio::time::timeout(Duration::from_millis(20), wake.notified()).await;
        *t += 1;
        if let Some(a) = owner.wake(*t, "writer", None).unwrap() { out.push(a); }
    }
    panic!("condition not reached");
}

async fn buffered_until(owner: &mut Owner<'_>, pred: impl Fn(&Note) -> bool) {
    for _ in 0..400 {
        owner.collect();
        if owner.buffered.iter().any(|cb| pred(&cb.note)) { return; }
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    panic!("callback not observed");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn success_settles_once_with_full_writer_evidence() {
    tokio::time::timeout(Duration::from_secs(10), async {
        let _peer = spawn_peer(47220, None, vec!["pc1"], None);
        let mut side = sidecar("success");
        let mut owner = owner_for(&[part(Kind::Pc1, 0, 10_000)], 20_000, &mut side, Claims::default(), Arc::new(Notify::new()));
        let (_ep, _tasks) = connect(47220, 10_000_000, &mut owner, &[Kind::Pc1]).await;
        let first = owner.wake(0, "test", None).unwrap().unwrap();
        assert_eq!(first.admissions.len(), 1);
        let mut t = 0;
        let rows = run_until(&mut owner, &mut t, |o| o.journal.state().outstanding() == 0).await;
        let done: Vec<_> = rows.iter().flat_map(completions).collect();
        assert_eq!(done, [(361, Terminal::Success, 10_000)]);
        assert!(rows.iter().flat_map(|a| &a.actions).any(|x| matches!(x, Action::Open(_))));
        assert_eq!(owner.anomalies, 0);
    }).await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn no_route_settles_without_exposure() {
    let mut side = sidecar("noroute");
    let mut owner = owner_for(&[part(Kind::Pc2, 0, 5_000)], 20_000, &mut side, Claims::default(), Arc::new(Notify::new()));
    assert_eq!(owner.wake(0, "test", None).unwrap().unwrap().admissions.len(), 1);
    assert_eq!(owner.claims.len(), 0);
    let a = owner.wake(1, "writer", None).unwrap().unwrap();
    assert_eq!(completions(&a), [(362, Terminal::NoRoute, 0)]);
    assert_eq!(owner.journal.state().outstanding(), 0);
    // S3: NoRoute fails the run in this fixed topology, by full key and time.
    let f = faults(&owner);
    assert!(f.len() == 1 && f[0].starts_with("NoRoute for PermitId") && f[0].contains("id: 362"), "{f:?}");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn cancel_during_a_blocked_open_keeps_the_charge_until_the_writer_drops() {
    tokio::time::timeout(Duration::from_secs(10), async {
        // The peer grants no uni stream: the claimed writer blocks in open.
        let _peer = spawn_peer(47222, Some(0), vec!["pc1"], None);
        let mut side = sidecar("cancel-open");
        let mut owner = owner_for(&[part(Kind::Pc1, 0, 10_000)], 20_000, &mut side, Claims::default(), Arc::new(Notify::new()));
        let (_ep, _tasks) = connect(47222, 10_000_000, &mut owner, &[Kind::Pc1]).await;
        let k = owner.wake(0, "test", None).unwrap().unwrap().admissions[0].token;
        buffered_until(&mut owner, |n| *n == Note::Claimed).await;
        owner.request_cancel(k);
        let a = owner.wake(1, "test", None).unwrap().unwrap();
        assert!(a.actions.contains(&Action::StopRequested(k, mv_chooser::Stop::Cancel)));
        assert!(completions(&a).is_empty(), "the request alone must not settle");
        assert_eq!(owner.journal.state().outstanding(), 1);
        assert_eq!(owner.journal.state().balances()[2].objects, 0, "charge held");
        let mut t = 1;
        let rows = run_until(&mut owner, &mut t, |o| o.journal.state().outstanding() == 0).await;
        let done: Vec<_> = rows.iter().flat_map(completions).collect();
        assert_eq!(done, [(361, Terminal::TaskDrop, 0)]);
        assert!(!rows.iter().flat_map(|a| &a.actions).any(|x| matches!(x, Action::Open(_))));
        assert!(owner.faults.is_empty(), "TaskDrop after a local Cancel stop is expected: {:?}", faults(&owner));
    }).await.unwrap();
}

/// Review rv2_s1 "the synthetic writer replies twice": a cancel and a real
/// reset in one batch settle once with the writer's prefix; no stop is sent
/// for the settled key; the waiting optional is admitted afterwards.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn concurrent_cancel_and_real_reset_settle_once_in_either_order() {
    tokio::time::timeout(Duration::from_secs(20), async {
        let peer = spawn_peer(47224, None, vec!["pc1", "pc2"], Some(150));
        let mut side = sidecar("cancel-reset");
        let parts = [part(Kind::Pc1, 0, 40_000), part(Kind::Pc2, 0, 40_000), part(Kind::Pc1, 1, 40_000)];
        let mut owner = owner_for(&parts, 40_000, &mut side, Claims::default(), Arc::new(Notify::new()));
        // A small send window and a frozen peer stop the writer after a prefix.
        let (_ep, _tasks) = connect(47224, 4_000, &mut owner, &[Kind::Pc1, Kind::Pc2]).await;
        peer.send(PeerCmd::Freeze(600)).unwrap();
        tokio::time::sleep(Duration::from_millis(20)).await;
        let k = owner.wake(0, "test", None).unwrap().unwrap().admissions[0].token;
        assert_eq!(k.id, 361, "PR takes the lower layer of the newest frame first");
        // Order A: the writer's own reset is already in its channel when the
        // owner's cancel is applied; both enter one batch.
        buffered_until(&mut owner, |n| matches!(n, Note::Finish(ticket::Status::Reset))).await;
        let prefix = owner.buffered.iter().filter_map(|cb| match cb.note { Note::Accepted(n) => Some(n), _ => None }).max().unwrap();
        assert!(prefix > 0 && prefix < 40_000);
        owner.request_cancel(k);
        let a = owner.wake(40_000, "test", None).unwrap().unwrap();
        assert!(a.actions.contains(&Action::StopRequested(k, mv_chooser::Stop::Cancel)));
        assert_eq!(completions(&a), [(361, Terminal::Reset, prefix)]);
        assert_eq!(a.stops_suppressed, [k]);
        assert!(a.stops_forwarded.iter().all(|(s, _)| *s != k) || a.stops_suppressed.contains(&k));
        // The waiting optional got the permit in the same batch.
        assert_eq!(a.admissions.len(), 1);
        let k2 = a.admissions[0].token;
        // Order B: the cancel is applied first and forwarded; the writer
        // confirms with its prefix. Exactly one terminal either way.
        peer.send(PeerCmd::Freeze(600)).unwrap();
        buffered_until(&mut owner, |n| matches!(n, Note::Accepted(_))).await;
        owner.request_cancel(k2);
        let b = owner.wake(40_001, "test", None).unwrap().unwrap();
        assert!(b.actions.contains(&Action::StopRequested(k2, mv_chooser::Stop::Cancel)));
        let mut t = 40_001;
        let rows = run_until(&mut owner, &mut t, |o| o.settled.contains_key(&k2)).await;
        let done: Vec<_> = std::iter::once(&b).chain(&rows).flat_map(completions)
            .filter(|c| c.0 == k2.id).collect();
        assert_eq!(done.len(), 1, "exactly one terminal: {done:?}");
        assert!(matches!(done[0].1, Terminal::TaskDrop | Terminal::Reset));
        assert!(done[0].2 > 0, "the confirmed prefix is kept");
        assert_eq!(owner.anomalies, 0);
    }).await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn shutdown_keeps_the_charge_until_the_writer_confirms() {
    tokio::time::timeout(Duration::from_secs(10), async {
        let _peer = spawn_peer(47226, Some(0), vec!["pc2"], None);
        let mut side = sidecar("shutdown");
        let mut owner = owner_for(&[part(Kind::Pc2, 0, 8_000), part(Kind::Pc1, 1, 8_000)], 20_000, &mut side,
                                  Claims::default(), Arc::new(Notify::new()));
        let (_ep, _tasks) = connect(47226, 10_000_000, &mut owner, &[Kind::Pc2]).await;
        owner.wake(0, "test", None).unwrap().unwrap();
        buffered_until(&mut owner, |n| *n == Note::Claimed).await;
        owner.early_stop_us = Some(1);
        let a = owner.wake(1, "test", None).unwrap().unwrap();
        assert!(a.actions.iter().any(|x| matches!(x, Action::StopRequested(_, mv_chooser::Stop::Shutdown))));
        assert!(owner.journal.state().closing() && !owner.closed());
        assert_eq!(owner.journal.state().outstanding(), 1);
        let mut t = 1;
        let rows = run_until(&mut owner, &mut t, |o| o.closed()).await;
        let done: Vec<_> = rows.iter().flat_map(completions).collect();
        assert_eq!(done, [(362, Terminal::Shutdown, 0)]);
        assert!(owner.faults.is_empty(), "Shutdown after the requested teardown is expected: {:?}", faults(&owner));
        assert_eq!(owner.horizon_us, 10_000_000, "the configured horizon is not mutated");
        owner.journal.state().drain().unwrap();
    }).await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn teardown_settles_unclaimed_and_dropped_writers_through_their_guards() {
    tokio::time::timeout(Duration::from_secs(10), async {
        let _peer = spawn_peer(47228, Some(0), vec!["pc1"], None);
        let mut side = sidecar("teardown");
        let mut owner = owner_for(&[part(Kind::Pc1, 0, 8_000), part(Kind::Pc2, 0, 8_000)], 20_000, &mut side,
                                  Claims::default(), Arc::new(Notify::new()));
        let (_ep, mut tasks) = connect(47228, 10_000_000, &mut owner, &[Kind::Pc1]).await;
        // pc2 has a route but no serving task: its ticket stays unclaimed.
        let _pc2 = local_track(&mut owner, Kind::Pc2);
        let a = owner.wake(0, "test", None).unwrap().unwrap();
        assert_eq!(a.admissions[0].token.id, 361);
        buffered_until(&mut owner, |n| *n == Note::Claimed).await;
        // The claimed writer blocks in open; dropping the forwarders drops it.
        tasks.abort_all();
        let k1 = a.admissions[0].token;
        let mut t = 0;
        let rows = run_until(&mut owner, &mut t, |o| o.settled.contains_key(&k1)).await;
        let mut done: Vec<_> = rows.iter().flat_map(completions).collect();
        assert_eq!(done, [(361, Terminal::TaskDrop, 0)]);
        assert!(faults(&owner).iter().any(|f| f.contains("TaskDrop without a prior local stop")),
            "a writer dropped without a local stop fails the run: {:?}", faults(&owner));
        assert_eq!(owner.claims.len(), 1, "pc2 was admitted and waits unclaimed");
        // The next admission (pc2) is never claimed; teardown revokes it.
        let revoked = owner.claims.revoke_all(ticket::Revoke::Teardown);
        assert_eq!(revoked.len(), 1);
        let b = owner.wake(t + 1, "test", None).unwrap().unwrap();
        done = completions(&b);
        assert_eq!(done, [(362, Terminal::TaskDrop, 0)]);
    }).await.unwrap();
}

#[test]
fn two_owners_with_identical_keys_settle_only_their_own_permit() {
    let rt = tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap();
    rt.block_on(async {
        let (mut sa, mut sb) = (sidecar("owner-a"), sidecar("owner-b"));
        let parts = [part(Kind::Pc1, 0, 8_000)];
        let mut a = owner_for(&parts, 20_000, &mut sa, Claims::default(), Arc::new(Notify::new()));
        let mut b = owner_for(&parts, 20_000, &mut sb, Claims::default(), Arc::new(Notify::new()));
        let _ra = local_track(&mut a, Kind::Pc1);
        let _rb = local_track(&mut b, Kind::Pc1);
        let ka = a.wake(0, "test", None).unwrap().unwrap().admissions[0].token;
        let kb = b.wake(0, "test", None).unwrap().unwrap().admissions[0].token;
        assert_eq!(ka, kb, "same generation, membership, object and serial");
        // Owner A's writer takes its ticket and drops before Start.
        drop(a.claims.take(Kind::Pc1, 0).unwrap());
        let done = completions(&a.wake(1, "writer", None).unwrap().unwrap());
        assert_eq!(done, [(361, Terminal::TaskDrop, 0)]);
        assert!(b.wake(1, "writer", None).unwrap().is_none(), "nothing reaches owner B");
        assert_eq!(b.journal.state().outstanding(), 1);
        assert_eq!(b.claims.len(), 1);
    });
}

#[test]
fn duplicate_callbacks_keep_the_first_observation_and_never_reach_the_crate() {
    use moq_transport::session::{HandoffStatus, ObjectHandoff};
    let rt = tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap();
    rt.block_on(async {
        let mut side = sidecar("duplicate");
        let mut owner = owner_for(&[part(Kind::Pc1, 0, 100)], 20_000, &mut side, Claims::default(), Arc::new(Notify::new()));
        let _r = local_track(&mut owner, Kind::Pc1);
        owner.wake(0, "test", None).unwrap().unwrap();
        let mut ticket: Box<dyn ObjectHandoff> = Box::new(owner.claims.take(Kind::Pc1, 0).unwrap());
        ticket.opened();
        ticket.opened();
        ticket.first_write();
        ticket.accepted(0);
        ticket.accepted(40);
        ticket.first_write();
        ticket.accepted(60);
        ticket.finish(HandoffStatus::Forwarded);
        let a = owner.wake(1, "writer", None).unwrap().unwrap();
        assert_eq!(completions(&a), [(361, Terminal::Success, 100)]);
        let opens = a.actions.iter().filter(|x| matches!(x, Action::Open(_))).count();
        assert_eq!(opens, 1);
        assert_eq!(owner.anomalies, 2, "duplicate open and zero-byte write are evidence only");
    });
}

#[test]
fn a_lost_writer_callback_keeps_the_owner_open_and_drain_fails_closed() {
    let rt = tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap();
    rt.block_on(async {
        let mut side = sidecar("lost");
        let mut owner = owner_for(&[part(Kind::Pc1, 0, 100)], 20_000, &mut side, Claims::default(), Arc::new(Notify::new()));
        let _r = local_track(&mut owner, Kind::Pc1);
        owner.wake(0, "test", None).unwrap().unwrap();
        // A writer that vanishes without its guard (never possible for a
        // real ticket, which reports on drop) leaves the permit charged.
        std::mem::forget(owner.claims.take(Kind::Pc1, 0).unwrap());
        owner.early_stop_us = Some(5);
        owner.wake(5, "test", None).unwrap().unwrap();
        assert!(owner.journal.state().closing() && !owner.closed());
        assert!(owner.journal.state().drain().is_err());
        assert!(owner.wake(6, "timer", None).unwrap().is_none());
        // S7: what a failed drain persists is the full key of every unsettled permit.
        let keys = owner.outstanding_keys();
        assert_eq!(keys.len(), 1, "{keys:?}");
        assert_eq!(keys[0]["token"]["id"], 361);
        assert_eq!(keys[0]["token"]["serial"], 1);
        let _ = Event::Shutdown;
    });
}

#[test]
fn cancel_of_an_unclaimed_permit_is_a_skip() {
    let rt = tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap();
    rt.block_on(async {
        let mut side = sidecar("skip");
        let mut owner = owner_for(&[part(Kind::Pc1, 0, 100)], 20_000, &mut side, Claims::default(), Arc::new(Notify::new()));
        let _r = local_track(&mut owner, Kind::Pc1);
        let k = owner.wake(0, "test", None).unwrap().unwrap().admissions[0].token;
        owner.request_cancel(k);
        let a = owner.wake(1, "test", None).unwrap().unwrap();
        assert!(a.actions.contains(&Action::StopRequested(k, mv_chooser::Stop::Cancel)));
        assert!(completions(&a).is_empty() && owner.claims.len() == 0, "revoked under the lock, not yet settled");
        let b = owner.wake(2, "writer", None).unwrap().unwrap();
        assert_eq!(completions(&b), [(361, Terminal::Skip, 0)]);
        assert!(owner.faults.is_empty(), "a policy Skip after a local cancel is expected: {:?}", faults(&owner));
    });
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_blocked_open_past_the_delivery_timeout_is_a_timeout() {
    tokio::time::timeout(Duration::from_secs(10), async {
        let _peer = spawn_peer(47230, Some(0), vec!["pc1"], Some(50));
        let mut side = sidecar("open-timeout");
        let mut owner = owner_for(&[part(Kind::Pc1, 0, 10_000)], 20_000, &mut side, Claims::default(), Arc::new(Notify::new()));
        let (_ep, _tasks) = connect(47230, 10_000_000, &mut owner, &[Kind::Pc1]).await;
        owner.wake(0, "test", None).unwrap().unwrap();
        let mut t = 0;
        let rows = run_until(&mut owner, &mut t, |o| o.journal.state().outstanding() == 0).await;
        let done: Vec<_> = rows.iter().flat_map(completions).collect();
        assert_eq!(done, [(361, Terminal::Timeout, 0)]);
        assert!(faults(&owner).iter().any(|f| f.starts_with("Timeout for")), "{:?}", faults(&owner));
    }).await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_connection_lost_during_open_is_an_open_error() {
    tokio::time::timeout(Duration::from_secs(10), async {
        let peer = spawn_peer(47232, Some(0), vec!["pc1"], None);
        let mut side = sidecar("open-error");
        let mut owner = owner_for(&[part(Kind::Pc1, 0, 10_000)], 20_000, &mut side, Claims::default(), Arc::new(Notify::new()));
        let (_ep, _tasks) = connect(47232, 10_000_000, &mut owner, &[Kind::Pc1]).await;
        owner.wake(0, "test", None).unwrap().unwrap();
        buffered_until(&mut owner, |n| *n == Note::Claimed).await;
        peer.send(PeerCmd::Close).unwrap();
        let mut t = 0;
        let rows = run_until(&mut owner, &mut t, |o| o.journal.state().outstanding() == 0).await;
        let done: Vec<_> = rows.iter().flat_map(completions).collect();
        assert_eq!(done, [(361, Terminal::OpenError, 0)]);
        assert!(faults(&owner).iter().any(|f| f.starts_with("OpenError for")), "{:?}", faults(&owner));
    }).await.unwrap();
}

/// How the stand-in relay ends its side before the publisher's horizon.
#[derive(Clone, Copy, PartialEq, Eq)]
enum PeerEnd {
    /// Close the QUIC connection.
    Close,
    /// Unsubscribe every track (drop the subscriptions), keep the connection
    /// for 800 ms, then drop it.
    Unsubscribe,
}

/// A stand-in for the default relay on its own thread: acknowledge the
/// namespace, subscribe parameter-free to the four tracks, drain, then end
/// at `end_at_us` (absolute monotonic µs) as `how` says.
fn spawn_relay_peer(port: u16, end_at_us: u64, how: PeerEnd) {
    let (ready_tx, ready_rx) = std::sync::mpsc::channel();
    std::thread::spawn(move || {
        let rt = tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap();
        rt.block_on(async move {
            let cfg = quic::Config::new(format!("127.0.0.1:{port}").parse().unwrap(), None, fixture_tls()).unwrap();
            let mut server = quic::Endpoint::new(cfg).unwrap().server.unwrap();
            ready_tx.send(()).unwrap();
            let (raw, _, transport) = server.accept().await.unwrap();
            let keep = raw.clone();
            let (session, _, subscriber) = Session::accept(raw, None, transport).await.unwrap();
            let mut subscriber = subscriber.unwrap();
            tokio::spawn(session.run());
            let mut announced = subscriber.published_namespace().await.unwrap();
            announced.ok().unwrap();
            let mut handles = Vec::new();
            for name in ["tick", "pc0", "pc1", "pc2"] {
                let (w, r) = Track::new(announced.info.namespace.clone(), name).produce();
                handles.push(subscriber.subscribe_open(w).await.unwrap());
                tokio::spawn(async move {
                    let TrackReaderMode::Subgroups(mut groups) = r.mode().await.unwrap() else { return };
                    while let Ok(Some(mut group)) = groups.next().await {
                        tokio::spawn(async move {
                            while let Ok(Some(mut o)) = group.next().await { let _ = o.read_all().await; }
                        });
                    }
                });
            }
            super::super::until(end_at_us).await;
            if how == PeerEnd::Unsubscribe {
                drop(handles);
                tokio::time::sleep(Duration::from_millis(800)).await;
                return;
            }
            keep.close(1, "peer closed before the horizon");
            tokio::time::sleep(Duration::from_millis(300)).await;
            drop((handles, announced));
        });
    });
    ready_rx.recv().unwrap();
}

/// Profiles generated by `scripts/mv_2a/make_profiles.py` for this round.
const FIX_PROFILE_DIR: &str = "/home/yjlee/바탕화면/Skew/analysis_workspace/20261212_mv_bed/cutb/s2a_fix/profile";

fn fix_profile_value() -> serde_json::Value {
    let source = Path::new(FIX_PROFILE_DIR).join(format!("verification_profile_PR {}.json", super::LABEL));
    serde_json::from_slice(&std::fs::read(source).unwrap()).unwrap()
}

/// The launcher's role in a test: the canonical PR profile with a test
/// horizon, written create-only, and the digest of the bytes written.
fn test_profile(dir: &Path, horizon_us: u64) -> (std::path::PathBuf, String) {
    let mut profile = fix_profile_value();
    profile["horizon_us"] = serde_json::json!(horizon_us);
    let bytes = serde_json::to_vec(&profile).unwrap();
    let path = dir.join("profile.json");
    std::fs::File::create_new(&path).unwrap();
    std::fs::write(&path, &bytes).unwrap();
    (path, sha256(&bytes))
}

fn bed_plan_file(dir: &Path, run_id: &str, seed: u64) -> std::path::PathBuf {
    let plan = dir.join("plan.json");
    std::fs::write(&plan, serde_json::json!({"run_id":run_id,"frames":120,"fps":30,"tick_hz":90,
        "bytes":{"pc0":11000,"pc1":30000,"pc2":50000,"tick":210},"seed":seed,"drain_us":1500000})
        .to_string()).unwrap();
    plan
}

/// Test-only timing injection (S2 reproductions): pause the owner thread
/// once, inside a timer-triggered wake whose time falls in the range.
static OWNER_PAUSE: std::sync::Mutex<Option<(String, std::ops::Range<u64>, u64, bool)>> = std::sync::Mutex::new(None);

pub(super) fn owner_pause_hook(run_id: &str, trigger: &str, rel_us: u64) {
    let pause = {
        let mut guard = OWNER_PAUSE.lock().unwrap();
        match guard.as_mut() {
            Some((id, range, ms, fired)) if !*fired && id == run_id && trigger == "timer" && range.contains(&rel_us) => {
                *fired = true;
                Some(*ms)
            }
            _ => None,
        }
    };
    if let Some(ms) = pause {
        eprintln!("test owner pause {} ms at rel {rel_us}", ms);
        std::thread::sleep(Duration::from_millis(ms));
    }
}

struct E2e {
    result: anyhow::Result<()>,
    rows: Vec<serde_json::Value>,
    dir: std::path::PathBuf,
    t0: u64,
    horizon_abs: u64,
}

async fn run_e2e(run_id: &str, port: u16, horizon_us: u64, end_rel_us: u64, how: PeerEnd,
                 pause: Option<(std::ops::Range<u64>, u64)>) -> E2e {
    let dir = sidecar_dir(&format!("e2e-{run_id}"));
    let (profile_path, digest) = test_profile(&dir, horizon_us);
    let plan = bed_plan_file(&dir, run_id, 20261212);
    *OWNER_PAUSE.lock().unwrap() = pause.map(|(range, ms)| (run_id.to_owned(), range, ms, false));
    let t0 = now_us() + 1_500_000;
    spawn_relay_peer(port, t0 + end_rel_us, how);
    let common = super::super::Common::try_parse_from([
        "mv_pub", "--relay-url", &format!("https://127.0.0.1:{port}"), "--namespace", &format!("skew-mv-{run_id}"),
        "--run-dir", dir.to_str().unwrap(), "--run-id", run_id, "--plan", plan.to_str().unwrap(),
        "--t0-us", &t0.to_string(), "--bind", &format!("127.0.0.1:{}", port + 1),
    ]).unwrap();
    let result = super::publish_s2a(common, profile_path, digest).await;
    *OWNER_PAUSE.lock().unwrap() = None;
    let events = std::fs::read_to_string(super::Files::new(&dir).events).unwrap();
    let rows = events.lines().map(|l| serde_json::from_str(l).unwrap()).collect();
    E2e { result, rows, dir, t0, horizon_abs: t0 + horizon_us }
}

fn footer(e: &E2e) -> &serde_json::Value {
    e.rows.iter().rfind(|r| r["rec"] == "s2a_done").expect("footer")
}

/// R7 / CR1 end to end: a connection lost before the horizon is recorded as
/// the first fatal failure, kept through shutdown, and every permit still
/// settles through the one bounded cleanup with the decision log completed.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_connection_lost_before_the_horizon_is_kept_as_the_first_failure_end_to_end() {
    tokio::time::timeout(Duration::from_secs(20), async {
        let e = run_e2e("e2e", 47244, 2_000_000, 500_000, PeerEnd::Close, None).await;
        assert!(e.result.is_err(), "a lost connection must fail the run");
        let done = footer(&e);
        assert_eq!(done["status"], "error");
        let first_at = done["first_failure_at"]["t_us"].as_u64().unwrap();
        assert!(first_at >= e.t0 + 500_000 && first_at < e.horizon_abs, "first failure {first_at} before the horizon");
        let session = e.rows.iter().find(|r| r["rec"] == "s2a_task_end" && r["task"] == "session").expect("session joined");
        assert_eq!(session["class"], "fault");
        assert!(session["end_us"].as_u64().unwrap() < e.horizon_abs, "in-task stamp before the horizon");
        assert_eq!(done["summary"]["outstanding"], 0, "every permit settled");
        assert_eq!(done["summary"]["replay_exact"], true);
        assert!(e.rows.iter().any(|r| r["rec"] == "s2a_early_stop"), "the fault requested the early stop");
        let bound = e.rows.iter().find(|r| r["rec"] == "s2a_bound").unwrap();
        assert_eq!(bound["horizon_us"], 2_000_000, "configured horizon recorded unchanged");
        assert!(super::Files::new(&e.dir).decisions.exists());
        // Every task, the session included, was joined before the footer.
        let ends: Vec<_> = e.rows.iter().filter(|r| r["rec"] == "s2a_task_end").collect();
        assert_eq!(ends.len(), 5, "four serve tasks and the session");
    }).await.unwrap();
}

/// Review rv_s2a Critical 1 (`rv_lag`): the session ends ~180 ms before the
/// horizon while the owner is paused past the horizon (test-only timing
/// injection). The in-task stamp keeps it as a fault; the footer names it.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn rv_lag_a_session_end_before_the_horizon_survives_a_late_owner() {
    tokio::time::timeout(Duration::from_secs(20), async {
        let e = run_e2e("rvlag", 47246, 400_000, 220_000, PeerEnd::Close, Some((100_000..170_000, 400))).await;
        eprintln!("rv_lag outcome {:?} dir {:?}", e.result, e.dir);
        assert!(e.result.is_err(), "a prior network exit must fail the run");
        let done = footer(&e);
        assert_eq!(done["status"], "error");
        let session = e.rows.iter().find(|r| r["rec"] == "s2a_task_end" && r["task"] == "session").expect("session joined");
        let end = session["end_us"].as_u64().unwrap();
        assert_eq!(session["how"], "own");
        assert_eq!(session["class"], "fault");
        assert!(end < e.horizon_abs, "session ended {} µs before the horizon", e.horizon_abs - end);
        let row = e.rows.iter().find(|r| r["rec"] == "s2a_failure" && r["kind"] == "task"
            && r["what"].as_str().unwrap().starts_with("session ended")).expect("session fault row");
        assert_eq!(row["before_horizon"], true);
        assert!(done["first_failure_at"]["t_us"].as_u64().unwrap() <= end, "the earliest fault is named");
    }).await.unwrap();
}

/// Review rv_s2a Critical 1 (`rv_unsubscribe`): the peer unsubscribes all
/// four tracks before the horizon; the serve tasks end by themselves
/// (Cancel) while the owner is paused. They are faults, not `after_close`.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn rv_unsubscribe_route_ends_before_the_horizon_fail_the_run() {
    tokio::time::timeout(Duration::from_secs(20), async {
        let e = run_e2e("rvunsub", 47248, 400_000, 220_000, PeerEnd::Unsubscribe, Some((100_000..170_000, 400))).await;
        eprintln!("rv_unsubscribe outcome {:?} dir {:?}", e.result, e.dir);
        assert!(e.result.is_err(), "a prior route exit must fail the run");
        let done = footer(&e);
        assert_eq!(done["status"], "error");
        let serve: Vec<_> = e.rows.iter().filter(|r| r["rec"] == "s2a_task_end"
            && r["task"].as_str().unwrap().starts_with("serve ") && r["how"] == "own").collect();
        assert!(!serve.is_empty(), "serve tasks ended by themselves");
        for r in &serve {
            assert_eq!(r["class"], "fault", "{r}");
            assert!(r["end_us"].as_u64().unwrap() < e.horizon_abs);
        }
        assert!(done["first_failure_at"]["t_us"].as_u64().unwrap() < e.horizon_abs);
    }).await.unwrap();
}

/// Review checked.rs: a post-open Error after 40 B concurrent with a cancel
/// settles once as LocalFailure(40) with one full credit return, the stop
/// suppressed; and LocalFailure fails the run by full key (S3).
#[tokio::test]
async fn local_failure_after_a_partial_prefix_with_a_concurrent_cancel() {
    use moq_transport::session::{HandoffStatus, ObjectHandoff};
    let mut s = sidecar("rv-prefix");
    let mut o = owner_for(&[part(Kind::Pc1, 0, 100)], 100, &mut s, Claims::default(), Arc::new(Notify::new()));
    let _r = local_track(&mut o, Kind::Pc1);
    let k = o.wake(0, "grant", None).unwrap().unwrap().admissions[0].token;
    let mut t = Box::new(o.claims.take(Kind::Pc1, 0).unwrap());
    t.opened(); t.first_write(); t.accepted(40);
    o.wake(1, "partial", None).unwrap();
    assert_eq!(o.journal.state().balances()[2].bytes, 0);
    o.request_cancel(k);
    t.finish(HandoffStatus::Error);
    let a = o.wake(2, "cancel_error", None).unwrap().unwrap();
    assert_eq!(completions(&a), [(361, Terminal::LocalFailure, 40)]);
    assert_eq!(a.stops_suppressed, [k]);
    assert_eq!(a.actions.iter().filter(|x| matches!(x, Action::CreditReturn(key, _, 100) if key == &k)).count(), 1);
    assert_eq!(o.journal.state().balances()[2].bytes, 100);
    assert_eq!(o.journal.state().outstanding(), 0);
    let f = faults(&o);
    assert!(f.len() == 1 && f[0].starts_with("LocalFailure for") && f[0].contains("id: 361"), "{f:?}");
}

/// Review checked.rs: a track whose reader is gone before exposure gives
/// LocalFailure, which is now a fault of the run (it was silent before).
#[tokio::test]
async fn local_failure_when_the_track_reader_is_gone_fails_the_run() {
    let mut s = sidecar("rv-gone");
    let mut o = owner_for(&[part(Kind::Pc1, 0, 100)], 100, &mut s, Claims::default(), Arc::new(Notify::new()));
    drop(local_track(&mut o, Kind::Pc1));
    o.wake(0, "grant", None).unwrap();
    assert_eq!(o.journal.state().outstanding(), 1);
    let a = o.wake(2, "gone", None).unwrap().unwrap();
    assert_eq!(completions(&a), [(361, Terminal::LocalFailure, 0)]);
    assert_eq!(o.journal.state().outstanding(), 0);
    assert!(faults(&o).iter().any(|f| f.starts_with("LocalFailure for")), "{:?}", faults(&o));
}

/// Review checked.rs `rv_content_failure_bails`, inverted (S7): the whole
/// returned batch gets guards before any exposure, so after a failed
/// content check every committed permit has a writer record and settles
/// through the cleanup (none outstanding after the stop).
#[tokio::test]
async fn a_content_failure_after_commitment_settles_every_permit_of_the_batch() {
    let mut s = sidecar("rv-content");
    let mut o = owner_for(&[part(Kind::Pc1, 0, 100), part(Kind::Pc0, 0, 100)], 100, &mut s, Claims::default(),
                          Arc::new(Notify::new()));
    let _r = local_track(&mut o, Kind::Pc0);
    Arc::get_mut(&mut o.content).unwrap().seed += 1;
    let error = o.wake(0, "grant", None).unwrap_err();
    assert!(format!("{error}").contains("content check failed"), "{error}");
    assert_eq!(o.journal.state().outstanding(), 2);
    assert_eq!(o.writers.len(), 2, "both admissions of the batch have guards");
    assert!(o.orphans.is_empty());
    // The driver's cleanup: an early stop, then collect every return.
    o.early_stop_us = Some(1);
    let a = o.wake(1, "cleanup", None).unwrap().unwrap();
    let mut done = completions(&a);
    done.sort_by_key(|c| c.0);
    assert_eq!(done, [(360, Terminal::LocalFailure, 0), (361, Terminal::TaskDrop, 0)]);
    assert!(o.closed(), "closed with zero outstanding");
    let f = faults(&o);
    assert!(f.iter().any(|x| x.starts_with("LocalFailure for") && x.contains("id: 360")), "{f:?}");
    assert!(!f.iter().any(|x| x.contains("id: 361")), "the cleanup retirement is not a second fault: {f:?}");
}

/// Review checked.rs `rv_history_after_settlement`, inverted (S8): the
/// unsettled writer charge and the track store's retained history are
/// accounted separately; the history equals what a late reader can read.
#[tokio::test]
async fn retained_history_is_accounted_separately_from_unsettled_charges() {
    use moq_transport::session::{HandoffStatus, ObjectHandoff};
    let mut s = sidecar("rv-history");
    let parts: Vec<_> = (0..6).map(|i| part(Kind::Pc2, i, 50_000)).collect();
    let mut o = owner_for(&parts, 60_000, &mut s, Claims::default(), Arc::new(Notify::new()));
    let r = local_track(&mut o, Kind::Pc2);
    let TrackReaderMode::Subgroups(mut g) = r.mode().await.unwrap() else { panic!() };
    let mut replay = g.clone();
    for i in 0..6u32 {
        let t = u64::from(i) * 34_000;
        o.wake(t, "grant", None).unwrap();
        let mut group = g.next().await.unwrap().unwrap();
        let mut obj = group.next().await.unwrap().unwrap();
        let body = obj.read_all().await.unwrap();
        let mut ticket = Box::new(o.claims.take(Kind::Pc2, u64::from(i)).unwrap());
        ticket.opened(); ticket.first_write(); ticket.accepted(body.len()); ticket.finish(HandoffStatus::Forwarded);
        o.wake(t + 1, "done", None).unwrap();
    }
    let mut readable = 0u64;
    for _ in 0..6 {
        let mut group = replay.next().await.unwrap().unwrap();
        readable += group.next().await.unwrap().unwrap().read_all().await.unwrap().len() as u64;
    }
    assert_eq!(readable, 300_000);
    assert_eq!(o.history_bytes, readable, "track history is counted");
    assert_eq!(o.high_unsettled_bytes, 50_000, "unsettled charges are counted apart");
    assert_eq!(o.unsettled_bytes(), 0);
}

/// Review checked.rs `rv_skipped_notes_keep_flip` (kept as a regression):
/// a note-only wake before the prediction flip is skipped, the flip still
/// applies at its boundary.
#[tokio::test]
async fn skipped_note_only_wakes_keep_the_prediction_flip() {
    use moq_transport::session::ObjectHandoff;
    let mut s = sidecar("rv-notes");
    let mut o = owner_for(&[part(Kind::Pc1, 0, 1000), part(Kind::Pc0, 0, 100)], 2000, &mut s, Claims::default(),
                          Arc::new(Notify::new()));
    let _r = local_track(&mut o, Kind::Pc0);
    o.rates.push_back((1, Rates { sample_us: 1, p0: Rate::integer(2000), fast: Rate::integer(0) }));
    o.reports.push_back((1, mv_chooser::Snapshot { epoch: 7, seq: 1, sample_us: 1, complete_us: 1,
        lanes: (0..3).map(|slot| mv_chooser::Lane { slot, rate8: 16000, z: 150 }).collect() }));
    o.wake(1, "rates", None).unwrap();
    let mut t = o.claims.take(Kind::Pc0, 0).unwrap();
    t.opened();
    o.wake(2, "opened", None).unwrap();
    assert_eq!(o.next_target(), Some(25001));
    t.opened();
    assert!(o.wake(25000, "note", None).unwrap().is_none());
    assert_eq!(o.next_target(), Some(25001));
    t.opened();
    assert!(o.wake(25001, "writer", None).unwrap().is_some());
    assert_eq!(o.next_target(), Some(250001));
}

/// Review checked.rs `rv_claim_race` (kept): claim and revoke race under the
/// lock; exactly one terminal per key in 100 trials.
#[tokio::test]
async fn claim_and_revoke_race_gives_exactly_one_terminal() {
    use std::sync::Barrier;
    let claims = Claims::default();
    let mut counts = [0, 0];
    for serial in 1..=100 {
        let k = mv_chooser::PermitId { generation: 1, membership: 7, serial, id: 361 };
        let (t, mut ret) = ticket::pair(k, Kind::Pc1, 0, 100, Arc::new(Notify::new()));
        assert!(claims.insert(t).is_ok());
        let barrier = Arc::new(Barrier::new(2));
        let (b, c) = (barrier.clone(), claims.clone());
        let th = std::thread::spawn(move || {
            b.wait();
            if serial % 2 == 0 { std::thread::sleep(Duration::from_micros(100)); }
            c.take(Kind::Pc1, 0)
        });
        barrier.wait();
        let revoked = claims.revoke(Kind::Pc1, 0, ticket::Revoke::Skip);
        let taken = th.join().unwrap();
        assert_ne!(taken.is_some(), revoked);
        counts[revoked as usize] += 1;
        drop(taken);
        let cb = ret.rx.try_recv().unwrap();
        assert_eq!(cb.token, k);
        assert!(matches!(cb.note, Note::Revoked(_) | Note::Dropped { .. }));
        assert!(ret.rx.try_recv().is_err());
    }
    eprintln!("claim/revoke wins {counts:?}, one terminal each");
}

/// S1: with writer callbacks arriving concurrently from another thread,
/// every callback a batch consumes is stamped at or before that batch's
/// time; later arrivals wait for the next batch.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn every_consumed_callback_precedes_its_batch_time() {
    use moq_transport::session::{HandoffStatus, ObjectHandoff};
    let dir = sidecar_dir("batch-time");
    let mut side = Sidecar::new("test", &dir.join("events.jsonl"), &dir.join("inputs.jsonl")).unwrap();
    let parts: Vec<_> = (0..6).map(|i| part(Kind::Pc2, i, 20_000)).collect();
    let mut o = owner_for(&parts, 20_000, &mut side, Claims::default(), Arc::new(Notify::new()));
    o.t0_us = now_us();
    let _r = local_track(&mut o, Kind::Pc2);
    let claims = o.claims.clone();
    let writer = std::thread::spawn(move || {
        for i in 0..6u64 {
            let ticket = loop {
                if let Some(t) = claims.take(Kind::Pc2, i) { break t }
                std::thread::sleep(Duration::from_micros(50));
            };
            let mut t = Box::new(ticket);
            t.opened();
            t.first_write();
            for _ in 0..4 { t.accepted(5_000); }
            t.finish(HandoffStatus::Forwarded);
        }
    });
    let start = now_us();
    while o.settled.len() < 6 && now_us() < start + 3_000_000 {
        o.wake_now("writer", None, None).unwrap();
        std::thread::sleep(Duration::from_micros(30));
    }
    writer.join().unwrap();
    assert!(o.faults.is_empty(), "{:?}", faults(&o));
    assert_eq!(o.settled.len(), 6);
    o.sidecar.flush().unwrap();
    let rows: Vec<serde_json::Value> = std::fs::read_to_string(dir.join("events.jsonl")).unwrap().lines()
        .map(|l| serde_json::from_str(l).unwrap()).collect();
    let batch_abs: BTreeMap<u64, u64> = rows.iter().filter(|r| r["rec"] == "s2a_wake")
        .map(|r| (r["batch"].as_u64().unwrap(), r["batch_abs_us"].as_u64().unwrap())).collect();
    let consumed: Vec<_> = rows.iter().filter(|r| r["rec"] == "s2a_callback" && r["batch"].is_u64()).collect();
    assert!(consumed.len() >= 6 * 7);
    for r in consumed {
        assert!(r["t_us"].as_u64().unwrap() <= batch_abs[&r["batch"].as_u64().unwrap()], "{r}");
    }
}

/// S7: every cap is preflighted against what the plan and pools can demand.
#[test]
fn caps_below_the_plan_and_pool_demand_are_refused_at_preflight() {
    let mut v: super::profile::Verification = serde_json::from_value(fix_profile_value()).unwrap();
    v.check_literals().unwrap();
    let plan: Plan = serde_json::from_slice(&std::fs::read(&v.plan_path).unwrap()).unwrap();
    let bytes: u64 = plan.objects.iter().map(|o| u64::from(o.part.w)).sum();
    let live = super::profile::live_key_bound(&plan);
    assert_eq!((bytes, live), (10_976_007, 66));
    v.check_caps(bytes, live).unwrap();
    for (field, value, what) in [("unsettled_writers", 1u64, "unsettled_writers"), ("unsettled_writer_bytes", 10, "unsettled_writer_bytes"),
                                 ("audit_bytes", 1, "audit_bytes"), ("queue_keys", 65, "queue_keys"),
                                 ("track_history_bytes", 10_976_006, "track_history_bytes")] {
        let mut x = fix_profile_value();
        x["caps"][field] = serde_json::json!(value);
        let w: super::profile::Verification = serde_json::from_value(x).unwrap();
        let error = w.check_caps(bytes, live).unwrap_err().to_string();
        assert!(error.contains(what), "{field}: {error}");
    }
}

/// S5: the publisher compares the raw profile bytes with the launcher's
/// expected digest before anything else; duplicate or incomplete slots,
/// unordered sequence numbers and a different filler seed are refused.
#[test]
fn profile_inputs_are_bound_and_validated_before_connecting() {
    let dir = sidecar_dir("bind");
    let (path, digest) = test_profile(&dir, 4_600_000);
    let wrong = "0".repeat(64);
    let error = super::profile::bind(&path, &wrong, "t", 1).err().unwrap().to_string();
    assert!(error.contains("differ from the launcher's expected digest"), "{error}");
    assert!(super::profile::hex_ok(&digest));
    // badlane: slots 0,0,2 in the first report.
    let mut x = fix_profile_value();
    x["script"]["reports"][0]["snapshot"]["lanes"][1]["slot"] = serde_json::json!(0);
    x["script"]["reports"][0]["snapshot"]["lanes"][1]["z"] = serde_json::json!(125);
    let v: super::profile::Verification = serde_json::from_value(x).unwrap();
    let error = v.check_literals().unwrap_err().to_string();
    assert!(error.contains("out of range or duplicated"), "{error}");
    // Report sequence must strictly increase.
    let mut x = fix_profile_value();
    x["script"]["reports"][1]["snapshot"]["seq"] = serde_json::json!(1);
    let v: super::profile::Verification = serde_json::from_value(x).unwrap();
    assert!(v.check_literals().unwrap_err().to_string().contains("sequence must strictly increase"));
    // Duplicate members.
    let mut x = fix_profile_value();
    x["lanes"][1]["member"] = x["lanes"][0]["member"].clone();
    let v: super::profile::Verification = serde_json::from_value(x).unwrap();
    assert!(v.check_literals().unwrap_err().to_string().contains("duplicate member"));
    // Seed: the bed plan must carry the bound profile's seed.
    let v: super::profile::Verification = serde_json::from_value(fix_profile_value()).unwrap();
    let plan: Plan = serde_json::from_slice(&std::fs::read(&v.plan_path).unwrap()).unwrap();
    let bed: super::super::plan::Plan = serde_json::from_str(&std::fs::read_to_string(bed_plan_file(&dir, "t", 20261213)).unwrap()).unwrap();
    let error = Content::new(&plan, &bed, "t", T0, v.seed).err().unwrap().to_string();
    assert!(error.contains("differs from the bound profile seed"), "{error}");
}

/// S5: any installation rejection of a scripted input is a fault of the run.
#[test]
fn an_installation_rejection_is_a_fault() {
    let rt = tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap();
    rt.block_on(async {
        let mut side = sidecar("reject");
        let mut owner = owner_for(&[part(Kind::Pc1, 0, 100)], 20_000, &mut side, Claims::default(), Arc::new(Notify::new()));
        let _r = local_track(&mut owner, Kind::Pc1);
        // Wrong membership epoch: the crate rejects the report at installation.
        owner.reports.push_back((0, mv_chooser::Snapshot { epoch: 8, seq: 1, sample_us: 0, complete_us: 0,
            lanes: (0..3).map(|slot| mv_chooser::Lane { slot, rate8: 16_000, z: 150 }).collect() }));
        let a = owner.wake(0, "report", None).unwrap().unwrap();
        assert!(a.actions.iter().any(|x| matches!(x, Action::RejectReport(1, _))));
        assert!(faults(&owner).iter().any(|f| f.starts_with("scripted report 1 rejected at installation")),
            "{:?}", faults(&owner));
    });
}

/// S7/S8 through the real driver: the audit budget runs short mid-run. The
/// owner error is a fault that requests the early stop; every permit still
/// settles through the bounded cleanup, and the final rows use the reserve.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_owner_error_mid_run_stops_early_and_settles_every_permit() {
    use super::profile::{AUDIT_BATCH_RESERVE, AUDIT_FINAL_RESERVE};
    tokio::time::timeout(Duration::from_secs(30), async {
        let dir = sidecar_dir("e2e-audit");
        let cap = AUDIT_BATCH_RESERVE + AUDIT_FINAL_RESERVE + 1_500_000;
        let mut profile = fix_profile_value();
        profile["horizon_us"] = serde_json::json!(2_000_000);
        profile["caps"]["audit_bytes"] = serde_json::json!(cap);
        let bytes = serde_json::to_vec(&profile).unwrap();
        let profile_path = dir.join("profile.json");
        std::fs::write(&profile_path, &bytes).unwrap();
        let plan = bed_plan_file(&dir, "e2eaudit", 20261212);
        let t0 = now_us() + 1_500_000;
        spawn_relay_peer(47242, t0 + 10_000_000, PeerEnd::Close);
        let common = super::super::Common::try_parse_from([
            "mv_pub", "--relay-url", "https://127.0.0.1:47242", "--namespace", "skew-mv-e2eaudit",
            "--run-dir", dir.to_str().unwrap(), "--run-id", "e2eaudit", "--plan", plan.to_str().unwrap(),
            "--t0-us", &t0.to_string(), "--bind", "127.0.0.1:47243",
        ]).unwrap();
        let result = super::publish_s2a(common, profile_path, sha256(&bytes)).await;
        let events = std::fs::read_to_string(super::Files::new(&dir).events).unwrap();
        let rows: Vec<serde_json::Value> = events.lines().map(|l| serde_json::from_str(l).unwrap()).collect();
        eprintln!("owner-error outcome {result:?} dir {dir:?}");
        assert!(result.is_err(), "an owner error fails the run");
        let done = rows.iter().rfind(|r| r["rec"] == "s2a_done").unwrap();
        assert_eq!(done["status"], "error");
        assert_eq!(done["first_failure_at"]["kind"], "owner");
        assert!(done["first_failure"].as_str().unwrap().contains("audit storage"), "{}", done["first_failure"]);
        let stop = rows.iter().find(|r| r["rec"] == "s2a_early_stop").expect("early stop requested");
        assert!(stop["at_rel_us"].as_u64().unwrap() < 2_000_000, "the stop precedes the configured horizon");
        assert!(rows.iter().any(|r| r["rec"] == "s2a_shutdown" && r["reason"] == "early_stop"));
        assert!(!rows.iter().any(|r| r["rec"] == "s2a_teardown"), "settled within the confirmation bound");
        assert_eq!(done["summary"]["outstanding"], 0, "every permit settled");
        assert_eq!(done["summary"]["replay_exact"], true);
        assert!(super::Files::new(&dir).decisions.exists());
        assert!(done["audit_bytes"].as_u64().unwrap() <= cap, "the final rows stayed within the cap");
        assert_eq!(rows.iter().filter(|r| r["rec"] == "s2a_task_end").count(), 5);
    }).await.unwrap();
}
