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
        broker:None,journal, content: Arc::new(Content { by_id, seed: 17 }), claims, wake, writers: BTreeMap::new(),
        settled: BTreeMap::new(), tracks: BTreeMap::new(), routes: BTreeSet::new(), sidecar,
        caps: super::profile::Caps { queue_keys: 64, unsettled_writers: 16, unsettled_writer_bytes: 1 << 30,
            track_history_bytes: 1 << 30, audit_bytes: 1 << 30, drain_us: 1_000_000 },
        rates: VecDeque::new(), reports: VecDeque::new(), horizon_us: 10_000_000, early_stop_us: None,
        shutdown_sent: false, cancels: BTreeSet::new(), queue: BTreeMap::new(), buffered: Vec::new(),
        last_batch_us: None, high_queue: 0, high_writers: 0, high_unsettled_bytes: 0, history_bytes: 0,
        anomalies: 0, batches: 0, poll: 0, watermarks: Vec::new(), faults: Vec::new(), orphans: Vec::new(), t0_us: T0,
        carry: None, outstanding_persisted: false,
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

struct Peer(mpsc::UnboundedSender<PeerCmd>, Option<std::thread::JoinHandle<()>>);
impl Peer {
    fn send(&self, cmd: PeerCmd) -> Result<(), mpsc::error::SendError<PeerCmd>> { self.0.send(cmd) }
}
impl Drop for Peer {
    fn drop(&mut self) {
        let _ = self.send(PeerCmd::Close);
        if let Some(thread) = self.1.take() { thread.join().unwrap(); }
    }
}

/// A subscriber peer on its own thread and runtime. It subscribes to the
/// named tracks (optionally with a delivery timeout) and drains everything.
fn spawn_peer(port: u16, uni: Option<u32>, tracks: Vec<&'static str>, timeout_ms: Option<u64>)
    -> Peer {
    let (tx, mut rx) = mpsc::unbounded_channel();
    let (ready_tx, ready_rx) = std::sync::mpsc::channel();
    let thread = std::thread::spawn(move || {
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
            let mut readers = tokio::task::JoinSet::new();
            let mut handles = Vec::new();
            for name in tracks {
                let (w, r) = Track::new(ns.clone(), name).produce();
                let mut params = KeyValuePairs::default();
                if let Some(ms) = timeout_ms { params.set_delivery_timeout(ms); }
                handles.push(subscriber.subscribe_open_with_params(w, params).await.unwrap());
                readers.spawn(async move {
                    let mut groups = match r.mode().await {
                        Ok(TrackReaderMode::Subgroups(g)) => g,
                        Err(moq_transport::serve::ServeError::Done) => return,
                        _ => return,
                    };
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
            readers.abort_all();
            while let Some(r) = readers.join_next().await {
                if let Err(e) = r { assert!(e.is_cancelled(), "{e}"); }
            }
        });
    });
    ready_rx.recv().unwrap();
    Peer(tx, Some(thread))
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
const FIX_PROFILE_DIR: &str = "/home/yjlee/바탕화면/Skew/analysis_workspace/20261212_mv_bed/cutb/s2a_fix2/profile";

/// The launched topology's members (L2).
fn members() -> Vec<String> {
    ["sink_0", "sink_1", "sink_2"].map(str::to_owned).to_vec()
}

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
    let result = super::publish_s2a(common, profile_path, digest, members()).await;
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
    // Progress is coalesced per key within a batch (T6); the rows still
    // account for every consumed callback.
    let callbacks: u64 = consumed.iter().map(|r| r["coalesced"].as_u64().unwrap()).sum();
    assert!(callbacks >= 6 * 7, "{callbacks}");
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
    let error = super::profile::bind(&path, &wrong, "t", 1, &members()).err().unwrap().to_string();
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
        let result = super::publish_s2a(common, profile_path, sha256(&bytes), members()).await;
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
        assert!(done["audit_bytes_before_footer"].as_u64().unwrap() <= cap, "the final rows stayed within the cap");
        assert_eq!(rows.iter().filter(|r| r["rec"] == "s2a_task_end").count(), 5);
    }).await.unwrap();
}

// ---------------------------------------------------------------------------
// Second review (rv2_s2a) reproductions, ported as permanent tests. Each one
// reproduced its defect at f5df6d3 (see the fix report's before log) and must
// fail closed here. localhost, unshaped — wiring check, not a result.

/// M1 / T4 (`rv2_join_causality`): an own end after the local stop is not
/// the stop-observed branch; it is never excused, whatever its result.
#[tokio::test]
async fn rv2_an_own_end_after_the_stop_is_never_excused() {
    use super::{Ended, Failures, TaskEnd, Tasks};
    let mut tasks = Tasks::new();
    let mut f = Failures::new();
    tasks.stop_servers();
    tasks.stop_network();
    tasks.spawn_in(false, "serve pc2".into(), async {
        TaskEnd { name: "serve pc2".into(), end_us: now_us(), how: Ended::Own { normal: true, result: "Err(Serve(Cancel))".into() } }
    });
    tasks.spawn_in(true, "session".into(), async {
        TaskEnd { name: "session".into(), end_us: now_us(), how: Ended::Own { normal: true, result: "Ok(())".into() } }
    });
    let a = tasks.servers.join_next_with_id().await.unwrap();
    let b = tasks.network.join_next_with_id().await.unwrap();
    for joined in [a, b] {
        let row = tasks.classify(joined, &mut f);
        eprintln!("rv2 own end after stop {row}");
        assert_eq!(row["how"], "own");
        assert_eq!(row["class"], "fault");
    }
    assert!(f.any() && f.count == 2);
}

/// M1 / T4 (`rv2_ready_cancel_and_stop`): a peer cancellation queued before
/// the local stop and polled after it is reported as the task's own end and
/// fails the run; it is not excused as a response to the stop.
#[tokio::test]
async fn rv2_a_queued_peer_cancel_before_the_stop_is_a_fault() {
    use super::{Ended, Failures, TaskEnd, Tasks};
    let mut tasks = Tasks::new();
    let mut f = Failures::new();
    let mut stop = tasks.serve_stop.subscribe();
    let (tx, rx) = tokio::sync::oneshot::channel();
    tasks.spawn_in(false, "serve pc1".into(), async move {
        let run = async { rx.await.unwrap() };
        tokio::select! {
            biased;
            result = run => {
                let end_us = now_us();
                let normal = matches!(result, Ok(()) | Err(super::SessionError::Serve(super::ServeError::Cancel | super::ServeError::Done)));
                TaskEnd { name: "serve pc1".into(), end_us, how: Ended::Own { normal, result: format!("{result:?}") } }
            },
            _ = stop.wait_for(|s| *s) => TaskEnd { name: "serve pc1".into(), end_us: now_us(), how: Ended::Stopped },
        }
    });
    let peer = now_us();
    tx.send(Err::<(), _>(super::SessionError::Serve(super::ServeError::Cancel))).unwrap();
    tasks.stop_servers();
    let joined = tasks.servers.join_next_with_id().await.unwrap();
    let row = tasks.classify(joined, &mut f);
    eprintln!("rv2 queued peer={peer} join={row} faults={}", f.count);
    assert_eq!(row["how"], "own");
    assert_eq!(row["class"], "fault");
    assert!(f.any());
}

/// M2 / T5 (`rv2_post_abort`): a task that does not yield cannot hold the
/// join past an absolute abort deadline; it is named as unjoined and the
/// run is failed.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn rv2_abort_collection_has_an_absolute_deadline() {
    use super::{Ended, Failures, TaskEnd, Tasks};
    let mut tasks = Tasks::new();
    let mut f = Failures::new();
    let (tx, rx) = tokio::sync::oneshot::channel();
    tasks.spawn_in(false, "serve pc1".into(), async move {
        tx.send(()).unwrap();
        std::thread::sleep(Duration::from_millis(100));
        TaskEnd { name: "serve pc1".into(), end_us: now_us(), how: Ended::Stopped }
    });
    rx.await.unwrap();
    let start = now_us();
    let d = tasks.drain_set(false, 5_000).await;
    let elapsed = now_us() - start;
    eprintln!("rv2 join deadline=5000 abort deadline=+5000 elapsed={elapsed} timed_out={} abort_timed_out={} unjoined={:?}",
        d.timed_out, d.abort_timed_out, d.unjoined);
    assert!(elapsed < 60_000, "bounded by the absolute abort deadline, not by the task: {elapsed}");
    assert!(d.timed_out && d.abort_timed_out);
    assert_eq!(d.unjoined, ["serve pc1"]);
    // Through the full finish: the unjoined task fails the run.
    let mut s = sidecar("rv2-abort");
    tasks.finish(5_000, &mut f, &mut s).await.unwrap();
    assert!(f.any(), "an unjoined task vetoes success");
}

/// M2 / T5 (`rv2_write_during_finish`): with no audit space left, both task
/// sets are still signalled and joined before the write failure is returned,
/// and the failure vetoes success.
#[tokio::test]
async fn rv2_finish_drains_both_sets_whatever_the_writes_do() {
    use super::sidecar::Budget;
    use super::{Ended, Failures, TaskEnd, Tasks};
    let mut tasks = Tasks::new();
    let mut f = Failures::new();
    let mut s = sidecar("rv2-finish");
    s.set_budget(Budget { cap: 1 << 20, final_reserve: 1 << 20 });
    tasks.stop_servers();
    tasks.spawn_in(false, "serve pc1".into(), async { TaskEnd { name: "serve pc1".into(), end_us: now_us(), how: Ended::Stopped } });
    tasks.spawn_in(true, "session".into(), async {
        TaskEnd { name: "session".into(), end_us: now_us(), how: Ended::Own { normal: false, result: "session error".into() } }
    });
    tokio::task::yield_now().await;
    let err = tasks.finish(100_000, &mut f, &mut s).await.unwrap_err();
    eprintln!("rv2 write err={err} unjoined={} network_stop={:?} first={:?} count={}", tasks.network.len(),
        tasks.net_stop_us, f.first, f.count);
    assert_eq!(tasks.network.len(), 0, "the network set was joined");
    assert_eq!(tasks.servers.len(), 0);
    assert!(tasks.net_stop_us.is_some(), "the network stop was signalled");
    assert!(f.first.as_ref().is_some_and(|x| x.2.starts_with("session ended")), "the session's own end is kept: {:?}", f.first);
    assert!(f.pending.iter().any(|r| r["kind"] == "audit"), "the write failure is a fault");
}

/// M3 / T6 (`rv2_lost_progress`): 16,000 one-byte progress callbacks and an
/// Error are absorbed with bounded evidence: one coalesced progress row, the
/// writer's own terminal kept as the first fault, every permit settled.
#[tokio::test]
async fn rv2_bounded_progress_keeps_the_terminal_fault() {
    use super::profile::{AUDIT_BATCH_RESERVE, AUDIT_FINAL_RESERVE};
    use super::sidecar::Budget;
    use moq_transport::session::{HandoffStatus, ObjectHandoff};
    let dir = sidecar_dir("rv2-cap");
    let mut s = Sidecar::new("test", &dir.join("events"), &dir.join("inputs")).unwrap();
    let cap = AUDIT_BATCH_RESERVE + AUDIT_FINAL_RESERVE + 100_000;
    s.set_budget(Budget { cap, final_reserve: AUDIT_FINAL_RESERVE });
    let mut o = owner_for(&[part(Kind::Pc2, 0, 56_000)], 60_000, &mut s, Claims::default(), Arc::new(Notify::new()));
    o.caps.audit_bytes = cap;
    let _reader = local_track(&mut o, Kind::Pc2);
    o.wake(0, "grant", None).unwrap();
    let mut t = Box::new(o.claims.take(Kind::Pc2, 0).unwrap());
    t.opened();
    t.first_write();
    for _ in 0..16000 {
        t.accepted(1)
    }
    let error_at = now_us();
    t.finish(HandoffStatus::Error);
    let a = o.wake(1, "writer", None).unwrap().unwrap();
    assert_eq!(completions(&a), [(362, Terminal::LocalFailure, 16_000)]);
    let f = faults(&o);
    assert!(f.len() == 1 && f[0].starts_with("LocalFailure for") && f[0].contains("id: 362"), "{f:?}");
    assert!(o.faults[0].t_us >= error_at, "the writer's own stamp");
    o.early_stop_us = Some(2);
    o.wake(2, "cleanup", None).unwrap();
    o.sidecar.flush().unwrap();
    assert!(o.closed() && o.journal.state().outstanding() == 0);
    let text = std::fs::read_to_string(dir.join("events")).unwrap();
    let rows: Vec<serde_json::Value> = text.lines().map(|l| serde_json::from_str(l).unwrap()).collect();
    let progress: Vec<_> = rows.iter().filter(|r| r["rec"] == "s2a_callback" && r["event"].get("Prefix").is_some()).collect();
    eprintln!("rv2 progress rows={} coalesced={} faults={f:?}", progress.len(), progress[0]["coalesced"]);
    assert_eq!(progress.len(), 1);
    assert_eq!(progress[0]["coalesced"], 16_000);
    assert_eq!(progress[0]["event"]["Prefix"][1], 16_000);
}

/// M3 / T6: when the callback rows cannot be written, the terminal identity,
/// stamp, prefix and transport return are kept, the fault is recorded, and
/// the rows and events are carried (not lost) until they can be written.
#[tokio::test]
async fn rv2_a_failed_row_write_keeps_the_terminal_and_carries_the_rows() {
    use super::sidecar::Budget;
    use moq_transport::session::{HandoffStatus, ObjectHandoff};
    let mut s = sidecar("rv2-carry");
    let mut o = owner_for(&[part(Kind::Pc2, 0, 56_000)], 60_000, &mut s, Claims::default(), Arc::new(Notify::new()));
    let _reader = local_track(&mut o, Kind::Pc2);
    o.wake(0, "grant", None).unwrap();
    let mut t = Box::new(o.claims.take(Kind::Pc2, 0).unwrap());
    t.opened();
    t.first_write();
    t.accepted(3_000);
    t.finish(HandoffStatus::Error);
    // Final reserve only, and less space than the rows need.
    let total = o.sidecar.total();
    o.sidecar.set_budget(Budget { cap: total + 100, final_reserve: 0 });
    o.sidecar.enter_reserve();
    let err = o.wake(1, "writer", None).unwrap_err();
    let keys = o.outstanding_keys();
    eprintln!("rv2 carry err={err:#} keys={keys:?} faults={:?}", faults(&o));
    assert!(o.buffered.is_empty() && o.carry.is_some(), "absorbed, rows carried");
    assert_eq!(keys.len(), 1);
    assert_eq!(keys[0]["terminal_seen"], "LocalFailure");
    assert_eq!(keys[0]["prefix"], 3_000);
    assert!(keys[0]["terminal_us"].as_u64().is_some() && keys[0]["returned"] == "Finish(Error)");
    assert!(faults(&o).iter().any(|f| f.starts_with("LocalFailure for")), "the terminal fault is recorded before any write");
    // Space again: the carried rows and events go out with the next batch.
    o.sidecar.set_budget(Budget { cap: 1 << 30, final_reserve: 0 });
    let a = o.wake(2, "writer", None).unwrap().unwrap();
    assert_eq!(completions(&a), [(362, Terminal::LocalFailure, 3_000)]);
    assert!(o.carry.is_none());
}

/// L2 (`rv2_members`): members must be exactly the launched topology's.
#[test]
fn rv2_foreign_members_are_refused() {
    let mut v = fix_profile_value();
    v["lanes"][2]["member"] = serde_json::json!("sink_9");
    let profile: super::profile::Verification = serde_json::from_value(v).unwrap();
    assert!(profile.check_literals().is_ok(), "uniqueness alone passes");
    let error = profile.check_members(&members()).unwrap_err().to_string();
    eprintln!("rv2 members sink_0 sink_1 sink_9 against the launched topology: {error}");
    assert!(error.contains("differ from the launched topology"));
}

/// M1 / T4 (`rv2_panic_stamp`): a panicking task is stamped by its guard, so
/// an unwind before the horizon is kept as before the horizon.
#[tokio::test]
async fn rv2_a_panic_is_stamped_by_the_task_guard() {
    use super::{Failures, Tasks};
    let mut tasks = Tasks::new();
    let mut f = Failures::new();
    let (tx, rx) = tokio::sync::oneshot::channel();
    tasks.spawn_in(true, "session".into(), async move {
        tx.send(now_us()).unwrap();
        panic!("simulated task panic");
    });
    let happened = rx.await.unwrap();
    let joined = tasks.network.join_next_with_id().await.unwrap();
    let h = now_us() + 1_000;
    f.horizon_abs = Some(h);
    tokio::time::sleep(Duration::from_millis(5)).await;
    let row = tasks.classify(joined, &mut f);
    eprintln!("rv2 task panic witness={happened} horizon={h} row={row} failure={}", f.pending[0]);
    let end = row["end_us"].as_u64().expect("guard stamp");
    assert!(end >= happened && end < h);
    assert_eq!(row["how"], "panic");
    assert_eq!(row["guard"]["panicking"], true);
    assert_eq!(f.pending[0]["before_horizon"], true);
}

/// M1 / T4 (`rv2_unsignalled_drop`): a claimed writer whose stop receiver
/// was discarded drops its handoff without the transport's acknowledgement;
/// the Shutdown that follows is a fault, not an expected terminal.
#[tokio::test]
async fn rv2_a_drop_without_stop_acknowledgement_is_a_fault() {
    use moq_transport::session::ObjectHandoff;
    let dir = sidecar_dir("rv2-unsignalled");
    let mut s = Sidecar::new("test", &dir.join("events"), &dir.join("inputs")).unwrap();
    let mut o = owner_for(&[part(Kind::Pc2, 0, 56_000)], 60_000, &mut s, Claims::default(), Arc::new(Notify::new()));
    let _reader = local_track(&mut o, Kind::Pc2);
    o.wake(0, "grant", None).unwrap();
    let mut t = o.claims.take(Kind::Pc2, 0).unwrap();
    drop(t.take_stop().unwrap());
    o.horizon_us = 1;
    o.wake(1, "timer", None).unwrap();
    drop(t);
    let a = o.wake(2, "writer", None).unwrap().unwrap();
    o.sidecar.flush().unwrap();
    let text = std::fs::read_to_string(dir.join("events")).unwrap();
    let rows: Vec<serde_json::Value> = text.lines().map(|line| serde_json::from_str(line).unwrap()).collect();
    let stop = rows.iter().find(|r| r["rec"] == "s2a_stop_request").unwrap();
    eprintln!("rv2 unsignalled stop {stop} completions={:?} faults={:?}", completions(&a), faults(&o));
    assert_eq!(stop["path"], "signalled");
    assert_eq!(stop["delivered"], false);
    assert_eq!(completions(&a), [(362, Terminal::Shutdown, 0)]);
    assert!(faults(&o).iter().any(|f| f.contains("without a transport acknowledgement")), "{:?}", faults(&o));
}

/// T4 counterpart: a stop the transport acknowledged before dropping the
/// handoff is an expected Shutdown.
#[tokio::test]
async fn a_stop_acknowledged_by_the_transport_is_an_expected_shutdown() {
    use moq_transport::session::ObjectHandoff;
    let mut s = sidecar("ack");
    let mut o = owner_for(&[part(Kind::Pc2, 0, 56_000)], 60_000, &mut s, Claims::default(), Arc::new(Notify::new()));
    let _reader = local_track(&mut o, Kind::Pc2);
    o.wake(0, "grant", None).unwrap();
    let mut t = o.claims.take(Kind::Pc2, 0).unwrap();
    let mut stop_rx = t.take_stop().unwrap();
    o.horizon_us = 1;
    o.wake(1, "timer", None).unwrap();
    // The forwarder's stop branch: observe, acknowledge, drop.
    stop_rx.try_recv().unwrap();
    t.stop_observed(false);
    drop(t);
    let a = o.wake(2, "writer", None).unwrap().unwrap();
    assert_eq!(completions(&a), [(362, Terminal::Shutdown, 0)]);
    assert!(faults(&o).is_empty(), "{:?}", faults(&o));
    assert!(o.closed());
}

/// L2 (`rv2_full_binding`): the complete PR plan and expected bytes, never
/// connecting; every mutation, a foreign member included, is refused.
#[test]
fn rv2_full_binding_refuses_every_mutation() {
    let dir = sidecar_dir("rv2-bind");
    for case in ["original", "wrong_digest", "foreign", "bad_den", "rate_sample", "sequence", "report_sample", "report_slot"] {
        let mut v = fix_profile_value();
        match case {
            "foreign" => v["lanes"][2]["member"] = serde_json::json!("sink_9"),
            "bad_den" => v["script"]["rates"][1]["rates"]["fast"]["den"] = serde_json::json!(0),
            "rate_sample" => v["script"]["rates"][1]["rates"]["sample_us"] = serde_json::json!(1),
            "sequence" => v["script"]["reports"][1]["snapshot"]["seq"] = serde_json::json!(1),
            "report_sample" => v["script"]["reports"][1]["snapshot"]["sample_us"] = serde_json::json!(1),
            "report_slot" => v["script"]["reports"][0]["snapshot"]["lanes"][1]["slot"] = serde_json::json!(0),
            _ => (),
        }
        let bytes = serde_json::to_vec(&v).unwrap();
        let digest = if case == "wrong_digest" { "0".repeat(64) } else { sha256(&bytes) };
        let path = dir.join(case);
        super::create_new(&path, &bytes).unwrap();
        let result = super::profile::bind(&path, &digest, "rv2bind", 1, &members()).map(|b| b.plan_bytes);
        eprintln!("rv2 bind {case} {result:?}");
        assert_eq!(result.is_ok(), case == "original", "{case}");
    }
}

#[tokio::test(flavor="multi_thread",worker_threads=2)]
async fn feedback_exhausted_uni_credit(){
    use crate::mv::rpath::sender;
    tokio::time::timeout(Duration::from_secs(5),async{
        let _peer=spawn_peer(47292,Some(0),vec!["completion-0"],Some(100));
        let cfg=quic::Config::new("127.0.0.1:47293".parse().unwrap(),None,fixture_tls()).unwrap();
        let ep=quic::Endpoint::new(cfg).unwrap();
        let (raw,_,transport)=ep.client.connect(&"moqt://127.0.0.1:47292".parse().unwrap(),None).await.unwrap();
        let (session,mut publisher,_)=Session::connect(raw,None,transport).await.unwrap();
        let ns=TrackNamespace::from_utf8_path("skew-mv-s2a-test");
        let ann=publisher.publish_namespace_open(ns.clone()).unwrap();
        let net=tokio::spawn(session.run());
        let mut sub=ann.subscribed().await.unwrap().unwrap();
        let (w,r)=Track::new(ns,"completion-0").produce();
        let mut groups=w.subgroups().unwrap();
        sub.accept(&r).await.unwrap();
        let h=sender::HistoryRef::default();
        let serve=tokio::spawn(sub.serve_accepted_live(r,Some(sender::test_policy(h.clone()))));
        groups.create(moq_transport::serve::Subgroup{group_id:0,subgroup_id:0,priority:1}).unwrap()
            .write(bytes::Bytes::from(vec![0;64])).unwrap();
        tokio::time::sleep(Duration::from_millis(300)).await;
        let row=serde_json::to_value(&*h.lock().unwrap()).unwrap();
        assert_eq!(row["slots"][0]["end"][1],"timeout");
        assert_eq!(row["slots"][0]["accepted"],0);
        assert!(!h.lock().unwrap().ok());
        serve.abort();let _=serve.await;net.abort();let _=net.await;
    }).await.unwrap();
}

#[test]
fn feedback_startup_equal_columns_change_and_expiry(){
    use mv_chooser::{apply_batch,step,Snapshot,Lane};
    let mut s=sidecar("feedback-triggers");
    let o=owner_for(&[part(Kind::Pc1,0,1000)],2000,&mut s,Claims::default(),Arc::new(Notify::new()));
    let mut state=o.journal.state().clone();
    let input=|seq,num|{
        let sample_us=99999+seq;
        [Event::Rates(Rates{sample_us,p0:Rate::integer(100000),fast:Rate::integer(0)}),
        Event::Report(Snapshot{epoch:7,seq,sample_us,complete_us:sample_us,
            lanes:(0..3).map(|slot|Lane{slot,z:220,rate8:num}).collect()})]
    };
    let park=|s:&mut mv_chooser::State|while s.active(){step(s).unwrap();};
    apply_batch(&mut state,1,&[Event::Rates(Rates{sample_us:1,p0:Rate::integer(100000),fast:Rate::integer(0)})]).unwrap();
    park(&mut state);
    assert!(apply_batch(&mut state,100000,&input(1,0)).unwrap().changed);
    assert!(step(&mut state).unwrap().decision.opportunity);
    park(&mut state);
    assert!(!apply_batch(&mut state,100001,&input(2,0)).unwrap().changed);
    let mut change=input(3,8);
    if let Event::Rates(r)=&mut change[0]{r.sample_us=100002;}
    if let Event::Report(r)=&mut change[1]{r.sample_us=100002;r.complete_us=100002;}
    assert!(apply_batch(&mut state,100002,&change).unwrap().changed);
    park(&mut state);
    // Partial report produces an empty input at the expiry wake.
    assert!(apply_batch(&mut state,250001,&[]).unwrap().changed);
    assert!(!step(&mut state).unwrap().decision.opportunity);
}

#[test]
fn feedback_slot_return_before_successor_and_shutdown(){
    use mv_chooser::{apply_batch,step,Lane,Snapshot};
    let mut side=sidecar("feedback-return");
    let o=owner_for(&[part(Kind::Pc1,0,1000),part(Kind::Pc2,0,1000)],2000,&mut side,
        Claims::default(),Arc::new(Notify::new()));
    let mut s=o.journal.state().clone();
    apply_batch(&mut s,0,&[]).unwrap();
    let a=step(&mut s).unwrap().decision.recommended.unwrap();
    while s.active(){step(&mut s).unwrap();}
    let k=a.token;
    let events=vec![Event::Open(k),Event::Start(k),Event::Prefix(k,1000),Event::Finish(k,Terminal::Success),
        Event::Rates(Rates{sample_us:100000,p0:Rate::integer(100000),fast:Rate::integer(100000)}),
        Event::Report(Snapshot{epoch:7,seq:1,sample_us:100000,complete_us:100000,
            lanes:(0..3).map(|slot|Lane{slot,z:150,rate8:800000}).collect()})];
    apply_batch(&mut s,100000,&events).unwrap();
    let next=step(&mut s).unwrap().decision;
    assert!(!next.startup && next.opportunity && next.recommended.unwrap().token!=k);
}

#[test]
fn live_profile_excludes_both_scripts_and_requires_fixed_scalar_provenance() {
    use crate::mv::rpath;
    let mut v: super::profile::Verification = serde_json::from_value(fix_profile_value()).unwrap();
    v.schema = "mv-rpath-1".into();
    v.label = "fixed upstream, delayed maximum, viewer completions".into();
    v.status = "wiring only".into();
    v.startup_rule = "gS, D2 for B2/N2, I otherwise".into();
    v.live = Some(rpath::config());
    v.crate_profile.p0_source = "declared 8000000 bit/s, fixed, no shaping".into();
    v.crate_profile.fast_source = "maximum opening then maximum complete vector".into();
    v.crate_profile.initial.p0 = Rate::integer(100_000);
    let rates = std::mem::take(&mut v.script.rates);
    assert!(v.check_literals().is_err());
    v.script.reports.clear();
    v.check_literals().unwrap();
    v.script.rates = rates;
    assert!(v.check_literals().is_err());
    v.script.rates.clear();
    v.crate_profile.initial.fast = Rate::integer(100_000);
    assert!(v.check_literals().is_err());
    v.crate_profile.initial.fast = Rate::integer(2_000_000);
    v.check_literals().unwrap();
    v.crate_profile.initial.p0 = Rate::integer(99_999);
    assert!(v.check_literals().is_err());
    v.crate_profile.initial.p0 = Rate::integer(100_000);
    v.live.as_mut().unwrap().hold_ms.swap(0, 1);
    assert!(v.check_literals().is_err());
}

#[tokio::test]
async fn live_profile_rejected_snapshot_cannot_install_a_scalar_or_expose_work() {
    use crate::mv::rpath::{self, broker::Broker, origin::{Origin, Received}, Packet};
    let mut side = sidecar("live-preflight");
    let mut owner = owner_for(&[part(Kind::Pc1, 3, 100)], 20_000, &mut side, Claims::default(), Arc::new(Notify::new()));
    let _reader = local_track(&mut owner, Kind::Pc1);
    // Simulate state skew. The engine already has sequence 2. The broker
    // attempts sequence 1 with a fresh, otherwise admissible scalar pair.
    owner.reports.push_back((0, mv_chooser::Snapshot {
        epoch: 7, seq: 2, sample_us: 0, complete_us: 0,
        lanes: (0..3).map(|slot| mv_chooser::Lane { slot, rate8: 16_000, z: 150 }).collect(),
    }));
    owner.wake(0, "seed", None).unwrap().unwrap();
    assert!(faults(&owner).is_empty());
    let source = Origin::new(T0, "test", &"a".repeat(64), 1, rpath::config()).unwrap();
    let mut broker = Broker::new(source, Rate::integer(100_000));
    for slot in 0..3 {
        let packet = Packet { slot, seq: 1, generation: 100_000, flags: 2 | 8, rate8: 800_000,
                              ahead: i32::from(rpath::Z[slot as usize]) * 1000 };
        broker.pending.push(Received {
            wire: packet.encode().unwrap().to_vec(), serial: u64::from(slot) + 1, packet,
            read: 100_001, fin: 100_002, validated: 100_003, enqueued: 100_004, order: u64::from(slot)+1, alias: 1,
        });
    }
    owner.broker = Some(broker);
    let before = owner.batches;
    let err = owner.wake(100_005, "feedback", None).err().unwrap();
    assert!(err.to_string().contains("preflight rejected live update"));
    assert_eq!(owner.batches, before);
    assert!(owner.writers.is_empty());
}

#[tokio::test]
async fn rvs_failed_flush_then_late_writer() {
    use super::{Tasks,TaskEnd,Ended,Failures};
    use moq_transport::session::HandoffStatus;
    let d=sidecar_dir("rvs-late");
    let mut s=Sidecar::new("test",&d.join("events"),&d.join("inputs")).unwrap();
    let mut o=owner_for(&[part(Kind::Pc2,0,56_000)],60_000,&mut s,Claims::default(),Arc::new(Notify::new()));
    let _r=local_track(&mut o,Kind::Pc2);
    o.wake(0,"grant",None).unwrap();
    use moq_transport::session::SingleObjectPolicy;
    let TrackReaderMode::Subgroups(mut g)=_r.mode().await.unwrap() else {panic!()};
    let mut grp=g.next().await.unwrap().unwrap();
    let obj=grp.next().await.unwrap().unwrap();
    let mut t=super::ticket::Policy{claims:o.claims.clone()}.before_open(&obj).unwrap();
    t.opened(); t.first_write(); t.accepted(123);
    let mut tasks=Tasks::new();
    let mut f=Failures::new();
    let mut stop=tasks.serve_stop.subscribe();
    tasks.spawn_in(false,"serve pc2".into(),async move {
        t.accepted(77);
        t.finish(HandoffStatus::Error);
        stop.wait_for(|x|*x).await.unwrap();
        TaskEnd{name:"serve pc2".into(),end_us:now_us(),how:Ended::Stopped}
    });
    let mut stop=tasks.net_stop.subscribe();
    tasks.spawn_in(true,"session".into(),async move {
        stop.wait_for(|x|*x).await.unwrap();
        TaskEnd{name:"session".into(),end_us:now_us(),how:Ended::Stopped}
    });
    // Reproduce the exceptional driver-return sequence in mod.rs:600-618.
    f.record(now_us(),"audit","injected audit failure on the drive path".into());
    o.sidecar.set_budget(super::sidecar::Budget{cap:o.sidecar.total()+65536,final_reserve:65536});
    let failed=f.flush_into(o.sidecar).unwrap_err();
    println!("RVS actual failure={failed} written={} pending={}",f.written,f.pending.len());
    assert_eq!((f.written,f.pending.len()),(0,1));
    super::finish_owner(&mut o,&mut tasks,100000,&mut f,true).await.unwrap();
    assert!(f.pending.is_empty());
    assert_eq!(f.count,f.written);
    o.sidecar.flush().unwrap();
    let persisted=std::fs::read_to_string(d.join("events")).unwrap();
    let row=persisted.lines().map(|x|serde_json::from_str::<serde_json::Value>(x).unwrap())
        .find(|x|x["rec"]=="s2a_outstanding").unwrap();
    // Extra read for this probe, after the production path has stopped collecting.
    o.collect(); o.absorb(None);
    println!("RVS snapshot dir={} reported={} after_join={} faults_in_evidence={} late_fault={:?}",
        d.display(),row["keys"][0],o.outstanding_keys()[0],f.count,faults(&o));
    assert_eq!(row["keys"][0],o.outstanding_keys()[0]);
    assert_eq!(row["keys"][0]["prefix"],200);
    assert_eq!(row["keys"][0]["returned"],"Finish(Error)");
    assert!(persisted.contains("injected audit failure on the drive path"));
    assert!(persisted.contains("LocalFailure for"));
    assert_eq!(o.outstanding_keys()[0]["terminal_seen"],"LocalFailure");
}

#[tokio::test]
async fn rvlast_late_join() {
    use super::{Tasks,TaskEnd,Ended,Failures};
    let dir=sidecar_dir("rvlast-drain");
    let mut s=Sidecar::new("test",&dir.join("events"),&dir.join("inputs")).unwrap();
    let mut tasks=Tasks::new();
    let mut stop=tasks.serve_stop.subscribe();
    tasks.spawn_in(false,"serve pc2".into(),async move {
        stop.wait_for(|x|*x).await.unwrap();
        // Same executor, so the next poll observes both join and expired timer.
        std::thread::sleep(Duration::from_millis(40));
        TaskEnd{name:"serve pc2".into(),end_us:now_us(),how:Ended::Stopped}
    });
    let mut f=Failures::new();
    let status=tasks.finish(5_000,&mut f,&mut s).await;
    s.flush().unwrap();
    let persisted=std::fs::read_to_string(dir.join("events")).unwrap();
    assert!(f.count>0 && persisted.contains("serve pc2"));
    println!("RVLAST drain result={status:?} faults={} dir={}\n{}",f.count,dir.display(),persisted);
}
