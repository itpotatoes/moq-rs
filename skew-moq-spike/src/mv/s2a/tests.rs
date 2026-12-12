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
        by_id.insert(p.id, Entry { id: p.id, row, release_us: p.r.div_ceil(1000) * 1000, source_sha256: None });
    }
    Owner {
        journal, content: Arc::new(Content { by_id, seed: 17 }), claims, wake, writers: BTreeMap::new(),
        settled: BTreeMap::new(), tracks: BTreeMap::new(), routes: BTreeSet::new(), sidecar,
        caps: super::profile::Caps { queue_keys: 64, pending_tasks: 16, retained_bytes: 1 << 30,
            audit_bytes: 1 << 30, drain_us: 1_000_000 },
        rates: VecDeque::new(), reports: VecDeque::new(), horizon_us: 10_000_000, shutdown_sent: false,
        cancels: BTreeSet::new(), queue: BTreeMap::new(), buffered: Vec::new(), last_batch_us: None,
        high_queue: 0, high_writers: 0, high_retained: 0, anomalies: 0, batches: 0,
    }
}

fn sidecar(name: &str) -> Sidecar {
    let dir = std::env::temp_dir().join(format!("s2a-{name}-{}-{}", std::process::id(), now_us()));
    std::fs::create_dir(&dir).unwrap();
    Sidecar::new("test", &dir.join("events.jsonl"), &dir.join("inputs.jsonl")).unwrap()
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
        owner.horizon_us = 1;
        let a = owner.wake(1, "test", None).unwrap().unwrap();
        assert!(a.actions.iter().any(|x| matches!(x, Action::StopRequested(_, mv_chooser::Stop::Shutdown))));
        assert!(owner.journal.state().closing() && !owner.closed());
        assert_eq!(owner.journal.state().outstanding(), 1);
        let mut t = 1;
        let rows = run_until(&mut owner, &mut t, |o| o.closed()).await;
        let done: Vec<_> = rows.iter().flat_map(completions).collect();
        assert_eq!(done, [(362, Terminal::Shutdown, 0)]);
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
        owner.horizon_us = 5;
        owner.wake(5, "test", None).unwrap().unwrap();
        assert!(owner.journal.state().closing() && !owner.closed());
        assert!(owner.journal.state().drain().is_err());
        assert!(owner.wake(6, "timer", None).unwrap().is_none());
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
    }).await.unwrap();
}

/// A stand-in for the default relay on its own thread: acknowledge the
/// namespace, subscribe parameter-free to the four tracks, drain, then close
/// the connection at `close_at_us` (absolute monotonic µs).
fn spawn_relay_peer(port: u16, close_at_us: u64) {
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
            super::super::until(close_at_us).await;
            keep.close(1, "peer closed before the horizon");
            tokio::time::sleep(Duration::from_millis(300)).await;
            drop((handles, announced));
        });
    });
    ready_rx.recv().unwrap();
}

/// R7 / CR1 end to end: a connection lost before the horizon is recorded as
/// the first fatal failure, kept through shutdown, and every permit still
/// settles (no fail-closed drain) with the decision log completed.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_connection_lost_before_the_horizon_is_kept_as_the_first_failure_end_to_end() {
    tokio::time::timeout(Duration::from_secs(20), async {
        let s2a = Path::new("/home/yjlee/바탕화면/Skew/analysis_workspace/20261212_mv_bed/cutb/s2a/profile");
        let source = s2a.join(format!("verification_profile_PR {}.json", super::LABEL));
        let mut profile: serde_json::Value = serde_json::from_slice(&std::fs::read(source).unwrap()).unwrap();
        profile["horizon_us"] = serde_json::json!(2_000_000);
        let dir = std::env::temp_dir().join(format!("s2a-e2e-{}-{}", std::process::id(), now_us()));
        std::fs::create_dir(&dir).unwrap();
        let profile_path = dir.join("profile.json");
        std::fs::write(&profile_path, serde_json::to_vec(&profile).unwrap()).unwrap();
        let plan = dir.join("plan.json");
        std::fs::write(&plan, serde_json::json!({"run_id":"e2e","frames":120,"fps":30,"tick_hz":90,
            "bytes":{"pc0":11000,"pc1":30000,"pc2":50000,"tick":210},"seed":20261212,"drain_us":1500000})
            .to_string()).unwrap();
        let t0 = now_us() + 1_500_000;
        spawn_relay_peer(47244, t0 + 500_000);
        let common = super::super::Common::try_parse_from([
            "mv_pub", "--relay-url", "https://127.0.0.1:47244", "--namespace", "skew-mv-e2e",
            "--run-dir", dir.to_str().unwrap(), "--run-id", "e2e", "--plan", plan.to_str().unwrap(),
            "--t0-us", &t0.to_string(), "--bind", "127.0.0.1:47245",
        ]).unwrap();
        let result = super::publish_s2a(common, profile_path).await;
        assert!(result.is_err(), "a lost connection must fail the run");
        let events = std::fs::read_to_string(super::Files::new(&dir).events).unwrap();
        let rows: Vec<serde_json::Value> = events.lines().map(|l| serde_json::from_str(l).unwrap()).collect();
        let mut failures: Vec<_> = rows.iter().filter(|r| r["rec"] == "s2a_failure").collect();
        failures.sort_by_key(|r| r["t_us"].as_u64().unwrap());
        let first = failures.first().expect("failure rows");
        assert_eq!(first["fatal"], true);
        assert_eq!(first["before_horizon"], true);
        assert!(first["t_us"].as_u64().unwrap() >= t0 + 500_000);
        let done = rows.iter().rfind(|r| r["rec"] == "s2a_done").unwrap();
        assert_eq!(done["status"], "error");
        assert_eq!(done["first_failure"], first["what"]);
        assert_eq!(done["summary"]["outstanding"], 0, "every permit settled");
        assert_eq!(done["summary"]["replay_exact"], true);
        assert!(!events.contains("drain failed closed"));
        assert!(rows.iter().any(|r| r["rec"] == "s2a_shutdown"));
        assert!(super::Files::new(&dir).decisions.exists());
    }).await.unwrap();
}
