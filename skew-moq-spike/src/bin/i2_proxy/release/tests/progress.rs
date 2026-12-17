//! B07. Real control, release lock and durable writes. No socket.
use super::*;
use crate::participant::{decision, OBSERVATION_PROBES};
use capture::Control;
use moq_native_ietf::quic::clock_monotonic_us as now;
use std::{fs::File, sync::{Arc, Mutex, mpsc}, thread, time::Duration};

const PAIR: [u64; 2] = [10_652, 11_309];
const LIMIT: Duration = Duration::from_secs(3);

// Pressure roster from i2.entry.release.keys, with real Participant.ready.
// i2.entry.release.Interlock.commit and i2.entry.series.release_check (W4
// Remaining(), initial quota, i2.tests.entry.support.host, release=True).
fn published(lead: u64) -> (PathBuf, Participant) {
    let dir = fresh();
    let t0 = now() + lead;
    let mut d = descriptor();
    d.fixture = "pressure.v1".into();
    d.t0 = t0;
    d.watchdog = t0 + 11_000_000;
    let mut make = |role: &str| {
        d.role = role.into();
        Participant::new(&d, vec!["relay".into(), "v0".into(), "proxy".into()], &dir, clock).unwrap()
    };
    set(t0 - 3_000_000);
    let mut refs = BTreeMap::new();
    for role in ["relay", "v0"] {
        let mut gens: BTreeMap<_,_> = ["clock","recorder","resource","writer","0/session","0/sink","0/publish_ok"]
            .into_iter().map(|k| (k.to_string(), 5)).collect();
        gens.extend((0..33).map(|i| (format!("0/{}", 2*i), 5)));
        refs.insert(role, make(role).ready(&gens, &[GRANT]).unwrap().unwrap());
    }
    let mut p = make("proxy");
    let plan = Plan::new(Profile::Pressure, Stage::Media, t0);
    let mut h: serde_json::Value = serde_json::from_slice(&handoff("Ample")).unwrap();
    h["binding"]["attempt"]["slot"]["profile"] = json!(plan.profile);
    h["event"]["profile"] = json!(plan.profile);
    h["service"] = service(&plan);
    let qualified = qualified(&encode(&h).unwrap(), &plan).unwrap();
    let gens = BTreeMap::from([("armed".into(),5), ("clock".into(),clock()),
        ("recorder".into(),6), ("resource".into(),7), ("qualified".into(),qualified)]);
    refs.insert("proxy", p.ready(&gens, &[]).unwrap().unwrap());
    let quota = json!({
        "inventory_sha256":"4bc5bb4e71ce778904cdce8725d2566c62d8a63081bd1ef386a59f8e073d9a7e",
        "attempt_used_B":0, "common_used_B":0, "common_limit_B":268435456,
        "remaining_series_B":477299212288u64, "reserve_B":9437184, "free_B":1000000000000000u64,
        "available_memory_B":8589934592u64, "rss_B":1073741824, "attempt_limit_B":12884901888u64,
        "launch_free_min_B":13958643712u64, "memory_min_B":4294967296u64, "rss_limit_B":4294967296u64,
        "kind":"Quota"
    });
    let at = t0 - 1_000_000;
    let mut doc = json!({"run":RUN,"t0":t0,"manifest":p.manifest,"version":VERSION,
        "ready":refs,"at":at,"quota":quota});
    doc["id"] = json!(sha256(&encode(&doc).unwrap()));
    p.atomic("release.staged", &doc).unwrap();
    decision::publish(&dir, at);
    File::open(&dir).unwrap().sync_all().unwrap();
    p.clock = now;
    (dir,p)
}

fn until(mut done: impl FnMut() -> bool) {
    let limit = now() + 1_000_000;
    while !done() {
        assert!(now() < limit, "controller did not reach expected state");
        thread::sleep(Duration::from_micros(250));
    }
}

// i2.entry.release.Interlock.revoke via i1.launch.immutable, under release.lock.
fn revoke(dir: &Path, after_create: impl FnOnce()) {
    use std::{fs::Permissions, io::Write, os::unix::fs::PermissionsExt};
    let doc = json!({"at":now(),"binding":"armed","generation":5,"post":true});
    let mut file = File::create_new(dir.join("proxy.revoked")).unwrap();
    after_create();
    file.write_all(&encode(&doc).unwrap()).unwrap();
    file.set_permissions(Permissions::from_mode(0o400)).unwrap();
    file.sync_all().unwrap();
    drop(file);
    File::open(dir).unwrap().sync_all().unwrap();
}

#[derive(Copy, Clone, PartialEq, Debug)]
enum Case { Pass, Revoke, Failure, Panic, Inhibit, Overdue }

fn delayed(pair: [u64; 2], case: Case) {
    let (dir, p) = published(if case == Case::Overdue { 450_000 } else { 1_000_000 });
    let decision = p.decision.clone();
    let deadline = p.t0 - 250_000;
    let (entered, phases) = mpsc::channel();
    let (resume, wait) = mpsc::channel();
    let wait = Mutex::new(wait);
    OBSERVATION_PROBES.lock().unwrap().push((dir.clone(), Arc::new(move |directory| {
        entered.send(directory)?;
        thread::sleep(Duration::from_micros(pair[usize::from(directory)]));
        if directory {
            wait.lock().unwrap().recv_timeout(LIMIT)?;
            if case == Case::Failure { bail!("injected observation directory sync failure"); }
            if case == Case::Panic { panic!("observation worker disconnected"); }
        }
        Ok(())
    })));
    let mut control = Control::start(Fence::new(p, deadline + 11_250_000)).unwrap();
    assert!(!phases.recv_timeout(LIMIT).unwrap());
    let revoker = (case == Case::Revoke).then(|| {
        // i2.entry.release.Interlock.revoke waits on the same lock as poll.
        let lock = File::open(dir.join("release.lock")).unwrap();
        assert!(matches!(lock.try_lock(), Err(std::fs::TryLockError::WouldBlock)));
        let path = dir.clone();
        thread::spawn(move || {
            lock.lock().unwrap();
            revoke(&path, || {});
        })
    });
    assert!(phases.recv_timeout(LIMIT).unwrap());
    assert!(dir.join("proxy.observed").exists(), "file linked before directory sync");
    thread::sleep(Duration::from_micros(pair[1]));
    let pending = control.sample(now());
    if case == Case::Inhibit { decision.inhibit("guard", now).unwrap().sync_all().unwrap(); }
    if case == Case::Overdue { until(|| now() > deadline); }
    let stop_early = matches!(case, Case::Inhibit | Case::Overdue);
    if stop_early { until(|| control.stopped()); }
    resume.send(()).unwrap();
    if let Some(t) = revoker { t.join().unwrap(); }
    if case == Case::Pass {
        until(|| matches!(control.sample(now()), Ok(1)));
    } else {
        until(|| control.stopped());
    }
    let fence = control.finish();
    OBSERVATION_PROBES.lock().unwrap().retain(|(path, _)| path != &dir);
    assert!(matches!(pending, Ok(0)), "{case:?} {pair:?} during directory sync: {pending:?}");
    let (p, grant, _, stop) = fence.unwrap().into_parts();
    match case {
        Case::Pass => assert!(grant.is_some() && stop.is_none()),
        Case::Revoke => assert!(matches!(stop, Some(Stop::Revoked)) && grant.is_some()),
        _ => {
            assert!(grant.is_none(), "grant after {case:?}");
            let Some(Stop::Fault(reason)) = stop else { panic!("missing fault for {case:?}") };
            let expected = match case {
                Case::Failure => "injected observation",
                Case::Panic => "observation worker",
                Case::Overdue => "missed release observation",
                Case::Inhibit => "inhibited",
                _ => unreachable!(),
            };
            assert!(reason.contains(expected), "{reason}");
        }
    }
    assert!(!p.dir.join("proxy.closed").exists());
    assert!(matches!(phases.try_recv(), Err(mpsc::TryRecvError::Disconnected)),
        "unexpected repeated or unjoined observation");
}

#[test]
fn measured_sync() { delayed(PAIR, Case::Pass); }
#[test]
fn long_sync() { delayed([40_000, 60_000], Case::Pass); }
#[test]
fn revoke_during_sync() { delayed(PAIR, Case::Revoke); }
#[test]
fn failed_sync() { delayed(PAIR, Case::Failure); }
#[test]
fn disconnected() { delayed(PAIR, Case::Panic); }
#[test]
fn inhibit_during_sync() { delayed(PAIR, Case::Inhibit); }
#[test]
fn overdue_sync() { delayed(PAIR, Case::Overdue); }

#[test]
fn contended_after_grant() {
    let (dir, p) = published(1_000_000);
    let limit = p.t0 + 11_000_000;
    let mut c = Control::start(Fence::new(p, limit)).unwrap();
    until(|| matches!(c.sample(now()), Ok(1)));
    let lock = File::open(dir.join("release.lock")).unwrap();
    lock.lock().unwrap();
    thread::sleep(Duration::from_millis(40));
    let state = c.sample(now());
    // Stop on the visible name, then wait for the writer before parsing.
    revoke(&dir, || until(|| c.stopped()));
    drop(lock);
    let terminal = c.finish().unwrap();
    assert!(matches!(state, Ok(1)), "held release lock: {state:?}");
    assert!(matches!(terminal.stop, Some(Stop::Revoked)));
}

#[test]
fn dead_controller() {
    use std::sync::atomic::{AtomicBool, Ordering::SeqCst};
    static HELD: AtomicBool = AtomicBool::new(false);
    static RESUME: AtomicBool = AtomicBool::new(false);
    fn stuck() -> u64 {
        if thread::current().name() == Some("proxy-release") {
            HELD.store(true, SeqCst);
            until(|| RESUME.load(SeqCst));
        }
        now()
    }
    let (_, mut p) = published(1_000_000);
    let deadline = p.t0 + 11_000_000;
    p.clock = stuck;
    let mut c = Control::start(Fence::new(p, deadline)).unwrap();
    until(|| HELD.load(SeqCst));
    let at = c.heartbeat();
    thread::sleep(Duration::from_millis(25));
    assert_eq!(at, c.heartbeat());
    assert_eq!(c.sample(at+20_000).unwrap(), 0);
    assert!(c.sample(at+20_001).is_err());
    RESUME.store(true, SeqCst);
    c.finish().unwrap();
}

include!("control_checks.rs");
