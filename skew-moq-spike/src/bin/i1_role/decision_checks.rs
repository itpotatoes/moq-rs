use super::*;
use std::fs;

const RUN: &str = "1234567890abcdef";
fn fresh() -> (PathBuf, Decision) {
    let d = std::env::temp_dir().join(format!("w8-order-{}", uuid::Uuid::new_v4())).join(RUN);
    fs::create_dir_all(&d).unwrap();
    init(&d);
    let gate = Decision::open(&d, RUN).unwrap();
    (d.join("decision.lock"), gate)
}

#[test]
fn decision_timeout_and_inode() {
    let (path, gate) = fresh();
    let owner = OpenOptions::new().append(true).open(&path).unwrap();
    owner.lock().unwrap();
    let started = Instant::now();
    assert!(gate.running().is_err());
    assert!(started.elapsed() >= Duration::from_millis(20));
    owner.unlock().unwrap();
    assert!(gate.running().is_ok());
    let peer = path.with_extension("peer");
    fs::hard_link(&path, &peer).unwrap();
    assert!(gate.running().is_err());
    fs::remove_file(&peer).unwrap();
    fs::set_permissions(&path, Permissions::from_mode(0o640)).unwrap();
    assert!(gate.running().is_err());
    fs::set_permissions(&path, Permissions::from_mode(0o600)).unwrap();
    fs::rename(&path, &peer).unwrap();
    std::os::unix::fs::symlink(&peer, &path).unwrap();
    assert!(gate.running().is_err());
    fs::remove_file(&path).unwrap();
    init(path.parent().unwrap());
    assert!(gate.inhibit("v0", || 19).is_err());
    assert_eq!(fs::metadata(&path).unwrap().mode() & 0o777, 0o600);
    assert_eq!(fs::metadata(&path).unwrap().len(), 0);
}

fn line(who: &str, state: &str, order: u64, at: u64) -> Vec<u8> {
    encode(&json!({"version":"mv.i2.decision.1","run":RUN,"state":state,
        "source":who,"order":order,"at":at})).unwrap()
}

#[test]
fn malformed_decision_history() {
    let (path, gate) = fresh();
    let published = line("launcher", "PUBLISHED", 1, 42);
    let inhibit = |source, order, at| line(source, "INHIBITED", order, at);
    for source in ["guard", "launcher", "relay", "shared", "proxy", "v0", "v1", "v2"] {
        fs::write(&path, [&published[..], &inhibit(source, 2, 42)].concat()).unwrap();
        assert!(gate.observed(42,42,42).is_ok());
        assert!(gate.running().is_err());
        assert!(gate.healthy(true).is_err());
    }
    for raw in [
        line("v0", "PUBLISHED", 1, 42), line("launcher", "PUBLISHED", 2, 42),
        line("launcher", "OPEN", 1, 42), inhibit("other", 1, 42),
        [published.clone(), inhibit("guard", 2, 41)].concat(),
        [published.clone(), line("launcher", "PUBLISHED", 2, 43)].concat(),
        [inhibit("guard", 1, 41), inhibit("v0", 2, 42)].concat(),
        [inhibit("proxy", 1, 42), line("launcher", "PUBLISHED", 2, 42)].concat(),
        published[..published.len()-1].to_vec(),
    ] {
        fs::write(&path, raw).unwrap();
        assert!(gate.read(|_,_|Ok(())).is_err());
    }
    let doc: serde_json::Value = serde_json::from_slice(&published).unwrap();
    for (key, value) in [("extra",json!(1)), ("version",json!("wrong")),
        ("run",json!("1234567890abcdee")), ("at",json!(false)), ("order",json!(0))] {
        let mut bad = doc.clone();
        bad[key] = value;
        fs::write(&path, encode(&bad).unwrap()).unwrap();
        assert!(gate.read(|_,_|Ok(())).is_err());
    }
}

#[test]
fn decision_stamp_boundaries() {
    let (path, gate) = fresh();
    assert!(gate.healthy(false).is_ok());
    assert!(gate.healthy(true).is_err());
    assert!(gate.observed(0, 42, 42).is_err());
    let published = line("launcher", "PUBLISHED", 1, 42);
    fs::write(&path, &published).unwrap();
    assert!(gate.running().is_ok());
    assert!(gate.healthy(true).is_ok());
    assert!(gate.healthy(false).is_err());
    for (low, now, high, ok) in [(42,42,42,true), (41,43,43,true),
        (43,43,43,false), (41,41,43,false), (41,43,41,false)] {
        assert_eq!(gate.observed(low,now,high).is_ok(), ok);
    }
    let fd = gate.inhibit("v1", || 43).unwrap();
    let other = File::open(&path).unwrap();
    assert!(other.try_lock().is_ok());
    other.unlock().unwrap();
    fd.sync_all().unwrap();
    gate.inhibit("guard", || 44).unwrap();
    assert_eq!(fs::read(&path).unwrap(), [published, line("v1","INHIBITED",2,43)].concat());
    assert!(gate.healthy(true).is_err());
}

#[test]
fn decision_sync_error() {
    for outcome in ["ok","fail","panic","invalid"] {
        let (path,gate) = fresh();
        let trip = Trip::new(gate, "shared", || 73);
        assert!(!trip.failed());
        if outcome == "invalid" { fs::write(&path, b"broken").unwrap(); }
        trip.trigger();
        assert!(trip.failed());
        if outcome != "invalid" {
            assert_eq!(fs::read(&path).unwrap(), line("shared","INHIBITED",1,73));
            let handle = trip.sync.lock().unwrap().take().unwrap();
            assert!(matches!(handle.join(),Ok(Ok(()))));
            trip.trigger();
            assert!(trip.sync.lock().unwrap().is_none());
            if outcome != "ok" {
                *trip.sync.lock().unwrap() = Some(std::thread::spawn(move || {
                    if outcome == "panic" { panic!("sync worker lost"); }
                    bail!("sync writeback")
                }));
            }
        }
        drop(trip);
        assert_eq!(fs::metadata(path).unwrap().mode() & 0o777, if outcome == "ok" {0o600} else {0});
    }
}

#[test]
fn regular_decision_file() {
    let d = std::env::temp_dir().join(format!("gate-{}", uuid::Uuid::new_v4()));
    fs::create_dir(&d).unwrap();
    init(&d);
    assert!(Decision::open(&d, RUN).is_ok());
}
