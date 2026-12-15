//! W8 I2 participant: descriptor, absolute watchdog, sealed projection and the
//! release protocol shared with `i2.entry.release` (same files, same canonical
//! bytes). Self-contained so the I2 proxy can include it. No default entry.
#![allow(dead_code)]
use anyhow::{bail, ensure, Context, Result};
use serde_json::{json, Map, Value};
use sha2::{Digest, Sha256};
use std::{collections::BTreeMap, fs::{File, OpenOptions}, io::{Read, Write},
    os::{fd::FromRawFd, unix::fs::OpenOptionsExt}, path::{Path, PathBuf}, time::Duration};

pub const VERSION: &str = "mv.i2.release.1";
pub const GRANT: [u64; 4] = [16384; 4];
const LEAD: u64 = 20_000_000;

/// Child watchdog after t0 by fixture family (I2_SPEC_v3 §4 table).
pub fn watchdog_offset(fixture: &str) -> Result<u64> {
    Ok(match fixture {
        "lifecycle-A.v1" | "lifecycle-B.v1" => 8_000_000,
        "pressure.v1" => 11_000_000,
        "concurrent.v1" | "comparison.v1" => 21_000_000,
        _ => bail!("media fixture"),
    })
}

/// Exactly the tail written by `i2.entry.supervisor.descriptor`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Descriptor {
    pub role: String, pub run: String, pub fixture: String, pub t0: u64, pub fd: i32,
    pub projection: String, pub manifest: String, pub tls: i32, pub watchdog: u64,
}

fn hex64(s: &str) -> bool { s.len() == 64 && s.bytes().all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f')) }

impl Descriptor {
    pub fn parse(args: &[String], start: u64, roles: &[&str]) -> Result<Self> {
        ensure!(args.len() == 11 && args[1] == "--i2", "usage: --i2 ROLE RUN FIXTURE T0 FD SHA256 MANIFEST TLS WATCHDOG");
        let d = Descriptor {
            role: args[2].clone(), run: args[3].clone(), fixture: args[4].clone(), t0: args[5].parse()?,
            fd: args[6].parse()?, projection: args[7].clone(), manifest: args[8].clone(),
            tls: args[9].parse()?, watchdog: args[10].parse()?,
        };
        ensure!(roles.contains(&d.role.as_str()), "role");
        ensure!(d.run.len() == 16 && u64::from_str_radix(&d.run, 16).is_ok() && d.run == d.run.to_lowercase(), "run");
        ensure!(hex64(&d.projection) && hex64(&d.manifest), "digests");
        ensure!(d.fd >= 3 && (d.tls == -1 || (d.tls >= 3 && d.tls != d.fd)), "descriptors");
        ensure!((d.role == "relay") == (d.tls >= 0), "session material");
        // Absolute: the watchdog is t0 plus the table offset, never relative to start.
        ensure!(d.watchdog == d.t0 + watchdog_offset(&d.fixture)? && start < d.t0 && d.t0 - start <= LEAD + 1_000_000,
            "watchdog");
        Ok(d)
    }
}

/// First operation after the argv parse, before reading the projection descriptor.
pub fn arm_watchdog(deadline: u64, now: fn() -> u64) -> Result<()> {
    ensure!(now() < deadline, "child deadline");
    std::thread::Builder::new().name("i2-watchdog".into()).spawn(move || {
        while now() < deadline { std::thread::sleep(Duration::from_micros(deadline.saturating_sub(now()))); }
        std::process::exit(124);
    })?;
    Ok(())
}

/// Canonical bytes of i1.common.encode: sorted keys, compact, trailing LF.
pub fn encode(v: &Value) -> Result<Vec<u8>> {
    let mut v = v.clone();
    v.sort_all_objects();
    let mut raw = serde_json::to_vec(&v)?;
    raw.push(b'\n');
    Ok(raw)
}

pub fn sha256(raw: &[u8]) -> String { format!("{:x}", Sha256::digest(raw)) }

fn canonical(raw: &[u8]) -> Result<Value> {
    ensure!(raw.len() <= 65536, "control document");
    let v: Value = serde_json::from_slice(raw)?;
    ensure!(encode(&v)? == raw, "noncanonical control document");
    Ok(v)
}

/// `i1_role --i2` entry. Verifies the descriptor and the sealed projection,
/// then refuses before any socket: role production needs the W2
/// `integrated::Release` grant, which has no constructor in this build.
pub fn role_entry(args: &[String], start: u64, now: fn() -> u64) -> Result<()> {
    let d = Descriptor::parse(args, start, &["relay", "shared", "v0", "v1", "v2"])?;
    arm_watchdog(d.watchdog, now)?;
    let (config, _) = read_projection(&d)?;
    let dir = std::env::current_dir()?;
    ensure!(config["release_path"] == dir.join("release.json").to_str().context("path")?, "run directory");
    bail!("I2 role production is not bound in this build (integrated::Release has no constructor)")
}

/// Read the sealed projection once and check it against the descriptor.
pub fn read_projection(d: &Descriptor) -> Result<(Value, Vec<u8>)> {
    let flags = libc::F_SEAL_WRITE | libc::F_SEAL_GROW | libc::F_SEAL_SHRINK | libc::F_SEAL_SEAL;
    // SAFETY: F_GET_SEALS takes no further argument.
    ensure!(unsafe { libc::fcntl(d.fd, libc::F_GET_SEALS) } == flags, "unsealed projection");
    let mut raw = vec![];
    // SAFETY: the launcher passes this sealed descriptor to this role only.
    unsafe { File::from_raw_fd(d.fd) }.take(65537).read_to_end(&mut raw)?;
    ensure!(raw.len() <= 65536 && sha256(&raw) == d.projection, "role digest");
    let mut doc: Value = serde_json::from_slice(&raw)?;
    let id = doc.as_object_mut().context("projection")?.remove("config_id").context("config id")?;
    ensure!(Some(sha256(&encode(&doc)?).as_str()) == id.as_str(), "config id");
    ensure!(doc["schema"] == "mv.i2.1" && doc["clock"] == "CLOCK_MONOTONIC" && doc["role"] == d.role.as_str()
        && doc["run"] == d.run.as_str() && doc["kind"] == d.fixture.as_str() && doc["t0_us"] == d.t0
        && doc["limits"]["watchdog_us"] == watchdog_offset(&d.fixture)?, "projection identity");
    Ok((doc, raw))
}

pub enum Poll { Pending, Withheld, Released(Grant) }

/// Proof of an observed, verified publication. Private fields: only
/// `Participant::poll` can make one.
#[derive(Debug, PartialEq, Eq)]
pub struct Grant { release: String, t0: u64 }
impl Grant {
    pub fn release(&self) -> &str { &self.release }
    /// Generation only after release and due time.
    pub fn due(&self, now: u64) -> bool { now >= self.t0 }
}

pub struct Participant {
    pub dir: PathBuf, pub role: String, pub roles: Vec<String>, pub run: String, pub t0: u64,
    pub manifest: String, pub clock: fn() -> u64, observed: bool,
}

impl Participant {
    pub fn new(d: &Descriptor, roles: Vec<String>, dir: &Path, clock: fn() -> u64) -> Result<Self> {
        ensure!(dir.is_absolute() && dir.file_name().and_then(|n| n.to_str()) == Some(d.run.as_str()), "run directory");
        ensure!(roles.contains(&d.role), "roster");
        Ok(Self { dir: dir.into(), role: d.role.clone(), roles, run: d.run.clone(), t0: d.t0,
            manifest: d.manifest.clone(), clock, observed: false })
    }
    pub fn b(&self) -> u64 { self.t0 - LEAD }
    fn meta(&self) -> Map<String, Value> {
        let v = json!({"run": self.run, "t0": self.t0, "manifest": self.manifest, "version": VERSION});
        v.as_object().unwrap().clone()
    }
    fn locked<T>(&self, f: impl FnOnce() -> Result<T>) -> Result<T> {
        let lock = OpenOptions::new().create(true).append(true).open(self.dir.join("release.lock"))?;
        lock.lock()?;
        f()
    }
    fn immutable(&self, name: &str, doc: &Value) -> Result<String> {
        let raw = encode(doc)?;
        ensure!(raw.len() <= 65536, "control document");
        let mut f = OpenOptions::new().write(true).create_new(true).mode(0o400).open(self.dir.join(name))?;
        f.write_all(&raw)?;
        f.sync_all()?;
        File::open(&self.dir)?.sync_all()?;
        Ok(sha256(&raw))
    }
    fn exists(&self, name: &str) -> Result<bool> { Ok(self.dir.join(name).try_exists()?) }

    /// Live generations and grants by B+18 s, under the common lock.
    pub fn ready(&self, generations: &BTreeMap<String, u64>, grants: &[[u64; 4]]) -> Result<String> {
        self.locked(|| {
            ensure!(!self.exists("release.json")? && !self.exists("release.staged")? && !self.exists("withheld")?
                && !self.exists(&format!("{}.revoked", self.role))?, "closed");
            ensure!(!generations.is_empty() && generations.values().all(|&g| (1..1 << 63).contains(&g)), "bindings");
            ensure!(!grants.is_empty() && grants.iter().all(|g| *g == GRANT), "grants");
            let at = (self.clock)();
            ensure!(self.b() <= at && at <= self.t0 - 2_000_000, "late ready");
            let mut doc = self.meta();
            doc.insert("role".into(), json!(self.role));
            doc.insert("at".into(), json!(at));
            doc.insert("generations".into(), json!(generations));
            doc.insert("grants".into(), json!(grants));
            self.immutable(&format!("{}.ready", self.role), &Value::Object(doc))
        })
    }

    fn references(&self) -> Result<BTreeMap<String, String>> {
        let mut refs = BTreeMap::new();
        for role in &self.roles {
            let raw = std::fs::read(self.dir.join(format!("{role}.ready")))?;
            canonical(&raw)?;
            refs.insert(role.clone(), sha256(&raw));
        }
        Ok(refs)
    }

    fn verify_release(&self, raw: &[u8]) -> Result<(String, u64)> {
        let doc = canonical(raw)?;
        let mut body = doc.as_object().context("release")?.clone();
        let id = body.remove("id").and_then(|v| v.as_str().map(String::from)).context("release id")?;
        ensure!(sha256(&encode(&Value::Object(body.clone()))?) == id, "release id");
        let at = body.get("at").and_then(Value::as_u64).context("release time")?;
        ensure!(self.t0 - 1_500_000 <= at && at <= self.t0 - 1_000_000, "release window");
        let quota = body.get("quota").cloned().context("release quota")?;
        let mut expected = self.meta();
        expected.insert("ready".into(), json!(self.references()?));
        expected.insert("at".into(), json!(at));
        expected.insert("quota".into(), quota);
        ensure!(body == expected, "release document");
        Ok((id, at))
    }

    /// Observe a publication by t0-250 ms, or a withholding. Never both.
    pub fn poll(&mut self) -> Result<Poll> {
        ensure!(!self.observed, "observed twice");
        self.locked(|| {
            if self.exists("release.json")? {
                let (id, at) = self.verify_release(&std::fs::read(self.dir.join("release.json"))?)?;
                let stamp = (self.clock)();
                ensure!(at <= stamp && stamp <= self.t0 - 250_000, "release observation");
                self.immutable(&format!("{}.observed", self.role), &json!({"at": stamp, "release": id}))?;
                return Ok(Poll::Released(Grant { release: id, t0: self.t0 }));
            }
            if self.exists("withheld")? {
                let doc = canonical(&std::fs::read(self.dir.join("withheld"))?)?;
                let mut body = doc.as_object().context("withheld")?.clone();
                body.remove("at").and_then(|v| v.as_u64()).context("withheld time")?;
                ensure!(body == self.meta(), "withheld identity");
                return Ok(Poll::Withheld);
            }
            Ok(Poll::Pending)
        }).inspect(|p| if matches!(p, Poll::Released(_)) { self.observed = true })
    }

    /// Zero-production seal for a participant that never observed a release.
    pub fn close_generator(&self, cause: &str) -> Result<()> {
        ensure!(["withheld", "bind", "handshake", "setup"].contains(&cause), "cause");
        self.locked(|| {
            ensure!(!self.observed && !self.exists(&format!("{}.observed", self.role))?, "already released");
            self.immutable(&format!("{}.closed", self.role), &json!({"run": self.run, "role": self.role,
                "at": (self.clock)(), "generated": 0, "released": false, "cause": cause}))?;
            Ok(())
        })
    }

    /// Participant terminal record after an observed release.
    pub fn end(&self, grant: &Grant, generated: u64, through: Option<u64>) -> Result<()> {
        ensure!(self.observed && grant.t0 == self.t0, "unreleased end");
        let mut doc = json!({"run": self.run, "role": self.role, "at": (self.clock)(), "released": true,
            "generated": generated});
        if let Some(t) = through { doc["through_us"] = json!(t); }
        self.immutable(&format!("{}.end", self.role), &doc)?;
        Ok(())
    }

    /// Ordering markers: listener -> proxy -> namespace -> viewers.
    pub fn mark(&self, name: &str) -> Result<()> {
        ensure!(["listen.ready", "link.ready", "upload.ready"].contains(&name), "marker");
        File::create_new(self.dir.join(name))?;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::cell::Cell;
    thread_local! { static NOW: Cell<u64> = const { Cell::new(0) }; }
    fn clock() -> u64 { NOW.with(|n| n.get()) }
    fn set(t: u64) { NOW.with(|n| n.set(t)) }
    const T0: u64 = 1_020_000_000;
    const RUN: &str = "00000000000000a1";

    fn args(v: &[&str]) -> Vec<String> { v.iter().map(|s| s.to_string()).collect() }
    fn base() -> Vec<String> {
        args(&["i1_role", "--i2", "v0", RUN, "lifecycle-A.v1", "1020000000", "5", &"ab".repeat(32),
            &"cd".repeat(32), "-1", "1028000000"])
    }
    fn dir() -> PathBuf {
        let d = std::env::temp_dir().join(format!("w8-rs-{}", uuid::Uuid::new_v4())).join(RUN);
        std::fs::create_dir_all(&d).unwrap();
        d
    }
    fn participant(d: &Path, role: &str) -> Participant {
        let mut a = base();
        a[2] = role.into();
        if role == "relay" { a[9] = "6".into(); }
        let desc = Descriptor::parse(&a, T0 - LEAD, &["relay", "v0"]).unwrap();
        Participant::new(&desc, vec!["relay".into(), "v0".into()], d, clock).unwrap()
    }

    #[test]
    fn descriptor_absolute() {
        assert!(Descriptor::parse(&base(), T0 - LEAD, &["v0"]).is_ok());
        let mut late = base();
        late[10] = "1028000001".into();
        assert!(Descriptor::parse(&late, T0 - LEAD, &["v0"]).is_err());
        let mut tls = base();
        tls[9] = "7".into();
        assert!(Descriptor::parse(&tls, T0 - LEAD, &["v0"]).is_err());
        assert!(Descriptor::parse(&base(), T0, &["v0"]).is_err());
        assert!(Descriptor::parse(&base()[..10], T0 - LEAD, &["v0"]).is_err());
        assert_eq!(watchdog_offset("comparison.v1").unwrap(), 21_000_000);
        assert_eq!(watchdog_offset("pressure.v1").unwrap(), 11_000_000);
    }

    #[test]
    fn canonical_bytes() {
        // i1.common.encode({"b":1,"a":[16384,16384],"c":{"z":"x","y":true}})
        let raw = encode(&json!({"b": 1, "a": [16384, 16384], "c": {"z": "x", "y": true}})).unwrap();
        assert_eq!(raw, b"{\"a\":[16384,16384],\"b\":1,\"c\":{\"y\":true,\"z\":\"x\"}}\n");
        assert!(canonical(b"{\"b\":1,\"a\":2}\n").is_err());
    }

    #[test]
    fn ready_window() {
        let d = dir();
        let p = participant(&d, "v0");
        let g = BTreeMap::from([("0/session".to_string(), 3u64), ("clock".to_string(), 1)]);
        set(T0 - 1_999_999);
        assert!(p.ready(&g, &[GRANT]).is_err());
        set(T0 - 2_000_000);
        assert!(p.ready(&g, &[[16384, 16384, 16384, 100]]).is_err());
        let sha = p.ready(&g, &[GRANT]).unwrap();
        let raw = std::fs::read(d.join("v0.ready")).unwrap();
        assert_eq!(sha, sha256(&raw));
        // Same digest as i1.common.encode of the same document in Python.
        assert_eq!(sha, "f9f8c3b71b32bf74f360a7f57f5190b638b00ffe0b56d6796b94801bad143885");
        assert_eq!(raw, encode(&json!({"at": T0 - 2_000_000, "generations": {"0/session": 3, "clock": 1},
            "grants": [GRANT], "manifest": "cd".repeat(32), "role": "v0", "run": RUN, "t0": T0,
            "version": VERSION})).unwrap());
        std::fs::remove_dir_all(d.parent().unwrap()).unwrap();
    }

    fn publish(d: &Path, at: u64, tamper: bool) -> String {
        let mut refs = BTreeMap::new();
        for r in ["relay", "v0"] { refs.insert(r, sha256(&std::fs::read(d.join(format!("{r}.ready"))).unwrap())); }
        let mut doc = json!({"run": RUN, "t0": T0, "manifest": "cd".repeat(32), "version": VERSION,
            "ready": refs, "at": at, "quota": {"checked": true}});
        let id = sha256(&encode(&doc).unwrap());
        doc["id"] = json!(if tamper { "00".repeat(32) } else { id.clone() });
        std::fs::write(d.join("release.json"), encode(&doc).unwrap()).unwrap();
        id
    }

    #[test]
    fn observe_release() {
        let d = dir();
        let mut v0 = participant(&d, "v0");
        let relay = participant(&d, "relay");
        set(T0 - 3_000_000);
        let g = BTreeMap::from([("clock".to_string(), 1u64)]);
        v0.ready(&g, &[GRANT]).unwrap();
        relay.ready(&g, &[GRANT]).unwrap();
        assert!(matches!(v0.poll().unwrap(), Poll::Pending));
        let id = publish(&d, T0 - 1_000_000, false);
        set(T0 - 250_000 + 1);
        assert!(v0.poll().is_err());
        set(T0 - 250_000);
        let Poll::Released(grant) = v0.poll().unwrap() else { panic!("release") };
        assert_eq!(grant.release(), id);
        assert!(!grant.due(T0 - 1) && grant.due(T0));
        assert!(v0.close_generator("withheld").is_err());
        v0.end(&grant, 0, None).unwrap();
        let seen = std::fs::read(d.join("v0.observed")).unwrap();
        assert_eq!(seen, encode(&json!({"at": T0 - 250_000, "release": id})).unwrap());
        std::fs::remove_dir_all(d.parent().unwrap()).unwrap();
    }

    #[test]
    fn reject_release() {
        for (at, tamper) in [(T0 - 1_500_001, false), (T0 - 999_999, false), (T0 - 1_200_000, true)] {
            let d = dir();
            let mut v0 = participant(&d, "v0");
            let relay = participant(&d, "relay");
            set(T0 - 3_000_000);
            let g = BTreeMap::from([("clock".to_string(), 1u64)]);
            v0.ready(&g, &[GRANT]).unwrap();
            relay.ready(&g, &[GRANT]).unwrap();
            publish(&d, at, tamper);
            set(T0 - 500_000);
            assert!(v0.poll().is_err(), "{at} {tamper}");
            assert!(!d.join("v0.observed").exists());
            std::fs::remove_dir_all(d.parent().unwrap()).unwrap();
        }
    }

    #[test]
    fn reject_stale_ready() {
        let d = dir();
        let mut v0 = participant(&d, "v0");
        let relay = participant(&d, "relay");
        set(T0 - 3_000_000);
        let g = BTreeMap::from([("clock".to_string(), 1u64)]);
        v0.ready(&g, &[GRANT]).unwrap();
        relay.ready(&g, &[GRANT]).unwrap();
        publish(&d, T0 - 1_200_000, false);
        // A ready document replaced after publication no longer matches the release.
        let mut doc: Value = serde_json::from_slice(&std::fs::read(d.join("relay.ready")).unwrap()).unwrap();
        doc["generations"]["clock"] = json!(2);
        std::fs::remove_file(d.join("relay.ready")).unwrap();
        std::fs::write(d.join("relay.ready"), encode(&doc).unwrap()).unwrap();
        set(T0 - 500_000);
        assert!(v0.poll().is_err());
        std::fs::remove_dir_all(d.parent().unwrap()).unwrap();
    }

    #[test]
    fn withheld_zero_production() {
        let d = dir();
        let mut v0 = participant(&d, "v0");
        set(T0 - 1_900_000);
        let mut w = json!({"run": RUN, "t0": T0, "manifest": "cd".repeat(32), "version": VERSION, "at": T0 - 1_900_000});
        std::fs::write(d.join("withheld"), encode(&w).unwrap()).unwrap();
        assert!(matches!(v0.poll().unwrap(), Poll::Withheld));
        assert!(v0.close_generator("crashed").is_err());
        v0.close_generator("withheld").unwrap();
        let closed: Value = serde_json::from_slice(&std::fs::read(d.join("v0.closed")).unwrap()).unwrap();
        assert_eq!((closed["generated"].as_u64(), closed["released"].as_bool()), (Some(0), Some(false)));
        w["run"] = json!("00000000000000a2");
        std::fs::remove_file(d.join("withheld")).unwrap();
        std::fs::write(d.join("withheld"), encode(&w).unwrap()).unwrap();
        assert!(v0.poll().is_err());
        std::fs::remove_dir_all(d.parent().unwrap()).unwrap();
    }
}
