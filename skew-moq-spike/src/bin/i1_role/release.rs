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
    pub projection: String, pub manifest: String, pub tls: i32, pub watchdog: u64, pub slot: String,
}

fn hex64(s: &str) -> bool { s.len() == 64 && s.bytes().all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f')) }

impl Descriptor {
    pub fn parse(args: &[String], start: u64, roles: &[&str]) -> Result<Self> {
        ensure!(args.len() == 12 && args[1] == "--i2", "usage: --i2 ROLE RUN FIXTURE T0 FD SHA256 MANIFEST TLS WATCHDOG SLOT");
        let d = Descriptor {
            role: args[2].clone(), run: args[3].clone(), fixture: args[4].clone(), t0: args[5].parse()?,
            fd: args[6].parse()?, projection: args[7].clone(), manifest: args[8].clone(),
            tls: args[9].parse()?, watchdog: args[10].parse()?, slot: args[11].clone(),
        };
        ensure!(roles.contains(&d.role.as_str()), "role");
        ensure!(d.run.len() == 16 && u64::from_str_radix(&d.run, 16).is_ok() && d.run == d.run.to_lowercase(), "run");
        ensure!(hex64(&d.projection) && hex64(&d.manifest) && hex64(&d.slot), "digests");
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

/// A stage refusal. `Some(cause)` is an ordinary setup cause ("bind",
/// "handshake" or "setup") sealed as zero production; `None` is a defect,
/// left unsealed so the audit cannot call it ordinary.
pub type Refusal = (Option<&'static str>, anyhow::Error);

/// One role's live stages. `run` alone orders them and alone holds the
/// release protocol; a binding cannot reach `produce` without a `Grant`.
pub trait Stages {
    /// Prepare, open and connect, writing the ordering markers.
    fn setup(&mut self, p: &Participant) -> std::result::Result<(), Refusal>;
    /// Arm the interlock, then read back every live generation and the grants.
    fn arm(&mut self, dir: &Path) -> std::result::Result<(BTreeMap<String, u64>, Vec<[u64; 4]>), Refusal>;
    /// Production after an observed release at its due time: (generated, through_us).
    fn produce(&mut self, grant: &Grant) -> Result<(u64, Option<u64>)>;
    /// Finish the role, then the endpoint (`after_runtime`). Called once after setup began.
    fn finish(&mut self, released: bool) -> Result<()>;
}

const POLL: Duration = Duration::from_millis(2);

fn refused(p: &Participant, s: &mut impl Stages, (cause, e): Refusal) -> Result<()> {
    let _ = s.finish(false);
    match cause {
        Some(cause) => {
            p.close_generator(cause)?;
            eprintln!("{}: {cause}: {e:#}", p.role);
            Ok(())
        }
        None => Err(e.context("defect")),
    }
}

/// The participant sequence: setup and markers, armed live generations, ready,
/// one observed release or withholding, generation only when due, end, finish.
/// No release means no production: a withholding seals zero production.
pub fn run(p: &mut Participant, s: &mut impl Stages) -> Result<()> {
    if let Err(r) = s.setup(p) { return refused(p, s, r); }
    let (generations, grants) = match s.arm(&p.dir) { Ok(x) => x, Err(r) => return refused(p, s, r) };
    let late = p.ready(&generations, &grants).err();
    let grant = loop {
        match p.poll() {
            Ok(Poll::Released(g)) if late.is_none() => break g,
            Ok(Poll::Withheld) => {
                p.close_generator("withheld")?;
                return s.finish(false);
            }
            Ok(Poll::Pending) if (p.clock)() <= p.t0 - 250_000 => std::thread::sleep(POLL),
            other => {
                // A publication without this role's ready, a missed observation or an
                // invalid document: unsealed, never an ordinary cause.
                let _ = s.finish(false);
                let seen = other.err().map(|e| format!("{e:#}")).unwrap_or_else(|| "no release observed".into());
                bail!("{seen}; ready: {late:?}")
            }
        }
    };
    while !grant.due((p.clock)()) { std::thread::sleep(Duration::from_micros(500)); }
    let produced = s.produce(&grant);
    // A failed production leaves no end record: the generated count is unproved.
    let (generated, through) = match produced { Ok(x) => x, Err(e) => { let _ = s.finish(true); return Err(e) } };
    p.end(&grant, generated, through)?;
    s.finish(true)
}

/// `i1_role --i2` entry: descriptor, absolute watchdog, sealed projection,
/// then `run` over the stages that `bind` constructs for this role.
pub fn role_entry<S: Stages>(args: &[String], start: u64, now: fn() -> u64,
    bind: impl FnOnce(&Descriptor, Value, &Path) -> Result<S>) -> Result<()> {
    let d = Descriptor::parse(args, start, &["relay", "shared", "v0", "v1", "v2"])?;
    arm_watchdog(d.watchdog, now)?;
    let (config, _) = read_projection(&d)?;
    let dir = std::env::current_dir()?;
    ensure!(config["release_path"] == dir.join("release.json").to_str().context("path")?, "run directory");
    let roles = config["ports"].as_object().context("roster")?.keys().cloned().collect();
    let mut p = Participant::new(&d, roles, &dir, now)?;
    // A binding that cannot be constructed from the sealed projection is a
    // defect: no seal, so it is never classified as an ordinary setup cause.
    let mut stages = bind(&d, config, &dir).context("binding")?;
    run(&mut p, &mut stages)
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
            // One grant per session; the proxy holds no session and carries none.
            ensure!(grants.is_empty() == (self.role == "proxy") && grants.iter().all(|g| *g == GRANT), "grants");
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
            &"cd".repeat(32), "-1", "1028000000", &"ef".repeat(32)])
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
        assert!(Descriptor::parse(&base()[..11], T0 - LEAD, &["v0"]).is_err());
        let mut slot = base();
        slot[11] = "EF".repeat(32);
        assert!(Descriptor::parse(&slot, T0 - LEAD, &["v0"]).is_err());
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

    // ---- stage driver (`run`) over fake stages, with a shared clock the
    // launcher thread advances. One test: the clock is process-global.
    static CLK: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
    fn aclock() -> u64 { CLK.load(std::sync::atomic::Ordering::SeqCst) }
    fn aset(t: u64) { CLK.store(t, std::sync::atomic::Ordering::SeqCst) }

    #[derive(Default)]
    struct Fake { calls: Vec<String>, setup: Option<Option<&'static str>>, arm: Option<Option<&'static str>> }
    impl Stages for Fake {
        fn setup(&mut self, _: &Participant) -> std::result::Result<(), Refusal> {
            self.calls.push("setup".into());
            match self.setup { Some(cause) => Err((cause, anyhow::anyhow!("refused"))), None => Ok(()) }
        }
        fn arm(&mut self, dir: &Path) -> std::result::Result<(BTreeMap<String, u64>, Vec<[u64; 4]>), Refusal> {
            self.calls.push("arm".into());
            assert!(!dir.join("v0.ready").exists());
            match self.arm {
                Some(cause) => Err((cause, anyhow::anyhow!("no readback"))),
                None => Ok((BTreeMap::from([("clock".to_string(), 1u64)]), vec![GRANT])),
            }
        }
        fn produce(&mut self, grant: &Grant) -> Result<(u64, Option<u64>)> {
            assert!(grant.due(aclock()) && aclock() >= T0, "produce before t0");
            self.calls.push(format!("produce {}", &grant.release()[..8]));
            Ok((5, Some(T0 + 1)))
        }
        fn finish(&mut self, released: bool) -> Result<()> {
            self.calls.push(format!("finish {released}"));
            Ok(())
        }
    }

    /// The launcher side: wait for v0.ready, then publish or withhold.
    fn launcher(d: PathBuf, publish_it: bool) -> std::thread::JoinHandle<()> {
        std::thread::spawn(move || {
            let until = std::time::Instant::now() + Duration::from_secs(10);
            while !d.join("v0.ready").exists() && !d.join("v0.closed").exists() && std::time::Instant::now() < until {
                std::thread::sleep(Duration::from_millis(1));
            }
            if !d.join("v0.ready").exists() && !publish_it {
                aset(T0 - 1_900_000);
                let w = json!({"run": RUN, "t0": T0, "manifest": "cd".repeat(32), "version": VERSION, "at": T0 - 1_900_000});
                std::fs::write(d.join("withheld"), encode(&w).unwrap()).unwrap();
                return;
            }
            if !d.join("v0.ready").exists() { return; }
            aset(T0 - 1_000_000);
            if publish_it {
                publish(&d, T0 - 1_000_000, false);
                while !d.join("v0.observed").exists() && std::time::Instant::now() < until {
                    std::thread::sleep(Duration::from_millis(1));
                }
                std::thread::sleep(Duration::from_millis(50)); aset(T0); // t0 arrives well after the observation
            } else {
                let w = json!({"run": RUN, "t0": T0, "manifest": "cd".repeat(32), "version": VERSION, "at": T0 - 1_000_000});
                std::fs::write(d.join("withheld"), encode(&w).unwrap()).unwrap();
            }
        })
    }

    fn driven(fake: Fake, publish_it: bool, ready_at: u64) -> (Result<()>, Vec<String>, PathBuf) {
        let d = dir();
        let mut a = base();
        a[2] = "relay".into();
        a[9] = "6".into();
        let relay = Participant::new(&Descriptor::parse(&a, T0 - LEAD, &["relay", "v0"]).unwrap(),
            vec!["relay".into(), "v0".into()], &d, aclock).unwrap();
        aset(T0 - 3_000_000);
        relay.ready(&BTreeMap::from([("clock".to_string(), 1u64)]), &[GRANT]).unwrap();
        let desc = Descriptor::parse(&base(), T0 - LEAD, &["relay", "v0"]).unwrap();
        let mut v0 = Participant::new(&desc, vec!["relay".into(), "v0".into()], &d, aclock).unwrap();
        aset(ready_at);
        let l = launcher(d.clone(), publish_it);
        let mut fake = fake;
        let r = run(&mut v0, &mut fake);
        l.join().unwrap();
        (r, fake.calls, d)
    }

    #[test]
    fn stage_driver() {
        // Released: setup, arm, ready, observe, generation only when due, end, finish.
        let (r, calls, d) = driven(Fake::default(), true, T0 - 3_000_000);
        r.unwrap();
        let id = load(&d.join("release.json"))["id"].as_str().unwrap().to_string();
        assert_eq!(calls, vec!["setup".to_string(), "arm".into(), format!("produce {}", &id[..8]), "finish true".into()]);
        let end = load(&d.join("v0.end"));
        assert_eq!((end["generated"].as_u64(), end["through_us"].as_u64(), end["released"].as_bool()),
            (Some(5), Some(T0 + 1), Some(true)));
        assert!(!d.join("v0.closed").exists());
        std::fs::remove_dir_all(d.parent().unwrap()).unwrap();

        // Withheld after ready: no grant, no production, zero-production seal.
        let (r, calls, d) = driven(Fake::default(), false, T0 - 3_000_000);
        r.unwrap();
        assert_eq!(calls, ["setup", "arm", "finish false"]);
        let closed = load(&d.join("v0.closed"));
        assert_eq!((closed["generated"].as_u64(), closed["cause"].as_str()), (Some(0), Some("withheld")));
        assert!(!d.join("v0.observed").exists() && !d.join("v0.end").exists());
        std::fs::remove_dir_all(d.parent().unwrap()).unwrap();

        // Ordinary setup refusal: sealed with its cause, never ready.
        let (r, calls, d) = driven(Fake { setup: Some(Some("handshake")), ..Fake::default() }, false, T0 - 3_000_000);
        r.unwrap();
        assert_eq!(calls, ["setup", "finish false"]);
        assert_eq!(load(&d.join("v0.closed"))["cause"], "handshake");
        assert!(!d.join("v0.ready").exists());
        std::fs::remove_dir_all(d.parent().unwrap()).unwrap();

        // A defect (missing readback) is unsealed and never ready.
        let (r, calls, d) = driven(Fake { arm: Some(None), ..Fake::default() }, false, T0 - 3_000_000);
        assert!(r.is_err());
        assert_eq!(calls, ["setup", "arm", "finish false"]);
        assert!(!d.join("v0.ready").exists() && !d.join("v0.closed").exists());
        std::fs::remove_dir_all(d.parent().unwrap()).unwrap();

        // Late ready: refused by the protocol, closed only by the withholding.
        let (r, calls, d) = driven(Fake::default(), false, T0 - 1_999_999);
        r.unwrap();
        assert_eq!(calls, ["setup", "arm", "finish false"]);
        assert!(!d.join("v0.ready").exists());
        assert_eq!(load(&d.join("v0.closed"))["cause"], "withheld");
        std::fs::remove_dir_all(d.parent().unwrap()).unwrap();
    }

    fn load(p: &Path) -> Value { serde_json::from_slice(&std::fs::read(p).unwrap()).unwrap() }

    /// The Grant definition, exactly as in this file.
    fn grant_source() -> &'static str {
        let src = include_str!("release.rs");
        let a = src[..src.find("pub struct Grant").expect("grant definition")].rfind("#[derive").expect("derive");
        let b = src.find("pub struct Participant").expect("participant");
        &src[a..b]
    }

    fn rustc(code: &str, name: &str) -> (bool, String) {
        let tmp = std::env::temp_dir().join(format!("w8-grant-{}", uuid::Uuid::new_v4()));
        std::fs::create_dir(&tmp).unwrap();
        std::fs::write(tmp.join(format!("{name}.rs")), code).unwrap();
        let cargo = Path::new(env!("CARGO"));
        let rustc = cargo.with_file_name("rustc");
        let out = std::process::Command::new(if rustc.exists() { rustc.as_os_str() } else { "rustc".as_ref() })
            .args(["--edition", "2021", "--crate-type", "lib", "--emit=metadata", "--crate-name", name, "-o"])
            .arg(tmp.join("out")).arg(tmp.join(format!("{name}.rs"))).current_dir(&tmp).output().unwrap();
        std::fs::remove_dir_all(&tmp).unwrap();
        (out.status.success(), String::from_utf8_lossy(&out.stderr).into_owned())
    }

    /// Compile-fail proof on the actual definition: outside its module a Grant
    /// cannot be built, cloned or defaulted. The clean control compiles.
    #[test]
    fn grant_unforgeable() {
        let def = grant_source();
        let module = format!("#![allow(dead_code)]\nmod release {{\n{def}\n    pub fn issue() -> Grant {{ Grant {{ release: String::new(), t0: 0 }} }}\n}}\n");
        let (ok, err) = rustc(&format!("{module}pub fn lawful() -> release::Grant {{ release::issue() }}\n"), "lawful");
        assert!(ok, "control: {err}");
        for (name, forged, code) in [
            ("literal", "pub fn forge() -> release::Grant { release::Grant { release: String::new(), t0: 0 } }", "E0451"),
            ("cloned", "pub fn forge(g: &release::Grant) -> release::Grant { <release::Grant as Clone>::clone(g) }", "E0277"),
            ("defaulted", "pub fn forge() -> release::Grant { Default::default() }", "E0277"),
        ] {
            let (ok, err) = rustc(&format!("{module}{forged}\n"), name);
            assert!(!ok && err.contains(code), "{name} forged a Grant: {err}");
        }
        // Production: the only construction is `Participant::poll`, and the
        // W2 release type is this Grant, not a second definition.
        let src = include_str!("release.rs");
        let prod = &src[..src.find("#[cfg(test)]").unwrap()];
        assert_eq!(prod.matches("Grant {").count(), 3, "definition, impl and one constructor");
        assert_eq!(prod.matches("Poll::Released(Grant { release: id, t0: self.t0 })").count(), 1);
        let w2 = include_str!("integrated/mod.rs");
        assert!(w2.contains("pub use crate::release::Grant as Release;") && !w2.contains("enum Release")
            && !w2.contains("struct Release"), "W2 release grant");
    }
}
