//! W8 I2 participant: descriptor, absolute watchdog, sealed projection and the
//! release protocol shared with `i2.entry.release` (same files, same canonical
//! bytes). Self-contained so the I2 proxy can include it. No default entry.
#![allow(dead_code)]
use anyhow::{bail, ensure, Context, Result};
use serde_json::{json, Map, Value};
use sha2::{Digest, Sha256};
use std::{collections::BTreeMap, fs::{File, OpenOptions}, io::{Read, Write},
    os::{fd::FromRawFd, unix::fs::OpenOptionsExt}, path::{Path, PathBuf}, time::Duration};

#[path="decision.rs"]
pub mod decision;
use decision::Decision;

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
    pub role: String, pub run: String, pub fixture: String, pub t0: u64, pub fd: i32, pub barrier_fd: Option<i32>,
    pub projection: String, pub manifest: String, pub tls: i32, pub watchdog: u64, pub slot: String,
}

fn hex64(s: &str) -> bool { s.len() == 64 && s.bytes().all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f')) }

impl Descriptor {
    pub fn parse(args: &[String], start: u64, roles: &[&str]) -> Result<Self> {
        ensure!(matches!(args.len(),12|13) && args[1] == "--i2", "usage: --i2 ROLE RUN FIXTURE T0 FD SHA256 MANIFEST TLS WATCHDOG SLOT [BARRIER_FD]");
        let d = Descriptor {
            role: args[2].clone(), run: args[3].clone(), fixture: args[4].clone(), t0: args[5].parse()?,
            fd: args[6].parse()?, barrier_fd: args.get(12).map(|s|s.parse()).transpose()?, projection: args[7].clone(), manifest: args[8].clone(),
            tls: args[9].parse()?, watchdog: args[10].parse()?, slot: args[11].clone(),
        };
        ensure!(roles.contains(&d.role.as_str()), "role");
        ensure!(d.run.len() == 16 && u64::from_str_radix(&d.run, 16).is_ok() && d.run == d.run.to_lowercase(), "run");
        ensure!(hex64(&d.projection) && hex64(&d.manifest) && hex64(&d.slot), "digests");
        ensure!(d.fd >= 3 && (d.tls == -1 || (d.tls >= 3 && d.tls != d.fd)), "descriptors");
        ensure!((d.role == "relay") == (d.tls >= 0), "session material");
        d.validate_barrier()?;
        if let Some(fd)=d.barrier_fd { ensure!(fd.to_string()==args[12],"barrier descriptor encoding"); }
        // Absolute: the watchdog is t0 plus the table offset, never relative to start.
        ensure!(d.watchdog == d.t0 + watchdog_offset(&d.fixture)? && start < d.t0 && d.t0 - start <= LEAD + 1_000_000,
            "watchdog");
        Ok(d)
    }

    pub fn validate_barrier(&self)->Result<()>{
        let required=self.fixture=="lifecycle-B.v1" && matches!(self.role.as_str(),"shared"|"relay");
        ensure!(self.barrier_fd.is_some()==required,"B channel scope");
        if let Some(fd)=self.barrier_fd {
            ensure!(fd>=3 && fd!=self.fd && fd!=self.tls,"B descriptor collision");
            // No descriptor ownership or data consumption during validation.
            let mut kind=0i32;
            let mut size=std::mem::size_of_val(&kind) as libc::socklen_t;
            let mut addr=std::mem::MaybeUninit::<libc::sockaddr_storage>::zeroed();
            let mut len=std::mem::size_of_val(&addr) as libc::socklen_t;
            // SAFETY: both kernel output buffers have the supplied sizes.
            unsafe{
                ensure!(libc::getsockopt(fd,libc::SOL_SOCKET,libc::SO_TYPE,(&mut kind as *mut i32).cast(),&mut size)==0
                    && kind==libc::SOCK_DGRAM && libc::getpeername(fd,addr.as_mut_ptr().cast(),&mut len)==0
                    && addr.assume_init().ss_family as i32==libc::AF_UNIX,"connected B datagram");
            }
        }
        Ok(())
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
/// left unsealed so the audit cannot call it ordinary. A binding names a
/// cause only when it positively identifies it; anything else is a defect.
pub type Refusal = (Option<&'static str>, anyhow::Error);

/// Why the live generations could not be read back. `Unlive` is ordinary only
/// with this role's recorded revocation: no ready, wait for the withholding.
pub enum Unready { Unlive(anyhow::Error), Defect(anyhow::Error) }

/// Every live generation by ready key, and one read-back grant per session.
pub type Readback = (BTreeMap<String, u64>, Vec<[u64; 4]>);

/// One role's live stages. `run` alone orders them and alone holds the
/// release protocol; a binding cannot reach `produce` without a `Grant`.
pub trait Stages {
    /// Prepare, open and connect, writing the ordering markers.
    fn setup(&mut self, p: &Participant) -> std::result::Result<(), Refusal>;
    /// Arm the interlock on every session.
    fn arm(&mut self, dir: &Path) -> std::result::Result<(), Refusal>;
    /// Read-only: every live generation and the grants. Fails if any binding is not live.
    fn readback(&mut self) -> std::result::Result<Readback, Unready>;
    /// Production after an observed release at its due time: (generated, through_us).
    fn produce(&mut self, grant: &Grant) -> Result<(u64, Option<u64>)>;
    /// Finish the role, then the endpoint. Called exactly once after setup began,
    /// also after a refusal, a terminal write failure or a panic.
    fn finish(&mut self, released: bool) -> Result<()>;
    /// This role's native journal reservation (`<role>.reserved`). `None`: no
    /// native journal, so no extension is ever expected (the I2 proxy).
    fn native(&self) -> Option<Native> { None }
    /// Apply a verified native extension to the journal reservation.
    fn extend(&mut self, to: u64) -> Result<()> { bail!("no native journal to extend to {to} B") }
}

/// A media role's native journal reservation from `<role>.reserved`: `budget`
/// is the setup-sized reservation charged in W4 before spawn, `media` the media
/// stage share (`media_B`, absent: equal to `budget`). With `media > budget`
/// the role produces only after it applied and acknowledged the launcher's
/// `<role>.extend` (RECORD 6, decision 1; `W8_BUDGET_INTERFACE.md`).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Native { pub budget: u64, pub media: u64 }

const POLL: Duration = Duration::from_millis(2);

/// How the stages ended, before the single `finish`.
enum End {
    /// Zero production with an ordinary cause: sealed only after a clean finish.
    Zero(&'static str, anyhow::Error),
    /// Observed release and its terminal record (production, or a proved revocation).
    Released,
    /// Observed release without a sound terminal.
    Fault(anyhow::Error),
    /// Never released: unsealed.
    Defect(anyhow::Error),
}

fn refusal((cause, e): Refusal) -> End {
    match cause {
        Some(cause) => End::Zero(cause, e),
        None => End::Defect(e),
    }
}

fn unwound(panic: Box<dyn std::any::Any + Send>) -> anyhow::Error {
    let text = panic.downcast_ref::<&str>().map(|s| s.to_string()).or_else(|| panic.downcast_ref::<String>().cloned());
    anyhow::anyhow!("panic: {}", text.unwrap_or_default())
}

/// The participant sequence: setup and markers, armed live generations, ready,
/// one observed release or withholding, generation only when due and still
/// live, end, and exactly one finish. No release means no production: a
/// withholding seals zero production, after the finish.
pub fn run(p: &mut Participant, s: &mut impl Stages) -> Result<()> {
    let end = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| stages(p, s))).unwrap_or_else(|x| End::Defect(unwound(x)));
    let released = p.observed.is_some();
    let finished = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| s.finish(released))).unwrap_or_else(|x| Err(unwound(x)));
    match (end, finished) {
        (End::Zero(cause, e), Ok(())) => {
            // The seal follows a clean finish: nothing is sent or produced after it.
            p.close_generator(cause)?;
            eprintln!("{}: {cause}: {e:#}", p.role);
            Ok(())
        }
        (End::Zero(cause, e), Err(f)) => Err(f.context(format!("finish after an ordinary {cause} stop ({e:#}): no zero-production seal"))),
        (End::Released, finished) => finished,
        (End::Fault(e) | End::Defect(e), Ok(())) => Err(e.context("defect")),
        (End::Fault(e) | End::Defect(e), Err(f)) => Err(e.context(format!("defect; finish: {f:#}"))),
    }
}

fn stages(p: &mut Participant, s: &mut impl Stages) -> End {
    p.native = s.native();
    if let Err(r) = s.setup(p) { return refusal(r); }
    if let Err(r) = s.arm(&p.dir) { return refusal(r); }
    let ready = match s.readback() {
        Ok((generations, grants)) => p.ready(&generations, &grants),
        // A binding lost after arming: its revocation record makes it an ordinary
        // missing readiness, closed only by the launcher's withholding.
        Err(Unready::Unlive(e)) => match p.revocation_locked() {
            Ok(Some(_)) => Ok(None),
            Ok(None) => Err(e.context("binding not live without a recorded revocation")),
            Err(r) => Err(r.context(format!("{e:#}"))),
        },
        Err(Unready::Defect(e)) => Err(e.context("readback")),
    };
    // A ready defect is never an ordinary late participant (Ok(None)).
    if let Err(e) = ready { return End::Defect(e.context("ready")); }
    let grant = loop {
        // Before every poll, apply and acknowledge this role's native extension.
        if let Err(e) = p.extension(|to| s.extend(to)) { return End::Defect(e.context("native extension")); }
        match p.poll() {
            Ok(Poll::Released(g)) => break g,
            Ok(Poll::Withheld) => return End::Zero("withheld", anyhow::anyhow!("release withheld")),
            Ok(Poll::Pending) if (p.clock)() <= p.t0 - 250_000 => std::thread::sleep(POLL),
            // A missed observation or an invalid document: unsealed, never ordinary.
            Ok(Poll::Pending) => return End::Defect(anyhow::anyhow!("no release observed")),
            Err(e) => return End::Defect(e),
        }
    };
    while !grant.due((p.clock)()) { std::thread::sleep(Duration::from_micros(500)); }
    // Recheck under the interlock at the instant production starts.
    match p.start(&grant, || s.readback()) {
        Ok(Start::Go) => {}
        // A proved post-commit terminal: zero production, released terminal.
        Ok(Start::Revoked) => return match p.end(&grant, 0, None) { Ok(()) => End::Released, Err(e) => End::Fault(e) },
        Err(e) => {
            let _ = p.end(&grant, 0, None);
            return End::Fault(e.context("production start"));
        }
    }
    match s.produce(&grant) {
        Ok((generated, through)) => match p.end(&grant, generated, through) { Ok(()) => End::Released, Err(e) => End::Fault(e) },
        // A failed production leaves no end record: the generated count is unproved.
        Err(e) => End::Fault(e.context("production")),
    }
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

/// This participant's own ready document: digest, generations and grants.
struct Ready { sha: String, generations: BTreeMap<String, u64>, grants: Vec<[u64; 4]> }

pub enum Poll { Pending, Withheld, Released(Grant) }

/// The production start check: go, or a proved post-commit revocation.
#[derive(Debug, PartialEq, Eq)]
pub enum Start { Go, Revoked }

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
    pub decision:Decision,
    pub dir: PathBuf, pub role: String, pub roles: Vec<String>, pub run: String, pub t0: u64,
    pub manifest: String, pub clock: fn() -> u64, ready: Option<Ready>, observed: Option<String>, withheld: bool,
    native: Option<Native>, extended: Option<(String,String)>, observed_sha: Option<String>,
}

impl Participant {
    pub fn new(d: &Descriptor, roles: Vec<String>, dir: &Path, clock: fn() -> u64) -> Result<Self> {
        ensure!(dir.is_absolute() && dir.file_name().and_then(|n| n.to_str()) == Some(d.run.as_str()), "run directory");
        ensure!(roles.contains(&d.role), "roster");
        Ok(Self { decision: Decision::open(dir,&d.run)?, dir: dir.into(), role: d.role.clone(), roles, run: d.run.clone(), t0: d.t0,
            manifest: d.manifest.clone(), clock, ready: None, observed: None, withheld: false, native: None, extended: None, observed_sha:None })
    }
    /// Cancellation is independent of release.lock. A partial or foreign
    /// withholding is never sufficient proof of ordinary teardown.
    pub fn setup_stop(&self)->Result<Option<&'static str>>{
        if self.exists("withheld")? {
            let doc=canonical(&std::fs::read(self.dir.join("withheld"))?)?;
            let mut body=doc.as_object().context("withholding")?.clone();
            body.remove("at").and_then(|v|v.as_u64()).context("withheld time")?;
            ensure!(body==self.meta() && !self.exists("release.json")?, "invalid setup stop");
            return Ok(Some("withheld"));
        }
        self.decision.healthy(false)?;
        ensure!(!self.exists("safety-stop.json")?, "safety stop");
        Ok(((self.clock)()>self.t0-2_000_000).then_some("setup"))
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
    fn exists(&self, name: &str) -> Result<bool> { Ok(self.dir.join(name).try_exists()?) }

    /// A control document written atomically: a synced temporary file, then a
    /// no-replace link to its name (a rename that never overwrites), then the
    /// directory sync. An existing document of that name is a refusal.
    pub fn atomic(&self, name: &str, doc: &Value) -> Result<String> {
        atomic(&self.dir, name, doc)
    }
}

pub fn atomic(dir: &Path, name: &str, doc: &Value) -> Result<String> {
        let raw = encode(doc)?;
        ensure!(raw.len() <= 65536, "control document");
        let tmp = dir.join(format!(".{name}.tmp"));
        let mut f = OpenOptions::new().write(true).create_new(true).mode(0o400).open(&tmp)?;
        f.write_all(&raw)?;
        #[cfg(all(test, feature = "i1"))]
        if name == "proxy.observed" { observation_probe(dir, false)?; }
        f.sync_all()?;
        let linked = std::fs::hard_link(&tmp, dir.join(name));
        std::fs::remove_file(&tmp)?;
        linked?;
        #[cfg(all(test, feature = "i1"))]
        if name == "proxy.observed" { observation_probe(dir, true)?; }
        File::open(dir)?.sync_all()?;
        Ok(sha256(&raw))
}

impl Participant {

    /// The release lock for `poll`. A participant with a native reservation
    /// polls without blocking: a busy lock reads as `Pending`, so the role keeps
    /// looking for its extension while the launcher holds the lock and waits for
    /// the acknowledgements. The proxy observer also polls without blocking.
    fn polling(&self, look: impl FnOnce() -> Result<Poll>) -> Result<Poll> {
        if self.native.is_none() && self.role!="proxy" { return self.locked(look); }
        let lock = OpenOptions::new().create(true).append(true).open(self.dir.join("release.lock"))?;
        match lock.try_lock() {
            Ok(()) => look(),
            Err(std::fs::TryLockError::WouldBlock) => Ok(Poll::Pending),
            Err(std::fs::TryLockError::Error(e)) => Err(e.into()),
        }
    }

    /// Lock-free, before every poll until the release is observed: apply the
    /// launcher's `<role>.extend` once and acknowledge it as `<role>.extended`.
    /// `Ok(true)` once acknowledged, `Ok(false)` while none is to be applied.
    /// A publication already present means the acknowledgement can no longer
    /// precede it: the extension is not applied and production refuses.
    /// A malformed or mismatched document, or a failed application, is a
    /// defect and is not acknowledged.
    pub fn extension(&mut self, apply: impl FnOnce(u64) -> Result<()>) -> Result<bool> {
        let Some(native) = self.native else { return Ok(false) };
        if self.extended.is_some() { return Ok(true); }
        let path = self.dir.join(format!("{}.extend", self.role));
        if !path.try_exists()? { return Ok(false); }
        if self.exists("withheld")? || self.exists("release.staged")? || self.exists("release.json")? { return Ok(false); }
        ensure!(native.media > native.budget, "extension for a role that needs none");
        let doc = canonical(&std::fs::read(&path)?)?;
        let body = doc.as_object().context("extension")?;
        let mut keys: Vec<&str> = body.keys().map(String::as_str).collect();
        keys.sort_unstable();
        ensure!(keys == ["from_B", "ledger", "role", "run", "to_B"], "extension fields");
        ensure!(body["role"] == self.role.as_str(), "extension role");
        ensure!(body["run"] == self.run.as_str(), "extension run");
        ensure!(body["from_B"].as_u64() == Some(native.budget), "extension from");
        ensure!(body["to_B"].as_u64() == Some(native.media), "extension to");
        let ledger = body["ledger"].as_str().filter(|l| hex64(l)).context("extension ledger")?.to_string();
        let requested = (self.clock)();
        let window = self.t0 - 1_500_000 ..= self.t0 - 1_150_000;
        if !window.contains(&requested) || self.exists("withheld")? ||
            self.exists("release.staged")? || self.exists("release.json")? { return Ok(false); }
        self.decision.healthy(false)?;
        apply(native.media)?;
        let at = (self.clock)();
        ensure!(at >= requested && window.contains(&at), "late extension application");
        ensure!(!self.exists("withheld")? && !self.exists("release.staged")? &&
            !self.exists("release.json")? && canonical(&std::fs::read(&path)?)? == doc, "extension superseded");
        let ack = json!({"role": self.role, "run": self.run, "to_B": native.media, "ledger": ledger, "at": at});
        let digest=self.atomic(&format!("{}.extended", self.role), &ack)?;
        self.extended = Some((sha256(&encode(&doc)?),digest));
        Ok(true)
    }

    /// Live generations and grants by B+18 s, under the common lock. `Ok(None)`
    /// is an ordinary late participant (after B+18 s, an existing withholding
    /// or this role's recorded revocation); every other refusal is a defect.
    pub fn ready(&mut self, generations: &BTreeMap<String, u64>, grants: &[[u64; 4]]) -> Result<Option<String>> {
        let made = self.locked(|| {
            ensure!(!self.exists("release.json")? && !self.exists("release.staged")?, "publication before ready");
            ensure!(self.ready.is_none() && !self.exists(&format!("{}.ready", self.role))?, "ready twice");
            ensure!(!generations.is_empty() && generations.values().all(|&g| (1..1 << 63).contains(&g)), "bindings");
            // One grant per session; the proxy holds no session and carries none.
            ensure!(grants.is_empty() == (self.role == "proxy") && grants.iter().all(|g| *g == GRANT), "grants");
            let at = (self.clock)();
            ensure!(self.b() <= at, "ready before B");
            if self.exists("withheld")? || self.exists(&format!("{}.revoked", self.role))? { return Ok(None); }
            if at > self.t0 - 2_000_000 { return Ok(None); }
            self.decision.healthy(false)?;
            let mut doc = self.meta();
            doc.insert("role".into(), json!(self.role));
            doc.insert("at".into(), json!(at));
            doc.insert("generations".into(), json!(generations));
            doc.insert("grants".into(), json!(grants));
            Ok(Some(self.atomic(&format!("{}.ready", self.role), &Value::Object(doc))?))
        })?;
        if let Some(sha) = &made {
            self.ready = Some(Ready { sha: sha.clone(), generations: generations.clone(), grants: grants.to_vec() });
        }
        Ok(made)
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
        let refs = self.references()?;
        // The publication must name the ready document this participant wrote.
        let own = self.ready.as_ref().map(|r| r.sha.as_str()).context("release without this role's ready")?;
        ensure!(refs.get(&self.role).map(String::as_str) == Some(own), "release of another ready document");
        let mut expected = self.meta();
        expected.insert("ready".into(), json!(refs));
        expected.insert("at".into(), json!(at));
        expected.insert("quota".into(), quota);
        ensure!(body == expected, "release document");
        Ok((id, at))
    }

    /// The exposed publication is the staged document itself (one inode).
    fn staged(&self) -> Result<()> {
        use std::os::unix::fs::MetadataExt;
        let (a, b) = (std::fs::metadata(self.dir.join("release.json"))?, std::fs::metadata(self.dir.join("release.staged"))?);
        ensure!((a.dev(), a.ino()) == (b.dev(), b.ino()), "publication inode");
        Ok(())
    }

    /// Observe a publication by t0-250 ms, or a withholding. Never both, never
    /// after a zero-production seal, a previous withholding or an observation.
    pub fn poll(&mut self) -> Result<Poll> {
        ensure!(self.observed.is_none(), "observed twice");
        ensure!(!self.withheld, "observed after a withholding");
        let mut observed_sha=None;
        let seen = self.polling(|| {
            ensure!(!self.exists(&format!("{}.closed", self.role))?, "sealed zero production");
            if self.exists("release.json")? {
                ensure!(!self.exists("withheld")?, "release and withholding");
                self.staged()?;
                let (id, at) = self.verify_release(&std::fs::read(self.dir.join("release.json"))?)?;
                let stamp = (self.clock)();
                ensure!(at <= stamp && stamp <= self.t0 - 250_000, "release observation");
                self.decision.observed(at,stamp,self.t0-1_000_000)?;
                observed_sha=Some(self.atomic(&format!("{}.observed", self.role), &json!({"at": stamp, "release": id}))?);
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
        })?;
        match &seen {
            Poll::Released(g) => {self.observed = Some(g.release.clone()); self.observed_sha=observed_sha;}
            Poll::Withheld => self.withheld = true,
            Poll::Pending => {}
        }
        Ok(seen)
    }

    /// This role's recorded revocation: `Some(true)` when it names one of this
    /// role's ready generations after publication (a proved post-commit
    /// terminal), `Some(false)` otherwise.
    pub fn revocation(&self) -> Result<Option<bool>> {
        let path = self.dir.join(format!("{}.revoked", self.role));
        if !path.try_exists()? { return Ok(None); }
        let doc = canonical(&std::fs::read(path)?)?;
        let binding = doc["binding"].as_str().context("revoked binding")?;
        let named = self.ready.as_ref().and_then(|r| r.generations.get(binding)).copied();
        Ok(Some(doc["post"] == true && named.is_some() && doc["generation"].as_u64() == named))
    }

    /// Under the interlock at the instant production starts: the observed
    /// release is still the only publication, no withholding, no revocation,
    /// and every live generation and grant equals this role's ready document.
    pub fn start(&self, grant: &Grant, readback: impl FnOnce() -> std::result::Result<Readback, Unready>) -> Result<Start> {
        self.locked(|| {
            let ready = self.ready.as_ref().context("no ready")?;
            ensure!(self.observed.as_deref() == Some(grant.release()) && grant.t0 == self.t0 && grant.due((self.clock)()),
                "production before an observed due release");
            ensure!(self.native.is_none_or(|n| n.media == n.budget) || self.extended.is_some(),
                "production without an acknowledged native extension");
            ensure!(!self.exists("withheld")?, "release and withholding");
            let raw = std::fs::read(self.dir.join("release.json"))?;
            self.staged()?;
            ensure!(self.verify_release(&raw)?.0 == grant.release(), "release replaced");
            let digest=|suffix:&str|->Result<String>{
                let bytes=std::fs::read(self.dir.join(format!("{}.{suffix}",self.role)))?;
                ensure!(bytes.len()<=65536,"oversize control document");
                Ok(sha256(&bytes))
            };
            ensure!(self.observed_sha.as_ref()==Some(&digest("observed")?), "observation changed");
            if let Some((request,ack))=&self.extended{
                ensure!(digest("extend")?==*request && digest("extended")?==*ack, "extension changed");
            }else{
                ensure!(!self.exists(&format!("{}.extend",self.role))? &&
                    !self.exists(&format!("{}.extended",self.role))?, "unexpected extension");
            }
            if let Some(proved) = self.revocation()? {
                ensure!(proved, "revocation does not match the ready generations");
                return Ok(Start::Revoked);
            }
            match readback() {
                Ok((generations, grants)) => {
                    ensure!(generations == ready.generations && grants == ready.grants, "generation change");
                    self.decision.healthy(true)?;
                    Ok(Start::Go)
                }
                Err(Unready::Unlive(e) | Unready::Defect(e)) => Err(e.context("binding not live at production start")),
            }
        })
    }

    /// Zero-production seal for a participant that never observed a release.
    pub fn close_generator(&self, cause: &str) -> Result<()> {
        ensure!(["withheld", "bind", "handshake", "setup"].contains(&cause), "cause");
        self.locked(|| {
            ensure!(self.observed.is_none() && !self.exists(&format!("{}.observed", self.role))?, "already released");
            ensure!(!self.exists("release.json")? && !self.exists(&format!("{}.end", self.role))?, "contradictory close");
            self.atomic(&format!("{}.closed", self.role), &json!({"run": self.run, "role": self.role,
                "at": (self.clock)(), "generated": 0, "released": false, "cause": cause}))?;
            Ok(())
        })
    }

    /// Participant terminal record after an observed release.
    pub fn end(&self, grant: &Grant, generated: u64, through: Option<u64>) -> Result<()> {
        ensure!(self.observed.as_deref() == Some(grant.release()) && grant.t0 == self.t0, "unreleased end");
        let at = (self.clock)();
        ensure!(!self.exists(&format!("{}.closed",self.role))?, "already closed");
        ensure!(through.is_some() == (self.role != "proxy" && generated > 0)
            && through.is_none_or(|t| (self.t0..=at).contains(&t)), "generation timestamp");
        let mut doc = json!({"run": self.run, "role": self.role, "at": at, "released": true,
            "generated": generated});
        if let Some(t) = through { doc["through_us"] = json!(t); }
        self.atomic(&format!("{}.end", self.role), &doc)?;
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
        decision::init(&d);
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
        let mut p = participant(&d, "v0");
        let g = BTreeMap::from([("0/session".to_string(), 3u64), ("clock".to_string(), 1)]);
        set(T0 - 1_999_999);
        assert_eq!(p.ready(&g, &[GRANT]).unwrap(), None, "late ready is ordinary: no document");
        set(T0 - 2_000_000);
        assert!(p.ready(&g, &[[16384, 16384, 16384, 100]]).is_err());
        let sha = p.ready(&g, &[GRANT]).unwrap().unwrap();
        let raw = std::fs::read(d.join("v0.ready")).unwrap();
        assert_eq!(sha, sha256(&raw));
        // Same digest as i1.common.encode of the same document in Python.
        assert_eq!(sha, "f9f8c3b71b32bf74f360a7f57f5190b638b00ffe0b56d6796b94801bad143885");
        assert_eq!(raw, encode(&json!({"at": T0 - 2_000_000, "generations": {"0/session": 3, "clock": 1},
            "grants": [GRANT], "manifest": "cd".repeat(32), "role": "v0", "run": RUN, "t0": T0,
            "version": VERSION})).unwrap());
        std::fs::remove_dir_all(d.parent().unwrap()).unwrap();
    }

    /// The launcher's exclusive exposure: stage, then hard-link the publication.
    fn publish(d: &Path, at: u64, tamper: bool) -> String {
        let mut refs = BTreeMap::new();
        for r in ["relay", "v0"] { refs.insert(r, sha256(&std::fs::read(d.join(format!("{r}.ready"))).unwrap())); }
        let mut doc = json!({"run": RUN, "t0": T0, "manifest": "cd".repeat(32), "version": VERSION,
            "ready": refs, "at": at, "quota": {"checked": true}});
        let id = sha256(&encode(&doc).unwrap());
        doc["id"] = json!(if tamper { "00".repeat(32) } else { id.clone() });
        std::fs::write(d.join("release.staged"), encode(&doc).unwrap()).unwrap();
        decision::publish(d,at);
        id
    }
    fn withhold(d: &Path, at: u64) {
        let w = json!({"run": RUN, "t0": T0, "manifest": "cd".repeat(32), "version": VERSION, "at": at});
        std::fs::write(d.join("withheld"), encode(&w).unwrap()).unwrap();
    }

    #[test]
    fn observe_release() {
        let d = dir();
        let mut v0 = participant(&d, "v0");
        let mut relay = participant(&d, "relay");
        set(T0 - 3_000_000);
        let g = BTreeMap::from([("clock".to_string(), 1u64)]);
        v0.ready(&g, &[GRANT]).unwrap().unwrap();
        relay.ready(&g, &[GRANT]).unwrap().unwrap();
        assert!(matches!(v0.poll().unwrap(), Poll::Pending));
        let id = publish(&d, T0 - 1_000_000, false);
        set(T0 - 250_000 + 1);
        assert!(v0.poll().is_err());
        set(T0 - 250_000);
        let Poll::Released(grant) = v0.poll().unwrap() else { panic!("release") };
        assert_eq!(grant.release(), id);
        assert!(!grant.due(T0 - 1) && grant.due(T0));
        let live = || Ok((BTreeMap::from([("clock".to_string(), 1u64)]), vec![GRANT]));
        assert!(v0.start(&grant, live).is_err(), "production start before t0");
        assert!(v0.close_generator("withheld").is_err());
        set(T0);
        assert_eq!(v0.start(&grant, live).unwrap(), Start::Go);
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
            let mut relay = participant(&d, "relay");
            set(T0 - 3_000_000);
            let g = BTreeMap::from([("clock".to_string(), 1u64)]);
            v0.ready(&g, &[GRANT]).unwrap().unwrap();
            relay.ready(&g, &[GRANT]).unwrap().unwrap();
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
        let mut relay = participant(&d, "relay");
        set(T0 - 3_000_000);
        let g = BTreeMap::from([("clock".to_string(), 1u64)]);
        v0.ready(&g, &[GRANT]).unwrap().unwrap();
        relay.ready(&g, &[GRANT]).unwrap().unwrap();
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
        // Another run's withholding is refused.
        let d = dir();
        let mut v0 = participant(&d, "v0");
        set(T0 - 1_900_000);
        let mut w = json!({"run": "00000000000000a2", "t0": T0, "manifest": "cd".repeat(32), "version": VERSION, "at": T0 - 1_900_000});
        std::fs::write(d.join("withheld"), encode(&w).unwrap()).unwrap();
        assert!(v0.poll().is_err());
        std::fs::remove_dir_all(d.parent().unwrap()).unwrap();
        let d = dir();
        let mut v0 = participant(&d, "v0");
        w["run"] = json!(RUN);
        std::fs::write(d.join("withheld"), encode(&w).unwrap()).unwrap();
        assert!(matches!(v0.poll().unwrap(), Poll::Withheld));
        assert!(v0.close_generator("crashed").is_err());
        v0.close_generator("withheld").unwrap();
        let closed: Value = serde_json::from_slice(&std::fs::read(d.join("v0.closed")).unwrap()).unwrap();
        assert_eq!((closed["generated"].as_u64(), closed["released"].as_bool()), (Some(0), Some(false)));
        assert!(v0.poll().is_err(), "no observation after a withholding");
        std::fs::remove_dir_all(d.parent().unwrap()).unwrap();
    }

    /// F3: no grant without this participant's own ready, a staged single
    /// publication and a consistent terminal state.
    #[test]
    fn poll_requires_local_ready() {
        for which in ["fresh_instance", "empty", "replaced", "no_staged", "different_inode", "closed", "withheld", "both_after_poll", "control"] {
            set(T0 - 3_000_000);
            let d = dir();
            let mut p = participant(&d, "v0");
            let g = BTreeMap::from([("0/session".into(), 7)]);
            if which == "empty" {
                for r in ["relay", "v0"] { std::fs::write(d.join(format!("{r}.ready")), b"{}\n").unwrap(); }
            } else {
                participant(&d, "relay").ready(&g, &[GRANT]).unwrap().unwrap();
                p.ready(&g, &[GRANT]).unwrap().unwrap();
                if which == "fresh_instance" { p = participant(&d, "v0"); }
                if which == "replaced" {
                    // Another document under this role's name: not the ready it wrote.
                    let mut doc: Value = serde_json::from_slice(&std::fs::read(d.join("v0.ready")).unwrap()).unwrap();
                    doc["generations"]["0/session"] = json!(8);
                    std::fs::remove_file(d.join("v0.ready")).unwrap();
                    std::fs::write(d.join("v0.ready"), encode(&doc).unwrap()).unwrap();
                }
            }
            if which == "closed" { p.close_generator("setup").unwrap(); }
            if which == "withheld" { withhold(&d, clock()); }
            if which == "both_after_poll" {
                withhold(&d, clock());
                assert!(matches!(p.poll().unwrap(), Poll::Withheld));
                std::fs::remove_file(d.join("withheld")).unwrap();
            }
            publish(&d, T0 - 1_000_000, false);
            if which == "no_staged" { std::fs::remove_file(d.join("release.staged")).unwrap(); }
            if which == "different_inode" {
                let raw = std::fs::read(d.join("release.staged")).unwrap();
                std::fs::remove_file(d.join("release.staged")).unwrap();
                std::fs::write(d.join("release.staged"), raw).unwrap();
            }
            set(T0 - 900_000);
            let issued = matches!(p.poll(), Ok(Poll::Released(_)));
            assert_eq!(issued, which == "control", "grant for {which}");
            assert_eq!(d.join("v0.observed").exists(), which == "control", "observation for {which}");
            std::fs::remove_dir_all(d.parent().unwrap()).unwrap();
        }
    }

    // ---- stage driver (`run`) over fake stages, with a shared clock the
    // launcher thread advances. Tests on this clock hold SERIAL.
    static CLK: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
    static SERIAL: std::sync::Mutex<()> = std::sync::Mutex::new(());
    fn serial() -> std::sync::MutexGuard<'static, ()> { SERIAL.lock().unwrap_or_else(|e| e.into_inner()) }
    fn aclock() -> u64 { CLK.load(std::sync::atomic::Ordering::SeqCst) }
    fn aset(t: u64) { CLK.store(t, std::sync::atomic::Ordering::SeqCst) }

    #[derive(Default)]
    struct Fake { calls: Vec<String>, setup: Option<Option<&'static str>>, arm: Option<Option<&'static str>>, defect: bool }
    impl Stages for Fake {
        fn setup(&mut self, _: &Participant) -> std::result::Result<(), Refusal> {
            self.calls.push("setup".into());
            match self.setup { Some(cause) => Err((cause, anyhow::anyhow!("refused"))), None => Ok(()) }
        }
        fn arm(&mut self, dir: &Path) -> std::result::Result<(), Refusal> {
            self.calls.push("arm".into());
            assert!(!dir.join("v0.ready").exists());
            match self.arm { Some(cause) => Err((cause, anyhow::anyhow!("not armed"))), None => Ok(()) }
        }
        fn readback(&mut self) -> std::result::Result<Readback, Unready> {
            self.calls.push("readback".into());
            if self.defect { return Err(Unready::Defect(anyhow::anyhow!("no readback"))); }
            Ok((BTreeMap::from([("clock".to_string(), 1u64)]), vec![GRANT]))
        }
        fn produce(&mut self, grant: &Grant) -> Result<(u64, Option<u64>)> {
            assert!(grant.due(aclock()) && aclock() >= T0, "produce before t0");
            self.calls.push(format!("produce {}", &grant.release()[..8]));
            Ok((5, Some(aclock())))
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
                withhold(&d, T0 - 1_900_000);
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
                withhold(&d, T0 - 1_000_000);
            }
        })
    }

    fn driven(fake: Fake, publish_it: bool, ready_at: u64) -> (Result<()>, Vec<String>, PathBuf) {
        let d = dir();
        let mut a = base();
        a[2] = "relay".into();
        a[9] = "6".into();
        let mut relay = Participant::new(&Descriptor::parse(&a, T0 - LEAD, &["relay", "v0"]).unwrap(),
            vec!["relay".into(), "v0".into()], &d, aclock).unwrap();
        aset(T0 - 3_000_000);
        relay.ready(&BTreeMap::from([("clock".to_string(), 1u64)]), &[GRANT]).unwrap().unwrap();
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
        let _serial = serial();
        // Released: setup, arm, readback, ready, observe, generation only when due and live, end, finish.
        let (r, calls, d) = driven(Fake::default(), true, T0 - 3_000_000);
        assert!(r.is_ok(), "released run: {r:?}");
        let id = load(&d.join("release.json"))["id"].as_str().unwrap().to_string();
        assert_eq!(calls, vec!["setup".to_string(), "arm".into(), "readback".into(), "readback".into(),
            format!("produce {}", &id[..8]), "finish true".into()]);
        let end = load(&d.join("v0.end"));
        assert_eq!((end["generated"].as_u64(), end["through_us"].as_u64(), end["released"].as_bool()),
            (Some(5), Some(T0), Some(true)));
        assert!(!d.join("v0.closed").exists());
        std::fs::remove_dir_all(d.parent().unwrap()).unwrap();

        // Withheld after ready: no grant, no production, zero-production seal after the finish.
        let (r, calls, d) = driven(Fake::default(), false, T0 - 3_000_000);
        r.unwrap();
        assert_eq!(calls, ["setup", "arm", "readback", "finish false"]);
        assert!(d.join("v0.closed").exists(), "zero-production seal on a withholding");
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

        // A setup defect is unsealed.
        let (r, calls, d) = driven(Fake { setup: Some(None), ..Fake::default() }, false, T0 - 3_000_000);
        assert!(r.is_err(), "setup defect returned success");
        assert_eq!(calls, ["setup", "finish false"]);
        assert!(!d.join("v0.closed").exists(), "defect sealed as an ordinary cause");
        std::fs::remove_dir_all(d.parent().unwrap()).unwrap();

        // A defect (no readback) is unsealed and never ready.
        let (r, calls, d) = driven(Fake { defect: true, ..Fake::default() }, false, T0 - 3_000_000);
        assert!(r.is_err());
        assert_eq!(calls, ["setup", "arm", "readback", "finish false"]);
        assert!(!d.join("v0.ready").exists() && !d.join("v0.closed").exists());
        std::fs::remove_dir_all(d.parent().unwrap()).unwrap();

        // Late ready: refused by the protocol, closed only by the withholding.
        let (r, calls, d) = driven(Fake::default(), false, T0 - 1_999_999);
        r.unwrap();
        assert_eq!(calls, ["setup", "arm", "readback", "finish false"]);
        assert!(!d.join("v0.ready").exists());
        assert_eq!(load(&d.join("v0.closed"))["cause"], "withheld");
        std::fs::remove_dir_all(d.parent().unwrap()).unwrap();
    }

    /// Stages over a real wiring `Link`: arm and readback are the interlock's own.
    struct Check { which: &'static str, link: std::sync::Arc<moq_transport::session::wiring::Link>, produced: usize, finished: usize }
    impl Stages for Check {
        fn setup(&mut self, _: &Participant) -> std::result::Result<(), Refusal> {
            match self.which {
                "bind" | "finish_fails" => Err((Some("bind"), anyhow::anyhow!("ordinary bind"))),
                "panic" => panic!("synthetic setup panic"),
                _ => Ok(()),
            }
        }
        fn arm(&mut self, d: &Path) -> std::result::Result<(), Refusal> {
            self.link.arm_release_i2(d, 7).map_err(|e| (None, anyhow::anyhow!(e))).inspect(|_| if self.which == "pre_revoke" { self.link.revoke("setup") })
        }
        fn readback(&mut self) -> std::result::Result<Readback, Unready> {
            if !self.link.live() || self.which == "unlive_no_record" { return Err(Unready::Unlive(anyhow::anyhow!("revoked"))); }
            let (_, key, generation) = self.link.release_readback().map_err(|e| Unready::Defect(anyhow::anyhow!(e)))?;
            let generation = if self.which == "zero_generation" { 0 } else { generation };
            let changed = if self.which == "generation_change" && aclock() >= T0 { 8 } else { generation };
            Ok((BTreeMap::from([(key, changed), ("clock".into(), 1)]), vec![GRANT]))
        }
        fn produce(&mut self, g: &Grant) -> Result<(u64, Option<u64>)> {
            assert!(g.due(aclock()));
            self.produced += 1;
            if self.which == "production_panic" { panic!("post observation"); }
            Ok((1, Some(aclock())))
        }
        fn finish(&mut self, entered: bool) -> Result<()> {
            if self.which == "production_panic" && !entered { bail!("lost observation"); }
            self.finished += 1;
            if self.which == "finish_fails" { bail!("synthetic finish failure") }
            Ok(())
        }
    }
    fn check(d: &Path, which: &'static str) -> (Participant, Check) {
        let mut p = participant(d, "v0");
        p.clock = aclock;
        let link = moq_transport::session::wiring::Observer::new(0xa1, aclock, std::sync::Arc::new(|_| {}))
            .link(false, Some(0), "127.0.0.1:1".parse().unwrap(), T0 + 4_000_000).unwrap();
        (p, Check { which, link, produced: 0, finished: 0 })
    }
    fn waiter(path: PathBuf) {
        let limit = std::time::Instant::now() + Duration::from_secs(3);
        while !path.exists() { assert!(std::time::Instant::now() < limit, "waiting for {path:?}"); std::thread::sleep(Duration::from_millis(1)) }
    }

    /// F1: an ordinary refusal whose finish fails is a defect: no ordinary seal.
    #[test]
    fn refusal_finish_failure() {
        let _serial = serial();
        aset(T0 - 3_000_000);
        let d = dir();
        let (mut p, mut s) = check(&d, "finish_fails");
        let r = run(&mut p, &mut s);
        assert!(r.is_err(), "ordinary refusal with a failed finish returned success");
        let text = format!("{:#}", r.as_ref().unwrap_err());
        assert!(text.contains("synthetic finish failure") && text.contains("ordinary bind"), "both errors: {text}");
        assert!(!d.join("v0.closed").exists(), "ordinary seal after a failed finish");
        assert_eq!(s.finished, 1);
        // Control: the same refusal with a clean finish is sealed with its cause.
        let d = dir();
        let (mut p, mut s) = check(&d, "bind");
        run(&mut p, &mut s).unwrap();
        assert_eq!(load(&d.join("v0.closed"))["cause"], "bind");
    }

    /// F10: a terminal write failure or a setup panic still finishes exactly once, and is never ordinary.
    #[test]
    fn terminal_failures_finish() {
        let _serial = serial();
        for which in ["withheld_io", "panic"] {
            aset(T0 - 3_000_000);
            let d = dir();
            let (mut p, mut s) = check(&d, if which == "panic" { "panic" } else { "ok" });
            if which == "withheld_io" {
                withhold(&d, aclock());
                std::fs::create_dir(d.join("v0.closed")).unwrap();
            }
            let r = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| run(&mut p, &mut s)));
            assert_eq!(s.finished, 1, "finish once after {which}");
            assert!(matches!(r, Ok(Err(_))), "{which}: an error, not a panic or success");
            assert_eq!(s.produced, 0);
        }
    }

    /// F14: a ready defect is never a successful withholding.
    #[test]
    fn ready_defect_not_withheld() {
        let _serial = serial();
        aset(T0 - 3_000_000);
        let d = dir();
        let (mut p, mut s) = check(&d, "zero_generation");
        withhold(&d, aclock());
        let r = run(&mut p, &mut s);
        assert!(r.is_err() && !d.join("v0.closed").exists(), "ready defect sealed as withheld: {r:?}");
        assert!(!d.join("v0.ready").exists());
        // Control: a late but sound participant is closed by the withholding.
        aset(T0 - 1_500_000);
        let d = dir();
        let (mut p, mut s) = check(&d, "ok");
        withhold(&d, aclock());
        run(&mut p, &mut s).unwrap();
        assert_eq!(load(&d.join("v0.closed"))["cause"], "withheld");
    }

    /// F2: revocation, generation change or withholding after the observation stops production.
    #[test]
    fn production_start_recheck() {
        let _serial = serial();
        for which in ["control", "post_revoke", "foreign_revoke", "generation_change", "withhold_after_observe", "end_error"] {
            let d = dir();
            let (mut p, mut s) = check(&d, which);
            set(T0 - 3_000_000);
            aset(clock());
            participant(&d, "relay").ready(&BTreeMap::from([("0/session".into(), 11)]), &[GRANT]).unwrap().unwrap();
            if which == "end_error" { std::fs::create_dir(d.join("v0.end")).unwrap(); }
            let q = d.clone();
            let link = s.link.clone();
            let other = std::thread::spawn(move || {
                waiter(q.join("v0.ready"));
                aset(T0 - 1_000_000);
                publish(&q, aclock(), false);
                waiter(q.join("v0.observed"));
                aset(T0 - 500_000);
                if which == "post_revoke" {
                    link.revoke("end");
                    assert_eq!(load(&q.join("v0.revoked"))["post"], true);
                }
                if which == "foreign_revoke" {
                    // A revocation record naming a generation this role never readied.
                    let doc = json!({"at": aclock(), "binding": "0/session", "generation": 9, "post": true});
                    std::fs::write(q.join("v0.revoked"), encode(&doc).unwrap()).unwrap();
                }
                if which == "withhold_after_observe" { withhold(&q, aclock()); }
                aset(T0);
            });
            let r = run(&mut p, &mut s);
            other.join().unwrap();
            let produced = if which == "control" || which == "end_error" { 1 } else { 0 };
            assert_eq!(s.produced, produced, "production for {which}");
            assert_eq!(s.finished, 1, "finish for {which}");
            assert_eq!(r.is_ok(), matches!(which, "control" | "post_revoke"), "{which}: {r:?}");
            if which != "end_error" {
                let end = load(&d.join("v0.end"));
                assert_eq!((end["generated"].as_u64(), end["released"].as_bool()), (Some(produced as u64), Some(true)), "{which}");
            }
        }
    }

    #[test]
    fn w8_a15_panic_after_observation() {
        let _serial = serial();
        let d = dir();
        set(T0-3_000_000);
        aset(clock());
        let (mut p,mut s) = check(&d,"production_panic");
        participant(&d,"relay").ready(&BTreeMap::from([("clock".into(),1)]),&[GRANT]).unwrap();
        let l=launcher(d.clone(),true);
        let e=run(&mut p,&mut s).unwrap_err();
        l.join().unwrap();
        assert!(format!("{e:#}").contains("post observation"));
        assert_eq!((s.produced,s.finished),(1,1),"panic requires finish(true) once");
        assert!(!d.join("v0.closed").exists() && !d.join("v0.end").exists());
    }
    #[test]
    fn w8_a02_atomic_ready() {
        let d=dir();
        let mut p=participant(&d,"v0");
        set(T0-2_000_000);
        // Same exclusive staging name as extended. A staging collision must not expose ready.
        File::create_new(d.join(".v0.ready.tmp")).unwrap();
        let r=p.ready(&BTreeMap::from([("clock".into(),1)]),&[GRANT]);
        assert!(r.is_err() && !d.join("v0.ready").exists(),"ready visible despite staging failure");
    }
    #[test]
    fn w8_a01_start_evidence(){
        for file in ["v0.ready","v0.extend","v0.extended","v0.observed","release.json"]{
            let d=dir();
            let mut p=participant(&d,"v0");
            p.native=Some(Native{budget:SETUP,media:MEDIA});
            let g=BTreeMap::from([("clock".into(),1)]);
            set(T0-3_000_000);
            p.ready(&g,&[GRANT]).unwrap();
            participant(&d,"relay").ready(&g,&[GRANT]).unwrap();
            set(T0-1_200_000);
            put(&d,"v0.extend",&encode(&extend_body()).unwrap());
            assert!(p.extension(|_|Ok(())).unwrap());
            set(T0-1_000_000);
            publish(&d,clock(),false);
            let Poll::Released(grant)=p.poll().unwrap() else{panic!("grant")};
            set(T0);
            let mut doc=load(&d.join(file));
            doc["changed"]=json!(true);
            std::fs::remove_file(d.join(file)).unwrap();
            put(&d,file,&encode(&doc).unwrap());
            assert!(p.start(&grant,||Ok((g,vec![GRANT]))).is_err(),"production after changed {file}");
        }
    }
    #[test]
    fn w8_a03_ack_boundary() {
        for (at,withheld,ok) in [(T0-1_149_999,false,false),(T0-1_150_000,false,true),(T0-1_150_001,false,true),
            (T0-1_500_001,false,false),(T0-1_300_000,true,false)] {
            let d=dir();
            let mut p=participant(&d,"v0");
            p.native=Some(Native{budget:SETUP,media:MEDIA});
            set(T0-2_000_000);
            p.ready(&BTreeMap::from([("clock".into(),1)]),&[GRANT]).unwrap();
            set(at);
            put(&d,"v0.extend",&encode(&extend_body()).unwrap());
            if withheld {withhold(&d,at);}
            let mut applied=false;
            let _=p.extension(|_|{applied=true; Ok(())});
            assert_eq!((applied,d.join("v0.extended").exists()),(ok,ok),"ack at {at}");
        }
    }
    #[test]
    fn w8_a04_arm_before_revoke() {
        let _serial=serial();
        let d=dir();
        aset(T0-3_000_000);
        let (_,mut s)=check(&d,"pre_revoke");
        s.arm(&d).unwrap();
        assert!(d.join("v0.arm.0").exists(),"pre-ready revoke has no arm");
        let witness=load(&d.join("v0.arm.0"));
        let rev=load(&d.join("v0.revoked"));
        assert_eq!(witness,json!({"version":"mv.i2.arm.1","run":RUN,"role":"v0","generation":7,
            "binding":"0/session","at":aclock()}));
        assert_eq!(rev["post"],false);
        assert_eq!(rev["generation"],witness["generation"]);
        assert!(!d.join("v0.ready").exists());
    }
    #[test]
    fn w8_b01_descriptor_scope() {
        use std::os::{fd::AsRawFd,unix::net::UnixDatagram};
        let (s,_peer)=UnixDatagram::pair().unwrap();
        let mut a=base();
        a[2]="shared".into(); a[4]="lifecycle-B.v1".into(); a[6]="300".into();
        a.push(s.as_raw_fd().to_string());
        let parse=|v:&[String]|Descriptor::parse(v,T0-LEAD,&["shared","relay","v0"]);
        assert!(parse(&a).is_ok(),"B connected channel refused");
        let (stream,_)=std::os::unix::net::UnixStream::pair().unwrap();
        let unbound=UnixDatagram::unbound().unwrap();
        for bad in [stream.as_raw_fd(),unbound.as_raw_fd(),300,2] {
            a[12]=bad.to_string();
            assert!(parse(&a).is_err());
        }
        a[12]=s.as_raw_fd().to_string();
        a[2]="relay".into(); a[9]="301".into();
        assert!(parse(&a).is_ok());
        assert!(parse(&a[..12]).is_err());
        a[2]="v0".into(); a[9]="-1".into();
        assert!(parse(&a).is_err());
        a[2]="shared".into(); a[4]="lifecycle-A.v1".into();
        assert!(parse(&a).is_err());
    }
    // Export actual serializer bytes only into the explicitly selected golden directory.
    #[test]
    fn w8_golden_release() {
        let _serial=serial();
        let d=dir();
        let mut p=participant(&d,"v0");
        p.native=Some(Native{budget:SETUP,media:MEDIA});
        set(T0-3_000_000);
        let mut g=BTreeMap::from([("clock".to_string(),clock()),("resource".into(),101),("recorder".into(),102)]);
        for k in ["writer","0/session","0/publish_ok","0/sink"] {g.insert(k.into(),7);}
        for id in (0..=64).step_by(2) {g.insert(format!("0/{id}"),7);}
        p.ready(&g,&[GRANT]).unwrap();
        set(T0-1_150_000);
        put(&d,"v0.extend",&encode(&extend_body()).unwrap());
        assert!(p.extension(|_|Ok(())).unwrap());
        participant(&d,"relay").close_generator("bind").unwrap();
        let other=dir();
        aset(T0-3_000_000);
        let (_,mut s)=check(&other,"pre_revoke");
        s.arm(&other).unwrap();
        for name in ["v0.ready","v0.extended","relay.closed"] {
            golden(name,&std::fs::read(d.join(name)).unwrap());
        }
        for name in ["v0.arm.0","v0.revoked"] {
            golden(name,&std::fs::read(other.join(name)).unwrap());
        }
        let d=dir();
        set(T0-3_000_000);
        let mut p=participant(&d,"v0");
        p.ready(&g,&[GRANT]).unwrap();
        let mut relay=participant(&d,"relay");
        relay.ready(&BTreeMap::from([("clock".into(),1)]),&[GRANT]).unwrap();
        publish(&d,T0-1_000_000,false);
        set(T0-900_000);
        let Poll::Released(grant)=p.poll().unwrap() else {panic!("grant")};
        let Poll::Released(relay_grant)=relay.poll().unwrap() else {panic!("relay grant")};
        set(T0+1_450_000);
        assert!(p.end(&grant,30,None).is_err());
        assert!(p.end(&grant,30,Some(clock()+1)).is_err());
        p.end(&grant,30,Some(T0+966_666)).unwrap();
        set(T0+17_000_001);
        relay.end(&relay_grant,0,None).unwrap();
        for name in ["v0.observed","v0.end","relay.end"] {golden(name,&std::fs::read(d.join(name)).unwrap());}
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


    /// `ready`: ordinary late (an existing withholding or this role's
    /// revocation) versus defects (a publication before ready, a second ready).
    #[test]
    fn ready_ordinary_and_defects() {
        let g = BTreeMap::from([("0/session".to_string(), 3u64)]);
        for which in ["withheld", "revoked", "published", "twice"] {
            set(T0 - 3_000_000);
            let d = dir();
            let mut p = participant(&d, "v0");
            match which {
                "withheld" => withhold(&d, clock()),
                "revoked" => std::fs::write(d.join("v0.revoked"), encode(&json!({"at": 1, "binding": "0/session",
                    "generation": 3, "post": false})).unwrap()).unwrap(),
                "published" => std::fs::write(d.join("release.json"), b"{}\n").unwrap(),
                _ => { p.ready(&g, &[GRANT]).unwrap().unwrap(); }
            }
            let r = p.ready(&g, &[GRANT]);
            match which {
                "withheld" | "revoked" => assert_eq!(r.unwrap(), None, "ordinary late for {which}"),
                _ => assert!(r.is_err(), "ready defect accepted for {which}"),
            }
            if which != "twice" { assert!(!d.join("v0.ready").exists(), "ready document for {which}"); }
            std::fs::remove_dir_all(d.parent().unwrap()).unwrap();
        }
    }

    /// F2: at production start, a replaced publication or a failed live readback refuses.
    #[test]
    fn start_refusals() {
        for which in ["replaced", "unlive", "defect"] {
            set(T0 - 3_000_000);
            let d = dir();
            let mut v0 = participant(&d, "v0");
            let g = BTreeMap::from([("clock".to_string(), 1u64)]);
            v0.ready(&g, &[GRANT]).unwrap().unwrap();
            participant(&d, "relay").ready(&g, &[GRANT]).unwrap().unwrap();
            publish(&d, T0 - 1_000_000, false);
            set(T0 - 900_000);
            let Poll::Released(grant) = v0.poll().unwrap() else { panic!("release") };
            set(T0);
            if which == "replaced" {
                let mut doc = load(&d.join("release.json"));
                doc["id"] = json!("11".repeat(32));
                std::fs::remove_file(d.join("release.json")).unwrap();
                std::fs::write(d.join("release.json"), encode(&doc).unwrap()).unwrap();
            }
            let r = v0.start(&grant, || match which {
                "unlive" => Err(Unready::Unlive(anyhow::anyhow!("revoked"))),
                "defect" => Err(Unready::Defect(anyhow::anyhow!("io ended"))),
                _ => Ok((g.clone(), vec![GRANT])),
            });
            assert!(r.is_err(), "production start for {which}: {r:?}");
            std::fs::remove_dir_all(d.parent().unwrap()).unwrap();
        }
    }

    /// Before ready, a binding that is no longer live is ordinary only with
    /// this role's recorded revocation (then closed by the withholding).
    #[test]
    fn unlive_before_ready() {
        let _serial = serial();
        for which in ["pre_revoke", "unlive_no_record"] {
            aset(T0 - 3_000_000);
            let d = dir();
            let (mut p, mut s) = check(&d, which);
            withhold(&d, aclock());
            let r = run(&mut p, &mut s);
            assert!(!d.join("v0.ready").exists());
            if which == "pre_revoke" {
                assert!(r.is_ok(), "revoked before ready is an ordinary late participant: {r:?}");
                assert_eq!(load(&d.join("v0.closed"))["cause"], "withheld");
            } else {
                assert!(r.is_err() && !d.join("v0.closed").exists(), "unlive without a record sealed as ordinary");
            }
        }
    }

    // ---- native reservation extension (RECORD 6, decision 1)
    const SETUP: u64 = 2 << 20;
    const MEDIA: u64 = 6 << 20;
    const LEDGER: &str = "5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a";
    fn extend_body() -> Value { json!({"role": "v0", "run": RUN, "from_B": SETUP, "to_B": MEDIA, "ledger": LEDGER}) }
    /// The launcher's write: temporary file, then rename.
    fn put(d: &Path, name: &str, raw: &[u8]) {
        std::fs::write(d.join(format!(".{name}.launcher")), raw).unwrap();
        std::fs::rename(d.join(format!(".{name}.launcher")), d.join(name)).unwrap();
    }
    fn hold(d: &Path) -> File {
        let lock = OpenOptions::new().create(true).append(true).open(d.join("release.lock")).unwrap();
        lock.lock().unwrap();
        lock
    }
    fn appear(path: &Path, secs: u64, done: Option<&std::sync::atomic::AtomicBool>) -> bool {
        let limit = std::time::Instant::now() + Duration::from_secs(secs);
        while !path.exists() && std::time::Instant::now() < limit
            && !done.is_some_and(|f| f.load(std::sync::atomic::Ordering::SeqCst)) { std::thread::sleep(Duration::from_millis(1)); }
        path.exists()
    }

    /// Stages with a native reservation; `extend` records each application.
    struct Reserving { native: Native, extended: Vec<u64>, produced: usize, calls: Vec<String> }
    impl Reserving { fn new(media: u64) -> Self { Self { native: Native { budget: SETUP, media }, extended: vec![], produced: 0, calls: vec![] } } }
    impl Stages for Reserving {
        fn setup(&mut self, _: &Participant) -> std::result::Result<(), Refusal> { Ok(()) }
        fn arm(&mut self, _: &Path) -> std::result::Result<(), Refusal> { Ok(()) }
        fn readback(&mut self) -> std::result::Result<Readback, Unready> {
            Ok((BTreeMap::from([("clock".to_string(), 1u64)]), vec![GRANT]))
        }
        fn produce(&mut self, grant: &Grant) -> Result<(u64, Option<u64>)> {
            assert!(grant.due(aclock()));
            self.produced += 1;
            Ok((5, Some(aclock())))
        }
        fn finish(&mut self, released: bool) -> Result<()> { self.calls.push(format!("finish {released}")); Ok(()) }
        fn native(&self) -> Option<Native> { Some(self.native) }
        fn extend(&mut self, to: u64) -> Result<()> { self.extended.push(to); Ok(()) }
    }

    /// The launcher after both ready documents: `extend` is the `.extend` body to
    /// write (none: no extension), then either publish once the role acknowledged
    /// (holding the release lock from the `.extend` write through the publication,
    /// as `Interlock.commit` may) or withhold. A missing acknowledgement withholds.
    fn native_launcher(d: PathBuf, extend: Option<Value>, publish_it: bool, done: std::sync::Arc<std::sync::atomic::AtomicBool>) -> std::thread::JoinHandle<()> {
        std::thread::spawn(move || {
            if !appear(&d.join("v0.ready"), 10, Some(&done)) { return; }
            aset(T0 - 1_200_000);
            let lock = hold(&d);
            // The commit's precheck under the lock: a role polling now meets a busy lock.
            std::thread::sleep(Duration::from_millis(100));
            if let Some(body) = extend {
                put(&d, "v0.extend", &encode(&body).unwrap());
                if !appear(&d.join("v0.extended"), 3, Some(&done)) || !publish_it {
                    withhold(&d, aclock());
                    return;
                }
            } else if !publish_it {
                withhold(&d, aclock());
                return;
            }
            aset(T0 - 1_000_000);
            publish(&d, T0 - 1_000_000, false);
            drop(lock);
            if appear(&d.join("v0.observed"), 10, Some(&done)) {
                std::thread::sleep(Duration::from_millis(50));
                aset(T0);
            }
        })
    }
    fn native_driven(stages: Reserving, extend: Option<Value>, publish_it: bool) -> (Result<()>, Reserving, PathBuf) {
        let d = dir();
        aset(T0 - 3_000_000);
        let mut relay = participant(&d, "relay");
        relay.clock = aclock;
        relay.ready(&BTreeMap::from([("clock".to_string(), 1u64)]), &[GRANT]).unwrap().unwrap();
        let mut v0 = participant(&d, "v0");
        v0.clock = aclock;
        let done = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
        let l = native_launcher(d.clone(), extend, publish_it, done.clone());
        let mut stages = stages;
        let r = run(&mut v0, &mut stages);
        done.store(true, std::sync::atomic::Ordering::SeqCst);
        l.join().unwrap();
        (r, stages, d)
    }

    /// Applied and acknowledged before the publication (the launcher holds the
    /// release lock while it waits), then production.
    #[test]
    fn extension_acknowledged_then_produced() {
        let _serial = serial();
        let (r, s, d) = native_driven(Reserving::new(MEDIA), Some(extend_body()), true);
        assert!(r.is_ok() && s.extended == [MEDIA] && s.produced == 1, "extension and production: {r:?} {:?} {}", s.extended, s.produced);
        let ack = std::fs::read(d.join("v0.extended")).unwrap();
        let at = load(&d.join("v0.extended"))["at"].as_u64().unwrap();
        assert_eq!(ack, encode(&json!({"role": "v0", "run": RUN, "to_B": MEDIA, "ledger": LEDGER, "at": at})).unwrap(), "acknowledgement");
        assert_eq!(load(&d.join("v0.end"))["generated"], 5);
        assert!(!d.join("v0.closed").exists() && !d.join(".v0.extended.tmp").exists());
    }

    /// A required extension never acknowledged: the release observed first
    /// stops production as a fault (end with zero generated, no seal, an error).
    #[test]
    fn release_without_extension_faults() {
        let _serial = serial();
        let (r, s, d) = native_driven(Reserving::new(MEDIA), None, true);
        let text = r.as_ref().err().map(|e| format!("{e:#}")).unwrap_or_default();
        assert!(r.is_err() && s.produced == 0 && text.contains("acknowledged native extension"), "production without the extension: {r:?}");
        assert!(s.extended.is_empty() && s.calls == ["finish true"] && !d.join("v0.extended").exists() && !d.join("v0.closed").exists());
        let end = load(&d.join("v0.end"));
        assert_eq!((end["generated"].as_u64(), end["released"].as_bool()), (Some(0), Some(true)));
    }

    /// A malformed or mismatched extension ends the role as a defect: not
    /// applied, not acknowledged, unsealed, never observed.
    #[test]
    fn mismatched_extension_defect() {
        let _serial = serial();
        let mut body = extend_body();
        body["from_B"] = json!(SETUP + 1);
        let (r, s, d) = native_driven(Reserving::new(MEDIA), Some(body), true);
        let text = r.as_ref().err().map(|e| format!("{e:#}")).unwrap_or_default();
        assert!(r.is_err() && text.contains("extension from"), "mismatched extension accepted: {r:?}");
        assert!(s.extended.is_empty() && s.produced == 0 && s.calls == ["finish false"]);
        assert!(!d.join("v0.extended").exists() && !d.join("v0.closed").exists() && !d.join("v0.observed").exists());
    }

    /// A withholding after an applied extension seals zero production, as today.
    #[test]
    fn withheld_after_extension() {
        let _serial = serial();
        let (r, s, d) = native_driven(Reserving::new(MEDIA), Some(extend_body()), false);
        assert!(r.is_ok(), "{r:?}");
        assert!(s.extended == [MEDIA] && d.join("v0.extended").exists() && s.produced == 0 && s.calls == ["finish false"]);
        let closed = load(&d.join("v0.closed"));
        assert_eq!((closed["generated"].as_u64(), closed["cause"].as_str()), (Some(0), Some("withheld")), "zero-production seal");
    }

    /// Without a required extension (`media == budget`) the role produces
    /// with no `.extend` and acknowledges nothing.
    #[test]
    fn no_extension_needed() {
        let _serial = serial();
        let (r, s, d) = native_driven(Reserving::new(SETUP), None, true);
        assert!(r.is_ok() && s.produced == 1 && s.extended.is_empty(), "{r:?}");
        assert!(!d.join("v0.extended").exists());
    }

    /// Each refusal of `Participant::extension`, deterministic, on the thread clock.
    #[test]
    fn extension_refusals() {
        for which in ["from", "to", "run", "role", "ledger", "fields", "noncanonical", "unneeded", "published", "acknowledged", "control"] {
            set(T0 - 3_000_000);
            let d = dir();
            let g = BTreeMap::from([("clock".to_string(), 1u64)]);
            participant(&d, "relay").ready(&g, &[GRANT]).unwrap().unwrap();
            let mut p = participant(&d, "v0");
            p.native = Some(Native { budget: SETUP, media: if which == "unneeded" { SETUP } else { MEDIA } });
            p.ready(&g, &[GRANT]).unwrap().unwrap();
            let mut body = extend_body();
            match which {
                "from" => body["from_B"] = json!(SETUP + 1),
                "to" => body["to_B"] = json!(MEDIA + 1),
                "run" => body["run"] = json!("00000000000000a2"),
                "role" => body["role"] = json!("relay"),
                "ledger" => body["ledger"] = json!("5A".repeat(32)),
                "fields" => body["bound_B"] = json!(1),
                "unneeded" => body["to_B"] = json!(SETUP),
                _ => {}
            }
            let mut raw = encode(&body).unwrap();
            if which == "noncanonical" { raw.pop(); }
            set(T0 - 1_200_000);
            if which == "published" { publish(&d, T0 - 1_200_000, false); }
            if which == "acknowledged" { std::fs::write(d.join("v0.extended"), b"{}\n").unwrap(); }
            put(&d, "v0.extend", &raw);
            let mut applied = vec![];
            let r = p.extension(|to| { applied.push(to); Ok(()) });
            match which {
                "control" => {
                    assert!(matches!(r, Ok(true)) && applied == [MEDIA], "control: {r:?}");
                    assert_eq!(std::fs::read(d.join("v0.extended")).unwrap(), encode(&json!({"role": "v0", "run": RUN,
                        "to_B": MEDIA, "ledger": LEDGER, "at": T0 - 1_200_000})).unwrap());
                    assert!(matches!(p.extension(|_| bail!("applied twice")), Ok(true)), "applied once");
                }
                "published" => {
                    assert!(matches!(r, Ok(false)) && applied.is_empty() && !d.join("v0.extended").exists(), "extension after the publication: {r:?}");
                    let Poll::Released(grant) = p.poll().unwrap() else { panic!("release") };
                    set(T0);
                    assert!(p.start(&grant, || Ok((g.clone(), vec![GRANT]))).is_err(), "production start without the acknowledgement");
                }
                "acknowledged" => assert!(r.is_err() && std::fs::read(d.join("v0.extended")).unwrap() == b"{}\n",
                    "acknowledgement overwritten: {r:?}"),
                _ => assert!(r.is_err() && applied.is_empty() && !d.join("v0.extended").exists(), "{which} accepted: {r:?}"),
            }
            std::fs::remove_dir_all(d.parent().unwrap()).unwrap();
        }
    }

    include!("release_checks.rs");
}

#[cfg(test)]
pub fn golden(name:&str,raw:&[u8]){
    if let Some(root)=std::env::var_os("W8_GOLDEN_DIR"){
        let path=PathBuf::from(root).join(name);
        if path.exists(){assert_eq!(std::fs::read(path).unwrap(),raw);}
        else {File::create_new(path).unwrap().write_all(raw).unwrap();}
    }
}

// Appended after the tests so that registered sites keep their lines.
impl Participant {
    /// `revocation` under the common lock: a revoking session holds the lock
    /// until its record is complete.
    pub fn revocation_locked(&self) -> Result<Option<bool>> { self.locked(|| self.revocation()) }
}

// Test only. Scope the two sync injection points to the attempt directory.
#[cfg(all(test, feature = "i1"))]
type Probe = std::sync::Arc<dyn Fn(bool) -> Result<()> + Send + Sync>;
#[cfg(all(test, feature = "i1"))]
pub static OBSERVATION_PROBES: std::sync::Mutex<Vec<(PathBuf, Probe)>> = std::sync::Mutex::new(Vec::new());
#[cfg(all(test, feature = "i1"))]
fn observation_probe(dir: &Path, directory: bool) -> Result<()> {
    let probe = OBSERVATION_PROBES.lock().unwrap().iter()
        .find(|(path, _)| path == dir).map(|(_, f)| f.clone());
    if let Some(f) = probe { f(directory)?; }
    Ok(())
}
