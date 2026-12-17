//! W8 proxy participant. The release protocol is the role's own module, the
//! stop fence is polled by W6's `link::drive`. No launch or retry authority.
use crate::journal::{Writer, BUDGET};
use crate::link::{Journal, Op, Plan, Port, Profile, Stage};
#[path="capture.rs"] mod capture;
#[path="udp.rs"] mod udp;
use crate::participant::{arm_watchdog, encode, read_projection, Descriptor, Grant, Participant, Poll};
use crate::socket::Socket;
use anyhow::{anyhow, bail, ensure, Context, Result};
use sha2::{Digest, Sha256};
use std::{collections::BTreeMap, path::{Path, PathBuf}};

const CHECK_US: u64 = 1_000;
/// The error a fence returns to stop `link::drive` at once: no further
/// receive, dequeue or send after a withholding, revocation or fault.
const STOPPED: &str = "proxy forwarding stopped by the release fence";

/// Why forwarding stopped before both senders ended.
#[derive(Debug)]
pub enum Stop { Withheld, Revoked, SenderFailed, Fault(String) }

enum Check { Clear, Busy, Revoking }

/// The controller owns the fence. Only the deterministic in-thread test port
/// drives it synchronously. A grant requires durable observation and a fresh
/// interlocked check. Drain also requires both senders to be quiescent.
pub struct Fence {
    p: Participant, grant: Option<Grant>, closed: bool, next: u64, deadline: u64, dir: PathBuf, stop: Option<Stop>,
}
impl Fence {
    pub fn new(p: Participant, deadline: u64) -> Self {
        let dir = p.dir.clone();
        Self { p, grant: None, closed: false, next: 0, deadline, dir, stop: None }
    }
    #[cfg(test)]
    pub fn released(&self) -> Option<&Grant> { self.grant.as_ref() }
    /// The participant, its grant if released, whether both senders ended, and why it stopped.
    pub fn into_parts(self) -> (Participant, Option<Grant>, bool, Option<Stop>) { (self.p, self.grant, self.closed, self.stop) }
    fn halt<T>(&mut self, stop: Stop) -> Result<T> {
        self.stop = Some(stop);
        bail!(STOPPED)
    }
    #[cfg(test)]
    pub fn fenced(&mut self, now: u64) -> Result<bool> {
        ensure!(now < self.deadline, "proxy watchdog");
        if self.stop.is_some() { bail!(STOPPED); }
        if now < self.next { return Ok(self.closed); }
        self.next = now + CHECK_US;
        if self.grant.is_none() {
            match self.p.poll() {
                Ok(Poll::Pending) if now <= self.p.t0-250_000 => {
                    if let Err(e)=self.p.decision.running(){return self.halt(Stop::Fault(format!("{e:#}")));}
                    return Ok(false);
                }
                Ok(Poll::Pending) => return self.halt(Stop::Fault("missed release observation".into())),
                Ok(Poll::Withheld) => return self.halt(Stop::Withheld),
                Ok(Poll::Released(g)) => self.grant = Some(g),
                Err(e) => return self.halt(Stop::Fault(format!("{e:#}"))),
            }
        }
        // The manual port advances virtual time inline. Preserve its
        // synchronous ordering even if a parallel test forks with the fd.
        self.health()?;
        self.records(self.p.revocation_locked())?;
        Ok(self.closed)
    }

    fn health(&mut self) -> Result<()> {
        if let Err(e)=self.p.decision.healthy(true){return self.halt(Stop::Fault(format!("{e:#}")));}
        if self.dir.join("proxy.sender_failed").try_exists()? { return self.halt(Stop::SenderFailed); }
        if self.dir.join("withheld").try_exists()? { return self.halt(Stop::Fault("release and withholding".into())); }
        Ok(())
    }

    fn check(&mut self) -> Result<Check> {
        self.health()?;
        // A revoker creates the final name before writing and syncing it
        // under release.lock. Stop on presence even while the lock is busy,
        // but classify the record only after acquiring the interlock.
        let lock = std::fs::File::open(self.dir.join("release.lock"))?;
        match lock.try_lock() {
            Ok(()) => {}
            Err(std::fs::TryLockError::WouldBlock) => {
                return Ok(if self.dir.join("proxy.revoked").try_exists()? {
                    Check::Revoking
                } else {
                    Check::Busy
                });
            }
            Err(e) => return Err(e.into()),
        }
        let revoked = self.p.revocation();
        drop(lock);
        self.records(revoked)?;
        Ok(Check::Clear)
    }

    fn records(&mut self, revoked: Result<Option<bool>>) -> Result<()> {
        match revoked {
            Ok(None) => {}
            Ok(Some(true)) => return self.halt(Stop::Revoked),
            Ok(Some(false)) => return self.halt(Stop::Fault("revocation does not match the ready generations".into())),
            Err(e) => return self.halt(Stop::Fault(format!("{e:#}"))),
        }
        let mut both = true;
        for role in ["relay", "v0"] {
            match sender(&self.dir, &self.p.run, role, self.p.t0, self.p.clock) {
                Ok(done) => both &= done,
                Err(e) => return self.halt(Stop::Fault(format!("{e:#}"))),
            }
        }
        self.closed = both;
        Ok(())
    }
}

/// A sender is done when its released terminal record is complete and its
/// endpoint is quiescent (`<role>.quiet`: endpoint dropped, runtime joined).
/// A file still being written reads as not yet done; a contradictory
/// terminal after the release is an error.
fn sender(dir: &Path, run: &str, role: &str, t0:u64, clock:fn()->u64) -> Result<bool> {
    let read = |name: &str| -> Result<Option<serde_json::Value>> {
        let path = dir.join(format!("{role}.{name}"));
        if !path.try_exists()? { return Ok(None); }
        let raw = std::fs::read(path)?;
        let doc: Option<serde_json::Value> = serde_json::from_slice(&raw).ok();
        Ok(doc.filter(|d| encode(d).is_ok_and(|e| e == raw)))
    };
    if dir.join(format!("{role}.closed")).try_exists()? { bail!("{role} sealed zero production after the release"); }
    let Some(end) = read("end")? else { return Ok(false) };
    let at=end["at"].as_u64().context("terminal time")?;
    let count=end["generated"].as_u64().context("generation count")?;
    let mut expected=serde_json::json!({"run":run,"role":role,"released":true,"generated":count,"at":at});
    if count>0{
        let stamp=end["through_us"].as_u64().context("last Generation")?;
        ensure!((t0..=at).contains(&stamp),"last Generation time");
        expected["through_us"]=stamp.into();
    }
    ensure!(end==expected && at>=t0 && at<=clock(),"{role} terminal record");
    Ok(dir.join(format!("{role}.quiet")).try_exists()?)
}

/// The media plan from the sealed projection, which must equal W6's fixed plan.
pub fn plan(config: &serde_json::Value, t0: u64) -> Result<Plan> {
    let profile = match config["profile"].as_str() {
        Some("Ample") => Profile::Ample, Some("Step") => Profile::Step, Some("I1-pressure") => Profile::Pressure,
        _ => bail!("proxy profile"),
    };
    let plan = Plan::new(profile, Stage::Media, t0);
    plan.check()?;
    ensure!(config["server"] == plan.ports[0] && config["client"] == plan.ports[1]
        && config["ports"]["proxy"] == plan.ports[2], "proxy ports");
    Ok(plan)
}

/// The W1 service settings of the plan's profile (`i2.schema.SERVICES`).
fn service(plan: &Plan) -> serde_json::Value {
    let speeds: &[&str] = match plan.profile { Profile::Ample => &["V1"], Profile::Step => &["V1", "V2"], Profile::Pressure => &[] };
    let edges: Vec<_> = plan.edges.iter().map(|&(at, rate)| serde_json::json!({"offset_us": at - plan.t0, "rate_bps": rate})).collect();
    serde_json::json!({"profile": plan.profile, "speeds": speeds, "initial_bps": plan.rate, "edges": edges,
        "queue_B": plan.limit, "bucket_B": 4096, "reverse": "immediate", "propagation_us": 10000,
        "propagation_packets": 16384, "propagation_B": 16777216, "byte_units": 8000000})
}

fn hex64(v: &serde_json::Value) -> bool {
    v.as_str().is_some_and(|s| s.len() == 64 && s.bytes().all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f')))
}

/// The generation of a handoff document: its canonical SHA-256, first 8 bytes
/// big-endian, as a nonzero 63-bit value (`i2.entry.release.qualified`).
pub fn generation(raw: &[u8]) -> u64 {
    let h = Sha256::digest(raw);
    (u64::from_be_bytes(h[..8].try_into().unwrap()) >> 1) | 1
}

/// The qualified generation: the launcher places the W6 `mv.i2.handoff.2`
/// document of the matching profile's passed suite in the attempt directory.
/// It must be the complete W6 handoff: binding, signed outcome, review, the
/// profile's exact service settings and the handoff event of that outcome.
pub fn qualified(raw: &[u8], plan: &Plan) -> Result<u64> {
    let doc: serde_json::Value = serde_json::from_slice(raw)?;
    ensure!(raw.len() <= 65536 && encode(&doc)? == raw, "noncanonical handoff");
    let profile = serde_json::to_value(plan.profile)?;
    let keys = |v: &serde_json::Value| v.as_object().map(|o| o.keys().cloned().collect::<Vec<_>>()).unwrap_or_default();
    ensure!(keys(&doc) == ["binding", "event", "outcome", "review", "service", "version"]
        && doc["version"] == "mv.i2.handoff.2" && hex64(&doc["outcome"]) && hex64(&doc["review"]), "handoff document");
    let b = &doc["binding"];
    ensure!(keys(b) == ["attempt", "deadline", "permission", "preflight", "previous", "protocol", "root", "start"]
        && hex64(&b["protocol"]) && hex64(&b["permission"]) && b["attempt"].is_object(), "handoff binding");
    let e = &doc["event"];
    ensure!(keys(e) == ["evidence_sha256", "kind", "profile", "protocol_sha256", "stage", "status", "suite_try"]
        && e["kind"] == "Suite" && e["status"] == "handoff" && e["stage"].is_null() && e["profile"] == profile
        && e["evidence_sha256"] == doc["outcome"] && e["protocol_sha256"] == b["protocol"]
        && matches!(e["suite_try"].as_u64(), Some(1 | 2)), "handoff event");
    // i2.link.suite.Grant.binding and i2.link.media.verify_media. The parent
    // separately replays the reviewed reservation and verifies its digest.
    let a=&b["attempt"];
    let first=e["suite_try"]==1;
    ensure!(keys(a)==["manifest_sha256","number","run","slot"] && hex64(&a["manifest_sha256"])
        && a["run"].as_str().is_some_and(|s|s.len()==16 && s.bytes().all(|b|matches!(b,b'0'..=b'9'|b'a'..=b'f')))
        && a["number"]==e["suite_try"] && a["slot"]==serde_json::json!({"version":"mv.i2.1",
            "fixture":"udp-suite.v1","arm":null,"block":null,"inherited_manifest_sha256":null,
            "speed":null,"profile":profile}),"handoff attempt");
    ensure!(b["preflight"]==serde_json::json!([4194304,8388608])
        && b["start"].as_u64().and_then(|t|t.checked_add(45_000_000)).is_some_and(|t|b["deadline"]==t)
        && b["root"].as_str().is_some_and(|s|Path::new(s).is_absolute())
        && if first{b["previous"].is_null()}else{hex64(&b["previous"])},"handoff grant");
    ensure!(doc["service"] == service(plan), "handoff service settings");
    Ok(generation(raw))
}

/// The recorder generation is the journal directory's inode, fresh per attempt.
fn writer_generation(dir: &Path) -> Result<u64> {
    use std::os::unix::fs::MetadataExt;
    Ok(std::fs::metadata(dir.join("proxy"))?.ino().max(1))
}

/// An ordinary bind refusal: the planned port is in use. Anything else is a defect.
fn in_use(e: &anyhow::Error) -> bool {
    e.chain().any(|c| c.downcast_ref::<std::io::Error>().is_some_and(|io| io.kind() == std::io::ErrorKind::AddrInUse))
}

/// `i2_proxy --i2` entry: descriptor, watchdog, projection and plan, the W6
/// handoff, the media socket, then `forward` and the final socket fence.
pub fn entry(args: &[String], now: fn() -> u64) -> Result<()> {
    if args.get(1).is_some_and(|arg| arg == "--i2-udp") {
        return udp::entry(args, now);
    }
    let d = Descriptor::parse(args, now(), &["proxy"])?;
    arm_watchdog(d.watchdog, now)?;
    let (config, _) = read_projection(&d)?;
    let plan = plan(&config, d.t0).context("plan")?;
    let dir = std::env::current_dir()?;
    ensure!(config["release_path"] == dir.join("release.json").to_str().context("path")?, "run directory");
    let roles = config["ports"].as_object().context("roster")?.keys().cloned().collect();
    let p = Participant::new(&d, roles, &dir, now)?;
    let handoff = std::fs::read(dir.join("handoff.json")).context("qualified handoff")?;
    qualified(&handoff, &plan)?;
    let environment=capture::Environment::read(&p,&d)?;
    serve(p, &plan, &d, &handoff, environment, |plan| Socket::open(plan, 2))
}

/// The socket-owning part of `entry`, over an injectable opening function.
/// A planned port in use is the ordinary `bind` cause, sealed as zero production.
fn serve(p: Participant, plan: &Plan, d: &Descriptor, handoff: &[u8], environment:capture::Environment, open: impl FnOnce(&Plan) -> Result<Socket>) -> Result<()> {
    let socket = match open(plan) {
        Ok(socket) => socket,
        Err(e) if in_use(&e) => {
            p.close_generator("bind")?;
            eprintln!("proxy: bind: {e:#}");
            return Ok(());
        }
        Err(e) => return Err(e.context("proxy socket")),
    };
    let arm=socket.arm.clone();
    let armed=(uuid::Uuid::new_v4().as_u64_pair().0>>1)|1;
    capture::forward(p,plan,d.watchdog,socket,handoff,armed,arm,environment,|socket|{
        let fin=socket.finish()?;
        drop(socket);
        Ok(((),fin))
    })?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::link::Read;
    use std::cell::Cell;
    use crate::participant::{sha256, GRANT, VERSION};
    use serde_json::json;
    thread_local! { static NOW: Cell<u64> = const { Cell::new(0) }; }
    fn clock() -> u64 { NOW.with(|n| n.get()) }
    fn set(t: u64) { NOW.with(|n| n.set(t)) }
    const T0: u64 = 2_020_000_000;
    const RUN: &str = "00000000000000b2";
    mod progress;

    fn forward(p:Participant,plan:&Plan,watchdog:u64,io:Memory,handoff:&[u8],
        (armed,inode):(u64,u64),run:u64)->Result<Memory>{
        assert_eq!(format!("{run:016x}"),p.run);
        let arm=crate::socket::Arm{at:clock(),inode,port:plan.ports[2],drops:0,overflow:1,
            requested:4_194_304,readback:8_388_608};
        capture::forward(p,plan,watchdog,io,handoff,armed,arm,capture::Environment::fixture(),|mut io|{
            ensure!(matches!(io.receive()?,Read::Empty),"late socket input");
            Ok((io,(inode,0,clock())))
        })
    }
    fn participant(dir: &std::path::Path, role: &str) -> Participant {
        let args: Vec<String> = ["i2_proxy", "--i2", role, RUN, "concurrent.v1", "2020000000", "5", &"ab".repeat(32),
            &"cd".repeat(32), if role == "relay" { "6" } else { "-1" }, "2041000000", &"ef".repeat(32)].iter().map(|s| s.to_string()).collect();
        let d = Descriptor::parse(&args, T0 - 20_000_000, &["proxy", "relay", "v0"]).unwrap();
        Participant::new(&d, vec!["proxy".into(), "relay".into(), "v0".into()], dir, clock).unwrap()
    }
    #[test]
    fn w8_b06_environment(){
        use std::os::fd::IntoRawFd;
        let (d,p)=setup();
        let mut desc=descriptor();
        desc.fd=10000;
        let id="0011223344556677".to_string();
        let (_read,write)=std::io::pipe().unwrap();
        let fd=write.into_raw_fd();
        assert!(capture::Environment::parse(&p,&desc,id.clone(),fd.to_string()).is_err(),"blocking");
        crate::participant::golden("proxy.fault",&std::fs::read(d.join("proxy.fault")).unwrap());
        // SAFETY: fd is the write end we just allocated.
        assert_eq!(unsafe{libc::fcntl(fd,libc::F_SETFL,libc::O_NONBLOCK)},0);
        let env=capture::Environment::parse(&p,&desc,id,fd.to_string()).unwrap();
        drop(env);
        let (d,p)=setup();
        assert!(capture::Environment::parse(&p,&desc,"bad".into(),"4".into()).is_err());
        crate::participant::golden("process.fault",&std::fs::read(d.join("proxy.fault")).unwrap());
    }
    #[test]
    fn w8_b07_threaded_service(){
        use crate::participant::decision::Trip;
        use crate::journal::Ordered;
        use std::sync::{Arc,mpsc};
        // Independent frozen control clock. The loop advances by two idle
        // polls or one active propagation delay while both workers are held.
        for active in [false,true]{
            let (dir,mut p)=setup();
            p.clock=||T0-3_000_000;
            let lock=std::fs::File::create(dir.join("release.lock")).unwrap();
            lock.lock().unwrap();
            let trip=Arc::new(Trip::new(p.decision.clone(),"proxy",p.clock));
            let mut control=capture::Control::start(Fence::new(p,T0+21_000_000)).unwrap();
            let w=Writer::open(&dir.join("proxy"),&dir.join("proxy.loss"),BUDGET).unwrap();
            let (tx,rx)=mpsc::channel();
            let writer=Ordered::spawn(w,trip,None,32,move||{
                rx.recv_timeout(std::time::Duration::from_secs(3)).unwrap();
            }).unwrap();
            let mut port=Memory::new(&dir,u64::MAX);
            port.publish=false;
            let t=clock();
            if active{port.inputs=vec![(t,0),(t,1)];}
            let mut journal=Journal::default();
            let plan=Plan::new(Profile::Ample,Stage::Media,T0);
            let mut start=0;
            let mut samples=0;
            crate::link::drive_measured(&mut port,&plan,T0+21_000_000,&mut journal,&mut start,
                |now|{
                    samples+=1;
                    assert_eq!(control.sample(now)?,0);
                    Ok(now>=t+if active{10_000}else{20_000})
                },|seq,op|writer.emit(seq,op)).unwrap();
            assert_eq!(port.sends.borrow().len(),if active{2}else{0});
            assert!(samples>=if active{9}else{3});
            assert!(control.sample(t+20_001).is_err(),"stale control");
            drop(lock);
            tx.send(()).unwrap();
            assert!(control.finish().unwrap().into_parts().3.is_none());
            let rows=writer.seal(&journal,0xb2,clock()).unwrap().0;
            assert_eq!(rows,journal.attempted.iter().sum::<usize>() as u64);
            assert!(std::mem::size_of::<(usize,Op)>()<=128);
        }
    }
    #[test]
    fn w8_a17_sender_fences(){
        let (dir,p)=setup();
        assert!(!capture::withheld_senders(&p).unwrap());
        withhold(&dir,clock());
        assert!(capture::withheld_senders(&p).unwrap());
        // Supervisor's never-started witness, before a v0 spawn.
        let dir=fresh();
        let p=participant(&dir,"proxy");
        let doc=json!({"role":"relay","run":RUN,"at":clock(),"released":false,"generated":0,"cause":"withheld"});
        p.atomic("relay.closed",&doc).unwrap();
        assert!(!capture::withheld_senders(&p).unwrap());
        p.atomic("proxy.unstarted",&json!({"version":"mv.i2.unstarted.1","run":RUN,"role":"v0","at":clock()})).unwrap();
        assert!(capture::withheld_senders(&p).unwrap());
        p.atomic("v0.ready",&json!({})).unwrap();
        assert!(capture::withheld_senders(&p).is_err());
    }
    #[test]
    fn w8_b07_extension_busy() {
        let (d,p)=setup();
        let lock=std::fs::File::create(d.join("release.lock")).unwrap();
        lock.lock().unwrap();
        let release=std::thread::spawn(move||{std::thread::sleep(std::time::Duration::from_millis(40)); drop(lock)});
        let mut f=Fence::new(p,T0+21_000_000);
        let start=std::time::Instant::now();
        assert!(!f.fenced(clock()).unwrap());
        let elapsed=start.elapsed();
        release.join().unwrap();
        assert!(elapsed.as_millis()<20,"service paused {elapsed:?}");
    }
    #[test]
    fn w8_a17_cutoff_before_close() {
        let d=fresh(); proxy_only(&d);
        set(T0-2_500_000);
        let mut io=Memory::new(&d,u64::MAX);
        io.publish=false;
        io.withhold_on_input=true;
        io.inputs=vec![(clock(),0),(clock()+1,1)];
        let plan=Plan::new(Profile::Ample,Stage::Media,T0);
        let mut io=forward(participant(&d,"proxy"),&plan,T0+21_000_000,io,&handoff("Ample"),(5,7),0xb2).unwrap();
        assert!(d.join("proxy.closed").exists() && matches!(io.receive().unwrap(),Read::Empty),
            "ordinary close precedes queued input");
        assert!(io.sends.borrow().is_empty());
        crate::participant::golden("proxy.closed",&std::fs::read(d.join("proxy.closed")).unwrap());
        crate::participant::golden("withheld.facts",&std::fs::read(d.join("proxy.facts")).unwrap());
    }
    fn completed(duplex:bool)->PathBuf {
        let d=fresh(); proxy_only(&d);
        set(T0-2_500_000);
        let mut io=Memory::new(&d,T0+17_000_000);
        io.inputs=vec![(T0-10_000,0);if duplex{50}else{1}];
        if duplex{io.inputs.push((T0+1,1));}
        let plan=Plan::new(Profile::Ample,Stage::Media,T0);
        forward(participant(&d,"proxy"),&plan,T0+21_000_000,io,&handoff("Ample"),(5,7),0xb2).unwrap();
        d
    }
    #[test]
    fn w8_a14_delayed_setup_send() {
        let d=completed(false);
        let read=|file:&str|serde_json::from_slice::<serde_json::Value>(&std::fs::read(d.join(file)).unwrap_or_default()).unwrap_or_default();
        assert_eq!(read("proxy.end")["generated"],1);
        assert_eq!(read("proxy.facts")["granted_sends_after_t0"],1,"transport counter missing");
    }
    #[test]
    fn w8_b05_capture_facts() {
        let d=completed(true);
        crate::participant::golden("handoff.json",&handoff("Ample"));
        assert!(d.join("proxy.arm").exists() && d.join("proxy.facts").exists(),"arm, start and seal discarded");
        let f:serde_json::Value=serde_json::from_slice(&std::fs::read(d.join("proxy.facts")).unwrap()).unwrap();
        assert_eq!(f["start"],T0-2_500_000);
        assert_eq!(f["status"],"done");
        assert_eq!(f["granted_sends_after_t0"],51);
        assert_eq!(f["attempted"],f["persisted"]);
        assert_eq!(f["rows"],std::fs::read_to_string(d.join("proxy/proxy.0000")).unwrap().lines().count());
        assert!(!d.join("proxy/finish").exists());
        for name in ["proxy.arm","proxy.facts","proxy.ready","proxy.end","proxy/settings","proxy/proxy.0000"]{
            crate::participant::golden(name.rsplit('/').next().unwrap(),&std::fs::read(d.join(name)).unwrap());
        }
    }
    fn descriptor() -> Descriptor {
        let args: Vec<String> = ["i2_proxy", "--i2", "proxy", RUN, "concurrent.v1", "2020000000", "5", &"ab".repeat(32),
            &"cd".repeat(32), "-1", "2041000000", &"ef".repeat(32)].iter().map(|s| s.to_string()).collect();
        Descriptor::parse(&args, T0 - 20_000_000, &["proxy"]).unwrap()
    }
    fn fresh() -> PathBuf {
        let d = std::env::temp_dir().join(format!("w8-px-{}", uuid::Uuid::new_v4())).join(RUN);
        std::fs::create_dir_all(&d).unwrap();
        crate::participant::decision::init(&d);
        d
    }

    /// All three ready, as the launcher sees them before publication; the
    /// proxy participant that wrote its own ready.
    fn setup() -> (PathBuf, Participant) {
        let d = fresh();
        set(T0 - 3_000_000);
        let g = BTreeMap::from([("clock".to_string(), 1u64)]);
        proxy_only(&d);
        let mut p = participant(&d, "proxy");
        p.ready(&g, &[]).unwrap().unwrap();
        (d, p)
    }
    /// The two senders ready; the proxy readies itself in `forward`.
    fn proxy_only(d: &Path) {
        set(T0 - 3_000_000);
        let g = BTreeMap::from([("clock".to_string(), 1u64)]);
        for r in ["relay", "v0"] { participant(d, r).ready(&g, &[GRANT]).unwrap().unwrap(); }
    }

    /// The launcher's exclusive exposure: stage, then hard-link the publication.
    fn publish(d: &Path) {
        let mut refs = BTreeMap::new();
        for r in ["proxy", "relay", "v0"] { refs.insert(r, sha256(&std::fs::read(d.join(format!("{r}.ready"))).unwrap())); }
        let mut doc = json!({"run": RUN, "t0": T0, "manifest": "cd".repeat(32), "version": VERSION,
            "ready": refs, "at": T0 - 1_000_000, "quota": {}});
        doc["id"] = json!(sha256(&encode(&doc).unwrap()));
        std::fs::write(d.join("release.staged"), encode(&doc).unwrap()).unwrap();
        crate::participant::decision::publish(d,T0-1_000_000);
    }
    fn withhold(d: &Path, at: u64) {
        let w = json!({"run": RUN, "t0": T0, "manifest": "cd".repeat(32), "version": VERSION, "at": at});
        std::fs::write(d.join("withheld"), encode(&w).unwrap()).unwrap();
        if !d.join("release.json").exists(){
            for role in ["relay","v0"]{
                std::fs::write(d.join(format!("{role}.closed")),encode(&json!({"run":RUN,"role":role,
                    "at":at,"released":false,"generated":0,"cause":"withheld"})).unwrap()).unwrap();
            }
        }
    }
    /// A sender's complete released terminal and its quiescence marker.
    fn ended(d: &Path, role: &str, quiet: bool) {
        let end = json!({"run": RUN, "role": role, "at": clock(), "released": true, "generated": 0});
        std::fs::write(d.join(format!("{role}.end")), encode(&end).unwrap()).unwrap();
        if quiet { std::fs::File::create(d.join(format!("{role}.quiet"))).unwrap(); }
    }

    /// F13: placeholder or incomplete sender terminals never fence the proxy.
    #[test]
    fn w8_a17_sender_end_shape(){
        let d=fresh();
        let role="v0";
        let end=|doc:&serde_json::Value|{
            std::fs::write(d.join("v0.end"),encode(doc).unwrap()).unwrap();
            sender(&d,RUN,role,T0,||T0+17_000_000)
        };
        std::fs::File::create(d.join("v0.quiet")).unwrap();
        let mut doc=json!({"run":RUN,"role":role,"released":true,"generated":1,"at":T0+17_000_000});
        assert!(end(&doc).is_err(),"positive sender end without a generation stamp");
        doc["through_us"]=json!(T0+13_966_666);
        assert!(end(&doc).unwrap());
        doc["generated"]=json!(0);
        assert!(end(&doc).is_err());
    }
    #[test]
    fn fence_after_both_senders() {
        let (d, p) = setup();
        let mut f = Fence::new(p, T0 + 21_000_000);
        assert!(!f.fenced(T0 - 2_000_000).unwrap());
        publish(&d);
        set(T0 - 900_000);
        assert!(!f.fenced(T0 - 1_999_500).unwrap());     // rate limited, no poll yet
        assert!(f.released().is_none());
        assert!(!f.fenced(T0 - 900_000).unwrap());
        assert!(f.released().is_some() && d.join("proxy.observed").exists());
        // Placeholders and a missing quiescence marker do not end forwarding.
        std::fs::write(d.join("relay.end"), b"{}\n").unwrap();
        std::fs::write(d.join("v0.end"), b"{}\n").unwrap();
        assert!(f.fenced(T0 + 15_000_000).is_err(), "placeholder terminal accepted");
        let (d, p) = setup();
        let mut f = Fence::new(p, T0 + 21_000_000);
        publish(&d);
        set(T0 - 900_000);
        assert!(!f.fenced(T0 - 900_000).unwrap());
        set(T0+15_000_000);
        ended(&d, "relay", true);
        assert!(!f.fenced(T0 + 15_000_000).unwrap());
        ended(&d, "v0", false);
        assert!(!f.fenced(T0 + 15_002_000).unwrap(), "fenced before the sender was quiescent");
        std::fs::File::create(d.join("v0.quiet")).unwrap();
        assert!(f.fenced(T0 + 15_004_000).unwrap());
        assert!(f.fenced(T0 + 21_000_000).is_err());
        // A contradictory unreleased seal after the release is a fault.
        let (d, p) = setup();
        let mut f = Fence::new(p, T0 + 21_000_000);
        publish(&d);
        set(T0 - 900_000);
        assert!(!f.fenced(T0 - 900_000).unwrap());
        set(T0+15_000_000);
        ended(&d, "relay", true);
        std::fs::write(d.join("v0.closed"), b"{}\n").unwrap();
        assert!(f.fenced(T0 + 15_000_000).is_err());
        assert!(matches!(f.into_parts().3, Some(Stop::Fault(_))));
    }

    #[test]
    fn fence_on_withholding() {
        let (d, p) = setup();
        let mut f = Fence::new(p, T0 + 21_000_000);
        set(T0 - 1_900_000);
        withhold(&d, T0 - 1_900_000);
        assert_eq!(f.fenced(T0 - 1_900_000).unwrap_err().to_string(), STOPPED);
        assert!(f.released().is_none());
        assert!(f.fenced(T0 - 1_800_000).is_err(), "a stopped fence never resumes");
        // The seal belongs to `forward`, after the loop.
        assert!(!d.join("proxy.closed").exists());
        assert!(matches!(f.into_parts().3, Some(Stop::Withheld)));
    }

    #[test]
    fn plan_matches_w6() {
        let ok = json!({"profile": "Step", "server": 47800, "client": 47802, "ports": {"proxy": 47805}});
        let p = plan(&ok, T0).unwrap();
        assert_eq!(p.edges.iter().copied().collect::<Vec<_>>(), vec![(T0 + 3_000_000, 32_621_130), (T0 + 9_000_000, 78_290_712)]);
        assert!(plan(&json!({"profile": "Step", "server": 47800, "client": 47803, "ports": {"proxy": 47805}}), T0).is_err());
        assert!(plan(&json!({"profile": "step"}), T0).is_err());
    }

    /// Memory port: scripted input, recorded sends, time from the test clock.
    /// It publishes when the proxy is ready, and ends both senders once its
    /// clock passes `ends`.
    struct Memory {
        dir: PathBuf, ends: u64, publish: bool, inputs: Vec<(u64, usize)>, sends: Sends,
        revoke_at: Option<u64>, withhold_on_input: bool, failed_sender: bool,
    }
    /// Recorded sends: (clock, proxy.closed present, proxy.revoked present). Shared,
    /// so a test asserts on them even when `forward` fails.
    type Sends = std::rc::Rc<std::cell::RefCell<Vec<(u64, bool, bool)>>>;
    impl Memory {
        fn new(dir: &Path, ends: u64) -> Self {
            Self { dir: dir.into(), ends, publish: true, inputs: vec![], sends: Sends::default(), revoke_at: None, withhold_on_input: false, failed_sender: false }
        }
    }
    impl Port for Memory {
        fn now(&self) -> u64 { clock() }
        fn receive(&mut self) -> Result<Read> {
            let d = self.dir.clone();
            if self.publish && d.join("proxy.ready").exists() && !d.join("release.json").exists() && clock() >= T0 - 1_000_000 {
                publish(&d);
            }
            if self.revoke_at.is_some_and(|t| clock() >= t) && !d.join("proxy.revoked").exists() {
                let ready: serde_json::Value = serde_json::from_slice(&std::fs::read(d.join("proxy.ready")).unwrap()).unwrap();
                let doc = json!({"at": clock(), "binding": "armed", "generation": ready["generations"]["armed"], "post": true});
                std::fs::write(d.join("proxy.revoked"), encode(&doc).unwrap()).unwrap();
            }
            if clock() >= self.ends && !d.join("relay.end").exists() {
                ended(&d, "relay", !self.failed_sender);
                ended(&d, "v0", true);
                if self.failed_sender { std::fs::File::create_new(d.join("proxy.sender_failed"))?; }
            }
            if let Some(&(at, side)) = self.inputs.first() {
                if clock() >= at {
                    self.inputs.remove(0);
                    if self.withhold_on_input && !d.join("withheld").exists() { withhold(&d, clock()); }
                    return Ok(Read::Packet(side, vec![0u8; 100], clock()));
                }
            }
            Ok(Read::Empty)
        }
        fn send(&mut self, _: usize, data: &[u8]) -> Result<usize> {
            self.sends.borrow_mut().push((clock(), self.dir.join("proxy.closed").exists(), self.dir.join("proxy.revoked").exists()));
            Ok(data.len())
        }
        fn poll(&mut self, request: u64) -> Result<(u64, u64, u64, crate::link::Wake)> {
            let start = clock();
            set(request);
            Ok((start, request - start, request, crate::link::Wake::Timer))
        }
    }

    /// A complete W6 `mv.i2.handoff.2` document of the profile.
    fn handoff(profile: &str) -> Vec<u8> {
        let service: serde_json::Value = serde_json::from_str(if profile == "Step" { STEP } else { AMPLE }).unwrap();
        // i2.link.suite.Grant.binding, i2.schema.Attempt and Suite.as_dict
        let binding = json!({"root": "/", "attempt": {"manifest_sha256":"d".repeat(64),"number":1,
            "run":"12345678abcdef00","slot":{"arm":null,"block":null,"fixture":"udp-suite.v1",
            "inherited_manifest_sha256":null,"profile":profile,"speed":null,"version":"mv.i2.1"}},
            "protocol": "a".repeat(64),"permission": "b".repeat(64), "previous": null,
            "start": 20000000, "deadline": 65000000, "preflight": [4194304, 8388608]});
        encode(&json!({"version": "mv.i2.handoff.2", "binding": binding, "outcome": "1".repeat(64), "review": "e".repeat(64),
            "service": service, "event": {"kind": "Suite", "profile": profile, "status": "handoff", "stage": null,
            "suite_try": 1, "protocol_sha256": "a".repeat(64), "evidence_sha256": "1".repeat(64)}})).unwrap()
    }
    /// The earlier minimal fixture, kept for the cross-language digest golden.
    fn minimal(profile: &str) -> Vec<u8> {
        encode(&json!({"version": "mv.i2.handoff.2", "binding": {}, "outcome": "1".repeat(64), "review": "e".repeat(64),
            "service": {"profile": profile}, "event": {"kind": "Suite", "profile": profile, "status": "handoff"}})).unwrap()
    }

    /// F11: only the complete handoff of the plan's profile and settings qualifies.
    #[test]
    fn w8_b05_complete_binding() {
        let plan=Plan::new(Profile::Step,Stage::Media,T0);
        let mut doc:serde_json::Value=serde_json::from_slice(&handoff("Step")).unwrap();
        doc["binding"]["attempt"]=json!({"run":"0000000000000001"});
        assert!(qualified(&encode(&doc).unwrap(),&plan).is_err(),"incomplete UDP attempt accepted");
    }
    #[test]
    fn w8_a01_proxy_inhibit(){
        let (_dir,p)=setup();
        p.decision.inhibit("guard",clock).unwrap().sync_all().unwrap();
        let mut f=Fence::new(p,T0+21_000_000);
        assert!(f.fenced(clock()).is_err(),"setup service ignored inhibition");
    }
    #[test]
    fn handoff_structure() {
        let plan = Plan::new(Profile::Step, Stage::Media, T0);
        // Golden value shared with i2.entry.release.qualified (test_release.Qualified).
        assert_eq!(generation(&minimal("Step")), 294_332_075_124_466_977);
        assert_eq!(qualified(&handoff("Step"), &plan).unwrap(), generation(&handoff("Step")));
        assert!(qualified(&minimal("Step"), &plan).is_err(), "profile label alone");
        assert!(qualified(&handoff("Ample"), &plan).is_err(), "another profile");
        let mut doc: serde_json::Value = serde_json::from_slice(&handoff("Step")).unwrap();
        doc["event"]["profile"] = json!("Ample");
        assert!(qualified(&encode(&doc).unwrap(), &plan).is_err(), "event of another profile");
        assert!(qualified(&[handoff("Step").as_slice(), b" "].concat(), &plan).is_err(), "noncanonical");
        let mut doc: serde_json::Value = serde_json::from_slice(&handoff("Step")).unwrap();
        doc["service"]["initial_bps"] = json!(1);
        assert!(qualified(&encode(&doc).unwrap(), &plan).is_err(), "other service settings");
        let mut doc: serde_json::Value = serde_json::from_slice(&handoff("Step")).unwrap();
        doc["event"]["evidence_sha256"] = json!("2".repeat(64));
        assert!(qualified(&encode(&doc).unwrap(), &plan).is_err(), "event of another outcome");
        let mut doc: serde_json::Value = serde_json::from_slice(&handoff("Step")).unwrap();
        doc["binding"].as_object_mut().unwrap().remove("permission");
        assert!(qualified(&encode(&doc).unwrap(), &plan).is_err(), "incomplete binding");
    }

    #[test]
    fn failed_sender_stops_io() {
        let d = fresh();
        proxy_only(&d);
        let plan = Plan::new(Profile::Step, Stage::Media, T0);
        set(T0 - 2_500_000);
        let mut io = Memory::new(&d, T0 + 1_000_000);
        io.failed_sender = true;
        io.inputs = vec![(T0 + 800_000,0), (T0 + 1_100_000,0)];
        let sends = io.sends.clone();
        let result = forward(participant(&d, "proxy"), &plan, T0+21_000_000, io, &handoff("Step"), (5,7), 0xb2);
        assert!(result.is_err(), "failed sender became success");
        assert!(clock() < T0 + 1_100_000, "proxy waited for impossible quiet");
        assert_eq!(sends.borrow().len(), 1, "forwarding past failed shutdown");
        assert!(d.join("proxy.end").exists() && !d.join("relay.quiet").exists(), "missing failed terminal");
        let facts:serde_json::Value = serde_json::from_slice(&std::fs::read(d.join("proxy.facts")).unwrap()).unwrap();
        assert_eq!(facts["status"], "sender_failed", "preserve failure");
        assert_eq!(facts["attempted"], facts["persisted"]);
        assert_eq!(std::fs::read_to_string(d.join("decision.lock")).unwrap().lines().count(), 1, "spurious inhibit");
    }

    #[test]
    fn forward_after_release() {
        let d = fresh();
        proxy_only(&d);
        let plan = Plan::new(Profile::Step, Stage::Media, T0);
        // Wrong profile: refused before the journal, markers and ready.
        assert!(forward(participant(&d, "proxy"), &plan, T0 + 21_000_000, Memory::new(&d, T0), &handoff("Ample"), (5, 7), 0xb2).is_err());
        assert!(!d.join("proxy.ready").exists() && !d.join("proxy").exists() && !d.join("link.ready").exists());
        let raw = handoff("Step");
        set(T0 - 2_500_000);
        let r = forward(participant(&d, "proxy"), &plan, T0 + 21_000_000, Memory::new(&d, T0 + 1_000_000), &raw, (5, 7), 0xb2);
        assert!(r.is_ok(), "proxy ready without a session grant, then forwarding to both senders' end: {:?}", r.err());
        let doc: serde_json::Value = serde_json::from_slice(&std::fs::read(d.join("proxy.ready")).unwrap()).unwrap();
        assert_eq!(doc["generations"]["qualified"], qualified(&raw, &plan).unwrap());
        assert_eq!((doc["generations"]["armed"].as_u64(), doc["generations"]["resource"].as_u64(), doc["grants"].as_array().map(|a| a.len())),
            (Some(5), Some(7), Some(0)));
        assert!(d.join("link.ready").exists() && d.join("proxy.observed").exists() && !d.join("proxy.loss").exists());
        let end: serde_json::Value = serde_json::from_slice(&std::fs::read(d.join("proxy.end")).unwrap()).unwrap();
        assert_eq!(end["generated"], 0);
        let rows = std::fs::read_to_string(d.join("proxy/proxy.0000")).unwrap();
        assert!(rows.lines().count() > 10 && rows.lines().enumerate().all(|(i, l)| l.starts_with(&format!("[{},", i + 1))));
        assert!(rows.lines().last().unwrap().contains("\"done\""));
        std::fs::remove_dir_all(d.parent().unwrap()).unwrap();
    }

    /// F5: the terminal count is the forwarded media: sends with the grant at or after t0.
    #[test]
    fn media_count() {
        let d = fresh();
        proxy_only(&d);
        set(T0 - 2_500_000);
        let plan = Plan::new(Profile::Ample, Stage::Media, T0);
        let mut io = Memory::new(&d, T0 + 100_000);
        // Setup service before the release, one granted datagram before t0, then one downstream and one upstream after t0.
        io.inputs = vec![(T0 - 2_400_000, 0), (T0 - 500_000, 0), (T0 + 10_000, 0), (T0 + 20_000, 1)];
        let sends = io.sends.clone();
        forward(participant(&d, "proxy"), &plan, T0 + 21_000_000, io, &handoff("Ample"), (5, 7), 0xb2).unwrap();
        let sends = sends.borrow();
        let media = sends.iter().filter(|s| s.0 >= T0).count() as u64;
        assert_eq!((sends.len(), media), (4, 2));
        let end: serde_json::Value = serde_json::from_slice(&std::fs::read(d.join("proxy.end")).unwrap()).unwrap();
        assert_eq!(end["generated"].as_u64(), Some(media), "media sends only");
        std::fs::remove_dir_all(d.parent().unwrap()).unwrap();
    }

    /// F4: nothing is sent after a withholding or the zero-production seal,
    /// also with input queued when the withholding appears.
    #[test]
    fn no_send_after_seal() {
        for early in [false, true] {
            let d = fresh();
            proxy_only(&d);
            set(T0 - 2_500_000);
            let plan = Plan::new(Profile::Ample, Stage::Media, T0);
            let mut io = Memory::new(&d, u64::MAX);
            io.publish = false;
            io.withhold_on_input = !early;
            if early { withhold(&d, T0 - 2_500_000); }
            io.inputs = vec![(T0 - 2_490_000, 0), (T0 - 2_489_000, 1)];
            let sends = io.sends.clone();
            let r = forward(participant(&d, "proxy"), &plan, T0 + 21_000_000, io, &handoff("Ample"), (5, 7), 0xb2);
            assert!(sends.borrow().is_empty(), "sent after the withholding (early {early}): {:?}", sends.borrow());
            r.unwrap();
            let closed: serde_json::Value = serde_json::from_slice(&std::fs::read(d.join("proxy.closed")).unwrap()).unwrap();
            assert_eq!((closed["generated"].as_u64(), closed["cause"].as_str()), (Some(0), Some("withheld")));
            assert!(!d.join("proxy.observed").exists() && !d.join("proxy.end").exists());
            std::fs::remove_dir_all(d.parent().unwrap()).unwrap();
        }
    }

    /// F4: a revocation after the release stops forwarding at once.
    #[test]
    fn revoked_stops_forwarding() {
        let d = fresh();
        proxy_only(&d);
        set(T0 - 2_500_000);
        let plan = Plan::new(Profile::Ample, Stage::Media, T0);
        let mut io = Memory::new(&d, T0 + 1_000_000);
        io.revoke_at = Some(T0 + 5_000);
        io.inputs = vec![(T0 + 1_000, 0), (T0 + 6_000, 0), (T0 + 7_000, 1)];
        let sends = io.sends.clone();
        let r = forward(participant(&d, "proxy"), &plan, T0 + 21_000_000, io, &handoff("Ample"), (5, 7), 0xb2);
        assert!(sends.borrow().iter().all(|s| !s.2), "sent after the revocation: {:?}", sends.borrow());
        r.unwrap();
        let end: serde_json::Value = serde_json::from_slice(&std::fs::read(d.join("proxy.end")).unwrap()).unwrap();
        assert_eq!(end["generated"].as_u64(), Some(sends.borrow().len() as u64));
        crate::participant::golden("revoked.facts",&std::fs::read(d.join("proxy.facts")).unwrap());
        std::fs::remove_dir_all(d.parent().unwrap()).unwrap();
    }

    /// F14 (proxy): a ready defect stops before forwarding; a late proxy is ordinary.
    #[test]
    fn ready_defect_stops() {
        let d = fresh();
        proxy_only(&d);
        set(T0 - 2_500_000);
        let plan = Plan::new(Profile::Ample, Stage::Media, T0);
        let mut io = Memory::new(&d, u64::MAX);
        io.inputs = vec![(T0 - 2_490_000, 0)];
        let sends = io.sends.clone();
        let r = forward(participant(&d, "proxy"), &plan, T0 + 21_000_000, io, &handoff("Ample"), (0, 7), 0xb2);
        assert!(sends.borrow().is_empty(), "forwarded after a ready defect");
        assert!(r.is_err() && !d.join("proxy.ready").exists() && !d.join("proxy.closed").exists());
        std::fs::remove_dir_all(d.parent().unwrap()).unwrap();
        // Late but sound: setup service until the withholding, then a zero seal.
        let d = fresh();
        proxy_only(&d);
        set(T0 - 1_500_000);
        withhold(&d, T0 - 1_500_000);
        let mut io = Memory::new(&d, u64::MAX);
        io.publish = false;
        forward(participant(&d, "proxy"), &plan, T0 + 21_000_000, io, &handoff("Ample"), (5, 7), 0xb2).unwrap();
        assert!(!d.join("proxy.ready").exists());
        let closed: serde_json::Value = serde_json::from_slice(&std::fs::read(d.join("proxy.closed")).unwrap()).unwrap();
        assert_eq!(closed["cause"], "withheld");
        std::fs::remove_dir_all(d.parent().unwrap()).unwrap();
    }

    #[test]
    fn forward_withheld() {
        let d = fresh();
        proxy_only(&d);
        set(T0 - 2_500_000);
        let plan = Plan::new(Profile::Ample, Stage::Media, T0);
        withhold(&d, clock());
        let mut io = Memory::new(&d, u64::MAX);
        io.publish = false;
        forward(participant(&d, "proxy"), &plan, T0 + 21_000_000, io, &handoff("Ample"), (5, 7), 0xb2).unwrap();
        assert!(d.join("proxy.closed").exists(), "proxy zero-production seal on a withholding");
        let closed: serde_json::Value = serde_json::from_slice(&std::fs::read(d.join("proxy.closed")).unwrap()).unwrap();
        assert_eq!((closed["generated"].as_u64(), closed["cause"].as_str()), (Some(0), Some("withheld")));
        assert!(!d.join("proxy.observed").exists() && !d.join("proxy.end").exists());
        std::fs::remove_dir_all(d.parent().unwrap()).unwrap();
    }

    /// F12: a planned port in use is the ordinary bind cause, sealed; other opening failures are defects.
    #[test]
    fn bind_refusal_sealed() {
        let d = fresh();
        proxy_only(&d);
        set(T0 - 2_500_000);
        let plan = Plan::new(Profile::Ample, Stage::Media, T0);
        let in_use = |_: &Plan| -> Result<Socket> { Err(std::io::Error::from(std::io::ErrorKind::AddrInUse).into()) };
        let r = serve(participant(&d, "proxy"), &plan, &descriptor(), &handoff("Ample"), capture::Environment::fixture(), in_use);
        assert!(r.is_ok() && d.join("proxy.closed").exists(), "planned port in use not sealed as bind: {r:?}");
        let closed: serde_json::Value = serde_json::from_slice(&std::fs::read(d.join("proxy.closed")).unwrap()).unwrap();
        assert_eq!((closed["generated"].as_u64(), closed["cause"].as_str()), (Some(0), Some("bind")));
        assert!(!d.join("proxy").exists() && !d.join("proxy.ready").exists());
        std::fs::remove_dir_all(d.parent().unwrap()).unwrap();
        let d = fresh();
        proxy_only(&d);
        let capacity = |_: &Plan| -> Result<Socket> { Err(anyhow!("socket capacity")) };
        assert!(serve(participant(&d, "proxy"), &plan, &descriptor(), &handoff("Ample"), capture::Environment::fixture(), capacity).is_err());
        assert!(!d.join("proxy.closed").exists(), "a defect is never an ordinary bind");
        std::fs::remove_dir_all(d.parent().unwrap()).unwrap();
    }


    /// `i2.schema.SERVICES` records, printed by Python (`encode(s.as_dict())`).
    const AMPLE: &str = r#"{"bucket_B":4096,"byte_units":8000000,"edges":[],"initial_bps":78290712,"profile":"Ample","propagation_B":16777216,"propagation_packets":16384,"propagation_us":10000,"queue_B":262144,"reverse":"immediate","speeds":["V1"]}"#;
    const STEP: &str = r#"{"bucket_B":4096,"byte_units":8000000,"edges":[{"offset_us":3000000,"rate_bps":32621130},{"offset_us":9000000,"rate_bps":78290712}],"initial_bps":78290712,"profile":"Step","propagation_B":16777216,"propagation_packets":16384,"propagation_us":10000,"queue_B":262144,"reverse":"immediate","speeds":["V1","V2"]}"#;
    const PRESSURE: &str = r#"{"bucket_B":4096,"byte_units":8000000,"edges":[],"initial_bps":13600000,"profile":"I1-pressure","propagation_B":16777216,"propagation_packets":16384,"propagation_us":10000,"queue_B":85000,"reverse":"immediate","speeds":[]}"#;

    /// F11: the expected service settings equal the W1 records, byte for byte.
    #[test]
    fn service_golden() {
        for (profile, golden) in [(Profile::Ample, AMPLE), (Profile::Step, STEP), (Profile::Pressure, PRESSURE)] {
            let ours = encode(&service(&Plan::new(profile, Stage::Media, T0))).unwrap();
            assert_eq!(String::from_utf8(ours).unwrap().trim_end(), golden, "{profile:?} service settings");
        }
    }

    /// After the release: a withholding beside it, or a revocation of another
    /// generation, stops forwarding as a fault; `forward` then fails with a released terminal.
    #[test]
    fn fence_faults_after_release() {
        for which in ["withheld", "foreign_revoke"] {
            let (d, p) = setup();
            let mut f = Fence::new(p, T0 + 21_000_000);
            publish(&d);
            set(T0 - 900_000);
            assert!(!f.fenced(T0 - 900_000).unwrap() && f.released().is_some());
            if which == "withheld" { withhold(&d, T0 - 800_000); } else {
                let doc = json!({"at": T0 - 800_000, "binding": "armed", "generation": 9, "post": true});
                std::fs::write(d.join("proxy.revoked"), encode(&doc).unwrap()).unwrap();
            }
            assert!(f.fenced(T0 - 800_000).is_err(), "{which} after the release did not stop forwarding");
            assert!(matches!(f.into_parts().3, Some(Stop::Fault(_))), "{which} is a fault");
            std::fs::remove_dir_all(d.parent().unwrap()).unwrap();
        }
        let d = fresh();
        proxy_only(&d);
        set(T0 - 2_500_000);
        let plan = Plan::new(Profile::Ample, Stage::Media, T0);
        let mut io = Memory::new(&d, u64::MAX);
        io.inputs = vec![(T0 - 500_000, 0)];
        io.withhold_on_input = true;
        let r = forward(participant(&d, "proxy"), &plan, T0 + 21_000_000, io, &handoff("Ample"), (5, 7), 0xb2);
        assert!(r.is_err(), "a withholding beside the release ended as success");
        assert!(d.join("proxy.end").exists() && !d.join("proxy.closed").exists(), "released terminal after the fault");
        std::fs::remove_dir_all(d.parent().unwrap()).unwrap();
    }

    include!("capture_checks.rs");
}

#[cfg(test)]
mod joined;
