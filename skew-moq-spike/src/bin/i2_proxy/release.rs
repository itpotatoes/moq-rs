//! W8 proxy participant. The release protocol is the role's own module, the
//! stop fence is polled by W6's `link::drive`. No launch or retry authority.
use crate::journal::{Writer, BUDGET};
use crate::link::{drive, Journal, Plan, Port, Profile, Stage};
use crate::participant::{arm_watchdog, encode, read_projection, Descriptor, Grant, Participant, Poll};
use crate::socket::Socket;
use anyhow::{bail, ensure, Context, Result};
use sha2::{Digest, Sha256};
use std::{collections::BTreeMap, path::{Path, PathBuf}};

const CHECK_US: u64 = 1_000;

/// `fenced(now)` for `link::drive`. True once forwarding may end: a verified
/// withholding (after the zero-production seal), or an observed release and
/// terminal records of both senders. Polls the shared lock at most every 1 ms.
pub struct Fence {
    p: Participant, grant: Option<Grant>, closed: bool, next: u64, deadline: u64, dir: PathBuf,
}
impl Fence {
    pub fn new(p: Participant, deadline: u64) -> Self {
        let dir = p.dir.clone();
        Self { p, grant: None, closed: false, next: 0, deadline, dir }
    }
    pub fn released(&self) -> Option<&Grant> { self.grant.as_ref() }
    /// The participant, its grant if released, and whether it is fenced.
    pub fn into_parts(self) -> (Participant, Option<Grant>, bool) { (self.p, self.grant, self.closed) }
    pub fn fenced(&mut self, now: u64) -> Result<bool> {
        ensure!(now < self.deadline, "proxy watchdog");
        if self.closed { return Ok(true); }
        if now < self.next { return Ok(false); }
        self.next = now + CHECK_US;
        if self.grant.is_none() {
            match self.p.poll()? {
                Poll::Pending => return Ok(false),
                Poll::Withheld => {
                    self.p.close_generator("withheld")?;
                    self.closed = true;
                    return Ok(true);
                }
                Poll::Released(g) => self.grant = Some(g),
            }
        }
        let ended = |role: &str| -> Result<bool> {
            Ok(self.dir.join(format!("{role}.end")).try_exists()? || self.dir.join(format!("{role}.closed")).try_exists()?)
        };
        self.closed = ended("relay")? && ended("v0")?;
        Ok(self.closed)
    }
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

/// The qualified generation: the launcher places the W6 `mv.i2.handoff.2`
/// document of the matching profile's passed suite in the attempt directory.
/// Its canonical digest, reduced to a nonzero 63-bit value, equals
/// `i2.entry.release.qualified` on the launcher side.
pub fn qualified(raw: &[u8], plan: &Plan) -> Result<u64> {
    let doc: serde_json::Value = serde_json::from_slice(raw)?;
    ensure!(raw.len() <= 65536 && encode(&doc)? == raw, "noncanonical handoff");
    let profile = serde_json::to_value(plan.profile)?;
    ensure!(doc["version"] == "mv.i2.handoff.2" && doc["service"]["profile"] == profile
        && doc["event"]["status"] == "handoff" && doc["event"]["profile"] == profile, "handoff profile");
    let h = Sha256::digest(raw);
    Ok((u64::from_be_bytes(h[..8].try_into()?) >> 1) | 1)
}

/// Ready, then one fenced forwarding loop with the bounded journal, then the
/// participant terminal record. Generic over the port so the same sequence
/// runs on an inert port offline.
pub fn forward<P: Port>(p: Participant, plan: &Plan, watchdog: u64, mut io: P, handoff: &[u8], arm: (u64, u64),
    run: u64) -> Result<P> {
    let qualified = qualified(handoff, plan)?;
    let dir = p.dir.clone();
    let mut writer = Writer::open(&dir.join("proxy"), &dir.join("proxy.loss"), BUDGET)?;
    std::fs::write(dir.join("proxy").join("settings"), serde_json::to_vec(plan)?)?;
    p.mark("link.ready")?;
    let (armed, inode) = arm;
    let generations = BTreeMap::from([("armed".to_string(), armed), ("clock".into(), (p.clock)()),
        ("qualified".into(), qualified), ("recorder".into(), writer_generation(&dir)?), ("resource".into(), inode)]);
    // The proxy holds no session, so it carries no session grant.
    let late = p.ready(&generations, &[]).err();
    let mut fence = Fence::new(p, watchdog);
    let mut journal = Journal::default();
    let driven = drive(&mut io, plan, watchdog, &mut journal, |t| fence.fenced(t), |seq, op| writer.emit(seq, op));
    let sealed = writer.seal(&journal, run, io.now());
    let (p, grant, fenced) = fence.into_parts();
    driven?;
    sealed?;
    match grant {
        Some(g) if late.is_none() && fenced => p.end(&g, journal.persisted[0] as u64, None)?,
        None if fenced => {}
        _ => bail!("proxy ended without a fence; ready: {late:?}"),
    }
    Ok(io)
}

/// The recorder generation is the journal directory's inode, fresh per attempt.
fn writer_generation(dir: &Path) -> Result<u64> {
    use std::os::unix::fs::MetadataExt;
    Ok(std::fs::metadata(dir.join("proxy"))?.ino().max(1))
}

/// `i2_proxy --i2` entry: descriptor, watchdog, projection and plan, the W6
/// handoff, the media socket, then `forward` and the final socket fence.
pub fn entry(args: &[String], now: fn() -> u64) -> Result<()> {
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
    let socket = Socket::open(&plan, 2)?;
    let arm = ((uuid::Uuid::new_v4().as_u64_pair().0 >> 1) | 1, socket.arm.inode.max(1));
    let socket = forward(p, &plan, d.watchdog, socket, &handoff, arm, u64::from_str_radix(&d.run, 16)?)?;
    let fin = socket.finish()?;
    std::fs::write(dir.join("proxy").join("finish"), encode(&serde_json::json!(fin))?)?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::participant::{sha256, GRANT, VERSION};
    use serde_json::json;
    use std::{cell::Cell, collections::BTreeMap};
    thread_local! { static NOW: Cell<u64> = const { Cell::new(0) }; }
    fn clock() -> u64 { NOW.with(|n| n.get()) }
    fn set(t: u64) { NOW.with(|n| n.set(t)) }
    const T0: u64 = 2_020_000_000;
    const RUN: &str = "00000000000000b2";

    fn participant(dir: &std::path::Path, role: &str) -> Participant {
        let args: Vec<String> = ["i2_proxy", "--i2", role, RUN, "comparison.v1", "2020000000", "5", &"ab".repeat(32),
            &"cd".repeat(32), if role == "relay" { "6" } else { "-1" }, "2041000000", &"ef".repeat(32)].iter().map(|s| s.to_string()).collect();
        let d = Descriptor::parse(&args, T0 - 20_000_000, &["proxy", "relay", "v0"]).unwrap();
        Participant::new(&d, vec!["proxy".into(), "relay".into(), "v0".into()], dir, clock).unwrap()
    }

    fn setup() -> PathBuf {
        let d = std::env::temp_dir().join(format!("w8-px-{}", uuid::Uuid::new_v4())).join(RUN);
        std::fs::create_dir_all(&d).unwrap();
        set(T0 - 3_000_000);
        let g = BTreeMap::from([("clock".to_string(), 1u64)]);
        for r in ["proxy", "relay", "v0"] {
            participant(&d, r).ready(&g, if r == "proxy" { &[] } else { &[GRANT] }).unwrap();
        }
        d
    }

    fn publish(d: &std::path::Path) {
        let mut refs = BTreeMap::new();
        for r in ["proxy", "relay", "v0"] { refs.insert(r, sha256(&std::fs::read(d.join(format!("{r}.ready"))).unwrap())); }
        let mut doc = json!({"run": RUN, "t0": T0, "manifest": "cd".repeat(32), "version": VERSION,
            "ready": refs, "at": T0 - 1_000_000, "quota": {}});
        doc["id"] = json!(sha256(&encode(&doc).unwrap()));
        std::fs::write(d.join("release.json"), encode(&doc).unwrap()).unwrap();
    }

    #[test]
    fn fence_after_both_senders() {
        let d = setup();
        let mut f = Fence::new(participant(&d, "proxy"), T0 + 21_000_000);
        assert!(!f.fenced(T0 - 2_000_000).unwrap());
        publish(&d);
        set(T0 - 900_000);
        assert!(!f.fenced(T0 - 1_999_500).unwrap());     // rate limited, no poll yet
        assert!(f.released().is_none());
        assert!(!f.fenced(T0 - 900_000).unwrap());
        assert!(f.released().is_some() && d.join("proxy.observed").exists());
        std::fs::write(d.join("relay.end"), b"{}\n").unwrap();
        assert!(!f.fenced(T0 + 15_000_000).unwrap());
        std::fs::write(d.join("v0.closed"), b"{}\n").unwrap();
        assert!(f.fenced(T0 + 15_002_000).unwrap());
        assert!(f.fenced(T0 + 21_000_000).is_err());
        std::fs::remove_dir_all(d.parent().unwrap()).unwrap();
    }

    #[test]
    fn fence_on_withholding() {
        let d = setup();
        let mut f = Fence::new(participant(&d, "proxy"), T0 + 21_000_000);
        set(T0 - 1_900_000);
        let w = json!({"run": RUN, "t0": T0, "manifest": "cd".repeat(32), "version": VERSION, "at": T0 - 1_900_000});
        std::fs::write(d.join("withheld"), encode(&w).unwrap()).unwrap();
        assert!(f.fenced(T0 - 1_900_000).unwrap());
        assert!(f.released().is_none());
        let closed: serde_json::Value = serde_json::from_slice(&std::fs::read(d.join("proxy.closed")).unwrap()).unwrap();
        assert_eq!(closed["generated"], 0);
        std::fs::remove_dir_all(d.parent().unwrap()).unwrap();
    }

    #[test]
    fn plan_matches_w6() {
        let ok = json!({"profile": "Step", "server": 47800, "client": 47802, "ports": {"proxy": 47805}});
        let p = plan(&ok, T0).unwrap();
        assert_eq!(p.edges.iter().copied().collect::<Vec<_>>(), vec![(T0 + 3_000_000, 32_621_130), (T0 + 9_000_000, 78_290_712)]);
        assert!(plan(&json!({"profile": "Step", "server": 47800, "client": 47803, "ports": {"proxy": 47805}}), T0).is_err());
        assert!(plan(&json!({"profile": "step"}), T0).is_err());
    }

    /// Inert port: no datagram, time from the participant clock. It writes the
    /// senders' terminal records once its clock passes `ends`.
    struct Inert { dir: PathBuf, ends: u64 }
    impl Port for Inert {
        fn now(&self) -> u64 { clock() }
        fn receive(&mut self) -> Result<crate::link::Read> {
            if clock() >= self.ends && !self.dir.join("relay.end").exists() {
                std::fs::write(self.dir.join("relay.end"), b"{}\n").unwrap();
                std::fs::write(self.dir.join("v0.end"), b"{}\n").unwrap();
            }
            Ok(crate::link::Read::Empty)
        }
        fn send(&mut self, _: usize, _: &[u8]) -> Result<usize> { bail!("inert port sends nothing") }
        fn poll(&mut self, request: u64) -> Result<(u64, u64, u64, crate::link::Wake)> {
            let start = clock();
            set(request);
            Ok((start, request - start, request, crate::link::Wake::Timer))
        }
    }

    fn handoff(profile: &str) -> Vec<u8> {
        encode(&json!({"version": "mv.i2.handoff.2", "binding": {}, "outcome": "1".repeat(64), "review": "e".repeat(64),
            "service": {"profile": profile}, "event": {"kind": "Suite", "profile": profile, "status": "handoff"}})).unwrap()
    }

    fn proxy_only(d: &Path) {
        set(T0 - 3_000_000);
        let g = BTreeMap::from([("clock".to_string(), 1u64)]);
        for r in ["relay", "v0"] { participant(d, r).ready(&g, &[GRANT]).unwrap(); }
    }

    #[test]
    fn forward_after_release() {
        let base = std::env::temp_dir().join(format!("w8-px-{}", uuid::Uuid::new_v4()));
        let d = base.join(RUN);
        std::fs::create_dir_all(&d).unwrap();
        proxy_only(&d);
        let plan = Plan::new(Profile::Step, Stage::Media, T0);
        // Wrong profile or a forged document: refused before ready.
        assert!(forward(participant(&d, "proxy"), &plan, T0 + 21_000_000, Inert { dir: d.clone(), ends: T0 },
            &handoff("Ample"), (5, 7), 0xb2).is_err());
        assert!(!d.join("proxy.ready").exists());
        assert!(qualified(&[handoff("Step").as_slice(), b" "].concat(), &plan).is_err());
        // Golden value shared with i2.entry.release.qualified (test_release.Qualified).
        assert_eq!(qualified(&handoff("Step"), &plan).unwrap(), 294_332_075_124_466_977);
        let raw = handoff("Step");
        set(T0 - 2_500_000);
        let io = PublishFirst { io: Inert { dir: d.clone(), ends: T0 + 1_000_000 }, dir: d.clone(), done: false };
        forward(participant(&d, "proxy"), &plan, T0 + 21_000_000, io, &raw, (5, 7), 0xb2).unwrap();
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
        std::fs::remove_dir_all(&base).unwrap();
    }

    /// Publishes the release on the first receive after the proxy's ready.
    struct PublishFirst { io: Inert, dir: PathBuf, done: bool }
    impl Port for PublishFirst {
        fn now(&self) -> u64 { self.io.now() }
        fn receive(&mut self) -> Result<crate::link::Read> {
            if !self.done && self.dir.join("proxy.ready").exists() {
                self.done = true;
                set(T0 - 1_000_000);
                publish(&self.dir);
            }
            self.io.receive()
        }
        fn send(&mut self, side: usize, data: &[u8]) -> Result<usize> { self.io.send(side, data) }
        fn poll(&mut self, request: u64) -> Result<(u64, u64, u64, crate::link::Wake)> { self.io.poll(request) }
    }

    #[test]
    fn forward_withheld() {
        let base = std::env::temp_dir().join(format!("w8-px-{}", uuid::Uuid::new_v4()));
        let d = base.join(RUN);
        std::fs::create_dir_all(&d).unwrap();
        proxy_only(&d);
        set(T0 - 2_500_000);
        let plan = Plan::new(Profile::Ample, Stage::Media, T0);
        let w = json!({"run": RUN, "t0": T0, "manifest": "cd".repeat(32), "version": VERSION, "at": T0 - 1_900_000});
        std::fs::write(d.join("withheld"), encode(&w).unwrap()).unwrap();
        let io = forward(participant(&d, "proxy"), &plan, T0 + 21_000_000, Inert { dir: d.clone(), ends: u64::MAX },
            &handoff("Ample"), (5, 7), 0xb2).unwrap();
        let _ = io;
        let closed: serde_json::Value = serde_json::from_slice(&std::fs::read(d.join("proxy.closed")).unwrap()).unwrap();
        assert_eq!((closed["generated"].as_u64(), closed["cause"].as_str()), (Some(0), Some("withheld")));
        assert!(!d.join("proxy.observed").exists() && !d.join("proxy.end").exists());
        std::fs::remove_dir_all(&base).unwrap();
    }
}
