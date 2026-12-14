//! W8 proxy participant. The release protocol is the role's own module, the
//! stop fence is polled by W6's `link::drive`. No launch or retry authority.
use crate::link::{Plan, Profile, Stage};
use crate::participant::{arm_watchdog, read_projection, Descriptor, Grant, Participant, Poll};
use anyhow::{bail, ensure, Context, Result};
use std::path::PathBuf;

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

/// `i2_proxy --i2` entry. Verifies the descriptor, projection and plan, then
/// refuses before binding: the native proxy journal writer and the qualified
/// handoff generation are integration points (W8 report).
pub fn entry(args: &[String], now: fn() -> u64) -> Result<()> {
    let d = Descriptor::parse(args, now(), &["proxy"])?;
    arm_watchdog(d.watchdog, now)?;
    let (config, _) = read_projection(&d)?;
    plan(&config, d.t0).context("plan")?;
    bail!("I2 proxy forwarding is not bound in this build (native journal writer and qualified handoff)")
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::participant::{encode, sha256, GRANT, VERSION};
    use serde_json::json;
    use std::{cell::Cell, collections::BTreeMap};
    thread_local! { static NOW: Cell<u64> = const { Cell::new(0) }; }
    fn clock() -> u64 { NOW.with(|n| n.get()) }
    fn set(t: u64) { NOW.with(|n| n.set(t)) }
    const T0: u64 = 2_020_000_000;
    const RUN: &str = "00000000000000b2";

    fn participant(dir: &std::path::Path, role: &str) -> Participant {
        let args: Vec<String> = ["i2_proxy", "--i2", role, RUN, "comparison.v1", "2020000000", "5", &"ab".repeat(32),
            &"cd".repeat(32), if role == "relay" { "6" } else { "-1" }, "2041000000"].iter().map(|s| s.to_string()).collect();
        let d = Descriptor::parse(&args, T0 - 20_000_000, &["proxy", "relay", "v0"]).unwrap();
        Participant::new(&d, vec!["proxy".into(), "relay".into(), "v0".into()], dir, clock).unwrap()
    }

    fn setup() -> PathBuf {
        let d = std::env::temp_dir().join(format!("w8-px-{}", uuid::Uuid::new_v4())).join(RUN);
        std::fs::create_dir_all(&d).unwrap();
        set(T0 - 3_000_000);
        let g = BTreeMap::from([("clock".to_string(), 1u64)]);
        for r in ["proxy", "relay", "v0"] { participant(&d, r).ready(&g, &[GRANT]).unwrap(); }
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
}
