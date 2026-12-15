//! Only linked into the i2-offline libtest executable. No endpoint is opened.
use super::*;
use std::sync::atomic::{AtomicBool, Ordering};

thread_local! {
    static ACTIVE: AtomicBool = const { AtomicBool::new(false) };
    static FUTURE: AtomicBool = const { AtomicBool::new(false) };
}

pub(super) fn active() -> bool {
    ACTIVE.with(|x| x.load(Ordering::Relaxed))
}

// Fault only the acknowledgement stamp, leaving deadlines, polling, the
// launcher and every other native time on the shared monotonic epoch.
fn stamp() -> u64 {
    now() + if FUTURE.with(|x| x.swap(false, Ordering::Relaxed)) { 200_000 } else { 0 }
}

fn wait_until(t: u64) {
    std::thread::sleep(Duration::from_micros(t.saturating_sub(now())));
}

// Wired calls this after owner.finish and the runtime join, before gauge/seal.
// Mirrors the quiet/drain handshake in network::settle for the memory endpoint.
pub(super) fn settle<O: Owner>(w: &Wired<O>) -> Result<()> {
    ensure!(w.endpoint.is_none() && w.runtime.is_none() && w.owner.is_none(), "live owner");
    let sink = w.journal.as_ref().context("journal")?.sink();
    sink(json!({"kind":"quiescent","at":now()}));
    File::create_new(w.dir.join(format!("{}.quiet", w.name)))?;
    while !w.dir.join("drain").exists() {
        ensure!(now() < w.drain + 3_000_000, "drain fence");
        std::thread::sleep(Duration::from_millis(2));
    }
    Ok(())
}

struct Memory {
    wired: Wired<Role>,
    links: Vec<Arc<Link>>,
    generation: u64,
    case: String,
    race: Option<std::thread::JoinHandle<Result<()>>>,
}

impl Memory {
    fn setup_links(&mut self, p: &Participant) -> Result<()> {
        let w = &mut self.wired;
        let observer = Observer::new(u64::from_str_radix(&p.run, 16)?, now,
            w.journal.as_ref().context("journal")?.sink());
        let relay = w.name == "relay";
        let peers = if relay {
            p.mark("listen.ready")?;
            w.peers.clone()
        } else {
            let port = u16::try_from(w.config["peer"].as_u64().context("peer")?)?;
            BTreeMap::from([((Ipv4Addr::LOCALHOST, port).into(), w.name.into())])
        };
        w.resource = Some(self.generation + 1);
        for (peer, name) in peers {
            let link = observer.link(relay, viewer(&name)?, peer, w.drain)?;
            link.enable_i2_meter()?;
            self.links.push(link);
        }
        if w.name == "shared" {
            p.mark("upload.ready")?;
        }
        // Script the failure at the native recorder, ordered against the
        // real launcher by its quota/commit test observer, never by a timer.
        if w.name == "v0" && matches!(self.case.as_str(), "role_first" | "launcher_first") {
            let journal = w.journal.as_ref().unwrap().clone();
            let path = w.dir.clone();
            let deadline = p.t0;
            let first = self.case == "role_first";
            self.race = Some(std::thread::spawn(move || {
                let trigger = if first { "joined.quota" } else { "release.json" };
                while !path.join(trigger).exists() {
                    ensure!(now() < deadline, "missing decision trigger");
                    std::thread::sleep(Duration::from_micros(200));
                }
                journal.sink()(json!({"kind":"bad","at":now(),"oversize":"x".repeat(2048)}));
                ensure!(journal.lost(), "loss did not stick");
                Ok(())
            }));
        }
        Ok(())
    }
}

impl Stages for Memory {
    fn setup(&mut self, p: &Participant) -> std::result::Result<(), Refusal> {
        self.setup_links(p).map_err(|e| (None, e))?;
        if self.case == "missing" && self.wired.name == "relay" {
            let rt = self.wired.runtime().map_err(|e| (None,e))?;
            setup_wait(rt, p, std::future::pending::<()>())?;
        }
        if self.case == "missing" && self.wired.name == "v0" {
            return Err((Some("handshake"), anyhow!("missing peer")));
        }
        Ok(())
    }

    fn arm(&mut self, dir: &Path) -> std::result::Result<(), Refusal> {
        self.wired.stamp = now();
        for link in &self.links {
            link.arm_release_i2(dir, self.generation).map_err(|e| (None,e.into()))?;
        }
        if self.case == "revoke" && self.wired.name == "v0" {
            self.links[0].revoke("setup");
        }
        Ok(())
    }

    fn readback(&mut self) -> std::result::Result<Readback, Unready> {
        let w = &self.wired;
        let mut out = w.external().map_err(Unready::Defect)?;
        let mut grants = vec![];
        for link in &self.links {
            let (_, key, generation) = link.release_readback().map_err(|e| Unready::Unlive(e.into()))?;
            out.insert(key, generation);
            let setup = w.owner.as_ref().unwrap().joined_setup(link.viewer).map_err(Unready::Defect)?;
            let prefix = link.viewer.map_or_else(|| "up".to_string(), |v| v.to_string());
            for (id, _) in setup.media {
                out.insert(format!("{prefix}/{id}"), generation);
            }
            if setup.publish.is_some() {
                out.insert(format!("{prefix}/publish_ok"), generation);
                out.insert(format!("{prefix}/sink"), generation);
            } else {
                out.insert("namespace".into(), generation);
            }
            grants.push(release::GRANT);
        }
        out.insert("writer".into(), self.generation);
        if w.config.get("policy").is_some() || w.config["dynamic"] == true {
            out.insert("policy".into(), self.generation);
        }
        Ok((out, grants))
    }

    fn native(&self) -> Option<Native> { self.wired.native() }

    fn extend(&mut self, to: u64) -> Result<()> {
        self.wired.extend(to)?;
        if self.case == "future" && self.wired.name == "v0" {
            FUTURE.with(|x| x.store(true, Ordering::Relaxed));
        }
        Ok(())
    }

    fn produce(&mut self, grant: &Grant) -> Result<(u64, Option<u64>)> {
        ensure!(grant.due(now()), "early");
        let w = &mut self.wired;
        if self.case == "panic" && w.name == "v0" {
            panic!("injected after observation");
        }
        let role = w.owner.as_mut().context("role")?;
        let rt = w.runtime.as_ref().context("runtime")?;
        let cut = match self.case.as_str() {
            "terminal" => Some(5_000_000),
            "before" => Some(0),
            "positive_elapsed" => Some(1),
            _ => None,
        };
        rt.block_on(role.joined_schedule(cut))?;
        if let Some(delta) = cut {
            let actual = w.config["t0_us"].as_u64().unwrap() + delta;
            wait_until(actual);
            for l in &self.links {
                l.i2_accept_stop(actual, "closed")?;
                l.event(json!({"kind":"connection_end","closed":true,"terminal":now()}));
            }
        }
        Ok(role.generated())
    }

    fn finish(&mut self, released: bool) -> Result<()> {
        if let Some(task) = self.race.take() {
            task.join().map_err(|_| anyhow!("loss worker panic"))??;
        }
        if released && !matches!(self.case.as_str(), "terminal" | "before" | "positive_elapsed") {
            wait_until(self.wired.drain + 1);
            for l in &self.links {
                l.i2_accept_stop(self.wired.drain, "drain")?;
                l.event(json!({"kind":"connection_end","closed":true,"terminal":now()}));
            }
        }
        self.links.clear();
        self.wired.finish(released)
    }
}

#[test]
#[ignore = "requires i2.tests.joined supervisor and sealed descriptors"]
fn participant() -> Result<()> {
    ACTIVE.with(|x| x.store(true, Ordering::Relaxed));
    let tail: Vec<_> = std::env::args().skip_while(|s| s != "--").skip(1).collect();
    let generation = tail[1].parse::<u64>()?;
    let result = release::role_entry(&tail[1..], now(), stamp, |d, config, dir| {
        let wired = Wired::bind(d, config, dir)?;
        Ok(Memory { wired, links: vec![], generation, case: tail[0].clone(), race: None })
    });
    if let Err(e) = &result {
        fs::write(format!("{}.test-error", tail[3]), format!("{e:#}"))?;
    }
    result
}
