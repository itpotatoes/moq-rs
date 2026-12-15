//! W6 admission from i2.link.suite.conduct. The parent owns the suite,
//! its authorization, absolute wall, process group, actual exit and replay.
use super::hex64;
use crate::{
    journal::{Ordered, Writer},
    link::{drive_measured, Journal, Plan, Profile, Stage},
    participant::{arm_watchdog, encode, sha256},
    probes::{collect, Endpoints, Observation},
};
use crate::socket::Arm;
#[cfg(not(test))]
use crate::socket::Socket;
use anyhow::{bail, ensure, Context, Result};
use serde_json::{json, Value};
use std::{
    fs::File,
    io::{Read, Write},
    path::Path,
    sync::{atomic::{AtomicBool, Ordering}, mpsc},
    thread,
};

const STAGES: [&str; 4] = ["light", "saturated", "preload", "peak"];
const WALL: u64 = 45_000_000;
const REAP: u64 = 500_000;
const LEAD: u64 = 250_000;
const MAX_OFFERS: usize = 70_000;

fn control(path: &Path) -> Result<Value> {
    ensure!(path.symlink_metadata()?.is_file(), "UDP control file");
    let mut raw = Vec::new();
    File::open(path)?.take(65_537).read_to_end(&mut raw)?;
    ensure!(raw.len() <= 65_536, "UDP control size");
    let doc = serde_json::from_slice(&raw)?;
    ensure!(encode(&doc)? == raw, "UDP noncanonical control");
    Ok(doc)
}

struct Request {
    profile: Profile,
    stage: Stage,
    deadline: u64,
    run: u64,
    header: Value,
    pin: Value,
}

fn request(args: &[String], dir: &Path, now: fn() -> u64) -> Result<Request> {
    let [_, _, name, raw] = args else { bail!("UDP arguments") };
    let stage = match name.as_str() {
        "light" => Stage::Light,
        "saturated" => Stage::Saturated,
        "preload" => Stage::Preload,
        "peak" => Stage::Peak,
        _ => bail!("UDP stage"),
    };
    let deadline = raw.parse::<u64>().context("UDP work deadline")?;
    ensure!(deadline.to_string() == *raw && now() < deadline, "UDP work deadline");
    ensure!(dir.ends_with(name) && dir.read_dir()?.next().is_none(), "UDP directory");
    let parent = dir.parent().context("UDP directory")?;
    let reserved = control(&parent.join("reserved")).context("UDP reservation control")?;
    let b = &reserved["binding"];
    let a = &b["attempt"];
    let label = a["slot"]["profile"].as_str().context("UDP profile")?;
    let profile = match label {
        "Step" => Profile::Step,
        "Ample" => Profile::Ample,
        "I1-pressure" => Profile::Pressure,
        _ => bail!("UDP profile"),
    };
    let slot = json!({"version":"mv.i2.1","fixture":"udp-suite.v1","profile":profile,
        "arm":null,"speed":null,"block":null,"inherited_manifest_sha256":null});
    let number = a["number"].as_u64().context("UDP attempt number")?;
    let run = a["run"].as_str().context("UDP attempt run")?;
    ensure!(matches!(number, 1 | 2) && run.len() == 16 &&
        run.bytes().all(|c| matches!(c,b'0'..=b'9'|b'a'..=b'f')) &&
        hex64(&a["manifest_sha256"]) && *a == json!({"manifest_sha256":a["manifest_sha256"],
            "slot":slot,"run":run,"number":number}), "UDP attempt");
    let root = parent.parent().and_then(Path::parent).context("UDP directory")?;
    let start = b["start"].as_u64().context("UDP binding start")?;
    let end = start.checked_add(WALL).context("UDP binding deadline")?;
    let pin = &b["protocol"];
    ensure!(parent == root.join(label).join(number.to_string())
        && hex64(pin) && hex64(&b["permission"])
        && (if number == 1 { b["previous"].is_null() } else { hex64(&b["previous"]) })
        && *b == json!({"attempt":a,"permission":b["permission"],"protocol":pin,
            "previous":b["previous"],"preflight":[4194304,8388608],
            "root":root,"start":start,"deadline":end}), "UDP binding");
    ensure!(deadline == (end - REAP), "UDP work deadline");

    // Reconstruct Grant.event and require the exact, canonical controls.
    let event = |s: Option<&str>, status: &str| json!({"kind":"Suite","profile":profile,
        "suite_try":number,"stage":s,"status":status,"evidence_sha256":null,"protocol_sha256":pin});
    let unstarted = STAGES.map(|s| event(Some(s), "unstarted"));
    ensure!(reserved == json!({"at":reserved["at"],"binding":b,"event":event(None,"reserved"),
        "stages":unstarted}), "UDP reservation");
    let started = control(&parent.join("started")).context("UDP start control")?;
    let intent = control(&parent.join(format!("{name}.intent"))).context("UDP intent control")?;
    ensure!(started == json!({"at":started["at"],"event":event(None,"started")}), "UDP start");
    ensure!(intent == json!({"at":intent["at"],"event":event(Some(name),"started")})
        && !parent.join(format!("{name}.return")).try_exists()?
        && !parent.join("checked").try_exists()? && !parent.join("outcome").try_exists()?,
        "UDP intent");
    let mut cursor = start;
    for doc in [&reserved, &started, &intent] {
        let at = doc["at"].as_u64().context("UDP control order")?;
        ensure!(cursor <= at && at < deadline, "UDP control order");
        cursor = at;
    }
    ensure!(cursor <= now(), "UDP control order");
    // i2.contracts.codec.Model.stable_id and i2.schema.Header.for_attempt
    let id = sha256(&encode(&json!(["mv.i2.1","Slot",slot]))?);
    let header = json!({"clock":"CLOCK_MONOTONIC","version":"mv.i2.1",
        "record_version":"mv.i2.records.2","fixture":"udp-suite.v1","role":format!("proxy.{name}"),
        "slot_id":id,"run":run,"manifest_sha256":a["manifest_sha256"]});
    Ok(Request { profile, stage, deadline, run: u64::from_str_radix(run, 16)?, header, pin: pin.clone() })
}

type Finish = (u64, u64, u64);

#[cfg(not(test))]
impl AsRef<Arm> for Socket {
    fn as_ref(&self) -> &Arm { &self.arm }
}

#[cfg(not(test))]
fn open(plan: &Plan) -> Result<([Socket; 2], Socket, [Arm; 3])> {
    open_ordered(plan, Socket::open)
}

fn open_ordered<S: AsRef<Arm>>(plan: &Plan, mut make: impl FnMut(&Plan, usize) -> Result<S>)
    -> Result<([S; 2], S, [Arm; 3])> {
    let endpoints = [make(plan, 0)?, make(plan, 1)?];
    let proxy = make(plan, 2)?;
    let arms = [endpoints[0].as_ref().clone(), endpoints[1].as_ref().clone(), proxy.as_ref().clone()];
    Ok((endpoints, proxy, arms))
}

#[cfg(not(test))]
fn finishes(endpoints: &[Socket; 2]) -> Result<[Finish; 2]> {
    finishes_ordered(endpoints, Socket::finish)
}

fn finishes_ordered<S>(endpoints: &[S; 2], mut finish: impl FnMut(&S) -> Result<Finish>) -> Result<[Finish; 2]> {
    Ok([finish(&endpoints[0])?, finish(&endpoints[1])?])
}

// Only the test binary substitutes sockets. It runs the same two independent
// loops, writer, cutoff and serializers as the scheduled W6 child.
#[cfg(test)]
use crate::tests::udp_tests::{open, finishes};

// A failure can precede the first offer or occur between two groups.
// The next read/write must not wait for another emission to notice it.
struct Checked<'a, E> {
    io: E,
    failed: &'a AtomicBool,
}

impl<E: Endpoints> Endpoints for Checked<'_, E> {
    fn now(&self) -> u64 { self.io.now() }

    fn write(&mut self, side: usize, data: &[u8]) -> Result<usize> {
        ensure!(!self.failed.load(Ordering::Acquire), "UDP service failed");
        self.io.write(side, data)
    }

    fn read(&mut self, index: usize) -> Result<crate::link::Read> {
        ensure!(!self.failed.load(Ordering::Acquire), "UDP service failed");
        self.io.read(index)
    }
}

fn save(writer: &mut Writer, name: &str, observations: &[Observation]) -> Result<()> {
    for (shard, rows) in observations.chunks(65_536).enumerate() {
        let mut raw = Vec::with_capacity(rows.len() * 128);
        for row in rows {
            let before = raw.len();
            serde_json::to_writer(&mut raw, row)?;
            raw.push(b'\n');
            ensure!(raw.len() - before <= 256, "UDP observation width");
        }
        writer.auxiliary(&format!("{name}.{shard:04}"), &raw)?;
    }
    Ok(())
}

pub(super) fn entry(args: &[String], now: fn() -> u64) -> Result<()> {
    let dir = std::env::current_dir()?;
    let req = request(args, &dir, now)?;
    arm_watchdog(req.deadline, now)?;
    let process = format!("{:016x}", uuid::Uuid::new_v4().as_u64_pair().0);
    let t0 = now().checked_add(LEAD).context("UDP epoch")?;
    ensure!(t0 < req.deadline && t0 <= u64::MAX - WALL, "UDP epoch");
    let plan = Plan::new(req.profile, req.stage, t0);
    plan.check()?;
    let mut writer = Writer::udp(&dir);
    // Exclusive creation also fences a second process racing the same intent.
    writer.auxiliary("settings", &encode(&json!(plan))?)?;
    File::open(&dir)?.sync_all()?;
    let (endpoints, mut proxy, arms) = open(&plan).context("UDP socket arm")?;

    let (mut tx, mut rx) = (Vec::with_capacity(MAX_OFFERS), Vec::with_capacity(MAX_OFFERS));
    let (mut journal, mut start) = (Journal::default(), 0);
    let (fenced, done, failed) = (AtomicBool::new(false), AtomicBool::new(false), AtomicBool::new(false));
    let (send, receive) = mpsc::sync_channel(Ordered::CAPACITY);
    let (driven, final_proxy, probes, written) = thread::scope(|scope| -> Result<_> {
        let sink = &mut writer;
        let failure = &failed;
        let recorder = thread::Builder::new().name("udp-writer".into()).spawn_scoped(scope, move || {
            for (seq, op) in receive {
                sink.emit(seq, op).inspect_err(|_| failure.store(true, Ordering::Release))?;
            }
            Ok::<_,anyhow::Error>(())
        })?;
        let worker = thread::Builder::new().name("udp-endpoints".into()).spawn_scoped(scope, || {
            // No disk writes on either timing loop. collect notifies only once
            // the last actual TX return plus 160 ms has passed. Continue to
            // receive through the proxy's Done and two final empty reads.
            let mut probes = Checked { io: endpoints, failed: &failed };
            let result = collect(&mut probes, &plan, req.deadline, || {
                fenced.store(true, Ordering::Release);
                Ok(done.load(Ordering::Acquire))
            }, |row| {
                let buffer = match row { Observation::Tx(..) => &mut tx, Observation::Rx(..) => &mut rx };
                ensure!(buffer.len() < MAX_OFFERS, "UDP observation ceiling");
                buffer.push(row);
                Ok(())
            });
            if result.is_err() { failed.store(true, Ordering::Release); }
            result?;
            let through = now();
            Ok::<_,anyhow::Error>((through, finishes(&probes.io)?))
        })?;
        let driven = drive_measured(&mut proxy, &plan, req.deadline, &mut journal, &mut start, |_| {
            ensure!(!failed.load(Ordering::Acquire), "UDP endpoint or writer failed");
            Ok(fenced.load(Ordering::Acquire))
        }, |seq, op| send.try_send((seq,op)).context("UDP journal queue"));
        drop(send);
        let final_proxy = proxy.finish();
        if driven.is_err() || final_proxy.is_err() {
            failed.store(true, Ordering::Release);
        } else {
            done.store(true, Ordering::Release);
        }
        drop(proxy);
        let joined = worker.join().map_err(|_| anyhow::anyhow!("UDP endpoint panic"));
        let written = recorder.join().map_err(|_| anyhow::anyhow!("UDP writer panic"));
        Ok((driven, final_proxy, joined.flatten(), written.flatten()))
    })?;
    let stop = now();
    // Keep prefixes even on failure. Seal the durable proxy counters before
    // returning an error so a sticky loss retains its original scope.
    let saved = save(&mut writer, "tx", &tx).and_then(|_| save(&mut writer, "rx", &rx));
    let (rows, _, _) = writer.seal(&journal, req.run, stop)?;
    written?;
    saved?;
    if let (Err(service), Err(endpoint)) = (&driven, &probes) {
        bail!("UDP service {service:#}, endpoint {endpoint:#}");
    }
    driven?;
    let proxy_finish = final_proxy?;
    let (through, [a,b]) = probes?;
    ensure!(start < t0 && t0 <= through && through <= stop && now() < req.deadline,
        "UDP stage clock");
    let facts = json!({"header":req.header,"pin":req.pin,"process":process,
        "start":start,"through":through,"stop":stop,
        "rows":{"proxy":rows,"tx":tx.len(),"rx":rx.len()},
        "sockets":[[arms[0],a],[arms[1],b],[arms[2],proxy_finish]],
        "lost":0,"truncated":0,"eagain":true});
    // Only the parent knows the actual exit status, after waitpid.
    std::io::stdout().lock().write_all(&encode(&facts)?)?;
    Ok(())
}

#[cfg(test)]
mod factory_tests {
    use super::*;

    struct Endpoint(Arm);
    impl AsRef<Arm> for Endpoint {
        fn as_ref(&self) -> &Arm { &self.0 }
    }

    #[test]
    fn production_socket_factory() {
        let plan = Plan::new(Profile::Step, Stage::Light, 1_000_000);
        for fail in 0..=3 {
            let mut calls = Vec::new();
            let result = open_ordered(&plan, |p, index| {
                calls.push(index);
                ensure!(index != fail, "arm refused");
                Ok(Endpoint(Arm { port:p.ports[index], requested:4_194_304, readback:8_388_608,
                    overflow:1, inode:11+index as u64, drops:0, at:123 }))
            });
            assert_eq!(calls, (0..=fail.min(2)).collect::<Vec<_>>());
            assert_eq!(result.is_ok(), fail == 3);
            if let Ok((endpoints, proxy, arms)) = result {
                assert_eq!(arms.map(|a| a.port), plan.ports);
                assert_eq!(proxy.0.inode, 13);
                for error in [11, 12, 0] {
                    let mut events = Vec::new();
                    let cut = finishes_ordered(&endpoints, |s| {
                        events.push(s.0.inode);
                        ensure!(s.0.inode != error, "cut refused");
                        Ok((s.0.inode, 0, 456))
                    });
                    assert_eq!(events, if error == 11 { vec![11] } else { vec![11, 12] });
                    assert_eq!(cut.ok(), (error == 0).then_some([(11, 0, 456), (12, 0, 456)]));
                }
            }
        }
    }
}

#[cfg(test)]
mod request_tests {
    use super::*;
    include!("udp_request_checks.rs");
}
