//! Re-exec the unit-test binary to isolate cwd and stdout just like the
//! stage callback. No production test switch, live socket or media fixture.
use crate::participant::encode;
use serde_json::{json, Value};
use std::{
    env, fs,
    path::{Path, PathBuf},
    process::{Command, Output},
    sync::atomic::{AtomicU64, Ordering},
};

const STAGES: [&str; 4] = ["light", "saturated", "preload", "peak"];
const TIMES: [u64; 4] = [20_500_000, 22_900_000, 30_800_000, 31_900_000];
const WORK: &str = "64500000";
static NOW: AtomicU64 = AtomicU64::new(0);

fn clock() -> u64 {
    NOW.load(Ordering::SeqCst)
}

#[test]
fn stage_child() -> anyhow::Result<()> {
    let Ok(args) = env::var("W8_UDP_UNIT_ARGS") else { return Ok(()) };
    NOW.store(env::var("W8_UDP_UNIT_CLOCK")?.parse()?, Ordering::SeqCst);
    let args: Vec<String> = serde_json::from_str(&args)?;
    if inject("closed") {
        use std::os::fd::{AsFd,AsRawFd};
        let saved=std::io::stdout().as_fd().try_clone_to_owned()?;
        let (reader,broken)=std::io::pipe()?;
        drop(reader);
        // SAFETY: this exact-test child owns stdout and restores it before
        // returning to the harness. Both file handles outlive dup2.
        assert_eq!(unsafe{libc::dup2(broken.as_raw_fd(),1)},1);
        let result=crate::release::entry(&args,clock);
        assert_eq!(unsafe{libc::dup2(saved.as_raw_fd(),1)},1);
        return result;
    }
    crate::release::entry(&args, clock)
}

fn invoke(dir: &Path, at: u64, tail: &[&str]) -> Output {
    invoke_fault(dir, at, tail, "")
}

fn invoke_fault(dir: &Path, at: u64, tail: &[&str], failure: &str) -> Output {
    let mut args = vec!["i2_proxy", "--i2-udp"];
    args.extend_from_slice(tail);
    Command::new(env::current_exe().unwrap())
        .args(["--exact", "tests::udp_tests::stage_child", "--nocapture"])
        .current_dir(dir)
        .env("W8_UDP_UNIT_FAILURE", failure)
        .env("W8_UDP_UNIT_CLOCK", at.to_string())
        .env("W8_UDP_UNIT_ARGS", serde_json::to_string(&args).unwrap())
        .output().unwrap()
}

pub(crate) fn fresh() -> PathBuf {
    let path = env::temp_dir().join(format!("udp-{}", uuid::Uuid::new_v4()));
    fs::create_dir(&path).unwrap();
    path.canonicalize().unwrap()
}

// i2/link/suite.py Grant.binding, Grant.event, reserve and conduct.
// Synthetic identities and times follow i2/tests/link/{fixtures,test_saved}.py.
pub(crate) fn controls(root: &Path, profile: &str, number: u64) -> PathBuf {
    let dir = root.join(profile).join(number.to_string());
    fs::create_dir_all(&dir).unwrap();
    let pin = "f".repeat(64);
    let event = |stage: Option<&str>, status: &str| json!({
        "kind":"Suite","profile":profile,"suite_try":number,"stage":stage,
        "status":status,"protocol_sha256":pin,"evidence_sha256":null
    });
    let slot = json!({"version":"mv.i2.1","fixture":"udp-suite.v1","arm":null,
        "profile":profile,"block":null,"inherited_manifest_sha256":null,"speed":null});
    let attempt = json!({"slot":slot, "number":number,"manifest_sha256":"d".repeat(64),
        "run":if number == 1 {"12345678abcdef00"} else {"0123456789abcdef"}});
    let binding = json!({"attempt":attempt,"root":root,"start":20_000_000,"deadline":65_000_000,
        "preflight":[4194304,8388608],"protocol":pin,"permission":number.to_string().repeat(64),
        "previous":(number==2).then(|| "b".repeat(64))});
    let stages: Vec<_> = STAGES.iter().map(|s| event(Some(s), "unstarted")).collect();
    let write = |name: &str, doc: Value| fs::write(dir.join(name), encode(&doc).unwrap()).unwrap();
    write("reserved", json!({"at":20_000_100,"event":event(None,"reserved"),
                            "binding":binding,"stages":stages}));
    write("started", json!({"at":20_000_200,"event":event(None,"started")}));
    dir
}

pub(crate) fn intent(dir: &Path, idx: usize) -> PathBuf {
    let stage = STAGES[idx];
    let mut doc: Value = serde_json::from_slice(&fs::read(dir.join("started")).unwrap()).unwrap();
    doc["event"]["stage"] = stage.into();
    doc["at"] = TIMES[idx].into();
    fs::write(dir.join(format!("{stage}.intent")), encode(&doc).unwrap()).unwrap();
    fs::create_dir(dir.join(stage)).unwrap();
    dir.join(stage)
}

pub(crate) fn read(path: &Path) -> Value {
    let raw = fs::read(path).unwrap();
    let v: Value = serde_json::from_slice(&raw).unwrap();
    assert_eq!(encode(&v).unwrap(), raw);
    v
}

fn rejected(dir: &Path, args: &[&str], reason: &str) {
    let result = invoke(dir, TIMES[0], args);
    let error = String::from_utf8(result.stderr).unwrap();
    assert!(!result.status.success() && error.contains(reason), "{args:?}: {error}");
    assert!(!dir.join("settings").exists());
    assert!(!dir.join("capture").exists());
}

#[test]
fn w8_b10_udp_refusals() {
    let dir = intent(&controls(&fresh(), "Step", 1), 0);
    for args in [vec![], vec!["light"], vec!["light",WORK,"extra"]] {
        rejected(&dir, &args, "UDP arguments");
    }
    for stage in ["media", "fit", "Peak", "../light", ""] {
        rejected(&dir, &[stage, WORK], "UDP stage");
    }
    for bad in ["064500000", "+64500000", "64500001", "65000000", "0", "true"] {
        rejected(&dir, &["light", bad], "UDP work deadline");
    }
    rejected(&dir, &["peak",WORK], "UDP directory");
    fs::write(dir.join("tx.0000"), b"existing").unwrap();
    rejected(&dir, &["light",WORK], "UDP directory");
    assert_eq!(fs::read(dir.join("tx.0000")).unwrap(), b"existing");
}

#[test]
fn w8_b10_udp_binding() {
    for (name, key, value, reason) in [
        ("reserved", "/binding/attempt/slot/profile", json!("unknown"), "UDP profile"),
        ("reserved", "/binding/attempt/slot/fixture", json!("pressure.v1"), "UDP attempt"),
        ("reserved", "/binding/attempt/number", json!(true), "UDP attempt"),
        ("reserved", "/binding/protocol", json!("A".repeat(64)), "UDP binding"),
        ("reserved", "/binding/preflight/1", json!(4194304), "UDP binding"),
        ("reserved", "/binding/previous", json!("a".repeat(64)), "UDP binding"),
        ("reserved", "/binding/deadline", json!(65000001), "UDP binding"),
        ("reserved", "/event/suite_try", json!(2), "UDP reservation"),
        ("reserved", "/stages/0/stage", json!("peak"), "UDP reservation"),
        ("started", "/at", json!(20000099), "UDP control order"),
        ("light.intent", "/event/stage", json!("peak"), "UDP intent"),
        ("light.intent", "/at", json!(TIMES[0]+1), "UDP control order"),
    ] {
        let root = controls(&fresh(), "Step", 1);
        let dir = intent(&root, 0);
        let path = root.join(name);
        let mut doc = read(&path);
        *doc.pointer_mut(key).unwrap() = value;
        fs::write(path, encode(&doc).unwrap()).unwrap();
        rejected(&dir, &["light",WORK], reason);
    }
    let root = controls(&fresh(), "Step", 1);
    let dir = intent(&root, 0);
    let path = root.join("reserved");
    fs::write(&path, serde_json::to_vec(&read(&path)).unwrap()).unwrap();
    rejected(&dir, &["light",WORK], "UDP noncanonical");
}

#[test]
fn w8_b10_udp_retry_and_expiry() {
    let suite = controls(&fresh(), "I1-pressure", 2);
    let dir = intent(&suite, 0);
    for (at, reason) in [(64_500_000, "UDP work deadline"), (64_250_000, "UDP epoch")] {
        let output = invoke(&dir, at, &["light", WORK]);
        assert!(!output.status.success());
        assert!(String::from_utf8_lossy(&output.stderr).contains(reason));
        assert!(dir.read_dir().unwrap().next().is_none());
    }
    let result = invoke(&dir, TIMES[0], &["light", WORK]);
    assert!(result.status.success(), "{}", String::from_utf8_lossy(&result.stderr));
    assert!(String::from_utf8_lossy(&result.stdout).contains("0123456789abcdef"));
    rejected_replay(&dir);
}

fn rejected_replay(dir: &Path) {
    let saved = fs::read(dir.join("proxy.0000")).unwrap();
    let replay = invoke(dir, TIMES[0], &["light", WORK]);
    assert!(!replay.status.success());
    assert_eq!(fs::read(dir.join("proxy.0000")).unwrap(), saved);
}

#[test]
fn w8_b10_udp_io_failures() {
    for (fault, reason) in [("journal","proxy journal loss"), ("cut","late proxy input"),
                            ("endpoint","late endpoint input"), ("short","probe short send")] {
        let dir = intent(&controls(&fresh(), "Step", 1), 0);
        let result = invoke_fault(&dir, TIMES[0], &["light", WORK], fault);
        let error = String::from_utf8_lossy(&result.stderr);
        assert!(!result.status.success() && error.contains(reason), "{fault}: {error}");
        assert!(!String::from_utf8_lossy(&result.stdout).contains("\"header\""));
        assert!(!dir.join("capture").exists());
        if fault == "journal" {
            let loss = read(&dir.join("proxy.loss"));
            assert_eq!(loss[0], "mv.i2.loss.1");
            assert_eq!(loss[1], "12345678abcdef00");
            assert_eq!(loss[6], 1);
            assert!(loss[7].as_u64().unwrap() > 0);
            assert_eq!(fs::read(dir.join("proxy.0000")).unwrap(), b"prior");
        }
    }
}

#[test]
fn w8_b10_udp_stages() {
    let root = fresh();
    for profile in ["Step","Ample","I1-pressure"] {
        let suite = controls(&root, profile, 1);
        let mut processes = std::collections::HashSet::new();
        for (i, stage) in STAGES.into_iter().enumerate() {
            let dir = intent(&suite, i);
            let result = invoke(&dir, TIMES[i], &[stage,WORK]);
            assert!(result.status.success(), "{profile} {stage}: {}", String::from_utf8_lossy(&result.stderr));
            let out = String::from_utf8(result.stdout).unwrap();
            let raw = out.lines().find_map(|line| line.find('{').map(|pos| &line[pos..])).expect("UDP stdout");
            let v: Value = serde_json::from_str(raw).unwrap();
            assert_eq!(format!("{raw}\n").as_bytes(), encode(&v).unwrap());
            assert_eq!(v.as_object().unwrap().len(), 11);
            assert!(v.get("exit").is_none());
            assert_eq!(v["header"]["role"], format!("proxy.{stage}"));
            assert_eq!(v["header"]["run"], "12345678abcdef00");
            assert_eq!(v["pin"], "f".repeat(64));
            assert!(processes.insert(v["process"].as_str().unwrap().to_owned()));
            assert_eq!((&v["lost"],&v["truncated"],&v["eagain"]), (&json!(0),&json!(0),&json!(true)));
            let plan = read(&dir.join("settings"));
            assert_eq!(plan["stage"], stage);
            assert_eq!(plan["profile"], profile);
            assert_eq!(plan["ports"], json!([47810,47811,47812]));
            assert_eq!(v["sockets"].as_array().unwrap().len(), 3);
            assert!(v["start"].as_u64() < plan["t0"].as_u64());
            assert!(v["through"].as_u64() <= v["stop"].as_u64());
            let preload = if profile == "I1-pressure" {194} else {386};
            assert_eq!(v["rows"]["tx"], [60,70000,preload,6120][i]);
            assert!(v["rows"]["rx"].as_u64().unwrap() > 0);
            let mut files = 1;
            for kind in ["proxy","tx","rx"] {
                let n = v["rows"][kind].as_u64().unwrap() as usize;
                for start in (0..n).step_by(65536) {
                    let data = fs::read(dir.join(format!("{kind}.{:04}",start/65536))).unwrap();
                    let mut lines = data.split_inclusive(|&b| b==10);
                    assert!(lines.clone().all(|l| l.len()<=256 && l.ends_with(b"\n")));
                    assert_eq!(lines.by_ref().count(), (n-start).min(65536));
                    files += 1;
                }
            }
            assert_eq!(dir.read_dir().unwrap().count(), files);
        }
    }
}

// Each simulated poll hands the sole virtual clock to the endpoint worker.
// It advances to the earlier of the requested wake and next offer/drain,
// returns any datagrams actually written, then waits for the next poll.
// A channel close after Done unblocks the final two EAGAIN reads.
use crate::{
    link::{Plan, Port, Read, Wake},
    probes::{offer, Endpoints},
    socket::Arm,
};
use std::{collections::VecDeque, mem, sync::mpsc, time::Duration};
use anyhow::{ensure, Result};

type Packets = VecDeque<(usize,Vec<u8>,u64)>;
struct Turn(u64, Packets);

pub(crate) struct Proxy {
    request: mpsc::Sender<Turn>,
    answer: mpsc::Receiver<Turn>,
    input: Packets,
    output: Packets,
    arm: Arm,
}

pub(crate) struct Probes {
    request: mpsc::Receiver<Turn>,
    answer: mpsc::Sender<Turn>,
    input: Packets,
    output: Packets,
    ready: bool,
    at: u64,
    n: usize,
    plan: Plan,
    arms: [Arm;2],
    short: bool,
    excess: usize,
    panic_on_write: bool,
}

fn inject(fault: &str) -> bool {
    env::var("W8_UDP_UNIT_FAILURE").as_deref() == Ok(fault)
}

pub(crate) fn open(plan:&Plan) -> Result<(Probes,Proxy,[Arm;3])> {
    ensure!(serde_json::from_slice::<Value>(&fs::read("settings")?)?==json!(plan),"settings before arm");
    for name in ["tx.0000","rx.0000"] {
        if inject(name){fs::write(name,b"prior")?;}
    }
    if inject("journal") {
        use std::io::Write;
        fs::File::create_new("proxy.0000")?.write_all(b"prior")?;
    }
    let arms = plan.ports.map(|port| Arm {
        port, requested:4_194_304, readback:8_388_608, overflow:1,
        inode:clock()+u64::from(port), drops:0, at:clock(),
    });
    let (request,requests) = mpsc::channel();
    let (answer,answers) = mpsc::channel();
    let endpoints = Probes {
        request:requests, answer, input:Packets::new(), output:Packets::new(),
        ready:false, at:clock(), n:0, plan:plan.clone(), arms:[arms[0].clone(), arms[1].clone()],
        short:inject("short"),
        excess:if inject("excess"){70_001-60}else{0},
        panic_on_write:inject("panic"),
    };
    let proxy = Proxy {
        request, answer:answers, input:Packets::new(), output:Packets::new(), arm:arms[2].clone(),
    };
    Ok((endpoints,proxy,arms))
}

impl Port for Proxy {
    fn now(&self)->u64 { clock() }
    fn receive(&mut self)->Result<Read> {
        Ok(match self.input.pop_front() {
            Some((side,data,at)) => Read::Packet(side,data,at),
            None => Read::Empty,
        })
    }
    fn send(&mut self,side:usize,data:&[u8])->Result<usize> {
        self.output.push_back((side,data.to_vec(),clock()));
        Ok(data.len())
    }
    fn poll(&mut self, request:u64)->Result<(u64,u64,u64,Wake)> {
        let start = clock();
        self.request.send(Turn(request,mem::take(&mut self.output)))?;
        let Turn(at,input) = self.answer.recv_timeout(Duration::from_secs(3))?;
        self.input = input;
        let why = if at == request { Wake::Timer }
            else if self.input.is_empty() { Wake::Interrupt } else { Wake::Input };
        NOW.store(at,Ordering::SeqCst);
        Ok((start,request-start,at,why))
    }
}

impl Proxy {
    pub(crate) fn finish(&self)->Result<(u64,u64,u64)> {
        ensure!(!inject("cut"), "late proxy input");
        ensure!(self.input.is_empty() && self.output.is_empty(), "unread proxy data");
        Ok((self.arm.inode,0,clock()))
    }
}

impl Endpoints for Probes {
    fn now(&self)->u64 { self.at }
    fn write(&mut self,side:usize,data:&[u8])->Result<usize> {
        assert!(!self.panic_on_write,"endpoint write");
        if self.short { return Ok(data.len()-1); }
        self.output.push_back((side,data.to_vec(),self.at));
        self.n += 1;
        Ok(data.len())
    }
    fn read(&mut self,index:usize)->Result<Read> {
        if self.excess>0 && self.n>0 && index==1 {
            self.excess-=1;
            return Ok(Read::Packet(0,crate::probes::payload(1,0,96),self.at));
        }
        if let Some((side,_,_)) = self.input.front() {
            if *side != index {
                let (s,data,at) = self.input.pop_front().unwrap();
                return Ok(Read::Packet(s,data,at));
            }
            return Ok(Read::Empty);
        }
        if index == 1 {
            if self.ready {
                self.answer.send(Turn(self.at,mem::take(&mut self.output)))?;
                self.ready = false;
            }
            match self.request.recv_timeout(Duration::from_secs(3)) {
                Ok(Turn(request,input)) => {
                    self.ready = true;
                    self.input = input;
                    let next = match offer(&self.plan,self.n) {
                        Some((offset,_,_)) => self.plan.t0+offset,
                        None => self.plan.t0+offer(&self.plan,self.n-1).unwrap().0+160_000,
                    };
                    self.at = if next > self.at { request.min(next) } else { request };
                }
                // A failed proxy cannot advance a virtual clock to the next
                // TX. Bound the test even when cancellation is broken.
                Err(mpsc::RecvTimeoutError::Disconnected) => {
                    ensure!(offer(&self.plan,self.n).is_none(), "proxy gone before TX fence");
                }
                Err(e) => return Err(e.into()),
            }
        }
        Ok(Read::Empty)
    }
}

pub(crate) fn finishes(endpoints:&Probes)->Result<[(u64,u64,u64);2]> {
    if inject("late"){NOW.store(64_500_000,Ordering::SeqCst);}
    if inject("joined"){NOW.fetch_add(5,Ordering::SeqCst);}
    ensure!(!inject("endpoint"), "late endpoint input");
    ensure!(endpoints.input.is_empty() && endpoints.output.is_empty(), "unread endpoint data");
    Ok(endpoints.arms.each_ref().map(|arm| (arm.inode,0,clock())))
}

include!("udp_output_checks.rs");
