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
    crate::release::entry(&args, clock)
}

fn invoke(dir: &Path, at: u64, tail: &[&str]) -> Output {
    let mut args = vec!["i2_proxy", "--i2-udp"];
    args.extend_from_slice(tail);
    Command::new(env::current_exe().unwrap())
        .args(["--exact", "tests::udp_tests::stage_child", "--nocapture"])
        .current_dir(dir)
        .env("W8_UDP_UNIT_CLOCK", at.to_string())
        .env("W8_UDP_UNIT_ARGS", serde_json::to_string(&args).unwrap())
        .output().unwrap()
}

fn fresh() -> PathBuf {
    let path = env::temp_dir().join(format!("udp-{}", uuid::Uuid::new_v4()));
    fs::create_dir(&path).unwrap();
    path.canonicalize().unwrap()
}

// i2/link/suite.py Grant.binding, Grant.event, reserve and conduct.
// Synthetic identities and times follow i2/tests/link/{fixtures,test_saved}.py.
fn controls(root: &Path, profile: &str, number: u64) -> PathBuf {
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

fn intent(dir: &Path, idx: usize) -> PathBuf {
    let stage = STAGES[idx];
    let mut doc: Value = serde_json::from_slice(&fs::read(dir.join("started")).unwrap()).unwrap();
    doc["event"]["stage"] = stage.into();
    doc["at"] = TIMES[idx].into();
    fs::write(dir.join(format!("{stage}.intent")), encode(&doc).unwrap()).unwrap();
    fs::create_dir(dir.join(stage)).unwrap();
    dir.join(stage)
}

fn read(path: &Path) -> Value {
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
fn w8_b10_udp_stages() {
    let root = env::var_os("W8_UDP_GOLDEN").map(PathBuf::from).unwrap_or_else(fresh);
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
            if env::var_os("W8_UDP_GOLDEN").is_some() {
                fs::write(suite.join(format!("{stage}.stdout")),encode(&v).unwrap()).unwrap();
            }
        }
    }
}
