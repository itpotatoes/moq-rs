//! Stage 2a run-log controls (R9, S1, S5, S6, T1–T3); the logic is in
//! `skew_moq::mv::s2a::check`. Exit 0 only when no check fails (and, with
//! `--require-support`, none is unsupported). Qualification needs every
//! input, the launcher's prelaunch manifest included (T1): without it the
//! binding check is unsupported, which fails under `--require-support`.
//! localhost, unshaped — wiring check, not a result.
use skew_moq::mv::s2a::check::{check, Evidence, LABEL};

fn main() {
    let mut args: Vec<String> = std::env::args().skip(1).collect();
    let require_support = args.iter().any(|a| a == "--require-support");
    args.retain(|a| a != "--require-support");
    let mut prelaunch_path = None;
    if let Some(i) = args.iter().position(|a| a == "--prelaunch") {
        if i + 1 >= args.len() {
            eprintln!("--prelaunch needs a path");
            std::process::exit(2)
        }
        prelaunch_path = Some(args.remove(i + 1));
        args.remove(i);
    }
    if args.len() < 2 || args.len() > 5 {
        eprintln!("mv_2a_check DECISIONS.jsonl OUT.json [S2A_EVENTS.jsonl|-] [S2A_INPUTS.jsonl|-] [PROFILE.json|-] \
                   [--prelaunch PRELAUNCH.json] [--require-support]");
        std::process::exit(2)
    }
    let opt = |i: usize| args.get(i).filter(|p| p.as_str() != "-").cloned();
    let verify = || -> Result<(serde_json::Value, bool), String> {
        use sha2::{Digest, Sha256};
        let read = |path: String| -> Result<Vec<u8>, String> {
            use std::io::Read;
            let mut raw = Vec::new();
            let max = 128 * 1024 * 1024;
            std::fs::File::open(path).map_err(|e| e.to_string())?
                .take(max + 1).read_to_end(&mut raw).map_err(|e| e.to_string())?;
            if raw.len() as u64 > max {return Err("file exceeds bound".into());}
            std::str::from_utf8(&raw).map_err(|e| e.to_string())?;
            Ok(raw)
        };
        let text = |p| String::from_utf8(read(p)?).map_err(|e| e.to_string());
        let log = read(args[0].clone())?;
        let events = opt(2).map(text).transpose()?;
        let inputs = opt(3).map(text).transpose()?;
        let profile = opt(4).map(read).transpose()?;
        let prelaunch = prelaunch_path.clone().map(read).transpose()?;
        let report = check(&Evidence { log: &log, events: events.as_deref(), inputs: inputs.as_deref(),
            profile: profile.as_deref(), prelaunch: prelaunch.as_deref() });
        let mut json = report.json;
        json["decision_sha256"] = serde_json::json!(format!("{:x}",Sha256::digest(&log)));
        if let Some(raw)=&prelaunch {
            let pre:serde_json::Value=serde_json::from_slice(raw).map_err(|e| e.to_string())?;
            json["run_id"]=pre["run_id"].clone();
        }
        let ok = report.failed.is_empty() && (!require_support || report.unsupported.is_empty());
        Ok((json,ok))
    };
    let (mut json, ok) = std::panic::catch_unwind(verify)
        .unwrap_or_else(|_| Err("publisher evaluator panic".into()))
        .unwrap_or_else(|error|(serde_json::json!({"error":error,"label":LABEL}),false));
    json["scope"] = "publisher only".into();
    json["qualifies"] = false.into();
    json["log"] = serde_json::json!(args[0]);
    json["prelaunch"] = serde_json::json!(prelaunch_path);
    json["require_support"] = require_support.into();
    json["exit_ok"] = ok.into();
    let write = || -> std::io::Result<()> {
        let mut out = std::fs::File::create_new(&args[1])?;
        serde_json::to_writer_pretty(&mut out, &json)?;
        out.sync_all()
    };
    if let Err(e)=write() {
        eprintln!("{LABEL} publisher verdict write failed {e}");
        std::process::exit(2)
    }
    println!("{LABEL} publisher only, exit_ok {ok}, opportunities {}",json["opportunities"]);
    std::process::exit(if ok { 0 } else { 1 })
}
