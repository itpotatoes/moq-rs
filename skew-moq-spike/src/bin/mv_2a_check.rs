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
    let log = std::fs::read(&args[0]).expect("read decision log");
    // Evidence files are read as bytes and kept as text only if valid UTF-8;
    // otherwise they are lossily decoded so that every bad line is a parse gap.
    let text = |p: String| {
        let raw = std::fs::read(p).expect("read evidence");
        String::from_utf8(raw).unwrap_or_else(|e| String::from_utf8_lossy(e.as_bytes()).into_owned())
    };
    let events = opt(2).map(text);
    let inputs = opt(3).map(text);
    let profile = opt(4).map(|p| std::fs::read(p).expect("read profile"));
    let prelaunch = prelaunch_path.as_ref().map(|p| std::fs::read(p).expect("read prelaunch manifest"));
    let report = check(&Evidence { log: &log, events: events.as_deref(), inputs: inputs.as_deref(),
        profile: profile.as_deref(), prelaunch: prelaunch.as_deref() });
    let mut json = report.json;
    json["log"] = serde_json::json!(args[0]);
    json["prelaunch"] = serde_json::json!(prelaunch_path);
    json["require_support"] = serde_json::json!(require_support);
    let ok = report.failed.is_empty() && !(require_support && !report.unsupported.is_empty());
    json["exit_ok"] = serde_json::json!(ok);
    let mut out = std::fs::File::create_new(&args[1]).expect("create OUT (create-only)");
    serde_json::to_writer_pretty(&mut out, &json).expect("write OUT");
    println!("{LABEL}: replay {}, driver fresh mismatches {}, opportunities {}, failed {:?}, unsupported {:?}",
        json["replay_exact"], json["driver_fresh_choice"]["mismatches"], json["opportunities"],
        report.failed, report.unsupported);
    std::process::exit(if ok { 0 } else { 1 })
}
