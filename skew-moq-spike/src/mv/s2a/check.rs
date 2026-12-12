//! Stage 2a run-log controls (R9, S1, S5, S6), reading the run's evidence
//! only. Every control is computed from the LOGGED decision rows, so a
//! changed driver selector in the library that produced and replays the log
//! is still caught by the fresh driver evaluation at every ordinal.
//!
//! Each check reports `pass`, `fail` or `unsupported` (no qualifying
//! support); an unsupported check is never reported clean.
//! localhost, unshaped — wiring check, not a result.
use mv_chooser::{
    audit::{self, Header, Input, Summary}, evaluate, Action, Arm, Batch, Choice, Class, Counts, Decision, Event,
    Rate, Signals, ARMS,
};
use serde::Deserialize;
use serde_json::{json, Value};
use std::collections::{BTreeMap, BTreeSet};

pub const LABEL: &str = "localhost, unshaped — wiring check, not a result";

/// Signals the fixed permission table governs (p₀ is read by every arm).
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
enum Signal {
    Fast,
    Live,
    Cuts,
    Opening,
}
const SIGNALS: [Signal; 4] = [Signal::Fast, Signal::Live, Signal::Cuts, Signal::Opening];

/// Fixed poison permission table (slice v1 §3, critique §9), written down
/// here independently of `Arm::rule`, the rule under test. Before the first
/// complete report every arm uses gS and key I (reads p₀ and fast only).
/// After it: PR and B2 read fast; GS reads opening priors and cutoffs; GI
/// and N2 read live rates and cutoffs; SN reads fast, live rates and cutoffs.
pub fn may_read(arm: Arm, arrived: bool, s: &str) -> bool {
    let s = match s {
        "fast" => Signal::Fast,
        "live" => Signal::Live,
        "cuts" => Signal::Cuts,
        _ => Signal::Opening,
    };
    permitted(arm, arrived, s)
}

fn permitted(arm: Arm, arrived: bool, s: Signal) -> bool {
    use Arm::*;
    use Signal::*;
    if !arrived {
        return s == Fast;
    }
    match arm {
        PR | B2 => s == Fast,
        GS => matches!(s, Opening | Cuts),
        GI | N2 => matches!(s, Live | Cuts),
        SN => matches!(s, Fast | Live | Cuts),
    }
}

#[derive(Deserialize)]
struct Row {
    kind: String,
    payload: Value,
}

#[derive(Deserialize)]
struct BatchRow {
    input: Input,
    transition: Batch,
}

/// The run's evidence. Only the decision log is required.
pub struct Evidence<'a> {
    pub log: &'a [u8],
    pub events: Option<&'a str>,
    pub inputs: Option<&'a str>,
    pub profile: Option<&'a [u8]>,
}

pub struct Report {
    pub json: Value,
    pub failed: Vec<String>,
    pub unsupported: Vec<String>,
}

#[derive(Default)]
struct Verdicts {
    failed: Vec<String>,
    unsupported: Vec<String>,
}

impl Verdicts {
    fn set(&mut self, name: &str, st: &str, r: &mut serde_json::Map<String, Value>) {
        match st {
            "fail" => self.failed.push(name.to_owned()),
            "unsupported" => self.unsupported.push(name.to_owned()),
            _ => {}
        }
        r.insert(format!("{name}_status"), json!(st));
    }
}

fn status(supported: bool, ok: bool) -> &'static str {
    match (supported, ok) {
        (false, _) => "unsupported",
        (true, true) => "pass",
        (true, false) => "fail",
    }
}

fn same(a: &Choice, b: &Choice) -> bool {
    a.chosen == b.chosen && a.order == b.order && a.tied == b.tied && a.unconstrained == b.unconstrained
}

fn key_of(v: &Value) -> Option<(u64, u64, u64, u64)> {
    Some((v["generation"].as_u64()?, v["membership"].as_u64()?, v["id"].as_u64()?, v["serial"].as_u64()?))
}

fn key_json(k: mv_chooser::PermitId) -> (u64, u64, u64, u64) {
    (k.generation, k.membership, u64::from(k.id), k.serial)
}

/// The decision log, parsed into typed rows (no replay needed).
struct Parsed {
    header: Header,
    batches: Vec<BatchRow>,
    /// (batch index into `batches`, decision)
    decisions: Vec<(usize, Decision)>,
    summary: Option<Summary>,
}

fn parse(log: &[u8]) -> Result<Parsed, String> {
    let mut lines = log.split(|&b| b == b'\n').filter(|l| !l.is_empty());
    let first: Row = serde_json::from_slice(lines.next().ok_or("empty log")?).map_err(|e| e.to_string())?;
    let header: Header = serde_json::from_value(first.payload).map_err(|e| e.to_string())?;
    let (mut batches, mut decisions, mut summary) = (Vec::new(), Vec::new(), None);
    for line in lines {
        let row: Row = serde_json::from_slice(line).map_err(|e| e.to_string())?;
        match row.kind.as_str() {
            "batch" => batches.push(serde_json::from_value(row.payload).map_err(|e| e.to_string())?),
            "decision" => {
                let d: Decision = serde_json::from_value(row.payload["step"]["decision"].clone()).map_err(|e| e.to_string())?;
                decisions.push((batches.len().checked_sub(1).ok_or("decision before any batch")?, d));
            }
            "summary" => summary = Some(serde_json::from_value(row.payload).map_err(|e| e.to_string())?),
            other => return Err(format!("unknown row kind {other}")),
        }
    }
    Ok(Parsed { header, batches, decisions, summary })
}

pub fn check(ev: &Evidence) -> Report {
    let mut r = serde_json::Map::new();
    let mut vs = Verdicts::default();
    r.insert("label".into(), json!(LABEL));
    r.insert("log_sha256".into(), json!(mv_chooser::sha256(ev.log)));
    // 1. Exact replay by the crate (the library that is linked here).
    let replay = audit::replay(ev.log);
    r.insert("replay_exact".into(), json!(replay.is_ok()));
    r.insert("replay_error".into(), json!(replay.as_ref().err()));
    vs.set("replay", if replay.is_ok() { "pass" } else { "fail" }, &mut r);
    let parsed = match parse(ev.log) {
        Ok(p) => p,
        Err(e) => {
            r.insert("parse_error".into(), json!(e));
            vs.set("parse", "fail", &mut r);
            return finish(r, vs);
        }
    };
    let h = &parsed.header;
    let n = h.profile.opening8.len();
    r.insert("driver".into(), json!(format!("{:?}", h.driver)));
    r.insert("batches".into(), json!(parsed.batches.len()));
    r.insert("decisions".into(), json!(parsed.decisions.len()));

    // Installed report columns by sequence, as the inputs carried them.
    let mut reports: BTreeMap<u64, (Vec<u32>, Vec<u8>)> = BTreeMap::new();
    let mut rejections = 0u64;
    for b in &parsed.batches {
        for e in &b.input.events {
            if let Event::Report(s) = e {
                let (mut live, mut cuts) = (vec![0u32; n], vec![0u8; n]);
                for lane in &s.lanes {
                    if (lane.slot as usize) < n {
                        live[lane.slot as usize] = lane.rate8;
                        cuts[lane.slot as usize] = lane.z;
                    }
                }
                reports.entry(s.seq).or_insert((live, cuts));
            }
        }
        rejections += b.transition.actions.iter()
            .filter(|a| matches!(a, Action::RejectReport(..) | Action::RejectRates(..))).count() as u64;
    }
    r.insert("installation_rejections".into(), json!(rejections));
    vs.set("installation", if rejections == 0 { "pass" } else { "fail" }, &mut r);

    // 2. Every ordinal: a fresh driver evaluation equals the actual
    //    admission (S6); every arm's logged choice re-evaluates exactly;
    //    poisons per the fixed table; positive and reversal controls.
    let (mut opportunities, mut fresh_checked, mut fresh_mismatch) = (0u64, 0u64, 0u64);
    let mut first_fresh_mismatch = Value::Null;
    let mut reeval_mismatch = 0u64;
    let mut poison: BTreeMap<String, (u64, u64)> = ARMS.iter().map(|a| (format!("{a:?}"), (0, 0))).collect();
    let (mut pos_support, mut pos_changes) = (0u64, 0u64);
    let mut reversed = Counts::default();
    let (mut rev_support, mut expected_flips, mut expected_inversions) = (0u64, 0u64, 0u64);
    let mut admissions: Vec<(u64, u64, Decision)> = Vec::new();
    for (_, d) in &parsed.decisions {
        let recommended = d.recommended.map(|a| a.token.id);
        if d.recommended.is_some() {
            admissions.push((d.batch, d.t_us, d.clone()));
        }
        fresh_checked += 1;
        let fresh: Option<u32>;
        if d.mandatory_heads.iter().any(Option::is_some) {
            // Mandatory first: the oldest ready head that fits its class.
            fresh = d.mandatory_heads.iter().flatten()
                .find(|p| p.ready && {
                    let pool = d.before[p.class() as usize];
                    pool.objects > 0 && pool.streams > 0 && pool.bytes >= u64::from(p.w)
                }).map(|p| p.id);
        } else if d.evaluations.is_empty() {
            fresh = None;
        } else {
            let e = &d.evaluations;
            let parts: Vec<_> = e[0].candidates.iter().map(|c| c.part).collect();
            let o = d.before[Class::Optional as usize];
            let available = if o.objects == 0 || o.streams == 0 { 0 } else { o.bytes };
            let Some(rates) = d.rates else {
                fresh_mismatch += 1;
                continue;
            };
            let arrived = d.report.is_some();
            let snap = d.report.as_ref().and_then(|s| reports.get(&s.seq)).cloned();
            if arrived && snap.is_none() {
                fresh_mismatch += 1;
                continue;
            }
            let base = Signals { p0: rates.p0, fast: rates.fast, opening8: &h.profile.opening8,
                snapshot: snap.as_ref().map(|(l, c)| (l.as_slice(), c.as_slice())) };
            fresh = evaluate(h.driver, d.t_us, &parts, available, base).ok().and_then(|x| x.choice.chosen);
            if d.opportunity {
                opportunities += 1;
                for arm in ARMS {
                    let logged = &e[arm as usize];
                    let Ok(again) = evaluate(arm, d.t_us, &parts, available, base) else {
                        reeval_mismatch += 1;
                        continue;
                    };
                    if logged.arm != arm || !same(&logged.choice, &again.choice) || again.candidates != logged.candidates {
                        reeval_mismatch += 1;
                    }
                    for s in SIGNALS {
                        if permitted(arm, arrived, s) {
                            continue;
                        }
                        let (live0, cuts0) = snap.clone().unwrap_or_default();
                        let present = match s {
                            Signal::Live | Signal::Cuts => snap.is_some(),
                            _ => true,
                        };
                        if !present {
                            continue;
                        }
                        for high in [false, true] {
                            let (mut live, mut cuts) = (live0.clone(), cuts0.clone());
                            let mut opening = h.profile.opening8.clone();
                            let mut fast = rates.fast;
                            let changed = match s {
                                Signal::Fast => {
                                    fast = Rate::integer(if high { u32::MAX } else { 0 });
                                    !fast.same_value(rates.fast)
                                }
                                Signal::Live => {
                                    live.iter_mut().for_each(|x| *x = if high { u32::MAX } else { 0 });
                                    live != live0
                                }
                                Signal::Cuts => {
                                    cuts.iter_mut().for_each(|x| *x = if high { 250 } else { 125 });
                                    cuts != cuts0
                                }
                                Signal::Opening => {
                                    opening.iter_mut().for_each(|x| *x = if high { u32::MAX } else { 0 });
                                    opening != h.profile.opening8
                                }
                            };
                            // A poison counts only if it changes an input actually present.
                            if !changed {
                                continue;
                            }
                            let signals = Signals { fast, opening8: &opening,
                                snapshot: snap.as_ref().map(|_| (live.as_slice(), cuts.as_slice())), ..base };
                            let entry = poison.get_mut(&format!("{arm:?}")).unwrap();
                            entry.0 += 1;
                            match evaluate(arm, d.t_us, &parts, available, signals) {
                                Ok(p) if same(&logged.choice, &p.choice) => {}
                                _ => entry.1 += 1,
                            }
                        }
                    }
                }
                // Positive control: GI reads live rates once a report is installed.
                if let Some((live, cuts)) = snap.as_ref() {
                    if live.iter().any(|&x| x != 0) {
                        pos_support += 1;
                        let zero = vec![0; live.len()];
                        let signals = Signals { snapshot: Some((zero.as_slice(), cuts.as_slice())), ..base };
                        match evaluate(Arm::GI, d.t_us, &parts, available, signals) {
                            Ok(p) if same(&e[Arm::GI as usize].choice, &p.choice) => {}
                            _ => pos_changes += 1,
                        }
                    }
                }
                // Reversed rank: the counter must recover a known full reversal.
                let original = &e[h.driver as usize].choice;
                let mut flipped = original.order.clone();
                flipped.reverse();
                let rev = Choice { chosen: flipped.first().copied(), unconstrained: original.unconstrained,
                                   order: flipped, tied: original.tied };
                let fitting = e[0].candidates.iter().filter(|c| c.fit && !c.expired && c.part.ready).count();
                if reversed.add(d, fitting, original, &rev).is_ok() {
                    let k = original.order.len() as u64;
                    if k >= 2 {
                        rev_support += 1;
                        expected_flips += 1;
                        expected_inversions += k * (k - 1) / 2;
                    }
                }
            }
        }
        if fresh != recommended {
            fresh_mismatch += 1;
            if first_fresh_mismatch.is_null() {
                first_fresh_mismatch = json!({"batch":d.batch, "ordinal":d.ordinal, "t_us":d.t_us,
                    "fresh_driver_choice":fresh, "actual_admission":recommended});
            }
        }
    }
    r.insert("opportunities".into(), json!(opportunities));
    r.insert("driver_fresh_choice".into(), json!({"checked":fresh_checked, "mismatches":fresh_mismatch,
        "first_mismatch":first_fresh_mismatch,
        "rule":"at every ordinal a fresh evaluation of the header's driver (mandatory heads first) equals the actual admission, or null"}));
    vs.set("driver_fresh", status(fresh_checked > 0, fresh_mismatch == 0), &mut r);
    r.insert("reevaluation_mismatches_all_arms".into(), json!(reeval_mismatch));
    vs.set("reevaluation", status(opportunities > 0, reeval_mismatch == 0), &mut r);
    let mut by_arm = serde_json::Map::new();
    let mut poison_fail = false;
    let mut poison_trials = 0;
    for (arm, (trials, changes)) in &poison {
        let st = status(*trials > 0, *changes == 0);
        poison_fail |= st == "fail";
        poison_trials += trials;
        by_arm.insert(arm.clone(), json!({"trials":trials, "changes":changes, "status":st}));
    }
    r.insert("poison".into(), json!({"table":"fixed: startup fast only; after the first report PR,B2 fast; GS opening,cuts; GI,N2 live,cuts; SN fast,live,cuts (p0 always)",
        "trial_rule":"counted only when the poison changes an input actually present", "by_arm":by_arm}));
    vs.set("poison", if poison_fail { "fail" } else { status(poison_trials > 0, true) }, &mut r);
    r.insert("positive_control_gi_live".into(), json!({"support":pos_support, "changes":pos_changes}));
    vs.set("positive_control", status(pos_support > 0, pos_changes > 0), &mut r);
    r.insert("reversed_rank".into(), json!({"support":rev_support, "rank_flips":reversed.rank_flips,
        "expected_flips":expected_flips, "inverted_pairs":reversed.inverted_pairs,
        "expected_inversions":expected_inversions}));
    vs.set("reversal", status(rev_support > 0,
        reversed.rank_flips == expected_flips && reversed.inverted_pairs == expected_inversions), &mut r);

    // 3. A mutated copy must fail replay: a shadow choice when an
    //    opportunity exists, otherwise the first batch time.
    let text = String::from_utf8_lossy(ev.log).into_owned();
    let lines: Vec<String> = text.lines().map(str::to_owned).collect();
    let mut target = None;
    let mut copy = lines.clone();
    if let Some(i) = lines.iter().position(|l| l.contains("\"kind\":\"decision\"") && l.contains("\"opportunity\":true")) {
        let mut row: Value = serde_json::from_str(&lines[i]).unwrap_or(Value::Null);
        if let Some(arm) = row["payload"]["arms"].as_array_mut().and_then(|a| a.iter_mut().find(|a| a["role"] == "shadow")) {
            arm["chosen"] = json!(arm["chosen"].as_u64().map_or(999_999, |x| x + 1));
            copy[i] = row.to_string();
            target = Some("shadow choice of the first opportunity");
        }
    } else if let Some(i) = lines.iter().position(|l| l.contains("\"kind\":\"batch\"")) {
        let mut row: Value = serde_json::from_str(&lines[i]).unwrap_or(Value::Null);
        let t = row["payload"]["transition"]["t_us"].as_u64().unwrap_or(0);
        row["payload"]["transition"]["t_us"] = json!(t + 1);
        copy[i] = row.to_string();
        target = Some("time of the first batch");
    }
    let rejected = target.map(|_| audit::replay((copy.join("\n") + "\n").as_bytes()).is_err());
    r.insert("mutated_log".into(), json!({"target":target, "rejected_by_replay":rejected}));
    vs.set("mutated_log", status(target.is_some(), rejected == Some(true)), &mut r);

    // 4. Census from the crate summary: all 15 distinct pairs.
    match &parsed.summary {
        Some(s) => {
            let pairs: BTreeSet<(String, String)> = s.census.pairs.iter()
                .map(|p| (format!("{:?}", p.left), format!("{:?}", p.right))).collect();
            let expected: BTreeSet<(String, String)> = ARMS.iter().enumerate()
                .flat_map(|(i, a)| ARMS[i + 1..].iter().map(move |b| (format!("{a:?}"), format!("{b:?}")))).collect();
            let complete = pairs == expected && s.census.pairs.len() == 15;
            let rows: Vec<Value> = s.census.pairs.iter().map(|p| {
                let c = &p.counts;
                json!({"label":LABEL, "pair":format!("{:?}/{:?}", p.left, p.right), "denominator":c.denominator,
                    "both_idle":c.both_idle, "same_nonnull":c.same_nonnull, "one_sided":c.left_only + c.right_only,
                    "left_only":c.left_only, "right_only":c.right_only, "different_nonnull":c.different_nonnull,
                    "ties":c.ties, "rank_flips":c.rank_flips, "inverted_pairs":c.inverted_pairs,
                    "two_common":c.two_common, "two_fitting":c.two_fitting,
                    "eligible_sets_differ":c.eligible_sets_differ, "common_winner_changes":c.common_winner_changes,
                    "first_difference":c.first_difference, "first_set_change":c.first_set_change,
                    "first_flip":c.first_flip})
            }).collect();
            r.insert("census".into(), json!({"driver":format!("{:?}", s.census.driver),
                "opportunities":s.census.opportunities, "all_masked":s.census.all_masked,
                "driver_idle":s.census.driver_idle, "pairs_distinct_complete":complete, "pairs":rows,
                "opportunities_equal_recount":s.census.opportunities == opportunities}));
            r.insert("summary_balance".into(), json!(s.balance));
            r.insert("summary_outstanding".into(), json!(s.outstanding));
            vs.set("census_pairs", if complete && s.census.opportunities == opportunities { "pass" } else { "fail" }, &mut r);
        }
        None => vs.set("census_pairs", "fail", &mut r),
    }

    // 5. Sidecar evidence: exposure by full key, terminals, batch time (S1),
    //    provenance of every input (S6), scripted inputs (S5).
    if let Some(events) = ev.events {
        sidecar_checks(&parsed, events, ev.inputs, ev.profile, &admissions, &mut r, &mut vs);
    } else {
        vs.set("sidecar", "unsupported", &mut r);
    }
    finish(r, vs)
}

fn finish(mut r: serde_json::Map<String, Value>, vs: Verdicts) -> Report {
    r.insert("failed".into(), json!(vs.failed));
    r.insert("unsupported".into(), json!(vs.unsupported));
    r.insert("ok".into(), json!(vs.failed.is_empty()));
    Report { json: Value::Object(r), failed: vs.failed, unsupported: vs.unsupported }
}

#[allow(clippy::too_many_arguments)]
fn sidecar_checks(p: &Parsed, events: &str, inputs: Option<&str>, profile: Option<&[u8]>,
                  admissions: &[(u64, u64, Decision)], r: &mut serde_json::Map<String, Value>,
                  vs: &mut Verdicts) {
    let rows: Vec<Value> = events.lines().filter_map(|l| serde_json::from_str(l).ok()).collect();
    let t0 = rows.iter().find(|v| v["rec"] == "s2a_start").and_then(|v| v["t0_us"].as_u64());
    // Batch times: the sidecar's sample, and the logged crate time.
    let mut batch_abs: BTreeMap<u64, u64> = BTreeMap::new();
    for v in rows.iter().filter(|v| v["rec"] == "s2a_wake") {
        if let (Some(b), Some(abs)) = (v["batch"].as_u64(), v["batch_abs_us"].as_u64()) {
            batch_abs.insert(b, abs);
        }
    }
    let logged_time: BTreeMap<u64, u64> = p.batches.iter().map(|b| (b.transition.batch, b.transition.t_us)).collect();
    let times_consistent = t0.is_some() && logged_time.iter().all(|(b, t)| batch_abs.get(b) == Some(&(t0.unwrap() + t)));
    r.insert("batch_times_consistent".into(), json!(times_consistent));
    vs.set("batch_times", if times_consistent { "pass" } else { "fail" }, r);

    // Exposure by full key, batch, grant time and visibility.
    let mut exposed: BTreeMap<(u64, u64, u64, u64), Vec<&Value>> = BTreeMap::new();
    for v in rows.iter().filter(|v| v["rec"] == "s2a_expose") {
        if let Some(k) = key_of(&v["token"]) {
            exposed.entry(k).or_default().push(v);
        }
    }
    let (mut equal, mut not_visible, mut missing) = (0u64, 0u64, 0u64);
    let mut committed = BTreeSet::new();
    for (batch, t, d) in admissions {
        let a = d.recommended.unwrap();
        let k = key_json(a.token);
        committed.insert(k);
        match exposed.get(&k).map(Vec::as_slice) {
            Some([v]) if v["batch"].as_u64() == Some(*batch) && v["grant_us"].as_u64() == Some(*t)
                && v["bytes"].as_u64() == Some(u64::from(a.bytes)) => {
                if v["result"] == "visible" { equal += 1 } else { not_visible += 1 }
            }
            _ => missing += 1,
        }
    }
    let extra = exposed.keys().filter(|k| !committed.contains(k)).count();
    r.insert("exposures".into(), json!({"committed":committed.len(), "exposed_rows":exposed.values().map(Vec::len).sum::<usize>(),
        "full_key_visible":equal, "not_visible":not_visible, "missing_or_mismatched":missing, "exposed_not_committed":extra}));
    vs.set("exposures", status(!committed.is_empty() || !exposed.is_empty(),
        not_visible == 0 && missing == 0 && extra == 0), r);

    // Consumed callbacks: events, classes and batch time (S1).
    let consumed: Vec<&Value> = rows.iter().filter(|v| v["rec"] == "s2a_callback" && !v["event"].is_null()
        && v["batch"].is_u64()).collect();
    let mut late = 0u64;
    let mut first_late = Value::Null;
    let mut forwarded: BTreeMap<u64, Vec<Value>> = BTreeMap::new();
    let mut terminal_stamp: BTreeMap<(u64, u64, u64, u64), u64> = BTreeMap::new();
    let mut faults = 0u64;
    for v in &consumed {
        let b = v["batch"].as_u64().unwrap();
        let t = v["t_us"].as_u64().unwrap_or(u64::MAX);
        if batch_abs.get(&b).is_none_or(|&abs| t > abs) {
            late += 1;
            if first_late.is_null() {
                first_late = json!({"batch":b, "t_us":t, "batch_abs_us":batch_abs.get(&b), "event":v["event"]});
            }
        }
        forwarded.entry(b).or_default().push(v["event"].clone());
        if v["event"].get("Finish").is_some() {
            if let Some(k) = key_of(&v["token"]) {
                terminal_stamp.insert(k, t);
            }
            faults += u64::from(v["class"] == "fault");
        }
    }
    // An optional grant never precedes its predecessor's terminal (one slot).
    let mut optional: Vec<(u64, (u64, u64, u64, u64))> = admissions.iter()
        .filter(|(_, _, d)| d.recommended.unwrap().class == Class::Optional)
        .map(|(b, _, d)| (*b, key_json(d.recommended.unwrap().token))).collect();
    optional.sort();
    let mut successor = 0u64;
    let mut first_successor = Value::Null;
    for w in optional.windows(2) {
        let (prev, (next_batch, next)) = (w[0].1, w[1]);
        let grant = batch_abs.get(&next_batch).copied();
        let ok = matches!((terminal_stamp.get(&prev), grant), (Some(&t), Some(g)) if t <= g);
        if !ok {
            successor += 1;
            if first_successor.is_null() {
                first_successor = json!({"predecessor":prev, "terminal_us":terminal_stamp.get(&prev),
                    "successor":next, "grant_abs_us":grant});
            }
        }
    }
    r.insert("batch_time".into(), json!({"consumed_callbacks":consumed.len(), "stamped_after_batch_time":late,
        "first_after":first_late, "optional_successor_before_predecessor_terminal":successor,
        "first_successor_violation":first_successor}));
    vs.set("batch_time", status(!consumed.is_empty(), late == 0 && successor == 0), r);
    r.insert("terminal_faults_in_sidecar".into(), json!(faults));

    // Every lifecycle input of a batch is a forwarded callback of that batch,
    // and every completion matches one of them.
    let (mut lifecycle_mismatch, mut completion_unmatched) = (0u64, 0u64);
    for b in &p.batches {
        let mut want: Vec<String> = b.input.events.iter()
            .filter(|e| matches!(e, Event::Open(_) | Event::Start(_) | Event::Prefix(..) | Event::Finish(..)))
            .map(|e| serde_json::to_string(e).unwrap()).collect();
        let mut got: Vec<String> = forwarded.get(&b.transition.batch).map(|v| v.iter().map(|e| e.to_string()).collect())
            .unwrap_or_default();
        want.sort();
        got.sort();
        if want != got {
            lifecycle_mismatch += 1;
        }
        for a in &b.transition.actions {
            if let Action::Completion(k, t, _) = a {
                let e = serde_json::to_string(&Event::Finish(*k, *t)).unwrap();
                if !got.contains(&e) {
                    completion_unmatched += 1;
                }
            }
        }
    }
    // The input mirror equals the logged batch inputs.
    let mirror = inputs.map(|text| {
        let mirrored: Vec<Value> = text.lines().filter_map(|l| serde_json::from_str(l).ok()).collect();
        mirrored.len() == p.batches.len() && mirrored.iter().zip(&p.batches).all(|(m, b)|
            m["batch"].as_u64() == Some(b.transition.batch) && serde_json::to_value(&b.input).ok().as_ref() == Some(&m["input"]))
    });
    r.insert("provenance".into(), json!({"batches_with_lifecycle_mismatch":lifecycle_mismatch,
        "completions_without_their_callback":completion_unmatched, "input_mirror_equal":mirror}));
    vs.set("provenance", if lifecycle_mismatch == 0 && completion_unmatched == 0 && mirror != Some(false) {
        if mirror.is_some() { "pass" } else { "unsupported" } } else { "fail" }, r);

    // Scripted inputs: each consumed exactly once, in the first batch at or
    // after its delivery time, unchanged; nothing unplanned (S5).
    let bound = rows.iter().find(|v| v["rec"] == "s2a_bound");
    match profile {
        Some(raw) => {
            let digest = mv_chooser::sha256(raw);
            let digest_ok = bound.is_some_and(|b| b["profile_sha256"] == json!(digest)
                && b["expected_profile_sha256"] == json!(digest));
            let prof: Value = serde_json::from_slice(raw).unwrap_or(Value::Null);
            let mut planned: Vec<(u64, Value)> = Vec::new();
            for x in prof["script"]["rates"].as_array().into_iter().flatten() {
                planned.push((x["at_us"].as_u64().unwrap_or(0), json!({"Rates":x["rates"]})));
            }
            for x in prof["script"]["reports"].as_array().into_iter().flatten() {
                planned.push((x["at_us"].as_u64().unwrap_or(0), json!({"Report":x["snapshot"]})));
            }
            let mut seen: Vec<(u64, u64, Value)> = Vec::new();
            for (i, b) in p.batches.iter().enumerate() {
                for e in &b.input.events {
                    if matches!(e, Event::Rates(_) | Event::Report(_)) {
                        seen.push((i as u64, b.transition.t_us, serde_json::to_value(e).unwrap()));
                    }
                }
            }
            let mut wrong = 0u64;
            for (at, value) in &planned {
                let hits: Vec<_> = seen.iter().filter(|(_, _, v)| v == value).collect();
                let due = p.batches.iter().position(|b| b.transition.t_us >= *at).map(|i| i as u64);
                let ok = hits.len() == 1 && Some(hits[0].0) == due;
                // A run that shut down before the delivery time never consumes it.
                let not_reached = hits.is_empty() && due.is_none();
                if !ok && !not_reached {
                    wrong += 1;
                }
            }
            let unplanned = seen.iter().filter(|(_, _, v)| !planned.iter().any(|(_, p)| p == v)).count();
            r.insert("script".into(), json!({"planned":planned.len(), "consumed":seen.len(), "wrong_or_missing":wrong,
                "unplanned":unplanned, "profile_sha256":digest, "profile_digest_matches_bound_and_expected":digest_ok}));
            vs.set("script", if wrong == 0 && unplanned == 0 && digest_ok { "pass" } else { "fail" }, r);
        }
        None => vs.set("script", "unsupported", r),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use mv_chooser::{
        audit::Journal, json_bytes, sha256, Context, Declared, Item, Lane, Part, Plan, Pool, Profile, Rate,
        Rates, Snapshot, Terminal,
    };

    fn part(i: u32, layer: i8, w: u32) -> Part {
        let r = u64::from(i) * 1_000_000 / 30;
        let id = 360 + 3 * i + layer as u32;
        let life = if layer > 0 { 250_000 } else { 400_000 };
        Part { id, i, layer, q: 0, n: 30, m: 100, w, y: w, r, deadline: r + 250_000, expiry: r + life, ready: true }
    }

    /// A short synthetic journal with PR driving two optional parts per frame
    /// (pc1 and pc2) and a report, completed with every permit settled.
    fn journal_log() -> Vec<u8> {
        let parts = [part(0, 1, 1_000), part(0, 2, 2_000), part(1, 1, 1_000), part(1, 2, 2_000)];
        let objects: Vec<Item> = parts.iter().map(|p| Item { part: *p, split_m: Some(1),
            release_us: p.r.div_ceil(1000) * 1000, event: p.i + 1, source_frame: None, source_sha256: None }).collect();
        let plan = Plan { schema: "synthetic".into(), layout: "test".into(), block: 2, first: 0, end_exclusive: 2,
            optional_expiry_us: 250_000, ladder_sha256: String::new(), pack_sha256: String::new(),
            manifest_sha256: String::new(), objects };
        let pool = |bytes, objects| Pool { bytes, objects, streams: objects };
        let profile = Profile {
            pools: [pool(840, 4), pool(24_000, 2), pool(4_000, 1)], control: pool(4096, 1),
            expiry_us: 250_000, mandatory_expiry_us: 400_000, opening8: vec![16_000_000, 16_000_000, 800_000],
            initial: Rates { sample_us: 0, p0: Rate::integer(2_000_000), fast: Rate::integer(2_000_000) },
            p0_source: "test".into(), fast_source: "test".into(), drivers: vec![Arm::PR],
            plan_sha256: sha256(&json_bytes(&plan).unwrap()),
            declared: Declared { rules: mv_chooser::RULES.into(), inequality: mv_chooser::INEQUALITY.into(),
                forecast_us: 25_000, horizon_us: 250_000, cutoff_ms: [125, 250],
                opportunity: mv_chooser::OPPORTUNITY.into(), settlement: mv_chooser::SETTLEMENT.into(),
                rate_samples: mv_chooser::RATE_SAMPLES.into() },
        };
        let context = Context { run: "check".into(), attempt: 1, process: "p".into(), hop: "h".into(),
            connection: "c".into(), session: "s".into(), request: "r".into(), generation: 1, membership: 7 };
        let mut j = Journal::new(&Header { context, driver: Arm::PR, profile, plan, script: None }).unwrap();
        let report = Snapshot { epoch: 7, seq: 1, sample_us: 0, complete_us: 0,
            lanes: [125u8, 150, 220].into_iter().enumerate().map(|(slot, z)| Lane { slot: slot as u8, rate8: 16_000_000, z }).collect() };
        let mut events = vec![Event::Report(report)];
        for now_us in [0u64, 1, 2, 40_000, 40_001, 40_002] {
            let (_, admitted) = j.batch(&Input { now_us, trigger: "test".into(), events }).unwrap();
            events = vec![];
            for a in admitted {
                let k = a.token;
                events.extend([Event::Open(k), Event::Start(k), Event::Prefix(k, a.bytes), Event::Finish(k, Terminal::Success)]);
            }
            if now_us == 40_002 {
                events.push(Event::Shutdown);
            }
        }
        j.complete(None).unwrap().log
    }

    #[test]
    fn the_unchanged_selector_passes_the_fresh_driver_comparison() {
        let log = journal_log();
        let rep = check(&Evidence { log: &log, events: None, inputs: None, profile: None });
        assert_eq!(rep.json["replay_exact"], true);
        assert_eq!(rep.json["driver_fresh_choice"]["mismatches"], 0, "{}", rep.json);
        assert!(rep.json["opportunities"].as_u64().unwrap() >= 2);
        assert!(!rep.failed.contains(&"driver_fresh".to_owned()), "{:?}", rep.failed);
    }

    /// S6: a history whose actual admission is another arm's choice (as a
    /// changed driver selector would produce) is rejected at that ordinal by
    /// the fresh driver evaluation, independently of replay.
    #[test]
    fn a_changed_driver_selection_is_rejected_by_the_fresh_driver_evaluation() {
        let log = journal_log();
        let text = String::from_utf8(log).unwrap();
        let mut lines: Vec<String> = text.lines().map(str::to_owned).collect();
        let i = lines.iter().position(|l| {
            let v: Value = serde_json::from_str(l).unwrap();
            v["kind"] == "decision" && v["payload"]["step"]["decision"]["opportunity"] == true
                && v["payload"]["step"]["decision"]["evaluations"][0]["choice"]["order"].as_array().unwrap().len() >= 2
        }).expect("an opportunity with two candidates");
        let mut row: Value = serde_json::from_str(&lines[i]).unwrap();
        let d = &mut row["payload"]["step"]["decision"];
        let order = d["evaluations"][0]["choice"]["order"].as_array().unwrap().clone();
        let other = order.iter().find(|x| **x != d["recommended"]["token"]["id"]).unwrap().clone();
        d["recommended"]["token"]["id"] = other;
        lines[i] = row.to_string();
        let mutated = lines.join("\n") + "\n";
        let rep = check(&Evidence { log: mutated.as_bytes(), events: None, inputs: None, profile: None });
        assert!(rep.json["driver_fresh_choice"]["mismatches"].as_u64().unwrap() >= 1, "{}", rep.json);
        assert!(rep.failed.contains(&"driver_fresh".to_owned()));
    }

    #[test]
    fn the_permission_table_is_fixed_and_independent_of_the_rule() {
        // Startup: fast only, for every arm.
        for arm in ARMS {
            assert!(may_read(arm, false, "fast") && !may_read(arm, false, "live")
                && !may_read(arm, false, "cuts") && !may_read(arm, false, "opening"));
        }
        assert!(may_read(Arm::GS, true, "opening") && !may_read(Arm::GS, true, "live") && !may_read(Arm::GS, true, "fast"));
        assert!(may_read(Arm::GI, true, "live") && !may_read(Arm::GI, true, "opening") && !may_read(Arm::GI, true, "fast"));
        assert!(may_read(Arm::SN, true, "fast") && may_read(Arm::SN, true, "live") && !may_read(Arm::SN, true, "opening"));
        assert!(may_read(Arm::PR, true, "fast") && !may_read(Arm::PR, true, "cuts"));
    }

    #[test]
    fn zero_support_is_reported_unsupported_never_clean() {
        // A log with only a shutdown batch: zero opportunities.
        let log = journal_log();
        let text = String::from_utf8(log).unwrap();
        let header = text.lines().next().unwrap().to_owned();
        let v: Value = serde_json::from_str(&header).unwrap();
        let h: Header = serde_json::from_value(v["payload"].clone()).unwrap();
        let mut j = Journal::new(&h).unwrap();
        j.batch(&Input { now_us: 0, trigger: "test".into(), events: vec![Event::Shutdown] }).unwrap();
        let log = j.complete(None).unwrap().log;
        let rep = check(&Evidence { log: &log, events: None, inputs: None, profile: None });
        assert_eq!(rep.json["opportunities"], 0);
        for name in ["reversal", "positive_control", "reevaluation", "poison"] {
            assert!(rep.unsupported.contains(&name.to_owned()), "{name}: {}", rep.json);
        }
        assert!(rep.failed.is_empty(), "{:?}", rep.failed);
        assert_eq!(rep.json["census"]["pairs_distinct_complete"], true);
        assert_eq!(rep.json["mutated_log"]["rejected_by_replay"], true);
    }
}
