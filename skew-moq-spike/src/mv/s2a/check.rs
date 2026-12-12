//! Stage 2a run-log controls (R9, S1, S5, S6), reading the run's evidence
//! only. Every control is computed from the LOGGED decision rows, so a
//! changed driver selector in the library that produced and replays the log
//! is still caught by the fresh driver evaluation at every ordinal.
//!
//! Each check reports `pass`, `fail` or `unsupported` (no qualifying
//! support); an unsupported check is never reported clean.
//!
//! T1: before any recount is trusted, the evidence is bound to the run the
//! launcher declared before any process started (its prelaunch manifest):
//! the journal's typed profile, driver, plan digest and owner context must
//! equal the offered profile, whose digest must equal the manifest's; every
//! evidence file must name the same run; the footer's digest must cover the
//! exact journal. T2: exactly one exposure, one callback chain and one
//! terminal per committed full key, each terminal's class recomputed from its
//! own chain and stop evidence. T3: an evaluation that returns an error is
//! never counted as support or as a change; it fails the check. A failed run
//! keeps its recount for diagnosis, never for qualification.
//! localhost, unshaped — wiring check, not a result.
mod history;
mod observations;
use super::profile::Verification;
use mv_chooser::{
    audit::{self, Header, Input, Summary}, evaluate, json_bytes, sha256, Action, Arm, Batch, Choice, Class, Counts,
    Decision, Evaluation, Event, Part, Rate, Signals, ARMS,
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
/// complete report every arm uses gS (D2 on B2 and N2, I otherwise).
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

/// The run's evidence. Only the decision log is required; qualification
/// needs all of it, the prelaunch manifest included (T1).
pub struct Evidence<'a> {
    pub log: &'a [u8],
    pub events: Option<&'a str>,
    pub inputs: Option<&'a str>,
    pub profile: Option<&'a [u8]>,
    pub prelaunch: Option<&'a [u8]>,
}

/// The arm evaluation the controls use: the linked crate's, or an injected
/// one in tests (T3).
pub type Evaluator = dyn Fn(Arm, u64, &[Part], u64, Signals<'_>) -> mv_chooser::Result<Evaluation>;

/// Evaluation errors (T3): every one fails the `evaluation` check; none is
/// counted as support, as a trial or as a change.
#[derive(Default)]
struct EvalErrors {
    count: u64,
    by_purpose: BTreeMap<&'static str, u64>,
    first: Value,
}

impl EvalErrors {
    fn note(&mut self, d: &Decision, arm: Arm, purpose: &'static str, why: &str) {
        self.count += 1;
        *self.by_purpose.entry(purpose).or_default() += 1;
        if self.first.is_null() {
            self.first = json!({"batch":d.batch, "ordinal":d.ordinal, "t_us":d.t_us, "arm":format!("{arm:?}"),
                "purpose":purpose, "reason":why});
        }
    }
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
    check_with(ev, &evaluate)
}

pub fn check_with(ev: &Evidence, eval: &Evaluator) -> Report {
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
    let mut coverage = BTreeMap::<String,u64>::new();
    let mut poison: BTreeMap<String, (u64, u64)> = ARMS.iter().map(|a| (format!("{a:?}"), (0, 0))).collect();
    let (mut pos_support, mut pos_changes) = (0u64, 0u64);
    let mut reversed = Counts::default();
    let (mut rev_support, mut expected_flips, mut expected_inversions) = (0u64, 0u64, 0u64);
    let mut errors = EvalErrors::default();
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
            // T3: an error of the fresh driver evaluation propagates: it is a
            // mismatch and an evaluation error, never an idle choice.
            fresh = match eval(h.driver, d.t_us, &parts, available, base) {
                Ok(x) => x.choice.chosen,
                Err(why) => {
                    errors.note(d, h.driver, "fresh_driver", &why);
                    fresh_mismatch += 1;
                    if first_fresh_mismatch.is_null() {
                        first_fresh_mismatch = json!({"batch":d.batch, "ordinal":d.ordinal, "t_us":d.t_us,
                            "fresh_driver_error":why, "actual_admission":recommended});
                    }
                    continue;
                }
            };
            if d.opportunity {
                opportunities += 1;
                for arm in ARMS {
                    let logged = &e[arm as usize];
                    let again = match eval(arm, d.t_us, &parts, available, base) {
                        Ok(again) => again,
                        Err(why) => {
                            errors.note(d, arm, "reevaluation", &why);
                            reeval_mismatch += 1;
                            continue;
                        }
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
                            match eval(arm, d.t_us, &parts, available, signals) {
                                Ok(p) => {
                                    *coverage.entry(format!("{arm:?}/{s:?}/{}",if arrived {"installed"} else {"startup"})).or_default() += 1;
                                    entry.0 += 1;
                                    if !same(&logged.choice, &p.choice) ||
                                        logged.candidates != p.candidates {
                                        entry.1 += 1;
                                    }
                                }
                                Err(why) => errors.note(d, arm, "poison", &why),
                            }
                        }
                    }
                }
                // Positive control: GI reads live rates once a report is
                // installed. Support and changes count only a successful
                // counterfactual evaluation (T3).
                if let Some((live, cuts)) = snap.as_ref() {
                    if live.iter().any(|&x| x != 0) {
                        let zero = vec![0; live.len()];
                        let signals = Signals { snapshot: Some((zero.as_slice(), cuts.as_slice())), ..base };
                        match eval(Arm::GI, d.t_us, &parts, available, signals) {
                            Ok(p) => {
                                pos_support += 1;
                                if !same(&e[Arm::GI as usize].choice, &p.choice) {
                                    pos_changes += 1;
                                }
                            }
                            Err(why) => errors.note(d, Arm::GI, "positive_control", &why),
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
                // T3: the counter's error propagates (the crate's own census
                // would have rejected the same opportunity).
                match reversed.add(d, fitting, original, &rev) {
                    Ok(()) => {
                        let k = original.order.len() as u64;
                        if k >= 2 {
                            rev_support += 1;
                            expected_flips += 1;
                            expected_inversions += k * (k - 1) / 2;
                        }
                    }
                    Err(why) => errors.note(d, h.driver, "reversal_counter", &why),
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
    r.insert("poison".into(), json!({"coverage":coverage,"table":"fixed: startup fast only; after the first report PR,B2 fast; GS opening,cuts; GI,N2 live,cuts; SN fast,live,cuts (p0 always)",
        "trial_rule":"counted only when the poison changes an input actually present", "by_arm":by_arm}));
    vs.set("poison", if poison_fail { "fail" } else { status(poison_trials > 0, true) }, &mut r);
    r.insert("evaluation_errors".into(), json!({"count":errors.count, "by_purpose":errors.by_purpose,
        "first":errors.first, "rule":"an evaluation error is never support, a trial or a change; any error fails"}));
    vs.set("evaluation", if errors.count == 0 { "pass" } else { "fail" }, &mut r);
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

    // 5. Binding to the prelaunch run (T1), then the sidecar evidence:
    //    exposure, callback chain and terminal per full key (T2), batch time
    //    (S1), provenance of every input (S6), task ends (S2, T4, T5),
    //    footer, scripted inputs (S5).
    let side = ev.events.map(parse_lines);
    let mirror = ev.inputs.map(parse_lines);
    binding(&parsed, ev, side.as_ref(), mirror.as_ref(), &mut r, &mut vs);
    match &side {
        Some(side) => sidecar_checks(&parsed, side, mirror.as_ref(), ev.profile, &admissions, &mut r, &mut vs),
        None => vs.set("sidecar", "unsupported", &mut r),
    }
    if let (Some(side),Some(raw))=(&side,ev.profile){
        if let Ok(v)=serde_json::from_slice::<Verification>(raw){
            let observed = observations::verify(&parsed, side);
            r.insert("observation_error".into(), json!(observed.as_ref().err().map(|e|format!("{e:#}"))));
            vs.set("observations", if observed.is_ok() {"pass"} else {"fail"}, &mut r);
            let verified = history::verify(&parsed, side, &v, ev);
            r.insert("execution_error".into(), json!(verified.as_ref().err().map(|e|format!("{e:#}"))));
            vs.set("execution", if verified.is_ok() {"pass"} else {"fail"}, &mut r);
            if v.live.is_some(){
                let result=live_replay(&parsed,side,&v,ev.log);
                r.insert("feedback_replay".into(),match &result{
                    Ok(n)=>json!({"ahead_poisoned":n,"same_log":true,"schema":"mv-rpath-1"}),
                    Err(e)=>json!({"error":format!("{e:#}")})});
                vs.set("live_replay",if result.is_ok(){"pass"}else{"fail"},&mut r);
            }
        }
    }
    let qualifying = vs.failed.is_empty() && vs.unsupported.is_empty();
    r.insert("qualifying".into(), json!(qualifying));
    r.insert("recount_role".into(), json!(if qualifying { "publisher only" } else {
        "diagnostic only: a failed or unsupported check keeps this run out of qualification" }));
    finish(r, vs)
}

/// Rebuild the actual stream cuts a second time with changed diagnostic
/// slack. The complete journal must match, including timers and all ordinals.
fn live_replay(p:&Parsed,side:&Lines,v:&Verification,log:&[u8])->anyhow::Result<usize>{
    use crate::mv::rpath::{broker::Table,origin::Received};
    use anyhow::{ensure,Context};
    v.check_literals()?;
    let mut table=Table::new(v.crate_profile.initial.p0);
    let mut replay=audit::Journal::new(&p.header).map_err(anyhow::Error::msg)?;
    let wakes:Vec<_>=side.rows.iter().filter(|r|r["rec"]=="s2a_wake").collect();
    let origin:Vec<_>=side.rows.iter().filter(|r|r["rec"]=="rpath_origin_v1").collect();
    ensure!(origin.len()==1 && origin[0]["ok"]==true && origin[0]["count"]==120 &&
        origin[0]["notifications"]==120 && origin[0]["active"]==0 && origin[0]["expired"]==json!([]) && origin[0]["late"]==json!([]) && wakes.len()==p.batches.len(),"feedback or wake gaps");
    let receipts=origin[0]["receipts"].as_array().context("missing receipt history")?;
    ensure!(receipts.len()==120,"physical receipt count");
    let (mut last_enqueue,mut last_cut)=(0,0);
    let (mut order,mut poisoned,mut installs)=(0,0,0);
    let mut shutting=false;
    let mut callbacks=history::callbacks(side)?;
    for (b,w) in p.batches.iter().zip(wakes){
        ensure!(w["batch"]==b.transition.batch && w["observations"].as_array().is_some_and(|o|o.len()==1),
            "wrong cut");
        let o=&w["observations"][0];
        ensure!(o["kind"]=="feedback_v1","foreign observation");
        let mut cut:Vec<Received>=serde_json::from_value(o["cut"].clone())?;
        let cut_us=o["cut_us"].as_u64().context("cut stamp")?;
        ensure!(last_cut<=cut_us && cut_us<=b.input.now_us && o["through"]==order+cut.len() as u64,
            "unconsumed receipt at queue cut");
        for x in &mut cut{
            ensure!(receipts.get(order as usize)==Some(&json!(x)) && last_enqueue<=x.validated
                && last_cut<=x.validated && x.enqueued<=cut_us,"receipt differs or delayed detach");
            last_enqueue=x.enqueued;
            order+=1;
            ensure!(order==x.order && x.packet.encode()?.as_slice()==x.wire,"enqueue order or packet");
            if x.packet.measured(){
                // Alternate between two attainable mandatory holes.
                let target=(x.packet.seq*100000) as i32-1000*i32::from(crate::mv::rpath::Z[x.packet.slot as usize]);
                let frontier=if x.packet.ahead+target==0{11111}else{0};
                x.packet.ahead=frontier-target;
                x.packet.flags &= !16;
                x.wire=x.packet.encode()?.to_vec();poisoned+=1;
            }
        }
        last_cut=cut_us;
        shutting|=b.input.events.contains(&Event::Shutdown);
        let (pair,state)=table.apply(&cut,b.input.now_us,shutting)?;
        ensure!(state==o["state"],"disposition mismatch in batch {}",b.transition.batch);
        let mut input=Input { now_us:b.input.now_us, trigger:b.input.trigger.clone(),
            events:callbacks.remove(&b.transition.batch).unwrap_or_default() };
        installs+=usize::from(!pair.is_empty());
        input.events.extend(pair);
        if w["shutdown"]=="horizon" {input.events.push(Event::Shutdown);}
        ensure!(input==b.input,"wrong rates, snapshot or install batch");
        replay.batch(&input).map_err(anyhow::Error::msg)?;
    }
    ensure!(order==120 && poisoned==117 && installs>0,"unsupported report replay");
    ensure!(replay.complete(None).map_err(anyhow::Error::msg)?.log==log,"M2 affected replay");
    Ok(poisoned)
}

fn finish(mut r: serde_json::Map<String, Value>, vs: Verdicts) -> Report {
    r.insert("failed".into(), json!(vs.failed));
    r.insert("unsupported".into(), json!(vs.unsupported));
    r.insert("ok".into(), json!(vs.failed.is_empty()));
    Report { json: Value::Object(r), failed: vs.failed, unsupported: vs.unsupported }
}

/// One evidence file split into rows; a line that is not a JSON object is a
/// parse gap (T2), and so is a final line without its newline.
pub(crate) struct Lines {
    rows: Vec<Value>,
    gaps: u64,
    first_gap_line: Option<usize>,
}

fn parse_lines(text: &str) -> Lines {
    let mut out = Lines { rows: Vec::new(), gaps: 0, first_gap_line: None };
    let segments: Vec<&str> = text.split('\n').collect();
    let last = segments.len().saturating_sub(1);
    for (i, line) in segments.iter().enumerate() {
        if i == last && line.is_empty() {
            continue;
        }
        match serde_json::from_str::<Value>(line) {
            Ok(v) if v.is_object() && (i < last || text.ends_with('\n')) => out.rows.push(v),
            _ => {
                out.gaps += 1;
                out.first_gap_line.get_or_insert(i + 1);
            }
        }
    }
    out
}

/// Records the publisher writes. Anything else is a gap in the evidence.
const KNOWN_RECORDS: [&str; 23] = ["s2a_poll", "s2a_start", "s2a_bound", "s2a_transport", "s2a_announce_ok", "s2a_subscribed",
    "s2a_refused", "s2a_route", "s2a_route_lost", "s2a_wake", "s2a_state", "s2a_expose", "s2a_callback",
    "s2a_stop_request", "s2a_shutdown", "s2a_early_stop", "s2a_teardown", "s2a_task_end", "s2a_task_drain",
    "s2a_failure", "s2a_outstanding", "s2a_rejected_batch", "s2a_done"];

/// T1: bind the evidence to the run the launcher declared before any process
/// started. Every mismatch is named; a missing input makes the check
/// unsupported (never clean).
fn binding(p: &Parsed, ev: &Evidence, side: Option<&Lines>, mirror: Option<&Lines>,
           r: &mut serde_json::Map<String, Value>, vs: &mut Verdicts) {
    let (Some(side), Some(mirror), Some(raw), Some(pre)) = (side, mirror, ev.profile, ev.prelaunch) else {
        r.insert("binding".into(), json!({"status":"unsupported",
            "needs":"decision log, sidecar, input mirror, profile and prelaunch manifest"}));
        vs.set("binding", "unsupported", r);
        return;
    };
    let mut bad: Vec<String> = Vec::new();
    let mut miss = |ok: bool, what: &str| if !ok { bad.push(what.to_owned()) };
    let pre: Value = serde_json::from_slice(pre).unwrap_or(Value::Null);
    let run_id = pre["run_id"].as_str().unwrap_or_default().to_owned();
    let expected = pre["expected_profile_sha256"].as_str().unwrap_or_default().to_owned();
    miss(pre["label"] == json!(LABEL), "prelaunch label");
    miss(!run_id.is_empty(), "prelaunch run id");
    let digest = sha256(raw);
    miss(!expected.is_empty() && digest == expected, "profile digest differs from the prelaunch expected digest");
    let h = &p.header;
    match serde_json::from_slice::<Verification>(raw) {
        Ok(v) => {
            miss(v.check_literals().is_ok(), "profile literals");
            miss(pre["driver"] == json!(format!("{:?}", v.driver)), "prelaunch driver differs from the profile driver");
            miss(h.driver == v.driver, "journal driver differs from the profile driver");
            miss(serde_json::to_value(&h.profile).ok() == serde_json::to_value(&v.crate_profile).ok(),
                "journal typed profile differs from the offered profile");
            let plan_digest = json_bytes(&h.plan).map(|b| sha256(&b)).unwrap_or_default();
            miss(plan_digest == v.plan_sha256 && h.profile.plan_sha256 == v.plan_sha256,
                "journal plan digest differs from the profile's pin");
            miss(serde_json::to_value(&h.context).ok() == serde_json::to_value(v.owner(&run_id, 1)).ok(),
                "journal context (run, generation, membership, owner) differs from the prelaunch run and profile");
            miss(h.script.is_none(), "journal carries a script");
            let bound: Vec<&Value> = side.rows.iter().filter(|x| x["rec"] == "s2a_bound").collect();
            miss(bound.len() == 1, "exactly one s2a_bound row");
            if let Some(b) = bound.first() {
                miss(b["profile_sha256"] == json!(digest) && b["expected_profile_sha256"] == json!(expected),
                    "s2a_bound digests");
                miss(b["driver"] == json!(format!("{:?}", v.driver)), "s2a_bound driver");
                miss(b["seed"] == json!(v.seed), "s2a_bound seed");
                miss(b["members"] == json!(v.lanes.iter().map(|l| l.member.clone()).collect::<Vec<_>>()),
                    "s2a_bound members");
                miss(serde_json::to_value(v.relay_ingress).ok().as_ref() == Some(&b["relay_ingress"]),
                    "s2a_bound relay ingress");
            }
        }
        Err(e) => miss(false, &format!("profile does not parse as the typed verification profile: {e}")),
    }
    let starts: Vec<&Value> = side.rows.iter().filter(|x| x["rec"] == "s2a_start").collect();
    miss(starts.len() == 1 && side.rows.first().is_some_and(|x| x["rec"] == "s2a_start")
        && starts[0]["expected_profile_sha256"] == json!(expected), "s2a_start row");
    let foreign = side.rows.iter().filter(|x| x["run_id"] != json!(run_id)).count();
    miss(foreign == 0, "sidecar rows of another run");
    let foreign_mirror = mirror.rows.iter().filter(|x| x["run_id"] != json!(run_id)).count();
    miss(foreign_mirror == 0, "input mirror rows of another run");
    let done: Vec<&Value> = side.rows.iter().filter(|x| x["rec"] == "s2a_done").collect();
    let footer = done.first().copied();
    miss(done.len() == 1 && side.rows.last().is_some_and(|x| x["rec"] == "s2a_done"), "exactly one footer, last");
    miss(footer.is_some_and(|f| f["status"] == "ok" && f["faults"] == json!(0) && f["first_failure"].is_null()),
        "footer status ok with zero faults");
    let log_digest = sha256(ev.log);
    miss(footer.is_some_and(|f| f["summary"]["log_sha256"] == json!(log_digest)),
        "footer digest does not cover this exact journal");
    miss(footer.is_some_and(|f| f["summary"]["replay_exact"] == json!(true)), "footer replay");
    r.insert("binding".into(), json!({"run_id":run_id, "expected_profile_sha256":expected, "profile_sha256":digest,
        "journal_sha256":log_digest, "foreign_sidecar_rows":foreign, "foreign_mirror_rows":foreign_mirror,
        "mismatches":bad, "rule":"prelaunch run, driver and digest; typed profile, plan digest and context of the \
        journal; run identity of every file; footer digest over the exact journal"}));
    vs.set("binding", if bad.is_empty() { "pass" } else { "fail" }, r);
}

/// The planned identity of one key, from the journal's plan (T2).
fn planned(h: &Header) -> BTreeMap<u32, (String, u32, u64)> {
    h.plan.objects.iter().map(|o| {
        let kind = match o.part.layer { -1 => "tick", 0 => "pc0", 1 => "pc1", 2 => "pc2", _ => "invalid" };
        let index = if o.part.layer == -1 { o.part.id } else { o.part.i };
        (o.part.id, (kind.to_owned(), index, o.release_us))
    }).collect()
}

fn event_key(e: &Value) -> Option<(u64, u64, u64, u64)> {
    let (_, x) = e.as_object()?.iter().next()?;
    key_of(if x.is_array() { &x[0] } else { x })
}

#[allow(clippy::too_many_arguments)]
fn sidecar_checks(p: &Parsed, side: &Lines, mirror: Option<&Lines>, profile: Option<&[u8]>,
                  admissions: &[(u64, u64, Decision)], r: &mut serde_json::Map<String, Value>,
                  vs: &mut Verdicts) {
    let rows = &side.rows;
    // Parse gaps and unknown records (T2).
    let live=profile.and_then(|raw|serde_json::from_slice::<Verification>(raw).ok()).is_some_and(|v|v.live.is_some());
    let unknown = rows.iter().filter(|v| !(live && v["rec"]=="rpath_origin_v1") && !v["rec"].as_str().is_some_and(|x| KNOWN_RECORDS.contains(&x))).count();
    let mirror_gaps = mirror.map_or(0, |m| m.gaps);
    r.insert("evidence_parse".into(), json!({"sidecar_gaps":side.gaps, "first_gap_line":side.first_gap_line,
        "unknown_records":unknown, "mirror_gaps":mirror_gaps}));
    vs.set("evidence_parse", if side.gaps == 0 && unknown == 0 && mirror_gaps == 0 { "pass" } else { "fail" }, r);
    let t0 = rows.iter().find(|v| v["rec"] == "s2a_start").and_then(|v| v["t0_us"].as_u64());
    // Batch times: the sidecar's sample, and the logged crate time.
    let mut batch_abs: BTreeMap<u64, u64> = BTreeMap::new();
    for v in rows.iter().filter(|v| v["rec"] == "s2a_wake") {
        if let (Some(b), Some(abs)) = (v["batch"].as_u64(), v["batch_abs_us"].as_u64()) {
            batch_abs.insert(b, abs);
        }
    }
    let logged_time: BTreeMap<u64, u64> = p.batches.iter().map(|b| (b.transition.batch, b.transition.t_us)).collect();
    let times_consistent = t0.is_some() && logged_time.iter().all(|(b, t)| t0.unwrap().checked_add(*t).is_some_and(|a| batch_abs.get(b)==Some(&a)));
    r.insert("batch_times_consistent".into(), json!(times_consistent));
    vs.set("batch_times", if times_consistent { "pass" } else { "fail" }, r);

    // Exposure by full key, batch, grant time, visibility and planned
    // identity (T2): exactly one per committed key, none other.
    let plan = planned(&p.header);
    let mut exposed: BTreeMap<(u64, u64, u64, u64), Vec<&Value>> = BTreeMap::new();
    let mut unkeyed = 0u64;
    for v in rows.iter().filter(|v| v["rec"] == "s2a_expose") {
        match key_of(&v["token"]) {
            Some(k) => exposed.entry(k).or_default().push(v),
            None => unkeyed += 1,
        }
    }
    let (mut equal, mut not_visible, mut missing, mut identity) = (0u64, 0u64, 0u64, 0u64);
    let mut first_identity = Value::Null;
    let mut committed: BTreeMap<(u64, u64, u64, u64), (u64, u32, Class)> = BTreeMap::new();
    for (batch, t, d) in admissions {
        let a = d.recommended.unwrap();
        let k = key_json(a.token);
        committed.insert(k, (*batch, a.bytes, a.class));
        match exposed.get(&k).map(Vec::as_slice) {
            Some([v]) if v["batch"].as_u64() == Some(*batch) && v["grant_us"].as_u64() == Some(*t)
                && v["bytes"].as_u64() == Some(u64::from(a.bytes)) => {
                let want = plan.get(&a.token.id);
                let ident = want.is_some_and(|(kind, index, release)| v["id"] == json!(a.token.id)
                    && v["kind"] == json!(kind) && v["index"] == json!(index) && v["release_us"] == json!(release)
                    && v["class"] == json!(format!("{:?}", a.class))
                    && v["expose_us"].as_u64().is_some_and(|x| batch_abs.get(batch).is_some_and(|&b| x >= b)));
                if !ident {
                    identity += 1;
                    if first_identity.is_null() {
                        first_identity = json!({"token":k, "row":v, "planned":want});
                    }
                } else if v["result"] == "visible" {
                    equal += 1
                } else {
                    not_visible += 1
                }
            }
            _ => missing += 1,
        }
    }
    let extra = exposed.keys().filter(|k| !committed.contains_key(k)).count() as u64 + unkeyed;
    r.insert("exposures".into(), json!({"committed":committed.len(), "exposed_rows":exposed.values().map(Vec::len).sum::<usize>(),
        "full_key_visible":equal, "not_visible":not_visible, "missing_or_mismatched":missing,
        "planned_identity_mismatch":identity, "first_identity_mismatch":first_identity, "exposed_not_committed":extra}));
    vs.set("exposures", status(!committed.is_empty() || !exposed.is_empty(),
        not_visible == 0 && missing == 0 && extra == 0 && identity == 0), r);

    // Callback chains (T2): every callback row carries its own key, and the
    // event it forwarded names the same key; per key the sequence numbers
    // cover 0..n without gap or overlap; exactly one terminal per committed
    // key and none for any other key; no anomaly.
    let callbacks: Vec<&Value> = rows.iter().filter(|v| v["rec"] == "s2a_callback").collect();
    let mut chains: BTreeMap<(u64, u64, u64, u64), Vec<&Value>> = BTreeMap::new();
    let (mut token_mismatch, mut unkeyed_cb, mut anomalies) = (0u64, 0u64, 0u64);
    for v in &callbacks {
        if !v["anomaly"].is_null() {
            anomalies += 1;
        }
        let Some(k) = key_of(&v["token"]) else { unkeyed_cb += 1; continue };
        if !v["event"].is_null() && event_key(&v["event"]) != Some(k) {
            token_mismatch += 1;
        }
        chains.entry(k).or_default().push(v);
    }
    let stops: BTreeMap<(u64, u64, u64, u64), Vec<&Value>> = rows.iter().filter(|v| v["rec"] == "s2a_stop_request")
        .filter_map(|v| key_of(&v["token"]).map(|k| (k, v))).fold(BTreeMap::new(), |mut m, (k, v)| {
            m.entry(k).or_insert_with(Vec::new).push(v);
            m
        });
    let (mut seq_gaps, mut terminal_count_bad, mut uncommitted, mut after_terminal) = (0u64, 0u64, 0u64, 0u64);
    let (mut class_mismatch, mut faults, mut cleanup) = (0u64, 0u64, 0u64);
    let mut first_terminal_problem = Value::Null;
    let mut terminal_stamp: BTreeMap<(u64, u64, u64, u64), u64> = BTreeMap::new();
    for (k, chain) in &chains {
        if !committed.contains_key(k) {
            uncommitted += 1;
            continue;
        }
        let mut chain = chain.clone();
        chain.sort_by_key(|v| v["seq"].as_u64().unwrap_or(u64::MAX));
        // Coverage of 0..n by [seq, seq_end] intervals.
        let mut next = 0u64;
        for v in &chain {
            let (a, b) = (v["seq"].as_u64(), v["seq_end"].as_u64().or(v["seq"].as_u64()));
            match (a, b) {
                (Some(a), Some(b)) if a == next && b >= a && b < u64::MAX => next = b + 1,
                _ => seq_gaps += 1,
            }
        }
        let terminals: Vec<&&Value> = chain.iter().filter(|v| v["event"].get("Finish").is_some()).collect();
        if terminals.len() != 1 {
            terminal_count_bad += 1;
            continue;
        }
        let term = terminals[0];
        let tseq = term["seq"].as_u64().unwrap_or(0);
        let tus = term["t_us"].as_u64().unwrap_or(u64::MAX);
        terminal_stamp.insert(*k, tus);
        if chain.iter().any(|v| v["seq"].as_u64().is_some_and(|s| s > tseq) && !v["event"].is_null()) {
            after_terminal += 1;
        }
        // Recompute the class from the chain and the stop evidence alone.
        let before: Vec<&&Value> = chain.iter().filter(|v| v["seq"].as_u64().is_some_and(|s| s < tseq)).collect();
        let has = |name: &str| before.iter().any(|v| v["event"].get(name).is_some());
        let prefix = before.iter().filter_map(|v| v["event"]["Prefix"][1].as_u64()).max();
        let claimed = before.iter().any(|v| v["note"] == "Claimed");
        let acked = before.iter().any(|v| v["note"].as_str().is_some_and(|n| n.starts_with("StopAck")) && v["anomaly"].is_null());
        let dropped = term["note"].as_str().is_some_and(|n| n.starts_with("Dropped"));
        let stop = |why: &str| stops.get(k).is_some_and(|s| s.iter().any(|x| x["why"] == why
            && x["t_us"].as_u64().is_some_and(|t| t <= tus)));
        let planned_bytes = committed[k].1;
        let terminal = term["event"]["Finish"][1].as_str().unwrap_or("");
        let recomputed = match terminal {
            "Success" if has("Open") && has("Start") && prefix == Some(u64::from(planned_bytes)) => "expected",
            "Shutdown" if stop("Shutdown") && (!dropped || (claimed && acked)) => "expected",
            "Skip" if stop("Cancel") && !dropped => "expected",
            "TaskDrop" if stop("Cancel") && (!dropped || (claimed && acked)) => "expected",
            "TaskDrop" if stop("Cleanup") => "cleanup",
            _ => "fault",
        };
        let logged = term["class"].as_str().unwrap_or("");
        if logged != recomputed {
            class_mismatch += 1;
        }
        faults += u64::from(recomputed == "fault" || logged == "fault");
        cleanup += u64::from(recomputed == "cleanup");
        if (logged != recomputed || recomputed != "expected") && first_terminal_problem.is_null() {
            first_terminal_problem = json!({"token":k, "terminal":terminal, "note":term["note"], "logged_class":logged,
                "recomputed_class":recomputed});
        }
    }
    let missing_terminal = committed.keys().filter(|k| !chains.contains_key(k)).count() as u64 + terminal_count_bad;
    r.insert("callback_chain".into(), json!({"callback_rows":callbacks.len(), "keys":chains.len(),
        "token_differs_from_event_key":token_mismatch, "rows_without_key":unkeyed_cb, "sequence_gaps":seq_gaps,
        "keys_not_committed":uncommitted, "committed_without_exactly_one_terminal":missing_terminal,
        "forwarded_after_terminal":after_terminal, "anomalies":anomalies}));
    vs.set("callback_chain", status(!committed.is_empty() || !callbacks.is_empty(),
        token_mismatch == 0 && unkeyed_cb == 0 && seq_gaps == 0 && uncommitted == 0 && missing_terminal == 0
            && after_terminal == 0 && anomalies == 0), r);
    r.insert("terminals".into(), json!({"class_recomputed_differs":class_mismatch, "faults":faults,
        "cleanup":cleanup, "first_problem":first_terminal_problem,
        "rule":"Success needs Open, Start and the full prefix; Shutdown, Skip and TaskDrop need a prior stop request \
                of their kind, and a dropped handoff also needs the transport's StopAck; anything else is a fault"}));
    vs.set("terminals", status(!committed.is_empty(), class_mismatch == 0 && faults == 0 && cleanup == 0), r);
    r.insert("terminal_faults_in_sidecar".into(), json!(faults));

    // Consumed callbacks and batch time (S1).
    let consumed: Vec<&&Value> = callbacks.iter().filter(|v| !v["event"].is_null() && v["batch"].is_u64()).collect();
    let mut late = 0u64;
    let mut first_late = Value::Null;
    let mut forwarded: BTreeMap<u64, Vec<Value>> = BTreeMap::new();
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

    // Every lifecycle input of a batch is a forwarded callback of that batch,
    // and every completion matches one of them.
    let (mut lifecycle_mismatch, mut completion_unmatched) = (0u64, 0u64);
    for b in &p.batches {
        let want: Vec<String> = b.input.events.iter()
            .filter(|e| matches!(e, Event::Open(_) | Event::Start(_) | Event::Prefix(..) | Event::Finish(..)))
            .map(|e| serde_json::to_string(e).unwrap()).collect();
        let got: Vec<String> = forwarded.get(&b.transition.batch).map(|v| v.iter().map(|e| e.to_string()).collect())
            .unwrap_or_default();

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
    let journal_batches: BTreeSet<u64> = p.batches.iter().map(|b| b.transition.batch).collect();
    let forwarded_unknown_batch = forwarded.keys().filter(|b| !journal_batches.contains(b)).count();
    // The input mirror equals the logged batch inputs.
    let mirror_equal = mirror.map(|m| {
        m.rows.len() == p.batches.len() && m.rows.iter().zip(&p.batches).all(|(m, b)|
            m["batch"].as_u64() == Some(b.transition.batch) && serde_json::to_value(&b.input).ok().as_ref() == Some(&m["input"]))
    });
    r.insert("provenance".into(), json!({"batches_with_lifecycle_mismatch":lifecycle_mismatch,
        "completions_without_their_callback":completion_unmatched,
        "forwarded_in_a_batch_the_journal_lacks":forwarded_unknown_batch, "input_mirror_equal":mirror_equal}));
    vs.set("provenance", if lifecycle_mismatch == 0 && completion_unmatched == 0 && forwarded_unknown_batch == 0
        && mirror_equal != Some(false) {
        if mirror_equal.is_some() { "pass" } else { "unsupported" } } else { "fail" }, r);

    // Task ends (S2, T4, T5): exactly one excused stop-observed end per
    // spawned task (the session and one serve task per accepted SUBSCRIBE),
    // both sets drained in time with nothing unjoined, and one shutdown row
    // for the journal's Shutdown.
    let mut want_tasks: Vec<String> = vec!["session".to_owned()];
    want_tasks.extend(rows.iter().filter(|v| v["rec"] == "s2a_subscribed")
        .filter_map(|v| v["track"].as_str().map(|t| format!("serve {t}"))));
    if live{want_tasks.push("feedback".into());}
    want_tasks.sort();
    let ends: Vec<&Value> = rows.iter().filter(|v| v["rec"] == "s2a_task_end").collect();
    let mut got_tasks: Vec<String> = ends.iter().filter_map(|v| v["task"].as_str().map(str::to_owned)).collect();
    got_tasks.sort();
    let unexcused = ends.iter().filter(|v| v["class"] != "excused" || v["how"] != "stopped").count();
    let drains: Vec<&Value> = rows.iter().filter(|v| v["rec"] == "s2a_task_drain").collect();
    let drains_ok = drains.len() == 2 && drains.iter().all(|v| v["timed_out"] == json!(false)
        && v["abort_timed_out"] == json!(false) && v["unjoined"].as_array().is_some_and(Vec::is_empty));
    let shutdown_batches: Vec<u64> = p.batches.iter()
        .filter(|b| b.input.events.iter().any(|e| matches!(e, Event::Shutdown))).map(|b| b.transition.batch).collect();
    let shutdown_rows: Vec<u64> = rows.iter().filter(|v| v["rec"] == "s2a_shutdown").filter_map(|v| v["batch"].as_u64()).collect();
    r.insert("task_ends".into(), json!({"expected":want_tasks, "joined":got_tasks, "not_excused_or_not_stopped":unexcused,
        "drain_rows":drains.len(), "drains_in_time_and_complete":drains_ok, "journal_shutdown_batches":shutdown_batches,
        "shutdown_rows":shutdown_rows}));
    vs.set("task_ends", if want_tasks == got_tasks && unexcused == 0 && drains_ok && shutdown_batches == shutdown_rows
        && shutdown_batches.len() == 1 { "pass" } else { "fail" }, r);

    // Footer consistency (T2): a footer that says ok must not coexist with
    // failure rows, faults, outstanding keys or a teardown.
    let failure_rows = rows.iter().filter(|v| v["rec"] == "s2a_failure").count();
    let teardown_rows = rows.iter().filter(|v| matches!(v["rec"].as_str(), Some("s2a_teardown" | "s2a_outstanding"
        | "s2a_rejected_batch" | "s2a_early_stop" | "s2a_route_lost" | "s2a_refused"))).count();
    let footer_ok = rows.iter().filter(|v| v["rec"] == "s2a_done").any(|v| v["status"] == "ok");
    r.insert("footer".into(), json!({"failure_rows":failure_rows, "failure_or_teardown_rows":teardown_rows,
        "terminal_faults":faults, "footer_says_ok":footer_ok}));
    vs.set("footer", if footer_ok && failure_rows == 0 && teardown_rows == 0 && faults == 0 { "pass" } else { "fail" }, r);

    // Scripted inputs: each consumed exactly once, in the first batch at or
    // after its delivery time, unchanged; nothing unplanned (S5).
    let bound = rows.iter().find(|v| v["rec"] == "s2a_bound");
    match profile {
        Some(_) if live => {} // Exact paired updates verified by live_replay.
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
            planned.retain(|(at,_)| *at <= prof["horizon_us"].as_u64().unwrap_or(0));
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
                if !ok {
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
        let rep = check(&Evidence { log: &log, events: None, inputs: None, profile: None, prelaunch: None });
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
        let rep = check(&Evidence { log: mutated.as_bytes(), events: None, inputs: None, profile: None, prelaunch: None });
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
        let rep = check(&Evidence { log: &log, events: None, inputs: None, profile: None, prelaunch: None });
        assert_eq!(rep.json["opportunities"], 0);
        for name in ["reversal", "positive_control", "reevaluation", "poison"] {
            assert!(rep.unsupported.contains(&name.to_owned()), "{name}: {}", rep.json);
        }
        assert!(rep.failed.is_empty(), "{:?}", rep.failed);
        assert_eq!(rep.json["census"]["pairs_distinct_complete"], true);
        assert_eq!(rep.json["mutated_log"]["rejected_by_replay"], true);
    }

    /// C3 / T3 (`pos.patch` in-process): an evaluator that errors for GI with
    /// every live lane zero (the positive-control counterfactual) yields no
    /// support and no change, and fails the `evaluation` check with the
    /// ordinal and reason of the first error.
    #[test]
    fn an_evaluation_error_is_never_support_and_fails_the_check() {
        let log = journal_log();
        let ev = Evidence { log: &log, events: None, inputs: None, profile: None, prelaunch: None };
        let clean = check(&ev);
        let pos = clean.json["positive_control_gi_live"]["support"].as_u64().unwrap();
        assert!(pos > 0 && clean.json["evaluation_errors"]["count"] == 0, "{}", clean.json);
        let failing = |arm: Arm, t: u64, parts: &[Part], free: u64, s: Signals<'_>| {
            if arm == Arm::GI && s.snapshot.is_some_and(|(r, _)| r.iter().all(|x| *x == 0)) {
                return Err("rv2 GI positive-control evaluation error".to_owned());
            }
            evaluate(arm, t, parts, free, s)
        };
        let rep = check_with(&ev, &failing);
        assert_eq!(rep.json["positive_control_gi_live"]["support"], 0, "{}", rep.json);
        assert_eq!(rep.json["positive_control_gi_live"]["changes"], 0);
        assert_eq!(rep.json["evaluation_errors"]["count"].as_u64(), Some(pos));
        assert_eq!(rep.json["evaluation_errors"]["first"]["purpose"], "positive_control");
        assert!(rep.json["evaluation_errors"]["first"]["ordinal"].is_u64());
        assert!(rep.failed.contains(&"evaluation".to_owned()));
        assert!(rep.unsupported.contains(&"positive_control".to_owned()));
        // The fresh driver's error propagates as a mismatch and an error.
        let driver_fails = |arm: Arm, t: u64, parts: &[Part], free: u64, s: Signals<'_>| {
            if arm == Arm::PR { return Err("driver error".to_owned()) }
            evaluate(arm, t, parts, free, s)
        };
        let rep = check_with(&ev, &driver_fails);
        assert!(rep.failed.contains(&"driver_fresh".to_owned()) && rep.failed.contains(&"evaluation".to_owned()));
        assert!(rep.json["evaluation_errors"]["by_purpose"]["fresh_driver"].as_u64().unwrap() > 0);
    }
}
