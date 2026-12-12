//! Stage 2a run-log controls (R9), from the run's decision log alone:
//! exact crate replay, identical-policy driver/shadow agreement, reversed
//! rank recovery, poisoned forbidden fields, a mutated-log rejection and the
//! census with zero-support pairs printed as zeros.
//! localhost, unshaped — wiring check, not a result.
use mv_chooser::{
    apply_batch, audit::{self, Header, Input}, evaluate, probe, step, Action, Arm, Choice, Class,
    CountSource, Counts, Decision, Event, Gate, Rate, Signals, State, ARMS,
};
use serde::Deserialize;
use serde_json::{json, Value};
use std::collections::BTreeMap;

const LABEL: &str = "localhost, unshaped — wiring check, not a result";

#[derive(Deserialize)]
struct First { payload: Header }
#[derive(Deserialize)]
struct Row { kind: String, payload: Value }

#[derive(Clone, Copy, Debug)]
enum Poison { LiveZero, LiveMax, CutsLow, CutsHigh, OpeningZero, OpeningMax, FastZero, FastMax }
const ALL: [Poison; 8] = [Poison::LiveZero, Poison::LiveMax, Poison::CutsLow, Poison::CutsHigh,
    Poison::OpeningZero, Poison::OpeningMax, Poison::FastZero, Poison::FastMax];

/// Fields an arm's compiled rule must not read in this state.
fn forbidden(arm: Arm, arrived: bool) -> Vec<Poison> {
    let rule = arm.rule(arrived);
    let mut out = vec![];
    match rule.count_source {
        CountSource::None => out.extend([Poison::LiveZero, Poison::LiveMax, Poison::CutsLow, Poison::CutsHigh,
                                         Poison::OpeningZero, Poison::OpeningMax]),
        CountSource::Opening => out.extend([Poison::LiveZero, Poison::LiveMax]),
        CountSource::Live => out.extend([Poison::OpeningZero, Poison::OpeningMax]),
    }
    if rule.gate == Gate::N {
        out.extend([Poison::FastZero, Poison::FastMax]);
    }
    out
}

fn same(a: &Choice, b: &Choice) -> bool {
    a.chosen == b.chosen && a.order == b.order && a.tied == b.tied && a.unconstrained == b.unconstrained
}

fn main() {
    let args: Vec<String> = std::env::args().skip(1).collect();
    let (log, out, events) = match args.as_slice() {
        [log, out] => (log, out, None),
        [log, out, events] => (log, out, Some(events)),
        _ => {
            eprintln!("mv_2a_check DECISIONS.jsonl OUT.json [S2A_EVENTS.jsonl]");
            std::process::exit(2)
        }
    };
    let bytes = std::fs::read(log).expect("read decision log");
    let mut report = serde_json::Map::new();
    report.insert("label".into(), json!(LABEL));
    report.insert("log".into(), json!(log));
    report.insert("log_sha256".into(), json!(mv_chooser::sha256(&bytes)));
    // 1. Exact replay by the crate.
    let summary = audit::replay(&bytes);
    report.insert("replay_exact".into(), json!(summary.is_ok()));
    report.insert("replay_error".into(), json!(summary.as_ref().err()));
    let summary = summary.expect("crate replay");

    // 2. Independent re-run with probe-level controls.
    let mut lines = bytes.split(|&b| b == b'\n').filter(|l| !l.is_empty());
    let header: First = serde_json::from_slice(lines.next().unwrap()).unwrap();
    let h = header.payload;
    let mut state = State::new(h.context.clone(), h.profile.clone(), &h.plan, h.driver).unwrap();
    let mut columns: Option<(Vec<u32>, Vec<u8>)> = None;
    let (mut decisions, mut opportunities, mut reeval_mismatch) = (0u64, 0u64, 0u64);
    let mut driver_commits: Vec<(u64, u32, Option<u32>)> = Vec::new();
    let mut poison_checked: BTreeMap<String, (u64, u64)> = BTreeMap::new();
    let mut positive_gi_changes = 0u64;
    let mut reversed = Counts::default();
    let (mut expected_flips, mut expected_inversions) = (0u64, 0u64);
    let mut input_rows = 0u64;
    for line in lines {
        let row: Row = serde_json::from_slice(line).unwrap();
        if row.kind != "batch" { continue; }
        input_rows += 1;
        let input: Input = serde_json::from_value(row.payload["input"].clone()).unwrap();
        let b = apply_batch(&mut state, input.now_us, &input.events).unwrap();
        for a in &b.actions {
            if let Action::InstallReport(seq) = a {
                let s = input.events.iter().find_map(|e| match e {
                    Event::Report(s) if s.seq == *seq => Some(s), _ => None }).unwrap();
                let n = h.profile.opening8.len();
                let (mut live, mut cuts) = (vec![0; n], vec![0; n]);
                for lane in &s.lanes { live[lane.slot as usize] = lane.rate8; cuts[lane.slot as usize] = lane.z; }
                columns = Some((live, cuts));
            }
        }
        while state.active() {
            let d: Decision = probe(&state).unwrap();
            decisions += 1;
            if d.opportunity {
                opportunities += 1;
                let e = &d.evaluations;
                let driver = e.iter().find(|x| x.arm == d.driver).unwrap();
                let parts: Vec<_> = e[0].candidates.iter().map(|c| c.part).collect();
                let o = d.before[Class::Optional as usize];
                let available = if o.objects == 0 || o.streams == 0 { 0 } else { o.bytes };
                let rates = d.rates.unwrap();
                let arrived = d.report.is_some();
                let snap = columns.clone().filter(|_| arrived);
                let base = Signals { p0: rates.p0, fast: rates.fast, opening8: &h.profile.opening8,
                    snapshot: snap.as_ref().map(|(l, c)| (l.as_slice(), c.as_slice())) };
                for arm in ARMS {
                    let original = &e[arm as usize].choice;
                    // Unpoisoned re-evaluation from the reconstructed parts and
                    // signals must equal the logged choice of every arm.
                    let fresh = evaluate(arm, d.t_us, &parts, available, base).unwrap();
                    if !same(original, &fresh.choice) || fresh.candidates != e[arm as usize].candidates {
                        reeval_mismatch += 1;
                    }
                    for p in forbidden(arm, arrived) {
                        let (mut live, mut cuts) = snap.clone().unwrap_or_default();
                        let mut opening = h.profile.opening8.clone();
                        let mut fast = rates.fast;
                        match p {
                            Poison::LiveZero => live.iter_mut().for_each(|x| *x = 0),
                            Poison::LiveMax => live.iter_mut().for_each(|x| *x = u32::MAX),
                            Poison::CutsLow => cuts.iter_mut().for_each(|x| *x = 125),
                            Poison::CutsHigh => cuts.iter_mut().for_each(|x| *x = 250),
                            Poison::OpeningZero => opening.iter_mut().for_each(|x| *x = 0),
                            Poison::OpeningMax => opening.iter_mut().for_each(|x| *x = u32::MAX),
                            Poison::FastZero => fast = Rate::integer(0),
                            Poison::FastMax => fast = Rate::integer(u32::MAX),
                        }
                        let signals = Signals { fast, opening8: &opening,
                            snapshot: snap.as_ref().map(|_| (live.as_slice(), cuts.as_slice())), ..base };
                        let poisoned = evaluate(arm, d.t_us, &parts, available, signals).unwrap();
                        let entry = poison_checked.entry(format!("{arm:?}")).or_default();
                        entry.0 += 1;
                        if !same(original, &poisoned.choice) { entry.1 += 1; }
                    }
                    let _ = ALL;
                }
                // Positive control: GI reads live rates once a report is installed.
                if let Some((live, cuts)) = snap.as_ref() {
                    let zero = vec![0; live.len()];
                    let signals = Signals { snapshot: Some((zero.as_slice(), cuts.as_slice())), ..base };
                    let poisoned = evaluate(Arm::GI, d.t_us, &parts, available, signals).unwrap();
                    if !same(&e[Arm::GI as usize].choice, &poisoned.choice) { positive_gi_changes += 1; }
                }
                // Reversed rank: the counter must recover a known full reversal.
                let original = &driver.choice;
                let mut flipped = original.order.clone();
                flipped.reverse();
                let rev = Choice { chosen: flipped.first().copied(), unconstrained: original.unconstrained,
                                   order: flipped, tied: original.tied };
                let fitting = e[0].candidates.iter().filter(|c| c.fit && !c.expired && c.part.ready).count();
                reversed.add(&d, fitting, original, &rev).unwrap();
                let n = original.order.len() as u64;
                if n >= 2 { expected_flips += 1; expected_inversions += n * (n - 1) / 2; }
            }
            if d.opportunity || d.recommended.is_some() {
                driver_commits.push((d.batch, d.ordinal, d.recommended.map(|a| a.token.id)));
            }
            step(&mut state).unwrap();
        }
    }
    state.drain().unwrap();
    report.insert("batches".into(), json!(input_rows));
    report.insert("decisions".into(), json!(decisions));
    report.insert("decisions_match_summary".into(), json!(decisions == summary.decisions));
    report.insert("opportunities".into(), json!(opportunities));
    report.insert("reevaluation_mismatches_all_arms".into(), json!(reeval_mismatch));
    // Identical policy, driver vs shadow, on real exposure: every committed
    // admission is exposed exactly once under its batch, and nothing else is.
    if let Some(events) = events {
        let text = std::fs::read_to_string(events).unwrap();
        let mut exposed: BTreeMap<u64, Vec<u32>> = BTreeMap::new();
        for line in text.lines() {
            let v: Value = serde_json::from_str(line).unwrap();
            if v["rec"] == "s2a_expose" {
                exposed.entry(v["batch"].as_u64().unwrap()).or_default().push(v["id"].as_u64().unwrap() as u32);
            }
        }
        let mut committed: BTreeMap<u64, Vec<u32>> = BTreeMap::new();
        for (batch, _, id) in &driver_commits {
            if let Some(id) = id { committed.entry(*batch).or_default().push(*id); }
        }
        let equal = exposed == committed;
        let missing = committed.iter().map(|(b, ids)| ids.iter().filter(|i| !exposed.get(b).is_some_and(|x| x.contains(i))).count()).sum::<usize>();
        let extra = exposed.iter().map(|(b, ids)| ids.iter().filter(|i| !committed.get(b).is_some_and(|x| x.contains(i))).count()).sum::<usize>();
        report.insert("driver_commits_equal_exposures".into(), json!({"equal":equal,
            "committed":committed.values().map(Vec::len).sum::<usize>(),
            "exposed":exposed.values().map(Vec::len).sum::<usize>(), "committed_not_exposed":missing,
            "exposed_not_committed":extra}));
    }
    report.insert("poison_evaluations_and_changes_by_arm".into(), json!(poison_checked));
    report.insert("poison_positive_control_gi_live_changes".into(), json!(positive_gi_changes));
    report.insert("reversed_rank".into(), json!({"rank_flips":reversed.rank_flips, "expected_flips":expected_flips,
        "inverted_pairs":reversed.inverted_pairs, "expected_inversions":expected_inversions,
        "recovered":reversed.rank_flips == expected_flips && reversed.inverted_pairs == expected_inversions}));
    // 3. A mutated copy (one recorded arm choice changed) must fail replay.
    let text = String::from_utf8(bytes.clone()).unwrap();
    let mutated = text.lines().map(|l| l.to_owned()).collect::<Vec<_>>();
    let mut mutated_ok = None;
    if let Some(i) = mutated.iter().position(|l| l.contains("\"kind\":\"decision\"") && l.contains("\"opportunity\":true")) {
        let mut copy = mutated.clone();
        let mut row: Value = serde_json::from_str(&copy[i]).unwrap();
        let arms = row["payload"]["arms"].as_array_mut().unwrap();
        let first = arms.iter_mut().find(|a| a["role"] == "shadow").unwrap();
        first["chosen"] = json!(first["chosen"].as_u64().map_or(999_999, |x| x + 1));
        copy[i] = serde_json::to_string(&row).unwrap();
        let joined = copy.join("\n") + "\n";
        mutated_ok = Some(audit::replay(joined.as_bytes()).is_err());
    }
    report.insert("mutated_shadow_choice_rejected_by_replay".into(), json!(mutated_ok));
    // 4. Census from the crate summary, zero denominators printed as zeros.
    let pairs: Vec<Value> = summary.census.pairs.iter().map(|p| {
        let c = &p.counts;
        json!({"label":LABEL, "pair":format!("{:?}/{:?}", p.left, p.right), "denominator":c.denominator,
            "both_idle":c.both_idle, "same_nonnull":c.same_nonnull, "left_only":c.left_only,
            "right_only":c.right_only, "one_sided":c.left_only + c.right_only,
            "different_nonnull":c.different_nonnull, "ties":c.ties, "rank_flips":c.rank_flips,
            "inverted_pairs":c.inverted_pairs, "two_common":c.two_common})
    }).collect();
    report.insert("census".into(), json!({"driver":format!("{:?}", summary.census.driver),
        "opportunities":summary.census.opportunities, "all_masked":summary.census.all_masked,
        "driver_idle":summary.census.driver_idle, "pairs":pairs}));
    report.insert("summary_balance".into(), json!(summary.balance));
    report.insert("summary_outstanding".into(), json!(summary.outstanding));
    let poison_clean = poison_checked.values().all(|(_, changed)| *changed == 0);
    report.insert("poison_forbidden_fields_change_nothing".into(), json!(poison_clean));
    std::fs::write(out, serde_json::to_vec_pretty(&Value::Object(report)).unwrap()).unwrap();
    println!("{LABEL}: replay exact, decisions {decisions}, opportunities {opportunities}, \
              re-evaluation mismatches {reeval_mismatch}, poison clean {poison_clean}, \
              GI positive changes {positive_gi_changes}, mutated rejected {mutated_ok:?}");
}
