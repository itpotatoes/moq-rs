//! In-module tests of the tile probe: the parts of the engines that a test
//! over a real session cannot drive deterministically (equal clock readings,
//! a read that completes on one side of an absolute instant).
use std::path::{Path, PathBuf};

use serde_json::Value;

use super::*;

fn temp(name: &str) -> PathBuf {
    std::env::temp_dir().join(format!("tile-probe-unit-{name}-{}-{}.jsonl", std::process::id(), now_us()))
}

fn rows_of(path: &Path) -> Vec<Value> {
    std::fs::read_to_string(path)
        .unwrap()
        .lines()
        .map(|line| serde_json::from_str(line).unwrap_or_else(|e| panic!("bad row {line}: {e}")))
        .collect()
}

fn kind<'a>(rows: &'a [Value], k: &str) -> Vec<&'a Value> {
    rows.iter().filter(|row| row["k"] == k).collect()
}

fn num(row: &Value, key: &str) -> u64 {
    row[key].as_u64().unwrap_or_else(|| panic!("no integer '{key}' in {row}"))
}

fn ups(row: &Value, key: &str) -> Vec<u64> {
    row[key].as_array().unwrap().iter().map(|value| value.as_u64().unwrap()).collect()
}

fn plan(subscribed: u16, tile_bytes: u32) -> Plan {
    Plan {
        subscribed,
        universe: subscribed,
        step: 0,
        frames: 30,
        warmup_frames: 15,
        pc_rate_hz: 30,
        haptic_rate_hz: 90,
        switch_period_frames: 15,
        tile_bytes,
        read_tail_us: 1_000_000,
        exit_tail_us: 3_000_000,
    }
}

fn pub_ctx(name: &str, plan: Plan) -> (Arc<PubCtx>, PathBuf) {
    let path = temp(name);
    let sink = LogSink::create(&path, 1 << 12, Duration::from_millis(10)).unwrap();
    let ctx = PubCtx {
        plan,
        namespace: TrackNamespace::from_utf8_path("unit"),
        sink,
        trace: None,
        hooks: Hooks::default(),
        registry: Mutex::new(Registry::default()),
        next_up: AtomicU64::new(0),
        live: AtomicU64::new(0),
        tasks: AtomicU64::new(0),
        subscribes_seen: AtomicU64::new(0),
        tile_objects: AtomicU64::new(0),
        haptic_objects: AtomicU64::new(0),
    };
    (Arc::new(ctx), path)
}

/// An upstream incarnation that is not registered yet, with the reader that
/// keeps its track open.
fn incarnation(ctx: &PubCtx, ti: Option<u16>, up: u64) -> (Inc, TrackReader) {
    let name = match ti {
        Some(ti) => track_name(ti),
        None => HAPTIC_TRACK.to_string(),
    };
    let (writer, reader) = Track::new(ctx.namespace.clone(), name.as_str()).produce();
    let inc = Inc {
        up,
        track: name,
        ti,
        req: 2 * up,
        sess: 1,
        t_act: 0,
        subgroups: writer.subgroups().unwrap(),
        long: None,
        stats: IncStats::default(),
        failed: None,
    };
    (inc, reader)
}

/// F10: the clock still shows the nominal microsecond of a step that already
/// ran. The stamp of an activation registered now is a later reading of the
/// clock, never the equal one and never an invented value.
#[test]
fn an_activation_after_a_step_is_stamped_after_that_steps_nominal_instant() {
    let mut readings = [1_000u64, 1_000, 1_000, 1_003].into_iter();
    assert_eq!(activation_stamp(Some(1_000), || readings.next().unwrap()), 1_003, "a real later reading");
    assert_eq!(readings.next(), None, "the clock was read until it had moved on");
    // No step ran yet, or the last step lies in the past: the first reading is the stamp.
    assert_eq!(activation_stamp(None, || 1_000), 1_000);
    assert_eq!(activation_stamp(Some(999), || 1_000), 1_000);
}

/// F10: the rule "eligible iff the activation is not after the nominal
/// instant" and the sets a step records agree, also when an activation and a
/// step fall into the same microsecond, on either side of the step.
#[test]
fn the_eligibility_rule_and_the_recorded_sets_agree_at_equal_microseconds() {
    let plan = plan(2, 64);
    let filler = filler_body(plan.tile_bytes);
    let (ctx, path) = pub_ctx("equal-clock", plan);
    let nominal = [5_000_000u64, 5_033_333];
    let mut stamps = std::collections::BTreeMap::new();
    let mut keep = Vec::new();
    let mut register = |ti: u16, up: u64, readings: Vec<u64>| {
        let (inc, reader) = incarnation(&ctx, Some(ti), up);
        keep.push(reader);
        let mut readings = readings.into_iter();
        let (t_act, registered) = activate(&ctx, inc, || readings.next().expect("one more clock reading"));
        assert!(registered);
        stamps.insert(up, t_act);
    };
    // Before the step of frame 0: one microsecond-early activation, and one
    // in the very microsecond of the nominal instant (eligible by the rule).
    register(0, 0, vec![nominal[0] - 5]);
    register(1, 1, vec![nominal[0]]);
    write_frame(&ctx, &filler, false, 0, nominal[0]);
    // After that step, while the clock still shows the same microsecond.
    register(0, 2, vec![nominal[0], nominal[0], nominal[0] + 1]);
    write_frame(&ctx, &filler, false, 1, nominal[1]);
    ctx.sink.close();
    let rows = rows_of(&path);
    std::fs::remove_file(&path).unwrap();

    assert_eq!(stamps[&2], nominal[0] + 1);
    let frames = kind(&rows, "frame");
    assert_eq!(frames.len(), 2);
    for (frame, nominal) in frames.iter().zip(nominal) {
        assert_eq!(num(frame, "nominal_us"), nominal);
        let by_rule: std::collections::BTreeSet<u64> =
            stamps.iter().filter(|(_, t_act)| **t_act <= nominal).map(|(up, _)| *up).collect();
        let eligible: std::collections::BTreeSet<u64> = ups(frame, "eligible").into_iter().collect();
        let written: std::collections::BTreeSet<u64> = ups(frame, "written").into_iter().collect();
        assert_eq!(eligible, by_rule, "frame {}: recorded set against the rule", num(frame, "idx"));
        assert_eq!(written, by_rule, "frame {}: every eligible incarnation was written", num(frame, "idx"));
    }
    assert_eq!(ups(frames[0], "eligible"), vec![0, 1], "the equal-microsecond activation before the step is in");
    // One object per (frame, eligible incarnation), none else.
    let objects: Vec<(u64, u64)> = kind(&rows, "obj").iter().map(|row| (num(row, "idx"), num(row, "up"))).collect();
    assert_eq!(objects, vec![(0, 0), (0, 1), (1, 0), (1, 2), (1, 1)]);
    assert!(kind(&rows, "eligible_missed").is_empty(), "the row kind no longer exists");
    for row in kind(&rows, "obj") {
        assert!(num(row, "t_gen") <= num(row, "t_write") && num(row, "t_write") <= num(row, "t_written"));
    }
}
