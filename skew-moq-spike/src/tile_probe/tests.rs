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

/// N02: the exit status and the summary line of a process, for every cause
/// and every way a log can be incomplete. A failure or stop cause keeps its
/// code and the line still says that the log is incomplete; only a run that
/// otherwise completed turns into exit 14.
#[test]
fn the_exit_status_and_the_summary_line_follow_the_cause_and_the_close_of_the_log() {
    use self::log::LogSummary;
    let clean = LogSummary { rows: 10, dropped: 0, io_errors: 0, after_close: 0, closed: true };
    let incomplete = [
        LogSummary { dropped: 1, ..clean },
        LogSummary { io_errors: 1, ..clean },
        LogSummary { after_close: 1, ..clean },
        LogSummary { closed: false, ..clean },
    ];
    let causes = [
        ("completed", EXIT_OK),
        ("ledger_mismatch", EXIT_LEDGER),
        ("setup_failed", EXIT_SETUP),
        ("phase_failed", EXIT_PHASE),
        ("session_ended", EXIT_SESSION_ENDED),
        ("stopped", EXIT_SIGNAL),
        ("internal_error", EXIT_INTERNAL),
    ];
    for (cause, code) in causes {
        let end = process_end("tile_probe_sub", cause, code, "why \"it\" ended", &clean, "{\"requests\":3}");
        let line: Value = serde_json::from_str(&end.line).unwrap_or_else(|e| panic!("the line is one JSON object: {e}: {}", end.line));
        assert_eq!(end.exit_code, code, "{cause}: a complete log changes no exit status");
        assert_eq!((line["k"].as_str(), line["binary"].as_str(), line["cause"].as_str()), (Some("summary"), Some("tile_probe_sub"), Some(cause)));
        assert_eq!((line["cause_code"].as_i64(), line["exit_code"].as_i64(), line["log_complete"].as_bool()), (Some(code as i64), Some(code as i64), Some(true)));
        assert_eq!((line["detail"].as_str(), num(&line["run"], "requests")), (Some("why \"it\" ended"), 3));
        assert_eq!(line["log"], serde_json::json!({"rows": 10, "dropped": 0, "io_errors": 0, "after_close": 0, "closed": true}));
        assert!(!end.line.contains('\n'), "one line");
        for summary in incomplete {
            let end = process_end("tile_probe_pub", cause, code, "", &summary, "null");
            let line: Value = serde_json::from_str(&end.line).unwrap();
            let expected = if code == EXIT_OK { EXIT_LOG } else { code };
            assert_eq!(end.exit_code, expected, "{cause} with {summary:?}");
            assert_eq!(line["log_complete"].as_bool(), Some(false), "{cause}: the line flags the log on every path");
            assert_eq!((line["cause_code"].as_i64(), line["exit_code"].as_i64()), (Some(code as i64), Some(expected as i64)));
            assert!(line["run"].is_null());
            assert_eq!(num(&line["log"], "dropped") + num(&line["log"], "io_errors") + num(&line["log"], "after_close") > 0, summary.closed);
        }
    }
}

/// F08: what a time-out flag may be.
#[test]
fn a_time_out_is_a_finite_positive_duration_of_at_most_one_day() {
    for bad in [f64::NAN, f64::INFINITY, f64::NEG_INFINITY, -1.0, -0.0, 0.0, 1e-12, 86_400.001, 1e300, f64::MAX] {
        assert!(timeout_arg("--x", bad).is_err(), "{bad} must be refused");
    }
    assert_eq!(timeout_arg("--x", 0.25).unwrap(), Duration::from_millis(250));
    assert_eq!(timeout_arg("--x", 86_400.0).unwrap(), Duration::from_secs(86_400));
    // What is accepted can be added to an instant, as the engines do.
    let _ = tokio::time::Instant::now() + timeout_arg("--x", 86_400.0).unwrap();
    let _ = std::time::Instant::now() + timeout_arg("--x", 86_400.0).unwrap();
}

// ------------------------------------------------------------ subscriber

/// One downstream incarnation of tile 0 read from a local track. The test is
/// the producer, the "controller" (it ends reading) and the clock: the
/// horizon decisions read `now`, which only the test moves.
struct Reading {
    env: Arc<DrainEnv>,
    path: PathBuf,
    subgroups: SubgroupsWriter,
    halt: Arc<watch::Sender<bool>>,
    now: Arc<AtomicU64>,
    id: watch::Sender<IdState>,
    drain: JoinHandle<()>,
    plan: Plan,
}

const HORIZON: u64 = 2_000;

/// `hooks` gets what a hook may act on: the end of reading and the clock.
fn reading(name: &str, id: IdState, hooks: impl FnOnce(Arc<watch::Sender<bool>>, Arc<AtomicU64>) -> Hooks) -> Reading {
    let plan = plan(1, 4_096);
    let path = temp(name);
    let sink = LogSink::create(&path, 1 << 12, Duration::from_millis(10)).unwrap();
    let (halt, halt_rx) = watch::channel(false);
    let halt = Arc::new(halt);
    let now = Arc::new(AtomicU64::new(1_000));
    let (id, id_rx) = watch::channel(id);
    let clock = now.clone();
    let env = Arc::new(DrainEnv {
        sink,
        counters: Arc::new(SubCounters::new(plan.universe)),
        hooks: hooks(halt.clone(), now.clone()),
        clock: Arc::new(move || clock.load(Ordering::SeqCst)),
        horizon_us: Arc::new(AtomicU64::new(HORIZON)),
        halt: halt_rx,
        filler: filler_body(plan.tile_bytes),
        subscribed: plan.subscribed,
        inc: Some(0),
        track: track_name(0),
        ti: Some(0),
        id: id_rx,
    });
    let (writer, reader) = Track::new(TrackNamespace::from_utf8_path("unit"), "pc-t000").produce();
    let subgroups = writer.subgroups().unwrap();
    let drain = tokio::spawn(drain_incarnation(env.clone(), reader));
    Reading { env, path, subgroups, halt, now, id, drain, plan }
}

fn no_hooks(_halt: Arc<watch::Sender<bool>>, _now: Arc<AtomicU64>) -> Hooks {
    Hooks::default()
}

/// The classes of the census as they stand: acquired, then the four ends.
fn census(env: &DrainEnv) -> (u64, [u64; 4]) {
    let load = |counter: &AtomicU64| counter.load(Ordering::Relaxed);
    let counters = &env.counters;
    (load(&counters.acquired), [load(&counters.logged), load(&counters.failed), load(&counters.after_horizon), load(&counters.cut)])
}

impl Reading {
    /// Begin frame `seq` as its own group: the head chunk is written, the
    /// last chunk is returned together with the writers that keep it open.
    fn begin(&mut self, seq: u32) -> (SubgroupWriter, moq_transport::serve::SubgroupObjectWriter, Bytes) {
        let header = pack_header(TRACK_PC, PC_TIER, seq, 0, seq + 1, 500, self.plan.tile_bytes);
        let mut head = Vec::with_capacity(HDR + TAG_BYTES);
        head.extend_from_slice(&header);
        head.extend_from_slice(&tile_tag(0, self.plan.subscribed, seq));
        let filler = filler_body(self.plan.tile_bytes);
        let mut subgroup = self.subgroups.append(PC_PRIORITY).unwrap();
        let mut object = subgroup.create(head.len() + filler.len(), None).unwrap();
        object.write(Bytes::from(head)).unwrap();
        (subgroup, object, filler)
    }

    /// A whole object, written and ended as the publisher does.
    fn whole(&mut self, seq: u32) {
        let (_subgroup, mut object, filler) = self.begin(seq);
        object.write(filler).unwrap();
    }

    /// Wait (bounded) until the census reads `acquired` and `classes`; a
    /// handshake on the readers' own counters, no sleep of a fixed length.
    async fn census_is(&self, acquired: u64, classes: [u64; 4]) {
        let deadline = tokio::time::Instant::now() + Duration::from_secs(20);
        while census(&self.env) != (acquired, classes) {
            assert!(
                tokio::time::Instant::now() < deadline,
                "the census is {:?}, expected {:?}",
                census(&self.env),
                (acquired, classes)
            );
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
    }

    async fn rows_after_join(self) -> (Vec<Value>, Arc<DrainEnv>) {
        tokio::time::timeout(Duration::from_secs(20), self.drain).await.expect("the readers are joined in time").unwrap();
        self.env.sink.close();
        let rows = rows_of(&self.path);
        std::fs::remove_file(&self.path).unwrap();
        (rows, self.env)
    }
}

/// N04: whatever happened, every acquired read is in exactly one class.
fn assert_census(env: &DrainEnv, rows: &[Value]) {
    let (acquired, classes) = census(env);
    assert_eq!(acquired, classes.iter().sum::<u64>(), "acquired reads against their classes {classes:?}");
    let logged = kind(rows, "rx").len() + kind(rows, "rx_bad").len();
    let failed = kind(rows, "rx_err").iter().filter(|row| row["object"].is_u64()).count();
    assert_eq!((logged as u64, failed as u64), (classes[0], classes[1]), "the rows are the logged and the failed classes");
}

async fn wait_until(what: &str, mut done: impl FnMut() -> bool) {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(20);
    while !done() {
        assert!(tokio::time::Instant::now() < deadline, "not in time: {what}");
        tokio::time::sleep(Duration::from_millis(1)).await;
    }
}

/// F02: the read horizon is an absolute instant. Nobody has ended reading
/// (the controller is late); a read that completes after the horizon is not
/// admitted, one that completed before is.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_read_completed_after_the_horizon_is_not_admitted_while_the_controller_is_late() {
    let mut reading = reading("horizon-late", IdState::Known { req: 7, sess: Some(1) }, no_hooks);
    reading.whole(0);
    reading.census_is(1, [1, 0, 0, 0]).await;
    let (subgroup, mut late, rest) = reading.begin(1);
    reading.census_is(2, [1, 0, 0, 0]).await; // the reader is inside the second object
    reading.now.store(HORIZON + 1, Ordering::SeqCst);
    // The object is completed after the horizon (its writers end, as in the
    // publisher); nobody has ended reading yet.
    late.write(rest).unwrap();
    drop((late, subgroup));
    reading.census_is(2, [1, 0, 1, 0]).await;
    reading.halt.send(true).unwrap(); // the late controller
    let (rows, env) = reading.rows_after_join().await;
    let received = kind(&rows, "rx");
    assert_eq!(received.len(), 1, "{rows:?}");
    assert_eq!((num(received[0], "seq"), num(received[0], "req"), received[0]["ok"].as_bool()), (0, 7, Some(true)));
    assert_eq!(num(received[0], "t_recv"), 1_000);
    assert!(rows.iter().all(|row| row["t_recv"].as_u64().is_none_or(|t_recv| t_recv <= HORIZON)), "no row beyond the horizon");
    assert_census(&env, &rows);
    assert_eq!(env.counters.rx_errors.load(Ordering::Relaxed), 0);
    let end = kind(&rows, "track_end");
    assert_eq!((end.len(), end[0]["end"].as_str(), num(end[0], "req")), (1, Some("reading_ended"), 7));
}

/// N03, the reader's side: a read that completes at exactly the horizon
/// instant is admitted; one microsecond later it is not.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_read_completed_at_exactly_the_horizon_is_admitted() {
    let mut reading = reading("horizon-equal", IdState::Known { req: 7, sess: Some(1) }, no_hooks);
    reading.now.store(HORIZON, Ordering::SeqCst);
    reading.whole(0);
    reading.census_is(1, [1, 0, 0, 0]).await;
    reading.now.store(HORIZON + 1, Ordering::SeqCst);
    reading.whole(1);
    reading.census_is(2, [1, 0, 1, 0]).await;
    reading.halt.send(true).unwrap();
    let (rows, env) = reading.rows_after_join().await;
    let received = kind(&rows, "rx");
    assert_eq!(received.iter().map(|row| (num(row, "seq"), num(row, "t_recv"))).collect::<Vec<_>>(), vec![(0, HORIZON)]);
    assert_census(&env, &rows);
}

/// F02, the other side: a read that was completed and stamped before the
/// horizon is logged although the controller has moved on before its row
/// could be written (the reader still waited for its request identifier).
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_read_stamped_before_the_horizon_is_logged_after_the_controller_moved_on() {
    let stamped = Arc::new(AtomicU64::new(0));
    let seen = stamped.clone();
    let mut reading = reading("horizon-early", IdState::Unknown, move |_, _| Hooks {
        on: Some(Arc::new(move |point| {
            if matches!(point, HookPoint::ReadStamped { .. }) {
                seen.fetch_add(1, Ordering::SeqCst);
            }
        })),
    });
    reading.whole(0);
    wait_until("the read is stamped", || stamped.load(Ordering::SeqCst) == 1).await;
    // The controller moves on: reading ends, and the departure releases the
    // reader's wait for an identifier that never came.
    reading.halt.send(true).unwrap();
    reading.id.send(IdState::Never).unwrap();
    let (rows, env) = reading.rows_after_join().await;
    let received = kind(&rows, "rx");
    assert_eq!(received.len(), 1, "the completed read was not lost: {rows:?}");
    assert_eq!((num(received[0], "seq"), num(received[0], "t_recv")), (0, 1_000));
    assert!(received[0]["req"].is_null() && received[0]["sess"].is_null(), "explicit nulls: the identifier never came");
    assert_census(&env, &rows);
}

/// F02 / F05: a read that is in flight when reading ends leaves at once and
/// is counted; its reader is joined, not left behind.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_read_in_flight_when_reading_ends_is_cut_and_its_reader_is_joined() {
    let mut reading = reading("cut", IdState::Known { req: 9, sess: None }, no_hooks);
    reading.whole(0);
    let (_subgroup, _held, _rest) = reading.begin(1); // never completed
    reading.census_is(2, [1, 0, 0, 0]).await; // the reader is inside the held object
    reading.halt.send(true).unwrap();
    let (rows, env) = reading.rows_after_join().await;
    assert_eq!(kind(&rows, "rx").len(), 1);
    assert_eq!(census(&env), (2, [1, 0, 0, 1]));
    assert!(kind(&rows, "rx_err").is_empty(), "an end of reading is not an error of the object");
    assert_census(&env, &rows);
    assert_eq!(rows.last().unwrap()["k"], "log_end");
}

/// N04: a read fails, and reading ends between the return of that error and
/// its classification (forced by a hook). The read is counted as cut; it is
/// neither an error row nor absent from every class.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_error_that_meets_the_end_of_reading_is_counted_as_cut_and_not_lost() {
    let ended = AtomicU64::new(0);
    let mut reading = reading("error-halt", IdState::Known { req: 5, sess: Some(2) }, move |halt, _| Hooks {
        on: Some(Arc::new(move |point| {
            // The second read to end is the truncated one: its error has
            // returned and is stamped, and reading ends right now.
            if matches!(point, HookPoint::ReadEnded { .. }) && ended.fetch_add(1, Ordering::SeqCst) == 1 {
                let _ = halt.send(true);
            }
        })),
    });
    reading.whole(0);
    reading.census_is(1, [1, 0, 0, 0]).await;
    drop(reading.begin(1)); // truncated: its read returns an error
    reading.census_is(2, [1, 0, 0, 1]).await;
    assert!(*reading.halt.borrow(), "the hook ended reading between the error and its classification");
    let (rows, env) = reading.rows_after_join().await;
    assert!(kind(&rows, "rx_err").is_empty(), "an error overtaken by the end of reading is no error row: {rows:?}");
    assert_census(&env, &rows);
    assert_eq!(env.counters.rx_errors.load(Ordering::Relaxed), 0);
}

/// N04: the error row carries the terminal stamp, and that one stamp decides
/// its class. The clock passes the horizon right after the stamp was taken:
/// the read failed before the horizon and is an error row with that stamp.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_error_row_is_decided_and_stamped_by_its_one_terminal_stamp() {
    let mut reading = reading("error-stamp", IdState::Known { req: 5, sess: Some(2) }, |_, now| Hooks {
        on: Some(Arc::new(move |point| {
            if matches!(point, HookPoint::ReadEnded { .. }) {
                now.store(HORIZON + 500, Ordering::SeqCst); // later than the stamp, and past the horizon
            }
        })),
    });
    reading.now.store(1_500, Ordering::SeqCst);
    drop(reading.begin(0)); // truncated
    reading.census_is(1, [0, 1, 0, 0]).await;
    reading.halt.send(true).unwrap();
    let (rows, env) = reading.rows_after_join().await;
    let errors = kind(&rows, "rx_err");
    assert_eq!(errors.len(), 1, "{rows:?}");
    assert_eq!(num(errors[0], "t"), 1_500, "the row's instant is the terminal stamp, not a later reading of the clock");
    assert_census(&env, &rows);
}

/// N04: all four ends in one incarnation, each object in exactly one class.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn every_acquired_read_ends_in_exactly_one_class() {
    let mut reading = reading("census", IdState::Known { req: 3, sess: Some(1) }, no_hooks);
    reading.whole(0); // logged
    reading.census_is(1, [1, 0, 0, 0]).await;
    drop(reading.begin(1)); // failed while reading goes on
    reading.census_is(2, [1, 1, 0, 0]).await;
    let (_subgroup, _held, _rest) = reading.begin(2); // in flight until reading ends
    reading.census_is(3, [1, 1, 0, 0]).await;
    reading.now.store(HORIZON + 1, Ordering::SeqCst);
    reading.whole(3); // completed after the horizon
    reading.census_is(4, [1, 1, 1, 0]).await;
    reading.halt.send(true).unwrap();
    let (rows, env) = reading.rows_after_join().await;
    assert_eq!(census(&env), (4, [1, 1, 1, 1]));
    assert_census(&env, &rows);
    assert_eq!(kind(&rows, "rx").iter().map(|row| num(row, "seq")).collect::<Vec<_>>(), vec![0]);
    assert_eq!(kind(&rows, "rx_err").iter().map(|row| (num(row, "group"), num(row, "t"))).collect::<Vec<_>>(), vec![(1, 1_000)]);
}

/// F11: an object that ends incomplete is an `rx_err` row that names its
/// request and session itself (no join needed), and the track's end row too.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_truncated_object_is_an_error_row_with_its_own_identity() {
    let mut reading = reading("truncated", IdState::Known { req: 11, sess: Some(3) }, no_hooks);
    reading.whole(0);
    drop(reading.begin(1)); // the producer gives up after the head chunk
    reading.census_is(2, [1, 1, 0, 0]).await;
    reading.halt.send(true).unwrap();
    let (rows, env) = reading.rows_after_join().await;
    let errors = kind(&rows, "rx_err");
    assert_eq!(errors.len(), 1, "{rows:?}");
    let error = errors[0];
    assert_eq!((num(error, "req"), num(error, "sess"), num(error, "ti"), num(error, "inc")), (11, 3, 0, 0));
    assert_eq!((error["track"].as_str(), num(error, "group"), num(error, "subgroup"), num(error, "object")), (Some("pc-t000"), 1, 0, 0));
    assert!(error["error"].is_string() && error["t"].is_u64());
    let end = kind(&rows, "track_end")[0];
    assert_eq!((num(end, "req"), num(end, "sess"), num(end, "ti"), num(end, "inc")), (11, 3, 0, 0));
    assert_eq!(kind(&rows, "rx").len(), 1, "the complete object before it is a receive row");
    assert_census(&env, &rows);
}

/// F07: an answer is stamped when its future returns it to the poll; the
/// stamps of one batch do not depend on how long the batch is handled.
#[tokio::test]
async fn an_answer_is_stamped_when_its_future_returns() {
    let mut pending: Vec<(String, Pending<u8>)> =
        (0..4u8).map(|index| (format!("r{index}"), Box::pin(async move { index }) as Pending<u8>)).collect();
    pending.push(("never".to_string(), Box::pin(std::future::pending::<u8>())));
    let before = now_us();
    let done = poll_pending(&mut pending).await;
    let after = now_us();
    tokio::time::sleep(Duration::from_millis(30)).await; // the batch is "handled" only now
    assert_eq!(done.iter().map(|(name, value, _)| (name.as_str(), *value)).collect::<Vec<_>>(), vec![("r0", 0), ("r1", 1), ("r2", 2), ("r3", 3)]);
    assert!(done.iter().all(|(_, _, t_ready)| before <= *t_ready && *t_ready <= after));
    assert!(done.windows(2).all(|pair| pair[0].2 <= pair[1].2), "in the order of the poll");
    assert_eq!(pending.len(), 1, "the unanswered request stays pending");
    let mut first: Pending<u8> = Box::pin(async { 5 });
    let (value, t_ready) = poll_once(&mut first).await.expect("ready at the first poll");
    assert!(value == 5 && t_ready >= after);
    assert!(poll_once(&mut (Box::pin(std::future::pending::<u8>()) as Pending<u8>)).await.is_none());
}
