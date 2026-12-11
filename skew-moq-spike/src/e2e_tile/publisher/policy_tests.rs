//! Publisher-side derivation under every accepted (c, a), and the synthetic
//! samples for the Python builders, produced through the real logger and
//! serializer. Pipes stand in for sockets; nothing binds, connects or listens.
//! Samples are written only when PA_FP_SAMPLES_DIR is set, create-only.
use super::*;
use crate::e2e_tile::{log::{Endpoint, LogRecord, OPTIONAL_BINDING_VERSION, LOG_SCHEMA},
    optional_policy::OptionalBinding, publisher_log::LogOutput,
    socket_receipt::{BufferOption, Getsockopt, OptionReader, SocketProbe}};
use moq_transport::session::{PublicationEvent, PublicationObserver, OPTIONAL_EXPIRY_AGES_US_ACCEPTED, OPTIONAL_GATE_BYTES_ACCEPTED};
use std::os::fd::{AsFd, BorrowedFd};

/// Synthetic phase: t0 = 4,000,000 µs; run frame 10 at 30 fps has the planned
/// reference r = t0 + 10 * 1,000,000 / 30 = 4,333,333 µs.
const T0: u64 = 4_000_000;
fn r_frame_10() -> u64 {
    let timing = PhaseFile { schema: "tile-probe-phase-v1".into(), batch_id: "synthetic".into(), run_id: "synthetic".into(),
        topology: "direct".into(), arm: "T".into(), frames: 1200, created_us: 0, warmup_start_us: T0 - 3_000_000, t0_us: T0 };
    reference(&timing, Phase::Run, 10, false)
}
fn key(track: &str) -> ObjectKey {
    ObjectKey { subscription: SubscriptionKey { track: track.parse().unwrap(), incarnation: 2, request: Some(16) }, phase: Phase::Run, frame: 10 }
}

#[test]
fn every_pair_derives_row_and_metadata_expiry_with_one_function() {
    let r = r_frame_10();
    assert_eq!(r, 4_333_333);
    for c in OPTIONAL_GATE_BYTES_ACCEPTED {
        for a in OPTIONAL_EXPIRY_AGES_US_ACCEPTED {
            let policy = OptionalBinding::from_cli(Some(c), Some(a)).unwrap().policy;
            for (track, expected) in [("haptic", None), ("ctl", None), ("base", Some(r + 75_000)), ("t0-v8", Some(r + a)),
                ("t15-v7", Some(r + a)), ("w-v7", Some(r + a)), ("w-v8", Some(r + a))] {
                let object = key(track);
                let row = object.subscription.track.class().absolute_expiry_us_with(r, policy).unwrap();
                let m = metadata(&object, r, policy);
                assert_eq!((row, m.expiry_us), (expected, expected), "c={c} a={a} {track}");
                m.validate_with(policy).unwrap();
                let tile = track.starts_with('t') || track.starts_with('w');
                assert_eq!(m.validate().is_ok(), !tile || a == 60_000, "c={c} a={a} {track}: a session bound elsewhere refuses it");
            }
            assert!(Class::Enhancement.absolute_expiry_us_with(u64::MAX - a + 1, policy).is_err(), "a={a}: checked r + a");
            assert_eq!(Class::Enhancement.absolute_expiry_us_with(u64::MAX - a, policy).unwrap(), Some(u64::MAX));
            assert_eq!(Class::Base.absolute_expiry_us_with(r, policy).unwrap(), Class::Base.absolute_expiry_us(r).unwrap());
        }
    }
}

/// Synthetic option values standing in for getsockopt.
struct Synthetic { receive: u64, send: u64 }
impl OptionReader for Synthetic {
    fn get(&self, _fd: BorrowedFd<'_>, option: BufferOption) -> std::io::Result<u64> {
        Ok(match option { BufferOption::Receive => self.receive, BufferOption::Send => self.send })
    }
}
#[derive(Clone, Default)]
struct Memory(Arc<Mutex<Vec<u8>>>);
impl std::io::Write for Memory {
    fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> { self.0.lock().unwrap().extend_from_slice(bytes); Ok(bytes.len()) }
    fn flush(&mut self) -> std::io::Result<()> { Ok(()) }
}
impl LogOutput for Memory { fn sync_all(&mut self) -> std::io::Result<()> { Ok(()) } }
const SESSION: &str = "synthetic-pa-fp-sample";
fn opening() -> Row {
    Row::Opening { source_commit: "0".repeat(40), catalogue_sha256: "1".repeat(64), pose_sha256: "2".repeat(64), t0_us: T0,
        arm: Arm::T, host_clock_id: "synthetic-host".into(), clock: "CLOCK_MONOTONIC".into(), max_request_id: MAX_REQUEST_ID,
        policies: EnginePolicies::clarification4() }
}
fn lines(memory: &Memory) -> Vec<String> {
    String::from_utf8(memory.0.lock().unwrap().clone()).unwrap().lines().map(|line| format!("{line}\n")).collect()
}
fn kind(line: &str) -> String {
    let value: serde_json::Value = serde_json::from_str(line).unwrap();
    value["row"]["kind"].as_str().unwrap().to_owned()
}
/// The publisher binary's emission order: binding row once validated, the
/// socket receipt after `quic::Endpoint::new`, both before `log.open`.
fn publisher_log(binding: OptionalBinding, reader: &dyn OptionReader, extra: impl FnOnce(&PublisherLog)) -> Vec<String> {
    let memory = Memory::default();
    let log = PublisherLog::with_output(Box::new(memory.clone()), SESSION).unwrap();
    log.emit(crate::now_us(), binding.row());
    let (_pipe_reader, pipe_writer) = std::io::pipe().unwrap();
    let (at, row) = SocketProbe::capture(pipe_writer.as_fd(), "[::]:40000".parse().unwrap())
        .read(Endpoint::Publisher, reader, &crate::now_us);
    log.emit(at, row);
    extra(&log);
    log.open(opening()).unwrap();
    assert!(log.close(T0 + 40_366_666, true).unwrap());
    lines(&memory)
}

#[test]
fn synthetic_samples_through_the_real_logger() {
    let r = r_frame_10();
    let synthetic = Synthetic { receive: 212_992, send: 212_992 };
    let mut samples: Vec<(&str, Vec<String>)> = Vec::new();
    for (name, gate, age) in [("publisher_head_options_omitted.synthetic.jsonl", None, None),
        ("publisher_head_explicit_defaults.synthetic.jsonl", Some(2_000_000), Some(60_000)),
        ("publisher_head_c500000_a15000.synthetic.jsonl", Some(500_000), Some(15_000))] {
        let binding = OptionalBinding::from_cli(gate, age).unwrap();
        let all = publisher_log(binding, &synthetic, |_| {});
        let head: Vec<String> = all[..3].to_vec();
        assert_eq!(head.iter().map(|l| kind(l)).collect::<Vec<_>>(), ["opening", "optional_policy_binding", "socket_receipt"]);
        let binding_row = LogRecord::from_json_line(&head[1]).unwrap();
        assert_eq!(binding_row.row, binding.row());
        samples.push((name, head));
    }
    // A failed read: the real getsockopt on a pipe (ENOTSOCK) stands in for a socket error.
    let all = publisher_log(OptionalBinding::from_cli(None, None).unwrap(), &Getsockopt, |_| {});
    samples.push(("publisher_head_socket_receipt_error.synthetic.jsonl", all[..3].to_vec()));
    // a = 15,000: one production row with expiry_us and one expiry row.
    let binding = OptionalBinding::from_cli(Some(500_000), Some(15_000)).unwrap();
    let object = key("t3-v8");
    let all = publisher_log(binding, &synthetic, |log| {
        let expiry_us = object.subscription.track.class().absolute_expiry_us_with(r, binding.policy).unwrap();
        log.emit(r + 412, Row::Production { object: object.clone(), reference_us: r, expiry_us,
            production: Production::Produced { bytes_including_header: 48_032 }, production_lock_order: 7 });
        log.record(&metadata(&object, r, binding.policy), PublicationEvent::Expiry { stage: PublicationStage::Waiting, released: 0 });
    });
    let rows: Vec<String> = all[..5].to_vec();
    assert_eq!(rows.iter().map(|l| kind(l)).collect::<Vec<_>>(), ["opening", "optional_policy_binding", "socket_receipt", "production", "expiry"]);
    let Row::Production { expiry_us, reference_us, .. } = LogRecord::from_json_line(&rows[3]).unwrap().row else { panic!() };
    assert_eq!((reference_us, expiry_us), (4_333_333, Some(4_348_333)), "r + a = 4,333,333 + 15,000");
    let Row::Expiry { expiry_us, .. } = LogRecord::from_json_line(&rows[4]).unwrap().row else { panic!() };
    assert_eq!(expiry_us, 4_348_333);
    samples.push(("publisher_rows_c500000_a15000_production_expiry.synthetic.jsonl", rows));
    // Receiver head through the real receiver logger (a file under TMPDIR).
    let path = std::env::temp_dir().join(format!("pa_fp_receiver_{}_{}.jsonl", std::process::id(), crate::now_us()));
    let log = PublisherLog::create_receiver(&path, SESSION).unwrap();
    let (_pipe_reader, pipe_writer) = std::io::pipe().unwrap();
    let (at, row) = SocketProbe::capture(pipe_writer.as_fd(), "127.0.0.1:4443".parse().unwrap())
        .read(Endpoint::Receiver, &synthetic, &crate::now_us);
    log.emit(at, row);
    log.open(opening()).unwrap();
    assert!(log.close(T0 + 40_366_666, true).unwrap());
    let all: Vec<String> = std::fs::read_to_string(&path).unwrap().lines().map(|l| format!("{l}\n")).collect();
    std::fs::remove_file(&path).unwrap();
    assert_eq!(all[..2].iter().map(|l| kind(l)).collect::<Vec<_>>(), ["opening", "socket_receipt"]);
    samples.push(("receiver_head.synthetic.jsonl", all[..2].to_vec()));

    for (name, lines) in &samples {
        for (seq, line) in lines.iter().enumerate() {
            let record = LogRecord::from_json_line(line).unwrap();
            assert_eq!((record.schema.as_str(), record.session.as_str(), record.seq), (LOG_SCHEMA, SESSION, seq as u64), "{name}");
            if let Row::OptionalPolicyBinding { binding_version, .. } = &record.row { assert_eq!(binding_version, OPTIONAL_BINDING_VERSION); }
        }
    }
    if let Some(dir) = std::env::var_os("PA_FP_SAMPLES_DIR") {
        for (name, lines) in samples {
            let mut file = std::fs::OpenOptions::new().write(true).create_new(true).open(std::path::Path::new(&dir).join(name)).unwrap();
            std::io::Write::write_all(&mut file, lines.concat().as_bytes()).unwrap();
        }
    }
}
