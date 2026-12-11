//! Characterization of the frozen publisher-side expiry derivation at 20540ee6
//! (optional tiles r + 60,000 µs, base r + 75,000 µs, haptic and control none)
//! and of the observer-to-row mapping. In memory only: no socket, no file.
//! The bodies are fixed; `frozen_fixture::derivations()` supplies the adapters.
use super::*;
use super::frozen_fixture::derivations;
use crate::e2e_tile::{log::{LogRecord, Stage}, publisher_log::LogOutput};
use moq_transport::session::{PublicationEvent, PublicationObserver};

/// Planned reference instant r: t0 = 4,000,000 µs, run frame 10 at 30 fps.
const R: u64 = 4_333_333;

fn key(track: &str) -> ObjectKey {
    ObjectKey { subscription: SubscriptionKey { track: track.parse().unwrap(), incarnation: 2, request: Some(16) },
        phase: Phase::Run, frame: 10 }
}
struct Memory(Arc<Mutex<Vec<u8>>>);
impl std::io::Write for Memory {
    fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> { self.0.lock().unwrap().extend_from_slice(bytes); Ok(bytes.len()) }
    fn flush(&mut self) -> std::io::Result<()> { Ok(()) }
}
impl LogOutput for Memory { fn sync_all(&mut self) -> std::io::Result<()> { Ok(()) } }
fn opening() -> Row {
    Row::Opening { source_commit: "a".repeat(40), catalogue_sha256: "b".repeat(64), pose_sha256: "c".repeat(64),
        t0_us: 4_000_000, arm: Arm::T, host_clock_id: "synthetic".into(), clock: "CLOCK_MONOTONIC".into(),
        max_request_id: MAX_REQUEST_ID, policies: EnginePolicies::clarification4() }
}

#[test]
fn row_and_metadata_expiry_per_class() {
    for (label, derive) in derivations() {
        for (track, expected) in [("haptic", None), ("ctl", None), ("base", Some(R + 75_000)),
            ("t0-v8", Some(R + 60_000)), ("t15-v7", Some(R + 60_000)), ("w-v7", Some(R + 60_000)), ("w-v8", Some(R + 60_000))] {
            let (row, m) = derive(&key(track), R).unwrap();
            assert_eq!(row, expected, "{label} {track}");
            assert_eq!(m.expiry_us, row, "{label} {track}: the row and the sent metadata agree");
            assert_eq!((m.reference_us, m.frame, m.warmup, m.track.as_str(), m.incarnation, m.request),
                (R, 10, false, track, 2, 16), "{label} {track}");
            m.validate().unwrap();
        }
        assert!(derive(&key("t0-v8"), u64::MAX - 59_999).is_err(), "{label}: checked r + a");
        assert_eq!(derive(&key("t0-v8"), u64::MAX - 60_000).unwrap().0, Some(u64::MAX), "{label}");
        assert!(derive(&key("base"), u64::MAX - 74_999).is_err(), "{label}");
        assert_eq!(derive(&key("base"), u64::MAX - 75_000).unwrap().0, Some(u64::MAX), "{label}");
        assert_eq!(derive(&key("haptic"), u64::MAX).unwrap().0, None, "{label}");
    }
}

#[test]
fn production_and_expiry_rows_carry_the_derived_instant() {
    for (label, derive) in derivations() {
        let buffer = Arc::new(Mutex::new(Vec::new()));
        let log = PublisherLog::with_output(Box::new(Memory(buffer.clone())), "synthetic-frozen").unwrap();
        let object = key("t3-v8");
        let (expiry, m) = derive(&object, R).unwrap();
        log.emit(R, Row::Production { object: object.clone(), reference_us: R, expiry_us: expiry,
            production: Production::Produced { bytes_including_header: 32 }, production_lock_order: 1 });
        log.record(&m, PublicationEvent::Expiry { stage: PublicationStage::Waiting, released: 0 });
        log.open(opening()).unwrap();
        assert!(log.close(R, true).unwrap(), "{label}");
        let text = String::from_utf8(buffer.lock().unwrap().clone()).unwrap();
        let rows: Vec<LogRecord> = text.lines().map(|line| LogRecord::from_json_line(line).unwrap()).collect();
        let kinds: Vec<String> = rows.iter()
            .map(|r| serde_json::to_value(&r.row).unwrap()["kind"].as_str().unwrap().to_owned()).collect();
        assert_eq!(kinds, ["opening", "production", "expiry", "closing"], "{label}");
        assert_eq!(rows.iter().map(|r| r.seq).collect::<Vec<_>>(), [0, 1, 2, 3], "{label}");
        let Row::Production { expiry_us, reference_us, .. } = &rows[1].row else { panic!("{label}: production") };
        assert_eq!((*reference_us, *expiry_us), (R, Some(R + 60_000)), "{label}");
        let Row::Expiry { expiry_us, stage, object: expired, .. } = &rows[2].row else { panic!("{label}: expiry") };
        assert_eq!((*expiry_us, *stage, expired), (R + 60_000, Stage::Waiting, &object), "{label}");
    }
}
