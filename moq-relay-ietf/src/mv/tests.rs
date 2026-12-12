// SPDX-License-Identifier: MIT OR Apache-2.0

use std::{io::Write, sync::mpsc};

use moq_transport::coding::{KeyValuePair, KeyValuePairs};
use serde_json::Value;

use super::{
    audit::Event,
    policy::Decision,
    registry::{Declaration, RequestId},
    *,
};

const EPOCH: u64 = 1_000_000_000_000;
const GOLDEN: &str = "4d5641310102000001000000dc0000008f00000000000000";

fn params(value: Vec<u8>) -> KeyValuePairs {
    KeyValuePairs(vec![KeyValuePair::new_bytes(0xE2A3, value)])
}

#[test]
fn declaration_golden_and_validation() {
    let bytes = hex::decode(GOLDEN).unwrap();
    assert_eq!(bytes.len(), 24);
    let mut good = params(bytes.clone());
    assert_eq!(Declaration::decode(&good).unwrap(), Declaration {
        viewer: 2, incarnation: 1, setting_ms: 220, hold_ms: 143,
    });
    good.0.push(good.0[0].clone());
    assert!(Declaration::decode(&good).is_err());
    assert!(Declaration::decode(&KeyValuePairs::new()).is_err());
    for length in [0, 23, 25] {
        let mut malformed = bytes.clone();
        malformed.resize(length, 0);
        assert!(Declaration::decode(&params(malformed)).is_err());
    }
    for (at, value) in [(0, 0), (4, 2), (5, 8), (6, 1), (8, 0), (12, 251), (15, 255), (23, 1)] {
        let mut malformed = bytes.clone();
        malformed[at] = value;
        assert!(Declaration::decode(&params(malformed)).is_err());
    }
    for setting in [0_i32, 250] {
        let mut endpoint = bytes.clone();
        endpoint[12..16].copy_from_slice(&setting.to_le_bytes());
        endpoint[16..20].copy_from_slice(&u32::MAX.to_le_bytes());
        assert_eq!(Declaration::decode(&params(endpoint)).unwrap().setting_ms, setting);
    }
}

#[test]
fn golden_clocks_and_marker_vector() {
    for i in 0..120 {
        assert_eq!(reference(EPOCH, i, 30), reference(EPOCH, 3*i, 90));
    }
    let tick = reference(EPOCH, 120, 90);
    assert_eq!(tick, 1_000_001_333_333);
    assert_eq!(reference(EPOCH, 119, 30), 1_000_003_966_666);
    assert_eq!(reference(EPOCH, 359, 90), 1_000_003_988_888);
    // Endpoint-only marker vector. The relay never schedules playout.
    let marker = |arrival: u64| (arrival <= tick + LIFETIME_US).then(|| arrival.max(tick + 73_000));
    assert_eq!(marker(1_000_001_337_333), Some(1_000_001_406_333));
    assert_eq!(marker(1_000_001_583_334), None);
}

#[test]
fn golden_pf_limits_equality_and_strict_expiry() {
    let r = reference(EPOCH, 40, 30);
    assert_eq!(r, 1_000_001_333_333);
    let mut object = Decision {
        id: RequestId { session: 1, request_id: 2, viewer: 0, incarnation: 1, track: "pc1" },
        frame: 40, group: 40, ref_us: r, cutoff_ms: 125, pred_us: Some(r + 140_000),
    };
    let d = object.deadline();
    assert_eq!(d, 1_000_001_583_333);
    assert_eq!(object.pred_us, Some(1_000_001_473_333));
    for (cutoff, limit, forward) in [
        (125, 1_000_001_458_333, false),
        (150, 1_000_001_483_333, true),
        (220, 1_000_001_553_333, true),
    ] {
        let test = Decision { cutoff_ms: cutoff, ..object };
        assert_eq!(test.limit(), limit);
        assert_eq!(test.forward(), forward);
    }
    let mut state = State {
        registry: Registry::default(),
        pending: Pending::default(),
        audit: Audit::start(std::io::sink(), "expiry".into(), 4).unwrap(),
    };
    state.pending.entry((1, "pc1")).or_default().insert(d, object);
    assert_eq!(state.expire(d, false), Some(d));
    assert_eq!(state.expire(d + 1, false), None);
    assert!(state.pending.is_empty());
    state.audit.finish().unwrap();
    object.pred_us = Some(r + 125_000);
    assert!(object.forward());
}

// Deliberately stall the sink. A synchronous send on the forwarding path
// would fail this test even if the usual filesystem is fast.
struct SlowSink {
    entered: Option<mpsc::Sender<()>>,
    resume: mpsc::Receiver<()>,
    bytes: Arc<Mutex<Vec<u8>>>,
}

impl Write for SlowSink {
    fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
        if let Some(entered) = self.entered.take() {
            entered.send(()).unwrap();
            self.resume.recv_timeout(std::time::Duration::from_secs(3)).unwrap();
        }
        self.bytes.lock().unwrap().extend_from_slice(bytes);
        Ok(bytes.len())
    }
    fn flush(&mut self) -> std::io::Result<()> { Ok(()) }
}

#[test]
fn stalled_writer_overflow_is_counted_and_flushed() {
    let (entered, stalled) = mpsc::channel();
    let (release, resume) = mpsc::channel();
    let bytes = Arc::new(Mutex::new(Vec::new()));
    let sink = SlowSink { entered: Some(entered), resume, bytes: bytes.clone() };
    let mut audit = Audit::start(sink, "overflow".into(), 1).unwrap();
    let row = || Event::MvReady { viewers: 3, downstream_subs: 12, upstream_subs: 4 };
    audit.emit(row());
    stalled.recv_timeout(std::time::Duration::from_secs(3)).unwrap();
    audit.emit(row());
    audit.emit(row());
    audit.emit(row());
    release.send(()).unwrap();
    assert!(audit.finish().is_err());
    let rows = String::from_utf8(bytes.lock().unwrap().clone()).unwrap();
    let rows: Vec<Value> = rows.lines().map(|s| serde_json::from_str(s).unwrap()).collect();
    assert_eq!(rows.len(), 4);
    assert_eq!(rows[2]["rec"], "mv_audit_overflow");
    assert_eq!(rows[2]["dropped"], 2);
    assert_eq!(rows[3]["rec"], "mv_relay_done");
    assert_eq!(rows[3]["overflow"], 2);
}
