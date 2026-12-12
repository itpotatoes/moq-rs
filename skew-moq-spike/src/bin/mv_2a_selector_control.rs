//! EMULATION ONLY. Offline producer for the selector-mutation control (S6):
//! no packets and no delivery evidence. It takes the header of a real
//! decision log, installs one complete report, and runs four batches in
//! which every admission completes, through whatever driver selector the
//! linked crate has. `scripts/mv_2a/selector_mutation.sh` builds it once
//! with the crate's selector changed to GS and checks that the checker,
//! linked against that same changed crate, rejects the history.
//! Ported from the stage-2a review's `control.rs`.
use mv_chooser::{audit::{Header, Input, Journal}, Arm, Event, Lane, Snapshot, Terminal};
use std::{fs, io::{BufRead, Write}};

fn main() {
    let args: Vec<String> = std::env::args().collect();
    assert_eq!(args.len(), 3, "mv_2a_selector_control HEADER_DECISIONS.jsonl OUT_PREFIX");
    let raw = std::io::BufReader::new(fs::File::open(&args[1]).unwrap()).lines().next().unwrap().unwrap();
    let first: serde_json::Value = serde_json::from_str(&raw).unwrap();
    let mut h: Header = serde_json::from_value(first["payload"].clone()).unwrap();
    h.context.run = "selector_control_EMULATION_ONLY".into();
    assert_eq!(h.driver, Arm::PR, "the control expects a PR-driven header");
    let mut j = Journal::new(&h).unwrap();
    let mut events = vec![Event::Report(Snapshot { epoch: h.context.membership, seq: 1, sample_us: 0, complete_us: 0,
        lanes: [125u8, 150, 220].into_iter().enumerate()
            .map(|(slot, z)| Lane { slot: slot as u8, rate8: 16_000_000, z }).collect() })];
    for now_us in 0..4 {
        let (_, admitted) = j.batch(&Input { now_us, trigger: "EMULATION ONLY".into(), events }).unwrap();
        events = vec![];
        for a in admitted {
            let k = a.token;
            events.extend([Event::Open(k), Event::Start(k), Event::Prefix(k, a.bytes), Event::Finish(k, Terminal::Success)]);
        }
        if now_us == 2 {
            events.push(Event::Shutdown);
        }
    }
    let log = j.complete(None).unwrap().log;
    fs::File::create_new(format!("{}.log", args[2])).unwrap().write_all(&log).unwrap();
}
