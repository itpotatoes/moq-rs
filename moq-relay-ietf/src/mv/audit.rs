// SPDX-License-Identifier: MIT OR Apache-2.0

use std::{
    fs::OpenOptions,
    io::{BufWriter, Write},
    path::Path,
    sync::mpsc::{self, SyncSender},
    thread::{self, JoinHandle},
};

use anyhow::Context;
use serde::Serialize;

use super::{policy::Decision, registry::RequestId};

const QUEUE_CAPACITY: usize = 8192;

pub(super) fn now_us() -> u64 {
    let mut ts = libc::timespec { tv_sec: 0, tv_nsec: 0 };
    // SAFETY: ts is writable for the duration of clock_gettime.
    let rc = unsafe { libc::clock_gettime(libc::CLOCK_MONOTONIC, &mut ts) };
    assert_eq!(rc, 0, "CLOCK_MONOTONIC unavailable");
    ts.tv_sec as u64 * 1_000_000 + ts.tv_nsec as u64 / 1_000
}

#[derive(Serialize)]
#[serde(tag = "rec", rename_all = "snake_case")]
pub(super) enum Event {
    MvDecl {
        session: u64,
        request_id: u64,
        viewer: Option<u8>,
        incarnation: Option<u32>,
        setting_ms: Option<i32>,
        hold_ms: Option<u32>,
        track: String,
        status: &'static str,
        reason: &'static str,
    },
    MvSessionLimits {
        session: u64,
        initial_max_streams_uni: Option<u32>,
        initial_max_streams_bidi: u32,
        initial_max_data: u64,
        initial_max_stream_data_uni: u64,
        initial_max_stream_data_bidi_local: u64,
        initial_max_stream_data_bidi_remote: u64,
        send_window: u64,
        peer_uni_source: &'static str,
        profile: &'static str,
        peer_limits_observed: bool,
    },
    MvOpenError {
        #[serde(flatten)]
        id: RequestId,
        group: u64,
        waited_us: u64,
        reason: &'static str,
    },
    MvSubBound {
        #[serde(flatten)]
        id: RequestId,
        first_group: u64,
        last_group: Option<u64>,
        cached_high: Option<u64>,
    },
    MvReady {
        viewers: usize,
        downstream_subs: usize,
        upstream_subs: usize,
    },
    MvReadyLost {
        expected_viewers: usize,
    },
    MvSourceOpen {
        source_id: u64,
        request_id: u64,
        track: &'static str,
    },
    MvSourceLost {
        source_id: u64,
        request_id: u64,
        track: &'static str,
        reason: &'static str,
    },
    MvSourceDuplicate {
        session: u64,
        request_id: u64,
        track: &'static str,
        group: u64,
        subgroup: u64,
        object: u64,
        bytes: usize,
    },
    MvDuplicate {
        #[serde(flatten)]
        id: RequestId,
        group: u64,
    },
    MvIdentityError {
        side: &'static str,
        session: u64,
        request_id: u64,
        track: &'static str,
        group: u64,
        subgroup: u64,
        object: u64,
        bytes: usize,
        reason: &'static str,
    },
    MvDecision {
        ordinal: u64,
        #[serde(flatten)]
        object: Decision,
        decision: &'static str,
        reason: &'static str,
    },
    MvHandoff {
        #[serde(flatten)]
        id: RequestId,
        frame: u64,
        group: u64,
        bytes: usize,
        bytes_written: usize,
        open_wait_us: Option<u64>,
        first_write_us: Option<u64>,
        final_us: u64,
        status: &'static str,
    },
    MvAuditOverflow {
        dropped: u64,
    },
    MvRelayDone {
        // Original MV counters remain available with their original meanings.
        forwarded: u64,
        handoffs: u64,
        handoff_errors: u64,
        #[serde(flatten)]
        totals: Totals,
    },
}

#[derive(Default, Clone, Copy, Serialize)]
pub(super) struct Totals {
    decisions: u64,
    decision_events: u64,
    forward_decisions: u64,
    skipped: u64,
    omitted: u64,
    errors: u64,
    rejected: u64,
    handoffs_ok: u64,
    handoffs_failed: u64,
    open_errors: u64,
    duplicates: u64,
    overflow: u64,
}

#[derive(Serialize)]
struct Row {
    t_us: u64,
    #[serde(flatten)]
    event: Event,
}

#[derive(Serialize)]
struct Line<'a> {
    run_id: &'a str,
    #[serde(flatten)]
    row: Row,
}

pub(super) struct Audit {
    tx: Option<SyncSender<Row>>,
    writer: Option<JoinHandle<anyhow::Result<()>>>,
    totals: Totals,
}

impl Audit {
    pub fn open(dir: &Path, run_id: &str) -> anyhow::Result<Self> {
        let file = OpenOptions::new().write(true).create_new(true)
            .open(dir.join("relay_audit.jsonl")).context("create MV audit")?;
        Self::start(BufWriter::new(file), run_id.to_owned(), QUEUE_CAPACITY)
    }

    pub(super) fn start(mut out: impl Write + Send + 'static, run_id: String, capacity: usize) -> anyhow::Result<Self> {
        let (tx, rx) = mpsc::sync_channel::<Row>(capacity);
        let writer = thread::Builder::new().name("mv-audit".into()).spawn(move || {
            for row in rx {
                serde_json::to_writer(&mut out, &Line { run_id: &run_id, row })?;
                out.write_all(b"\n")?;
                // The launcher tails readiness before release.
                out.flush()?;
            }
            out.flush()?;
            Ok(())
        })?;
        Ok(Self { tx: Some(tx), writer: Some(writer), totals: Totals::default() })
    }

    pub fn emit(&mut self, event: Event) -> u64 {
        match &event {
            Event::MvSessionLimits { initial_max_streams_uni: None, .. } => self.totals.errors += 1,
            Event::MvOpenError { id, .. } => {
                self.totals.open_errors += 1;
                // Each failed PC attempt is counted through its handoff.
                if id.track == "tick" { self.totals.errors += 1; }
            }
            Event::MvSourceDuplicate { .. } | Event::MvDuplicate { .. } => {
                self.totals.duplicates += 1;
                self.totals.errors += 1;
            }
            Event::MvIdentityError { .. } => self.totals.errors += 1,
            Event::MvDecl { status: "rejected", .. } => self.totals.rejected += 1,
            Event::MvHandoff { status: "ok", .. } => self.totals.handoffs_ok += 1,
            Event::MvHandoff { .. } => {
                self.totals.handoffs_failed += 1;
                self.totals.errors += 1;
            }
            _ => {}
        }
        let t_us = now_us();
        let row = Row { t_us, event };
        if self.tx.as_ref().expect("audit open").try_send(row).is_err() {
            self.totals.overflow += 1;
            self.totals.errors += 1;
        }
        t_us
    }

    pub fn decision(&mut self, object: Decision, decision: &'static str, reason: &'static str) -> u64 {
        self.totals.decision_events += 1;
        match decision {
            "forward" => self.totals.forward_decisions += 1,
            "skip_expired" => self.totals.skipped += 1,
            "omitted" => {
                self.totals.omitted += 1;
                self.totals.errors += 1;
            }
            "error" => self.totals.errors += 1,
            "defer" => {}
            _ => unreachable!(),
        }
        if decision != "defer" {
            self.totals.decisions += 1;
        }
        self.emit(Event::MvDecision {
            ordinal: self.totals.decision_events, object, decision, reason,
        })
    }

    // Only teardown may wait for queue space. Joining propagates write errors
    // even when the receiver has already gone away.
    pub fn finish(&mut self) -> anyhow::Result<()> {
        let tx = self.tx.take().context("MV audit already closed")?;
        let dropped = self.totals.overflow;
        if dropped > 0 {
            let _ = tx.send(Row { t_us: now_us(), event: Event::MvAuditOverflow { dropped } });
        }
        let sent = tx.send(Row {
            t_us: now_us(),
            event: Event::MvRelayDone {
                forwarded: self.totals.forward_decisions,
                handoffs: self.totals.handoffs_ok,
                handoff_errors: self.totals.handoffs_failed,
                totals: self.totals,
            },
        });
        drop(tx);
        self.writer.take().unwrap().join().map_err(|_| anyhow::anyhow!("MV writer panicked"))??;
        sent.map_err(|_| anyhow::anyhow!("MV footer not delivered"))?;
        anyhow::ensure!(dropped == 0, "MV audit queue lost {dropped} records");
        Ok(())
    }
}
