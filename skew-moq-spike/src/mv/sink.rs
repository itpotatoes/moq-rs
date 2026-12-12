//! Plain sink for stage 2a runs (R8): subscribes to the four tracks through
//! the default relay with an AbsoluteStart(0,0) filter and no declaration,
//! and logs per-object completion with the first step's capture code. The
//! retained-byte cap is the exact ledger size of each key, with the
//! largest planned size of the track as the hard maximum (no 50,000 B cap).
//! localhost, unshaped — wiring check, not a result.
use super::{
    plan::{hash, Kind, TRACKS},
    receive::{read_track_caps, Capture, Caps, Cutoff},
    until, Common, Log,
};
use crate::{now_us, pack_header, HAPTIC_TIER_FULL, HDR, TRACK_HAPTIC, TRACK_PC};
use anyhow::{bail, ensure, Context, Result};
use clap::Parser;
use moq_transport::{
    coding::{KeyValuePairs, Location, TrackName, TrackNamespace},
    message::{FilterType, SubscriptionFilter},
    serve::{ServeError, Track, TrackReader},
    session::{SubgroupAudit, Subscribe, Subscriber},
};
use serde::Deserialize;
use serde_json::{json, Value};
use std::{
    collections::{BTreeMap, BTreeSet},
    path::PathBuf,
    sync::{Arc, Mutex},
};
use tokio::{sync::mpsc, task::JoinSet};

#[derive(Parser, Debug)]
pub struct Sink {
    #[command(flatten)]
    common: Common,
    #[arg(long)]
    sink: u8,
    /// The publisher's ledger: one row per planned key with its exact size.
    #[arg(long)]
    ledger: PathBuf,
    /// Output file name inside the run directory (create-only).
    #[arg(long)]
    out: String,
    /// Read horizon relative to t0 (µs).
    #[arg(long)]
    horizon_rel_us: u64,
    /// SUBSCRIBE deadline relative to t0 (negative: before t0).
    #[arg(long, allow_negative_numbers = true)]
    subscribe_deadline_rel_us: i64,
}

#[derive(Deserialize)]
struct Row {
    kind: Kind,
    index: u32,
    group: u64,
    ref_us: u64,
    bytes: u32,
    payload_sha256: String,
    pts_us: u64,
    event_id: u32,
}

impl Row {
    fn header(&self) -> [u8; HDR] {
        let (track, tier) = match self.kind {
            Kind::Tick => (TRACK_HAPTIC, HAPTIC_TIER_FULL),
            Kind::Pc0 => (TRACK_PC, 0),
            Kind::Pc1 => (TRACK_PC, 1),
            Kind::Pc2 => (TRACK_PC, 2),
        };
        pack_header(track, tier, self.index, self.pts_us, self.event_id, self.ref_us, self.bytes - HDR as u32)
    }
}

#[derive(Default)]
struct Audit {
    groups: Mutex<BTreeSet<(Kind, u64)>>,
    faults: Mutex<Vec<Value>>,
}

impl SubgroupAudit for Audit {
    fn admit(&self, track: &TrackName, group: u64, subgroup: u64, object: u64, first: bool) -> bool {
        let kind = TRACKS.into_iter().find(|k| k.name().as_bytes() == track.as_ref());
        let reason = match kind {
            None => "unexpected track",
            Some(_) if !first => "second object",
            Some(k) if !self.groups.lock().unwrap().insert((k, group)) => "repeated group",
            Some(_) if object != 0 => "nonzero object",
            Some(_) if subgroup != 0 => "nonzero subgroup",
            _ => return true,
        };
        self.faults.lock().unwrap().push(json!({"rec":"s2a_rx_error", "track":track.to_string_lossy(),
            "group":group, "object":object, "reason":reason, "t_us":now_us()}));
        false
    }

    fn interrupted(&self, track: Option<&TrackName>, group: Option<u64>, reason: &str) {
        self.faults.lock().unwrap().push(json!({"rec":"s2a_rx_interrupt",
            "track":track.map(|t| t.to_string_lossy()), "group":group, "reason":reason, "t_us":now_us()}));
    }
}

fn params() -> Result<KeyValuePairs> {
    let mut params = KeyValuePairs::default();
    params.set_subscription_filter(&SubscriptionFilter {
        filter_type: FilterType::AbsoluteStart,
        start_location: Some(Location::new(0, 0)),
        end_group_id: None,
    })?;
    Ok(params)
}

async fn subscribe(subscriber: &mut Subscriber, namespace: &TrackNamespace, kind: Kind, deadline: u64)
    -> Result<(Subscribe, TrackReader)> {
    loop {
        let (writer, reader) = Track::new(namespace.clone(), kind.name()).produce();
        let result = tokio::select! {
            biased;
            _ = until(deadline) => bail!("{} SUBSCRIBE deadline passed", kind.name()),
            result = subscriber.subscribe_open_with_params(writer, params()?) => result,
        };
        match result {
            Ok(handle) => return Ok((handle, reader)),
            Err(error) if now_us() >= deadline => return Err(error.into()),
            Err(error) => {
                eprintln!("{} SUBSCRIBE failed: {error}", kind.name());
                until((now_us() + 20_000).min(deadline)).await;
            }
        }
    }
}

#[derive(Default, serde::Serialize)]
struct Totals {
    rx: usize,
    complete_ok: usize,
    partials: usize,
    invalid: usize,
    dups: usize,
    out_of_plan: usize,
    errors: usize,
    interrupts: usize,
    /// Tracks that ended before their first subgroup (S4); reconciled
    /// against the publisher's actual exposures (zero) after the run.
    empty_tracks: usize,
}

/// S4: a track that ends before its first subgroup is recorded as an empty
/// track (the publisher's exposures for it must be zero, checked after the
/// run). A track closed with an error, or ended after its first subgroup
/// with an error, stays a failure through the shared capture code.
async fn read_sink_track(kind: Kind, track: TrackReader, caps: Caps, cutoff: Cutoff,
                         output: mpsc::Sender<Capture>, horizon: u64) -> Result<Option<(Kind, u64)>> {
    let mode = tokio::select! {
        biased;
        _ = until(horizon) => return Ok(None),
        mode = track.mode() => mode,
    };
    match mode {
        Err(ServeError::Done) => return Ok(Some((kind, now_us()))),
        Err(error) => return Err(error.into()),
        Ok(_) => {}
    }
    read_track_caps(kind, track, caps, cutoff, output, None).await.map(|()| None)
}

pub async fn sink(args: Sink) -> Result<()> {
    let common = &args.common;
    let mut log = Log::new(common, &args.out)?;
    let mut totals = Totals::default();
    let mut ledger_sha256 = None;
    let horizon = common.t0_us + args.horizon_rel_us;
    let result: Result<()> = async {
        let namespace = common.validate()?;
        let raw = std::fs::read(&args.ledger).with_context(|| format!("read {}", args.ledger.display()))?;
        ledger_sha256 = Some(hash(&raw));
        let mut ledger = BTreeMap::new();
        for line in raw.split(|&b| b == b'\n').filter(|l| !l.is_empty()) {
            let row: Row = serde_json::from_slice(line)?;
            ensure!(row.bytes as usize >= HDR && row.group == u64::from(row.index), "invalid ledger row");
            ensure!(ledger.insert((row.kind, row.group), row).is_none(), "duplicate ledger key");
        }
        ensure!(ledger.len() == 720, "expected 720 planned keys, found {}", ledger.len());
        let caps: BTreeMap<Kind, Caps> = TRACKS.into_iter().map(|kind| {
            let sizes: BTreeMap<u64, usize> = ledger.iter().filter(|(k, _)| k.0 == kind)
                .map(|(k, r)| (k.1, r.bytes as usize)).collect();
            let hard = sizes.values().copied().max().unwrap_or(HDR);
            (kind, Caps::PerGroup(Arc::new(sizes), hard))
        }).collect();
        log.row(json!({"rec":"s2a_sink_start", "sink":args.sink, "t_us":now_us(), "ledger_sha256":ledger_sha256,
            "caps":"exact ledger size per key; hard maximum = largest planned size of the track",
            "hard_max":TRACKS.map(|k| caps[&k].of(u64::MAX))}))?;
        log.flush()?;
        let deadline = common.t0_us.checked_add_signed(args.subscribe_deadline_rel_us).context("deadline")?;
        let (_endpoint, session, _, mut subscriber) = common.connect(deadline, &mut log).await?;
        let audit = Arc::new(Audit::default());
        subscriber.audit_subgroups(audit.clone())?;
        let mut network = JoinSet::new();
        network.spawn(session.run());
        let (tx, mut rx) = mpsc::channel::<Capture>(ledger.len() + 64);
        let (cancel, cutoff) = Cutoff::new(horizon);
        let mut readers = JoinSet::new();
        let mut handles = Vec::new();
        let mut result: Result<()> = async {
            for kind in TRACKS {
                let (handle, reader) = tokio::select! {
                    end = network.join_next() => bail!("relay session ended before subscribe: {end:?}"),
                    accepted = subscribe(&mut subscriber, &namespace, kind, deadline) => accepted?,
                };
                log.row(json!({"rec":"s2a_sub_ok", "sink":args.sink, "track":kind,
                    "request_id":handle.info.id, "t_us":now_us()}))?;
                log.flush()?;
                handles.push(handle);
                readers.spawn(read_sink_track(kind, reader, caps[&kind].clone(), cutoff.clone(), tx.clone(), horizon));
            }
            loop {
                tokio::select! {
                    biased;
                    _ = until(horizon) => break Ok(()),
                    end = network.join_next() => break Err(anyhow::anyhow!("relay session ended: {end:?}")),
                    Some(task) = readers.join_next(), if !readers.is_empty() => {
                        if let Some((kind, at)) = task?? {
                            totals.empty_tracks += 1;
                            log.row(json!({"rec":"s2a_empty_track", "sink":args.sink, "track":kind, "t_us":at,
                                "meaning":"ended before its first subgroup; legitimate only if the publisher exposed nothing on this track",
                                "label":super::s2a::LABEL}))?;
                            log.flush()?;
                        }
                    }
                    Some(capture) = rx.recv() => record(&mut log, &mut totals, &ledger, args.sink, capture)?,
                }
            }
        }.await;
        cancel.send_replace(true);
        drop(tx);
        network.shutdown().await;
        drop(handles);
        while let Some(task) = readers.join_next().await {
            match task.map_err(anyhow::Error::from).and_then(|r| r) {
                Ok(Some((kind, at))) => {
                    totals.empty_tracks += 1;
                    result = result.and(log.row(json!({"rec":"s2a_empty_track", "sink":args.sink, "track":kind,
                        "t_us":at, "meaning":"ended before its first subgroup; legitimate only if the publisher exposed nothing on this track",
                        "label":super::s2a::LABEL})));
                }
                Ok(None) => {}
                Err(error) => result = result.and(Err(error)),
            }
        }
        while let Some(capture) = rx.recv().await {
            result = result.and(record(&mut log, &mut totals, &ledger, args.sink, capture));
        }
        for row in std::mem::take(&mut *audit.faults.lock().unwrap()) {
            if row["rec"] == "s2a_rx_interrupt" { totals.interrupts += 1 } else { totals.errors += 1 }
            result = result.and(log.row(row));
        }
        result
    }.await;
    let reason = result.as_ref().err().map(|e| format!("{e:#}"));
    log.row(json!({"rec":"s2a_sink_done", "sink":args.sink, "status":if result.is_ok() {"ok"} else {"error"},
        "reason":reason, "totals":totals, "ledger_sha256":ledger_sha256, "read_horizon_us":horizon,
        "configured_limits":log.configured_limits, "label":super::s2a::LABEL, "t_us":now_us()}))?;
    log.flush()?;
    result
}

fn record(log: &mut Log, totals: &mut Totals, ledger: &BTreeMap<(Kind, u64), Row>, sink: u8, capture: Capture)
    -> Result<()> {
    let Capture { receipt, terminal, final_us } = capture;
    #[cfg(test)]
    test_hooks::stall(receipt.kind, receipt.group);
    let key = (receipt.kind, receipt.group);
    let expected = ledger.get(&key);
    totals.rx += 1;
    let mut row = json!({"sink":sink, "kind":receipt.kind, "group":receipt.group, "subgroup":receipt.subgroup,
        "object":receipt.object, "bytes":receipt.bytes, "first_byte_us":receipt.first_byte_us,
        "last_byte_us":receipt.last_byte_us, "t_us":receipt.end_us, "label":super::s2a::LABEL});
    if expected.is_none() {
        totals.out_of_plan += 1;
    }
    if let Some(reason) = receipt.partial {
        totals.partials += 1;
        row["rec"] = json!("s2a_rx_partial");
        row["reason"] = json!(reason);
        row["planned_bytes"] = json!(expected.map(|r| r.bytes));
        #[cfg(test)]
        test_hooks::fail_row()?;
        return log.row(row);
    }
    let hdr_ok = expected.is_some_and(|r| receipt.object == 0 && receipt.subgroup == 0
        && receipt.bytes == r.bytes as usize && receipt.data.get(..HDR) == Some(r.header().as_slice()));
    let hash_ok = expected.is_some_and(|r| receipt.bytes == r.bytes as usize
        && receipt.data.get(HDR..).is_some_and(|body| hash(body) == r.payload_sha256));
    totals.invalid += usize::from(!(hdr_ok && hash_ok));
    totals.complete_ok += usize::from(hdr_ok && hash_ok);
    row["rec"] = json!("s2a_rx");
    row["completed_us"] = json!(receipt.end_us);
    row["terminal"] = json!(terminal);
    row["final_us"] = json!(final_us);
    row["hdr_ok"] = json!(hdr_ok);
    row["hash_ok"] = json!(hash_ok);
    row["ref_us"] = json!(expected.map(|r| r.ref_us));
    #[cfg(test)]
    test_hooks::fail_row()?;
    log.row(row)
}

/// Test-only instrumentation (sink_wire_tests): a synchronous recorder stall
/// on one key, an injected failure of the n-th receipt row write, and test
/// bounds. Compiled only under cfg(test).
#[cfg(test)]
pub(super) mod test_hooks {
    use super::Kind;
    use std::sync::{atomic::{AtomicU64, AtomicUsize, Ordering}, Mutex};
    /// (track name, group, milliseconds): stall once when recording this key.
    pub static STALL_ON: Mutex<Option<(&'static str, u64, u64)>> = Mutex::new(None);
    /// Fail the n-th receipt row write (1-based; 0 = never).
    pub static FAIL_RECEIPT_ROW: AtomicU64 = AtomicU64::new(0);
    pub static RECEIPT_ROWS: AtomicU64 = AtomicU64::new(0);
    /// Concurrent stream task bound (0 = the sink's own bound).
    pub static STREAM_TASK_BOUND: AtomicUsize = AtomicUsize::new(0);
    /// Fault row storage bound (0 = the sink's own bound).
    pub static FAULT_CAP: AtomicUsize = AtomicUsize::new(0);

    pub fn stall(kind: Kind, group: u64) {
        let hit = {
            let mut slot = STALL_ON.lock().unwrap();
            match *slot {
                Some((name, g, ms)) if name == kind.name() && g == group => { *slot = None; Some(ms) }
                _ => None,
            }
        };
        if let Some(ms) = hit {
            std::thread::sleep(std::time::Duration::from_millis(ms));
        }
    }

    pub fn fail_row() -> anyhow::Result<()> {
        let n = RECEIPT_ROWS.fetch_add(1, Ordering::SeqCst) + 1;
        if FAIL_RECEIPT_ROW.load(Ordering::SeqCst) == n {
            anyhow::bail!("injected row write failure (receipt row {n})");
        }
        Ok(())
    }
}

/// S4: a track that ends before its first subgroup is an empty track; a
/// track closed with an error before its first subgroup stays a failure.
#[tokio::test]
async fn an_empty_track_is_recorded_and_an_error_close_still_fails() {
    use moq_transport::coding::TrackNamespace;
    let horizon = now_us() + 2_000_000;
    let (tx, _rx) = mpsc::channel(4);
    let (_cancel, cutoff) = Cutoff::new(horizon);
    let (writer, reader) = Track::new(TrackNamespace::from_utf8_path("unit"), "pc2").produce();
    drop(writer);
    let got = read_sink_track(Kind::Pc2, reader, Caps::Uniform(64), cutoff.clone(), tx.clone(), horizon).await.unwrap();
    assert_eq!(got.map(|g| g.0), Some(Kind::Pc2));
    let (writer, reader) = Track::new(TrackNamespace::from_utf8_path("unit"), "pc1").produce();
    writer.close(ServeError::Internal("malformed".into())).unwrap();
    assert!(read_sink_track(Kind::Pc1, reader, Caps::Uniform(64), cutoff, tx, horizon).await.is_err());
}
