use super::{
    plan::{hash, Kind, Ledger, Opportunity, Plan, DEADLINE_US, TRACKS},
    receive::{read_track_live, Capture, Cutoff, Receipt},
    until, Common, Log,
};
use crate::{now_us, unpack_header, HDR};
use anyhow::{bail, ensure, Context, Result};
use clap::Parser;
use moq_transport::{
    coding::{KeyValuePairs, Location, TrackName, TrackNamespace},
    message::{FilterType, SubscriptionFilter},
    serve::{Track, TrackReader},
    session::{SubgroupAudit, Subscribe, Subscriber},
};
use serde_json::{json, Value};
use std::{collections::BTreeSet, sync::{Arc, Mutex}};
use tokio::{sync::mpsc, task::JoinSet};

const DECLARATION_KEY: u64 = 0xE2A3;
const RETRY_US: u64 = 20_000;
const SETUP_LEAD_US: u64 = 300_000;

#[derive(Parser, Debug)]
pub struct Viewer {
    #[command(flatten)]
    common: Common,
    #[arg(long)]
    viewer: u8,
    #[arg(long)]
    incarnation: u32,
    #[arg(long, allow_negative_numbers = true)]
    setting_ms: i32,
    #[arg(long)]
    hold_ms: u32,
    #[arg(long, allow_negative_numbers = true)]
    join_rel_us: Option<i64>,
    /// Advance only the request, never the reference-time ownership interval.
    #[arg(long, default_value_t = 300_000)]
    subscription_lead_us: u64,
    #[arg(long, allow_negative_numbers = true)]
    leave_rel_us: Option<i64>,
    #[arg(long)]
    drain_us: Option<u64>,
    /// Supervisor closes the empty stdin pipe when the publisher exits.
    #[arg(long)]
    hold_until_publisher_exit: bool,
}

impl Viewer {
    pub(super) fn declaration(&self) -> Result<[u8; 24]> {
        ensure!(self.viewer <= 7 && self.incarnation > 0, "invalid viewer or incarnation");
        ensure!((0..=250).contains(&self.setting_ms), "invalid setting");
        let mut value = [0; 24];
        value[..4].copy_from_slice(b"MVA1");
        value[4] = 1;
        value[5] = self.viewer;
        value[8..12].copy_from_slice(&self.incarnation.to_le_bytes());
        value[12..16].copy_from_slice(&self.setting_ms.to_le_bytes());
        value[16..20].copy_from_slice(&self.hold_ms.to_le_bytes());
        Ok(value)
    }

    pub(super) fn params(&self, kind: Kind) -> Result<KeyValuePairs> {
        let mut params = KeyValuePairs::default();
        params.set_bytesvalue(DECLARATION_KEY, self.declaration()?.to_vec());
        // The cache may retain the whole run. Request exactly the groups
        // whose references are in [join, leave), including an aligned join.
        let first_at = |us: i64| {
            (us.max(0) as u128 * u128::from(kind.rate())).div_ceil(1_000_000) as u64
        };
        let start = first_at(self.join_rel_us.unwrap_or(0));
        let end = self.leave_rel_us.map(first_at).and_then(|i| i.checked_sub(1));
        params.set_subscription_filter(&SubscriptionFilter {
            filter_type: if end.is_some() { FilterType::AbsoluteRange } else { FilterType::AbsoluteStart },
            start_location: Some(Location::new(start, 0)),
            end_group_id: end,
        })?;
        Ok(params)
    }

    fn setup_deadline(&self, stop_us: u64) -> u64 {
        // An explicitly scheduled late join is already beyond the initial
        // retry window. It gets one attempt, bounded by the read horizon.
        if self.join_rel_us.is_some_and(|us| us >= -(SETUP_LEAD_US as i64)) {
            stop_us
        } else {
            self.common.t0_us.saturating_sub(SETUP_LEAD_US).min(stop_us)
        }
    }

    async fn subscribe(
        &self,
        subscriber: &mut Subscriber,
        namespace: &TrackNamespace,
        kind: Kind,
        stop_us: u64,
    ) -> Result<(Subscribe, TrackReader)> {
        let params = self.params(kind)?;
        let cutoff = self.common.t0_us.saturating_sub(SETUP_LEAD_US).min(stop_us);
        let deadline = self.setup_deadline(stop_us);
        loop {
            let (writer, reader) = Track::new(namespace.clone(), kind.name()).produce();
            let result = tokio::select! {
                biased;
                _ = until(deadline) => bail!("{} SUBSCRIBE deadline passed", kind.name()),
                result = subscriber.subscribe_open_with_params(writer, params.clone()) => result,
            };
            match result {
                Ok(handle) => return Ok((handle, reader)),
                Err(error) if now_us() >= cutoff => return Err(error.into()),
                Err(error) => {
                    eprintln!("{} SUBSCRIBE failed: {error}", kind.name());
                    until((now_us() + RETRY_US).min(cutoff)).await;
                }
            }
        }
    }
}

pub(super) fn marker_target(reference: u64, arrival: u64, hold_ms: u32) -> Option<u64> {
    (arrival <= reference + DEADLINE_US).then(|| arrival.max(reference + 1000 * u64::from(hold_ms)))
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
        self.faults.lock().unwrap().push(json!({
            "rec":"mv_rx_error", "track":track.to_string_lossy(), "group":group,
            "object":object, "reason":reason, "t_us":now_us(),
        }));
        false
    }

    fn interrupted(&self, track: Option<&TrackName>, group: Option<u64>, reason: &str) {
        self.faults.lock().unwrap().push(json!({
            "rec":"mv_rx_interrupt", "track":track.map(|t| t.to_string_lossy()),
            "group":group, "reason":reason, "t_us":now_us(),
        }));
    }
}

#[derive(Default)]
struct Totals {
    errors: usize,
    interrupts: usize,
    rx: usize,
    partials: usize,
    dups: usize,
    invalid: usize,
    seen: BTreeSet<(Kind, u64)>,
}

struct Checks {
    header_ok: bool,
    hash_ok: bool,
    dup: bool,
}

impl Receipt {
    /// Unlike the original header_ok diagnostic, bind generation to the plan too.
    fn hdr_ok(&self, entry: &Opportunity) -> bool {
        self.object == 0 && self.subgroup == 0 && self.bytes == entry.bytes as usize
            && self.data.get(..HDR) == Some(entry.header(entry.ref_us).as_slice())
    }

    fn hash_ok(&self, entry: &Opportunity) -> bool {
        self.bytes == entry.bytes as usize
            && self.data.get(HDR..).is_some_and(|body| hash(body) == entry.payload_sha256)
    }
}

impl Totals {
    fn check_full(&mut self, receipt: &Receipt, expected: Option<&Opportunity>) -> Checks {
        let header = unpack_header(&receipt.data);
        let header_ok = expected.zip(header).is_some_and(|(entry, h)| {
            receipt.subgroup == 0
                && receipt.object == 0
                && receipt.bytes == entry.bytes as usize
                && receipt.data[..HDR] == entry.header(h.gen_ts_us)
        });
        let hash_ok = expected.is_some_and(|entry| receipt.hash_ok(entry));
        let dup = !self.seen.insert((receipt.kind, receipt.group));
        self.rx += 1;
        self.dups += usize::from(dup);
        self.invalid += usize::from(!hash_ok || !header_ok);
        Checks { header_ok, hash_ok, dup }
    }
}

/// Only tick readers can arm timers. They do so before waiting for object
/// termination, the recorder or any other track. The session audit has
/// already excluded repeated identities before publishing the object.
pub(super) struct TickPath {
    ledger: Ledger,
    hold_ms: u32,
    owned: std::ops::Range<u64>,
    markers: Mutex<JoinSet<Value>>,
}

impl TickPath {
    pub(super) fn arm(&self, tick: &Receipt) {
        let group = tick.group;
        let Some(entry) = self.ledger.get(&(Kind::Tick, group)) else { return };
        let arrival = tick.end_us;
        let Some(target) = marker_target(entry.ref_us, arrival, self.hold_ms) else { return };
        if !self.owned.contains(&entry.ref_us) || !tick.hdr_ok(entry) || !tick.hash_ok(entry) {
            return;
        }
        let mut markers = self.markers.lock().unwrap();
        let armed = now_us();
        markers.spawn(async move {
            until(target).await;
            let wake = now_us();
            json!({
                "rec":"mv_marker", "tick":group, "arrival_us":arrival,
                "target_us":target, "armed_us":armed, "wake_us":wake,
            })
        });
    }
}

struct Recorder<'a> {
    args: &'a Viewer,
    log: &'a mut Log,
    ticks: Arc<TickPath>,
    stop_us: u64,
    totals: &'a mut Totals,
    audit: Arc<Audit>,
}

impl Recorder<'_> {
    fn row(&mut self, mut row: Value) -> Result<()> {
        row["viewer"] = json!(self.args.viewer);
        row["incarnation"] = json!(self.args.incarnation);
        self.log.row(row)
    }

    fn record(&mut self, capture: Capture) -> Result<()> {
        let Capture { receipt, terminal, final_us } = capture;
        let kind = receipt.kind;
        let group = receipt.group;
        let mut row = json!({
            "kind":kind, "track":kind, "group":group, "subgroup":receipt.subgroup,
            "index":group, "object":receipt.object, "bytes":receipt.bytes,
            "first_byte_us":receipt.first_byte_us, "last_byte_us":receipt.last_byte_us,
        });
        if let Some(reason) = receipt.partial {
            self.totals.partials += 1;
            row["rec"] = json!("mv_rx_partial");
            row["t_us"] = json!(receipt.end_us);
            row["reason"] = json!(reason);
            return self.row(row);
        }
        let arrival = receipt.end_us;
        let expected = self.ticks.ledger.get(&(kind, group));
        let checks = self.totals.check_full(&receipt, expected);
        let hdr_ok = expected.is_some_and(|entry| receipt.hdr_ok(entry));
        // Count a generation-only fault once alongside the legacy diagnostics.
        self.totals.invalid += usize::from(checks.hash_ok && checks.header_ok && !hdr_ok);
        row["rec"] = json!("mv_rx");
        row["completed_us"] = json!(arrival);
        row["terminal"] = json!(terminal);
        row["final_us"] = json!(final_us);
        row["hash_ok"] = json!(checks.hash_ok);
        row["header_ok"] = json!(checks.header_ok);
        row["hdr_ok"] = json!(hdr_ok);
        row["dup"] = json!(checks.dup);
        self.row(row)
    }

    async fn receive(&mut self, plan: &Plan, namespace: TrackNamespace, subscribe_us: u64) -> Result<()> {
        let args = self.args;
        let stop_us = self.stop_us;
        let setup_end = args.setup_deadline(stop_us);
        let (_endpoint, session, _, mut subscriber) = args.common.connect(setup_end, self.log).await?;
        subscriber.audit_subgroups(self.audit.clone())?;
        let mut network = JoinSet::new();
        network.spawn(session.run());
        let (tx, mut rx) = mpsc::channel(self.ticks.ledger.len() + TRACKS.len());
        let mut readers = JoinSet::new();
        let mut handles = Vec::new();
        let (cancel, cutoff) = Cutoff::new(stop_us);
        // Keep the next request pinned while processing earlier receipts.
        // All exits after spawning a task fall through the same cleanup.
        let mut result: Result<()> = async {
            tokio::select! {
                _ = until(subscribe_us) => (),
                end = network.join_next() => bail!("relay session ended before join: {end:?}"),
            }
            for stage in TRACKS.map(Some).into_iter().chain([None]) {
                let next = async {
                    match stage {
                        Some(kind) => args.subscribe(&mut subscriber, &namespace, kind, stop_us)
                            .await.with_context(|| format!("{} SUBSCRIBE", kind.name())),
                        None => std::future::pending().await,
                    }
                };
                tokio::pin!(next);
                let (handle, reader) = loop {
                    tokio::select! {
                        biased;
                        _ = until(stop_us) => {
                            ensure!(stage.is_none(), "incomplete SUBSCRIBE at read horizon");
                            return Ok(());
                        }
                        end = network.join_next() => bail!("relay session ended early: {end:?}"),
                        Some(task) = readers.join_next(), if !readers.is_empty() => task??,
                        accepted = &mut next => break accepted?,
                        Some(receipt) = rx.recv() => self.record(receipt)?,
                    }
                };
                let kind = stage.expect("only a subscription can complete");
                let stamp = now_us();
                let request_id = handle.info.id;
                handles.push(handle);
                let ticks = (kind == Kind::Tick).then(|| self.ticks.clone());
                readers.spawn(read_track_live(
                    kind, reader, plan.bytes[&kind] as usize, cutoff.clone(), tx.clone(), ticks,
                ));
                self.row(json!({"rec":"mv_sub_ok", "track":kind, "request_id":request_id, "t_us":stamp}))?;
                self.log.flush()?;
            }
            Ok(())
        }.await;
        cancel.send_replace(true);
        drop(tx);
        // I3': the read cutoff is final. Retain only session lifetime
        // through publisher closure, never the early leaver's subscription.
        if result.is_ok() && args.hold_until_publisher_exit && args.leave_rel_us.is_none() {
            let released = tokio::task::spawn_blocking(|| -> Result<()> {
                use std::io::Read;
                let mut byte = [0u8; 1];
                ensure!(std::io::stdin().read(&mut byte)? == 0, "expected publisher exit EOF");
                Ok(())
            }).await;
            result = released.map_err(anyhow::Error::from).and_then(|r| r);
        }
        network.shutdown().await;
        drop(handles);
        while let Some(task) = readers.join_next().await {
            result = result.and(task.map_err(anyhow::Error::from).and_then(|r| r));
        }
        while let Some(receipt) = rx.recv().await {
            result = result.and(self.record(receipt));
        }
        result
    }

    async fn finish(&mut self, mut result: Result<()>) -> Result<()> {
        // Membership has ended. Ticks captured just before an early leave can
        // have outstanding targets. Preserve their actual wake timestamps.
        let mut markers = std::mem::take(&mut *self.ticks.markers.lock().unwrap());
        while let Some(marker) = markers.join_next().await {
            result = result.and(marker.map_err(anyhow::Error::from).and_then(|r| self.row(r)));
        }
        let faults = std::mem::take(&mut *self.audit.faults.lock().unwrap());
        for row in faults {
            if row["rec"] == "mv_rx_interrupt" {
                self.totals.interrupts += 1;
            } else {
                self.totals.errors += 1;
                self.totals.dups += usize::from(row["reason"] == "repeated group");
            }
            result = result.and(self.row(row));
        }
        let t = &self.totals;
        if result.is_ok() && t.errors + t.interrupts + t.dups + t.partials + t.invalid != 0 {
            bail!("identity errors={}, interrupts={}, duplicates={}, partials={}, invalid={}",
                t.errors, t.interrupts, t.dups, t.partials, t.invalid);
        }
        result
    }
}

pub async fn view(args: Viewer) -> Result<()> {
    let common = &args.common;
    let name = if args.incarnation == 1 {
        format!("viewer_{}.jsonl", args.viewer)
    } else {
        format!("viewer_{}_inc{}.jsonl", args.viewer, args.incarnation)
    };
    let mut log = Log::new(common, &name)?;
    let mut totals = Totals::default();
    let mut horizon = None;
    let mut ledger_sha256 = None;
    let result: Result<()> = async {
        let namespace = common.validate()?;
        args.declaration()?;
        let plan = Plan::load(common)?;
        let relative = |us| common.t0_us.checked_add_signed(us).context("relative time overflow");
        let stop_us = args.leave_rel_us.map(relative).transpose()?
            .unwrap_or(plan.end_us(common.t0_us, args.drain_us.unwrap_or(plan.drain_us))?);
        horizon = Some(stop_us);
        let raw = std::fs::read(common.run_dir.join("ledger.jsonl")).context("read ledger")?;
        ledger_sha256 = Some(hash(&raw));
        let ledger = plan.read_ledger(common.t0_us, raw.as_slice())?;
        let join_us = args.join_rel_us.map(relative).transpose()?.unwrap_or_else(now_us);
        ensure!(join_us < stop_us, "empty subscription interval");
        plan.end_us(common.t0_us, 1000 * u64::from(args.hold_ms))?;
        let mut recorder = Recorder {
            args: &args,
            log: &mut log,
            ticks: Arc::new(TickPath {
                ledger,
                hold_ms: args.hold_ms,
                owned: args.join_rel_us.map_or(common.t0_us, |_| join_us)..stop_us,
                markers: Mutex::new(JoinSet::new()),
            }),
            stop_us,
            totals: &mut totals,
            audit: Arc::default(),
        };
        let subscribe_us = match args.join_rel_us {
            Some(offset) if offset > 0 => join_us.checked_sub(args.subscription_lead_us)
                .context("subscription lead exceeds monotonic epoch")?,
            Some(0) => now_us(),
            _ => join_us,
        };
        let result = recorder.receive(&plan, namespace, subscribe_us).await;
        recorder.finish(result).await
    }.await;
    let result = result.and(log.flush());
    let reason = result.as_ref().err().map(|e| format!("{e:#}"));
    log.row(json!({
        "rec":"mv_viewer_done", "viewer":args.viewer, "incarnation":args.incarnation,
        "configured_limits":log.configured_limits,
        "status":if result.is_ok() { "ok" } else { "error" }, "reason":reason,
        "rx":totals.rx, "partials":totals.partials, "dups":totals.dups, "errors":totals.errors,
        "interrupts":totals.interrupts, "invalid":totals.invalid,
        "read_horizon_us":horizon, "ledger_sha256":ledger_sha256, "t_us":now_us(),
    }))?;
    log.flush()?;
    result
}

#[test]
fn duplicate_and_corruption_checks_are_independent() {
    let plan = super::tests::plan();
    let row = plan.opportunities(100).next().unwrap();
    let mut data = row.header(101).to_vec();
    data.extend_from_slice(&row.payload(plan.seed));
    let mut receipt = Receipt {
        kind: row.kind,
        group: row.group,
        subgroup: 0,
        object: 0,
        first_byte_us: Some(102),
        last_byte_us: Some(103),
        bytes: data.len(),
        data,
        end_us: 104,
        partial: None,
    };
    let mut totals = Totals::default();
    let first = totals.check_full(&receipt, Some(&row));
    assert!(first.header_ok && first.hash_ok && !first.dup);
    assert!(totals.check_full(&receipt, Some(&row)).dup);
    receipt.data[2] ^= 1;
    let bad_header = totals.check_full(&receipt, Some(&row));
    assert!(!bad_header.header_ok && bad_header.hash_ok);
    receipt.data[2] ^= 1;
    receipt.data[HDR] ^= 1;
    let bad_body = totals.check_full(&receipt, Some(&row));
    assert!(bad_body.header_ok && !bad_body.hash_ok);
    assert_eq!((totals.rx, totals.dups, totals.invalid), (4, 3, 2));
}
