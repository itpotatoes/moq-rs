use super::{
    plan::{Kind, Opportunity, Plan, TRACKS},
    until, Common, Log,
};
use crate::now_us;
use anyhow::{bail, ensure, Context, Result};
use bytes::Bytes;
use moq_transport::{
    object_trace::{self, Boundary, Observer},
    serve::{ServeError, Subgroup, SubgroupObject, SubgroupsWriter, Track},
    session::SessionError,
};
use serde_json::json;
use std::collections::BTreeMap;
use std::sync::{
    atomic::{AtomicU64, Ordering::Relaxed},
    Arc,
};
use tokio::task::JoinSet;

// One slot per original opportunity. Record the real forward path, including
// QUIC backpressure, without allocating or doing I/O on a transport callback.
#[derive(Default)]
struct Writes {
    first: AtomicU64,
    last: AtomicU64,
    failed_us: AtomicU64,
}

struct Trace(BTreeMap<(Kind, u64), Writes>);

impl Observer for Trace {
    fn now_us(&self) -> u64 {
        now_us()
    }

    fn record(&self, boundary: Boundary, object: &Arc<SubgroupObject>, _: u64, stamp: u64) {
        let name = object.track.name.as_ref();
        let Some(kind) = TRACKS.into_iter().find(|k| k.name().as_bytes() == name) else {
            return;
        };
        let Some(slot) = self.0.get(&(kind, object.group_id)) else {
            return;
        };
        let failed = match boundary {
            Boundary::ForwardStart => slot.first.swap(stamp, Relaxed) != 0,
            Boundary::ForwardAccepted => slot.last.swap(stamp, Relaxed) != 0,
            Boundary::ForwardInterrupted | Boundary::ForwardTimeout => true,
            _ => false,
        };
        if failed {
            let _ = slot.failed_us.compare_exchange(0, stamp, Relaxed, Relaxed);
        }
    }
}

fn enqueue(writer: &mut SubgroupsWriter, row: &Opportunity, seed: u64) -> Result<(), ServeError> {
    let mut group = writer.create(Subgroup {
        group_id: row.group,
        subgroup_id: 0,
        priority: u8::from(row.kind != Kind::Tick),
    })?;
    let body = row.payload(seed);
    let mut object = group.create(row.bytes as usize, None)?;
    // Synthetic generation is the planned absolute sample time. The actual
    // enqueue and send observations remain independent publisher timestamps.
    object.write(Bytes::copy_from_slice(&row.header(row.ref_us)))?;
    if !body.is_empty() {
        object.write(Bytes::from(body))?;
    }
    Ok(())
}

struct Attempt {
    stamp: u64,
    result: Result<(), ServeError>,
}

async fn release(
    common: &Common,
    plan: &Plan,
    log: &mut Log,
    rows: &[Opportunity],
    trace: Arc<Trace>,
    enqueues: &mut Vec<Attempt>,
) -> Result<impl std::future::Future<Output = ()> + use<>> {
    // Read back the flushed create-only ledger. Bind the exact byte buffer
    // validated against the plan, before connecting or announcing.
    let raw = std::fs::read(common.run_dir.join("ledger.jsonl"))?;
    plan.read_ledger(common.t0_us, raw.as_slice())?;
    let ledger_sha256 = super::plan::hash(&raw);
    let namespace = common.validate()?;
    let end_us = plan.end_us(common.t0_us, plan.drain_us)?;
    ensure!(now_us() < common.t0_us, "relay setup deadline passed");
    object_trace::install(trace)
        .map_err(|_| anyhow::anyhow!("publisher observer already installed"))?;

    let (_endpoint, session, mut publisher, _) = common.connect(common.t0_us, log).await?;
    let mut network = JoinSet::new();
    let mut servers = JoinSet::new();
    let mut readers = BTreeMap::new();
    let mut writers = BTreeMap::new();
    for kind in TRACKS {
        let (writer, reader) = Track::new(namespace.clone(), kind.name()).produce();
        readers.insert(kind.name(), reader);
        writers.insert(kind, writer.subgroups()?);
    }
    let announcement = publisher.publish_namespace_open(namespace)?;
    network.spawn(session.run());
    let result = async {
        tokio::select! {
            result = announcement.ok() => result.context("announce refused")?,
            _ = until(common.t0_us) => bail!("announcement missed release"),
            ended = network.join_next() => bail!("session ended during announce: {ended:?}"),
        }
        let announced = now_us();
        log.row(json!({"rec":"mv_announce_ok", "t_us":announced}))?;
        log.flush()?;
        ensure!(announced < common.t0_us, "announcement missed release");

        // Keep the namespace and serving tasks live through drain. Catch up
        // only inside the release window, including after a stalled flush.
        loop {
            let next = rows.get(enqueues.len());
            let target = next.map_or(end_us, |row| row.ref_us);
            tokio::select! {
                biased;
                _ = until(target) => {
                    let Some(row) = next else { break };
                    if enqueues.is_empty() {
                        let release = now_us();
                        ensure!(release < end_us, "release deadline passed");
                        log.row(json!({"rec":"mv_release", "t_us":release, "ledger_sha256":ledger_sha256}))?;
                        log.flush()?;
                    }
                    let writer = writers.get_mut(&row.kind).expect("four planned tracks");
                    let stamp = now_us();
                    ensure!(stamp >= row.ref_us, "release before reference");
                    ensure!(stamp < end_us, "release deadline passed");
                    let result = enqueue(writer, row, plan.seed);
                    enqueues.push(Attempt { stamp, result });
                }
                request = announcement.subscribed() => {
                    match request {
                        Ok(Some(sub)) => {
                            let name = sub.info.track_name.to_string_lossy();
                            if let Some(reader) = readers.remove(name.as_ref()) {
                                servers.spawn(sub.serve(reader));
                            } else {
                                let _ = sub.close(ServeError::NotFound);
                            }
                        }
                        ended => bail!("namespace ended: {:?}", ended.err()),
                    }
                }
                Some(ended) = network.join_next() => bail!("session ended: {ended:?}"),
                Some(result) = servers.join_next(), if !servers.is_empty() => {
                    match result {
                        Ok(Ok(()) | Err(SessionError::Serve(ServeError::Done | ServeError::Cancel))) => (),
                        other => bail!("upstream forwarding failed: {other:?}"),
                    }
                }
            }
        }
        Ok(())
    }.await;
    // I3': keep the live source handles through the publisher footer.
    // The enqueue and drain windows have already ended. An error still
    // tears the session down before recording the failure.
    let shutdown = async move {
        drop(writers);
        servers.shutdown().await;
        network.shutdown().await;
        drop((announcement, publisher, _endpoint));
    };
    match result {
        Ok(()) => Ok(shutdown),
        Err(error) => {
            shutdown.await;
            Err(error)
        }
    }
}

fn outcome(
    row: &Opportunity, attempt: Option<&Attempt>, slot: &Writes, stopped: Option<&str>,
) -> (serde_json::Value, Option<(u64, String)>) {
    let enqueue_us = attempt.map(|a| a.stamp);
    let first = slot.first.load(Relaxed);
    let last = slot.last.load(Relaxed);
    let failed = slot.failed_us.load(Relaxed);
    let reason = match attempt {
        None => Some(stopped.unwrap_or("not attempted").to_owned()),
        Some(Attempt { result: Err(err), .. }) => Some(format!("enqueue: {err}")),
        Some(_) if failed != 0 => Some("interrupted, timed out or duplicate write".into()),
        Some(_) if first == 0 || last == 0 => Some("unconfirmed write".into()),
        Some(a) if first < a.stamp || last < first => Some("unordered write stamps".into()),
        Some(_) => None,
    };
    let entry = json!({
        "rec":"mv_pub", "kind":row.kind, "index":row.index, "enqueue_us":enqueue_us,
        "late_us":enqueue_us.map(|t| t - row.ref_us),
        "first_write_us":(first != 0).then_some(first), "last_write_us":(last != 0).then_some(last),
        "status":if reason.is_none() { "sent" } else { "error" }, "reason":reason,
    });
    let error = reason.map(|reason| {
        let observed = match attempt {
            Some(a) if a.result.is_err() => a.stamp,
            _ if failed != 0 => failed,
            _ => now_us(),
        };
        (observed, format!("{} {}: {reason}", row.kind.name(), row.index))
    });
    (entry, error)
}

pub async fn publish(common: Common) -> Result<()> {
    let mut log = Log::new(&common, "pub.jsonl")?;
    let mut rows = Vec::new();
    let mut attempts = Vec::new();
    let mut trace = Arc::new(Trace(BTreeMap::new()));
    let result: Result<_> = async {
        let plan = Plan::load(&common)?;
        rows = match common.create("ledger.jsonl").and_then(|out| plan.write_ledger(common.t0_us, out)) {
            Ok(rows) => rows,
            Err(error) => {
                // The plan still defines every opportunity. Do not open or
                // replace any existing ledger after a create/write failure.
                rows = plan.opportunities(common.t0_us).collect();
                return Err(error.context("create/write ledger"));
            }
        };
        attempts.reserve(rows.len());
        let slots = rows.iter().map(|row| ((row.kind, row.group), Writes::default()));
        trace = Arc::new(Trace(slots.collect()));
        release(&common, &plan, &mut log, &rows, trace.clone(), &mut attempts).await
    }.await;

    let (stopped, shutdown) = match result {
        Ok(shutdown) => (None, Some(shutdown)),
        Err(err) => (Some(format!("{err:#}")), None),
    };
    let mut first_error = stopped.clone().map(|msg| (now_us(), msg));
    // A failure with no unattempted key (e.g. an invalid plan or a late
    // session failure) still needs a diagnostic outside the footer.
    let mut writes = Ok(());
    if let Some((stamp, reason)) = &first_error {
        if rows.len() == attempts.len() {
            writes = log.row(json!({"rec":"mv_pub_error", "t_us":stamp, "reason":reason}));
        }
    }
    let mut sent = 0;
    for (n, row) in rows.iter().enumerate() {
        let empty = Writes::default();
        let slot = trace.0.get(&(row.kind, row.group)).unwrap_or(&empty);
        let (entry, error) = outcome(row, attempts.get(n), slot, stopped.as_deref());
        if let Some(error) = error {
            if first_error.as_ref().is_none_or(|first| error.0 < first.0) {
                first_error = Some(error);
            }
        } else {
            sent += 1;
        }
        writes = writes.and(log.row(entry));
    }
    if let Err(err) = writes.and(log.flush()) {
        first_error.get_or_insert_with(|| (now_us(), format!("publisher log: {err:#}")));
    }
    let first_error = first_error.map(|(_, msg)| msg);
    log.row(json!({
        "rec":"mv_pub_done", "t_us":now_us(), "sent":sent, "errors":rows.len()-sent,
        "configured_limits":log.configured_limits,
        "status":if first_error.is_none() { "ok" } else { "error" }, "first_error":first_error,
    }))?;
    log.flush()?;
    if let Some(shutdown) = shutdown {
        shutdown.await;
    }
    if let Some(reason) = first_error {
        bail!("{reason}")
    }
    Ok(())
}

#[test]
fn first_local_write_error_has_identity_reason_and_lateness() {
    use moq_transport::coding::TrackNamespace;
    let plan = super::tests::plan();
    let row = plan.opportunities(100).next().unwrap();
    let (writer, reader) = Track::new(TrackNamespace::from_utf8_path("unit"), "tick").produce();
    let mut writer = writer.subgroups().unwrap();
    drop(reader);
    let attempt = Attempt { stamp: 119, result: enqueue(&mut writer, &row, plan.seed) };
    assert_eq!(attempt.result, Err(ServeError::Cancel));
    let (entry, first) = outcome(&row, Some(&attempt), &Writes::default(), None);
    assert_eq!(entry["status"], "error");
    assert_eq!(entry["late_us"], 19);
    assert_eq!(entry["reason"], "enqueue: cancelled");
    assert_eq!(first, Some((119, "tick 0: enqueue: cancelled".into())));
}
