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
    atomic::{AtomicBool, AtomicU64, Ordering::Relaxed},
    Arc,
};
use tokio::task::JoinSet;

// One slot per original opportunity. Record the real forward path, including
// QUIC backpressure, without allocating or doing I/O on a transport callback.
#[derive(Default)]
struct Writes {
    first: AtomicU64,
    last: AtomicU64,
    failed: AtomicBool,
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
            slot.failed.store(true, Relaxed);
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

pub async fn publish(common: Common) -> Result<()> {
    let namespace = common.validate()?;
    let plan = Plan::load(&common)?;
    let mut log = Log::new(&common, "pub.jsonl")?;
    let rows = plan.write_ledger(common.t0_us, common.create("ledger.jsonl")?)?;
    let slots = rows.iter().map(|row| ((row.kind, row.group), Writes::default()));
    let trace = Arc::new(Trace(slots.collect()));
    object_trace::install(trace.clone())
        .map_err(|_| anyhow::anyhow!("publisher observer already installed"))?;

    let (_endpoint, session, mut publisher, _) = common.connect(common.t0_us).await?;
    let mut network = JoinSet::new();
    network.spawn(session.run());
    let mut readers = BTreeMap::new();
    let mut writers = BTreeMap::new();
    for kind in TRACKS {
        let (writer, reader) = Track::new(namespace.clone(), kind.name()).produce();
        readers.insert(kind.name(), reader);
        writers.insert(kind, writer.subgroups()?);
    }
    let announcement = publisher.publish_namespace_open(namespace)?;
    tokio::select! {
        result = announcement.ok() => result.context("announce refused")?,
        _ = until(common.t0_us) => bail!("announcement missed release"),
        ended = network.join_next() => bail!("session ended during announce: {ended:?}"),
    }
    log.row(json!({"rec":"mv_announce_ok", "t_us":now_us()}))?;
    log.flush()?;

    let mut servers = JoinSet::new();
    let mut open = true;
    let mut failure = None;
    let mut enqueues = Vec::with_capacity(rows.len());
    let end_us = plan.end_us(common.t0_us, plan.drain_us)?;
    // Keep the namespace and all serving tasks live through the drain. Release
    // never waits for a particular viewer or for a downstream read.
    loop {
        let next = rows.get(enqueues.len());
        let target = next.map_or(end_us, |row| row.ref_us);
        tokio::select! {
            biased;
            _ = until(target) => {
                let Some(row) = next else { break };
                if enqueues.is_empty() {
                    log.row(json!({"rec":"mv_release", "t_us":now_us()}))?;
                    log.flush()?;
                }
                let stamp = now_us();
                let writer = writers.get_mut(&row.kind).expect("four planned tracks");
                let result = enqueue(writer, row, plan.seed);
                enqueues.push((stamp, result));
            }
            request = announcement.subscribed(), if open => {
                match request {
                    Ok(Some(sub)) => {
                        let name = sub.info.track_name.to_string_lossy();
                        if let Some(reader) = readers.remove(name.as_ref()) {
                            servers.spawn(sub.serve(reader));
                        } else {
                            let _ = sub.close(ServeError::NotFound);
                        }
                    }
                    ended => {
                        open = false;
                        failure = Some(format!("namespace ended: {:?}", ended.err()));
                    }
                }
            }
            Some(ended) = network.join_next(), if !network.is_empty() => {
                failure = Some(format!("session ended: {ended:?}"));
            }
            Some(result) = servers.join_next(), if !servers.is_empty() => {
                match result {
                    Ok(Ok(()) | Err(SessionError::Serve(ServeError::Done | ServeError::Cancel))) => (),
                    other => failure = Some(format!("upstream forwarding failed: {other:?}")),
                }
            }
        }
    }
    drop(writers);
    servers.shutdown().await;
    network.shutdown().await;

    let mut sent = 0;
    for (row, (enqueue_us, result)) in rows.iter().zip(enqueues) {
        let slot = &trace.0[&(row.kind, row.group)];
        let first = slot.first.load(Relaxed);
        let last = slot.last.load(Relaxed);
        let ok = result.is_ok() && first >= enqueue_us && last >= first && !slot.failed.load(Relaxed);
        sent += usize::from(ok);
        log.row(json!({
            "rec":"mv_pub", "kind":row.kind, "index":row.index, "enqueue_us":enqueue_us,
            "first_write_us":(first != 0).then_some(first), "last_write_us":(last != 0).then_some(last),
            "status":if ok { "sent" } else { "error" },
        }))?;
    }
    let errors = rows.len() - sent;
    log.row(json!({"rec":"mv_pub_done", "t_us":now_us(), "sent":sent, "errors":errors}))?;
    log.flush()?;
    if let Some(reason) = failure {
        bail!("{reason}")
    }
    ensure!(errors == 0, "{errors} failed or unconfirmed writes");
    Ok(())
}
