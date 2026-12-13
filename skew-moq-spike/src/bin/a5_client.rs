//! Loopback-only size-table client using the ordinary MoQT SUBSCRIBE path.
use anyhow::{bail, ensure, Context, Result};
use bytes::Bytes;
use clap::Parser;
use moq_native_ietf::{quic::{self, clock_monotonic_us as now}, tls};
use moq_transport::{
    coding::TrackNamespace,
    serve::{ServeError, TrackReader, TrackReaderMode, Tracks},
    session::{diagnostic::{Journal, Link, Policy, Ports}, Publisher, Session, Subscriber},
};
use serde::Deserialize;
use serde_json::json;
use skew_moq::{pack_header, timestamp_us, unpack_header, HDR};
use std::{
    collections::{BTreeMap, BTreeSet},
    fs::File, path::{Path, PathBuf}, time::Duration,
};
use tokio::{task::JoinSet, time::sleep};

#[derive(Parser)]
struct Args {
    plan: PathBuf,
    /// shared is the publisher. Each other role is a distinct client.
    #[arg(value_parser = ["shared", "v0", "v1", "v2"])]
    role: String,
}

#[derive(Deserialize)]
struct Plan {
    run: String,
    seed: u8,
    t0_us: u64,
    controls: bool,
    policies: BTreeMap<String, Policy>,
    ports: Ports,
    /// The relay sees the forwarding socket as v0. The real client binds separately.
    slow_bind_port: Option<u16>,
    /// Extend only the loopback fixture and its drain windows. Leave the journal unchanged.
    extra_seconds: Option<u64>,
    objects: Vec<Opportunity>,
}

impl Plan {
    fn media_end(&self) -> u64 {
        self.t0_us + (1 + self.extra_seconds.unwrap_or(0)) * 1_000_000
    }
}

#[derive(Deserialize)]
struct Opportunity {
    track: String,
    seq: u32,
    tier: u16,
    size: u32,
    pts_us: u64,
    event: u32,
}

fn fill(seed: u8, id: u8, tier: u16, seq: u32) -> u8 {
    seed ^ (seq as u8) ^ (tier as u8).wrapping_mul(31) ^ (id << 7)
}

fn packet(row: &Opportunity, seed: u8, gen: u64) -> Result<Bytes> {
    let tick = row.track == "tick";
    let id = u8::from(tick);
    let event = if tick {
        if row.seq % 3 == 0 { row.seq / 3 + 1 } else { 0 }
    } else { row.seq + 1 };
    let pts = timestamp_us(row.seq.into(), if tick { 90 } else { 30 });
    ensure!(row.event == event && row.pts_us == pts, "invalid anchor");
    ensure!((1..=262144).contains(&row.size), "invalid fixture length");
    let mut bytes = Vec::with_capacity(HDR + row.size as usize);
    bytes.extend_from_slice(&pack_header(id, row.tier, row.seq, pts, event, gen, row.size));
    bytes.resize(HDR + row.size as usize, fill(seed, id, row.tier, row.seq));
    Ok(bytes.into())
}

async fn until(target: u64) {
    loop {
        let remaining = target.saturating_sub(now());
        if remaining == 0 { return; }
        sleep(Duration::from_micros(remaining)).await;
    }
}

fn ready(dir: &Path, role: &str, plan: &Plan, link: &Link) -> Result<()> {
    ensure!(now() < plan.t0_us, "missed readiness deadline");
    link.record(json!({"kind":"ready"}));
    File::create_new(dir.join(format!("{role}.ready")))?;
    Ok(())
}

async fn publish(plan: &Plan, dir: &Path, mut publisher: Publisher, link: &Link) -> Result<()> {
    let ns = TrackNamespace::from_utf8_path(&plan.run);
    let (mut tracks, _request, mut reader) = Tracks::new(ns.clone()).produce();
    let mut writers = BTreeMap::new();
    for name in &plan.policies["shared"].tracks {
        let writer = tracks.create(name).context("track creation")?.subgroups()?;
        ensure!(writers.insert(name.clone(), writer).is_none(), "duplicate track");
    }
    let announcement = publisher.publish_namespace_open(ns.clone())?;
    announcement.ok().await?;
    File::create_new(dir.join("announced.ready"))?;
    let mut served = BTreeSet::new();
    let mut tasks = JoinSet::new();
    while served.len() < writers.len() {
        let mut request = announcement.subscribed().await?.context("early unannounce")?;
        ensure!(served.insert(request.track_name.to_string_lossy().into_owned()), "duplicate request");
        let track = reader.get_track_reader(&ns, &request.track_name).context("unknown track")?;
        request.accept(&track).await?;
        tasks.spawn(request.serve_accepted(track));
    }
    ready(dir, "shared", plan, link)?;
    let mut ticks = writers.get_mut("tick").context("missing tick")?.append(0)?;
    for row in &plan.objects {
        until(plan.t0_us + row.pts_us).await;
        let gen = now();
        let payload = packet(row, plan.seed, gen)?;
        if row.track == "tick" {
            link.write(&mut ticks, payload)?;
        } else {
            // A6 base is the leading half of an occupied tile. A5's coarse
            // whole-scene pc.base does not participate. Skip absent tile IDs.
            let mut group = writers.get_mut(&row.track).context("unknown track")?.create(
                moq_transport::serve::Subgroup { group_id: row.seq.into(), subgroup_id: 0, priority: 1 })?;
            ensure!(group.group_id == u64::from(row.seq), "non-sequential picture");
            link.write(&mut group, payload)?;
        }
        link.record(json!({"kind":"generated", "track":row.track, "seq":row.seq, "gen_us":gen}));
    }
    drop(ticks);
    // Preserve A5 close timing even with all delivery timeouts disabled.
    // TrackEnded propagates through the relay and lets validators reach EOF.
    until(plan.media_end() + 450_000).await;
    for (track, writer) in writers {
        // Stamp the close before drop can wake the track forwarder.
        link.record(json!({"kind":"producer_close", "track":track}));
        drop(writer);
    }
    while let Some(result) = tasks.join_next().await { result??; }
    until(plan.media_end() + 1_000_000).await;
    Ok(())
}

async fn drain(reader: TrackReader, link: Link, seed: u8) -> Result<()> {
    let TrackReaderMode::Subgroups(mut groups) = reader.mode().await? else {
        bail!("expected subgroups");
    };
    loop {
        let mut group = match groups.next().await {
            Ok(Some(group)) => group,
            Ok(None) | Err(ServeError::Done) => return Ok(()),
            Err(err) => return Err(err.into()),
        };
        while let Some(mut object) = group.next().await? {
            let data = match object.read_all().await {
                Ok(data) => data,
                Err(ServeError::Closed(2)) if reader.name.as_ref() != b"tick" => {
                    link.record(json!({"kind":"discarded", "track":reader.name.to_string_lossy(),
                        "group":group.group_id, "subgroup":group.subgroup_id, "object":object.object_id}));
                    break;
                }
                Err(err) => return Err(err.into()),
            };
            let h = unpack_header(&data).context("short header")?;
            let filler = fill(seed, h.track_id, h.tier, h.seq);
            let valid = data.len() == h.payload_len as usize + HDR
                && data[HDR..].iter().all(|&byte| byte == filler);
            // L1 time comes from ReceiveComplete in the observer. The reader
            // may run later and only attests framing and content.
            link.record(json!({"kind":"validated", "track":reader.name.to_string_lossy(),
                "group":group.group_id, "subgroup":group.subgroup_id, "object":object.object_id,
                "header":&data[..HDR], "valid":valid}));
        }
    }
}

async fn view(plan: &Plan, dir: &Path, role: &str, mut subscriber: Subscriber, link: &Link) -> Result<()> {
    let ns = TrackNamespace::from_utf8_path(&plan.run);
    let (mut tracks, _request, mut readers) = Tracks::new(ns.clone()).produce();
    let mut handles = Vec::new();
    let mut tasks = JoinSet::new();
    for name in &plan.policies[role].tracks {
        let writer = tracks.create(name).context("viewer track")?;
        let reader = readers.get_track_reader(&ns, name).context("viewer reader")?;
        handles.push(subscriber.subscribe_open(writer).await?);
        let validator = drain(reader, link.clone(), plan.seed);
        let task = link.task("validate", json!(name));
        tasks.spawn(async move {
            let result = validator.await;
            task.finish(result.is_ok());
            result
        });
    }
    ready(dir, role, plan, link)?;
    until(plan.media_end() + 700_000).await;
    while let Some(result) = tasks.join_next().await { result??; }
    drop(handles);
    Ok(())
}

async fn run(plan: &Plan, dir: &Path, role: &str, journal: Journal) -> Result<()> {
    let mut bind = plan.ports.address(role).context("invalid local port")?;
    let policy = plan.policies.get(role).context("unplanned role")?;
    let mut relay = plan.ports.address("relay").context("invalid relay port")?;
    if let ("v0", Some(local)) = (role, plan.slow_bind_port) {
        ensure!(local != 0 && local != relay.port(), "invalid slow bind");
        relay = bind;
        bind.set_port(local);
        ensure!(plan.ports.peer(bind).is_none(), "slow bind collides with proxy or client");
    }
    let url = format!("https://{relay}/").parse()?;
    let tls = tls::Args { root: vec![dir.join("loopback.pem")], ..Default::default() }.load()?;
    let config = quic::Config::new(bind, None, tls)?;
    let endpoint = quic::Endpoint::new(config.with_congestion(quic::CongestionChoice::Bbr))?;
    let (native, cid, transport) = endpoint.client.connect_native(&url, Some(relay)).await?;
    let raw: web_transport::Session = native.clone().into();
    let (mut session, publisher, subscriber) = Session::connect(raw.clone(), None, transport).await?;
    let sending = role == "shared";
    let link = session.diagnose(native, cid, role.to_owned(), journal, sending,
        (sending && plan.controls).then_some(policy))?;
    let work = async {
        if sending { publish(plan, dir, publisher, &link).await }
        else { view(plan, dir, role, subscriber, &link).await }
    };
    let io = session.run();
    tokio::pin!(io);
    tokio::select! {
        result = &mut io => bail!("session ended early: {result:?}"),
        result = work => result?,
    }
    raw.close(0, "diagnostic complete");
    if let Err(err) = io.await {
        ensure!(err.is_graceful_close(), "session close failed: {err}");
    }
    link.drained()?;
    Ok(())
}

#[tokio::main(worker_threads = 2)]
async fn main() -> Result<()> {
    let args = Args::parse();
    let dir = args.plan.parent().context("plan directory")?;
    let plan: Plan = serde_json::from_reader(File::open(&args.plan)?)?;
    let journal = Journal::new(plan.run.clone(), plan.t0_us, args.role.clone(), now);
    let extra = plan.extra_seconds.unwrap_or(0);
    ensure!(extra <= 13, "fixture exceeds diagnostic journal budget");
    let result = tokio::time::timeout(Duration::from_secs(10 + extra),
        run(&plan, dir, &args.role, journal.clone())).await
        .unwrap_or_else(|_| Err(anyhow::anyhow!("diagnostic drain timeout")));
    journal.seal(&dir.join(format!("{}.jsonl", args.role)), result.is_ok())?;
    result
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn diagnostic_header_and_anchor() {
        let mut row = Opportunity { track:"tick".into(), seq:3, tier:0, size:178,
            pts_us:33333, event:2 };
        let data = packet(&row, 19, 500).unwrap();
        assert_eq!(data.len(), 32 + 178);
        let h = unpack_header(&data).unwrap();
        assert_eq!((h.version, h.track_id, h.event_id, h.gen_ts_us), (1,1,2,500));
        row.event = 0;
        assert!(packet(&row, 19, 500).is_err());
        row.seq = 4;
        row.pts_us = 44444;
        assert!(packet(&row, 19, 500).is_ok());
    }
}
