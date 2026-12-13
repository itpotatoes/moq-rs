//! Loopback-only size-table client using the ordinary MoQT SUBSCRIBE path.
use anyhow::{bail, ensure, Context, Result};
use bytes::Bytes;
use clap::Parser;
use moq_native_ietf::{quic::{self, clock_monotonic_us as now}, tls};
use moq_transport::{
    coding::TrackNamespace,
    serve::{TrackReader, TrackReaderMode, Tracks},
    session::{diagnostic::{Journal, Link, Policy}, Publisher, Session, Subscriber},
};
use serde::Deserialize;
use serde_json::json;
use skew_moq::{pack_header, timestamp_us, unpack_header, HDR};
use std::{
    collections::{BTreeMap, BTreeSet},
    fs::File, net::{Ipv4Addr, SocketAddr}, path::{Path, PathBuf}, time::Duration,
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
    objects: Vec<Opportunity>,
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
    ensure!((1..=65536).contains(&row.size), "invalid fixture length");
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
        tasks.spawn(async move {
            let result = request.serve_accepted(track).await;
            (now(), result)
        });
    }
    ready(dir, "shared", plan, link)?;
    let mut ticks = writers.get_mut("tick").context("missing tick")?.append(0)?;
    for row in &plan.objects {
        until(plan.t0_us + row.pts_us).await;
        let gen = now();
        let payload = packet(row, plan.seed, gen)?;
        if row.track == "tick" {
            ticks.write(payload)?;
        } else {
            let mut group = writers.get_mut(&row.track).context("unknown track")?.append(1)?;
            ensure!(group.group_id == u64::from(row.seq), "non-sequential picture");
            group.write(payload)?;
        }
        link.record(json!({"kind":"generated", "track":row.track, "seq":row.seq, "gen_us":gen}));
    }
    // End the tick stream after all ticks. Keep the tracks and connection
    // alive for forwarding, FIN/ACK and the viewer observation horizon.
    drop(ticks);
    until(plan.t0_us + 2_000_000).await;
    while let Some(result) = tasks.try_join_next() {
        use moq_transport::{serve::ServeError, session::SessionError};
        let (at, terminal) = result?;
        ensure!(at >= plan.t0_us + 1_700_000, "premature subscription termination");
        // The final viewer unsubscribes at the end of its observation window.
        if !matches!(terminal, Err(SessionError::Serve(ServeError::Cancel))) {
            terminal?;
        }
    }
    tasks.shutdown().await;
    Ok(())
}

async fn drain(reader: TrackReader, link: Link, seed: u8) -> Result<()> {
    let TrackReaderMode::Subgroups(mut groups) = reader.mode().await? else {
        bail!("expected subgroups");
    };
    while let Some(mut group) = groups.next().await? {
        while let Some(mut object) = group.next().await? {
            let data = object.read_all().await?;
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
    Ok(())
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
        tasks.spawn(drain(reader, link.clone(), plan.seed));
    }
    ready(dir, role, plan, link)?;
    until(plan.t0_us + 1_700_000).await;
    while let Some(result) = tasks.try_join_next() { result??; }
    tasks.shutdown().await;
    drop(handles);
    Ok(())
}

async fn run(plan: &Plan, dir: &Path, role: &str, journal: Journal) -> Result<()> {
    let port = match role { "shared" => 47401, "v0" => 47402, "v1" => 47403,
        "v2" => 47404, _ => bail!("unregistered role") };
    let policy = plan.policies.get(role).context("unplanned role")?;
    let relay = SocketAddr::from((Ipv4Addr::LOCALHOST, 47400));
    let url = format!("https://{relay}/").parse()?;
    let tls = tls::Args { root: vec![dir.join("loopback.pem")], ..Default::default() }.load()?;
    let config = quic::Config::new((Ipv4Addr::LOCALHOST, port).into(), None, tls)?;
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
    link.record(json!({"kind":"drained"}));
    raw.close(0, "diagnostic complete");
    sleep(Duration::from_millis(50)).await;
    Ok(())
}

#[tokio::main(worker_threads = 2)]
async fn main() -> Result<()> {
    let args = Args::parse();
    let dir = args.plan.parent().context("plan directory")?;
    let plan: Plan = serde_json::from_reader(File::open(&args.plan)?)?;
    let journal = Journal::new(plan.run.clone(), plan.t0_us, args.role.clone(), now);
    let result = run(&plan, dir, &args.role, journal.clone()).await;
    journal.seal(&dir.join(format!("{}.jsonl", args.role)))?;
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
