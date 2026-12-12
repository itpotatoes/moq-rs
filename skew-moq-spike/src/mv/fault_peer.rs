//! EMULATION ONLY: a fault peer for the stage-2a plain sink (MV/SINK-CR).
//! It plays the relay for one sink: accepts the sink's connection and its
//! four subscriptions, then writes crafted subgroup streams for one named
//! scenario. It writes the first step's plan and ledger (seed 17, small
//! sizes) into the run directory, create-only, so the sink checks real
//! planned bytes, and logs every action it took with a monotonic stamp.
//! It never shapes or drops anything; 127.0.0.1 only.
//! localhost, unshaped — wiring check, not a result.
use super::plan::{Kind, Opportunity, Plan, TRACKS};
use crate::now_us;
use anyhow::{bail, ensure, Context, Result};
use clap::Parser;
use moq_native_ietf::{quic, tls};
use moq_transport::{
    coding::Encode,
    data::{StreamHeaderType, SubgroupHeader, SubgroupObject},
    serve::Track,
    session::Session,
};
use serde_json::{json, Value};
use std::{collections::BTreeMap, fs, io::Write, net::SocketAddr, path::PathBuf, time::Duration};

pub const SCENARIOS: [&str; 7] = ["reset2", "reset7", "truncated", "suffix", "duplicate", "out_of_plan", "close"];

#[derive(Parser, Debug)]
pub struct FaultPeer {
    /// 127.0.0.1 and a port in 47200-47299.
    #[arg(long)]
    bind: SocketAddr,
    #[arg(long)]
    run_dir: PathBuf,
    #[arg(long)]
    run_id: String,
    #[arg(long)]
    t0_us: u64,
    #[arg(long)]
    scenario: String,
    #[arg(long)]
    tls_cert: PathBuf,
    #[arg(long)]
    tls_key: PathBuf,
    /// File name of the peer's action log inside the run directory.
    #[arg(long)]
    out: String,
    /// The peer exits at t0 + this, at the latest.
    #[arg(long, default_value_t = 4_000_000)]
    hold_rel_us: u64,
}

struct Peer {
    raw: web_transport::Session,
    aliases: BTreeMap<Kind, u64>,
    rows: Vec<Opportunity>,
    seed: u64,
    log: std::io::BufWriter<fs::File>,
}

impl Peer {
    fn note(&mut self, mut row: Value) -> Result<()> {
        row["t_us"] = json!(now_us());
        row["label"] = json!(super::s2a::LABEL);
        writeln!(self.log, "{row}")?;
        self.log.flush()?;
        Ok(())
    }

    fn object(&self, kind: Kind, group: u64) -> Vec<u8> {
        let row = self.rows.iter().find(|r| r.kind == kind && r.group == group).expect("planned key");
        let mut data = row.header(row.ref_us).to_vec();
        data.extend(row.payload(self.seed));
        data
    }

    async fn open(&self, kind: Kind, group: u64) -> Result<web_transport::SendStream> {
        let mut stream = self.raw.open_uni().await?;
        let mut wire = Vec::new();
        SubgroupHeader {
            header_type: StreamHeaderType::SubgroupId, track_alias: self.aliases[&kind],
            group_id: group, subgroup_id: Some(0), publisher_priority: 0,
        }.encode(&mut wire)?;
        write_all(&mut stream, &wire).await?;
        Ok(stream)
    }

    /// Object header plus the first `cut` payload bytes (all when None).
    async fn object_prefix(&self, kind: Kind, group: u64, data: &[u8], cut: Option<usize>)
        -> Result<web_transport::SendStream> {
        let mut stream = self.open(kind, group).await?;
        let mut wire = Vec::new();
        SubgroupObject { object_id_delta: 0, payload_length: data.len(), status: None }.encode(&mut wire)?;
        wire.extend(&data[..cut.unwrap_or(data.len())]);
        write_all(&mut stream, &wire).await?;
        Ok(stream)
    }

    async fn send(&mut self, kind: Kind, group: u64) -> Result<()> {
        let data = self.object(kind, group);
        let mut stream = self.object_prefix(kind, group, &data, None).await?;
        stream.finish()?;
        self.note(json!({"rec":"peer_send", "kind":kind, "group":group, "bytes":data.len(), "end":"fin"}))
    }
}

async fn write_all(stream: &mut web_transport::SendStream, bytes: &[u8]) -> Result<()> {
    let mut left = bytes;
    while !left.is_empty() {
        stream.write_buf(&mut left).await?;
    }
    Ok(())
}

async fn sleep_ms(ms: u64) {
    tokio::time::sleep(Duration::from_millis(ms)).await;
}

pub async fn fault_peer(args: FaultPeer) -> Result<()> {
    ensure!(args.bind.ip().is_loopback() && (47200..=47299).contains(&args.bind.port()),
        "the fault peer binds 127.0.0.1 in 47200-47299 only");
    ensure!(SCENARIOS.contains(&args.scenario.as_str()), "unknown scenario {}", args.scenario);
    ensure!(args.run_dir.is_dir(), "missing run directory");
    let config = json!({
        "run_id":args.run_id, "frames":120, "fps":30, "tick_hz":90, "seed":17, "drain_us":400000,
        "bytes":{"tick":210, "pc0":65, "pc1":127, "pc2":256},
    });
    fs::File::create_new(args.run_dir.join("plan.json"))?.write_all(config.to_string().as_bytes())?;
    let plan: Plan = serde_json::from_value(config)?;
    let rows = plan.write_ledger(args.t0_us, fs::File::create_new(args.run_dir.join("ledger.jsonl"))?)?;
    let log = std::io::BufWriter::new(fs::File::create_new(args.run_dir.join(&args.out))?);
    let tls = tls::Args {
        root: vec![args.tls_cert.clone()], cert: vec![args.tls_cert.clone()], key: vec![args.tls_key.clone()],
        disable_verify: true, ..Default::default()
    }.load()?;
    let mut server = quic::Endpoint::new(quic::Config::new(args.bind, None, tls)?)?.server.context("server")?;
    let deadline = args.t0_us + args.hold_rel_us;
    let (raw, _, transport) = tokio::time::timeout(Duration::from_micros(deadline.saturating_sub(now_us())),
        server.accept()).await.context("no sink connected")?.context("server closed")?;
    let (session, publisher, _) = Session::accept(raw.clone(), None, transport).await?;
    let mut publisher = publisher.context("no publisher role")?;
    let network = tokio::spawn(session.run());
    let mut subs = Vec::new();
    let mut writers = Vec::new();
    let mut aliases = BTreeMap::new();
    for kind in TRACKS {
        let mut sub = publisher.subscribed().await.context("subscription")?;
        ensure!(sub.info.track_name.as_ref() == kind.name().as_bytes(), "unexpected track order");
        let (writer, reader) = Track::new(sub.info.track_namespace.clone(), sub.info.track_name.clone()).produce();
        sub.accept(&reader).await?;
        aliases.insert(kind, sub.info.id);
        subs.push(sub);
        writers.push(writer);
    }
    let mut peer = Peer { raw, aliases, rows, seed: plan.seed, log };
    peer.note(json!({"rec":"peer_ready", "scenario":args.scenario, "aliases":format!("{:?}", peer.aliases)}))?;
    super::until(args.t0_us + 20_000).await;
    match args.scenario.as_str() {
        // DELIVERY_TIMEOUT-coded reset inside tick 0's payload (an outcome), then a valid tick 1.
        "reset2" | "reset7" => {
            let code = if args.scenario == "reset2" { 2 } else { 7 };
            let data = peer.object(Kind::Tick, 0);
            let mut s = peer.object_prefix(Kind::Tick, 0, &data, Some(100)).await?;
            sleep_ms(25).await;
            s.reset(code);
            peer.note(json!({"rec":"peer_reset", "kind":"tick", "group":0, "after_payload_bytes":100, "code":code}))?;
            sleep_ms(15).await;
            peer.send(Kind::Tick, 1).await?;
        }
        "truncated" => {
            let data = peer.object(Kind::Pc0, 0);
            let mut s = peer.object_prefix(Kind::Pc0, 0, &data, Some(30)).await?;
            s.finish()?;
            peer.note(json!({"rec":"peer_truncated", "kind":"pc0", "group":0, "payload_bytes":30,
                "declared":data.len(), "end":"fin"}))?;
            sleep_ms(15).await;
            peer.send(Kind::Pc0, 1).await?;
        }
        "suffix" => {
            let data = peer.object(Kind::Tick, 0);
            let mut s = peer.object_prefix(Kind::Tick, 0, &data, None).await?;
            write_all(&mut s, &[0]).await?;
            s.finish()?;
            peer.note(json!({"rec":"peer_suffix", "kind":"tick", "group":0, "suffix_bytes":1, "end":"fin"}))?;
            sleep_ms(15).await;
            peer.send(Kind::Tick, 1).await?;
        }
        "duplicate" => {
            peer.send(Kind::Tick, 0).await?;
            sleep_ms(30).await;
            let data = peer.object(Kind::Tick, 0);
            let mut s = peer.open(Kind::Tick, 0).await?;
            let mut wire = Vec::new();
            SubgroupObject { object_id_delta: 0, payload_length: data.len(), status: None }.encode(&mut wire)?;
            write_all(&mut s, &wire).await?;
            sleep_ms(60).await;
            let body = write_all(&mut s, &data).await.is_ok();
            let finish = s.finish().is_ok();
            let stopped = tokio::time::timeout(Duration::from_millis(400), s.closed()).await;
            peer.note(json!({"rec":"peer_repeat", "kind":"tick", "group":0, "body_written":body, "finished":finish,
                "stop_sending_seen":!body || !finish || matches!(stopped, Ok(Ok(Some(_)))),
                "closed":format!("{stopped:?}")}))?;
            sleep_ms(15).await;
            peer.send(Kind::Tick, 1).await?;
        }
        "out_of_plan" => {
            peer.send(Kind::Tick, 0).await?;
            let data = peer.object(Kind::Tick, 0);
            let mut s = peer.object_prefix(Kind::Tick, 5000, &data, None).await?;
            s.finish()?;
            peer.note(json!({"rec":"peer_out_of_plan", "kind":"tick", "group":5000, "bytes":data.len(), "end":"fin"}))?;
        }
        "close" => {
            peer.send(Kind::Tick, 0).await?;
            super::until(args.t0_us + 300_000).await;
            peer.note(json!({"rec":"peer_close", "code":1}))?;
            peer.raw.close(1, "fault peer closes before the sink's horizon");
        }
        other => bail!("unknown scenario {other}"),
    }
    peer.note(json!({"rec":"peer_scenario_done"}))?;
    // Keep the session until the sink leaves (or the hold limit).
    let left = tokio::select! {
        _ = peer.raw.closed() => "session closed",
        _ = super::until(deadline) => "hold limit",
    };
    peer.note(json!({"rec":"peer_done", "why":left}))?;
    network.abort();
    drop((subs, writers));
    Ok(())
}
