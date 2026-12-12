//! MV-A synthetic loopback. The publisher and viewers are both relay clients.
mod plan;
mod publisher;
mod receive;
mod viewer;
#[cfg(test)]
mod tests;

pub use publisher::publish;
pub use viewer::{view, Viewer};

use crate::now_us;
use anyhow::{ensure, Context, Result};
use clap::Parser;
use moq_native_ietf::{quic, tls};
use moq_transport::{
    coding::TrackNamespace,
    session::{DataPriorityMapping, Publisher, Session, SessionConfig, Subscriber},
};
use serde_json::Value;
use std::{
    fs::File,
    io::{BufWriter, Write},
    net::{IpAddr, SocketAddr},
    path::PathBuf,
    process::ExitCode,
    time::Duration,
};
use url::Url;

/// Connect to a local relay using the launcher's namespace and monotonic epoch.
#[derive(Parser, Debug)]
pub struct Common {
    #[arg(long)]
    relay_url: Url,
    #[arg(long)]
    namespace: String,
    #[arg(long)]
    run_dir: PathBuf,
    #[arg(long)]
    run_id: String,
    #[arg(long)]
    plan: PathBuf,
    #[arg(long)]
    t0_us: u64,
    #[arg(long, default_value = "[::]:0")]
    bind: SocketAddr,
    #[arg(long, value_enum, default_value_t = quic::CongestionChoice::Bbr)]
    quic_cc: quic::CongestionChoice,
}

impl Common {
    fn validate(&self) -> Result<TrackNamespace> {
        ensure!(!self.run_id.is_empty() && self.run_dir.is_dir(), "missing run id or directory");
        let ns = TrackNamespace::try_from(self.namespace.as_str())?;
        ensure!(self.namespace.split('/').all(|part| !part.is_empty()), "empty namespace component");
        let host = self.relay_url.host_str().context("missing relay host")?;
        let ip = host.trim_matches(['[', ']']).parse::<IpAddr>();
        let local = host == "localhost" || ip.is_ok_and(|ip| ip.is_loopback());
        ensure!(
            local && self.relay_url.port().is_some_and(|p| p >= 1024),
            "expected a loopback relay on a high port"
        );
        ensure!(
            self.bind.ip().is_loopback() || self.bind.ip().is_unspecified(),
            "expected a local client binding"
        );
        ensure!(self.bind.port() == 0 || self.bind.port() >= 1024, "expected a high client port");
        Ok(ns)
    }

    async fn connect(&self, until_us: u64, log: &mut Log) -> Result<(quic::Endpoint, Session, Publisher, Subscriber)> {
        let establish = async {
            let tls = tls::Args { disable_verify: true, ..Default::default() }.load()?;
            let config = quic::Config::new(self.bind, None, tls)?.with_congestion(self.quic_cc);
            let (config, mut telemetry) = config.with_telemetry();
            let endpoint = quic::Endpoint::new(config)?;
            let (session, _, transport) = endpoint.client.connect(&self.relay_url, None).await?;
            // Copy the native builder's starting limits, then drop its connection clone.
            let applied = telemetry.try_recv().context("missing applied QUIC profile")?.applied;
            log.configured_limits = serde_json::json!({
                "initial_max_streams_uni":applied.max_concurrent_uni_streams,
                "initial_max_streams_bidi":applied.max_concurrent_bidi_streams,
                "initial_max_data":applied.receive_window,
                "initial_max_stream_data_uni":applied.stream_receive_window,
                "initial_max_stream_data_bidi_local":applied.stream_receive_window,
                "initial_max_stream_data_bidi_remote":applied.stream_receive_window,
                "send_window":applied.send_window,
            });
            let config = SessionConfig {
                max_request_id: 4096,
                data_priority_mapping: DataPriorityMapping::MoqtV2,
            };
            let (session, publisher, subscriber) =
                Session::connect_with_config(session, None, transport, config).await?;
            Ok((endpoint, session, publisher, subscriber))
        };
        tokio::select! {
            biased;
            _ = until(until_us) => anyhow::bail!("relay setup deadline passed"),
            result = establish => result,
        }
    }

    fn create(&self, name: &str) -> Result<BufWriter<File>> {
        let path = self.run_dir.join(name);
        let file = File::create_new(&path).with_context(|| format!("create {}", path.display()))?;
        Ok(BufWriter::new(file))
    }
}

// Stamp the session return in its own task, even if the controller is
// already stalled across the deadline when the join becomes ready.
async fn run_network(session: Session, horizon: u64) -> Result<()> {
    let result = session.run().await;
    let end = now_us();
    ensure!(end >= horizon, "session ended early at {end}: {result:?}");
    Ok(())
}

// JoinSet::shutdown discards completed errors as well as cancellations.
async fn stop_workers(workers: &mut tokio::task::JoinSet<Result<()>>) -> Result<()> {
    workers.abort_all();
    let mut first = Ok(());
    while let Some(result) = workers.join_next().await {
        first = first.and(match result {
            Err(err) if err.is_cancelled() => Ok(()),
            Err(err) => Err(err.into()),
            Ok(outcome) => outcome,
        });
    }
    first
}

async fn until(target_us: u64) {
    loop {
        let remaining = target_us.saturating_sub(now_us());
        if remaining == 0 {
            return;
        }
        tokio::time::sleep(Duration::from_micros(remaining)).await;
    }
}

struct Log {
    run_id: String,
    file: BufWriter<File>,
    configured_limits: Value,
}

impl Log {
    fn new(common: &Common, name: &str) -> Result<Self> {
        Ok(Self {
            run_id: common.run_id.clone(),
            file: common.create(name)?,
            configured_limits: Value::Null,
        })
    }

    fn row(&mut self, mut row: Value) -> Result<()> {
        row["run_id"] = Value::String(self.run_id.clone());
        writeln!(self.file, "{row}")?;
        Ok(())
    }

    fn flush(&mut self) -> Result<()> {
        self.file.flush()?;
        Ok(())
    }
}

pub fn exit(result: Result<()>) -> ExitCode {
    match result {
        Ok(()) => ExitCode::SUCCESS,
        Err(error) => {
            eprintln!("MV-A: {error:#}");
            ExitCode::from(3)
        }
    }
}

#[cfg(test)]
mod wire_tests;
