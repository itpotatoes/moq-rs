// SPDX-FileCopyrightText: 2024-2026 Cloudflare Inc., Luke Curley, Mike English and contributors
// SPDX-License-Identifier: MIT OR Apache-2.0

mod api_coordinator;
mod file_coordinator;
mod live_counters;
mod object_trace;

use std::sync::Arc;
use std::{net, path::PathBuf};

use clap::Parser;
use url::Url;

use api_coordinator::{ApiCoordinator, ApiCoordinatorConfig};
use file_coordinator::FileCoordinator;
use moq_relay_ietf::{
    Coordinator, DataPriorityMapping, Relay, RelayConfig, SessionConfig, Web, WebConfig,
};

#[derive(Parser, Clone)]
pub struct Cli {
    #[command(flatten)]
    pub mv: moq_relay_ietf::mv::MvArgs,

    /// Listen on this address
    #[arg(long, default_value = "[::]:443")]
    pub bind: net::SocketAddr,

    /// The TLS configuration.
    #[command(flatten)]
    pub tls: moq_native_ietf::tls::Args,

    /// Directory to write qlog files (one per connection)
    #[arg(long)]
    pub qlog_dir: Option<PathBuf>,

    /// Opt-in (stage-2a census bed): the peer-initiated unidirectional
    /// stream limit this relay advertises to every connection, i.e. its
    /// ingress. Absent: the library default applies, exactly as before.
    /// Changes no relay policy. Requires the two flags below.
    #[arg(long, requires_all = ["ingress_max_bidi_streams", "transport_attestation"])]
    pub ingress_max_uni_streams: Option<u32>,

    /// Opt-in: the peer-initiated bidirectional stream limit (ingress).
    #[arg(long, requires_all = ["ingress_max_uni_streams", "transport_attestation"])]
    pub ingress_max_bidi_streams: Option<u32>,

    /// Create-only JSON record of the requested and applied ingress stream
    /// limits, read from the server's own transport configuration and
    /// written before the relay accepts any connection.
    #[arg(long, requires_all = ["ingress_max_uni_streams", "ingress_max_bidi_streams"])]
    pub transport_attestation: Option<PathBuf>,

    /// Directory to write mlog files (one per connection)
    #[arg(long)]
    pub mlog_dir: Option<PathBuf>,

    /// Bounded object boundary trace (verification only; Linux; new path only).
    #[arg(long, requires = "object_trace_run_id")]
    pub object_trace: Option<PathBuf>,

    #[arg(long, requires = "object_trace")]
    pub object_trace_run_id: Option<String>,
    /// Preallocated relay object-trace record bound (four boundaries per
    /// forwarded object). Sized by the runner from the planned object count.
    #[arg(long, default_value_t = 4096)]
    pub object_trace_capacity: usize,

    /// Verification only. Serialize pushes to the preallocated evidence buffer.
    #[arg(long, requires_all = ["object_trace", "transport_attestation", "rpath_t0"])]
    pub rpath_accounting: Option<PathBuf>,
    #[arg(long, requires = "rpath_accounting")]
    pub rpath_t0: Option<u64>,

    /// Live per-track object-boundary counters (JSONL sidecar, create-only):
    /// one cumulative snapshot line per period and a final line at shutdown.
    /// Off when absent.
    #[arg(long)]
    pub live_counters_out: Option<PathBuf>,

    /// Live counter snapshot period in milliseconds.
    #[arg(long, default_value_t = 100, value_parser = clap::value_parser!(u64).range(1..))]
    pub live_counters_period_ms: u64,

    /// Maximum request ID plus one advertised in MoQT setup.
    #[arg(long, default_value_t = 100)]
    pub max_request_id: u64,

    /// Translation from MoQT publisher priority to quinn stream priority.
    ///
    /// legacy-v1 preserves historical evidence; moqt-v2 preserves MoQT's
    /// lower-number-first ordering at quinn's higher-number-first scheduler.
    #[arg(long, default_value = "legacy-v1")]
    pub data_priority_mapping: DataPriorityMapping,

    /// Forward all PUBLISH_NAMESPACE messages to the provided server for auth/routing.
    /// If not provided, the relay accepts every unique namespace publish.
    #[arg(long)]
    pub announce: Option<Url>,

    /// The URL of the moq-api server in order to run a cluster.
    /// Must be used in conjunction with --node to advertise the origin
    #[arg(long)]
    pub api: Option<Url>,

    /// The hostname that we advertise to other origins.
    /// The provided certificate must be valid for this address.
    #[arg(long)]
    pub node: Option<Url>,

    /// Enable development mode.
    /// This hosts a HTTPS web server via TCP to serve the fingerprint of the certificate.
    #[arg(long)]
    pub dev: bool,

    /// Serve qlog files over HTTPS at /qlog/:cid
    /// Requires --dev to enable the web server. Only serves files by exact CID - no index.
    #[arg(long)]
    pub qlog_serve: bool,

    /// Serve mlog files over HTTPS at /mlog/:cid
    /// Requires --dev to enable the web server. Only serves files by exact CID - no index.
    #[arg(long)]
    pub mlog_serve: bool,

    /// Path to the shared coordinator file for multi-relay coordination.
    /// Multiple relay instances can share namespace/track registration via this file.
    /// User doesn't have to explicitly create and populate anything. This path will be
    /// used by file coordinator to store namespace/track registration information.
    /// User need to make sure if multiple relay's are being used all of them have same path
    /// to this file.
    #[arg(long, default_value = "/tmp/moq-coordinator.json")]
    pub coordinator_file: PathBuf,

    /// URL of the moq-api server for coordination (e.g., "http://localhost:8080").
    /// When specified, uses moq-api HTTP server instead of file-based coordination.
    /// This is useful when running a cluster of relays with a centralized API server.
    #[arg(long)]
    pub api_url: Option<Url>,

    /// TTL in seconds for namespace registrations in the API.
    /// Only used when --api-url is specified.
    #[arg(long, default_value = "600")]
    pub api_ttl: u64,

    /// Address to expose Prometheus metrics on (e.g., "127.0.0.1:9090").
    /// Requires the `metrics-prometheus` feature to be enabled.
    /// When set, serves metrics at http://<addr>/metrics
    #[arg(long)]
    pub metrics_addr: Option<net::SocketAddr>,
}

/// The relay's own record of its ingress stream limits (stage 2a, T9):
/// requested values and the values in the transport config the server hands
/// to quinn, with this process's PID so the launcher can bind it to the
/// process it started. Create-only.
fn write_transport_attestation(path: &std::path::Path, bind: net::SocketAddr, uni: u32, bidi: u32,
                               debug: &str) -> anyhow::Result<()> {
    use std::io::Write;
    let field = |key| moq_native_ietf::quic::applied_transport_field(debug, key);
    let mut ts = libc::timespec { tv_sec: 0, tv_nsec: 0 };
    // SAFETY: clock_gettime writes into the timespec we own.
    unsafe { libc::clock_gettime(libc::CLOCK_MONOTONIC, &mut ts) };
    let record = serde_json::json!({
        "rec": "relay_transport", "pid": std::process::id(), "bind": bind.to_string(),
        "requested": {"max_concurrent_uni_streams": uni, "max_concurrent_bidi_streams": bidi},
        "applied": {"max_concurrent_uni_streams": field("max_concurrent_uni_streams"),
                    "max_concurrent_bidi_streams": field("max_concurrent_bidi_streams")},
        "applied_config_debug": debug,
        "scope": "ingress stream limits only; relay policy and every other transport setting unchanged",
        "t_monotonic_us": (ts.tv_sec as u64) * 1_000_000 + (ts.tv_nsec as u64) / 1_000,
    });
    let mut file = std::fs::OpenOptions::new().write(true).create_new(true).open(path)?;
    file.write_all(&serde_json::to_vec(&record)?)?;
    file.write_all(b"\n")?;
    file.sync_all()?;
    Ok(())
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    // Initialize tracing with env filter (respects RUST_LOG environment variable)
    // Default to info level, but suppress quinn's verbose output
    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| tracing_subscriber::EnvFilter::new("info,quinn=warn")),
        )
        .init();

    let cli = Cli::parse();

    // Initialize Prometheus metrics exporter if --metrics-addr is provided
    #[cfg(feature = "metrics-prometheus")]
    if let Some(metrics_addr) = cli.metrics_addr {
        use metrics_exporter_prometheus::PrometheusBuilder;

        // Configure histogram buckets for subscribe latency (1ms to 10s)
        let subscribe_latency_buckets = vec![
            0.001, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1.0, 5.0, 10.0,
        ];

        PrometheusBuilder::new()
            .with_http_listener(metrics_addr)
            .set_buckets_for_metric(
                metrics_exporter_prometheus::Matcher::Full(
                    "moq_relay_subscribe_latency_seconds".to_string(),
                ),
                &subscribe_latency_buckets,
            )?
            .install()
            .expect("failed to install Prometheus metrics exporter");

        // Register metric descriptions (shows as # HELP in Prometheus output)
        moq_relay_ietf::metrics::describe_metrics();

        tracing::info!(
            "metrics exporter listening on http://{}/metrics",
            metrics_addr
        );
    }

    #[cfg(not(feature = "metrics-prometheus"))]
    if cli.metrics_addr.is_some() {
        tracing::warn!(
            "--metrics-addr was provided but the metrics-prometheus feature is not enabled. \
             Rebuild with --features metrics-prometheus to enable the Prometheus exporter."
        );
    }

    let tls = cli.tls.load()?;

    if tls.server.is_none() {
        anyhow::bail!("missing TLS certificates");
    }

    // Determine qlog directory for both relay and web server
    let qlog_dir_for_relay = cli.qlog_dir.clone();
    let qlog_dir_for_web = if cli.qlog_serve {
        cli.qlog_dir.clone()
    } else {
        None
    };

    // Determine mlog directory for both relay and web server
    let mlog_dir_for_relay = cli.mlog_dir.clone();
    let mlog_dir_for_web = if cli.mlog_serve {
        cli.mlog_dir.clone()
    } else {
        None
    };

    // Build the relay URL from the node or bind address
    let relay_url = cli
        .node
        .clone()
        .unwrap_or_else(|| Url::parse(&format!("https://{}", cli.bind)).unwrap());

    // Create the coordinator based on CLI arguments
    // Priority: api-url > file coordinator
    let coordinator: Arc<dyn Coordinator> = if let Some(api_url) = &cli.api_url {
        let config = ApiCoordinatorConfig::new(api_url.clone(), relay_url).with_ttl(cli.api_ttl);
        let api_coordinator = ApiCoordinator::new(config);
        tracing::info!("using API coordinator: {}", api_url);
        Arc::new(api_coordinator)
    } else {
        tracing::info!("using file coordinator: {}", cli.coordinator_file.display());
        Arc::new(FileCoordinator::new(&cli.coordinator_file, relay_url))
    };

    // Opt-in ingress stream limits (stage 2a): the endpoint is built here
    // with only the two limits changed, and its applied values are recorded
    // before anything is accepted. Without the flags the relay builds its
    // endpoint itself, unchanged.
    let mut telemetry = None;
    let mut applied = String::new();
    let (bind, endpoints) = match (cli.ingress_max_uni_streams, cli.ingress_max_bidi_streams, &cli.transport_attestation) {
        (Some(uni), Some(bidi), Some(path)) => {
            let config = moq_native_ietf::quic::Config::new(cli.bind, qlog_dir_for_relay.clone(), tls.clone())?
                .with_max_concurrent_uni_streams(uni)
                .with_max_concurrent_bidi_streams(bidi);
            let config = if cli.rpath_accounting.is_some() {
                let (config, rx) = config.with_relay_telemetry();
                telemetry = Some(rx);
                config
            } else { config };
            let endpoint = moq_native_ietf::quic::Endpoint::new(config)?;
            let server = endpoint.server.as_ref().ok_or_else(|| anyhow::anyhow!("relay endpoint without a server"))?;
            applied = server.transport_debug();
            write_transport_attestation(path, cli.bind, uni, bidi, &applied)?;
            (None, vec![endpoint])
        }
        (None, None, None) => (Some(cli.bind), vec![]),
        _ => anyhow::bail!("--ingress-max-uni-streams, --ingress-max-bidi-streams and --transport-attestation go together"),
    };

    // Create a QUIC server for media.
    let relay = Relay::new(RelayConfig {
        tls: tls.clone(),
        bind,
        endpoints,
        qlog_dir: qlog_dir_for_relay,
        mlog_dir: mlog_dir_for_relay,
        node: cli.node,
        announce: cli.announce,
        coordinator,
        session: SessionConfig {
            max_request_id: cli.max_request_id,
            data_priority_mapping: cli.data_priority_mapping,
        },
    })?;

    if cli.dev {
        // Create a web server too.
        // Currently this only contains the certificate fingerprint (for development only).
        let web = Web::new(WebConfig {
            bind: cli.bind,
            tls,
            qlog_dir: qlog_dir_for_web,
            mlog_dir: mlog_dir_for_web,
        });

        tokio::spawn(async move {
            web.run().await.expect("failed to run web server");
        });
    }

    let mv = cli.mv.start()?;
    let observing=moq_transport::evidence::start(||object_trace::monotonic_us().unwrap_or(0));
    if mv.is_none() && cli.object_trace.is_none() && cli.live_counters_out.is_none() {
        if observing {
            let work=relay.run();
            tokio::pin!(work);
            tokio::select! {
                status=&mut work=>return status,
                result=moq_transport::evidence::acknowledgements()=>result?,
            }
            return work.await;
        }
        return relay.run().await;
    }
    // Only the opt-in verification modes intercept SIGTERM. The harness
    // sends it after endpoints finish, then checks the sealed trace footer
    // and/or the live counters' final line.
    let live = cli.live_counters_out.as_ref()
        .map(|_| Arc::new(live_counters::Registry::new(live_counters::REGISTRY_CAPACITY)));
    let mut recorder = object_trace::Recorder::for_relay(
        cli.object_trace_capacity, cli.object_trace.is_some(), live.clone());
    recorder.rpath_accounting = cli.rpath_accounting.is_some();
    let recorder = Arc::new(recorder);
    let trace = match &cli.object_trace {
        Some(path) => Some(object_trace::Trace::open(path, cli.object_trace_run_id.as_deref().unwrap(),
            cli.object_trace_capacity, cli.data_priority_mapping, recorder.clone())?),
        None => None,
    };
    let writer = match (&cli.live_counters_out, live) {
        (Some(path), Some(registry)) => Some(live_counters::LiveWriter::start(
            path, std::time::Duration::from_millis(cli.live_counters_period_ms), registry)?),
        _ => None,
    };
    if trace.is_some() || writer.is_some() {
        object_trace::install(recorder.clone())?;
    }
    let mut terminate = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())?;
    let run = async {
        match &mv {
            Some(mv) => relay.run_mv(mv.clone()).await,
            None => relay.run().await,
        }
    };
    let (ending, result) = if let (Some(path),Some(mut rx),Some(t0)) =
        (cli.rpath_accounting,telemetry,cli.rpath_t0) {
        use moq_native_ietf::quic::telemetry::Telemetry;
        use serde_json::json;
        use std::io::Write;
        fn sample(h:&Telemetry)->serde_json::Value{
            let before=object_trace::monotonic_us(); let s=h.stats();
            json!({"before":before,"us":object_trace::monotonic_us(),"tx_bytes":s.udp_tx.bytes,"rx_bytes":s.udp_rx.bytes,
                "tx_datagrams":s.udp_tx.datagrams,"rx_datagrams":s.udp_rx.datagrams,
                "tx_ack":s.frame_tx.acks,"rx_ack":s.frame_rx.acks,"lost":s.path.lost_packets,
                "lost_bytes":s.path.lost_bytes,"tx_stream":s.frame_tx.stream,"rx_stream":s.frame_rx.stream,
                "sent_packets":s.path.sent_packets,"congestion_events":s.path.congestion_events})
        }
        let mut acks=Box::pin(moq_transport::evidence::acknowledgements());
        let mut confirmed=!observing;
        let mut handles=Vec::with_capacity(4);
        let mut file=std::fs::File::create_new(path)?;
        let mut phase=0;
        let targets=[t0,t0+5_000_000];
        tokio::pin!(run);
        let end=loop {
            let remaining=targets.get(phase).copied().unwrap_or(u64::MAX)
                .saturating_sub(object_trace::monotonic_us().unwrap_or(0));
            tokio::select!{
                status=&mut acks, if !confirmed=>{status?; confirmed=true;},
                result=&mut run=>break ("relay_returned",result),
                _=terminate.recv()=>break ("sigterm",Ok(())),
                Some(h)=rx.recv()=>{
                    anyhow::ensure!(handles.len()<4 && phase==0,"unexpected relay connection");
                    let row=json!({"peer":h.fixture_connection().remote_address(),"established_us":h.established_us,
                        "controller":h.controller(),"initial":sample(&h)});
                    handles.push((h,row));
                }
                _=tokio::time::sleep(std::time::Duration::from_micros(remaining.min(10_000_000))), if phase<2=>{
                    for (h,row) in &mut handles {row[["t0","receipt_end"][phase]]=sample(h);}
                    phase+=1;
                }
            }
        };
        for (h,row) in &mut handles {
            row["stop"]=sample(h);
            let sessions = recorder.sessions.lock().unwrap();
            row["session"] = json!(h.accepted_id.as_ref().and_then(|id| sessions.get(id)));
        }
        writeln!(file,"{}",json!({"run_id":cli.object_trace_run_id,"pid":std::process::id(),
            "applied_debug":applied,"mapping":cli.data_priority_mapping.as_str(),"request_limit":cli.max_request_id,
            "t0":t0,"connections":handles.into_iter().map(|(_,row)|row).collect::<Vec<_>>() }))?;
        end
    } else {
        tokio::select! {
            result = run => ("relay_returned", result),
            _ = terminate.recv() => ("sigterm", Ok(())),
        }
    };
    let mv_result = mv.map(|run| run.finish()).transpose();
    // One admission cut for both: the final counters and the trace rows
    // cover exactly the same callbacks.
    recorder.close_admission()?;
    moq_transport::evidence::seal()?;
    if let Some(writer) = writer {
        writer.finish()?;
    }
    if let Some(trace) = trace {
        trace.finish(ending)?;
    }
    mv_result?;
    result
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn mv_requires_a_complete_explicit_run() {
        let args = [
            "moq-relay-ietf", "--mv-run-dir", "run", "--mv-run-id", "test",
            "--mv-namespace", "skew-mv-test", "--mv-t0-us", "1000000000000",
            "--mv-policy", "pf", "--mv-fixture", "fixture.json", "--mv-expect-viewers", "3",
        ];
        assert!(Cli::try_parse_from([args[0]]).unwrap().mv.start().unwrap().is_none());
        assert!(Cli::try_parse_from(args).is_ok());
        for missing in (1..args.len()).step_by(2) {
            let mut partial = args.to_vec();
            partial.drain(missing..=missing + 1);
            assert!(Cli::try_parse_from(partial).is_err());
        }
        for count in ["0", "9"] {
            let mut invalid = args;
            invalid[14] = count;
            assert!(Cli::try_parse_from(invalid).is_err());
        }
    }

    #[test]
    fn object_trace_is_opt_in_and_requires_identity() {
        assert!(Cli::try_parse_from(["moq-relay-ietf"]).unwrap().object_trace.is_none());
        assert!(Cli::try_parse_from(["moq-relay-ietf", "--object-trace", "/tmp/trace"]).is_err());
        assert!(Cli::try_parse_from(["moq-relay-ietf", "--object-trace-run-id", "run"]).is_err());
        assert!(Cli::try_parse_from(["moq-relay-ietf", "--object-trace", "/tmp/trace",
                                    "--object-trace-run-id", "run"]).is_ok());
    }

    /// T9: the ingress stream limits are opt-in, go together with their
    /// attestation, and leave the default CLI unchanged.
    #[test]
    fn ingress_stream_limits_are_opt_in_and_go_together() {
        let default_cli = Cli::try_parse_from(["moq-relay-ietf"]).unwrap();
        assert!(default_cli.ingress_max_uni_streams.is_none() && default_cli.ingress_max_bidi_streams.is_none()
            && default_cli.transport_attestation.is_none());
        let all = ["moq-relay-ietf", "--ingress-max-uni-streams", "100", "--ingress-max-bidi-streams", "100",
                   "--transport-attestation", "/nonexistent/relay_transport.json"];
        let cli = Cli::try_parse_from(all).unwrap();
        assert_eq!((cli.ingress_max_uni_streams, cli.ingress_max_bidi_streams), (Some(100), Some(100)));
        for missing in [1usize, 3, 5] {
            let mut partial = all.to_vec();
            partial.drain(missing..=missing + 1);
            assert!(Cli::try_parse_from(partial).is_err(), "missing {}", all[missing]);
        }
    }

    /// The attestation records requested and applied values, create-only.
    #[test]
    fn transport_attestation_is_create_only_and_reads_the_applied_config() {
        let dir = std::env::temp_dir().join(format!("relay-attest-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let path = dir.join("relay_transport.json");
        let _ = std::fs::remove_file(&path);
        let debug = "TransportConfig { max_concurrent_bidi_streams: 9, max_concurrent_uni_streams: 7, send_window: 1, .. }";
        write_transport_attestation(&path, "127.0.0.1:1".parse().unwrap(), 7, 9, debug).unwrap();
        let v: serde_json::Value = serde_json::from_slice(&std::fs::read(&path).unwrap()).unwrap();
        assert_eq!(v["applied"]["max_concurrent_uni_streams"], "7");
        assert_eq!(v["applied"]["max_concurrent_bidi_streams"], "9");
        assert_eq!(v["requested"]["max_concurrent_uni_streams"], 7);
        assert_eq!(v["pid"], std::process::id());
        assert!(write_transport_attestation(&path, "127.0.0.1:1".parse().unwrap(), 7, 9, debug).is_err());
        std::fs::remove_file(&path).unwrap();
    }

    #[test]
    fn max_request_id_flag_overrides_default() {
        let cli = Cli::try_parse_from(["moq-relay-ietf", "--max-request-id", "7"]).unwrap();

        assert_eq!(cli.max_request_id, 7);
    }

    #[test]
    fn live_counters_are_opt_in_with_a_positive_period() {
        let default_cli = Cli::try_parse_from(["moq-relay-ietf"]).unwrap();
        assert!(default_cli.live_counters_out.is_none(), "off by default");
        assert_eq!(default_cli.live_counters_period_ms, 100);
        let on = Cli::try_parse_from(["moq-relay-ietf", "--live-counters-out", "/tmp/live.jsonl",
                                      "--live-counters-period-ms", "250"]).unwrap();
        assert_eq!(on.live_counters_out.as_deref(), Some(std::path::Path::new("/tmp/live.jsonl")));
        assert_eq!(on.live_counters_period_ms, 250);
        assert!(on.object_trace.is_none(), "independent of the object trace");
        assert!(Cli::try_parse_from(["moq-relay-ietf", "--live-counters-period-ms", "0"]).is_err());
    }

    #[test]
    fn data_priority_mapping_flag_is_explicit_and_validated() {
        let default_cli = Cli::try_parse_from(["moq-relay-ietf"]).unwrap();
        assert_eq!(
            default_cli.data_priority_mapping,
            DataPriorityMapping::LegacyV1
        );

        let v2 =
            Cli::try_parse_from(["moq-relay-ietf", "--data-priority-mapping", "moqt-v2"]).unwrap();
        assert_eq!(v2.data_priority_mapping, DataPriorityMapping::MoqtV2);
        assert!(Cli::try_parse_from(["moq-relay-ietf", "--data-priority-mapping", "v2"]).is_err());
    }
}
