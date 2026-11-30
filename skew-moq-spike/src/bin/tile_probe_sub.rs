//! `tile_probe_sub` — subscriber of the tile probe (P-T). NON-EVIDENCE probe
//! binary: the vibration track and the initial tile window before warm-up,
//! then the moving window; receive-level rows only (L1-R). Design:
//! `DESIGN_v2_PT.md` with `DESIGN_v2_PT_amendment_1.md`; interface:
//! `PT_interface.md` (Skew repository,
//! `analysis_workspace/20261130_testbed_groundwork/`).

#[path = "../tile_probe/mod.rs"]
mod tile_probe;

use std::net::SocketAddr;
use std::path::PathBuf;
use std::time::Duration;

use anyhow::{Context, Result};
use clap::Parser;
use moq_native_ietf::{quic, tls};
use moq_transport::coding::TrackNamespace;
use moq_transport::session::{DataPriorityMapping, Session, SessionConfig, Subscriber, Transport};
use skew_moq::now_us;
use url::Url;

use tile_probe::log::{js, LogSink};
use tile_probe::schedule::{
    check_ledger, ledger_value, safe_id, Arm, Plan, RunIdent, FROZEN_FRAMES, MAX_REQUEST_ID,
};
use tile_probe::trace::{ProbeTrace, Role};
use tile_probe::{
    close_and_summarise, establish_or_stop, monotonic_clock, run_subscriber, stop_on_signals, timeout_arg, Hooks, PhaseSource,
    SessionWatch,
    SubConfig, Topology, EXIT_INTERNAL, EXIT_LEDGER, EXIT_LOG, EXIT_OK, EXIT_USAGE, SUB_SCHEMA,
};

const BINARY: &str = "tile_probe_sub";

#[derive(Parser, Debug)]
#[command(name = "tile_probe_sub", about = "Tile probe (P-T) subscriber; non-evidence probe binary")]
struct Args {
    /// `relay` topology: URL of the relay to connect to.
    #[arg(long, conflicts_with = "listen")]
    relay: Option<Url>,
    /// `direct` topology: address to listen on; exactly one session is accepted.
    #[arg(long, requires_all = ["tls_cert", "tls_key"])]
    listen: Option<SocketAddr>,
    /// Certificate chain of the listener (`direct`).
    #[arg(long)]
    tls_cert: Option<PathBuf>,
    /// Private key of the listener (`direct`).
    #[arg(long)]
    tls_key: Option<PathBuf>,
    #[arg(long, value_enum)]
    topology: Topology,
    /// Run identifier; also the MoQ namespace. Letters, digits, `_`, `.`, `-`.
    #[arg(long)]
    run_id: String,
    #[arg(long)]
    batch_id: String,
    #[arg(long, value_enum)]
    arm: Arm,
    /// Planned frames. The frozen design is 1,200; any other value is
    /// stamped `frozen_length: false` in the meta row.
    #[arg(long, default_value_t = FROZEN_FRAMES)]
    frames: u64,
    /// The runner's ledger; compared with this binary's own schedule.
    #[arg(long, required_unless_present = "print_ledger")]
    ledger: Option<PathBuf>,
    /// Phase file the runner publishes after both endpoints are ready.
    #[arg(long, required_unless_present = "print_ledger")]
    phase_control: Option<PathBuf>,
    /// Subscriber log (JSON lines), create-only.
    #[arg(long, required_unless_present = "print_ledger")]
    out: Option<PathBuf>,
    /// Congestion controller of this endpoint (it sends control traffic only).
    #[arg(long, value_enum, default_value_t = quic::CongestionChoice::Bbr)]
    quic_cc: quic::CongestionChoice,
    /// Write a qlog into this existing directory (off when absent).
    #[arg(long)]
    qlog_dir: Option<PathBuf>,
    /// Bound for the session (accept or connect), for the namespace announce
    /// and for the acknowledgement of the initial subscriptions.
    #[arg(long, default_value_t = 30.0)]
    setup_timeout_s: f64,
    /// Bound for the phase file after the `ready` row.
    #[arg(long, default_value_t = 60.0)]
    phase_timeout_s: f64,
    /// Longest time between two flushes of the log.
    #[arg(long, default_value_t = 500, value_parser = clap::value_parser!(u64).range(10..=1000))]
    flush_ms: u64,
    /// Bound of the log queue in rows.
    #[arg(long, default_value_t = 262_144)]
    log_capacity: usize,
    /// Print the ledger this binary requires for (run, arm, frames) and exit.
    #[arg(long)]
    print_ledger: bool,
}

/// `direct`, step 1: bind the listener (the socket exists when this returns).
fn bind_direct(
    listen: SocketAddr,
    cert: PathBuf,
    key: PathBuf,
    quic_cc: quic::CongestionChoice,
    qlog_dir: Option<PathBuf>,
) -> Result<(quic::Endpoint, SocketAddr)> {
    let tls = tls::Args { cert: vec![cert], key: vec![key], disable_verify: true, ..Default::default() }.load()?;
    anyhow::ensure!(tls.server.is_some(), "--listen needs a usable certificate and key");
    let endpoint = quic::Endpoint::new(quic::Config::new(listen, qlog_dir, tls)?.with_congestion(quic_cc))?;
    let bound = endpoint.server.as_ref().context("the endpoint has no server side")?.local_addr()?;
    Ok((endpoint, bound))
}

/// `direct`, step 2: accept exactly one session and answer its SETUP.
async fn accept_one(mut endpoint: quic::Endpoint, config: SessionConfig) -> Result<(quic::Endpoint, Session, Subscriber)> {
    let server = endpoint.server.as_mut().context("the endpoint has no server side")?;
    let (session, _cid, transport): (web_transport::Session, String, Transport) =
        server.accept().await.context("no inbound session")?;
    let (session, _publisher, subscriber) = Session::accept_with_config(session, None, transport, config).await?;
    let subscriber = subscriber.context("the peer did not take the publisher role")?;
    Ok((endpoint, session, subscriber))
}

/// `relay`: connect out, send SETUP.
async fn connect_relay(
    relay: Url,
    quic_cc: quic::CongestionChoice,
    qlog_dir: Option<PathBuf>,
    config: SessionConfig,
) -> Result<(quic::Endpoint, Session, Subscriber)> {
    let tls = tls::Args { disable_verify: true, ..Default::default() }.load()?;
    let bind: SocketAddr = "[::]:0".parse().expect("constant address");
    let client_qlog = qlog_dir.is_some();
    let endpoint = quic::Endpoint::new(
        quic::Config::new(bind, qlog_dir, tls)?.with_congestion(quic_cc).with_client_qlog(client_qlog),
    )?;
    let (session, _cid, transport) = endpoint.client.connect(&relay, None).await?;
    let (session, _publisher, subscriber) = Session::connect_with_config(session, None, transport, config).await?;
    Ok((endpoint, session, subscriber))
}

fn end_row(sink: &LogSink, cause: &str, detail: &str, code: i32) {
    sink.row_flush(format!(
        "{{\"k\":\"end\",\"t\":{},\"cause\":\"{cause}\",\"detail\":{},\"exit_code\":{code}}}",
        now_us(),
        js(detail)
    ));
}

/// What the binary itself refuses of its arguments, before any log exists:
/// identifiers, the topology against the address flags, the frame count and
/// the two time-outs.
struct Checked {
    plan: Plan,
    setup: Duration,
    phase: Duration,
}

fn checked(args: &Args) -> Result<Checked> {
    anyhow::ensure!(
        safe_id(&args.run_id) && safe_id(&args.batch_id),
        "--run-id and --batch-id take letters, digits, '_', '.', '-' (at most 128)"
    );
    if !args.print_ledger {
        match args.topology {
            Topology::Direct => anyhow::ensure!(
                args.listen.is_some() && args.relay.is_none(),
                "--topology direct needs --listen with --tls-cert and --tls-key (and no --relay)"
            ),
            Topology::Relay => anyhow::ensure!(
                args.relay.is_some() && args.listen.is_none(),
                "--topology relay needs --relay (and no --listen)"
            ),
        }
    }
    Ok(Checked {
        plan: Plan::frozen(args.arm, args.frames)?,
        setup: timeout_arg("--setup-timeout-s", args.setup_timeout_s)?,
        phase: timeout_arg("--phase-timeout-s", args.phase_timeout_s)?,
    })
}

async fn run() -> Result<i32> {
    let args = Args::parse();
    // Arguments the binary itself refuses are usage errors (exit 2, no log).
    let Checked { plan, setup, phase: phase_timeout } = match checked(&args) {
        Ok(checked) => checked,
        Err(error) => {
            eprintln!("[tile-sub] usage: {error:#}");
            return Ok(EXIT_USAGE);
        }
    };
    let ident = RunIdent {
        batch_id: args.batch_id.clone(),
        run_id: args.run_id.clone(),
        topology: args.topology.as_str().to_string(),
        arm: args.arm.as_str().to_string(),
    };
    if args.print_ledger {
        println!("{}", serde_json::to_string(&ledger_value(&plan, &ident))?);
        return Ok(EXIT_OK);
    }
    let out = args.out.clone().context("--out is required")?;
    let ledger_path = args.ledger.clone().context("--ledger is required")?;
    let phase_path = args.phase_control.clone().context("--phase-control is required")?;

    let sink = match LogSink::create(&out, args.log_capacity, Duration::from_millis(args.flush_ms)) {
        Ok(sink) => sink,
        Err(error) => {
            eprintln!("[tile-sub] cannot create the log {}: {error}", out.display());
            return Ok(EXIT_LOG);
        }
    };
    let argv: Vec<String> = std::env::args().collect();
    let ledger = std::fs::read(&ledger_path)
        .with_context(|| format!("read the ledger {}", ledger_path.display()))
        .and_then(|bytes| check_ledger(&bytes, &plan, &ident));
    sink.row_flush(format!(
        "{{\"k\":\"meta\",\"schema\":\"{SUB_SCHEMA}\",\"t\":{},\"evidence_class\":\"non-evidence probe\",\"run_id\":{},\"batch_id\":{},\"topology\":\"{}\",\"arm\":\"{}\",\"frozen_length\":{},\"subscribed\":{},\"universe\":{},\"step\":{},\"frames\":{},\"warmup_frames\":{},\"switches\":{},\"tile_filler_bytes\":{},\"pc_rate_hz\":{},\"haptic_rate_hz\":{},\"data_priority_mapping\":\"moqt-v2\",\"max_request_id\":{MAX_REQUEST_ID},\"delivery_timeout\":null,\"start_filter\":null,\"quic_cc\":\"{}\",\"qlog_dir\":{},\"relay\":{},\"listen\":{},\"namespace\":{},\"ledger\":{},\"ledger_sha256\":{},\"phase_control\":{},\"flush_ms\":{},\"log_capacity\":{},\"pid\":{},\"argv\":{},\"clock\":\"CLOCK_MONOTONIC microseconds\",\"pkg_version\":\"{}\"}}",
        now_us(),
        js(&args.run_id),
        js(&args.batch_id),
        ident.topology,
        ident.arm,
        args.frames == FROZEN_FRAMES,
        plan.subscribed,
        plan.universe,
        plan.step,
        plan.frames,
        plan.warmup_frames,
        plan.switches(),
        plan.tile_bytes,
        plan.pc_rate_hz,
        plan.haptic_rate_hz,
        args.quic_cc,
        args.qlog_dir.as_ref().map(|dir| js(&dir.display().to_string())).unwrap_or_else(|| "null".to_string()),
        args.relay.as_ref().map(|url| js(url.as_str())).unwrap_or_else(|| "null".to_string()),
        args.listen.map(|addr| js(&addr.to_string())).unwrap_or_else(|| "null".to_string()),
        js(&args.run_id),
        js(&ledger_path.display().to_string()),
        ledger.as_ref().map(|sha| js(sha)).unwrap_or_else(|_| "null".to_string()),
        js(&phase_path.display().to_string()),
        args.flush_ms,
        args.log_capacity,
        std::process::id(),
        serde_json::to_string(&argv).unwrap_or_else(|_| "[]".to_string()),
        env!("CARGO_PKG_VERSION"),
    ));
    if let Err(error) = &ledger {
        let detail = format!("{error:#}");
        eprintln!("[tile-sub] ledger refused: {detail}");
        end_row(&sink, "ledger_mismatch", &detail, EXIT_LEDGER);
        return Ok(close_and_summarise(BINARY, &sink, "ledger_mismatch", EXIT_LEDGER, &detail, "null"));
    }

    let trace = ProbeTrace::new(Role::Subscriber, sink.clone());
    let stop = match trace.install().and_then(|()| stop_on_signals()) {
        Ok(stop) => stop,
        Err(error) => {
            let detail = format!("{error:#}");
            eprintln!("[tile-sub] {detail}");
            end_row(&sink, "internal_error", &detail, EXIT_INTERNAL);
            return Ok(close_and_summarise(BINARY, &sink, "internal_error", EXIT_INTERNAL, &detail, "null"));
        }
    };
    let config = SessionConfig { max_request_id: MAX_REQUEST_ID, data_priority_mapping: DataPriorityMapping::MoqtV2 };

    // The session, bounded, and ended at once by a stop signal. In `direct`
    // the `listening` row is written only after the socket was bound.
    let establish = async {
        match args.topology {
            Topology::Direct => {
                let listen = args.listen.context("--listen is required")?;
                let cert = args.tls_cert.clone().context("--tls-cert is required")?;
                let key = args.tls_key.clone().context("--tls-key is required")?;
                let (endpoint, bound) =
                    bind_direct(listen, cert, key, args.quic_cc, args.qlog_dir.clone()).context("bind the listener")?;
                sink.row_flush(format!(
                    "{{\"k\":\"listening\",\"t\":{},\"addr\":{}}}",
                    now_us(),
                    js(&bound.to_string())
                ));
                accept_one(endpoint, config).await.context("accept the session")
            }
            Topology::Relay => {
                let relay = args.relay.clone().context("--relay is required")?;
                connect_relay(relay, args.quic_cc, args.qlog_dir.clone(), config).await.context("connect to the relay")
            }
        }
    };
    let (_endpoint, session, subscriber) = match establish_or_stop(&stop, setup, establish).await {
        Ok(parts) => parts,
        Err((cause, detail)) => {
            eprintln!("[tile-sub] {detail}");
            end_row(&sink, cause.as_str(), &detail, cause.exit_code());
            return Ok(close_and_summarise(BINARY, &sink, cause.as_str(), cause.exit_code(), &detail, "null"));
        }
    };
    sink.row(format!(
        "{{\"k\":\"session\",\"t\":{},\"role\":\"{}\"}}",
        now_us(),
        if args.topology == Topology::Direct { "server" } else { "client" }
    ));
    let watch = SessionWatch::spawn(session);

    let cfg = SubConfig {
        ident,
        plan: plan.clone(),
        namespace: TrackNamespace::from_utf8_path(&args.run_id),
        phase: PhaseSource::File { path: phase_path, timeout: phase_timeout },
        answer_namespace: args.topology == Topology::Direct,
        setup_timeout: setup,
        linger: Duration::from_millis(300),
        clock: monotonic_clock(),
        hooks: Hooks::default(),
    };
    let report = run_subscriber(cfg, subscriber, watch, stop, sink.clone(), Some(trace)).await;
    // Exit status and summary line come from the close of the log itself.
    Ok(close_and_summarise(BINARY, &sink, report.cause.as_str(), report.cause.exit_code(), &report.detail, &report.json()))
}

#[tokio::main]
async fn main() {
    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| tracing_subscriber::EnvFilter::new("warn")),
        )
        .with_writer(std::io::stderr)
        .init();
    let code = match run().await {
        Ok(code) => code,
        Err(error) => {
            eprintln!("[tile-sub] internal error: {error:#}");
            EXIT_INTERNAL
        }
    };
    std::process::exit(code);
}

#[cfg(test)]
mod tests {
    use super::*;
    use clap::CommandFactory;

    fn fixture(name: &str) -> PathBuf {
        PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../moq-relay-ietf/tests/fixtures").join(name)
    }

    /// `direct`: the socket is bound before the `listening` row can be
    /// written, and a stop during the wait for the publisher ends that wait
    /// at once (no peer ever connects here).
    #[tokio::test]
    async fn the_listener_is_bound_before_the_accept_and_a_stop_ends_the_wait() {
        let (endpoint, bound) = bind_direct(
            "127.0.0.1:0".parse().unwrap(),
            fixture("localhost-test-only.crt"),
            fixture("localhost-test-only.key"),
            quic::CongestionChoice::Bbr,
            None,
        )
        .expect("bind");
        assert_ne!(bound.port(), 0, "the row carries the real port");
        assert!(std::net::UdpSocket::bind(bound).is_err(), "the address is taken: the socket exists");
        // An address that is taken is a set-up failure, not a `listening` row.
        let taken = bind_direct(
            bound,
            fixture("localhost-test-only.crt"),
            fixture("localhost-test-only.key"),
            quic::CongestionChoice::Bbr,
            None,
        );
        assert!(taken.is_err(), "a second listener on the same address is refused");

        let (stop_tx, stop) = tokio::sync::watch::channel(false);
        let config = SessionConfig { max_request_id: MAX_REQUEST_ID, data_priority_mapping: DataPriorityMapping::MoqtV2 };
        let waiting = tokio::spawn(async move {
            establish_or_stop(&stop, Duration::from_secs(20), accept_one(endpoint, config)).await.map(|_| ())
        });
        tokio::time::sleep(Duration::from_millis(50)).await;
        assert!(!waiting.is_finished(), "no peer: the accept is still waiting");
        stop_tx.send(true).unwrap();
        let ended = tokio::time::timeout(Duration::from_secs(5), waiting).await.expect("ended by the stop").unwrap();
        assert_eq!(ended.err().map(|(cause, _)| cause), Some(tile_probe::EndCause::Stopped));
    }

    #[test]
    fn cli_is_consistent_for_both_topologies() {
        Args::command().debug_assert();
        let direct = Args::try_parse_from([
            "tile_probe_sub", "--listen", "10.203.2.2:4443", "--tls-cert", "c.crt", "--tls-key", "c.key", "--topology",
            "direct", "--run-id", "pt-run-1", "--batch-id", "pt-batch", "--arm", "w32", "--ledger", "ledger.json",
            "--phase-control", "phase.json", "--out", "sub.jsonl",
        ])
        .unwrap();
        assert_eq!((direct.run_id.as_str(), direct.frames), ("pt-run-1", 1_200));
        let relay = Args::try_parse_from([
            "tile_probe_sub", "--relay", "https://10.203.2.1:4443", "--topology", "relay", "--run-id", "r", "--batch-id",
            "b", "--arm", "s16", "--ledger", "l", "--phase-control", "p", "--out", "o",
        ])
        .unwrap();
        assert!(relay.listen.is_none() && relay.relay.is_some());
        assert!(checked(&relay).is_ok() && checked(&direct).is_ok());
        // F08: a time-out that is no usable duration is a usage error of the
        // binary (exit 2 before the log exists), not a panic afterwards.
        for flag in ["--setup-timeout-s", "--phase-timeout-s"] {
            for value in ["NaN", "inf", "-1", "0", "1e300", "86401"] {
                // `--flag=value`: the form in which clap also takes a negative number.
                let pair = format!("{flag}={value}");
                let args = Args::try_parse_from([
                    "tile_probe_sub", "--relay", "https://10.203.2.1:4443", "--topology", "relay", "--run-id", "r",
                    "--batch-id", "b", "--arm", "s16", "--ledger", "l", "--phase-control", "p", "--out", "o", pair.as_str(),
                ])
                .expect("clap takes the value");
                let error = checked(&args).err().unwrap_or_else(|| panic!("{flag} {value} must be refused"));
                assert!(format!("{error:#}").contains(flag), "{error:#}");
            }
        }
        // A topology that disagrees with the address flags is refused the same way.
        let crossed = Args::try_parse_from([
            "tile_probe_sub", "--relay", "https://10.203.2.1:4443", "--topology", "direct", "--run-id", "r", "--batch-id",
            "b", "--arm", "s16", "--ledger", "l", "--phase-control", "p", "--out", "o",
        ])
        .unwrap();
        assert!(checked(&crossed).is_err());
        // A listener without its certificate, and both a listener and a relay, are refused.
        assert!(Args::try_parse_from([
            "tile_probe_sub", "--listen", "10.203.2.2:4443", "--topology", "direct", "--run-id", "r", "--batch-id", "b",
            "--arm", "s16", "--ledger", "l", "--phase-control", "p", "--out", "o",
        ])
        .is_err());
        assert!(Args::try_parse_from([
            "tile_probe_sub", "--listen", "10.203.2.2:4443", "--tls-cert", "c", "--tls-key", "k", "--relay",
            "https://10.203.2.1:4443", "--topology", "direct", "--run-id", "r", "--batch-id", "b", "--arm", "s16",
            "--ledger", "l", "--phase-control", "p", "--out", "o",
        ])
        .is_err());
    }
}
