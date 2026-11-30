//! `tile_probe_pub` — publisher of the tile probe (P-T). NON-EVIDENCE probe
//! binary: subscription-scoped tile tracks `pc-t000..` and the vibration
//! track `haptic`, written by two clocks. Design: `DESIGN_v2_PT.md` with
//! `DESIGN_v2_PT_amendment_1.md`; interface: `PT_interface.md` (Skew
//! repository, `analysis_workspace/20261130_testbed_groundwork/`).

#[path = "../tile_probe/mod.rs"]
mod tile_probe;

use std::net::SocketAddr;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use anyhow::{Context, Result};
use clap::Parser;
use moq_native_ietf::{quic, tls};
use moq_transport::coding::TrackNamespace;
use moq_transport::session::{DataPriorityMapping, Session, SessionConfig};
use skew_moq::now_us;
use url::Url;

use tile_probe::log::{js, LogSink};
use tile_probe::schedule::{
    check_ledger, ledger_value, safe_id, sha256_hex, Arm, Plan, RunIdent, FROZEN_FRAMES, HAPTIC_PRIORITY,
    MAX_REQUEST_ID, PC_PRIORITY, PC_TIER,
};
use tile_probe::trace::{ProbeTrace, Role};
use tile_probe::{
    close_and_summarise, establish_or_stop, run_publisher, stop_on_signals, timeout_arg, Hooks, PhaseSource, PubConfig,
    SessionWatch, Topology, EXIT_INTERNAL, EXIT_LEDGER, EXIT_LOG, EXIT_OK, EXIT_SETUP, EXIT_USAGE, PUB_SCHEMA,
};

const BINARY: &str = "tile_probe_pub";

#[derive(Parser, Debug)]
#[command(name = "tile_probe_pub", about = "Tile probe (P-T) publisher; non-evidence probe binary")]
struct Args {
    /// URL to connect to: the subscriber's listener (`direct`) or the relay (`relay`).
    #[arg(long, required_unless_present = "print_ledger")]
    relay: Option<Url>,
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
    /// The registered vibration waveform (8 kHz, mono, 16 bit).
    #[arg(long, required_unless_present = "print_ledger")]
    haptic_wav: Option<PathBuf>,
    /// The runner's ledger; compared with this binary's own schedule.
    #[arg(long, required_unless_present = "print_ledger")]
    ledger: Option<PathBuf>,
    /// Phase file the runner publishes after both endpoints are ready.
    #[arg(long, required_unless_present = "print_ledger")]
    phase_control: Option<PathBuf>,
    /// Publisher log (JSON lines), create-only.
    #[arg(long, required_unless_present = "print_ledger")]
    out: Option<PathBuf>,
    /// Congestion controller of this endpoint.
    #[arg(long, value_enum, default_value_t = quic::CongestionChoice::Bbr)]
    quic_cc: quic::CongestionChoice,
    /// Write a client qlog into this existing directory (off when absent).
    #[arg(long)]
    qlog_dir: Option<PathBuf>,
    /// Bound for connecting and for the answer to PUBLISH_NAMESPACE.
    #[arg(long, default_value_t = 30.0)]
    setup_timeout_s: f64,
    /// Bound for the phase file after the namespace was answered.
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

async fn connect(
    relay: &Url,
    quic_cc: quic::CongestionChoice,
    qlog_dir: Option<PathBuf>,
) -> Result<(quic::Endpoint, web_transport::Session, moq_transport::session::Transport)> {
    let tls = tls::Args { disable_verify: true, ..Default::default() }.load()?;
    let bind: SocketAddr = "[::]:0".parse().expect("constant address");
    let client_qlog = qlog_dir.is_some();
    let config = quic::Config::new(bind, qlog_dir, tls)?.with_congestion(quic_cc).with_client_qlog(client_qlog);
    let endpoint = quic::Endpoint::new(config)?;
    let (session, _cid, transport) = endpoint.client.connect(relay, None).await?;
    Ok((endpoint, session, transport))
}

fn end_row(sink: &LogSink, cause: &str, detail: &str, code: i32) {
    sink.row_flush(format!(
        "{{\"k\":\"end\",\"t\":{},\"cause\":\"{cause}\",\"detail\":{},\"exit_code\":{code}}}",
        now_us(),
        js(detail)
    ));
}

/// What the binary itself refuses of its arguments, before any log exists:
/// identifiers, the frame count and the two time-outs.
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
            eprintln!("[tile-pub] usage: {error:#}");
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
    let relay = args.relay.clone().context("--relay is required")?;
    let out = args.out.clone().context("--out is required")?;
    let ledger_path = args.ledger.clone().context("--ledger is required")?;
    let phase_path = args.phase_control.clone().context("--phase-control is required")?;
    let wav_path = args.haptic_wav.clone().context("--haptic-wav is required")?;

    let sink = match LogSink::create(&out, args.log_capacity, Duration::from_millis(args.flush_ms)) {
        Ok(sink) => sink,
        Err(error) => {
            eprintln!("[tile-pub] cannot create the log {}: {error}", out.display());
            return Ok(EXIT_LOG);
        }
    };
    let argv: Vec<String> = std::env::args().collect();
    let ledger = std::fs::read(&ledger_path)
        .with_context(|| format!("read the ledger {}", ledger_path.display()))
        .and_then(|bytes| check_ledger(&bytes, &plan, &ident));
    let wav = std::fs::read(&wav_path)
        .with_context(|| format!("read the waveform {}", wav_path.display()))
        .map(|bytes| sha256_hex(&bytes));
    sink.row_flush(format!(
        "{{\"k\":\"meta\",\"schema\":\"{PUB_SCHEMA}\",\"t\":{},\"evidence_class\":\"non-evidence probe\",\"run_id\":{},\"batch_id\":{},\"topology\":\"{}\",\"arm\":\"{}\",\"frozen_length\":{},\"subscribed\":{},\"universe\":{},\"step\":{},\"frames\":{},\"warmup_frames\":{},\"tile_filler_bytes\":{},\"pc_rate_hz\":{},\"haptic_rate_hz\":{},\"pc_priority\":{PC_PRIORITY},\"haptic_priority\":{HAPTIC_PRIORITY},\"pc_tier\":{PC_TIER},\"data_priority_mapping\":\"moqt-v2\",\"max_request_id\":{MAX_REQUEST_ID},\"quic_cc\":\"{}\",\"qlog_dir\":{},\"relay\":{},\"namespace\":{},\"ledger\":{},\"ledger_sha256\":{},\"haptic_wav\":{},\"haptic_wav_sha256\":{},\"phase_control\":{},\"flush_ms\":{},\"log_capacity\":{},\"pid\":{},\"argv\":{},\"clock\":\"CLOCK_MONOTONIC microseconds\",\"pkg_version\":\"{}\"}}",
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
        plan.tile_bytes,
        plan.pc_rate_hz,
        plan.haptic_rate_hz,
        args.quic_cc,
        args.qlog_dir.as_ref().map(|dir| js(&dir.display().to_string())).unwrap_or_else(|| "null".to_string()),
        js(relay.as_str()),
        js(&args.run_id),
        js(&ledger_path.display().to_string()),
        ledger.as_ref().map(|sha| js(sha)).unwrap_or_else(|_| "null".to_string()),
        js(&wav_path.display().to_string()),
        wav.as_ref().map(|sha| js(sha)).unwrap_or_else(|_| "null".to_string()),
        js(&phase_path.display().to_string()),
        args.flush_ms,
        args.log_capacity,
        std::process::id(),
        serde_json::to_string(&argv).unwrap_or_else(|_| "[]".to_string()),
        env!("CARGO_PKG_VERSION"),
    ));
    if let Err(error) = &ledger {
        let detail = format!("{error:#}");
        eprintln!("[tile-pub] ledger refused: {detail}");
        end_row(&sink, "ledger_mismatch", &detail, EXIT_LEDGER);
        return Ok(close_and_summarise(BINARY, &sink, "ledger_mismatch", EXIT_LEDGER, &detail, "null"));
    }
    let pcm = match skew_moq::load_haptic_pcm(&wav_path.display().to_string()) {
        Ok(pcm) => Arc::new(pcm),
        Err(error) => {
            let detail = format!("waveform: {error:#}");
            eprintln!("[tile-pub] {detail}");
            end_row(&sink, "setup_failed", &detail, EXIT_SETUP);
            return Ok(close_and_summarise(BINARY, &sink, "setup_failed", EXIT_SETUP, &detail, "null"));
        }
    };

    let trace = ProbeTrace::new(Role::Publisher, sink.clone());
    let stop = match trace.install().and_then(|()| stop_on_signals()) {
        Ok(stop) => stop,
        Err(error) => {
            let detail = format!("{error:#}");
            eprintln!("[tile-pub] {detail}");
            end_row(&sink, "internal_error", &detail, EXIT_INTERNAL);
            return Ok(close_and_summarise(BINARY, &sink, "internal_error", EXIT_INTERNAL, &detail, "null"));
        }
    };
    let config = SessionConfig { max_request_id: MAX_REQUEST_ID, data_priority_mapping: DataPriorityMapping::MoqtV2 };

    // Connection and SETUP, bounded, and ended at once by a stop signal.
    let establish = async {
        let (endpoint, transport_session, transport) = connect(&relay, args.quic_cc, args.qlog_dir.clone())
            .await
            .context("connect")?;
        let (session, publisher, _subscriber) =
            Session::connect_with_config(transport_session, None, transport, config).await.context("SETUP")?;
        Ok::<_, anyhow::Error>((endpoint, session, publisher))
    };
    let (_endpoint, session, publisher) = match establish_or_stop(&stop, setup, establish).await {
        Ok(parts) => parts,
        Err((cause, detail)) => {
            eprintln!("[tile-pub] {detail}");
            end_row(&sink, cause.as_str(), &detail, cause.exit_code());
            return Ok(close_and_summarise(BINARY, &sink, cause.as_str(), cause.exit_code(), &detail, "null"));
        }
    };
    sink.row(format!("{{\"k\":\"session\",\"t\":{},\"role\":\"client\"}}", now_us()));
    let watch = SessionWatch::spawn(session);

    let cfg = PubConfig {
        ident,
        plan: plan.clone(),
        namespace: TrackNamespace::from_utf8_path(&args.run_id),
        haptic_pcm: pcm,
        phase: PhaseSource::File { path: phase_path, timeout: phase_timeout },
        setup_timeout: setup,
        // Close what is still live 5 s after the end of the content (t0 + 45 s).
        end_grace_us: 5_000_000,
        linger: Duration::from_millis(300),
        hooks: Hooks::default(),
    };
    let report = run_publisher(cfg, publisher, watch, stop, sink.clone(), Some(trace)).await;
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
            eprintln!("[tile-pub] internal error: {error:#}");
            EXIT_INTERNAL
        }
    };
    std::process::exit(code);
}

#[cfg(test)]
mod tests {
    use super::*;
    use clap::CommandFactory;

    /// F08: clap accepts any `f64`; a value that is no usable duration is
    /// refused by the binary before the log is created (exit 2), not by a
    /// panic afterwards.
    #[test]
    fn time_out_flags_that_are_no_duration_are_usage_errors() {
        // `--flag=value`: the form in which clap also takes a negative number.
        let with = |flag: &str, value: &str| {
            let pair = format!("{flag}={value}");
            Args::try_parse_from([
                "tile_probe_pub", "--relay", "https://10.203.2.2:4443", "--topology", "direct", "--run-id", "r", "--batch-id",
                "b", "--arm", "w16", "--haptic-wav", "h.wav", "--ledger", "l", "--phase-control", "p", "--out", "o",
                pair.as_str(),
            ])
            .expect("clap takes the value")
        };
        for flag in ["--setup-timeout-s", "--phase-timeout-s"] {
            for value in ["NaN", "inf", "-inf", "-1", "0", "1e-12", "1e300", "86400.5"] {
                let error = checked(&with(flag, value)).err().unwrap_or_else(|| panic!("{flag} {value} must be refused"));
                assert!(format!("{error:#}").contains(flag), "{error:#}");
            }
            for value in ["0.5", "30", "86400"] {
                assert!(checked(&with(flag, value)).is_ok(), "{flag} {value}");
            }
        }
        let good = checked(&with("--setup-timeout-s", "2.5")).unwrap();
        assert_eq!((good.setup, good.phase), (Duration::from_millis(2_500), Duration::from_secs(60)));
    }

    #[test]
    fn cli_is_consistent_and_run_id_is_a_literal_argument() {
        Args::command().debug_assert();
        let args = Args::try_parse_from([
            "tile_probe_pub", "--relay", "https://10.203.2.2:4443", "--topology", "direct", "--run-id", "pt-run-1",
            "--batch-id", "pt-batch", "--arm", "w16", "--haptic-wav", "h.wav", "--ledger", "ledger.json",
            "--phase-control", "phase.json", "--out", "pub.jsonl",
        ])
        .unwrap();
        assert_eq!(args.run_id, "pt-run-1");
        assert_eq!(args.frames, 1_200);
        assert_eq!(args.quic_cc, quic::CongestionChoice::Bbr);
        assert!(Args::try_parse_from(["tile_probe_pub", "--topology", "direct", "--run-id", "r", "--batch-id", "b", "--arm", "s1"]).is_err());
        let print = Args::try_parse_from([
            "tile_probe_pub", "--topology", "relay", "--run-id", "r", "--batch-id", "b", "--arm", "s64", "--print-ledger",
        ])
        .unwrap();
        assert!(print.print_ledger && print.relay.is_none());
        assert!(checked(&print).is_ok());
        assert!(Args::try_parse_from([
            "tile_probe_pub", "--topology", "relay", "--run-id", "r", "--batch-id", "b", "--arm", "s3", "--print-ledger",
        ])
        .is_err());
    }
}
