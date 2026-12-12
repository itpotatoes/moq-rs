// SPDX-License-Identifier: MIT OR Apache-2.0

//! Opt-in MV-A loopback relay. One run owns the declarations, upstream
//! identities, deadline queue and audit stream. No process-global observer.
mod audit;
mod policy;
mod registry;
#[cfg(test)]
mod tests;

use std::{
    collections::HashMap,
    fs::File,
    path::PathBuf,
    sync::{Arc, Mutex},
};

use anyhow::{ensure, Context};
use clap::ValueEnum;
use moq_transport::coding::TrackNamespace;
use serde::Deserialize;
use tokio::sync::Notify;

use audit::Audit;
use policy::{reference, Pending, LIFETIME_US};
use registry::Registry;
pub(crate) use registry::ViewerSession;

const TRACKS: [&str; 4] = ["tick", "pc0", "pc1", "pc2"];
const VIEWERS: usize = 8;

#[derive(Clone, Copy, ValueEnum, PartialEq)]
enum Policy {
    Pass,
    Pf,
}

#[derive(clap::Args, Clone)]
pub struct MvArgs {
    /// Enable the MV-A loopback relay and create relay_audit.jsonl here.
    #[arg(long, requires_all = ["mv_run_id", "mv_namespace", "mv_t0_us", "mv_policy",
                                 "mv_fixture", "mv_expect_viewers"])]
    mv_run_dir: Option<PathBuf>,
    /// Run identity shared with fixture.json and the endpoints.
    #[arg(long, requires = "mv_run_dir")]
    mv_run_id: Option<String>,
    /// Single local namespace for the four live tracks.
    #[arg(long, requires = "mv_run_dir")]
    mv_namespace: Option<String>,
    /// Absolute CLOCK_MONOTONIC epoch in microseconds.
    #[arg(long, requires = "mv_run_dir")]
    mv_t0_us: Option<u64>,
    /// Pass all copies or apply per-viewer fixture predictions.
    #[arg(long, requires = "mv_run_dir", value_enum)]
    mv_policy: Option<Policy>,
    /// JSON fixture with run_id and a list of prediction entries.
    #[arg(long, requires = "mv_run_dir")]
    mv_fixture: Option<PathBuf>,
    /// Number of fully subscribed viewers required for mv_ready (1–8).
    #[arg(long, requires = "mv_run_dir", value_parser = clap::value_parser!(u8).range(1..=8))]
    mv_expect_viewers: Option<u8>,
}

#[derive(Deserialize)]
struct Fixture {
    run_id: String,
    entries: Vec<Entry>,
}

#[derive(Deserialize)]
struct Entry {
    track: String,
    frame: u32,
    pred_offset_us: i64,
}

#[derive(Deserialize)]
struct Plan {
    run_id: String,
    frames: u32,
    fps: u32,
    tick_hz: u32,
}

struct Config {
    frames: u64,
    pending_per_track: usize,
    namespace: TrackNamespace,
    viewers: usize,
    t0_us: u64,
    policy: Policy,
    // Absolute predictions. No dependence on the object arrival clock.
    forecast: HashMap<(&'static str, u64), u64>,
}

impl MvArgs {
    pub fn start(&self) -> anyhow::Result<Option<Arc<Run>>> {
        let Some(dir) = &self.mv_run_dir else {
            return Ok(None);
        };
        let run_id = self.mv_run_id.as_deref().context("missing mv-run-id")?;
        let ns = self.mv_namespace.as_deref().context("missing mv-namespace")?;
        ensure!(!run_id.is_empty() && !ns.is_empty(), "empty MV identity");
        let t0_us = self.mv_t0_us.context("missing mv-t0-us")?;
        let max_epoch = u64::MAX - reference(0, u32::MAX.into(), 30) - LIFETIME_US;
        ensure!(t0_us <= max_epoch, "MV epoch overflows frame clock");
        let plan: Plan = serde_json::from_reader(File::open(dir.join("plan.json"))
            .context("read MV opportunity horizon")?)?;
        ensure!(plan.run_id == run_id && plan.fps == 30 && plan.tick_hz == 90
            && plan.frames > 0 && plan.frames.checked_mul(3).is_some(), "invalid MV plan");
        let fixture: Fixture = serde_json::from_reader(File::open(
            self.mv_fixture.as_ref().context("missing mv-fixture")?,
        )?)?;
        ensure!(fixture.run_id == run_id, "fixture run_id mismatch");
        let mut forecast = HashMap::new();
        for entry in fixture.entries {
            let track = match entry.track.as_str() {
                "pc1" => "pc1",
                "pc2" => "pc2",
                _ => anyhow::bail!("fixture track must be pc1 or pc2"),
            };
            let frame = u64::from(entry.frame);
            let pred_us = reference(t0_us, frame, 30)
                .checked_add_signed(entry.pred_offset_us)
                .context("invalid predicted arrival")?;
            ensure!(forecast.insert((track, frame), pred_us).is_none(),
                    "duplicate fixture entry");
        }
        let config = Config {
            frames: plan.frames.into(),
            // Largest number of plan releases in a closed lifetime window.
            // Before t0 or with future input, exceeding it is a local error.
            pending_per_track: (plan.frames as usize)
                .min((1 + u64::from(plan.fps) * LIFETIME_US / 1_000_000) as usize),
            namespace: TrackNamespace::from_utf8_path(ns),
            viewers: self.mv_expect_viewers.context("missing mv-expect-viewers")?.into(),
            t0_us,
            policy: self.mv_policy.context("missing mv-policy")?,
            forecast,
        };
        let audit = Audit::open(dir, run_id)?;
        Ok(Some(Arc::new(Run {
            config,
            state: Mutex::new(State {
                registry: Registry::default(),
                pending: Pending::default(),
                audit,
            }),
            wake: Notify::new(),
            accepting: Default::default(),
        })))
    }
}

pub struct Run {
    config: Config,
    state: Mutex<State>,
    wake: Notify,
    accepting: [tokio::sync::Mutex<()>; VIEWERS],
}

// The relay and timer only hold this lock for in-memory bookkeeping and
// try_send. The file writer never acquires it.
struct State {
    registry: Registry,
    pending: Pending,
    audit: Audit,
}

impl Run {
    /// The native MV endpoints use the pinned Quinn profile in
    /// moq-native-ietf/src/quic/telemetry.rs (AppliedTransport). The public
    /// session API does not expose negotiated peer parameters. Preserve that
    /// distinction and accept an explicit peer report for the only override
    /// available in quic::Config. This metadata never changes transport policy.
    pub(crate) fn session_limits(&self, session: u64, url: &url::Url) {
        let mut reports = url.query_pairs().filter(|(key, _)| key == "mv_initial_max_streams_uni");
        let uni = match (reports.next(), reports.next()) {
            (None, _) => Some((100, "mv_a_default")),
            (Some((_, value)), None) => value.parse::<u32>().ok().map(|n| (n, "connect_report")),
            _ => None,
        };
        self.state.lock().unwrap().audit.emit(audit::Event::MvSessionLimits {
            session,
            initial_max_streams_uni: uni.map(|(value, _)| value),
            initial_max_streams_bidi: 100,
            initial_max_data: (1_u64 << 62) - 1,
            initial_max_stream_data_uni: 1_250_000,
            initial_max_stream_data_bidi_local: 1_250_000,
            initial_max_stream_data_bidi_remote: 1_250_000,
            send_window: 10_000_000,
            peer_uni_source: uni.map_or("invalid_report", |(_, source)| source),
            profile: "mv_a_quinn_0.11.9",
            peer_limits_observed: false,
        });
    }

    /// Called once, after dropping the relay and all its in-task futures.
    pub fn finish(&self) -> anyhow::Result<()> {
        let mut state = self.state.lock().unwrap();
        state.expire(audit::now_us(), true);
        state.audit.finish()
    }
}
