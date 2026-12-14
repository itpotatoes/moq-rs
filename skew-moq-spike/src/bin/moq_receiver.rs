// moq_receiver — MoQ naive B1 subscriber (L1: t_play = t_recv).
//
// Subscribes to both tracks (pc, haptic) on namespace == run_id via the relay,
// reads each object, parses the 32B header, and logs an rx record with
// t_recv = t_play (arrival) and t_gen (from the header) for the D metrics.
// Each MoQ object is one complete message, so no byte reassembly is needed.

use std::collections::HashMap;
use std::net::SocketAddr;
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use anyhow::{bail, Context, Result};
use bytes::Bytes;
use clap::Parser;
use moq_native_ietf::{quic, tls};
use moq_transport::{
    coding::{KeyValuePairs, TrackNamespace},
    message::SubscriptionFilter,
    serve::{Track, TrackReader, TrackReaderMode, Tracks},
    session::{
        DataPriorityMapping, PublishedNamespace, Session, SessionConfig, SessionError, Subscribe,
        Subscriber,
    },
};
use std::process::Stdio;
use tokio::io::AsyncWriteExt;
use tokio::process::Command;
use tokio::sync::mpsc;
use url::Url;

use skew_moq::playout::{
    LatePolicy, PlayoutAction, PlayoutConfig, PlayoutObject, PlayoutScheduler,
};
use skew_moq::s3_controller::{S3Config, S3Controller, S3Observation, S3State, S3Update};
use skew_moq::s3_receiver::{
    validate_routed_object, IngressEvent, RetirementCause, RoutedObject, S3DeadlineTracker,
    S3ReceiverIngress, S3RetirementQueue, DROP_DUPLICATE_IDENTITY, DROP_STALE_TIER,
};
use skew_moq::s3_switch::{Route, S3SwitchGate, SwitchApplied, SwitchConfig, SwitchRequest, TrackRole};
use skew_moq::exp2_recorder::{Exp2Method, Exp2Recorder};
use skew_moq::*;

// Only the current-thread end-first regression supplies this clock. All
// receiver reads, including the recorder callback, see the same instant.
#[cfg(test)]
thread_local! {
    static END_FIRST: std::cell::Cell<Option<u64>> = const { std::cell::Cell::new(None) };
}
#[cfg(test)]
fn now_us() -> u64 {
    END_FIRST.get().unwrap_or_else(skew_moq::now_us)
}

#[derive(Clone, Copy, PartialEq, Eq, clap::ValueEnum)]
enum Arm {
    B1,
    S1,
    M1,
    S2,
    #[value(name = "s2eq")]
    S2Eq,
    S3,
    /// Plan 단계 9 method 6: the event-pair NON-preserving control. Same
    /// subscriptions, priorities and PC DELIVERY_TIMEOUT as S2, but the
    /// receiver releases each track on its OWN timeline
    /// (`t_release = t_gen + D_play`) instead of on a common timeline anchored
    /// on the first exact PC/haptic anchor pair. No FSM, no tier switching, no
    /// cross-track deadline coupling.
    #[value(name = "s3np")]
    S3np,
    /// Plan 단계 9 / user decision 9-7(b): "S2 + replay of a registered tier
    /// trajectory, event pairs PRESERVED". The receiver is the UNCHANGED S2
    /// receiver — the S1 common-timeline scheduler whose epoch is the first
    /// exact PC/haptic anchor pair, plus the PC DELIVERY_TIMEOUT — and the
    /// sender replays the tier trajectory on the single static PC track.
    ///
    /// It differs from closed-loop `s3` in receiver mechanics as well as in
    /// adaptation: there is NO controller, NO switch gate, and therefore no
    /// barrier objects and no route retirement. `S3 - S3R` consequently measures
    /// adaptation PLUS the cost of multi-route switching, while `S3R - S3NP`
    /// isolates the pair-preserving scheduler at an identical sender stream.
    #[value(name = "s3r")]
    S3r,
    /// Experiment 2 (registration §2): fixed `due = ref + Δ_max`, driven by
    /// the WP1 core. Wire: frame-per-subgroup, haptic 0 / PC 1, PC
    /// DELIVERY_TIMEOUT = T_pc (= Δ_max; not the stage-9 67 ms).
    #[value(name = "s3npa-prime")]
    S3npaPrime,
    /// Experiment 2: per-modality independent adaptive Δ (WP1 core).
    #[value(name = "p0np")]
    P0np,
    /// Experiment 2: shared adaptive Δ (WP1 core).
    #[value(name = "p0")]
    P0,
    /// Experiment 2: P0 + pair-miss FSM (WP1b); tier requests are applied
    /// through the S3 make-before-break switch path.
    #[value(name = "p1")]
    P1,
    /// Registration §7-1: the L2 equipment calibration workload — NO
    /// experimental method (decision 3, 2026-10-25: rx + L2 only, no exp2
    /// JSONL). Fixed-delay playout `t_release = t0 + pts + D_cal` on the
    /// PhaseControl t0 (`cal_playout`); no epoch search, no controller, no
    /// delivery timeout, no tier switching. The sender is the static
    /// `--arm b1` stream.
    #[value(name = "calibration")]
    Calibration,
}

/// `--l2-sink`. `None` is the pre-L2 receiver; otherwise the sink of each
/// track (schema v1.2: one lane per modality).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum L2SinkArg {
    None,
    Sinks(skew_moq::l2_output::L2Sinks),
}

/// Parse `--l2-sink`: `none`; `null` or `fake` for both tracks; or per track
/// `pc=<kind>,haptic=<kind>` (both keys, once each, any order). PC kinds:
/// `null`, `fake`, `wayland` (the display; `--l2-wayland-*`); haptic kinds:
/// `null`, `fake`, `alsa` (the PCM device; `--l2-alsa-*`).
fn parse_l2_sink(value: &str) -> std::result::Result<L2SinkArg, String> {
    use skew_moq::l2_output::{L2SinkKind, L2Sinks};
    let kind_of = |track: &str, kind: &str| -> std::result::Result<L2SinkKind, String> {
        match (track, kind) {
            (_, "null") => Ok(L2SinkKind::Null),
            (_, "fake") => Ok(L2SinkKind::Fake),
            ("haptic", "alsa") => Ok(L2SinkKind::Alsa),
            ("pc", "wayland") => Ok(L2SinkKind::Wayland),
            ("pc", "alsa") => Err("alsa is a haptic sink; use pc=<null|fake|wayland>,haptic=<kind>".into()),
            ("haptic", "wayland") => Err("wayland is a PC sink; use pc=wayland,haptic=<kind>".into()),
            _ => Err(format!("unknown {track} sink kind {kind:?}")),
        }
    };
    match value {
        "none" => return Ok(L2SinkArg::None),
        "null" => return Ok(L2SinkArg::Sinks(L2Sinks::both(L2SinkKind::Null))),
        "fake" => return Ok(L2SinkArg::Sinks(L2Sinks::both(L2SinkKind::Fake))),
        "alsa" => return Err("alsa is a haptic sink; use pc=<null|fake|wayland>,haptic=alsa".into()),
        "wayland" => return Err("wayland is a PC sink; use pc=wayland,haptic=<null|fake|alsa>".into()),
        _ => {}
    }
    let (mut pc, mut haptic) = (None, None);
    for part in value.split(',') {
        let (track, kind) = part
            .split_once('=')
            .ok_or_else(|| format!("expected none|null|fake|pc=<kind>,haptic=<kind>, got {value:?}"))?;
        let slot = match track {
            "pc" => &mut pc,
            "haptic" => &mut haptic,
            other => return Err(format!("unknown track {other:?} in --l2-sink {value:?}")),
        };
        if slot.is_some() {
            return Err(format!("track {track} given twice in --l2-sink {value:?}"));
        }
        *slot = Some(kind_of(track, kind)?);
    }
    match (pc, haptic) {
        (Some(pc), Some(haptic)) => Ok(L2SinkArg::Sinks(L2Sinks { pc, haptic })),
        _ => Err(format!("--l2-sink {value:?} must name both pc= and haptic=")),
    }
}

impl Arm {
    fn as_str(self) -> &'static str {
        match self {
            Self::B1 => "b1",
            Self::S1 => "s1",
            Self::M1 => "m1",
            Self::S2 => "s2",
            Self::S2Eq => "s2eq",
            Self::S3 => "s3",
            Self::S3np => "s3np",
            Self::S3r => "s3r",
            Self::S3npaPrime => "s3npa-prime",
            Self::P0np => "p0np",
            Self::P0 => "p0",
            Self::P1 => "p1",
            Self::Calibration => "calibration",
        }
    }

    /// Experiment-2 arms driven by the WP1 core (T_pc, not the frozen 67 ms).
    fn is_exp2_core(self) -> bool {
        matches!(self, Self::S3npaPrime | Self::P0np | Self::P0 | Self::P1)
    }

    /// The exp2 method this arm runs when the exp2 recorder is enabled.
    /// B1/S1 keep their behaviour and only gain exp2 logging.
    fn exp2_method(self) -> Option<Exp2Method> {
        match self {
            Self::B1 => Some(Exp2Method::B1),
            Self::S1 => Some(Exp2Method::S1),
            Self::S3npaPrime => Some(Exp2Method::S3npaPrime),
            Self::P0np => Some(Exp2Method::P0np),
            Self::P0 => Some(Exp2Method::P0),
            Self::P1 => Some(Exp2Method::P1),
            _ => None,
        }
    }

    /// Arms that generate from a recorded tier trajectory and therefore carry
    /// the schedule provenance in metadata.
    fn replays_tier_schedule(self) -> bool {
        matches!(self, Self::S3np | Self::S3r)
    }
}

/// CLI mirror of `skew_moq::s3np::ReleaseRule`. A separate type so clap's value
/// names are part of the CLI contract rather than of the library.
#[derive(Clone, Copy, PartialEq, Eq, Debug, clap::ValueEnum)]
enum CliReleaseRule {
    /// Registered PRIMARY rule: each track anchors on its own first observed
    /// object, then releases at `E_k + pts + D_play`.
    #[value(name = "per_track_epoch")]
    PerTrackEpoch,
    /// Sensitivity variant: absolute `t_gen + D_play`, which does not absorb the
    /// one-way delay and is therefore a tighter baseline than S1-S3's.
    #[value(name = "absolute_t_gen")]
    AbsoluteTGen,
}

impl From<CliReleaseRule> for skew_moq::s3np::ReleaseRule {
    fn from(value: CliReleaseRule) -> Self {
        match value {
            CliReleaseRule::PerTrackEpoch => Self::PerTrackEpoch,
            CliReleaseRule::AbsoluteTGen => Self::AbsoluteTGen,
        }
    }
}

/// `--l2-alsa-placement`: the experiment-4 haptic ALSA placement (contract
/// `md/20261104_실험4_계약.md` §3). A CLI mirror of the two non-legacy
/// `skew_moq::l2_haptic::PlacementMode` variants; the flag's absence is the
/// legacy placement ([`l2_alsa_placement_mode`]).
#[derive(Clone, Copy, PartialEq, Eq, Debug, clap::ValueEnum)]
enum CliPlacement {
    /// `PlacementMode::Fifo`: the legacy FIFO engine path, L2 v1.8 meta.
    #[value(name = "fifo")]
    Fifo,
    /// `PlacementMode::Aligned { c, W }` (R2): needs both
    /// `--l2-alsa-align-offset-us` and `--l2-alsa-write-ahead-frames`.
    #[value(name = "aligned")]
    Aligned,
}

#[derive(Clone, Copy, clap::ValueEnum)]
enum CliLatePolicy {
    ReleaseLate,
    DropLate,
}

impl From<CliLatePolicy> for LatePolicy {
    fn from(value: CliLatePolicy) -> Self {
        match value {
            CliLatePolicy::ReleaseLate => LatePolicy::ReleaseLate,
            CliLatePolicy::DropLate => LatePolicy::DropLate,
        }
    }
}

#[derive(Parser)]
struct Args {
    #[arg(long, default_value = "https://10.0.0.2:4443")]
    relay: Url,
    /// Direct (relay-free) topology: bind here and ACCEPT one inbound session
    /// instead of connecting out to a relay. The sender still uses `--relay`,
    /// pointed at this address.
    ///
    /// Registered as the `Md` arm of the topology axis
    /// (md/20260813_실험1_6팔_토폴로지축_설계개정.md). MoQT is an
    /// endpoint-to-endpoint protocol — the relay is an optional fan-out
    /// element, and `moq_transport::Session` exposes `accept` alongside
    /// `connect`. Nothing here changes the wire format.
    #[arg(long)]
    listen: Option<SocketAddr>,
    /// TLS certificate chain for `--listen`. Required with `--listen`.
    #[arg(long)]
    tls_cert: Option<PathBuf>,
    /// TLS private key for `--listen`. Required with `--listen`.
    #[arg(long)]
    tls_key: Option<PathBuf>,
    #[arg(long)]
    run_id: String,
    #[arg(long)]
    out: PathBuf,
    /// Optional bounded raw receive-object trace. B1/frame verification only.
    #[arg(long)]
    receive_trace: Option<PathBuf>,
    /// Preallocated receive-trace record bound (registered + complete per
    /// object, plus timeout/interrupt boundaries). The runner sizes it from
    /// the planned object count; overflow is counted and fails the seal.
    #[arg(long, default_value_t = 4096)]
    receive_trace_capacity: usize,
    /// L2 output stage (experiment 1-D). `none` (the default) constructs
    /// nothing at run time: no thread, no file, no row, no device, no
    /// runtime library load, no clock read, and the rx log is byte-identical
    /// to a build without this option. (Since M3 the binary links the
    /// vendored Draco C++ decoder, so the dynamic linker loads libstdc++.so.6
    /// at exec, before `main`, whatever this option; no Draco code runs and
    /// the Draco archive has no static initializer.) Otherwise the sink of each track: `null` or `fake` for both,
    /// or per track `pc=<kind>,haptic=<kind>` (e.g. `pc=fake,haptic=alsa`).
    /// `null` accepts releases and never resolves them (overhead measurement
    /// only); `fake` emits a synthetic `output` at `t_submit + offset`;
    /// haptic `alsa` plays the released PCM on the device (`--l2-alsa-*`) and
    /// reports ALSA-derived output times; PC `wayland` renders each released
    /// frame (Draco decoded first under `--representation draco`) into a
    /// fullscreen window on the user's Wayland display and reports
    /// `wp_presentation` output times (`--l2-wayland-*`). Only an all-device
    /// file (`pc=wayland,haptic=alsa`) has `device_output: true`. Only the
    /// ACTUAL release points of b1/s1/s2/s3/s3r submit.
    #[arg(long, default_value = "none", value_parser = parse_l2_sink)]
    l2_sink: L2SinkArg,
    /// Separate L2 JSONL (schema tag `skew_moq::l2_output::L2_SCHEMA`, or
    /// `L2_SCHEMA_V1_8` with `--l2-alsa-placement`).
    /// Required iff `--l2-sink` is not `none`; must not exist yet and must
    /// not be the rx log.
    #[arg(long)]
    l2_log: Option<PathBuf>,
    /// Fake sink: `t_output_us = t_submit_us + offset` for PC objects.
    #[arg(long)]
    l2_fake_pc_offset_us: Option<u64>,
    /// Fake sink: `t_output_us = t_submit_us + offset` for haptic objects.
    #[arg(long)]
    l2_fake_haptic_offset_us: Option<u64>,
    /// Bound of EACH track's non-blocking release -> sink submission queue.
    #[arg(long)]
    l2_queue_capacity: Option<usize>,
    /// Close grace in ms, anchored at the start of the L2 close (meta
    /// `report_window_anchor: "close"`): a terminal is accepted only if the
    /// sink receives it strictly before close + this. NOT the registration's
    /// H-anchored `G_report`.
    #[arg(long)]
    l2_report_window_ms: Option<u64>,
    /// Haptic ALSA sink (`--l2-sink pc=<kind>,haptic=alsa`): the PCM device,
    /// opened `SND_PCM_NONBLOCK` before the run starts (default `hw:1,0`).
    /// The card must be released by PipeWire first (the 1-D driver holds
    /// `pw-reserve -n Audio1 -r`); a busy device refuses the run. Every
    /// `--l2-alsa-*` value below is a provisional SINK parameter recorded in
    /// the L2 meta row, fixed in the freeze after the M2 device measurement.
    #[arg(long)]
    l2_alsa_device: Option<String>,
    /// ALSA period in 48 kHz frames (HDA: a multiple of 32; default 256).
    #[arg(long)]
    l2_alsa_period_frames: Option<u64>,
    /// ALSA buffer in frames (default 2048).
    #[arg(long)]
    l2_alsa_buffer_frames: Option<u64>,
    /// Target fill F: with no tick waiting, one period of silence is written
    /// whenever fewer frames than this are queued (default 512).
    #[arg(long)]
    l2_alsa_target_fill_frames: Option<u64>,
    /// Silence written before the stream starts (default 512).
    #[arg(long)]
    l2_alsa_prefill_frames: Option<u64>,
    /// Write-queue bound Q in frames: a tick that would exceed it is
    /// `explicit_discard(output_queue_full)` before submit (default 48000).
    #[arg(long)]
    l2_alsa_queue_frames: Option<u64>,
    /// Latency bound B in frames (haptic sink mode A; absent = off, the
    /// unbounded back-to-back sink): before a tick is queued, the OLDEST
    /// waiting ticks are dropped while the Q count plus that tick exceeds B,
    /// each `explicit_discard(latency_bound)` after submit. Must be in
    /// 534..=Q. Recorded in meta `alsa.latency_bound_frames` (null when off).
    #[arg(long)]
    l2_alsa_latency_bound_frames: Option<u64>,
    /// Experiment-4 haptic placement (contract `md/20261104_실험4_계약.md`
    /// §3; `--l2-sink pc=<kind>,haptic=alsa` only). Absent = the legacy
    /// placement of experiments 2/3 (`PlacementMode::None`, L2
    /// `event-pair-l2-v1.7`, unchanged). `fifo` = the legacy FIFO engine path
    /// with L2 `event-pair-l2-v1.8` meta (`alsa.placement` "fifo", c and W
    /// null); `aligned` = the time-aligned placement R2 (v1.8), which requires
    /// `--l2-alsa-align-offset-us` and `--l2-alsa-write-ahead-frames`. Refused
    /// together with `--l2-alsa-latency-bound-frames` (experiment 4 has no
    /// sink mode A). Recorded in meta `alsa.placement`.
    #[arg(long, value_enum)]
    l2_alsa_placement: Option<CliPlacement>,
    /// Aligned placement only: the offset c in µs (`>= 0`; n* aligns each
    /// tick to its release time + c). Required with `aligned`, refused
    /// otherwise. Recorded in meta `alsa.align_offset_us`.
    #[arg(long)]
    l2_alsa_align_offset_us: Option<i64>,
    /// Aligned placement only: the write-ahead bound W in 48 kHz frames
    /// (`1..=buffer - period`). Required with `aligned` (no default), refused
    /// otherwise. Recorded in meta `alsa.write_ahead_frames`.
    #[arg(long)]
    l2_alsa_write_ahead_frames: Option<u64>,
    /// Status snapshot cadence in µs (the lane also wakes on arrivals;
    /// default 1000).
    #[arg(long)]
    l2_alsa_status_interval_us: Option<u64>,
    /// PC Wayland sink (`--l2-sink pc=wayland,...`): the tiers meta file
    /// (schema `phase4_s3_tiers_v1`, e.g. `datasets/tiers_s3/tiers_meta.json`)
    /// whose `depth_scale` gives each header tier's point scale. Required
    /// with the Wayland sink; its sha256 is recorded in the L2 meta row. The
    /// window opens on the display of `WAYLAND_DISPLAY` before the run starts.
    #[arg(long)]
    l2_wayland_tiers_meta: Option<PathBuf>,
    /// PC Wayland sink: wl_shm buffers (default 4; a provisional SINK
    /// parameter recorded in the L2 meta row).
    #[arg(long)]
    l2_wayland_buffers: Option<usize>,
    #[arg(long)]
    s_bytes: u64,
    #[arg(long)]
    c_mbps: Option<f64>,
    #[arg(long, default_value_t = 0.0)]
    rtt_ms: f64,
    #[arg(long, default_value_t = 0.0)]
    jitter_ms: f64,
    #[arg(long, default_value_t = 0.0)]
    loss_pct: f64,
    #[arg(long, default_value_t = 0)]
    seed: u64,
    /// Local translation from MoQT publisher priority to quinn stream
    /// priority. Explicit so v5 bridge runs cannot silently mix v1/v2.
    #[arg(long, default_value = "legacy-v1")]
    data_priority_mapping: DataPriorityMapping,
    #[arg(long)]
    pc_rate_hz: u64,
    #[arg(long)]
    haptic_rate_hz: u64,
    #[arg(long, value_enum)]
    payload_mode: PayloadMode,
    /// PC payload encoding axis of the 4-arm re-run. Required, not defaulted:
    /// a silent default would label a draco run as bin in the meta line.
    #[arg(long, value_enum)]
    representation: Representation,
    /// Forwarding structure of the arm (log schema 4). Required, not defaulted.
    /// `--listen` implies `direct` and its absence implies `relay`, but the
    /// value is declared rather than derived so that a runner wiring bug shows
    /// up as a startup failure instead of a mislabelled log; the two are
    /// cross-checked below.
    #[arg(long, value_enum)]
    topology: Topology,
    #[arg(long)]
    chunk_bytes: usize,
    #[arg(long)]
    reassembly_max_pending_frames: usize,
    #[arg(long)]
    reassembly_max_pending_bytes: usize,
    #[arg(long)]
    reassembly_max_age_ms: u64,
    #[arg(long, default_value_t = 180.0)]
    max_duration: f64,
    /// Stage A: render received pc frames via the Python bridge (same pipeline as B0).
    #[arg(long)]
    render: bool,
    /// Stage A: play received haptic PCM to the DAC via the Python bridge.
    #[arg(long)]
    audio: bool,
    /// Draco arm: decode received pc payload (.drc) before rendering (bridge).
    #[arg(long)]
    draco: bool,
    /// Python interpreter for the Stage A bridge (cwd is the repo root).
    #[arg(long, default_value = ".venv/bin/python")]
    python: String,
    /// C3: which tracks the publisher was told to generate. Used only to know
    /// which tracks are *expected to be empty*, so a deliberately silent track
    /// is not mistaken for a lost one. Does not change what is subscribed.
    #[arg(long, value_enum, default_value_t = RxTrackSel::Both)]
    tracks: RxTrackSel,
    /// Design run length (seconds). Supplying it lets the receiver resolve an
    /// ambiguous `Cancel` by checking whether the design quantity arrived.
    /// Without it a cancelled track cannot be proven complete and the run exits
    /// `EXIT_RX_CANCELLED_INCOMPLETE`.
    #[arg(long)]
    duration_s: Option<f64>,
    /// Budget for establishing the subscription, in seconds.
    ///
    /// The publisher's namespace announce can arrive after the subscriber is
    /// up, so a `Track not found` is retried within this budget instead of
    /// failing the run. Only "not found" is retried; any other error fails
    /// immediately so a real fault is not hidden by polling.
    #[arg(long, default_value_t = 10.0)]
    subscribe_timeout: f64,
    /// Poll interval for the subscribe retry, in milliseconds.
    #[arg(long, default_value_t = 100)]
    subscribe_retry_ms: u64,
    /// Phase-4 arm. B1 remains the default and preserves the historical path.
    #[arg(long, value_enum, default_value_t = Arm::B1)]
    arm: Arm,
    /// Stage-5 queue policy. `separate` (default) subscribes pc+haptic;
    /// `shared_fifo` (B1/frame only) subscribes the single "mixed" track and
    /// demultiplexes by the 32-byte header track_id into unchanged rx rows.
    #[arg(long, value_enum, default_value_t = QueuePolicy::Separate)]
    queue_policy: QueuePolicy,
    /// Fixed S1 playout offset. The governing design permits only 50/100 ms
    /// before the pilot selects one; S1 requires an explicit choice.
    #[arg(long)]
    d_play_ms: Option<u64>,
    /// Bound for finding the first exact PC/haptic anchor pair.
    #[arg(long)]
    startup_timeout_ms: Option<u64>,
    /// Number of identical startup windows allowed after the first timeout.
    ///
    /// Phase-4 v5 requires exactly one common re-arm for S1/M1/S2.
    #[arg(long)]
    startup_rearm_limit: Option<u8>,
    /// Grace after a fixed timeline deadline before the selected late policy.
    #[arg(long)]
    late_tolerance_ms: Option<u64>,
    /// Per-track object-count bound for the S1 playout buffer.
    #[arg(long)]
    buffer_max_objects_per_track: Option<usize>,
    /// Per-track PTS-span bound for the S1 playout buffer.
    #[arg(long)]
    buffer_max_span_ms: Option<u64>,
    /// Fixed late policy for the entire S1 run.
    #[arg(long, value_enum)]
    late_policy: Option<CliLatePolicy>,
    /// S2 hop-local PC object forwarding budget in integer milliseconds.
    #[arg(long)]
    pc_delivery_timeout_ms: Option<u64>,
    /// S3 controller window. Required explicitly by --arm s3.
    #[arg(long)]
    s3_window_ms: Option<u64>,
    #[arg(long)]
    s3_ewma_alpha: Option<f64>,
    #[arg(long)]
    s3_miss_streak_threshold: Option<u32>,
    #[arg(long)]
    s3_violation_ratio_threshold: Option<f64>,
    #[arg(long)]
    s3_target_skew_ms: Option<u64>,
    #[arg(long)]
    s3_recovery_fraction: Option<f64>,
    #[arg(long)]
    s3_haptic_critical_stable_ms: Option<u64>,
    #[arg(long)]
    s3_recovery_stable_ms: Option<u64>,
    #[arg(long)]
    s3_cooldown_ms: Option<u64>,
    #[arg(long)]
    s3_min_paired_samples: Option<usize>,
    #[arg(long)]
    s3_max_window_samples: Option<usize>,
    /// Occupancy bound for the S3 deadline tracker, in anchors.
    ///
    /// S3 FSM 구현계약 §2.1 규칙 E: PC-only anchor expiry stays unchanged
    /// (an anchor whose haptic counterpart never arrives is never expired),
    /// so this bound must NOT be derived from the scheduler's per-track
    /// buffer bound the way it used to be. It is a separately recorded
    /// parameter, sized from the registered generated anchor population.
    /// No implicit S3 default.
    #[arg(long)]
    s3_deadline_max_anchors: Option<usize>,
    /// Request-to-exact-pair first-effect bound. No implicit S3 default.
    #[arg(long)]
    s3_effect_timeout_ms: Option<u64>,
    /// Maximum retry attempts while establishing the initial Normal routes.
    /// Explicitly bounded so a missing publisher cannot exhaust request IDs.
    #[arg(long)]
    s3_initial_retry_limit: Option<u32>,
    /// Maximum retry attempts after a failed target subscription.
    #[arg(long)]
    s3_switch_retry_limit: Option<u32>,
    /// Hidden mechanism-test gate. Any run using this is ineligible for
    /// performance or scientific claims.
    #[arg(long, hide = true)]
    s3_test_mode: bool,
    /// Inject the frozen three-miss trigger after controller activation.
    #[arg(long, hide = true)]
    s3_test_force_misses_after_ms: Option<u64>,
    /// `--arm s3np` only: which pairing-free release rule to apply. There is
    /// deliberately NO default — the two rules use different deadline baselines,
    /// and a silent default would make an s3np run's comparability to S3
    /// unrecoverable from the log.
    #[arg(long, value_enum)]
    s3np_release_rule: Option<CliReleaseRule>,
    /// `--arm s3np` only: the same tier-schedule document the sender replays.
    /// The receiver does not use its contents — it applies no tier policy — but
    /// it parses and digests it so BOTH endpoints' metadata name the schedule
    /// that was in force, and so a wiring mistake fails at startup rather than
    /// producing an unattributable run.
    #[arg(long)]
    tier_schedule: Option<PathBuf>,
    /// Experiment 2/3/4 (contract `exp2_recorder::EXP2_CONTRACT_VERSION`, now
    /// exp4-contract-v1): the exp2 JSONL (L1-R output
    /// ledger) written next to the legacy `--out` log. Create-only. The six
    /// exp2 options are all-or-none; required by the exp2 core arms and
    /// optional for B1/S1 (logging only — their behaviour is unchanged).
    #[arg(long)]
    exp2_out: Option<PathBuf>,
    /// Sealed opportunity ledger `opportunities.exp2.json` (contract §3).
    #[arg(long)]
    opportunities: Option<PathBuf>,
    /// Runner-owned contract §6 meta fields (JSON object).
    #[arg(long)]
    exp2_meta: Option<PathBuf>,
    /// Batch id of the PhaseControl file (same file the sender reads).
    #[arg(long)]
    batch_id: Option<String>,
    /// PhaseControl file; its `t0_us` is the run's single t0 (registration §1).
    #[arg(long)]
    phase_control: Option<PathBuf>,
    /// Δ_max slot (µs). The exp2 core arms require T_pc · 1000 == Δ_max.
    #[arg(long)]
    delta_max_us: Option<u64>,
    /// Hidden WP3 mechanism-test gate for P1 (like `--s3-test-mode`): a run
    /// using it is marked `scientific_eligible: false` in the exp2 meta.
    #[arg(long, hide = true)]
    exp2_test_mode: bool,
    /// P1 test only: override the desired tier state to Haptic-Critical at
    /// `t0 + value` and back to Normal 6 s later, so the make-before-break
    /// switch path runs on a loss-free loopback. The FSM itself is untouched.
    #[arg(long, hide = true)]
    exp2_test_force_hc_at_ms: Option<u64>,
    /// Contract v4 §9: the sender's exp2 `wire` counter sidecar
    /// (`moq_sender --exp2-wire-out`). Its latest cumulative
    /// `delivery_timeout_count` sample is copied into the exp2 JSONL before
    /// the sentinel. Required by the exp2 core arms (B1/S1: optional).
    #[arg(long)]
    exp2_sender_wire: Option<PathBuf>,
    /// `--arm p1` only: the sender's registered producer shutdown timeout,
    /// echoed so the exp2 meta records all four inherited P1 switch settings.
    #[arg(long)]
    s3_producer_shutdown_timeout_ms: Option<u64>,
    /// `--arm calibration` only (registration §7-1): the fixed playout delay
    /// D_cal in µs, `t_release = t0 + pts + D_cal`. A registration slot:
    /// REQUIRED, no default.
    #[arg(long)]
    cal_d_play_us: Option<u64>,
    /// `--arm calibration` only: a test/loopback run. The rx `cal_meta` row
    /// then says `cal_test_mode: true`, `scientific_eligible: false` (its
    /// D_cal is provisional, never the slot value).
    #[arg(long)]
    cal_test_mode: bool,
}

/// `--duration-s` as exact integer microseconds. A fractional microsecond would
/// make the schedule/run window comparison depend on float rounding, so it is
/// refused rather than rounded.
fn duration_us_exact(duration_s: f64) -> Result<u64> {
    if !duration_s.is_finite() || duration_s <= 0.0 {
        bail!("--duration-s must be finite and positive");
    }
    let micros = duration_s * 1_000_000.0;
    if (micros - micros.round()).abs() > 1e-6 {
        bail!("--duration-s {duration_s} is not an exact microsecond count");
    }
    Ok(micros.round() as u64)
}

fn ms_to_us(value: u64, name: &str) -> Result<u64> {
    value
        .checked_mul(1_000)
        .with_context(|| format!("{name} is too large"))
}

/// Validate the ablation boundary before opening the output log. No S1 value
/// is implicit: parameters that affect release/drop decisions are required and
/// then written into rx metadata.
fn playout_config(args: &Args) -> Result<Option<PlayoutConfig>> {
    if args.arm.is_exp2_core() {
        exp2_core_transport_check(args)?;
        return Ok(None);
    }
    let supplied = args.d_play_ms.is_some()
        || args.startup_timeout_ms.is_some()
        || args.startup_rearm_limit.is_some()
        || args.late_tolerance_ms.is_some()
        || args.buffer_max_objects_per_track.is_some()
        || args.buffer_max_span_ms.is_some()
        || args.late_policy.is_some()
        || args.pc_delivery_timeout_ms.is_some();
    if args.arm == Arm::Calibration {
        if supplied {
            bail!("--arm calibration has no method: the S1 scheduler options and --pc-delivery-timeout-ms are refused");
        }
        return Ok(None);
    }
    if args.arm == Arm::B1 {
        if supplied {
            bail!("S1 scheduler options require --arm s1; B1 must remain uncontrolled");
        }
        return Ok(None);
    }

    match args.arm {
        Arm::B1 | Arm::Calibration => unreachable!("handled above"),
        Arm::S3npaPrime | Arm::P0np | Arm::P0 | Arm::P1 => unreachable!("handled above"),
        Arm::S1 | Arm::M1 => {
            if args.pc_delivery_timeout_ms.is_some() {
                bail!("PC delivery timeout requires --arm s2");
            }
        }
        Arm::S2 | Arm::S2Eq | Arm::S3 | Arm::S3np | Arm::S3r => {
            let timeout = args.pc_delivery_timeout_ms.with_context(|| {
                format!(
                    "--arm {} requires --pc-delivery-timeout-ms",
                    args.arm.as_str()
                )
            })?;
            if timeout == 0 {
                bail!("--pc-delivery-timeout-ms must be greater than zero");
            }
            if matches!(args.arm, Arm::S3 | Arm::S3np | Arm::S3r) && timeout != 67 {
                bail!(
                    "--arm {} inherits the frozen 67ms PC delivery timeout",
                    args.arm.as_str()
                );
            }
        }
    }
    // s3np owns a DIFFERENT release rule, so it must not build a
    // `PlayoutConfig`: that type carries the exact-pair startup window, which
    // is the one thing the non-preserving control is defined not to use.
    // `s3np_release_config` validates and returns its own parameters.
    //
    // s3r deliberately falls THROUGH to the unchanged S1/S2 configuration: its
    // whole definition is "the S2 receiver, fed a replayed tier trajectory", so
    // the exact-pair epoch, startup window, late policy and buffer bounds are
    // the S2 ones, with no new parameter.
    if args.arm == Arm::S3np {
        return Ok(None);
    }
    if args.arm == Arm::S3r {
        if args.tracks != RxTrackSel::Both {
            bail!("--arm s3r preserves PC/haptic event pairs and requires --tracks both");
        }
        if args.queue_policy != QueuePolicy::Separate {
            bail!("--arm s3r requires --queue-policy separate");
        }
    }

    let arm = args.arm.as_str();
    let d_play_ms = args
        .d_play_ms
        .with_context(|| format!("--arm {arm} requires --d-play-ms"))?;
    if !matches!(d_play_ms, 50 | 100) {
        bail!("--d-play-ms must be a governing-design candidate: 50 or 100");
    }
    let config = PlayoutConfig {
        d_play_us: ms_to_us(d_play_ms, "d-play-ms")?,
        startup_timeout_us: ms_to_us(
            args.startup_timeout_ms
                .with_context(|| format!("--arm {arm} requires --startup-timeout-ms"))?,
            "startup-timeout-ms",
        )?,
        startup_rearm_limit: args
            .startup_rearm_limit
            .with_context(|| format!("--arm {arm} requires --startup-rearm-limit"))?,
        late_tolerance_us: ms_to_us(
            args.late_tolerance_ms
                .with_context(|| format!("--arm {arm} requires --late-tolerance-ms"))?,
            "late-tolerance-ms",
        )?,
        max_objects_per_track: args
            .buffer_max_objects_per_track
            .with_context(|| format!("--arm {arm} requires --buffer-max-objects-per-track"))?,
        max_span_us: ms_to_us(
            args.buffer_max_span_ms
                .with_context(|| format!("--arm {arm} requires --buffer-max-span-ms"))?,
            "buffer-max-span-ms",
        )?,
        late_policy: args
            .late_policy
            .with_context(|| format!("--arm {arm} requires --late-policy"))?
            .into(),
    };
    if config.startup_rearm_limit != 1 {
        bail!("--startup-rearm-limit must be the governing-design value 1");
    }
    config.validate().map_err(anyhow::Error::msg)?;
    Ok(Some(config))
}

/// Experiment-2 core arms (registration §2 wire-policy table): the PC
/// DELIVERY_TIMEOUT is T_pc (= Δ_max) — a slot value, NOT the stage-9 frozen
/// 67 ms — and the S1 scheduler options are refused because the WP1 core owns
/// the playout (its buffer bounds are the registered 4096 objects / 3000 ms).
fn exp2_core_transport_check(args: &Args) -> Result<u64> {
    let arm = args.arm.as_str();
    if args.d_play_ms.is_some()
        || args.startup_timeout_ms.is_some()
        || args.startup_rearm_limit.is_some()
        || args.late_tolerance_ms.is_some()
        || args.buffer_max_objects_per_track.is_some()
        || args.buffer_max_span_ms.is_some()
        || args.late_policy.is_some()
    {
        bail!("--arm {arm} is driven by the exp2 core; the S1 scheduler options do not apply");
    }
    if args.s3np_release_rule.is_some() || args.tier_schedule.is_some() {
        bail!("--arm {arm} replays no tier schedule and has no s3np release rule");
    }
    if args.tracks != RxTrackSel::Both || args.queue_policy != QueuePolicy::Separate {
        bail!("--arm {arm} requires --tracks both and --queue-policy separate");
    }
    let timeout = args
        .pc_delivery_timeout_ms
        .with_context(|| format!("--arm {arm} requires --pc-delivery-timeout-ms (= T_pc)"))?;
    if timeout == 0 {
        bail!("--pc-delivery-timeout-ms must be greater than zero");
    }
    Ok(timeout)
}

/// Experiment-2 recorder options, validated (all-or-none).
struct Exp2Cli {
    method: Exp2Method,
    exp2_out: PathBuf,
    opportunities: PathBuf,
    meta: serde_json::Value,
    batch_id: String,
    phase_control: PathBuf,
    delta_max_us: u64,
    /// `t_pc_ms`: T_pc for the core arms; `None` (null) for B1/S1, which
    /// apply no delivery timeout (contract v4 §9).
    t_pc_ms: Option<u64>,
    c_mbps: f64,
    run_id: String,
    topology: Topology,
    representation: Representation,
    s_bytes: u64,
    /// False only in the hidden test mode.
    scientific_eligible: bool,
    /// Receiver-owned meta additions (P1 switch settings, test-mode fields).
    meta_extra: serde_json::Map<String, serde_json::Value>,
    sender_wire: Option<PathBuf>,
}

fn exp2_cli_config(args: &Args) -> Result<Option<Exp2Cli>> {
    // §7-1 calibration writes no exp2 JSONL: `calibration_config` owns its
    // --batch-id/--phase-control and refuses every exp2 recorder option.
    if args.arm == Arm::Calibration {
        return Ok(None);
    }
    let supplied = [
        args.exp2_out.is_some(),
        args.opportunities.is_some(),
        args.exp2_meta.is_some(),
        args.batch_id.is_some(),
        args.phase_control.is_some(),
        args.delta_max_us.is_some(),
    ];
    let any = supplied.iter().any(|v| *v);
    let all = supplied.iter().all(|v| *v);
    let arm = args.arm.as_str();
    if !any {
        if args.exp2_sender_wire.is_some() {
            bail!("--exp2-sender-wire requires the exp2 recorder options");
        }
        if args.exp2_test_mode || args.exp2_test_force_hc_at_ms.is_some() {
            bail!("the exp2 test options require the exp2 recorder options");
        }
        if args.arm.is_exp2_core() {
            bail!(
                "--arm {arm} requires --exp2-out, --opportunities, --exp2-meta, --batch-id, \
                 --phase-control and --delta-max-us"
            );
        }
        return Ok(None);
    }
    if !all {
        bail!(
            "--exp2-out, --opportunities, --exp2-meta, --batch-id, --phase-control and \
             --delta-max-us are all-or-none"
        );
    }
    let method = args
        .arm
        .exp2_method()
        .with_context(|| format!("the exp2 recorder supports only b1, s1 and the exp2 arms, not --arm {arm}"))?;
    if args.exp2_test_force_hc_at_ms.is_some() && !(args.exp2_test_mode && args.arm == Arm::P1) {
        bail!("--exp2-test-force-hc-at-ms requires --exp2-test-mode and --arm p1");
    }
    if args.tracks != RxTrackSel::Both || args.queue_policy != QueuePolicy::Separate {
        bail!("the exp2 recorder requires --tracks both and --queue-policy separate");
    }
    if args.payload_mode != PayloadMode::Frame {
        bail!("the exp2 recorder requires --payload-mode frame");
    }
    if args.arm.is_exp2_core() && (args.render || args.audio) {
        // L2 presentation/DAC output is WP6; the core arms release headless.
        bail!("--arm {arm} is the L1-R release layer only; --render/--audio are WP6 (L2)");
    }
    if args.arm.is_exp2_core() && args.exp2_sender_wire.is_none() {
        bail!("--arm {arm} requires --exp2-sender-wire (contract v4 §9 sender timeout counter)");
    }
    let delta_max_us = args.delta_max_us.expect("all supplied");
    let t_pc_ms = if args.arm.is_exp2_core() {
        let t_pc_ms = exp2_core_transport_check(args)?;
        // Registration §0-3: T_pc = Δ_max.
        if t_pc_ms.checked_mul(1_000) != Some(delta_max_us) {
            bail!(
                "--pc-delivery-timeout-ms {t_pc_ms} must equal --delta-max-us {delta_max_us} / 1000 \
                 (T_pc = Δ_max)"
            );
        }
        Some(t_pc_ms)
    } else {
        // Contract v4 §9: B1/S1 apply no delivery timeout -> t_pc_ms null.
        None
    };
    let mut meta_extra = serde_json::Map::new();
    if args.arm == Arm::P1 {
        // Registration §2-2: the stage-9 inherited switch settings, explicit
        // CLI inputs, recorded in meta (and in the freeze manifest by WP7).
        let shutdown = args
            .s3_producer_shutdown_timeout_ms
            .context("--arm p1 requires --s3-producer-shutdown-timeout-ms (sender echo)")?;
        meta_extra.insert(
            "p1_switch_settings".into(),
            serde_json::json!({
                "effect_timeout_ms": args.s3_effect_timeout_ms,
                "initial_retry_limit": args.s3_initial_retry_limit,
                "switch_retry_limit": args.s3_switch_retry_limit,
                "producer_shutdown_timeout_ms": shutdown,
                "source": "stage-9 inherited (registration §2-2)",
            }),
        );
    } else if args.s3_producer_shutdown_timeout_ms.is_some() {
        bail!("--s3-producer-shutdown-timeout-ms is a receiver echo only for --arm p1");
    }
    if args.exp2_test_mode {
        meta_extra.insert("exp2_test_mode".into(), serde_json::json!(true));
        meta_extra.insert(
            "exp2_test_force_hc_at_ms".into(),
            serde_json::json!(args.exp2_test_force_hc_at_ms),
        );
    }
    let scientific_eligible = !args.exp2_test_mode;
    let c_mbps = args
        .c_mbps
        .context("the exp2 recorder requires --c-mbps (contract §6 meta C_mbps)")?;
    let meta_path = args.exp2_meta.clone().expect("all supplied");
    let meta: serde_json::Value = serde_json::from_slice(
        &std::fs::read(&meta_path).with_context(|| format!("read {}", meta_path.display()))?,
    )
    .context("parse --exp2-meta JSON")?;
    // Shape is validated now (fail before connecting); t0/ledger later.
    skew_moq::exp2_recorder::build_meta(
        &meta,
        &skew_moq::exp2_recorder::ReceiverMeta {
            run_id: &args.run_id,
            method,
            topology: args.topology.as_str(),
            representation: args.representation.as_str(),
            t0_us: 0,
            opportunities_sha256: "",
            delta_max_us,
            t_pc_ms,
            c_mbps,
            s_bytes: args.s_bytes,
            scientific_eligible,
            extra: meta_extra.clone(),
        },
    )?;
    Ok(Some(Exp2Cli {
        method,
        exp2_out: args.exp2_out.clone().expect("all supplied"),
        opportunities: args.opportunities.clone().expect("all supplied"),
        meta,
        batch_id: args.batch_id.clone().expect("all supplied"),
        phase_control: args.phase_control.clone().expect("all supplied"),
        delta_max_us,
        t_pc_ms,
        c_mbps,
        run_id: args.run_id.clone(),
        topology: args.topology,
        representation: args.representation,
        s_bytes: args.s_bytes,
        scientific_eligible,
        meta_extra,
        sender_wire: args.exp2_sender_wire.clone(),
    }))
}

/// Validate and build the `s3np` pairing-free release configuration.
///
/// Refused for every other arm, and — for `s3np` — the two *pairing-only*
/// scheduler options are refused rather than accepted and ignored:
/// `--startup-timeout-ms` and `--startup-rearm-limit` bound the search for the
/// first exact PC/haptic anchor pair, which this arm never performs. Accepting
/// them would let a run record a parameter it did not apply.
fn s3np_release_config(args: &Args) -> Result<Option<skew_moq::s3np::ReleaseConfig>> {
    if args.arm != Arm::S3np {
        if args.s3np_release_rule.is_some() {
            // s3r is the likely mistake: it also replays a schedule, but it has
            // exactly ONE release rule (the unchanged S1/S2 common timeline), so
            // there is nothing to select and a selection must not be recorded.
            bail!(
                "--s3np-release-rule requires --arm s3np; --arm s3r always uses the \
                 unchanged S1/S2 common timeline"
            );
        }
        return Ok(None);
    }
    if args.tracks != RxTrackSel::Both {
        bail!("--arm s3np requires --tracks both");
    }
    if args.queue_policy != QueuePolicy::Separate {
        bail!("--arm s3np requires --queue-policy separate");
    }
    if args.startup_timeout_ms.is_some() || args.startup_rearm_limit.is_some() {
        bail!(
            "--startup-timeout-ms/--startup-rearm-limit bound the exact anchor-PAIR \
             startup window, which --arm s3np never performs; omit them"
        );
    }
    let d_play_ms = args
        .d_play_ms
        .context("--arm s3np requires --d-play-ms")?;
    if !matches!(d_play_ms, 50 | 100) {
        bail!("--d-play-ms must be a governing-design candidate: 50 or 100");
    }
    let config = skew_moq::s3np::ReleaseConfig {
        // Fail closed. Every other s3np parameter is explicit for the same
        // reason; the release rule is the one that decides what the arm MEANS.
        rule: args
            .s3np_release_rule
            .context(
                "--arm s3np requires --s3np-release-rule {per_track_epoch|absolute_t_gen}; \
                 there is no default because the two rules are not interchangeable",
            )?
            .into(),
        d_play_us: ms_to_us(d_play_ms, "d-play-ms")?,
        late_tolerance_us: ms_to_us(
            args.late_tolerance_ms
                .context("--arm s3np requires --late-tolerance-ms")?,
            "late-tolerance-ms",
        )?,
        late_policy: args
            .late_policy
            .context("--arm s3np requires --late-policy")?
            .into(),
        max_objects_per_track: args
            .buffer_max_objects_per_track
            .context("--arm s3np requires --buffer-max-objects-per-track")?,
        max_span_us: ms_to_us(
            args.buffer_max_span_ms
                .context("--arm s3np requires --buffer-max-span-ms")?,
            "buffer-max-span-ms",
        )?,
    };
    config.validate().map_err(anyhow::Error::msg)?;
    Ok(Some(config))
}

struct S3RuntimeConfig {
    controller: S3Config,
    switch: SwitchConfig,
    initial_retry_limit: u32,
    switch_retry_limit: u32,
    deadline_max_anchors: usize,
    test_force_misses_after_us: Option<u64>,
}

fn s3_runtime_config(args: &Args) -> Result<Option<S3RuntimeConfig>> {
    let supplied = args.s3_window_ms.is_some()
        || args.s3_ewma_alpha.is_some()
        || args.s3_miss_streak_threshold.is_some()
        || args.s3_violation_ratio_threshold.is_some()
        || args.s3_target_skew_ms.is_some()
        || args.s3_recovery_fraction.is_some()
        || args.s3_haptic_critical_stable_ms.is_some()
        || args.s3_recovery_stable_ms.is_some()
        || args.s3_cooldown_ms.is_some()
        || args.s3_min_paired_samples.is_some()
        || args.s3_max_window_samples.is_some()
        || args.s3_deadline_max_anchors.is_some()
        || args.s3_effect_timeout_ms.is_some()
        || args.s3_initial_retry_limit.is_some()
        || args.s3_switch_retry_limit.is_some()
        || args.s3_test_mode
        || args.s3_test_force_misses_after_ms.is_some();
    if args.arm == Arm::P1 {
        // P1 has its own controller (exp2 FSM); only the switch-execution
        // options are accepted, by `p1_runtime_config`.
        return Ok(None);
    }
    if args.arm != Arm::S3 {
        if supplied {
            bail!("S3 controller/switch options require --arm s3");
        }
        return Ok(None);
    }
    if args.tracks != RxTrackSel::Both {
        bail!("--arm s3 requires --tracks both");
    }
    let controller = S3Config {
        window_us: ms_to_us(
            args.s3_window_ms
                .context("--arm s3 requires --s3-window-ms")?,
            "s3-window-ms",
        )?,
        ewma_alpha: args
            .s3_ewma_alpha
            .context("--arm s3 requires --s3-ewma-alpha")?,
        miss_streak_threshold: args
            .s3_miss_streak_threshold
            .context("--arm s3 requires --s3-miss-streak-threshold")?,
        violation_ratio_threshold: args
            .s3_violation_ratio_threshold
            .context("--arm s3 requires --s3-violation-ratio-threshold")?,
        target_skew_us: ms_to_us(
            args.s3_target_skew_ms
                .context("--arm s3 requires --s3-target-skew-ms")?,
            "s3-target-skew-ms",
        )?,
        recovery_fraction: args
            .s3_recovery_fraction
            .context("--arm s3 requires --s3-recovery-fraction")?,
        haptic_critical_stable_us: ms_to_us(
            args.s3_haptic_critical_stable_ms
                .context("--arm s3 requires --s3-haptic-critical-stable-ms")?,
            "s3-haptic-critical-stable-ms",
        )?,
        recovery_stable_us: ms_to_us(
            args.s3_recovery_stable_ms
                .context("--arm s3 requires --s3-recovery-stable-ms")?,
            "s3-recovery-stable-ms",
        )?,
        cooldown_us: ms_to_us(
            args.s3_cooldown_ms
                .context("--arm s3 requires --s3-cooldown-ms")?,
            "s3-cooldown-ms",
        )?,
        min_paired_samples: args
            .s3_min_paired_samples
            .context("--arm s3 requires --s3-min-paired-samples")?,
        max_window_samples: args
            .s3_max_window_samples
            .context("--arm s3 requires --s3-max-window-samples")?,
    };
    if controller.window_us != 1_000_000
        || controller.ewma_alpha != 0.2
        || controller.miss_streak_threshold != 3
        || controller.violation_ratio_threshold != 0.2
        || controller.recovery_fraction != 0.5
        || controller.haptic_critical_stable_us != 3_000_000
        || controller.recovery_stable_us != 5_000_000
        || controller.cooldown_us != 2_000_000
    {
        bail!(
            "--arm s3 must preserve window=1000ms, alpha=0.2, streak=3, \
             ratio=0.2, recovery-fraction=0.5, HC=3000ms, Recovery=5000ms, \
             cooldown=2000ms"
        );
    }
    if !matches!(
        controller.target_skew_us,
        15_000 | 25_000 | 50_000 | 100_000
    ) {
        bail!("--s3-target-skew-ms must be a governing-design candidate: 15, 25, 50, or 100");
    }
    controller.validate().map_err(anyhow::Error::msg)?;
    let switch = SwitchConfig {
        effect_timeout_us: ms_to_us(
            args.s3_effect_timeout_ms
                .context("--arm s3 requires --s3-effect-timeout-ms")?,
            "s3-effect-timeout-ms",
        )?,
    };
    switch
        .validate()
        .map_err(|error| anyhow::anyhow!("invalid S3 switch config: {error:?}"))?;
    let initial_retry_limit = args
        .s3_initial_retry_limit
        .context("--arm s3 requires --s3-initial-retry-limit")?;
    let switch_retry_limit = args
        .s3_switch_retry_limit
        .context("--arm s3 requires --s3-switch-retry-limit")?;
    if args.s3_test_force_misses_after_ms.is_some() && !args.s3_test_mode {
        bail!("--s3-test-force-misses-after-ms requires --s3-test-mode");
    }
    let test_force_misses_after_us = args
        .s3_test_force_misses_after_ms
        .map(|value| ms_to_us(value, "s3-test-force-misses-after-ms"))
        .transpose()?;
    // 계약 §2.1 규칙 E. The old code reused the scheduler's per-track buffer
    // bound, which is only defensible if every registered anchor is expired —
    // and PC-only anchors are not. Sizing this from the generated anchor
    // population instead makes a violation mean "more anchors than the run can
    // generate", i.e. a real defect, rather than ordinary PC-only residue.
    let deadline_max_anchors = args
        .s3_deadline_max_anchors
        .context("--arm s3 requires --s3-deadline-max-anchors")?;
    if deadline_max_anchors == 0 {
        bail!("--s3-deadline-max-anchors must be > 0");
    }
    Ok(Some(S3RuntimeConfig {
        controller,
        switch,
        initial_retry_limit,
        switch_retry_limit,
        deadline_max_anchors,
        test_force_misses_after_us,
    }))
}

/// P1 switch execution (the S3 make-before-break path). Explicit inputs,
/// never defaults: the stage-9 values (effect timeout 2000 ms, retries 20/2)
/// are what the runner is expected to pass, but they are not exp2 registered
/// parameters.
struct P1RuntimeConfig {
    switch: SwitchConfig,
    initial_retry_limit: u32,
    switch_retry_limit: u32,
}

fn p1_runtime_config(args: &Args) -> Result<Option<P1RuntimeConfig>> {
    if args.arm != Arm::P1 {
        return Ok(None);
    }
    let controller_only = args.s3_window_ms.is_some()
        || args.s3_ewma_alpha.is_some()
        || args.s3_miss_streak_threshold.is_some()
        || args.s3_violation_ratio_threshold.is_some()
        || args.s3_target_skew_ms.is_some()
        || args.s3_recovery_fraction.is_some()
        || args.s3_haptic_critical_stable_ms.is_some()
        || args.s3_recovery_stable_ms.is_some()
        || args.s3_cooldown_ms.is_some()
        || args.s3_min_paired_samples.is_some()
        || args.s3_max_window_samples.is_some()
        || args.s3_deadline_max_anchors.is_some()
        || args.s3_test_mode
        || args.s3_test_force_misses_after_ms.is_some();
    if controller_only {
        bail!("--arm p1 runs the exp2 pair-miss FSM; the stage-9 S3 controller options do not apply");
    }
    let switch = SwitchConfig {
        effect_timeout_us: ms_to_us(
            args.s3_effect_timeout_ms
                .context("--arm p1 requires --s3-effect-timeout-ms")?,
            "s3-effect-timeout-ms",
        )?,
    };
    switch
        .validate()
        .map_err(|error| anyhow::anyhow!("invalid P1 switch config: {error:?}"))?;
    Ok(Some(P1RuntimeConfig {
        switch,
        initial_retry_limit: args
            .s3_initial_retry_limit
            .context("--arm p1 requires --s3-initial-retry-limit")?,
        switch_retry_limit: args
            .s3_switch_retry_limit
            .context("--arm p1 requires --s3-switch-retry-limit")?,
    }))
}

fn phase4_transport(args: &Args) -> Option<Phase4TransportMeta> {
    match args.arm {
        Arm::S3npaPrime | Arm::P0np | Arm::P0 | Arm::P1 => Some(Phase4TransportMeta {
            arm: args.arm.as_str(),
            pc_subgroup_mapping: "frame-per-subgroup",
            pc_publisher_priority: 1,
            haptic_publisher_priority: 0,
            publisher_priority_profile: "relative-haptic0-pc1",
            data_priority_mapping: args.data_priority_mapping.as_str(),
            pc_delivery_timeout_ms: args.pc_delivery_timeout_ms,
        }),
        Arm::B1 | Arm::S1 | Arm::Calibration => None,
        Arm::M1 => Some(Phase4TransportMeta {
            arm: "m1",
            pc_subgroup_mapping: "frame-per-subgroup",
            pc_publisher_priority: 128,
            haptic_publisher_priority: 128,
            publisher_priority_profile: "equal-128",
            data_priority_mapping: args.data_priority_mapping.as_str(),
            pc_delivery_timeout_ms: None,
        }),
        Arm::S2 | Arm::S2Eq | Arm::S3 | Arm::S3np | Arm::S3r => Some(Phase4TransportMeta {
            arm: args.arm.as_str(),
            pc_subgroup_mapping: "frame-per-subgroup",
            pc_publisher_priority: if args.arm == Arm::S2Eq { 128 } else { 1 },
            haptic_publisher_priority: if args.arm == Arm::S2Eq { 128 } else { 0 },
            publisher_priority_profile: if args.arm == Arm::S2Eq {
                "equal-128"
            } else {
                "relative-haptic0-pc1"
            },
            data_priority_mapping: args.data_priority_mapping.as_str(),
            pc_delivery_timeout_ms: args.pc_delivery_timeout_ms,
        }),
    }
}

/// The declared topology must match the wiring this process actually builds.
///
/// `--listen` accepts an inbound session from the sender with no forwarding
/// element in between (`Md`); its absence dials a relay (`M`). Declaring one and
/// building the other would write a log whose `topology` is a lie, and the whole
/// point of the axis is that `Md − M` is read off that field.
fn validate_topology(topology: Topology, listening: bool) -> Result<()> {
    match (topology, listening) {
        (Topology::Direct, false) => bail!(
            "--topology direct requires --listen: without it this receiver dials \
             a relay, which is the relay topology"
        ),
        (Topology::Relay, true) => bail!(
            "--topology relay must not be combined with --listen: --listen is the \
             direct (relay-free) path"
        ),
        _ => Ok(()),
    }
}

/// Stage-5 boundary: shared_fifo is a B1/frame-only control configuration.
/// The raw receive trace (`--receive-trace`) stays available: it records
/// transport boundaries per WIRE track (`track`/`track_hex` = "mixed",
/// group/subgroup/object_id) without decoding the header, so P1 is traced
/// exactly like P2/P3 and joins to TX rows through `transport_track`.
fn validate_queue_policy(
    queue_policy: QueuePolicy,
    arm: Arm,
    payload_mode: PayloadMode,
) -> Result<()> {
    if queue_policy != QueuePolicy::SharedFifo {
        return Ok(());
    }
    if arm != Arm::B1 {
        bail!("--queue-policy shared_fifo requires --arm b1");
    }
    if payload_mode != PayloadMode::Frame {
        bail!("--queue-policy shared_fifo requires --payload-mode frame");
    }
    Ok(())
}

/// M1 defaults, recorded in the L2 meta row. Not experimental parameters of
/// any method: they bound the device-free output stage only.
const L2_DEFAULT_QUEUE_CAPACITY: usize = 256;
const L2_ROW_CAPACITY: usize = 65_536;
const L2_DEFAULT_REPORT_WINDOW_MS: u64 = 1_000;
/// Bound of the per-object tracking sets (a 30 s run has 3,600 objects).
const L2_MAX_TRACKED_OBJECTS: usize = 65_536;

/// The haptic ALSA placement mode from `--l2-alsa-placement` and its two
/// aligned-only values (contract `md/20261104_실험4_계약.md` §3, registration
/// `md/20261105_실험4_사전등록_문안.md` §2-1). Absent = `PlacementMode::None`,
/// the legacy placement: an experiment-2/3 argv builds the configuration it
/// built before these flags existed. Refused here: any placement flag with
/// `--l2-alsa-latency-bound-frames`, c or W without `aligned`, `aligned`
/// without both. The value ranges (c >= 0, 1 <= W <= buffer - period) are
/// `PlacementConfig::validate`'s, applied by `L2Config::validate`.
fn l2_alsa_placement_mode(args: &Args) -> Result<skew_moq::l2_haptic::PlacementMode> {
    use skew_moq::l2_haptic::PlacementMode;
    let (c, w) = (args.l2_alsa_align_offset_us, args.l2_alsa_write_ahead_frames);
    if (args.l2_alsa_placement.is_some() || c.is_some() || w.is_some())
        && args.l2_alsa_latency_bound_frames.is_some()
    {
        bail!(
            "--l2-alsa-latency-bound-frames (experiment-3 sink mode A) must not be combined with \
             --l2-alsa-placement/--l2-alsa-align-offset-us/--l2-alsa-write-ahead-frames \
             (experiment 4 has no latency bound)"
        );
    }
    match args.l2_alsa_placement {
        Some(CliPlacement::Aligned) => Ok(PlacementMode::Aligned {
            align_offset_us: c.context("--l2-alsa-placement aligned requires --l2-alsa-align-offset-us <c in us>")?,
            write_ahead_frames: w
                .context("--l2-alsa-placement aligned requires --l2-alsa-write-ahead-frames <W in frames>")?,
        }),
        placement => {
            if c.is_some() || w.is_some() {
                bail!("--l2-alsa-align-offset-us and --l2-alsa-write-ahead-frames require --l2-alsa-placement aligned");
            }
            Ok(match placement {
                Some(CliPlacement::Fifo) => PlacementMode::Fifo,
                _ => PlacementMode::None,
            })
        }
    }
}

/// Validate the L2 output-stage options before any log is opened. `Ok(None)`
/// for `--l2-sink none`, which must also carry no other L2 option.
fn l2_output_config(args: &Args) -> Result<Option<(PathBuf, skew_moq::l2_output::L2Config)>> {
    use skew_moq::l2_haptic::PlacementConfig;
    use skew_moq::l2_output::{
        AlsaBackend, AlsaSinkConfig, FakeSinkConfig, L2Config, L2Modality, L2SinkKind,
        WaylandBackendKind, WaylandSinkConfig, ALSA_DEFAULT_BUFFER_FRAMES, ALSA_DEFAULT_DEVICE,
        ALSA_DEFAULT_PERIOD_FRAMES, ALSA_DEFAULT_PREFILL_FRAMES, ALSA_DEFAULT_QUEUE_FRAMES,
        ALSA_DEFAULT_STATUS_INTERVAL_US, ALSA_DEFAULT_TARGET_FILL_FRAMES, ALSA_READY_TIMEOUT_US,
        ALSA_RELEASE_TIMEOUT_US, WAYLAND_DEFAULT_BUFFERS, WAYLAND_READY_TIMEOUT_US,
        WAYLAND_RELEASE_TIMEOUT_US,
    };
    let fake_given =
        args.l2_fake_pc_offset_us.is_some() || args.l2_fake_haptic_offset_us.is_some();
    let alsa_given = args.l2_alsa_device.is_some()
        || args.l2_alsa_period_frames.is_some()
        || args.l2_alsa_buffer_frames.is_some()
        || args.l2_alsa_target_fill_frames.is_some()
        || args.l2_alsa_prefill_frames.is_some()
        || args.l2_alsa_queue_frames.is_some()
        || args.l2_alsa_latency_bound_frames.is_some()
        || args.l2_alsa_placement.is_some()
        || args.l2_alsa_align_offset_us.is_some()
        || args.l2_alsa_write_ahead_frames.is_some()
        || args.l2_alsa_status_interval_us.is_some();
    let wayland_given = args.l2_wayland_tiers_meta.is_some() || args.l2_wayland_buffers.is_some();
    let sinks = match args.l2_sink {
        L2SinkArg::None => {
            if args.l2_log.is_some()
                || fake_given
                || alsa_given
                || wayland_given
                || args.l2_queue_capacity.is_some()
                || args.l2_report_window_ms.is_some()
            {
                bail!("--l2-log/--l2-fake-*/--l2-alsa-*/--l2-wayland-*/--l2-queue-capacity/--l2-report-window-ms require an --l2-sink other than none");
            }
            return Ok(None);
        }
        L2SinkArg::Sinks(sinks) => sinks,
    };
    let wayland = if sinks.pc == L2SinkKind::Wayland {
        let tiers_path = args
            .l2_wayland_tiers_meta
            .as_ref()
            .context("--l2-sink pc=wayland requires --l2-wayland-tiers-meta")?;
        let tiers = skew_moq::l2_pc::TierScales::load(tiers_path).map_err(anyhow::Error::msg)?;
        Some(WaylandSinkConfig {
            backend: WaylandBackendKind::Display,
            representation: match args.representation {
                Representation::Bin => skew_moq::l2_pc::PcRepresentation::Bin,
                Representation::Draco => skew_moq::l2_pc::PcRepresentation::Draco,
            },
            tiers,
            buffers: args.l2_wayland_buffers.unwrap_or(WAYLAND_DEFAULT_BUFFERS),
            ready_timeout_us: WAYLAND_READY_TIMEOUT_US,
            release_timeout_us: WAYLAND_RELEASE_TIMEOUT_US,
            // The receiver never writes the probe-only diagnostics file.
            diagnostics: None,
        })
    } else {
        if wayland_given {
            bail!("--l2-wayland-* options require --l2-sink pc=wayland,haptic=<kind>");
        }
        None
    };
    let alsa = if sinks.haptic == L2SinkKind::Alsa {
        let mode = l2_alsa_placement_mode(args)?;
        Some(AlsaSinkConfig {
            backend: AlsaBackend::Device {
                name: args.l2_alsa_device.clone().unwrap_or_else(|| ALSA_DEFAULT_DEVICE.to_string()),
            },
            placement: PlacementConfig {
                period_frames: args.l2_alsa_period_frames.unwrap_or(ALSA_DEFAULT_PERIOD_FRAMES),
                buffer_frames: args.l2_alsa_buffer_frames.unwrap_or(ALSA_DEFAULT_BUFFER_FRAMES),
                target_fill_frames: args
                    .l2_alsa_target_fill_frames
                    .unwrap_or(ALSA_DEFAULT_TARGET_FILL_FRAMES),
                prefill_frames: args.l2_alsa_prefill_frames.unwrap_or(ALSA_DEFAULT_PREFILL_FRAMES),
                queue_limit_frames: args.l2_alsa_queue_frames.unwrap_or(ALSA_DEFAULT_QUEUE_FRAMES),
                latency_bound_frames: args.l2_alsa_latency_bound_frames,
                mode,
            },
            status_interval_us: args
                .l2_alsa_status_interval_us
                .unwrap_or(ALSA_DEFAULT_STATUS_INTERVAL_US),
            ready_timeout_us: ALSA_READY_TIMEOUT_US,
            release_timeout_us: ALSA_RELEASE_TIMEOUT_US,
            // The receiver never writes the probe-only diagnostics file.
            diagnostics: None,
        })
    } else {
        if alsa_given {
            bail!("--l2-alsa-* options require --l2-sink pc=<kind>,haptic=alsa");
        }
        None
    };
    let any_fake = L2Modality::ALL.iter().any(|m| sinks.of(*m) == L2SinkKind::Fake);
    // The registered 1-D ladder (B1, S1, S2, S3, S3R), or experiment 2: with
    // the exp2 recorder the L2 submits come from the recorder's release rows
    // (exp2_recorder L2 link: one submit per exp2 release row, same time),
    // for b1/s1 and the exp2 arms (s3npa-prime, p0np, p0, p1) alike. M1/S2Eq
    // share the S1 dispatcher but are not 1-D methods; s3np has no hook. The
    // exp2 recorder itself refuses every other arm.
    let exp2 = args.exp2_out.is_some();
    let calibration = args.arm == Arm::Calibration;
    if !(matches!(args.arm, Arm::B1 | Arm::S1 | Arm::S2 | Arm::S3 | Arm::S3r)
        || (exp2 && args.arm.is_exp2_core())
        || calibration)
    {
        bail!(
            "--l2-sink supports only --arm b1|s1|s2|s3|s3r, or an exp2 arm with the exp2 recorder, not {}",
            args.arm.as_str()
        );
    }
    // exp2: the L2 close deadline is T_cut = H + G_report,L2, and G_report,L2
    // is a §0-3 slot passed by the runner — never the 1-D default window.
    if exp2 && args.l2_report_window_ms.is_none() {
        bail!("--l2-sink with the exp2 recorder requires --l2-report-window-ms (= G_report,L2; no default)");
    }
    // §7-1 calibration: G_report,L2 comes OUT of the calibration, so the
    // close window is the calibration-only W_cal (not a slot) — never the
    // 1-D default either.
    if calibration && args.l2_report_window_ms.is_none() {
        bail!("--arm calibration requires --l2-report-window-ms (= W_cal, the calibration-only report window; no default)");
    }
    if args.render || args.audio {
        bail!("--l2-sink replaces the Stage A bridge; do not combine it with --render/--audio");
    }
    let path = args.l2_log.clone().context("--l2-sink other than none requires --l2-log")?;
    if path == args.out {
        bail!("--l2-log must differ from --out");
    }
    // Refuse before the rx log is opened. `L2Output::start` (create_new) and
    // the fstat comparison with the open rx log are the authoritative checks;
    // this one only fails earlier. `symlink_metadata` sees a dangling link.
    if std::fs::symlink_metadata(&path).is_ok() {
        bail!("--l2-log {} already exists; the L2 log is never overwritten", path.display());
    }
    // Both offsets are required whenever any track is fake (the meta row
    // records both), and refused when none is.
    let fake = if any_fake {
        Some(FakeSinkConfig::offsets(
            args.l2_fake_pc_offset_us
                .context("a fake L2 sink requires --l2-fake-pc-offset-us")?,
            args.l2_fake_haptic_offset_us
                .context("a fake L2 sink requires --l2-fake-haptic-offset-us")?,
        ))
    } else {
        if fake_given {
            bail!("--l2-fake-* options require a fake L2 sink on some track");
        }
        None
    };
    let config = L2Config {
        run_id: args.run_id.clone(),
        method: args.arm.as_str().to_string(),
        sinks,
        fake,
        alsa,
        wayland,
        queue_capacity: args.l2_queue_capacity.unwrap_or(L2_DEFAULT_QUEUE_CAPACITY),
        row_capacity: L2_ROW_CAPACITY,
        report_window_us: ms_to_us(
            args.l2_report_window_ms.unwrap_or(L2_DEFAULT_REPORT_WINDOW_MS),
            "l2-report-window-ms",
        )?,
        max_tracked_objects: L2_MAX_TRACKED_OBJECTS,
    };
    config.validate()?;
    Ok(Some((path, config)))
}

/// Start the L2 output stage AFTER the rx log is open, so the new file can be
/// compared with it: `create_new` refuses any existing path (symlinks and hard
/// links included), and the fstat `(dev, ino)` of the open rx log is excluded
/// before the L2 meta row is written. Checked again on the open handles.
fn start_l2_output(
    args: &Args,
    logger: &Arc<Mutex<JsonlLogger>>,
) -> Result<Option<skew_moq::l2_output::L2Output>> {
    let Some((path, config)) = l2_output_config(args)? else {
        return Ok(None);
    };
    let rx_identity = logger
        .lock()
        .map_err(|_| anyhow::anyhow!("RX logger poisoned"))?
        .file_identity()
        .context("fstat the rx log")?;
    let output = skew_moq::l2_output::L2Output::start_excluding(&path, config, &[rx_identity])?;
    ensure_l2_distinct_from_rx(rx_identity, output.file_identity())?;
    Ok(Some(output))
}

/// [`start_l2_output`], with a device start failure stamped with where the
/// receiver started the stage (`before_session`: the static path starts it
/// before connecting; `after_session_setup`: S3 starts it after SETUP and
/// the namespace handshake).
fn start_l2_output_at(
    args: &Args,
    logger: &Arc<Mutex<JsonlLogger>>,
    start_point: &'static str,
) -> Result<Option<skew_moq::l2_output::L2Output>> {
    start_l2_output(args, logger).map_err(|error| stamp_l2_start_point(error, start_point))
}

/// Put the start point into a typed device start failure; any other error
/// passes unchanged.
fn stamp_l2_start_point(error: anyhow::Error, start_point: &'static str) -> anyhow::Error {
    match error.downcast::<skew_moq::l2_output::L2DeviceStartFailure>() {
        Ok(mut failure) => {
            failure.receiver_start_point = Some(start_point);
            anyhow::Error::new(failure)
        }
        Err(error) => error,
    }
}

fn ensure_l2_distinct_from_rx(rx: (u64, u64), l2: (u64, u64)) -> Result<()> {
    if rx == l2 {
        bail!("--l2-log and --out are the same file (dev {}, ino {})", rx.0, rx.1);
    }
    Ok(())
}

/// A static-path fatal condition stamped where it happens (drain tasks,
/// drain joins). Inert without L2: no clock read, no allocation.
fn stamp_static_fault(
    stamp: &Option<skew_moq::l2_output::L2FaultStamp>,
    cause: impl FnOnce() -> String,
) {
    if let Some(stamp) = stamp {
        stamp.receiver_fault(now_us(), &cause());
    }
}

/// Join the static drains in order. A panicking or failed join is a FAILED
/// track end, stamped for L2 at the moment it is recorded — before the next
/// drain's `.await`, so a later select arm cannot cancel it away.
async fn join_rx_drains(
    drains: &mut [tokio::task::JoinHandle<(&'static str, TrackEnd, String)>],
    stamp: &Option<skew_moq::l2_output::L2FaultStamp>,
) -> Vec<(&'static str, TrackEnd, String)> {
    let mut ends: Vec<(&'static str, TrackEnd, String)> = Vec::new();
    for d in drains.iter_mut() {
        match d.await {
            Ok(t) => ends.push(t),
            Err(e) if e.is_panic() => {
                stamp_static_fault(stamp, || format!("drain task panicked: {e}"));
                ends.push(("?", TrackEnd::Failed, format!("drain task panicked: {e}")))
            }
            Err(e) => {
                stamp_static_fault(stamp, || format!("drain task join error: {e}"));
                ends.push(("?", TrackEnd::Failed, format!("drain task join error: {e}")))
            }
        }
    }
    ends
}

/// Report the receiver's first fatal error to the L2 log (registration §6-1
/// needs its time). Inert unless L2 is enabled: no clock read, no allocation.
fn note_l2_fault(l2: Option<&skew_moq::l2_output::L2Output>, cause: impl FnOnce() -> String) {
    if let Some(l2) = l2 {
        if !l2.receiver_fault_noted() {
            let t_us = now_us();
            l2.receiver_fault(t_us, &cause());
        }
    }
}

tokio::task_local! {
    /// L2 fault stamp of the S3 control task and of the drain tasks it spawns
    /// (registration §6-1). In scope only when L2 is enabled, so with
    /// `--l2-sink none` every stamp below is a failed task-local lookup: no
    /// clock read, no allocation, no row.
    static S3_L2_FAULT: skew_moq::l2_output::L2FaultStamp;
}

/// Stamp a fatal S3 cause AT THE MOMENT it is stored (Codex 106 H1). Called
/// by every store into the S3 `outcome_error` slot (`keep_first_cause`,
/// `set_cause`), by the switch-target fault store, and where the drains count
/// a fatal condition. The earliest stamp wins in L2; the slot's own semantics
/// (first- or last-writer-wins) are untouched.
fn stamp_s3_fault(cause: impl FnOnce() -> String) {
    let _ = S3_L2_FAULT.try_with(|stamp| stamp.receiver_fault(now_us(), &cause()));
}

/// `*slot = Some(error)` exactly as before — last writer wins where the code
/// relied on it — plus the L2 stamp at the storing moment.
fn set_cause(slot: &mut Option<anyhow::Error>, error: anyhow::Error) {
    stamp_s3_fault(|| format!("{error:#}"));
    *slot = Some(error);
}

/// A loop cutoff a TEST can force right after an event was dequeued, so the
/// carried-event path (Codex 106 H2) is driven deterministically through the
/// real control loop. Outside `cfg(test)` there is no seam: the function is a
/// constant `None` and the loop's behaviour is exactly the production one.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[cfg_attr(not(test), allow(dead_code))]
enum S3TestCutoff {
    MaxDuration,
    RetirementError,
}

#[cfg(not(test))]
#[inline(always)]
fn s3_test_cutoff(_run_id: &str, _dequeued: bool) -> Option<S3TestCutoff> {
    None
}

#[cfg(test)]
fn s3_test_cutoff(run_id: &str, dequeued: bool) -> Option<S3TestCutoff> {
    s3_test_seam::take(run_id, dequeued)
}

/// Per-run test plans: fire `cutoff` once, right after the `after_dequeued`-th
/// dequeued event of the run with this `run_id`.
#[cfg(test)]
mod s3_test_seam {
    use super::S3TestCutoff;
    use std::collections::HashMap;
    use std::sync::Mutex;

    struct Plan {
        after_dequeued: u64,
        seen: u64,
        cutoff: S3TestCutoff,
        fired: bool,
    }

    static PLANS: Mutex<Option<HashMap<String, Plan>>> = Mutex::new(None);

    pub fn arm(run_id: &str, after_dequeued: u64, cutoff: S3TestCutoff) {
        let mut plans = PLANS.lock().unwrap_or_else(|p| p.into_inner());
        plans.get_or_insert_with(HashMap::new).insert(
            run_id.to_string(),
            Plan { after_dequeued, seen: 0, cutoff, fired: false },
        );
    }

    pub fn fired(run_id: &str) -> bool {
        let plans = PLANS.lock().unwrap_or_else(|p| p.into_inner());
        plans.as_ref().and_then(|p| p.get(run_id)).is_some_and(|plan| plan.fired)
    }

    pub fn take(run_id: &str, dequeued: bool) -> Option<S3TestCutoff> {
        let mut plans = PLANS.lock().unwrap_or_else(|p| p.into_inner());
        let plan = plans.as_mut()?.get_mut(run_id)?;
        if plan.fired || !dequeued {
            return None;
        }
        plan.seen += 1;
        if plan.seen < plan.after_dequeued {
            return None;
        }
        plan.fired = true;
        Some(plan.cutoff)
    }

    /// A scripted action run ONCE between exit drain pass 1 and the
    /// subscription teardown of the run with this id (1-D §11-7 M2 work order
    /// (6)): it receives the rx logger and may publish on the still-open
    /// scripted tracks, so objects can arrive between the passes
    /// deterministically. Taken (removed) when run.
    pub type BetweenPasses = Box<
        dyn FnOnce(
                std::sync::Arc<Mutex<skew_moq::JsonlLogger>>,
            ) -> std::pin::Pin<Box<dyn std::future::Future<Output = ()> + Send>>
            + Send,
    >;

    static BETWEEN: Mutex<Option<HashMap<String, BetweenPasses>>> = Mutex::new(None);

    pub fn arm_between_exit_passes(run_id: &str, action: BetweenPasses) {
        let mut plans = BETWEEN.lock().unwrap_or_else(|p| p.into_inner());
        plans.get_or_insert_with(HashMap::new).insert(run_id.to_string(), action);
    }

    pub async fn between_exit_passes(
        run_id: &str,
        logger: &std::sync::Arc<Mutex<skew_moq::JsonlLogger>>,
    ) {
        let action = {
            let mut plans = BETWEEN.lock().unwrap_or_else(|p| p.into_inner());
            plans.as_mut().and_then(|p| p.remove(run_id))
        };
        if let Some(action) = action {
            action(logger.clone()).await;
        }
    }
}

/// Close the L2 output stage (registration §3-5 order, see `L2Output::finish`)
/// off the async runtime. Returns whether the instrumentation is intact.
async fn finish_l2_output(output: skew_moq::l2_output::L2Output) -> Result<skew_moq::l2_output::L2Summary> {
    let sinks = output.sinks();
    let summary = tokio::task::spawn_blocking(move || output.finish())
        .await
        .context("L2 finish task join")??;
    if !summary.integrity_ok(sinks) {
        eprintln!("[rx] L2 instrumentation integrity failure: {summary:?}");
    }
    Ok(summary)
}

/// Hand one released object to the L2 output stage. Called ONLY at the
/// actual release points: the B1 branch of the drain (B1's rx row, with
/// `t_play == t_recv`, is its release), `dispatch_playout_actions` after
/// `try_log_release` (S1/S2/S3R) and `dispatch_s3_playout_actions` after
/// `try_log_release_s3` (S3, the released route copy only). Never blocks.
/// `object` is the released object's bytes (header + payload); the payload
/// slice after the 32-byte header is handed over by reference count only (no
/// copy) — the haptic device sink plays it, the null/fake sinks drop it.
fn submit_l2_release(
    l2: &skew_moq::l2_output::L2Submitter,
    h: &Header,
    t_release: u64,
    route: Option<(&'static str, u64)>,
    object: &Bytes,
) {
    let modality = match h.track_id {
        TRACK_PC => skew_moq::l2_output::L2Modality::Pc,
        TRACK_HAPTIC => skew_moq::l2_output::L2Modality::Haptic,
        _ => return,
    };
    let payload = (object.len() >= HDR).then(|| object.slice(HDR..));
    l2.submit_payload(
        skew_moq::l2_output::L2Identity {
            modality,
            tier: h.tier,
            seq: h.seq,
            pts_us: h.pts_us,
            event_id: h.event_id,
            route,
        },
        t_release,
        payload,
    );
}

fn validate_phase4_v5_args(args: &Args) -> Result<()> {
    if args.arm != Arm::B1 && args.payload_mode != PayloadMode::Frame {
        bail!(
            "--arm {} requires --payload-mode frame; equal-chunk is a B1 negative ablation only",
            args.arm.as_str()
        );
    }
    if (matches!(args.arm, Arm::S2 | Arm::S2Eq | Arm::S3 | Arm::S3np | Arm::S3r)
        || args.arm.is_exp2_core())
        && args.data_priority_mapping != DataPriorityMapping::MoqtV2
    {
        bail!(
            "--arm {} requires --data-priority-mapping moqt-v2 in the v5 generation",
            args.arm.as_str()
        );
    }
    Ok(())
}

// ---------------------------------------------------------------------------
// Experiment 2 (WP3): recorder wiring shared by the static and P1 paths.
// ---------------------------------------------------------------------------

type Exp2File = std::fs::File;
/// `None` until the PhaseControl t0 is known and the exp2 JSONL is open.
type Exp2Shared = Arc<Mutex<Option<Exp2Recorder<Exp2File>>>>;

/// One admitted arrival handed from a drain to the exp2 scheduler task.
#[derive(Debug, Clone, Copy)]
struct Exp2Input {
    modality: skew_moq::exp2_playout::Modality,
    index: u32,
    t_recv_us: u64,
}

/// Bounded exp2 ingress, the same bound as the S1 ingress (2 × 4096).
const EXP2_INGRESS_CAPACITY: usize = 2 * 4096;
/// Phase-control wait, the sender's bound (`moq_sender` uses 30 s).
const EXP2_PHASE_WAIT: Duration = Duration::from_secs(30);

/// The PhaseControl `arm` field is the topology (`M` relay / `Md` direct),
/// exactly as the sender computes it, so both ends read the same file.
fn exp2_phase_arm(topology: Topology) -> &'static str {
    match topology {
        Topology::Relay => "M",
        Topology::Direct => "Md",
    }
}

async fn exp2_wait_t0(cli: &Exp2Cli) -> Result<skew_moq::phase::PhaseControl> {
    skew_moq::phase::wait_phase_control(
        cli.phase_control.clone(),
        &cli.batch_id,
        &cli.run_id,
        exp2_phase_arm(cli.topology),
        EXP2_PHASE_WAIT,
    )
    .await
    .context("exp2: read the PhaseControl t0")
}

/// Open the exp2 JSONL for the run's single t0: validate the sealed ledger
/// against t0, merge the meta, create the file (create-only) and write meta.
fn exp2_open_recorder(cli: &Exp2Cli, t0_us: u64) -> Result<Exp2Recorder<Exp2File>> {
    use skew_moq::exp2_recorder::{build_meta, load_opportunities, ReceiverMeta};
    let bytes = std::fs::read(&cli.opportunities)
        .with_context(|| format!("read {}", cli.opportunities.display()))?;
    let (ledger, sha) = load_opportunities(&bytes, &cli.run_id, t0_us)?;
    let (meta, g_report_us) = build_meta(
        &cli.meta,
        &ReceiverMeta {
            run_id: &cli.run_id,
            method: cli.method,
            topology: cli.topology.as_str(),
            representation: cli.representation.as_str(),
            t0_us,
            opportunities_sha256: &sha,
            delta_max_us: cli.delta_max_us,
            t_pc_ms: cli.t_pc_ms,
            c_mbps: cli.c_mbps,
            s_bytes: cli.s_bytes,
            scientific_eligible: cli.scientific_eligible,
            extra: cli.meta_extra.clone(),
        },
    )?;
    let file = std::fs::OpenOptions::new()
        .write(true)
        .create_new(true)
        .open(&cli.exp2_out)
        .with_context(|| format!("create exp2 JSONL {} (create-only)", cli.exp2_out.display()))?;
    let mut recorder = Exp2Recorder::new(
        file,
        Box::new(now_us),
        skew_moq::exp2_recorder::Exp2RecorderConfig {
            method: cli.method,
            run_id: cli.run_id.clone(),
            ledger,
            delta_max_us: cli.delta_max_us,
            g_report_us,
        },
    )?;
    recorder.write_meta(meta)?;
    Ok(recorder)
}

/// Contract v4 §9: copy the sender's latest cumulative delivery-timeout
/// sample into the exp2 JSONL (just before the sentinel). Every sender
/// timeout happens by `t0 + 40 s + T_pc < H` (T_pc = Δ_max < B_play), and
/// the sender samples at H, so the sample read at `H + G_report` is final.
/// A missing/unreadable sidecar is an `integrity_warning` (the analyzer then
/// reports the sender count as null) — never a silently filled value.
fn exp2_import_sender_wire(cli: &Exp2Cli, recorder: &mut Exp2Recorder<Exp2File>) -> Result<()> {
    let Some(path) = &cli.sender_wire else { return Ok(()) };
    let latest = std::fs::read_to_string(path).ok().and_then(|text| {
        text.lines()
            .filter_map(|line| serde_json::from_str::<serde_json::Value>(line).ok())
            .filter(|row| row.get("source").and_then(|v| v.as_str()) == Some("sender"))
            .last()
    });
    match latest.as_ref().and_then(|row| row.as_object()) {
        // A malformed sample becomes an integrity_warning inside (counter
        // absent); only a write failure is an error.
        Some(sample) => recorder
            .import_wire_counter(sample, &path.display().to_string())
            .map(|_| ()),
        None => recorder.warn(
            "sender_wire_counter_missing",
            serde_json::json!({"path": path.display().to_string()}),
        ),
    }
}

/// Copy the recorder's legacy-only diagnostics (controller updates, misses)
/// into the legacy receiver log as `info` rows.
fn exp2_flush_side_rows(recorder: &mut Exp2Recorder<Exp2File>, logger: &Arc<Mutex<JsonlLogger>>) -> Result<()> {
    let rows = recorder.take_side_rows();
    if rows.is_empty() {
        return Ok(());
    }
    let mut logger = logger.lock().map_err(|_| anyhow::anyhow!("RX logger poisoned"))?;
    for row in rows {
        logger.try_log_info(&row)?;
    }
    Ok(())
}

/// One additive rx `info` row with the exp2 L2 link counters (`None`: the
/// recorder never opened or its lock was poisoned — `attached:false`).
fn log_exp2_l2_link(
    logger: &Arc<Mutex<JsonlLogger>>,
    stats: Option<&skew_moq::exp2_recorder::Exp2L2Stats>,
    cut: Option<Exp2L2Cut>,
) -> Result<()> {
    let cut_fields = match cut {
        Some(c) => format!(
            ",\"t_cut_us\":{},\"detached_at_us\":{},\"detached\":\"after_seal\"",
            c.t_cut_us, c.detached_at_us
        ),
        None => ",\"t_cut_us\":null,\"detached\":\"at_shutdown\"".to_string(),
    };
    let body = match stats {
        Some(s) => format!(
            "\"event\":\"exp2_l2_link\",\"attached\":true,\"rule\":\"one L2 submit attempt per exp2 release row (t_release_us <= H), same t_release_us\",\"held\":{},\"submit_attempted\":{},\"submit_accepted\":{},\"discarded_before_submit\":{},\"refused_after_close\":{},\"refused_sink_gone\":{},\"release_after_h\":{},\"disposed\":{},\"missing_payload\":{},\"cap_refused\":{},\"held_at_seal\":{},\"held_at_detach\":{},\"max_held_bytes\":{},\"held_bytes_cap\":{}{cut_fields}",
            s.held,
            s.submit_attempted,
            s.submit_accepted,
            s.discarded_before_submit,
            s.refused_after_close,
            s.refused_sink_gone,
            s.release_after_h,
            s.disposed,
            s.missing_payload,
            s.cap_refused,
            s.held_at_seal,
            s.held_at_detach,
            s.max_held_bytes,
            skew_moq::exp2_recorder::EXP2_L2_HELD_BYTES_CAP,
        ),
        None => format!("\"event\":\"exp2_l2_link\",\"attached\":false{cut_fields}"),
    };
    logger
        .lock()
        .map_err(|_| anyhow::anyhow!("RX logger poisoned"))?
        .try_log_info(&body)?;
    Ok(())
}

/// exp2 + L2: start the L2 close with the absolute deadline `T_cut` (Codex
/// 155 P1-1; `L2Output::start_close_until`) and record it in the rx log. The
/// stage stays owned by the caller, so every later fault stamp still reaches
/// the sentinel. A start after `T_cut` is not hidden: its rx row says so
/// (`started_after_t_cut`). The writer does NOT re-check terminals it wrote
/// before such a late start (Codex 156a), so a late start must be rejected
/// from that row, not from the L2 file alone.
fn exp2_l2_start_close(
    l2: Option<&mut skew_moq::l2_output::L2Output>,
    cut: Exp2L2Cut,
    logger: &Arc<Mutex<JsonlLogger>>,
) {
    l2_start_close_at_cut(l2, cut, logger, L2CloseRule::Exp2);
}

/// Which absolute-close rule a cut hand-over applies: the strings of its rx
/// rows and fault causes (the experiment-2 ones are unchanged).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum L2CloseRule {
    /// `T_cut = H + G_report,L2` (Codex 155 P1-1).
    Exp2,
    /// Registration §7-1 calibration: `H_cal + W_cal` (W_cal = the
    /// calibration-only report window, not a slot).
    Calibration,
}

impl L2CloseRule {
    fn close_event(self) -> &'static str {
        match self {
            Self::Exp2 => "exp2_l2_close",
            Self::Calibration => "cal_l2_close",
        }
    }

    fn rule_text(self) -> &'static str {
        match self {
            Self::Exp2 => "absolute close deadline T_cut = H + G_report,L2",
            Self::Calibration => "absolute close deadline H_cal + W_cal (W_cal: calibration-only report window, not a slot)",
        }
    }

    fn close_failed(self) -> &'static str {
        match self {
            Self::Exp2 => "exp2 L2 close at T_cut failed",
            Self::Calibration => "calibration L2 close at H_cal + W_cal failed",
        }
    }

    fn finish_event(self) -> &'static str {
        match self {
            Self::Exp2 => "exp2_l2_finish",
            Self::Calibration => "cal_l2_finish",
        }
    }

    fn missing_close(self) -> &'static str {
        match self {
            Self::Exp2 => "exp2 run sealed but its L2 close at T_cut never started",
            Self::Calibration => "calibration run sealed but its L2 close at H_cal + W_cal never started",
        }
    }
}

/// [`exp2_l2_start_close`] for either close rule.
fn l2_start_close_at_cut(
    l2: Option<&mut skew_moq::l2_output::L2Output>,
    cut: Exp2L2Cut,
    logger: &Arc<Mutex<JsonlLogger>>,
    rule: L2CloseRule,
) {
    let Some(output) = l2 else { return };
    let started_us = now_us();
    let result = output.start_close_until(cut.t_cut_us);
    let error = result.as_ref().err().map(|e| format!("{e:#}"));
    if let Some(error) = &error {
        if !output.receiver_fault_noted() {
            output.receiver_fault(now_us(), &format!("{}: {error}", rule.close_failed()));
        }
    }
    let body = format!(
        "\"event\":\"{}\",\"rule\":\"{}\",\"t_cut_us\":{},\"detached_at_us\":{},\"close_started_us\":{started_us},\"started_after_t_cut\":{},\"error\":{}",
        rule.close_event(),
        rule.rule_text(),
        cut.t_cut_us,
        cut.detached_at_us,
        started_us >= cut.t_cut_us,
        error.map(|e| format!("\"{}\"", json_escape(&e))).unwrap_or_else(|| "null".into()),
    );
    let logged = logger
        .lock()
        .map_err(|_| anyhow::anyhow!("RX logger poisoned"))
        .and_then(|mut l| l.try_log_info(&body).map_err(anyhow::Error::from));
    if let Err(e) = logged {
        if !output.receiver_fault_noted() {
            output.receiver_fault(now_us(), &format!("{} rx row not written: {e:#}", rule.close_event()));
        }
    }
}

/// exp2 + L2: after the L2 finish, the rx row `exp2_l2_finish` with each
/// lane thread's end instant (Codex 156a P1-2: under `start_close_until`
/// every lane observes its sink until the close deadline unless its device
/// failed). Diagnostic only: the L2 file is already complete, so a failed
/// write is reported on stderr.
fn log_exp2_l2_finish(logger: &Arc<Mutex<JsonlLogger>>, summary: &skew_moq::l2_output::L2Summary) {
    log_l2_finish_row(logger, summary, L2CloseRule::Exp2);
}

/// [`log_exp2_l2_finish`] for either close rule.
fn log_l2_finish_row(
    logger: &Arc<Mutex<JsonlLogger>>,
    summary: &skew_moq::l2_output::L2Summary,
    rule: L2CloseRule,
) {
    let opt = |v: Option<u64>| v.map(|t| t.to_string()).unwrap_or_else(|| "null".into());
    let [pc, haptic] = summary.lane_end_us;
    let held = summary
        .close_deadline_us
        .map(|d| summary.lane_end_us.iter().all(|end| end.is_some_and(|t| t >= d)));
    let body = format!(
        "\"event\":\"{}\",\"finish_start_us\":{},\"close_deadline_us\":{},\"lane_end_us\":{{\"pc\":{},\"haptic\":{}}},\"lanes_ended_at_or_after_deadline\":{}",
        rule.finish_event(),
        opt(summary.finish_start_us),
        opt(summary.close_deadline_us),
        opt(pc),
        opt(haptic),
        held.map(|b| b.to_string()).unwrap_or_else(|| "null".into()),
    );
    let logged = logger
        .lock()
        .map_err(|_| anyhow::anyhow!("RX logger poisoned"))
        .and_then(|mut l| l.try_log_info(&body).map_err(anyhow::Error::from));
    if let Err(e) = logged {
        eprintln!("[rx] {} rx row not written: {e:#}", rule.finish_event());
    }
}

/// exp2 + L2 (static path): the pending seal hand-over of `T_cut`. `rx` is
/// `None` once the hand-over resolved (applied, or the sender went away).
struct Exp2CutHandoff {
    rx: Option<tokio::sync::oneshot::Receiver<Exp2L2Cut>>,
    /// The close rule the cut applies (row and fault strings).
    rule: L2CloseRule,
}

impl Exp2CutHandoff {
    /// The hand-over resolved: apply the cut (if one was sent).
    fn resolve(
        &mut self,
        got: std::result::Result<Exp2L2Cut, tokio::sync::oneshot::error::RecvError>,
        l2: &mut Option<skew_moq::l2_output::L2Output>,
        logger: &Arc<Mutex<JsonlLogger>>,
    ) {
        self.rx = None;
        if let Ok(cut) = got {
            l2_start_close_at_cut(l2.as_mut(), cut, logger, self.rule);
        }
    }

    /// Apply a cut that is already waiting (no wait).
    fn poll_now(&mut self, l2: &mut Option<skew_moq::l2_output::L2Output>, logger: &Arc<Mutex<JsonlLogger>>) {
        use tokio::sync::oneshot::error::TryRecvError;
        let Some(rx) = self.rx.as_mut() else { return };
        match rx.try_recv() {
            Ok(cut) => self.resolve(Ok(cut), l2, logger),
            Err(TryRecvError::Closed) => self.rx = None,
            Err(TryRecvError::Empty) => {}
        }
    }
}

/// The static path's wait for the end of reception: both drains finished,
/// the session ended, or `--max-duration` — the historical three-branch
/// `select!`, unchanged (Tokio's random start among exactly these three
/// branches).
async fn wait_rx_end_three<D, S>(
    all_drains: D,
    session_run: &mut S,
    deadline: tokio::time::Instant,
    l2_output: Option<&skew_moq::l2_output::L2Output>,
) -> Drained
where
    D: std::future::Future<Output = Vec<(&'static str, TrackEnd, String)>>,
    S: std::future::Future + Unpin,
    S::Output: std::fmt::Debug,
{
    // L2 (registration §6-1; 1-D §11-7 M2 work order (7), Codex 107): the
    // session/max-duration end is stamped inside its select arm at the
    // moment it is decided, BEFORE the stderr write (a blocked stderr pipe
    // would otherwise delay the recorded time). Inert without L2.
    tokio::select! {
        ends = all_drains => Drained::Ends(ends),
        r = &mut *session_run => {
            let detail = format!("{r:?}");
            note_l2_fault(l2_output, || {
                format!("session ended before tracks closed: {detail}")
            });
            eprintln!("[rx] session ended before tracks closed: {detail}");
            Drained::SessionArm(detail)
        }
        _ = tokio::time::sleep_until(deadline) => {
            note_l2_fault(l2_output, || {
                "max-duration reached — reception is INCOMPLETE".to_string()
            });
            eprintln!("[rx] max-duration reached — reception is INCOMPLETE");
            Drained::Timeout
        }
    }
}

/// [`wait_rx_end_three`], plus (exp2 + L2 only, `cut`) the seal hand-over of
/// `T_cut`. Without `cut` (every other mode) it IS the three-branch wait
/// (Codex 156a P2: a fourth branch, disabled or pending, moves Tokio's
/// tie-break start point). With a pending hand-over, an outer `biased`
/// select polls the hand-over first and otherwise the same three-branch
/// wait, which alone decides the outcome (so ties among the three outcomes
/// stay 1/3 each); a hand-over ready together with an outcome is applied
/// first.
async fn wait_rx_end<D, S>(
    all_drains: D,
    session_run: &mut S,
    deadline: tokio::time::Instant,
    l2_output: &mut Option<skew_moq::l2_output::L2Output>,
    cut: Option<&mut Exp2CutHandoff>,
    logger: &Arc<Mutex<JsonlLogger>>,
) -> Drained
where
    D: std::future::Future<Output = Vec<(&'static str, TrackEnd, String)>>,
    S: std::future::Future + Unpin,
    S::Output: std::fmt::Debug,
{
    let Some(cut) = cut else {
        return wait_rx_end_three(all_drains, session_run, deadline, l2_output.as_ref()).await;
    };
    tokio::pin!(all_drains);
    loop {
        let Some(rx) = cut.rx.as_mut() else {
            return wait_rx_end_three(&mut all_drains, session_run, deadline, l2_output.as_ref()).await;
        };
        tokio::select! {
            biased;
            got = rx => cut.resolve(got, l2_output, logger),
            d = wait_rx_end_three(&mut all_drains, &mut *session_run, deadline, l2_output.as_ref()) => return d,
        }
    }
}

/// The static path's wait for the exp2 recorder task (bounded by
/// `--max-duration`). exp2 + L2: the seal hand-over is still served while
/// waiting (Codex 156a P2: `wait_rx_end` may have ended first), and a cut
/// sent in the task's last poll is applied before returning.
async fn wait_exp2_task<T>(
    task: &mut tokio::task::JoinHandle<T>,
    deadline: tokio::time::Instant,
    l2_output: &mut Option<skew_moq::l2_output::L2Output>,
    cut: Option<&mut Exp2CutHandoff>,
    logger: &Arc<Mutex<JsonlLogger>>,
) -> std::result::Result<std::result::Result<T, tokio::task::JoinError>, tokio::time::error::Elapsed> {
    let Some(cut) = cut else {
        return tokio::time::timeout_at(deadline, task).await;
    };
    let result = loop {
        let Some(rx) = cut.rx.as_mut() else {
            break tokio::time::timeout_at(deadline, &mut *task).await;
        };
        tokio::select! {
            biased;
            got = rx => cut.resolve(got, l2_output, logger),
            r = tokio::time::timeout_at(deadline, &mut *task) => break r,
        }
    };
    cut.poll_now(l2_output, logger);
    result
}

/// exp2 + L2, right before the L2 finish: a SEALED run must have started its
/// close at the absolute `T_cut` (Codex 156a P2). Reaching `finish` without
/// it would silently apply the 1-D relative deadline instead, so it is a
/// recorded receiver fault (fail closed). An unsealed run keeps the relative
/// fallback (it has failed through its exp2 outcome already). Returns
/// whether the fault was raised.
fn exp2_l2_require_close_at_cut(sealed: bool, l2: Option<&skew_moq::l2_output::L2Output>) -> bool {
    l2_require_close_at_cut(sealed, l2, L2CloseRule::Exp2)
}

/// [`exp2_l2_require_close_at_cut`] for either close rule.
fn l2_require_close_at_cut(
    sealed: bool,
    l2: Option<&skew_moq::l2_output::L2Output>,
    rule: L2CloseRule,
) -> bool {
    let Some(output) = l2 else { return false };
    if !sealed || output.close_started() {
        return false;
    }
    note_l2_fault(Some(output), || {
        format!("{}: finish would apply the relative deadline", rule.missing_close())
    });
    eprintln!("[rx] {}", rule.missing_close());
    true
}

/// Static-path drain hook: offer a received (non-warm-up) object to the exp2
/// recorder.  Returns the admitted slot, if any.  Failures are counted and
/// fail the run at shutdown (they are never silently dropped).  `payload` is
/// the complete object for the recorder's L2 link (`None` without L2): the
/// recorder holds it until the slot's terminal row and submits it right after
/// the slot's exp2 release row.
fn exp2_drain_admit(
    exp2: &Exp2Shared,
    header: Header,
    t_recv: u64,
    failures: &AtomicU64,
    payload: Option<skew_moq::exp2_recorder::Exp2L2Payload>,
    l2_fault: Option<&skew_moq::l2_output::L2FaultStamp>,
) -> Option<(skew_moq::exp2_playout::Modality, u32)> {
    use skew_moq::exp2_recorder::{Admission, Exp2Rx};
    let mut guard = match exp2.lock() {
        Ok(guard) => guard,
        Err(_) => {
            exp2_drain_failure(failures, l2_fault, || "exp2 recorder poisoned (drain admit)".into());
            return None;
        }
    };
    let Some(recorder) = guard.as_mut() else {
        // A measurement object before t0 is known: the run cannot be
        // recorded faithfully.
        exp2_drain_failure(failures, l2_fault, || {
            "exp2: measurement object before the recorder was ready".into()
        });
        eprintln!("[rx] exp2: measurement object before the recorder was ready");
        return None;
    };
    match recorder.admit_with_payload(
        Exp2Rx {
            header,
            route_generation: 0,
            t_recv_us: t_recv,
        },
        payload,
    ) {
        Ok(Admission::Admitted(m, index)) => Some((m, index)),
        Ok(_) => None,
        Err(error) => {
            exp2_drain_failure(failures, l2_fault, || format!("exp2 admit failed: {error:#}"));
            eprintln!("[rx] exp2 admit failed: {error:#}");
            None
        }
    }
}

/// One exp2 drain-side failure: counted (it fails the run at shutdown) and,
/// with L2, stamped NOW as the receiver fault (Codex 155 P2: the first error
/// time is the time the drain saw it, not the later shutdown join), before
/// any stderr write. Inert without L2 apart from the count.
fn exp2_drain_failure(
    failures: &AtomicU64,
    l2_fault: Option<&skew_moq::l2_output::L2FaultStamp>,
    cause: impl FnOnce() -> String,
) {
    failures.fetch_add(1, Ordering::Relaxed);
    if let Some(stamp) = l2_fault {
        if !stamp.receiver_fault_noted() {
            stamp.receiver_fault(now_us(), &cause());
        }
    }
}

fn exp2_drain_ingress_drop(
    exp2: &Exp2Shared,
    slot: (skew_moq::exp2_playout::Modality, u32),
    at_us: u64,
    reason: &str,
    failures: &AtomicU64,
    l2_fault: Option<&skew_moq::l2_output::L2FaultStamp>,
) {
    let ok = exp2
        .lock()
        .ok()
        .and_then(|mut guard| guard.as_mut().map(|r| r.ingress_drop(slot.0, slot.1, at_us, reason)))
        .is_some_and(|result| result.is_ok());
    if !ok {
        exp2_drain_failure(failures, l2_fault, || format!("exp2 ingress drop ({reason}) not recorded"));
    }
}

/// S1 hook: seal the exp2 ledger from inside the S1 task (which owns the
/// scheduler and therefore every admitted object's due) at its first wake
/// with `now >= H + PLAIN_SEAL_EXECUTION_DELAY_US` (Codex 85: not at H, so a
/// `t_recv <= H` object admitted just after H is seen), before anything is
/// dispatched at that wake.
fn exp2_s1_seal_if_due(exp2: &Option<Exp2Shared>, scheduler: &PlayoutScheduler) -> std::io::Result<()> {
    let Some(exp2) = exp2 else { return Ok(()) };
    let mut guard = exp2
        .lock()
        .map_err(|_| std::io::Error::other("exp2 recorder poisoned"))?;
    let Some(recorder) = guard.as_mut() else { return Ok(()) };
    recorder
        .seal_s1_if_due(now_us(), &|pts| scheduler.deadline_us(pts))
        .map(|_| ())
        .map_err(|error| std::io::Error::other(format!("exp2 S1 seal: {error:#}")))
}

/// How long the S1 task may sleep before it must check the exp2 seal: until
/// H + delay once the recorder exists, a short poll before that; `None` (branch
/// disabled, S1 loop unchanged) without exp2 or after the seal.
fn exp2_s1_seal_wait(exp2: &Option<Exp2Shared>) -> Option<Duration> {
    let exp2 = exp2.as_ref()?;
    let guard = exp2.lock().ok()?;
    match guard.as_ref() {
        None => Some(Duration::from_millis(100)),
        Some(recorder) if recorder.is_sealed() => None,
        Some(recorder) => Some(Duration::from_micros(
            recorder.s1_seal_at_us().saturating_sub(now_us()),
        )),
    }
}

/// S1 hook: log one S1 release/drop action into the exp2 ledger.
fn exp2_s1_action(
    exp2: Option<&Exp2Shared>,
    header: &Header,
    at_us: u64,
    due: Option<u64>,
    drop_reason: Option<&str>,
) -> std::io::Result<()> {
    let Some(exp2) = exp2 else { return Ok(()) };
    let mut guard = exp2
        .lock()
        .map_err(|_| std::io::Error::other("exp2 recorder poisoned"))?;
    let Some(recorder) = guard.as_mut() else { return Ok(()) };
    let result = match drop_reason {
        None => recorder.s1_release(header, at_us, due),
        Some(reason) => recorder.s1_drop(header, at_us, reason, due),
    };
    result.map_err(|error| std::io::Error::other(format!("exp2 S1 row: {error:#}")))
}

/// The static-path exp2 task: waits for the PhaseControl t0, opens the
/// recorder, then drives it — admitted arrivals (core methods), wall-clock
/// ticks, the H seal and the closing sentinel at `H + G_report`.  Returns
/// once the sentinel is written.
/// The exp2 + L2 hand-over at the seal: what the static exp2 task gives the
/// receiver's main task so that the L2 stage closes at `T_cut`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct Exp2L2Cut {
    /// `T_cut = H + G_report,L2` (= the recorder's `end_at_us`): the absolute
    /// L2 close deadline, the same instant for every method of the run.
    t_cut_us: u64,
    /// When the link was detached (after the seal: no submit can follow).
    detached_at_us: u64,
}

/// exp2 + L2: `--l2-report-window-ms` and the exp2 meta `g_report_us` are
/// both G_report,L2 (a §0-3 slot passed by the runner); they must agree, and
/// `T_cut = H + G_report,L2` is the recorder's `end_at_us`. No default.
fn exp2_l2_window_matches(window_us: u64, horizon_us: u64, end_at_us: u64) -> Result<u64> {
    let g_report_us = end_at_us.saturating_sub(horizon_us);
    anyhow::ensure!(
        window_us == g_report_us,
        "--l2-report-window-ms ({window_us} us) must equal the exp2 meta g_report_us \
         ({g_report_us} us): both are G_report,L2 and the L2 close deadline is T_cut = H + G_report,L2"
    );
    Ok(end_at_us)
}

#[allow(clippy::too_many_arguments)]
async fn run_exp2_static_task(
    cli: Arc<Exp2Cli>,
    exp2: Exp2Shared,
    input: Option<mpsc::Receiver<Exp2Input>>,
    s1_done: Arc<AtomicBool>,
    logger: Arc<Mutex<JsonlLogger>>,
    // The L2 output stage's submitter, moved into the recorder (L2 link)
    // before any object can be admitted; detached by this task right after
    // the seal (no exp2 release can follow), before the L2 close starts.
    l2: Option<skew_moq::l2_output::L2Submitter>,
    // The L2 fault stamp (Codex 155 P2): a recorder error is stamped when
    // this task returns it, not when `main` later joins the task.
    l2_fault: Option<skew_moq::l2_output::L2FaultStamp>,
    // G_report,L2 from `--l2-report-window-ms` (checked against the meta).
    l2_window_us: Option<u64>,
    // Where the seal hand-over goes (`main` starts the L2 close until T_cut).
    l2_cut: Option<tokio::sync::oneshot::Sender<Exp2L2Cut>>,
) -> Result<()> {
    let result = run_exp2_static_task_body(
        cli, exp2, input, s1_done, logger, l2, l2_window_us, l2_cut,
    )
    .await;
    if let (Err(error), Some(stamp)) = (&result, &l2_fault) {
        if !stamp.receiver_fault_noted() {
            stamp.receiver_fault(now_us(), &format!("exp2 recorder failed: {error:#}"));
        }
    }
    result
}

#[allow(clippy::too_many_arguments)]
async fn run_exp2_static_task_body(
    cli: Arc<Exp2Cli>,
    exp2: Exp2Shared,
    mut input: Option<mpsc::Receiver<Exp2Input>>,
    s1_done: Arc<AtomicBool>,
    logger: Arc<Mutex<JsonlLogger>>,
    l2: Option<skew_moq::l2_output::L2Submitter>,
    l2_window_us: Option<u64>,
    mut l2_cut: Option<tokio::sync::oneshot::Sender<Exp2L2Cut>>,
) -> Result<()> {
    let phase = exp2_wait_t0(&cli).await?;
    let mut recorder = exp2_open_recorder(&cli, phase.t0_us)?;
    if let Some(l2) = l2 {
        if let Some(window_us) = l2_window_us {
            exp2_l2_window_matches(window_us, recorder.horizon_us(), recorder.end_at_us())?;
        }
        recorder.attach_l2(l2).context("attach the exp2 L2 link")?;
    }
    let (horizon, end_at) = (recorder.horizon_us(), recorder.end_at_us());
    *exp2.lock().map_err(|_| anyhow::anyhow!("exp2 recorder poisoned"))? = Some(recorder);
    logger
        .lock()
        .map_err(|_| anyhow::anyhow!("RX logger poisoned"))?
        .try_log_info(&format!(
            "\"event\":\"exp2_recorder_open\",\"method\":\"{}\",\"t0_us\":{},\"horizon_us\":{horizon},\"end_at_us\":{end_at},\"exp2_out\":\"{}\"",
            cli.method.label(),
            phase.t0_us,
            json_escape(&cli.exp2_out.display().to_string()),
        ))?;
    println!(
        "[rx] exp2 recorder: method={} t0={} H={horizon} end={end_at}",
        cli.method.label(),
        phase.t0_us
    );
    let mut pending: Vec<Exp2Input> = Vec::new();
    loop {
        let wake = {
            let mut guard = exp2.lock().map_err(|_| anyhow::anyhow!("exp2 recorder poisoned"))?;
            let recorder = guard.as_mut().expect("opened above");
            if s1_done.load(Ordering::Acquire) {
                recorder.s1_finished();
            }
            recorder.next_wakeup_us()
        };
        let Some(wake) = wake else { break };
        let sleep = tokio::time::sleep(Duration::from_micros(wake.saturating_sub(now_us())));
        match input.as_mut() {
            Some(rx) => {
                tokio::select! {
                    item = rx.recv() => match item {
                        Some(item) => pending.push(item),
                        None => input = None,
                    },
                    _ = sleep => {}
                }
            }
            None => sleep.await,
        }
        if let Some(rx) = input.as_mut() {
            while let Ok(item) = rx.try_recv() {
                pending.push(item);
            }
        }
        let mut guard = exp2.lock().map_err(|_| anyhow::anyhow!("exp2 recorder poisoned"))?;
        let recorder = guard.as_mut().expect("opened above");
        for item in pending.drain(..) {
            recorder.feed_arrival(item.modality, item.index, item.t_recv_us)?;
        }
        if s1_done.load(Ordering::Acquire) {
            recorder.s1_finished();
        }
        let now = now_us();
        recorder.advance(now)?;
        exp2_flush_side_rows(recorder, &logger)?;
        // exp2 + L2: after the seal no release row (and so no L2 submit) can
        // follow: detach the link now and hand T_cut to `main`, which starts
        // the L2 close with that absolute deadline while the drains go on.
        if recorder.is_sealed() && recorder.l2_stats().is_some() {
            let t_cut_us = recorder.end_at_us();
            let stats = recorder.detach_l2();
            let cut = Exp2L2Cut { t_cut_us, detached_at_us: now_us() };
            log_exp2_l2_link(&logger, stats.as_ref(), Some(cut))?;
            if let Some(tx) = l2_cut.take() {
                let _ = tx.send(cut);
            }
        }
        if recorder.is_sealed() && now >= recorder.end_at_us() {
            exp2_import_sender_wire(&cli, recorder)?;
            if recorder.finish(now, skew_moq::exp2_recorder::current_rss_bytes())? {
                break;
            }
            bail!("exp2 sentinel not written (an exp2 write failed earlier)");
        }
    }
    Ok(())
}

/// Released objects whose measured lateness is more negative than this are a
/// clock or scheduler defect, not a fast release: an object cannot legitimately
/// be handed out materially before its own deadline. Counted and reported so the
/// analyzer can reject such a run instead of averaging the impossible values in.
const MAX_NEGATIVE_LATENESS_US: i64 = 1_000;

#[derive(Debug, Default)]
struct PlayoutStats {
    released: u64,
    dropped: u64,
    bridge_observer_dropped: u64,
    /// Releases with `t_release - t_due < -MAX_NEGATIVE_LATENESS_US`.
    negative_lateness: u64,
}

#[allow(clippy::too_many_arguments)]
fn dispatch_playout_actions(
    actions: Vec<PlayoutAction>,
    logger: &Arc<Mutex<JsonlLogger>>,
    bridge: Option<&mpsc::Sender<Bytes>>,
    render: bool,
    audio: bool,
    stats: &mut PlayoutStats,
    // The scheduled release instant of each action, from the scheduler that
    // emitted it (stage-9 decision 9-6 `t_due`).
    due_us: &dyn Fn(&PlayoutAction) -> Option<u64>,
    // Experiment 2: S1 terminals are also logged into the exp2 ledger
    // (logging only; `None` for every other caller).
    exp2: Option<&Exp2Shared>,
    // L2 output stage (1-D M1): released objects only, after the release row.
    // `None` for s3np and whenever `--l2-sink none`.
    l2: Option<&skew_moq::l2_output::L2Submitter>,
) -> std::io::Result<()> {
    for action in actions {
        let t_due = due_us(&action);
        let object = action.object();
        let h = object.header;
        let action_time = now_us().max(object.t_recv);
        match action {
            PlayoutAction::Release(object) => {
                if let Some(t_due) = t_due {
                    let lateness = action_time as i64 - t_due as i64;
                    if lateness < -MAX_NEGATIVE_LATENESS_US {
                        stats.negative_lateness += 1;
                        debug_assert!(
                            false,
                            "released {}us before its deadline: t_release={action_time} \
                             t_due={t_due} track={} seq={}",
                            -lateness,
                            object.track_name(),
                            h.seq
                        );
                    }
                }
                logger.lock().unwrap().try_log_release(
                    object.track_name(),
                    h.tier,
                    h.seq,
                    h.pts_us,
                    h.event_id,
                    action_time,
                    t_due,
                )?;
                if let Some(l2) = l2 {
                    submit_l2_release(l2, &h, action_time, None, &object.bytes);
                }
                exp2_s1_action(exp2, &h, action_time, t_due, None)?;
                stats.released += 1;
                let observe =
                    (h.track_id == TRACK_PC && render) || (h.track_id == TRACK_HAPTIC && audio);
                if observe {
                    if let Some(tx) = bridge {
                        if tx.try_send(object.bytes).is_err() {
                            // Stage-A forwarding remains a best-effort observer
                            // of the headless L1-R sink. Count its loss without
                            // rewriting the already valid release decision.
                            stats.bridge_observer_dropped += 1;
                        }
                    }
                }
            }
            PlayoutAction::Drop { object, reason, .. } => {
                logger.lock().unwrap().try_log_drop(
                    object.track_name(),
                    h.tier,
                    h.seq,
                    h.pts_us,
                    h.event_id,
                    action_time,
                    reason,
                    t_due,
                )?;
                exp2_s1_action(exp2, &h, action_time, t_due, Some(reason))?;
                stats.dropped += 1;
            }
        }
    }
    Ok(())
}

/// Record each armed common timeline (stage-9 decision 9-6 evidence). Shared by
/// the static S1/M1/S2/S3R loop and the S3 receiver, which use the same
/// scheduler, so one timeline can never be logged under two different shapes.
fn log_common_epochs(
    scheduler: &mut PlayoutScheduler,
    logger: &Arc<Mutex<JsonlLogger>>,
    config: PlayoutConfig,
) -> Result<()> {
    for epoch in scheduler.take_new_epochs() {
        logger
            .lock()
            .map_err(|_| anyhow::anyhow!("RX logger poisoned"))?
            .try_log_timeline_epoch(
                "common",
                epoch.monotonic_us,
                epoch.anchor_pts_us,
                epoch.anchor_event_id,
                config.d_play_us,
                epoch.rearm_index,
            )
            .context("failed to record the common playout timeline epoch")?;
    }
    Ok(())
}

/// `dispatch_playout_actions` with the common-timeline scheduler supplying each
/// action's `t_due`.
#[allow(clippy::too_many_arguments)]
fn dispatch_common_actions(
    actions: Vec<PlayoutAction>,
    scheduler: &PlayoutScheduler,
    logger: &Arc<Mutex<JsonlLogger>>,
    bridge: &Option<mpsc::Sender<Bytes>>,
    render: bool,
    audio: bool,
    stats: &mut PlayoutStats,
    exp2: &Option<Exp2Shared>,
    l2: &Option<skew_moq::l2_output::L2Submitter>,
) -> std::io::Result<()> {
    dispatch_playout_actions(
        actions,
        logger,
        bridge.as_ref(),
        render,
        audio,
        stats,
        &|action| scheduler.action_due_us(action),
        exp2.as_ref(),
        l2.as_ref(),
    )
}

#[allow(clippy::too_many_arguments)]
async fn run_playout_scheduler(
    config: PlayoutConfig,
    input: mpsc::Receiver<PlayoutObject>,
    logger: Arc<Mutex<JsonlLogger>>,
    bridge: Option<mpsc::Sender<Bytes>>,
    render: bool,
    audio: bool,
    exp2: Option<Exp2Shared>,
    // Owned by the task so releases in the post-FIN drain are submitted too;
    // dropped when the task returns. `None` with exp2 (the recorder submits).
    l2: Option<skew_moq::l2_output::L2Submitter>,
    // The L2 fault stamp, independent of the submit hook (Codex 155 P2): with
    // exp2 the hook is off but a scheduler error must still be stamped when
    // it happens. `Some` exactly when an L2 stage exists (1-D: whenever `l2`
    // is `Some`, so the 1-D stamp is unchanged).
    l2_fault: Option<skew_moq::l2_output::L2FaultStamp>,
) -> Result<PlayoutStats> {
    let result =
        run_playout_scheduler_body(config, input, logger, bridge, render, audio, exp2, &l2).await;
    // Registration §6-1: the moment the scheduler error is recorded (the task
    // returning it), not when `main` later joins the task. Inert without L2.
    if let (Err(error), Some(stamp)) = (&result, &l2_fault) {
        if !stamp.receiver_fault_noted() {
            stamp.receiver_fault(now_us(), &format!("S1 scheduler failed: {error:#}"));
        }
    }
    result
}

#[allow(clippy::too_many_arguments)]
async fn run_playout_scheduler_body(
    config: PlayoutConfig,
    mut input: mpsc::Receiver<PlayoutObject>,
    logger: Arc<Mutex<JsonlLogger>>,
    bridge: Option<mpsc::Sender<Bytes>>,
    render: bool,
    audio: bool,
    exp2: Option<Exp2Shared>,
    l2: &Option<skew_moq::l2_output::L2Submitter>,
) -> Result<PlayoutStats> {
    let mut scheduler = PlayoutScheduler::new(config).map_err(anyhow::Error::msg)?;
    let mut stats = PlayoutStats::default();

    // Experiment 2 (logging only): with `exp2 == None` the third select arm
    // is disabled and the second select degenerates to `input.recv()`, so the
    // loop is exactly the historical one. With exp2 the task additionally
    // wakes at H to seal the exp2 ledger before dispatching anything later;
    // that wake emits no scheduler action.
    loop {
        let exp2_wait = exp2_s1_seal_wait(&exp2);
        let actions = if let Some(wakeup) = scheduler.next_wakeup_us() {
            let wait = Duration::from_micros(wakeup.saturating_sub(now_us()));
            tokio::select! {
                item = input.recv() => match item {
                    Some(item) => {
                        exp2_s1_seal_if_due(&exp2, &scheduler)?;
                        scheduler.push(item, now_us())
                    }
                    None => break,
                },
                _ = tokio::time::sleep(wait) => {
                    exp2_s1_seal_if_due(&exp2, &scheduler)?;
                    scheduler.advance(now_us())
                }
                _ = tokio::time::sleep(exp2_wait.unwrap_or_default()), if exp2_wait.is_some() => {
                    exp2_s1_seal_if_due(&exp2, &scheduler)?;
                    Vec::new()
                }
            }
        } else {
            tokio::select! {
                item = input.recv() => match item {
                    Some(item) => {
                        exp2_s1_seal_if_due(&exp2, &scheduler)?;
                        scheduler.push(item, now_us())
                    }
                    None => break,
                },
                _ = tokio::time::sleep(exp2_wait.unwrap_or_default()), if exp2_wait.is_some() => {
                    exp2_s1_seal_if_due(&exp2, &scheduler)?;
                    Vec::new()
                }
            }
        };
        log_common_epochs(&mut scheduler, &logger, config)?;
        dispatch_common_actions(actions, &scheduler, &logger, &bridge, render, audio, &mut stats, &exp2, l2)?;
    }

    if !scheduler.is_started() {
        exp2_s1_seal_if_due(&exp2, &scheduler)?;
        let actions = scheduler.finish_without_epoch();
        dispatch_common_actions(actions, &scheduler, &logger, &bridge, render, audio, &mut stats, &exp2, l2)?;
    } else {
        // Producer ended: deterministically drain the bounded timeline, then
        // return so logger finalization cannot race a detached scheduler task.
        while !scheduler.is_empty() {
            let Some(wakeup) = scheduler.next_wakeup_us() else {
                break;
            };
            tokio::time::sleep(Duration::from_micros(wakeup.saturating_sub(now_us()))).await;
            exp2_s1_seal_if_due(&exp2, &scheduler)?;
            let actions = scheduler.advance(now_us());
            dispatch_common_actions(actions, &scheduler, &logger, &bridge, render, audio, &mut stats, &exp2, l2)?;
        }
    }
    Ok(stats)
}

/// Plan 단계 9 method 6 release loop: the same ingress queue, the same
/// `role:"release"`/`role:"drop"` rows and the same bounded-buffer vocabulary as
/// [`run_playout_scheduler`], with exactly ONE difference — the deadline of an
/// object is `t_gen + D_play` on its own track, so nothing waits for an exact
/// PC/haptic anchor pair and no deadline miss on one track can affect the other.
///
/// There is no startup window to fail, so there is also no
/// `finish_without_epoch` path: on producer end every buffered object already
/// has a deadline and the loop below drains them deterministically.
async fn run_s3np_release_scheduler(
    config: skew_moq::s3np::ReleaseConfig,
    mut input: mpsc::Receiver<PlayoutObject>,
    logger: Arc<Mutex<JsonlLogger>>,
    bridge: Option<mpsc::Sender<Bytes>>,
    render: bool,
    audio: bool,
) -> Result<PlayoutStats> {
    let mut scheduler =
        skew_moq::s3np::PerTrackReleaseScheduler::new(config).map_err(anyhow::Error::msg)?;
    let mut stats = PlayoutStats::default();

    // Each track's anchor is recorded the moment it forms. It cannot live on the
    // `role:"meta"` row (written before any object exists), so it is its own
    // append-only row; without it the applied timeline is not reconstructible
    // from the log.
    fn log_epochs(
        scheduler: &mut skew_moq::s3np::PerTrackReleaseScheduler,
        logger: &Arc<Mutex<JsonlLogger>>,
        config: skew_moq::s3np::ReleaseConfig,
    ) -> Result<()> {
        for epoch in scheduler.take_new_epochs() {
            logger
                .lock()
                .map_err(|_| anyhow::anyhow!("RX logger poisoned"))?
                // Same row shape as the common timeline, scoped per track: the
                // analyzer reads one `timeline_epoch` vocabulary for every arm.
                // `rearm_index` is always 0 — a per-track anchor is the first
                // object observed on that track and is never re-armed.
                .try_log_timeline_epoch(
                    epoch.track_name(),
                    epoch.monotonic_us,
                    epoch.pts_us,
                    epoch.event_id,
                    config.d_play_us,
                    0,
                )
                .context("failed to record an s3np track timeline epoch")?;
        }
        Ok(())
    }

    loop {
        let actions = if let Some(wakeup) = scheduler.next_wakeup_us() {
            let wait = Duration::from_micros(wakeup.saturating_sub(now_us()));
            tokio::select! {
                item = input.recv() => match item {
                    Some(item) => scheduler.push(item, now_us()),
                    None => break,
                },
                _ = tokio::time::sleep(wait) => scheduler.advance(now_us()),
            }
        } else {
            match input.recv().await {
                Some(item) => scheduler.push(item, now_us()),
                None => break,
            }
        };
        log_epochs(&mut scheduler, &logger, config)?;
        dispatch_playout_actions(
            actions,
            &logger,
            bridge.as_ref(),
            render,
            audio,
            &mut stats,
            &|action| scheduler.action_due_us(action),
            None,
            // s3np is not a 1-D method: no L2 hook.
            None,
        )?;
    }

    while !scheduler.is_empty() {
        let Some(wakeup) = scheduler.next_wakeup_us() else {
            break;
        };
        tokio::time::sleep(Duration::from_micros(wakeup.saturating_sub(now_us()))).await;
        let actions = scheduler.advance(now_us());
        dispatch_playout_actions(
            actions,
            &logger,
            bridge.as_ref(),
            render,
            audio,
            &mut stats,
            &|action| scheduler.action_due_us(action),
            None,
            // s3np is not a 1-D method: no L2 hook.
            None,
        )?;
    }
    Ok(stats)
}

/// `RequestErrorCode::DoesNotExist` (draft-ietf-moq-transport §13.1). A remote
/// "the track does not exist" arrives as `ServeError::Closed(0x10)`, because
/// the subscriber passes the wire error code through unchanged.
const REQUEST_ERROR_DOES_NOT_EXIST: u64 = 0x10;

/// Whether a failed subscribe should be retried.
///
/// Retry **only** "the track does not exist yet": that is the announce/subscribe
/// ordering race and it resolves on its own once the publisher announces. Every
/// other error — auth, timeout, not-supported, duplicate, malformed — is a real
/// fault and must surface immediately; blanket retrying (the previous
/// behaviour) buries the real cause until the budget expires and then reports
/// the wrong one.
///
/// Two representations mean the same thing here:
///   * `NotFound` / `NotFoundWithId` — raised locally;
///   * `Closed(0x10)` — the same condition arriving from the peer. This is the
///     one that actually occurs against the relay; an earlier revision matched
///     only the local variants and so failed instantly instead of recovering.
///
/// `Closed(0x4)` is deliberately NOT retried. `ServeError::code()` maps
/// `NotFound` to `0x4`, but in the `RequestErrorCode` registry `0x4` is
/// `MalformedAuthToken` — an upstream inconsistency. Retrying it would poll on
/// an auth failure, so the ambiguous code is treated as fatal.
///
/// `Closed(S3_RUN_ENDED_REQUEST_ERROR_CODE)` is NOT retryable and has its
/// own arm below: the end of the sender's run is final, so retrying would only
/// burn the switch's effect budget (2 x `--subscribe-retry-ms`) before
/// reaching the same answer. The arm is written out rather than left to fall
/// through, so the decision is visible at the site that makes it.
fn is_retryable_subscribe_error(e: &moq_transport::serve::ServeError) -> bool {
    use moq_transport::serve::ServeError;
    match e {
        // Final: the sender's run has ended (produced out, or draining).
        ServeError::Closed(code) if *code == S3_RUN_ENDED_REQUEST_ERROR_CODE => false,
        ServeError::NotFound | ServeError::NotFoundWithId(..) => true,
        ServeError::Closed(code) => *code == REQUEST_ERROR_DOES_NOT_EXIST,
        _ => false,
    }
}

/// A SUBSCRIBE that gave up: the wire/local error is kept typed so the caller
/// can classify it by `RequestErrorCode` instead of by its text. `Display` is
/// byte-identical to the message the previous `bail!` produced, so the
/// shutdown `detail` of every still-fatal failure is unchanged.
#[derive(Debug)]
struct S3SubscribeFailure {
    role: TrackRole,
    route: Route,
    retries: u32,
    error: moq_transport::serve::ServeError,
    /// Monotonic instant at which THIS role observed the final error, captured
    /// inside `open_s3_subscription` before any retry sleep. The post-`join!`
    /// instant is a different quantity (it is the settle time of the whole
    /// request) and must not be substituted for it: two roles can be refused
    /// tens of milliseconds apart.
    t_failed_us: u64,
}

impl std::fmt::Display for S3SubscribeFailure {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "S3 subscribe {} generation {} failed after {} retries: {}",
            self.route.name, self.route.generation, self.retries, self.error
        )
    }
}

impl std::error::Error for S3SubscribeFailure {}

impl S3SubscribeFailure {
    /// The peer answered REQUEST_ERROR with the registered run-ended code —
    /// the ONE meaning the S3 sender signals that way: its run is over, so
    /// this subscription can never be served. Both sender sites produce it
    /// through `skew_moq::s3_sender::run_ended_refusal`: the
    /// `current_routes_completed()` refusal and the
    /// "namespace is draining after run end" refusal. They are
    /// indistinguishable here, which is correct — the receiver's response is
    /// the same for both.
    ///
    /// It does NOT assert that the sender's run SUCCEEDED; the sender's own
    /// verdict and exit code decide that.
    ///
    /// This is deliberately NOT `DoesNotExist` (0x10): the sender still answers
    /// 0x10 for an unsupported S3 track name and for an invalid route
    /// allocation, and moq-transport's publisher answers 0x10 for a track it
    /// cannot find. All of those are faults. Time cannot discriminate either —
    /// the sender finishes at its last slot, so a real run-ended refusal is
    /// routinely observed BEFORE the receiver's window end. Only the typed
    /// code is sound, and the match is on the code alone, never on the reason
    /// text (`ServeError::Closed` has none).
    fn is_run_ended_refusal(&self) -> bool {
        matches!(
            self.error,
            moq_transport::serve::ServeError::Closed(code)
                if code == S3_RUN_ENDED_REQUEST_ERROR_CODE
        )
    }
}

/// Whether a controller transition may still be requested on wire.
///
/// The compared value is the **request instant**, `request_at_us =
/// max(now, t_decision)` — not the decision instant. A transition decided just
/// before the window end whose request would only be issued at or after it is
/// therefore suppressed as well. That is intentional: what cannot be sent
/// inside the window cannot take effect inside it. The
/// `s3_switch`/`suppressed_after_end` row carries both `t_decision` and
/// `t_request`, so which of the two crossed the boundary stays reconstructible.
///
/// `window_end_us` is the registered measurement window end (`t0 + duration`)
/// if the receiver could derive it. Without a known window end the receiver
/// behaves exactly as before (ungated).
fn switch_allowed_at(request_at_us: u64, window_end_us: Option<u64>) -> bool {
    window_end_us.map_or(true, |end| request_at_us < end)
}

/// One role refused by the sender's run-ended signal:
/// `(role, route, wire error code, that role's observation instant)`.
type RefusedRole = (TrackRole, Route, u64, u64);

/// Why the target subscriptions of a requested switch could not be opened.
#[derive(Debug)]
enum SwitchOpenFailure {
    /// EVERY failed role was refused with the registered run-ended
    /// REQUEST_ERROR code: the sender's run was already over when the
    /// SUBSCRIBE arrived. Carries the refused roles with their wire error code
    /// and per-role observation instant for the additive
    /// `refused_after_run_end` rows.
    RefusedAfterRunEnd(Vec<RefusedRole>),
    /// Anything else: fatal, exactly as before.
    Fatal,
}

/// Classify the settled failures of one switch request.
///
/// A refusal after run end requires ALL failures to be typed subscribe
/// failures carrying `S3_RUN_ENDED_REQUEST_ERROR_CODE`. A timeout, a bare
/// `DoesNotExist` (0x10), a locally raised `NotFound`, an untyped error, or a
/// mix on the two roles all stay fatal.
///
/// Time is NOT part of the rule. Whether the sender's run has ended is the
/// authority and it is signalled by the code; the sender finishes at its last
/// slot, so a genuine run-ended refusal is routinely observed before the
/// receiver's `t0 + duration`. Observation instants are still carried, for the
/// log rows only.
fn classify_switch_open_failure<'a>(
    errors: impl IntoIterator<Item = &'a anyhow::Error>,
) -> SwitchOpenFailure {
    let mut refused = Vec::new();
    for error in errors {
        match error.downcast_ref::<S3SubscribeFailure>() {
            Some(failure) if failure.is_run_ended_refusal() => {
                refused.push((
                    failure.role,
                    failure.route,
                    failure.error.code(),
                    failure.t_failed_us,
                ));
            }
            _ => return SwitchOpenFailure::Fatal,
        }
    }
    if refused.is_empty() {
        return SwitchOpenFailure::Fatal;
    }
    SwitchOpenFailure::RefusedAfterRunEnd(refused)
}

/// Outcome of establishing the subscription, for the shutdown record.
#[derive(Debug, Clone, Copy, Default)]
struct SubscribeStats {
    /// Retry attempts after the first (0 == succeeded first try).
    retries: u64,
    /// Wall time spent waiting for the subscription to establish.
    waited_ms: u64,
}

/// Mirror of the sender's `--tracks`, used only for expectations.
/// Stage-5 queue policy (mirror of the sender flag).
#[derive(Clone, Copy, PartialEq, Eq, Debug, clap::ValueEnum)]
enum QueuePolicy {
    Separate,
    #[value(name = "shared_fifo")]
    SharedFifo,
}

impl QueuePolicy {
    fn as_str(self) -> &'static str {
        match self {
            QueuePolicy::Separate => "separate",
            QueuePolicy::SharedFifo => "shared_fifo",
        }
    }

    /// Wire tracks to subscribe. `mixed` carries both logical tracks.
    fn wire_tracks(self) -> &'static [&'static str] {
        match self {
            QueuePolicy::Separate => &["pc", "haptic"],
            QueuePolicy::SharedFifo => &[SHARED_FIFO_TRACK],
        }
    }
}

const SHARED_FIFO_TRACK: &str = "mixed";

/// Logical-track slot (0 == pc, 1 == haptic) used for counters/wire stats.
fn track_slot(track: &str) -> usize {
    if track == "pc" {
        0
    } else {
        1
    }
}

/// Header-level demultiplex. On a pc/haptic subscription the header must name
/// that same track (unchanged R3b rule). On the shared "mixed" subscription
/// either logical track is admitted and the row is logged under the header's
/// track, so rx rows are identical to the separate policy. Anything else is a
/// header failure, never a row.
fn demux_track(subscribed: &'static str, track_id: u8) -> Option<&'static str> {
    let track = track_name(track_id);
    if subscribed == SHARED_FIFO_TRACK {
        matches!(track, "pc" | "haptic").then_some(track)
    } else {
        (track == subscribed).then_some(subscribed)
    }
}

/// Per-logical-track reports from the per-wire-track drain ends. A "mixed"
/// end is one subgroup stream carrying both tracks, so its FIN/cancel/fail
/// verdict applies to pc and haptic alike, each against its own design count.
fn expand_reports(
    ends: Vec<(&'static str, TrackEnd, String)>,
    n_pc: u64,
    n_hap: u64,
    args: &Args,
) -> Vec<DrainReport> {
    let mut reports = Vec::new();
    for (name, end, detail) in ends {
        let logical: &[&'static str] = if name == SHARED_FIFO_TRACK {
            &["pc", "haptic"]
        } else {
            &[name]
        };
        for track in logical {
            reports.push(DrainReport {
                name: track,
                end,
                received: if *track == "pc" { n_pc } else { n_hap },
                expected: expected_for(track, args),
                detail: detail.clone(),
            });
        }
    }
    reports
}

#[derive(Clone, Copy, PartialEq, Eq, clap::ValueEnum)]
enum RxTrackSel {
    Both,
    Pc,
    Haptic,
}

impl RxTrackSel {
    fn enabled(self, name: &str) -> bool {
        match self {
            RxTrackSel::Both => true,
            RxTrackSel::Pc => name == "pc",
            RxTrackSel::Haptic => name == "haptic",
        }
    }

    fn as_str(self) -> &'static str {
        match self {
            RxTrackSel::Both => "both",
            RxTrackSel::Pc => "pc",
            RxTrackSel::Haptic => "haptic",
        }
    }
}

/// How the drain phase ended, before classification.
enum Drained {
    Ends(Vec<(&'static str, TrackEnd, String)>),
    SessionArm(String),
    Timeout,
}

/// Design expectation for a track, if `--duration-s` was supplied.
///
/// A track disabled by C3 expects exactly 0, so a silent track is provably
/// complete rather than merely unproven.
fn expected_for(name: &str, args: &Args) -> Option<u64> {
    let d = args.duration_s?;
    if !args.tracks.enabled(name) {
        return Some(0);
    }
    let rate = if name == "pc" {
        args.pc_rate_hz
    } else {
        args.haptic_rate_hz
    };
    Some((d * rate as f64).round() as u64)
}

/// How reception ended. Only `Normal` — the publisher closed both tracks with a
/// FIN — may exit 0. Everything else means the rx log is incomplete and a batch
/// runner must be able to see that from the exit code alone.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum RxEnding {
    /// Both tracks drained to end-of-track. The only success.
    Normal,
    /// A drain task returned an error or panicked.
    DrainError,
    /// The session ended before both tracks were drained.
    SessionEnded,
    /// `--max-duration` expired. Reception is incomplete by definition: the
    /// publisher never closed the tracks.
    Timeout,
    /// A track was cancelled and completeness could not be established — either
    /// fewer objects arrived than the design expects, or no expectation was
    /// supplied so completeness is unprovable.
    CancelledIncomplete,
    /// A header failed validation (version, track identity, or length).
    HeaderInvalid,
    /// A track that was expected to carry objects received exactly zero.
    /// Unambiguous total failure of that subscription.
    NoObjects,
}

impl RxEnding {
    fn as_str(self) -> &'static str {
        match self {
            RxEnding::Normal => "normal",
            RxEnding::DrainError => "drain_error",
            RxEnding::SessionEnded => "session_ended",
            RxEnding::Timeout => "timeout",
            RxEnding::CancelledIncomplete => "cancelled_incomplete",
            RxEnding::HeaderInvalid => "header_invalid",
            RxEnding::NoObjects => "no_objects",
        }
    }
    fn exit_code(self) -> i32 {
        match self {
            RxEnding::Normal => 0,
            RxEnding::DrainError => EXIT_RX_DRAIN_ERROR,
            RxEnding::SessionEnded => EXIT_RX_SESSION_ENDED,
            RxEnding::Timeout => EXIT_RX_TIMEOUT,
            RxEnding::CancelledIncomplete => EXIT_RX_CANCELLED_INCOMPLETE,
            RxEnding::HeaderInvalid => EXIT_RX_HEADER_INVALID,
            RxEnding::NoObjects => EXIT_RX_NO_OBJECTS,
        }
    }
}

/// Drain failure, kept typed so `ServeError` can be classified before it is
/// erased into an `anyhow::Error`.
enum DrainFail {
    Serve(moq_transport::serve::ServeError),
    NonSubgroup,
}

impl From<moq_transport::serve::ServeError> for DrainFail {
    fn from(e: moq_transport::serve::ServeError) -> Self {
        DrainFail::Serve(e)
    }
}

/// How one track's drain ended.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum TrackEnd {
    /// End-of-track: the reader ran out cleanly (`Ok(None)`) or the publisher
    /// signalled `Done`. This is the only unambiguous "publisher finished".
    Fin,
    /// `Cancel` / `Closed(_)`. **Ambiguous by itself.** `ServeError::Cancel` is
    /// the library's generic teardown state — `subscribed.rs:746`,
    /// `published.rs:261` and the `serve/track.rs` lock failures all use it — so
    /// a relay or session collapse surfaces here just as a deliberate
    /// unsubscribe would. It must never be treated as success on its own; the
    /// caller resolves it with the session state and the expected counts.
    Cancelled,
    /// A genuine failure.
    Failed,
}

/// Classify a drain result into a track ending.
///
/// Only `Done` is accepted as a FIN. Mapping `Cancel` to "normal" was a real
/// defect: on relay death both drains observe `Cancel` and can win the
/// `select!` against the `session_run` arm, so a failed run reported
/// `ending=normal, rc=0`.
fn classify_track_end(e: &moq_transport::serve::ServeError) -> TrackEnd {
    use moq_transport::serve::ServeError;
    match e {
        ServeError::Done => TrackEnd::Fin,
        ServeError::Cancel | ServeError::Closed(_) => TrackEnd::Cancelled,
        _ => TrackEnd::Failed,
    }
}

/// Per-track drain result, carried to the ending decision.
#[derive(Debug, Clone)]
struct DrainReport {
    name: &'static str,
    end: TrackEnd,
    received: u64,
    /// Design expectation for this track, when the caller supplied one.
    expected: Option<u64>,
    detail: String,
}

impl DrainReport {
    /// Whether this track received everything the design says it should.
    /// A track disabled by C3 expects 0 and is trivially complete.
    fn complete(&self) -> Option<bool> {
        self.expected.map(|e| self.received >= e)
    }

    fn end_str(&self) -> &'static str {
        match self.end {
            TrackEnd::Fin => "fin",
            TrackEnd::Cancelled => "cancelled",
            TrackEnd::Failed => "failed",
        }
    }

    /// JSON object for the shutdown record.
    fn to_json(&self) -> String {
        let expected = match self.expected {
            Some(e) => e.to_string(),
            None => "null".to_string(),
        };
        let complete = match self.complete() {
            Some(c) => c.to_string(),
            None => "null".to_string(),
        };
        format!(
            "{{\"name\":\"{}\",\"end\":\"{}\",\"received\":{},\"expected\":{},\"complete\":{}}}",
            self.name,
            self.end_str(),
            self.received,
            expected,
            complete
        )
    }
}

/// Render the per-track reports as a JSON array for the shutdown record.
///
/// This is deliberately *data*, not a verdict. A FIN carrying fewer objects
/// than the design expects is ambiguous at this layer: a lossy link and a
/// publisher that died early both look identical from the receiver, because the
/// relay turns a publisher disconnect into a clean end-of-track. Only the
/// sender's log says how many objects were actually generated, so the
/// completeness verdict belongs to the analyzer, which has both logs.
fn tracks_json(reports: &[DrainReport]) -> String {
    let items: Vec<String> = reports.iter().map(|r| r.to_json()).collect();
    format!("[{}]", items.join(","))
}

/// Decide the run's ending from the per-track reports and the session state.
///
/// Rule order matters, most-severe first:
///   1. any genuine drain failure -> `DrainError`;
///   2. session already finished -> `SessionEnded` (this is the case that used
///      to be masked by a `Cancelled` drain winning the race);
///   3. any `Cancelled` track -> resolved by completeness. Complete against the
///      design expectation means the publisher really was done, so `Normal`;
///      otherwise `CancelledIncomplete`. With no expectation supplied we cannot
///      prove completeness, so we must not claim `Normal`;
///   4. otherwise `Normal`.
///
/// The chosen rule is written into `detail` so a run can be re-classified after
/// the fact without rerunning it.
fn classify_ending(reports: &[DrainReport], session_finished: bool) -> (RxEnding, String) {
    classify_ending_with_timeout(reports, session_finished, false)
}

fn classify_ending_with_timeout(
    reports: &[DrainReport],
    session_finished: bool,
    allow_empty_pc_timeout: bool,
) -> (RxEnding, String) {
    if let Some(r) = reports.iter().find(|r| r.end == TrackEnd::Failed) {
        return (
            RxEnding::DrainError,
            format!("rule=drain_failed track={} detail={}", r.name, r.detail),
        );
    }
    if session_finished {
        return (RxEnding::SessionEnded, "rule=session_finished".to_string());
    }
    // Zero objects on a track that was expected to carry some is a total
    // failure of that subscription — no loss rate explains it — so unlike a
    // partial shortfall it is NOT ambiguous and must not pass. This is the
    // backstop for the announce/subscribe race, where the publisher accepts the
    // subscribe and then fails to serve it, which no subscribe-side retry can
    // observe.
    //
    // Boundaries, all deliberate:
    //   * expected == 0 (a C3 disabled track) never trips this;
    //   * expected unknown (no --duration-s) never trips this;
    //   * 0 < received < expected is left to the analyzer, because a lossy link
    //     and a publisher that died early are genuinely indistinguishable here
    //     and failing it would break every LOSS condition in the matrix.
    let dead: Vec<String> = reports
        .iter()
        .filter(|r| {
            r.received == 0
                && r.expected.unwrap_or(0) > 0
                && !(allow_empty_pc_timeout && r.name == "pc")
        })
        .map(|r| format!("{}=0/{}", r.name, r.expected.unwrap_or(0)))
        .collect();
    if !dead.is_empty() {
        return (
            RxEnding::NoObjects,
            format!("rule=zero_objects_expected {}", dead.join(",")),
        );
    }
    let cancelled: Vec<&DrainReport> = reports
        .iter()
        .filter(|r| r.end == TrackEnd::Cancelled)
        .collect();
    if !cancelled.is_empty() {
        let names: Vec<&str> = cancelled.iter().map(|r| r.name).collect();
        let unknown: Vec<&str> = cancelled
            .iter()
            .filter(|r| r.complete().is_none())
            .map(|r| r.name)
            .collect();
        if !unknown.is_empty() {
            return (
                RxEnding::CancelledIncomplete,
                format!(
                    "rule=cancel_without_expectation tracks={} (pass --duration-s to resolve)",
                    unknown.join("+")
                ),
            );
        }
        let short: Vec<String> = cancelled
            .iter()
            .filter(|r| r.complete() == Some(false))
            .map(|r| format!("{}={}/{}", r.name, r.received, r.expected.unwrap_or(0)))
            .collect();
        if !short.is_empty() {
            return (
                RxEnding::CancelledIncomplete,
                format!("rule=cancel_incomplete {}", short.join(",")),
            );
        }
        return (
            RxEnding::Normal,
            format!("rule=cancel_but_complete tracks={}", names.join("+")),
        );
    }
    if allow_empty_pc_timeout
        && reports
            .iter()
            .any(|r| r.name == "pc" && r.received == 0 && r.expected.unwrap_or(0) > 0)
    {
        return (
            RxEnding::Normal,
            "rule=fin pc_empty_requires_timeout_accounting".to_string(),
        );
    }
    (RxEnding::Normal, "rule=fin".to_string())
}

/// Minimal escaping so a free-form error string stays valid inside the JSON
/// `detail` field.
fn json_escape(s: &str) -> String {
    let mut out = String::with_capacity(s.len());
    for c in s.chars() {
        match c {
            '"' => out.push_str("\\\""),
            '\\' => out.push_str("\\\\"),
            '\n' => out.push_str("\\n"),
            '\r' => out.push_str("\\r"),
            '\t' => out.push_str("\\t"),
            c if (c as u32) < 0x20 => out.push_str(&format!("\\u{:04x}", c as u32)),
            c => out.push(c),
        }
    }
    out
}

/// PROVENANCE of one track terminal (16th rework, P1-A).
///
/// A code-less `ServeError::Cancel` is produced BOTH by a peer/relay collapse
/// and by this receiver's own release of the subscription (dropping the
/// handle sends UNSUBSCRIBE, `session/subscribe.rs:278`), and
/// `classify_track_end` cannot tell them apart. The 15th rework worked around
/// that by faulting a torn-down target only when a close CODE happened to be
/// present, which silently dropped every code-less REMOTE failure — including
/// the `Failed`/`None` the drain raises for a malformed subgroup or a failed
/// log write.
///
/// The tag is therefore decided by the SHAPE of the error first and by
/// provenance only for the one shape that is genuinely ambiguous (17th
/// rework, P1-A): the drain task records whether the receiver had already
/// begun releasing this subscription at the instant it classified the
/// terminal, and that record is applied ONLY to a bare `ServeError::Cancel`.
/// The 16th rework applied it to every `Serve` error, so a `Size`, an
/// `Internal` or a `Closed(code)` that the track had already produced became
/// `LocalRelease` merely because a teardown had started somewhere.
///
/// What is now DETERMINISTIC:
///   * every non-`Cancel` terminal, at any time, in either flag state, is
///     `Remote`. That is the RULE, and it is deliberately unconditional; it is
///     not a claim that our own release can never produce such a shape. The
///     one known counter-path, raised by the 28th review and NOT reproduced:
///     our UNSUBSCRIBE can cancel a subgroup future mid-send, and a partially
///     sent stream dropped at FIN surfaces on the receive side as a short read
///     whose writer stores `ServeError::Size` (`serve/subgroup.rs:643`, `Drop
///     for SubgroupObjectWriter` with `remain != 0`). If that race is real, a
///     `Size` caused by our own teardown is tagged `Remote` and faults the
///     run. That is an ACCEPTED, unreproduced false-positive risk, taken on
///     purpose: the alternative — excusing `Size` whenever a teardown is in
///     flight — is the 16th-rework defect that silently dropped genuine remote
///     failures. A false fault is loud and checkable; a dropped failure is
///     neither;
///   * a terminal that reached the event queue BEFORE the release started is
///     `Remote`, because the flag is read in the same poll that observed the
///     error and before the event is enqueued;
///   * a `Cancel` observed while no release has begun is `Remote`.
///
/// What remains ATTRIBUTED TO US (the whole residual): a bare `Cancel`, with
/// no application code, classified after the release of this very
/// subscription began. It is attributed to the receiver on purpose. A
/// peer-originated bare `Cancel` is not reachable over the wire in this
/// system: every remote terminal arrives as PUBLISH_DONE or REQUEST_ERROR and
/// is turned into `Done` or `Closed(code)`
/// (`session/subscriber.rs:761-765`, `:835`), and the publisher's own `Cancel`
/// is encoded as a numeric code before it is sent
/// (`session/subscribed.rs:428-486`: `Drop for Subscribed` ->
/// `publish_done_code` / `request_error_code`, where `Cancel` becomes
/// `InternalError` or `Uninterested`). So the only producers of a bare `Cancel`
/// at this receiver are local serve-layer teardowns — which is exactly what we
/// attribute it to.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum TerminalSource {
    /// The terminal is the peer's (or a local protocol/log fault), never our
    /// own teardown: either no release had begun, or the error has a shape our
    /// release cannot produce.
    Remote,
    /// A bare `Cancel` observed after `local_release` was set — dropped, or
    /// about to drop, the handle — so this terminal may be its own
    /// UNSUBSCRIBE.
    LocalRelease,
}

#[derive(Debug)]
enum S3WireEvent {
    Object(RoutedObject),
    Ended {
        role: TrackRole,
        route: Route,
        end: TrackEnd,
        detail: String,
        /// The application error code of a `ServeError::Closed(code)` ending,
        /// kept TYPED. `classify_track_end` deliberately collapses every
        /// `Cancel`/`Closed(_)` into `Cancelled`, which is right for the
        /// ending decision but loses the one thing that distinguishes the
        /// sender's run-ended signal from a generic teardown. The detail text
        /// must never be parsed for it; this field is the only authority.
        /// `None` for every non-`Closed` ending.
        close_code: Option<u64>,
        /// Whether this terminal can be the receiver's OWN teardown. See
        /// [`TerminalSource`]. A `Closed(code)` is always the peer's whatever
        /// this says; the tag is what makes a CODE-LESS remote failure
        /// distinguishable from our own UNSUBSCRIBE.
        source: TerminalSource,
    },
}

/// The application code of a `Closed(code)` ending, or `None`.
fn track_end_close_code(e: &moq_transport::serve::ServeError) -> Option<u64> {
    match e {
        moq_transport::serve::ServeError::Closed(code) => Some(*code),
        _ => None,
    }
}

/// One live wire subscription and the task draining it.
///
/// `H` is the subscription handle. Production is `Subscribe`; dropping it
/// sends UNSUBSCRIBE. The handle is only ever dropped, never called, which is
/// why it can be a parameter without changing any production behaviour.
struct S3LiveSubscription<H> {
    /// `Option` only so that [`S3LiveSubscription::release_handle`] can move
    /// the handle out of a type that now has a `Drop` impl. It is `Some` for
    /// the whole life of the value except inside `release_handle`.
    handle: Option<H>,
    /// `Option` for the same reason as `handle`.
    drain: Option<tokio::task::JoinHandle<()>>,
    /// Set by [`S3LiveSubscription::release_handle`] — and, as a backstop, by
    /// the `Drop` impl below — immediately BEFORE the handle is dropped, and
    /// read by the drain task when it classifies its terminal. This is the
    /// provenance channel of [`TerminalSource`]; it is never cleared, because
    /// a released subscription is never reopened.
    local_release: Arc<AtomicBool>,
}

impl<H> S3LiveSubscription<H> {
    /// Release the wire handle (drop == UNSUBSCRIBE) through the ONE site that
    /// also records the release for provenance, and hand back the drain task.
    ///
    /// Every receiver-initiated release goes through here. The store happens
    /// before the drop, so any terminal the drop itself causes is classified
    /// `LocalRelease`, while anything the drain had already classified keeps
    /// the `Remote` tag it was built with.
    fn release_handle(mut self) -> tokio::task::JoinHandle<()> {
        self.local_release.store(true, Ordering::Release);
        drop(self.handle.take());
        self.drain
            .take()
            .expect("an S3 subscription is released exactly once")
        // `self` drops here; the `Drop` impl re-stores the same flag (it is
        // idempotent) and both fields are already `None`.
    }
}

/// The provenance channel cannot be bypassed (17th rework, P1-A).
///
/// `release_handle` is the intended path, but nothing in the type system
/// forced a future caller to use it: a plain `drop(subscription)` — or an
/// early `?` return that lets a `HashMap` of live subscriptions fall out of
/// scope, as the second initial subscribe failing does — would have dropped
/// the wire handle, sent UNSUBSCRIBE and left the flag `false`, so the
/// resulting bare `Cancel` would have been read as a REMOTE failure.
///
/// Setting the flag here makes "every drop of a live subscription is recorded
/// as a local release" structural rather than a convention. The store runs in
/// the `Drop` body, which Rust runs BEFORE the fields are dropped, so the
/// ordering the drain relies on (flag set, then UNSUBSCRIBE) holds on this
/// path too.
impl<H> Drop for S3LiveSubscription<H> {
    fn drop(&mut self) {
        self.local_release.store(true, Ordering::Release);
    }
}

/// The single seam of the S3 receiver: opening one target subscription.
///
/// Production is `SubscriberSeam`, a transparent wrapper that forwards to
/// `Subscriber::subscribe_open_with_params` with the same arguments in the
/// same order — no added branch, no added state, no behaviour change.
///
/// It exists because `run_s3_control` — the real control loop, including the
/// switch request path, the exit drain and the shutdown accounting — otherwise
/// could not be driven without a live QUIC/WebTransport session. The workspace
/// has no offline way to stand one up in a unit test (no self-signed
/// certificate generator among the dependencies, and `dev/spike.*` is
/// untracked and expired), so the loop is made parametric at exactly this one
/// call instead.
trait S3SubscribeSeam: Clone + Send + 'static {
    /// Subscription handle; dropped to release the subscription.
    type Handle: Send + 'static;

    fn subscribe_open(
        &mut self,
        writer: moq_transport::serve::TrackWriter,
        params: KeyValuePairs,
    ) -> impl std::future::Future<
        Output = std::result::Result<Self::Handle, moq_transport::serve::ServeError>,
    > + Send;
}

/// Production seam: `Subscriber::subscribe_open_with_params`, unchanged.
#[derive(Clone)]
struct SubscriberSeam(Subscriber);

impl S3SubscribeSeam for SubscriberSeam {
    type Handle = Subscribe;

    async fn subscribe_open(
        &mut self,
        writer: moq_transport::serve::TrackWriter,
        params: KeyValuePairs,
    ) -> std::result::Result<Subscribe, moq_transport::serve::ServeError> {
        self.0.subscribe_open_with_params(writer, params).await
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
struct S3ObjectKey {
    track_id: u8,
    tier: u16,
    seq: u32,
    pts_us: u64,
    event_id: u32,
}

impl From<&PlayoutObject> for S3ObjectKey {
    fn from(object: &PlayoutObject) -> Self {
        Self {
            track_id: object.header.track_id,
            tier: object.header.tier,
            seq: object.header.seq,
            pts_us: object.header.pts_us,
            event_id: object.header.event_id,
        }
    }
}

async fn drain_s3_track(
    role: TrackRole,
    route: Route,
    received_track: TrackReader,
    logger: Arc<Mutex<JsonlLogger>>,
    events: mpsc::Sender<S3WireEvent>,
    bad_headers: Arc<AtomicU64>,
    ingress_drops: Arc<AtomicU64>,
    log_failed: Arc<AtomicU64>,
    local_release: Arc<AtomicBool>,
) {
    let result = async {
        let mut subgroups = match received_track.mode().await? {
            TrackReaderMode::Subgroups(subgroups) => subgroups,
            _ => return Err(DrainFail::NonSubgroup),
        };
        while let Some(mut subgroup) = subgroups.next().await? {
            while let Some(bytes) = subgroup.read_next().await? {
                let t_recv = now_us();
                let Some(header) = unpack_header(&bytes) else {
                    bad_headers.fetch_add(1, Ordering::Relaxed);
                    stamp_s3_fault(|| format!("S3 malformed header on {}", route.name));
                    continue;
                };
                if header.version != VERSION || bytes.len() != HDR + header.payload_len as usize {
                    bad_headers.fetch_add(1, Ordering::Relaxed);
                    stamp_s3_fault(|| format!("S3 malformed header on {}", route.name));
                    continue;
                }
                let routed = RoutedObject {
                    role,
                    route,
                    object: PlayoutObject {
                        header,
                        t_recv,
                        bytes,
                    },
                };
                if validate_routed_object(&routed).is_err() {
                    bad_headers.fetch_add(1, Ordering::Relaxed);
                    stamp_s3_fault(|| format!("S3 malformed header on {}", route.name));
                    continue;
                }
                if is_warmup_seq(header.seq) {
                    if logger
                        .lock()
                        .map_err(|_| DrainFail::NonSubgroup)?
                        .try_log_warmup_rx(
                            role.as_str(),
                            header.tier,
                            header.seq,
                            header.pts_us,
                            header.event_id,
                            header.payload_len,
                            header.gen_ts_us,
                            t_recv,
                        )
                        .is_err()
                    {
                        log_failed.fetch_add(1, Ordering::Relaxed);
                        stamp_s3_fault(|| format!("S3 rx log write failed on {}", route.name));
                    }
                    continue;
                }
                if logger
                    .lock()
                    .map_err(|_| DrainFail::NonSubgroup)?
                    .try_log_rx_s3(
                        role,
                        route,
                        header.tier,
                        header.seq,
                        header.pts_us,
                        header.event_id,
                        header.payload_len,
                        t_recv,
                        t_recv,
                        header.gen_ts_us,
                    )
                    .is_err()
                {
                    log_failed.fetch_add(1, Ordering::Relaxed);
                    stamp_s3_fault(|| format!("S3 rx log write failed on {}", route.name));
                }
                match events.try_send(S3WireEvent::Object(routed)) {
                    Ok(()) => {}
                    Err(mpsc::error::TrySendError::Full(S3WireEvent::Object(routed))) => {
                        ingress_drops.fetch_add(1, Ordering::Relaxed);
                        stamp_s3_fault(|| format!("S3 ingress queue full on {}", route.name));
                        let header = routed.object.header;
                        if logger
                            .lock()
                            .map_err(|_| DrainFail::NonSubgroup)?
                            .try_log_drop_s3(
                                role,
                                route,
                                header.tier,
                                header.seq,
                                header.pts_us,
                                header.event_id,
                                now_us().max(routed.object.t_recv),
                                "ingress_queue_full",
                                // Never admitted to the scheduler, so no
                                // deadline was ever evaluated for it.
                                None,
                            )
                            .is_err()
                        {
                            log_failed.fetch_add(1, Ordering::Relaxed);
                            stamp_s3_fault(|| format!("S3 rx log write failed on {}", route.name));
                        }
                    }
                    Err(mpsc::error::TrySendError::Closed(_)) => return Ok(()),
                    Err(mpsc::error::TrySendError::Full(S3WireEvent::Ended { .. })) => {
                        unreachable!("object send returned a non-object")
                    }
                }
            }
        }
        Ok::<(), DrainFail>(())
    }
    .await;

    let (end, detail, close_code, source) = match result {
        // End-of-track is the publisher's, and it is never faulted anyway.
        Ok(()) => (TrackEnd::Fin, String::new(), None, TerminalSource::Remote),
        // Provenance is decided by the SHAPE of the error first and by the
        // flag only second (17th rework, P1-A).
        //
        // Our release drops the `Subscribe` handle, which drops the track
        // WRITER (`session/subscribe.rs:277-283` -> `remove_subscribe`), and a
        // dropped writer normally reaches this drain as end-of-track
        // (`Ok(None)` from `SubgroupsReader::next`, i.e. FIN) rather than as
        // an error at all. The one ERROR shape it can take is a bare
        // `ServeError::Cancel`: the serve layer raises exactly that for "the
        // peer half of this in-process state is gone" (`serve/track.rs:101`,
        // `serve/subgroup.rs:133`). Every OTHER `Serve`
        // error describes something the TRACK did — `Size`, `Internal`,
        // `Mode`, `Closed(code)` — so it is `Remote` whatever the flag says.
        // The rule is unconditional by design, not by proof of impossibility:
        // see [`TerminalSource`] for the one unreproduced path by which our
        // own UNSUBSCRIBE could still surface as `Size`, and why faulting on
        // it is the accepted direction.
        //
        // That ordering is what the 16th rework got wrong: it applied the flag
        // to every `Serve` error, so an error that was already decided before
        // the release began (close first, release second) was still attributed
        // to us. Only a bare `Cancel` is now ambiguous, and only after the
        // release has started.
        //
        // The flag is still read in the same poll that observed the error and
        // before the event is enqueued, so the answer describes the state at
        // classification time.
        Err(DrainFail::Serve(error)) => {
            let source = if matches!(error, moq_transport::serve::ServeError::Cancel)
                && local_release.load(Ordering::Acquire)
            {
                TerminalSource::LocalRelease
            } else {
                TerminalSource::Remote
            };
            (
                classify_track_end(&error),
                error.to_string(),
                track_end_close_code(&error),
                source,
            )
        }
        // A malformed subgroup mode or a failed log write. Dropping the
        // subscription handle cannot produce either, so this is remote (or a
        // local defect) by construction and never our teardown.
        Err(DrainFail::NonSubgroup) => (
            TrackEnd::Failed,
            "invalid S3 subgroup/log state".to_string(),
            None,
            TerminalSource::Remote,
        ),
    };
    let _ = events
        .send(S3WireEvent::Ended {
            role,
            route,
            end,
            detail,
            close_code,
            source,
        })
        .await;
}

#[allow(clippy::too_many_arguments)]
async fn open_s3_subscription<S: S3SubscribeSeam>(
    subscriber: &mut S,
    namespace: &TrackNamespace,
    role: TrackRole,
    route: Route,
    initial: bool,
    retry_limit: u32,
    args: &Args,
    logger: Arc<Mutex<JsonlLogger>>,
    events: mpsc::Sender<S3WireEvent>,
    bad_headers: Arc<AtomicU64>,
    ingress_drops: Arc<AtomicU64>,
    log_failed: Arc<AtomicU64>,
) -> Result<(S3LiveSubscription<S::Handle>, u64, u32)> {
    let started = tokio::time::Instant::now();
    let deadline = started + Duration::from_secs_f64(args.subscribe_timeout);
    let mut retries = 0u32;
    loop {
        let (writer, reader) = Track::new(namespace.clone(), route.name).produce();
        let mut params = KeyValuePairs::default();
        if role == TrackRole::Pc {
            params.set_delivery_timeout(
                args.pc_delivery_timeout_ms
                    .expect("validated S3 PC delivery timeout"),
            );
        }
        if !initial {
            params
                .set_subscription_filter(&SubscriptionFilter::next_group_start())
                .context("set S3 NextGroupStart filter")?;
        }
        match subscriber.subscribe_open(writer, params).await {
            Ok(handle) => {
                let t_ok = now_us();
                let local_release = Arc::new(AtomicBool::new(false));
                let drain = drain_s3_track(
                    role,
                    route,
                    reader,
                    logger,
                    events,
                    bad_headers,
                    ingress_drops,
                    log_failed,
                    local_release.clone(),
                );
                // The drain inherits the L2 fault stamp scope (only present
                // with L2), so its fatal counters are stamped when they count.
                let drain = match S3_L2_FAULT.try_with(|stamp| stamp.clone()) {
                    Ok(stamp) => tokio::spawn(S3_L2_FAULT.scope(stamp, drain)),
                    Err(_) => tokio::spawn(drain),
                };
                return Ok((
                    S3LiveSubscription {
                        handle: Some(handle),
                        drain: Some(drain),
                        local_release,
                    },
                    t_ok,
                    retries,
                ));
            }
            Err(error) => {
                // Per-role observation instant, taken where the error is seen
                // and BEFORE any retry sleep, so the failure carries when this
                // role was actually refused rather than when the whole request
                // settled after `join!`.
                let t_failed_us = now_us();
                if is_retryable_subscribe_error(&error)
                    && retries < retry_limit
                    && tokio::time::Instant::now() < deadline
                {
                    retries += 1;
                    tokio::time::sleep(Duration::from_millis(args.subscribe_retry_ms)).await;
                    continue;
                }
                return Err(anyhow::Error::new(S3SubscribeFailure {
                    role,
                    route,
                    retries,
                    error,
                    t_failed_us,
                }));
            }
        }
    }
}

/// Reconcile the deadline tracker with one batch of terminal scheduler
/// actions: record releases, then forget every object that was terminally
/// dropped while no epoch existed.
///
/// S3 FSM 구현계약 §2.1 규칙 B·C. Such an object never had a valid deadline and
/// can never be re-pushed or released, so the only observation it could still
/// produce is a retroactively fabricated deadline miss — the forced first
/// `Normal -> Haptic-Critical` transition. The drop reason is deliberately NOT
/// consulted: the scheduler tags the epoch state at emission time
/// (`had_epoch`) because `push` can emit a pre-epoch buffer-limit drop in the
/// same call that forms the epoch.
///
/// Extracted so the tests drive this exact code rather than a copy of it.
fn settle_tracker_batch(
    tracker: &mut S3DeadlineTracker,
    actions: &[PlayoutAction],
    now: u64,
) -> Result<(), &'static str> {
    tracker.note_actions(actions, now)?;
    for action in actions {
        if action.is_pre_epoch_drop() {
            tracker.forget_evicted(action.object())?;
        }
    }
    Ok(())
}

/// Which stage of [`advance_tracker_checked`] failed.
///
/// The two stages fail for unrelated reasons — a lost scheduler epoch is an
/// `advance` invariant break, an occupancy overflow is a bound violation — and
/// only the latter warrants an `s3_tracker_bound` record. Merging them into one
/// `&'static str` would misattribute the cause in the run's own log.
#[derive(Debug)]
enum TrackerStepError {
    Advance(&'static str),
    Bound(&'static str),
}

impl TrackerStepError {
    fn message(&self) -> &'static str {
        match self {
            Self::Advance(message) | Self::Bound(message) => message,
        }
    }
}

/// Expire every due anchor and then check the occupancy bound (P2).
///
/// The order is the point: the bound is evaluated on settled occupancy, after
/// this iteration's [`settle_tracker_batch`] and after expiry, never on a
/// mid-batch transient. Extracted for the same reason as above.
fn advance_tracker_checked(
    tracker: &mut S3DeadlineTracker,
    scheduler: &PlayoutScheduler,
    now: u64,
) -> Result<Vec<S3Observation>, TrackerStepError> {
    let observations = tracker
        .advance(scheduler, now)
        .map_err(TrackerStepError::Advance)?;
    tracker.check_bounds().map_err(TrackerStepError::Bound)?;
    Ok(observations)
}

#[allow(clippy::too_many_arguments)]
fn dispatch_s3_playout_actions(
    actions: Vec<PlayoutAction>,
    routes: &mut HashMap<S3ObjectKey, (TrackRole, Route)>,
    tracker: &mut S3DeadlineTracker,
    logger: &Arc<Mutex<JsonlLogger>>,
    bridge: Option<&mpsc::Sender<Bytes>>,
    render: bool,
    audio: bool,
    stats: &mut PlayoutStats,
    now: u64,
    // Stage-9 decision 9-6 `t_due`, from the scheduler that emitted the action.
    due_us: &dyn Fn(&PlayoutAction) -> Option<u64>,
    // L2 output stage (1-D M1): the RELEASED route copy only. `None` for P1
    // and whenever `--l2-sink none`.
    l2: Option<&skew_moq::l2_output::L2Submitter>,
) -> Result<()> {
    settle_tracker_batch(tracker, &actions, now).map_err(anyhow::Error::msg)?;
    for action in actions {
        let t_due = due_us(&action);
        let object = action.object();
        let header = object.header;
        let key = S3ObjectKey::from(object);
        let (role, route) = routes
            .remove(&key)
            .context("missing S3 route for terminal scheduler action")?;
        match action {
            PlayoutAction::Release(object) => {
                logger
                    .lock()
                    .map_err(|_| anyhow::anyhow!("RX logger poisoned"))?
                    .try_log_release_s3(
                        role,
                        route,
                        header.tier,
                        header.seq,
                        header.pts_us,
                        header.event_id,
                        now.max(object.t_recv),
                        t_due,
                    )?;
                if let Some(l2) = l2 {
                    submit_l2_release(
                        l2,
                        &header,
                        now.max(object.t_recv),
                        Some((route.name, route.generation)),
                        &object.bytes,
                    );
                }
                if let Some(t_due) = t_due {
                    if (now.max(object.t_recv) as i64 - t_due as i64) < -MAX_NEGATIVE_LATENESS_US {
                        stats.negative_lateness += 1;
                        debug_assert!(false, "S3 released an object before its deadline");
                    }
                }
                stats.released += 1;
                let observe = (header.track_id == TRACK_PC && render)
                    || (header.track_id == TRACK_HAPTIC && audio);
                if observe {
                    if let Some(bridge) = bridge {
                        if bridge.try_send(object.bytes).is_err() {
                            stats.bridge_observer_dropped += 1;
                        }
                    }
                }
            }
            PlayoutAction::Drop { object, reason, .. } => {
                logger
                    .lock()
                    .map_err(|_| anyhow::anyhow!("RX logger poisoned"))?
                    .try_log_drop_s3(
                        role,
                        route,
                        header.tier,
                        header.seq,
                        header.pts_us,
                        header.event_id,
                        now.max(object.t_recv),
                        reason,
                        t_due,
                    )?;
                stats.dropped += 1;
            }
        }
    }
    Ok(())
}

/// At atomic S3 apply, terminally evict cancelled-generation objects with
/// `pts_us` beyond the exact-pair barrier from BOTH places they can exist
/// within one ingress batch:
///
/// 1. already staged in `scheduler_actions` — the ingress emits
///    `Scheduler(routed)` before `Applied`, and `scheduler.push` for that
///    earlier event internally advances the timeline, so an ALREADY-OVERDUE
///    old-route object can be emitted as a `Release` before the apply is
///    handled. Such staged releases are converted in place into terminal
///    `stale_tier` drops, marked terminal in the scheduler, and forgotten by
///    the deadline tracker exactly like buffered evictions;
/// 2. still buffered in the scheduler — evicted via `drop_matching` as
///    before.
///
/// Staged drops are already terminal and stay untouched, which also makes a
/// repeat of the same cancellation idempotent (a converted object cannot be
/// converted or counted again). Objects at or below the barrier PTS and
/// objects of non-cancelled routes pass through unchanged. Every evicted
/// object therefore yields exactly one terminal drop record, zero release
/// records, and no retained deadline-tracker observation.
fn apply_s3_route_barrier(
    applied: &SwitchApplied,
    scheduler: &mut PlayoutScheduler,
    scheduler_actions: &mut Vec<PlayoutAction>,
    object_routes: &HashMap<S3ObjectKey, (TrackRole, Route)>,
    tracker: &mut S3DeadlineTracker,
) -> Result<(), &'static str> {
    for (role, route) in [
        (TrackRole::Pc, applied.cancel_pc),
        (TrackRole::Haptic, applied.cancel_haptic),
    ] {
        let Some(route) = route else { continue };
        let cancelled = |object: &PlayoutObject| {
            object.header.pts_us > applied.exact_pts_us
                && object_routes
                    .get(&S3ObjectKey::from(object))
                    .is_some_and(|stored| *stored == (role, route))
        };
        for action in scheduler_actions.iter_mut() {
            let convert = match &*action {
                PlayoutAction::Release(object) => cancelled(object),
                PlayoutAction::Drop { .. } => false,
            };
            if !convert {
                continue;
            }
            let PlayoutAction::Release(object) = action else {
                unreachable!("convert selects only staged releases");
            };
            let object = object.clone();
            scheduler.mark_terminal(&object);
            tracker.forget_evicted(&object)?;
            *action = PlayoutAction::Drop {
                object,
                reason: DROP_STALE_TIER,
                // A staged Release implies the epoch already exists; read the
                // scheduler rather than hard-coding it.
                had_epoch: scheduler.is_started(),
            };
        }
        let evicted = scheduler.drop_matching(DROP_STALE_TIER, cancelled);
        for action in &evicted {
            tracker.forget_evicted(action.object())?;
        }
        scheduler_actions.extend(evicted);
    }
    Ok(())
}

/// Outcome of the synchronous first step of a switch request.
enum SwitchBegin {
    NoTransition,
    SuppressedAfterEnd,
    Requested(SwitchRequest),
}

/// Step 1 of a switch (synchronous): legacy transition row, window-end
/// suppression, gate request and the request row.
fn begin_s3_switch(
    update: S3Update,
    ingress: &mut S3ReceiverIngress,
    logger: &Arc<Mutex<JsonlLogger>>,
    window_end_us: Option<u64>,
) -> Result<SwitchBegin> {
    let Some(transition) = update.transition else {
        return Ok(SwitchBegin::NoTransition);
    };
    let request_at = now_us().max(transition.at_us);
    {
        let mut logger = logger
            .lock()
            .map_err(|_| anyhow::anyhow!("RX logger poisoned"))?;
        logger.try_log_s3_transition(transition, update.snapshot)?;
        if !switch_allowed_at(request_at, window_end_us) {
            let window_end_us = window_end_us.expect("a disallowed request has a window end");
            logger.try_log_s3_switch_suppressed_after_end(transition, request_at, window_end_us)?;
            return Ok(SwitchBegin::SuppressedAfterEnd);
        }
    }
    let request = ingress
        .request(transition, request_at)
        .map_err(|error| anyhow::anyhow!("request S3 switch: {error:?}"))?;
    logger
        .lock()
        .map_err(|_| anyhow::anyhow!("RX logger poisoned"))?
        .try_log_s3_switch_request(request)?;

    Ok(SwitchBegin::Requested(request))
}

/// Step 2 of a switch (async, touches no gate/ingress/live state): open the
/// changed roles' target subscriptions concurrently, each bounded by the
/// switch's effect deadline. Returns the per-role results and whether a role
/// hit the effect deadline.
#[allow(clippy::too_many_arguments)]
async fn open_s3_switch_targets<S: S3SubscribeSeam>(
    request: SwitchRequest,
    effect_timeout_us: u64,
    subscriber: &mut S,
    namespace: &TrackNamespace,
    switch_retry_limit: u32,
    args: &Args,
    logger: Arc<Mutex<JsonlLogger>>,
    events: mpsc::Sender<S3WireEvent>,
    bad_headers: Arc<AtomicU64>,
    ingress_drops: Arc<AtomicU64>,
    log_failed: Arc<AtomicU64>,
) -> (Vec<SwitchSubscribeResult<S3LiveSubscription<S::Handle>>>, bool) {
    // Open the changed roles' target subscriptions CONCURRENTLY. Each SUBSCRIBE
    // costs several RTT; opening them one after the other doubled the time to
    // the haptic SUBSCRIBE_OK and pushed the switch past its effect timeout
    // under RTT/jitter/loss shaping. `Subscriber` is `Clone` and
    // `subscribe_open_with_params` only holds its bookkeeping mutexes
    // synchronously (its single await is the SUBSCRIBE_OK), so the two
    // requests are queued back-to-back and their round trips overlap.
    //
    // Both opens are bounded by the switch's effect timeout (request_at +
    // effect_timeout_us, from the SwitchConfig the gate already holds). A role
    // that has not answered by then is abandoned; whatever did succeed is torn
    // down and the gate is poisoned exactly as a late SUBSCRIBE_OK would
    // poison it, so a stalled SUBSCRIBE cannot hold the control loop for the
    // transport's request timeout.
    let effect_deadline_us = request.request_at_us.saturating_add(effect_timeout_us);
    let effect_remaining = Duration::from_micros(effect_deadline_us.saturating_sub(now_us()));
    let timed_out = AtomicBool::new(false);
    let mut haptic_subscriber = subscriber.clone();
    let pc_open = async {
        if !request.pc_changed {
            return None;
        }
        let route = request.target.for_role(TrackRole::Pc);
        let open = open_s3_subscription(
            subscriber,
            namespace,
            TrackRole::Pc,
            route,
            false,
            switch_retry_limit,
            args,
            logger.clone(),
            events.clone(),
            bad_headers.clone(),
            ingress_drops.clone(),
            log_failed.clone(),
        );
        let result = tokio::select! {
            result = open => result,
            _ = tokio::time::sleep(effect_remaining) => {
                timed_out.store(true, Ordering::Relaxed);
                Err(anyhow::anyhow!(
                    "S3 switch pc SUBSCRIBE did not complete before the effect timeout"
                ))
            }
        };
        Some((TrackRole::Pc, route, result))
    };
    let haptic_open = async {
        if !request.haptic_changed {
            return None;
        }
        let route = request.target.for_role(TrackRole::Haptic);
        let open = open_s3_subscription(
            &mut haptic_subscriber,
            namespace,
            TrackRole::Haptic,
            route,
            false,
            switch_retry_limit,
            args,
            logger.clone(),
            events.clone(),
            bad_headers.clone(),
            ingress_drops.clone(),
            log_failed.clone(),
        );
        let result = tokio::select! {
            result = open => result,
            _ = tokio::time::sleep(effect_remaining) => {
                timed_out.store(true, Ordering::Relaxed);
                Err(anyhow::anyhow!(
                    "S3 switch haptic SUBSCRIBE did not complete before the effect timeout"
                ))
            }
        };
        Some((TrackRole::Haptic, route, result))
    };
    let (pc, haptic) = tokio::join!(pc_open, haptic_open);
    (pc.into_iter().chain(haptic).collect(), timed_out.load(Ordering::Relaxed))
}

/// Step 3 of a switch: settle the opened targets against the gate (refusal
/// after run end, failure teardown, or SUBSCRIBE_OK records in t_ok order).
#[allow(clippy::too_many_arguments)]
async fn finish_s3_switch<H>(
    request: SwitchRequest,
    opened: Vec<SwitchSubscribeResult<S3LiveSubscription<H>>>,
    timed_out: bool,
    ingress: &mut S3ReceiverIngress,
    live: &mut HashMap<(TrackRole, u64), S3LiveSubscription<H>>,
    logger: Arc<Mutex<JsonlLogger>>,
    window_end_us: Option<u64>,
    stats: &mut PlayoutStats,
    faults: &mut S3SwitchTargetFaults,
) -> Result<SwitchOutcome> {
    let ready = match settle_switch_subscribes(opened) {
        SwitchSubscribeOutcome::Ready(ready) => ready,
        SwitchSubscribeOutcome::Failed {
            error,
            more_errors,
            cleanup,
        } => {
            let teardown = SwitchTeardown {
                subscriptions: cleanup,
                live_keys: Vec::new(),
            };
            if timed_out {
                // Fail through the gate so it is poisoned like a late
                // SUBSCRIBE_OK; the run then ends loudly either way.
                let gate = ingress.check_timeout(now_us());
                let error = anyhow::anyhow!("{error}; gate: {gate:?}");
                return fail_s3_switch(teardown, live, error).await;
            }
            // Settle instant of the WHOLE request (post-`join!`), shared by
            // every row of this request. Each refused role keeps its own
            // observation instant, captured inside `open_s3_subscription`.
            let t_settled = now_us();
            let refused = match classify_switch_open_failure(
                std::iter::once(&error).chain(more_errors.iter()),
            ) {
                SwitchOpenFailure::RefusedAfterRunEnd(refused) => refused,
                SwitchOpenFailure::Fatal => {
                    return fail_s3_switch(teardown, live, error).await;
                }
            };
            // Which changed roles OPENED and were therefore torn down, as
            // opposed to refused. A role whose `subscribe_open` failed has no
            // drain task and can never produce an `S3WireEvent::Ended`.
            let refused_roles: Vec<TrackRole> =
                refused.iter().map(|(role, _, _, _)| *role).collect();
            let torn_down: Vec<(TrackRole, Route)> = [TrackRole::Pc, TrackRole::Haptic]
                .into_iter()
                .filter(|role| match role {
                    TrackRole::Pc => request.pc_changed,
                    TrackRole::Haptic => request.haptic_changed,
                })
                .filter(|role| !refused_roles.contains(role))
                .map(|role| (role, request.target.for_role(role)))
                .collect();
            // The sender's run had already ended when this SUBSCRIBE arrived
            // — either its current routes finished producing or its namespace
            // was draining after the run end; both are signalled by the one
            // registered REQUEST_ERROR code. The switch never took effect:
            // tear down whatever did open exactly as a fatal failure would —
            // joining each aborted drain task so no further RX row or event can
            // appear after this point — abandon the request in the gate so the
            // current routes' FIN can still end the run normally, and account
            // any target object that reached the barrier.
            teardown_s3_switch(teardown, live).await?;
            // The real instant the teardown completed, so the additive row
            // below is not back-dated to the request's settle instant.
            let t_torn_down = now_us();
            let (_, barrier_drops) = ingress
                .abandon_pending(now_us())
                .map_err(|error| anyhow::anyhow!("abandon refused S3 switch: {error:?}"))?;
            {
                let mut logger = logger
                    .lock()
                    .map_err(|_| anyhow::anyhow!("RX logger poisoned"))?;
                for (role, route, code, t_refused) in refused {
                    logger.try_log_s3_switch_refused_after_run_end(
                        role,
                        route,
                        t_refused,
                        t_settled,
                        window_end_us,
                        code,
                    )?;
                }
                // 16th rework, P1-B. The relay path registers every torn-down
                // target in the fault store's watch list; the DIRECT path did
                // not, so a target whose open SUCCEEDED and whose drain had
                // already queued a failure (`Closed(0x10)`, a peer `Cancel`,
                // ...) matched nothing once the gate abandoned the request —
                // not pending, not watched, not current — and was dropped.
                // Same registration, same additive row, same `cause` label.
                for (role, route) in torn_down {
                    logger.try_log_info(&format!(
                        "\"event\":\"s3_switch_target_torn_down\",\"track\":\"{}\",{},\"t_torn_down\":{t_torn_down},\"cause\":\"refused_after_run_end\"",
                        role.as_str(),
                        s3_route_fields(route),
                    ))?;
                    faults.watch_abandoned(role, route);
                }
                log_s3_barrier_drops(&mut logger, barrier_drops, stats)?;
            }
            return Ok(SwitchOutcome::RefusedAfterRunEnd);
        }
    };

    // Gate calls in ascending t_ok order: the gate refuses non-monotonic time,
    // and each role keeps its own SUBSCRIBE_OK timestamp. EVERY failure in this
    // loop (gate timeout, duplicate, SUBSCRIBE_OK record, logger) tears down
    // every target subscription of this request, including those already
    // inserted into `live`, so no drain task leaks and no switch is
    // half-applied.
    let mut apply = SwitchApplyState::new(ready);
    while let Some((role, route, subscription, t_ok, retries)) = apply.take_next() {
        let key = (role, route.generation);
        let checks: Result<()> = if let Err(error) = ingress.check_timeout(t_ok) {
            Err(subscribe_ok_gate_error(error))
        } else if live.contains_key(&key) {
            Err(anyhow::anyhow!(
                "duplicate live S3 subscription {} generation {}",
                route.name,
                route.generation
            ))
        } else {
            Ok(())
        };
        if let Err(error) = checks {
            return fail_s3_switch(apply.fail(Some(subscription)), live, error).await;
        }
        live.insert(key, subscription);
        apply.inserted(key);
        let applied: Result<()> = (|| {
            ingress
                .subscribe_ok(role, t_ok)
                .map_err(|error| anyhow::anyhow!("record S3 SUBSCRIBE_OK: {error:?}"))?;
            let mut logger = logger
                .lock()
                .map_err(|_| anyhow::anyhow!("RX logger poisoned"))?;
            logger.try_log_s3_subscribe_ok(request, role, t_ok)?;
            logger.try_log_info(&format!(
                "\"event\":\"s3_subscribe\",\"track\":\"{}\",\"route_generation\":{},\"retries\":{}",
                role.as_str(),
                route.generation,
                retries
            ))?;
            Ok(())
        })();
        if let Err(error) = applied {
            return fail_s3_switch(apply.fail(None), live, error).await;
        }
    }
    Ok(SwitchOutcome::Requested)
}

/// The error of a refused SUBSCRIBE_OK gate check in step 3: only an effect
/// timeout is "timed out" (the unchanged text); any other gate refusal
/// (`NonMonotonicTime`, `GateFailed`) is named as such instead of being
/// reported as a timeout.
fn subscribe_ok_gate_error(error: skew_moq::s3_switch::SwitchError) -> anyhow::Error {
    match error {
        skew_moq::s3_switch::SwitchError::SwitchTimedOut => {
            anyhow::anyhow!("S3 switch timed out while subscribing: {error:?}")
        }
        _ => anyhow::anyhow!("S3 switch SUBSCRIBE_OK refused by the gate: {error:?}"),
    }
}

/// The stage-9 S3 switch: the three steps back to back (unchanged
/// behaviour; the exp2 P1 loop runs step 2 concurrently instead).
#[allow(clippy::too_many_arguments)]
async fn request_s3_switch<S: S3SubscribeSeam>(
    update: S3Update,
    ingress: &mut S3ReceiverIngress,
    subscriber: &mut S,
    namespace: &TrackNamespace,
    live: &mut HashMap<(TrackRole, u64), S3LiveSubscription<S::Handle>>,
    switch_retry_limit: u32,
    args: &Args,
    logger: Arc<Mutex<JsonlLogger>>,
    events: mpsc::Sender<S3WireEvent>,
    bad_headers: Arc<AtomicU64>,
    ingress_drops: Arc<AtomicU64>,
    log_failed: Arc<AtomicU64>,
    window_end_us: Option<u64>,
    stats: &mut PlayoutStats,
    faults: &mut S3SwitchTargetFaults,
) -> Result<SwitchOutcome> {
    let request = match begin_s3_switch(update, ingress, &logger, window_end_us)? {
        SwitchBegin::NoTransition => return Ok(SwitchOutcome::NoTransition),
        SwitchBegin::SuppressedAfterEnd => return Ok(SwitchOutcome::SuppressedAfterEnd),
        SwitchBegin::Requested(request) => request,
    };
    let effect_timeout_us = ingress.gate().config().effect_timeout_us;
    let (opened, timed_out) = open_s3_switch_targets(
        request,
        effect_timeout_us,
        subscriber,
        namespace,
        switch_retry_limit,
        args,
        logger.clone(),
        events,
        bad_headers,
        ingress_drops,
        log_failed,
    )
    .await;
    finish_s3_switch(
        request, opened, timed_out, ingress, live, logger, window_end_us, stats, faults,
    )
    .await
}

/// Terminally account target objects the ingress returned from behind the
/// exact-pair barrier (`finish_pending`/`abandon_pending`): the same
/// `role:"drop"` row and the same `dropped` count as every other terminal
/// drop, so no object is unaccounted.
fn log_s3_barrier_drops(
    logger: &mut JsonlLogger,
    events: Vec<IngressEvent>,
    stats: &mut PlayoutStats,
) -> Result<()> {
    for event in events {
        if let IngressEvent::Drop { routed, reason } = event {
            let header = routed.object.header;
            logger.try_log_drop_s3(
                routed.role,
                routed.route,
                header.tier,
                header.seq,
                header.pts_us,
                header.event_id,
                now_us().max(routed.object.t_recv),
                reason,
                // Route/tier integrity, not a scheduling decision.
                None,
            )?;
            stats.dropped += 1;
        }
    }
    Ok(())
}

/// Everything that must be torn down when a switch request fails part-way.
struct SwitchTeardown<S> {
    /// Target subscriptions that were opened but never inserted into `live`.
    subscriptions: Vec<S>,
    /// Keys inserted into `live` during this request; they are removed and
    /// torn down too.
    live_keys: Vec<(TrackRole, u64)>,
}

/// Bookkeeping for the apply loop of one switch request: which settled
/// subscriptions are still pending and which were already inserted into
/// `live`, so that a failure at any step yields the complete teardown set.
struct SwitchApplyState<S> {
    pending: std::collections::VecDeque<(TrackRole, Route, S, u64, u32)>,
    inserted: Vec<(TrackRole, u64)>,
}

impl<S> SwitchApplyState<S> {
    fn new(ready: Vec<(TrackRole, Route, S, u64, u32)>) -> Self {
        Self {
            pending: ready.into_iter().collect(),
            inserted: Vec::new(),
        }
    }

    fn take_next(&mut self) -> Option<(TrackRole, Route, S, u64, u32)> {
        self.pending.pop_front()
    }

    fn inserted(&mut self, key: (TrackRole, u64)) {
        self.inserted.push(key);
    }

    /// Fail at the current step. `current` is the subscription taken by
    /// `take_next` that was NOT inserted into `live` (None once inserted).
    fn fail(self, current: Option<S>) -> SwitchTeardown<S> {
        let mut subscriptions = Vec::with_capacity(self.pending.len() + 1);
        subscriptions.extend(current);
        subscriptions.extend(
            self.pending
                .into_iter()
                .map(|(_, _, subscription, _, _)| subscription),
        );
        SwitchTeardown {
            subscriptions,
            live_keys: self.inserted,
        }
    }
}

/// Empty the exact-pair barrier and terminally account everything it held.
///
/// Extracted so the shutdown path can route a failure here through
/// `first-cause-wins` instead of returning: a failed logger lock or write
/// must not skip drain pass 2, the scheduler flush or the shutdown row.
fn flush_s3_barrier_drops(
    ingress: &mut S3ReceiverIngress,
    logger: &Arc<Mutex<JsonlLogger>>,
    stats: &mut PlayoutStats,
) -> Result<()> {
    let barrier_drops = ingress.finish_pending();
    let mut logger = logger
        .lock()
        .map_err(|_| anyhow::anyhow!("RX logger poisoned"))?;
    log_s3_barrier_drops(&mut logger, barrier_drops, stats)
}

/// First-cause-wins: keep the error that ended the run, record a later one
/// only if there is none yet. Everything on the shutdown path uses this, so
/// no failure after the loop can ever replace the recorded cause — and none
/// of them can skip the rest of the shutdown sequence either.
///
/// SCOPE, stated exactly (15th rework). "First cause" is guaranteed for: the
/// whole shutdown sequence; the control loop's session-end arm, max-duration
/// check, retirement releases and switch-effect timeout, which can fire in the
/// SAME iteration and where a later one is a consequence of the earlier; and
/// the switch-target fault store. It is NOT guaranteed for the remaining
/// in-iteration sites (`log_common_epochs`, `dispatch_s3_playout_actions`,
/// the controller/tracker activation and the observation path) or for the
/// assignments inside `handle_s3_wire_event`: those keep their original
/// last-writer-wins behaviour, so a logging or accounting failure raised after
/// a cause in the same iteration still replaces the reported `detail`. Every
/// such case is itself a fatal fault, and the earlier cause is still in the
/// log as its own row, but the shutdown `detail` is then the later one.
fn keep_first_cause(outcome_error: &mut Option<anyhow::Error>, error: anyhow::Error) {
    if outcome_error.is_none() {
        stamp_s3_fault(|| format!("{error:#}"));
        *outcome_error = Some(error);
    }
}

/// The tail of ONE exit-drain event (registration 1-D §11-7 M2 work order
/// (5), Codex 108 P2): the handler's own `failure` and the epoch-row error
/// are merged into `outcome_error` — and so, with L2, stamped — BEFORE the
/// dispatch, in the order they happened; the dispatch error, if any, is
/// merged after it. First-cause-wins throughout (`keep_first_cause`), so a
/// cause stored earlier (the error that ended the loop) is never replaced.
///
/// Registered policy, which differs from the main loop on purpose: the
/// dispatch runs EVEN IF the epoch row failed. In the main loop an epoch-row
/// failure stores the cause and skips the iteration's dispatch (`continue`;
/// the loop then ends on the cause); here the run is already ending and the
/// dispatch is what gives every admitted object its terminal row (and, with
/// L2, its submit), so skipping it would only add unaccounted objects to a
/// run that already failed. The epoch-row failure is the run's cause (unless
/// an earlier one exists), and it is stamped before the dispatch's own log
/// writes and L2 submits.
fn merge_then_dispatch_at_exit(
    outcome_error: &mut Option<anyhow::Error>,
    failure: Option<anyhow::Error>,
    epoch_logged: Result<()>,
    dispatch: impl FnOnce() -> Result<()>,
) {
    for error in [failure, epoch_logged.err()].into_iter().flatten() {
        keep_first_cause(outcome_error, error);
    }
    if let Err(error) = dispatch() {
        keep_first_cause(outcome_error, error);
    }
}

/// One additive `info` row from the shutdown sequence. Returns the error
/// instead of propagating it so the caller can fold it into `outcome_error`
/// with `keep_first_cause` and still finish the shutdown sequence.
fn log_s3_exit_note(logger: &Arc<Mutex<JsonlLogger>>, body: &str) -> Result<()> {
    logger
        .lock()
        .map_err(|_| anyhow::anyhow!("RX logger poisoned"))?
        .try_log_info(body)
        .map_err(anyhow::Error::from)
}

/// Fold ONE drain-join outcome into the shutdown accounting (16th rework,
/// P1-C).
///
/// * `Joined` — our own abort, or a task that had already finished: normal.
/// * `Panicked` — a run FAULT. The additive `s3_drain_join_panic` row is kept,
///   and the cause is recorded through `keep_first_cause`, so a strictly
///   earlier cause still wins and the panic is still in the log as its own
///   row. It does NOT touch `drains_unjoined`, which counts only tasks that
///   may still be running.
/// * `Unjoined` — still running past the bound: counted, reported in the
///   shutdown row, and fatal through the existing integrity check.
fn note_s3_drain_join(
    join: DrainJoin,
    logger: &Arc<Mutex<JsonlLogger>>,
    drains_unjoined: &mut u64,
    outcome_error: &mut Option<anyhow::Error>,
) {
    match join {
        DrainJoin::Joined => {}
        DrainJoin::Panicked(detail) => {
            // The panic happened BEFORE this row is written, so it is the
            // earlier cause; a failing row write below can only be secondary.
            keep_first_cause(
                outcome_error,
                anyhow::anyhow!("S3 drain task panicked: {detail}"),
            );
            if let Err(error) = log_s3_exit_note(
                logger,
                &format!(
                    "\"event\":\"s3_drain_join_panic\",\"detail\":\"{}\"",
                    json_escape(&detail)
                ),
            ) {
                keep_first_cause(outcome_error, error);
            }
        }
        DrainJoin::Unjoined => {
            *drains_unjoined += 1;
            // Fatal at the end (`failed`); recorded now.
            stamp_s3_fault(|| "S3 drain task did not stop within the join bound".to_string());
        }
    }
}

/// Bound on joining ONE aborted drain task. An aborted `drain_s3_track` stops
/// at its next await point, which it reaches immediately, so this bound is a
/// liveness guard and never a normal outcome.
const S3_DRAIN_JOIN_BOUND: Duration = Duration::from_secs(1);

/// How the SHUTDOWN join classifies the session task's OWN output (18th
/// rework, P1).
///
/// The control loop's `select!` arm treats ANY session completion it observes
/// as fatal. The shutdown join sees the same handle in the one case the select
/// never got to: the session finished after the loop had already decided to
/// end. Until this rework that case was `Ok(_) => {}` — a real
/// `SessionError` (say the `ProtocolViolation` a second GOAWAY raises,
/// `moq-transport` `session/mod.rs:979`) was discarded with no row and no
/// verdict change, so the very same failure was fatal when the select consumed
/// it and silent when shutdown did. Object accounting cannot substitute: a
/// session that dies between objects leaves every `rx` row terminated.
#[derive(Debug, Clone, PartialEq, Eq)]
enum S3SessionEnd {
    /// Nothing to report. Either the task returned success, or it ended with a
    /// GRACEFUL session close.
    Normal,
    /// The session really failed. A run FAULT, recorded through
    /// `keep_first_cause` (so a strictly earlier cause still wins) plus an
    /// additive `s3_session_error_at_shutdown` note row.
    Fault(String),
}

/// The session task's output type as the shutdown join needs to see it.
///
/// `run_s3_control` is generic in that output so the LOOP is the code under
/// test rather than a copy of it; this trait is what lets the shutdown join
/// look INSIDE the result instead of discarding it, without giving up that
/// parameterisation.
trait S3SessionOutcome {
    fn classify_session_end(&self) -> S3SessionEnd;
}

/// Production: `Session::run` returns `Result<(), SessionError>`.
///
/// NORMAL, exactly two shapes:
///   * `Ok(())` — the session loop returned success;
///   * `Err(e)` with `e.is_graceful_close()` — `moq-transport`
///     `session/error.rs:126`. That covers a WebTransport
///     `CLOSE_WEBTRANSPORT_SESSION` with code 0, a raw-QUIC
///     `ApplicationClosed` with code 0 (including an HTTP/3-encoded 0), and
///     `LocallyClosed`, reached through `Error::Session`, `Error::Read` or
///     `Error::Write`. This is the shape a peer's clean end-of-run close takes,
///     and the shutdown path must not turn it into a fault.
///
/// FAULT: every other `SessionError` — `ProtocolViolation`, `Decode`,
/// `RoleViolation`, `Duplicate`, `Internal`, `WrongSize`, `Serve(..)`,
/// `InvalidRequestId`, `TooManyRequests`, `InvalidPath`, `Encode`,
/// `BoundsExceeded`, and any `WebTransport(..)` that is NOT a graceful close
/// (a non-zero close code, a transport timeout, a reset).
///
/// A JoinError is NOT handled here: `is_panic()` keeps its own branch and
/// `is_cancelled()` — our own `abort()` — stays normal, both unchanged.
impl S3SessionOutcome for std::result::Result<(), SessionError> {
    fn classify_session_end(&self) -> S3SessionEnd {
        match self {
            Ok(()) => S3SessionEnd::Normal,
            Err(error) if error.is_graceful_close() => S3SessionEnd::Normal,
            Err(error) => S3SessionEnd::Fault(error.to_string()),
        }
    }
}

/// Join the session task at shutdown and fold the outcome into the verdict.
///
/// Extracted from the shutdown sequence so the tests drive THIS code rather
/// than a re-implementation of it. The caller has already checked that the
/// loop's `select!` never consumed the handle; re-polling a consumed handle
/// panics and would skip the rest of the shutdown sequence, including the
/// shutdown row.
///
/// Four outcomes:
///
///   * `Ok(Err(e))` with `e.is_panic()` — a run FAULT (17th rework, P1-B).
///     The panic happened before this point, so it goes through
///     `keep_first_cause` and an earlier cause still wins; the additive
///     `s3_session_join_panic` row records it. This includes a guard that
///     panics while the aborted task's future is DROPPED, which tokio also
///     reports as a panic.
///   * `Ok(Ok(outcome))` — the task returned its OWN result. Classified by
///     [`S3SessionOutcome`]: success and a graceful close are normal, any
///     other `SessionError` is a run fault with an additive
///     `s3_session_error_at_shutdown` row (18th rework, P1). `abort()` does
///     NOT rewrite an already-completed task's output, so this arm really can
///     carry a genuine session failure.
///   * `Ok(Err(e))` otherwise — `is_cancelled()`, i.e. OUR OWN abort. Normal,
///     unchanged: ending the session at shutdown is what this code just asked
///     for.
///   * the timeout — unchanged from the 16th rework: additive row, no verdict
///     change, because the session writes no JSONL row and so cannot break the
///     "exactly one terminal per rx object" invariant that `drains_unjoined`
///     guards.
async fn join_s3_session_at_shutdown<T>(
    session_run: &mut tokio::task::JoinHandle<T>,
    logger: &Arc<Mutex<JsonlLogger>>,
    outcome_error: &mut Option<anyhow::Error>,
) where
    T: S3SessionOutcome,
{
    session_run.abort();
    match tokio::time::timeout(S3_DRAIN_JOIN_BOUND, session_run).await {
        Ok(Err(join_error)) if join_error.is_panic() => {
            keep_first_cause(
                outcome_error,
                anyhow::anyhow!("S3 session task panicked: {join_error}"),
            );
            if let Err(error) = log_s3_exit_note(
                logger,
                &format!(
                    "\"event\":\"s3_session_join_panic\",\"detail\":\"{}\"",
                    json_escape(&join_error.to_string())
                ),
            ) {
                keep_first_cause(outcome_error, error);
            }
        }
        Ok(Ok(outcome)) => {
            if let S3SessionEnd::Fault(detail) = outcome.classify_session_end() {
                // The session failed BEFORE this row is written, so it is the
                // earlier cause; a failing row write below can only be
                // secondary.
                keep_first_cause(
                    outcome_error,
                    anyhow::anyhow!("S3 session failed at shutdown: {detail}"),
                );
                if let Err(error) = log_s3_exit_note(
                    logger,
                    &format!(
                        "\"event\":\"s3_session_error_at_shutdown\",\"detail\":\"{}\"",
                        json_escape(&detail)
                    ),
                ) {
                    keep_first_cause(outcome_error, error);
                }
            }
        }
        Ok(Err(_cancelled)) => {}
        Err(_elapsed) => {
            if let Err(error) = log_s3_exit_note(
                logger,
                &format!(
                    "\"event\":\"s3_session_join_timeout\",\"bound_ms\":{}",
                    S3_DRAIN_JOIN_BOUND.as_millis()
                ),
            ) {
                keep_first_cause(outcome_error, error);
            }
        }
    }
}

/// Tear down every subscription of a switch request that will not be applied.
/// Subscriptions already inserted into `live` are removed first so the
/// shutdown path never sees a half-applied switch.
///
/// Every aborted drain task is JOINED before this returns. That is the
/// property the partial-success path depends on: once teardown returns, the
/// torn-down route can no longer log an `rx` row or enqueue an
/// `S3WireEvent`, so the set of events that still need a terminal is finite
/// and is exactly what is sitting in `event_rx`. A task that does not stop
/// within `S3_DRAIN_JOIN_BOUND` breaks that property, so it is reported as an
/// error rather than silently detached.
async fn teardown_s3_switch<H>(
    teardown: SwitchTeardown<S3LiveSubscription<H>>,
    live: &mut HashMap<(TrackRole, u64), S3LiveSubscription<H>>,
) -> Result<()> {
    let mut unjoined = 0usize;
    let mut panics: Vec<String> = Vec::new();
    let mut note = |join: DrainJoin| match join {
        DrainJoin::Joined => {}
        DrainJoin::Panicked(detail) => panics.push(detail),
        DrainJoin::Unjoined => unjoined += 1,
    };
    for subscription in teardown.subscriptions {
        note(discard_s3_subscription(subscription).await);
    }
    for key in teardown.live_keys {
        if let Some(subscription) = live.remove(&key) {
            note(discard_s3_subscription(subscription).await);
        }
    }
    // A panicking drain is as fatal here as one that never stopped: it stopped
    // mid-track, so nothing guarantees the route was fully accounted.
    if !panics.is_empty() {
        bail!(
            "S3 switch teardown: drain task(s) panicked: {}",
            panics.join("; ")
        );
    }
    if unjoined > 0 {
        bail!(
            "S3 switch teardown: {unjoined} drain task(s) still running after {} ms",
            S3_DRAIN_JOIN_BOUND.as_millis()
        );
    }
    Ok(())
}

/// Tear down every subscription of a failed switch request, then return the
/// error.
///
/// A teardown join timeout never replaces the original failure — the run is
/// already ending with `error` — but it is attached as context so the
/// shutdown `detail` still shows it.
async fn fail_s3_switch<H>(
    teardown: SwitchTeardown<S3LiveSubscription<H>>,
    live: &mut HashMap<(TrackRole, u64), S3LiveSubscription<H>>,
    error: anyhow::Error,
) -> Result<SwitchOutcome> {
    match teardown_s3_switch(teardown, live).await {
        Ok(()) => Err(error),
        Err(teardown_error) => Err(error.context(teardown_error.to_string())),
    }
}

/// What `request_s3_switch` did with one controller update.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum SwitchOutcome {
    /// The update carried no transition.
    NoTransition,
    /// The switch was requested and is pending in the gate.
    Requested,
    /// The transition was decided at/after the registered window end: logged,
    /// never requested (no gate request, no subscription).
    SuppressedAfterEnd,
    /// The request was issued but every changed role was refused with the
    /// registered run-ended REQUEST_ERROR code (never `DoesNotExist`, and
    /// never by time): torn down and abandoned in the gate without failing
    /// the run. The same outcome is reached from the event handler when a
    /// target route that was already `SUBSCRIBE_OK`ed ends with that code
    /// (`refuse_pending_s3_switch`), which is how the relay delivers it.
    RefusedAfterRunEnd,
}

/// One changed role's target subscription attempt: `(subscription, t_ok, retries)`.
type SwitchSubscribeResult<S> = (TrackRole, Route, Result<(S, u64, u32)>);

/// Settled outcome of the concurrent target subscriptions of one switch request.
enum SwitchSubscribeOutcome<S> {
    /// Every changed role subscribed. Entries are in ascending `t_ok` order
    /// (PC first on a tie) so the gate's monotonic-time contract holds
    /// whichever role's SUBSCRIBE_OK arrived first.
    Ready(Vec<(TrackRole, Route, S, u64, u32)>),
    /// At least one role failed. `cleanup` holds every subscription that did
    /// succeed and must be torn down; `error` is the first failure in
    /// PC-then-haptic order and `more_errors` the remaining ones in that
    /// order, so a refusal classification can inspect every failed role.
    Failed {
        error: anyhow::Error,
        more_errors: Vec<anyhow::Error>,
        cleanup: Vec<S>,
    },
}

fn settle_switch_subscribes<S>(
    results: Vec<SwitchSubscribeResult<S>>,
) -> SwitchSubscribeOutcome<S> {
    let mut ready = Vec::with_capacity(results.len());
    let mut error = None;
    let mut more_errors = Vec::new();
    for (role, route, result) in results {
        match result {
            Ok((subscription, t_ok, retries)) => ready.push((role, route, subscription, t_ok, retries)),
            Err(failure) => {
                if error.is_none() {
                    error = Some(failure);
                } else {
                    more_errors.push(failure);
                }
            }
        }
    }
    if let Some(error) = error {
        return SwitchSubscribeOutcome::Failed {
            error,
            more_errors,
            cleanup: ready
                .into_iter()
                .map(|(_, _, subscription, _, _)| subscription)
                .collect(),
        };
    }
    ready.sort_by_key(|(role, _, _, t_ok, _)| (*t_ok, *role as u8));
    SwitchSubscribeOutcome::Ready(ready)
}

/// Outcome of joining ONE aborted drain task (16th rework, P1-C).
///
/// The 15th rework collapsed this into a bool, which hid a PANICKING drain:
/// `timeout(..).await` answers `Ok(Err(JoinError))` for a panic, so a panic
/// counted as "joined within the bound" and changed nothing. A drain that
/// panics between two objects leaves no unterminated object, drops its sender
/// clone (so the queue still reports `Disconnected`) and, with the current
/// routes FIN'd, trips no other integrity check — it must be reported.
#[derive(Debug)]
enum DrainJoin {
    /// Stopped within the bound: cancelled by our abort, or already finished.
    Joined,
    /// Stopped within the bound, but the task had PANICKED.
    Panicked(String),
    /// Still running after `S3_DRAIN_JOIN_BOUND`.
    Unjoined,
}

/// Join one aborted drain task, bounded, distinguishing a panic from our own
/// cancellation.
async fn join_s3_drain(drain: tokio::task::JoinHandle<()>) -> DrainJoin {
    match tokio::time::timeout(S3_DRAIN_JOIN_BOUND, drain).await {
        // Our own abort is the NORMAL outcome here and is not a fault.
        Ok(Err(error)) if error.is_panic() => DrainJoin::Panicked(error.to_string()),
        Ok(_) => DrainJoin::Joined,
        Err(_) => DrainJoin::Unjoined,
    }
}

/// Tear down a target subscription that will not be applied: release the
/// handle (UNSUBSCRIBE), abort its drain task, and join it.
///
/// The release goes through `S3LiveSubscription::release_handle`, so every
/// terminal the drain classifies from this point on is tagged
/// `TerminalSource::LocalRelease` and is never mistaken for a peer failure.
/// The join result distinguishes a task that did not stop within
/// `S3_DRAIN_JOIN_BOUND` (the route can no longer be assumed silent) from one
/// that stopped by PANICKING (a defect that must fail the run).
async fn discard_s3_subscription<H>(subscription: S3LiveSubscription<H>) -> DrainJoin {
    let drain = subscription.release_handle();
    drain.abort();
    join_s3_drain(drain).await
}

fn min_wakeup(values: impl IntoIterator<Item = Option<u64>>) -> Option<u64> {
    values.into_iter().flatten().min()
}

/// Lifecycle defects while moving a cancelled route into retirement. Both are
/// fail-loud; `Duplicate` returns the payload so the caller can release it.
#[derive(Debug)]
enum RetireError<T> {
    Missing,
    Duplicate(T),
}

/// At atomic S3 apply, move the cancelled route's live wire subscription into
/// the bounded retirement queue instead of unsubscribing immediately. The
/// route is already stale for scheduling (every later object of it terminally
/// drops as `stale_tier`), so deferral changes no release decision; it only
/// keeps the delivery/timeout accounting path open for in-flight
/// pre-/at-barrier objects.
fn retire_cancelled_s3_route<T>(
    live: &mut HashMap<(TrackRole, u64), T>,
    retiring: &mut S3RetirementQueue<T>,
    role: TrackRole,
    route: Route,
    now: u64,
) -> Result<(), RetireError<T>> {
    let Some(old) = live.remove(&(role, route.generation)) else {
        return Err(RetireError::Missing);
    };
    retiring
        .admit(role, route, old, now)
        .map_err(|(_reason, old)| RetireError::Duplicate(old))
}

/// Release one retiring old-route subscription: dropping the wire handle sends
/// the deferred UNSUBSCRIBE, and the drain task joins the existing retired
/// pool for shutdown. The registered cancel record was already written at
/// apply time; this only records when and why the wire release happened.
fn release_retired_s3_subscription<H>(
    role: TrackRole,
    route: Route,
    subscription: S3LiveSubscription<H>,
    cause: RetirementCause,
    now: u64,
    logger: &Arc<Mutex<JsonlLogger>>,
    retired_drains: &mut Vec<tokio::task::JoinHandle<()>>,
) -> Result<()> {
    retired_drains.push(subscription.release_handle());
    logger
        .lock()
        .map_err(|_| anyhow::anyhow!("RX logger poisoned"))?
        .try_log_info(&format!(
            "\"event\":\"s3_retired_unsubscribe\",\"track\":\"{}\",\"wire_track\":\"{}\",\"generation\":{},\"cause\":\"{}\",\"t_unsubscribe\":{now}",
            role.as_str(),
            route.name,
            route.generation,
            cause.as_str(),
        ))?;
    Ok(())
}

#[allow(clippy::too_many_arguments)]
/// Registered window end from the first measurement object: t0 is recovered
/// as `gen_ts_us - pts_us` (the sender stamps `t_gen` after waking at slot
/// `t0 + pts_us`), so the result is never earlier than the true window end.
/// `None` only on arithmetic overflow/underflow of a malformed header.
fn derive_window_end_us(header: Header, duration_us: u64) -> Option<(u64, u64)> {
    let t0_rx_us = header.gen_ts_us.checked_sub(header.pts_us)?;
    let end_us = t0_rx_us.checked_add(duration_us)?;
    Some((t0_rx_us, end_us))
}

/// Body of the additive `role:"info"` row that records the applied window end
/// and its derivation (which object, `t0_rx_us = gen_ts_us - pts_us`).
fn s3_window_end_row_body(
    role: TrackRole,
    route: Route,
    header: Header,
    t0_rx_us: u64,
    duration_us: u64,
    window_end_us: u64,
) -> String {
    format!(
        "\"event\":\"s3_window_end\",\"window_end_us\":{window_end_us},\"t0_rx_us\":{t0_rx_us},\"duration_us\":{duration_us},\"t0_source\":\"first_object_gen_ts_minus_pts\",\"track\":\"{}\",{},\"seq\":{},\"pts_us\":{},\"gen_ts_us\":{}",
        role.as_str(),
        s3_route_fields(route),
        header.seq,
        header.pts_us,
        header.gen_ts_us,
    )
}

/// Body of the S3 shutdown row. The vocabulary up to `detail` is unchanged;
/// the S3 fields after it are additive. 12th rework: how many controller
/// transitions were never requested because their request instant fell at or
/// after the registered window end, how many requested switches the sender
/// refused because the sender's run had ended, and the window end applied (`null` if
/// unknown). 13th rework: `s3_events_drained_at_exit`, how many queued wire
/// events were still routed through the ingress after the control loop
/// exited (both drain passes summed). A non-zero value is normal — it is the
/// count of objects/FINs that would previously have been discarded with the
/// channel — and it is reported so the terminal accounting is auditable from
/// the log alone.
///
/// 14th rework (additive): `s3_event_queue_closed`, the verdict of drain pass
/// 2 — `true` means `try_recv` reported `Disconnected` after every drain task
/// was joined and the loop's own sender was dropped, i.e. the wire-event
/// queue is provably empty forever. It is the log-visible witness that pass 2
/// ran at all, which the counter above cannot show (a run with nothing left
/// to drain also reports 0). `s3_drains_unjoined`, the number of aborted
/// drain tasks that did NOT stop within `S3_DRAIN_JOIN_BOUND` at shutdown;
/// any non-zero value means a task could still write after this row, so the
/// run is failed.
fn s3_shutdown_row_body(
    failed: bool,
    bad_headers: u64,
    detail: &str,
    switch_suppressed_after_end: u64,
    switch_refused_after_run_end: u64,
    window_end_us: Option<u64>,
    events_drained_at_exit: u64,
    event_queue_closed: bool,
    drains_unjoined: u64,
) -> String {
    format!(
        "\"event\":\"shutdown\",\"ending\":\"{}\",\"exit_code\":{},\"bad_headers\":{},\"subscribe_retries\":0,\"subscribe_wait_ms\":0,\"tracks\":[],\"detail\":\"{}\",\"s3_switch_suppressed_after_end\":{switch_suppressed_after_end},\"s3_switch_refused_after_run_end\":{switch_refused_after_run_end},\"s3_window_end_us\":{},\"s3_events_drained_at_exit\":{events_drained_at_exit},\"s3_event_queue_closed\":{},\"s3_drains_unjoined\":{drains_unjoined}",
        if failed { "error" } else { "normal" },
        if failed { 1 } else { 0 },
        bad_headers,
        json_escape(detail),
        window_end_us
            .map(|value| value.to_string())
            .unwrap_or_else(|| "null".to_string()),
        if event_queue_closed { "true" } else { "false" },
    )
}

fn count_switch_outcome(outcome: SwitchOutcome, suppressed: &mut u64, refused: &mut u64) {
    match outcome {
        SwitchOutcome::SuppressedAfterEnd => *suppressed += 1,
        SwitchOutcome::RefusedAfterRunEnd => *refused += 1,
        SwitchOutcome::NoTransition | SwitchOutcome::Requested => {}
    }
}

/// `wire_track`/`route_generation` fields in the S3 row vocabulary.
fn s3_route_fields(route: Route) -> String {
    format!(
        "\"wire_track\":\"{}\",\"route_generation\":{}",
        json_escape(route.name),
        route.generation
    )
}

/// What the control loop must do after one wire event was handled.
///
/// The two variants are exactly what the pre-extraction inline code did, so
/// moving the block into a function changed no control flow:
///   * `Continue` — fall through to this iteration's `scheduler.advance`,
///     epoch logging and action dispatch (this includes the inline `break`s
///     out of the ingress-event loop, which fell through too);
///   * `SkipIteration` — the inline `continue`, skipping the rest of the
///     iteration.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum EventFlow {
    Continue,
    SkipIteration,
}

/// Does this track ending mean "the sender refused the PENDING switch"?
///
/// In relay topology the downstream SUBSCRIBE is answered before the upstream
/// one is (moq-relay-ietf `local.rs` -> `producer.rs` -> moq-transport
/// `subscribed.rs`), so the sender's `REQUEST_ERROR(S3_RUN_ENDED…)` can arrive
/// AFTER `SUBSCRIBE_OK`, as `PUBLISH_DONE(S3_RUN_ENDED…)` on the already-open
/// target track. It carries the same code and means exactly what a direct
/// refusal means, so it must take the same non-fatal path.
///
/// The condition is deliberately narrow — ALL of:
///   * a switch request is PENDING (it has not been applied: applying it
///     clears the pending request);
///   * this role is one the request CHANGES (for an unchanged role the target
///     route IS the current route, and a current route that ends non-FIN must
///     stay fatal);
///   * the ended route IS that role's target route of the pending request;
///   * the ending is `Cancelled` — `Closed(_)` never classifies as anything
///     else — and
///   * the close code is exactly `S3_RUN_ENDED_REQUEST_ERROR_CODE`.
/// Any other terminal on a pending target route keeps the previous behaviour.
fn is_pending_target_run_ended_refusal(
    ingress: &S3ReceiverIngress,
    role: TrackRole,
    route: Route,
    end: TrackEnd,
    close_code: Option<u64>,
) -> bool {
    let Some(request) = ingress.gate().pending_request() else {
        return false;
    };
    let changed = match role {
        TrackRole::Pc => request.pc_changed,
        TrackRole::Haptic => request.haptic_changed,
    };
    changed
        && request.target.for_role(role) == route
        && end == TrackEnd::Cancelled
        && close_code == Some(S3_RUN_ENDED_REQUEST_ERROR_CODE)
}

/// Terminals observed on the target routes of a switch request that never
/// applied.
///
/// Why this exists (15th rework, P1). The relay-late refusal path is
/// non-fatal by design: the sender's run ended, nothing changed on wire, so
/// the run may still end by its normal FIN rule. But a pending switch has TWO
/// targets, and a target route is never a current route, so a GENERAL
/// terminal on one of them (`Closed(0x10)`, `Failed`, ...) was observed by the
/// event handler and then dropped — the current-route branch did not match it
/// and nothing else looked at it. A run-ended refusal on the SIBLING role then
/// abandoned the whole request and `recompute_s3_normal_end` let the run end
/// normally, so a real transport failure was normalised away.
///
/// The direct path never had that hole: `classify_switch_open_failure`
/// inspects EVERY failed role and is `Fatal` on any mix. This store is what
/// makes the relay path obey the same rule — it is the only state that
/// survives `abandon_pending`, the sibling's refusal and
/// `recompute_s3_normal_end`.
///
/// ORDERING. The cause is persisted here the moment the handler sees it and
/// is promoted into `outcome_error` at the first of: the sibling's refusal
/// (`handle_s3_wire_event`) or the exit merge (`run_s3_control`). Promotion
/// always goes through `keep_first_cause`, so a STRICTLY EARLIER cause still
/// wins; in that case the terminal is still in the log as its own
/// `s3_switch_target_terminal_fault` row. It is never erased, only ordered.
///
/// It is deliberately NOT written straight into `outcome_error` at
/// observation: that would end the control loop at the first dead target and
/// replace the registered 2 s switch effect timeout as the recorded cause of
/// a switch that failed with its sibling still alive.
#[derive(Default)]
struct S3SwitchTargetFaults {
    /// Target routes of a switch that the relay-late refusal path tore down.
    /// Their drain tasks were aborted, but an `Ended` they had ALREADY
    /// enqueued still arrives, and by then the gate has no pending request to
    /// recognise them by.
    watched: Vec<(TrackRole, Route)>,
    /// Target routes on which a non-run-ended terminal was observed.
    faulted: Vec<(TrackRole, Route)>,
    /// The first such terminal, kept as the run's failure cause.
    cause: Option<anyhow::Error>,
}

impl S3SwitchTargetFaults {
    /// Remember a target route that was torn down with a pending request that
    /// was abandoned, so a straggling terminal on it is still classified.
    fn watch_abandoned(&mut self, role: TrackRole, route: Route) {
        if !self.watched.contains(&(role, route)) {
            self.watched.push((role, route));
        }
    }

    fn is_watched(&self, role: TrackRole, route: Route) -> bool {
        self.watched.contains(&(role, route))
    }

    fn forget(&mut self, role: TrackRole, route: Route) {
        self.watched.retain(|entry| *entry != (role, route));
    }

    /// First-cause-wins inside the store as well: a second faulted target is
    /// still recorded as faulted (so the refusal rule sees it), but the cause
    /// text stays the first one.
    fn record(&mut self, role: TrackRole, route: Route, error: anyhow::Error) {
        if !self.faulted.contains(&(role, route)) {
            self.faulted.push((role, route));
        }
        if self.cause.is_none() {
            // The cause is stored HERE (promoted into `outcome_error` later),
            // so this is its L2 time, not the event's earlier `now`.
            stamp_s3_fault(|| format!("{error:#}"));
            self.cause = Some(error);
        }
    }

    /// Does THIS pending request have a faulted target? Routes carry their
    /// generation, so this can never match a different switch's target.
    fn request_has_fault(&self, request: SwitchRequest) -> bool {
        [TrackRole::Pc, TrackRole::Haptic].into_iter().any(|role| {
            let changed = match role {
                TrackRole::Pc => request.pc_changed,
                TrackRole::Haptic => request.haptic_changed,
            };
            changed && self.faulted.contains(&(role, request.target.for_role(role)))
        })
    }

    fn take_cause(&mut self) -> Option<anyhow::Error> {
        self.cause.take()
    }
}

/// Is this terminal of an UNAPPLIED switch target a run fault?
///
/// `pending` is what `unapplied_switch_target` answers: `true` while the gate
/// still holds the request (the subscription is live), `false` once the
/// relay-late refusal path abandoned it and only the watch list remembers the
/// route.
///
/// The rule, stated once (16th rework, P1-A):
///   * the sender's run-ended code is NEVER a fault, on either side;
///   * a FIN is never a fault (it is the publisher's clean end of track);
///   * while PENDING, any other terminal is the peer's, because the receiver
///     has not released anything yet;
///   * once WATCHED, the receiver has dropped the handle, so a terminal is a
///     fault when it cannot be that release: it carries a close CODE (our
///     UNSUBSCRIBE never produces one), or it is a `Failed` shape (`Size`,
///     `Internal`, `Mode`, a malformed subgroup — see [`TerminalSource`] for
///     why this shape faults by rule rather than by an impossibility proof),
///     or the drain classified it before the release began
///     (`TerminalSource::Remote`).
///
/// So exactly ONE combination is excused, and it is the residual documented on
/// [`TerminalSource`]: a WATCHED target whose terminal is a BARE `Cancel`
/// (`Cancelled` with no application code) that the drain classified after the
/// release of that same subscription had begun.
///
/// History: the 15th rework used `close_code.is_some()` alone for the watched
/// case, which dropped every code-less remote failure — a peer `Cancel` and
/// the `Failed`/`None` of a malformed subgroup or a failed log write. The 16th
/// rework added the provenance tag but let `LocalRelease` excuse a `Failed`
/// terminal too; `end == TrackEnd::Failed` below closes that, so the rule
/// holds even if a future tagging site were to mislabel a non-`Cancel` error
/// (17th rework, P1-A). Both edits only ADD faults; no case that faulted
/// before stops faulting.
fn is_switch_target_fault(
    pending: bool,
    end: TrackEnd,
    close_code: Option<u64>,
    source: TerminalSource,
) -> bool {
    if close_code == Some(S3_RUN_ENDED_REQUEST_ERROR_CODE) || end == TrackEnd::Fin {
        return false;
    }
    pending
        || close_code.is_some()
        || source == TerminalSource::Remote
        || end == TrackEnd::Failed
}

/// Is this ended route a target of a switch that never applied?
///
/// Two ways to be one, and they are treated differently on purpose:
///   * the gate still has the PENDING request and this is a changed role's
///     target — the subscription is still live, so any terminal on it comes
///     from the peer;
///   * the request was already abandoned by a refusal/teardown path (relay or
///     direct) and the route is `watched` — here the receiver itself released
///     the handle, so a code-less `Cancelled` may be its OWN teardown. The
///     caller resolves that by PROVENANCE, not by the presence of a code; see
///     `is_switch_target_fault`.
fn unapplied_switch_target(
    ingress: &S3ReceiverIngress,
    faults: &S3SwitchTargetFaults,
    role: TrackRole,
    route: Route,
) -> Option<bool> {
    if let Some(request) = ingress.gate().pending_request() {
        let changed = match role {
            TrackRole::Pc => request.pc_changed,
            TrackRole::Haptic => request.haptic_changed,
        };
        if changed && request.target.for_role(role) == route {
            return Some(true);
        }
    }
    faults.is_watched(role, route).then_some(false)
}

/// The run ends by its normal FIN rule as soon as both current routes have
/// FINished and nothing is pending. Re-evaluated whenever a pending request
/// is abandoned, because the FINs may have been observed WHILE it was
/// pending — in which case nothing else would ever re-check the rule and the
/// run would sit until `--max-duration`.
fn recompute_s3_normal_end(
    ingress: &S3ReceiverIngress,
    current_finished: &[bool; 2],
    normal_end: &mut bool,
) {
    *normal_end = current_finished.iter().all(|finished| *finished)
        && ingress.gate().pending_request().is_none();
}

/// Take the NON-FATAL refusal path for a pending switch whose target route
/// was refused after `SUBSCRIBE_OK` (see
/// `is_pending_target_run_ended_refusal`).
///
/// Identical in effect to the direct-refusal path in `request_s3_switch`:
/// tear down every target subscription this request opened, abandon the
/// pending gate request (the applied state and the active routes are
/// untouched — nothing changed on wire), terminally account whatever reached
/// the exact-pair barrier, record the refusal, and let the run end by its
/// normal FIN rule.
///
/// The one difference is the join: this runs in the synchronous event
/// handler, so each torn-down drain task is aborted and pushed onto
/// `retired_drains` — the same deferral `release_retired_s3_subscription`
/// already uses — and joined (bounded) in the shutdown sequence BEFORE drain
/// pass 2, which is what keeps "every rx object has exactly one terminal"
/// true for anything those tasks wrote before stopping.
///
/// The torn-down sibling targets are handed to `faults.watch_abandoned` on
/// the way out. The abort stops the drain task, but an `Ended` it had already
/// enqueued still arrives after the gate has forgotten the request, and that
/// terminal must still be classified (15th rework, P1).
///
/// PRECONDITION: the caller has already established that no target of this
/// request faulted (`S3SwitchTargetFaults::request_has_fault`). A mixed
/// request is fatal, exactly as `classify_switch_open_failure` makes it fatal
/// on the direct path.
#[allow(clippy::too_many_arguments)]
fn refuse_pending_s3_switch<H>(
    observed_role: TrackRole,
    observed_route: Route,
    now: u64,
    window_end_us: Option<u64>,
    ingress: &mut S3ReceiverIngress,
    live: &mut HashMap<(TrackRole, u64), S3LiveSubscription<H>>,
    retired_drains: &mut Vec<tokio::task::JoinHandle<()>>,
    logger: &Arc<Mutex<JsonlLogger>>,
    stats: &mut PlayoutStats,
    refused_after_run_end: &mut u64,
    faults: &mut S3SwitchTargetFaults,
) -> Result<()> {
    let request = ingress
        .gate()
        .pending_request()
        .context("refused S3 switch has no pending request")?;
    let mut torn_down: Vec<(TrackRole, Route)> = Vec::new();
    for role in [TrackRole::Pc, TrackRole::Haptic] {
        let changed = match role {
            TrackRole::Pc => request.pc_changed,
            TrackRole::Haptic => request.haptic_changed,
        };
        if !changed {
            continue;
        }
        let target = request.target.for_role(role);
        let Some(subscription) = live.remove(&(role, target.generation)) else {
            continue;
        };
        let drain = subscription.release_handle();
        drain.abort();
        retired_drains.push(drain);
        if role != observed_role {
            torn_down.push((role, target));
        }
    }
    let (_, barrier_drops) = ingress
        .abandon_pending(now)
        .map_err(|error| anyhow::anyhow!("abandon refused S3 switch: {error:?}"))?;
    {
        let mut logger = logger
            .lock()
            .map_err(|_| anyhow::anyhow!("RX logger poisoned"))?;
        // The same row a direct refusal writes, with this role's own
        // observation instant. `t_settled` is the same instant: the terminal
        // IS the settlement here, there is no later `join!` to wait for.
        logger.try_log_s3_switch_refused_after_run_end(
            observed_role,
            observed_route,
            now,
            now,
            window_end_us,
            S3_RUN_ENDED_REQUEST_ERROR_CODE,
        )?;
        // Additive, and the only thing that distinguishes this path from a
        // direct refusal in the log: the refusal arrived AFTER SUBSCRIBE_OK.
        // The refusal row above keeps its registered shape.
        logger.try_log_info(&format!(
            "\"event\":\"s3_switch_refused_after_subscribe_ok\",\"track\":\"{}\",{},\"t_refused\":{now},\"error_code\":{}",
            observed_role.as_str(),
            s3_route_fields(observed_route),
            S3_RUN_ENDED_REQUEST_ERROR_CODE,
        ))?;
        // The sibling target role was never refused itself, so it gets no
        // refusal row (that would claim an observation that never happened);
        // it is recorded as what it is — torn down with the switch.
        for (role, route) in torn_down {
            logger.try_log_info(&format!(
                "\"event\":\"s3_switch_target_torn_down\",\"track\":\"{}\",{},\"t_torn_down\":{now},\"cause\":\"refused_after_run_end\"",
                role.as_str(),
                s3_route_fields(route),
            ))?;
            faults.watch_abandoned(role, route);
        }
        log_s3_barrier_drops(&mut logger, barrier_drops, stats)?;
    }
    *refused_after_run_end += 1;
    Ok(())
}

/// Route ONE `S3WireEvent` through the receiver's ingress path.
///
/// Extracted verbatim from the control loop so that the loop and the
/// drain-at-exit run the same code rather than two copies of it. Every
/// terminal decision an object can get — `stale_tier`, `switch_barrier`,
/// `duplicate_identity`, admission to the common scheduler — is made here and
/// nowhere else, which is what makes the exit drain able to close an object
/// the loop never dequeued.
///
/// `outcome_error` is written exactly where the inline code wrote it,
/// including its last-writer-wins behaviour, so an error path reports the same
/// `detail` as before. The switch-target fault sites added in the 15th rework
/// are the exception and use `keep_first_cause`, because their whole purpose
/// is that the cause they record survives what the sibling role does next.
#[allow(clippy::too_many_arguments)]
fn handle_s3_wire_event<H>(
    event: S3WireEvent,
    now: u64,
    window_duration_us: Option<u64>,
    window_end_us: &mut Option<u64>,
    ingress: &mut S3ReceiverIngress,
    scheduler: &mut PlayoutScheduler,
    tracker: &mut S3DeadlineTracker,
    object_routes: &mut HashMap<S3ObjectKey, (TrackRole, Route)>,
    live: &mut HashMap<(TrackRole, u64), S3LiveSubscription<H>>,
    retiring: &mut S3RetirementQueue<S3LiveSubscription<H>>,
    retired_drains: &mut Vec<tokio::task::JoinHandle<()>>,
    current_finished: &mut [bool; 2],
    normal_end: &mut bool,
    scheduler_actions: &mut Vec<PlayoutAction>,
    recv_pc: &AtomicU64,
    recv_haptic: &AtomicU64,
    logger: &Arc<Mutex<JsonlLogger>>,
    stats: &mut PlayoutStats,
    refused_after_run_end: &mut u64,
    faults: &mut S3SwitchTargetFaults,
    outcome_error: &mut Option<anyhow::Error>,
) -> EventFlow {
    match event {
        S3WireEvent::Object(routed) => {
            match routed.role {
                TrackRole::Pc => {
                    recv_pc.fetch_add(1, Ordering::Relaxed);
                }
                TrackRole::Haptic => {
                    recv_haptic.fetch_add(1, Ordering::Relaxed);
                }
            }
            if window_end_us.is_none() {
                if let Some(duration_us) = window_duration_us {
                    let header = routed.object.header;
                    match derive_window_end_us(header, duration_us) {
                        Some((t0_rx_us, end_us)) => {
                            *window_end_us = Some(end_us);
                            if let Err(error) = logger
                                .lock()
                                .map_err(|_| anyhow::anyhow!("RX logger poisoned"))
                                .and_then(|mut logger| {
                                    logger
                                        .try_log_info(&s3_window_end_row_body(
                                            routed.role,
                                            routed.route,
                                            header,
                                            t0_rx_us,
                                            duration_us,
                                            end_us,
                                        ))
                                        .map_err(anyhow::Error::from)
                                })
                            {
                                set_cause(outcome_error, error);
                                return EventFlow::SkipIteration;
                            }
                        }
                        None => {
                            set_cause(outcome_error, anyhow::anyhow!(
                                "S3 window end overflow: gen_ts_us={} pts_us={} duration_us={duration_us}",
                                header.gen_ts_us,
                                header.pts_us
                            ));
                            return EventFlow::SkipIteration;
                        }
                    }
                }
            }
            let ingress_events = match ingress.push(routed, now) {
                Ok(events) => events,
                Err(error) => {
                    set_cause(outcome_error, anyhow::anyhow!("S3 ingress validation failed: {error}"));
                    return EventFlow::SkipIteration;
                }
            };
            for ingress_event in ingress_events {
                match ingress_event {
                    IngressEvent::Scheduler(routed) => {
                        // A duplicate wire copy of an identity the
                        // scheduler already knows (terminal, or still
                        // buffered from another route) would be
                        // silently ignored by `scheduler.push`, so it
                        // would never produce a terminal action and
                        // its route/tracker registrations would leak
                        // into shutdown residue. Terminally drop it
                        // here BEFORE any registration.
                        if scheduler.knows_identity(&routed.object) {
                            let header = routed.object.header;
                            if let Err(error) = logger
                                .lock()
                                .map_err(|_| anyhow::anyhow!("RX logger poisoned"))
                                .and_then(|mut logger| {
                                    logger
                                        .try_log_drop_s3(
                                            routed.role,
                                            routed.route,
                                            header.tier,
                                            header.seq,
                                            header.pts_us,
                                            header.event_id,
                                            now.max(routed.object.t_recv),
                                            DROP_DUPLICATE_IDENTITY,
                                            // Identity integrity, not a
                                            // scheduling decision.
                                            None,
                                        )
                                        .map_err(anyhow::Error::from)
                                })
                            {
                                set_cause(outcome_error, error);
                                break;
                            }
                            stats.dropped += 1;
                            continue;
                        }
                        if let Err(error) = tracker.note_received(&routed.object) {
                            set_cause(outcome_error, anyhow::anyhow!(error));
                            break;
                        }
                        let key = S3ObjectKey::from(&routed.object);
                        if object_routes
                            .insert(key, (routed.role, routed.route))
                            .is_some()
                        {
                            set_cause(outcome_error, anyhow::anyhow!("duplicate S3 scheduler identity"));
                            break;
                        }
                        scheduler_actions.extend(scheduler.push(routed.object, now));
                    }
                    IngressEvent::Drop { routed, reason } => {
                        let header = routed.object.header;
                        if let Err(error) = logger
                            .lock()
                            .map_err(|_| anyhow::anyhow!("RX logger poisoned"))
                            .and_then(|mut logger| {
                                logger
                                    .try_log_drop_s3(
                                        routed.role,
                                        routed.route,
                                        header.tier,
                                        header.seq,
                                        header.pts_us,
                                        header.event_id,
                                        now.max(routed.object.t_recv),
                                        reason,
                                        // Route/tier integrity, not a
                                        // scheduling decision.
                                        None,
                                    )
                                    .map_err(anyhow::Error::from)
                            })
                        {
                            set_cause(outcome_error, error);
                            break;
                        }
                        stats.dropped += 1;
                    }
                    IngressEvent::Applied(applied) => {
                        // The ingress gate prevents *new* stale objects,
                        // but old-route objects may already be in the
                        // common playout scheduler, or already staged
                        // as actions by an earlier `scheduler.push` in
                        // this same ingress batch. At atomic apply,
                        // terminally evict only cancelled-generation
                        // objects beyond the exact-pair barrier from
                        // both places. Older slots may finish on their
                        // frozen deadlines.
                        if let Err(error) = apply_s3_route_barrier(
                            &applied,
                            scheduler,
                            scheduler_actions,
                            object_routes,
                            tracker,
                        ) {
                            set_cause(outcome_error, anyhow::anyhow!(error));
                            break;
                        }
                        let log_result = logger
                            .lock()
                            .map_err(|_| anyhow::anyhow!("RX logger poisoned"))
                            .and_then(|mut logger| {
                                logger.try_log_s3_first_effect(applied)?;
                                logger.try_log_s3_apply(applied)?;
                                Ok::<(), anyhow::Error>(())
                            });
                        if let Err(error) = log_result {
                            set_cause(outcome_error, error);
                            break;
                        }
                        for (role, route) in [
                            (TrackRole::Pc, applied.cancel_pc),
                            (TrackRole::Haptic, applied.cancel_haptic),
                        ] {
                            let Some(route) = route else { continue };
                            current_finished[match role {
                                TrackRole::Pc => 0,
                                TrackRole::Haptic => 1,
                            }] = false;
                            if let Err(error) = logger
                                .lock()
                                .map_err(|_| anyhow::anyhow!("RX logger poisoned"))
                                .and_then(|mut logger| {
                                    logger
                                        .try_log_s3_cancel(role, route, now)
                                        .map_err(anyhow::Error::from)
                                })
                            {
                                set_cause(outcome_error, error);
                                break;
                            }
                            // Defer the wire UNSUBSCRIBE for one
                            // registered PC delivery-timeout window:
                            // the old generation is already stale for
                            // scheduling, but in-flight
                            // pre-/at-barrier objects must still
                            // resolve as delivery or a relay
                            // delivery_timeout event, not vanish in a
                            // relay hard-stop.
                            match retire_cancelled_s3_route(
                                live,
                                retiring,
                                role,
                                route,
                                now,
                            ) {
                                Ok(()) => {}
                                Err(RetireError::Missing) => {
                                    set_cause(outcome_error, anyhow::anyhow!(
                                        "missing old S3 subscription {} generation {}",
                                        route.name,
                                        route.generation
                                    ));
                                    break;
                                }
                                Err(RetireError::Duplicate(old)) => {
                                    let drain = old.release_handle();
                                    drain.abort();
                                    retired_drains.push(drain);
                                    set_cause(outcome_error, anyhow::anyhow!(
                                        "duplicate retiring S3 route {} generation {}",
                                        route.name,
                                        route.generation
                                    ));
                                    break;
                                }
                            }
                        }
                    }
                }
            }
        }
        S3WireEvent::Ended {
            role,
            route,
            end,
            detail,
            close_code,
            source,
        } => {
            // Extracted verbatim into `handle_s3_route_ended` so the exp2 P1
            // loop shares this exact route-terminal logic.
            return handle_s3_route_ended(
                role,
                route,
                end,
                detail,
                close_code,
                source,
                now,
                *window_end_us,
                ingress,
                live,
                retiring,
                retired_drains,
                current_finished,
                normal_end,
                logger,
                stats,
                refused_after_run_end,
                faults,
                outcome_error,
            );
        }
    }
    EventFlow::Continue
}

/// Result of one drain-at-exit pass over `event_rx`.
/// The `S3WireEvent::Ended` branch of [`handle_s3_wire_event`], extracted
/// unchanged (only `*window_end_us` became a by-value parameter) so stage-9
/// S3 and exp2 P1 apply one route-terminal rule set.
#[allow(clippy::too_many_arguments)]
fn handle_s3_route_ended<H>(
    role: TrackRole,
    route: Route,
    end: TrackEnd,
    detail: String,
    close_code: Option<u64>,
    source: TerminalSource,
    now: u64,
    window_end_us: Option<u64>,
    ingress: &mut S3ReceiverIngress,
    live: &mut HashMap<(TrackRole, u64), S3LiveSubscription<H>>,
    retiring: &mut S3RetirementQueue<S3LiveSubscription<H>>,
    retired_drains: &mut Vec<tokio::task::JoinHandle<()>>,
    current_finished: &mut [bool; 2],
    normal_end: &mut bool,
    logger: &Arc<Mutex<JsonlLogger>>,
    stats: &mut PlayoutStats,
    refused_after_run_end: &mut u64,
    faults: &mut S3SwitchTargetFaults,
    outcome_error: &mut Option<anyhow::Error>,
) -> EventFlow {
    // A retiring route that ends (relay FIN/close) has nothing
    // left in flight: complete its deferred unsubscribe now.
    // A retiring route is never the current route, so the
    // current-route end handling below stays unreachable for
    // it by construction.
    if let Some(subscription) = retiring.take_ended(role, route) {
        if let Err(error) = release_retired_s3_subscription(
            role,
            route,
            subscription,
            RetirementCause::TrackEnd,
            now,
            logger,
            retired_drains,
        ) {
            set_cause(outcome_error, error);
        }
    }
    // A target route of a switch that never applied, ending with
    // anything OTHER than the sender's run-ended code, is a run
    // failure that must survive whatever the sibling role does next
    // (15th rework, P1). It is persisted in `faults` here and never
    // erased; `abandon_pending`, the sibling's refusal and
    // `recompute_s3_normal_end` cannot reach it.
    if let Some(pending) = unapplied_switch_target(ingress, faults, role, route) {
        // The whole rule lives in `is_switch_target_fault`; a watched
        // (torn-down) target is separated from our own teardown by the
        // terminal's PROVENANCE, not by whether a close code happens
        // to be present.
        let general_terminal = is_switch_target_fault(pending, end, close_code, source);
        if general_terminal {
            if let Err(error) = logger
                .lock()
                .map_err(|_| anyhow::anyhow!("RX logger poisoned"))
                .and_then(|mut logger| {
                    logger
                        .try_log_info(&format!(
                            "\"event\":\"s3_switch_target_terminal_fault\",\"track\":\"{}\",{},\"t_ended\":{now},\"end\":\"{:?}\",\"error_code\":{},\"pending\":{pending},\"terminal_source\":\"{:?}\"",
                            role.as_str(),
                            s3_route_fields(route),
                            end,
                            close_code
                                .map(|code| code.to_string())
                                .unwrap_or_else(|| "null".to_string()),
                            source,
                        ))
                        .map_err(anyhow::Error::from)
                })
            {
                keep_first_cause(outcome_error, error);
            }
            faults.record(
                role,
                route,
                anyhow::anyhow!(
                    "S3 switch target {} generation {} ended {:?} (error_code={}): {}",
                    route.name,
                    route.generation,
                    end,
                    close_code
                        .map(|code| code.to_string())
                        .unwrap_or_else(|| "none".to_string()),
                    detail
                ),
            );
        }
        // Advance only after the pending terminal has actually been logged
        // and retained. The normal gate tick and report cutoff run unchanged.
        #[cfg(test)]
        if pending && general_terminal && close_code == Some(REQUEST_ERROR_DOES_NOT_EXIST) {
            if let Some(at) = END_FIRST.get() {
                END_FIRST.set(Some(at + 1_550_000));
            }
        }
        if !pending {
            faults.forget(role, route);
        }
    }
    // The relay form of a run-ended refusal: a target route of the
    // PENDING switch, accepted downstream before the upstream answer
    // was known, now ends with the sender's run-ended code. Same
    // meaning as a direct refusal, so the same non-fatal path.
    if is_pending_target_run_ended_refusal(ingress, role, route, end, close_code) {
        // ... but ONLY when every observed terminal of this request's
        // targets was the run-ended code. This is the same rule
        // `classify_switch_open_failure` applies to every failed role
        // on the direct path, so the two contracts now agree: a mix of
        // a run-ended refusal and a general error is fatal on both.
        let request = ingress
            .gate()
            .pending_request()
            .expect("a pending-target refusal has a pending request");
        if faults.request_has_fault(request) {
            // The sibling's fault is promoted to the run's cause here,
            // so the refusal cannot bury it. If an EARLIER cause is
            // already recorded, first-cause-wins keeps that one and
            // the terminal stays in the log as its own
            // `s3_switch_target_terminal_fault` row.
            if let Some(cause) = faults.take_cause() {
                keep_first_cause(outcome_error, cause);
            }
            if let Err(error) = logger
                .lock()
                .map_err(|_| anyhow::anyhow!("RX logger poisoned"))
                .and_then(|mut logger| {
                    logger
                        .try_log_info(&format!(
                            "\"event\":\"s3_switch_refusal_not_taken\",\"track\":\"{}\",{},\"t_refused\":{now},\"error_code\":{},\"cause\":\"switch_target_terminal_fault\"",
                            role.as_str(),
                            s3_route_fields(route),
                            S3_RUN_ENDED_REQUEST_ERROR_CODE,
                        ))
                        .map_err(anyhow::Error::from)
                })
            {
                keep_first_cause(outcome_error, error);
            }
            return EventFlow::Continue;
        }
        match refuse_pending_s3_switch(
            role,
            route,
            now,
            window_end_us,
            ingress,
            live,
            retired_drains,
            logger,
            stats,
            refused_after_run_end,
            faults,
        ) {
            Ok(()) => {
                recompute_s3_normal_end(ingress, current_finished, normal_end);
            }
            Err(error) => set_cause(outcome_error, error),
        }
        return EventFlow::Continue;
    }
    let current = ingress.gate().active_routes().for_role(role);
    if current == route {
        if end != TrackEnd::Fin {
            set_cause(outcome_error, anyhow::anyhow!(
                "current S3 route {} generation {} ended {:?}: {}",
                route.name,
                route.generation,
                end,
                detail
            ));
        } else {
            current_finished[match role {
                TrackRole::Pc => 0,
                TrackRole::Haptic => 1,
            }] = true;
            recompute_s3_normal_end(ingress, current_finished, normal_end);
        }
    }
    EventFlow::Continue
}

struct ExitDrain {
    /// Events routed through the ingress path by this pass.
    drained: u64,
    /// `try_recv` reported `Disconnected`: the queue is empty AND every
    /// sender clone is gone, so no further event can ever appear. `false`
    /// means the pass merely found the queue momentarily empty.
    disconnected: bool,
}

/// Drain whatever is still queued in `event_rx` and route it through the SAME
/// ingress path the control loop uses (`handle_s3_wire_event`).
///
/// Why this exists (13th rework, P1-2). A switch can succeed for one role and
/// be refused for the other. The successful role's drain task starts
/// immediately: it logs `rx` rows and enqueues `S3WireEvent::Object`s for the
/// target route. The refusal then tears that route down and abandons the
/// pending request, and the two current routes' FINs — already queued ahead of
/// those objects — end the run. The target objects were never dequeued, so
/// they were never pushed into the ingress and never got a terminal:
///   * `S3ReceiverIngress::abandon_pending` only returns objects that already
///     reached the exact-pair barrier, which these never did;
///   * the `object_routes` residue check cannot see them either, because
///     `object_routes` is only written when an object is admitted to the
///     scheduler — an object that never left the channel was never registered,
///     so an empty `object_routes` proves nothing about it.
/// Draining them here is what closes that gap: each one is pushed into the
/// ingress, which assigns it the terminal it would have received in the loop
/// (`stale_tier` for a retired/abandoned generation, `switch_barrier`,
/// `duplicate_identity`, or admission to the scheduler, whose shutdown flush
/// then releases or drops it).
///
/// Errors follow FIRST-cause-wins across the loop/drain boundary: an error
/// raised while draining never overwrites the error that ended the loop,
/// because the drain runs after that error and is a consequence of it. The
/// pass keeps going after a failure so that the remaining events still reach a
/// terminal.
#[allow(clippy::too_many_arguments)]
fn drain_s3_events_at_exit<H>(
    event_rx: &mut mpsc::Receiver<S3WireEvent>,
    window_duration_us: Option<u64>,
    window_end_us: &mut Option<u64>,
    ingress: &mut S3ReceiverIngress,
    scheduler: &mut PlayoutScheduler,
    tracker: &mut S3DeadlineTracker,
    object_routes: &mut HashMap<S3ObjectKey, (TrackRole, Route)>,
    live: &mut HashMap<(TrackRole, u64), S3LiveSubscription<H>>,
    retiring: &mut S3RetirementQueue<S3LiveSubscription<H>>,
    retired_drains: &mut Vec<tokio::task::JoinHandle<()>>,
    current_finished: &mut [bool; 2],
    normal_end: &mut bool,
    recv_pc: &AtomicU64,
    recv_haptic: &AtomicU64,
    logger: &Arc<Mutex<JsonlLogger>>,
    stats: &mut PlayoutStats,
    refused_after_run_end: &mut u64,
    faults: &mut S3SwitchTargetFaults,
    outcome_error: &mut Option<anyhow::Error>,
    // A release emitted while draining at exit is a real release.
    l2: Option<&skew_moq::l2_output::L2Submitter>,
    // An event the control loop dequeued in the iteration that ended it
    // (Codex 106 H2): processed FIRST, exactly once, before the queue.
    mut carried: Option<S3WireEvent>,
) -> ExitDrain {
    let mut drained = 0u64;
    let disconnected = loop {
        let event = match carried.take() {
            Some(event) => event,
            None => match event_rx.try_recv() {
                Ok(event) => event,
                Err(mpsc::error::TryRecvError::Empty) => break false,
                Err(mpsc::error::TryRecvError::Disconnected) => break true,
            },
        };
        drained += 1;
        let now = now_us();
        let mut actions = Vec::new();
        let mut failure: Option<anyhow::Error> = None;
        // The flow verdict is for the control loop; here there is no rest of
        // the iteration to skip, and on `SkipIteration` no action was staged.
        let _ = handle_s3_wire_event(
            event,
            now,
            window_duration_us,
            window_end_us,
            ingress,
            scheduler,
            tracker,
            object_routes,
            live,
            retiring,
            retired_drains,
            current_finished,
            normal_end,
            &mut actions,
            recv_pc,
            recv_haptic,
            logger,
            stats,
            refused_after_run_end,
            faults,
            &mut failure,
        );
        // Codex 107: `scheduler.push` above can ARM the common timeline (the
        // carried anchor, or any anchor still queued at exit). Record that
        // epoch exactly as the main loop does (`log_common_epochs`, the same
        // row) BEFORE the releases/drops that depend on it are written.
        // `take_new_epochs` drains, so an epoch is never written twice.
        let config = scheduler.config();
        let epoch_logged = log_common_epochs(scheduler, logger, config);
        // Same terminal accounting as the shutdown flush that follows: no
        // bridge, no render, no audio — this path is teardown, not playback.
        merge_then_dispatch_at_exit(outcome_error, failure, epoch_logged, || {
            dispatch_s3_playout_actions(
                actions,
                object_routes,
                tracker,
                logger,
                None,
                false,
                false,
                stats,
                now,
                &|action| scheduler.action_due_us(action),
                l2,
            )
        });
    };
    ExitDrain {
        drained,
        disconnected,
    }
}

/// Establish the transport session, answer the direct-topology announce, and
/// hand the real control loop a production seam.
///
/// Everything below the session handshake lives in `run_s3_control`; this
/// function is the I/O prologue and nothing else. The split exists so that
/// `run_s3_control` — the loop, the switch path, the exit drain and the
/// shutdown accounting — is the code under test, instead of a copy of it.
/// Experiment-2 P1 barrier bound per role: the registered receiver buffer
/// bound (4096 objects), as stage-9 S3 used its scheduler bound.
const P1_BARRIER_MAX_OBJECTS_PER_ROLE: usize = 4096;

/// One legal switch-gate hop from the applied state toward the FSM's desired
/// state (the gate admits N→HC, HC→R, R→N, R→HC only).  `None` if equal.
fn p1_next_hop(applied: S3State, desired: S3State) -> Option<S3State> {
    use S3State::{HapticCritical, Normal, Recovery};
    if applied == desired {
        return None;
    }
    Some(match (applied, desired) {
        (Normal, _) => HapticCritical,
        (HapticCritical, _) => Recovery,
        (Recovery, other) => other,
    })
}

/// The gate's transition cause for a hop (exp2 FSM vocabulary).
fn p1_transition_cause(to: S3State) -> skew_moq::s3_controller::TransitionCause {
    use skew_moq::s3_controller::TransitionCause;
    match to {
        S3State::HapticCritical => TransitionCause::SaturatedPairMiss,
        S3State::Recovery => TransitionCause::StableRecovery,
        S3State::Normal => TransitionCause::StableNormal,
    }
}

/// The legacy `s3_transition` row needs an `S3Snapshot`; P1 fills it from
/// the exp2 FSM (no skew fields: skew is not an exp2 FSM input).
fn p1_snapshot(
    to: S3State,
    fsm: Option<skew_moq::exp2_fsm::Exp2FsmSnapshot>,
) -> skew_moq::s3_controller::S3Snapshot {
    let (len, misses) = fsm.map(|f| (f.window_len, f.window_misses)).unwrap_or((0, 0));
    skew_moq::s3_controller::S3Snapshot {
        active: true,
        state: to,
        pc_tier: to.pc_tier(),
        haptic_mode: to.haptic_mode(),
        window_samples: len,
        paired_samples: len,
        deadline_misses: misses,
        miss_streak: 0,
        violation_ratio: None,
        p95_abs_skew_us: None,
        ewma_abs_skew_us: None,
    }
}

/// Step 2 of a P1 switch in flight (target SUBSCRIBEs), polled by the loop.
type P1Opening<'a, H> = std::pin::Pin<
    Box<
        dyn std::future::Future<
                Output = (Vec<SwitchSubscribeResult<S3LiveSubscription<H>>>, bool),
            > + 'a,
    >,
>;

/// Await the in-flight opening, or never resolve if there is none (so the
/// select branch can be evaluated unconditionally).
async fn poll_p1_opening<H>(
    opening: &mut Option<P1Opening<'_, H>>,
) -> (Vec<SwitchSubscribeResult<S3LiveSubscription<H>>>, bool) {
    match opening.as_mut() {
        Some(future) => future.await,
        None => std::future::pending().await,
    }
}

/// Whether a wire event belongs to a changed target route of `request`.
fn p1_event_on_target(event: &S3WireEvent, request: SwitchRequest) -> bool {
    let (role, route) = match event {
        S3WireEvent::Object(routed) => (routed.role, routed.route),
        S3WireEvent::Ended { role, route, .. } => (*role, *route),
    };
    let changed = match role {
        TrackRole::Pc => request.pc_changed,
        TrackRole::Haptic => request.haptic_changed,
    };
    changed && request.target.for_role(role) == route
}

/// `tier_switch` row fields of one switch request (request / target times).
fn p1_switch_row(phase: &str, request: &SwitchRequest) -> serde_json::Map<String, serde_json::Value> {
    let mut row = serde_json::Map::new();
    row.insert("phase".into(), serde_json::json!(phase));
    row.insert("from".into(), serde_json::json!(request.from.as_str()));
    row.insert("to".into(), serde_json::json!(request.to.as_str()));
    row.insert("cause".into(), serde_json::json!(request.cause.as_str()));
    row.insert("decision_at_us".into(), serde_json::json!(request.decision_at_us));
    row.insert("request_at_us".into(), serde_json::json!(request.request_at_us));
    row.insert("pc_route".into(), serde_json::json!(request.target.pc.name));
    row.insert("pc_route_generation".into(), serde_json::json!(request.target.pc.generation));
    row.insert("haptic_route".into(), serde_json::json!(request.target.haptic.name));
    row.insert("haptic_route_generation".into(), serde_json::json!(request.target.haptic.generation));
    row
}

/// Codex 85: why a P1 switch is still unresolved at `H + G_report`, if it is.
fn p1_unresolved_switch(
    opening_in_flight: bool,
    request_unsettled: bool,
    gate_pending: bool,
    parked_events: usize,
) -> Option<String> {
    let mut reasons = Vec::new();
    if opening_in_flight {
        reasons.push("target SUBSCRIBEs in flight".to_string());
    }
    if request_unsettled {
        reasons.push("request not settled".to_string());
    }
    if gate_pending {
        reasons.push("gate switch pending (no first effect)".to_string());
    }
    if parked_events > 0 {
        reasons.push(format!("{parked_events} parked target-route events"));
    }
    (!reasons.is_empty()).then(|| reasons.join(", "))
}

/// Name a fatal P1 run error in the exp2 JSONL (diagnostic); the run is
/// invalid anyway because the loop stops before the sentinel.
fn p1_mark_switch_failure<H>(state: &mut P1Loop<H>, kind: &str) {
    let detail = state
        .outcome_error
        .as_ref()
        .map(|error| format!("{error:#}"))
        .unwrap_or_default();
    if let Some(recorder) = state.recorder.as_mut() {
        let _ = recorder.warn(kind, serde_json::json!({ "detail": detail }));
    }
}

/// A parked target-route event whose switch was refused after run end: the
/// objects are switch-barrier route copies, the ends go through the shared
/// route-terminal handler.
fn p1_discard_parked<H>(
    event: S3WireEvent,
    now: u64,
    state: &mut P1Loop<H>,
    logger: &Arc<Mutex<JsonlLogger>>,
) {
    match event {
        S3WireEvent::Object(routed) => {
            let header = routed.object.header;
            let result: Result<()> = (|| {
                logger
                    .lock()
                    .map_err(|_| anyhow::anyhow!("RX logger poisoned"))?
                    .try_log_drop_s3(
                        routed.role,
                        routed.route,
                        header.tier,
                        header.seq,
                        header.pts_us,
                        header.event_id,
                        now.max(routed.object.t_recv),
                        skew_moq::s3_receiver::DROP_SWITCH_BARRIER,
                        None,
                    )?;
                state.stats.dropped += 1;
                if let Some(recorder) = state.recorder.as_mut() {
                    recorder.discard_route_copy(
                        skew_moq::exp2_recorder::Exp2Rx {
                            header,
                            route_generation: routed.route.generation,
                            t_recv_us: routed.object.t_recv,
                        },
                        skew_moq::s3_receiver::DROP_SWITCH_BARRIER,
                    )?;
                }
                Ok(())
            })();
            if let Err(error) = result {
                keep_first_cause(&mut state.outcome_error, error);
            }
        }
        ended => handle_p1_wire_event(ended, now, state, logger),
    }
}

async fn run_exp2_p1_receiver(
    args: &Args,
    runtime: P1RuntimeConfig,
    cli: Arc<Exp2Cli>,
    logger: Arc<Mutex<JsonlLogger>>,
) -> Result<()> {
    // Start the PhaseControl wait before connecting so the receipt is
    // observed before the registered warm-up start (as the sender does).
    let phase_cli = cli.clone();
    let phase_task = tokio::spawn(async move { exp2_wait_t0(&phase_cli).await });
    let (session, mut subscriber) = {
        let (webtransport, transport) = establish(args).await.context("establish P1 session")?;
        session_handshake(args, webtransport, transport)
            .await
            .context("P1 SETUP")?
    };
    let session_run = tokio::spawn(session.run());
    let namespace = TrackNamespace::from_utf8_path(&args.run_id);
    let _announce_guard: Option<PublishedNamespace> = if args.listen.is_some() {
        Some(
            ack_published_namespace(&mut subscriber, &namespace, args.subscribe_timeout)
                .await
                .context("직결 토폴로지 announce 응답")?,
        )
    } else {
        None
    };
    run_exp2_p1_control(
        args,
        runtime,
        cli,
        logger,
        namespace,
        SubscriberSeam(subscriber),
        session_run,
        phase_task,
    )
    .await
}

/// Per-iteration mutable state of the P1 loop that the event handler touches.
struct P1Loop<H> {
    ingress: S3ReceiverIngress,
    live: HashMap<(TrackRole, u64), S3LiveSubscription<H>>,
    retiring: S3RetirementQueue<S3LiveSubscription<H>>,
    retired_drains: Vec<tokio::task::JoinHandle<()>>,
    current_finished: [bool; 2],
    normal_end: bool,
    stats: PlayoutStats,
    refused_after_run_end: u64,
    suppressed_after_end: u64,
    faults: S3SwitchTargetFaults,
    outcome_error: Option<anyhow::Error>,
    recorder: Option<Exp2Recorder<Exp2File>>,
    window_end_us: Option<u64>,
    recv: [u64; 2],
    requests: Vec<skew_moq::exp2_fsm::TierRequest>,
    /// L2 enabled: admitted copies carry their bytes and wire track to the
    /// recorder's L2 link.
    l2_payloads: bool,
}

/// Route one wire event through the switch ingress into the exp2 recorder.
fn handle_p1_wire_event<H>(
    event: S3WireEvent,
    now: u64,
    state: &mut P1Loop<H>,
    logger: &Arc<Mutex<JsonlLogger>>,
) {
    use skew_moq::exp2_recorder::{Admission, Exp2Rx};
    match event {
        S3WireEvent::Object(routed) => {
            state.recv[match routed.role {
                TrackRole::Pc => 0,
                TrackRole::Haptic => 1,
            }] += 1;
            let events = match state.ingress.push(routed, now) {
                Ok(events) => events,
                Err(error) => {
                    keep_first_cause(
                        &mut state.outcome_error,
                        anyhow::anyhow!("P1 ingress validation failed: {error}"),
                    );
                    return;
                }
            };
            for event in events {
                let result: Result<()> = (|| {
                    match event {
                        IngressEvent::Scheduler(routed) => {
                            let recorder = state.recorder.as_mut().context(
                                "P1: measurement object before the PhaseControl t0 was known",
                            )?;
                            let rx = Exp2Rx {
                                header: routed.object.header,
                                route_generation: routed.route.generation,
                                t_recv_us: routed.object.t_recv,
                            };
                            let payload = state.l2_payloads.then(|| {
                                skew_moq::exp2_recorder::Exp2L2Payload {
                                    bytes: routed.object.bytes.clone(),
                                    wire_track: Some(routed.route.name),
                                }
                            });
                            if let Admission::Admitted(m, index) =
                                recorder.admit_with_payload(rx, payload)?
                            {
                                let requests =
                                    recorder.feed_arrival(m, index, routed.object.t_recv)?;
                                state.requests.extend(requests);
                            }
                        }
                        IngressEvent::Drop { routed, reason } => {
                            let header = routed.object.header;
                            logger
                                .lock()
                                .map_err(|_| anyhow::anyhow!("RX logger poisoned"))?
                                .try_log_drop_s3(
                                    routed.role,
                                    routed.route,
                                    header.tier,
                                    header.seq,
                                    header.pts_us,
                                    header.event_id,
                                    now.max(routed.object.t_recv),
                                    reason,
                                    None,
                                )?;
                            state.stats.dropped += 1;
                            // A copy on a non-applied or stale route: never an
                            // exp2 terminal (contract §2 route_copy_discard).
                            if let Some(recorder) = state.recorder.as_mut() {
                                recorder.discard_route_copy(
                                    Exp2Rx {
                                        header,
                                        route_generation: routed.route.generation,
                                        t_recv_us: routed.object.t_recv,
                                    },
                                    reason,
                                )?;
                            }
                        }
                        IngressEvent::Applied(applied) => {
                            {
                                let mut logger = logger
                                    .lock()
                                    .map_err(|_| anyhow::anyhow!("RX logger poisoned"))?;
                                logger.try_log_s3_first_effect(applied)?;
                                logger.try_log_s3_apply(applied)?;
                            }
                            if let Some(recorder) = state.recorder.as_mut() {
                                let mut row = serde_json::Map::new();
                                row.insert("phase".into(), serde_json::json!("applied"));
                                row.insert("from".into(), serde_json::json!(applied.from.as_str()));
                                row.insert("to".into(), serde_json::json!(applied.to.as_str()));
                                row.insert("cause".into(), serde_json::json!(applied.cause.as_str()));
                                row.insert("decision_at_us".into(), serde_json::json!(applied.decision_at_us));
                                row.insert("request_at_us".into(), serde_json::json!(applied.request_at_us));
                                row.insert("effect_at_us".into(), serde_json::json!(applied.effect_at_us));
                                row.insert("first_effect_pts_us".into(), serde_json::json!(applied.exact_pts_us));
                                row.insert("first_effect_event_id".into(), serde_json::json!(applied.exact_event_id));
                                row.insert("pc_route".into(), serde_json::json!(applied.active.pc.name));
                                row.insert("pc_route_generation".into(), serde_json::json!(applied.active.pc.generation));
                                row.insert("haptic_route".into(), serde_json::json!(applied.active.haptic.name));
                                row.insert("haptic_route_generation".into(), serde_json::json!(applied.active.haptic.generation));
                                recorder.log_tier_switch(row)?;
                            }
                            for (role, route) in [
                                (TrackRole::Pc, applied.cancel_pc),
                                (TrackRole::Haptic, applied.cancel_haptic),
                            ] {
                                let Some(route) = route else { continue };
                                state.current_finished[match role {
                                    TrackRole::Pc => 0,
                                    TrackRole::Haptic => 1,
                                }] = false;
                                logger
                                    .lock()
                                    .map_err(|_| anyhow::anyhow!("RX logger poisoned"))?
                                    .try_log_s3_cancel(role, route, now)?;
                                match retire_cancelled_s3_route(
                                    &mut state.live,
                                    &mut state.retiring,
                                    role,
                                    route,
                                    now,
                                ) {
                                    Ok(()) => {}
                                    Err(RetireError::Missing) => bail!(
                                        "missing old P1 subscription {} generation {}",
                                        route.name,
                                        route.generation
                                    ),
                                    Err(RetireError::Duplicate(old)) => {
                                        let drain = old.release_handle();
                                        drain.abort();
                                        state.retired_drains.push(drain);
                                        bail!(
                                            "duplicate retiring P1 route {} generation {}",
                                            route.name,
                                            route.generation
                                        );
                                    }
                                }
                            }
                        }
                    }
                    Ok(())
                })();
                if let Err(error) = result {
                    keep_first_cause(&mut state.outcome_error, error);
                    return;
                }
            }
        }
        S3WireEvent::Ended {
            role,
            route,
            end,
            detail,
            close_code,
            source,
        } => {
            let _ = handle_s3_route_ended(
                role,
                route,
                end,
                detail,
                close_code,
                source,
                now,
                state.window_end_us,
                &mut state.ingress,
                &mut state.live,
                &mut state.retiring,
                &mut state.retired_drains,
                &mut state.current_finished,
                &mut state.normal_end,
                logger,
                &mut state.stats,
                &mut state.refused_after_run_end,
                &mut state.faults,
                &mut state.outcome_error,
            );
        }
    }
}

/// Exp2 P1 receiver: S3 make-before-break subscription switching driven by
/// the exp2 P1 FSM (`Exp2P1`, owned by the recorder).  Reuses the stage-9
/// switch ingress/gate, subscription helpers, retirement queue and the
/// shared route-terminal handler; the playout is the WP1 core.
///
/// The switch handshake never blocks this loop (contract v4 follow-up J):
/// the gate request is synchronous, the target SUBSCRIBEs are a future polled
/// by the select (arrivals, core ticks and row writes continue), and the
/// SUBSCRIBE_OK records are applied when it completes; target-route events
/// are parked until then. Fail closed: an effect timeout, any switch failure,
/// or a switch still unresolved at `H + G_report` (in flight, parked events,
/// or gate pending — Codex 85) ends the run without a sentinel.
#[allow(clippy::too_many_arguments)]
async fn run_exp2_p1_control<S, T>(
    args: &Args,
    runtime: P1RuntimeConfig,
    cli: Arc<Exp2Cli>,
    logger: Arc<Mutex<JsonlLogger>>,
    namespace: TrackNamespace,
    subscriber: S,
    session_run: tokio::task::JoinHandle<T>,
    phase_task: tokio::task::JoinHandle<Result<skew_moq::phase::PhaseControl>>,
) -> Result<()>
where
    S: S3SubscribeSeam,
    T: std::fmt::Debug + S3SessionOutcome,
{
    // L2 output stage, exactly as S3 (`run_s3_control`): started after the
    // session setup, and with L2 the whole control task (and every drain it
    // spawns) runs inside the L2 fault stamp scope, so every first cause
    // stored through `keep_first_cause` is stamped where it is stored. The
    // submits come from the recorder's L2 link (one per exp2 release row).
    let l2_output = start_l2_output_at(args, &logger, "after_session_setup")?;
    match l2_output.as_ref().map(|output| output.fault_stamp()) {
        Some(stamp) => {
            S3_L2_FAULT
                .scope(
                    stamp,
                    run_exp2_p1_control_body(
                        args, runtime, cli, logger, namespace, subscriber, session_run,
                        phase_task, l2_output,
                    ),
                )
                .await
        }
        None => {
            run_exp2_p1_control_body(
                args, runtime, cli, logger, namespace, subscriber, session_run, phase_task,
                None,
            )
            .await
        }
    }
}

#[allow(clippy::too_many_arguments)]
async fn run_exp2_p1_control_body<S, T>(
    args: &Args,
    runtime: P1RuntimeConfig,
    cli: Arc<Exp2Cli>,
    logger: Arc<Mutex<JsonlLogger>>,
    namespace: TrackNamespace,
    mut subscriber: S,
    mut session_run: tokio::task::JoinHandle<T>,
    mut phase_task: tokio::task::JoinHandle<Result<skew_moq::phase::PhaseControl>>,
    // An early `?` return below leaves the L2 file without its sentinel
    // (fail closed).
    mut l2_output: Option<skew_moq::l2_output::L2Output>,
) -> Result<()>
where
    S: S3SubscribeSeam,
    T: std::fmt::Debug + S3SessionOutcome,
{
    let gate = S3SwitchGate::new(runtime.switch)
        .map_err(|error| anyhow::anyhow!("create P1 switch gate: {error:?}"))?;
    let ingress = S3ReceiverIngress::new(gate, P1_BARRIER_MAX_OBJECTS_PER_ROLE)
        .map_err(anyhow::Error::msg)?;
    logger
        .lock()
        .map_err(|_| anyhow::anyhow!("RX logger poisoned"))?
        .try_log_info(&format!(
            "\"event\":\"p1_runtime\",\"effect_timeout_us\":{},\"initial_retry_limit\":{},\"switch_retry_limit\":{},\"barrier_max_objects_per_role\":{},\"retirement_budget_ms\":{}",
            runtime.switch.effect_timeout_us,
            runtime.initial_retry_limit,
            runtime.switch_retry_limit,
            P1_BARRIER_MAX_OBJECTS_PER_ROLE,
            cli.t_pc_ms.expect("P1 has T_pc"),
        ))?;
    let (event_tx, mut event_rx) =
        mpsc::channel::<S3WireEvent>(P1_BARRIER_MAX_OBJECTS_PER_ROLE * 4);
    let bad_headers = Arc::new(AtomicU64::new(0));
    let ingress_drops = Arc::new(AtomicU64::new(0));
    let log_failed = Arc::new(AtomicU64::new(0));
    // Old routes stay subscribed for one T_pc after apply, as S3 defers by its
    // PC delivery timeout (the in-flight objects resolve normally).
    let retiring = S3RetirementQueue::new(ms_to_us(
        cli.t_pc_ms.expect("P1 has T_pc"),
        "pc-delivery-timeout-ms",
    )?)
        .map_err(anyhow::Error::msg)?;
    let mut state = P1Loop {
        ingress,
        live: HashMap::new(),
        retiring,
        retired_drains: Vec::new(),
        current_finished: [false, false],
        normal_end: false,
        stats: PlayoutStats::default(),
        refused_after_run_end: 0,
        suppressed_after_end: 0,
        faults: S3SwitchTargetFaults::default(),
        outcome_error: None,
        recorder: None,
        window_end_us: None,
        recv: [0, 0],
        requests: Vec::new(),
        l2_payloads: l2_output.is_some(),
    };
    let initial = state.ingress.gate().active_routes();
    for (role, route) in [
        (TrackRole::Pc, initial.pc),
        (TrackRole::Haptic, initial.haptic),
    ] {
        let (subscription, t_ok, retries) = open_s3_subscription(
            &mut subscriber,
            &namespace,
            role,
            route,
            true,
            runtime.initial_retry_limit,
            args,
            logger.clone(),
            event_tx.clone(),
            bad_headers.clone(),
            ingress_drops.clone(),
            log_failed.clone(),
        )
        .await?;
        state.live.insert((role, route.generation), subscription);
        logger
            .lock()
            .map_err(|_| anyhow::anyhow!("RX logger poisoned"))?
            .try_log_info(&format!(
                "\"event\":\"s3_initial_subscribe\",\"track\":\"{}\",\"route_generation\":0,\"t_subscribe_ok\":{},\"retries\":{}",
                role.as_str(),
                t_ok,
                retries
            ))?;
    }
    println!("[rx] P1 subscribed Normal pc+haptic on {}", args.run_id);
    let readiness_components: &[&str] = match args.topology {
        Topology::Relay => &[
            "sender_relay_session",
            "relay_receiver_session",
            "pc_subscription",
            "haptic_subscription",
        ],
        Topology::Direct => &[
            "sender_receiver_session",
            "pc_subscription",
            "haptic_subscription",
        ],
    };
    logger
        .lock()
        .map_err(|_| anyhow::anyhow!("RX logger poisoned"))?
        .log_readiness(now_us(), readiness_components)
        .context("failed to record P1 readiness components")?;

    let max_end_us = now_us()
        .checked_add(Duration::from_secs_f64(args.max_duration).as_micros() as u64)
        .context("P1 receiver max-duration overflow")?;
    let mut session_consumed = false;
    let mut phase_pending = true;
    // Desired tier state = the FSM state; the gate's applied state follows
    // it one legal hop at a time (a request that cannot be issued now — a
    // switch pending — is reconciled later, never silently lost).
    let mut desired = S3State::Normal;
    let mut desired_at_us = 0u64;
    let mut ended = false;
    // Hidden mechanism test (`--exp2-test-force-hc-at-ms`): desired-state
    // overrides at t0 + x (Haptic-Critical) and t0 + x + 6 s (Normal).
    let mut forced: [Option<(u64, S3State)>; 2] = [None, None];
    // At most one make-before-break switch at a time, and the next one only
    // after the replaced routes were released and the registered FSM cooldown
    // (2 s) has passed since the previous request: the sender's producer
    // registry admits a bounded number of concurrent producers (stage-9 S3
    // obtained the same spacing from its own 2 s cooldown). FSM-driven
    // requests are already >= cooldown apart, so only a deferred multi-hop
    // reconciliation is delayed by this rule.
    let switch_spacing_us = skew_moq::exp2_fsm::Exp2FsmParams::registered(cli.delta_max_us).cooldown_us;
    let mut last_switch_request_us: Option<u64> = None;
    // Contract v4 / WP3 follow-up J: the switch handshake never blocks the
    // release/recording path. Step 1 (gate request) is synchronous; step 2
    // (target SUBSCRIBEs, bounded by the effect timeout) is a future polled
    // by the select below while arrivals, core ticks and rows continue;
    // step 3 (SUBSCRIBE_OK records) runs when it completes. Target-route
    // events that arrive before step 3 are parked and replayed afterwards,
    // so the gate sees them in the same order relative to its SUBSCRIBE_OK
    // records as in the blocking stage-9 path.
    let mut opening: Option<P1Opening<'_, S::Handle>> = None;
    let mut opening_request: Option<SwitchRequest> = None;
    let mut parked: Vec<S3WireEvent> = Vec::new();

    loop {
        if state.outcome_error.is_some() || ended {
            break;
        }
        let now = now_us();
        let switch_deadline = state.ingress.gate().pending_request().map(|request| {
            request
                .request_at_us
                .saturating_add(runtime.switch.effect_timeout_us)
                .saturating_add(1)
        });
        let wakeup = min_wakeup([
            state.recorder.as_ref().and_then(|r| r.next_wakeup_us()),
            switch_deadline,
            state.retiring.next_deadline_us(),
            forced.iter().flatten().map(|(at, _)| *at).min(),
            last_switch_request_us.map(|t| t + switch_spacing_us),
            Some(max_end_us),
        ])
        .unwrap_or(max_end_us);
        let wait = Duration::from_micros(wakeup.saturating_sub(now));
        let mut events = Vec::new();
        let mut opened_result = None;
        tokio::select! {
            event = event_rx.recv() => {
                if let Some(event) = event {
                    events.push(event);
                }
            }
            result = &mut session_run, if !session_consumed => {
                session_consumed = true;
                // After both current routes FIN'd the peer may close the
                // session while the exp2 ledger still waits for H + G_report.
                if !state.normal_end {
                    keep_first_cause(
                        &mut state.outcome_error,
                        anyhow::anyhow!("P1 session ended early: {result:?}"),
                    );
                }
            }
            phase = &mut phase_task, if phase_pending => {
                phase_pending = false;
                let opened = phase
                    .map_err(|e| anyhow::anyhow!("PhaseControl task failed: {e}"))
                    .and_then(|p| p)
                    .and_then(|phase| {
                        let mut recorder = exp2_open_recorder(&cli, phase.t0_us)?;
                        if let Some(output) = l2_output.as_ref() {
                            if let Some(ms) = args.l2_report_window_ms {
                                exp2_l2_window_matches(
                                    ms_to_us(ms, "l2-report-window-ms")?,
                                    recorder.horizon_us(),
                                    recorder.end_at_us(),
                                )?;
                            }
                            recorder
                                .attach_l2(output.submitter())
                                .context("attach the exp2 L2 link")?;
                        }
                        Ok((phase.t0_us, recorder))
                    });
                match opened {
                    Ok((t0_us, recorder)) => {
                        state.window_end_us =
                            Some(t0_us + skew_moq::exp2_recorder::RUN_DURATION_US);
                        if let Some(at_ms) = args.exp2_test_force_hc_at_ms {
                            let at = t0_us + at_ms * 1_000;
                            forced = [
                                Some((at, S3State::HapticCritical)),
                                Some((at + 6_000_000, S3State::Normal)),
                            ];
                        }
                        println!(
                            "[rx] exp2 recorder: method=P1 t0={t0_us} H={} end={}",
                            recorder.horizon_us(),
                            recorder.end_at_us()
                        );
                        state.recorder = Some(recorder);
                    }
                    Err(error) => keep_first_cause(&mut state.outcome_error, error),
                }
            }
            opened = poll_p1_opening(&mut opening), if opening.is_some() => {
                opening = None;
                opened_result = Some(opened);
            }
            _ = tokio::time::sleep(wait) => {}
        }
        // Process everything already queued so arrivals precede the tick.
        while let Ok(event) = event_rx.try_recv() {
            events.push(event);
            if events.len() >= P1_BARRIER_MAX_OBJECTS_PER_ROLE {
                break;
            }
        }
        let now = now_us();
        if now >= max_end_us {
            keep_first_cause(
                &mut state.outcome_error,
                anyhow::anyhow!("P1 receiver max-duration reached before H + G_report"),
            );
            break;
        }
        for (role, route, subscription) in state.retiring.take_due(now) {
            if let Err(error) = release_retired_s3_subscription(
                role,
                route,
                subscription,
                RetirementCause::Deadline,
                now,
                &logger,
                &mut state.retired_drains,
            ) {
                keep_first_cause(&mut state.outcome_error, error);
            }
        }
        for event in events {
            if opening_request.is_some_and(|request| p1_event_on_target(&event, request)) {
                if parked.len() >= 2 * P1_BARRIER_MAX_OBJECTS_PER_ROLE {
                    keep_first_cause(
                        &mut state.outcome_error,
                        anyhow::anyhow!("P1 parked target-route events exceed the barrier bound"),
                    );
                    break;
                }
                parked.push(event);
            } else {
                handle_p1_wire_event(event, now, &mut state, &logger);
            }
        }
        if state.outcome_error.is_some() {
            p1_mark_switch_failure(&mut state, "p1_run_error");
            continue;
        }
        // Step 3 of a switch whose target SUBSCRIBEs settled this iteration.
        if let Some((opened, timed_out)) = opened_result {
            let request = opening_request.take().expect("an opening has its request");
            let subscribed: Vec<(TrackRole, u64)> = opened
                .iter()
                .filter_map(|(role, _, result)| result.as_ref().ok().map(|(_, t_ok, _)| (*role, *t_ok)))
                .collect();
            let outcome = finish_s3_switch(
                request,
                opened,
                timed_out,
                &mut state.ingress,
                &mut state.live,
                logger.clone(),
                state.window_end_us,
                &mut state.stats,
                &mut state.faults,
            )
            .await;
            match outcome {
                Ok(outcome) => {
                    count_switch_outcome(
                        outcome,
                        &mut state.suppressed_after_end,
                        &mut state.refused_after_run_end,
                    );
                    if let Some(recorder) = state.recorder.as_mut() {
                        let mut row = p1_switch_row(
                            match outcome {
                                SwitchOutcome::Requested => "subscribed",
                                SwitchOutcome::RefusedAfterRunEnd => "refused_after_run_end",
                                SwitchOutcome::SuppressedAfterEnd => "suppressed_after_window_end",
                                SwitchOutcome::NoTransition => "no_transition",
                            },
                            &request,
                        );
                        for (role, t_ok) in &subscribed {
                            row.insert(
                                format!("t_subscribe_ok_{}_us", role.as_str()),
                                serde_json::json!(t_ok),
                            );
                        }
                        if let Err(error) = recorder.log_tier_switch(row) {
                            keep_first_cause(&mut state.outcome_error, error);
                        }
                    }
                    if outcome == SwitchOutcome::RefusedAfterRunEnd {
                        recompute_s3_normal_end(
                            &state.ingress,
                            &state.current_finished,
                            &mut state.normal_end,
                        );
                        // The targets were torn down: their parked objects are
                        // switch-barrier discards, their parked ends are routed
                        // through the shared terminal rules.
                        for event in parked.drain(..) {
                            p1_discard_parked(event, now_us(), &mut state, &logger);
                        }
                    } else {
                        for event in parked.drain(..) {
                            handle_p1_wire_event(event, now_us(), &mut state, &logger);
                        }
                    }
                }
                Err(error) => keep_first_cause(&mut state.outcome_error, error),
            }
            if state.outcome_error.is_some() {
                p1_mark_switch_failure(&mut state, "p1_switch_failed");
                continue;
            }
        }
        // The gate tick (effect timeout + monotonic time) runs only while no
        // target SUBSCRIBE is in flight. During an opening the open future
        // itself enforces the effect deadline (`sleep(effect_remaining)` ->
        // `check_timeout(now_us())` in `finish_s3_switch`, which poisons the
        // gate), and a tick here would move the gate clock past a SUBSCRIBE_OK
        // already observed in an earlier iteration, so step 3 would refuse
        // that recorded `t_ok` as NonMonotonicTime (diag 2026-10-26). After
        // step 3 the tick resumes and guards the SUBSCRIBE_OK -> exact-pair
        // window as before. Recorded instants are unchanged.
        //
        // The tick reads the clock NOW, not the iteration's `now`: earlier in
        // this iteration the parked-event replay (and step 3's refusal /
        // timeout branches) call the gate with fresh `now_us()` instants
        // (`abandon_pending` of a run-ended refusal, an exact-pair apply), so
        // the iteration's `now` can be behind the gate clock (Codex 165a).
        let gate_tick = if opening.is_none() { state.ingress.check_timeout(now_us()) } else { Ok(()) };
        if let Err(error) = gate_tick {
            // Fail closed: an effect timeout poisons the gate and ends the
            // run before H + G_report, so the exp2 JSONL gets no sentinel
            // (analyzer: instrumentation_ended_early -> run INVALID), the
            // receiver exits non-zero and an integrity_warning names it.
            keep_first_cause(
                &mut state.outcome_error,
                anyhow::anyhow!("P1 switch effect timeout: {error:?}"),
            );
            p1_mark_switch_failure(&mut state, "p1_switch_effect_timeout");
            continue;
        }
        if let Some(recorder) = state.recorder.as_mut() {
            let step: Result<()> = (|| {
                let requests = recorder.advance(now_us())?;
                state.requests.extend(requests);
                exp2_flush_side_rows(recorder, &logger)?;
                Ok(())
            })();
            if let Err(error) = step {
                keep_first_cause(&mut state.outcome_error, error);
                continue;
            }
            // exp2 + L2 (Codex 155 P1-1), exactly as the static path: after
            // the seal no release (and so no L2 submit) can follow: detach the
            // link and start the L2 close with the absolute deadline T_cut.
            if recorder.is_sealed() && recorder.l2_stats().is_some() {
                let t_cut_us = recorder.end_at_us();
                let stats = recorder.detach_l2();
                let cut = Exp2L2Cut { t_cut_us, detached_at_us: now_us() };
                if let Err(error) = log_exp2_l2_link(&logger, stats.as_ref(), Some(cut)) {
                    keep_first_cause(&mut state.outcome_error, error);
                }
                exp2_l2_start_close(l2_output.as_mut(), cut, &logger);
            }
        }
        // FSM requests: every decision is logged; the latest one is the
        // desired state.
        for request in std::mem::take(&mut state.requests) {
            desired = request.to;
            desired_at_us = request.at_us;
            if let Some(recorder) = state.recorder.as_mut() {
                if let Err(error) = recorder.log_tier_request(&request, "fsm_decision", None) {
                    keep_first_cause(&mut state.outcome_error, error);
                }
            }
        }
        if state.outcome_error.is_some() {
            continue;
        }
        for slot in forced.iter_mut() {
            let Some((at, to)) = *slot else { continue };
            if now_us() < at {
                continue;
            }
            *slot = None;
            let request = skew_moq::exp2_fsm::TierRequest {
                at_us: now_us(),
                event: 0,
                from: desired,
                to,
                cause: if to == S3State::Normal {
                    skew_moq::exp2_fsm::Exp2FsmCause::StableNormal
                } else {
                    skew_moq::exp2_fsm::Exp2FsmCause::SaturatedPairMiss
                },
                pc_tier: to.pc_tier(),
                haptic_mode: to.haptic_mode(),
                window_misses: 0,
            };
            desired = to;
            desired_at_us = request.at_us;
            if let Some(recorder) = state.recorder.as_mut() {
                if let Err(error) = recorder.log_tier_request(&request, "test_forced", Some("exp2_test_force_hc_at_ms")) {
                    keep_first_cause(&mut state.outcome_error, error);
                }
            }
        }
        // Reconcile: one legal hop toward the desired state when no switch is
        // pending.
        let applied = state.ingress.gate().applied_state();
        let spacing_ok = last_switch_request_us.is_none_or(|t| now_us() >= t + switch_spacing_us);
        if state.ingress.gate().pending_request().is_none()
            && opening.is_none()
            && !state.ingress.gate().is_failed()
            && state.retiring.is_empty()
            && spacing_ok
        {
            if let Some(to) = p1_next_hop(applied, desired) {
                let now = now_us();
                last_switch_request_us = Some(now);
                let transition = skew_moq::s3_controller::S3Transition {
                    at_us: desired_at_us.min(now),
                    from: applied,
                    to,
                    cause: p1_transition_cause(to),
                };
                let snapshot = p1_snapshot(
                    to,
                    state.recorder.as_ref().and_then(|r| r.p1_fsm_snapshot()),
                );
                let begun = begin_s3_switch(
                    S3Update {
                        transition: Some(transition),
                        snapshot,
                    },
                    &mut state.ingress,
                    &logger,
                    state.window_end_us,
                );
                match begun {
                    Ok(SwitchBegin::Requested(request)) => {
                        if let Some(recorder) = state.recorder.as_mut() {
                            let mut row = p1_switch_row("requested", &request);
                            row.insert("decision_at_us".into(), serde_json::json!(transition.at_us));
                            if let Err(error) = recorder.log_tier_switch(row) {
                                keep_first_cause(&mut state.outcome_error, error);
                            }
                        }
                        let switch_subscriber = subscriber.clone();
                        let effect_timeout_us = runtime.switch.effect_timeout_us;
                        let retry_limit = runtime.switch_retry_limit;
                        let (log, events_tx) = (logger.clone(), event_tx.clone());
                        let (bad, drops, failed) =
                            (bad_headers.clone(), ingress_drops.clone(), log_failed.clone());
                        let namespace_ref = &namespace;
                        opening = Some(Box::pin(async move {
                            let mut switch_subscriber = switch_subscriber;
                            open_s3_switch_targets(
                                request,
                                effect_timeout_us,
                                &mut switch_subscriber,
                                namespace_ref,
                                retry_limit,
                                args,
                                log,
                                events_tx,
                                bad,
                                drops,
                                failed,
                            )
                            .await
                        }));
                        opening_request = Some(request);
                    }
                    Ok(SwitchBegin::SuppressedAfterEnd) => {
                        state.suppressed_after_end += 1;
                        // After the window end the routes stay as they are.
                        desired = applied;
                        if let Some(recorder) = state.recorder.as_mut() {
                            let mut row = serde_json::Map::new();
                            row.insert("phase".into(), serde_json::json!("suppressed_after_window_end"));
                            row.insert("from".into(), serde_json::json!(applied.as_str()));
                            row.insert("to".into(), serde_json::json!(to.as_str()));
                            row.insert("decision_at_us".into(), serde_json::json!(transition.at_us));
                            if let Err(error) = recorder.log_tier_switch(row) {
                                keep_first_cause(&mut state.outcome_error, error);
                            }
                        }
                    }
                    Ok(SwitchBegin::NoTransition) => {}
                    Err(error) => keep_first_cause(&mut state.outcome_error, error),
                }
            }
        }
        if let Some(recorder) = state.recorder.as_mut() {
            let now = now_us();
            if recorder.is_sealed() && now >= recorder.end_at_us() {
                // Codex 85: the ledger may only be closed when no switch is
                // unresolved; otherwise the run is instrumentation-invalid
                // (no sentinel), never silently closed.
                let unresolved = p1_unresolved_switch(
                    opening.is_some(),
                    opening_request.is_some(),
                    state.ingress.gate().pending_request().is_some(),
                    parked.len(),
                );
                if let Some(reason) = unresolved {
                    keep_first_cause(
                        &mut state.outcome_error,
                        anyhow::anyhow!("P1 switch unresolved at H + G_report: {reason}"),
                    );
                    p1_mark_switch_failure(&mut state, "p1_switch_unresolved_at_end");
                    continue;
                }
                if let Err(error) = exp2_import_sender_wire(&cli, recorder) {
                    keep_first_cause(&mut state.outcome_error, error);
                    continue;
                }
                match recorder.finish(now, skew_moq::exp2_recorder::current_rss_bytes()) {
                    Ok(true) => ended = true,
                    Ok(false) => keep_first_cause(
                        &mut state.outcome_error,
                        anyhow::anyhow!("exp2 sentinel not written (an exp2 write failed earlier)"),
                    ),
                    Err(error) => keep_first_cause(&mut state.outcome_error, error),
                }
            }
        }
    }

    // A switch whose target SUBSCRIBEs were still in flight when the loop
    // stopped: this only happens on an error exit (an unresolved switch at
    // H + G_report is itself a fail-closed error, Codex 85). Let step 2
    // settle (bounded by the effect deadline) and release whatever opened, so
    // no drain task outlives the run.
    if let Some(mut pending_open) = opening.take() {
        let (opened, _timed_out) = pending_open.as_mut().await;
        drop(pending_open);
        for (_, _, result) in opened {
            if let Ok((subscription, _, _)) = result {
                let join = discard_s3_subscription(subscription).await;
                let mut unjoined = 0;
                note_s3_drain_join(join, &logger, &mut unjoined, &mut state.outcome_error);
            }
        }
        let _ = state.ingress.abandon_pending(now_us());
        logger
            .lock()
            .map_err(|_| anyhow::anyhow!("RX logger poisoned"))?
            .try_log_info("\"event\":\"p1_switch_open_at_exit\",\"action\":\"targets_released\"")?;
    }
    for event in parked.drain(..) {
        p1_discard_parked(event, now_us(), &mut state, &logger);
    }
    // ---- shutdown: no exp2 row can follow the sentinel (the recorder
    // refuses), so the legacy stage-9 teardown order is kept as is.
    if !phase_pending {
        // joined
    } else {
        phase_task.abort();
        let _ = phase_task.await;
    }
    while let Ok(event) = event_rx.try_recv() {
        handle_p1_wire_event(event, now_us(), &mut state, &logger);
    }
    let barrier = state.ingress.finish_pending();
    if let Err(error) = (|| -> Result<()> {
        let mut legacy = logger.lock().map_err(|_| anyhow::anyhow!("RX logger poisoned"))?;
        log_s3_barrier_drops(&mut legacy, barrier, &mut state.stats)
    })() {
        keep_first_cause(&mut state.outcome_error, error);
    }
    let mut drains_unjoined: u64 = 0;
    for (_role, _route, subscription) in state.retiring.drain_all() {
        let join = discard_s3_subscription(subscription).await;
        note_s3_drain_join(join, &logger, &mut drains_unjoined, &mut state.outcome_error);
    }
    for (_, subscription) in state.live.drain() {
        let join = discard_s3_subscription(subscription).await;
        note_s3_drain_join(join, &logger, &mut drains_unjoined, &mut state.outcome_error);
    }
    for drain in state.retired_drains.drain(..) {
        if !drain.is_finished() {
            drain.abort();
        }
        let join = join_s3_drain(drain).await;
        note_s3_drain_join(join, &logger, &mut drains_unjoined, &mut state.outcome_error);
    }
    if !session_consumed {
        join_s3_session_at_shutdown(&mut session_run, &logger, &mut state.outcome_error).await;
    }
    drop(event_tx);
    while let Ok(event) = event_rx.try_recv() {
        handle_p1_wire_event(event, now_us(), &mut state, &logger);
    }
    if let Some(cause) = state.faults.take_cause() {
        keep_first_cause(&mut state.outcome_error, cause);
    }
    let n_bad = bad_headers.load(Ordering::Relaxed);
    let n_ingress_drop = ingress_drops.load(Ordering::Relaxed);
    let n_log_failed = log_failed.load(Ordering::Relaxed);
    let sentinel = state.recorder.as_ref().is_some_and(|r| r.is_ended());
    let failed = state.outcome_error.is_some()
        || n_bad > 0
        || n_ingress_drop > 0
        || n_log_failed > 0
        || drains_unjoined > 0
        || !sentinel;
    // L2: a final-integrity failure without an earlier recorded cause is
    // first recorded here (a stored cause was stamped by `keep_first_cause`).
    // Then detach the recorder's L2 link (its submitter clone) and close the
    // L2 stage before the shutdown rows, so no `?` below can skip it.
    if let Some(output) = l2_output.as_ref() {
        if failed {
            note_l2_fault(Some(output), || {
                format!(
                    "P1 final integrity failure: bad_headers={n_bad} ingress_drops={n_ingress_drop} log_failed={n_log_failed} drains_unjoined={drains_unjoined} exp2_sentinel={sentinel}"
                )
            });
        }
        // A sealed run must have started its close at T_cut (Codex 156a P2).
        exp2_l2_require_close_at_cut(state.recorder.as_ref().is_some_and(|r| r.is_sealed()), Some(output));
        // Normally detached at the seal; this catches a run that never
        // sealed (its L2 close falls back to `finish`'s 1-D relative rule;
        // such a run has failed already).
        let detached = state.recorder.as_mut().and_then(|r| r.detach_l2());
        if detached.is_some() {
            log_exp2_l2_link(&logger, detached.as_ref(), None)?;
        }
    }
    if let Some(output) = l2_output.take() {
        match finish_l2_output(output).await {
            Ok(summary) => log_exp2_l2_finish(&logger, &summary),
            Err(e) => eprintln!("[rx] P1 L2 output stage failed to close: {e:#}"),
        }
    }
    {
        let mut legacy = logger.lock().map_err(|_| anyhow::anyhow!("RX logger poisoned"))?;
        legacy.try_log_info(&format!(
            "\"event\":\"shutdown\",\"ending\":\"{}\",\"exit_code\":{},\"bad_headers\":{n_bad},\"recv_pc\":{},\"recv_haptic\":{},\"ingress_drops\":{n_ingress_drop},\"log_failed\":{n_log_failed},\"drains_unjoined\":{drains_unjoined},\"exp2_sentinel\":{sentinel},\"switch_suppressed_after_end\":{},\"switch_refused_after_run_end\":{},\"detail\":\"{}\"",
            if failed { "error" } else { "normal" },
            if failed { 1 } else { 0 },
            state.recv[0],
            state.recv[1],
            state.suppressed_after_end,
            state.refused_after_run_end,
            json_escape(
                &state
                    .outcome_error
                    .as_ref()
                    .map(|error| format!("{error:#}"))
                    .unwrap_or_else(|| "rule=exp2_h_plus_g_report".to_string())
            ),
        ))?;
        legacy.try_flush()?;
    }
    if let Some(error) = state.outcome_error {
        return Err(error);
    }
    if failed {
        bail!(
            "P1 final integrity failure: bad_headers={n_bad} ingress_drops={n_ingress_drop} log_failed={n_log_failed} drains_unjoined={drains_unjoined} exp2_sentinel={sentinel}"
        );
    }
    println!(
        "[rx] done (normal P1): pc={} haptic={} -> {}",
        state.recv[0],
        state.recv[1],
        args.out.display()
    );
    Ok(())
}

async fn run_s3_receiver(
    args: &Args,
    playout: PlayoutConfig,
    runtime: S3RuntimeConfig,
    logger: Arc<Mutex<JsonlLogger>>,
) -> Result<()> {
    let (session, mut subscriber) = {
        let (webtransport, transport) = establish(&args).await.context("establish S3 session")?;
        session_handshake(&args, webtransport, transport)
            .await
            .context("S3 SETUP")?
    };
    let session_run = tokio::spawn(session.run());
    let namespace = TrackNamespace::from_utf8_path(&args.run_id);

    // 직결 토폴로지에서는 이 수신자가 송신자의 피어다 — subscribe 하기 전에
    // 송신자의 PUBLISH_NAMESPACE 에 먼저 응답해야 한다.
    // 핸들은 런이 끝날 때까지 살려 둔다(drop = PUBLISH_NAMESPACE_CANCEL).
    let _announce_guard: Option<PublishedNamespace> = if args.listen.is_some() {
        Some(
            ack_published_namespace(&mut subscriber, &namespace, args.subscribe_timeout)
                .await
                .context("직결 토폴로지 announce 응답")?,
        )
    } else {
        None
    };

    run_s3_control(
        args,
        playout,
        runtime,
        logger,
        namespace,
        SubscriberSeam(subscriber),
        session_run,
    )
    .await
}

/// The S3 receiver control loop, parametric only in the subscribe seam and in
/// the session task's output type. Production instantiates it with
/// `SubscriberSeam` and `session.run()`.
async fn run_s3_control<S, T>(
    args: &Args,
    playout: PlayoutConfig,
    runtime: S3RuntimeConfig,
    logger: Arc<Mutex<JsonlLogger>>,
    namespace: TrackNamespace,
    subscriber: S,
    session_run: tokio::task::JoinHandle<T>,
) -> Result<()>
where
    S: S3SubscribeSeam,
    T: std::fmt::Debug + S3SessionOutcome,
{
    // L2 output stage (1-D M1); `None` with `--l2-sink none`. With L2 the
    // whole control task (and every drain it spawns) runs inside the L2 fault
    // stamp scope, so a fatal cause is stamped where it is stored. Without L2
    // there is no scope and no stamp.
    let l2_output = start_l2_output_at(args, &logger, "after_session_setup")?;
    match l2_output.as_ref().map(|output| output.fault_stamp()) {
        Some(stamp) => {
            S3_L2_FAULT
                .scope(
                    stamp,
                    run_s3_control_body(
                        args, playout, runtime, logger, namespace, subscriber, session_run,
                        l2_output,
                    ),
                )
                .await
        }
        None => {
            run_s3_control_body(
                args, playout, runtime, logger, namespace, subscriber, session_run, None,
            )
            .await
        }
    }
}

#[allow(clippy::too_many_arguments)]
async fn run_s3_control_body<S, T>(
    args: &Args,
    playout: PlayoutConfig,
    runtime: S3RuntimeConfig,
    logger: Arc<Mutex<JsonlLogger>>,
    namespace: TrackNamespace,
    mut subscriber: S,
    mut session_run: tokio::task::JoinHandle<T>,
    // An early `?` return below leaves the L2 file without its sentinel
    // (fail closed).
    mut l2_output: Option<skew_moq::l2_output::L2Output>,
) -> Result<()>
where
    S: S3SubscribeSeam,
    // `Debug` is what the loop's early-end arm reports verbatim;
    // `S3SessionOutcome` is what the SHUTDOWN join classifies (18th rework,
    // P1). Both are needed because the same handle can be consumed at either
    // site.
    T: std::fmt::Debug + S3SessionOutcome,
{
    let l2_submitter = l2_output.as_ref().map(|output| output.submitter());
    let mut controller = S3Controller::new(runtime.controller).map_err(anyhow::Error::msg)?;
    let gate = S3SwitchGate::new(runtime.switch)
        .map_err(|error| anyhow::anyhow!("create S3 switch gate: {error:?}"))?;
    logger
        .lock()
        .map_err(|_| anyhow::anyhow!("RX logger poisoned"))?
        .try_log_s3_config(&controller, &gate)?;
    logger
        .lock()
        .map_err(|_| anyhow::anyhow!("RX logger poisoned"))?
        .try_log_info(&format!(
            "\"event\":\"s3_runtime\",\"initial_retry_limit\":{},\"switch_retry_limit\":{},\"barrier_max_objects_per_role\":{},\"deadline_max_anchors\":{},\"test_mode\":{},\"test_force_misses_after_us\":{}",
            runtime.initial_retry_limit,
            runtime.switch_retry_limit,
            playout.max_objects_per_track,
            runtime.deadline_max_anchors,
            runtime.test_force_misses_after_us.is_some(),
            runtime
                .test_force_misses_after_us
                .map(|value| value.to_string())
                .unwrap_or_else(|| "null".to_string()),
        ))?;
    let mut ingress =
        S3ReceiverIngress::new(gate, playout.max_objects_per_track).map_err(anyhow::Error::msg)?;
    let mut tracker =
        S3DeadlineTracker::new(runtime.deadline_max_anchors).map_err(anyhow::Error::msg)?;
    let mut scheduler = PlayoutScheduler::new(playout).map_err(anyhow::Error::msg)?;
    let mut stats = PlayoutStats::default();
    let mut object_routes: HashMap<S3ObjectKey, (TrackRole, Route)> = HashMap::new();

    let event_capacity = playout
        .max_objects_per_track
        .checked_mul(4)
        .context("S3 ingress capacity overflow")?;
    let (event_tx, mut event_rx) = mpsc::channel::<S3WireEvent>(event_capacity);
    let bad_headers = Arc::new(AtomicU64::new(0));
    let ingress_drops = Arc::new(AtomicU64::new(0));
    let log_failed = Arc::new(AtomicU64::new(0));
    let recv_pc = Arc::new(AtomicU64::new(0));
    let recv_haptic = Arc::new(AtomicU64::new(0));

    let mut bridge_child = None;
    let bridge_tx: Option<mpsc::Sender<Bytes>> = if args.render || args.audio {
        let mut command = Command::new(&args.python);
        command.arg("tools/stage_a_bridge.py");
        if args.render {
            command.arg("--render");
        }
        if args.audio {
            command.arg("--audio");
        }
        if args.draco {
            command.arg("--draco");
        }
        command
            .arg("--title")
            .arg(format!("skew live — {}", args.run_id))
            .stdin(Stdio::piped());
        let mut child = command.spawn().context("spawn S3 stage_a_bridge")?;
        let mut stdin = child.stdin.take().context("open S3 bridge stdin")?;
        let (tx, mut rx) = mpsc::channel::<Bytes>(64);
        tokio::spawn(async move {
            while let Some(bytes) = rx.recv().await {
                if stdin.write_all(&bytes).await.is_err() {
                    break;
                }
            }
            let _ = stdin.flush().await;
        });
        bridge_child = Some(child);
        Some(tx)
    } else {
        None
    };

    let mut live: HashMap<(TrackRole, u64), S3LiveSubscription<S::Handle>> = HashMap::new();
    let mut retired_drains = Vec::new();
    // Registered §v8 barrier semantics make the old generation stale at apply,
    // but the wire UNSUBSCRIBE is deferred by the frozen 67ms PC delivery
    // timeout so in-flight pre-/at-barrier objects resolve through the normal
    // delivery/timeout contract instead of being orphaned by a relay
    // hard-stop (v11 single-frame unaccounted defect).
    let mut retiring: S3RetirementQueue<S3LiveSubscription<S::Handle>> =
        S3RetirementQueue::new(ms_to_us(
        args.pc_delivery_timeout_ms
            .context("S3 route retirement requires --pc-delivery-timeout-ms")?,
        "pc-delivery-timeout-ms",
    )?)
    .map_err(anyhow::Error::msg)?;
    let initial = ingress.gate().active_routes();
    for (role, route) in [
        (TrackRole::Pc, initial.pc),
        (TrackRole::Haptic, initial.haptic),
    ] {
        let (subscription, t_ok, retries) = open_s3_subscription(
            &mut subscriber,
            &namespace,
            role,
            route,
            true,
            runtime.initial_retry_limit,
            args,
            logger.clone(),
            event_tx.clone(),
            bad_headers.clone(),
            ingress_drops.clone(),
            log_failed.clone(),
        )
        .await?;
        live.insert((role, route.generation), subscription);
        logger
            .lock()
            .map_err(|_| anyhow::anyhow!("RX logger poisoned"))?
            .try_log_info(&format!(
                "\"event\":\"s3_initial_subscribe\",\"track\":\"{}\",\"route_generation\":0,\"t_subscribe_ok\":{},\"retries\":{}",
                role.as_str(),
                t_ok,
                retries
            ))?;
    }
    println!("[rx] S3 subscribed Normal pc+haptic on {}", args.run_id);
    let readiness_components: &[&str] = match args.topology {
        Topology::Relay => &[
            "sender_relay_session",
            "relay_receiver_session",
            "pc_subscription",
            "haptic_subscription",
        ],
        Topology::Direct => &[
            "sender_receiver_session",
            "pc_subscription",
            "haptic_subscription",
        ],
    };
    logger
        .lock()
        .map_err(|_| anyhow::anyhow!("RX logger poisoned"))?
        .log_readiness(now_us(), readiness_components)
        .context("failed to record S3 readiness components")?;

    let max_end_us = now_us()
        .checked_add(Duration::from_secs_f64(args.max_duration).as_micros() as u64)
        .context("S3 receiver max-duration overflow")?;
    let mut current_finished = [false, false];
    let mut normal_end = false;
    let mut outcome_error: Option<anyhow::Error> = None;
    // Whether the `session_run` arm of the select below has already CONSUMED
    // the join handle. A `JoinHandle` that returned `Ready` panics when it is
    // polled again ("polled after completion"), so an early session end (a
    // normal return, an error return, or a panicking session task) would kill
    // the run at the unconditional `session_run.await` in the exit path —
    // before drain pass 2, the scheduler flush and the shutdown row. The arm
    // is therefore disabled once it has fired, and the exit path only
    // aborts/joins a handle that was never consumed.
    let mut session_consumed = false;
    let mut controller_active_at_us: Option<u64> = None;
    let mut forced_misses_injected = false;

    // Registered measurement window end, `t0 + duration`. The receiver has no
    // wire copy of the sender's `measurement_start`; it recovers t0 from the
    // first measurement object it observes as `gen_ts_us - pts_us`, because
    // every S3 producer stamps `t_gen` after waking at slot `t0 + pts_us` on
    // the host monotonic clock the two namespaces share. The estimate is
    // therefore never earlier than t0 and late only by the sender's wake
    // latency (sub-millisecond); it is fixed at first observation and logged
    // so the window is reconstructible from the RX log alone. Without
    // `--duration-s` the window is unknown and the controller is ungated.
    let window_duration_us = args.duration_s.map(duration_us_exact).transpose()?;
    let mut window_end_us: Option<u64> = None;
    let mut switch_suppressed_after_end: u64 = 0;
    let mut switch_refused_after_run_end: u64 = 0;
    // Terminals observed on switch targets that never applied. Persisted the
    // moment they are seen and merged into `outcome_error` on the exit path
    // below, so nothing on the non-fatal refusal path can erase them.
    let mut switch_faults = S3SwitchTargetFaults::default();
    if window_duration_us.is_none() {
        logger
            .lock()
            .map_err(|_| anyhow::anyhow!("RX logger poisoned"))?
            .try_log_info(
                "\"event\":\"s3_window_end\",\"window_end_us\":null,\"reason\":\"no_duration_s\"",
            )?;
    }

    // An event dequeued in the iteration that ends the loop (Codex 106 H2).
    let mut carried_event: Option<S3WireEvent> = None;
    while !normal_end && outcome_error.is_none() {
        let now = now_us();
        let pending_at_start = ingress.gate().pending_request().is_some();
        let switch_deadline = ingress.gate().pending_request().map(|request| {
            request
                .request_at_us
                .saturating_add(runtime.switch.effect_timeout_us)
                .saturating_add(1)
        });
        let forced_miss_wakeup = match (
            forced_misses_injected,
            controller_active_at_us,
            runtime.test_force_misses_after_us,
        ) {
            (false, Some(active_at), Some(delay)) => Some(active_at.saturating_add(delay)),
            _ => None,
        };
        let wakeup = min_wakeup([
            scheduler.next_wakeup_us(),
            tracker.next_wakeup_us(&scheduler),
            switch_deadline,
            forced_miss_wakeup,
            retiring.next_deadline_us(),
            Some(max_end_us),
        ])
        .unwrap_or(max_end_us);
        let wait = Duration::from_micros(wakeup.saturating_sub(now));

        let event = tokio::select! {
            event = event_rx.recv() => event,
            result = &mut session_run, if !session_consumed => {
                session_consumed = true;
                keep_first_cause(
                    &mut outcome_error,
                    anyhow::anyhow!("S3 session ended early: {result:?}"),
                );
                None
            }
            _ = tokio::time::sleep(wait) => None,
        };
        let now = now_us();
        let test_cutoff = s3_test_cutoff(&args.run_id, event.is_some());
        // First-cause-wins from here to the end of the iteration: the session
        // arm above, the max-duration check and the retirement releases can
        // all fire in the SAME iteration, and the cause that ended the run
        // must not be replaced by a consequence of it. (The loop condition
        // guarantees `outcome_error` was `None` at the top of the iteration,
        // so this only orders causes WITHIN one iteration.)
        if now >= max_end_us || test_cutoff == Some(S3TestCutoff::MaxDuration) {
            keep_first_cause(
                &mut outcome_error,
                anyhow::anyhow!("S3 receiver max-duration reached"),
            );
            // Codex 106 H2 (user decision 가): the event dequeued above is
            // out of the channel and not in `object_routes`; dropping it here
            // left its rx row without a terminal. It goes to exit drain pass 1
            // as its first item, exactly once.
            carried_event = event;
            break;
        }

        // Complete route retirements whose bounded drain window has passed.
        for (role, route, subscription) in retiring.take_due(now) {
            if let Err(error) = release_retired_s3_subscription(
                role,
                route,
                subscription,
                RetirementCause::Deadline,
                now,
                &logger,
                &mut retired_drains,
            ) {
                keep_first_cause(&mut outcome_error, error);
            }
        }
        if test_cutoff == Some(S3TestCutoff::RetirementError) {
            keep_first_cause(
                &mut outcome_error,
                anyhow::anyhow!("test-only: forced S3 retirement release failure"),
            );
        }
        if outcome_error.is_some() {
            // Same as the max-duration break: hand the dequeued event over.
            carried_event = event;
            continue;
        }

        let mut scheduler_actions = Vec::new();
        if let Some(event) = event {
            match handle_s3_wire_event(
                event,
                now,
                window_duration_us,
                &mut window_end_us,
                &mut ingress,
                &mut scheduler,
                &mut tracker,
                &mut object_routes,
                &mut live,
                &mut retiring,
                &mut retired_drains,
                &mut current_finished,
                &mut normal_end,
                &mut scheduler_actions,
                &recv_pc,
                &recv_haptic,
                &logger,
                &mut stats,
                &mut switch_refused_after_run_end,
                &mut switch_faults,
                &mut outcome_error,
            ) {
                EventFlow::Continue => {}
                EventFlow::SkipIteration => continue,
            }
        }

        scheduler_actions.extend(scheduler.advance(now));
        // Same common-timeline epoch row as S1/M1/S2/S3R: S3 uses the same
        // scheduler, so its `t_due` is verifiable the same way.
        if let Err(error) = log_common_epochs(&mut scheduler, &logger, playout) {
            set_cause(&mut outcome_error, error);
            continue;
        }
        if let Err(error) = dispatch_s3_playout_actions(
            scheduler_actions,
            &mut object_routes,
            &mut tracker,
            &logger,
            bridge_tx.as_ref(),
            args.render,
            args.audio,
            &mut stats,
            now,
            &|action| scheduler.action_due_us(action),
            l2_submitter.as_ref(),
        ) {
            set_cause(&mut outcome_error, error);
            continue;
        }
        if scheduler.is_started() && !controller.is_active() {
            if let Err(error) = controller.activate(now) {
                set_cause(&mut outcome_error, anyhow::anyhow!(error));
                continue;
            }
            if let Err(error) = tracker.activate() {
                set_cause(&mut outcome_error, anyhow::anyhow!(error));
                continue;
            }
            controller_active_at_us = Some(now);
        }
        if let Err(error) = ingress.check_timeout(now) {
            // First-cause-wins: the effect timeout of the SAME pending switch
            // can expire in the very iteration that recorded why its target
            // died, and the timeout is then a consequence of that cause, not
            // the cause. (With no earlier cause this is exactly as before —
            // the registered timeout is what ends a switch that simply never
            // took effect.)
            keep_first_cause(
                &mut outcome_error,
                anyhow::anyhow!("S3 switch timeout: {error:?}"),
            );
            continue;
        }
        if !forced_misses_injected
            && ingress.gate().pending_request().is_none()
            && controller_active_at_us
                .zip(runtime.test_force_misses_after_us)
                .is_some_and(|(active_at, delay)| now >= active_at.saturating_add(delay))
        {
            forced_misses_injected = true;
            let mut final_update = None;
            for _ in 0..3 {
                match controller.observe(S3Observation {
                    now_us: now,
                    deadline_miss: true,
                    abs_skew_us: None,
                }) {
                    Ok(update) => final_update = Some(update),
                    Err(error) => {
                        set_cause(&mut outcome_error, anyhow::anyhow!(error));
                        break;
                    }
                }
            }
            if outcome_error.is_none() {
                if let Err(error) = logger
                    .lock()
                    .map_err(|_| anyhow::anyhow!("RX logger poisoned"))
                    .and_then(|mut logger| {
                        logger
                            .try_log_info(
                                "\"event\":\"s3_test_forced_deadline_misses\",\"count\":3,\"scientific_eligible\":false",
                            )
                            .map_err(anyhow::Error::from)
                    })
                {
                    set_cause(&mut outcome_error, error);
                    continue;
                }
                if let Some(update) = final_update {
                    match request_s3_switch(
                        update,
                        &mut ingress,
                        &mut subscriber,
                        &namespace,
                        &mut live,
                        runtime.switch_retry_limit,
                        args,
                        logger.clone(),
                        event_tx.clone(),
                        bad_headers.clone(),
                        ingress_drops.clone(),
                        log_failed.clone(),
                        window_end_us,
                        &mut stats,
                        &mut switch_faults,
                    )
                    .await
                    {
                        Ok(outcome) => {
                            count_switch_outcome(
                                outcome,
                                &mut switch_suppressed_after_end,
                                &mut switch_refused_after_run_end,
                            );
                            if outcome == SwitchOutcome::RefusedAfterRunEnd {
                                // Defensive symmetry with the event-driven
                                // refusal path. No event is processed inside
                                // `request_s3_switch`, so on THIS path the
                                // current routes' FINs cannot already have
                                // been seen; the call is a no-op today and
                                // exists so the rule lives at every place a
                                // pending request is abandoned.
                                recompute_s3_normal_end(
                                    &ingress,
                                    &current_finished,
                                    &mut normal_end,
                                );
                            }
                        }
                        Err(error) => {
                            set_cause(&mut outcome_error, error);
                            continue;
                        }
                    }
                }
            }
        }
        let observations = match advance_tracker_checked(&mut tracker, &scheduler, now) {
            Ok(observations) => observations,
            Err(error) => {
                // Only a bound violation gets the diagnostic record; an
                // `advance` invariant break is a different failure and must not
                // be filed under it. Either way the run ends fail-loud, and the
                // original error survives even if the logging itself fails.
                if let TrackerStepError::Bound(message) = &error {
                    let (pc_arr, haptic_arr, pc_rel, haptic_rel) = tracker.occupancy();
                    let (pc_buf, haptic_buf) = scheduler.buffered_counts();
                    if let Err(log_error) = logger
                        .lock()
                        .map_err(|_| anyhow::anyhow!("RX logger poisoned"))
                        .and_then(|mut logger| {
                            logger
                                .try_log_info(&format!(
                                    "\"event\":\"s3_tracker_bound\",\"error\":\"{message}\",\
                                     \"max_anchors\":{},\"pc_arrivals\":{pc_arr},\
                                     \"haptic_arrivals\":{haptic_arr},\"pc_releases\":{pc_rel},\
                                     \"haptic_releases\":{haptic_rel},\"pc_buffered\":{pc_buf},\
                                     \"haptic_buffered\":{haptic_buf},\"epoch\":{}",
                                    tracker.max_anchors(),
                                    scheduler.is_started()
                                ))
                                .map_err(anyhow::Error::from)
                        })
                    {
                        set_cause(&mut outcome_error, log_error.context(format!("S3 tracker bound: {message}")));
                        continue;
                    }
                }
                set_cause(&mut outcome_error, anyhow::anyhow!(error.message()));
                continue;
            }
        };
        if pending_at_start || ingress.gate().pending_request().is_some() {
            if !observations.is_empty() {
                if let Err(error) = logger
                    .lock()
                    .map_err(|_| anyhow::anyhow!("RX logger poisoned"))
                    .and_then(|mut logger| {
                        logger
                            .try_log_info(&format!(
                                "\"event\":\"s3_observations_suppressed_during_switch\",\"count\":{}",
                                observations.len()
                            ))
                            .map_err(anyhow::Error::from)
                    })
                {
                    set_cause(&mut outcome_error, error);
                }
            }
        } else {
            for observation in observations {
                let update = match controller.observe(observation) {
                    Ok(update) => update,
                    Err(error) => {
                        set_cause(&mut outcome_error, anyhow::anyhow!(error));
                        break;
                    }
                };
                match request_s3_switch(
                    update,
                    &mut ingress,
                    &mut subscriber,
                    &namespace,
                    &mut live,
                    runtime.switch_retry_limit,
                    args,
                    logger.clone(),
                    event_tx.clone(),
                    bad_headers.clone(),
                    ingress_drops.clone(),
                    log_failed.clone(),
                    window_end_us,
                    &mut stats,
                    &mut switch_faults,
                )
                .await
                {
                    Ok(outcome) => {
                        count_switch_outcome(
                            outcome,
                            &mut switch_suppressed_after_end,
                            &mut switch_refused_after_run_end,
                        );
                        if outcome == SwitchOutcome::RefusedAfterRunEnd {
                            // See the forced-miss path above: defensive, and
                            // a no-op on this path.
                            recompute_s3_normal_end(
                                &ingress,
                                &current_finished,
                                &mut normal_end,
                            );
                        }
                        // A pending request suppresses the rest of this
                        // batch (as before). A suppressed or refused
                        // transition leaves nothing pending, so the
                        // controller keeps observing.
                        if outcome == SwitchOutcome::Requested {
                            break;
                        }
                    }
                    Err(error) => {
                        set_cause(&mut outcome_error, error);
                        break;
                    }
                }
            }
        }
    }

    // Drain-at-exit, pass 1 — BEFORE `finish_pending`, on the normal end and
    // on every error exit alike. Anything still queued (typically the objects
    // of a target route whose sibling role was refused) is routed through the
    // ingress so it gets its terminal instead of vanishing with the channel.
    //
    // SCOPE, stated exactly: "every exit" means every exit OF THIS LOOP,
    // including the early session end, and every failure below is folded into
    // `outcome_error` instead of returning, so the shutdown row is always
    // written. It does NOT cover the process being killed: the receiver
    // installs no SIGINT/SIGTERM handler, so a signal ends the process
    // wherever it is, with no drain, no flush and no shutdown row. A run
    // terminated that way is incomplete by inspection of the log (no
    // `shutdown` row) and must be treated as such.
    let mut s3_events_drained_at_exit: u64 = 0;
    let pass_one = drain_s3_events_at_exit(
        &mut event_rx,
        window_duration_us,
        &mut window_end_us,
        &mut ingress,
        &mut scheduler,
        &mut tracker,
        &mut object_routes,
        &mut live,
        &mut retiring,
        &mut retired_drains,
        &mut current_finished,
        &mut normal_end,
        &recv_pc,
        &recv_haptic,
        &logger,
        &mut stats,
        &mut switch_refused_after_run_end,
        &mut switch_faults,
        &mut outcome_error,
        l2_submitter.as_ref(),
        carried_event.take(),
    );
    s3_events_drained_at_exit += pass_one.drained;

    // First-cause-wins, and NEVER an early return: a failure here would
    // otherwise skip drain pass 2, the scheduler flush and the shutdown row,
    // which is exactly the property this section claims.
    if let Err(error) = flush_s3_barrier_drops(&mut ingress, &logger, &mut stats) {
        keep_first_cause(&mut outcome_error, error);
    }

    // Test-only (1-D §11-7 M2 work order (6)): a scripted action between
    // pass 1 and the subscription teardown, keyed by run id, so a test of
    // THIS loop can make objects arrive between the passes. Outside
    // `cfg(test)` the statement does not exist; the production binary is
    // unchanged by it.
    #[cfg(test)]
    s3_test_seam::between_exit_passes(&args.run_id, &logger).await;

    // Stop every subscription before joining/aborting its drain, then stop the
    // session. No detached reader is allowed to write after shutdown logging.
    // Retiring routes lose their remaining drain window at shutdown; this is
    // identical to the pre-existing treatment of live routes.
    //
    // Every join below is bounded by `S3_DRAIN_JOIN_BOUND`, exactly as the
    // switch teardown is. An unbounded await here was not "correct because
    // the task always stops": if one ever did not, the receiver would hang
    // with no log and no verdict instead of reporting it. A task that misses
    // the bound is counted, reported in the shutdown row and fails the run,
    // because it could still write a row after the shutdown row — which is
    // precisely the invariant this section exists to guarantee.
    let mut drains_unjoined: u64 = 0;
    // A join that COMPLETES can still carry a `JoinError`. Every task here was
    // aborted first, so `is_cancelled()` is the NORMAL outcome and is not a
    // fault; a PANIC is (16th rework, P1-C). The 15th rework recorded a panic
    // additively and left the verdict alone, arguing that it "shows up in the
    // object accounting". It does not: a drain that panics BETWEEN objects
    // leaves no unterminated rx object, drops its sender clone so the queue
    // still reports `Disconnected`, and with the current routes FIN'd every
    // other `failed` condition can be false. The row stays additive; the cause
    // is recorded through `keep_first_cause` so an EARLIER cause still wins.
    for (_role, _route, subscription) in retiring.drain_all() {
        let join = discard_s3_subscription(subscription).await;
        note_s3_drain_join(join, &logger, &mut drains_unjoined, &mut outcome_error);
    }
    for (_, subscription) in live.drain() {
        let join = discard_s3_subscription(subscription).await;
        note_s3_drain_join(join, &logger, &mut drains_unjoined, &mut outcome_error);
    }
    for drain in retired_drains.drain(..) {
        if !drain.is_finished() {
            drain.abort();
        }
        let join = join_s3_drain(drain).await;
        note_s3_drain_join(join, &logger, &mut drains_unjoined, &mut outcome_error);
    }
    // Only a handle the select never consumed may be polled here; re-polling
    // a completed one panics and would skip everything below, including the
    // shutdown row. The bound matches the drain joins: an aborted task stops
    // at its next await point, so it is a liveness guard, never a normal
    // outcome.
    if !session_consumed {
        // The whole join lives in `join_s3_session_at_shutdown` so the tests
        // drive the real block instead of a copy of it (18th rework, P1); the
        // classification of the session's own result, the panic branch and the
        // timeout branch are documented there.
        join_s3_session_at_shutdown(&mut session_run, &logger, &mut outcome_error).await;
    }
    // Every drain task has now been joined — or, for the `drains_unjoined`
    // ones that missed the bound, is still alive and still holds an
    // `S3WireEvent` sender clone, which is why pass 2 below then reports
    // `Empty` instead of `Disconnected` and the run is failed either way.
    // Dropping the loop's own clone is what makes the channel observably
    // closed in the normal case.
    drop(event_tx);
    // Drain-at-exit, pass 2 — this is the pass that CLOSES the window. Pass 1
    // ran while the current/retiring routes were still readable, so an object
    // could still be enqueued behind it. Here no sender exists any more, so a
    // `Disconnected` verdict proves the queue is permanently empty and every
    // `rx` row a drain task ever wrote has been routed through the ingress.
    // Objects admitted to the scheduler here are still terminated by the
    // shutdown flush below, which has not run yet.
    let pass_two = drain_s3_events_at_exit(
        &mut event_rx,
        window_duration_us,
        &mut window_end_us,
        &mut ingress,
        &mut scheduler,
        &mut tracker,
        &mut object_routes,
        &mut live,
        &mut retiring,
        &mut retired_drains,
        &mut current_finished,
        &mut normal_end,
        &recv_pc,
        &recv_haptic,
        &logger,
        &mut stats,
        &mut switch_refused_after_run_end,
        &mut switch_faults,
        &mut outcome_error,
        l2_submitter.as_ref(),
        None,
    );
    s3_events_drained_at_exit += pass_two.drained;
    let event_queue_closed = pass_two.disconnected;
    if !event_queue_closed {
        // A fatal residue condition (`failed` below), recorded now.
        stamp_s3_fault(|| "S3 event queue not closed after exit drain pass 2".to_string());
    }
    // `finish_pending` empties the exact-pair barrier but does NOT clear the
    // gate's pending request, so on an ERROR exit that still had a switch
    // pending, an object drained in pass 2 can be classified
    // `PendingBarrierOnly` and parked in the barrier again. Emptying it a
    // second time is the only way those objects reach a terminal. In every
    // other case this returns nothing.
    if let Err(error) = flush_s3_barrier_drops(&mut ingress, &logger, &mut stats) {
        keep_first_cause(&mut outcome_error, error);
    }
    // Promote a switch-target terminal fault observed by EITHER drain pass or
    // by the control loop. This is the merge point that makes the fault
    // outlive `abandon_pending` and the FIN rule: `normal_end` may well be
    // true here, but `failed` below is computed from `outcome_error`, so the
    // run ends in error with the terminal's own cause unless a strictly
    // earlier cause was already recorded.
    if let Some(cause) = switch_faults.take_cause() {
        keep_first_cause(&mut outcome_error, cause);
    }
    drop(bridge_tx);
    if let Some(mut child) = bridge_child {
        let _ = child.start_kill();
        let _ = child.wait().await;
    }

    if scheduler.is_started() {
        // Codex 107: an epoch not yet on record (armed during the exit
        // passes) is written before the flush releases anything. `advance`
        // never arms a timeline (only `push` calls `try_start`,
        // playout.rs:316), so this one call covers the whole flush; it is a
        // no-op when the epoch is already logged.
        if let Err(error) = log_common_epochs(&mut scheduler, &logger, playout) {
            keep_first_cause(&mut outcome_error, error);
        }
        let budget_end = now_us()
            .saturating_add(playout.d_play_us)
            .saturating_add(playout.max_span_us)
            .saturating_add(playout.late_tolerance_us)
            .saturating_add(250_000);
        while !scheduler.is_empty() && now_us() <= budget_end {
            let Some(wakeup) = scheduler.next_wakeup_us() else {
                break;
            };
            tokio::time::sleep(Duration::from_micros(wakeup.saturating_sub(now_us()))).await;
            let now = now_us();
            let actions = scheduler.advance(now);
            // Same rule as above: record and stop flushing, but still write
            // the shutdown row.
            if let Err(error) = dispatch_s3_playout_actions(
                actions,
                &mut object_routes,
                &mut tracker,
                &logger,
                None,
                false,
                false,
                &mut stats,
                now,
                &|action| scheduler.action_due_us(action),
                // The bounded shutdown flush releases for real: submit them
                // (unlike the Stage A bridge, which is already closed here).
                l2_submitter.as_ref(),
            ) {
                keep_first_cause(&mut outcome_error, error);
                break;
            }
        }
    } else {
        let now = now_us();
        let actions = scheduler.finish_without_epoch();
        if let Err(error) = dispatch_s3_playout_actions(
            actions,
            &mut object_routes,
            &mut tracker,
            &logger,
            None,
            false,
            false,
            &mut stats,
            now,
            // No epoch was ever armed, so no object had a deadline.
            &|_| None,
            // Drops only; nothing is submitted.
            l2_submitter.as_ref(),
        ) {
            keep_first_cause(&mut outcome_error, error);
        }
    }

    let n_pc = recv_pc.load(Ordering::Relaxed);
    let n_haptic = recv_haptic.load(Ordering::Relaxed);
    let n_bad = bad_headers.load(Ordering::Relaxed);
    let n_ingress_drop = ingress_drops.load(Ordering::Relaxed);
    // Final integrity, stated as one rule: EVERY object a drain task logged an
    // `rx` row for must end with exactly one release or drop terminal.
    //
    // A drain task writes the `rx` row and then either (a) enqueues the object
    // on `event_rx` or (b) fails `try_send` and writes its own
    // `ingress_queue_full` drop terminal, counted in `n_ingress_drop`. Path (b)
    // is already terminal. Path (a) is terminal only if the object was routed
    // through `handle_s3_wire_event`, which either drops it (barrier/stale/
    // duplicate row) or registers it in `object_routes` and hands it to the
    // scheduler, whose flush above emits release/drop and removes the entry.
    // So the two residue conditions together are exhaustive:
    //   * `object_routes` empty — nothing admitted to the scheduler is unclosed;
    //   * `event_queue_closed` — `try_recv` reported `Disconnected` after every
    //     drain task was joined and the loop's own sender was dropped, i.e. the
    //     queue is permanently empty, so nothing enqueued is unclosed either.
    // The second condition is what `object_routes` alone can never see: an
    // object that never left the channel was never registered anywhere.
    let failed = outcome_error.is_some()
        || n_bad > 0
        || n_ingress_drop > 0
        || log_failed.load(Ordering::Relaxed) > 0
        || !object_routes.is_empty()
        || !event_queue_closed
        || drains_unjoined > 0;
    // Submissions ended with the shutdown flush above. A final-integrity
    // failure without an earlier recorded cause is first recorded here. Close
    // the L2 stage before the shutdown rows so no `?` below can skip it; its
    // integrity is judged from the L2 file, not the rx log or exit status.
    if failed {
        note_l2_fault(l2_output.as_ref(), || {
            format!(
                "S3 final integrity failure: bad_headers={n_bad} ingress_drops={n_ingress_drop} route_residue={} event_queue_closed={event_queue_closed} drains_unjoined={drains_unjoined}",
                object_routes.len()
            )
        });
    }
    drop(l2_submitter);
    if let Some(output) = l2_output.take() {
        if let Err(e) = finish_l2_output(output).await {
            eprintln!("[rx] S3 L2 output stage failed to close: {e:#}");
        }
    }
    {
        let mut logger = logger
            .lock()
            .map_err(|_| anyhow::anyhow!("RX logger poisoned"))?;
        logger.try_log_info(&format!(
            "\"recv_pc\":{n_pc},\"recv_haptic\":{n_haptic},\"bad_headers\":{n_bad},\"s1_released\":{},\"s1_dropped\":{},\"s1_ingress_dropped\":{n_ingress_drop},\"s1_bridge_observer_dropped\":{},\"s1_negative_lateness\":{}",
            stats.released,
            stats.dropped,
            stats.bridge_observer_dropped,
            stats.negative_lateness,
        ))?;
        logger.try_log_info(&s3_shutdown_row_body(
            failed,
            n_bad,
            &outcome_error
                .as_ref()
                .map(|error| format!("{error:#}"))
                .unwrap_or_else(|| "rule=s3_current_routes_fin".to_string()),
            switch_suppressed_after_end,
            switch_refused_after_run_end,
            window_end_us,
            s3_events_drained_at_exit,
            event_queue_closed,
            drains_unjoined,
        ))?;
        logger.try_flush()?;
    }
    if let Some(error) = outcome_error {
        return Err(error);
    }
    if failed {
        bail!(
            "S3 final integrity failure: bad_headers={n_bad} ingress_drops={n_ingress_drop} route_residue={} event_queue_closed={event_queue_closed} drains_unjoined={drains_unjoined}",
            object_routes.len()
        );
    }
    println!(
        "[rx] done (normal S3): pc={n_pc} haptic={n_haptic} -> {}",
        args.out.display()
    );
    Ok(())
}

async fn connect(
    relay: &Url,
) -> Result<(web_transport::Session, moq_transport::session::Transport)> {
    let tls_args = tls::Args {
        disable_verify: true,
        ..Default::default()
    };
    let tls = tls_args.load()?;
    let bind: SocketAddr = "[::]:0".parse().unwrap();
    let quic = quic::Endpoint::new(quic::Config::new(bind, None, tls)?)?;
    let (session, _cid, transport) = quic.client.connect(relay, None).await?;
    Ok((session, transport))
}

/// Direct topology: bind and accept exactly one inbound QUIC/WebTransport
/// session. Mirror image of `connect` — the only difference is which side
/// opens the connection.
async fn accept_direct(
    listen: SocketAddr,
    cert: &PathBuf,
    key: &PathBuf,
) -> Result<(web_transport::Session, moq_transport::session::Transport)> {
    let tls_args = tls::Args {
        cert: vec![cert.clone()],
        key: vec![key.clone()],
        disable_verify: true,
        ..Default::default()
    };
    let tls = tls_args.load()?;
    anyhow::ensure!(
        tls.server.is_some(),
        "--listen requires a usable server TLS config (check --tls-cert/--tls-key)"
    );
    let mut quic = quic::Endpoint::new(quic::Config::new(listen, None, tls)?)?;
    let server = quic
        .server
        .as_mut()
        .context("QUIC endpoint has no server side despite server TLS config")?;
    let (session, _cid, transport) = server
        .accept()
        .await
        .context("no inbound session accepted on --listen")?;
    Ok((session, transport))
}

/// Establish the transport session for whichever topology was selected.
/// `relay` = connect out to a relay; `direct` = bind and accept.
async fn establish(
    args: &Args,
) -> Result<(web_transport::Session, moq_transport::session::Transport)> {
    match args.listen {
        Some(listen) => {
            let cert = args
                .tls_cert
                .as_ref()
                .context("--listen requires --tls-cert")?;
            let key = args
                .tls_key
                .as_ref()
                .context("--listen requires --tls-key")?;
            accept_direct(listen, cert, key)
                .await
                .context("accept direct session")
        }
        None => connect(&args.relay).await.context("connect relay"),
    }
}

/// MoQ SETUP for whichever topology was selected.
///
/// The QUIC layer is not the whole story: the side that ACCEPTS the connection
/// must also accept the MoQ session (decode CLIENT_SETUP, reply SERVER_SETUP).
/// Calling `connect` on both sides makes both send CLIENT_SETUP and the
/// handshake stalls until the connection times out.
///
/// `connect_with_config` yields `(Session, Publisher, Subscriber)` while
/// `accept_with_config` yields `Option`s (roles are negotiated by the peer).
/// This normalizes both to the subscriber the receiver actually needs.
async fn session_handshake(
    args: &Args,
    sess: web_transport::Session,
    tp: moq_transport::session::Transport,
) -> Result<(Session, Subscriber)> {
    let config = SessionConfig {
        data_priority_mapping: args.data_priority_mapping,
        ..SessionConfig::default()
    };
    if args.listen.is_some() {
        let (session, _pub, sub) = Session::accept_with_config(sess, None, tp, config)
            .await
            .context("SETUP (accept, direct topology)")?;
        let sub =
            sub.context("peer did not negotiate a publisher role; no subscriber available")?;
        Ok((session, sub))
    } else {
        let (session, _pub, sub) = Session::connect_with_config(sess, None, tp, config)
            .await
            .context("SETUP (connect, relay topology)")?;
        Ok((session, sub))
    }
}

/// 직결(`--listen`) 토폴로지 전용: 송신자의 PUBLISH_NAMESPACE 에 응답한다.
///
/// **릴레이 토폴로지에서는 릴레이가 이 일을 한다.** sender 는 relay 에
/// PUBLISH_NAMESPACE 를 보내고 relay 가 OK 로 답하며, 이 수신자는 subscribe 만
/// 한다. 직결에서는 중간 상자가 없고 **이 수신자가 곧 송신자의 피어**이므로,
/// inbound announce 큐(`Subscriber::published_namespace`)를 직접 배수해
/// draft-16의 `REQUEST_OK` 를 보내야 한다.
///
/// 그러지 않으면 송신자의 요청이 만료되고
/// (`moq-transport/src/session/publisher.rs:622` "PublishNamespace response
/// timed out") 세션이 런 도중에 끊긴다. 수신자의 SUBSCRIBE 도 송신자가 아직
/// 네임스페이스를 등록하기 전에 도착하면 `unknown_subscribed` 로 빠져 응답을
/// 받지 못한다 — 여기서 announce 를 먼저 기다리므로 그 경쟁도 함께 닫힌다.
///
/// **게이트 6 에서 실측으로 드러났다.** 20 s 런과 6 s 루프백은 제어 타임아웃이
/// 발화하기 전에 끝나 통과했고, 60 s 런에서만 3/3 실패했다. 즉 커밋 bc4cd69 의
/// 스모크와 게이트 5 는 이 결함을 가릴 수밖에 없었다.
async fn ack_published_namespace(
    subscriber: &mut Subscriber,
    namespace: &TrackNamespace,
    timeout_s: f64,
) -> Result<PublishedNamespace> {
    let deadline = tokio::time::Instant::now() + Duration::from_secs_f64(timeout_s);
    loop {
        let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
        if remaining.is_zero() {
            bail!("직결 토폴로지: 송신자가 {timeout_s}s 안에 네임스페이스를 announce 하지 않았다");
        }
        match tokio::time::timeout(remaining, subscriber.published_namespace()).await {
            Ok(Some(mut ns)) => {
                if &ns.info.namespace != namespace {
                    // 다른 네임스페이스는 우리 런의 것이 아니다. 응답하지 않고
                    // drop 하면 REQUEST_ERROR 로 거절되며, 계속 기다린다.
                    tracing::warn!(
                        got = ?ns.info.namespace,
                        want = ?namespace,
                        "직결: 예상과 다른 네임스페이스 announce — 거절하고 대기"
                    );
                    continue;
                }
                ns.ok().context("PUBLISH_NAMESPACE REQUEST_OK 전송")?;
                // **핸들을 돌려준다.** `PublishedNamespace` 는 drop 시
                // PUBLISH_NAMESPACE_CANCEL 을 보내므로, 여기서 떨어뜨리면
                // 송신자가 곧바로 `cancelled` 로 죽는다(루프백 실측).
                // 호출자가 런이 끝날 때까지 붙들고 있어야 한다.
                return Ok(ns);
            }
            // 큐가 닫혔다 = 세션이 끝났다. 폴링으로 숨기지 않는다.
            Ok(None) => bail!("직결 토폴로지: announce 를 받기 전에 세션이 종료됐다"),
            Err(_) => continue, // remaining 만료 → 다음 반복이 deadline 으로 종료
        }
    }
}

#[tokio::main]
async fn main() -> Result<()> {
    let result = receiver_main().await;
    if let Err(error) = &result {
        // Codex 112 P2-3: a device sink that could not start is reported in
        // a machine-readable line (no string parsing by the driver) with its
        // own exit code; `receiver_main` has returned, so its logs are closed.
        if let Some(failure) = error.downcast_ref::<skew_moq::l2_output::L2DeviceStartFailure>() {
            eprintln!("{} {}", skew_moq::l2_output::L2_DEVICE_START_FAILURE_PREFIX, failure.to_json());
            eprintln!("[rx] L2 device start failed: {error:#}");
            std::process::exit(skew_moq::EXIT_L2_DEVICE_START_FAILED);
        }
    }
    result
}

async fn receiver_main() -> Result<()> {
    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| tracing_subscriber::EnvFilter::new("warn")),
        )
        .init();
    let args = Args::parse();
    validate_v5_rates(args.pc_rate_hz, args.haptic_rate_hz)?;
    anyhow::ensure!(args.chunk_bytes > 0, "--chunk-bytes must be positive");
    anyhow::ensure!(
        args.reassembly_max_pending_frames > 0
            && args.reassembly_max_pending_bytes > 0
            && args.reassembly_max_age_ms > 0,
        "all reassembly bounds must be positive"
    );
    validate_topology(args.topology, args.listen.is_some())?;
    validate_phase4_v5_args(&args)?;
    if args.receive_trace.is_some() {
        anyhow::ensure!(args.arm == Arm::B1 && args.payload_mode == PayloadMode::Frame,
            "--receive-trace supports only B1/frame verification");
    }
    validate_queue_policy(args.queue_policy, args.arm, args.payload_mode)?;
    let s1_config = playout_config(&args)?;
    // Validate the L2 options before any log is opened (the instance itself
    // is started later, on the path that owns it).
    l2_output_config(&args)?;
    let s3np_config = s3np_release_config(&args)?;
    let s3_runtime = s3_runtime_config(&args)?;
    let p1_runtime = p1_runtime_config(&args)?;
    let exp2_cli = exp2_cli_config(&args)?.map(Arc::new);
    let cal_cli = calibration_config(&args)?;
    let phase4_transport = phase4_transport(&args);
    let replay_meta = match (args.arm.replays_tier_schedule(), &args.tier_schedule) {
        (true, Some(path)) => {
            let document = std::fs::read_to_string(path)
                .with_context(|| format!("read tier schedule {}", path.display()))?;
            let schedule = skew_moq::s3np::TierSchedule::parse(&document)
                .map_err(|error| anyhow::anyhow!("invalid tier schedule: {error:?}"))?;
            // The receiver applies no tier policy, but it must refuse a schedule
            // that does not describe THIS run: the sender makes the same check,
            // and a one-sided check would let a mismatched pair start.
            if schedule.pc_rate_hz() != args.pc_rate_hz
                || schedule.haptic_rate_hz() != args.haptic_rate_hz
            {
                bail!(
                    "tier schedule was extracted from a {}/{} Hz run but this run is {}/{} Hz",
                    schedule.pc_rate_hz(),
                    schedule.haptic_rate_hz(),
                    args.pc_rate_hz,
                    args.haptic_rate_hz
                );
            }
            let duration_s = args.duration_s.with_context(|| {
                format!(
                    "--arm {} requires --duration-s so the replayed window can be checked \
                     against the schedule",
                    args.arm.as_str()
                )
            })?;
            let duration_us = duration_us_exact(duration_s)?;
            if schedule.duration_us() != duration_us {
                bail!(
                    "tier schedule covers {}us but this run is {}us; the replay must come \
                     from a source S3 run of the same registered duration",
                    schedule.duration_us(),
                    duration_us
                );
            }
            let sha256: [u8; 32] = {
                use sha2::{Digest, Sha256};
                Sha256::digest(document.as_bytes()).into()
            };
            // s3np records its own release parameters here; s3r's are already on
            // the S1 common-timeline block, and duplicating a JSON key would
            // make the meta row ambiguous, so it records only the rule name.
            let (release_rule_key, release_rule, d_play_us, release) = match &s3np_config {
                Some(config) => (
                    skew_moq::s3np::S3NP_RELEASE_RULE_KEY,
                    config.rule.as_str(),
                    Some(config.d_play_us),
                    Some(ReplayReleaseMeta {
                        playout_clock: config.rule.playout_clock(),
                        late_tolerance_us: config.late_tolerance_us,
                        late_policy: config.late_policy.as_str(),
                        max_objects_per_track: config.max_objects_per_track,
                        max_span_us: config.max_span_us,
                    }),
                ),
                None => (
                    skew_moq::s3np::S3R_RELEASE_RULE_KEY,
                    skew_moq::s3np::S3R_RELEASE_RULE,
                    None,
                    None,
                ),
            };
            Some(TierReplayMeta {
                tier_schedule_sha256: sha256,
                tier_schedule_generation: schedule.generation().to_string(),
                tier_schedule_source_run_id: schedule.source_run_id().to_string(),
                tier_schedule_source_tx_sha256: schedule.source_tx_sha256().to_string(),
                tier_schedule_source_rx_sha256: schedule.source_rx_sha256().to_string(),
                tier_schedule_switches: schedule.switches().len(),
                release_rule_key,
                release_rule,
                d_play_us,
                release,
            })
        }
        (true, None) => bail!(
            "--arm {} requires --tier-schedule",
            args.arm.as_str()
        ),
        (false, Some(_)) => bail!("--tier-schedule requires --arm s3np or --arm s3r"),
        (false, None) => None,
    };

    let logger = Arc::new(Mutex::new(JsonlLogger::new(
        &args.out,
        &args.run_id,
        "moq",
        "rx",
        args.c_mbps,
        args.rtt_ms,
        args.jitter_ms,
        args.loss_pct,
        args.s_bytes,
        args.pc_rate_hz,
        args.haptic_rate_hz,
        args.seed,
        // duration_s = None **유지**: rx meta에 duration_s를 넣으면 분석기의
        // 설계 분모 출처(`_design`이 rx_meta.duration_s도 읽음)로 흡수되어
        // 기대 프레임 분모의 provenance가 바뀐다. 분모는 tx meta/CLI 주입만
        // 쓰는 현 계약을 유지한다.
        // tracks: 러너가 --tracks를 전달하므로 이제 수신자도 안다. rx meta에
        // 기록해 두면 tx 로그를 잃은 C3 rx 로그도 단독 트랙으로 분류된다.
        // term_protocol: 종료 프로토콜 세대 마커(Codex 7차 P0 — tx 소실 +
        // shutdown 결손 조합이 구세대로 오인되는 우회를 rx meta 자체로 차단).
        None,
        None,
        Some(args.tracks.as_str()),
        Some(TERM_PROTOCOL_V),
        s1_config,
        phase4_transport,
        Some(V5Meta {
            payload_mode: args.payload_mode,
            representation: args.representation,
            topology: args.topology,
            chunk_bytes: args.chunk_bytes,
            queue_policy: Some(args.queue_policy.as_str()),
            replay: replay_meta,
        }),
    )?));

    // Registration §7-1 calibration: its own receiver (no method, no exp2).
    if let Some(cal) = cal_cli {
        return run_calibration_receiver(&args, cal, logger).await;
    }

    if args.arm == Arm::P1 {
        return run_exp2_p1_receiver(
            &args,
            p1_runtime.expect("validated P1 runtime config"),
            exp2_cli.expect("validated P1 exp2 options"),
            logger,
        )
        .await;
    }

    // S3 owns its own L2 instance (inside `run_s3_control`) and never runs
    // the exp2 recorder (`exp2_cli_config` refuses it), so it returns before
    // either is constructed here.
    if args.arm == Arm::S3 {
        return run_s3_receiver(
            &args,
            s1_config.expect("S3 requires the common playout scheduler"),
            s3_runtime.expect("validated S3 runtime config"),
            logger,
        )
        .await;
    }

    // L2 output stage (1-D M1). `--l2-sink none` constructs nothing, so the
    // pre-L2 receiver path is unchanged. Started before the exp2 recorder task
    // so that the recorder's L2 link exists before any object is admitted.
    let mut l2_output = start_l2_output_at(&args, &logger, "before_session")?;
    let l2_submitter = l2_output.as_ref().map(|output| output.submitter());

    // Experiment 2 (static path): the recorder task starts BEFORE connecting
    // so it observes the PhaseControl receipt before the registered warm-up
    // start, exactly like the sender (`phase::wait_phase_control`).
    let exp2_shared: Option<Exp2Shared> = exp2_cli.as_ref().map(|_| Arc::new(Mutex::new(None)));
    let exp2_failures = Arc::new(AtomicU64::new(0));
    let exp2_s1_done = Arc::new(AtomicBool::new(false));
    let exp2_core_static = args.arm.is_exp2_core();
    let (exp2_tx, exp2_rx) = if exp2_core_static {
        let (tx, rx) = mpsc::channel::<Exp2Input>(EXP2_INGRESS_CAPACITY);
        (Some(tx), Some(rx))
    } else {
        (None, None)
    };
    // Experiment 2 with L2: the submit attempts come from the recorder's
    // release rows (one per exp2 release row, same t_release_us; exp2_recorder
    // L2 link) for every method, so the 1-D release hooks (B1 drain, S1
    // dispatch) stay off and the drains hand each admitted object's bytes to
    // the recorder instead. The fault stamps stay on (Codex 155 P2).
    let exp2_l2 = exp2_shared.is_some() && l2_submitter.is_some();
    // exp2 + L2 (Codex 155 P1-1): the exp2 task hands T_cut = H + G_report,L2
    // over right after the seal; `main` then starts the L2 close with that
    // ABSOLUTE deadline while the drains go on (the sender's 30 s drain no
    // longer keeps the L2 devices open), and keeps every fault stamp valid
    // because it keeps owning the stage until `finish` joins it at shutdown.
    let (exp2_l2_cut_tx, exp2_l2_cut_rx) = if exp2_l2 {
        let (tx, rx) = tokio::sync::oneshot::channel::<Exp2L2Cut>();
        (Some(tx), Some(rx))
    } else {
        (None, None)
    };
    let exp2_l2_window_us = if exp2_l2 {
        args.l2_report_window_ms
            .map(|ms| ms_to_us(ms, "l2-report-window-ms"))
            .transpose()?
    } else {
        None
    };
    let mut exp2_task = match (&exp2_cli, &exp2_shared) {
        (Some(cli), Some(shared)) => Some(tokio::spawn(run_exp2_static_task(
            cli.clone(),
            shared.clone(),
            exp2_rx,
            exp2_s1_done.clone(),
            logger.clone(),
            l2_submitter.clone(),
            l2_output.as_ref().map(|output| output.fault_stamp()),
            exp2_l2_window_us,
            exp2_l2_cut_tx,
        ))),
        _ => None,
    };
    // The 1-D release-point submitter: `None` whenever exp2 owns the L2 submits.
    let l2_release_hook = if exp2_shared.is_some() { None } else { l2_submitter.clone() };

    let receive_trace = args.receive_trace.as_ref()
        .map(|path| receive_trace::Trace::start(path, &args.run_id, args.receive_trace_capacity)).transpose()?;
    let (sess, tp) = establish(&args).await?;
    let (session, mut subscriber) = session_handshake(&args, sess, tp).await?;
    let mut session_run = tokio::spawn(session.run());

    let namespace = TrackNamespace::from_utf8_path(&args.run_id);
    let names = args.queue_policy.wire_tracks();

    // 직결 토폴로지에서는 이 수신자가 송신자의 피어다 — subscribe 하기 전에
    // 송신자의 PUBLISH_NAMESPACE 에 먼저 응답해야 한다.
    // 핸들은 런이 끝날 때까지 살려 둔다(drop = PUBLISH_NAMESPACE_CANCEL).
    let _announce_guard: Option<PublishedNamespace> = if args.listen.is_some() {
        Some(
            ack_published_namespace(&mut subscriber, &namespace, args.subscribe_timeout)
                .await
                .context("직결 토폴로지 announce 응답")?,
        )
    } else {
        None
    };

    // Subscribe to both tracks, retrying until the publisher has announced.
    // A fresh Tracks producer per attempt avoids duplicate-name residue.
    let mut received = Vec::new();
    let mut sub_handles = Vec::new();
    let mut _keep_reader = None;
    let deadline = tokio::time::Instant::now() + Duration::from_secs_f64(args.max_duration);
    // Dedicated, tighter budget for establishing the subscription. Previously
    // this shared `max_duration` and retried on *any* error every 300 ms, which
    // both hid genuine faults and left a wide race window.
    let sub_started = tokio::time::Instant::now();
    let sub_deadline = sub_started + Duration::from_secs_f64(args.subscribe_timeout);
    let mut sub_stats = SubscribeStats::default();
    'outer: loop {
        let (mut sub_tracks, _req, mut sub_reader) = Tracks::new(namespace.clone()).produce();
        let mut this_recv = Vec::new();
        let mut this_handles = Vec::new();
        // None == the local producer is not ready yet, which is the same
        // announce-ordering race and is retryable.
        let mut fatal: Option<anyhow::Error> = None;
        let mut ok = true;
        for &name in names {
            let tw = match sub_tracks.create(name) {
                Some(tw) => tw,
                None => {
                    ok = false;
                    break;
                }
            };
            let rr = match sub_reader.get_track_reader(&namespace, name) {
                Some(rr) => rr,
                None => {
                    ok = false;
                    break;
                }
            };
            let mut params = KeyValuePairs::default();
            // s3np keeps S2's PC DELIVERY_TIMEOUT: the control differs from S3
            // by event-pair preservation, not by transport policy.
            if name == "pc"
                && (matches!(args.arm, Arm::S2 | Arm::S2Eq | Arm::S3np | Arm::S3r)
                    || args.arm.is_exp2_core())
            {
                params.set_delivery_timeout(
                    args.pc_delivery_timeout_ms
                        .expect("S2/s3np timeout validated before connecting"),
                );
            }
            match subscriber.subscribe_open_with_params(tw, params).await {
                Ok(h) => {
                    this_handles.push(h);
                    this_recv.push((name, rr));
                }
                Err(e) if is_retryable_subscribe_error(&e) => {
                    ok = false;
                    break;
                }
                // Anything else is a real fault: fail now, do not poll on it.
                Err(e) => {
                    fatal = Some(anyhow::anyhow!("subscribe {name} failed: {e}"));
                    ok = false;
                    break;
                }
            }
        }
        if let Some(e) = fatal {
            return Err(e);
        }
        if ok {
            received = this_recv;
            sub_handles = this_handles;
            _keep_reader = Some(sub_reader);
            sub_stats.waited_ms = sub_started.elapsed().as_millis() as u64;
            break 'outer;
        }
        if tokio::time::Instant::now() >= sub_deadline {
            bail!(
                "could not subscribe within {}s ({} retries; publisher never announced?)",
                args.subscribe_timeout,
                sub_stats.retries
            );
        }
        // Check the session is still alive before retrying.
        if session_run.is_finished() {
            bail!("session ended before subscribe succeeded");
        }
        sub_stats.retries += 1;
        tokio::time::sleep(Duration::from_millis(args.subscribe_retry_ms)).await;
    }
    if sub_stats.retries > 0 {
        println!(
            "[rx] subscribe recovered after {} retries ({} ms)",
            sub_stats.retries, sub_stats.waited_ms
        );
    }
    println!("[rx] subscribed {} on {}", names.join("+"), args.run_id);
    // rev7 §7.1 readiness is the complete application path, not the UDP
    // listener used by the launcher. A successful two-track SUBSCRIBE through
    // the relay proves both MoQ sessions; direct mode proves the accepted
    // sender/receiver session. Keep the exact component set in the JSONL so
    // the production driver can derive latency from its paired start anchor.
    // shared_fifo has one subscription, so its component is "mixed_subscription".
    let mut readiness_components: Vec<&str> = match args.topology {
        Topology::Relay => vec!["sender_relay_session", "relay_receiver_session"],
        Topology::Direct => vec!["sender_receiver_session"],
    };
    match args.queue_policy {
        QueuePolicy::Separate => {
            readiness_components.push("pc_subscription");
            readiness_components.push("haptic_subscription");
        }
        QueuePolicy::SharedFifo => readiness_components.push("mixed_subscription"),
    }
    logger
        .lock()
        .unwrap()
        .log_readiness(now_us(), &readiness_components)
        .context("failed to record readiness components")?;

    // Stage A bridge (optional): spawn the Python renderer/audio helper and forward
    // received objects (header+payload) over a non-blocking, drop-on-full channel so
    // the receive loop never stalls — t_play stays == t_recv (L1), same as B0.
    let mut bridge_child = None;
    let ftx: Option<mpsc::Sender<Bytes>> = if args.render || args.audio {
        let mut cmd = Command::new(&args.python);
        cmd.arg("tools/stage_a_bridge.py");
        if args.render {
            cmd.arg("--render");
        }
        if args.audio {
            cmd.arg("--audio");
        }
        if args.draco {
            cmd.arg("--draco");
        }
        cmd.arg("--title")
            .arg(format!("skew live — {}", args.run_id));
        cmd.stdin(Stdio::piped());
        let mut child = cmd.spawn().context("spawn stage_a_bridge")?;
        let mut stdin = child.stdin.take().unwrap();
        let (tx, mut rx) = mpsc::channel::<Bytes>(64);
        tokio::spawn(async move {
            while let Some(b) = rx.recv().await {
                if stdin.write_all(&b).await.is_err() {
                    break;
                }
            }
            let _ = stdin.flush().await; // EOF on drop -> bridge exits
        });
        bridge_child = Some(child);
        println!(
            "[rx] Stage A bridge: render={} audio={}",
            args.render, args.audio
        );
        Some(tx)
    } else {
        None
    };

    // S1 owns a bounded ingress queue in addition to its per-track bounded
    // buffers. B1 never creates this task and keeps its original direct path.
    let ingress_drops = Arc::new(AtomicU64::new(0));
    let ingress_log_failed = Arc::new(AtomicU64::new(0));
    // Exactly one scheduler task exists: the common-timeline one for
    // S1/M1/S2/S2Eq, or the per-track pairing-free one for s3np. B1 creates
    // neither and keeps its original direct path. `scheduler_budget_us` is the
    // bounded shutdown drain, derived from whichever parameter set applies.
    let (s1_tx, mut s1_task, scheduler_budget_us) = if let Some(config) = s1_config {
        let capacity = config
            .max_objects_per_track
            .checked_mul(2)
            .context("S1 ingress capacity overflow")?;
        let (tx, rx) = mpsc::channel::<PlayoutObject>(capacity);
        let task = tokio::spawn(run_playout_scheduler(
            config,
            rx,
            logger.clone(),
            ftx.clone(),
            args.render,
            args.audio,
            // exp2 logging is only ever enabled for S1 among the arms that
            // run this scheduler (exp2_cli_config refuses M1/S2/S2Eq/S3r).
            exp2_shared.clone(),
            // `l2_output_config` admits only s1/s2/s3r among these arms; with
            // exp2 (S1) the recorder submits instead (`l2_release_hook` None).
            l2_release_hook.clone(),
            // The fault stamp stays on in both modes (Codex 155 P2).
            l2_output.as_ref().map(|output| output.fault_stamp()),
        ));
        println!(
            "[rx] S1 scheduler: D_play={}ms startup={}ms late={}ms policy={} objects/track={} span={}ms",
            config.d_play_us / 1_000,
            config.startup_timeout_us / 1_000,
            config.late_tolerance_us / 1_000,
            config.late_policy.as_str(),
            config.max_objects_per_track,
            config.max_span_us / 1_000,
        );
        let budget_us = config
            .d_play_us
            .saturating_add(config.max_span_us)
            .saturating_add(config.late_tolerance_us)
            .saturating_add(250_000);
        (Some(tx), Some(task), Some(budget_us))
    } else if let Some(config) = s3np_config {
        let capacity = config
            .max_objects_per_track
            .checked_mul(2)
            .context("s3np ingress capacity overflow")?;
        let (tx, rx) = mpsc::channel::<PlayoutObject>(capacity);
        let task = tokio::spawn(run_s3np_release_scheduler(
            config,
            rx,
            logger.clone(),
            ftx.clone(),
            args.render,
            args.audio,
        ));
        println!(
            "[rx] s3np per-track release: rule={} D_play={}ms late={}ms policy={} objects/track={} span={}ms",
            config.rule.as_str(),
            config.d_play_us / 1_000,
            config.late_tolerance_us / 1_000,
            config.late_policy.as_str(),
            config.max_objects_per_track,
            config.max_span_us / 1_000,
        );
        let budget_us = config
            .d_play_us
            .saturating_add(config.max_span_us)
            .saturating_add(config.late_tolerance_us)
            .saturating_add(250_000);
        (Some(tx), Some(task), Some(budget_us))
    } else {
        (None, None, None)
    };

    // Drain each wire track: parse header, log rx, (optionally) forward for
    // render/audio. Counters and wire stats are per LOGICAL track (0 == pc,
    // 1 == haptic); a "mixed" drain feeds both slots by header track_id.
    let counts: Vec<Arc<AtomicU64>> = (0..2).map(|_| Arc::new(AtomicU64::new(0))).collect();
    let wire_stats: Vec<Arc<Mutex<ReassemblyStats>>> = (0..2)
        .map(|_| Arc::new(Mutex::new(ReassemblyStats::default())))
        .collect();
    // Header-integrity counters (R3b). A mismatch means the rx log cannot be
    // trusted as a measurement, so it is counted, recorded, and exits non-zero.
    let bad_headers = Arc::new(AtomicU64::new(0));
    let mut drains = Vec::new();
    for (name, received_track) in received.into_iter() {
        let logger = logger.clone();
        let counts = counts.clone();
        let bad = bad_headers.clone();
        let ftx = ftx.clone();
        let s1_tx = s1_tx.clone();
        let exp2_shared = exp2_shared.clone();
        let exp2_tx = exp2_tx.clone();
        let exp2_failures = exp2_failures.clone();
        let ingress_drops = ingress_drops.clone();
        let ingress_log_failed = ingress_log_failed.clone();
        let wire_stats_out = wire_stats.clone();
        let l2_b1 = if args.arm == Arm::B1 { l2_release_hook.clone() } else { None };
        // exp2 + L2: the admitted object's bytes go to the recorder's L2 link.
        let exp2_l2_payloads = exp2_l2;
        // Every L2-enabled drain stamps its fatal conditions (FAILED track
        // end, malformed header, rx/drop log failure, closed scheduler) at
        // the moment they happen (registration §6-1). A fault stamp is not a
        // producer. `None` without L2.
        let l2_fault = l2_output.as_ref().map(|output| output.fault_stamp());
        // Logical slots this drain owns: its own for pc/haptic, both for mixed.
        let owned_slots: Vec<usize> = if name == SHARED_FIFO_TRACK {
            vec![0, 1]
        } else {
            vec![track_slot(name)]
        };
        let payload_mode = args.payload_mode;
        let chunk_bytes = args.chunk_bytes;
        let reassembly_max_pending_frames = args.reassembly_max_pending_frames;
        let reassembly_max_pending_bytes = args.reassembly_max_pending_bytes;
        let reassembly_max_age_us = args.reassembly_max_age_ms.saturating_mul(1_000);
        let (render, audio) = (args.render, args.audio);
        drains.push(tokio::spawn(async move {
            let mut reassembler = if payload_mode == PayloadMode::EqualChunk {
                match LogicalReassembler::new(
                    chunk_bytes,
                    reassembly_max_pending_frames,
                    reassembly_max_pending_bytes,
                    reassembly_max_age_us,
                ) {
                    Ok(value) => Some(value),
                    Err(e) => return (name, TrackEnd::Failed, format!("{e:#}")),
                }
            } else {
                None
            };
            // Warmup equal-chunk objects have their own bounded assembly
            // state. Mixing them into the measurement reassembler would make
            // lifecycle traffic change frames_completed/incomplete_frames.
            let mut warmup_reassembler = if payload_mode == PayloadMode::EqualChunk {
                match LogicalReassembler::new(
                    chunk_bytes,
                    reassembly_max_pending_frames,
                    reassembly_max_pending_bytes,
                    reassembly_max_age_us,
                ) {
                    Ok(value) => Some(value),
                    Err(e) => return (name, TrackEnd::Failed, format!("{e:#}")),
                }
            } else {
                None
            };
            let mut frame_stats = [ReassemblyStats::default(), ReassemblyStats::default()];
            // Inner future yields the raw ServeError so the ending can be
            // classified before the error is erased.
            let inner = async {
            let mut subgroups = match received_track.mode().await? {
                TrackReaderMode::Subgroups(s) => s,
                _ => return Err(DrainFail::NonSubgroup),
            };
            while let Some(mut sg) = subgroups.next().await? {
                while let Some(obj) = sg.read_next().await? {
                    let t = now_us(); // arrival = t_recv = t_play (L1)
                    // R3b: validate before logging. Anything that fails these
                    // checks is not a measurement, so it must not enter the
                    // rx log as if it were one.
                    let Some(h) = unpack_header(&obj) else {
                        eprintln!("[rx] {name}: object shorter than the {HDR}B header ({}B)", obj.len());
                        bad.fetch_add(1, Ordering::Relaxed);
                        stamp_static_fault(&l2_fault, || format!("malformed header on {name}"));
                        continue;
                    };
                    if h.version != VERSION {
                        eprintln!("[rx] {name}: header version {} != {VERSION}", h.version);
                        bad.fetch_add(1, Ordering::Relaxed);
                        stamp_static_fault(&l2_fault, || format!("malformed header on {name}"));
                        continue;
                    }
                    let Some(track) = demux_track(name, h.track_id) else {
                        eprintln!(
                            "[rx] {name}: header track '{}' does not match the subscribed track",
                            track_name(h.track_id)
                        );
                        bad.fetch_add(1, Ordering::Relaxed);
                        stamp_static_fault(&l2_fault, || format!("malformed header on {name}"));
                        continue;
                    };
                    let slot = track_slot(track);
                    let fwd = (track == "pc" && render) || (track == "haptic" && audio);
                    if obj.len() != HDR + h.payload_len as usize {
                        eprintln!(
                            "[rx] {name}: object length {} != {HDR} + declared payload_len {}",
                            obj.len(), h.payload_len
                        );
                        bad.fetch_add(1, Ordering::Relaxed);
                        stamp_static_fault(&l2_fault, || format!("malformed header on {name}"));
                        continue;
                    }
                    let warmup = is_warmup_seq(h.seq);
                    let selected_reassembler = if warmup {
                        warmup_reassembler.as_mut()
                    } else {
                        reassembler.as_mut()
                    };
                    let (h, logical_obj) = if let Some(r) = selected_reassembler {
                        let complete = match r.feed(h, &obj[HDR..], t) {
                            Ok(value) => value,
                            Err(e) => {
                                eprintln!("[rx] {name}: invalid equal-chunk object: {e:#}");
                                bad.fetch_add(1, Ordering::Relaxed);
                                stamp_static_fault(&l2_fault, || format!("malformed equal-chunk object on {name}"));
                                continue;
                            }
                        };
                        let Some(complete) = complete else {
                            continue;
                        };
                        let h = complete.header;
                        let packed = pack_header(
                            h.track_id, h.tier, h.seq, h.pts_us, h.event_id,
                            h.gen_ts_us, h.payload_len,
                        );
                        let mut logical = Vec::with_capacity(HDR + complete.payload.len());
                        logical.extend_from_slice(&packed);
                        logical.extend_from_slice(&complete.payload);
                        (h, Bytes::from(logical))
                    } else {
                        if !warmup {
                            frame_stats[slot].chunks_received += 1;
                            frame_stats[slot].frames_completed += 1;
                        }
                        (h, obj.clone())
                    };
                    if is_warmup_seq(h.seq) {
                        if logger.lock().unwrap().try_log_warmup_rx(
                            track, h.tier, h.seq, h.pts_us, h.event_id,
                            h.payload_len, h.gen_ts_us, t,
                        ).is_err() {
                            ingress_log_failed.fetch_add(1, Ordering::Relaxed);
                            stamp_static_fault(&l2_fault, || format!("warm-up rx log write failed on {name}"));
                        }
                        continue;
                    }
                    logger.lock().unwrap().log_rx(
                        track, h.tier, h.seq, h.pts_us, h.event_id, h.payload_len, t, t, h.gen_ts_us,
                    );
                    counts[slot].fetch_add(1, Ordering::Relaxed);
                    // Experiment 2: offer the object to the recorder (rx row;
                    // B1 release := t_recv; core arms -> exp2 ingress).
                    let exp2_slot = exp2_shared.as_ref().and_then(|exp2| {
                        let payload = exp2_l2_payloads.then(|| skew_moq::exp2_recorder::Exp2L2Payload {
                            bytes: logical_obj.clone(),
                            wire_track: None,
                        });
                        exp2_drain_admit(exp2, h, t, &exp2_failures, payload, l2_fault.as_ref())
                    });
                    if let (Some(slot), Some(tx), Some(exp2)) = (exp2_slot, &exp2_tx, &exp2_shared) {
                        let input = Exp2Input { modality: slot.0, index: slot.1, t_recv_us: t };
                        match tx.try_send(input) {
                            Ok(()) => {}
                            Err(mpsc::error::TrySendError::Full(_)) => {
                                exp2_drain_ingress_drop(exp2, slot, now_us().max(t), "ingress_queue_full", &exp2_failures, l2_fault.as_ref());
                            }
                            Err(mpsc::error::TrySendError::Closed(_)) => {
                                exp2_drain_ingress_drop(exp2, slot, now_us().max(t), "scheduler_closed", &exp2_failures, l2_fault.as_ref());
                                exp2_failures.fetch_add(1, Ordering::Relaxed);
                            }
                        }
                    }
                    if let Some(tx) = &s1_tx {
                        let scheduled = PlayoutObject {
                            header: h,
                            t_recv: t,
                            bytes: logical_obj.clone(),
                        };
                        match tx.try_send(scheduled) {
                            Ok(()) => {}
                            Err(mpsc::error::TrySendError::Full(scheduled)) => {
                                ingress_drops.fetch_add(1, Ordering::Relaxed);
                                let h = scheduled.header;
                                if let (Some(slot), Some(exp2)) = (exp2_slot, &exp2_shared) {
                                    exp2_drain_ingress_drop(exp2, slot, now_us().max(scheduled.t_recv), "ingress_queue_full", &exp2_failures, l2_fault.as_ref());
                                }
                                let logged = logger.lock().unwrap().try_log_drop(
                                    scheduled.track_name(), h.tier, h.seq, h.pts_us, h.event_id,
                                    now_us().max(scheduled.t_recv), "ingress_queue_full",
                                    // Never admitted to the scheduler, so no
                                    // deadline was ever evaluated for it.
                                    None,
                                );
                                if logged.is_err() {
                                    ingress_log_failed.fetch_add(1, Ordering::Relaxed);
                                    stamp_static_fault(&l2_fault, || format!("ingress drop log write failed on {name}"));
                                }
                            }
                            Err(mpsc::error::TrySendError::Closed(scheduled)) => {
                                // A closed scheduler while receive producers are
                                // live is an internal failure, not an expected
                                // capacity drop. Account the object and force a
                                // non-zero finalization result.
                                ingress_drops.fetch_add(1, Ordering::Relaxed);
                                let h = scheduled.header;
                                if let (Some(slot), Some(exp2)) = (exp2_slot, &exp2_shared) {
                                    exp2_drain_ingress_drop(exp2, slot, now_us().max(scheduled.t_recv), "scheduler_closed", &exp2_failures, l2_fault.as_ref());
                                }
                                let _ = logger.lock().unwrap().try_log_drop(
                                    scheduled.track_name(), h.tier, h.seq, h.pts_us, h.event_id,
                                    now_us().max(scheduled.t_recv), "scheduler_closed",
                                    None,
                                );
                                ingress_log_failed.fetch_add(1, Ordering::Relaxed);
                                stamp_static_fault(&l2_fault, || format!("scheduler closed while {name} was receiving"));
                            }
                        }
                    } else {
                        // B1 release point (1-D §3-1): B1 has no scheduler,
                        // so the rx row above (`t_play == t_recv`) IS the
                        // release. `l2_b1` is `Some` only for `--arm b1`; the
                        // S1 family passes through the same rx row but takes
                        // the scheduler branch above and submits at its own
                        // release in `dispatch_playout_actions`.
                        if let Some(l2) = &l2_b1 {
                            submit_l2_release(l2, &h, t, None, &logical_obj);
                        }
                        if fwd {
                            if let Some(tx) = &ftx {
                                let _ = tx.try_send(logical_obj); // drop-on-full (latest-wins-ish)
                            }
                        }
                    }
                }
            }
            Ok::<(), DrainFail>(())
            };
            // Reader exhausted cleanly == FIN. Otherwise classify the error;
            // only `Done` is a FIN, `Cancel`/`Closed` stay ambiguous.
            let result = inner.await;
            if let Some(r) = reassembler.as_mut() {
                // equal_chunk is separate-policy only: exactly one owned slot.
                r.finish();
                *wire_stats_out[owned_slots[0]].lock().unwrap() = r.stats.clone();
            } else {
                for &slot in &owned_slots {
                    *wire_stats_out[slot].lock().unwrap() = frame_stats[slot].clone();
                }
            }
            let ended = match result {
                Ok(()) => (name, TrackEnd::Fin, String::new()),
                Err(DrainFail::Serve(e)) => (name, classify_track_end(&e), format!("{e}")),
                Err(DrainFail::NonSubgroup) => (name, TrackEnd::Failed, "non-subgroup delivery".into()),
            };
            if ended.1 == TrackEnd::Failed {
                stamp_static_fault(&l2_fault, || format!("track {name} ended Failed: {}", ended.2));
            }
            ended
        }));
    }
    drop(ftx); // only the drain clones keep the channel open now
    drop(l2_submitter); // only the drain/scheduler clones submit from here on
    drop(l2_release_hook);

    // Wait for both drains to finish (tracks closed by publisher) or session
    // end / timeout.
    //
    // Errors here used to be discarded, so the receiver exited 0 no matter what
    // happened and a batch runner's "abort on non-zero exit" never fired on the
    // rx side. Each outcome is now classified and reported.
    let drain_fault = l2_output.as_ref().map(|output| output.fault_stamp());
    // exp2 + L2 only: the seal hand-over (T_cut). `None` in every other mode,
    // where `wait_rx_end` is exactly the historical three-branch `select!`
    // (Codex 156a P2: no disabled fourth branch, same tie-break).
    let mut exp2_cut = exp2_l2_cut_rx.map(|rx| Exp2CutHandoff { rx: Some(rx), rule: L2CloseRule::Exp2 });
    let drained = wait_rx_end(
        join_rx_drains(&mut drains, &drain_fault),
        &mut session_run,
        deadline,
        &mut l2_output,
        exp2_cut.as_mut(),
        &logger,
    )
    .await;

    // A cancelled select branch must not detach receiver tasks. Abort and join
    // any outstanding producer before closing the scheduler input.
    for drain in &drains {
        if !drain.is_finished() {
            drain.abort();
        }
    }
    for drain in &mut drains {
        if !drain.is_finished() {
            let _ = drain.await;
        }
    }
    drop(s1_tx);

    let mut scheduler_finalize_failed = false;
    let mut s1_stats = PlayoutStats::default();
    if let Some(mut task) = s1_task.take() {
        let budget_us = scheduler_budget_us.expect("a scheduler task has a shutdown budget");
        match tokio::time::timeout(Duration::from_micros(budget_us), &mut task).await {
            Ok(Ok(Ok(stats))) => s1_stats = stats,
            Ok(Ok(Err(e))) => {
                // The task itself already reported this to L2 when it
                // returned the error; this is only a fallback.
                note_l2_fault(l2_output.as_ref(), || format!("S1 scheduler failed: {e:#}"));
                eprintln!("[rx] S1 scheduler failed: {e:#}");
                scheduler_finalize_failed = true;
            }
            Ok(Err(e)) => {
                note_l2_fault(l2_output.as_ref(), || format!("S1 scheduler task join failed: {e}"));
                eprintln!("[rx] S1 scheduler task join failed: {e}");
                scheduler_finalize_failed = true;
            }
            Err(_) => {
                note_l2_fault(l2_output.as_ref(), || {
                    format!("S1 scheduler shutdown exceeded {budget_us}us")
                });
                eprintln!("[rx] S1 scheduler shutdown exceeded {budget_us}us");
                task.abort();
                let _ = task.await;
                scheduler_finalize_failed = true;
            }
        }
    }

    // Experiment 2: the S1 task (if any) is gone, so the housekeeping tick
    // may seal; then wait for the sentinel at H + G_report, bounded by
    // --max-duration. A missing sentinel fails the run (exit code) and leaves
    // the exp2 JSONL instrumentation-invalid by construction.
    exp2_s1_done.store(true, Ordering::Release);
    drop(exp2_tx);
    let mut exp2_outcome: Option<String> = None;
    if let Some(mut task) = exp2_task.take() {
        // exp2 + L2: the seal hand-over is still served here (the reception
        // wait above may have ended before the seal, Codex 156a P2).
        let result = wait_exp2_task(&mut task, deadline, &mut l2_output, exp2_cut.as_mut(), &logger).await;
        let failed = match result {
            Ok(Ok(Ok(()))) => None,
            Ok(Ok(Err(e))) => Some(format!("exp2 recorder failed: {e:#}")),
            Ok(Err(e)) => Some(format!("exp2 recorder task join failed: {e}")),
            Err(_) => {
                task.abort();
                let _ = task.await;
                Some("exp2 recorder did not reach H + G_report before --max-duration".to_string())
            }
        };
        let not_ready = exp2_failures.load(Ordering::Relaxed);
        exp2_outcome = Some(match (&failed, not_ready) {
            (None, 0) => "ok".to_string(),
            (Some(f), _) => f.clone(),
            (None, n) => format!("exp2 drain-side failures: {n}"),
        });
        if exp2_outcome.as_deref() != Some("ok") {
            // L2 (registration §6-1): stamped before the stderr write below.
            note_l2_fault(l2_output.as_ref(), || {
                exp2_outcome.clone().unwrap_or_default()
            });
            eprintln!("[rx] {}", exp2_outcome.as_deref().unwrap_or_default());
            scheduler_finalize_failed = true;
        }
    }
    // Experiment 2 + L2: the recorder's L2 link holds a submitter clone until
    // it is detached, which `L2Output::finish` below requires (no live
    // producer); its counters go to the rx log (the exp2 JSONL schema stays
    // pinned).
    if exp2_l2 {
        // A cut sent before an abort/timeout of the task is still applied;
        // then a SEALED run without its T_cut close is a receiver fault
        // (fail closed) instead of a silent relative close (Codex 156a P2).
        if let Some(cut) = exp2_cut.as_mut() {
            cut.poll_now(&mut l2_output, &logger);
        }
        let sealed = exp2_shared.as_ref().is_some_and(|shared| {
            shared.lock().ok().is_some_and(|guard| guard.as_ref().is_some_and(|r| r.is_sealed()))
        });
        exp2_l2_require_close_at_cut(sealed, l2_output.as_ref());
        // Normally the exp2 task detached the link at the seal; this only
        // catches a run that never sealed (the L2 close then falls back to
        // `finish` below, with the 1-D relative deadline — such a run has
        // already failed through its exp2 outcome) or a sealed run whose
        // hand-over failed (a receiver fault just above).
        let detached = exp2_shared
            .as_ref()
            .and_then(|shared| shared.lock().ok().and_then(|mut guard| guard.as_mut().and_then(|r| r.detach_l2())));
        if detached.is_some() {
            log_exp2_l2_link(&logger, detached.as_ref(), None)?;
        }
    }

    let n_pc = counts[0].load(Ordering::Relaxed);
    let n_hap = counts[1].load(Ordering::Relaxed);
    let pc_wire = wire_stats[0].lock().unwrap().clone();
    let hap_wire = wire_stats[1].lock().unwrap().clone();

    let session_already_joined = matches!(&drained, Drained::SessionArm(_));
    let mut reports_out: Vec<DrainReport> = Vec::new();
    let (ending, detail) = match drained {
        Drained::Timeout => (
            RxEnding::Timeout,
            format!("rule=max_duration max_duration={}", args.max_duration),
        ),
        Drained::SessionArm(d) => (RxEnding::SessionEnded, format!("rule=session_arm {d}")),
        Drained::Ends(ends) => {
            // A `Cancelled` drain can finish fractionally before the session
            // task resolves, which is exactly how a relay death used to be
            // reported as normal. Give the session a bounded moment to settle
            // before deciding, then consult it explicitly.
            let ambiguous = ends.iter().any(|(_, e, _)| *e == TrackEnd::Cancelled);
            if ambiguous {
                let grace = tokio::time::Instant::now() + Duration::from_millis(500);
                while !session_run.is_finished() && tokio::time::Instant::now() < grace {
                    tokio::time::sleep(Duration::from_millis(20)).await;
                }
            }
            let reports = expand_reports(ends, n_pc, n_hap, &args);
            for r in &reports {
                println!(
                    "[rx] track {}: end={:?} received={} expected={:?} {}",
                    r.name, r.end, r.received, r.expected, r.detail
                );
            }
            // A FIN carrying less than the design quantity cannot be
            // adjudicated here (lossy link vs. publisher that died early look
            // identical), but it must not pass silently either.
            for r in &reports {
                if r.end == TrackEnd::Fin && r.complete() == Some(false) {
                    eprintln!(
                        "[rx] WARNING: {} FINed with {}/{} objects — check the tx log before using this run",
                        r.name, r.received, r.expected.unwrap_or(0)
                    );
                }
            }
            let verdict = classify_ending_with_timeout(
                &reports,
                session_run.is_finished(),
                (matches!(args.arm, Arm::S2 | Arm::S2Eq | Arm::S3np | Arm::S3r)
                    || args.arm.is_exp2_core())
                    && args.pc_delivery_timeout_ms.is_some(),
            );
            reports_out = reports;
            verdict
        }
    };
    // L2 (1-D §11-7 M2 work order (7), Codex 107): the ending is classified
    // at this point, so a not-yet-reported abnormal ending (or malformed
    // headers, each already stamped where its drain counted it) is the
    // receiver's first fatal error — stamped NOW, before any stdout/stderr
    // write below. `note_l2_fault` keeps the earliest stamp. Without L2
    // nothing here runs.
    let n_bad = bad_headers.load(Ordering::Relaxed);
    if ending != RxEnding::Normal {
        note_l2_fault(l2_output.as_ref(), || {
            format!("abnormal ending: {} ({detail})", ending.as_str())
        });
    }
    if n_bad > 0 {
        note_l2_fault(l2_output.as_ref(), || format!("{n_bad} malformed header(s)"));
    }
    if ending == RxEnding::Normal {
        println!("[rx] tracks closed");
    } else {
        eprintln!("[rx] abnormal ending: {} ({detail})", ending.as_str());
    }

    let _ = &sub_handles; // keep subscriptions alive until here
    if n_bad > 0 {
        eprintln!("[rx] {n_bad} object(s) failed header validation and were NOT logged");
    }

    // L2: every submitter clone is gone (drains joined, scheduler task joined
    // or aborted), so close the output stage now — before the rx shutdown
    // rows and every `process::exit` below, which would skip it. An L2
    // integrity failure is judged from the L2 file (sentinel / its absence);
    // it changes neither the rx log nor the exit code, whose meaning the
    // batch driver owns. Without L2 nothing here runs.
    if let Some(output) = l2_output.take() {
        match finish_l2_output(output).await {
            // exp2 + L2 only: the lane end instants (Codex 156a P1-2).
            Ok(summary) if exp2_l2 => log_exp2_l2_finish(&logger, &summary),
            Ok(_) => {}
            Err(e) => eprintln!("[rx] L2 output stage failed to close: {e:#}"),
        }
    }

    // Same record convention as the sender, so the analyzer can classify a run
    // from the rx log alone. Write errors are propagated: a run whose ending
    // never reached disk must not exit 0.
    let mut record_io_failed =
        scheduler_finalize_failed || ingress_log_failed.load(Ordering::Relaxed) > 0;
    {
        let mut lg = match logger.lock() {
            Ok(g) => g,
            Err(poisoned) => poisoned.into_inner(),
        };
        if lg
            .try_log_info(&format!(
                "\"recv_pc\":{n_pc},\"recv_haptic\":{n_hap},\"bad_headers\":{n_bad},\"pc_chunks_received\":{},\"haptic_chunks_received\":{},\"frames_completed\":{},\"incomplete_frames\":{},\"duplicate_chunks\":{},\"invalid_chunks\":{},\"reassembly_peak_frames\":{},\"reassembly_peak_bytes\":{},\"s1_released\":{},\"s1_dropped\":{},\"s1_ingress_dropped\":{},\"s1_bridge_observer_dropped\":{},\"s1_negative_lateness\":{}",
                pc_wire.chunks_received,
                hap_wire.chunks_received,
                pc_wire.frames_completed + hap_wire.frames_completed,
                pc_wire.incomplete_frames + hap_wire.incomplete_frames,
                pc_wire.duplicate_chunks + hap_wire.duplicate_chunks,
                pc_wire.invalid_chunks + hap_wire.invalid_chunks,
                pc_wire.peak_frames.max(hap_wire.peak_frames),
                pc_wire.peak_bytes.max(hap_wire.peak_bytes),
                s1_stats.released,
                s1_stats.dropped,
                ingress_drops.load(Ordering::Relaxed),
                s1_stats.bridge_observer_dropped,
                s1_stats.negative_lateness,
            ))
            .is_err()
        {
            record_io_failed = true;
        }
        if lg
            .try_log_info(&format!(
                "\"event\":\"shutdown\",\"ending\":\"{}\",\"exit_code\":{},\"bad_headers\":{},\"subscribe_retries\":{},\"subscribe_wait_ms\":{},\"tracks\":{},\"detail\":\"{}\"",
                ending.as_str(),
                ending.exit_code(),
                n_bad,
                sub_stats.retries,
                sub_stats.waited_ms,
                tracks_json(&reports_out),
                json_escape(&detail)
            ))
            .is_err()
        {
            record_io_failed = true;
        }
        if let Some(outcome) = &exp2_outcome {
            if lg
                .try_log_info(&format!(
                    "\"event\":\"exp2_result\",\"outcome\":\"{}\"",
                    json_escape(outcome)
                ))
                .is_err()
            {
                record_io_failed = true;
            }
        }
        if lg.try_flush().is_err() {
            record_io_failed = true;
        }
    }

    session_run.abort();
    if let Some(trace) = receive_trace {
        // Trace-only teardown: let receive scopes emit interruption on cancellation.
        // A consumed select result must never be polled twice. The sealed trace
        // remains a callback interval, not a claim of whole-runtime quiescence.
        if !session_already_joined {
            match tokio::time::timeout(Duration::from_secs(2), &mut session_run).await {
                Ok(Ok(_)) => {},
                Ok(Err(error)) if error.is_cancelled() => {},
                _ => record_io_failed = true,
            }
        }
        if let Err(error) = trace.finish(ending.as_str()) {
            eprintln!("[rx] receive trace finalize failed: {error:#}");
            record_io_failed = true;
        }
    }
    // Let the Stage A bridge flush its final frame counts, then reap it.
    if let Some(mut child) = bridge_child {
        tokio::time::sleep(Duration::from_millis(500)).await;
        let _ = child.start_kill();
        let _ = child.wait().await;
    }
    println!(
        "[rx] done ({}): pc={n_pc} haptic={n_hap} -> {}",
        ending.as_str(),
        args.out.display()
    );

    if record_io_failed {
        eprintln!(
            "[rx] FATAL: could not write the shutdown record; exiting {EXIT_FINALIZE_FAILED}"
        );
        std::process::exit(EXIT_FINALIZE_FAILED);
    }
    if ending != RxEnding::Normal {
        std::process::exit(ending.exit_code());
    }
    // Header integrity outranks a nominally normal ending: a run that carried
    // malformed objects is not a valid measurement even if the tracks FINed.
    if n_bad > 0 {
        eprintln!("[rx] FATAL: {n_bad} malformed header(s); exiting {EXIT_RX_HEADER_INVALID}");
        std::process::exit(EXIT_RX_HEADER_INVALID);
    }
    Ok(())
}

// ---------------------------------------------------------------------------
// Registration §7-1: the L2 equipment calibration workload (`--arm calibration`).
//
// Decision 3 (2026-10-25): rx + L2 only, no exp2 JSONL, D_cal a registration
// slot, a calibration-only report window W_cal (G_report,L2 comes out of the
// calibration). Its own receiver function, so the 1-D and exp2 paths are not
// touched: connect, subscribe both static tracks, drain (rx rows), and hand
// every complete object to the fixed-delay scheduler task (`cal_playout`),
// which submits each on-time object to the L2 output stage at its release.
// ---------------------------------------------------------------------------

/// Validated calibration options.
#[derive(Debug, Clone)]
struct CalCli {
    d_cal_us: u64,
    /// W_cal: the calibration-only report window (`--l2-report-window-ms`).
    w_cal_us: u64,
    batch_id: String,
    phase_control: PathBuf,
    run_id: String,
    topology: Topology,
    representation: Representation,
    test_mode: bool,
}

/// Calibration ingress bound (the S1/exp2 bound, 2 × 4096 > 4,800 objects).
const CAL_INGRESS_CAPACITY: usize = 2 * 4096;

fn calibration_config(args: &Args) -> Result<Option<CalCli>> {
    if args.arm != Arm::Calibration {
        if args.cal_d_play_us.is_some() || args.cal_test_mode {
            bail!("--cal-d-play-us/--cal-test-mode require --arm calibration");
        }
        return Ok(None);
    }
    let d_cal_us = args.cal_d_play_us.context(
        "--arm calibration requires --cal-d-play-us (D_cal, a registration slot; no default)",
    )?;
    if d_cal_us == 0 {
        bail!("--cal-d-play-us must be positive");
    }
    if args.l2_sink == L2SinkArg::None {
        bail!("--arm calibration requires an --l2-sink other than none (the output path is what is calibrated)");
    }
    let w_cal_ms = args.l2_report_window_ms.context(
        "--arm calibration requires --l2-report-window-ms (= W_cal, the calibration-only report window; no default)",
    )?;
    if w_cal_ms == 0 {
        bail!("--l2-report-window-ms must be positive");
    }
    let (Some(batch_id), Some(phase_control)) = (args.batch_id.clone(), args.phase_control.clone()) else {
        bail!("--arm calibration requires --batch-id and --phase-control (the PhaseControl t0)");
    };
    if args.exp2_out.is_some()
        || args.opportunities.is_some()
        || args.exp2_meta.is_some()
        || args.delta_max_us.is_some()
        || args.exp2_sender_wire.is_some()
        || args.exp2_test_mode
        || args.exp2_test_force_hc_at_ms.is_some()
        || args.s3_producer_shutdown_timeout_ms.is_some()
    {
        bail!("--arm calibration writes no exp2 JSONL: the exp2 recorder options are refused");
    }
    if args.tracks != RxTrackSel::Both || args.queue_policy != QueuePolicy::Separate {
        bail!("--arm calibration requires --tracks both and --queue-policy separate");
    }
    if args.payload_mode != PayloadMode::Frame {
        bail!("--arm calibration requires --payload-mode frame");
    }
    if args.render || args.audio {
        bail!("--arm calibration submits to the L2 output stage only; --render/--audio are refused");
    }
    use skew_moq::exp2_recorder::{HAPTIC_RATE_HZ, PC_RATE_HZ, RUN_DURATION_US};
    if args.pc_rate_hz != PC_RATE_HZ || args.haptic_rate_hz != HAPTIC_RATE_HZ {
        bail!("--arm calibration plays the registered plan: --pc-rate-hz {PC_RATE_HZ} --haptic-rate-hz {HAPTIC_RATE_HZ}");
    }
    let duration_us = duration_us_exact(
        args.duration_s
            .context("--arm calibration requires --duration-s 40 (the registered plan)")?,
    )?;
    if duration_us != RUN_DURATION_US {
        bail!("--arm calibration plays the registered {RUN_DURATION_US} us plan, not {duration_us} us");
    }
    Ok(Some(CalCli {
        d_cal_us,
        w_cal_us: ms_to_us(w_cal_ms, "l2-report-window-ms")?,
        batch_id,
        phase_control,
        run_id: args.run_id.clone(),
        topology: args.topology,
        representation: args.representation,
        test_mode: args.cal_test_mode,
    }))
}

fn log_cal_info(logger: &Arc<Mutex<JsonlLogger>>, body: &str) -> Result<()> {
    logger
        .lock()
        .map_err(|_| anyhow::anyhow!("RX logger poisoned"))?
        .try_log_info(body)
        .context("calibration rx row not written")
}

/// The static part of the calibration meta (written before connecting).
fn cal_meta_body(cal: &CalCli) -> String {
    use skew_moq::cal_playout::{
        CAL_H_RULE, CAL_LATE_RULE, CAL_PLAN_SOURCE, CAL_RELEASE_TIE_RULE, CAL_SEAL_EXECUTION_DELAY_US,
    };
    use skew_moq::exp2_recorder::{EXP2_CONTRACT_VERSION, EXP2_METRIC_SCHEMA_VERSION, N_HAPTIC, N_PC};
    // The generation tags bind the calibration rows to the same contract /
    // schema generation as the exp2 runs (stage-2 E4: one frozen generation).
    format!(
        "\"event\":\"cal_meta\",\"contract\":\"{EXP2_CONTRACT_VERSION}\",\"metric_schema_version\":\"{EXP2_METRIC_SCHEMA_VERSION}\",\"mode\":\"calibration\",\"registration\":\"§7-1 L2 equipment calibration (no method)\",\"d_cal_us\":{},\"w_cal_us\":{},\"w_cal_is_slot\":false,\"representation\":\"{}\",\"topology\":\"{}\",\"n_pc\":{N_PC},\"n_haptic\":{N_HAPTIC},\"plan\":\"{}\",\"release_rule\":\"due_us = t0 + pts + D_cal; t_release_us = the actual dispatch instant (>= due_us), the L2 submit's t_release_us\",\"tie_rule\":\"{}\",\"late_rule\":\"{}\",\"h_rule\":\"{}\",\"seal_execution_delay_us\":{CAL_SEAL_EXECUTION_DELAY_US},\"close_rule\":\"absolute close deadline H_cal + W_cal (start_close_until)\",\"exp2_jsonl\":false,\"cal_test_mode\":{},\"scientific_eligible\":{}",
        cal.d_cal_us,
        cal.w_cal_us,
        cal.representation.as_str(),
        cal.topology.as_str(),
        json_escape(CAL_PLAN_SOURCE),
        json_escape(CAL_RELEASE_TIE_RULE),
        json_escape(CAL_LATE_RULE),
        json_escape(CAL_H_RULE),
        cal.test_mode,
        !cal.test_mode,
    )
}

/// Outer-channel submit accounting of the calibration release rows (the
/// exp2 link counter names; the ALSA-internal queue-full stage is in the L2
/// file, `lanes.haptic.queue_full_discards`).
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
struct CalSubmitCounts {
    submit_attempted: u64,
    submit_accepted: u64,
    discarded_before_submit: u64,
    refused_after_close: u64,
    refused_sink_gone: u64,
}

impl CalSubmitCounts {
    fn note(&mut self, outcome: skew_moq::l2_output::L2SubmitOutcome) {
        use skew_moq::l2_output::L2SubmitOutcome;
        self.submit_attempted += 1;
        match outcome {
            L2SubmitOutcome::Submitted => self.submit_accepted += 1,
            L2SubmitOutcome::QueueFull => self.discarded_before_submit += 1,
            L2SubmitOutcome::AfterClose => self.refused_after_close += 1,
            L2SubmitOutcome::SinkGone => self.refused_sink_gone += 1,
        }
    }
}

/// What the calibration task reports to main.
#[derive(Debug, Clone, Default)]
struct CalReport {
    stats: skew_moq::cal_playout::CalStats,
    submits: CalSubmitCounts,
    max_release_lateness_us: u64,
    sealed: bool,
}

fn cal_identity_fields(m: skew_moq::exp2_playout::Modality, h: &Header) -> String {
    format!(
        "\"track\":\"{}\",\"tier\":{},\"seq\":{},\"pts_us\":{},\"event_id\":{}",
        m.as_str(),
        h.tier,
        h.seq,
        h.pts_us,
        h.event_id
    )
}

/// Release one due object: the rx `cal_release` row (written first, as the
/// exp2 recorder writes its release row before the submit), then the L2
/// submit with the same `t_release_us` (the actual dispatch instant).
fn cal_release(
    object: skew_moq::cal_playout::CalObject,
    logger: &Arc<Mutex<JsonlLogger>>,
    submitter: Option<&skew_moq::l2_output::L2Submitter>,
    report: &mut CalReport,
) -> Result<()> {
    use skew_moq::l2_output::{L2Identity, L2Modality};
    let t_release_us = now_us().max(object.due_us);
    report.max_release_lateness_us = report.max_release_lateness_us.max(t_release_us - object.due_us);
    log_cal_info(
        logger,
        &format!(
            "\"event\":\"cal_release\",{},\"due_us\":{},\"t_release_us\":{t_release_us},\"t_recv_us\":{},\"gen_ts_us\":{}",
            cal_identity_fields(object.modality, &object.header),
            object.due_us,
            object.t_recv_us,
            object.header.gen_ts_us,
        ),
    )?;
    let submitter = submitter.context("a calibration release after the seal")?;
    let h = object.header;
    let identity = L2Identity {
        modality: match object.modality {
            skew_moq::exp2_playout::Modality::Pc => L2Modality::Pc,
            skew_moq::exp2_playout::Modality::Haptic => L2Modality::Haptic,
        },
        tier: h.tier,
        seq: h.seq,
        pts_us: h.pts_us,
        event_id: h.event_id,
        route: None,
    };
    let payload = (object.bytes.len() >= HDR).then(|| object.bytes.slice(HDR..));
    report.submits.note(submitter.submit_payload(identity, t_release_us, payload));
    Ok(())
}

fn cal_arrival_row(
    arrival: skew_moq::cal_playout::CalArrival,
    header: &Header,
    t_recv_us: u64,
) -> Option<String> {
    use skew_moq::cal_playout::CalArrival;
    let track = track_name(header.track_id);
    let identity = format!(
        "\"track\":\"{track}\",\"tier\":{},\"seq\":{},\"pts_us\":{},\"event_id\":{}",
        header.tier, header.seq, header.pts_us, header.event_id
    );
    match arrival {
        CalArrival::Held { .. } => None,
        CalArrival::Late { due_us, .. } => Some(format!(
            "\"event\":\"cal_late\",{identity},\"due_us\":{due_us},\"t_recv_us\":{t_recv_us},\"late_by_us\":{},\"submitted\":false",
            t_recv_us - due_us
        )),
        CalArrival::AfterSeal { due_us, .. } => Some(format!(
            "\"event\":\"cal_diagnostic\",\"kind\":\"after_seal\",{identity},\"due_us\":{due_us},\"t_recv_us\":{t_recv_us},\"submitted\":false"
        )),
        CalArrival::Duplicate { .. } => Some(format!(
            "\"event\":\"cal_diagnostic\",\"kind\":\"duplicate\",{identity},\"t_recv_us\":{t_recv_us},\"submitted\":false"
        )),
        CalArrival::IdentityMismatch { .. } => Some(format!(
            "\"event\":\"cal_diagnostic\",\"kind\":\"identity_mismatch\",{identity},\"t_recv_us\":{t_recv_us},\"submitted\":false"
        )),
        CalArrival::Orphan => Some(format!(
            "\"event\":\"cal_diagnostic\",\"kind\":\"orphan\",{identity},\"t_recv_us\":{t_recv_us},\"submitted\":false"
        )),
    }
}

/// Classify one ingress object (its late / diagnostic row, if any).
fn cal_admit(
    sched: &mut skew_moq::cal_playout::CalScheduler,
    object: PlayoutObject,
    logger: &Arc<Mutex<JsonlLogger>>,
) -> Result<()> {
    let (header, t_recv) = (object.header, object.t_recv);
    let arrival = sched.arrive(header, t_recv, object.bytes);
    if let Some(row) = cal_arrival_row(arrival, &header, t_recv) {
        log_cal_info(logger, &row)?;
    }
    Ok(())
}

/// The calibration scheduler task. Errors are stamped as L2 receiver faults
/// at the moment the task returns them (fail closed).
#[allow(clippy::too_many_arguments)]
async fn run_cal_task(
    cal: CalCli,
    input: mpsc::Receiver<PlayoutObject>,
    logger: Arc<Mutex<JsonlLogger>>,
    submitter: skew_moq::l2_output::L2Submitter,
    fault: Option<skew_moq::l2_output::L2FaultStamp>,
    cut: tokio::sync::oneshot::Sender<Exp2L2Cut>,
    sealed: Arc<AtomicBool>,
) -> Result<CalReport> {
    let result = run_cal_task_body(cal, input, logger, submitter, cut, sealed).await;
    if let Err(error) = &result {
        stamp_static_fault(&fault, || format!("calibration scheduler failed: {error:#}"));
    }
    result
}

async fn run_cal_task_body(
    cal: CalCli,
    input: mpsc::Receiver<PlayoutObject>,
    logger: Arc<Mutex<JsonlLogger>>,
    submitter: skew_moq::l2_output::L2Submitter,
    cut: tokio::sync::oneshot::Sender<Exp2L2Cut>,
    sealed: Arc<AtomicBool>,
) -> Result<CalReport> {
    use skew_moq::cal_playout::{CalConfig, CalPlan, CalScheduler};
    let phase = skew_moq::phase::wait_phase_control(
        cal.phase_control.clone(),
        &cal.batch_id,
        &cal.run_id,
        exp2_phase_arm(cal.topology),
        EXP2_PHASE_WAIT,
    )
    .await
    .context("calibration: read the PhaseControl t0")?;
    let sched = CalScheduler::new(
        CalConfig { t0_us: phase.t0_us, d_cal_us: cal.d_cal_us },
        CalPlan::registered(),
    )
    .map_err(anyhow::Error::msg)?;
    let t_cut_us = sched
        .h_cal_us()
        .checked_add(cal.w_cal_us)
        .context("H_cal + W_cal overflows u64")?;
    log_cal_info(
        &logger,
        &format!(
            "\"event\":\"cal_schedule\",\"t0_us\":{},\"d_cal_us\":{},\"h_cal_us\":{},\"seal_at_us\":{},\"w_cal_us\":{},\"close_deadline_us\":{t_cut_us},\"phase_sha256\":\"{}\"",
            phase.t0_us,
            cal.d_cal_us,
            sched.h_cal_us(),
            sched.seal_at_us(),
            cal.w_cal_us,
            phase.digest(),
        ),
    )?;
    cal_run_schedule(sched, t_cut_us, input, logger, submitter, cut, sealed).await
}

/// The calibration schedule from the first arrival to the seal and the end
/// of the input: arrivals are classified (late/diagnostic rows), every due
/// object is released at its due (actual dispatch instant, never earlier),
/// the seal writes the `missing` rows and `cal_l2_link`, drops the
/// submitter and hands `H_cal + W_cal` over to main.
async fn cal_run_schedule(
    mut sched: skew_moq::cal_playout::CalScheduler,
    t_cut_us: u64,
    mut input: mpsc::Receiver<PlayoutObject>,
    logger: Arc<Mutex<JsonlLogger>>,
    submitter: skew_moq::l2_output::L2Submitter,
    cut: tokio::sync::oneshot::Sender<Exp2L2Cut>,
    sealed: Arc<AtomicBool>,
) -> Result<CalReport> {
    let mut report = CalReport::default();
    let mut submitter = Some(submitter);
    let mut cut = Some(cut);
    let mut open = true;
    loop {
        if sched.is_sealed() && !open {
            break;
        }
        let wake = sched.next_wakeup_us();
        tokio::select! {
            message = input.recv(), if open => match message {
                Some(object) => cal_admit(&mut sched, object, &logger)?,
                None => open = false,
            },
            _ = tokio::time::sleep(Duration::from_micros(wake.unwrap_or(0).saturating_sub(now_us()))),
                if wake.is_some() => {}
        }
        // Codex 158a P2: admit EVERY ingress message already queued before
        // anything is released, so the tie order (due, pc before haptic,
        // index) holds among all objects the scheduler holds at the release.
        // An object still between its drain stamp and the channel is outside
        // that order (`CAL_RELEASE_TIE_RULE`).
        while open {
            match input.try_recv() {
                Ok(object) => cal_admit(&mut sched, object, &logger)?,
                Err(mpsc::error::TryRecvError::Empty) => break,
                Err(mpsc::error::TryRecvError::Disconnected) => open = false,
            }
        }
        if sched.is_sealed() {
            continue;
        }
        let now = now_us();
        if now >= sched.seal_at_us() {
            let (released, missing) = sched.seal(now).map_err(anyhow::Error::msg)?;
            for object in released {
                cal_release(object, &logger, submitter.as_ref(), &mut report)?;
            }
            for slot in missing {
                log_cal_info(
                    &logger,
                    &format!(
                        "\"event\":\"cal_missing\",\"track\":\"{}\",\"pts_us\":{},\"event_id\":{},\"due_us\":{},\"submitted\":false",
                        slot.modality.as_str(),
                        sched.plan().pts(slot.modality, slot.index),
                        sched.plan().event_id(slot.modality, slot.index),
                        slot.due_us,
                    ),
                )?;
            }
            anyhow::ensure!(sched.all_terminal(), "a calibration slot has no terminal after the seal");
            // Sealed: no release (and so no submit) can follow. The submitter
            // goes (L2 finish needs no live producer), the accounting row is
            // written, and main starts the close at H_cal + W_cal.
            drop(submitter.take());
            sealed.store(true, Ordering::Release);
            report.sealed = true;
            report.stats = sched.stats().clone();
            let detached_at_us = now_us();
            let s = &report.stats;
            let c = report.submits;
            log_cal_info(
                &logger,
                &format!(
                    "\"event\":\"cal_l2_link\",\"detached\":\"after_seal\",\"detached_at_us\":{detached_at_us},\"t_cut_us\":{t_cut_us},\"submit_attempted\":{},\"submit_accepted\":{},\"discarded_before_submit\":{},\"refused_after_close\":{},\"refused_sink_gone\":{},\"released\":{},\"late\":{},\"missing\":{},\"after_seal\":{},\"duplicate\":{},\"identity_mismatch\":{},\"orphan\":{},\"arrivals\":{},\"max_release_lateness_us\":{}",
                    c.submit_attempted,
                    c.submit_accepted,
                    c.discarded_before_submit,
                    c.refused_after_close,
                    c.refused_sink_gone,
                    s.released,
                    s.late,
                    s.missing,
                    s.after_seal,
                    s.duplicate,
                    s.identity_mismatch,
                    s.orphan,
                    s.arrivals,
                    report.max_release_lateness_us,
                ),
            )?;
            if let Some(tx) = cut.take() {
                // main may already be gone (fail closed there); nothing to do.
                let _ = tx.send(Exp2L2Cut { t_cut_us, detached_at_us });
            }
        } else {
            for object in sched.take_due(now) {
                cal_release(object, &logger, submitter.as_ref(), &mut report)?;
            }
        }
    }
    report.stats = sched.stats().clone();
    Ok(report)
}

/// `--arm calibration`: the whole receiver (registration §7-1).
async fn run_calibration_receiver(
    args: &Args,
    cal: CalCli,
    logger: Arc<Mutex<JsonlLogger>>,
) -> Result<()> {
    log_cal_info(&logger, &cal_meta_body(&cal))?;
    let mut l2_output = start_l2_output_at(args, &logger, "before_session")?;
    let output = l2_output.as_ref().context("--arm calibration requires the L2 output stage")?;
    let submitter = output.submitter();
    let fault = Some(output.fault_stamp());

    let (cal_tx, cal_rx) = mpsc::channel::<PlayoutObject>(CAL_INGRESS_CAPACITY);
    let (cut_tx, cut_rx) = tokio::sync::oneshot::channel::<Exp2L2Cut>();
    let sealed = Arc::new(AtomicBool::new(false));
    let mut cal_task = tokio::spawn(run_cal_task(
        cal.clone(),
        cal_rx,
        logger.clone(),
        submitter,
        fault.clone(),
        cut_tx,
        sealed.clone(),
    ));

    let (sess, tp) = establish(args).await?;
    let (session, mut subscriber) = session_handshake(args, sess, tp).await?;
    let mut session_run = tokio::spawn(session.run());
    let namespace = TrackNamespace::from_utf8_path(&args.run_id);
    let names = args.queue_policy.wire_tracks();
    let _announce_guard: Option<PublishedNamespace> = if args.listen.is_some() {
        Some(
            ack_published_namespace(&mut subscriber, &namespace, args.subscribe_timeout)
                .await
                .context("직결 토폴로지 announce 응답")?,
        )
    } else {
        None
    };

    // The static subscribe loop (as `receiver_main`), without any SUBSCRIBE
    // parameter: calibration requests no DELIVERY_TIMEOUT.
    let deadline = tokio::time::Instant::now() + Duration::from_secs_f64(args.max_duration);
    let sub_started = tokio::time::Instant::now();
    let sub_deadline = sub_started + Duration::from_secs_f64(args.subscribe_timeout);
    let mut sub_stats = SubscribeStats::default();
    let (received, sub_handles, _keep_reader) = 'outer: loop {
        let (mut sub_tracks, _req, mut sub_reader) = Tracks::new(namespace.clone()).produce();
        let mut this_recv = Vec::new();
        let mut this_handles = Vec::new();
        let mut fatal: Option<anyhow::Error> = None;
        let mut ok = true;
        for &name in names {
            let Some(tw) = sub_tracks.create(name) else {
                ok = false;
                break;
            };
            let Some(rr) = sub_reader.get_track_reader(&namespace, name) else {
                ok = false;
                break;
            };
            match subscriber.subscribe_open_with_params(tw, KeyValuePairs::default()).await {
                Ok(h) => {
                    this_handles.push(h);
                    this_recv.push((name, rr));
                }
                Err(e) if is_retryable_subscribe_error(&e) => {
                    ok = false;
                    break;
                }
                Err(e) => {
                    fatal = Some(anyhow::anyhow!("subscribe {name} failed: {e}"));
                    ok = false;
                    break;
                }
            }
        }
        if let Some(e) = fatal {
            return Err(e);
        }
        if ok {
            sub_stats.waited_ms = sub_started.elapsed().as_millis() as u64;
            break 'outer (this_recv, this_handles, sub_reader);
        }
        if tokio::time::Instant::now() >= sub_deadline {
            bail!(
                "could not subscribe within {}s ({} retries; publisher never announced?)",
                args.subscribe_timeout,
                sub_stats.retries
            );
        }
        if session_run.is_finished() {
            bail!("session ended before subscribe succeeded");
        }
        sub_stats.retries += 1;
        tokio::time::sleep(Duration::from_millis(args.subscribe_retry_ms)).await;
    };
    println!("[rx] calibration: subscribed {} on {}", names.join("+"), args.run_id);
    let mut readiness_components: Vec<&str> = match args.topology {
        Topology::Relay => vec!["sender_relay_session", "relay_receiver_session"],
        Topology::Direct => vec!["sender_receiver_session"],
    };
    readiness_components.push("pc_subscription");
    readiness_components.push("haptic_subscription");
    logger
        .lock()
        .unwrap()
        .log_readiness(now_us(), &readiness_components)
        .context("failed to record readiness components")?;

    let counts: Vec<Arc<AtomicU64>> = (0..2).map(|_| Arc::new(AtomicU64::new(0))).collect();
    let bad_headers = Arc::new(AtomicU64::new(0));
    let ingress_drops = Arc::new(AtomicU64::new(0));
    let log_failed = Arc::new(AtomicU64::new(0));
    let mut drains = Vec::new();
    for (name, received_track) in received.into_iter() {
        let logger = logger.clone();
        let counts = counts.clone();
        let bad = bad_headers.clone();
        let ingress_drops = ingress_drops.clone();
        let log_failed = log_failed.clone();
        let cal_tx = cal_tx.clone();
        let l2_fault = fault.clone();
        drains.push(tokio::spawn(async move {
            let inner = async {
                let mut subgroups = match received_track.mode().await? {
                    TrackReaderMode::Subgroups(s) => s,
                    _ => return Err(DrainFail::NonSubgroup),
                };
                while let Some(mut sg) = subgroups.next().await? {
                    while let Some(obj) = sg.read_next().await? {
                        let t = now_us(); // complete reception
                        let Some(h) = unpack_header(&obj) else {
                            bad.fetch_add(1, Ordering::Relaxed);
                            stamp_static_fault(&l2_fault, || format!("malformed header on {name}"));
                            continue;
                        };
                        let Some(track) = demux_track(name, h.track_id) else {
                            bad.fetch_add(1, Ordering::Relaxed);
                            stamp_static_fault(&l2_fault, || format!("malformed header on {name}"));
                            continue;
                        };
                        if h.version != VERSION || obj.len() != HDR + h.payload_len as usize {
                            bad.fetch_add(1, Ordering::Relaxed);
                            stamp_static_fault(&l2_fault, || format!("malformed header on {name}"));
                            continue;
                        }
                        if is_warmup_seq(h.seq) {
                            if logger.lock().unwrap().try_log_warmup_rx(
                                track, h.tier, h.seq, h.pts_us, h.event_id,
                                h.payload_len, h.gen_ts_us, t,
                            ).is_err() {
                                log_failed.fetch_add(1, Ordering::Relaxed);
                                stamp_static_fault(&l2_fault, || format!("warm-up rx log write failed on {name}"));
                            }
                            continue;
                        }
                        logger.lock().unwrap().log_rx(
                            track, h.tier, h.seq, h.pts_us, h.event_id, h.payload_len, t, t, h.gen_ts_us,
                        );
                        counts[track_slot(track)].fetch_add(1, Ordering::Relaxed);
                        let object = PlayoutObject { header: h, t_recv: t, bytes: obj.clone() };
                        if let Err(error) = cal_tx.try_send(object) {
                            // Never scheduled: not submitted, and the run is
                            // not a calibration (`cal_result`).
                            let reason = match error {
                                mpsc::error::TrySendError::Full(_) => "ingress_queue_full",
                                mpsc::error::TrySendError::Closed(_) => "scheduler_closed",
                            };
                            ingress_drops.fetch_add(1, Ordering::Relaxed);
                            let logged = logger.lock().unwrap().try_log_drop(
                                track, h.tier, h.seq, h.pts_us, h.event_id, now_us().max(t), reason, None,
                            );
                            if logged.is_err() || reason == "scheduler_closed" {
                                log_failed.fetch_add(1, Ordering::Relaxed);
                                stamp_static_fault(&l2_fault, || format!("calibration ingress {reason} on {name}"));
                            }
                        }
                    }
                }
                Ok::<(), DrainFail>(())
            };
            let ended = match inner.await {
                Ok(()) => (name, TrackEnd::Fin, String::new()),
                Err(DrainFail::Serve(e)) => (name, classify_track_end(&e), format!("{e}")),
                Err(DrainFail::NonSubgroup) => (name, TrackEnd::Failed, "non-subgroup delivery".into()),
            };
            if ended.1 == TrackEnd::Failed {
                stamp_static_fault(&l2_fault, || format!("track {name} ended Failed: {}", ended.2));
            }
            ended
        }));
    }

    let drain_fault = fault.clone();
    let mut handoff = Exp2CutHandoff { rx: Some(cut_rx), rule: L2CloseRule::Calibration };
    let drained = wait_rx_end(
        join_rx_drains(&mut drains, &drain_fault),
        &mut session_run,
        deadline,
        &mut l2_output,
        Some(&mut handoff),
        &logger,
    )
    .await;
    for drain in &drains {
        if !drain.is_finished() {
            drain.abort();
        }
    }
    for drain in &mut drains {
        if !drain.is_finished() {
            let _ = drain.await;
        }
    }
    drop(cal_tx);

    // The scheduler runs its schedule to the seal; the cut is still served
    // while it does (`wait_exp2_task`).
    let mut finalize_failed = false;
    let mut report = CalReport::default();
    match wait_exp2_task(&mut cal_task, deadline, &mut l2_output, Some(&mut handoff), &logger).await {
        Ok(Ok(Ok(r))) => report = r,
        Ok(Ok(Err(e))) => {
            note_l2_fault(l2_output.as_ref(), || format!("calibration scheduler failed: {e:#}"));
            eprintln!("[rx] calibration scheduler failed: {e:#}");
            finalize_failed = true;
        }
        Ok(Err(e)) => {
            note_l2_fault(l2_output.as_ref(), || format!("calibration scheduler join failed: {e}"));
            eprintln!("[rx] calibration scheduler join failed: {e}");
            finalize_failed = true;
        }
        Err(_) => {
            cal_task.abort();
            let _ = cal_task.await;
            note_l2_fault(l2_output.as_ref(), || {
                "calibration scheduler did not reach its seal before --max-duration".to_string()
            });
            eprintln!("[rx] calibration scheduler did not reach its seal before --max-duration");
            finalize_failed = true;
        }
    }
    handoff.poll_now(&mut l2_output, &logger);
    l2_require_close_at_cut(sealed.load(Ordering::Acquire), l2_output.as_ref(), L2CloseRule::Calibration);

    let n_pc = counts[0].load(Ordering::Relaxed);
    let n_hap = counts[1].load(Ordering::Relaxed);
    let n_bad = bad_headers.load(Ordering::Relaxed);
    let n_ingress = ingress_drops.load(Ordering::Relaxed);
    let session_already_joined = matches!(&drained, Drained::SessionArm(_));
    let mut reports_out: Vec<DrainReport> = Vec::new();
    let (ending, detail) = match drained {
        Drained::Timeout => (RxEnding::Timeout, format!("rule=max_duration max_duration={}", args.max_duration)),
        Drained::SessionArm(d) => (RxEnding::SessionEnded, format!("rule=session_arm {d}")),
        Drained::Ends(ends) => {
            let ambiguous = ends.iter().any(|(_, e, _)| *e == TrackEnd::Cancelled);
            if ambiguous {
                let grace = tokio::time::Instant::now() + Duration::from_millis(500);
                while !session_run.is_finished() && tokio::time::Instant::now() < grace {
                    tokio::time::sleep(Duration::from_millis(20)).await;
                }
            }
            let reports = expand_reports(ends, n_pc, n_hap, args);
            let verdict = classify_ending_with_timeout(&reports, session_run.is_finished(), false);
            reports_out = reports;
            verdict
        }
    };
    if ending != RxEnding::Normal {
        note_l2_fault(l2_output.as_ref(), || format!("abnormal ending: {} ({detail})", ending.as_str()));
    }
    if n_bad > 0 {
        note_l2_fault(l2_output.as_ref(), || format!("{n_bad} malformed header(s)"));
    }
    if let Some(output) = l2_output.take() {
        match finish_l2_output(output).await {
            Ok(summary) => log_l2_finish_row(&logger, &summary, L2CloseRule::Calibration),
            Err(e) => eprintln!("[rx] calibration L2 output stage failed to close: {e:#}"),
        }
    }

    // `cal_result`: the receiver's facts; whether the run IS a calibration
    // (late = missing = ... = 0, every L2 terminal received before the close
    // deadline) is judged from these rows and the L2 file by the checker.
    let s = &report.stats;
    let mut problems = Vec::new();
    for (key, value) in [
        ("late", s.late),
        ("missing", s.missing),
        ("after_seal", s.after_seal),
        ("duplicate", s.duplicate),
        ("identity_mismatch", s.identity_mismatch),
        ("orphan", s.orphan),
        ("ingress_drops", n_ingress),
        ("discarded_before_submit", report.submits.discarded_before_submit),
        ("refused_after_close", report.submits.refused_after_close),
        ("refused_sink_gone", report.submits.refused_sink_gone),
    ] {
        if value > 0 {
            problems.push(format!("{key}={value}"));
        }
    }
    if !report.sealed {
        problems.push("not_sealed".into());
    }
    if finalize_failed {
        problems.push("scheduler_failed".into());
    }
    let mut record_io_failed = finalize_failed || log_failed.load(Ordering::Relaxed) > 0;
    {
        let mut lg = match logger.lock() {
            Ok(g) => g,
            Err(poisoned) => poisoned.into_inner(),
        };
        for body in [
            format!(
                "\"recv_pc\":{n_pc},\"recv_haptic\":{n_hap},\"bad_headers\":{n_bad},\"cal_ingress_dropped\":{n_ingress},\"cal_released\":{},\"cal_late\":{},\"cal_missing\":{}",
                s.released, s.late, s.missing
            ),
            format!(
                "\"event\":\"shutdown\",\"ending\":\"{}\",\"exit_code\":{},\"bad_headers\":{},\"subscribe_retries\":{},\"subscribe_wait_ms\":{},\"tracks\":{},\"detail\":\"{}\"",
                ending.as_str(),
                ending.exit_code(),
                n_bad,
                sub_stats.retries,
                sub_stats.waited_ms,
                tracks_json(&reports_out),
                json_escape(&detail)
            ),
            format!(
                "\"event\":\"cal_result\",\"outcome\":\"{}\",\"problems\":[{}],\"max_release_lateness_us\":{}",
                if problems.is_empty() { "ok" } else { "not_a_calibration" },
                problems.iter().map(|p| format!("\"{p}\"")).collect::<Vec<_>>().join(","),
                report.max_release_lateness_us,
            ),
        ] {
            if lg.try_log_info(&body).is_err() {
                record_io_failed = true;
            }
        }
        if lg.try_flush().is_err() {
            record_io_failed = true;
        }
    }
    let _ = &sub_handles;
    session_run.abort();
    if !session_already_joined {
        let _ = tokio::time::timeout(Duration::from_secs(2), &mut session_run).await;
    }
    println!(
        "[rx] calibration done ({}): pc={n_pc} haptic={n_hap} released={} late={} missing={} -> {}",
        ending.as_str(),
        s.released,
        s.late,
        s.missing,
        args.out.display()
    );
    if record_io_failed {
        eprintln!("[rx] FATAL: could not write the calibration shutdown record; exiting {EXIT_FINALIZE_FAILED}");
        std::process::exit(EXIT_FINALIZE_FAILED);
    }
    if ending != RxEnding::Normal {
        std::process::exit(ending.exit_code());
    }
    if n_bad > 0 {
        eprintln!("[rx] FATAL: {n_bad} malformed header(s); exiting {EXIT_RX_HEADER_INVALID}");
        std::process::exit(EXIT_RX_HEADER_INVALID);
    }
    Ok(())
}

// ---- R2: receiver ending-classification tests ------------------------------
//
// The absence of these was itself a blocking finding, combined with the real
// `Cancel -> normal` ambiguity. Each test forces one of the four paths.

#[cfg(test)]
mod rx_ending_tests {
    use super::*;

    fn rep(name: &'static str, end: TrackEnd, received: u64, expected: Option<u64>) -> DrainReport {
        DrainReport {
            name,
            end,
            received,
            expected,
            detail: String::new(),
        }
    }

    fn stage5_cli(extra: &[&str]) -> Vec<String> {
        let mut base: Vec<String> = [
            "moq_receiver", "--run-id", "t", "--out", "/dev/null", "--s-bytes", "1",
            "--pc-rate-hz", "30", "--haptic-rate-hz", "90", "--payload-mode", "frame",
            "--representation", "bin", "--chunk-bytes", "178",
            "--reassembly-max-pending-frames", "64", "--reassembly-max-pending-bytes",
            "67108864", "--reassembly-max-age-ms", "2000", "--topology", "relay",
            "--duration-s", "1",
        ]
        .iter()
        .map(|s| s.to_string())
        .collect();
        base.extend(extra.iter().map(|s| s.to_string()));
        base
    }

    /// Stage-5 P1: a mixed object sequence (1 PC : 3 haptic) is demultiplexed
    /// by header track_id into the same logical pc/haptic rows the separate
    /// policy writes, and the counters/report expansion follow the same split.
    #[test]
    fn shared_fifo_demux_splits_a_mixed_sequence_into_pc_and_haptic_rows() {
        let sequence = [TRACK_PC, TRACK_HAPTIC, TRACK_HAPTIC, TRACK_HAPTIC, TRACK_PC, TRACK_HAPTIC];
        let demuxed: Vec<&str> = sequence
            .iter()
            .map(|&id| demux_track(SHARED_FIFO_TRACK, id).expect("mixed admits both tracks"))
            .collect();
        assert_eq!(demuxed, ["pc", "haptic", "haptic", "haptic", "pc", "haptic"]);
        let mut counts = [0u64; 2];
        for track in &demuxed {
            counts[track_slot(track)] += 1;
        }
        assert_eq!(counts, [2, 4]);
        // Unknown track ids are header failures on every subscription.
        assert_eq!(demux_track(SHARED_FIFO_TRACK, 9), None);
        // The separate policy keeps the unchanged R3b rule: a header naming
        // the other track is rejected, not re-routed.
        assert_eq!(demux_track("pc", TRACK_PC), Some("pc"));
        assert_eq!(demux_track("pc", TRACK_HAPTIC), None);
        assert_eq!(demux_track("haptic", TRACK_HAPTIC), Some("haptic"));
        assert_eq!(demux_track("haptic", TRACK_PC), None);

        let args = Args::try_parse_from(stage5_cli(&["--queue-policy", "shared_fifo"]))
            .expect("shared_fifo parses");
        assert_eq!(args.queue_policy, QueuePolicy::SharedFifo);
        assert_eq!(args.queue_policy.wire_tracks(), ["mixed"]);
        let reports = expand_reports(
            vec![(SHARED_FIFO_TRACK, TrackEnd::Fin, String::new())],
            counts[0],
            counts[1],
            &args,
        );
        let summary: Vec<(&str, TrackEnd, u64, Option<u64>)> = reports
            .iter()
            .map(|r| (r.name, r.end, r.received, r.expected))
            .collect();
        // One mixed FIN yields one report per logical track against its own
        // design count (1 s at 30/90 Hz), so completeness stays per track.
        assert_eq!(
            summary,
            [("pc", TrackEnd::Fin, 2, Some(30)), ("haptic", TrackEnd::Fin, 4, Some(90))]
        );
        let (ending, _) = classify_ending(&reports, false);
        assert_eq!(ending, RxEnding::Normal);
        let full = expand_reports(
            vec![(SHARED_FIFO_TRACK, TrackEnd::Cancelled, "x".into())],
            30,
            90,
            &args,
        );
        assert_eq!(classify_ending(&full, false).0, RxEnding::Normal);
        let short = expand_reports(
            vec![(SHARED_FIFO_TRACK, TrackEnd::Cancelled, "x".into())],
            30,
            89,
            &args,
        );
        assert_eq!(classify_ending(&short, false).0, RxEnding::CancelledIncomplete);

        // The separate policy is untouched: default flag, two wire tracks,
        // one report per drain.
        let args = Args::try_parse_from(stage5_cli(&[])).expect("default parses");
        assert_eq!(args.queue_policy, QueuePolicy::Separate);
        assert_eq!(args.queue_policy.wire_tracks(), ["pc", "haptic"]);
        let reports = expand_reports(
            vec![
                ("pc", TrackEnd::Fin, String::new()),
                ("haptic", TrackEnd::Fin, String::new()),
            ],
            30,
            90,
            &args,
        );
        assert_eq!(reports.len(), 2);
        assert_eq!((reports[0].name, reports[0].received), ("pc", 30));
        assert_eq!((reports[1].name, reports[1].received), ("haptic", 90));
    }

    #[test]
    fn shared_fifo_is_rejected_outside_b1_frame_but_accepts_the_receive_trace() {
        use QueuePolicy::{Separate, SharedFifo};
        validate_queue_policy(SharedFifo, Arm::B1, PayloadMode::Frame).unwrap();
        for arm in [Arm::S1, Arm::M1, Arm::S2, Arm::S2Eq, Arm::S3] {
            let err = validate_queue_policy(SharedFifo, arm, PayloadMode::Frame)
                .unwrap_err()
                .to_string();
            assert!(err.contains("requires --arm b1"), "{err}");
            // separate never rejects anything.
            validate_queue_policy(Separate, arm, PayloadMode::EqualChunk).unwrap();
        }
        let err = validate_queue_policy(SharedFifo, Arm::B1, PayloadMode::EqualChunk)
            .unwrap_err()
            .to_string();
        assert!(err.contains("--payload-mode frame"), "{err}");
        assert!(Args::try_parse_from(stage5_cli(&["--queue-policy", "mixed"])).is_err());

        // Instrumentation parity (registered policy: all traces on for every
        // policy): a shared_fifo configuration WITH the raw receive trace must
        // pass the same validation gates main() applies before opening logs.
        let args = Args::try_parse_from(stage5_cli(&[
            "--queue-policy", "shared_fifo", "--receive-trace", "/dev/null/trace.jsonl",
            "--receive-trace-capacity", "512",
        ]))
        .expect("shared_fifo with receive trace parses");
        assert_eq!(args.queue_policy, QueuePolicy::SharedFifo);
        assert!(args.receive_trace.is_some());
        assert!(args.arm == Arm::B1 && args.payload_mode == PayloadMode::Frame);
        validate_phase4_v5_args(&args).unwrap();
        validate_queue_policy(args.queue_policy, args.arm, args.payload_mode).unwrap();
    }

    /// Path 1 — normal FIN, complete reception. The only rc=0 case.
    #[test]
    fn fin_on_both_tracks_is_normal() {
        let reports = vec![
            rep("pc", TrackEnd::Fin, 180, Some(180)),
            rep("haptic", TrackEnd::Fin, 600, Some(600)),
        ];
        let (e, d) = classify_ending(&reports, false);
        assert_eq!(e, RxEnding::Normal, "{d}");
        assert_eq!(e.exit_code(), 0);
        assert!(d.contains("rule=fin"));
    }

    /// A FIN is still normal without expectations: `Done` is unambiguous, so a
    /// lossy-but-cleanly-finished run must not be failed. This guards the loss
    /// conditions in the matrix, where fewer objects legitimately arrive.
    #[test]
    fn fin_without_expectations_is_normal_even_if_lossy() {
        let reports = vec![
            rep("pc", TrackEnd::Fin, 54, None),
            rep("haptic", TrackEnd::Fin, 600, None),
        ];
        let (e, _) = classify_ending(&reports, false);
        assert_eq!(
            e,
            RxEnding::Normal,
            "a clean FIN is authoritative regardless of count"
        );
    }

    /// Path 2 — publisher cancel with partial reception. Must be non-zero and
    /// distinguishable. This is the case that previously reported rc=0.
    #[test]
    fn cancel_with_partial_reception_is_non_zero() {
        let reports = vec![
            rep("pc", TrackEnd::Cancelled, 90, Some(180)),
            rep("haptic", TrackEnd::Fin, 600, Some(600)),
        ];
        let (e, d) = classify_ending(&reports, false);
        assert_eq!(e, RxEnding::CancelledIncomplete, "{d}");
        assert_eq!(e.exit_code(), EXIT_RX_CANCELLED_INCOMPLETE);
        assert_ne!(e.exit_code(), 0);
        assert!(
            d.contains("rule=cancel_incomplete"),
            "reason must be recorded: {d}"
        );
        assert!(d.contains("pc=90/180"), "shortfall must be recorded: {d}");
    }

    /// Cancel with no expectation supplied cannot be proven complete, so it
    /// must not claim normal.
    #[test]
    fn cancel_without_expectation_is_non_zero() {
        let reports = vec![
            rep("pc", TrackEnd::Cancelled, 180, None),
            rep("haptic", TrackEnd::Fin, 600, None),
        ];
        let (e, d) = classify_ending(&reports, false);
        assert_eq!(e, RxEnding::CancelledIncomplete);
        assert!(d.contains("rule=cancel_without_expectation"), "{d}");
        assert!(
            d.contains("--duration-s"),
            "must say how to resolve it: {d}"
        );
    }

    /// Cancel that provably delivered the design quantity is a real completion.
    #[test]
    fn cancel_with_complete_reception_is_normal() {
        let reports = vec![
            rep("pc", TrackEnd::Cancelled, 180, Some(180)),
            rep("haptic", TrackEnd::Cancelled, 601, Some(600)),
        ];
        let (e, d) = classify_ending(&reports, false);
        assert_eq!(e, RxEnding::Normal, "{d}");
        assert!(d.contains("rule=cancel_but_complete"), "{d}");
    }

    /// Path 3 — session ended. Must outrank a cancelled drain, which is exactly
    /// the race that used to mask relay death as `normal`.
    #[test]
    fn session_finished_outranks_cancelled_drains() {
        let reports = vec![
            rep("pc", TrackEnd::Cancelled, 90, Some(180)),
            rep("haptic", TrackEnd::Cancelled, 300, Some(600)),
        ];
        let (e, d) = classify_ending(&reports, true);
        assert_eq!(e, RxEnding::SessionEnded, "{d}");
        assert_eq!(e.exit_code(), EXIT_RX_SESSION_ENDED);
        assert!(d.contains("rule=session_finished"));
    }

    /// Even a fully complete cancel must not report normal if the session died.
    #[test]
    fn session_finished_outranks_complete_cancel() {
        let reports = vec![
            rep("pc", TrackEnd::Cancelled, 180, Some(180)),
            rep("haptic", TrackEnd::Cancelled, 600, Some(600)),
        ];
        let (e, _) = classify_ending(&reports, true);
        assert_eq!(e, RxEnding::SessionEnded);
    }

    /// A genuine drain failure outranks everything.
    #[test]
    fn drain_failure_outranks_session_end() {
        let reports = vec![
            rep("pc", TrackEnd::Failed, 0, Some(180)),
            rep("haptic", TrackEnd::Fin, 600, Some(600)),
        ];
        let (e, d) = classify_ending(&reports, true);
        assert_eq!(e, RxEnding::DrainError, "{d}");
        assert_eq!(e.exit_code(), EXIT_RX_DRAIN_ERROR);
        assert!(d.contains("rule=drain_failed"));
    }

    /// Path 4 — C3 single-track. The unused track is closed with zero objects
    /// and MUST NOT be treated as a loss, whether it FINs or is cancelled.
    /// A false positive here stops the matrix on its first run under STRICT=1,
    /// which is exactly what an earlier revision did.
    #[test]
    fn c3_unused_track_closed_empty_is_normal() {
        for unused_end in [TrackEnd::Fin, TrackEnd::Cancelled] {
            let reports = vec![
                rep("pc", TrackEnd::Fin, 180, Some(180)),
                // haptic disabled by --tracks pc: expected 0, received 0.
                rep("haptic", unused_end, 0, Some(0)),
            ];
            let (e, d) = classify_ending(&reports, false);
            assert_eq!(
                e,
                RxEnding::Normal,
                "unused C3 track {unused_end:?} must be normal: {d}"
            );
            assert_eq!(e.exit_code(), 0);
        }
    }

    /// The same, mirrored: pc disabled.
    #[test]
    fn c3_haptic_only_is_normal() {
        let reports = vec![
            rep("pc", TrackEnd::Cancelled, 0, Some(0)),
            rep("haptic", TrackEnd::Fin, 600, Some(600)),
        ];
        let (e, d) = classify_ending(&reports, false);
        assert_eq!(e, RxEnding::Normal, "{d}");
    }

    /// `Cancel` must never classify as a FIN — the defect this all came from.
    #[test]
    fn cancel_is_not_a_fin() {
        use moq_transport::serve::ServeError;
        assert_eq!(classify_track_end(&ServeError::Done), TrackEnd::Fin);
        assert_eq!(classify_track_end(&ServeError::Cancel), TrackEnd::Cancelled);
        assert_eq!(
            classify_track_end(&ServeError::Closed(0)),
            TrackEnd::Cancelled
        );
        assert_eq!(
            classify_track_end(&ServeError::Closed(1)),
            TrackEnd::Cancelled
        );
        assert_eq!(classify_track_end(&ServeError::NotFound), TrackEnd::Failed);
        assert_eq!(classify_track_end(&ServeError::Duplicate), TrackEnd::Failed);
        assert_eq!(
            classify_track_end(&ServeError::Internal("x".into())),
            TrackEnd::Failed
        );
    }

    /// The declared topology and the wiring actually built must agree, in both
    /// directions. A mislabelled log would silently move a run between the `Md`
    /// and `M` arms, which is the contrast the batch measures.
    #[test]
    fn topology_must_match_listen_wiring() {
        assert!(validate_topology(Topology::Direct, true).is_ok());
        assert!(validate_topology(Topology::Relay, false).is_ok());

        let err = validate_topology(Topology::Direct, false)
            .unwrap_err()
            .to_string();
        assert!(err.contains("--topology direct requires --listen"), "{err}");
        let err = validate_topology(Topology::Relay, true)
            .unwrap_err()
            .to_string();
        assert!(
            err.contains("--topology relay must not be combined"),
            "{err}"
        );
    }

    /// `--topology` has no default and no unregistered value, at the CLI layer
    /// rather than only at `validate_topology`.  A defaulted topology would
    /// label an `Md` run as `M` in a syntactically valid log.
    #[test]
    fn topology_cli_is_required_and_closed() {
        use clap::Parser as _;
        let base: Vec<String> = [
            "moq_receiver",
            "--run-id",
            "t",
            "--out",
            "/dev/null",
            "--s-bytes",
            "1",
            "--pc-rate-hz",
            "30",
            "--haptic-rate-hz",
            "90",
            "--payload-mode",
            "frame",
            "--representation",
            "bin",
            "--chunk-bytes",
            "178",
            "--reassembly-max-pending-frames",
            "64",
            "--reassembly-max-pending-bytes",
            "67108864",
            "--reassembly-max-age-ms",
            "2000",
        ]
        .iter()
        .map(|s| s.to_string())
        .collect();

        assert!(
            Args::try_parse_from(&base).is_err(),
            "missing --topology parsed"
        );

        let mut bad = base.clone();
        bad.extend(["--topology".to_string(), "sfu".to_string()]);
        assert!(
            Args::try_parse_from(&bad).is_err(),
            "unregistered topology parsed"
        );

        for (value, expected) in [("direct", Topology::Direct), ("relay", Topology::Relay)] {
            let mut good = base.clone();
            good.extend(["--topology".to_string(), value.to_string()]);
            let args = Args::try_parse_from(&good).expect("registered topology");
            assert_eq!(args.topology, expected);
        }
    }

    /// Expectations must follow C3: a disabled track expects exactly 0, and an
    /// absent `--duration-s` leaves every expectation unknown.
    #[test]
    fn expectations_follow_tracks_and_duration() {
        let base = |tracks, duration_s| Args {
            relay: Url::parse("https://127.0.0.1:1").unwrap(),
            // 직결(Md) 토폴로지 필드. 이 픽스처들은 릴레이 경로를 검사하므로
            // None 이 등록된 기본이다. 필드를 추가할 때 픽스처를 함께 고치지
            // 않으면 `verify.sh quick` 이 컴파일 단계에서 멈춘다.
            listen: None,
            tls_cert: None,
            tls_key: None,
            run_id: "t".into(),
            out: PathBuf::from("/dev/null"),
            receive_trace: None,
            receive_trace_capacity: 4096,
            l2_sink: L2SinkArg::None,
            l2_log: None,
            l2_fake_pc_offset_us: None,
            l2_fake_haptic_offset_us: None,
            l2_queue_capacity: None,
            l2_report_window_ms: None,
            l2_alsa_device: None,
            l2_alsa_period_frames: None,
            l2_alsa_buffer_frames: None,
            l2_alsa_target_fill_frames: None,
            l2_alsa_prefill_frames: None,
            l2_alsa_queue_frames: None,
            l2_alsa_latency_bound_frames: None,
            l2_alsa_placement: None,
            l2_alsa_align_offset_us: None,
            l2_alsa_write_ahead_frames: None,
            l2_alsa_status_interval_us: None,
            l2_wayland_tiers_meta: None,
            l2_wayland_buffers: None,
            s_bytes: 1,
            c_mbps: None,
            rtt_ms: 0.0,
            jitter_ms: 0.0,
            loss_pct: 0.0,
            seed: 0,
            data_priority_mapping: DataPriorityMapping::LegacyV1,
            pc_rate_hz: 30,
            haptic_rate_hz: 90,
            payload_mode: PayloadMode::Frame,
            representation: Representation::Bin,
            // 릴레이 경로 픽스처이므로 선언 토폴로지도 relay 다.
            // (`listen: None` 과의 정합성은 validate_topology 가 강제한다.)
            topology: Topology::Relay,
            chunk_bytes: 178,
            reassembly_max_pending_frames: 64,
            reassembly_max_pending_bytes: 64 * 1024 * 1024,
            reassembly_max_age_ms: 2_000,
            max_duration: 10.0,
            render: false,
            audio: false,
            draco: false,
            python: String::new(),
            tracks,
            duration_s,
            subscribe_timeout: 10.0,
            subscribe_retry_ms: 100,
            arm: Arm::B1,
            queue_policy: QueuePolicy::Separate,
            d_play_ms: None,
            startup_timeout_ms: None,
            startup_rearm_limit: None,
            late_tolerance_ms: None,
            buffer_max_objects_per_track: None,
            buffer_max_span_ms: None,
            late_policy: None,
            pc_delivery_timeout_ms: None,
            s3_window_ms: None,
            s3_ewma_alpha: None,
            s3_miss_streak_threshold: None,
            s3_violation_ratio_threshold: None,
            s3_target_skew_ms: None,
            s3_recovery_fraction: None,
            s3_haptic_critical_stable_ms: None,
            s3_recovery_stable_ms: None,
            s3_cooldown_ms: None,
            s3_min_paired_samples: None,
            s3_max_window_samples: None,
            s3_deadline_max_anchors: None,
            s3_effect_timeout_ms: None,
            s3_initial_retry_limit: None,
            s3_switch_retry_limit: None,
            s3_test_mode: false,
            s3_test_force_misses_after_ms: None,
            s3np_release_rule: None,
            tier_schedule: None,
            exp2_out: None,
            opportunities: None,
            exp2_meta: None,
            batch_id: None,
            phase_control: None,
            delta_max_us: None,
            exp2_test_mode: false,
            exp2_test_force_hc_at_ms: None,
            exp2_sender_wire: None,
            s3_producer_shutdown_timeout_ms: None,
            cal_d_play_us: None,
            cal_test_mode: false,
        };

        let a = base(RxTrackSel::Both, Some(60.0));
        assert_eq!(expected_for("pc", &a), Some(1800));
        assert_eq!(expected_for("haptic", &a), Some(5400));

        let a = base(RxTrackSel::Pc, Some(60.0));
        assert_eq!(expected_for("pc", &a), Some(1800));
        assert_eq!(
            expected_for("haptic", &a),
            Some(0),
            "disabled track expects 0"
        );

        let a = base(RxTrackSel::Haptic, Some(60.0));
        assert_eq!(expected_for("pc", &a), Some(0));
        assert_eq!(expected_for("haptic", &a), Some(5400));

        let a = base(RxTrackSel::Both, None);
        assert_eq!(expected_for("pc", &a), None, "no duration => unprovable");
        assert_eq!(expected_for("haptic", &a), None);
    }

    /// Every abnormal ending must map to a distinct non-zero code, and only
    /// `Normal` may be zero.
    #[test]
    fn exit_codes_are_distinct_and_only_normal_is_zero() {
        let all = [
            RxEnding::Normal,
            RxEnding::DrainError,
            RxEnding::SessionEnded,
            RxEnding::Timeout,
            RxEnding::CancelledIncomplete,
            RxEnding::HeaderInvalid,
            RxEnding::NoObjects,
        ];
        let mut codes: Vec<i32> = all.iter().map(|e| e.exit_code()).collect();
        let n = codes.len();
        codes.sort_unstable();
        codes.dedup();
        assert_eq!(codes.len(), n, "exit codes must be distinct");
        for e in all {
            assert_eq!(e == RxEnding::Normal, e.exit_code() == 0, "{e:?}");
        }
    }

    /// R2 — a track expected to carry objects that received exactly zero is an
    /// unambiguous failure and must exit non-zero.
    #[test]
    fn zero_objects_with_expectation_is_non_zero() {
        let reports = vec![
            rep("pc", TrackEnd::Fin, 0, Some(800)),
            rep("haptic", TrackEnd::Fin, 0, Some(800)),
        ];
        let (e, d) = classify_ending(&reports, false);
        assert_eq!(e, RxEnding::NoObjects, "{d}");
        assert_eq!(e.exit_code(), EXIT_RX_NO_OBJECTS);
        assert_ne!(e.exit_code(), 0);
        assert!(d.contains("rule=zero_objects_expected"), "{d}");
        assert!(d.contains("pc=0/800"), "shortfall must be recorded: {d}");
    }

    #[test]
    fn s2_pc_zero_can_finish_only_for_external_timeout_accounting() {
        let reports = vec![
            rep("pc", TrackEnd::Fin, 0, Some(180)),
            rep("haptic", TrackEnd::Fin, 600, Some(600)),
        ];
        let (normal, detail) = classify_ending_with_timeout(&reports, false, true);
        assert_eq!(normal, RxEnding::Normal, "{detail}");
        assert!(detail.contains("requires_timeout_accounting"), "{detail}");

        let (blocked, _) = classify_ending(&reports, false);
        assert_eq!(blocked, RxEnding::NoObjects);
    }

    /// One dead track is enough, even if the other is complete.
    #[test]
    fn one_zero_track_is_enough_to_fail() {
        let reports = vec![
            rep("pc", TrackEnd::Fin, 180, Some(180)),
            rep("haptic", TrackEnd::Fin, 0, Some(600)),
        ];
        let (e, d) = classify_ending(&reports, false);
        assert_eq!(e, RxEnding::NoObjects, "{d}");
        assert!(d.contains("haptic=0/600"), "{d}");
    }

    /// R2 boundary — partial reception stays rc=0. Failing it would break every
    /// LOSS condition in the matrix, where a shortfall is the expected result.
    #[test]
    fn partial_reception_is_still_normal() {
        for received in [1u64, 5, 90, 179] {
            let reports = vec![
                rep("pc", TrackEnd::Fin, received, Some(180)),
                rep("haptic", TrackEnd::Fin, 600, Some(600)),
            ];
            let (e, d) = classify_ending(&reports, false);
            assert_eq!(
                e,
                RxEnding::Normal,
                "received={received} must stay normal: {d}"
            );
            assert_eq!(e.exit_code(), 0);
        }
    }

    /// R2 boundary — a C3 disabled track expects 0, so receiving 0 is correct
    /// and must not trip the zero-object rule. This is the false positive that
    /// would stop a STRICT=1 batch on its first single-track run.
    #[test]
    fn c3_disabled_track_expecting_zero_does_not_trip_no_objects() {
        // --tracks pc: haptic disabled, expects 0, receives 0.
        let reports = vec![
            rep("pc", TrackEnd::Fin, 180, Some(180)),
            rep("haptic", TrackEnd::Fin, 0, Some(0)),
        ];
        let (e, d) = classify_ending(&reports, false);
        assert_eq!(e, RxEnding::Normal, "{d}");
        assert_eq!(e.exit_code(), 0);

        // --tracks haptic: mirrored.
        let reports = vec![
            rep("pc", TrackEnd::Fin, 0, Some(0)),
            rep("haptic", TrackEnd::Fin, 600, Some(600)),
        ];
        let (e, d) = classify_ending(&reports, false);
        assert_eq!(e, RxEnding::Normal, "{d}");
    }

    /// R2 boundary — without `--duration-s` there is no expectation, so the
    /// rule cannot fire. Zero objects then stays rc=0, matching the existing
    /// harness invocation that passes no design length.
    #[test]
    fn zero_objects_without_expectation_does_not_trip() {
        let reports = vec![
            rep("pc", TrackEnd::Fin, 0, None),
            rep("haptic", TrackEnd::Fin, 0, None),
        ];
        let (e, d) = classify_ending(&reports, false);
        assert_eq!(
            e,
            RxEnding::Normal,
            "unprovable, so not claimed as failure: {d}"
        );
    }

    /// Severity order: a drain failure and a dead session both outrank the
    /// zero-object rule, so the most specific cause is reported.
    #[test]
    fn zero_objects_ranks_below_failure_and_session_end() {
        let reports = vec![rep("pc", TrackEnd::Fin, 0, Some(180))];
        assert_eq!(classify_ending(&reports, true).0, RxEnding::SessionEnded);

        let reports = vec![
            rep("pc", TrackEnd::Failed, 0, Some(180)),
            rep("haptic", TrackEnd::Fin, 0, Some(600)),
        ];
        assert_eq!(classify_ending(&reports, false).0, RxEnding::DrainError);
    }

    /// R1 — only "track not found" is retryable. Retrying anything else would
    /// bury a genuine fault behind the polling budget.
    #[test]
    fn only_track_not_found_is_retryable() {
        use moq_transport::serve::ServeError;
        assert!(is_retryable_subscribe_error(&ServeError::NotFound));
        assert!(is_retryable_subscribe_error(&ServeError::NotFoundWithId(
            "Track not found".into(),
            uuid::Uuid::nil()
        )));
        // The representation that actually occurs on the wire against the
        // relay: RequestErrorCode::DoesNotExist. Matching only the local
        // variants made the receiver fail instantly instead of recovering.
        assert!(
            is_retryable_subscribe_error(&ServeError::Closed(0x10)),
            "wire DoesNotExist must be retryable"
        );
        for e in [
            ServeError::Duplicate,
            ServeError::Cancel,
            ServeError::Done,
            ServeError::Closed(0x0),  // InternalError
            ServeError::Closed(0x1),  // Unauthorized
            ServeError::Closed(0x2),  // Timeout
            ServeError::Closed(0x3),  // NotSupported
            ServeError::Closed(0x4),  // MalformedAuthToken (ambiguous -> fatal)
            ServeError::Closed(0x11), // InvalidRange
            ServeError::Closed(0x12), // MalformedTrack
            ServeError::Closed(0x19), // DuplicateSubscription
            ServeError::Mode,
            ServeError::Size,
            ServeError::Internal("x".into()),
            ServeError::NotImplemented("x".into()),
        ] {
            assert!(
                !is_retryable_subscribe_error(&e),
                "{e:?} must not be retried"
            );
        }
    }

    #[test]
    fn json_escape_keeps_detail_parseable() {
        let s = json_escape("a\"b\\c\nd\te");
        assert_eq!(s, "a\\\"b\\\\c\\nd\\te");
        assert!(!json_escape("x\u{1}y").contains('\u{1}'));
    }

    #[test]
    fn s1_cli_requires_explicit_recorded_parameters() {
        let base = Args {
            relay: Url::parse("https://127.0.0.1:1").unwrap(),
            // 직결(Md) 토폴로지 필드. 이 픽스처들은 릴레이 경로를 검사하므로
            // None 이 등록된 기본이다. 필드를 추가할 때 픽스처를 함께 고치지
            // 않으면 `verify.sh quick` 이 컴파일 단계에서 멈춘다.
            listen: None,
            tls_cert: None,
            tls_key: None,
            run_id: "t".into(),
            out: PathBuf::from("/dev/null"),
            receive_trace: None,
            receive_trace_capacity: 4096,
            l2_sink: L2SinkArg::None,
            l2_log: None,
            l2_fake_pc_offset_us: None,
            l2_fake_haptic_offset_us: None,
            l2_queue_capacity: None,
            l2_report_window_ms: None,
            l2_alsa_device: None,
            l2_alsa_period_frames: None,
            l2_alsa_buffer_frames: None,
            l2_alsa_target_fill_frames: None,
            l2_alsa_prefill_frames: None,
            l2_alsa_queue_frames: None,
            l2_alsa_latency_bound_frames: None,
            l2_alsa_placement: None,
            l2_alsa_align_offset_us: None,
            l2_alsa_write_ahead_frames: None,
            l2_alsa_status_interval_us: None,
            l2_wayland_tiers_meta: None,
            l2_wayland_buffers: None,
            s_bytes: 1,
            c_mbps: None,
            rtt_ms: 0.0,
            jitter_ms: 0.0,
            loss_pct: 0.0,
            seed: 0,
            data_priority_mapping: DataPriorityMapping::LegacyV1,
            pc_rate_hz: 30,
            haptic_rate_hz: 90,
            payload_mode: PayloadMode::Frame,
            representation: Representation::Bin,
            // 릴레이 경로 픽스처이므로 선언 토폴로지도 relay 다.
            // (`listen: None` 과의 정합성은 validate_topology 가 강제한다.)
            topology: Topology::Relay,
            chunk_bytes: 178,
            reassembly_max_pending_frames: 64,
            reassembly_max_pending_bytes: 64 * 1024 * 1024,
            reassembly_max_age_ms: 2_000,
            max_duration: 10.0,
            render: false,
            audio: false,
            draco: false,
            python: String::new(),
            tracks: RxTrackSel::Both,
            duration_s: Some(1.0),
            subscribe_timeout: 10.0,
            subscribe_retry_ms: 100,
            arm: Arm::S1,
            queue_policy: QueuePolicy::Separate,
            d_play_ms: Some(50),
            startup_timeout_ms: Some(100),
            startup_rearm_limit: Some(1),
            late_tolerance_ms: Some(5),
            buffer_max_objects_per_track: Some(64),
            buffer_max_span_ms: Some(250),
            late_policy: Some(CliLatePolicy::DropLate),
            pc_delivery_timeout_ms: None,
            s3_window_ms: None,
            s3_ewma_alpha: None,
            s3_miss_streak_threshold: None,
            s3_violation_ratio_threshold: None,
            s3_target_skew_ms: None,
            s3_recovery_fraction: None,
            s3_haptic_critical_stable_ms: None,
            s3_recovery_stable_ms: None,
            s3_cooldown_ms: None,
            s3_min_paired_samples: None,
            s3_max_window_samples: None,
            s3_deadline_max_anchors: None,
            s3_effect_timeout_ms: None,
            s3_initial_retry_limit: None,
            s3_switch_retry_limit: None,
            s3_test_mode: false,
            s3_test_force_misses_after_ms: None,
            s3np_release_rule: None,
            tier_schedule: None,
            exp2_out: None,
            opportunities: None,
            exp2_meta: None,
            batch_id: None,
            phase_control: None,
            delta_max_us: None,
            exp2_test_mode: false,
            exp2_test_force_hc_at_ms: None,
            exp2_sender_wire: None,
            s3_producer_shutdown_timeout_ms: None,
            cal_d_play_us: None,
            cal_test_mode: false,
        };
        let cfg = playout_config(&base).unwrap().unwrap();
        assert_eq!(cfg.d_play_us, 50_000);
        assert_eq!(cfg.startup_rearm_limit, 1);
        assert_eq!(cfg.max_objects_per_track, 64);

        let mut bad = base;
        bad.d_play_ms = Some(75);
        assert!(playout_config(&bad)
            .unwrap_err()
            .to_string()
            .contains("50 or 100"));
        bad.d_play_ms = Some(50);
        bad.startup_rearm_limit = Some(0);
        assert!(playout_config(&bad)
            .unwrap_err()
            .to_string()
            .contains("startup-rearm-limit"));
    }

    #[test]
    fn m1_and_s2_cli_preserve_the_ablation_boundary() {
        let mut args = Args {
            relay: Url::parse("https://127.0.0.1:1").unwrap(),
            // 직결(Md) 토폴로지 필드. 이 픽스처들은 릴레이 경로를 검사하므로
            // None 이 등록된 기본이다. 필드를 추가할 때 픽스처를 함께 고치지
            // 않으면 `verify.sh quick` 이 컴파일 단계에서 멈춘다.
            listen: None,
            tls_cert: None,
            tls_key: None,
            run_id: "t".into(),
            out: PathBuf::from("/dev/null"),
            receive_trace: None,
            receive_trace_capacity: 4096,
            l2_sink: L2SinkArg::None,
            l2_log: None,
            l2_fake_pc_offset_us: None,
            l2_fake_haptic_offset_us: None,
            l2_queue_capacity: None,
            l2_report_window_ms: None,
            l2_alsa_device: None,
            l2_alsa_period_frames: None,
            l2_alsa_buffer_frames: None,
            l2_alsa_target_fill_frames: None,
            l2_alsa_prefill_frames: None,
            l2_alsa_queue_frames: None,
            l2_alsa_latency_bound_frames: None,
            l2_alsa_placement: None,
            l2_alsa_align_offset_us: None,
            l2_alsa_write_ahead_frames: None,
            l2_alsa_status_interval_us: None,
            l2_wayland_tiers_meta: None,
            l2_wayland_buffers: None,
            s_bytes: 1,
            c_mbps: None,
            rtt_ms: 0.0,
            jitter_ms: 0.0,
            loss_pct: 0.0,
            seed: 0,
            data_priority_mapping: DataPriorityMapping::LegacyV1,
            pc_rate_hz: 30,
            haptic_rate_hz: 90,
            payload_mode: PayloadMode::Frame,
            representation: Representation::Bin,
            // 릴레이 경로 픽스처이므로 선언 토폴로지도 relay 다.
            // (`listen: None` 과의 정합성은 validate_topology 가 강제한다.)
            topology: Topology::Relay,
            chunk_bytes: 178,
            reassembly_max_pending_frames: 64,
            reassembly_max_pending_bytes: 16 * 1024 * 1024,
            reassembly_max_age_ms: 500,
            max_duration: 10.0,
            render: false,
            audio: false,
            draco: false,
            python: String::new(),
            tracks: RxTrackSel::Both,
            duration_s: Some(1.0),
            subscribe_timeout: 10.0,
            subscribe_retry_ms: 100,
            arm: Arm::M1,
            queue_policy: QueuePolicy::Separate,
            d_play_ms: Some(50),
            startup_timeout_ms: Some(100),
            startup_rearm_limit: Some(1),
            late_tolerance_ms: Some(5),
            buffer_max_objects_per_track: Some(64),
            buffer_max_span_ms: Some(250),
            late_policy: Some(CliLatePolicy::DropLate),
            pc_delivery_timeout_ms: None,
            s3_window_ms: None,
            s3_ewma_alpha: None,
            s3_miss_streak_threshold: None,
            s3_violation_ratio_threshold: None,
            s3_target_skew_ms: None,
            s3_recovery_fraction: None,
            s3_haptic_critical_stable_ms: None,
            s3_recovery_stable_ms: None,
            s3_cooldown_ms: None,
            s3_min_paired_samples: None,
            s3_max_window_samples: None,
            s3_deadline_max_anchors: None,
            s3_effect_timeout_ms: None,
            s3_initial_retry_limit: None,
            s3_switch_retry_limit: None,
            s3_test_mode: false,
            s3_test_force_misses_after_ms: None,
            s3np_release_rule: None,
            tier_schedule: None,
            exp2_out: None,
            opportunities: None,
            exp2_meta: None,
            batch_id: None,
            phase_control: None,
            delta_max_us: None,
            exp2_test_mode: false,
            exp2_test_force_hc_at_ms: None,
            exp2_sender_wire: None,
            s3_producer_shutdown_timeout_ms: None,
            cal_d_play_us: None,
            cal_test_mode: false,
        };

        assert!(playout_config(&args).is_ok());
        assert!(validate_phase4_v5_args(&args).is_ok());
        let m1 = phase4_transport(&args).unwrap();
        assert_eq!(m1.arm, "m1");
        assert_eq!(m1.pc_publisher_priority, 128);
        assert_eq!(m1.pc_delivery_timeout_ms, None);

        args.pc_delivery_timeout_ms = Some(67);
        assert!(playout_config(&args).is_err(), "M1 must reject timeout");

        args.arm = Arm::S2;
        assert!(playout_config(&args).is_ok());
        assert!(validate_phase4_v5_args(&args).is_err());
        args.data_priority_mapping = DataPriorityMapping::MoqtV2;
        assert!(validate_phase4_v5_args(&args).is_ok());
        let s2 = phase4_transport(&args).unwrap();
        assert_eq!(s2.pc_publisher_priority, 1);
        assert_eq!(s2.haptic_publisher_priority, 0);
        assert_eq!(s2.pc_delivery_timeout_ms, Some(67));

        args.arm = Arm::S2Eq;
        let s2eq = phase4_transport(&args).unwrap();
        assert!(playout_config(&args).is_ok());
        assert_eq!(s2eq.arm, "s2eq");
        assert_eq!(s2eq.pc_publisher_priority, 128);
        assert_eq!(s2eq.haptic_publisher_priority, 128);
        assert_eq!(s2eq.publisher_priority_profile, "equal-128");
        assert_eq!(s2eq.pc_delivery_timeout_ms, Some(67));

        args.pc_delivery_timeout_ms = Some(0);
        assert!(playout_config(&args).is_err(), "timeout zero is invalid");

        args.arm = Arm::S3;
        args.pc_delivery_timeout_ms = Some(67);
        args.startup_timeout_ms = Some(2_000);
        args.late_tolerance_ms = Some(10);
        args.s3_window_ms = Some(1_000);
        args.s3_ewma_alpha = Some(0.2);
        args.s3_miss_streak_threshold = Some(3);
        args.s3_violation_ratio_threshold = Some(0.2);
        args.s3_target_skew_ms = Some(25);
        args.s3_recovery_fraction = Some(0.5);
        args.s3_haptic_critical_stable_ms = Some(3_000);
        args.s3_recovery_stable_ms = Some(5_000);
        args.s3_cooldown_ms = Some(2_000);
        args.s3_min_paired_samples = Some(5);
        args.s3_max_window_samples = Some(128);
        args.s3_effect_timeout_ms = Some(1_000);
        args.s3_initial_retry_limit = Some(20);
        args.s3_switch_retry_limit = Some(2);
        assert!(playout_config(&args).is_ok());
        // 계약 §2.1 규칙 E: the deadline-tracker bound is a separate recorded
        // parameter, never derived from the scheduler buffer bound, and like
        // every other S3 parameter it has no implicit default.
        assert!(
            s3_runtime_config(&args).is_err(),
            "S3 must reject an implicit deadline-tracker bound"
        );
        args.s3_deadline_max_anchors = Some(900);
        let runtime = s3_runtime_config(&args).unwrap().unwrap();
        assert_eq!(runtime.controller.target_skew_us, 25_000);
        assert_eq!(runtime.switch.effect_timeout_us, 1_000_000);
        assert_eq!(runtime.initial_retry_limit, 20);
        assert_eq!(runtime.switch_retry_limit, 2);
        assert_eq!(runtime.deadline_max_anchors, 900);
        assert_ne!(
            runtime.deadline_max_anchors,
            playout_config(&args)
                .unwrap()
                .unwrap()
                .max_objects_per_track,
            "the bound must not be coupled to the scheduler buffer bound"
        );

        args.s3_target_skew_ms = Some(30);
        assert!(s3_runtime_config(&args).is_err());

        // ---- s3np: the event-pair NON-preserving control ------------------
        //
        // Same transport policy as S2, a different RELEASE rule, and the two
        // pairing-only scheduler options refused rather than recorded.
        let mut np = args;
        np.arm = Arm::S3np;
        np.pc_delivery_timeout_ms = Some(67);
        np.d_play_ms = Some(50);
        np.late_tolerance_ms = Some(5);
        np.buffer_max_objects_per_track = Some(64);
        np.buffer_max_span_ms = Some(250);
        np.late_policy = Some(CliLatePolicy::DropLate);
        np.startup_timeout_ms = None;
        np.startup_rearm_limit = None;
        // Fail closed: the rule must be stated. Nothing about the two rules is
        // interchangeable, so an omitted flag is an error, not a default.
        assert!(s3np_release_config(&np)
            .unwrap_err()
            .to_string()
            .contains("--s3np-release-rule"));
        np.s3np_release_rule = Some(CliReleaseRule::PerTrackEpoch);
        // Every S3 controller option is refused: s3np runs no FSM.
        assert!(
            s3_runtime_config(&np).is_err(),
            "s3np must refuse S3 controller options"
        );
        let s3_only = [
            "s3_window_ms",
            "s3_ewma_alpha",
            "s3_miss_streak_threshold",
            "s3_violation_ratio_threshold",
            "s3_target_skew_ms",
            "s3_recovery_fraction",
            "s3_haptic_critical_stable_ms",
            "s3_recovery_stable_ms",
            "s3_cooldown_ms",
            "s3_min_paired_samples",
            "s3_max_window_samples",
            "s3_deadline_max_anchors",
            "s3_effect_timeout_ms",
            "s3_initial_retry_limit",
            "s3_switch_retry_limit",
        ];
        assert_eq!(s3_only.len(), 15, "every S3 option stays s3-exclusive");
        np.s3_window_ms = None;
        np.s3_ewma_alpha = None;
        np.s3_miss_streak_threshold = None;
        np.s3_violation_ratio_threshold = None;
        np.s3_target_skew_ms = None;
        np.s3_recovery_fraction = None;
        np.s3_haptic_critical_stable_ms = None;
        np.s3_recovery_stable_ms = None;
        np.s3_cooldown_ms = None;
        np.s3_min_paired_samples = None;
        np.s3_max_window_samples = None;
        np.s3_deadline_max_anchors = None;
        np.s3_effect_timeout_ms = None;
        np.s3_initial_retry_limit = None;
        np.s3_switch_retry_limit = None;
        assert!(s3_runtime_config(&np).unwrap().is_none());

        assert!(validate_phase4_v5_args(&np).is_ok());
        let meta = phase4_transport(&np).unwrap();
        assert_eq!(meta.arm, "s3np");
        assert_eq!(meta.pc_subgroup_mapping, "frame-per-subgroup");
        assert_eq!(meta.pc_publisher_priority, 1);
        assert_eq!(meta.haptic_publisher_priority, 0);
        assert_eq!(meta.publisher_priority_profile, "relative-haptic0-pc1");
        assert_eq!(meta.pc_delivery_timeout_ms, Some(67));

        // No common-timeline config is built, so no startup window can be
        // recorded as if it had been applied.
        assert!(playout_config(&np).unwrap().is_none());
        let release = s3np_release_config(&np).unwrap().unwrap();
        assert_eq!(release.rule, skew_moq::s3np::ReleaseRule::PerTrackEpoch);
        assert_eq!(
            release.rule.as_str(),
            "per_track_first_object_epoch_plus_d_play"
        );
        assert_eq!(release.rule.playout_clock(), "receiver_monotonic_us");
        assert_eq!(release.d_play_us, 50_000);
        assert_eq!(release.late_tolerance_us, 5_000);
        assert_eq!(release.max_objects_per_track, 64);
        assert_eq!(release.max_span_us, 250_000);

        // The sensitivity variant is selectable and records a DIFFERENT rule
        // name and clock, so no analysis can conflate the two.
        np.s3np_release_rule = Some(CliReleaseRule::AbsoluteTGen);
        let variant = s3np_release_config(&np).unwrap().unwrap();
        assert_eq!(variant.rule, skew_moq::s3np::ReleaseRule::AbsoluteTGen);
        assert_eq!(variant.rule.as_str(), "absolute_t_gen_plus_d_play");
        assert_eq!(variant.rule.playout_clock(), "sender_t_gen_monotonic_us");
        assert_ne!(variant.rule.as_str(), release.rule.as_str());
        np.s3np_release_rule = Some(CliReleaseRule::PerTrackEpoch);

        // Each refusal is checked in place and then undone: `Args` is not
        // `Clone`, and a per-case fixture copy would be the only reason to make
        // it so.
        let cases: [(&str, fn(&mut Args), fn(&mut Args)); 11] = [
            (
                "startup window",
                |a| a.startup_timeout_ms = Some(2_000),
                |a| a.startup_timeout_ms = None,
            ),
            (
                "startup rearm",
                |a| a.startup_rearm_limit = Some(1),
                |a| a.startup_rearm_limit = None,
            ),
            (
                "non-candidate D_play",
                |a| a.d_play_ms = Some(75),
                |a| a.d_play_ms = Some(50),
            ),
            (
                "missing D_play",
                |a| a.d_play_ms = None,
                |a| a.d_play_ms = Some(50),
            ),
            (
                "missing late tolerance",
                |a| a.late_tolerance_ms = None,
                |a| a.late_tolerance_ms = Some(5),
            ),
            (
                "missing late policy",
                |a| a.late_policy = None,
                |a| a.late_policy = Some(CliLatePolicy::DropLate),
            ),
            (
                "missing buffer object bound",
                |a| a.buffer_max_objects_per_track = None,
                |a| a.buffer_max_objects_per_track = Some(64),
            ),
            (
                "missing buffer span bound",
                |a| a.buffer_max_span_ms = None,
                |a| a.buffer_max_span_ms = Some(250),
            ),
            (
                "single track",
                |a| a.tracks = RxTrackSel::Pc,
                |a| a.tracks = RxTrackSel::Both,
            ),
            (
                "shared FIFO",
                |a| a.queue_policy = QueuePolicy::SharedFifo,
                |a| a.queue_policy = QueuePolicy::Separate,
            ),
            (
                "missing release rule",
                |a| a.s3np_release_rule = None,
                |a| a.s3np_release_rule = Some(CliReleaseRule::PerTrackEpoch),
            ),
        ];
        for (label, break_it, restore) in cases {
            break_it(&mut np);
            assert!(
                s3np_release_config(&np).is_err(),
                "s3np must refuse {label}"
            );
            restore(&mut np);
            assert!(s3np_release_config(&np).is_ok(), "restore failed: {label}");
        }

        // The control inherits S3's frozen PC delivery timeout; a different
        // value would silently turn the comparison into a timeout ablation.
        np.pc_delivery_timeout_ms = Some(100);
        assert!(playout_config(&np)
            .unwrap_err()
            .to_string()
            .contains("67ms"));
        np.pc_delivery_timeout_ms = Some(67);

        // ---- s3r: S2 receiver + replayed tier trajectory, pairs PRESERVED --
        //
        // The point of s3r is that NOTHING about the receiver changes: it builds
        // the unchanged S1/S2 common-timeline config (exact-pair epoch, startup
        // window, S2 late policy and buffer bounds) and no pairing-free config.
        let mut sr = np;
        sr.arm = Arm::S3r;
        sr.s3np_release_rule = None;
        sr.startup_timeout_ms = Some(2_000);
        sr.startup_rearm_limit = Some(1);
        sr.pc_delivery_timeout_ms = Some(67);
        sr.duration_s = Some(60.0);

        assert!(validate_phase4_v5_args(&sr).is_ok());
        let meta = phase4_transport(&sr).unwrap();
        assert_eq!(meta.arm, "s3r");
        assert_eq!(meta.pc_subgroup_mapping, "frame-per-subgroup");
        assert_eq!((meta.pc_publisher_priority, meta.haptic_publisher_priority), (1, 0));
        assert_eq!(meta.publisher_priority_profile, "relative-haptic0-pc1");
        assert_eq!(meta.pc_delivery_timeout_ms, Some(67));

        // The pairing scheduler, with S2's parameters and nothing new.
        let common = playout_config(&sr).unwrap().expect("s3r uses the S1 scheduler");
        assert_eq!(common.d_play_us, 50_000);
        assert_eq!(common.startup_timeout_us, 2_000_000);
        assert_eq!(common.startup_rearm_limit, 1);
        assert_eq!(common.late_tolerance_us, 5_000);
        assert_eq!(common.max_objects_per_track, 64);
        assert_eq!(common.max_span_us, 250_000);
        assert!(
            s3np_release_config(&sr).unwrap().is_none(),
            "s3r must not build the pairing-free release config"
        );
        // An S2 fixture with the same flags yields the SAME scheduler config:
        // s3r changes the sender's stream, not the receiver's release policy.
        let mut s2_like = sr;
        s2_like.arm = Arm::S2;
        assert_eq!(playout_config(&s2_like).unwrap().unwrap(), common);
        s2_like.arm = Arm::S3r;
        let mut sr = s2_like;

        // s3r inherits the frozen timeout and still needs the pairing options.
        sr.pc_delivery_timeout_ms = Some(100);
        assert!(playout_config(&sr).unwrap_err().to_string().contains("67ms"));
        sr.pc_delivery_timeout_ms = Some(67);
        sr.startup_timeout_ms = None;
        assert!(playout_config(&sr)
            .unwrap_err()
            .to_string()
            .contains("--startup-timeout-ms"));
        sr.startup_timeout_ms = Some(2_000);
        sr.tracks = RxTrackSel::Pc;
        assert!(playout_config(&sr)
            .unwrap_err()
            .to_string()
            .contains("--tracks both"));
        sr.tracks = RxTrackSel::Both;
        sr.queue_policy = QueuePolicy::SharedFifo;
        assert!(playout_config(&sr).is_err());
        sr.queue_policy = QueuePolicy::Separate;
        // The s3np rule selector is refused: s3r has exactly one release rule.
        sr.s3np_release_rule = Some(CliReleaseRule::AbsoluteTGen);
        assert!(s3np_release_config(&sr)
            .unwrap_err()
            .to_string()
            .contains("requires --arm s3np"));
        sr.s3np_release_rule = None;
        // No S3 controller options either.
        sr.s3_window_ms = Some(1_000);
        assert!(s3_runtime_config(&sr).is_err());
        sr.s3_window_ms = None;
        assert!(s3_runtime_config(&sr).unwrap().is_none());
        assert!(playout_config(&sr).is_ok());

        let mut np = sr;
        np.arm = Arm::S3np;
        np.startup_timeout_ms = None;
        np.startup_rearm_limit = None;
        np.s3np_release_rule = Some(CliReleaseRule::PerTrackEpoch);
        assert!(playout_config(&np).unwrap().is_none());
        assert!(s3np_release_config(&np).unwrap().is_some());

        // And no other arm builds the s3np release config — nor may it claim
        // the release rule.
        np.arm = Arm::S2;
        np.startup_timeout_ms = Some(2_000);
        np.startup_rearm_limit = Some(1);
        assert!(s3np_release_config(&np)
            .unwrap_err()
            .to_string()
            .contains("requires --arm s3np"));
        np.s3np_release_rule = None;
        assert!(s3np_release_config(&np).unwrap().is_none());
    }
}

// ---- S3 switch-barrier ordering-race tests ---------------------------------
//
// `S3ReceiverIngress::push` emits `Scheduler(routed)` before `Applied`, and
// `PlayoutScheduler::push` internally advances the timeline. An overdue
// cancelled-route object above the barrier PTS can therefore already be
// staged as a `Release` in the same batch before the `Applied` arm runs.
// These tests drive the same ingress/scheduler/tracker composition as the
// `run_s3_receiver` event loop, without a network.

#[cfg(test)]
mod s3_barrier_race_tests {
    use super::*;
    use skew_moq::playout::{DROP_BUFFER_SPAN_LIMIT, DROP_LATE, DROP_STARTUP_TIMEOUT};
    use skew_moq::s3_controller::{S3State, S3Transition, TransitionCause};
    use skew_moq::s3_switch::Routes;

    fn routed(
        role: TrackRole,
        route: Route,
        pts_us: u64,
        event_id: u32,
        t_recv: u64,
    ) -> RoutedObject {
        let (track_id, tier) = match role {
            TrackRole::Pc => (
                TRACK_PC,
                match route.name {
                    "pc" => 2,
                    "pc-d7" => 3,
                    "pc-d6" => 4,
                    _ => 99,
                },
            ),
            TrackRole::Haptic => (TRACK_HAPTIC, 0),
        };
        RoutedObject {
            role,
            route,
            object: PlayoutObject {
                header: Header {
                    version: VERSION,
                    track_id,
                    tier,
                    seq: event_id,
                    pts_us,
                    event_id,
                    gen_ts_us: 1,
                    payload_len: 0,
                },
                t_recv,
                bytes: Bytes::new(),
            },
        }
    }

    fn transition(from: S3State, to: S3State, at_us: u64) -> S3Transition {
        S3Transition {
            at_us,
            from,
            to,
            cause: TransitionCause::DeadlineMissStreak,
        }
    }

    fn test_playout() -> PlayoutConfig {
        PlayoutConfig {
            d_play_us: 50_000,
            startup_timeout_us: 2_000_000,
            startup_rearm_limit: 1,
            late_tolerance_us: 50_000,
            max_objects_per_track: 64,
            max_span_us: 2_000_000,
            late_policy: LatePolicy::DropLate,
        }
    }

    /// Mirrors the per-event wiring of `run_s3_receiver`: ingress events feed
    /// the tracker, the route map, the scheduler, and the apply barrier in the
    /// same order, then the trailing `advance` and the dispatch accounting.
    struct Harness {
        ingress: S3ReceiverIngress,
        scheduler: PlayoutScheduler,
        tracker: S3DeadlineTracker,
        object_routes: HashMap<S3ObjectKey, (TrackRole, Route)>,
        released: Vec<S3ObjectKey>,
        dropped: Vec<(S3ObjectKey, &'static str)>,
        barrier_dropped: usize,
        pushed_to_scheduler: usize,
        duplicate_dropped: Vec<(S3ObjectKey, &'static str)>,
    }

    impl Harness {
        fn new() -> Self {
            let gate = S3SwitchGate::new(SwitchConfig {
                effect_timeout_us: 10_000_000,
            })
            .unwrap();
            Self {
                ingress: S3ReceiverIngress::new(gate, 64).unwrap(),
                scheduler: PlayoutScheduler::new(test_playout()).unwrap(),
                tracker: S3DeadlineTracker::new(64).unwrap(),
                object_routes: HashMap::new(),
                released: Vec::new(),
                dropped: Vec::new(),
                barrier_dropped: 0,
                pushed_to_scheduler: 0,
                duplicate_dropped: Vec::new(),
            }
        }

        fn push(&mut self, routed: RoutedObject, now: u64) -> Vec<PlayoutAction> {
            let mut scheduler_actions = Vec::new();
            for event in self.ingress.push(routed, now).unwrap() {
                match event {
                    IngressEvent::Scheduler(routed) => {
                        // Mirrors the receiver's duplicate-identity guard:
                        // an identity the scheduler already knows is
                        // terminally dropped BEFORE any tracker/route/push
                        // registration.
                        if self.scheduler.knows_identity(&routed.object) {
                            self.duplicate_dropped
                                .push((S3ObjectKey::from(&routed.object), DROP_DUPLICATE_IDENTITY));
                            continue;
                        }
                        self.tracker.note_received(&routed.object).unwrap();
                        let key = S3ObjectKey::from(&routed.object);
                        assert!(
                            self.object_routes
                                .insert(key, (routed.role, routed.route))
                                .is_none(),
                            "duplicate S3 scheduler identity"
                        );
                        self.pushed_to_scheduler += 1;
                        scheduler_actions.extend(self.scheduler.push(routed.object, now));
                    }
                    IngressEvent::Drop { .. } => {
                        self.barrier_dropped += 1;
                    }
                    IngressEvent::Applied(applied) => {
                        apply_s3_route_barrier(
                            &applied,
                            &mut self.scheduler,
                            &mut scheduler_actions,
                            &self.object_routes,
                            &mut self.tracker,
                        )
                        .unwrap();
                    }
                }
            }
            scheduler_actions.extend(self.scheduler.advance(now));
            self.dispatch(&scheduler_actions, now);
            scheduler_actions
        }

        /// The receiver's end-of-iteration expiry + bound check (P2), calling
        /// the production function so the ordering is fixed by the test.
        fn advance_tracker(&mut self, now: u64) -> Vec<S3Observation> {
            advance_tracker_checked(&mut self.tracker, &self.scheduler, now)
                .map_err(|error| error.message())
                .unwrap()
        }

        /// Mirrors `dispatch_s3_playout_actions` accounting. The route-map
        /// removal is the conservation check: exactly one terminal action per
        /// scheduler-entered object, never two.
        fn dispatch(&mut self, actions: &[PlayoutAction], now: u64) {
            // The production settlement function itself, not a copy of it.
            settle_tracker_batch(&mut self.tracker, actions, now).unwrap();
            for action in actions {
                let key = S3ObjectKey::from(action.object());
                assert!(
                    self.object_routes.remove(&key).is_some(),
                    "missing S3 route for terminal scheduler action"
                );
                match action {
                    PlayoutAction::Release(_) => self.released.push(key),
                    PlayoutAction::Drop { reason, .. } => self.dropped.push((key, reason)),
                }
            }
        }
    }

    /// Required test 1 — the ordering race itself. Recovery -> Normal where
    /// the unchanged-route haptic anchor arrives last, `now` is beyond
    /// several deadlines, and the cancelled PC route has objects above the
    /// barrier PTS already overdue in the buffer. `scheduler.push(anchor)`
    /// stages them as releases before the `Applied` event is handled; every
    /// such object must still end as exactly one `stale_tier` terminal drop,
    /// zero releases, and no retained tracker observation.
    #[test]
    fn overdue_cancelled_route_releases_staged_before_apply_become_stale_drops() {
        let mut h = Harness::new();
        let gen0 = h.ingress.gate().active_routes();

        // Exact startup pair on generation-0 routes: epoch at now=2_000, so
        // due(pts) = 52_000 + pts.
        h.push(routed(TrackRole::Pc, gen0.pc, 0, 1, 1_000), 1_000);
        h.push(routed(TrackRole::Haptic, gen0.haptic, 0, 1, 2_000), 2_000);
        assert!(h.scheduler.is_started());
        h.tracker.activate().unwrap();

        // Normal -> HapticCritical (both routes change), applied at pts 10_000.
        let first = h
            .ingress
            .request(
                transition(S3State::Normal, S3State::HapticCritical, 3_000),
                3_000,
            )
            .unwrap();
        h.ingress.subscribe_ok(TrackRole::Pc, 3_100).unwrap();
        h.ingress.subscribe_ok(TrackRole::Haptic, 3_200).unwrap();
        h.push(
            routed(TrackRole::Pc, first.target.pc, 10_000, 2, 3_300),
            3_300,
        );
        h.push(
            routed(TrackRole::Haptic, first.target.haptic, 10_000, 2, 3_400),
            3_400,
        );

        // HapticCritical -> Recovery (both change), applied at pts 20_000.
        let second = h
            .ingress
            .request(
                transition(S3State::HapticCritical, S3State::Recovery, 4_000),
                4_000,
            )
            .unwrap();
        h.ingress.subscribe_ok(TrackRole::Pc, 4_100).unwrap();
        h.ingress.subscribe_ok(TrackRole::Haptic, 4_200).unwrap();
        h.push(
            routed(TrackRole::Pc, second.target.pc, 20_000, 3, 4_300),
            4_300,
        );
        h.push(
            routed(TrackRole::Haptic, second.target.haptic, 20_000, 3, 4_400),
            4_400,
        );
        let recovery = h.ingress.gate().active_routes();
        assert_eq!(recovery.pc.name, "pc-d7");

        // Old-route PC objects above the coming barrier (pts 30_000), plus a
        // current-route haptic sibling for pts 60_000 that must survive.
        h.push(routed(TrackRole::Pc, recovery.pc, 60_000, 6, 5_000), 5_000);
        h.push(routed(TrackRole::Pc, recovery.pc, 70_000, 7, 5_100), 5_100);
        h.push(
            routed(TrackRole::Haptic, recovery.haptic, 60_000, 6, 5_200),
            5_200,
        );

        // Recovery -> Normal: only PC changes; haptic stays current.
        let third = h
            .ingress
            .request(transition(S3State::Recovery, S3State::Normal, 6_000), 6_000)
            .unwrap();
        assert!(third.pc_changed && !third.haptic_changed);
        h.ingress.subscribe_ok(TrackRole::Pc, 6_100).unwrap();
        assert!(h
            .push(
                routed(TrackRole::Pc, third.target.pc, 30_000, 4, 7_000),
                7_000
            )
            .is_empty());

        // The unchanged-route haptic anchor arrives LAST, with `now` beyond
        // the deadlines of pts 30_000/60_000/70_000 (due 82k/112k/122k, late
        // tolerance 50k keeps 60k/70k releasable).
        let actions = h.push(
            routed(TrackRole::Haptic, recovery.haptic, 30_000, 4, 130_000),
            130_000,
        );

        let stale: Vec<&PlayoutAction> = actions
            .iter()
            .filter(|action| {
                matches!(
                    action,
                    PlayoutAction::Drop {
                        reason: DROP_STALE_TIER,
                        ..
                    }
                )
            })
            .collect();
        assert_eq!(stale.len(), 2, "both overdue cancelled-route objects");
        for action in &stale {
            let header = action.object().header;
            assert_eq!(header.track_id, TRACK_PC);
            assert_eq!(header.tier, 3, "cancelled pc-d7 route");
            assert!(header.pts_us > 30_000);
        }
        // Zero releases escaped for the cancelled route above the barrier.
        for action in &actions {
            if let PlayoutAction::Release(object) = action {
                assert!(
                    object.header.track_id == TRACK_HAPTIC,
                    "cancelled-route PC release escaped the barrier: {:?}",
                    object.header
                );
            }
        }
        assert_eq!(
            actions
                .iter()
                .filter(|action| matches!(action, PlayoutAction::Release(_)))
                .count(),
            2,
            "haptic pts 30_000 anchor and haptic pts 60_000 still release"
        );

        // Scheduler terminal set holds the converted identities: re-pushing an
        // overdue duplicate must be ignored instead of being emitted again.
        let duplicate = routed(TrackRole::Pc, recovery.pc, 60_000, 6, 131_000).object;
        assert!(h.scheduler.push(duplicate, 131_000).is_empty());

        // The tracker retained no observation for the evicted objects: the
        // matching haptic anchors now report a plain PC deadline miss, never a
        // fabricated exact-pair release skew.
        let observations = h.tracker.advance(&h.scheduler, 130_000).unwrap();
        assert_eq!(observations.len(), 2, "pts 30_000 and pts 60_000 anchors");
        assert!(observations.iter().all(|obs| obs.deadline_miss));
        assert!(observations.iter().all(|obs| obs.abs_skew_us.is_none()));
        assert_eq!(h.tracker.next_wakeup_us(&h.scheduler), None);

        // Accounting conservation: every scheduler-entered object produced
        // exactly one terminal action (dispatch panics on double emission).
        assert_eq!(h.pushed_to_scheduler, 6);
        assert_eq!(h.released.len() + h.dropped.len(), 6);
        assert!(h.object_routes.is_empty());
        assert_eq!(
            h.dropped
                .iter()
                .filter(|(_, reason)| *reason == DROP_STALE_TIER)
                .count(),
            2
        );
        // Barrier-only target objects (2 + 2 + 1 across the three applies)
        // were terminally dropped by the ingress, never by the scheduler.
        assert_eq!(h.barrier_dropped, 5);
    }

    /// Required test 2 — applying the same cancellation twice must not double
    /// count: converted actions stay converted, the buffered pass finds
    /// nothing, and release+drop actions still conserve the pushed objects.
    #[test]
    fn repeated_apply_filtering_is_idempotent_and_conserves_accounting() {
        let route = Route {
            name: "pc-d7",
            generation: 2,
        };
        let mut scheduler = PlayoutScheduler::new(test_playout()).unwrap();
        let mut tracker = S3DeadlineTracker::new(64).unwrap();
        let mut object_routes: HashMap<S3ObjectKey, (TrackRole, Route)> = HashMap::new();

        let gen0 = Routes {
            pc: Route {
                name: "pc",
                generation: 0,
            },
            haptic: Route {
                name: "haptic",
                generation: 0,
            },
        };
        let mut pushed = 0usize;
        for routed_object in [
            routed(TrackRole::Pc, gen0.pc, 0, 1, 1_000),
            routed(TrackRole::Haptic, gen0.haptic, 0, 1, 2_000),
            routed(TrackRole::Pc, route, 60_000, 6, 3_000),
            routed(TrackRole::Pc, route, 70_000, 7, 3_100),
        ] {
            tracker.note_received(&routed_object.object).unwrap();
            object_routes.insert(
                S3ObjectKey::from(&routed_object.object),
                (routed_object.role, routed_object.route),
            );
            pushed += 1;
            let now = routed_object.object.t_recv;
            assert!(scheduler.push(routed_object.object, now).is_empty());
        }

        // Everything is overdue: pts 0 is beyond tolerance (late drops), the
        // pts 60k/70k pc-d7 objects are staged as releases.
        let mut actions = scheduler.advance(130_000);
        assert_eq!(actions.len(), pushed);

        let applied = SwitchApplied {
            decision_at_us: 6_000,
            request_at_us: 6_000,
            effect_at_us: 130_000,
            request_to_effect_us: 124_000,
            from: S3State::Recovery,
            to: S3State::Normal,
            cause: TransitionCause::DeadlineMissStreak,
            exact_pts_us: 30_000,
            exact_event_id: 4,
            active: Routes {
                pc: Route {
                    name: "pc",
                    generation: 3,
                },
                haptic: Route {
                    name: "haptic",
                    generation: 0,
                },
            },
            cancel_pc: Some(route),
            cancel_haptic: None,
        };

        let snapshot = |actions: &[PlayoutAction]| -> Vec<(S3ObjectKey, Option<&'static str>)> {
            actions
                .iter()
                .map(|action| match action {
                    PlayoutAction::Release(object) => (S3ObjectKey::from(object), None),
                    PlayoutAction::Drop { object, reason, .. } => {
                        (S3ObjectKey::from(object), Some(*reason))
                    }
                })
                .collect()
        };

        apply_s3_route_barrier(
            &applied,
            &mut scheduler,
            &mut actions,
            &object_routes,
            &mut tracker,
        )
        .unwrap();
        let first_pass = snapshot(&actions);
        assert_eq!(actions.len(), pushed, "no action added or lost");
        assert_eq!(
            first_pass
                .iter()
                .filter(|(_, reason)| *reason == Some(DROP_STALE_TIER))
                .count(),
            2
        );
        assert_eq!(
            first_pass
                .iter()
                .filter(|(_, reason)| reason.is_none())
                .count(),
            0,
            "no release survives for the cancelled route above the barrier"
        );

        // Second application of the identical cancellation: byte-for-byte the
        // same staged actions, an empty buffered eviction, no double drops.
        apply_s3_route_barrier(
            &applied,
            &mut scheduler,
            &mut actions,
            &object_routes,
            &mut tracker,
        )
        .unwrap();
        assert_eq!(snapshot(&actions), first_pass);
        assert_eq!(scheduler.buffered_counts(), (0, 0));

        // Terminal-set consistency: the converted identities can never be
        // scheduled again.
        for (pts_us, event_id) in [(60_000, 6), (70_000, 7)] {
            let duplicate = routed(TrackRole::Pc, route, pts_us, event_id, 131_000).object;
            assert!(scheduler.push(duplicate, 131_000).is_empty());
        }
    }

    /// Required test 3 — one-role transition: with only the PC route
    /// cancelled, staged haptic releases (and PC objects at the barrier PTS)
    /// must remain releases; only cancelled-route PC objects above the
    /// barrier convert.
    #[test]
    fn one_role_cancellation_leaves_haptic_and_at_barrier_releases_untouched() {
        let pc_route = Route {
            name: "pc-d7",
            generation: 2,
        };
        let haptic_route = Route {
            name: "haptic",
            generation: 2,
        };
        let mut scheduler = PlayoutScheduler::new(test_playout()).unwrap();
        let mut tracker = S3DeadlineTracker::new(64).unwrap();
        let mut object_routes: HashMap<S3ObjectKey, (TrackRole, Route)> = HashMap::new();

        for routed_object in [
            routed(TrackRole::Pc, pc_route, 0, 1, 1_000),
            routed(TrackRole::Haptic, haptic_route, 0, 1, 2_000),
            // At the barrier PTS: must stay a release.
            routed(TrackRole::Pc, pc_route, 30_000, 4, 3_000),
            // Above the barrier on the cancelled route: must convert.
            routed(TrackRole::Pc, pc_route, 60_000, 6, 3_100),
            // Above the barrier on the unchanged haptic route: must stay.
            routed(TrackRole::Haptic, haptic_route, 60_000, 6, 3_200),
        ] {
            tracker.note_received(&routed_object.object).unwrap();
            object_routes.insert(
                S3ObjectKey::from(&routed_object.object),
                (routed_object.role, routed_object.route),
            );
            let now = routed_object.object.t_recv;
            scheduler.push(routed_object.object, now);
        }

        // now=130_000: pts 0 is late-dropped, pts 30_000/60_000 stage releases.
        let mut actions = scheduler.advance(130_000);
        let applied = SwitchApplied {
            decision_at_us: 6_000,
            request_at_us: 6_000,
            effect_at_us: 130_000,
            request_to_effect_us: 124_000,
            from: S3State::Recovery,
            to: S3State::Normal,
            cause: TransitionCause::DeadlineMissStreak,
            exact_pts_us: 30_000,
            exact_event_id: 4,
            active: Routes {
                pc: Route {
                    name: "pc",
                    generation: 3,
                },
                haptic: haptic_route,
            },
            cancel_pc: Some(pc_route),
            cancel_haptic: None,
        };
        apply_s3_route_barrier(
            &applied,
            &mut scheduler,
            &mut actions,
            &object_routes,
            &mut tracker,
        )
        .unwrap();

        let mut releases = Vec::new();
        let mut stale = Vec::new();
        for action in &actions {
            match action {
                PlayoutAction::Release(object) => {
                    releases.push((object.header.track_id, object.header.pts_us));
                }
                PlayoutAction::Drop {
                    object,
                    reason: DROP_STALE_TIER,
                    ..
                } => stale.push((object.header.track_id, object.header.pts_us)),
                PlayoutAction::Drop { .. } => {}
            }
        }
        releases.sort_unstable();
        assert_eq!(
            releases,
            vec![(TRACK_PC, 30_000), (TRACK_HAPTIC, 60_000)],
            "at-barrier PC and unchanged-route haptic stay releases"
        );
        assert_eq!(stale, vec![(TRACK_PC, 60_000)]);
    }

    /// Confirmed-leak regression (run p4g5cdyn_..._s3, route_residue=1): the
    /// first copy of one header identity arrives on the current route and is
    /// terminally evicted by the switch barrier; the SAME identity then
    /// arrives on the NEW current route. Before the guard, that second copy
    /// registered a tracker arrival and an `object_routes` entry while
    /// `scheduler.push` silently ignored it (terminal-set dedup), so no
    /// terminal action ever removed the entry and shutdown failed with route
    /// residue. It must instead become exactly one `duplicate_identity`
    /// terminal drop with no registration at all.
    #[test]
    fn duplicate_identity_after_terminal_first_copy_is_dropped_without_residue() {
        let mut h = Harness::new();
        let gen0 = h.ingress.gate().active_routes();

        // Exact startup pair on generation 0: epoch at now=2_000, so
        // due(pts) = 52_000 + pts.
        h.push(routed(TrackRole::Pc, gen0.pc, 0, 1, 1_000), 1_000);
        h.push(routed(TrackRole::Haptic, gen0.haptic, 0, 1, 2_000), 2_000);
        assert!(h.scheduler.is_started());
        h.tracker.activate().unwrap();

        // First copy on the soon-cancelled current haptic route, above the
        // coming barrier: enters the scheduler buffer.
        h.push(
            routed(TrackRole::Haptic, gen0.haptic, 30_000, 4, 3_000),
            3_000,
        );
        assert_eq!(h.pushed_to_scheduler, 3);

        // Normal -> HapticCritical (both routes change); the exact pair at
        // pts 10_000 applies the switch and the barrier terminally evicts the
        // buffered generation-0 haptic pts 30_000 as `stale_tier`.
        let request = h
            .ingress
            .request(
                transition(S3State::Normal, S3State::HapticCritical, 4_000),
                4_000,
            )
            .unwrap();
        h.ingress.subscribe_ok(TrackRole::Pc, 4_100).unwrap();
        h.ingress.subscribe_ok(TrackRole::Haptic, 4_200).unwrap();
        h.push(
            routed(TrackRole::Pc, request.target.pc, 10_000, 2, 4_300),
            4_300,
        );
        h.push(
            routed(TrackRole::Haptic, request.target.haptic, 10_000, 2, 4_400),
            4_400,
        );
        assert_eq!(
            h.dropped
                .iter()
                .filter(|(key, reason)| *reason == DROP_STALE_TIER && key.pts_us == 30_000)
                .count(),
            1,
            "first copy is terminal via the barrier eviction"
        );
        let current = h.ingress.gate().active_routes();
        assert_ne!(current.haptic, gen0.haptic, "haptic route switched");

        // The SAME header identity arrives moments later on the new current
        // route (CurrentReleaseEligible at the ingress).
        let before = h.scheduler.buffered_counts();
        let actions = h.push(
            routed(TrackRole::Haptic, current.haptic, 30_000, 4, 5_000),
            5_000,
        );
        assert!(actions.is_empty(), "duplicate stages no scheduler action");
        assert_eq!(h.scheduler.buffered_counts(), before, "scheduler untouched");
        assert_eq!(h.duplicate_dropped.len(), 1, "exactly one duplicate drop");
        let (dup_key, dup_reason) = h.duplicate_dropped[0];
        assert_eq!(dup_reason, DROP_DUPLICATE_IDENTITY);
        assert_eq!(
            (dup_key.track_id, dup_key.pts_us, dup_key.event_id),
            (TRACK_HAPTIC, 30_000, 4)
        );

        // The tracker holds no observation for the duplicate: its arrival was
        // never re-registered after `forget_evicted`, so only pair pts 0
        // remains pending and it produces nothing without releases.
        let observations = h.tracker.advance(&h.scheduler, 130_000).unwrap();
        assert!(
            observations.is_empty(),
            "no fabricated observation from the duplicate: {observations:?}"
        );

        // Drain everything and check conservation: every scheduler-entered
        // object yields exactly one terminal record and no route residue.
        let actions = h.scheduler.advance(130_000);
        h.dispatch(&actions, 130_000);
        assert!(h.object_routes.is_empty(), "no route residue at shutdown");
        assert_eq!(
            h.released.len() + h.dropped.len(),
            h.pushed_to_scheduler,
            "terminal records == pushed objects"
        );
        assert_eq!(
            h.dropped
                .iter()
                .filter(|(key, _)| key.pts_us == 30_000)
                .count(),
            1,
            "the identity has exactly one scheduler-side terminal record"
        );
    }

    /// Buffered variant of the same leak: the first copy is still buffered on
    /// the cancelled route (pts at/below the barrier survives on its frozen
    /// deadline) when the duplicate arrives on the new current route. The
    /// duplicate gets one `duplicate_identity` drop and the original still
    /// releases exactly once at its frozen deadline.
    #[test]
    fn duplicate_identity_while_original_buffered_drops_duplicate_and_releases_original_once() {
        let mut h = Harness::new();
        let gen0 = h.ingress.gate().active_routes();

        h.push(routed(TrackRole::Pc, gen0.pc, 0, 1, 1_000), 1_000);
        h.push(routed(TrackRole::Haptic, gen0.haptic, 0, 1, 2_000), 2_000);
        assert!(h.scheduler.is_started());
        h.tracker.activate().unwrap();

        // First copy below the coming barrier: survives the switch buffered.
        h.push(
            routed(TrackRole::Haptic, gen0.haptic, 5_000, 2, 3_000),
            3_000,
        );

        let request = h
            .ingress
            .request(
                transition(S3State::Normal, S3State::HapticCritical, 4_000),
                4_000,
            )
            .unwrap();
        h.ingress.subscribe_ok(TrackRole::Pc, 4_100).unwrap();
        h.ingress.subscribe_ok(TrackRole::Haptic, 4_200).unwrap();
        h.push(
            routed(TrackRole::Pc, request.target.pc, 10_000, 3, 4_300),
            4_300,
        );
        h.push(
            routed(TrackRole::Haptic, request.target.haptic, 10_000, 3, 4_400),
            4_400,
        );
        assert!(
            h.dropped.is_empty(),
            "pts 5_000 <= barrier 10_000 stays buffered on its frozen deadline"
        );
        let current = h.ingress.gate().active_routes();
        assert_ne!(current.haptic, gen0.haptic);

        // Duplicate identity on the new current route while the original is
        // still buffered: one duplicate drop, nothing else changes.
        let before = h.scheduler.buffered_counts();
        let actions = h.push(
            routed(TrackRole::Haptic, current.haptic, 5_000, 2, 4_500),
            4_500,
        );
        assert!(actions.is_empty());
        assert_eq!(h.scheduler.buffered_counts(), before);
        assert_eq!(h.duplicate_dropped.len(), 1);
        assert_eq!(h.duplicate_dropped[0].1, DROP_DUPLICATE_IDENTITY);
        assert_eq!(h.duplicate_dropped[0].0.pts_us, 5_000);

        // The original still releases exactly once, on time at its frozen
        // deadline due(5_000) = 57_000 (pts 0 is within the late tolerance).
        let actions = h.scheduler.advance(57_000);
        h.dispatch(&actions, 57_000);
        assert_eq!(
            h.released
                .iter()
                .filter(|key| key.track_id == TRACK_HAPTIC && key.pts_us == 5_000)
                .count(),
            1
        );
        assert!(h.dropped.is_empty(), "no scheduler-side drop in this run");
        assert!(h.object_routes.is_empty());
        assert_eq!(h.released.len() + h.dropped.len(), h.pushed_to_scheduler);
    }

    /// Non-duplicate control: DISTINCT identities delivered across the two
    /// routes flow unchanged — no `duplicate_identity` drop, every object
    /// releases, and conservation holds.
    #[test]
    fn distinct_identities_on_two_routes_flow_unchanged() {
        let mut h = Harness::new();
        let gen0 = h.ingress.gate().active_routes();

        h.push(routed(TrackRole::Pc, gen0.pc, 0, 1, 1_000), 1_000);
        h.push(routed(TrackRole::Haptic, gen0.haptic, 0, 1, 2_000), 2_000);
        assert!(h.scheduler.is_started());
        h.tracker.activate().unwrap();

        // Old-route identity below the barrier survives the switch.
        h.push(
            routed(TrackRole::Haptic, gen0.haptic, 5_000, 2, 3_000),
            3_000,
        );

        let request = h
            .ingress
            .request(
                transition(S3State::Normal, S3State::HapticCritical, 4_000),
                4_000,
            )
            .unwrap();
        h.ingress.subscribe_ok(TrackRole::Pc, 4_100).unwrap();
        h.ingress.subscribe_ok(TrackRole::Haptic, 4_200).unwrap();
        h.push(
            routed(TrackRole::Pc, request.target.pc, 10_000, 3, 4_300),
            4_300,
        );
        h.push(
            routed(TrackRole::Haptic, request.target.haptic, 10_000, 3, 4_400),
            4_400,
        );
        let current = h.ingress.gate().active_routes();

        // A DISTINCT identity on the new current route.
        h.push(
            routed(TrackRole::Haptic, current.haptic, 30_000, 4, 4_500),
            4_500,
        );
        assert!(
            h.duplicate_dropped.is_empty(),
            "no duplicate drop for distinct identities"
        );
        assert_eq!(h.pushed_to_scheduler, 4);

        // Drain at due(30_000) = 82_000: pts 0 and pts 5_000 are within the
        // late tolerance, so all four objects release.
        let actions = h.scheduler.advance(82_000);
        h.dispatch(&actions, 82_000);
        assert_eq!(h.released.len(), 4);
        assert!(h.dropped.is_empty());
        assert!(h.duplicate_dropped.is_empty());
        assert!(h.object_routes.is_empty());
        assert_eq!(h.released.len() + h.dropped.len(), h.pushed_to_scheduler);
    }

    // ---- S3 FSM 구현계약 §2.1 (2026-08-10 개정) 회귀검사 ----
    //
    // Before this amendment the deadline tracker registered every arriving
    // anchor but only released entries via post-epoch haptic-keyed expiry or
    // route-barrier eviction. Objects the scheduler terminally dropped stayed
    // behind, which produced two observed failures: the receiver died with
    // "anchor bound exceeded" on a run that never formed an epoch, and every
    // S3 run that did form one opened with a forced
    // `Normal -> Haptic-Critical` transition built from pre-epoch anchors that
    // never had a valid deadline.

    /// 회귀 1 — 증상 1. A run whose epoch never forms must not grow the
    /// tracker without bound. The pre-amendment code stored one entry per
    /// arriving anchor for the whole run and aborted at `max_anchors + 1`.
    #[test]
    fn pre_epoch_anchors_do_not_accumulate_when_the_epoch_never_forms() {
        let mut h = Harness::new();
        let gen0 = h.ingress.gate().active_routes();
        let max = h.tracker.max_anchors();

        // Haptic only, so no exact pair can ever start the epoch. Far more
        // anchors than the bound, spread past both startup windows so the
        // 2s timeout and its single re-arm both fire.
        let mut now = 1_000;
        for event_id in 1..=(max as u32 * 4) {
            let pts_us = u64::from(event_id - 1) * 33_333;
            h.push(
                routed(TrackRole::Haptic, gen0.haptic, pts_us, event_id, now),
                now,
            );
            now += 33_333;
        }

        assert!(!h.scheduler.is_started(), "epoch must never form");
        h.tracker
            .check_bounds()
            .expect("pre-epoch cleanup must keep the tracker bounded");
        let (pc_arrivals, haptic_arrivals, ..) = h.tracker.occupancy();
        assert_eq!(pc_arrivals, 0);
        assert!(
            haptic_arrivals <= max,
            "haptic arrivals {haptic_arrivals} exceeded bound {max}"
        );
    }

    /// 회귀 2 — 증상 2, 계약 §2.1 규칙 B. Anchors terminally dropped before the
    /// epoch existed must not produce controller observations once it does.
    /// This is the forced first transition: the pre-amendment tracker replayed
    /// them all as `deadline_miss` at the instant of activation.
    #[test]
    fn pre_epoch_startup_timeout_drops_produce_no_deadline_miss_after_the_epoch() {
        let mut h = Harness::new();
        let gen0 = h.ingress.gate().active_routes();

        // Haptic-only anchors, then let both startup windows expire so they
        // are terminally dropped as `startup_timeout`.
        for event_id in 1..=3u32 {
            let pts_us = u64::from(event_id - 1) * 33_333;
            h.push(
                routed(TrackRole::Haptic, gen0.haptic, pts_us, event_id, 1_000),
                1_000,
            );
        }
        let actions = h.push(
            routed(TrackRole::Haptic, gen0.haptic, 100_000, 4, 2_100_000),
            2_100_000,
        );
        assert!(
            actions.iter().any(|action| matches!(
                action,
                PlayoutAction::Drop {
                    reason: DROP_STARTUP_TIMEOUT,
                    ..
                }
            )),
            "the first startup window must expire"
        );
        assert!(!h.scheduler.is_started());
        // `push` buffers the new object before running `advance`, so the
        // expiring window terminally drops it too and nothing is left
        // registered.
        let (_, haptic_arrivals, ..) = h.tracker.occupancy();
        assert_eq!(haptic_arrivals, 0, "the expired window drained the tracker");

        // A real exact pair now forms the epoch, and the tracker activates
        // exactly as the receiver does.
        h.push(
            routed(TrackRole::Pc, gen0.pc, 200_000, 7, 2_200_000),
            2_200_000,
        );
        h.push(
            routed(TrackRole::Haptic, gen0.haptic, 200_000, 7, 2_200_100),
            2_200_100,
        );
        assert!(h.scheduler.is_started(), "exact pair must start the epoch");
        h.tracker.activate().unwrap();

        // Every dropped pre-epoch anchor has a deadline in the past now, so
        // the pre-amendment tracker emitted a `deadline_miss` for each.
        let observations = h.advance_tracker(3_000_000);
        assert!(
            observations
                .iter()
                .all(|observation| !observation.deadline_miss),
            "pre-epoch losses must not reach the controller: {observations:?}"
        );
    }

    /// 회귀 3 — 계약 §2.1 규칙 C. `push` runs `enforce_bounds` before
    /// `try_start`, so a buffer-limit drop and epoch formation can share one
    /// call. Classifying by drop reason, or by the scheduler state observed
    /// after the batch, would leave that object registered.
    #[test]
    fn buffer_limit_drop_in_the_same_push_that_forms_the_epoch_is_forgotten() {
        let mut config = test_playout();
        // Small enough that the span rule fires while the epoch is still
        // absent, using anchors the tracker actually keys on.
        config.max_span_us = 100_000;
        let mut h = Harness::new();
        h.scheduler = PlayoutScheduler::new(config).unwrap();
        let gen0 = h.ingress.gate().active_routes();

        // Old haptic anchor, then a PC/haptic exact pair far enough ahead that
        // inserting it violates the span bound and evicts the old anchor in
        // the same `push` that starts the epoch.
        h.push(routed(TrackRole::Haptic, gen0.haptic, 0, 1, 1_000), 1_000);
        h.push(routed(TrackRole::Pc, gen0.pc, 900_000, 28, 1_100), 1_100);
        let actions = h.push(
            routed(TrackRole::Haptic, gen0.haptic, 900_000, 28, 1_200),
            1_200,
        );

        assert!(h.scheduler.is_started(), "the exact pair starts the epoch");
        let evicted: Vec<_> = actions
            .iter()
            .filter(|action| {
                matches!(
                    action,
                    PlayoutAction::Drop {
                        reason: DROP_BUFFER_SPAN_LIMIT,
                        ..
                    }
                )
            })
            .collect();
        assert_eq!(
            evicted.len(),
            1,
            "the old anchor is span-evicted: {actions:?}"
        );
        assert!(
            evicted[0].is_pre_epoch_drop(),
            "the drop was emitted before try_start, so it is pre-epoch"
        );

        h.tracker.activate().unwrap();
        let observations = h.advance_tracker(3_000_000);
        assert!(
            observations
                .iter()
                .all(|observation| !observation.deadline_miss),
            "the span-evicted pre-epoch anchor must not become a miss: {observations:?}"
        );
    }

    /// 회귀 4 — P2. The bound is checked once per iteration, after this
    /// batch's terminal cleanup and `advance`. Checking on insert aborted at
    /// the boundary before the scheduler's own eviction could run.
    #[test]
    fn arrival_at_the_buffer_bound_is_evicted_before_the_bound_check() {
        let mut config = test_playout();
        config.max_objects_per_track = 4;
        let mut h = Harness::new();
        h.scheduler = PlayoutScheduler::new(config).unwrap();
        h.tracker = S3DeadlineTracker::new(4).unwrap();
        let gen0 = h.ingress.gate().active_routes();

        // Fill the haptic buffer to its bound and then keep going. Each new
        // arrival evicts the oldest, so settled occupancy never exceeds it.
        for event_id in 1..=12u32 {
            let pts_us = u64::from(event_id - 1) * 33_333;
            h.push(
                routed(TrackRole::Haptic, gen0.haptic, pts_us, event_id, 1_000),
                1_000,
            );
            h.tracker
                .check_bounds()
                .expect("settled occupancy must stay within the bound");
        }
        let (_, haptic_arrivals, ..) = h.tracker.occupancy();
        assert!(haptic_arrivals <= 4, "haptic arrivals {haptic_arrivals}");
    }

    /// 회귀 5 — 계약 §2.1 규칙 E, the counterexample that killed the withdrawn
    /// PC-only expiry proposal. A PC released at its deadline whose haptic
    /// counterpart lands within `late_tolerance` still yields a real pair
    /// observation, NOT a deadline miss. Any future PC-only expiry rule must
    /// keep this test passing.
    #[test]
    fn pc_first_with_a_late_but_tolerated_haptic_still_yields_a_pair_observation() {
        let mut h = Harness::new();
        let gen0 = h.ingress.gate().active_routes();

        // Epoch from an exact pair at pts 0: due(pts) = 52_000 + pts.
        h.push(routed(TrackRole::Pc, gen0.pc, 0, 1, 1_000), 1_000);
        h.push(routed(TrackRole::Haptic, gen0.haptic, 0, 1, 2_000), 2_000);
        assert!(h.scheduler.is_started());
        h.tracker.activate().unwrap();
        let actions = h.scheduler.advance(52_000);
        h.dispatch(&actions, 52_000);
        h.advance_tracker(52_000);

        // Next anchor: PC arrives and is released at its deadline while the
        // haptic counterpart has not arrived at all.
        let pc_deadline = 52_000 + 100_000;
        h.push(routed(TrackRole::Pc, gen0.pc, 100_000, 4, 60_000), 60_000);
        let actions = h.scheduler.advance(pc_deadline);
        h.dispatch(&actions, pc_deadline);
        assert!(
            actions
                .iter()
                .any(|action| matches!(action, PlayoutAction::Release(object)
                    if object.header.pts_us == 100_000)),
            "PC is released at its own deadline: {actions:?}"
        );
        let observations = h.advance_tracker(pc_deadline);
        assert!(
            observations.is_empty(),
            "a PC-only anchor produces nothing yet: {observations:?}"
        );

        // The haptic counterpart lands 5ms late — inside the 50ms tolerance of
        // `test_playout`, so the scheduler still releases it.
        let haptic_arrival = pc_deadline + 5_000;
        let actions = h.push(
            routed(TrackRole::Haptic, gen0.haptic, 100_000, 4, haptic_arrival),
            haptic_arrival,
        );
        assert!(
            actions
                .iter()
                .any(|action| matches!(action, PlayoutAction::Release(object)
                    if object.header.pts_us == 100_000
                        && object.header.track_id == TRACK_HAPTIC)),
            "a tolerated late haptic is released, not dropped: {actions:?}"
        );

        let observations = h.advance_tracker(haptic_arrival);
        let paired: Vec<_> = observations
            .iter()
            .filter(|observation| observation.abs_skew_us.is_some())
            .collect();
        assert_eq!(
            paired.len(),
            1,
            "the pair must be observed: {observations:?}"
        );
        assert!(!paired[0].deadline_miss, "PC met its deadline");
        assert_eq!(paired[0].abs_skew_us, Some(5_000));
    }

    /// 회귀 6 — 계약 §2.1 규칙 D. Post-epoch drops keep their existing
    /// observation behaviour; only pre-epoch losses are withheld. A PC dropped
    /// as `late` after the epoch must still register as a deadline miss for
    /// its anchor.
    #[test]
    fn post_epoch_late_drop_still_reports_a_deadline_miss() {
        let mut h = Harness::new();
        let gen0 = h.ingress.gate().active_routes();

        h.push(routed(TrackRole::Pc, gen0.pc, 0, 1, 1_000), 1_000);
        h.push(routed(TrackRole::Haptic, gen0.haptic, 0, 1, 2_000), 2_000);
        assert!(h.scheduler.is_started());
        h.tracker.activate().unwrap();
        // Drain the epoch-forming pair at its own deadline so it cannot be
        // swept up by the late sweep below.
        let actions = h.scheduler.advance(52_000);
        h.dispatch(&actions, 52_000);
        h.advance_tracker(52_000);

        // PC for the next anchor arrives long after its deadline plus the
        // tolerance, so the scheduler drops it as `late` post-epoch.
        let arrival = 52_000 + 100_000 + 500_000;
        let actions = h.push(routed(TrackRole::Pc, gen0.pc, 100_000, 4, arrival), arrival);
        let late: Vec<_> = actions
            .iter()
            .filter(|action| {
                matches!(
                    action,
                    PlayoutAction::Drop {
                        reason: DROP_LATE,
                        ..
                    }
                )
            })
            .collect();
        assert_eq!(late.len(), 1, "PC is dropped as late: {actions:?}");
        assert!(
            !late[0].is_pre_epoch_drop(),
            "a post-epoch drop must not be treated as pre-epoch"
        );

        h.push(
            routed(TrackRole::Haptic, gen0.haptic, 100_000, 4, arrival + 1_000),
            arrival + 1_000,
        );
        let observations = h.advance_tracker(arrival + 1_000);
        assert!(
            observations
                .iter()
                .any(|observation| observation.deadline_miss),
            "the anchor's PC missed its deadline and must still be reported: {observations:?}"
        );
    }

    /// 회귀 9 — 계약 §2.1 규칙 B, the path P1 alone does NOT cover.
    ///
    /// Measured in the 20260810f netns pilot: an anchor can arrive before any
    /// epoch exists and simply sit in the scheduler buffer — never terminally
    /// dropped, so `had_epoch` tagging never sees it. When the epoch finally
    /// forms from a LATER exact pair, every such anchor is instantly overdue
    /// (`due_us` is in the past) and, with no PC, becomes a `deadline_miss`.
    /// Three of them trip `miss_streak_threshold` at the exact microsecond of
    /// activation — the forced `Normal -> Haptic-Critical` transition.
    ///
    /// The epoch-forming pair itself (pts == epoch pts) must survive.
    #[test]
    fn haptic_anchors_older_than_the_epoch_produce_no_deadline_miss() {
        let mut h = Harness::new();
        let gen0 = h.ingress.gate().active_routes();

        // Haptic-only anchors that stay BUFFERED (well inside the 2s startup
        // window, so no startup timeout drops them).
        for event_id in 1..=3u32 {
            let pts_us = u64::from(event_id - 1) * 33_333;
            h.push(
                routed(TrackRole::Haptic, gen0.haptic, pts_us, event_id, 1_000),
                1_000,
            );
        }
        assert!(!h.scheduler.is_started(), "no exact pair yet");
        assert!(
            h.dropped.is_empty(),
            "these anchors are alive in the buffer, not terminal: {:?}",
            h.dropped
        );

        // A later exact pair forms the epoch at pts 100_000.
        h.push(
            routed(TrackRole::Pc, gen0.pc, 100_000, 4, 1_500_000),
            1_500_000,
        );
        h.push(
            routed(TrackRole::Haptic, gen0.haptic, 100_000, 4, 1_500_100),
            1_500_100,
        );
        assert!(h.scheduler.is_started());
        h.tracker.activate().unwrap();

        // Release the epoch-forming pair at its own deadline
        // (due = 1_500_100 + 50_000 + 0).
        let actions = h.scheduler.advance(1_550_100);
        h.dispatch(&actions, 1_550_100);

        // Every pts < 100_000 anchor is instantly overdue with no PC, and the
        // epoch-forming anchor is due with both sides released.
        let observations = h.advance_tracker(1_550_100);
        assert!(
            observations
                .iter()
                .all(|observation| !observation.deadline_miss),
            "anchors older than the epoch must not reach the controller: {observations:?}"
        );
        // ...while the epoch-forming pair still yields its real observation:
        // the rule must evict the pre-epoch stretch, not silence the tracker.
        assert_eq!(
            observations.len(),
            1,
            "the epoch-forming pair must still be observed: {observations:?}"
        );
        assert!(observations[0].abs_skew_us.is_some(), "{observations:?}");
    }

    /// 회귀 8 — the two failure stages of `advance_tracker_checked` keep
    /// distinct provenance. Only a bound violation may be filed as
    /// `s3_tracker_bound`; an `advance` invariant break is a different failure
    /// and merging them would misattribute the cause in the run's own log.
    #[test]
    fn tracker_step_errors_keep_advance_and_bound_provenance_apart() {
        let mut h = Harness::new();
        h.tracker = S3DeadlineTracker::new(1).unwrap();
        let gen0 = h.ingress.gate().active_routes();

        // Two anchors past a bound of 1, with an epoch so `advance` succeeds
        // and only the bound check can fail.
        h.push(routed(TrackRole::Pc, gen0.pc, 0, 1, 1_000), 1_000);
        h.push(routed(TrackRole::Haptic, gen0.haptic, 0, 1, 2_000), 2_000);
        assert!(h.scheduler.is_started());
        h.tracker.activate().unwrap();
        h.push(routed(TrackRole::Pc, gen0.pc, 100_000, 4, 3_000), 3_000);
        h.push(routed(TrackRole::Pc, gen0.pc, 133_333, 5, 3_100), 3_100);

        match advance_tracker_checked(&mut h.tracker, &h.scheduler, 3_100) {
            Err(TrackerStepError::Bound(message)) => {
                assert!(message.contains("bound exceeded"), "{message}");
            }
            other => panic!("expected a Bound error, got {other:?}"),
        }

        // An inactive tracker cannot fail either stage, so a clean run must not
        // manufacture a bound error.
        let mut fresh = Harness::new();
        fresh.push(routed(TrackRole::Pc, gen0.pc, 0, 1, 1_000), 1_000);
        assert!(
            advance_tracker_checked(&mut fresh.tracker, &fresh.scheduler, 1_000)
                .unwrap()
                .is_empty()
        );
    }

    /// 회귀 7 — 계약 §2.1 규칙 A, the amendment's safety claim. Withholding
    /// pre-epoch losses from the controller must not remove them from
    /// delivery/terminal accounting: every object that entered the scheduler
    /// still yields exactly one terminal record.
    #[test]
    fn pre_epoch_losses_remain_in_terminal_accounting() {
        let mut h = Harness::new();
        let gen0 = h.ingress.gate().active_routes();

        for event_id in 1..=5u32 {
            let pts_us = u64::from(event_id - 1) * 33_333;
            h.push(
                routed(TrackRole::Haptic, gen0.haptic, pts_us, event_id, 1_000),
                1_000,
            );
        }
        h.push(
            routed(TrackRole::Haptic, gen0.haptic, 200_000, 7, 2_100_000),
            2_100_000,
        );

        let startup_dropped = h
            .dropped
            .iter()
            .filter(|(_, reason)| *reason == DROP_STARTUP_TIMEOUT)
            .count();
        assert_eq!(
            startup_dropped, 6,
            "every pre-epoch loss stays in terminal accounting: {:?}",
            h.dropped
        );
        assert_eq!(
            h.released.len() + h.dropped.len(),
            h.pushed_to_scheduler,
            "exactly one terminal record per scheduler-entered object"
        );
        // ...while the controller side is empty.
        let (_, haptic_arrivals, ..) = h.tracker.occupancy();
        assert_eq!(haptic_arrivals, 0, "no pre-epoch loss remains registered");
    }
}

// ---- S3 switch-barrier retirement tests ------------------------------------
//
// v11 defect: at apply, the receiver immediately dropped the old-route
// subscription handle. The relay hard-stopped on the UNSUBSCRIBE, so an
// in-flight pre-/at-barrier frame neither arrived nor produced a relay
// delivery_timeout event — exactly one unaccounted frame per affected run.
// The fix keeps the old-route wire path open for one registered PC
// delivery-timeout window (S3RetirementQueue), during which such a frame
// either arrives (rx row + terminal stale drop) or hits the relay timeout.
// These tests drive the same functions the `run_s3_receiver` loop uses.

#[cfg(test)]
mod s3_retirement_tests {
    use super::*;
    use skew_moq::s3_controller::{S3State, S3Transition, TransitionCause};

    /// Frozen S3 PC delivery timeout (67ms), the registered bound the
    /// retirement window reuses.
    const BUDGET_US: u64 = 67_000;

    fn transition(from: S3State, to: S3State, at_us: u64) -> S3Transition {
        S3Transition {
            at_us,
            from,
            to,
            cause: TransitionCause::DeadlineMissStreak,
        }
    }

    #[test]
    fn cancelled_route_is_retired_bounded_not_unsubscribed_immediately() {
        let mut live: HashMap<(TrackRole, u64), u32> = HashMap::new();
        let mut retiring: S3RetirementQueue<u32> = S3RetirementQueue::new(BUDGET_US).unwrap();
        let old = Route {
            name: "pc",
            generation: 0,
        };
        live.insert((TrackRole::Pc, 0), 7);

        retire_cancelled_s3_route(&mut live, &mut retiring, TrackRole::Pc, old, 1_000).unwrap();
        assert!(live.is_empty());
        assert!(retiring.contains(TrackRole::Pc, old));
        assert_eq!(retiring.next_deadline_us(), Some(1_000 + BUDGET_US));
        // The subscription is NOT released before the registered window ends…
        assert!(retiring.take_due(1_000 + BUDGET_US - 1).is_empty());
        // …and is released exactly once at the deadline.
        let due = retiring.take_due(1_000 + BUDGET_US);
        assert_eq!(due.len(), 1);
        assert_eq!(due[0].0, TrackRole::Pc);
        assert_eq!(due[0].1, old);
        assert_eq!(due[0].2, 7);
        assert!(retiring.is_empty());

        // Lifecycle defects fail loud instead of leaking or double-freeing.
        assert!(matches!(
            retire_cancelled_s3_route(&mut live, &mut retiring, TrackRole::Pc, old, 70_000),
            Err(RetireError::Missing)
        ));
        let next = Route {
            name: "pc",
            generation: 1,
        };
        live.insert((TrackRole::Pc, 1), 8);
        retire_cancelled_s3_route(&mut live, &mut retiring, TrackRole::Pc, next, 70_100).unwrap();
        live.insert((TrackRole::Pc, 1), 9);
        assert!(matches!(
            retire_cancelled_s3_route(&mut live, &mut retiring, TrackRole::Pc, next, 70_200),
            Err(RetireError::Duplicate(9))
        ));
    }

    fn wire_object(tier: u16, seq: u32, pts_us: u64, event_id: u32) -> Bytes {
        let payload = [0u8; 4];
        let header = pack_header(
            TRACK_PC,
            tier,
            seq,
            pts_us,
            event_id,
            1,
            payload.len() as u32,
        );
        let mut bytes = Vec::with_capacity(HDR + payload.len());
        bytes.extend_from_slice(&header);
        bytes.extend_from_slice(&payload);
        Bytes::from(bytes)
    }

    fn barrier_object(role: TrackRole, route: Route, pts_us: u64, event_id: u32) -> RoutedObject {
        let (track_id, tier) = match role {
            TrackRole::Pc => (
                TRACK_PC,
                match route.name {
                    "pc" => 2,
                    "pc-d7" => 3,
                    "pc-d6" => 4,
                    _ => 99,
                },
            ),
            TrackRole::Haptic => (TRACK_HAPTIC, 0),
        };
        RoutedObject {
            role,
            route,
            object: PlayoutObject {
                header: Header {
                    version: VERSION,
                    track_id,
                    tier,
                    seq: event_id,
                    pts_us,
                    event_id,
                    gen_ts_us: 1,
                    payload_len: 0,
                },
                t_recv: 1,
                bytes: Bytes::new(),
            },
        }
    }

    pub(crate) fn test_log_path(name: &str) -> PathBuf {
        std::env::temp_dir().join(format!(
            "skew-{name}-{}-{}.jsonl",
            std::process::id(),
            now_us()
        ))
    }

    /// Regression for the v11 single-frame loss: after apply, the old route's
    /// wire path stays open, so an in-flight at-barrier frame is DELIVERED
    /// (rx-logged by the still-running drain) and terminally stale-dropped by
    /// the ingress — zero unaccounted. A post-barrier old-route frame is
    /// equally barrier-dropped and never released. Track end completes the
    /// retirement before the deadline.
    #[tokio::test]
    async fn in_flight_pre_barrier_frame_delivers_and_accounts_during_retirement() {
        // Receiver-side atomic apply with barrier (pts 3_500_000, event 106),
        // mirroring the v11 evidence run D50/T50.
        let gate = S3SwitchGate::new(SwitchConfig {
            effect_timeout_us: 10_000_000,
        })
        .unwrap();
        let mut ingress = S3ReceiverIngress::new(gate, 64).unwrap();
        let old = ingress.gate().active_routes();
        let request = ingress
            .request(
                transition(S3State::Normal, S3State::HapticCritical, 1_000),
                1_000,
            )
            .unwrap();
        ingress.subscribe_ok(TrackRole::Pc, 1_100).unwrap();
        ingress.subscribe_ok(TrackRole::Haptic, 1_200).unwrap();
        assert!(ingress
            .push(
                barrier_object(TrackRole::Pc, request.target.pc, 3_500_000, 106),
                2_000
            )
            .unwrap()
            .is_empty());
        let events = ingress
            .push(
                barrier_object(TrackRole::Haptic, request.target.haptic, 3_500_000, 106),
                2_100,
            )
            .unwrap();
        let applied = events
            .iter()
            .find_map(|event| match event {
                IngressEvent::Applied(applied) => Some(*applied),
                _ => None,
            })
            .expect("exact-pair apply");
        let cancel_pc = applied.cancel_pc.expect("old PC route cancelled");
        assert_eq!(cancel_pc, old.pc);

        // The fix: the cancelled route is retired (wire subscription kept),
        // not unsubscribed at apply.
        let mut live: HashMap<(TrackRole, u64), &'static str> = HashMap::new();
        live.insert((TrackRole::Pc, cancel_pc.generation), "old-pc-subscription");
        let mut retiring: S3RetirementQueue<&'static str> =
            S3RetirementQueue::new(BUDGET_US).unwrap();
        retire_cancelled_s3_route(
            &mut live,
            &mut retiring,
            TrackRole::Pc,
            cancel_pc,
            applied.effect_at_us,
        )
        .unwrap();

        // Wire: the old-route drain keeps reading during the window, exactly
        // as in `run_s3_receiver` (the drain task is untouched at apply).
        let out = test_log_path("s3-retire-rx");
        let logger = Arc::new(Mutex::new(
            JsonlLogger::new(
                &out,
                "run",
                "moq",
                "rx",
                None,
                0.0,
                0.0,
                0.0,
                10,
                30,
                90,
                1,
                None,
                None,
                Some("both"),
                Some(TERM_PROTOCOL_V),
                None,
                None,
                Some(V5Meta {
                    payload_mode: PayloadMode::Frame,
                    representation: Representation::Bin,
                    topology: Topology::Relay,
                    chunk_bytes: 178,
                    queue_policy: None,
                    replay: None,
                }),
            )
            .unwrap(),
        ));
        let (event_tx, mut event_rx) = mpsc::channel::<S3WireEvent>(16);
        let bad_headers = Arc::new(AtomicU64::new(0));
        let ingress_drops = Arc::new(AtomicU64::new(0));
        let log_failed = Arc::new(AtomicU64::new(0));
        let (writer, reader) =
            Track::new(TrackNamespace::from_utf8_path("/retire"), "pc").produce();
        let drain = tokio::spawn(drain_s3_track(
            TrackRole::Pc,
            cancel_pc,
            reader,
            logger.clone(),
            event_tx,
            bad_headers.clone(),
            ingress_drops.clone(),
            log_failed.clone(),
            Arc::new(AtomicBool::new(false)),
        ));

        // The relay serves the in-flight at-barrier copy plus one
        // post-barrier frame on the still-open old route.
        let mut subgroups = writer.subgroups().unwrap();
        let mut subgroup = subgroups.append(1).unwrap();
        subgroup.write(wire_object(2, 105, 3_500_000, 106)).unwrap();
        subgroup.write(wire_object(2, 106, 3_533_333, 107)).unwrap();

        let mut received = Vec::new();
        for _ in 0..2 {
            let event = tokio::time::timeout(Duration::from_secs(5), event_rx.recv())
                .await
                .expect("in-flight frame must arrive during the drain window")
                .expect("drain alive");
            match event {
                S3WireEvent::Object(routed) => received.push(routed),
                other => panic!("expected object, got end: {other:?}"),
            }
        }
        assert_eq!(received[0].object.header.pts_us, 3_500_000);
        assert_eq!(received[0].object.header.event_id, 106);
        assert_eq!(received[0].route, cancel_pc);

        // Both frames are terminal barrier drops — never scheduler releases.
        for routed in received {
            let events = ingress.push(routed, applied.effect_at_us + 10_000).unwrap();
            assert!(
                matches!(
                    events.as_slice(),
                    [IngressEvent::Drop {
                        reason: DROP_STALE_TIER,
                        ..
                    }]
                ),
                "cancelled-route frame must be a stale terminal drop"
            );
        }

        // Track end (publisher FIN) completes retirement before the deadline.
        drop(subgroup);
        drop(subgroups);
        let ended = tokio::time::timeout(Duration::from_secs(5), event_rx.recv())
            .await
            .expect("track end must be observed")
            .expect("drain alive");
        match ended {
            S3WireEvent::Ended {
                role, route, end, ..
            } => {
                assert_eq!(role, TrackRole::Pc);
                assert_eq!(route, cancel_pc);
                assert_eq!(end, TrackEnd::Fin);
            }
            other => panic!("expected end, got {other:?}"),
        }
        assert_eq!(
            retiring.take_ended(TrackRole::Pc, cancel_pc),
            Some("old-pc-subscription")
        );
        assert!(retiring.is_empty());
        drain.await.unwrap();

        // Delivery accounting: the at-barrier identity has an rx row for its
        // (route, identity) — it is received, not unaccounted.
        assert_eq!(bad_headers.load(Ordering::Relaxed), 0);
        assert_eq!(log_failed.load(Ordering::Relaxed), 0);
        let log = std::fs::read_to_string(&out).unwrap();
        assert!(
            log.lines().any(|line| line.contains("\"role\":\"rx\"")
                && line.contains("\"pts_us\":3500000")
                && line.contains("\"event_id\":106")
                && line.contains("\"wire_track\":\"pc\"")
                && line.contains("\"route_generation\":0")),
            "at-barrier frame must be rx-accounted on the old route: {log}"
        );
        std::fs::remove_file(&out).unwrap();
    }
}

#[cfg(test)]
mod s3_switch_subscribe_tests {
    use super::*;

    fn pc_route() -> Route {
        Route {
            name: skew_moq::s3_switch::PC_RECOVERY_TRACK,
            generation: 1,
        }
    }

    fn haptic_route() -> Route {
        Route {
            name: skew_moq::s3_switch::HAPTIC_ESSENTIAL_TRACK,
            generation: 1,
        }
    }

    fn ready(
        outcome: SwitchSubscribeOutcome<&'static str>,
    ) -> Vec<(TrackRole, Route, &'static str, u64, u32)> {
        match outcome {
            SwitchSubscribeOutcome::Ready(ready) => ready,
            SwitchSubscribeOutcome::Failed { error, .. } => panic!("unexpected failure: {error}"),
        }
    }

    #[test]
    fn both_ok_are_ordered_by_t_ok_whichever_role_answered_first() {
        // Haptic SUBSCRIBE_OK arrived first: it must be fed to the gate first.
        let out = ready(settle_switch_subscribes(vec![
            (TrackRole::Pc, pc_route(), Ok(("pc", 5_000, 0))),
            (TrackRole::Haptic, haptic_route(), Ok(("haptic", 4_000, 1))),
        ]));
        assert_eq!(
            out.iter().map(|(role, _, s, t, r)| (*role, *s, *t, *r)).collect::<Vec<_>>(),
            vec![
                (TrackRole::Haptic, "haptic", 4_000, 1),
                (TrackRole::Pc, "pc", 5_000, 0)
            ]
        );
        // PC first when it answered first.
        let out = ready(settle_switch_subscribes(vec![
            (TrackRole::Pc, pc_route(), Ok(("pc", 4_000, 0))),
            (TrackRole::Haptic, haptic_route(), Ok(("haptic", 5_000, 0))),
        ]));
        assert_eq!(out[0].0, TrackRole::Pc);
        assert_eq!(out[1].0, TrackRole::Haptic);
        // Tie: PC first (deterministic), timestamps untouched.
        let out = ready(settle_switch_subscribes(vec![
            (TrackRole::Haptic, haptic_route(), Ok(("haptic", 4_000, 0))),
            (TrackRole::Pc, pc_route(), Ok(("pc", 4_000, 0))),
        ]));
        assert_eq!(out[0].0, TrackRole::Pc);
        assert_eq!(out[1].0, TrackRole::Haptic);
        assert_eq!((out[0].3, out[1].3), (4_000, 4_000));
    }

    #[test]
    fn single_changed_role_is_passed_through() {
        let out = ready(settle_switch_subscribes(vec![(
            TrackRole::Haptic,
            haptic_route(),
            Ok(("haptic", 4_000, 2)),
        )]));
        assert_eq!(out.len(), 1);
        assert_eq!(out[0].0, TrackRole::Haptic);
        assert_eq!(out[0].4, 2);
        let out = ready(settle_switch_subscribes::<&'static str>(Vec::new()));
        assert!(out.is_empty());
    }

    #[test]
    fn one_failure_returns_the_other_subscription_for_cleanup() {
        match settle_switch_subscribes(vec![
            (TrackRole::Pc, pc_route(), Ok(("pc", 5_000, 0))),
            (TrackRole::Haptic, haptic_route(), Err(anyhow::anyhow!("haptic failed"))),
        ]) {
            SwitchSubscribeOutcome::Failed {
                error,
                more_errors,
                cleanup,
            } => {
                assert_eq!(error.to_string(), "haptic failed");
                assert!(more_errors.is_empty());
                assert_eq!(cleanup, vec!["pc"]);
            }
            SwitchSubscribeOutcome::Ready(_) => panic!("must fail"),
        }
        match settle_switch_subscribes(vec![
            (TrackRole::Pc, pc_route(), Err(anyhow::anyhow!("pc failed"))),
            (TrackRole::Haptic, haptic_route(), Ok(("haptic", 4_000, 0))),
        ]) {
            SwitchSubscribeOutcome::Failed {
                error,
                more_errors,
                cleanup,
            } => {
                assert_eq!(error.to_string(), "pc failed");
                assert!(more_errors.is_empty());
                assert_eq!(cleanup, vec!["haptic"]);
            }
            SwitchSubscribeOutcome::Ready(_) => panic!("must fail"),
        }
    }

    fn entry(role: TrackRole, route: Route, s: &'static str) -> (TrackRole, Route, &'static str, u64, u32) {
        (role, route, s, 4_000, 0)
    }

    #[test]
    fn apply_state_returns_the_full_teardown_set_at_every_step() {
        // Failure before the first insertion: current + remaining pending.
        let mut apply = SwitchApplyState::new(vec![
            entry(TrackRole::Pc, pc_route(), "pc"),
            entry(TrackRole::Haptic, haptic_route(), "haptic"),
        ]);
        let (_, _, first, _, _) = apply.take_next().unwrap();
        let teardown = apply.fail(Some(first));
        assert_eq!(teardown.subscriptions, vec!["pc", "haptic"]);
        assert!(teardown.live_keys.is_empty());

        // Failure after the first insertion (e.g. subscribe_ok / log write):
        // the inserted key is removed and the second is torn down.
        let mut apply = SwitchApplyState::new(vec![
            entry(TrackRole::Pc, pc_route(), "pc"),
            entry(TrackRole::Haptic, haptic_route(), "haptic"),
        ]);
        let (role, route, _, _, _) = apply.take_next().unwrap();
        apply.inserted((role, route.generation));
        let teardown = apply.fail(None);
        assert_eq!(teardown.subscriptions, vec!["haptic"]);
        assert_eq!(teardown.live_keys, vec![(TrackRole::Pc, 1)]);

        // Failure at the second entry's checks: first inserted, second current.
        let mut apply = SwitchApplyState::new(vec![
            entry(TrackRole::Pc, pc_route(), "pc"),
            entry(TrackRole::Haptic, haptic_route(), "haptic"),
        ]);
        let (role, route, _, _, _) = apply.take_next().unwrap();
        apply.inserted((role, route.generation));
        let (_, _, second, _, _) = apply.take_next().unwrap();
        let teardown = apply.fail(Some(second));
        assert_eq!(teardown.subscriptions, vec!["haptic"]);
        assert_eq!(teardown.live_keys, vec![(TrackRole::Pc, 1)]);

        // Failure after both inserted: nothing pending, both keys removed.
        let mut apply = SwitchApplyState::new(vec![
            entry(TrackRole::Pc, pc_route(), "pc"),
            entry(TrackRole::Haptic, haptic_route(), "haptic"),
        ]);
        while let Some((role, route, _, _, _)) = apply.take_next() {
            apply.inserted((role, route.generation));
        }
        let teardown = apply.fail(None);
        assert!(teardown.subscriptions.is_empty());
        assert_eq!(
            teardown.live_keys,
            vec![(TrackRole::Pc, 1), (TrackRole::Haptic, 1)]
        );

        // Single-role switch, failure before insertion.
        let mut apply = SwitchApplyState::new(vec![entry(TrackRole::Haptic, haptic_route(), "haptic")]);
        let (_, _, only, _, _) = apply.take_next().unwrap();
        let teardown = apply.fail(Some(only));
        assert_eq!(teardown.subscriptions, vec!["haptic"]);
        assert!(teardown.live_keys.is_empty());
    }

    #[test]
    fn both_failures_report_pc_first_and_nothing_to_clean() {
        match settle_switch_subscribes::<&'static str>(vec![
            (TrackRole::Pc, pc_route(), Err(anyhow::anyhow!("pc failed"))),
            (TrackRole::Haptic, haptic_route(), Err(anyhow::anyhow!("haptic failed"))),
        ]) {
            SwitchSubscribeOutcome::Failed {
                error,
                more_errors,
                cleanup,
            } => {
                assert_eq!(error.to_string(), "pc failed");
                // The second failure is kept, in PC-then-haptic order, so a
                // refusal classification can inspect every failed role.
                assert_eq!(more_errors.len(), 1);
                assert_eq!(more_errors[0].to_string(), "haptic failed");
                assert!(cleanup.is_empty());
            }
            SwitchSubscribeOutcome::Ready(_) => panic!("must fail"),
        }
    }

    // ---- window-end gating and run-ended refusal (helper-level) ----
    //
    // These cover the two pure decisions `request_s3_switch` makes:
    // `switch_allowed_at` (requirement A) and `classify_switch_open_failure`
    // (requirement B). The end-to-end behaviour of both, driven through the
    // REAL `run_s3_receiver` control loop, is in `s3_exit_drain_tests`.

    use moq_transport::message::RequestErrorCode;
    use moq_transport::serve::ServeError;

    const WINDOW_END: u64 = 30_000_000;

    fn subscribe_failure_at(
        role: TrackRole,
        route: Route,
        error: ServeError,
        t_failed_us: u64,
    ) -> anyhow::Error {
        anyhow::Error::new(S3SubscribeFailure {
            role,
            route,
            retries: 2,
            error,
            t_failed_us,
        })
    }

    fn subscribe_failure(role: TrackRole, route: Route, error: ServeError) -> anyhow::Error {
        subscribe_failure_at(role, route, error, WINDOW_END + 50_000)
    }

    fn does_not_exist() -> ServeError {
        ServeError::Closed(u64::from(RequestErrorCode::DoesNotExist))
    }

    /// Exactly what BOTH sender sites put on the wire: built by the sender's
    /// own constructor (`current_routes_completed()` refusal and
    /// "namespace is draining after run end" refusal call it), so a drift
    /// there fails these cases instead of silently making the receiver's
    /// non-fatal path unreachable.
    fn run_ended() -> ServeError {
        skew_moq::s3_sender::run_ended_refusal("test: sender run ended")
    }

    #[test]
    fn subscribe_failure_display_matches_the_previous_bail_text() {
        // The shutdown `detail` of every still-fatal failure must not change.
        let error = subscribe_failure(TrackRole::Pc, pc_route(), does_not_exist());
        assert_eq!(
            format!("{error:#}"),
            "S3 subscribe pc-d7 generation 1 failed after 2 retries: closed, code=16"
        );
        assert_eq!(error.to_string(), format!("{error:#}"));
        // 13th rework: 0x10 alone is NOT the completion signal. The sender also
        // answers 0x10 for an unsupported track name, an invalid route and a
        // draining namespace, and moq-transport answers it for "track not
        // found"; every one of those must stay fatal.
        let failure = error.downcast_ref::<S3SubscribeFailure>().unwrap();
        assert!(!failure.is_run_ended_refusal());
        assert_eq!(u64::from(RequestErrorCode::DoesNotExist), 0x10);

        // Only the registered run-ended code is the signal.
        let completed = subscribe_failure(TrackRole::Pc, pc_route(), run_ended());
        assert!(completed
            .downcast_ref::<S3SubscribeFailure>()
            .unwrap()
            .is_run_ended_refusal());
        for other in [
            ServeError::Closed(u64::from(RequestErrorCode::Timeout)),
            ServeError::Closed(u64::from(RequestErrorCode::InternalError)),
            ServeError::NotFound,
            ServeError::NotFoundWithId("x".to_string(), uuid::Uuid::nil()),
            ServeError::Cancel,
        ] {
            assert!(
                !S3SubscribeFailure {
                    role: TrackRole::Pc,
                    route: pc_route(),
                    retries: 0,
                    error: other.clone(),
                    t_failed_us: 0,
                }
                .is_run_ended_refusal(),
                "{other:?} must not be read as the end of the sender's run"
            );
        }
    }

    #[test]
    fn the_completion_code_is_final_and_never_retried() {
        // Retrying a run-ended refusal only burns the switch's effect budget.
        assert!(!is_retryable_subscribe_error(&run_ended()));
        // Every other retry decision is unchanged.
        assert!(is_retryable_subscribe_error(&ServeError::NotFound));
        assert!(is_retryable_subscribe_error(&ServeError::Closed(
            REQUEST_ERROR_DOES_NOT_EXIST
        )));
        assert!(!is_retryable_subscribe_error(&ServeError::Closed(0x4)));
        assert!(!is_retryable_subscribe_error(&ServeError::Cancel));
    }

    #[test]
    fn switch_allowed_only_before_a_known_window_end() {
        // (2) before the window end: requested as before.
        assert!(switch_allowed_at(WINDOW_END - 1, Some(WINDOW_END)));
        assert!(switch_allowed_at(0, Some(WINDOW_END)));
        // (1) at or after the window end: never requested. The compared value
        // is the REQUEST instant, so a decision taken before the end whose
        // request would be issued after it is suppressed too.
        assert!(!switch_allowed_at(WINDOW_END, Some(WINDOW_END)));
        assert!(!switch_allowed_at(WINDOW_END + 24_100, Some(WINDOW_END)));
        // Unknown window end (no --duration-s): ungated, as before.
        assert!(switch_allowed_at(WINDOW_END + 24_100, None));
    }

    #[test]
    fn only_the_completion_code_on_every_failed_role_is_a_refusal() {
        // (3) both roles refused with the run-ended code: both rows, each
        // keeping its OWN observation instant.
        let pc = subscribe_failure_at(TrackRole::Pc, pc_route(), run_ended(), 29_969_000);
        let haptic = subscribe_failure_at(
            TrackRole::Haptic,
            haptic_route(),
            run_ended(),
            29_992_000,
        );
        match classify_switch_open_failure([&pc, &haptic]) {
            SwitchOpenFailure::RefusedAfterRunEnd(refused) => {
                assert_eq!(
                    refused,
                    vec![
                        (
                            TrackRole::Pc,
                            pc_route(),
                            S3_RUN_ENDED_REQUEST_ERROR_CODE,
                            29_969_000
                        ),
                        (
                            TrackRole::Haptic,
                            haptic_route(),
                            S3_RUN_ENDED_REQUEST_ERROR_CODE,
                            29_992_000
                        ),
                    ]
                );
            }
            SwitchOpenFailure::Fatal => panic!("must be a refusal"),
        }
        // (f) The sender finishes at its LAST SLOT (measured: PC ~31 ms and
        // haptic ~8 ms before the window end), so a run-ended refusal
        // observed BEFORE the end is still a refusal. Time is not part of the
        // rule any more, at any instant.
        for t_failed in [0, 1, WINDOW_END - 1, WINDOW_END, u64::MAX] {
            let early =
                subscribe_failure_at(TrackRole::Haptic, haptic_route(), run_ended(), t_failed);
            assert!(matches!(
                classify_switch_open_failure([&early]),
                SwitchOpenFailure::RefusedAfterRunEnd(refused)
                    if refused == vec![(
                        TrackRole::Haptic,
                        haptic_route(),
                        S3_RUN_ENDED_REQUEST_ERROR_CODE,
                        t_failed
                    )]
            ));
        }
    }

    /// The sender has TWO run-ended refusal sites and the second one — a
    /// SUBSCRIBE that arrived while the namespace was draining after the run
    /// end — is genuinely reachable: under the registered RTT/jitter the
    /// receiver can legitimately issue a switch SUBSCRIBE just before its
    /// window end and have it land after the sender's stop. Before the 13th
    /// rework follow-up that site answered `DoesNotExist` (0x10) and aborted
    /// the receiver's run.
    ///
    /// Both errors are built by the sender's own constructor here, so this
    /// asserts the real wire values, not a restatement of them.
    #[test]
    fn a_drain_window_refusal_is_classified_exactly_like_a_finished_run_refusal() {
        let drain = skew_moq::s3_sender::run_ended_refusal("S3 namespace is draining after run end");
        assert_eq!(drain, run_ended(), "both sender sites must be identical");
        assert_eq!(drain.code(), S3_RUN_ENDED_REQUEST_ERROR_CODE);
        assert_ne!(
            drain.code(),
            u64::from(RequestErrorCode::DoesNotExist),
            "the drain window must no longer be indistinguishable from a fault"
        );
        // Non-retryable: the run is over, polling cannot change that.
        assert!(!is_retryable_subscribe_error(&drain));
        // Non-fatal on both roles, at any observation instant.
        let pc = subscribe_failure_at(TrackRole::Pc, pc_route(), drain.clone(), 1);
        let haptic = subscribe_failure_at(TrackRole::Haptic, haptic_route(), drain, u64::MAX);
        assert!(pc
            .downcast_ref::<S3SubscribeFailure>()
            .unwrap()
            .is_run_ended_refusal());
        assert!(matches!(
            classify_switch_open_failure([&pc, &haptic]),
            SwitchOpenFailure::RefusedAfterRunEnd(refused) if refused.len() == 2
        ));
        // Mixing the two sender sites is still one refusal, not a fault.
        let finished = subscribe_failure_at(TrackRole::Haptic, haptic_route(), run_ended(), 7);
        assert!(matches!(
            classify_switch_open_failure([&pc, &finished]),
            SwitchOpenFailure::RefusedAfterRunEnd(refused) if refused.len() == 2
        ));
    }

    #[test]
    fn any_other_failure_shape_stays_fatal() {
        let completed = subscribe_failure(TrackRole::Pc, pc_route(), run_ended());
        // (e) A plain DoesNotExist (0x10) is NOT the completion signal: it is
        // also what an unsupported track, an invalid route, a draining
        // namespace and moq-transport's "track not found" produce.
        let does_not_exist = subscribe_failure(TrackRole::Pc, pc_route(), does_not_exist());
        assert!(matches!(
            classify_switch_open_failure([&does_not_exist]),
            SwitchOpenFailure::Fatal
        ));
        // A different request error code: fatal.
        let timeout = subscribe_failure(
            TrackRole::Pc,
            pc_route(),
            ServeError::Closed(u64::from(RequestErrorCode::Timeout)),
        );
        assert!(matches!(
            classify_switch_open_failure([&timeout]),
            SwitchOpenFailure::Fatal
        ));
        // Local NotFound after retries exhausted is not the wire refusal.
        let local = subscribe_failure(TrackRole::Pc, pc_route(), ServeError::NotFound);
        assert!(matches!(
            classify_switch_open_failure([&local]),
            SwitchOpenFailure::Fatal
        ));
        // An untyped failure (e.g. the effect-timeout message).
        let untyped =
            anyhow::anyhow!("S3 switch pc SUBSCRIBE did not complete before the effect timeout");
        assert!(matches!(
            classify_switch_open_failure([&untyped]),
            SwitchOpenFailure::Fatal
        ));
        // Mixed: one refused with the run-ended code, the other something
        // else — no partial refusal, in either order.
        assert!(matches!(
            classify_switch_open_failure([&completed, &timeout]),
            SwitchOpenFailure::Fatal
        ));
        assert!(matches!(
            classify_switch_open_failure([&timeout, &completed]),
            SwitchOpenFailure::Fatal
        ));
        assert!(matches!(
            classify_switch_open_failure([&completed, &does_not_exist]),
            SwitchOpenFailure::Fatal
        ));
        // No failures at all cannot be classified as a refusal.
        assert!(matches!(
            classify_switch_open_failure(std::iter::empty()),
            SwitchOpenFailure::Fatal
        ));
    }

    #[test]
    fn window_end_is_t0_from_gen_ts_minus_pts_plus_duration() {
        let header = |gen_ts_us: u64, pts_us: u64| Header {
            version: VERSION,
            track_id: TRACK_HAPTIC,
            tier: 0,
            seq: 0,
            pts_us,
            event_id: 1,
            gen_ts_us,
            payload_len: 0,
        };
        // First object is pts 0 at t0 (+ wake latency): t0 == gen_ts.
        assert_eq!(
            derive_window_end_us(header(4_000_123, 0), 30_000_000),
            Some((4_000_123, 34_000_123))
        );
        // First observed object is a later slot (earlier ones lost): t0 is
        // still recovered from the slot arithmetic, not from arrival.
        assert_eq!(
            derive_window_end_us(header(4_033_400, 33_333), 30_000_000),
            Some((4_000_067, 34_000_067))
        );
        // Malformed relation or overflow yields no window instead of a wrong one.
        assert_eq!(derive_window_end_us(header(10, 11), 30_000_000), None);
        assert_eq!(derive_window_end_us(header(u64::MAX, 0), 1), None);
    }

    #[test]
    fn window_end_and_shutdown_info_rows_are_valid_json_with_additive_fields() {
        let header = Header {
            version: VERSION,
            track_id: TRACK_HAPTIC,
            tier: 0,
            seq: 0,
            pts_us: 0,
            event_id: 1,
            gen_ts_us: 4_000_123,
            payload_len: 0,
        };
        let haptic = Route {
            name: skew_moq::s3_switch::HAPTIC_FULL_TRACK,
            generation: 0,
        };
        let row = format!(
            "{{\"role\":\"info\",{}}}",
            s3_window_end_row_body(TrackRole::Haptic, haptic, header, 4_000_123, 30_000_000, 34_000_123)
        );
        let value: serde_json::Value = serde_json::from_str(&row).expect("valid JSON");
        assert_eq!(value["event"], "s3_window_end");
        assert_eq!(value["window_end_us"], 34_000_123_u64);
        assert_eq!(value["t0_rx_us"], 4_000_123_u64);
        assert_eq!(value["duration_us"], 30_000_000_u64);
        assert_eq!(value["t0_source"], "first_object_gen_ts_minus_pts");
        assert_eq!(value["track"], "haptic");
        assert_eq!(value["wire_track"], "haptic");
        assert_eq!(value["route_generation"], 0);
        assert_eq!(value["gen_ts_us"], 4_000_123_u64);

        // Shutdown row: the pre-existing vocabulary is untouched and the three
        // S3 fields are appended after `detail`.
        let normal = format!(
            "{{\"role\":\"info\",{}}}",
            s3_shutdown_row_body(
                false,
                0,
                "rule=s3_current_routes_fin",
                1,
                1,
                Some(34_000_123),
                4,
                true,
                0
            )
        );
        assert!(normal.starts_with(
            "{\"role\":\"info\",\"event\":\"shutdown\",\"ending\":\"normal\",\"exit_code\":0,\"bad_headers\":0,\"subscribe_retries\":0,\"subscribe_wait_ms\":0,\"tracks\":[],\"detail\":\"rule=s3_current_routes_fin\","
        ));
        let value: serde_json::Value = serde_json::from_str(&normal).expect("valid JSON");
        assert_eq!(value["s3_switch_suppressed_after_end"], 1);
        assert_eq!(value["s3_switch_refused_after_run_end"], 1);
        assert_eq!(value["s3_window_end_us"], 34_000_123_u64);
        // 13th rework: appended after the 12th rework's three fields.
        assert_eq!(value["s3_events_drained_at_exit"], 4);
        // 14th rework: appended after that, never in front of it.
        assert_eq!(value["s3_event_queue_closed"], true);
        assert_eq!(value["s3_drains_unjoined"], 0);
        let error = format!(
            "{{\"role\":\"info\",{}}}",
            s3_shutdown_row_body(
                true,
                0,
                "S3 subscribe pc-d6 generation 7 failed after 2 retries: closed, code=16",
                0,
                0,
                None,
                0,
                false,
                2
            )
        );
        let value: serde_json::Value = serde_json::from_str(&error).expect("valid JSON");
        assert_eq!(value["ending"], "error");
        assert_eq!(value["exit_code"], 1);
        assert_eq!(
            value["detail"],
            "S3 subscribe pc-d6 generation 7 failed after 2 retries: closed, code=16"
        );
        assert!(value["s3_window_end_us"].is_null());
        assert_eq!(value["s3_events_drained_at_exit"], 0);
        assert_eq!(value["s3_event_queue_closed"], false);
        assert_eq!(value["s3_drains_unjoined"], 2);
    }

    /// The shutdown path records the FIRST cause and never replaces it, which
    /// is what lets every step after the loop fold its failure in instead of
    /// returning early and skipping drain pass 2 and the shutdown row.
    /// The fault store is what makes the RELAY path obey
    /// `classify_switch_open_failure`'s "every failed role" rule. Helper-level:
    /// it pins the store's own contract (first cause, per-generation matching,
    /// role symmetry) that the two control-loop cases then exercise on wire.
    #[test]
    fn a_faulted_target_is_matched_per_role_and_per_generation() {
        use skew_moq::s3_controller::{S3State, TransitionCause};
        use skew_moq::s3_switch::Routes;

        let target = Routes {
            pc: Route {
                name: "pc-d6",
                generation: 3,
            },
            haptic: Route {
                name: "haptic-essential",
                generation: 3,
            },
        };
        let request = SwitchRequest {
            decision_at_us: 0,
            request_at_us: 0,
            from: S3State::Normal,
            to: S3State::HapticCritical,
            cause: TransitionCause::DeadlineMissStreak,
            target,
            pc_changed: true,
            haptic_changed: true,
        };
        let mut faults = S3SwitchTargetFaults::default();
        assert!(!faults.request_has_fault(request));

        // The HAPTIC role faults — the P1's own role assignment; the rule is
        // symmetric, so the PC role behaves identically.
        faults.record(
            TrackRole::Haptic,
            target.haptic,
            anyhow::anyhow!("first cause"),
        );
        assert!(faults.request_has_fault(request));
        // First-cause-wins inside the store as well.
        faults.record(TrackRole::Pc, target.pc, anyhow::anyhow!("second cause"));
        assert_eq!(
            format!("{:#}", faults.take_cause().expect("a cause was recorded")),
            "first cause"
        );
        assert!(faults.take_cause().is_none());
        // Still faulted for the rule even after the cause was promoted.
        assert!(faults.request_has_fault(request));

        // A different generation of the SAME track name is a different route,
        // so it can never be mistaken for this request's target.
        let mut other = S3SwitchTargetFaults::default();
        other.record(
            TrackRole::Haptic,
            Route {
                name: "haptic-essential",
                generation: 2,
            },
            anyhow::anyhow!("older generation"),
        );
        assert!(!other.request_has_fault(request));
        // Neither is the same route under the other role.
        let mut swapped = S3SwitchTargetFaults::default();
        swapped.record(TrackRole::Pc, target.haptic, anyhow::anyhow!("wrong role"));
        assert!(!swapped.request_has_fault(request));

        // A torn-down target stays watched until its terminal arrives.
        let mut watched = S3SwitchTargetFaults::default();
        assert!(!watched.is_watched(TrackRole::Haptic, target.haptic));
        watched.watch_abandoned(TrackRole::Haptic, target.haptic);
        watched.watch_abandoned(TrackRole::Haptic, target.haptic);
        assert!(watched.is_watched(TrackRole::Haptic, target.haptic));
        assert!(!watched.is_watched(TrackRole::Pc, target.haptic));
        watched.forget(TrackRole::Haptic, target.haptic);
        assert!(!watched.is_watched(TrackRole::Haptic, target.haptic));
    }

    #[test]
    fn the_first_cause_wins_on_the_shutdown_path() {
        let mut outcome_error: Option<anyhow::Error> = None;
        keep_first_cause(&mut outcome_error, anyhow::anyhow!("first"));
        keep_first_cause(&mut outcome_error, anyhow::anyhow!("second"));
        assert_eq!(
            format!("{:#}", outcome_error.expect("an error was recorded")),
            "first"
        );
        // Nothing to record: the slot stays empty.
        let mut none: Option<anyhow::Error> = None;
        assert!(none.is_none());
        keep_first_cause(&mut none, anyhow::anyhow!("only"));
        assert_eq!(format!("{:#}", none.expect("recorded")), "only");
    }

    #[test]
    fn switch_outcomes_count_only_the_two_additive_shutdown_fields() {
        let mut suppressed = 0;
        let mut refused = 0;
        for outcome in [
            SwitchOutcome::NoTransition,
            SwitchOutcome::Requested,
            SwitchOutcome::SuppressedAfterEnd,
            SwitchOutcome::RefusedAfterRunEnd,
            SwitchOutcome::SuppressedAfterEnd,
        ] {
            count_switch_outcome(outcome, &mut suppressed, &mut refused);
        }
        assert_eq!((suppressed, refused), (2, 1));
    }
}

// ---- 16th rework: terminal PROVENANCE and the drain-join fault -------------
//
// Defect A of the 26th review: a watched (torn-down) switch target whose
// failure carried no close code was ignored, because the 15th rework used the
// PRESENCE of a code as its only way to tell a peer failure from the
// receiver's own UNSUBSCRIBE. These cases pin the replacement — a provenance
// tag the drain task itself records — at three levels: the rule as a pure
// function, the drain task that produces the tag, and (in the control-loop
// module below) the real loop.
//
// Defect C: a panicking drain join must fail the run.
#[cfg(test)]
mod s3_terminal_provenance_tests {
    use super::*;
    use crate::s3_retirement_tests::test_log_path;
    use moq_transport::coding::TrackNamespace;
    use moq_transport::serve::ServeError;

    fn route() -> Route {
        Route {
            name: skew_moq::s3_switch::PC_HAPTIC_CRITICAL_TRACK,
            generation: 2,
        }
    }

    /// The whole watched/pending fault rule, as a truth table.
    ///
    /// The row that used to be WRONG is the last `Remote` pair: a torn-down
    /// target that ends `Cancelled`/`Failed` with NO code. The 15th rework
    /// answered `false` for both of them, which is how a real target failure
    /// was normalised away; only the `LocalRelease` form may answer `false`.
    #[test]
    fn a_code_less_remote_terminal_faults_and_our_own_release_does_not() {
        use TerminalSource::{LocalRelease, Remote};
        let run_ended = Some(S3_RUN_ENDED_REQUEST_ERROR_CODE);
        let does_not_exist = Some(u64::from(
            moq_transport::message::RequestErrorCode::DoesNotExist,
        ));

        // The sender's run-ended code is never a fault, pending or watched,
        // whatever the provenance says.
        for pending in [true, false] {
            for source in [Remote, LocalRelease] {
                assert!(!is_switch_target_fault(
                    pending,
                    TrackEnd::Cancelled,
                    run_ended,
                    source
                ));
            }
        }
        // A FIN is never a fault either.
        for pending in [true, false] {
            for source in [Remote, LocalRelease] {
                assert!(!is_switch_target_fault(pending, TrackEnd::Fin, None, source));
            }
        }
        // PENDING: the subscription is still live, so every non-FIN terminal
        // is the peer's — including a code-less one. Unchanged.
        for source in [Remote, LocalRelease] {
            assert!(is_switch_target_fault(
                true,
                TrackEnd::Cancelled,
                None,
                source
            ));
            assert!(is_switch_target_fault(true, TrackEnd::Failed, None, source));
            assert!(is_switch_target_fault(
                true,
                TrackEnd::Cancelled,
                does_not_exist,
                source
            ));
        }
        // WATCHED with a close CODE: our UNSUBSCRIBE never produces one, so it
        // is a fault regardless of provenance. Unchanged, and NOT weakened.
        for source in [Remote, LocalRelease] {
            assert!(is_switch_target_fault(
                false,
                TrackEnd::Cancelled,
                does_not_exist,
                source
            ));
        }
        // WATCHED, no code — THE 16TH-REWORK DEFECT. `Remote` faults.
        assert!(is_switch_target_fault(
            false,
            TrackEnd::Cancelled,
            None,
            Remote
        ));
        assert!(is_switch_target_fault(false, TrackEnd::Failed, None, Remote));
        // WATCHED, no code, tagged as our own release: a `Failed` shape is
        // `Size`/`Internal`/`Mode`/a malformed subgroup, and dropping a handle
        // cannot cause any of them, so it faults ANYWAY (17th rework, P1-A).
        // This row used to answer `false`; STRENGTHENED, not weakened.
        assert!(is_switch_target_fault(
            false,
            TrackEnd::Failed,
            None,
            LocalRelease
        ));
        // ... leaving EXACTLY ONE excused combination in the whole table: a
        // watched target, a bare `Cancel`, tagged as our own release.
        assert!(!is_switch_target_fault(
            false,
            TrackEnd::Cancelled,
            None,
            LocalRelease
        ));

        // Exhaustive restatement of "exactly one excused non-FIN, non-run-ended
        // combination", so a future edit cannot excuse a second one unnoticed.
        for pending in [true, false] {
            for end in [TrackEnd::Cancelled, TrackEnd::Failed] {
                for code in [None, does_not_exist] {
                    for source in [Remote, LocalRelease] {
                        let excused = !is_switch_target_fault(pending, end, code, source);
                        let only_excused = !pending
                            && end == TrackEnd::Cancelled
                            && code.is_none()
                            && source == LocalRelease;
                        assert_eq!(
                            excused, only_excused,
                            "pending={pending} end={end:?} code={code:?} source={source:?}"
                        );
                    }
                }
            }
        }
    }

    async fn drain_once(
        local_release: Arc<AtomicBool>,
        act: impl FnOnce(moq_transport::serve::TrackWriter),
    ) -> S3WireEvent {
        let out = test_log_path("s3-provenance");
        let logger = Arc::new(Mutex::new(
            JsonlLogger::new(
                &out, "run", "moq", "rx", None, 0.0, 0.0, 0.0, 10, 30, 90, 1, None, None,
                Some("both"), Some(TERM_PROTOCOL_V), None, None, None,
            )
            .unwrap(),
        ));
        let (event_tx, mut event_rx) = mpsc::channel::<S3WireEvent>(4);
        let (writer, reader) =
            Track::new(TrackNamespace::from_utf8_path("/provenance"), "pc").produce();
        let drain = tokio::spawn(drain_s3_track(
            TrackRole::Pc,
            route(),
            reader,
            logger,
            event_tx,
            Arc::new(AtomicU64::new(0)),
            Arc::new(AtomicU64::new(0)),
            Arc::new(AtomicU64::new(0)),
            local_release,
        ));
        act(writer);
        let event = tokio::time::timeout(Duration::from_secs(5), event_rx.recv())
            .await
            .expect("the drain must terminate")
            .expect("drain alive");
        drain.await.unwrap();
        std::fs::remove_file(&out).ok();
        event
    }

    /// The REAL `drain_s3_track` produces the tag, and it reads the flag at
    /// the instant it classifies the terminal.
    #[tokio::test]
    async fn the_drain_task_tags_a_code_less_cancel_by_the_release_flag() {
        // Nobody released anything: a bare `Cancel` is the peer's.
        let event = drain_once(Arc::new(AtomicBool::new(false)), |writer| {
            writer.close(ServeError::Cancel).unwrap();
        })
        .await;
        match event {
            S3WireEvent::Ended {
                end,
                close_code,
                source,
                ..
            } => {
                assert_eq!(end, TrackEnd::Cancelled);
                assert_eq!(close_code, None);
                assert_eq!(source, TerminalSource::Remote);
                // ... and that is exactly what the watched rule now faults.
                assert!(is_switch_target_fault(false, end, close_code, source));
            }
            other => panic!("expected an end, got {other:?}"),
        }

        // The receiver had already begun releasing: the same wire terminal is
        // OUR teardown and must not fault.
        let event = drain_once(Arc::new(AtomicBool::new(true)), |writer| {
            writer.close(ServeError::Cancel).unwrap();
        })
        .await;
        match event {
            S3WireEvent::Ended {
                end,
                close_code,
                source,
                ..
            } => {
                assert_eq!(end, TrackEnd::Cancelled);
                assert_eq!(close_code, None);
                assert_eq!(source, TerminalSource::LocalRelease);
                assert!(!is_switch_target_fault(false, end, close_code, source));
            }
            other => panic!("expected an end, got {other:?}"),
        }
    }

    /// 17TH-REWORK P1-A, the reviewer's ordering: the error EXISTS BEFORE the
    /// release, and it is not a shape our release can take.
    ///
    /// `act` runs synchronously before the spawned drain is ever polled, so
    /// the close is decided FIRST and `local_release` is set SECOND. The 16th
    /// rework read only the flag at classification time, so every one of these
    /// became `LocalRelease` and the watched rule excused it — a `Size` or an
    /// `Internal` that dropping our handle cannot possibly cause.
    #[tokio::test]
    async fn an_error_that_precedes_the_release_is_remote_whatever_the_flag_says() {
        let cases: Vec<(&str, ServeError, TrackEnd, Option<u64>)> = vec![
            ("size", ServeError::Size, TrackEnd::Failed, None),
            (
                "internal",
                ServeError::internal_ctx("scripted internal failure"),
                TrackEnd::Failed,
                None,
            ),
            (
                "closed",
                ServeError::Closed(u64::from(
                    moq_transport::message::RequestErrorCode::DoesNotExist,
                )),
                TrackEnd::Cancelled,
                Some(u64::from(
                    moq_transport::message::RequestErrorCode::DoesNotExist,
                )),
            ),
        ];
        for (name, error, want_end, want_code) in cases {
            let flag = Arc::new(AtomicBool::new(false));
            let store = flag.clone();
            let event = drain_once(flag.clone(), move |writer| {
                // The reviewer's order: close first ...
                writer.close(error).unwrap();
                // ... release second.
                store.store(true, Ordering::Release);
            })
            .await;
            match event {
                S3WireEvent::Ended {
                    end,
                    close_code,
                    source,
                    ..
                } => {
                    assert_eq!(end, want_end, "{name}");
                    assert_eq!(close_code, want_code, "{name}");
                    assert_eq!(
                        source,
                        TerminalSource::Remote,
                        "{name}: a non-Cancel error is never our teardown"
                    );
                    assert!(
                        is_switch_target_fault(false, end, close_code, source),
                        "{name}: a torn-down target must still fault"
                    );
                }
                other => panic!("expected an end, got {other:?}"),
            }
        }
    }

    /// The provenance channel cannot be bypassed: a plain `drop` of a live
    /// subscription sets the same flag the release path sets, so a future
    /// caller that forgets `release_handle` cannot turn its own UNSUBSCRIBE
    /// into a `Remote` terminal (17th rework, P1-A item 4).
    #[tokio::test]
    async fn dropping_a_live_subscription_records_the_release() {
        let flag = Arc::new(AtomicBool::new(false));
        let subscription = S3LiveSubscription {
            handle: Some(()),
            drain: Some(tokio::spawn(async {})),
            local_release: flag.clone(),
        };
        assert!(!flag.load(Ordering::Acquire));
        drop(subscription);
        assert!(
            flag.load(Ordering::Acquire),
            "a bypassed release must still be recorded"
        );

        // And the normal path is unchanged: it also hands back a joinable
        // drain task.
        let flag = Arc::new(AtomicBool::new(false));
        let subscription = S3LiveSubscription {
            handle: Some(()),
            drain: Some(tokio::spawn(async {})),
            local_release: flag.clone(),
        };
        let drain = subscription.release_handle();
        assert!(flag.load(Ordering::Acquire));
        drain.await.unwrap();
    }

    /// The `Failed`/`None` variant the reviewer named: a NON-SUBGROUP track.
    /// Dropping the handle cannot cause it, so it is `Remote` by construction
    /// — even with the release flag already set — and it faults a watched
    /// target.
    #[tokio::test]
    async fn a_non_subgroup_track_is_a_code_less_remote_failure() {
        for released in [false, true] {
            let event = drain_once(Arc::new(AtomicBool::new(released)), |writer| {
                // Datagram mode, not subgroups: `DrainFail::NonSubgroup`.
                let datagrams = writer.datagrams().expect("datagram mode");
                drop(datagrams);
            })
            .await;
            match event {
                S3WireEvent::Ended {
                    end,
                    close_code,
                    source,
                    ..
                } => {
                    assert_eq!(end, TrackEnd::Failed);
                    assert_eq!(close_code, None);
                    assert_eq!(
                        source,
                        TerminalSource::Remote,
                        "a malformed subgroup/log state is never our teardown"
                    );
                    assert!(is_switch_target_fault(false, end, close_code, source));
                }
                other => panic!("expected an end, got {other:?}"),
            }
        }
    }

    /// Defect C. The shutdown path joins every aborted drain through
    /// `join_s3_drain` + `note_s3_drain_join`; these are exactly those two
    /// calls. A panicking task fails the run (`outcome_error` set, additive
    /// row written, `drains_unjoined` untouched); our own cancellation does
    /// not.
    ///
    /// Helper-level on purpose: `drain_s3_track` has no reachable panic, so a
    /// real-loop case cannot produce one without adding a production failure
    /// injection point.
    #[tokio::test]
    async fn a_panicking_drain_join_fails_the_run_and_a_cancelled_one_does_not() {
        let out = test_log_path("s3-drain-panic");
        let logger = Arc::new(Mutex::new(
            JsonlLogger::new(
                &out, "run", "moq", "rx", None, 0.0, 0.0, 0.0, 10, 30, 90, 1, None, None,
                Some("both"), Some(TERM_PROTOCOL_V), None, None, None,
            )
            .unwrap(),
        ));
        let mut drains_unjoined = 0u64;
        let mut outcome_error: Option<anyhow::Error> = None;

        // Our own abort of a healthy task: the NORMAL outcome.
        let cancelled = tokio::spawn(async { std::future::pending::<()>().await });
        cancelled.abort();
        let join = join_s3_drain(cancelled).await;
        assert!(matches!(join, DrainJoin::Joined), "{join:?}");
        note_s3_drain_join(join, &logger, &mut drains_unjoined, &mut outcome_error);
        assert!(outcome_error.is_none());
        assert_eq!(drains_unjoined, 0);

        // A drain that PANICKED between objects: no unterminated object, no
        // route residue, the queue still closes — and yet the run must fail.
        let panicking = tokio::spawn(async { panic!("scripted drain panic") });
        let join = join_s3_drain(panicking).await;
        assert!(matches!(join, DrainJoin::Panicked(_)), "{join:?}");
        note_s3_drain_join(join, &logger, &mut drains_unjoined, &mut outcome_error);
        let cause = format!(
            "{:#}",
            outcome_error.expect("a panicking drain join is a run fault")
        );
        assert!(cause.contains("S3 drain task panicked"), "{cause}");
        assert_eq!(drains_unjoined, 0, "a panic is not an unjoined task");

        // The additive row is KEPT, not replaced by the verdict.
        drop(logger);
        let text = std::fs::read_to_string(&out).expect("log written");
        assert_eq!(
            text.lines()
                .filter(|line| line.contains("\"event\":\"s3_drain_join_panic\""))
                .count(),
            1,
            "{text}"
        );
        std::fs::remove_file(&out).ok();
    }
}

// ---- 13th rework: the REAL S3 control loop under test ----------------------
//
// Every test in this module drives `run_s3_control`, i.e. the production
// control loop, switch request path, exit drain and shutdown accounting, with
// exactly one substitution: `S3SubscribeSeam`. The seam's production
// implementation (`SubscriberSeam`) forwards to
// `Subscriber::subscribe_open_with_params` unchanged, so no production
// behaviour is altered by its existence.
//
// A full in-process QUIC/WebTransport session is NOT available offline: the
// workspace has no certificate generator among its dependencies and
// `dev/spike.{crt,key}` is untracked and expired. Below the seam everything is
// real — real `Track::produce()` writers, the real `drain_s3_track` task, real
// `rx`/`drop`/`release` JSONL rows, the real ingress, scheduler, deadline
// tracker and switch gate.
#[cfg(test)]
mod s3_control_loop_tests {
    use super::*;
    use moq_transport::message::RequestErrorCode;
    use moq_transport::serve::{ServeError, SubgroupsWriter, TrackWriter};
    use crate::s3_retirement_tests::test_log_path;
    use moq_transport::coding::TrackNamespace;
    use std::collections::VecDeque;

    const PC_NORMAL: &str = "pc";
    const HAPTIC_FULL: &str = "haptic";
    const PC_CRITICAL: &str = "pc-d6";
    const HAPTIC_ESSENTIAL: &str = "haptic-essential";

    /// One step the script performs on the already-open tracks.
    #[derive(Debug, Clone)]
    enum Step {
        /// Publish these `(tier, seq, pts_us, event_id)` objects, one subgroup
        /// each, on an open track.
        Publish(&'static str, Vec<(u16, u32, u64, u32)>),
        /// Drop the track's writer: the drain task observes end-of-track and
        /// emits `S3WireEvent::Ended { end: Fin }`.
        Fin(&'static str),
        /// Close an ALREADY-OPEN track with an application error code, i.e.
        /// what a relay does when the upstream answer arrives after the
        /// downstream `SUBSCRIBE_OK`: moq-transport turns the upstream
        /// `REQUEST_ERROR(code)` into `PUBLISH_DONE(code)`, which reaches the
        /// receiver's drain as `ServeError::Closed(code)` from
        /// `SubgroupsReader::next`.
        CloseError(&'static str, u64),
        /// Close an already-open track with `ServeError::Cancel`: a terminal
        /// with NO application code, which is what a generic teardown or a
        /// session collapse looks like on the wire side.
        Cancel(&'static str),
        /// Hand the runtime `n` scheduling turns so the spawned drain tasks
        /// actually read what was just published and enqueue it. This is what
        /// makes the queue ORDER deterministic.
        Yield(usize),
        /// Like `Yield` but with a real delay, for the points where a drain
        /// task has to complete a multi-step read before the next scripted
        /// action is allowed to happen.
        Sleep(u64),
        /// Publish ONE object whose writer is dropped before its declared
        /// size is written — what an in-flight object cut at run end looks
        /// like. The reader gets `ServeError::Size` ("wrong size"), so the
        /// route ends `Failed` (moq-transport `serve/subgroup.rs` Drop).
        Truncated(&'static str, (u16, u32, u64, u32)),
    }

    /// The scripted answer to one `subscribe_open` call.
    #[derive(Debug, Clone)]
    enum Answer {
        /// Accept; the steps run after this track's writer is registered but
        /// before the handle is returned (so before its drain task exists).
        Accept(Vec<Step>),
        /// Refuse with this wire error, as a REQUEST_ERROR would arrive.
        Refuse(ServeError),
        /// Never answer: exercises the registered switch effect timeout.
        Hang,
    }

    #[derive(Debug, Clone)]
    struct Call {
        track: &'static str,
        /// Performed before the answer is produced.
        before: Vec<Step>,
        answer: Answer,
    }

    #[derive(Default)]
    struct SeamState {
        script: VecDeque<Call>,
        open: HashMap<String, SubgroupsWriter>,
        /// Track names actually asked for, in call order.
        calls: Vec<String>,
    }

    /// Scripted subscribe seam. Only `subscribe_open` is scripted; everything
    /// it returns is a real `Track` writer/reader pair.
    #[derive(Clone)]
    struct ScriptedSeam {
        state: Arc<Mutex<SeamState>>,
    }

    impl ScriptedSeam {
        fn new(script: Vec<Call>) -> Self {
            Self {
                state: Arc::new(Mutex::new(SeamState {
                    script: script.into(),
                    ..SeamState::default()
                })),
            }
        }

        fn calls(&self) -> Vec<String> {
            self.state.lock().unwrap().calls.clone()
        }

        /// Steps only touch the shared map, never await, so the lock is never
        /// held across a suspension point.
        fn apply_sync(&self, step: &Step) {
            let mut state = self.state.lock().unwrap();
            match step {
                Step::Publish(track, objects) => {
                    let writer = state
                        .open
                        .get_mut(*track)
                        .unwrap_or_else(|| panic!("publish on unopened track {track}"));
                    for (tier, seq, pts_us, event_id) in objects {
                        let mut subgroup = writer.append(1).expect("append subgroup");
                        subgroup
                            .write(wire_bytes(*track, *tier, *seq, *pts_us, *event_id))
                            .expect("write object");
                    }
                }
                Step::Fin(track) => {
                    state
                        .open
                        .remove(*track)
                        .unwrap_or_else(|| panic!("FIN on unopened track {track}"));
                }
                Step::CloseError(track, code) => {
                    state
                        .open
                        .remove(*track)
                        .unwrap_or_else(|| panic!("close on unopened track {track}"))
                        .close(ServeError::Closed(*code))
                        .expect("close the track with an error");
                }
                Step::Cancel(track) => {
                    state
                        .open
                        .remove(*track)
                        .unwrap_or_else(|| panic!("cancel on unopened track {track}"))
                        .close(ServeError::Cancel)
                        .expect("cancel the track");
                }
                Step::Truncated(track, (tier, seq, pts_us, event_id)) => {
                    let writer = state
                        .open
                        .get_mut(*track)
                        .unwrap_or_else(|| panic!("publish on unopened track {track}"));
                    let bytes = wire_bytes(*track, *tier, *seq, *pts_us, *event_id);
                    let mut subgroup = writer.append(1).expect("append subgroup");
                    let mut object = subgroup.create(bytes.len(), None).expect("create object");
                    object.write(bytes.slice(..HDR)).expect("write the header only");
                    drop(object);
                }
                Step::Yield(_) | Step::Sleep(_) => {}
            }
        }

        async fn run(&self, steps: &[Step]) {
            for step in steps {
                match step {
                    Step::Yield(turns) => {
                        for _ in 0..*turns {
                            tokio::task::yield_now().await;
                        }
                    }
                    Step::Sleep(ms) => tokio::time::sleep(Duration::from_millis(*ms)).await,
                    other => self.apply_sync(other),
                }
            }
        }
    }

    impl S3SubscribeSeam for ScriptedSeam {
        /// No wire, so the handle is inert. Production drops a `Subscribe`
        /// here, which is the only thing the receiver ever does with it.
        type Handle = &'static str;

        async fn subscribe_open(
            &mut self,
            writer: TrackWriter,
            _params: KeyValuePairs,
        ) -> std::result::Result<Self::Handle, ServeError> {
            let name = writer.info.name.to_string_lossy().into_owned();
            let call = {
                let mut state = self.state.lock().unwrap();
                state.calls.push(name.clone());
                state
                    .script
                    .pop_front()
                    .unwrap_or_else(|| panic!("unscripted subscribe for {name}"))
            };
            assert_eq!(call.track, name, "script/track order mismatch");
            self.run(&call.before).await;
            match call.answer {
                Answer::Accept(steps) => {
                    {
                        let mut state = self.state.lock().unwrap();
                        state
                            .open
                            .insert(name.clone(), writer.subgroups().expect("subgroups"));
                    }
                    self.run(&steps).await;
                    Ok("scripted-subscription")
                }
                Answer::Refuse(error) => Err(error),
                Answer::Hang => std::future::pending().await,
            }
        }
    }

    fn wire_bytes(track: &str, tier: u16, seq: u32, pts_us: u64, event_id: u32) -> Bytes {
        let track_id = match track {
            PC_NORMAL | PC_CRITICAL | "pc-d7" => TRACK_PC,
            _ => TRACK_HAPTIC,
        };
        let payload = [0u8; 4];
        let header = pack_header(
            track_id,
            tier,
            seq,
            pts_us,
            event_id,
            // `t0_rx = gen_ts_us - pts_us`, so a non-zero stamp keeps the
            // derived window end in the same monotonic frame as the run.
            now_us(),
            payload.len() as u32,
        );
        let mut bytes = Vec::with_capacity(HDR + payload.len());
        bytes.extend_from_slice(&header);
        bytes.extend_from_slice(&payload);
        Bytes::from(bytes)
    }

    /// Registered S3 receiver CLI (`scripts/run_phase4_v5_s3_loopback.sh`) with
    /// the registered switch effect timeout of 2000 ms. Only `--duration-s`,
    /// `--max-duration` and the test-mode forcing delay vary per case, and none
    /// of those is a registered control parameter.
    fn s3_args_with(
        out: &std::path::Path,
        run_id: &str,
        duration_s: Option<&str>,
        force_ms: &str,
        extra: &[String],
    ) -> Args {
        let out = out.display().to_string();
        let mut cli = vec![
            "moq_receiver",
            "--relay",
            "https://127.0.0.1:4443",
            "--run-id",
            run_id,
            "--out",
            &out,
            "--s-bytes",
            "1",
            "--pc-rate-hz",
            "30",
            "--haptic-rate-hz",
            "90",
            "--payload-mode",
            "frame",
            "--representation",
            "bin",
            "--topology",
            "relay",
            "--chunk-bytes",
            "178",
            "--reassembly-max-pending-frames",
            "64",
            "--reassembly-max-pending-bytes",
            "67108864",
            "--reassembly-max-age-ms",
            "2000",
            "--data-priority-mapping",
            "moqt-v2",
            "--tracks",
            "both",
            "--max-duration",
            "6",
            "--seed",
            "1",
            "--arm",
            "s3",
            "--d-play-ms",
            "100",
            "--startup-timeout-ms",
            "2000",
            "--startup-rearm-limit",
            "1",
            "--late-tolerance-ms",
            "10",
            "--buffer-max-objects-per-track",
            "4096",
            "--buffer-max-span-ms",
            "3000",
            "--late-policy",
            "drop-late",
            "--pc-delivery-timeout-ms",
            "67",
            "--s3-window-ms",
            "1000",
            "--s3-ewma-alpha",
            "0.2",
            "--s3-miss-streak-threshold",
            "3",
            "--s3-violation-ratio-threshold",
            "0.2",
            "--s3-target-skew-ms",
            "25",
            "--s3-recovery-fraction",
            "0.5",
            "--s3-haptic-critical-stable-ms",
            "3000",
            "--s3-recovery-stable-ms",
            "5000",
            "--s3-cooldown-ms",
            "2000",
            "--s3-min-paired-samples",
            "5",
            "--s3-max-window-samples",
            "128",
            "--s3-effect-timeout-ms",
            "2000",
            "--s3-initial-retry-limit",
            "20",
            "--s3-switch-retry-limit",
            "2",
            "--s3-deadline-max-anchors",
            "900",
            "--s3-test-mode",
            "--s3-test-force-misses-after-ms",
            force_ms,
        ];
        if let Some(duration_s) = duration_s {
            cli.push("--duration-s");
            cli.push(duration_s);
        }
        cli.extend(extra.iter().map(String::as_str));
        Args::try_parse_from(cli).expect("registered S3 receiver CLI must parse")
    }

    struct CaseOutcome {
        result: Result<()>,
        rows: Vec<serde_json::Value>,
        calls: Vec<String>,
        /// The rx JSONL exactly as written (for fixtures handed to analyzers).
        #[allow(dead_code)]
        text: String,
    }

    impl CaseOutcome {
        fn find(&self, role: &str, event: &str) -> Vec<&serde_json::Value> {
            self.rows
                .iter()
                .filter(|row| row["role"] == role && row["event"] == event)
                .collect()
        }

        fn shutdown(&self) -> &serde_json::Value {
            let rows = self.find("info", "shutdown");
            assert_eq!(rows.len(), 1, "exactly one shutdown row");
            rows[0]
        }

        /// Identity of one object row: the wire route plus the header identity.
        fn keys(&self, role: &str) -> Vec<String> {
            self.rows
                .iter()
                .filter(|row| row["role"] == role)
                .map(|row| {
                    format!(
                        "{}/{}/{}/{}/{}",
                        row["wire_track"], row["route_generation"], row["seq"], row["pts_us"],
                        row["event_id"]
                    )
                })
                .collect()
        }

        /// The invariant the `object_routes` residue check cannot see on its
        /// own: EVERY object a drain task rx-logged has exactly one terminal.
        fn assert_every_rx_object_is_terminated(&self) {
            let rx = self.keys("rx");
            let mut terminals = self.keys("release");
            terminals.extend(self.keys("drop"));
            for key in &rx {
                let n = terminals.iter().filter(|t| *t == key).count();
                assert_eq!(
                    n, 1,
                    "rx object {key} must have exactly one release/drop terminal, got {n}"
                );
            }
            for key in &terminals {
                assert!(
                    rx.contains(key),
                    "terminal {key} has no rx row: {terminals:?}"
                );
            }
        }
    }

    /// How the session task ends, for the cases that exercise the
    /// `session_run` arm of the control loop's `select!`.
    ///
    /// The production task is `session.run()`, whose output is
    /// `Result<(), SessionError>`. All variants share that ONE output type, so
    /// the loop's `T` parameter is instantiated exactly once per case AND with
    /// the production type — which means the shutdown join runs the PRODUCTION
    /// `S3SessionOutcome` impl, not a test stand-in (18th rework, P1).
    #[derive(Debug, Clone, Copy)]
    enum SessionEnding {
        /// Healthy: never ends on its own, aborted at shutdown (the default
        /// every pre-existing case uses).
        Never,
        /// Returns `Ok(())` after this many milliseconds.
        NormalAfterMs(u64),
        /// Returns `Err(..)` after this many milliseconds.
        ErrorAfterMs(u64),
        /// PANICS after this many milliseconds, so the join handle yields
        /// `Err(JoinError)`.
        PanicAfterMs(u64),
        /// Never ends on its own — like `Never` — but holds a guard that
        /// PANICS when the task's future is dropped, i.e. when the shutdown
        /// path aborts it. tokio catches that panic and reports it on the join
        /// handle, so this is the one session ending that is only ever
        /// observed by the SHUTDOWN join and never by the loop's `select!`
        /// (17th rework, P1-B).
        PanicOnAbort,
    }

    /// Panics when dropped. Used only by `SessionEnding::PanicOnAbort`.
    struct PanicOnDropGuard;

    impl Drop for PanicOnDropGuard {
        fn drop(&mut self) {
            panic!("scripted session guard panic on drop");
        }
    }

    impl SessionEnding {
        fn spawn(self) -> tokio::task::JoinHandle<std::result::Result<(), SessionError>> {
            tokio::spawn(async move {
                match self {
                    SessionEnding::Never => std::future::pending().await,
                    SessionEnding::PanicOnAbort => {
                        let _guard = PanicOnDropGuard;
                        std::future::pending().await
                    }
                    SessionEnding::NormalAfterMs(ms) => {
                        tokio::time::sleep(Duration::from_millis(ms)).await;
                        Ok(())
                    }
                    SessionEnding::ErrorAfterMs(ms) => {
                        tokio::time::sleep(Duration::from_millis(ms)).await;
                        // A REAL `SessionError`, so the loop's early-end
                        // arm and the shutdown join both see the production
                        // output type (18th rework, P1). The text the
                        // pre-existing assertion below matches is unchanged.
                        Err(SessionError::ProtocolViolation(
                            "scripted session failure".to_string(),
                        ))
                    }
                    SessionEnding::PanicAfterMs(ms) => {
                        tokio::time::sleep(Duration::from_millis(ms)).await;
                        panic!("scripted session panic");
                    }
                }
            })
        }
    }

    async fn run_case(
        name: &str,
        duration_s: &str,
        force_ms: &str,
        script: Vec<Call>,
    ) -> CaseOutcome {
        run_case_inner(
            name,
            Some(duration_s),
            force_ms,
            script,
            Vec::new(),
            SessionEnding::Never,
        )
        .await
    }

    /// A case whose SESSION ends early, while the loop is running.
    async fn run_case_with_session(
        name: &str,
        force_ms: &str,
        script: Vec<Call>,
        session: SessionEnding,
    ) -> CaseOutcome {
        run_case_inner(name, Some("30"), force_ms, script, Vec::new(), session).await
    }

    /// No `--duration-s`: the receiver can derive no window end at all.
    async fn run_case_without_duration(
        name: &str,
        force_ms: &str,
        script: Vec<Call>,
    ) -> CaseOutcome {
        run_case_inner(name, None, force_ms, script, Vec::new(), SessionEnding::Never).await
    }

    /// `delayed` steps run from a side task `after_ms` after the loop starts —
    /// the only way to act on the tracks at a time when the seam is not being
    /// called (e.g. to end a run in which no switch is ever requested).
    async fn run_case_delayed(
        name: &str,
        duration_s: Option<&str>,
        force_ms: &str,
        script: Vec<Call>,
        delayed: Vec<(u64, Vec<Step>)>,
    ) -> CaseOutcome {
        run_case_inner(name, duration_s, force_ms, script, delayed, SessionEnding::Never).await
    }

    /// `run_case_delayed` with a scripted session ending: the only way to end
    /// a run by the normal FIN rule while the SESSION task misbehaves at
    /// shutdown.
    async fn run_case_delayed_with_session(
        name: &str,
        duration_s: Option<&str>,
        force_ms: &str,
        script: Vec<Call>,
        delayed: Vec<(u64, Vec<Step>)>,
        session: SessionEnding,
    ) -> CaseOutcome {
        run_case_inner(name, duration_s, force_ms, script, delayed, session).await
    }

    async fn run_case_inner(
        name: &str,
        duration_s: Option<&str>,
        force_ms: &str,
        script: Vec<Call>,
        delayed: Vec<(u64, Vec<Step>)>,
        session: SessionEnding,
    ) -> CaseOutcome {
        run_case_inner_with(name, duration_s, force_ms, script, delayed, session, &[]).await
    }

    /// `run_case_inner` with extra receiver CLI flags (the L2 cases).
    async fn run_case_inner_with(
        name: &str,
        duration_s: Option<&str>,
        force_ms: &str,
        script: Vec<Call>,
        delayed: Vec<(u64, Vec<Step>)>,
        session: SessionEnding,
        extra: &[String],
    ) -> CaseOutcome {
        run_case_core(name, "loop-test", duration_s, force_ms, script, delayed, session, extra).await
    }

    /// `run_case_inner_with` under a caller-chosen run id (the per-run test
    /// cutoff seam is keyed by it).
    #[allow(clippy::too_many_arguments)]
    async fn run_case_core(
        name: &str,
        run_id: &str,
        duration_s: Option<&str>,
        force_ms: &str,
        script: Vec<Call>,
        delayed: Vec<(u64, Vec<Step>)>,
        session: SessionEnding,
        extra: &[String],
    ) -> CaseOutcome {
        run_case_core_between(name, run_id, duration_s, force_ms, script, delayed, session, extra, None)
            .await
    }

    /// The info row the between-passes action writes first, so a case can
    /// tell exit drain pass 1 (before it) from pass 2 (after it).
    const BETWEEN_PASSES_MARKER: &str = "test_between_exit_passes";

    /// `run_case_core` plus, when `between` is `Some(steps)`, a test-only
    /// action run once between exit drain pass 1 and the subscription
    /// teardown (`s3_test_seam::between_exit_passes`): it writes the
    /// `BETWEEN_PASSES_MARKER` info row, then performs `steps` on the
    /// still-open scripted tracks.
    #[allow(clippy::too_many_arguments)]
    async fn run_case_core_between(
        name: &str,
        run_id: &str,
        duration_s: Option<&str>,
        force_ms: &str,
        script: Vec<Call>,
        delayed: Vec<(u64, Vec<Step>)>,
        session: SessionEnding,
        extra: &[String],
        between: Option<Vec<Step>>,
    ) -> CaseOutcome {
        let out = test_log_path(name);
        let args = s3_args_with(&out, run_id, duration_s, force_ms, extra);
        let playout = playout_config(&args)
            .expect("playout config")
            .expect("S3 uses the common scheduler");
        let runtime = s3_runtime_config(&args)
            .expect("runtime config")
            .expect("S3 runtime");
        let logger = Arc::new(Mutex::new(
            JsonlLogger::new(
                &out,
                &args.run_id,
                "moq",
                "rx",
                None,
                0.0,
                0.0,
                0.0,
                1,
                30,
                90,
                1,
                None,
                None,
                Some("both"),
                Some(TERM_PROTOCOL_V),
                None,
                None,
                Some(V5Meta {
                    payload_mode: PayloadMode::Frame,
                    representation: Representation::Bin,
                    topology: Topology::Relay,
                    chunk_bytes: 178,
                    queue_policy: None,
                    replay: None,
                }),
            )
            .unwrap(),
        ));
        let seam = ScriptedSeam::new(script);
        if let Some(steps) = between {
            let seam = seam.clone();
            s3_test_seam::arm_between_exit_passes(
                run_id,
                Box::new(move |logger| {
                    Box::pin(async move {
                        logger
                            .lock()
                            .unwrap()
                            .try_log_info(&format!("\"event\":\"{BETWEEN_PASSES_MARKER}\""))
                            .expect("write the between-passes marker");
                        seam.run(&steps).await;
                    })
                }),
            );
        }
        let side = {
            let seam = seam.clone();
            tokio::spawn(async move {
                for (after_ms, steps) in delayed {
                    tokio::time::sleep(Duration::from_millis(after_ms)).await;
                    seam.run(&steps).await;
                }
            })
        };
        // By default the session task never ends on its own, exactly like a
        // healthy `session.run()`; the loop aborts it at shutdown. A case may
        // instead script a normal return, an error return or a panic, which
        // is what makes the loop CONSUME the join handle.
        let session_run = session.spawn();
        let result = run_s3_control(
            &args,
            playout,
            runtime,
            logger.clone(),
            TrackNamespace::from_utf8_path(&args.run_id),
            seam.clone(),
            session_run,
        )
        .await;
        side.abort();
        let _ = side.await;
        let text = std::fs::read_to_string(&out).expect("log written");
        if std::env::var_os("SKEW_TEST_DUMP").is_some() {
            eprintln!("---- {name} ----\n{text}\n---- result {:?} ----", result);
        }
        std::fs::remove_file(&out).ok();
        let rows = text
            .lines()
            .map(|line| {
                serde_json::from_str(line).unwrap_or_else(|e| panic!("bad JSONL row {line}: {e}"))
            })
            .collect();
        CaseOutcome {
            result,
            rows,
            calls: seam.calls(),
            text,
        }
    }

    /// Initial Normal subscribes: PC first, then haptic, which publishes the
    /// exact pair that arms the common timeline (and, being the first observed
    /// object, fixes the derived window end).
    fn initial_calls(after_epoch: Vec<Step>) -> Vec<Call> {
        let mut haptic_steps = vec![
            Step::Publish(PC_NORMAL, vec![(2, 1, 0, 1)]),
            Step::Publish(HAPTIC_FULL, vec![(0, 1, 0, 1)]),
        ];
        haptic_steps.extend(after_epoch);
        vec![
            Call {
                track: PC_NORMAL,
                before: Vec::new(),
                answer: Answer::Accept(Vec::new()),
            },
            Call {
                track: HAPTIC_FULL,
                before: Vec::new(),
                answer: Answer::Accept(haptic_steps),
            },
        ]
    }

    /// Drive the real P1 control loop with the scripted seam: the forced
    /// switch is requested at `t0 + force_ms`; both target SUBSCRIBEs answer
    /// after `hold_ms`; `publish` adds current-route objects of events 0..12.
    async fn p1_loop_case(
        name: &str,
        t0: u64,
        force_ms: u64,
        hold_ms: u64,
        publish: bool,
    ) -> (Result<()>, Vec<serde_json::Value>) {
        let (result, rows, _) = p1_loop_case_with(name, t0, force_ms, hold_ms, publish, false).await;
        (result, rows)
    }

    /// [`p1_loop_case`], optionally with a fake L2 sink (`--l2-sink fake`);
    /// returns the L2 rows and the legacy rx rows as well.
    async fn p1_loop_case_with(
        name: &str,
        t0: u64,
        force_ms: u64,
        hold_ms: u64,
        publish: bool,
        l2: bool,
    ) -> (Result<()>, Vec<serde_json::Value>, Option<(Vec<serde_json::Value>, Vec<serde_json::Value>)>) {
        p1_loop_case_holds(name, t0, force_ms, hold_ms, hold_ms, publish, l2).await
    }

    /// [`p1_loop_case_with`] with a separate SUBSCRIBE_OK hold per target
    /// role (`pc_hold_ms` for the PC target, `hap_hold_ms` for the haptic).
    #[allow(clippy::too_many_arguments)]
    async fn p1_loop_case_holds(
        name: &str,
        t0: u64,
        force_ms: u64,
        pc_hold_ms: u64,
        hap_hold_ms: u64,
        publish: bool,
        l2: bool,
    ) -> (Result<()>, Vec<serde_json::Value>, Option<(Vec<serde_json::Value>, Vec<serde_json::Value>)>) {
        p1_loop_case_script(name, t0, force_ms, pc_hold_ms, hap_hold_ms, Vec::new(), SessionEnding::Never, publish, l2).await
    }

    /// [`p1_loop_case_holds`] plus the steps the PC target runs right after
    /// its accept (e.g. a run-ended close) and the session's own ending.
    #[allow(clippy::too_many_arguments)]
    async fn p1_loop_case_script(
        name: &str,
        t0: u64,
        force_ms: u64,
        pc_hold_ms: u64,
        hap_hold_ms: u64,
        pc_after_accept: Vec<Step>,
        session: SessionEnding,
        publish: bool,
        l2: bool,
    ) -> (Result<()>, Vec<serde_json::Value>, Option<(Vec<serde_json::Value>, Vec<serde_json::Value>)>) {
        let switch_calls = vec![
            Call { track: PC_CRITICAL, before: vec![Step::Sleep(pc_hold_ms)], answer: Answer::Accept(pc_after_accept) },
            Call { track: HAPTIC_ESSENTIAL, before: vec![Step::Sleep(hap_hold_ms)], answer: Answer::Accept(Vec::new()) },
        ];
        let case = p1_loop_case_calls(name, t0, force_ms, switch_calls, Vec::new(), session, publish, l2).await;
        let l2_rows = case.l2.map(|l2| (l2, case.rx));
        (case.result, case.rows, l2_rows)
    }

    /// The outcome of one real P1 loop run against the scripted seam.
    struct P1Case {
        result: Result<()>,
        /// exp2.jsonl rows.
        rows: Vec<serde_json::Value>,
        /// Legacy rx.jsonl rows (S3/P1 info rows, shutdown).
        rx: Vec<serde_json::Value>,
        /// L2 rows when the fake L2 sink was on.
        l2: Option<Vec<serde_json::Value>>,
        /// Track names the seam was asked to subscribe, in call order.
        calls: Vec<String>,
    }

    impl P1Case {
        fn rx_events(&self, event: &str) -> Vec<&serde_json::Value> {
            self.rx.iter().filter(|r| r["event"] == event).collect()
        }

        fn rows_of(&self, role: &str) -> Vec<&serde_json::Value> {
            self.rows.iter().filter(|r| r["role"] == role).collect()
        }

        fn has_sentinel(&self) -> bool {
            self.rows.iter().any(|r| r["role"] == "instrumentation_end")
        }

        fn error(&self) -> String {
            self.result.as_ref().err().map(|e| format!("{e:#}")).unwrap_or_default()
        }
    }

    /// The real P1 loop with an arbitrary script after the two initial
    /// subscriptions (`switch_calls`, answered in call order) and `delayed`
    /// steps run from a side task `after_ms` after the loop starts.
    #[allow(clippy::too_many_arguments)]
    async fn p1_loop_case_calls(
        name: &str,
        t0: u64,
        force_ms: u64,
        switch_calls: Vec<Call>,
        delayed: Vec<(u64, Vec<Step>)>,
        session: SessionEnding,
        publish: bool,
        l2: bool,
    ) -> P1Case {
        let force_ms = force_ms.to_string();
        use skew_moq::exp2_recorder::{canonical_json_bytes, haptic_slot_identity, pc_slot_identity};
        let dir = test_log_path(name);
        std::fs::create_dir_all(&dir).unwrap();
        let run_id = "p1-loop-test";
        
        let pc: Vec<serde_json::Value> = (0..1200u64)
            .map(|i| {
                let (pts, e) = pc_slot_identity(i);
                serde_json::json!({"i": i, "pts_us": pts, "event_id": e, "ref_us": t0 + pts})
            })
            .collect();
        let hap: Vec<serde_json::Value> = (0..3600u64)
            .map(|k| {
                let (pts, e) = haptic_slot_identity(k);
                serde_json::json!({"k": k, "pts_us": pts, "event_id": e,
                    "anchor_i": if k % 3 == 0 { serde_json::json!(k / 3) } else { serde_json::Value::Null }})
            })
            .collect();
        let ledger = dir.join("opportunities.exp2.json");
        std::fs::write(
            &ledger,
            canonical_json_bytes(&serde_json::json!({"contract": skew_moq::exp2_recorder::EXP2_CONTRACT_VERSION,
                "run_id": run_id, "t0_us": t0, "pc": pc, "haptic": hap})),
        )
        .unwrap();
        let meta = dir.join("meta.json");
        std::fs::write(
            &meta,
            serde_json::json!({"batch_id": "b", "campaign": "L1-R", "condition": "c",
                "block_id": "k", "trajectory_seed": 1, "attempt": 1,
                "planned_predecessor": null, "actual_predecessor": null,
                "epsilon_output_us": 40000, "g_report_us": 1000000,
                "threshold_profile": "middle", "thresh_pos_ms": 77.0, "thresh_neg_ms": -118.0,
                "threshold_citation_id": "di_luca_2019", "threshold_verified": true})
            .to_string(),
        )
        .unwrap();
        let exp2_out = dir.join("exp2.jsonl");
        let legacy = dir.join("rx.jsonl");
        let strings = |v: &[&str]| v.iter().map(|s| s.to_string()).collect::<Vec<_>>();
        let mut cli = strings(&[
            "moq_receiver", "--relay", "https://127.0.0.1:4443", "--run-id", run_id,
            "--s-bytes", "1", "--c-mbps", "131.9", "--pc-rate-hz", "30", "--haptic-rate-hz", "90",
            "--payload-mode", "frame", "--representation", "bin", "--topology", "relay",
            "--chunk-bytes", "178", "--reassembly-max-pending-frames", "64",
            "--reassembly-max-pending-bytes", "67108864", "--reassembly-max-age-ms", "2000",
            "--data-priority-mapping", "moqt-v2", "--tracks", "both", "--max-duration", "6",
            "--seed", "1", "--arm", "p1", "--pc-delivery-timeout-ms", "345",
            "--s3-effect-timeout-ms", "2000", "--s3-initial-retry-limit", "20",
            "--s3-switch-retry-limit", "2", "--s3-producer-shutdown-timeout-ms", "2000",
            "--batch-id", "b", "--phase-control", "/unused", "--delta-max-us", "345000",
            "--exp2-test-mode", "--exp2-test-force-hc-at-ms", &force_ms,
        ]);
        for (flag, path) in [
            ("--out", &legacy),
            ("--exp2-out", &exp2_out),
            ("--opportunities", &ledger),
            ("--exp2-meta", &meta),
            ("--exp2-sender-wire", &dir.join("absent_sender_wire.jsonl")),
        ] {
            cli.push(flag.to_string());
            cli.push(path.display().to_string());
        }
        let l2_log = dir.join("l2.jsonl");
        if l2 {
            cli.extend(strings(&[
                "--l2-sink", "fake", "--l2-fake-pc-offset-us", "1000",
                "--l2-fake-haptic-offset-us", "2000", "--l2-report-window-ms", "1000",
                "--l2-log",
            ]));
            cli.push(l2_log.display().to_string());
        }
        let args = Args::try_parse_from(cli).expect("P1 CLI parses");
        let runtime = p1_runtime_config(&args).unwrap().unwrap();
        let exp2 = Arc::new(exp2_cli_config(&args).unwrap().unwrap());
        let logger = Arc::new(Mutex::new(
            JsonlLogger::new(
                &legacy, run_id, "moq", "rx", None, 0.0, 0.0, 0.0, 1, 30, 90, 1, None, None,
                Some("both"), Some(TERM_PROTOCOL_V), None, None, None,
            )
            .unwrap(),
        ));
        // The two initial subscriptions, then the switch script.
        let mut script = vec![
            Call { track: PC_NORMAL, before: Vec::new(), answer: Answer::Accept(Vec::new()) },
            Call { track: HAPTIC_FULL, before: Vec::new(), answer: Answer::Accept(Vec::new()) },
        ];
        script.extend(switch_calls);
        let seam = ScriptedSeam::new(script);
        let delayed_task = {
            let seam = seam.clone();
            tokio::spawn(async move {
                for (after_ms, steps) in delayed {
                    tokio::time::sleep(Duration::from_millis(after_ms)).await;
                    seam.run(&steps).await;
                }
            })
        };
        // Current-route objects of events 0..12 arrive while the switch is
        // pending; their dues (ref + 345 ms) fall inside the 1.5 s window.
        let side = {
            let seam = seam.clone();
            tokio::spawn(async move {
                if !publish {
                    return;
                }
                tokio::time::sleep(Duration::from_millis(500)).await;
                for i in 0..12u32 {
                    let (pts, e) = pc_slot_identity(i as u64);
                    seam.run(&[
                        Step::Publish(PC_NORMAL, vec![(2, i, pts, e)]),
                        Step::Publish(HAPTIC_FULL, vec![(0, 3 * i, pts, e)]),
                    ])
                    .await;
                }
            })
        };
        let phase = skew_moq::phase::PhaseControl {
            schema_version: 1,
            batch_id: "b".into(),
            run_id: run_id.into(),
            arm: "M".into(),
            created_us: t0 - 3_500_000,
            warmup_start_us: t0 - 3_000_000,
            t0_us: t0,
        };
        let phase_task = tokio::spawn(async move { Ok(phase) });
        let result = run_exp2_p1_control(
            &args,
            runtime,
            exp2,
            logger,
            TrackNamespace::from_utf8_path(run_id),
            seam.clone(),
            session.spawn(),
            phase_task,
        )
        .await;
        side.abort();
        let _ = side.await;
        delayed_task.abort();
        let _ = delayed_task.await;
        let read = |path: &std::path::Path| -> Vec<serde_json::Value> {
            std::fs::read_to_string(path)
                .unwrap()
                .lines()
                .map(|l| serde_json::from_str(l).unwrap())
                .collect()
        };
        let rows = read(&exp2_out);
        let rx = read(&legacy);
        let l2_rows = l2.then(|| read(&l2_log));
        std::fs::remove_dir_all(&dir).ok();
        P1Case { result, rows, rx, l2: l2_rows, calls: seam.calls() }
    }

    /// Contract v4 follow-up J: while a P1 switch's target SUBSCRIBEs are in
    /// flight (held 1.5 s by the seam), the release/recording path keeps
    /// running — current-route objects are released and logged inside the
    /// request→SUBSCRIBE_OK window. The switch then never takes effect (no
    /// target object), so the registered effect timeout fires: the run fails
    /// closed — loop error, an exp2 integrity_warning, and NO sentinel
    /// (analyzer: instrumentation_ended_early -> invalid).
    #[tokio::test]
    async fn exp2_p1_switch_handshake_does_not_block_releases_and_timeout_fails_closed() {
        let (result, rows) =
            p1_loop_case("p1-nonblocking", now_us() + 300_000, 100, 1_500, true).await;
        let error = format!("{:#}", result.expect_err("an unapplied switch must fail the run"));
        assert!(error.contains("effect timeout"), "{error}");
        let requested = rows
            .iter()
            .find(|r| r["role"] == "tier_switch" && r["phase"] == "requested")
            .expect("requested row");
        let subscribed = rows
            .iter()
            .find(|r| r["role"] == "tier_switch" && r["phase"] == "subscribed")
            .expect("subscribed row (request / SUBSCRIBE_OK times)");
        let (t_req, t_sub) = (
            requested["request_at_us"].as_u64().unwrap(),
            subscribed["t_subscribe_ok_pc_us"].as_u64().unwrap(),
        );
        assert!(t_sub >= t_req + 1_400_000, "the seam held the SUBSCRIBE");
        let inside = rows
            .iter()
            .filter(|r| r["role"] == "release")
            .filter(|r| {
                let t = r["t_log_arrival_us"].as_u64().unwrap();
                t > t_req && t < t_sub
            })
            .count();
        assert!(inside > 0, "releases are recorded while the SUBSCRIBEs are in flight");
        for r in rows.iter().filter(|r| r["role"] == "release") {
            let lag = r["t_log_arrival_us"].as_u64().unwrap() - r["t_release_us"].as_u64().unwrap();
            assert!(lag < 100_000, "report lag unaffected by the switch handshake: {lag}");
        }
        assert!(rows.iter().any(|r| r["role"] == "integrity_warning"
            && r["kind"] == "p1_switch_effect_timeout"));
        assert!(!rows.iter().any(|r| r["role"] == "instrumentation_end"), "fail closed: no sentinel");
    }

    /// diag 2026-10-26 (`NonMonotonicTime`): the two target SUBSCRIBE_OKs are
    /// observed in DIFFERENT loop iterations (PC 100 ms / haptic 300 ms and
    /// the reverse) while current-route objects keep the loop running. The
    /// gate tick is skipped during the opening, so step 3 accepts both
    /// recorded `t_ok` (subscribed row with both instants) instead of
    /// refusing the earlier one; after step 3 the tick resumes and guards the
    /// SUBSCRIBE_OK -> exact-pair window: no target object arrives here, so
    /// the registered effect timeout ends the run at request + 2 s.
    #[tokio::test]
    async fn exp2_p1_split_subscribe_oks_are_applied_and_the_tick_resumes_after() {
        for (pc_hold, hap_hold) in [(100u64, 300u64), (300, 100)] {
            let (result, rows, _) =
                p1_loop_case_holds("p1-split-ok", now_us() + 300_000, 100, pc_hold, hap_hold, true, false).await;
            let error = format!("{:#}", result.expect_err("no target object: the effect timeout ends the run"));
            assert!(!error.contains("NonMonotonicTime") && !error.contains("refused by the gate"), "{error}");
            assert!(error.contains("P1 switch effect timeout: SwitchTimedOut"), "the resumed tick: {error}");
            let requested = rows.iter().find(|r| r["role"] == "tier_switch" && r["phase"] == "requested").unwrap();
            let subscribed = rows
                .iter()
                .find(|r| r["role"] == "tier_switch" && r["phase"] == "subscribed")
                .expect("both SUBSCRIBE_OKs accepted by step 3");
            let t_req = requested["request_at_us"].as_u64().unwrap();
            let (t_pc, t_hap) = (
                subscribed["t_subscribe_ok_pc_us"].as_u64().unwrap(),
                subscribed["t_subscribe_ok_haptic_us"].as_u64().unwrap(),
            );
            assert!(t_pc.abs_diff(t_hap) >= 150_000, "split across loop iterations: {t_pc} vs {t_hap}");
            assert!(t_pc.min(t_hap) >= t_req, "recorded instants unchanged");
            let warning = rows
                .iter()
                .find(|r| r["role"] == "integrity_warning" && r["kind"] == "p1_switch_effect_timeout")
                .expect("the resumed tick enforced the effect timeout");
            let t_warn = warning["t_us"].as_u64().unwrap();
            assert!(t_warn >= t_req + 2_000_000 && t_warn < t_req + 2_500_000, "timeout at request + 2 s: {}", t_warn - t_req);
            assert!(!rows.iter().any(|r| r["role"] == "instrumentation_end"), "fail closed");
        }
    }

    /// The effect timeout while the target SUBSCRIBEs are still in flight
    /// (both held 2.5 s > the 2 s effect timeout) is still enforced without
    /// the loop tick: the open future's own deadline fires, step 3 poisons
    /// the gate (`check_timeout(now)` -> SwitchTimedOut) and the run fails at
    /// request + 2 s.
    #[tokio::test]
    async fn exp2_p1_effect_timeout_during_the_opening_still_poisons_the_gate() {
        let (result, rows, _) =
            p1_loop_case_holds("p1-open-timeout", now_us() + 300_000, 100, 2_500, 2_500, true, false).await;
        let error = format!("{:#}", result.expect_err("the effect timeout fails the run"));
        assert!(error.contains("did not complete before the effect timeout"), "{error}");
        assert!(error.contains("gate: Err(SwitchTimedOut)"), "the gate is poisoned: {error}");
        let requested = rows.iter().find(|r| r["role"] == "tier_switch" && r["phase"] == "requested").unwrap();
        let t_req = requested["request_at_us"].as_u64().unwrap();
        assert!(!rows.iter().any(|r| r["role"] == "tier_switch" && r["phase"] == "subscribed"));
        let warning = rows
            .iter()
            .find(|r| r["role"] == "integrity_warning" && r["kind"] == "p1_switch_failed")
            .expect("the failed switch is named");
        let t_warn = warning["t_us"].as_u64().unwrap();
        assert!(t_warn >= t_req + 2_000_000 && t_warn < t_req + 2_400_000, "at the effect deadline: {}", t_warn - t_req);
    }

    /// Codex 165a: split SUBSCRIBE_OKs (100 / 300 ms) and the PC target,
    /// opened first, ends with the sender's run-ended code while the haptic
    /// SUBSCRIBE is still in flight (a parked target end). After step 3 the
    /// parked replay abandons the request at a fresh instant; the gate tick
    /// of the same iteration then must not use the iteration's older `now`:
    /// the refusal stays non-fatal and the run ends normally with its
    /// sentinel (before: `P1 switch effect timeout: NonMonotonicTime` at
    /// request + ~300 ms).
    #[tokio::test]
    async fn exp2_p1_parked_run_ended_refusal_does_not_regress_the_gate_clock() {
        let (result, rows, _) = p1_loop_case_script(
            "p1-parked-refusal",
            now_us() - 39_000_000,
            39_200,
            100,
            300,
            vec![Step::CloseError(PC_CRITICAL, S3_RUN_ENDED_REQUEST_ERROR_CODE)],
            SessionEnding::Never,
            false,
            false,
        )
        .await;
        let error = result.as_ref().err().map(|e| format!("{e:#}")).unwrap_or_default();
        assert!(result.is_ok(), "a run-ended refusal is non-fatal: {error}");
        assert!(rows.iter().any(|r| r["role"] == "tier_switch" && r["phase"] == "subscribed"));
        assert!(!rows.iter().any(|r| r["role"] == "tier_switch" && r["phase"] == "applied"));
        let warnings: Vec<_> = rows.iter().filter(|r| r["role"] == "integrity_warning").collect();
        eprintln!("warnings: {warnings:?}");
        assert!(!warnings.iter().any(|r| r["kind"].as_str().is_some_and(|k| k.starts_with("p1_switch"))), "no switch failure: {warnings:?}");
        assert!(rows.iter().any(|r| r["role"] == "instrumentation_end"), "the sentinel");
    }

    /// Dump a P1 case's non-bulk rows when `SKEW_TEST_DUMP` is set.
    fn dump_p1_case(case: &P1Case) {
        if std::env::var_os("SKEW_TEST_DUMP").is_none() {
            return;
        }
        eprintln!("result: {:?}\ncalls: {:?}", case.result.as_ref().err(), case.calls);
        for r in case.rows.iter().filter(|r| !matches!(r["role"].as_str(), Some("decision" | "no_object" | "controller" | "release" | "drop"))) {
            eprintln!("exp2 {r}");
        }
        for r in case.rx.iter().filter(|r| r["role"] != "rx" && r["role"] != "drop") {
            eprintln!("rx {r}");
        }
    }

    /// The target exact pair of anchor event `i` on the switch targets
    /// (PC Haptic-Critical tier 4, haptic essential tier 0, seq = slot).
    fn p1_target_pair(i: u64) -> Vec<Step> {
        use skew_moq::exp2_recorder::{haptic_slot_identity, pc_slot_identity};
        let (pts, e) = pc_slot_identity(i);
        let (hpts, he) = haptic_slot_identity(3 * i);
        assert_eq!((pts, e), (hpts, he), "an anchor slot");
        vec![
            Step::Publish(PC_CRITICAL, vec![(4, i as u32, pts, e as u32)]),
            Step::Publish(HAPTIC_ESSENTIAL, vec![(0, 3 * i as u32, pts, e as u32)]),
            Step::Yield(50),
        ]
    }

    /// Spec (2) on the real P1 loop, in the exact shape the relay
    /// integration test `relay_refusal_after_subscribe_ok` observes: the PC
    /// target is ACCEPTED (the relay's local SUBSCRIBE_OK) and then ends with
    /// the upstream code `Closed(0x10)` (PUBLISH_DONE 0x10). Registered rule:
    /// a general terminal on a target of an unapplied switch is a run fault —
    /// `s3_switch_target_terminal_fault` (pending, code 16), no non-fatal
    /// refusal row, the run fails closed without a sentinel.
    #[tokio::test]
    async fn exp2_p1_target_refused_upstream_after_the_relays_subscribe_ok_fails_closed() {
        // Keep the 200 ms trigger, with headroom for the 2 s effect timer.
        check_pending_refusal(37_000, "p1_switch_effect_timeout").await;
    }

    #[tokio::test]
    async fn exp2_p1_refused_pending_target_at_report_end_fails_closed() {
        // Freeze at the request instant (39.850 s) across setup and both
        // subscriptions. The terminal barrier advances to 41.400 s, before
        // the 41.850 s effect deadline. A missing terminal cannot hang CI.
        let at = skew_moq::now_us();
        END_FIRST.set(Some(at));
        tokio::time::timeout(Duration::from_secs(30),
            check_pending_refusal(39_850, "p1_switch_unresolved_at_end")).await.unwrap();
        assert_eq!(END_FIRST.replace(None), Some(at + 1_550_000));
    }

    async fn check_pending_refusal(elapsed_ms: u64, expected_warning: &str) {
        let case = p1_loop_case_calls(
            "p1-relay-refusal-0x10",
            now_us() - elapsed_ms * 1_000,
            if END_FIRST.get().is_some() { elapsed_ms } else { elapsed_ms + 200 },
            vec![
                Call { track: PC_CRITICAL, before: vec![Step::Sleep(100)],
                       answer: Answer::Accept(vec![Step::CloseError(PC_CRITICAL, REQUEST_ERROR_DOES_NOT_EXIST)]) },
                Call { track: HAPTIC_ESSENTIAL, before: vec![Step::Sleep(300)], answer: Answer::Accept(Vec::new()) },
            ],
            Vec::new(),
            SessionEnding::Never,
            false,
            false,
        )
        .await;
        dump_p1_case(&case);
        assert!(case.result.is_err(), "a 0x10 terminal after SUBSCRIBE_OK is fatal");
        let fault = case.rx_events("s3_switch_target_terminal_fault");
        assert_eq!(fault.len(), 1, "{fault:?}");
        assert_eq!(fault[0]["wire_track"], PC_CRITICAL);
        assert_eq!(fault[0]["error_code"], REQUEST_ERROR_DOES_NOT_EXIST);
        assert_eq!(fault[0]["pending"], true);
        assert!(case.rx_events("s3_switch_refused_after_subscribe_ok").is_empty(), "not the non-fatal path");
        assert!(!case.has_sentinel(), "fail closed: no sentinel");
        // Both paths record the terminal before their respective deadline.
        let warning = case.rows.iter()
            .find(|r| r["role"] == "integrity_warning" && r["kind"] == expected_warning)
            .expect(expected_warning);
        assert!(fault[0]["t_ended"].as_u64().unwrap() < warning["t_us"].as_u64().unwrap());
        let shutdown = case.rx_events("shutdown");
        assert_eq!(shutdown[0]["ending"], "error");
        assert_eq!(shutdown[0]["drains_unjoined"], 0);
    }

    /// Spec (2), the registered NON-fatal twin: the same relay shape with the
    /// sender's run-ended code. `s3_switch_refused_after_subscribe_ok`
    /// (code 0x5343), the switch is abandoned, the run ends with its
    /// sentinel. (Complements the clock regression guard below, which pins
    /// the gate clock, not these rows.)
    #[tokio::test]
    async fn exp2_p1_target_refused_after_subscribe_ok_with_the_run_ended_code_is_non_fatal() {
        let case = p1_loop_case_calls(
            "p1-relay-refusal-run-ended",
            now_us() - 39_000_000,
            39_200,
            vec![
                Call { track: PC_CRITICAL, before: vec![Step::Sleep(100)],
                       answer: Answer::Accept(vec![Step::CloseError(PC_CRITICAL, S3_RUN_ENDED_REQUEST_ERROR_CODE)]) },
                Call { track: HAPTIC_ESSENTIAL, before: vec![Step::Sleep(300)], answer: Answer::Accept(Vec::new()) },
            ],
            Vec::new(),
            SessionEnding::Never,
            false,
            false,
        )
        .await;
        dump_p1_case(&case);
        assert!(case.result.is_ok(), "{}", case.error());
        let refused = case.rx_events("s3_switch_refused_after_subscribe_ok");
        assert_eq!(refused.len(), 1, "{refused:?}");
        assert_eq!(refused[0]["wire_track"], PC_CRITICAL);
        assert_eq!(refused[0]["error_code"], S3_RUN_ENDED_REQUEST_ERROR_CODE);
        assert!(case.rx_events("s3_switch_target_terminal_fault").is_empty());
        assert!(case.rows_of("tier_switch").iter().all(|r| r["phase"] != "applied"));
        assert!(case.has_sentinel(), "the run ends with its sentinel");
    }

    /// Spec (10) partial success on the real P1 loop: the PC target is
    /// accepted, the haptic target is refused with 0x10 on every attempt (the
    /// first try plus `--s3-switch-retry-limit 2` retries). The switch fails
    /// as a whole: the run fails closed, the failure names the refused role,
    /// and the accepted PC target is released at exit (no live target left).
    #[tokio::test]
    async fn exp2_p1_one_target_accepted_and_the_other_refused_fails_the_switch_closed() {
        let refuse = || Call {
            track: HAPTIC_ESSENTIAL,
            before: Vec::new(),
            answer: Answer::Refuse(ServeError::Closed(REQUEST_ERROR_DOES_NOT_EXIST)),
        };
        let case = p1_loop_case_calls(
            "p1-partial",
            now_us() - 39_000_000,
            39_200,
            vec![
                Call { track: PC_CRITICAL, before: Vec::new(), answer: Answer::Accept(Vec::new()) },
                refuse(),
                refuse(),
                refuse(),
            ],
            Vec::new(),
            SessionEnding::Never,
            false,
            false,
        )
        .await;
        dump_p1_case(&case);
        let error = case.error();
        assert!(error.contains("haptic-essential") && error.contains("failed after 2 retries"), "{error}");
        assert_eq!(case.calls, vec![PC_NORMAL, HAPTIC_FULL, PC_CRITICAL, HAPTIC_ESSENTIAL,
                                    HAPTIC_ESSENTIAL, HAPTIC_ESSENTIAL]);
        assert!(case.rows.iter().any(|r| r["role"] == "integrity_warning" && r["kind"] == "p1_switch_failed"));
        assert!(case.rows_of("tier_switch").iter().all(|r| r["phase"] != "applied"));
        assert!(!case.has_sentinel(), "fail closed");
        // The accepted PC target was released with the failed switch: every
        // drain (initial and target) is joined at shutdown.
        let shutdown = case.rx_events("shutdown");
        assert_eq!(shutdown[0]["ending"], "error");
        assert_eq!(shutdown[0]["drains_unjoined"], 0);
    }

    /// Spec (10) relay/session termination AFTER a switch applied, while the
    /// old routes are still RETIRING: the session dies ~200 ms after the
    /// apply, before the T_pc (345 ms) retirement deadline, so the active
    /// (new) routes and both retiring (old) routes exist at that moment. The
    /// run fails closed (first cause kept), the shutdown is bounded, the
    /// retiring routes are discarded by the exit path (no deadline
    /// `s3_retired_unsubscribe` row) and every drain is joined.
    #[tokio::test]
    async fn exp2_p1_session_death_after_an_applied_switch_fails_closed_and_is_bounded() {
        let started = now_us();
        let case = p1_loop_case_calls(
            "p1-dies-after-apply",
            started - 39_000_000,
            39_200,
            vec![
                Call { track: PC_CRITICAL, before: Vec::new(), answer: Answer::Accept(Vec::new()) },
                Call { track: HAPTIC_ESSENTIAL, before: Vec::new(), answer: Answer::Accept(p1_target_pair(1185)) },
            ],
            Vec::new(),
            SessionEnding::ErrorAfterMs(400),
            false,
            false,
        )
        .await;
        dump_p1_case(&case);
        let error = case.error();
        assert!(error.contains("P1 session ended early") && error.contains("scripted session failure"), "{error}");
        assert!(now_us() - started < 4_000_000, "bounded: {}", now_us() - started);
        let applied: Vec<_> = case.rows_of("tier_switch").into_iter().filter(|r| r["phase"] == "applied").collect();
        assert_eq!(applied.len(), 1, "the switch applied before the session died");
        assert_eq!(applied[0]["pc_route_generation"], 1);
        assert_eq!(applied[0]["haptic_route_generation"], 1);
        assert!(!case.has_sentinel(), "fail closed");
        // Both old routes were cancelled (retiring) by the apply, and every
        // drain — active targets and retired routes — is joined at shutdown.
        let cancelled: Vec<_> = case.rx.iter()
            .filter(|r| r["role"] == "s3_switch" && r["event"] == "cancel")
            .map(|r| (r["wire_track"].as_str().unwrap().to_string(), r["route_generation"].clone()))
            .collect();
        assert_eq!(cancelled, vec![("pc".to_string(), serde_json::json!(0)),
                                   ("haptic".to_string(), serde_json::json!(0))]);
        // The precondition: the session died between the apply and the
        // retirement deadline, so the old routes were still retiring.
        let t_apply = case.rx.iter()
            .find(|r| r["role"] == "s3_switch" && r["event"] == "apply")
            .and_then(|r| r["t_apply"].as_u64()).unwrap();
        let t_death = case.rows.iter()
            .find(|r| r["role"] == "integrity_warning" && r["kind"] == "p1_run_error")
            .and_then(|r| r["t_us"].as_u64()).expect("the session error is recorded");
        assert!(t_death > t_apply && t_death < t_apply + 345_000, "death {} us after apply", t_death - t_apply);
        assert!(case.rx_events("s3_retired_unsubscribe").is_empty(), "no retirement completed before the death");
        let shutdown = case.rx_events("shutdown");
        assert_eq!(shutdown[0]["ending"], "error");
        assert_eq!(shutdown[0]["drains_unjoined"], 0);
    }

    /// Spec (9) on the real P1 loop: the PC target is refused once with the
    /// retryable 0x10 and accepted on the retry. The retry keeps the switch's
    /// route generation (one generation per switch, not per attempt), the
    /// switch applies on generation 1 for both roles, and the target objects
    /// are recorded with generation 1. (Sender side: a refused SUBSCRIBE
    /// never allocates a generation; relay side: a retry is a fresh upstream
    /// SUBSCRIBE — see the moq-relay-ietf integration test.)
    #[tokio::test]
    async fn exp2_p1_a_retried_target_subscribe_keeps_the_route_generation() {
        let case = p1_loop_case_calls(
            "p1-retry",
            now_us() - 39_000_000,
            39_200,
            vec![
                Call { track: PC_CRITICAL, before: Vec::new(),
                       answer: Answer::Refuse(ServeError::Closed(REQUEST_ERROR_DOES_NOT_EXIST)) },
                Call { track: HAPTIC_ESSENTIAL, before: Vec::new(), answer: Answer::Accept(Vec::new()) },
                Call { track: PC_CRITICAL, before: Vec::new(), answer: Answer::Accept(p1_target_pair(1185)) },
            ],
            Vec::new(),
            SessionEnding::Never,
            false,
            false,
        )
        .await;
        dump_p1_case(&case);
        assert!(case.result.is_ok(), "{}", case.error());
        assert_eq!(case.calls, vec![PC_NORMAL, HAPTIC_FULL, PC_CRITICAL, HAPTIC_ESSENTIAL, PC_CRITICAL]);
        let subscribes = case.rx_events("s3_subscribe");
        let pc = subscribes.iter().find(|r| r["track"] == "pc").expect("pc s3_subscribe row");
        assert_eq!((pc["route_generation"].clone(), pc["retries"].clone()),
                   (serde_json::json!(1), serde_json::json!(1)));
        let hap = subscribes.iter().find(|r| r["track"] == "haptic").expect("haptic s3_subscribe row");
        assert_eq!((hap["route_generation"].clone(), hap["retries"].clone()),
                   (serde_json::json!(1), serde_json::json!(0)));
        let applied: Vec<_> = case.rows_of("tier_switch").into_iter().filter(|r| r["phase"] == "applied").collect();
        assert_eq!(applied.len(), 1);
        assert_eq!(applied[0]["pc_route_generation"], 1);
        assert_eq!(applied[0]["haptic_route_generation"], 1);
        // The only objects of this run are the target pair (event 1186).
        let rx = case.rows_of("rx");
        assert_eq!(rx.len(), 2, "{rx:?}");
        assert!(rx.iter().all(|r| r["route_generation"] == 1 && r["event_id"] == 1186), "{rx:?}");
        assert!(rx.iter().any(|r| r["track"] == "pc" && r["tier"] == 4));
        assert!(case.has_sentinel(), "{}", case.error());
    }

    /// Codex 165a (regression guard): the session dies while a split opening
    /// is in flight — the original error is kept, the opening is settled and
    /// its targets released, and the shutdown is bounded.
    #[tokio::test]
    async fn exp2_p1_session_death_during_an_opening_is_bounded() {
        let started = now_us();
        let (result, rows, l2) = p1_loop_case_script(
            "p1-session-dies",
            started + 300_000,
            100,
            100,
            2_500,
            Vec::new(),
            SessionEnding::ErrorAfterMs(650),
            true,
            true,
        )
        .await;
        let error = format!("{:#}", result.expect_err("the session failed"));
        let elapsed = now_us() - started;
        assert!(error.contains("P1 session ended early") && error.contains("scripted session failure"), "{error}");
        assert!(elapsed < 3_000_000, "the opening shutdown is bounded: {elapsed}");
        assert!(!rows.iter().any(|r| r["role"] == "instrumentation_end"));
        let (_, legacy) = l2.expect("L2 rows");
        assert!(legacy.iter().any(|r| r["event"] == "p1_switch_open_at_exit" && r["action"] == "targets_released"));
    }

    /// The step-3 gate error text: only an effect timeout says "timed out".
    #[test]
    fn subscribe_ok_gate_errors_name_the_refusal() {
        use skew_moq::s3_switch::SwitchError;
        assert_eq!(
            format!("{}", subscribe_ok_gate_error(SwitchError::SwitchTimedOut)),
            "S3 switch timed out while subscribing: SwitchTimedOut"
        );
        for error in [SwitchError::NonMonotonicTime, SwitchError::GateFailed] {
            assert_eq!(
                format!("{}", subscribe_ok_gate_error(error)),
                format!("S3 switch SUBSCRIBE_OK refused by the gate: {error:?}")
            );
        }
    }

    /// Experiment 2 + L2 (P1, fake sink, the real P1 loop): every exp2
    /// release row has exactly one L2 submit with the same identity, the
    /// admitted copy's wire track and route generation, and the same
    /// `t_release_us`; nothing else is submitted. The run's first cause (the
    /// registered effect timeout) is the L2 receiver fault, the link is
    /// detached before the L2 sentinel (integrity_ok: no live producer, no
    /// unresolved submit) and its counters are in the rx log.
    #[tokio::test]
    async fn exp2_p1_l2_submits_exactly_the_release_rows() {
        let (result, rows, l2) =
            p1_loop_case_with("p1-l2", now_us() + 300_000, 100, 1_500, true, true).await;
        let error = format!("{:#}", result.expect_err("an unapplied switch must fail the run"));
        assert!(error.contains("effect timeout"), "{error}");
        let (l2, legacy) = l2.expect("L2 rows");
        assert_eq!(l2[0]["role"], "meta");
        assert_eq!(l2[0]["method"], "p1");
        let key = |r: &serde_json::Value| {
            (
                r["track"].as_str().unwrap().to_string(),
                r["seq"].as_u64().unwrap(),
                r["pts_us"].as_u64().unwrap(),
                r["event_id"].as_u64().unwrap(),
                r["route_generation"].as_u64().unwrap(),
                r["t_release_us"].as_u64().unwrap(),
            )
        };
        let mut releases: Vec<_> = rows.iter().filter(|r| r["role"] == "release").map(key).collect();
        let mut submits: Vec<_> = l2.iter().filter(|r| r["role"] == "submit").map(key).collect();
        releases.sort();
        submits.sort();
        assert!(!releases.is_empty(), "the loop released objects");
        assert_eq!(submits, releases, "one L2 submit per exp2 release row");
        for r in l2.iter().filter(|r| r["role"] == "submit") {
            assert_eq!(r["wire_track"], r["track"], "current-route copies (pc / haptic)");
        }
        let sentinel = l2.last().unwrap();
        assert_eq!(sentinel["role"], "instrumentation_end");
        assert_eq!(sentinel["integrity_ok"], true, "{sentinel}");
        assert!(
            sentinel["receiver_fault_cause"].as_str().unwrap().contains("effect timeout"),
            "{sentinel}"
        );
        let link = legacy
            .iter()
            .find(|r| r["event"] == "exp2_l2_link")
            .expect("exp2_l2_link rx row");
        assert_eq!(link["attached"], true);
        assert_eq!(link["submit_attempted"].as_u64().unwrap() as usize, releases.len());
        assert_eq!(link["submit_accepted"], link["submit_attempted"]);
        assert_eq!(link["discarded_before_submit"], 0);
        assert_eq!(link["missing_payload"], 0);
    }

    /// Codex 155 P1-1 (P1): the ledger seals at H; the link is detached
    /// right there and the L2 close starts with the ABSOLUTE deadline
    /// T_cut = H + G_report,L2 = t0 + 41.4 s, which the L2 sentinel carries
    /// to the microsecond; the run itself still fails closed (unresolved
    /// switch at H + G_report), and its fault reaches the sentinel.
    #[tokio::test]
    async fn exp2_p1_l2_closes_at_the_absolute_t_cut() {
        let t0 = now_us() - 39_550_000;
        let t_cut = t0 + 40_000_000 + 400_000 + 1_000_000;
        let (result, rows, l2) = p1_loop_case_with("p1-tcut", t0, 39_990, 2_500, false, true).await;
        let error = format!("{:#}", result.expect_err("an unresolved switch fails the run"));
        assert!(error.contains("unresolved at H + G_report"), "{error}");
        assert!(rows.iter().any(|r| r["role"] == "no_object"), "the ledger sealed");
        let (l2, legacy) = l2.expect("L2 rows");
        let sentinel = l2.last().unwrap();
        assert_eq!(sentinel["role"], "instrumentation_end");
        assert_eq!(sentinel["close_deadline_us"].as_u64(), Some(t_cut), "µs-exact T_cut");
        let start = sentinel["finish_start_us"].as_u64().unwrap();
        assert!(start >= t0 + 40_400_000 && start < t_cut, "close started after the seal, before T_cut");
        assert!(sentinel["receiver_fault_cause"].as_str().unwrap().contains("unresolved"), "{sentinel}");
        let close = legacy.iter().find(|r| r["event"] == "exp2_l2_close").expect("exp2_l2_close row");
        assert_eq!(close["t_cut_us"].as_u64(), Some(t_cut));
        assert_eq!(close["started_after_t_cut"], false);
        assert_eq!(close["error"], serde_json::Value::Null);
        let link = legacy.iter().find(|r| r["event"] == "exp2_l2_link").expect("exp2_l2_link row");
        assert_eq!(link["detached"], "after_seal");
        assert_eq!(link["t_cut_us"].as_u64(), Some(t_cut));
        for r in l2.iter().filter(|r| matches!(r["role"].as_str(), Some("submit" | "output"))) {
            assert!(r["t_submit_us"].as_u64().unwrap() < t_cut);
        }
        // Codex 156a P1-2: the idle fake lanes observed until T_cut.
        let finish = legacy.iter().find(|r| r["event"] == "exp2_l2_finish").expect("exp2_l2_finish row");
        assert_eq!(finish["close_deadline_us"].as_u64(), Some(t_cut));
        for lane in ["pc", "haptic"] {
            assert!(finish["lane_end_us"][lane].as_u64().unwrap() >= t_cut, "{lane}: {finish}");
        }
        assert_eq!(finish["lanes_ended_at_or_after_deadline"], true);
    }

    /// Codex 85: a switch requested late in the window whose SUBSCRIBEs are
    /// still in flight (2 s effect timeout, not yet expired) is still
    /// unresolved at H + G_report = t0 + 41.4 s: the run must end without a
    /// sentinel (invalid), never close the ledger over an open switch.
    #[tokio::test]
    async fn exp2_p1_switch_unresolved_at_end_fails_closed() {
        // t0 lies 39.55 s in the past and no object ever arrives, so the
        // FSM's catch-up (saturated pair misses) requests Haptic-Critical at
        // the loop's first tick, ~t0 + 39.7 s, still inside the window. Its
        // effect timeout would expire ~t0 + 41.7 s, but H + G_report =
        // t0 + 41.4 s comes first with both SUBSCRIBEs still held (2.5 s).
        let t0 = now_us() - 39_550_000;
        let (result, rows) = p1_loop_case("p1-late-switch", t0, 39_990, 2_500, false).await;
        if std::env::var_os("SKEW_TEST_DUMP").is_some() {
            for r in rows.iter().filter(|r| !matches!(r["role"].as_str(), Some("decision" | "no_object" | "controller"))) {
                eprintln!("{r}");
            }
        }
        let error = format!("{:#}", result.expect_err("an unresolved switch fails the run"));
        assert!(error.contains("unresolved at H + G_report"), "{error}");
        assert!(rows.iter().any(|r| r["role"] == "tier_switch" && r["phase"] == "requested"));
        assert!(rows.iter().any(|r| r["role"] == "integrity_warning"
            && r["kind"] == "p1_switch_unresolved_at_end"));
        assert!(!rows.iter().any(|r| r["role"] == "instrumentation_end"), "no sentinel");
        // the ledger itself was sealed (the seal is at H, before the check)
        assert!(rows.iter().any(|r| r["role"] == "no_object"));
    }

    /// The sender's "my current routes finished producing" refusal, built by
    /// the sender's OWN constructor so a drift there fails these cases instead
    /// of silently making the receiver's non-fatal path unreachable.
    fn run_ended() -> ServeError {
        skew_moq::s3_sender::run_ended_refusal(
            "S3 subscription 'pc-d6' arrived after run completion",
        )
    }

    /// The sender's OTHER run-ended refusal: the SUBSCRIBE arrived while the
    /// namespace was draining after the run end. Same wire code by
    /// construction; the receiver cannot and need not tell them apart.
    fn drain_window_refusal() -> ServeError {
        skew_moq::s3_sender::run_ended_refusal("S3 namespace is draining after run end")
    }

    /// (a) A transition whose request instant is before the window end is
    /// requested on wire and applied at the target exact pair.
    #[tokio::test]
    async fn transition_before_the_window_end_is_requested_and_applied() {
        let mut script = initial_calls(Vec::new());
        script.push(Call {
            track: PC_CRITICAL,
            before: Vec::new(),
            answer: Answer::Accept(Vec::new()),
        });
        script.push(Call {
            track: HAPTIC_ESSENTIAL,
            before: Vec::new(),
            answer: Answer::Accept(vec![
                // Target exact pair: the switch takes effect here.
                Step::Publish(PC_CRITICAL, vec![(4, 2, 33_333, 2)]),
                Step::Publish(HAPTIC_ESSENTIAL, vec![(0, 2, 33_333, 2)]),
                Step::Yield(50),
            ]),
        });
        let outcome = run_case_delayed(
            "s3-loop-a",
            Some("30"),
            "20",
            script,
            // AFTER the apply: a FIN observed before the switch takes effect
            // names a route that is not current yet and is ignored, which is
            // pre-existing behaviour and not what this case is about.
            vec![(
                300,
                vec![
                    Step::Fin(PC_CRITICAL),
                    Step::Fin(HAPTIC_ESSENTIAL),
                    Step::Fin(PC_NORMAL),
                    Step::Fin(HAPTIC_FULL),
                ],
            )],
        )
        .await;
        assert!(outcome.result.is_ok(), "{:?}", outcome.result);
        assert_eq!(
            outcome.calls,
            vec![PC_NORMAL, HAPTIC_FULL, PC_CRITICAL, HAPTIC_ESSENTIAL]
        );
        assert_eq!(outcome.find("s3_switch", "request").len(), 1);
        assert_eq!(outcome.find("s3_switch", "apply").len(), 1);
        assert!(outcome.find("s3_switch", "suppressed_after_end").is_empty());
        assert!(outcome.find("s3_switch", "refused_after_run_end").is_empty());
        let shutdown = outcome.shutdown();
        assert_eq!(shutdown["ending"], "normal");
        assert_eq!(shutdown["detail"], "rule=s3_current_routes_fin");
        assert_eq!(shutdown["s3_switch_suppressed_after_end"], 0);
        assert_eq!(shutdown["s3_switch_refused_after_run_end"], 0);
        outcome.assert_every_rx_object_is_terminated();
    }

    /// 1-D M1 (e)/(c)/(d): with `--l2-sink fake`, S3 submits exactly the
    /// RELEASED route copy of each object — never a dropped copy of the same
    /// event on the other route — and every L2 row carries the release row's
    /// identity including `wire_track`/`route_generation`.
    #[tokio::test]
    async fn s3_l2_submits_only_the_released_route_copy_with_its_identity() {
        let l2_path = test_log_path("s3-l2-route");
        let extra: Vec<String> = [
            "--l2-sink", "fake", "--l2-log", &l2_path.display().to_string(),
            "--l2-fake-pc-offset-us", "2000", "--l2-fake-haptic-offset-us", "500",
            "--l2-report-window-ms", "200",
        ]
        .iter()
        .map(|s| s.to_string())
        .collect();
        let mut script = initial_calls(Vec::new());
        script.push(Call {
            track: PC_CRITICAL,
            before: Vec::new(),
            answer: Answer::Accept(Vec::new()),
        });
        script.push(Call {
            track: HAPTIC_ESSENTIAL,
            before: Vec::new(),
            answer: Answer::Accept(vec![
                Step::Publish(PC_CRITICAL, vec![(4, 2, 33_333, 2)]),
                Step::Publish(HAPTIC_ESSENTIAL, vec![(0, 2, 33_333, 2)]),
                Step::Yield(50),
            ]),
        });
        let outcome = run_case_inner_with(
            "s3-l2-a",
            Some("30"),
            "20",
            script,
            vec![
                (
                    // AFTER the apply: the same event on BOTH PC routes. The
                    // cancelled Normal-route copy is beyond the barrier
                    // (stale drop); the Critical-route copy is released.
                    150,
                    vec![
                        Step::Publish(PC_NORMAL, vec![(2, 4, 99_999, 4)]),
                        Step::Publish(PC_CRITICAL, vec![(4, 4, 99_999, 4)]),
                        Step::Publish(HAPTIC_ESSENTIAL, vec![(0, 4, 99_999, 4)]),
                        Step::Yield(50),
                    ],
                ),
                (
                    250,
                    vec![
                        Step::Fin(PC_CRITICAL),
                        Step::Fin(HAPTIC_ESSENTIAL),
                        Step::Fin(PC_NORMAL),
                        Step::Fin(HAPTIC_FULL),
                    ],
                ),
            ],
            SessionEnding::Never,
            &extra,
        )
        .await;
        assert!(outcome.result.is_ok(), "{:?}", outcome.result);
        outcome.assert_every_rx_object_is_terminated();
        let l2_text = std::fs::read_to_string(&l2_path).expect("L2 log written");
        std::fs::remove_file(&l2_path).ok();
        if std::env::var_os("SKEW_TEST_DUMP").is_some() {
            eprintln!("---- L2 ----\n{l2_text}");
        }
        let l2: Vec<serde_json::Value> =
            l2_text.lines().map(|l| serde_json::from_str(l).unwrap()).collect();
        assert_eq!(l2[0]["role"], "meta");
        assert_eq!(l2[0]["l2_schema"], skew_moq::l2_output::L2_SCHEMA);
        assert_eq!(l2[0]["method"], "s3");
        assert_eq!(l2[0]["run_id"], "loop-test");
        let last = l2.last().unwrap();
        assert_eq!(last["role"], "instrumentation_end");
        assert_eq!(last["integrity_ok"], true, "{last}");
        assert_eq!(l2.iter().filter(|r| r["role"] == "instrumentation_end").count(), 1);

        let key = |r: &serde_json::Value| {
            format!(
                "{}/{}/{}/{}/{}/{}/{}",
                r["track"], r["wire_track"], r["route_generation"], r["tier"], r["seq"],
                r["pts_us"], r["event_id"]
            )
        };
        let releases: Vec<&serde_json::Value> =
            outcome.rows.iter().filter(|r| r["role"] == "release").collect();
        let drops: Vec<&serde_json::Value> =
            outcome.rows.iter().filter(|r| r["role"] == "drop").collect();
        let submits: Vec<&serde_json::Value> = l2.iter().filter(|r| r["role"] == "submit").collect();
        let outputs: Vec<&serde_json::Value> = l2.iter().filter(|r| r["role"] == "output").collect();
        assert!(!releases.is_empty() && !drops.is_empty(), "case must release and drop");
        assert_eq!(submits.len(), releases.len(), "one submit per release");
        assert_eq!(outputs.len(), releases.len(), "one terminal per submit");
        for release in &releases {
            let k = key(release);
            let s: Vec<_> = submits.iter().filter(|r| key(r) == k).collect();
            let o: Vec<_> = outputs.iter().filter(|r| key(r) == k).collect();
            assert_eq!((s.len(), o.len()), (1, 1), "release {k}");
            assert_eq!(s[0]["t_release_us"], release["t_release"], "{k}");
            assert_eq!(s[0]["run_id"], "loop-test");
            assert!(s[0]["t_submit_us"].as_u64() >= s[0]["t_release_us"].as_u64());
            assert!(o[0]["t_callback_us"].as_u64() >= o[0]["t_output_us"].as_u64());
            assert!(o[0]["t_log_arrival_us"].as_u64() >= o[0]["t_callback_us"].as_u64());
        }
        for drop in &drops {
            let k = key(drop);
            assert!(
                l2.iter().all(|r| key(r) != k),
                "a dropped route copy must have no L2 row: {k}"
            );
        }
        // The duplicated PC event 99_999: released on pc-d6, dropped on pc.
        let pc_dup: Vec<_> =
            submits.iter().filter(|r| r["track"] == "pc" && r["pts_us"] == 99_999).collect();
        assert_eq!(pc_dup.len(), 1, "exactly one route copy of the event is submitted");
        assert_eq!(pc_dup[0]["wire_track"], PC_CRITICAL);
        assert_eq!(pc_dup[0]["route_generation"], 1);
        assert!(releases.iter().any(|r| r["wire_track"] == PC_CRITICAL && r["pts_us"] == 99_999));
        assert!(drops.iter().any(|r| r["wire_track"] == PC_NORMAL && r["pts_us"] == 99_999));
    }

    /// 1-D M1 / Codex 104 F5: a current route fails mid-run with
    /// `ServeError::Size` ("wrong size", the in-flight-object cut seen in the
    /// 1-C runs). With `--l2-sink fake` the error exit must still run both
    /// exit drains and the shutdown flush, submit every release (each with
    /// exactly one terminal), write one `receiver_fault` row at the moment the
    /// error was recorded, and end the L2 log with the sentinel.
    #[tokio::test]
    async fn s3_l2_error_exit_drains_flushes_and_ends_with_the_sentinel() {
        let l2_path = test_log_path("s3-l2-error");
        let extra: Vec<String> = [
            "--l2-sink", "fake", "--l2-log", &l2_path.display().to_string(),
            "--l2-fake-pc-offset-us", "1500", "--l2-fake-haptic-offset-us", "400",
            "--l2-report-window-ms", "300",
        ]
        .iter()
        .map(|s| s.to_string())
        .collect();
        // After the epoch: objects that are still buffered (due = epoch +
        // pts + 100 ms) when the PC route fails, so the shutdown flush must
        // release them.
        let script = initial_calls(Vec::new());
        let outcome = run_case_inner_with(
            "s3-l2-error",
            Some("30"),
            // No forced deadline misses: no switch in this case.
            "600000",
            script,
            // After both subscriptions are open and the epoch is armed (pc 0 /
            // haptic 0 are then buffered until epoch + 100 ms).
            vec![(
                30,
                vec![
                    Step::Publish(PC_NORMAL, vec![(2, 2, 33_333, 2)]),
                    Step::Publish(HAPTIC_FULL, vec![(0, 2, 33_333, 2), (0, 3, 44_444, 3)]),
                    Step::Yield(50),
                    Step::Truncated(PC_NORMAL, (2, 3, 66_666, 3)),
                    Step::Yield(50),
                ],
            )],
            SessionEnding::Never,
            &extra,
        )
        .await;
        let error = format!("{:#}", outcome.result.as_ref().expect_err("the route failure must fail the run"));
        assert!(error.contains("wrong size"), "{error}");
        outcome.assert_every_rx_object_is_terminated();
        let shutdown = outcome.shutdown();
        assert_eq!(shutdown["s3_event_queue_closed"], true, "pass 2 closed the window: {shutdown}");
        assert_eq!(shutdown["s3_drains_unjoined"], 0);
        assert!(shutdown["detail"].as_str().unwrap().contains("wrong size"));

        let l2_text = std::fs::read_to_string(&l2_path).expect("L2 log written");
        std::fs::remove_file(&l2_path).ok();
        if std::env::var_os("SKEW_TEST_DUMP").is_some() {
            eprintln!("---- L2 ----\n{l2_text}");
        }
        let l2: Vec<serde_json::Value> =
            l2_text.lines().map(|l| serde_json::from_str(l).unwrap()).collect();
        let last = l2.last().unwrap();
        assert_eq!(last["role"], "instrumentation_end", "sentinel is last");
        assert_eq!(l2.iter().filter(|r| r["role"] == "instrumentation_end").count(), 1);
        assert_eq!(last["integrity_ok"], true, "{last}");
        let faults: Vec<&serde_json::Value> =
            l2.iter().filter(|r| r["role"] == "receiver_fault").collect();
        assert_eq!(faults.len(), 1);
        let fault_us = faults[0]["t_us"].as_u64().expect("integer µs");
        assert!(faults[0]["cause"].as_str().unwrap().contains("wrong size"));
        assert_eq!(last["receiver_fault_us"].as_u64(), Some(fault_us));

        let key = |r: &serde_json::Value| {
            format!(
                "{}/{}/{}/{}/{}/{}/{}",
                r["track"], r["wire_track"], r["route_generation"], r["tier"], r["seq"],
                r["pts_us"], r["event_id"]
            )
        };
        let releases: Vec<&serde_json::Value> =
            outcome.rows.iter().filter(|r| r["role"] == "release").collect();
        // pc 0/2 and haptic 0/2/3 were buffered at the failure; the truncated
        // object never became an rx row.
        assert_eq!(releases.len(), 5, "{releases:?}");
        assert!(
            releases.iter().all(|r| r["t_release"].as_u64().unwrap() > fault_us),
            "these releases come from the shutdown flush, after the recorded fault"
        );
        let submits: Vec<_> = l2.iter().filter(|r| r["role"] == "submit").collect();
        let terminals: Vec<_> =
            l2.iter().filter(|r| r["role"] == "output" || r["role"] == "explicit_discard").collect();
        assert_eq!(submits.len(), releases.len());
        assert_eq!(terminals.len(), releases.len());
        for release in &releases {
            let k = key(release);
            assert_eq!(submits.iter().filter(|r| key(r) == k).count(), 1, "{k}");
            assert_eq!(terminals.iter().filter(|r| key(r) == k).count(), 1, "{k}");
        }
        assert!(outcome
            .rows
            .iter()
            .all(|r| !(r["role"] == "rx" && r["track"] == "pc" && r["seq"] == 3)));
    }

    /// Codex 105 G4: objects released ONLY in exit-drain pass 1 and ONLY in
    /// exit-drain pass 2. The production `drain_s3_events_at_exit` is called
    /// twice exactly as the S3 exit path does (pass 1 with the producers
    /// still connected, pass 2 after the queue closed); each release must be
    /// submitted to L2 with exactly one terminal, and the sentinel is last.
    #[tokio::test]
    async fn exit_drain_pass_one_and_pass_two_releases_are_submitted() {
        use skew_moq::l2_output::{FakeSinkConfig, L2Config, L2Output, L2SinkKind};
        let rx_path = test_log_path("g4-rx");
        let l2_path = test_log_path("g4-l2");
        let args = s3_args_with(&rx_path, "g4", Some("30"), "600000", &[]);
        let mut playout = playout_config(&args).unwrap().unwrap();
        // The fixture needs releases at push time; a wide late tolerance
        // keeps them releases under test-machine scheduling noise.
        playout.late_tolerance_us = 5_000_000;
        let runtime = s3_runtime_config(&args).unwrap().unwrap();
        let logger = Arc::new(Mutex::new(
            JsonlLogger::new(
                &rx_path, "g4", "moq", "rx", None, 0.0, 0.0, 0.0, 1, 30, 90, 1, None, None,
                Some("both"), Some(TERM_PROTOCOL_V), None, None, None,
            )
            .unwrap(),
        ));
        let gate = S3SwitchGate::new(runtime.switch).unwrap();
        let routes = gate.active_routes();
        let mut ingress = S3ReceiverIngress::new(gate, playout.max_objects_per_track).unwrap();
        let mut scheduler = PlayoutScheduler::new(playout).unwrap();
        let mut tracker = S3DeadlineTracker::new(runtime.deadline_max_anchors).unwrap();
        let mut object_routes: HashMap<S3ObjectKey, (TrackRole, Route)> = HashMap::new();
        let mut live: HashMap<(TrackRole, u64), S3LiveSubscription<&'static str>> = HashMap::new();
        let mut retiring: S3RetirementQueue<S3LiveSubscription<&'static str>> =
            S3RetirementQueue::new(67_000).unwrap();
        let mut retired_drains = Vec::new();
        let mut current_finished = [false, false];
        let mut normal_end = false;
        let (recv_pc, recv_haptic) = (AtomicU64::new(0), AtomicU64::new(0));
        let mut stats = PlayoutStats::default();
        let mut refused = 0u64;
        let mut faults = S3SwitchTargetFaults::default();
        let mut outcome_error: Option<anyhow::Error> = None;
        let mut window_end_us = None;
        let output = L2Output::start(
            &l2_path,
            L2Config {
                run_id: "g4".into(),
                method: "s3".into(),
                sinks: skew_moq::l2_output::L2Sinks::both(L2SinkKind::Fake),
                fake: Some(FakeSinkConfig::offsets(800, 300)),
                alsa: None,
                wayland: None,
                queue_capacity: 64,
                row_capacity: 1024,
                report_window_us: 300_000,
                max_tracked_objects: 1024,
            },
        )
        .unwrap();
        let submitter = output.submitter();
        let object = |role: TrackRole, tier: u16, seq: u32, pts_us: u64, event_id: u32| {
            let (track_id, route) = match role {
                TrackRole::Pc => (TRACK_PC, routes.pc),
                TrackRole::Haptic => (TRACK_HAPTIC, routes.haptic),
            };
            let t = now_us();
            let header =
                unpack_header(&pack_header(track_id, tier, seq, pts_us, event_id, t, 4)).unwrap();
            S3WireEvent::Object(RoutedObject {
                role,
                route,
                object: PlayoutObject { header, t_recv: t, bytes: Bytes::from(vec![0u8; HDR + 4]) },
            })
        };
        let (tx, mut event_rx) = mpsc::channel::<S3WireEvent>(64);
        // Pass 1: the exact anchor pair (pts 1 s) arms the epoch; the pair
        // 100 ms older is due at the epoch itself, so it is released at push.
        for event in [
            object(TrackRole::Pc, 2, 30, 1_000_000, 31),
            object(TrackRole::Haptic, 0, 90, 1_000_000, 31),
            object(TrackRole::Pc, 2, 27, 900_000, 28),
            object(TrackRole::Haptic, 0, 81, 900_000, 28),
        ] {
            tx.send(event).await.unwrap();
        }
        let pass_one = drain_s3_events_at_exit(
            &mut event_rx, None, &mut window_end_us, &mut ingress, &mut scheduler,
            &mut tracker, &mut object_routes, &mut live, &mut retiring, &mut retired_drains,
            &mut current_finished, &mut normal_end, &recv_pc, &recv_haptic, &logger,
            &mut stats, &mut refused, &mut faults, &mut outcome_error, Some(&submitter),
            None,
        );
        assert_eq!((pass_one.drained, pass_one.disconnected), (4, false));
        let releases = |path: &std::path::Path| -> Vec<serde_json::Value> {
            std::fs::read_to_string(path)
                .unwrap()
                .lines()
                .map(|l| serde_json::from_str::<serde_json::Value>(l).unwrap())
                .filter(|r| r["role"] == "release")
                .collect()
        };
        let after_one = releases(&rx_path);
        let pts_of = |rows: &[serde_json::Value]| -> Vec<u64> {
            let mut v: Vec<u64> = rows.iter().map(|r| r["pts_us"].as_u64().unwrap()).collect();
            v.sort();
            v
        };
        assert_eq!(pts_of(&after_one), vec![900_000, 900_000], "pass 1 released exactly its pair");
        // Pass 2: events that arrive after pass 1; then the queue closes.
        for event in [
            object(TrackRole::Pc, 2, 24, 800_000, 25),
            object(TrackRole::Haptic, 0, 72, 800_000, 25),
        ] {
            tx.send(event).await.unwrap();
        }
        drop(tx);
        let pass_two = drain_s3_events_at_exit(
            &mut event_rx, None, &mut window_end_us, &mut ingress, &mut scheduler,
            &mut tracker, &mut object_routes, &mut live, &mut retiring, &mut retired_drains,
            &mut current_finished, &mut normal_end, &recv_pc, &recv_haptic, &logger,
            &mut stats, &mut refused, &mut faults, &mut outcome_error, Some(&submitter),
            None,
        );
        assert_eq!((pass_two.drained, pass_two.disconnected), (2, true));
        assert!(outcome_error.is_none(), "{outcome_error:?}");
        let all = releases(&rx_path);
        assert_eq!(pts_of(&all), vec![800_000, 800_000, 900_000, 900_000], "pass 2 released its pair");
        drop(submitter);
        let summary = tokio::task::spawn_blocking(move || output.finish()).await.unwrap().unwrap();
        assert!(summary.integrity_ok(skew_moq::l2_output::L2Sinks::both(L2SinkKind::Fake)), "{summary:?}");
        assert_eq!((summary.submitted, summary.output), (4, 4));
        let l2: Vec<serde_json::Value> = std::fs::read_to_string(&l2_path)
            .unwrap()
            .lines()
            .map(|l| serde_json::from_str(l).unwrap())
            .collect();
        let key = |r: &serde_json::Value| {
            format!(
                "{}/{}/{}/{}/{}/{}/{}",
                r["track"], r["wire_track"], r["route_generation"], r["tier"], r["seq"],
                r["pts_us"], r["event_id"]
            )
        };
        for release in &all {
            let k = key(release);
            assert_eq!(l2.iter().filter(|r| r["role"] == "submit" && key(r) == k).count(), 1, "{k}");
            assert_eq!(l2.iter().filter(|r| r["role"] == "output" && key(r) == k).count(), 1, "{k}");
            let s = l2.iter().find(|r| r["role"] == "submit" && key(r) == k).unwrap();
            assert_eq!(s["t_release_us"], release["t_release"], "{k}");
        }
        assert_eq!(l2.last().unwrap()["role"], "instrumentation_end");
        // The two anchors are still buffered (due epoch + 100 ms): never
        // released here, so never submitted.
        assert!(l2.iter().all(|r| r["pts_us"] != 1_000_000));
        for p in [&rx_path, &l2_path] {
            std::fs::remove_file(p).ok();
        }
    }

    /// Codex 106 H2 (user decision 가), driven through the REAL control loop:
    /// the loop is cut right after its 3rd dequeue (test seam keyed by run id;
    /// no seam outside `cfg(test)`). The dequeued event must reach exit drain
    /// pass 1 first and exactly once, so every rx route copy has exactly one
    /// terminal and every release has submit + terminal in L2. The pair 100 ms
    /// older than the anchors is due at the epoch, so it is released in pass 1
    /// itself (production late tolerance), the anchors in the shutdown flush.
    async fn h2_cutoff_case(name: &str, run_id: &str, cutoff: S3TestCutoff, cause: &str) {
        s3_test_seam::arm(run_id, 3, cutoff);
        let l2_path = test_log_path(&format!("{name}-l2"));
        let extra: Vec<String> = [
            "--l2-sink", "fake", "--l2-log", &l2_path.display().to_string(),
            "--l2-fake-pc-offset-us", "1500", "--l2-fake-haptic-offset-us", "400",
            "--l2-report-window-ms", "300",
        ]
        .iter()
        .map(|s| s.to_string())
        .collect();
        let script = vec![
            Call { track: PC_NORMAL, before: Vec::new(), answer: Answer::Accept(Vec::new()) },
            Call {
                track: HAPTIC_FULL,
                before: Vec::new(),
                answer: Answer::Accept(vec![
                    Step::Publish(PC_NORMAL, vec![(2, 30, 1_000_000, 31), (2, 27, 900_000, 28)]),
                    Step::Publish(HAPTIC_FULL, vec![(0, 90, 1_000_000, 31), (0, 81, 900_000, 28)]),
                ]),
            },
        ];
        let outcome = run_case_core(
            name, run_id, Some("30"), "600000", script, Vec::new(), SessionEnding::Never, &extra,
        )
        .await;
        assert!(s3_test_seam::fired(run_id), "the cutoff fired right after a dequeue");
        let error = format!("{:#}", outcome.result.as_ref().expect_err("the cutoff ends the run"));
        assert!(error.contains(cause), "{error}");
        // Exactly once: one terminal per rx route copy, no duplicate drop.
        outcome.assert_every_rx_object_is_terminated();
        assert_eq!(outcome.keys("rx").len(), 4, "all four objects were received");
        assert!(outcome.rows.iter().all(|r| r["drop_reason"] != DROP_DUPLICATE_IDENTITY));
        let shutdown = outcome.shutdown();
        assert_eq!(shutdown["s3_event_queue_closed"], true);
        assert!(shutdown["s3_events_drained_at_exit"].as_u64().unwrap() >= 2, "{shutdown}");

        let l2: Vec<serde_json::Value> = std::fs::read_to_string(&l2_path)
            .expect("L2 log written")
            .lines()
            .map(|l| serde_json::from_str(l).unwrap())
            .collect();
        std::fs::remove_file(&l2_path).ok();
        let last = l2.last().unwrap();
        assert_eq!(last["role"], "instrumentation_end");
        assert_eq!(last["integrity_ok"], true, "{last}");
        let fault = l2.iter().find(|r| r["role"] == "receiver_fault").expect("abort stamped");
        assert!(fault["cause"].as_str().unwrap().contains(cause), "{fault}");
        let fault_us = fault["t_us"].as_u64().unwrap();
        let key = |r: &serde_json::Value| {
            format!(
                "{}/{}/{}/{}/{}/{}/{}",
                r["track"], r["wire_track"], r["route_generation"], r["tier"], r["seq"],
                r["pts_us"], r["event_id"]
            )
        };
        let releases: Vec<&serde_json::Value> =
            outcome.rows.iter().filter(|r| r["role"] == "release").collect();
        assert_eq!(releases.len(), 4, "{releases:?}");
        // Codex 107: wherever the epoch was armed (loop or exit pass 1), its
        // row is on record exactly once and before the first release.
        let epoch_at: Vec<usize> = outcome
            .rows
            .iter()
            .enumerate()
            .filter(|(_, r)| r["event"] == "timeline_epoch")
            .map(|(i, _)| i)
            .collect();
        assert_eq!(epoch_at.len(), 1, "exactly one timeline_epoch row");
        let first_release_at = outcome.rows.iter().position(|r| r["role"] == "release").unwrap();
        assert!(epoch_at[0] < first_release_at);
        for release in &releases {
            let k = key(release);
            assert_eq!(l2.iter().filter(|r| r["role"] == "submit" && key(r) == k).count(), 1, "{k}");
            assert_eq!(l2.iter().filter(|r| r["role"] == "output" && key(r) == k).count(), 1, "{k}");
            assert!(release["t_release"].as_u64().unwrap() > fault_us, "released after the abort");
        }
        // Pass-1 releases (the older pair) precede the flush releases.
        let t = |pts: u64| -> Vec<u64> {
            releases
                .iter()
                .filter(|r| r["pts_us"] == pts)
                .map(|r| r["t_release"].as_u64().unwrap())
                .collect()
        };
        let (older, anchors) = (t(900_000), t(1_000_000));
        assert_eq!((older.len(), anchors.len()), (2, 2));
        assert!(older.iter().max() < anchors.iter().min(), "older pair released in pass 1");
    }

    #[tokio::test]
    async fn h2_max_duration_cutoff_hands_the_dequeued_event_to_exit_drain() {
        h2_cutoff_case("h2-max", "h2-max-duration", S3TestCutoff::MaxDuration, "max-duration").await;
    }

    #[tokio::test]
    async fn h2_retirement_error_cutoff_hands_the_dequeued_event_to_exit_drain() {
        h2_cutoff_case(
            "h2-retire",
            "h2-retirement-error",
            S3TestCutoff::RetirementError,
            "forced S3 retirement release failure",
        )
        .await;
    }

    /// Where the rx fixtures of the epoch-at-exit cases are kept for the 1-C
    /// analyzer: `tools/moq-rs/target/l2-fixtures/` (build output, not
    /// evidence).
    fn epoch_fixture_path(file: &str) -> PathBuf {
        let dir = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../target/l2-fixtures");
        std::fs::create_dir_all(&dir).expect("create the fixture directory");
        dir.join(file)
    }

    /// Codex 107 (a): the CARRIED event is the anchor that arms the common
    /// timeline during exit drain pass 1. The `timeline_epoch` row must be
    /// written exactly once, before every release that depends on it, with the
    /// main loop's row shape, and every release's `t_due` must reproduce from
    /// it. Runs with `--l2-sink none`: this is rx logging, so it holds without
    /// L2. The produced rx JSONL is kept for the 1-C analyzer.
    #[tokio::test]
    async fn an_epoch_armed_by_the_carried_anchor_at_exit_is_logged_before_its_releases() {
        let run_id = "epoch-at-exit-carried";
        s3_test_seam::arm(run_id, 3, S3TestCutoff::MaxDuration);
        let script = vec![
            Call { track: PC_NORMAL, before: Vec::new(), answer: Answer::Accept(Vec::new()) },
            Call {
                track: HAPTIC_FULL,
                before: Vec::new(),
                answer: Answer::Accept(vec![
                    // PC first and given time to be enqueued, so the queue is
                    // [pc anchor, pc older, haptic anchor, haptic older] and
                    // the 3rd dequeue -- the carried event -- is the haptic
                    // ANCHOR that completes the exact pair.
                    Step::Publish(PC_NORMAL, vec![(2, 30, 1_000_000, 31), (2, 27, 900_000, 28)]),
                    Step::Sleep(30),
                    Step::Publish(HAPTIC_FULL, vec![(0, 90, 1_000_000, 31), (0, 81, 900_000, 28)]),
                ]),
            },
        ];
        let outcome = run_case_core(
            "epoch-exit-a", run_id, Some("30"), "600000", script, Vec::new(), SessionEnding::Never,
            &[],
        )
        .await;
        assert!(s3_test_seam::fired(run_id));
        assert!(outcome.result.is_err(), "the cutoff ends the run");
        outcome.assert_every_rx_object_is_terminated();
        let rows = &outcome.rows;
        // The 3rd rx row is the carried haptic anchor; no epoch before exit.
        let rx_order: Vec<String> = rows
            .iter()
            .filter(|r| r["role"] == "rx")
            .map(|r| format!("{}/{}", r["track"], r["seq"]))
            .collect();
        assert_eq!(rx_order[2], "\"haptic\"/90", "{rx_order:?}");
        let epochs: Vec<(usize, &serde_json::Value)> = rows
            .iter()
            .enumerate()
            .filter(|(_, r)| r["role"] == "info" && r["event"] == "timeline_epoch")
            .collect();
        assert_eq!(epochs.len(), 1, "exactly one epoch row");
        let (epoch_at, epoch) = epochs[0];
        assert_eq!(epoch["scope"], "common");
        assert_eq!(epoch["anchor_pts_us"], 1_000_000);
        assert_eq!(epoch["anchor_event_id"], 31);
        assert_eq!(epoch["d_play_us"], 100_000);
        assert_eq!(epoch["rearm_index"], 0);
        let t_epoch = epoch["t_epoch"].as_u64().unwrap();
        let releases: Vec<(usize, &serde_json::Value)> =
            rows.iter().enumerate().filter(|(_, r)| r["role"] == "release").collect();
        assert_eq!(releases.len(), 4);
        for (at, release) in &releases {
            assert!(*at > epoch_at, "the epoch row precedes every release");
            let pts = release["pts_us"].as_u64().unwrap();
            assert_eq!(release["t_due"].as_u64().unwrap(), t_epoch + pts + 100_000 - 1_000_000);
            assert!(release["t_release"].as_u64().unwrap() >= t_epoch);
        }
        // The epoch was armed at exit, after the abort: the shutdown row says so.
        let shutdown = outcome.shutdown();
        assert!(shutdown["detail"].as_str().unwrap().contains("max-duration"));
        let fixture = epoch_fixture_path("s3_exit_epoch_carried_rx.jsonl");
        std::fs::write(&fixture, &outcome.text).unwrap();
        eprintln!("1-C fixture (rx JSONL as written): {}", fixture.display());
    }

    /// Codex 107 (b), helper level (production `drain_s3_events_at_exit`,
    /// called as the exit path does): the anchor pair is completed only in
    /// PASS 2. The epoch row is written during pass 2, once, before pass 2's
    /// releases; pass 1 writes none.
    #[tokio::test]
    async fn an_epoch_armed_in_exit_pass_two_is_logged_before_its_releases() {
        let rx_path = test_log_path("epoch-exit-b-rx");
        let args = s3_args_with(&rx_path, "epoch-exit-b", Some("30"), "600000", &[]);
        let playout = playout_config(&args).unwrap().unwrap();
        let runtime = s3_runtime_config(&args).unwrap().unwrap();
        let logger = Arc::new(Mutex::new(
            JsonlLogger::new(
                &rx_path, "epoch-exit-b", "moq", "rx", None, 0.0, 0.0, 0.0, 1, 30, 90, 1, None, None,
                Some("both"), Some(TERM_PROTOCOL_V), None, None, None,
            )
            .unwrap(),
        ));
        let gate = S3SwitchGate::new(runtime.switch).unwrap();
        let routes = gate.active_routes();
        let mut ingress = S3ReceiverIngress::new(gate, playout.max_objects_per_track).unwrap();
        let mut scheduler = PlayoutScheduler::new(playout).unwrap();
        let mut tracker = S3DeadlineTracker::new(runtime.deadline_max_anchors).unwrap();
        let mut object_routes: HashMap<S3ObjectKey, (TrackRole, Route)> = HashMap::new();
        let mut live: HashMap<(TrackRole, u64), S3LiveSubscription<&'static str>> = HashMap::new();
        let mut retiring: S3RetirementQueue<S3LiveSubscription<&'static str>> =
            S3RetirementQueue::new(67_000).unwrap();
        let mut retired_drains = Vec::new();
        let mut current_finished = [false, false];
        let mut normal_end = false;
        let (recv_pc, recv_haptic) = (AtomicU64::new(0), AtomicU64::new(0));
        let mut stats = PlayoutStats::default();
        let mut refused = 0u64;
        let mut faults = S3SwitchTargetFaults::default();
        let mut outcome_error: Option<anyhow::Error> = None;
        let mut window_end_us = None;
        let object = |role: TrackRole, tier: u16, seq: u32, pts_us: u64, event_id: u32| {
            let (track_id, route) = match role {
                TrackRole::Pc => (TRACK_PC, routes.pc),
                TrackRole::Haptic => (TRACK_HAPTIC, routes.haptic),
            };
            let t = now_us();
            let header =
                unpack_header(&pack_header(track_id, tier, seq, pts_us, event_id, t, 4)).unwrap();
            S3WireEvent::Object(RoutedObject {
                role,
                route,
                object: PlayoutObject { header, t_recv: t, bytes: Bytes::from(vec![0u8; HDR + 4]) },
            })
        };
        let rows_of = |path: &std::path::Path| -> Vec<serde_json::Value> {
            std::fs::read_to_string(path)
                .unwrap()
                .lines()
                .map(|l| serde_json::from_str::<serde_json::Value>(l).unwrap())
                .collect()
        };
        let (tx, mut event_rx) = mpsc::channel::<S3WireEvent>(64);
        // Pass 1: only PC objects -> no exact pair, no epoch.
        tx.send(object(TrackRole::Pc, 2, 30, 1_000_000, 31)).await.unwrap();
        tx.send(object(TrackRole::Pc, 2, 27, 900_000, 28)).await.unwrap();
        let pass_one = drain_s3_events_at_exit(
            &mut event_rx, None, &mut window_end_us, &mut ingress, &mut scheduler,
            &mut tracker, &mut object_routes, &mut live, &mut retiring, &mut retired_drains,
            &mut current_finished, &mut normal_end, &recv_pc, &recv_haptic, &logger,
            &mut stats, &mut refused, &mut faults, &mut outcome_error, None, None,
        );
        assert_eq!(pass_one.drained, 2);
        let after_one = rows_of(&rx_path);
        assert!(after_one.iter().all(|r| r["event"] != "timeline_epoch"), "no pair, no epoch");
        // Pass 2: the haptic anchor completes the pair and arms the epoch.
        tx.send(object(TrackRole::Haptic, 0, 90, 1_000_000, 31)).await.unwrap();
        tx.send(object(TrackRole::Haptic, 0, 81, 900_000, 28)).await.unwrap();
        drop(tx);
        let pass_two = drain_s3_events_at_exit(
            &mut event_rx, None, &mut window_end_us, &mut ingress, &mut scheduler,
            &mut tracker, &mut object_routes, &mut live, &mut retiring, &mut retired_drains,
            &mut current_finished, &mut normal_end, &recv_pc, &recv_haptic, &logger,
            &mut stats, &mut refused, &mut faults, &mut outcome_error, None, None,
        );
        assert_eq!((pass_two.drained, pass_two.disconnected), (2, true));
        assert!(outcome_error.is_none(), "{outcome_error:?}");
        let rows = rows_of(&rx_path);
        let epochs: Vec<usize> = rows
            .iter()
            .enumerate()
            .filter(|(_, r)| r["event"] == "timeline_epoch")
            .map(|(i, _)| i)
            .collect();
        assert_eq!(epochs.len(), 1, "exactly one epoch row");
        let releases: Vec<usize> = rows
            .iter()
            .enumerate()
            .filter(|(_, r)| r["role"] == "release")
            .map(|(i, _)| i)
            .collect();
        // The older pair (due at the epoch) is released in pass 2 itself.
        assert_eq!(releases.len(), 2, "{rows:?}");
        assert!(releases.iter().all(|&at| at > epochs[0]), "epoch row before the releases");
        // The shutdown flush logs nothing more: the epoch is already on record.
        log_common_epochs(&mut scheduler, &logger, playout).unwrap();
        assert_eq!(rows_of(&rx_path).iter().filter(|r| r["event"] == "timeline_epoch").count(), 1);
        std::fs::remove_file(&rx_path).ok();
    }

    /// Index of the single between-passes marker row.
    fn between_marker_at(rows: &[serde_json::Value]) -> usize {
        let at: Vec<usize> = rows
            .iter()
            .enumerate()
            .filter(|(_, r)| r["role"] == "info" && r["event"] == BETWEEN_PASSES_MARKER)
            .map(|(i, _)| i)
            .collect();
        assert_eq!(at.len(), 1, "exactly one between-passes marker");
        at[0]
    }

    /// The single `timeline_epoch` row: `(index, row)`.
    fn single_epoch(rows: &[serde_json::Value]) -> (usize, &serde_json::Value) {
        let epochs: Vec<(usize, &serde_json::Value)> = rows
            .iter()
            .enumerate()
            .filter(|(_, r)| r["role"] == "info" && r["event"] == "timeline_epoch")
            .collect();
        assert_eq!(epochs.len(), 1, "exactly one timeline_epoch row");
        epochs[0]
    }

    /// 1-D §11-7 M2 work order (6a), REAL control loop: the event carried out
    /// of the loop is a haptic FILLER (`event_id` 0, never a startup pair),
    /// and the anchor that completes the exact pair is still QUEUED behind it.
    /// So the common timeline is first armed by a queued (not carried) event
    /// in exit drain pass 1: the epoch row precedes the between-passes marker,
    /// precedes every release, and is written exactly once.
    #[tokio::test]
    async fn an_epoch_armed_by_a_queued_anchor_in_exit_pass_one_is_logged_before_its_releases() {
        let run_id = "epoch-at-exit-queued";
        s3_test_seam::arm(run_id, 3, S3TestCutoff::MaxDuration);
        let script = vec![
            Call { track: PC_NORMAL, before: Vec::new(), answer: Answer::Accept(Vec::new()) },
            Call {
                track: HAPTIC_FULL,
                before: Vec::new(),
                answer: Answer::Accept(vec![
                    Step::Publish(PC_NORMAL, vec![(2, 30, 1_000_000, 31), (2, 27, 900_000, 28)]),
                    Step::Sleep(30),
                    // Queue: [pc anchor, pc older, haptic FILLER, haptic
                    // anchor, haptic older]; the 3rd dequeue (carried) is the
                    // filler, which completes no pair.
                    Step::Publish(
                        HAPTIC_FULL,
                        vec![(0, 91, 1_011_111, 0), (0, 90, 1_000_000, 31), (0, 81, 900_000, 28)],
                    ),
                ]),
            },
        ];
        let outcome = run_case_core_between(
            "epoch-exit-q", run_id, Some("30"), "600000", script, Vec::new(), SessionEnding::Never,
            &[], Some(Vec::new()),
        )
        .await;
        assert!(s3_test_seam::fired(run_id));
        assert!(outcome.result.is_err(), "the cutoff ends the run");
        outcome.assert_every_rx_object_is_terminated();
        let rows = &outcome.rows;
        let rx: Vec<String> = rows
            .iter()
            .filter(|r| r["role"] == "rx")
            .map(|r| format!("{}/{}/{}", r["track"], r["seq"], r["event_id"]))
            .collect();
        assert_eq!(rx.len(), 5, "{rx:?}");
        assert_eq!(rx[2], "\"haptic\"/91/0", "the carried event is the filler: {rx:?}");
        assert_eq!(rx[3], "\"haptic\"/90/31", "the anchor is queued behind it: {rx:?}");
        let marker_at = between_marker_at(rows);
        let (epoch_at, epoch) = single_epoch(rows);
        assert_eq!(epoch["anchor_pts_us"], 1_000_000);
        assert_eq!(epoch["anchor_event_id"], 31);
        assert!(epoch_at < marker_at, "armed in exit drain PASS 1 (before the marker)");
        let t_epoch = epoch["t_epoch"].as_u64().unwrap();
        let releases: Vec<(usize, &serde_json::Value)> =
            rows.iter().enumerate().filter(|(_, r)| r["role"] == "release").collect();
        assert!(!releases.is_empty());
        for (at, release) in &releases {
            assert!(*at > epoch_at, "the epoch row precedes every release");
            let pts = release["pts_us"].as_u64().unwrap();
            assert_eq!(release["t_due"].as_u64().unwrap(), t_epoch + pts + 100_000 - 1_000_000);
        }
        // The older pair is due at the epoch: released in pass 1 itself.
        let older: Vec<usize> = releases
            .iter()
            .filter(|(_, r)| r["pts_us"] == 900_000)
            .map(|(at, _)| *at)
            .collect();
        assert_eq!(older.len(), 2);
        assert!(older.iter().all(|&at| at < marker_at), "older pair released in pass 1");
        let shutdown = outcome.shutdown();
        assert!(shutdown["detail"].as_str().unwrap().contains("max-duration"));
        // carried filler + the two queued haptic objects, all in pass 1.
        assert_eq!(shutdown["s3_events_drained_at_exit"], 3, "{shutdown}");
        assert_eq!(shutdown["s3_event_queue_closed"], true);
    }

    /// 1-D §11-7 M2 work order (6b), REAL control loop, pass 2: the loop is
    /// cut right after it dequeued the two PC objects (the older one is
    /// carried into pass 1, which pairs nothing). The haptic objects are
    /// published only BETWEEN the passes (test seam), forwarded by the
    /// still-live haptic drain, and first seen by exit drain PASS 2, which
    /// arms the epoch: one epoch row after the marker, before the releases.
    #[tokio::test]
    async fn an_epoch_first_armed_in_exit_pass_two_of_the_real_loop_is_logged_before_its_releases() {
        let run_id = "epoch-at-exit-pass-two-loop";
        s3_test_seam::arm(run_id, 2, S3TestCutoff::MaxDuration);
        let script = vec![
            Call { track: PC_NORMAL, before: Vec::new(), answer: Answer::Accept(Vec::new()) },
            Call {
                track: HAPTIC_FULL,
                before: Vec::new(),
                answer: Answer::Accept(vec![
                    Step::Publish(PC_NORMAL, vec![(2, 30, 1_000_000, 31), (2, 27, 900_000, 28)]),
                    Step::Sleep(30),
                ]),
            },
        ];
        let between = vec![
            Step::Publish(HAPTIC_FULL, vec![(0, 90, 1_000_000, 31), (0, 81, 900_000, 28)]),
            // Real time for the live haptic drain to read and enqueue both.
            Step::Sleep(30),
        ];
        let outcome = run_case_core_between(
            "epoch-exit-p2", run_id, Some("30"), "600000", script, Vec::new(), SessionEnding::Never,
            &[], Some(between),
        )
        .await;
        assert!(s3_test_seam::fired(run_id));
        assert!(outcome.result.is_err(), "the cutoff ends the run");
        outcome.assert_every_rx_object_is_terminated();
        let rows = &outcome.rows;
        let marker_at = between_marker_at(rows);
        let haptic_rx: Vec<usize> = rows
            .iter()
            .enumerate()
            .filter(|(_, r)| r["role"] == "rx" && r["track"] == "haptic")
            .map(|(i, _)| i)
            .collect();
        assert_eq!(haptic_rx.len(), 2, "both haptic objects were received");
        assert!(haptic_rx.iter().all(|&at| at > marker_at), "received between the passes");
        let (epoch_at, epoch) = single_epoch(rows);
        assert_eq!(epoch["anchor_pts_us"], 1_000_000);
        assert!(epoch_at > marker_at, "first armed in exit drain PASS 2");
        let releases: Vec<(usize, &serde_json::Value)> =
            rows.iter().enumerate().filter(|(_, r)| r["role"] == "release").collect();
        assert_eq!(releases.len(), 4, "{releases:?}");
        assert!(releases.iter().all(|(at, _)| *at > epoch_at), "epoch row before every release");
        let shutdown = outcome.shutdown();
        assert_eq!(shutdown["s3_event_queue_closed"], true, "pass 2 closed the window: {shutdown}");
        // carried PC older (pass 1) + the two haptic objects (pass 2).
        assert_eq!(shutdown["s3_events_drained_at_exit"], 3, "{shutdown}");
    }

    /// (b) A transition whose request instant falls at/after the window end is
    /// logged and never requested: no third subscribe call is made at all.
    #[tokio::test]
    async fn transition_at_or_after_the_window_end_is_suppressed_without_a_request() {
        // `--duration-s 0.001` puts the derived window end 1 ms after the
        // first observed object, i.e. before the forced transition.
        let script = initial_calls(Vec::new());
        let outcome = run_case_delayed(
            "s3-loop-b",
            Some("0.001"),
            "20",
            script,
            // The run must outlive the forced transition, and no switch
            // subscribe is expected, so the FIN comes from a side task.
            vec![(120, vec![Step::Fin(PC_NORMAL), Step::Fin(HAPTIC_FULL)])],
        )
        .await;
        assert!(outcome.result.is_ok(), "{:?}", outcome.result);
        // Only the two initial subscribes were ever opened.
        assert_eq!(outcome.calls, vec![PC_NORMAL, HAPTIC_FULL]);
        let suppressed = outcome.find("s3_switch", "suppressed_after_end");
        assert_eq!(suppressed.len(), 1);
        let row = suppressed[0];
        assert!(row["t_request"].as_u64().unwrap() >= row["window_end_us"].as_u64().unwrap());
        assert_eq!(row["from_state"], "Normal");
        assert_eq!(row["to_state"], "Haptic-Critical");
        assert!(outcome.find("s3_switch", "request").is_empty());
        let shutdown = outcome.shutdown();
        assert_eq!(shutdown["ending"], "normal");
        assert_eq!(shutdown["s3_switch_suppressed_after_end"], 1);
        outcome.assert_every_rx_object_is_terminated();
    }

    /// (c) Both roles refused with the run-ended code: non-fatal, one row per
    /// role, the run still ends by the normal FIN rule.
    #[tokio::test]
    async fn both_roles_refused_with_the_completion_code_is_not_fatal() {
        let mut script = initial_calls(Vec::new());
        script.push(Call {
            track: PC_CRITICAL,
            before: Vec::new(),
            answer: Answer::Refuse(run_ended()),
        });
        script.push(Call {
            track: HAPTIC_ESSENTIAL,
            before: vec![
                Step::Fin(PC_NORMAL),
                Step::Fin(HAPTIC_FULL),
                Step::Yield(50),
            ],
            answer: Answer::Refuse(run_ended()),
        });
        let outcome = run_case("s3-loop-c", "30", "20", script).await;
        assert!(outcome.result.is_ok(), "{:?}", outcome.result);
        let refused = outcome.find("s3_switch", "refused_after_run_end");
        assert_eq!(refused.len(), 2);
        for row in &refused {
            assert_eq!(
                row["error_code"].as_u64().unwrap(),
                S3_RUN_ENDED_REQUEST_ERROR_CODE
            );
            assert!(row["t_settled"].as_u64().unwrap() >= row["t_refused"].as_u64().unwrap());
        }
        assert_eq!(refused[0]["track"], "pc");
        assert_eq!(refused[1]["track"], "haptic");
        let shutdown = outcome.shutdown();
        assert_eq!(shutdown["ending"], "normal");
        assert_eq!(shutdown["detail"], "rule=s3_current_routes_fin");
        assert_eq!(shutdown["s3_switch_refused_after_run_end"], 1);
        assert_eq!(shutdown["s3_switch_suppressed_after_end"], 0);
        outcome.assert_every_rx_object_is_terminated();
    }

    /// (d) THE P1-2 REGRESSION. One target role succeeds and starts draining
    /// (rx rows + queued objects); the other is refused; the current routes'
    /// FINs are already queued AHEAD of those objects, so the loop ends before
    /// ever dequeuing them. Every one of them must still be terminated.
    #[tokio::test]
    async fn partial_success_with_fin_first_terminates_every_target_object() {
        let mut script = initial_calls(Vec::new());
        script.push(Call {
            track: PC_CRITICAL,
            // The current routes FIN first and their drain tasks enqueue the
            // two `Ended` events BEFORE any target object exists.
            before: vec![
                Step::Fin(PC_NORMAL),
                Step::Fin(HAPTIC_FULL),
                Step::Yield(50),
            ],
            answer: Answer::Accept(vec![Step::Publish(
                PC_CRITICAL,
                vec![(4, 2, 33_333, 2), (4, 3, 66_666, 3)],
            )]),
        });
        script.push(Call {
            track: HAPTIC_ESSENTIAL,
            // Let the pc-d6 drain task actually read and enqueue the two
            // objects before the refusal tears it down. This is well inside
            // the registered 2 s effect timeout.
            before: vec![Step::Sleep(40), Step::Yield(50)],
            answer: Answer::Refuse(run_ended()),
        });
        let outcome = run_case("s3-loop-d", "30", "20", script).await;
        assert!(outcome.result.is_ok(), "{:?}", outcome.result);
        // The target route really did deliver: without these rows the case
        // would be vacuous.
        let target_rx: Vec<_> = outcome
            .rows
            .iter()
            .filter(|row| row["role"] == "rx" && row["wire_track"] == PC_CRITICAL)
            .collect();
        assert_eq!(target_rx.len(), 2, "target objects must be rx-logged");
        // ... and every one of them is terminally dropped, not lost.
        let target_drops: Vec<_> = outcome
            .rows
            .iter()
            .filter(|row| row["role"] == "drop" && row["wire_track"] == PC_CRITICAL)
            .collect();
        assert_eq!(target_drops.len(), 2, "every target object needs a terminal");
        outcome.assert_every_rx_object_is_terminated();
        let shutdown = outcome.shutdown();
        assert_eq!(shutdown["ending"], "normal");
        assert_eq!(shutdown["detail"], "rule=s3_current_routes_fin");
        assert_eq!(shutdown["s3_switch_refused_after_run_end"], 1);
        assert!(
            shutdown["s3_events_drained_at_exit"].as_u64().unwrap() >= 2,
            "the two target objects were drained at exit: {shutdown}"
        );
    }

    /// (d2) 16th rework, P1-B — the DIRECT partial-success teardown.
    ///
    /// Same shape as (d): the PC target opens and drains, the haptic target is
    /// refused with the run-ended code, so `request_s3_switch` tears the PC
    /// target down and abandons the request WITHOUT failing the run. The
    /// difference is that the PC target really failed first (`Closed(0x10)`),
    /// and its `Ended` was already queued when the teardown ran.
    ///
    /// The 15th rework registered the torn-down target in the fault store's
    /// watch list only on the RELAY path, so on this path the queued terminal
    /// matched nothing — not pending (abandoned), not watched (never
    /// registered), not current — and was dropped; the run ended `normal`.
    /// The direct path now registers the same watch and writes the same
    /// additive `s3_switch_target_torn_down` row as the relay path.
    #[tokio::test]
    async fn a_directly_torn_down_target_that_already_failed_fails_the_run() {
        let mut script = initial_calls(Vec::new());
        script.push(Call {
            track: PC_CRITICAL,
            before: vec![
                Step::Fin(PC_NORMAL),
                Step::Fin(HAPTIC_FULL),
                Step::Yield(50),
            ],
            answer: Answer::Accept(vec![Step::Publish(
                PC_CRITICAL,
                vec![(4, 2, 33_333, 2), (4, 3, 66_666, 3)],
            )]),
        });
        script.push(Call {
            track: HAPTIC_ESSENTIAL,
            before: vec![
                // Let the pc-d6 drain read and enqueue the two objects ...
                Step::Sleep(40),
                Step::Yield(50),
                // ... then the successfully opened target FAILS, and its
                // terminal is enqueued BEFORE the sibling's refusal is even
                // produced.
                Step::CloseError(PC_CRITICAL, u64::from(RequestErrorCode::DoesNotExist)),
                Step::Yield(50),
            ],
            answer: Answer::Refuse(run_ended()),
        });
        let outcome = run_case("s3-loop-d2", "30", "20", script).await;
        let error = outcome
            .result
            .as_ref()
            .expect_err("a failure of the successfully opened target must fail the run");
        let text = format!("{error:#}");
        assert!(
            text.contains(PC_CRITICAL) && text.contains("error_code=16"),
            "the 0x10 terminal of the torn-down target must be the cause: {text}"
        );
        // The refusal of the OTHER role really happened and stays recorded.
        let refused = outcome.find("s3_switch", "refused_after_run_end");
        assert_eq!(refused.len(), 1);
        assert_eq!(refused[0]["track"], "haptic");
        // The direct path now records the torn-down target exactly as the
        // relay path does — this row is what the watch registration rides on.
        let torn = outcome.find("info", "s3_switch_target_torn_down");
        assert_eq!(torn.len(), 1, "the opened-then-torn-down target is recorded");
        assert_eq!(torn[0]["track"], "pc");
        assert_eq!(torn[0]["wire_track"], PC_CRITICAL);
        let fault = outcome.find("info", "s3_switch_target_terminal_fault");
        assert_eq!(fault.len(), 1);
        assert_eq!(fault[0]["track"], "pc");
        assert_eq!(fault[0]["wire_track"], PC_CRITICAL);
        assert_eq!(fault[0]["error_code"].as_u64().unwrap(), 16);
        assert_eq!(fault[0]["pending"], false);
        // Still no delivery loss: (d)'s invariant is unchanged by the verdict.
        let target_rx: Vec<_> = outcome
            .rows
            .iter()
            .filter(|row| row["role"] == "rx" && row["wire_track"] == PC_CRITICAL)
            .collect();
        assert_eq!(target_rx.len(), 2, "target objects must be rx-logged");
        outcome.assert_every_rx_object_is_terminated();
        let shutdown = outcome.shutdown();
        assert_eq!(shutdown["ending"], "error");
        assert_eq!(
            shutdown["detail"].as_str().expect("detail is a string"),
            text
        );
        assert_eq!(shutdown["s3_switch_refused_after_run_end"], 1);
        assert_eq!(shutdown["s3_event_queue_closed"], true);
        assert_eq!(shutdown["s3_drains_unjoined"], 0);
    }

    /// (h) The sender's OTHER run-ended site: the SUBSCRIBE landed while the
    /// namespace was draining after the run end. Identical wire code, so the
    /// real loop must treat it exactly like (c) — non-fatal, rows written, run
    /// ends by `s3_current_routes_fin`. This is the case that used to abort
    /// the receiver with `DoesNotExist`.
    #[tokio::test]
    async fn a_drain_window_refusal_is_not_fatal_in_the_real_loop() {
        let mut script = initial_calls(Vec::new());
        script.push(Call {
            track: PC_CRITICAL,
            before: Vec::new(),
            answer: Answer::Refuse(drain_window_refusal()),
        });
        script.push(Call {
            track: HAPTIC_ESSENTIAL,
            before: vec![
                Step::Fin(PC_NORMAL),
                Step::Fin(HAPTIC_FULL),
                Step::Yield(50),
            ],
            answer: Answer::Refuse(drain_window_refusal()),
        });
        let outcome = run_case("s3-loop-h", "30", "20", script).await;
        assert!(outcome.result.is_ok(), "{:?}", outcome.result);
        let refused = outcome.find("s3_switch", "refused_after_run_end");
        assert_eq!(refused.len(), 2);
        for row in &refused {
            assert_eq!(
                row["error_code"].as_u64().unwrap(),
                S3_RUN_ENDED_REQUEST_ERROR_CODE
            );
        }
        let shutdown = outcome.shutdown();
        assert_eq!(shutdown["ending"], "normal");
        assert_eq!(shutdown["detail"], "rule=s3_current_routes_fin");
        assert_eq!(shutdown["s3_switch_refused_after_run_end"], 1);
        outcome.assert_every_rx_object_is_terminated();
    }

    /// (e) A plain `DoesNotExist` (0x10) is NOT the run-ended signal and stays
    /// fatal, because the sender still answers 0x10 for real faults.
    #[tokio::test]
    async fn a_plain_does_not_exist_refusal_is_still_fatal() {
        let mut script = initial_calls(Vec::new());
        script.push(Call {
            track: PC_CRITICAL,
            before: Vec::new(),
            answer: Answer::Refuse(run_ended()),
        });
        // 0x10 IS retryable (announce/subscribe race), so the registered
        // `--s3-switch-retry-limit 2` makes three attempts before it settles.
        for _ in 0..3 {
            script.push(Call {
                track: HAPTIC_ESSENTIAL,
                before: Vec::new(),
                answer: Answer::Refuse(ServeError::Closed(u64::from(
                    RequestErrorCode::DoesNotExist,
                ))),
            });
        }
        let outcome = run_case("s3-loop-e", "30", "20", script).await;
        let error = outcome
            .result
            .as_ref()
            .expect_err("mixed refusal must stay fatal");
        assert!(
            format!("{error:#}").contains("S3 subscribe"),
            "unexpected error: {error:#}"
        );
        assert!(outcome.find("s3_switch", "refused_after_run_end").is_empty());
        let shutdown = outcome.shutdown();
        assert_eq!(shutdown["ending"], "error");
        assert_eq!(shutdown["s3_switch_refused_after_run_end"], 0);
        outcome.assert_every_rx_object_is_terminated();
    }

    /// (f) The sender completes at its LAST SLOT, so a run-ended refusal can
    /// legitimately be observed BEFORE the receiver's window end. With the
    /// window end 1 ms after the first object, the refusal here is observed
    /// long after it — so the case that actually matters is the one where the
    /// window end is not even derivable. Time is no longer part of the rule.
    #[tokio::test]
    async fn a_completion_refusal_without_a_derivable_window_end_is_not_fatal() {
        let mut script = initial_calls(Vec::new());
        script.push(Call {
            track: PC_CRITICAL,
            before: Vec::new(),
            answer: Answer::Refuse(run_ended()),
        });
        script.push(Call {
            track: HAPTIC_ESSENTIAL,
            before: vec![
                Step::Fin(PC_NORMAL),
                Step::Fin(HAPTIC_FULL),
                Step::Yield(50),
            ],
            answer: Answer::Refuse(run_ended()),
        });
        // No `--duration-s`: there is no window end at all, and the 12th
        // rework's time rule would have made this fatal.
        let outcome = run_case_without_duration("s3-loop-f", "20", script).await;
        assert!(outcome.result.is_ok(), "{:?}", outcome.result);
        let refused = outcome.find("s3_switch", "refused_after_run_end");
        assert_eq!(refused.len(), 2);
        for row in &refused {
            assert!(row["window_end_us"].is_null(), "no window end: {row}");
            assert_eq!(
                row["error_code"].as_u64().unwrap(),
                S3_RUN_ENDED_REQUEST_ERROR_CODE
            );
        }
        let shutdown = outcome.shutdown();
        assert_eq!(shutdown["ending"], "normal");
        assert!(shutdown["s3_window_end_us"].is_null());
        outcome.assert_every_rx_object_is_terminated();
    }

    /// (i) THE 14TH-REWORK P1-A REGRESSION, one case per session ending.
    ///
    /// The control loop's `select!` CONSUMES the session join handle. Before
    /// the fix the exit path then called `session_run.abort(); session_run
    /// .await;` unconditionally, and polling a completed `JoinHandle` panics
    /// ("polled after completion") — so an early session end killed the run
    /// BEFORE drain pass 2, the scheduler flush and the shutdown row. The
    /// pre-existing cases could never catch it, because they install a
    /// session task that never ends.
    ///
    /// Each case asserts the same three things:
    ///   * drain pass 2 RAN — `s3_event_queue_closed` is written only from
    ///     pass 2's `Disconnected` verdict, and the shutdown row that carries
    ///     it is emitted after the flush that follows pass 2;
    ///   * the shutdown row exists and its `detail` is the FIRST cause (the
    ///     session ending), not a later one;
    ///   * every rx object still has exactly one release/drop terminal.
    async fn session_ending_case(name: &str, session: SessionEnding) -> CaseOutcome {
        // The two initial subscribes deliver the exact pair that arms the
        // timeline; the forcing delay is far beyond the session end, so no
        // switch is ever requested and the ONLY thing that ends the loop is
        // the session arm.
        let script = initial_calls(vec![Step::Yield(50)]);
        let outcome = run_case_with_session(name, "5000", script, session).await;
        let error = outcome
            .result
            .as_ref()
            .expect_err("an early session end fails the run");
        let text = format!("{error:#}");
        assert!(
            text.contains("S3 session ended early"),
            "the first cause must be the session ending: {text}"
        );
        let shutdown = outcome.shutdown();
        assert_eq!(shutdown["ending"], "error");
        assert_eq!(
            shutdown["detail"].as_str().unwrap(),
            text,
            "the shutdown row must carry the first cause"
        );
        assert_eq!(
            shutdown["s3_event_queue_closed"], true,
            "drain pass 2 must have run and found the queue permanently empty: {shutdown}"
        );
        assert_eq!(shutdown["s3_drains_unjoined"], 0);
        outcome.assert_every_rx_object_is_terminated();
        outcome
    }

    #[tokio::test]
    async fn a_session_that_returns_normally_still_drains_and_writes_the_shutdown_row() {
        let outcome =
            session_ending_case("s3-loop-i1", SessionEnding::NormalAfterMs(120)).await;
        // `Ok(Ok(()))`: the loop reports the join result verbatim.
        assert!(
            outcome.shutdown()["detail"]
                .as_str()
                .unwrap()
                .contains("Ok(Ok(()))"),
            "{}",
            outcome.shutdown()
        );
    }

    #[tokio::test]
    async fn a_session_that_returns_an_error_still_drains_and_keeps_the_error() {
        let outcome = session_ending_case("s3-loop-i2", SessionEnding::ErrorAfterMs(120)).await;
        assert!(
            outcome.shutdown()["detail"]
                .as_str()
                .unwrap()
                .contains("scripted session failure"),
            "the session's own error text must survive: {}",
            outcome.shutdown()
        );
    }

    #[tokio::test]
    async fn a_panicking_session_task_still_drains_and_keeps_the_join_error() {
        let outcome = session_ending_case("s3-loop-i3", SessionEnding::PanicAfterMs(120)).await;
        assert!(
            outcome.shutdown()["detail"]
                .as_str()
                .unwrap()
                .contains("panic"),
            "the JoinError must survive: {}",
            outcome.shutdown()
        );
    }

    /// (j) THE 14TH-REWORK P1-D REGRESSION. In relay topology the downstream
    /// `Subscribed` is accepted before the upstream result is known, so the
    /// sender's run-ended `REQUEST_ERROR` can arrive AFTER `SUBSCRIBE_OK` as
    /// `PUBLISH_DONE(0x5343)`. The receiver used to see only a `Cancelled`
    /// terminal on a route that is not current, ignore it, and let the
    /// pending switch die on the 2 s effect timeout — a failed run for what
    /// is a normal end-of-run refusal. It must take the same non-fatal path a
    /// direct refusal takes.
    #[tokio::test]
    async fn a_pending_target_closed_with_the_run_ended_code_is_not_fatal() {
        let mut script = initial_calls(Vec::new());
        script.push(Call {
            track: PC_CRITICAL,
            before: Vec::new(),
            answer: Answer::Accept(Vec::new()),
        });
        script.push(Call {
            track: HAPTIC_ESSENTIAL,
            before: Vec::new(),
            // These run while the haptic SUBSCRIBE is still being answered,
            // so the events are queued and the control loop only sees them
            // once BOTH target roles are live and the request is pending —
            // exactly the state the relay race produces.
            answer: Answer::Accept(vec![
                Step::CloseError(PC_CRITICAL, S3_RUN_ENDED_REQUEST_ERROR_CODE),
                Step::Fin(PC_NORMAL),
                Step::Fin(HAPTIC_FULL),
                Step::Yield(50),
            ]),
        });
        let outcome = run_case("s3-loop-j", "30", "20", script).await;
        assert!(outcome.result.is_ok(), "{:?}", outcome.result);
        // Both target roles really were subscribed before the refusal.
        assert_eq!(
            outcome.calls,
            vec![PC_NORMAL, HAPTIC_FULL, PC_CRITICAL, HAPTIC_ESSENTIAL]
        );
        assert_eq!(outcome.find("s3_switch", "request").len(), 1);
        assert_eq!(
            outcome.find("s3_switch", "subscribe_ok").len(),
            2,
            "the relay case is only reachable after SUBSCRIBE_OK"
        );
        // ... and the switch never took effect.
        assert!(outcome.find("s3_switch", "apply").is_empty());
        let refused = outcome.find("s3_switch", "refused_after_run_end");
        assert_eq!(refused.len(), 1, "one row for the role that was refused");
        assert_eq!(refused[0]["track"], "pc");
        assert_eq!(refused[0]["wire_track"], PC_CRITICAL);
        assert_eq!(
            refused[0]["error_code"].as_u64().unwrap(),
            S3_RUN_ENDED_REQUEST_ERROR_CODE
        );
        assert_eq!(
            refused[0]["t_settled"].as_u64().unwrap(),
            refused[0]["t_refused"].as_u64().unwrap()
        );
        // The distinguishing additive row: this refusal arrived after the OK.
        let late = outcome.find("info", "s3_switch_refused_after_subscribe_ok");
        assert_eq!(late.len(), 1);
        assert_eq!(late[0]["wire_track"], PC_CRITICAL);
        // The sibling target was torn down, not claimed to have been refused.
        let torn = outcome.find("info", "s3_switch_target_torn_down");
        assert_eq!(torn.len(), 1);
        assert_eq!(torn[0]["track"], "haptic");
        assert_eq!(torn[0]["wire_track"], HAPTIC_ESSENTIAL);
        let shutdown = outcome.shutdown();
        assert_eq!(shutdown["ending"], "normal");
        assert_eq!(shutdown["detail"], "rule=s3_current_routes_fin");
        assert_eq!(shutdown["s3_switch_refused_after_run_end"], 1);
        assert_eq!(shutdown["s3_event_queue_closed"], true);
        assert_eq!(shutdown["s3_drains_unjoined"], 0);
        outcome.assert_every_rx_object_is_terminated();
    }

    /// (l) The same relay refusal, with the current routes' FINs already
    /// PROCESSED when it arrives. Nothing else ever re-checks the FIN rule,
    /// so without re-evaluating it at the moment the pending request is
    /// abandoned the run would sit idle until `--max-duration` and fail. The
    /// ordering is forced: the FINs are queued (and drained) while the target
    /// SUBSCRIBEs are still being answered.
    #[tokio::test]
    async fn a_relay_refusal_after_both_fins_still_ends_by_the_fin_rule() {
        let mut script = initial_calls(Vec::new());
        script.push(Call {
            track: PC_CRITICAL,
            before: Vec::new(),
            // No awaiting step before the writer is registered: the two
            // target opens run inside one `join!`, so an await here would
            // hand control to the haptic open before `pc-d6` exists.
            answer: Answer::Accept(Vec::new()),
        });
        script.push(Call {
            track: HAPTIC_ESSENTIAL,
            // The current routes end FIRST and their drain tasks enqueue both
            // `Ended` events during the sleep, ahead of the refusal below.
            before: vec![
                Step::Fin(PC_NORMAL),
                Step::Fin(HAPTIC_FULL),
                Step::Sleep(20),
                Step::Yield(50),
            ],
            answer: Answer::Accept(vec![
                Step::CloseError(PC_CRITICAL, S3_RUN_ENDED_REQUEST_ERROR_CODE),
                Step::Yield(50),
            ]),
        });
        let outcome = run_case("s3-loop-l", "30", "20", script).await;
        assert!(outcome.result.is_ok(), "{:?}", outcome.result);
        assert_eq!(outcome.find("s3_switch", "refused_after_run_end").len(), 1);
        let shutdown = outcome.shutdown();
        assert_eq!(shutdown["ending"], "normal");
        assert_eq!(
            shutdown["detail"], "rule=s3_current_routes_fin",
            "the run must end by the FIN rule, not by --max-duration"
        );
        assert_eq!(shutdown["s3_switch_refused_after_run_end"], 1);
        assert_eq!(shutdown["s3_event_queue_closed"], true);
        outcome.assert_every_rx_object_is_terminated();
    }

    /// (k) The condition is NARROW: any other terminal on a pending target
    /// route keeps the previous behaviour. A `DoesNotExist` (0x10) close is
    /// not the run-ended signal, so the pending switch still dies on the
    /// registered 2 s effect timeout and the run fails loudly.
    #[tokio::test]
    async fn a_pending_target_closed_with_another_code_still_fails_the_run() {
        let mut script = initial_calls(Vec::new());
        script.push(Call {
            track: PC_CRITICAL,
            before: Vec::new(),
            answer: Answer::Accept(Vec::new()),
        });
        script.push(Call {
            track: HAPTIC_ESSENTIAL,
            before: Vec::new(),
            answer: Answer::Accept(vec![
                Step::CloseError(
                    PC_CRITICAL,
                    u64::from(RequestErrorCode::DoesNotExist),
                ),
                Step::Fin(PC_NORMAL),
                Step::Fin(HAPTIC_FULL),
                Step::Yield(50),
            ]),
        });
        let outcome = run_case("s3-loop-k", "30", "20", script).await;
        let error = outcome
            .result
            .as_ref()
            .expect_err("a non-run-ended terminal must stay fatal");
        let text = format!("{error:#}");
        assert!(
            text.contains("S3 switch timeout"),
            "unexpected error: {text}"
        );
        assert!(outcome.find("s3_switch", "refused_after_run_end").is_empty());
        assert!(outcome
            .find("info", "s3_switch_refused_after_subscribe_ok")
            .is_empty());
        let shutdown = outcome.shutdown();
        assert_eq!(shutdown["ending"], "error");
        assert_eq!(shutdown["s3_switch_refused_after_run_end"], 0);
        assert_eq!(shutdown["s3_event_queue_closed"], true);
        outcome.assert_every_rx_object_is_terminated();
    }

    /// Both target subscriptions of one switch accepted with NOTHING scripted
    /// on them, so their terminals can be delivered later by the delayed task.
    fn accepted_switch_targets() -> Vec<Call> {
        vec![
            Call {
                track: PC_CRITICAL,
                before: Vec::new(),
                answer: Answer::Accept(Vec::new()),
            },
            Call {
                track: HAPTIC_ESSENTIAL,
                before: Vec::new(),
                answer: Answer::Accept(Vec::new()),
            },
        ]
    }

    /// When the delayed task closes the two target tracks.
    ///
    /// Why a delayed step and not a scripted one: a step inside an `Answer`
    /// runs while the control loop is blocked inside `request_s3_switch`, so
    /// the SECOND target's drain task does not exist yet and can never enqueue
    /// anything ahead of the loop's next poll. A delayed step runs on the
    /// current-thread test runtime only while the loop is PARKED and both
    /// drain tasks are alive, so closing the two tracks back-to-back (no
    /// `Yield` between them) wakes both drains in script order, both `Ended`
    /// events are enqueued before the loop is polled again, and the ARRIVAL
    /// ORDER under test is exactly the script order.
    ///
    /// 500 ms is after the switch request (tens of ms: the epoch is armed by
    /// the initial exact pair and the forced misses fire 20 ms after the
    /// controller activates) and well inside the registered 2 s effect
    /// timeout. A close that arrived before the request would panic on an
    /// unopened track, never pass silently.
    const TARGET_TERMINALS_AT_MS: u64 = 500;

    /// (m) 15th rework, P1 — the P1 sequence in its own role assignment: the
    /// HAPTIC target of a pending switch ends with a general error
    /// (`Closed(0x10)`) and the PC target is then closed with the sender's
    /// run-ended code. The run-ended close must NOT take the non-fatal path,
    /// because not every observed terminal of this request's targets was the
    /// run-ended code — the same rule `classify_switch_open_failure` applies
    /// to every failed role on the direct path. The run fails and the 0x10 is
    /// the recorded cause.
    #[tokio::test]
    async fn a_general_target_terminal_before_the_siblings_refusal_fails_the_run() {
        let mut script = initial_calls(Vec::new());
        script.extend(accepted_switch_targets());
        let outcome = run_case_delayed(
            "s3-loop-m",
            Some("30"),
            "20",
            script,
            vec![(
                TARGET_TERMINALS_AT_MS,
                vec![
                    Step::CloseError(
                        HAPTIC_ESSENTIAL,
                        u64::from(RequestErrorCode::DoesNotExist),
                    ),
                    Step::CloseError(PC_CRITICAL, S3_RUN_ENDED_REQUEST_ERROR_CODE),
                    Step::Fin(PC_NORMAL),
                    Step::Fin(HAPTIC_FULL),
                    Step::Yield(50),
                ],
            )],
        )
        .await;
        assert_eq!(
            outcome.calls,
            vec![PC_NORMAL, HAPTIC_FULL, PC_CRITICAL, HAPTIC_ESSENTIAL],
            "both targets must really have been subscribed"
        );
        assert_eq!(outcome.find("s3_switch", "subscribe_ok").len(), 2);
        assert!(outcome.find("s3_switch", "apply").is_empty());
        let error = outcome
            .result
            .as_ref()
            .expect_err("a general terminal on a pending target must fail the run");
        let text = format!("{error:#}");
        assert!(
            text.contains(HAPTIC_ESSENTIAL) && text.contains("error_code=16"),
            "the 0x10 terminal must be the recorded cause: {text}"
        );
        let fault = outcome.find("info", "s3_switch_target_terminal_fault");
        assert_eq!(fault.len(), 1, "one faulted target");
        assert_eq!(fault[0]["track"], "haptic");
        assert_eq!(fault[0]["wire_track"], HAPTIC_ESSENTIAL);
        assert_eq!(fault[0]["error_code"].as_u64().unwrap(), 16);
        assert_eq!(fault[0]["pending"], true);
        // The sibling's run-ended close was observed and REFUSED the non-fatal
        // path, so no refusal row and no counter.
        assert!(outcome.find("s3_switch", "refused_after_run_end").is_empty());
        assert!(outcome
            .find("info", "s3_switch_refused_after_subscribe_ok")
            .is_empty());
        let not_taken = outcome.find("info", "s3_switch_refusal_not_taken");
        assert_eq!(not_taken.len(), 1);
        assert_eq!(not_taken[0]["track"], "pc");
        assert_eq!(not_taken[0]["wire_track"], PC_CRITICAL);
        let shutdown = outcome.shutdown();
        assert_eq!(shutdown["ending"], "error");
        assert_eq!(
            shutdown["detail"].as_str().expect("detail is a string"),
            text,
            "the shutdown row must carry the 0x10 cause, not the FIN rule"
        );
        assert_eq!(shutdown["s3_switch_refused_after_run_end"], 0);
        assert_eq!(shutdown["s3_event_queue_closed"], true);
        assert_eq!(shutdown["s3_drains_unjoined"], 0);
        outcome.assert_every_rx_object_is_terminated();
    }

    /// (n) 15th rework, P1 — the REVERSE arrival order. The PC target's
    /// run-ended close arrives first, so the non-fatal refusal legitimately
    /// runs: it tears the haptic target down and abandons the request. The
    /// haptic target's `Closed(0x10)`, already enqueued by then, arrives with
    /// no pending request left to recognise it by. It must still fail the run
    /// and must still name the 0x10.
    ///
    /// Implemented as "the refusal is recorded first": the refusal row and its
    /// counter describe an observation that really happened (the sender did
    /// refuse that role with that code) and the root verifier pairs every such
    /// row with the sender's own refused row, so suppressing it afterwards
    /// would falsify the log. The VERDICT is what the fault changes.
    #[tokio::test]
    async fn a_general_target_terminal_after_the_siblings_refusal_still_fails_the_run() {
        let mut script = initial_calls(Vec::new());
        script.extend(accepted_switch_targets());
        let outcome = run_case_delayed(
            "s3-loop-n",
            Some("30"),
            "20",
            script,
            vec![(
                TARGET_TERMINALS_AT_MS,
                vec![
                    Step::CloseError(PC_CRITICAL, S3_RUN_ENDED_REQUEST_ERROR_CODE),
                    Step::CloseError(
                        HAPTIC_ESSENTIAL,
                        u64::from(RequestErrorCode::DoesNotExist),
                    ),
                    Step::Fin(PC_NORMAL),
                    Step::Fin(HAPTIC_FULL),
                    Step::Yield(50),
                ],
            )],
        )
        .await;
        let error = outcome
            .result
            .as_ref()
            .expect_err("a general terminal after the refusal must still fail the run");
        let text = format!("{error:#}");
        assert!(
            text.contains(HAPTIC_ESSENTIAL) && text.contains("error_code=16"),
            "the 0x10 terminal must be the recorded cause: {text}"
        );
        // The refusal itself really happened and is recorded as such.
        let refused = outcome.find("s3_switch", "refused_after_run_end");
        assert_eq!(refused.len(), 1);
        assert_eq!(refused[0]["track"], "pc");
        let torn = outcome.find("info", "s3_switch_target_torn_down");
        assert_eq!(torn.len(), 1);
        assert_eq!(torn[0]["wire_track"], HAPTIC_ESSENTIAL);
        // ... and the straggling terminal of the torn-down target is still
        // classified, with `pending` false because the gate had already
        // forgotten the request.
        let fault = outcome.find("info", "s3_switch_target_terminal_fault");
        assert_eq!(fault.len(), 1);
        assert_eq!(fault[0]["track"], "haptic");
        assert_eq!(fault[0]["error_code"].as_u64().unwrap(), 16);
        assert_eq!(fault[0]["pending"], false);
        let shutdown = outcome.shutdown();
        assert_eq!(
            shutdown["ending"], "error",
            "the FIN rule must not normalise a refused switch whose sibling failed"
        );
        assert_eq!(
            shutdown["detail"].as_str().expect("detail is a string"),
            text
        );
        assert_eq!(shutdown["s3_switch_refused_after_run_end"], 1);
        assert_eq!(shutdown["s3_event_queue_closed"], true);
        assert_eq!(shutdown["s3_drains_unjoined"], 0);
        outcome.assert_every_rx_object_is_terminated();
    }

    /// (q) 16th rework, P1-A — the SAME arrival order as (n), but the straggling
    /// terminal carries NO application code: a bare `ServeError::Cancel`, which
    /// is what a relay or session collapse looks like on the wire.
    ///
    /// The 15th rework faulted a torn-down ("watched") target only when a close
    /// CODE was present, because our own `discard_s3_subscription` surfaces as a
    /// code-less `Cancel` too. That guard silently dropped every code-less
    /// REMOTE failure and this run ended `normal`. The terminal is now separated
    /// from our own teardown by PROVENANCE: the drain task records whether the
    /// receiver had begun releasing the subscription at the instant it
    /// classified the terminal, and here it had not.
    #[tokio::test]
    async fn a_code_less_target_terminal_after_the_siblings_refusal_still_fails_the_run() {
        let mut script = initial_calls(Vec::new());
        script.extend(accepted_switch_targets());
        let outcome = run_case_delayed(
            "s3-loop-q",
            Some("30"),
            "20",
            script,
            vec![(
                TARGET_TERMINALS_AT_MS,
                vec![
                    Step::CloseError(PC_CRITICAL, S3_RUN_ENDED_REQUEST_ERROR_CODE),
                    // No code at all — the case the 15th rework dropped.
                    Step::Cancel(HAPTIC_ESSENTIAL),
                    Step::Fin(PC_NORMAL),
                    Step::Fin(HAPTIC_FULL),
                    Step::Yield(50),
                ],
            )],
        )
        .await;
        let error = outcome
            .result
            .as_ref()
            .expect_err("a code-less remote terminal must still fail the run");
        let text = format!("{error:#}");
        assert!(
            text.contains(HAPTIC_ESSENTIAL) && text.contains("error_code=none"),
            "the code-less terminal must be the recorded cause: {text}"
        );
        // The refusal itself really happened and stays recorded as an
        // observation; only the VERDICT changes.
        let refused = outcome.find("s3_switch", "refused_after_run_end");
        assert_eq!(refused.len(), 1);
        assert_eq!(refused[0]["track"], "pc");
        let torn = outcome.find("info", "s3_switch_target_torn_down");
        assert_eq!(torn.len(), 1);
        assert_eq!(torn[0]["wire_track"], HAPTIC_ESSENTIAL);
        let fault = outcome.find("info", "s3_switch_target_terminal_fault");
        assert_eq!(fault.len(), 1, "the code-less terminal must be faulted");
        assert_eq!(fault[0]["track"], "haptic");
        assert!(
            fault[0]["error_code"].is_null(),
            "no close code: {}",
            fault[0]
        );
        assert_eq!(fault[0]["pending"], false);
        // The additive field that records WHY it was faulted despite having no
        // code: the drain classified it before any release began.
        assert_eq!(fault[0]["terminal_source"], "Remote");
        let shutdown = outcome.shutdown();
        assert_eq!(
            shutdown["ending"], "error",
            "the FIN rule must not normalise a code-less target failure"
        );
        assert_eq!(
            shutdown["detail"].as_str().expect("detail is a string"),
            text
        );
        assert_eq!(shutdown["s3_switch_refused_after_run_end"], 1);
        assert_eq!(shutdown["s3_event_queue_closed"], true);
        assert_eq!(shutdown["s3_drains_unjoined"], 0);
        outcome.assert_every_rx_object_is_terminated();
    }

    /// (o) The non-fatal path is unchanged when EVERY observed terminal of the
    /// request's targets is the run-ended code — including the second one,
    /// which arrives after the request was abandoned and is therefore matched
    /// by the watch list rather than by the gate. Case (j) covers the
    /// one-terminal form; this is the two-terminal form.
    #[tokio::test]
    async fn both_target_terminals_with_the_run_ended_code_stay_non_fatal() {
        let mut script = initial_calls(Vec::new());
        script.extend(accepted_switch_targets());
        let outcome = run_case_delayed(
            "s3-loop-o",
            Some("30"),
            "20",
            script,
            vec![(
                TARGET_TERMINALS_AT_MS,
                vec![
                    Step::CloseError(PC_CRITICAL, S3_RUN_ENDED_REQUEST_ERROR_CODE),
                    Step::CloseError(HAPTIC_ESSENTIAL, S3_RUN_ENDED_REQUEST_ERROR_CODE),
                    Step::Fin(PC_NORMAL),
                    Step::Fin(HAPTIC_FULL),
                    Step::Yield(50),
                ],
            )],
        )
        .await;
        assert!(outcome.result.is_ok(), "{:?}", outcome.result);
        assert!(
            outcome
                .find("info", "s3_switch_target_terminal_fault")
                .is_empty(),
            "the run-ended code is never a fault"
        );
        assert_eq!(outcome.find("s3_switch", "refused_after_run_end").len(), 1);
        let shutdown = outcome.shutdown();
        assert_eq!(shutdown["ending"], "normal");
        assert_eq!(shutdown["detail"], "rule=s3_current_routes_fin");
        assert_eq!(shutdown["s3_switch_refused_after_run_end"], 1);
        assert_eq!(shutdown["s3_event_queue_closed"], true);
        outcome.assert_every_rx_object_is_terminated();
    }

    /// (p) A terminal with NO application code on a pending target — a generic
    /// `Cancel`, i.e. a teardown or a session collapse rather than an answer
    /// from the sender. It is faulted (the subscription was live, so the
    /// terminal is the peer's) but, with no sibling refusal to bury it, the
    /// run still dies exactly as before on the registered 2 s effect timeout,
    /// and that remains the recorded first cause.
    #[tokio::test]
    async fn a_pending_target_cancelled_without_a_code_still_dies_on_the_effect_timeout() {
        let mut script = initial_calls(Vec::new());
        script.push(Call {
            track: PC_CRITICAL,
            before: Vec::new(),
            answer: Answer::Accept(Vec::new()),
        });
        script.push(Call {
            track: HAPTIC_ESSENTIAL,
            before: Vec::new(),
            answer: Answer::Accept(vec![
                Step::Cancel(PC_CRITICAL),
                Step::Fin(PC_NORMAL),
                Step::Fin(HAPTIC_FULL),
                Step::Yield(50),
            ]),
        });
        let outcome = run_case("s3-loop-p", "30", "20", script).await;
        let error = outcome
            .result
            .as_ref()
            .expect_err("a code-less terminal on a pending target must stay fatal");
        let text = format!("{error:#}");
        assert!(
            text.contains("S3 switch timeout"),
            "the registered effect timeout must still be the cause: {text}"
        );
        let fault = outcome.find("info", "s3_switch_target_terminal_fault");
        assert_eq!(fault.len(), 1, "the terminal is still recorded");
        assert_eq!(fault[0]["track"], "pc");
        assert_eq!(fault[0]["end"], "Cancelled");
        assert!(
            fault[0]["error_code"].is_null(),
            "a `Cancel` carries no application code"
        );
        assert_eq!(fault[0]["pending"], true);
        assert!(outcome.find("s3_switch", "refused_after_run_end").is_empty());
        let shutdown = outcome.shutdown();
        assert_eq!(shutdown["ending"], "error");
        assert_eq!(shutdown["s3_switch_refused_after_run_end"], 0);
        assert_eq!(shutdown["s3_event_queue_closed"], true);
        outcome.assert_every_rx_object_is_terminated();
    }

    /// (g) The registered 2 s switch effect timeout still poisons the gate: a
    /// role that never answers fails the run loudly.
    #[tokio::test]
    async fn the_registered_effect_timeout_still_poisons_the_gate() {
        let mut script = initial_calls(Vec::new());
        script.push(Call {
            track: PC_CRITICAL,
            before: Vec::new(),
            answer: Answer::Hang,
        });
        script.push(Call {
            track: HAPTIC_ESSENTIAL,
            before: Vec::new(),
            answer: Answer::Accept(Vec::new()),
        });
        let outcome = run_case("s3-loop-g", "30", "20", script).await;
        let error = outcome
            .result
            .as_ref()
            .expect_err("effect timeout must fail the run");
        let text = format!("{error:#}");
        assert!(
            text.contains("did not complete before the effect timeout") && text.contains("gate:"),
            "unexpected error: {text}"
        );
        assert!(outcome.find("s3_switch", "refused_after_run_end").is_empty());
        assert_eq!(outcome.shutdown()["ending"], "error");
        outcome.assert_every_rx_object_is_terminated();
    }

    /// The early-return path the `Drop` impl had to keep working (17th
    /// rework, P1-A item 4): the FIRST initial subscribe is already open when
    /// the SECOND one fails, so the loop leaves `run_s3_control` through `?`
    /// and the open subscription is dropped by going out of scope, never
    /// through `release_handle`.
    ///
    /// With the `Drop` impl that drop now records the release on the same
    /// flag, so the drain's terminal is still classified as OURS. The case
    /// asserts the observable part: the run fails with the subscribe error and
    /// nothing panics — in particular `release_handle`'s `expect` is
    /// unreachable on this path, and the dropped `HashMap` neither hangs nor
    /// double-releases.
    #[tokio::test]
    async fn a_failed_second_initial_subscribe_returns_without_releasing_the_first() {
        let script = vec![
            Call {
                track: PC_NORMAL,
                before: Vec::new(),
                answer: Answer::Accept(Vec::new()),
            },
            Call {
                track: HAPTIC_FULL,
                before: Vec::new(),
                // Not retryable, so the case does not sit through the retry
                // schedule.
                answer: Answer::Refuse(ServeError::Size),
            },
        ];
        let outcome = run_case("s3-loop-r", "30", "5000", script).await;
        let error = outcome
            .result
            .as_ref()
            .expect_err("a failed initial subscribe fails the run");
        let text = format!("{error:#}");
        assert!(
            text.contains("haptic") && text.contains("subscribe"),
            "unexpected error: {text}"
        );
        assert_eq!(outcome.calls, vec![PC_NORMAL, HAPTIC_FULL]);
        // The early return happens before the shutdown sequence, which is
        // pre-existing behaviour and not what the `Drop` impl changes.
        assert!(outcome.find("info", "shutdown").is_empty());
    }

    /// The script both 17th-rework P1-B cases share: no switch is ever
    /// requested (the forcing delay is far beyond the run), and the two
    /// initial routes FIN, so the run ends by the NORMAL FIN rule and the only
    /// thing that can change the verdict is what the session task does at
    /// shutdown.
    async fn fin_ending_case(name: &str, session: SessionEnding) -> CaseOutcome {
        run_case_delayed_with_session(
            name,
            Some("30"),
            "5000",
            initial_calls(vec![Step::Yield(50)]),
            vec![(
                300,
                vec![
                    Step::Fin(PC_NORMAL),
                    Step::Fin(HAPTIC_FULL),
                    Step::Yield(50),
                ],
            )],
            session,
        )
        .await
    }

    /// (q) CONTROL for the case below: with a healthy session, this exact run
    /// ends normally by the FIN rule. Without it, "the panic failed the run"
    /// would not be distinguishable from "the run failed anyway".
    #[tokio::test]
    async fn the_fin_rule_case_ends_normally_with_a_healthy_session() {
        let outcome = fin_ending_case("s3-loop-q0", SessionEnding::Never).await;
        assert!(outcome.result.is_ok(), "{:?}", outcome.result);
        let shutdown = outcome.shutdown();
        assert_eq!(shutdown["ending"], "normal");
        assert_eq!(shutdown["detail"], "rule=s3_current_routes_fin");
        assert!(outcome.find("info", "s3_session_join_panic").is_empty());
        assert!(outcome.find("info", "s3_session_join_timeout").is_empty());
        outcome.assert_every_rx_object_is_terminated();
    }

    /// (q) 17TH-REWORK P1-B. The SAME run, with a session task that panics
    /// while the shutdown path aborts it (a guard that panics when the future
    /// is dropped; tokio reports that on the join handle as a panic).
    ///
    /// The 16th rework joined with `timeout(..).await.is_err()`, which sees
    /// only the timeout: `Ok(Err(JoinError::panic))` counted as a clean stop,
    /// so the very same panic was FATAL when the main `select!` consumed it
    /// and SILENT when shutdown did. The run must end in error, carrying the
    /// panic as its cause, and still write the shutdown row and its additive
    /// note.
    #[tokio::test]
    async fn a_session_task_that_panics_at_shutdown_fails_an_otherwise_normal_run() {
        let outcome = fin_ending_case("s3-loop-q1", SessionEnding::PanicOnAbort).await;
        let error = outcome
            .result
            .as_ref()
            .expect_err("a session panic at shutdown must fail the run");
        let text = format!("{error:#}");
        assert!(
            text.contains("S3 session task panicked"),
            "unexpected error: {text}"
        );
        let notes = outcome.find("info", "s3_session_join_panic");
        assert_eq!(notes.len(), 1, "one additive note row: {notes:?}");
        assert!(
            notes[0]["detail"].as_str().expect("detail").contains("panic"),
            "the JoinError text must survive: {}",
            notes[0]
        );
        // Not a timeout: the task DID stop within the bound.
        assert!(outcome.find("info", "s3_session_join_timeout").is_empty());
        let shutdown = outcome.shutdown();
        assert_eq!(
            shutdown["ending"], "error",
            "the FIN rule must not normalise a session panic"
        );
        assert_eq!(shutdown["detail"].as_str().expect("detail"), text);
        // Everything after the join still ran.
        assert_eq!(shutdown["s3_event_queue_closed"], true);
        assert_eq!(shutdown["s3_drains_unjoined"], 0);
        outcome.assert_every_rx_object_is_terminated();
    }

    // ---- (r) 18TH-REWORK P1: the shutdown join must not discard an ABNORMAL
    // session result. ------------------------------------------------------
    //
    // SCOPE OF THESE TESTS, stated plainly. They drive
    // `join_s3_session_at_shutdown` — the REAL shutdown block, extracted so it
    // is called, not copied — with the PRODUCTION output type
    // `Result<(), SessionError>` and therefore the PRODUCTION
    // `S3SessionOutcome` impl. They are helper-level and not full-loop,
    // because the control loop's `select!` CONSUMES any session completion it
    // can observe: a session that finishes while the loop runs always takes
    // the "ended early" arm, so the only way to reach this join with a
    // COMPLETED task is a completion that lands between the last select poll
    // and the join — a window no deterministic script can hit without adding
    // a new production seam. What the full loop still proves is the wiring:
    // `..._ends_normally_with_a_healthy_session` (q0) shows a run that ends by
    // the FIN rule calls this block and stays `normal`, and
    // `a_session_task_that_panics_at_shutdown_...` (q1) shows a fault raised
    // INSIDE this block flips that same run to `ending=error` with the fault
    // as the shutdown `detail`. So "fault here" => "the FIN-rule run ends in
    // error with that cause" is covered end to end.

    /// A logger over a throwaway file, plus the rows it wrote.
    fn shutdown_join_logger(name: &str) -> (Arc<Mutex<JsonlLogger>>, PathBuf) {
        let out = test_log_path(name);
        let logger = Arc::new(Mutex::new(
            JsonlLogger::new(
                &out,
                "join-test",
                "moq",
                "rx",
                None,
                0.0,
                0.0,
                0.0,
                1,
                30,
                90,
                1,
                None,
                None,
                Some("both"),
                Some(TERM_PROTOCOL_V),
                None,
                None,
                Some(V5Meta {
                    payload_mode: PayloadMode::Frame,
                    representation: Representation::Bin,
                    topology: Topology::Relay,
                    chunk_bytes: 178,
                    queue_policy: None,
                    replay: None,
                }),
            )
            .unwrap(),
        ));
        (logger, out)
    }

    fn read_rows(out: &PathBuf) -> Vec<serde_json::Value> {
        let text = std::fs::read_to_string(out).expect("log written");
        std::fs::remove_file(out).ok();
        text.lines()
            .map(|line| {
                serde_json::from_str(line).unwrap_or_else(|e| panic!("bad JSONL row {line}: {e}"))
            })
            .collect()
    }

    fn note_rows<'a>(rows: &'a [serde_json::Value], event: &str) -> Vec<&'a serde_json::Value> {
        rows.iter()
            .filter(|row| row["role"] == "info" && row["event"] == event)
            .collect()
    }

    /// Run the REAL shutdown join over a session task that has ALREADY
    /// completed with `ending`, exactly as the reviewer's recipe asks: let it
    /// finish, confirm `is_finished()`, then run `abort -> timeout(join) ->
    /// match`. `outcome_error` starts as `None`, which is the state a run that
    /// ended by the normal FIN rule is in when it reaches this block.
    async fn join_completed_session(
        name: &str,
        ending: std::result::Result<(), SessionError>,
    ) -> (Option<String>, Vec<serde_json::Value>) {
        let (logger, out) = shutdown_join_logger(name);
        let mut session_run = tokio::spawn(async move { ending });
        // Let the task RUN TO COMPLETION before the join. `abort()` does not
        // rewrite a finished task's output, which is the whole point.
        while !session_run.is_finished() {
            tokio::task::yield_now().await;
        }
        let mut outcome_error: Option<anyhow::Error> = None;
        join_s3_session_at_shutdown(&mut session_run, &logger, &mut outcome_error).await;
        let rows = read_rows(&out);
        (outcome_error.map(|error| format!("{error:#}")), rows)
    }

    /// A graceful close as the WebTransport capsule delivers it: code 0.
    fn graceful_capsule_close() -> SessionError {
        SessionError::WebTransport(web_transport::Error::Session(
            web_transport::quinn::SessionError::WebTransportError(
                web_transport::quinn::WebTransportError::Closed(0, "end of run".to_string()),
            ),
        ))
    }

    /// A graceful close as raw QUIC delivers it when WE closed.
    fn graceful_local_close() -> SessionError {
        SessionError::WebTransport(web_transport::Error::Session(
            web_transport::quinn::SessionError::ConnectionError(
                web_transport::quinn::quinn::ConnectionError::LocallyClosed,
            ),
        ))
    }

    /// (r) THE DEFECT. `Ok(_) => {}` swallowed `Ok(Ok(Err(session_error)))`.
    /// The second-GOAWAY `ProtocolViolation` (`moq-transport`
    /// `session/mod.rs:979`) is the concrete case: fatal when the loop's
    /// `select!` consumed it, silent when shutdown did.
    #[tokio::test]
    async fn a_session_that_failed_before_the_shutdown_join_faults_the_run() {
        let (error, rows) = join_completed_session(
            "s3-join-r1",
            Err(SessionError::ProtocolViolation(
                "received multiple GOAWAY messages".to_string(),
            )),
        )
        .await;
        let error = error.expect("an abnormal session result must fault the run");
        assert!(
            error.contains("S3 session failed at shutdown"),
            "unexpected cause: {error}"
        );
        assert!(
            error.contains("received multiple GOAWAY messages"),
            "the session's own error text must survive: {error}"
        );
        let notes = note_rows(&rows, "s3_session_error_at_shutdown");
        assert_eq!(notes.len(), 1, "one additive note row: {notes:?}");
        // The EXACT row, pinned so the root validator can register it.
        assert_eq!(
            *notes[0],
            serde_json::json!({
                "role": "info",
                "event": "s3_session_error_at_shutdown",
                "detail": "protocol violation: received multiple GOAWAY messages",
            })
        );
        // The panic and timeout branches are untouched by this outcome.
        assert!(note_rows(&rows, "s3_session_join_panic").is_empty());
        assert!(note_rows(&rows, "s3_session_join_timeout").is_empty());
    }

    /// (r) THE PAIRED CONTROL. Same block, same already-finished task, a
    /// GRACEFUL close instead — still normal, no row. Without this, "the
    /// session error failed the run" would not be distinguishable from "any
    /// completed session fails the run", which would break every clean
    /// end-of-run close.
    #[tokio::test]
    async fn a_gracefully_closed_session_at_the_shutdown_join_stays_normal() {
        for (name, ending) in [
            ("s3-join-r2a", graceful_capsule_close()),
            ("s3-join-r2b", graceful_local_close()),
        ] {
            assert!(
                ending.is_graceful_close(),
                "fixture must be graceful: {ending:?}"
            );
            let (error, rows) = join_completed_session(name, Err(ending)).await;
            assert!(error.is_none(), "a graceful close must not fault: {error:?}");
            assert!(note_rows(&rows, "s3_session_error_at_shutdown").is_empty());
            assert!(note_rows(&rows, "s3_session_join_panic").is_empty());
            assert!(note_rows(&rows, "s3_session_join_timeout").is_empty());
        }
    }

    /// (r) A session task that simply returned success is normal, as before.
    #[tokio::test]
    async fn a_session_that_returned_ok_at_the_shutdown_join_stays_normal() {
        let (error, rows) = join_completed_session("s3-join-r3", Ok(())).await;
        assert!(error.is_none(), "Ok(()) must not fault: {error:?}");
        assert!(note_rows(&rows, "s3_session_error_at_shutdown").is_empty());
    }

    /// (r) THE PRE-EXISTING NORMAL PATH, unchanged: a healthy session that is
    /// still running is aborted here, and `is_cancelled()` is NOT a fault.
    #[tokio::test]
    async fn our_own_abort_of_a_live_session_stays_normal() {
        let (logger, out) = shutdown_join_logger("s3-join-r4");
        let mut session_run: tokio::task::JoinHandle<std::result::Result<(), SessionError>> =
            tokio::spawn(async { std::future::pending().await });
        let mut outcome_error: Option<anyhow::Error> = None;
        join_s3_session_at_shutdown(&mut session_run, &logger, &mut outcome_error).await;
        assert!(
            outcome_error.is_none(),
            "our own abort must stay normal: {outcome_error:?}"
        );
        let rows = read_rows(&out);
        assert!(note_rows(&rows, "s3_session_error_at_shutdown").is_empty());
        assert!(note_rows(&rows, "s3_session_join_panic").is_empty());
        assert!(note_rows(&rows, "s3_session_join_timeout").is_empty());
    }

    /// (r) THE PANIC BRANCH, unchanged by the extraction: a task that has
    /// already panicked still faults with the 17th-rework cause and row, and
    /// NOT with the new one.
    #[tokio::test]
    async fn a_panicked_session_at_the_shutdown_join_keeps_the_17th_rework_branch() {
        let (logger, out) = shutdown_join_logger("s3-join-r5");
        let mut session_run: tokio::task::JoinHandle<std::result::Result<(), SessionError>> =
            tokio::spawn(async { panic!("scripted session panic") });
        while !session_run.is_finished() {
            tokio::task::yield_now().await;
        }
        let mut outcome_error: Option<anyhow::Error> = None;
        join_s3_session_at_shutdown(&mut session_run, &logger, &mut outcome_error).await;
        let error = format!("{:#}", outcome_error.expect("a panic must fault the run"));
        assert!(
            error.contains("S3 session task panicked"),
            "unexpected cause: {error}"
        );
        let rows = read_rows(&out);
        assert_eq!(note_rows(&rows, "s3_session_join_panic").len(), 1);
        assert!(note_rows(&rows, "s3_session_error_at_shutdown").is_empty());
    }

    /// (r) FIRST CAUSE WINS: a cause that existed before the join is not
    /// replaced by the session fault, and the note row is still written.
    #[tokio::test]
    async fn an_earlier_cause_still_wins_over_the_session_fault() {
        let (logger, out) = shutdown_join_logger("s3-join-r6");
        let mut session_run = tokio::spawn(async {
            std::result::Result::<(), SessionError>::Err(SessionError::ProtocolViolation(
                "received multiple GOAWAY messages".to_string(),
            ))
        });
        while !session_run.is_finished() {
            tokio::task::yield_now().await;
        }
        let mut outcome_error: Option<anyhow::Error> = Some(anyhow::anyhow!("earlier cause"));
        join_s3_session_at_shutdown(&mut session_run, &logger, &mut outcome_error).await;
        assert_eq!(
            format!("{:#}", outcome_error.expect("still an error")),
            "earlier cause"
        );
        let rows = read_rows(&out);
        assert_eq!(note_rows(&rows, "s3_session_error_at_shutdown").len(), 1);
    }

    /// (r) THE CLASSIFICATION TABLE on the production impl. Every non-graceful
    /// `SessionError` faults; the graceful shapes and `Ok(())` do not.
    #[test]
    fn the_production_session_classification_is_exhaustive_about_graceful() {
        use moq_transport::serve::ServeError;
        assert_eq!(
            std::result::Result::<(), SessionError>::Ok(()).classify_session_end(),
            S3SessionEnd::Normal
        );
        for graceful in [graceful_capsule_close(), graceful_local_close()] {
            assert_eq!(
                std::result::Result::<(), SessionError>::Err(graceful).classify_session_end(),
                S3SessionEnd::Normal
            );
        }
        for fatal in [
            SessionError::ProtocolViolation("x".to_string()),
            SessionError::RoleViolation,
            SessionError::Duplicate,
            SessionError::Internal,
            SessionError::WrongSize,
            SessionError::InvalidRequestId,
            SessionError::TooManyRequests,
            SessionError::InvalidPath("x".to_string()),
            SessionError::Serve(ServeError::Size),
            // A WebTransport error that is NOT a graceful close: a non-zero
            // application close code.
            SessionError::WebTransport(web_transport::Error::Session(
                web_transport::quinn::SessionError::WebTransportError(
                    web_transport::quinn::WebTransportError::Closed(1, "boom".to_string()),
                ),
            )),
            // ... and a transport-level death.
            SessionError::WebTransport(web_transport::Error::Session(
                web_transport::quinn::SessionError::ConnectionError(
                    web_transport::quinn::quinn::ConnectionError::TimedOut,
                ),
            )),
        ] {
            let want = S3SessionEnd::Fault(fatal.to_string());
            assert_eq!(
                std::result::Result::<(), SessionError>::Err(fatal.clone())
                    .classify_session_end(),
                want,
                "{fatal:?} must fault"
            );
        }
    }
}

// ---- Experiment 2 (WP3) receiver boundaries --------------------------------

#[cfg(test)]
mod exp2_receiver_tests {
    use super::*;
    use skew_moq::exp2_playout::Modality;
    use std::path::Path;

    fn tmp(name: &str) -> PathBuf {
        std::env::temp_dir().join(format!("skew-exp2-{name}-{}-{}", std::process::id(), now_us()))
    }

    fn meta_file() -> PathBuf {
        let path = tmp("meta.json");
        std::fs::write(
            &path,
            serde_json::json!({
                "batch_id": "b", "campaign": "L1-R", "condition": "c", "block_id": "k",
                "trajectory_seed": 1, "attempt": 1, "planned_predecessor": null,
                "actual_predecessor": null, "epsilon_output_us": 40000,
                "g_report_us": 1000000, "threshold_profile": "middle", "thresh_pos_ms": 77.0,
                "thresh_neg_ms": -118.0, "threshold_citation_id": "di_luca_2019",
                "threshold_verified": true
            })
            .to_string(),
        )
        .unwrap();
        path
    }

    fn cli(arm: &str, extra: &[&str]) -> Vec<String> {
        let mut v: Vec<String> = [
            "moq_receiver", "--run-id", "t", "--out", "/dev/null", "--s-bytes", "1",
            "--c-mbps", "131.9", "--pc-rate-hz", "30", "--haptic-rate-hz", "90",
            "--payload-mode", "frame", "--representation", "bin", "--chunk-bytes", "178",
            "--reassembly-max-pending-frames", "64", "--reassembly-max-pending-bytes",
            "67108864", "--reassembly-max-age-ms", "2000", "--topology", "relay",
            "--duration-s", "40", "--data-priority-mapping", "moqt-v2", "--arm", arm,
        ]
        .iter()
        .map(|s| s.to_string())
        .collect();
        v.extend(extra.iter().map(|s| s.to_string()));
        v
    }

    fn exp2_flags(meta: &Path, delta_max_us: &str) -> Vec<String> {
        vec![
            "--exp2-out".into(),
            tmp("exp2.jsonl").display().to_string(),
            "--opportunities".into(),
            "/nonexistent/opportunities.exp2.json".into(),
            "--exp2-meta".into(),
            meta.display().to_string(),
            "--batch-id".into(),
            "b".into(),
            "--phase-control".into(),
            "/nonexistent/phase.json".into(),
            "--delta-max-us".into(),
            delta_max_us.into(),
            "--exp2-sender-wire".into(),
            "/nonexistent/sender_wire.jsonl".into(),
        ]
    }

    fn parse(arm: &str, extra: &[String]) -> Args {
        let extra: Vec<&str> = extra.iter().map(String::as_str).collect();
        Args::try_parse_from(cli(arm, &extra)).expect("CLI parses")
    }

    /// `--l2-sink` joins the exp2 recorder for all six exp2 methods (the L2
    /// meta names the arm); without the recorder the exp2 arms stay refused,
    /// and validation never creates the L2 log.
    #[test]
    fn l2_sink_joins_the_exp2_recorder_for_every_exp2_method() {
        let meta = tmp("meta.json");
        let log = tmp("exp2-l2.jsonl");
        let l2: Vec<String> = ["--l2-sink", "null", "--l2-log"]
            .iter()
            .map(|s| s.to_string())
            .chain(std::iter::once(log.display().to_string()))
            .collect();
        let window: Vec<String> = vec!["--l2-report-window-ms".into(), "1500".into()];
        for arm in ["b1", "s1", "s3npa-prime", "p0np", "p0", "p1"] {
            let mut extra = exp2_flags(&meta, "345000");
            extra.extend(l2.clone());
            // exp2: G_report,L2 must be passed explicitly (no default)
            assert!(l2_output_config(&parse(arm, &extra)).is_err(), "{arm} without --l2-report-window-ms");
            extra.extend(window.clone());
            let (path, config) = l2_output_config(&parse(arm, &extra)).unwrap().unwrap();
            assert_eq!(path, log);
            assert_eq!(config.method, arm);
            assert_eq!(config.report_window_us, 1_500_000);
        }
        for arm in ["s3npa-prime", "p0np", "p0", "p1"] {
            assert!(l2_output_config(&parse(arm, &l2)).is_err(), "{arm} without the recorder");
        }
        assert!(!log.exists());
    }

    const S1_OPTS: [&str; 14] = [
        "--d-play-ms", "100", "--startup-timeout-ms", "2000", "--startup-rearm-limit", "1",
        "--late-tolerance-ms", "10", "--buffer-max-objects-per-track", "4096",
        "--buffer-max-span-ms", "3000", "--late-policy", "drop-late",
    ];
    const P1_OPTS: [&str; 8] = [
        "--s3-effect-timeout-ms", "2000", "--s3-initial-retry-limit", "20",
        "--s3-switch-retry-limit", "2", "--s3-producer-shutdown-timeout-ms", "2000",
    ];

    fn strings(values: &[&str]) -> Vec<String> {
        values.iter().map(|s| s.to_string()).collect()
    }

    #[test]
    fn exp2_core_arms_take_t_pc_not_the_frozen_67() {
        let meta = meta_file();
        for arm in ["s3npa-prime", "p0np", "p0", "p1"] {
            let mut extra = strings(&["--pc-delivery-timeout-ms", "345"]);
            extra.extend(exp2_flags(&meta, "345000"));
            if arm == "p1" {
                extra.extend(strings(&P1_OPTS));
            }
            let args = parse(arm, &extra);
            assert!(playout_config(&args).unwrap().is_none(), "{arm}: no S1 scheduler");
            let exp2 = exp2_cli_config(&args).unwrap().expect("exp2 enabled");
            assert_eq!(exp2.t_pc_ms, Some(345));
            assert!(exp2.scientific_eligible);
            assert_eq!(exp2.meta_extra.contains_key("p1_switch_settings"), arm == "p1");
            if arm == "p1" {
                let settings = &exp2.meta_extra["p1_switch_settings"];
                assert_eq!(settings["effect_timeout_ms"], serde_json::json!(2000));
                assert_eq!(settings["initial_retry_limit"], serde_json::json!(20));
                assert_eq!(settings["switch_retry_limit"], serde_json::json!(2));
                assert_eq!(settings["producer_shutdown_timeout_ms"], serde_json::json!(2000));
            }
            // the sender timeout counter sidecar is mandatory for core arms
            let without_wire: Vec<String> = extra
                .iter()
                .cloned()
                .filter(|a| a != "--exp2-sender-wire" && a != "/nonexistent/sender_wire.jsonl")
                .collect();
            assert!(exp2_cli_config(&parse(arm, &without_wire)).is_err(), "{arm}: sender wire");
            assert_eq!(exp2.delta_max_us, 345_000);
            let meta4 = phase4_transport(&args).unwrap();
            assert_eq!(meta4.pc_delivery_timeout_ms, Some(345));
            assert_eq!((meta4.pc_publisher_priority, meta4.haptic_publisher_priority), (1, 0));
            assert_eq!(meta4.pc_subgroup_mapping, "frame-per-subgroup");
            validate_phase4_v5_args(&args).unwrap();
            // T_pc = Δ_max is enforced
            let mut bad = strings(&["--pc-delivery-timeout-ms", "345"]);
            bad.extend(exp2_flags(&meta, "300000"));
            if arm == "p1" {
                bad.extend(strings(&P1_OPTS));
            }
            assert!(exp2_cli_config(&parse(arm, &bad)).is_err(), "{arm}: T_pc != Δ_max");
            // the exp2 options are mandatory for the core arms
            let mut missing = strings(&["--pc-delivery-timeout-ms", "345"]);
            if arm == "p1" {
                missing.extend(strings(&P1_OPTS));
            }
            assert!(exp2_cli_config(&parse(arm, &missing)).is_err(), "{arm}: exp2 options");
            // T_pc itself is required and positive
            assert!(playout_config(&parse(arm, &exp2_flags(&meta, "345000"))).is_err());
            // S1 options and L2 output are refused
            let mut s1 = extra.clone();
            s1.extend(strings(&["--d-play-ms", "100"]));
            assert!(playout_config(&parse(arm, &s1)).is_err(), "{arm}: S1 options");
            let mut render = extra.clone();
            render.push("--render".into());
            assert!(exp2_cli_config(&parse(arm, &render)).is_err(), "{arm}: render");
        }
    }

    #[test]
    fn exp2_stage9_arms_keep_the_frozen_67() {
        for arm in ["s3", "s3r"] {
            let mut with_345 = strings(&S1_OPTS);
            with_345.extend(strings(&["--pc-delivery-timeout-ms", "345"]));
            if arm == "s3r" {
                with_345.extend(strings(&["--tier-schedule", "/x"]));
            }
            assert!(playout_config(&parse(arm, &with_345)).is_err(), "{arm} keeps 67");
            let with_67: Vec<String> = with_345
                .iter()
                .map(|s| if s == "345" { "67".to_string() } else { s.clone() })
                .collect();
            assert!(playout_config(&parse(arm, &with_67)).is_ok(), "{arm} 67 ok");
        }
        let s3np = strings(&["--pc-delivery-timeout-ms", "345"]);
        assert!(playout_config(&parse("s3np", &s3np)).is_err(), "s3np keeps 67");
        // S2 is unchanged (any positive value, no exp2)
        let mut s2 = strings(&S1_OPTS);
        s2.extend(strings(&["--pc-delivery-timeout-ms", "67"]));
        assert!(playout_config(&parse("s2", &s2)).is_ok());
    }

    #[test]
    fn exp2_b1_s1_behaviour_unchanged_and_logging_optional() {
        let meta = meta_file();
        // B1 without exp2: unchanged (no scheduler, PC timeout refused).
        let b1 = parse("b1", &[]);
        assert!(playout_config(&b1).unwrap().is_none());
        assert!(exp2_cli_config(&b1).unwrap().is_none());
        assert!(phase4_transport(&b1).is_none());
        assert!(playout_config(&parse("b1", &strings(&["--pc-delivery-timeout-ms", "345"]))).is_err());
        // B1 with exp2 logging: same playout (none), method B1.
        let b1x = parse("b1", &exp2_flags(&meta, "345000"));
        assert!(playout_config(&b1x).unwrap().is_none());
        let cfg = exp2_cli_config(&b1x).unwrap().unwrap();
        assert_eq!(cfg.method, Exp2Method::B1);
        assert_eq!(cfg.t_pc_ms, None, "contract v4: B1/S1 t_pc_ms is null");
        // S1 with exp2 logging: the identical S1 configuration.
        let s1 = parse("s1", &strings(&S1_OPTS));
        let mut s1x_args = strings(&S1_OPTS);
        s1x_args.extend(exp2_flags(&meta, "345000"));
        let s1x = parse("s1", &s1x_args);
        let (a, b) = (playout_config(&s1).unwrap().unwrap(), playout_config(&s1x).unwrap().unwrap());
        assert_eq!(
            (a.d_play_us, a.startup_timeout_us, a.late_tolerance_us, a.max_objects_per_track, a.max_span_us),
            (b.d_play_us, b.startup_timeout_us, b.late_tolerance_us, b.max_objects_per_track, b.max_span_us)
        );
        assert_eq!(exp2_cli_config(&s1x).unwrap().unwrap().method, Exp2Method::S1);
        assert!(phase4_transport(&s1x).is_none());
        // exp2 is refused on arms that are not exp2 methods
        let mut m1 = strings(&S1_OPTS);
        m1.extend(exp2_flags(&meta, "345000"));
        assert!(exp2_cli_config(&parse("m1", &m1)).is_err());
        // all-or-none
        let mut partial = exp2_flags(&meta, "345000");
        partial.truncate(4);
        assert!(exp2_cli_config(&parse("b1", &partial)).is_err());
    }

    #[test]
    fn exp2_p1_runtime_accepts_only_switch_execution_inputs() {
        let meta = meta_file();
        let mut base = strings(&["--pc-delivery-timeout-ms", "345"]);
        base.extend(exp2_flags(&meta, "345000"));
        assert!(p1_runtime_config(&parse("p1", &base)).is_err(), "effect timeout required");
        let mut ok = base.clone();
        ok.extend(strings(&P1_OPTS));
        let args = parse("p1", &ok);
        let runtime = p1_runtime_config(&args).unwrap().unwrap();
        assert_eq!(runtime.switch.effect_timeout_us, 2_000_000);
        assert_eq!((runtime.initial_retry_limit, runtime.switch_retry_limit), (20, 2));
        assert!(s3_runtime_config(&args).unwrap().is_none(), "no S3 controller for P1");
        let mut controller = ok.clone();
        controller.extend(strings(&["--s3-window-ms", "1000"]));
        assert!(p1_runtime_config(&parse("p1", &controller)).is_err());
        // the switch-execution options stay S3/P1-only
        assert!(s3_runtime_config(&parse("p0", &strings(&P1_OPTS))).is_err());
    }

    #[test]
    fn exp2_p1_next_hop_is_gate_legal_and_converges() {
        use S3State::{HapticCritical, Normal, Recovery};
        let legal = |a: S3State, b: S3State| {
            matches!(
                (a, b),
                (Normal, HapticCritical)
                    | (HapticCritical, Recovery)
                    | (Recovery, Normal)
                    | (Recovery, HapticCritical)
            )
        };
        for applied in [Normal, HapticCritical, Recovery] {
            for desired in [Normal, HapticCritical, Recovery] {
                let mut state = applied;
                for _ in 0..3 {
                    match p1_next_hop(state, desired) {
                        None => break,
                        Some(next) => {
                            assert!(legal(state, next), "{state:?} -> {next:?}");
                            state = next;
                        }
                    }
                }
                assert_eq!(state, desired, "{applied:?} reaches {desired:?}");
            }
        }
        assert_eq!(p1_transition_cause(HapticCritical).as_str(), "saturated_pair_miss");
    }

    #[test]
    fn exp2_p1_target_route_events_are_parked_until_subscribe_ok() {
        // J: while a switch's target SUBSCRIBEs are in flight, only events of
        // the CHANGED target routes are parked; current/old routes flow.
        use skew_moq::s3_controller::TransitionCause;
        let request = SwitchRequest {
            decision_at_us: 1,
            request_at_us: 2,
            from: S3State::Recovery,
            to: S3State::Normal,
            cause: TransitionCause::StableNormal,
            target: skew_moq::s3_switch::Routes {
                pc: Route { name: "pc", generation: 3 },
                haptic: Route { name: "haptic", generation: 2 },
            },
            pc_changed: true,
            haptic_changed: false,
        };
        let ended = |role, route| S3WireEvent::Ended {
            role,
            route,
            end: TrackEnd::Fin,
            detail: String::new(),
            close_code: None,
            source: TerminalSource::Remote,
        };
        assert!(p1_event_on_target(&ended(TrackRole::Pc, Route { name: "pc", generation: 3 }), request));
        assert!(!p1_event_on_target(&ended(TrackRole::Pc, Route { name: "pc-d7", generation: 2 }), request));
        // haptic is unchanged: its (current) route is never parked
        assert!(!p1_event_on_target(&ended(TrackRole::Haptic, Route { name: "haptic", generation: 2 }), request));
        let row = p1_switch_row("requested", &request);
        assert_eq!(row["request_at_us"], serde_json::json!(2));
        assert_eq!(row["pc_route_generation"], serde_json::json!(3));
    }

    #[test]
    fn exp2_phase_arm_is_the_sender_topology_arm() {
        // Gate 6 at the CLI boundary: both ends load the same PhaseControl
        // identity (batch, run, topology arm) and therefore the same t0.
        assert_eq!(exp2_phase_arm(Topology::Direct), "Md");
        assert_eq!(exp2_phase_arm(Topology::Relay), "M");
    }

    #[test]
    fn exp2_s1_dispatch_hook_logs_release_rows() {
        use skew_moq::exp2_recorder::{
            haptic_slot_identity, pc_slot_identity, Exp2RecorderConfig, N_HAPTIC, N_PC,
        };
        let t0 = now_us();
        let ledger = skew_moq::exp2_playout::Exp2OpportunityLedger {
            t0_us: t0,
            pc_pts_us: (0..N_PC as u64).map(|i| pc_slot_identity(i).0).collect(),
            haptic_pts_us: (0..N_HAPTIC as u64).map(|k| haptic_slot_identity(k).0).collect(),
        };
        let path = tmp("s1-exp2.jsonl");
        let file = std::fs::File::create(&path).unwrap();
        let mut recorder = Exp2Recorder::new(
            file,
            Box::new(now_us),
            Exp2RecorderConfig {
                method: Exp2Method::S1,
                run_id: "t".into(),
                ledger,
                delta_max_us: 345_000,
                g_report_us: 1_000_000,
            },
        )
        .unwrap();
        let mut meta = serde_json::Map::new();
        meta.insert("run_id".into(), serde_json::json!("t"));
        meta.insert("method".into(), serde_json::json!("S1"));
        meta.insert("t0_us".into(), serde_json::json!(t0));
        recorder.write_meta(meta).unwrap();
        let shared: Exp2Shared = Arc::new(Mutex::new(Some(recorder)));
        let failures = AtomicU64::new(0);
        let header = pack_header(TRACK_PC, 2, 0, 0, 1, t0, 4);
        let header = unpack_header(&header).unwrap();
        let t_recv = now_us();
        let slot = exp2_drain_admit(&shared, header, t_recv, &failures, None, None);
        assert_eq!(slot, Some((Modality::Pc, 0)));
        let legacy_path = tmp("s1-legacy.jsonl");
        let logger = Arc::new(Mutex::new(
            JsonlLogger::new(
                &legacy_path, "t", "moq", "rx", None, 0.0, 0.0, 0.0, 1, 30, 90, 1, None, None,
                Some("both"), Some(TERM_PROTOCOL_V), None, None, None,
            )
            .unwrap(),
        ));
        let mut stats = PlayoutStats::default();
        let object = PlayoutObject { header, t_recv, bytes: Bytes::from(vec![0u8; 36]) };
        let due = t_recv;
        dispatch_playout_actions(
            vec![PlayoutAction::Release(object)],
            &logger,
            None,
            false,
            false,
            &mut stats,
            &|_| Some(due),
            Some(&shared),
            None,
        )
        .unwrap();
        // without the hook nothing reaches the exp2 ledger (unchanged S1)
        assert_eq!(failures.load(Ordering::Relaxed), 0);
        drop(shared);
        let text = std::fs::read_to_string(&path).unwrap();
        let rows: Vec<serde_json::Value> =
            text.lines().map(|l| serde_json::from_str(l).unwrap()).collect();
        let release: Vec<_> = rows.iter().filter(|r| r["role"] == "release").collect();
        assert_eq!(release.len(), 1);
        assert!(release[0].get("due_us").is_none(), "v4: due only in decision rows");
        assert!(release[0]["t_release_us"].as_u64().unwrap() >= due);
        assert!(release[0]["t_log_arrival_us"].as_u64().unwrap() >= release[0]["t_release_us"].as_u64().unwrap());
        assert_eq!(rows.iter().filter(|r| r["role"] == "rx").count(), 1);
        let _ = std::fs::remove_file(&path);
        let _ = std::fs::remove_file(&legacy_path);
    }

    /// exp2 + L2, static task: `--l2-report-window-ms` must equal the meta
    /// `g_report_us` (both G_report,L2; T_cut = H + G_report,L2); a mismatch
    /// is a recorder error, stamped as the L2 receiver fault when the task
    /// returns it (Codex 155 P2: not at the later main join).
    #[tokio::test]
    async fn exp2_static_task_refuses_a_g_report_mismatch_and_stamps_it_at_once() {
        use skew_moq::exp2_recorder::{canonical_json_bytes, haptic_slot_identity, pc_slot_identity};
        use skew_moq::l2_output::{FakeSinkConfig, L2Config, L2Output, L2SinkKind, L2Sinks};
        let dir = tmp("static-window");
        std::fs::create_dir_all(&dir).unwrap();
        let created = now_us();
        let warmup = created + 300_000;
        let t0 = warmup + 3_000_000;
        let phase = dir.join("phase_control.json");
        std::fs::write(
            &phase,
            format!(
                "{{\"schema_version\":1,\"batch_id\":\"b\",\"run_id\":\"t\",\"arm\":\"M\",\"created_us\":{created},\"warmup_start_us\":{warmup},\"t0_us\":{t0}}}\n"
            ),
        )
        .unwrap();
        let pc: Vec<serde_json::Value> = (0..1200u64)
            .map(|i| {
                let (pts, e) = pc_slot_identity(i);
                serde_json::json!({"i": i, "pts_us": pts, "event_id": e, "ref_us": t0 + pts})
            })
            .collect();
        let hap: Vec<serde_json::Value> = (0..3600u64)
            .map(|k| {
                let (pts, e) = haptic_slot_identity(k);
                serde_json::json!({"k": k, "pts_us": pts, "event_id": e,
                    "anchor_i": if k % 3 == 0 { serde_json::json!(k / 3) } else { serde_json::Value::Null }})
            })
            .collect();
        let ledger = dir.join("opportunities.exp2.json");
        std::fs::write(
            &ledger,
            canonical_json_bytes(&serde_json::json!({"contract": skew_moq::exp2_recorder::EXP2_CONTRACT_VERSION,
                "run_id": "t", "t0_us": t0, "pc": pc, "haptic": hap})),
        )
        .unwrap();
        let meta = dir.join("meta.json");
        std::fs::write(
            &meta,
            serde_json::json!({"batch_id": "b", "campaign": "L1-R", "condition": "c",
                "block_id": "k", "trajectory_seed": 1, "attempt": 1,
                "planned_predecessor": null, "actual_predecessor": null,
                "epsilon_output_us": 40000, "g_report_us": 1000000,
                "threshold_profile": "middle", "thresh_pos_ms": 77.0, "thresh_neg_ms": -118.0,
                "threshold_citation_id": "di_luca_2019", "threshold_verified": true})
            .to_string(),
        )
        .unwrap();
        let flags: Vec<String> = [
            ("--exp2-out", dir.join("exp2.jsonl")),
            ("--opportunities", ledger),
            ("--exp2-meta", meta),
            ("--phase-control", phase),
        ]
        .into_iter()
        .flat_map(|(f, p)| [f.to_string(), p.display().to_string()])
        .chain(["--batch-id".into(), "b".into(), "--delta-max-us".into(), "345000".into()])
        .collect();
        let args = parse("b1", &flags);
        let cli = Arc::new(exp2_cli_config(&args).unwrap().unwrap());
        let l2_path = dir.join("l2.jsonl");
        let output = L2Output::start(
            &l2_path,
            L2Config {
                run_id: "t".into(),
                method: "b1".into(),
                sinks: L2Sinks::both(L2SinkKind::Fake),
                fake: Some(FakeSinkConfig::offsets(0, 0)),
                alsa: None,
                wayland: None,
                queue_capacity: 8,
                row_capacity: 64,
                report_window_us: 2_000_000,
                max_tracked_objects: 64,
            },
        )
        .unwrap();
        let logger = Arc::new(Mutex::new(
            JsonlLogger::new(
                &dir.join("rx.jsonl"), "t", "moq", "rx", None, 0.0, 0.0, 0.0, 1, 30, 90, 1, None,
                None, Some("both"), Some(TERM_PROTOCOL_V), None, None, None,
            )
            .unwrap(),
        ));
        let shared: Exp2Shared = Arc::new(Mutex::new(None));
        let result = run_exp2_static_task(
            cli,
            shared.clone(),
            None,
            Arc::new(AtomicBool::new(false)),
            logger,
            Some(output.submitter()),
            Some(output.fault_stamp()),
            Some(2_000_000),
            None,
        )
        .await;
        let returned = now_us();
        let error = format!("{:#}", result.expect_err("G_report mismatch"));
        assert!(error.contains("--l2-report-window-ms"), "{error}");
        assert!(shared.lock().unwrap().is_none(), "the recorder never went live");
        tokio::time::sleep(Duration::from_millis(20)).await;
        note_l2_fault(Some(&output), || "main join fallback".into());
        let summary = output.finish().unwrap();
        let (t, cause) = summary.receiver_fault.expect("a receiver fault");
        assert!(t <= returned, "stamped when the task returned the error");
        assert!(cause.starts_with("exp2 recorder failed:"), "{cause}");
        std::fs::remove_dir_all(&dir).ok();
    }

    /// Experiment 2 + L2, static path (drain admit -> recorder -> L2 link):
    /// B1 submits at its admission with `t_release == t_recv`; S1 submits only
    /// through the recorder's release row — the dispatch's 1-D hook is off
    /// (`l2 = None`, as `l2_release_hook` is in exp2 mode) — and an S1 drop
    /// is never submitted. Every submit equals an exp2 release row.
    #[test]
    fn exp2_static_l2_link_b1_and_s1_submit_the_release_rows() {
        use skew_moq::exp2_recorder::{
            haptic_slot_identity, pc_slot_identity, Exp2L2Payload, Exp2RecorderConfig, N_HAPTIC,
            N_PC,
        };
        use skew_moq::l2_output::{FakeSinkConfig, L2Config, L2Output, L2SinkKind, L2Sinks};
        for method in [Exp2Method::B1, Exp2Method::S1] {
            let t0 = now_us();
            let ledger = skew_moq::exp2_playout::Exp2OpportunityLedger {
                t0_us: t0,
                pc_pts_us: (0..N_PC as u64).map(|i| pc_slot_identity(i).0).collect(),
                haptic_pts_us: (0..N_HAPTIC as u64).map(|k| haptic_slot_identity(k).0).collect(),
            };
            let path = tmp("static-l2-exp2.jsonl");
            let mut recorder = Exp2Recorder::new(
                std::fs::File::create(&path).unwrap(),
                Box::new(now_us),
                Exp2RecorderConfig {
                    method,
                    run_id: "t".into(),
                    ledger,
                    delta_max_us: 345_000,
                    g_report_us: 1_000_000,
                },
            )
            .unwrap();
            let mut meta = serde_json::Map::new();
            meta.insert("run_id".into(), serde_json::json!("t"));
            meta.insert("method".into(), serde_json::json!(method.label()));
            meta.insert("t0_us".into(), serde_json::json!(t0));
            recorder.write_meta(meta).unwrap();
            let l2_path = tmp("static-l2.jsonl");
            let output = L2Output::start(
                &l2_path,
                L2Config {
                    run_id: "t".into(),
                    method: if method == Exp2Method::B1 { "b1" } else { "s1" }.into(),
                    sinks: L2Sinks::both(L2SinkKind::Fake),
                    fake: Some(FakeSinkConfig::offsets(1_000, 2_000)),
                    alsa: None,
                    wayland: None,
                    queue_capacity: 64,
                    row_capacity: 4_096,
                    report_window_us: 200_000,
                    max_tracked_objects: 4_096,
                },
            )
            .unwrap();
            recorder.attach_l2(output.submitter()).unwrap();
            let shared: Exp2Shared = Arc::new(Mutex::new(Some(recorder)));
            let failures = AtomicU64::new(0);
            let object = |i: u32| {
                let raw = pack_header(TRACK_PC, 2, i, pc_slot_identity(i as u64).0, i + 1, t0, 4);
                let header = unpack_header(&raw).unwrap();
                let mut bytes = raw.to_vec();
                bytes.extend_from_slice(&[7u8; 4]);
                (header, Bytes::from(bytes))
            };
            let t_recv = now_us();
            let mut objects = Vec::new();
            for i in 0..2u32 {
                let (header, bytes) = object(i);
                let payload = Exp2L2Payload { bytes: bytes.clone(), wire_track: None };
                let slot = exp2_drain_admit(&shared, header, t_recv, &failures, Some(payload), None);
                assert_eq!(slot, Some((Modality::Pc, i)));
                objects.push(PlayoutObject { header, t_recv, bytes });
            }
            let legacy_path = tmp("static-l2-legacy.jsonl");
            if method == Exp2Method::S1 {
                let logger = Arc::new(Mutex::new(
                    JsonlLogger::new(
                        &legacy_path, "t", "moq", "rx", None, 0.0, 0.0, 0.0, 1, 30, 90, 1, None,
                        None, Some("both"), Some(TERM_PROTOCOL_V), None, None, None,
                    )
                    .unwrap(),
                ));
                let mut stats = PlayoutStats::default();
                let drop = objects.pop().unwrap();
                let release = objects.pop().unwrap();
                dispatch_playout_actions(
                    vec![
                        PlayoutAction::Release(release),
                        PlayoutAction::Drop { object: drop, reason: "late", had_epoch: true },
                    ],
                    &logger,
                    None,
                    false,
                    false,
                    &mut stats,
                    &|_| Some(t_recv),
                    Some(&shared),
                    None, // exp2 mode: the recorder submits
                )
                .unwrap();
            }
            assert_eq!(failures.load(Ordering::Relaxed), 0);
            let link = shared.lock().unwrap().as_mut().unwrap().detach_l2().unwrap();
            drop(shared);
            let summary = output.finish().unwrap();
            let read = |p: &PathBuf| -> Vec<serde_json::Value> {
                std::fs::read_to_string(p).unwrap().lines().map(|l| serde_json::from_str(l).unwrap()).collect()
            };
            let exp2_rows = read(&path);
            let l2_rows = read(&l2_path);
            let key = |r: &serde_json::Value| {
                (r["seq"].as_u64().unwrap(), r["pts_us"].as_u64().unwrap(), r["event_id"].as_u64().unwrap(), r["t_release_us"].as_u64().unwrap())
            };
            let releases: Vec<_> = exp2_rows.iter().filter(|r| r["role"] == "release").map(key).collect();
            let submits: Vec<_> = l2_rows.iter().filter(|r| r["role"] == "submit").map(key).collect();
            let expected = if method == Exp2Method::B1 { 2 } else { 1 };
            assert_eq!(releases.len(), expected, "{method:?}");
            assert_eq!(submits, releases, "{method:?}: one submit per exp2 release row");
            if method == Exp2Method::B1 {
                assert!(releases.iter().all(|k| k.3 == t_recv), "B1 release := t_recv");
            }
            assert_eq!((link.submit_attempted, link.submit_accepted, link.missing_payload), (expected as u64, expected as u64, 0));
            assert_eq!(link.held_at_detach, 2 - expected as u64 - u64::from(method == Exp2Method::S1));
            assert!(summary.integrity_ok(L2Sinks::both(L2SinkKind::Fake)), "{summary:?}");
            for p in [&path, &l2_path, &legacy_path] {
                let _ = std::fs::remove_file(p);
            }
        }
    }
}

// ---- 1-D M1: L2 output stage hooks (device-free) ---------------------------
#[cfg(test)]
mod l2_hook_tests {
    use super::*;
    use skew_moq::l2_output::{FakeSinkConfig, L2Config, L2Output, L2SinkKind};

    fn tmp(name: &str) -> PathBuf {
        std::env::temp_dir().join(format!("skew-l2hook-{}-{}-{name}.jsonl", std::process::id(), now_us()))
    }

    fn rx_logger(path: &std::path::Path) -> Arc<Mutex<JsonlLogger>> {
        Arc::new(Mutex::new(
            JsonlLogger::new(
                path, "l2-hook", "moq", "rx", None, 0.0, 0.0, 0.0, 1, 30, 90, 1, None, None,
                Some("both"), Some(TERM_PROTOCOL_V), None, None, None,
            )
            .unwrap(),
        ))
    }

    fn fake_output(path: &std::path::Path, pc: u64, haptic: u64) -> L2Output {
        L2Output::start(
            path,
            L2Config {
                run_id: "l2-hook".into(),
                method: "s1".into(),
                sinks: skew_moq::l2_output::L2Sinks::both(L2SinkKind::Fake),
                fake: Some(FakeSinkConfig::offsets(pc, haptic)),
                alsa: None,
                wayland: None,
                queue_capacity: 64,
                row_capacity: 1024,
                report_window_us: 200_000,
                max_tracked_objects: 1024,
            },
        )
        .unwrap()
    }

    fn object(track_id: u8, tier: u16, seq: u32, pts_us: u64, event_id: u32, t_recv: u64) -> PlayoutObject {
        let header = unpack_header(&pack_header(track_id, tier, seq, pts_us, event_id, t_recv, 4)).unwrap();
        PlayoutObject { header, t_recv, bytes: Bytes::from(vec![0u8; HDR + 4]) }
    }

    /// Codex 155 P2: the S1 scheduler's error is stamped AT the error by the
    /// independent fault stamp, both with the 1-D submit hook (unchanged) and
    /// with exp2's hook off (`l2 = None`); the later main-join fallback never
    /// becomes the first cause. Error injected: a poisoned exp2 recorder.
    #[tokio::test]
    async fn s1_scheduler_error_is_stamped_at_the_error_with_or_without_the_submit_hook() {
        for with_hook in [false, true] {
            let path = tmp("s1-fault-stamp");
            let output = fake_output(&path, 0, 0);
            let logger = rx_logger(&tmp("s1-fault-stamp-rx"));
            let shared: Exp2Shared = Arc::new(Mutex::new(None));
            let poison = shared.clone();
            let _ = std::thread::spawn(move || {
                let _guard = poison.lock().unwrap();
                panic!("injected recorder poison (test)");
            })
            .join();
            let (tx, rx) = mpsc::channel(4);
            tx.send(object(TRACK_PC, 2, 0, 0, 1, now_us())).await.unwrap();
            drop(tx);
            let config = PlayoutConfig {
                d_play_us: 100_000,
                startup_timeout_us: 1_000_000,
                startup_rearm_limit: 1,
                late_tolerance_us: 10_000,
                max_objects_per_track: 10,
                max_span_us: 1_000_000,
                late_policy: skew_moq::playout::LatePolicy::DropLate,
            };
            let before = now_us();
            let result = run_playout_scheduler(
                config, rx, logger, None, false, false, Some(shared),
                with_hook.then(|| output.submitter()),
                Some(output.fault_stamp()),
            )
            .await;
            let returned = now_us();
            assert!(result.is_err(), "the poisoned recorder fails the scheduler");
            assert!(output.receiver_fault_noted(), "hook={with_hook}: stamped by the task");
            tokio::time::sleep(Duration::from_millis(20)).await;
            note_l2_fault(Some(&output), || "main join fallback".into());
            let summary = output.finish().unwrap();
            let (t, cause) = summary.receiver_fault.expect("a receiver fault");
            assert!(before <= t && t <= returned, "hook={with_hook}: fault at the error, not the join");
            assert!(cause.contains("S1 scheduler failed"), "{cause}");
            let _ = std::fs::remove_file(&path);
        }
    }

    /// Release, release, drop. `t_recv` is far in the future so
    /// `action_time = now.max(t_recv) = t_recv` and the rx rows are
    /// deterministic, which is what makes a byte comparison meaningful.
    fn actions(base: u64) -> Vec<PlayoutAction> {
        vec![
            PlayoutAction::Release(object(TRACK_PC, 2, 0, 0, 1, base)),
            PlayoutAction::Release(object(TRACK_HAPTIC, 0, 0, 0, 1, base + 1)),
            PlayoutAction::Drop {
                object: object(TRACK_PC, 2, 1, 33_333, 2, base + 2),
                reason: skew_moq::playout::DROP_LATE,
                had_epoch: true,
            },
        ]
    }

    fn run_dispatch(
        rx_path: &std::path::Path,
        acts: Vec<PlayoutAction>,
        l2: Option<&skew_moq::l2_output::L2Submitter>,
    ) {
        let logger = rx_logger(rx_path);
        let mut stats = PlayoutStats::default();
        dispatch_playout_actions(
            acts, &logger, None, false, false, &mut stats,
            &|a| Some(a.object().t_recv), None, l2,
        )
        .unwrap();
        assert_eq!((stats.released, stats.dropped), (2, 1));
    }

    fn rows(path: &std::path::Path) -> Vec<serde_json::Value> {
        std::fs::read_to_string(path).unwrap().lines().map(|l| serde_json::from_str(l).unwrap()).collect()
    }

    fn ident(r: &serde_json::Value) -> String {
        format!("{}/{}/{}/{}/{}", r["track"], r["tier"], r["seq"], r["pts_us"], r["event_id"])
    }

    /// (a) The hook changes nothing in the rx log: the same actions dispatched
    /// with and without an L2 submitter produce byte-identical rx JSONL.
    #[test]
    fn the_rx_log_is_byte_identical_with_and_without_the_l2_hook() {
        let base = now_us() + 3_600_000_000;
        let (a, b, l2_path) = (tmp("rx-none"), tmp("rx-fake"), tmp("l2-a"));
        run_dispatch(&a, actions(base), None);
        let output = fake_output(&l2_path, 0, 0);
        run_dispatch(&b, actions(base), Some(&output.submitter()));
        output.finish().unwrap();
        let (ta, tb) = (std::fs::read(&a).unwrap(), std::fs::read(&b).unwrap());
        assert!(!ta.is_empty());
        assert_eq!(ta, tb, "rx log must not depend on the L2 hook");
        for p in [&a, &b, &l2_path] {
            let _ = std::fs::remove_file(p);
        }
    }

    /// (b)(c)(d) S1-family release point: one submit + one output per RELEASE,
    /// nothing for the drop, identity and `t_release` equal to the release row,
    /// sentinel last.
    #[test]
    fn s1_dispatch_submits_each_release_once_with_the_release_identity() {
        let (rx_path, l2_path) = (tmp("rx-s1"), tmp("l2-s1"));
        let output = fake_output(&l2_path, 1_000, 300);
        run_dispatch(&rx_path, actions(now_us()), Some(&output.submitter()));
        let summary = output.finish().unwrap();
        assert_eq!((summary.submitted, summary.output, summary.submitted_unresolved), (2, 2, 0));
        let rx = rows(&rx_path);
        let l2 = rows(&l2_path);
        assert_eq!(l2.last().unwrap()["role"], "instrumentation_end");
        let releases: Vec<_> = rx.iter().filter(|r| r["role"] == "release").collect();
        assert_eq!(releases.len(), 2);
        for rel in &releases {
            let s: Vec<_> = l2.iter().filter(|r| r["role"] == "submit" && ident(r) == ident(rel)).collect();
            let o: Vec<_> = l2.iter().filter(|r| r["role"] == "output" && ident(r) == ident(rel)).collect();
            assert_eq!((s.len(), o.len()), (1, 1), "{}", ident(rel));
            assert_eq!(s[0]["t_release_us"], rel["t_release"]);
            assert_eq!(o[0]["t_release_us"], rel["t_release"]);
            assert_eq!(s[0]["run_id"], "l2-hook");
            assert!(s[0].get("wire_track").is_none(), "no route fields outside S3");
        }
        let dropped = rx.iter().find(|r| r["role"] == "drop").unwrap();
        assert!(l2.iter().all(|r| ident(r) != ident(dropped)), "scheduler drops are not submitted");
        for p in [&rx_path, &l2_path] {
            let _ = std::fs::remove_file(p);
        }
    }

    /// The B1 hook maps the rx header verbatim (B1's rx row is its release).
    #[test]
    fn b1_release_hook_carries_the_header_identity_and_rx_time() {
        let l2_path = tmp("l2-b1");
        let output = fake_output(&l2_path, 0, 0);
        let o = object(TRACK_HAPTIC, 0, 7, 77_777, 8, now_us());
        submit_l2_release(&output.submitter(), &o.header, o.t_recv, None, &o.bytes);
        output.finish().unwrap();
        let l2 = rows(&l2_path);
        let s = l2.iter().find(|r| r["role"] == "submit").unwrap();
        assert_eq!(
            (s["track"].as_str(), s["tier"].as_u64(), s["seq"].as_u64(), s["pts_us"].as_u64(), s["event_id"].as_u64()),
            (Some("haptic"), Some(0), Some(7), Some(77_777), Some(8))
        );
        assert_eq!(s["t_release_us"].as_u64(), Some(o.t_recv));
        let _ = std::fs::remove_file(&l2_path);
    }

    fn b1_cli(extra: &[&str]) -> std::result::Result<Args, clap::Error> {
        let mut cli: Vec<String> = [
            "moq_receiver", "--run-id", "t", "--out", "/tmp/skew-l2-unused-rx.jsonl", "--s-bytes", "1",
            "--pc-rate-hz", "30", "--haptic-rate-hz", "90", "--payload-mode", "frame",
            "--representation", "bin", "--chunk-bytes", "178",
            "--reassembly-max-pending-frames", "64", "--reassembly-max-pending-bytes",
            "67108864", "--reassembly-max-age-ms", "2000", "--topology", "relay",
            "--duration-s", "1",
        ]
        .iter()
        .map(|s| s.to_string())
        .collect();
        cli.extend(extra.iter().map(|s| s.to_string()));
        Args::try_parse_from(cli)
    }

    #[test]
    fn l2_sink_defaults_to_none_and_none_constructs_nothing() {
        let args = b1_cli(&[]).unwrap();
        assert_eq!(args.l2_sink, L2SinkArg::None);
        assert!(l2_output_config(&args).unwrap().is_none());
        // Any other L2 option without a sink is refused, not ignored.
        for extra in [
            &["--l2-log", "/tmp/x.jsonl"][..],
            &["--l2-fake-pc-offset-us", "1"][..],
            &["--l2-queue-capacity", "4"][..],
            &["--l2-report-window-ms", "4"][..],
        ] {
            assert!(l2_output_config(&b1_cli(extra).unwrap()).is_err(), "{extra:?}");
        }
    }

    #[test]
    fn l2_options_are_validated_before_any_log_opens() {
        let fresh = tmp("cli-fresh");
        let fresh_s = fresh.display().to_string();
        let ok = b1_cli(&[
            "--l2-sink", "fake", "--l2-log", &fresh_s,
            "--l2-fake-pc-offset-us", "1000", "--l2-fake-haptic-offset-us", "200",
        ])
        .unwrap();
        let (path, config) = l2_output_config(&ok).unwrap().unwrap();
        assert_eq!(path, fresh);
        assert_eq!(config.method, "b1");
        assert_eq!(config.queue_capacity, L2_DEFAULT_QUEUE_CAPACITY);
        assert_eq!(config.report_window_us, L2_DEFAULT_REPORT_WINDOW_MS * 1_000);
        assert_eq!(config.max_tracked_objects, L2_MAX_TRACKED_OBJECTS);
        let null = b1_cli(&["--l2-sink", "null", "--l2-log", &fresh_s]).unwrap();
        assert!(l2_output_config(&null).unwrap().is_some());
        let refused: &[&[&str]] = &[
            // no log path
            &["--l2-sink", "null"],
            // fake without offsets
            &["--l2-sink", "fake", "--l2-log", &fresh_s],
            // fake offsets on the null sink
            &["--l2-sink", "null", "--l2-log", &fresh_s, "--l2-fake-pc-offset-us", "1"],
            // same path as the rx log
            &["--l2-sink", "null", "--l2-log", "/tmp/skew-l2-unused-rx.jsonl"],
            // Stage A bridge
            &["--l2-sink", "null", "--l2-log", &fresh_s, "--render"],
            // not a 1-D method
            &["--l2-sink", "null", "--l2-log", &fresh_s, "--arm", "s3np"],
            &["--l2-sink", "null", "--l2-log", &fresh_s, "--arm", "m1"],
            &["--l2-sink", "null", "--l2-log", &fresh_s, "--arm", "s2eq"],
            &["--l2-sink", "null", "--l2-log", &fresh_s, "--arm", "p0"],
            // zero queue
            &["--l2-sink", "null", "--l2-log", &fresh_s, "--l2-queue-capacity", "0"],
        ];
        for extra in refused {
            let args = b1_cli(extra).unwrap();
            assert!(l2_output_config(&args).is_err(), "{extra:?}");
        }
        assert!(!fresh.exists(), "validation never creates the L2 log");
    }

    /// v1.2 per-track sinks (1-D §11-7 M2 work order (1)): `--l2-sink`
    /// accepts one kind for both tracks or `pc=<kind>,haptic=<kind>` in any
    /// order; malformed specs are refused by the CLI parser itself.
    #[test]
    fn per_track_l2_sinks_parse_and_validate() {
        use skew_moq::l2_output::L2Sinks;
        let fresh = tmp("cli-per-track");
        let fresh_s = fresh.display().to_string();
        for (spec, pc, haptic) in [
            ("null", L2SinkKind::Null, L2SinkKind::Null),
            ("fake", L2SinkKind::Fake, L2SinkKind::Fake),
            ("pc=fake,haptic=null", L2SinkKind::Fake, L2SinkKind::Null),
            ("haptic=fake,pc=null", L2SinkKind::Null, L2SinkKind::Fake),
        ] {
            let args = b1_cli(&[
                "--l2-sink", spec, "--l2-log", &fresh_s,
                "--l2-fake-pc-offset-us", "1000", "--l2-fake-haptic-offset-us", "200",
            ]);
            let sinks = L2Sinks { pc, haptic };
            if pc == L2SinkKind::Null && haptic == L2SinkKind::Null {
                // Fake offsets are refused without a fake track.
                assert!(l2_output_config(&args.unwrap()).is_err(), "{spec}");
                let args = b1_cli(&["--l2-sink", spec, "--l2-log", &fresh_s]).unwrap();
                assert_eq!(args.l2_sink, L2SinkArg::Sinks(sinks));
                let (_, config) = l2_output_config(&args).unwrap().unwrap();
                assert_eq!(config.sinks, sinks);
                assert!(config.fake.is_none());
                continue;
            }
            let args = args.unwrap();
            assert_eq!(args.l2_sink, L2SinkArg::Sinks(sinks), "{spec}");
            let (_, config) = l2_output_config(&args).unwrap().unwrap();
            assert_eq!(config.sinks, sinks, "{spec}");
            assert!(!config.device_output(), "{spec}: null/fake is never a device output");
            let fake = config.fake.expect("a fake track records both offsets");
            assert_eq!((fake.pc_offset_us, fake.haptic_offset_us), (1000, 200));
        }
        // A fake track without its offsets is refused.
        let args = b1_cli(&["--l2-sink", "pc=fake,haptic=null", "--l2-log", &fresh_s]).unwrap();
        assert!(l2_output_config(&args).is_err());
        // Bare `alsa` is not a both-tracks kind.
        assert!(b1_cli(&["--l2-sink", "alsa", "--l2-log", &fresh_s]).is_err());
        // Malformed specs never parse.
        for spec in [
            "pc=fake", "haptic=fake", "pc=fake,haptic=null,pc=null", "pc=alsa,haptic=null",
            "pc=fake,haptic=wayland", "wayland", "pc=fake,haptic=bogus", "video=fake,haptic=null",
            "pc=fake;haptic=null", "", "pc=,haptic=null", "fake,null",
        ] {
            assert!(b1_cli(&["--l2-sink", spec, "--l2-log", &fresh_s]).is_err(), "{spec:?}");
        }
        assert!(!fresh.exists(), "validation never creates the L2 log");
    }

    /// M2: `haptic=alsa` builds the device sink configuration (defaults
    /// recorded, provisional) WITHOUT opening anything — this test never
    /// starts the stage, so no device or library is touched. Every
    /// `--l2-alsa-*` option is refused unless the haptic sink is alsa.
    #[test]
    fn haptic_alsa_config_is_built_and_alsa_options_are_refused_elsewhere() {
        use skew_moq::l2_output::{AlsaBackend, L2Modality, L2Sinks};
        let fresh = tmp("cli-alsa");
        let fresh_s = fresh.display().to_string();
        let args = b1_cli(&[
            "--l2-sink", "pc=fake,haptic=alsa", "--l2-log", &fresh_s,
            "--l2-fake-pc-offset-us", "1000", "--l2-fake-haptic-offset-us", "200",
        ])
        .unwrap();
        let (_, config) = l2_output_config(&args).unwrap().unwrap();
        assert_eq!(config.sinks, L2Sinks { pc: L2SinkKind::Fake, haptic: L2SinkKind::Alsa });
        let alsa = config.alsa.as_ref().expect("the ALSA sink configuration");
        match &alsa.backend {
            AlsaBackend::Device { name } => assert_eq!(name, "hw:1,0"),
            other => panic!("{other:?}"),
        }
        let p = alsa.placement;
        assert_eq!(
            (p.period_frames, p.buffer_frames, p.target_fill_frames, p.prefill_frames, p.queue_limit_frames),
            (256, 2_048, 512, 512, 48_000)
        );
        assert_eq!(alsa.status_interval_us, 1_000);
        assert!(config.device_output_of(L2Modality::Haptic));
        assert!(!config.device_output(), "PC is fake: the file is test-only");
        // Explicit values are taken as given; null PC needs no fake offsets.
        let args = b1_cli(&[
            "--l2-sink", "haptic=alsa,pc=null", "--l2-log", &fresh_s, "--l2-alsa-device", "hw:2,0",
            "--l2-alsa-period-frames", "512", "--l2-alsa-buffer-frames", "4096",
            "--l2-alsa-target-fill-frames", "1024", "--l2-alsa-prefill-frames", "1024",
            "--l2-alsa-queue-frames", "9600", "--l2-alsa-status-interval-us", "500",
        ])
        .unwrap();
        let (_, config) = l2_output_config(&args).unwrap().unwrap();
        let alsa = config.alsa.unwrap();
        assert!(matches!(&alsa.backend, AlsaBackend::Device { name } if name == "hw:2,0"));
        assert_eq!((alsa.placement.period_frames, alsa.placement.buffer_frames), (512, 4_096));
        assert_eq!((alsa.placement.queue_limit_frames, alsa.status_interval_us), (9_600, 500));
        assert!(config.fake.is_none());
        // Refused: ALSA options without the ALSA sink (also with none), an
        // unsafe placement, and alsa on the PC track.
        for extra in [
            &["--l2-alsa-device", "hw:1,0"][..],
            &["--l2-sink", "pc=null,haptic=null", "--l2-log", &fresh_s, "--l2-alsa-device", "hw:1,0"][..],
            &["--l2-sink", "fake", "--l2-log", &fresh_s, "--l2-fake-pc-offset-us", "1",
              "--l2-fake-haptic-offset-us", "1", "--l2-alsa-queue-frames", "100"][..],
            &["--l2-sink", "pc=null,haptic=alsa", "--l2-log", &fresh_s, "--l2-alsa-buffer-frames", "600"][..],
            &["--l2-sink", "pc=null,haptic=alsa", "--l2-log", &fresh_s, "--l2-alsa-status-interval-us", "0"][..],
            &["--l2-sink", "pc=null,haptic=alsa", "--l2-log", &fresh_s, "--l2-alsa-device", ""][..],
        ] {
            let args = b1_cli(extra).unwrap();
            assert!(l2_output_config(&args).is_err(), "{extra:?}");
        }
        assert!(b1_cli(&["--l2-sink", "pc=alsa,haptic=alsa", "--l2-log", &fresh_s]).is_err());
        assert!(!fresh.exists(), "validation never creates the L2 log");
    }

    /// Experiment 3 sink mode A: `--l2-alsa-latency-bound-frames` sets
    /// `PlacementConfig::latency_bound_frames` (absent = None = the
    /// unbounded sink, every other default unchanged); a bound outside
    /// 534..=Q, or the flag without `haptic=alsa`, is refused before any log
    /// is opened.
    #[test]
    fn the_latency_bound_flag_is_optional_validated_and_alsa_only() {
        let fresh = tmp("cli-alsa-latency-bound");
        let fresh_s = fresh.display().to_string();
        let base = ["--l2-sink", "pc=fake,haptic=alsa", "--l2-log", &fresh_s,
                    "--l2-fake-pc-offset-us", "1000", "--l2-fake-haptic-offset-us", "200"];
        let (_, config) = l2_output_config(&b1_cli(&base).unwrap()).unwrap().unwrap();
        let p = config.alsa.unwrap().placement;
        assert_eq!(p.latency_bound_frames, None, "off unless asked");
        assert_eq!(
            (p.period_frames, p.buffer_frames, p.target_fill_frames, p.prefill_frames, p.queue_limit_frames),
            (256, 2_048, 512, 512, 48_000)
        );
        let with = |extra: &[&str]| {
            let mut argv: Vec<&str> = base.to_vec();
            argv.extend_from_slice(extra);
            b1_cli(&argv).unwrap()
        };
        let (_, config) = l2_output_config(&with(&["--l2-alsa-latency-bound-frames", "1068"])).unwrap().unwrap();
        assert_eq!(config.alsa.unwrap().placement.latency_bound_frames, Some(1_068));
        for bad in [&["--l2-alsa-latency-bound-frames", "533"][..],
                    &["--l2-alsa-latency-bound-frames", "48001"][..],
                    &["--l2-alsa-queue-frames", "1000", "--l2-alsa-latency-bound-frames", "1068"][..]] {
            assert!(l2_output_config(&with(bad)).is_err(), "{bad:?}");
        }
        let elsewhere = b1_cli(&["--l2-sink", "pc=null,haptic=null", "--l2-log", &fresh_s,
                                 "--l2-alsa-latency-bound-frames", "1068"]).unwrap();
        assert!(l2_output_config(&elsewhere).is_err());
        let none = b1_cli(&["--l2-alsa-latency-bound-frames", "1068"]).unwrap();
        assert!(l2_output_config(&none).is_err());
        assert!(!fresh.exists(), "validation never creates the L2 log");
    }

    /// The ALSA base argv of the placement tests (`pc=fake,haptic=alsa`).
    fn placement_argv<'a>(l2_log: &'a str, extra: &[&'a str]) -> Vec<&'a str> {
        let mut argv = vec!["--l2-sink", "pc=fake,haptic=alsa", "--l2-log", l2_log,
                            "--l2-fake-pc-offset-us", "1000", "--l2-fake-haptic-offset-us", "200"];
        argv.extend_from_slice(extra);
        argv
    }

    /// Registration §2-1: the aligned argv of conditions B, D, F.
    const ALIGNED_ARGV: [&str; 6] = [
        "--l2-alsa-placement", "aligned", "--l2-alsa-align-offset-us", "21093", "--l2-alsa-write-ahead-frames", "512",
    ];

    /// Experiment 4 (contract §3, registration §2-1): `--l2-alsa-placement`
    /// and its aligned-only values map to `PlacementMode`; every other ALSA
    /// value keeps its default. Absent = legacy (`PlacementMode::None`, L2
    /// v1.7): the experiment-2 argv (no flag) and the experiment-3 sink-A
    /// argv (`--l2-alsa-latency-bound-frames` only) build exactly the
    /// configuration they built before the flags existed.
    #[test]
    fn the_placement_flags_map_to_the_placement_mode() {
        use skew_moq::l2_haptic::{PlacementConfig, PlacementMode};
        use skew_moq::l2_output::{L2_SCHEMA, L2_SCHEMA_V1_8};
        let fresh = tmp("cli-alsa-placement");
        let fresh_s = fresh.display().to_string();
        let built = |extra: &[&str]| -> (PlacementConfig, &'static str) {
            let (path, config) = l2_output_config(&b1_cli(&placement_argv(&fresh_s, extra)).unwrap()).unwrap().unwrap();
            assert_eq!(path, fresh);
            (config.alsa.as_ref().unwrap().placement, config.l2_schema())
        };
        let legacy = |latency_bound_frames| PlacementConfig {
            period_frames: 256,
            buffer_frames: 2_048,
            target_fill_frames: 512,
            prefill_frames: 512,
            queue_limit_frames: 48_000,
            latency_bound_frames,
            mode: PlacementMode::None,
        };
        assert_eq!(built(&[]), (legacy(None), L2_SCHEMA), "experiment 2");
        assert_eq!(built(&["--l2-alsa-latency-bound-frames", "1068"]), (legacy(Some(1_068)), L2_SCHEMA), "experiment 3 sink A");
        assert_eq!(
            built(&["--l2-alsa-placement", "fifo"]),
            (PlacementConfig { mode: PlacementMode::Fifo, ..legacy(None) }, L2_SCHEMA_V1_8),
            "experiment 4 FIFO (A, C, E)"
        );
        assert_eq!(
            built(&ALIGNED_ARGV),
            (
                PlacementConfig {
                    mode: PlacementMode::Aligned { align_offset_us: 21_093, write_ahead_frames: 512 },
                    ..legacy(None)
                },
                L2_SCHEMA_V1_8
            ),
            "experiment 4 aligned (B, D, F)"
        );
        // Any flag order; the ends of the ranges validate accepts (c = 0,
        // W = 1, W = buffer - period = 1,792).
        for (c, w) in [("0", "1"), ("21093", "1792")] {
            let (p, schema) = built(&["--l2-alsa-write-ahead-frames", w, "--l2-alsa-align-offset-us", c, "--l2-alsa-placement", "aligned"]);
            let want = PlacementMode::Aligned { align_offset_us: c.parse().unwrap(), write_ahead_frames: w.parse().unwrap() };
            assert_eq!((p.mode, schema), (want, L2_SCHEMA_V1_8));
        }
        assert!(!fresh.exists(), "validation never creates the L2 log");
    }

    /// Experiment 4 (contract §3): refused before any log is opened — c or
    /// W without `aligned` (alone or with `fifo`); `aligned` without both;
    /// any placement flag with `--l2-alsa-latency-bound-frames`; values
    /// `PlacementConfig::validate` refuses; a value clap cannot parse; and
    /// every placement flag without the ALSA haptic sink (as the latency
    /// bound).
    #[test]
    fn the_placement_flags_are_refused_outside_their_combinations() {
        let fresh = tmp("cli-alsa-placement-refused");
        let fresh_s = fresh.display().to_string();
        let refused = |extra: &[&str]| -> String {
            let args = b1_cli(&placement_argv(&fresh_s, extra)).unwrap_or_else(|e| panic!("{extra:?}: {e}"));
            match l2_output_config(&args) {
                Ok(_) => panic!("{extra:?} accepted"),
                Err(error) => format!("{error:#}"),
            }
        };
        let (c, w) = (["--l2-alsa-align-offset-us", "21093"], ["--l2-alsa-write-ahead-frames", "512"]);
        let cw = [c, w].concat();
        let fifo = ["--l2-alsa-placement", "fifo"];
        let aligned = ["--l2-alsa-placement", "aligned"];
        for extra in [c.to_vec(), w.to_vec(), cw.clone(), [&fifo[..], &c].concat(), [&fifo[..], &w].concat(), [&fifo[..], &cw].concat()] {
            let error = refused(&extra);
            assert!(error.contains("require --l2-alsa-placement aligned"), "{extra:?}: {error}");
        }
        for (extra, missing) in [
            (aligned.to_vec(), "--l2-alsa-align-offset-us"),
            ([&aligned[..], &w].concat(), "--l2-alsa-align-offset-us"),
            ([&aligned[..], &c].concat(), "--l2-alsa-write-ahead-frames"),
        ] {
            let error = refused(&extra);
            assert!(error.contains(&format!("requires {missing}")), "{extra:?}: {error}");
        }
        let bound = ["--l2-alsa-latency-bound-frames", "1068"];
        for extra in [[&fifo[..], &bound].concat(), [&ALIGNED_ARGV[..], &bound].concat(), [&c[..], &bound].concat(), [&w[..], &bound].concat()] {
            let error = refused(&extra);
            assert!(error.contains("must not be combined"), "{extra:?}: {error}");
        }
        for (extra, says) in [
            (vec!["--l2-alsa-placement", "aligned", "--l2-alsa-align-offset-us=-1", "--l2-alsa-write-ahead-frames", "512"], "must be >= 0"),
            ([&aligned[..], &c, &["--l2-alsa-write-ahead-frames", "0"]].concat(), "aligned write-ahead W"),
            ([&aligned[..], &c, &["--l2-alsa-write-ahead-frames", "1793"]].concat(), "aligned write-ahead W"),
            ([&aligned[..], &c, &["--l2-alsa-write-ahead-frames", "18446744073709551615"]].concat(), "aligned write-ahead W"),
            // The bound follows the buffer: 1,024 - 256 = 768 < 769.
            ([&aligned[..], &c, &["--l2-alsa-write-ahead-frames", "769", "--l2-alsa-buffer-frames", "1024"]].concat(), "aligned write-ahead W"),
        ] {
            let error = refused(&extra);
            assert!(error.contains(says), "{extra:?}: {error}");
        }
        // clap refuses what it cannot parse.
        for extra in [
            &["--l2-alsa-placement", "FIFO"][..],
            &["--l2-alsa-placement", "none"][..],
            &["--l2-alsa-placement", "legacy"][..],
            &["--l2-alsa-placement", ""][..],
            &["--l2-alsa-placement", "aligned", "--l2-alsa-align-offset-us", "1.5", "--l2-alsa-write-ahead-frames", "512"][..],
            &["--l2-alsa-placement", "aligned", "--l2-alsa-align-offset-us", "21093", "--l2-alsa-write-ahead-frames=-1"][..],
        ] {
            assert!(b1_cli(&placement_argv(&fresh_s, extra)).is_err(), "{extra:?}");
        }
        // Without the ALSA haptic sink (another sink, or none at all).
        for extra in [&fifo[..], &ALIGNED_ARGV[..], &c[..], &w[..]] {
            for sink in [&["--l2-sink", "pc=null,haptic=null", "--l2-log", &fresh_s][..],
                         &["--l2-sink", "fake", "--l2-log", &fresh_s, "--l2-fake-pc-offset-us", "1",
                           "--l2-fake-haptic-offset-us", "1"][..]] {
                let args = b1_cli(&[sink, extra].concat()).unwrap();
                let error = format!("{:#}", l2_output_config(&args).err().expect("refused"));
                assert!(error.contains("--l2-alsa-* options require --l2-sink pc=<kind>,haptic=alsa"), "{extra:?}: {error}");
            }
            let error = format!("{:#}", l2_output_config(&b1_cli(extra).unwrap()).err().expect("refused"));
            assert!(error.contains("require an --l2-sink other than none"), "{extra:?}: {error}");
        }
        assert!(!fresh.exists(), "validation never creates the L2 log");
    }

    /// Experiment 4 (contract §2-1, registration §2-1): the receiver-built
    /// configuration writes the v1.8 L2 meta for `fifo` (c and W null) and
    /// `aligned` (c, W, the R2 policy and the aligned row_queue_overflow
    /// text), and the unchanged v1.7 meta without the flag (no placement
    /// key). `latency_bound_frames` is null in all three. The device backend
    /// is swapped for the simulated stream with the same period and buffer:
    /// no device is opened, nothing is submitted.
    #[test]
    fn the_receiver_built_placement_config_writes_the_v1_8_meta() {
        use skew_moq::l2_haptic::SimPcmConfig;
        use skew_moq::l2_output::{
            AlsaBackend, ALIGNED_PLACEMENT_POLICY, ALIGNED_ROW_QUEUE_OVERFLOW_SEMANTICS, L2_SCHEMA, L2_SCHEMA_V1_8,
        };
        use serde_json::Value;
        let cases: [(&[&str], &str, Option<&str>, Value, Value); 3] = [
            (&[], L2_SCHEMA, None, Value::Null, Value::Null),
            (&["--l2-alsa-placement", "fifo"], L2_SCHEMA_V1_8, Some("fifo"), Value::Null, Value::Null),
            (&ALIGNED_ARGV, L2_SCHEMA_V1_8, Some("aligned"), 21_093.into(), 512.into()),
        ];
        let mut row_queue_overflow = Vec::new();
        for (extra, schema, placement, c, w) in cases {
            let path = tmp("placement-meta");
            let path_s = path.display().to_string();
            let (l2_path, mut config) = l2_output_config(&b1_cli(&placement_argv(&path_s, extra)).unwrap()).unwrap().unwrap();
            let alsa = config.alsa.as_mut().unwrap();
            assert!(matches!(alsa.backend, AlsaBackend::Device { .. }));
            alsa.backend = AlsaBackend::Simulated(SimPcmConfig::new(alsa.placement.period_frames, alsa.placement.buffer_frames));
            let output = L2Output::start(&l2_path, config).unwrap();
            let _ = output.finish();
            let meta: Value = serde_json::from_str(std::fs::read_to_string(&l2_path).unwrap().lines().next().unwrap()).unwrap();
            let _ = std::fs::remove_file(&l2_path);
            assert_eq!((meta["role"].as_str(), meta["l2_schema"].as_str(), meta["method"].as_str()), (Some("meta"), Some(schema), Some("b1")));
            let a = meta["alsa"].as_object().unwrap();
            assert_eq!(a["latency_bound_frames"], Value::Null);
            assert_eq!((a["period_frames"].as_u64(), a["buffer_frames"].as_u64(), a["queue_limit_frames"].as_u64()), (Some(256), Some(2_048), Some(48_000)));
            match placement {
                None => {
                    for key in ["placement", "align_offset_us", "write_ahead_frames"] {
                        assert!(!a.contains_key(key), "legacy meta has no {key}");
                    }
                }
                Some(placement) => {
                    assert_eq!(a["placement"], placement);
                    assert_eq!((&a["align_offset_us"], &a["write_ahead_frames"]), (&c, &w));
                }
            }
            assert_eq!(a.get("placement_policy") == Some(&Value::from(ALIGNED_PLACEMENT_POLICY)), placement == Some("aligned"));
            row_queue_overflow.push(meta["failure_time_semantics"]["row_queue_overflow"].clone());
        }
        assert_eq!(row_queue_overflow[1], row_queue_overflow[0], "fifo keeps the legacy text");
        assert_eq!(row_queue_overflow[2], ALIGNED_ROW_QUEUE_OVERFLOW_SEMANTICS);
    }

    /// Contract §2-7 (Task E2): the `L2_DEVICE_START_FAILURE` line `main`
    /// prints for a receiver-built configuration names its l2_schema: v1.8
    /// with `--l2-alsa-placement fifo|aligned`, v1.7 without. The simulated
    /// stream refuses to start; no device is opened and no meta row written.
    #[test]
    fn the_device_start_failure_line_names_the_configuration_l2_schema() {
        use skew_moq::l2_haptic::{SimFault, SimPcmConfig};
        use skew_moq::l2_output::{AlsaBackend, L2DeviceStartFailure, L2_DEVICE_START_FAILURE_PREFIX, L2_SCHEMA, L2_SCHEMA_V1_8};
        for (extra, schema) in [
            (&[][..], L2_SCHEMA),
            (&["--l2-alsa-placement", "fifo"][..], L2_SCHEMA_V1_8),
            (&ALIGNED_ARGV[..], L2_SCHEMA_V1_8),
        ] {
            let path = tmp("placement-start-failure");
            let path_s = path.display().to_string();
            let (l2_path, mut config) = l2_output_config(&b1_cli(&placement_argv(&path_s, extra)).unwrap()).unwrap().unwrap();
            let alsa = config.alsa.as_mut().unwrap();
            let mut sim = SimPcmConfig::new(alsa.placement.period_frames, alsa.placement.buffer_frames);
            sim.faults = vec![SimFault::StartError];
            alsa.backend = AlsaBackend::Simulated(sim);
            let error = L2Output::start(&l2_path, config).err().expect("refused");
            let stamped = stamp_l2_start_point(error, "before_session");
            let typed = stamped.downcast_ref::<L2DeviceStartFailure>().expect("still typed");
            let line = format!("{} {}", L2_DEVICE_START_FAILURE_PREFIX, typed.to_json());
            let json: serde_json::Value = serde_json::from_str(line.strip_prefix("L2_DEVICE_START_FAILURE ").unwrap()).unwrap();
            assert_eq!((json["status"].as_str(), json["l2_schema"].as_str()), (Some("device_start_failure"), Some(schema)), "{extra:?}");
            assert_eq!((json["track"].as_str(), json["sink"].as_str(), json["stage"].as_str()), (Some("haptic"), Some("alsa"), Some("start")));
            assert_eq!(json["receiver_start_point"], "before_session");
            assert_eq!(std::fs::read(&l2_path).unwrap(), b"", "no meta row");
            let _ = std::fs::remove_file(&l2_path);
        }
    }

    /// M3: `pc=wayland` builds the PC Wayland sink configuration WITHOUT
    /// connecting to any display (this test never starts the stage): the
    /// display backend, the representation from `--representation`, the
    /// tiers meta depth scales (read only, sha256 recorded) and the buffer
    /// count. `pc=wayland,haptic=alsa` is the all-device configuration.
    /// Every `--l2-wayland-*` option is refused unless the PC sink is wayland.
    #[test]
    fn pc_wayland_config_is_built_without_connecting_and_wayland_options_are_refused_elsewhere() {
        use skew_moq::l2_output::{L2Modality, L2Sinks, WaylandBackendKind};
        use skew_moq::l2_pc::PcRepresentation;
        let fresh = tmp("cli-wayland");
        let fresh_s = fresh.display().to_string();
        let tiers = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("../../../datasets/tiers_s3/tiers_meta.json");
        let tiers_s = tiers.display().to_string();
        let args = b1_cli(&[
            "--l2-sink", "pc=wayland,haptic=alsa", "--l2-log", &fresh_s, "--l2-wayland-tiers-meta", &tiers_s,
        ])
        .unwrap();
        let (_, config) = l2_output_config(&args).unwrap().unwrap();
        assert_eq!(config.sinks, L2Sinks { pc: L2SinkKind::Wayland, haptic: L2SinkKind::Alsa });
        let wayland = config.wayland.as_ref().expect("the Wayland sink configuration");
        assert!(matches!(wayland.backend, WaylandBackendKind::Display));
        assert_eq!(wayland.representation, PcRepresentation::Bin);
        assert_eq!(wayland.buffers, 4);
        assert_eq!(wayland.tiers.depth_scale(2), Some(4));
        assert_eq!(wayland.tiers.depth_scale(3), Some(8));
        assert_eq!(wayland.tiers.depth_scale(4), Some(16));
        assert_eq!(wayland.tiers.sha256.len(), 64);
        assert!(wayland.diagnostics.is_none(), "the receiver never writes the probe diagnostics");
        assert!(config.device_output_of(L2Modality::Pc));
        assert!(config.device_output(), "display + ALSA device: the campaign configuration");
        // Draco: the representation axis selects the decoder.
        let mut cli: Vec<String> = [
            "moq_receiver", "--run-id", "t", "--out", "/tmp/skew-l2-unused-rx.jsonl", "--s-bytes", "1",
            "--pc-rate-hz", "30", "--haptic-rate-hz", "90", "--payload-mode", "frame",
            "--representation", "draco", "--chunk-bytes", "178",
            "--reassembly-max-pending-frames", "64", "--reassembly-max-pending-bytes",
            "67108864", "--reassembly-max-age-ms", "2000", "--topology", "relay",
            "--duration-s", "1", "--l2-sink", "pc=wayland,haptic=null", "--l2-log",
        ]
        .iter()
        .map(|s| s.to_string())
        .collect();
        cli.extend([fresh_s.clone(), "--l2-wayland-tiers-meta".into(), tiers_s.clone(), "--l2-wayland-buffers".into(), "3".into()]);
        let (_, config) = l2_output_config(&Args::try_parse_from(cli).unwrap()).unwrap().unwrap();
        let wayland = config.wayland.clone().unwrap();
        assert_eq!(wayland.representation, PcRepresentation::Draco);
        assert_eq!(wayland.buffers, 3);
        assert!(!config.device_output_of(L2Modality::Haptic) && !config.device_output());
        // Refused: no tiers meta, a tiers meta of another schema, a missing
        // file, too few buffers, Wayland options without the Wayland sink.
        let other_schema = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("../../../datasets/tiers/tiers_meta.json");
        let other_s = other_schema.display().to_string();
        for extra in [
            &["--l2-sink", "pc=wayland,haptic=null", "--l2-log", &fresh_s][..],
            &["--l2-sink", "pc=wayland,haptic=null", "--l2-log", &fresh_s, "--l2-wayland-tiers-meta", &other_s][..],
            &["--l2-sink", "pc=wayland,haptic=null", "--l2-log", &fresh_s, "--l2-wayland-tiers-meta", "/nonexistent/tiers_meta.json"][..],
            &["--l2-sink", "pc=wayland,haptic=null", "--l2-log", &fresh_s, "--l2-wayland-tiers-meta", &tiers_s, "--l2-wayland-buffers", "1"][..],
            &["--l2-wayland-tiers-meta", &tiers_s][..],
            &["--l2-sink", "pc=null,haptic=null", "--l2-log", &fresh_s, "--l2-wayland-buffers", "4"][..],
        ] {
            let args = b1_cli(extra).unwrap();
            assert!(l2_output_config(&args).is_err(), "{extra:?}");
        }
        assert!(b1_cli(&["--l2-sink", "pc=null,haptic=wayland", "--l2-log", &fresh_s]).is_err());
        assert!(!fresh.exists(), "validation never creates the L2 log");
    }

    /// Codex 112 P2-3: a device start failure leaves the receiver as a
    /// typed error stamped with where the stage was started, and `main`
    /// prints `L2_DEVICE_START_FAILURE {json}` from it (never parsed text).
    /// Other errors pass unchanged. (No device is opened here.)
    #[test]
    fn a_device_start_failure_is_stamped_with_the_start_point() {
        use skew_moq::l2_output::{L2DeviceStartFailure, L2_DEVICE_START_FAILURE_PREFIX};
        let failure = L2DeviceStartFailure {
            l2_schema: skew_moq::l2_output::L2_SCHEMA,
            track: "pc",
            sink: "wayland",
            stage: "startup_present",
            timed_out: true,
            ready_timeout_fired: false,
            lane_exited: true,
            detail: "timed out".into(),
            torn_down: None,
            receiver_start_point: None,
        };
        let stamped = stamp_l2_start_point(anyhow::Error::new(failure), "before_session");
        let typed = stamped.downcast_ref::<L2DeviceStartFailure>().expect("still typed");
        assert_eq!(typed.receiver_start_point, Some("before_session"));
        let line = format!("{} {}", L2_DEVICE_START_FAILURE_PREFIX, typed.to_json());
        let json: serde_json::Value = serde_json::from_str(line.strip_prefix("L2_DEVICE_START_FAILURE ").unwrap()).unwrap();
        assert_eq!(json["status"], "device_start_failure");
        assert_eq!((json["track"].as_str(), json["stage"].as_str()), (Some("pc"), Some("startup_present")));
        assert_eq!((json["timed_out"].as_bool(), json["lane_exited"].as_bool()), (Some(true), Some(true)));
        assert_eq!(json["receiver_start_point"], "before_session");
        assert_eq!(skew_moq::EXIT_L2_DEVICE_START_FAILED, 10);
        let other = stamp_l2_start_point(anyhow::anyhow!("not a device"), "before_session");
        assert!(other.downcast_ref::<L2DeviceStartFailure>().is_none());
        assert_eq!(format!("{other}"), "not a device");
    }

    /// F2: an existing L2 path (regular file, symlink to the rx log, dangling
    /// symlink) is refused before any log is opened, and by the start helper
    /// after the rx log is open; the existing bytes are never touched.
    #[test]
    fn an_existing_or_aliased_l2_path_is_refused_and_left_unchanged() {
        use sha2::{Digest, Sha256};
        let rx_path = tmp("alias-rx");
        let logger = rx_logger(&rx_path);
        logger.lock().unwrap().try_log_info("\"event\":\"probe\"").unwrap();
        let rx_before = std::fs::read(&rx_path).unwrap();
        let existing = tmp("alias-existing");
        std::fs::write(&existing, b"earlier evidence\n").unwrap();
        let existing_digest = Sha256::digest(std::fs::read(&existing).unwrap());
        let symlink = tmp("alias-symlink");
        std::os::unix::fs::symlink(&rx_path, &symlink).unwrap();
        let dangling = tmp("alias-dangling");
        std::os::unix::fs::symlink(tmp("alias-nowhere"), &dangling).unwrap();
        for path in [&existing, &symlink, &dangling] {
            let p = path.display().to_string();
            let args = b1_cli(&["--l2-sink", "null", "--l2-log", &p]).unwrap();
            assert!(l2_output_config(&args).is_err(), "{p}");
            assert!(start_l2_output(&args, &logger).is_err(), "{p}");
        }
        assert_eq!(std::fs::read(&rx_path).unwrap(), rx_before, "rx bytes unchanged");
        assert_eq!(Sha256::digest(std::fs::read(&existing).unwrap()), existing_digest);
        // A fresh path starts, is a different file from the open rx log, and
        // the rx log is untouched by it.
        let fresh = tmp("alias-fresh");
        let p = fresh.display().to_string();
        let args = b1_cli(&["--l2-sink", "null", "--l2-log", &p]).unwrap();
        let output = start_l2_output(&args, &logger).unwrap().unwrap();
        let rx_identity = logger.lock().unwrap().file_identity().unwrap();
        assert_ne!(output.file_identity(), rx_identity);
        assert!(ensure_l2_distinct_from_rx(rx_identity, rx_identity).is_err());
        output.finish().unwrap();
        assert_eq!(std::fs::read(&rx_path).unwrap(), rx_before);
        for p in [&rx_path, &existing, &symlink, &dangling, &fresh] {
            let _ = std::fs::remove_file(p);
        }
    }

    /// An L2 fake stage whose terminals never come back: a submission is an
    /// unresolved integrity failure OCCURRING at its own `t_submit_us`.
    /// Which of the three reception outcomes `wait_rx_end` returned.
    fn drained_index(d: &Drained) -> usize {
        match d {
            Drained::Ends(_) => 0,
            Drained::SessionArm(_) => 1,
            Drained::Timeout => 2,
        }
    }

    /// Codex 156a P2 (ported to the production wait): with all three
    /// historical branches ready, each wins about 1/3 of 12,000 runs — in
    /// every mode without the hand-over (the verbatim three-branch
    /// `select!`), with a pending hand-over, and with a hand-over that is
    /// ready too (it is served, then the same three-branch wait decides).
    #[tokio::test]
    async fn wait_rx_end_keeps_the_three_branch_tie_distribution() {
        let logger = rx_logger(&tmp("tie-rx"));
        let mut l2_output: Option<L2Output> = None;
        // A deadline already processed by the timer driver: its sleep is
        // ready on the first poll (a deadline of "now" is not).
        tokio::time::sleep(Duration::from_millis(20)).await;
        let deadline = tokio::time::Instant::now() - Duration::from_millis(10);
        for mode in ["no_handover", "pending_handover", "ready_handover"] {
            let mut counts = [0usize; 3];
            let mut keep = Vec::new();
            for _ in 0..12_000 {
                let mut session = std::future::ready(());
                let mut handoff = match mode {
                    "no_handover" => None,
                    _ => {
                        let (tx, rx) = tokio::sync::oneshot::channel::<Exp2L2Cut>();
                        if mode == "ready_handover" {
                            tx.send(Exp2L2Cut { t_cut_us: 1, detached_at_us: 1 }).unwrap();
                        } else {
                            keep.push(tx);
                        }
                        Some(Exp2CutHandoff { rx: Some(rx), rule: L2CloseRule::Exp2 })
                    }
                };
                let d = wait_rx_end(
                    std::future::ready(Vec::new()),
                    &mut session,
                    deadline,
                    &mut l2_output,
                    handoff.as_mut(),
                    &logger,
                )
                .await;
                counts[drained_index(&d)] += 1;
            }
            println!("wait_rx_end ties ({mode}): drains/session/timeout = {counts:?}");
            for c in counts {
                assert!((3_600..=4_400).contains(&c), "{mode}: {counts:?} is not 1/3 each");
            }
        }
    }

    /// Codex 156a P2 (inverted): the reception wait ends first (drains
    /// done, session still running), the recorder seals afterwards and sends
    /// the cut while main waits for the task — the cut is applied there, so
    /// the L2 close deadline is T_cut, not the relative fallback. Also when
    /// the cut is sent in the task's very last poll.
    #[tokio::test]
    async fn exp2_cut_after_the_reception_wait_is_still_applied() {
        for last_poll in [false, true] {
            let path = tmp("early-drain");
            let mut l2_output = Some(fake_output(&path, 0, 0));
            let logger = rx_logger(&tmp("early-drain-rx"));
            let (tx, rx) = tokio::sync::oneshot::channel::<Exp2L2Cut>();
            let mut handoff = Some(Exp2CutHandoff { rx: Some(rx), rule: L2CloseRule::Exp2 });
            let mut session_run = tokio::spawn(std::future::pending::<()>());
            let deadline = tokio::time::Instant::now() + Duration::from_secs(2);
            let drained = wait_rx_end(
                std::future::ready(Vec::new()),
                &mut session_run,
                deadline,
                &mut l2_output,
                handoff.as_mut(),
                &logger,
            )
            .await;
            assert!(matches!(drained, Drained::Ends(_)));
            assert!(!l2_output.as_ref().unwrap().close_started(), "no cut yet");
            let cut = Exp2L2Cut { t_cut_us: now_us() + 100_000, detached_at_us: now_us() };
            let mut task = tokio::spawn(async move {
                if !last_poll {
                    tokio::time::sleep(Duration::from_millis(30)).await;
                }
                tx.send(cut).unwrap();
                if !last_poll {
                    tokio::time::sleep(Duration::from_millis(30)).await;
                }
                Ok::<(), anyhow::Error>(())
            });
            let result = wait_exp2_task(&mut task, deadline, &mut l2_output, handoff.as_mut(), &logger).await;
            assert!(matches!(result, Ok(Ok(Ok(())))));
            assert!(handoff.as_ref().unwrap().rx.is_none(), "the hand-over resolved");
            assert!(l2_output.as_ref().unwrap().close_started(), "last_poll={last_poll}");
            assert!(!exp2_l2_require_close_at_cut(true, l2_output.as_ref()));
            let summary = l2_output.take().unwrap().finish().unwrap();
            assert_eq!(summary.close_deadline_us, Some(cut.t_cut_us), "last_poll={last_poll}");
            assert!(summary.receiver_fault.is_none());
            session_run.abort();
            let _ = session_run.await;
            let _ = std::fs::remove_file(&path);
        }
    }

    /// Fail closed: a SEALED run that reaches the L2 finish without its T_cut
    /// close is a receiver fault; an unsealed run keeps the relative
    /// fallback without one.
    #[test]
    fn sealed_run_without_the_cut_close_is_a_receiver_fault() {
        for sealed in [false, true] {
            let path = tmp("sealed-no-close");
            let output = fake_output(&path, 0, 0);
            assert_eq!(exp2_l2_require_close_at_cut(sealed, Some(&output)), sealed);
            assert_eq!(output.receiver_fault_noted(), sealed);
            let summary = output.finish().unwrap();
            assert_eq!(summary.receiver_fault.is_some(), sealed);
            assert_eq!(summary.close_deadline_us, Some(summary.finish_start_us.unwrap() + 200_000), "relative fallback");
            let _ = std::fs::remove_file(&path);
        }
        assert!(!exp2_l2_require_close_at_cut(true, None), "inert without L2");
    }

    // ------------------------------------------- §7-1 calibration receiver

    /// Stage-2 E4: the calibration declaration carries the same generation
    /// tags as the exp2 meta (experiment 4: exp4-contract-v1, exp4-v1).
    #[test]
    fn calibration_meta_carries_the_generation_tags() {
        let log = tmp("cal-meta-tags").display().to_string();
        let args = cal_cli(&[], &log).unwrap();
        let cal = validate_receiver(&args).unwrap().unwrap();
        let row: serde_json::Value = serde_json::from_str(&format!("{{{}}}", cal_meta_body(&cal))).unwrap();
        assert_eq!(row["event"], "cal_meta");
        assert_eq!(row["contract"], "exp4-contract-v1");
        assert_eq!(row["metric_schema_version"], "exp4-v1");
        assert_eq!(row["contract"], skew_moq::exp2_recorder::EXP2_CONTRACT_VERSION);
        assert_eq!(row["metric_schema_version"], skew_moq::exp2_recorder::EXP2_METRIC_SCHEMA_VERSION);
    }

    /// Codex 158a P2 (inverted): two equal-due objects already queued in
    /// the ingress channel, the scheduler waking ~1 ms after the due — both
    /// are admitted before the release, so the tie order holds (PC first).
    #[tokio::test]
    async fn calibration_queued_ingress_keeps_the_pc_first_tie_codex158a() {
        use skew_moq::cal_playout::{CalConfig, CalPlan, CalScheduler};
        use skew_moq::exp2_recorder::{haptic_slot_identity, pc_slot_identity};
        let rx_path = tmp("cal-tie-rx");
        let l2_path = tmp("cal-tie-l2");
        let logger = rx_logger(&rx_path);
        let mut output = Some(fake_output(&l2_path, 0, 0));
        let due = now_us() - 1_000;
        let d_cal_us = 400_000;
        let t0_us = due - pc_slot_identity(1199).0 - d_cal_us;
        let sched = CalScheduler::new(CalConfig { t0_us, d_cal_us }, CalPlan::registered()).unwrap();
        let t_cut = sched.h_cal_us() + 200_000;
        let (tx, rx) = mpsc::channel(8);
        for (track, tier, seq, (pts, event)) in [
            (TRACK_HAPTIC, 0, 3597, haptic_slot_identity(3597)),
            (TRACK_PC, 2, 1199, pc_slot_identity(1199)),
        ] {
            tx.send(object(track, tier, seq, pts, event, due - 100)).await.unwrap();
        }
        drop(tx);
        let (cut_tx, cut_rx) = tokio::sync::oneshot::channel();
        let report = cal_run_schedule(sched, t_cut, rx, logger.clone(), output.as_ref().unwrap().submitter(), cut_tx, Arc::new(AtomicBool::new(false))).await.unwrap();
        let mut handoff = Exp2CutHandoff { rx: Some(cut_rx), rule: L2CloseRule::Calibration };
        handoff.poll_now(&mut output, &logger);
        finish_l2_output(output.take().unwrap()).await.unwrap();
        let rx_rows = rows(&rx_path);
        let releases: Vec<_> = rx_rows.iter().filter(|r| r["event"] == "cal_release").collect();
        let order: Vec<_> = releases.iter().map(|r| r["track"].as_str().unwrap()).collect();
        assert_eq!(order, vec!["pc", "haptic"], "PC first among the admitted equal-due objects");
        assert_eq!(releases[0]["due_us"], releases[1]["due_us"]);
        assert_eq!(report.stats.late, 0);
        let _ = std::fs::remove_file(&rx_path);
        let _ = std::fs::remove_file(&l2_path);
    }

    /// The rule's scope: an on-time object that reaches the scheduler only
    /// after an equal-due object was released (still in the drain hand-off
    /// at that release) is released at once on arrival — after it, with its
    /// lateness recorded, never late, never reordered.
    #[tokio::test]
    async fn calibration_handoff_after_the_release_is_outside_the_tie_rule() {
        use skew_moq::cal_playout::{CalConfig, CalPlan, CalScheduler};
        use skew_moq::exp2_recorder::{haptic_slot_identity, pc_slot_identity};
        let rx_path = tmp("cal-handoff-rx");
        let l2_path = tmp("cal-handoff-l2");
        let logger = rx_logger(&rx_path);
        let mut output = Some(fake_output(&l2_path, 0, 0));
        let due = now_us() + 40_000;
        let d_cal_us = 400_000;
        let t0_us = due - pc_slot_identity(1199).0 - d_cal_us;
        let sched = CalScheduler::new(CalConfig { t0_us, d_cal_us }, CalPlan::registered()).unwrap();
        let t_cut = sched.h_cal_us() + 200_000;
        let (tx, rx) = mpsc::channel(8);
        let (cut_tx, cut_rx) = tokio::sync::oneshot::channel();
        let task = tokio::spawn(cal_run_schedule(sched, t_cut, rx, logger.clone(), output.as_ref().unwrap().submitter(), cut_tx, Arc::new(AtomicBool::new(false))));
        let (pts, event) = haptic_slot_identity(3597);
        tx.send(object(TRACK_HAPTIC, 0, 3597, pts, event, now_us())).await.unwrap();
        tokio::time::sleep(Duration::from_millis(80)).await; // the haptic due passed: released
        let (pts, event) = pc_slot_identity(1199);
        tx.send(object(TRACK_PC, 2, 1199, pts, event, due - 100)).await.unwrap();
        drop(tx);
        let report = task.await.unwrap().unwrap();
        let mut handoff = Exp2CutHandoff { rx: Some(cut_rx), rule: L2CloseRule::Calibration };
        handoff.poll_now(&mut output, &logger);
        finish_l2_output(output.take().unwrap()).await.unwrap();
        let rx_rows = rows(&rx_path);
        let releases: Vec<_> = rx_rows.iter().filter(|r| r["event"] == "cal_release").collect();
        let order: Vec<_> = releases.iter().map(|r| r["track"].as_str().unwrap()).collect();
        assert_eq!(order, vec!["haptic", "pc"], "the late hand-off is outside the tie order");
        assert_eq!(report.stats.late, 0, "t_recv <= due: on time");
        let pc = releases[1];
        let lateness = pc["t_release_us"].as_u64().unwrap() - pc["due_us"].as_u64().unwrap();
        assert!(lateness >= 30_000, "its hand-off delay is recorded as release lateness ({lateness} us)");
        assert!(report.max_release_lateness_us >= lateness);
        let meta_rule = skew_moq::cal_playout::CAL_RELEASE_TIE_RULE;
        assert!(meta_rule.contains("admitted to the scheduler") && meta_rule.contains("hand-off"));
        let _ = std::fs::remove_file(&rx_path);
        let _ = std::fs::remove_file(&l2_path);
    }



    /// A calibration receiver CLI from `(flag, value)` pairs (`""` = a bare
    /// flag); `None` drops a flag of the registered shape, so a test can
    /// remove or replace any input without duplicating it.
    fn cal_cli(changes: &[(&str, Option<&str>)], l2_log: &str) -> std::result::Result<Args, clap::Error> {
        let mut pairs: Vec<(String, String)> = [
            ("--run-id", "t"), ("--out", "/tmp/skew-cal-unused-rx.jsonl"), ("--s-bytes", "1"),
            ("--pc-rate-hz", "30"), ("--haptic-rate-hz", "90"), ("--payload-mode", "frame"),
            ("--representation", "bin"), ("--chunk-bytes", "178"),
            ("--reassembly-max-pending-frames", "64"), ("--reassembly-max-pending-bytes", "67108864"),
            ("--reassembly-max-age-ms", "2000"), ("--topology", "direct"), ("--listen", "127.0.0.1:4443"),
            ("--tls-cert", "/tmp/x.crt"), ("--tls-key", "/tmp/x.key"), ("--arm", "calibration"),
            ("--cal-d-play-us", "250000"), ("--l2-sink", "fake"), ("--l2-log", l2_log),
            ("--l2-fake-pc-offset-us", "1"), ("--l2-fake-haptic-offset-us", "1"),
            ("--l2-report-window-ms", "2000"), ("--batch-id", "b"), ("--phase-control", "/tmp/p.json"),
            ("--duration-s", "40"),
        ]
        .iter()
        .map(|(k, v)| (k.to_string(), v.to_string()))
        .collect();
        for (flag, value) in changes {
            match (pairs.iter().position(|(k, _)| k == flag), value) {
                (Some(i), Some(v)) => pairs[i].1 = v.to_string(),
                (Some(i), None) => {
                    pairs.remove(i);
                }
                (None, Some(v)) => pairs.push((flag.to_string(), v.to_string())),
                (None, None) => {}
            }
        }
        let mut cli = vec!["moq_receiver".to_string()];
        for (k, v) in pairs {
            cli.push(k);
            if !v.is_empty() {
                cli.push(v);
            }
        }
        Args::try_parse_from(cli)
    }

    /// The validators `receiver_main` runs before any log is opened.
    fn validate_receiver(args: &Args) -> Result<Option<CalCli>> {
        validate_phase4_v5_args(args)?;
        validate_queue_policy(args.queue_policy, args.arm, args.payload_mode)?;
        playout_config(args)?;
        l2_output_config(args)?;
        s3np_release_config(args)?;
        s3_runtime_config(args)?;
        p1_runtime_config(args)?;
        exp2_cli_config(args)?;
        calibration_config(args)
    }

    /// §7-1 arguments: D_cal, the sink, the L2 log, W_cal, the PhaseControl
    /// and the registered 40 s plan are required (no defaults); every method
    /// option (S1 scheduler, delivery timeout, exp2 recorder, S3) is refused;
    /// the L2 meta method is "calibration"; both representations are accepted.
    #[test]
    fn calibration_cli_requires_its_inputs_and_refuses_method_options() {
        let log = tmp("cal-cli-l2");
        let log = log.display().to_string();
        for rep in ["bin", "draco"] {
            let args = cal_cli(&[("--representation", Some(rep))], &log).unwrap();
            let cal = validate_receiver(&args).unwrap().expect("calibration config");
            assert_eq!((cal.d_cal_us, cal.w_cal_us, cal.test_mode), (250_000, 2_000_000, false));
            assert_eq!(cal.representation.as_str(), rep);
            let (_, config) = l2_output_config(&args).unwrap().unwrap();
            assert_eq!(config.method, "calibration");
            assert!(phase4_transport(&args).is_none());
            assert!(exp2_cli_config(&args).unwrap().is_none(), "no exp2 JSONL");
        }
        let test_mode = cal_cli(&[("--cal-test-mode", Some(""))], &log).unwrap();
        assert!(validate_receiver(&test_mode).unwrap().unwrap().test_mode);
        // The device PC sink keeps its own rule: the tiers meta is required
        // iff pc=wayland (the tier-2 d8 scale; nothing P1-specific).
        let tiers = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("../../../datasets/tiers_s3/tiers_meta.json");
        let tiers = tiers.display().to_string();
        for rep in ["bin", "draco"] {
            let wayland = [("--l2-sink", Some("pc=wayland,haptic=fake")),
                           ("--representation", Some(rep))];
            let mut with_tiers = wayland.to_vec();
            with_tiers.push(("--l2-wayland-tiers-meta", Some(tiers.as_str())));
            let args = cal_cli(&with_tiers, &log).unwrap();
            assert!(validate_receiver(&args).unwrap().is_some(), "pc=wayland with the tiers meta ({rep})");
            let args = cal_cli(&wayland, &log).unwrap();
            assert!(validate_receiver(&args).is_err(), "pc=wayland without the tiers meta ({rep})");
        }
        let l2_none: &[(&str, Option<&str>)] = &[
            ("--l2-sink", None), ("--l2-log", None), ("--l2-fake-pc-offset-us", None),
            ("--l2-fake-haptic-offset-us", None), ("--l2-report-window-ms", None),
        ];
        let cases: Vec<(&str, Vec<(&str, Option<&str>)>)> = vec![
            ("no D_cal", vec![("--cal-d-play-us", None)]),
            ("D_cal 0", vec![("--cal-d-play-us", Some("0"))]),
            ("no W_cal", vec![("--l2-report-window-ms", None)]),
            ("W_cal 0", vec![("--l2-report-window-ms", Some("0"))]),
            ("no batch id", vec![("--batch-id", None)]),
            ("no phase control", vec![("--phase-control", None)]),
            ("no duration", vec![("--duration-s", None)]),
            ("30 s plan", vec![("--duration-s", Some("30"))]),
            ("no L2 log", vec![("--l2-log", None)]),
            ("no L2 sink", l2_none.to_vec()),
            ("other rates", vec![("--pc-rate-hz", Some("20")), ("--haptic-rate-hz", Some("60"))]),
            ("S1 D_play", vec![("--d-play-ms", Some("100"))]),
            ("S1 late policy", vec![("--late-policy", Some("drop-late"))]),
            ("delivery timeout", vec![("--pc-delivery-timeout-ms", Some("345"))]),
            ("exp2 out", vec![("--exp2-out", Some("/tmp/e.jsonl"))]),
            ("exp2 delta", vec![("--delta-max-us", Some("345000"))]),
            ("exp2 test mode", vec![("--exp2-test-mode", Some(""))]),
            ("S3 window", vec![("--s3-window-ms", Some("1000"))]),
            ("pc only", vec![("--tracks", Some("pc"))]),
            ("shared fifo", vec![("--queue-policy", Some("shared_fifo"))]),
            ("equal chunk", vec![("--payload-mode", Some("equal-chunk"))]),
        ];
        for (name, changes) in cases {
            let args = cal_cli(&changes, &log).unwrap_or_else(|e| panic!("{name}: the CLI must parse: {e}"));
            assert!(validate_receiver(&args).is_err(), "{name} must be refused");
        }
        // the calibration options belong to --arm calibration only
        for extra in [&["--cal-d-play-us", "1"][..], &["--cal-test-mode"][..]] {
            let args = b1_cli(extra).unwrap();
            assert!(calibration_config(&args).is_err(), "{extra:?} without --arm calibration");
        }
        // the exp2 close strings stay as they were (moq-rs ebd6ecb)
        assert_eq!(L2CloseRule::Exp2.close_event(), "exp2_l2_close");
        assert_eq!(L2CloseRule::Exp2.rule_text(), "absolute close deadline T_cut = H + G_report,L2");
        assert_eq!(L2CloseRule::Exp2.finish_event(), "exp2_l2_finish");
        assert_eq!(L2CloseRule::Exp2.close_failed(), "exp2 L2 close at T_cut failed");
        assert_eq!(L2CloseRule::Exp2.missing_close(), "exp2 run sealed but its L2 close at T_cut never started");
    }

    /// The schedule end to end on a fake L2 stage (t0 in the past so the
    /// last dues are ~0.3 s ahead): µs-exact `due_us = t0 + pts + D_cal`,
    /// release at or after the due in the tie order, a late object recorded
    /// and never submitted, one L2 submit per release row with the same
    /// `t_release_us`, `missing` rows at the seal, the accounting row, and
    /// the cut `H_cal + W_cal` applied as the absolute close deadline (lanes
    /// held to it).
    #[tokio::test]
    async fn calibration_schedule_releases_at_the_fixed_delay_one_to_one() {
        use skew_moq::cal_playout::{CalConfig, CalPlan, CalScheduler};
        use skew_moq::exp2_recorder::{haptic_slot_identity, pc_slot_identity};
        let d_cal = 200_000;
        let w_cal = 300_000;
        let t0 = now_us() - 39_900_000;
        let sched = CalScheduler::new(CalConfig { t0_us: t0, d_cal_us: d_cal }, CalPlan::registered()).unwrap();
        let h_cal = sched.h_cal_us();
        assert_eq!(h_cal, t0 + 39_988_888 + d_cal);
        let t_cut = h_cal + w_cal;
        let l2_path = tmp("cal-sched-l2");
        let mut l2_output = Some(fake_output(&l2_path, 2_000, 1_000));
        let rx_path = tmp("cal-sched-rx");
        let logger = rx_logger(&rx_path);
        let (tx, rx) = mpsc::channel(64);
        let (cut_tx, cut_rx) = tokio::sync::oneshot::channel();
        let sealed = Arc::new(AtomicBool::new(false));
        let submitter = l2_output.as_ref().unwrap().submitter();
        let task = tokio::spawn(cal_run_schedule(sched, t_cut, rx, logger.clone(), submitter, cut_tx, sealed.clone()));
        let pc = |i: u64, t: u64| {
            let (pts, e) = pc_slot_identity(i);
            object(TRACK_PC, 2, i as u32, pts, e, t)
        };
        let hap = |k: u64, t: u64| {
            let (pts, e) = haptic_slot_identity(k);
            object(TRACK_HAPTIC, 0, k as u32, pts, e, t)
        };
        let now = now_us();
        let due_h3599 = t0 + haptic_slot_identity(3599).0 + d_cal;
        for o in [
            hap(3597, now),               // same due as PC 1199, released after it
            pc(1199, now),
            hap(3598, now),
            hap(3599, due_h3599 + 1),     // 1 us late: never submitted
            pc(0, t0),                    // on time, found long after its due: released at once
            pc(1199, now),                // duplicate
            object(TRACK_PC, 2, 9, 123, 1, now), // orphan pts
        ] {
            tx.send(o).await.unwrap();
        }
        drop(tx);
        let report = task.await.unwrap().unwrap();
        assert!(report.sealed && sealed.load(Ordering::Acquire));
        let s = &report.stats;
        assert_eq!((s.released, s.late, s.missing, s.duplicate, s.orphan), (4, 1, 4_795, 1, 1));
        assert_eq!(
            (report.submits.submit_attempted, report.submits.submit_accepted, report.submits.discarded_before_submit),
            (4, 4, 0)
        );
        // main's side: the hand-over applies the absolute deadline
        let mut handoff = Exp2CutHandoff { rx: Some(cut_rx), rule: L2CloseRule::Calibration };
        handoff.poll_now(&mut l2_output, &logger);
        assert!(handoff.rx.is_none());
        assert!(l2_output.as_ref().unwrap().close_started());
        assert!(!l2_require_close_at_cut(true, l2_output.as_ref(), L2CloseRule::Calibration));
        let summary = finish_l2_output(l2_output.take().unwrap()).await.unwrap();
        log_l2_finish_row(&logger, &summary, L2CloseRule::Calibration);
        assert_eq!(summary.close_deadline_us, Some(t_cut), "close deadline = H_cal + W_cal");
        for end in summary.lane_end_us {
            assert!(end.unwrap() >= t_cut, "lanes held to the deadline");
        }
        assert_eq!(summary.submitted, 4);
        let rx_rows = rows(&rx_path);
        let event = |name: &str| rx_rows.iter().filter(|r| r["event"] == name).cloned().collect::<Vec<_>>();
        let releases = event("cal_release");
        assert_eq!(releases.len(), 4);
        for r in &releases {
            let (track, pts) = (r["track"].as_str().unwrap(), r["pts_us"].as_u64().unwrap());
            assert_eq!(r["due_us"].as_u64().unwrap(), t0 + pts + d_cal, "{track} {pts}: µs-exact due");
            assert!(r["t_release_us"].as_u64().unwrap() >= r["due_us"].as_u64().unwrap());
        }
        let order: Vec<_> = releases.iter().map(|r| (r["track"].as_str().unwrap().to_string(), r["seq"].as_u64().unwrap())).collect();
        assert_eq!(order, vec![("pc".into(), 0), ("pc".into(), 1199), ("haptic".into(), 3597), ("haptic".into(), 3598)]);
        let late = event("cal_late");
        assert_eq!(late.len(), 1);
        assert_eq!((late[0]["seq"].as_u64(), late[0]["late_by_us"].as_u64(), late[0]["submitted"].as_bool()), (Some(3599), Some(1), Some(false)));
        assert_eq!(event("cal_missing").len(), 4_795);
        let kinds: Vec<_> = event("cal_diagnostic").iter().map(|r| r["kind"].as_str().unwrap().to_string()).collect();
        assert_eq!(kinds, vec!["duplicate".to_string(), "orphan".to_string()]);
        let link = &event("cal_l2_link")[0];
        assert_eq!((link["submit_attempted"].as_u64(), link["submit_accepted"].as_u64(), link["t_cut_us"].as_u64()), (Some(4), Some(4), Some(t_cut)));
        let close = &event("cal_l2_close")[0];
        assert_eq!(close["t_cut_us"].as_u64(), Some(t_cut));
        assert_eq!(close["started_after_t_cut"], false);
        assert!(close["rule"].as_str().unwrap().contains("H_cal + W_cal"));
        assert_eq!(event("cal_l2_finish")[0]["lanes_ended_at_or_after_deadline"], true);
        assert!(event("exp2_l2_close").is_empty() && event("exp2_l2_finish").is_empty());
        // 1:1: every release row is one L2 submit, same identity and t_release_us
        let l2 = rows(&l2_path);
        let mut submits: Vec<_> = l2.iter().filter(|r| r["role"] == "submit")
            .map(|r| (ident(r), r["t_release_us"].as_u64().unwrap())).collect();
        let mut released: Vec<_> = releases.iter().map(|r| (ident(r), r["t_release_us"].as_u64().unwrap())).collect();
        submits.sort();
        released.sort();
        assert_eq!(submits, released);
        // (the test stage's own meta says "s1"; the receiver's L2 method
        // "calibration" is pinned by the CLI test)
        assert_eq!(l2[0]["method"], "s1");
        let _ = std::fs::remove_file(&l2_path);
    }

    /// A sealed calibration that reaches the finish without its close is a
    /// receiver fault with the calibration wording.
    #[test]
    fn sealed_calibration_without_the_close_is_a_receiver_fault() {
        let path = tmp("cal-no-close");
        let output = fake_output(&path, 0, 0);
        assert!(l2_require_close_at_cut(true, Some(&output), L2CloseRule::Calibration));
        let summary = output.finish().unwrap();
        assert!(summary.receiver_fault.unwrap().1.starts_with("calibration run sealed"));
        let _ = std::fs::remove_file(&path);
    }

    fn unresolved_stage(path: &std::path::Path) -> L2Output {
        let mut fake = FakeSinkConfig::offsets(0, 0);
        fake.drop_terminals = true;
        L2Output::start(
            path,
            L2Config {
                run_id: "l2-hook".into(),
                method: "s3".into(),
                sinks: skew_moq::l2_output::L2Sinks::both(L2SinkKind::Fake),
                fake: Some(fake),
                alsa: None,
                wayland: None,
                queue_capacity: 64,
                row_capacity: 1024,
                report_window_us: 50_000,
                max_tracked_objects: 1024,
            },
        )
        .unwrap()
    }

    /// Hold the rx logger from another thread; `pause` into the hold, make
    /// one L2 submission (an integrity failure DURING the hold), release.
    /// Returns the holder (yielding the failure's `t_submit_us`) once the lock
    /// is held.
    fn hold_logger_and_fail(
        logger: &Arc<Mutex<JsonlLogger>>,
        submitter: skew_moq::l2_output::L2Submitter,
        pause: Duration,
    ) -> std::thread::JoinHandle<u64> {
        let logger = logger.clone();
        let (locked_tx, locked_rx) = std::sync::mpsc::channel();
        let holder = std::thread::spawn(move || {
            let guard = logger.lock().unwrap();
            locked_tx.send(()).unwrap();
            std::thread::sleep(pause);
            let t = now_us();
            let identity = skew_moq::l2_output::L2Identity {
                modality: skew_moq::l2_output::L2Modality::Pc,
                tier: 2,
                seq: 1,
                pts_us: 33_333,
                event_id: 2,
                route: None,
            };
            submitter.submit(identity, t);
            drop(submitter);
            drop(guard);
            t
        });
        locked_rx.recv().unwrap();
        holder
    }

    /// The common verdict: the fault was stamped where the cause was stored,
    /// so it precedes the failure injected while the next step was blocked.
    fn assert_fault_precedes_failure(l2_path: &std::path::Path, failure_submit_us: u64, cause: &str) {
        let l2 = rows(l2_path);
        let end = l2.last().unwrap();
        assert_eq!(end["role"], "instrumentation_end");
        assert_eq!(end["first_integrity_failure_reason"], "submitted_unresolved");
        let failure_us = end["first_integrity_failure_us"].as_u64().unwrap();
        assert!(failure_us >= failure_submit_us);
        let fault = l2.iter().find(|r| r["role"] == "receiver_fault").expect("fault row");
        let fault_us = fault["t_us"].as_u64().unwrap();
        assert!(
            fault_us < failure_us,
            "receiver_fault {fault_us} must precede the failure at {failure_us}"
        );
        assert!(fault["cause"].as_str().unwrap().contains(cause), "{fault}");
        assert_eq!(end["receiver_fault_us"].as_u64(), Some(fault_us));
    }

    const HOLD: Duration = Duration::from_millis(50);

    /// `--l2-sink none`: no task-local scope, no stamp, the cause closure is
    /// never even evaluated; the slot semantics are unchanged.
    #[test]
    fn stamps_are_inert_without_l2() {
        stamp_s3_fault(|| panic!("not evaluated without the L2 scope"));
        stamp_static_fault(&None, || panic!("not evaluated without L2"));
        let mut slot = None;
        keep_first_cause(&mut slot, anyhow::anyhow!("first"));
        keep_first_cause(&mut slot, anyhow::anyhow!("second"));
        assert_eq!(format!("{:#}", slot.as_ref().unwrap()), "first");
        set_cause(&mut slot, anyhow::anyhow!("overwrite"));
        assert_eq!(format!("{:#}", slot.unwrap()), "overwrite", "last writer wins as before");
    }

    /// 1-D §11-7 M2 work order (5), Codex 108 P2 (the minimal test it asked
    /// for): an exit-drain epoch-row write fails once and the dispatch that
    /// follows succeeds. The epoch error (or the handler failure that came
    /// before it) is merged and STAMPED before the dispatch, so the L2
    /// `receiver_fault` time precedes the dispatch's L2 submit; the dispatch
    /// still runs ("dispatch anyway"); a later dispatch error never replaces
    /// the first cause.
    #[tokio::test]
    async fn an_exit_epoch_row_failure_is_stamped_before_the_dispatch_that_follows() {
        for (name, handler_failure, dispatch_fails, expected) in [
            ("epoch-only", None, false, "injected epoch row write failure"),
            ("handler-first", Some("handler failure first"), false, "handler failure first"),
            ("dispatch-later", None, true, "injected epoch row write failure"),
        ] {
            let l2_path = tmp(&format!("m2-5-{name}"));
            let output = fake_output(&l2_path, 0, 0);
            let submitter = output.submitter();
            let mut outcome_error: Option<anyhow::Error> = None;
            let mut dispatched_at: Option<u64> = None;
            S3_L2_FAULT
                .scope(output.fault_stamp(), async {
                    merge_then_dispatch_at_exit(
                        &mut outcome_error,
                        handler_failure.map(|m| anyhow::anyhow!(m)),
                        Err(anyhow::anyhow!("injected epoch row write failure")),
                        || {
                            // What an exit-drain release does: one L2 submit.
                            let t = now_us();
                            let identity = skew_moq::l2_output::L2Identity {
                                modality: skew_moq::l2_output::L2Modality::Haptic,
                                tier: 0,
                                seq: 81,
                                pts_us: 900_000,
                                event_id: 28,
                                route: Some(("haptic", 0)),
                            };
                            submitter.submit(identity, t);
                            dispatched_at = Some(t);
                            if dispatch_fails {
                                bail!("a later dispatch failure");
                            }
                            Ok(())
                        },
                    );
                })
                .await;
            assert!(dispatched_at.is_some(), "{name}: the dispatch ran anyway");
            assert_eq!(format!("{:#}", outcome_error.unwrap()), expected, "{name}: first cause kept");
            drop(submitter);
            output.finish().unwrap();
            let l2 = rows(&l2_path);
            let fault = l2.iter().find(|r| r["role"] == "receiver_fault").expect("stamped");
            assert_eq!(fault["cause"], expected, "{name}");
            let submit = l2.iter().find(|r| r["role"] == "submit").expect("the dispatch submitted");
            assert!(
                fault["t_us"].as_u64().unwrap() <= submit["t_submit_us"].as_u64().unwrap(),
                "{name}: stamp {fault} precedes the dispatch's submit {submit}"
            );
            let _ = std::fs::remove_file(&l2_path);
        }
    }

    /// H1 class: S3 drain-join panic (`note_s3_drain_join` stores, then logs).
    #[tokio::test]
    async fn h1_s3_drain_panic_is_stamped_before_its_exit_note() {
        let rx_path = tmp("h1-panic-rx");
        let logger = rx_logger(&rx_path);
        let l2_path = tmp("h1-panic-l2");
        let output = unresolved_stage(&l2_path);
        let join = join_s3_drain(tokio::spawn(async { panic!("scripted drain panic") })).await;
        let holder = hold_logger_and_fail(&logger, output.submitter(), HOLD);
        let mut outcome_error = None;
        let mut unjoined = 0u64;
        S3_L2_FAULT
            .scope(output.fault_stamp(), async {
                note_s3_drain_join(join, &logger, &mut unjoined, &mut outcome_error);
            })
            .await;
        let failure_submit_us = holder.join().unwrap();
        assert!(outcome_error.is_some());
        output.finish().unwrap();
        assert_fault_precedes_failure(&l2_path, failure_submit_us, "S3 drain task panicked");
        for p in [&rx_path, &l2_path] {
            let _ = std::fs::remove_file(p);
        }
    }

    /// H1 class: S3 session failure found at the shutdown join.
    #[tokio::test]
    async fn h1_s3_session_shutdown_fault_is_stamped_before_its_exit_note() {
        let rx_path = tmp("h1-session-rx");
        let logger = rx_logger(&rx_path);
        let l2_path = tmp("h1-session-l2");
        let output = unresolved_stage(&l2_path);
        let mut session_run: tokio::task::JoinHandle<std::result::Result<(), SessionError>> =
            tokio::spawn(async { panic!("scripted session panic") });
        while !session_run.is_finished() {
            tokio::task::yield_now().await;
        }
        let holder = hold_logger_and_fail(&logger, output.submitter(), HOLD);
        let mut outcome_error = None;
        S3_L2_FAULT
            .scope(output.fault_stamp(), async {
                join_s3_session_at_shutdown(&mut session_run, &logger, &mut outcome_error).await;
            })
            .await;
        let failure_submit_us = holder.join().unwrap();
        assert!(outcome_error.is_some());
        output.finish().unwrap();
        assert_fault_precedes_failure(&l2_path, failure_submit_us, "S3 session task panicked");
        for p in [&rx_path, &l2_path] {
            let _ = std::fs::remove_file(p);
        }
    }

    /// H1 class: the direct stores of the route loop (cancel / retirement
    /// `Missing`/`Duplicate`, and every other `set_cause` site) followed by
    /// more logging in the same handler; also: the slot keeps its
    /// last-writer-wins value while L2 keeps the first stored cause.
    #[tokio::test]
    async fn h1_route_loop_direct_store_is_stamped_before_the_following_logs() {
        let rx_path = tmp("h1-route-rx");
        let logger = rx_logger(&rx_path);
        let l2_path = tmp("h1-route-l2");
        let output = unresolved_stage(&l2_path);
        let holder = hold_logger_and_fail(&logger, output.submitter(), HOLD);
        let mut outcome_error = None;
        S3_L2_FAULT
            .scope(output.fault_stamp(), async {
                set_cause(
                    &mut outcome_error,
                    anyhow::anyhow!("missing old S3 subscription pc generation 0"),
                );
                // The handler's next drop/cancel row waits for the logger.
                let _ = log_s3_exit_note(&logger, "\"event\":\"probe_after_store\"");
                set_cause(&mut outcome_error, anyhow::anyhow!("a later overwrite"));
            })
            .await;
        let failure_submit_us = holder.join().unwrap();
        assert_eq!(format!("{:#}", outcome_error.unwrap()), "a later overwrite");
        output.finish().unwrap();
        assert_fault_precedes_failure(&l2_path, failure_submit_us, "missing old S3 subscription");
        for p in [&rx_path, &l2_path] {
            let _ = std::fs::remove_file(p);
        }
    }

    /// H1 class: a switch-target fault is timed where it is STORED, not at
    /// the earlier event `now` (retirement work and rows sit in between): an
    /// integrity failure that happened in between therefore precedes it.
    #[tokio::test]
    async fn h1_switch_target_fault_is_timed_at_its_store_not_at_the_event() {
        let l2_path = tmp("h1-switch-l2");
        let output = unresolved_stage(&l2_path);
        let event_now = now_us();
        // Work between the event's `now` and the store, during which an L2
        // failure occurs.
        let submitter = output.submitter();
        std::thread::sleep(Duration::from_millis(5));
        let failure_submit_us = now_us();
        submitter.submit(
            skew_moq::l2_output::L2Identity {
                modality: skew_moq::l2_output::L2Modality::Pc,
                tier: 2,
                seq: 1,
                pts_us: 33_333,
                event_id: 2,
                route: None,
            },
            failure_submit_us,
        );
        drop(submitter);
        std::thread::sleep(Duration::from_millis(5));
        let mut faults = S3SwitchTargetFaults::default();
        S3_L2_FAULT
            .scope(output.fault_stamp(), async {
                faults.record(
                    TrackRole::Pc,
                    Route { name: "pc-d6", generation: 1 },
                    anyhow::anyhow!("S3 switch target pc-d6 generation 1 ended Failed"),
                );
            })
            .await;
        output.finish().unwrap();
        let l2 = rows(&l2_path);
        let fault_us = l2.iter().find(|r| r["role"] == "receiver_fault").unwrap()["t_us"]
            .as_u64()
            .unwrap();
        assert!(fault_us > failure_submit_us, "stored after the failure: {fault_us}");
        assert!(fault_us > event_now + 10_000, "not the event's earlier `now`");
        assert!(faults.take_cause().is_some(), "the cause is still promoted later");
        let _ = std::fs::remove_file(&l2_path);
    }

    /// H1 class: a static drain-join panic is stamped when it is recorded,
    /// before the next (slow) drain is awaited.
    #[tokio::test]
    async fn h1_static_drain_join_panic_is_stamped_before_the_next_join() {
        let l2_path = tmp("h1-static-join-l2");
        let output = unresolved_stage(&l2_path);
        let submitter = output.submitter();
        let injector = std::thread::spawn(move || {
            std::thread::sleep(Duration::from_millis(20));
            let t = now_us();
            submitter.submit(
                skew_moq::l2_output::L2Identity {
                    modality: skew_moq::l2_output::L2Modality::Haptic,
                    tier: 0,
                    seq: 3,
                    pts_us: 33_333,
                    event_id: 2,
                    route: None,
                },
                t,
            );
            t
        });
        let mut drains: Vec<tokio::task::JoinHandle<(&'static str, TrackEnd, String)>> = vec![
            tokio::spawn(async { panic!("scripted static drain panic") }),
            tokio::spawn(async {
                tokio::time::sleep(Duration::from_millis(80)).await;
                ("haptic", TrackEnd::Fin, String::new())
            }),
        ];
        let stamp = Some(output.fault_stamp());
        let ends = join_rx_drains(&mut drains, &stamp).await;
        let failure_submit_us = injector.join().unwrap();
        assert_eq!(ends.len(), 2);
        assert_eq!(ends[0].1, TrackEnd::Failed);
        output.finish().unwrap();
        assert_fault_precedes_failure(&l2_path, failure_submit_us, "drain task panicked");
        let _ = std::fs::remove_file(&l2_path);
    }

    /// H1 class: a static ingress-log failure (or closed scheduler) is
    /// stamped where the drain counts it, before its next rx row.
    #[tokio::test]
    async fn h1_static_ingress_log_failure_is_stamped_where_it_is_counted() {
        let rx_path = tmp("h1-ingress-rx");
        let logger = rx_logger(&rx_path);
        let l2_path = tmp("h1-ingress-l2");
        let output = unresolved_stage(&l2_path);
        let holder = hold_logger_and_fail(&logger, output.submitter(), HOLD);
        let stamp = Some(output.fault_stamp());
        let ingress_log_failed = AtomicU64::new(0);
        // The drain's sequence: count + stamp, then the next object's rx row.
        ingress_log_failed.fetch_add(1, Ordering::Relaxed);
        stamp_static_fault(&stamp, || "ingress drop log write failed on pc".to_string());
        logger.lock().unwrap().log_rx("pc", 2, 2, 66_666, 3, 4, now_us(), now_us(), now_us());
        let failure_submit_us = holder.join().unwrap();
        output.finish().unwrap();
        assert_fault_precedes_failure(&l2_path, failure_submit_us, "ingress drop log write failed");
        for p in [&rx_path, &l2_path] {
            let _ = std::fs::remove_file(p);
        }
    }

}
