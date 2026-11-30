//! Tile probe (P-T): pure schedule, ledger, phase-file and payload rules.
//!
//! Non-evidence probe code. Everything here is a function of the arm and the
//! frame count; nothing reads a clock. The frozen design is
//! `DESIGN_v2_PT.md` with `DESIGN_v2_PT_amendment_1.md` (Skew repository,
//! `analysis_workspace/20261130_testbed_groundwork/`); section numbers in the
//! comments refer to them (`B*` = amendment).

use anyhow::{bail, ensure, Context, Result};
use bytes::Bytes;
use serde::Deserialize;
use serde_json::{json, Value};
use sha2::{Digest, Sha256};

/// The registered uncompressed d8 frame (design section 1).
pub const REGISTERED_FRAME_BYTES: u64 = 457_295;
pub const PC_RATE_HZ: u64 = 30;
pub const HAPTIC_RATE_HZ: u64 = 90;
/// Frozen run length: frames 0..=1,199 (B8).
pub const FROZEN_FRAMES: u64 = 1_200;
/// Warm-up length in frames: 3 s at 30 Hz (B8).
pub const WARMUP_FRAMES: u64 = 90;
/// A switch every 15 frames = 500 ms (design section 2).
pub const SWITCH_PERIOD_FRAMES: u64 = 15;
/// The subscriber reads until the end of the content plus 2 s (`t0 + 42 s`, B4).
pub const READ_TAIL_US: u64 = 2_000_000;
/// Processes must have exited by the end of the content plus 7 s (`t0 + 47 s`, B8).
pub const EXIT_TAIL_US: u64 = 7_000_000;
/// The warm-up gate inputs are written this long before `t0`.
pub const GATE_LEAD_US: u64 = 250_000;
/// Minimum lead between the creation of the phase file and the warm-up start.
pub const PHASE_LEAD_US: u64 = 250_000;
/// MoQT request-id maximum both probe binaries advertise (design section 1).
pub const MAX_REQUEST_ID: u64 = 4_096;
pub const PC_PRIORITY: u8 = 1;
pub const HAPTIC_PRIORITY: u8 = 0;
/// Tier field of every tile header (design section 1).
pub const PC_TIER: u16 = 2;
pub const HAPTIC_TRACK: &str = "haptic";
/// Probe tag at the start of the filler: tile u16, subscribed u16, seq u32 (LE).
pub const TAG_BYTES: usize = 8;

pub const LEDGER_SCHEMA: &str = "tile-probe-ledger-v1";
pub const PHASE_SCHEMA: &str = "tile-probe-phase-v1";

#[derive(Debug, Clone, Copy, PartialEq, Eq, clap::ValueEnum)]
pub enum Arm {
    S1,
    S16,
    S32,
    S64,
    W16,
    W32,
}

impl Arm {
    pub fn as_str(self) -> &'static str {
        match self {
            Arm::S1 => "s1",
            Arm::S16 => "s16",
            Arm::S32 => "s32",
            Arm::S64 => "s64",
            Arm::W16 => "w16",
            Arm::W32 => "w32",
        }
    }

    /// (subscribed S, published universe N).
    pub fn sizes(self) -> (u16, u16) {
        match self {
            Arm::S1 => (1, 1),
            Arm::S16 => (16, 16),
            Arm::S32 => (32, 32),
            Arm::S64 => (64, 64),
            Arm::W16 => (16, 32),
            Arm::W32 => (32, 64),
        }
    }

    pub fn moving(self) -> bool {
        matches!(self, Arm::W16 | Arm::W32)
    }
}

/// One downstream subscription incarnation of the ledger.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct LedgerInc {
    pub track: u16,
    /// Switch at which it is requested; 0 = the initial window (before warm-up).
    pub enter: u64,
    /// Switch at which it is dropped; `None` = it stays until the end.
    pub leave: Option<u64>,
}

/// All numbers of one run. `Plan::frozen` builds the frozen design; tests
/// build small plans directly.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Plan {
    pub subscribed: u16,
    pub universe: u16,
    /// Tracks that leave and enter per switch; 0 = static arm.
    pub step: u16,
    pub frames: u64,
    pub warmup_frames: u64,
    pub pc_rate_hz: u64,
    pub haptic_rate_hz: u64,
    pub switch_period_frames: u64,
    /// Filler bytes after the 32-byte header of every tile object.
    pub tile_bytes: u32,
    pub read_tail_us: u64,
    pub exit_tail_us: u64,
}

/// `ceil(457,295 / S)` (design section 1).
pub fn tile_bytes(subscribed: u16) -> u32 {
    REGISTERED_FRAME_BYTES.div_ceil(subscribed as u64) as u32
}

pub fn track_name(index: u16) -> String {
    format!("pc-t{index:03}")
}

/// `pc-tNNN` (exactly three digits) -> NNN.
pub fn parse_track(name: &str) -> Option<u16> {
    let digits = name.strip_prefix("pc-t")?;
    if digits.len() != 3 || !digits.bytes().all(|b| b.is_ascii_digit()) {
        return None;
    }
    digits.parse().ok()
}

fn offset_us(index: u64, rate_hz: u64) -> u64 {
    ((index as u128 * 1_000_000u128) / rate_hz as u128) as u64
}

impl Plan {
    pub fn frozen(arm: Arm, frames: u64) -> Result<Self> {
        let (subscribed, universe) = arm.sizes();
        let plan = Self {
            subscribed,
            universe,
            step: if arm.moving() { subscribed / 4 } else { 0 },
            frames,
            warmup_frames: WARMUP_FRAMES,
            pc_rate_hz: PC_RATE_HZ,
            haptic_rate_hz: HAPTIC_RATE_HZ,
            switch_period_frames: SWITCH_PERIOD_FRAMES,
            tile_bytes: tile_bytes(subscribed),
            read_tail_us: READ_TAIL_US,
            exit_tail_us: EXIT_TAIL_US,
        };
        plan.validate()?;
        Ok(plan)
    }

    pub fn validate(&self) -> Result<()> {
        ensure!(self.subscribed >= 1 && self.universe >= self.subscribed, "need 1 <= S <= N");
        ensure!(self.universe <= 1_000, "track names carry three digits");
        ensure!(self.frames >= 1 && self.frames < (1 << 31), "frame count out of range");
        ensure!(self.warmup_frames < (1 << 30), "warm-up frame count out of range");
        ensure!(self.pc_rate_hz > 0 && self.haptic_rate_hz == 3 * self.pc_rate_hz, "rates must be 1:3");
        ensure!(self.switch_period_frames >= 1, "switch period must be positive");
        ensure!(self.tile_bytes as usize >= TAG_BYTES, "tile payload shorter than the probe tag");
        if self.step == 0 {
            ensure!(self.universe == self.subscribed, "a static arm publishes exactly its window");
        } else {
            ensure!(self.subscribed % self.step == 0, "S must be a multiple of the step");
            ensure!(self.universe % self.step == 0, "N must be a multiple of the step");
            ensure!(
                self.universe >= self.subscribed + self.step,
                "entering and leaving tracks of one switch must be disjoint"
            );
        }
        Ok(())
    }

    pub fn moving(&self) -> bool {
        self.step > 0
    }

    /// Offset of frame `i` from its base (`t0`, or the warm-up start): `floor(i * 1e6 / 30)`.
    pub fn frame_offset_us(&self, frame: u64) -> u64 {
        offset_us(frame, self.pc_rate_hz)
    }

    pub fn tick_offset_us(&self, tick: u64) -> u64 {
        offset_us(tick, self.haptic_rate_hz)
    }

    pub fn haptic_ticks(&self) -> u64 {
        self.frames * 3
    }

    pub fn warmup_ticks(&self) -> u64 {
        self.warmup_frames * 3
    }

    pub fn warmup_us(&self) -> u64 {
        self.frame_offset_us(self.warmup_frames)
    }

    /// End of the content: the nominal instant one frame period after the last frame.
    pub fn duration_us(&self) -> u64 {
        self.frame_offset_us(self.frames)
    }

    pub fn read_horizon_offset_us(&self) -> u64 {
        self.duration_us() + self.read_tail_us
    }

    pub fn exit_offset_us(&self) -> u64 {
        self.duration_us() + self.exit_tail_us
    }

    /// Number of switches `j = 1..=switches`; the switch instant must be the
    /// nominal instant of a planned frame (79 for 1,200 frames).
    pub fn switches(&self) -> u64 {
        if self.moving() {
            (self.frames - 1) / self.switch_period_frames
        } else {
            0
        }
    }

    /// Offset of switch `j` from `t0`: the nominal offset of frame `15 j`.
    pub fn switch_offset_us(&self, switch: u64) -> u64 {
        self.frame_offset_us(switch * self.switch_period_frames)
    }

    /// Half-open epochs: frame `15 j` already belongs to epoch `j` (design
    /// section 4: a switch applies before the frame whose instant coincides).
    pub fn epoch_of_frame(&self, frame: u64) -> u64 {
        if self.moving() {
            (frame / self.switch_period_frames).min(self.switches())
        } else {
            0
        }
    }

    fn ring(&self, start: u64, count: u16) -> Vec<u16> {
        let n = self.universe as u64;
        let mut out: Vec<u16> = (0..count as u64).map(|k| ((start + k) % n) as u16).collect();
        out.sort_unstable();
        out
    }

    /// The window in force during epoch `j`, ascending track index.
    pub fn window(&self, epoch: u64) -> Vec<u16> {
        self.ring(epoch * self.step as u64, self.subscribed)
    }

    /// Tracks requested at switch `j >= 1`, ascending track index.
    pub fn entering(&self, switch: u64) -> Vec<u16> {
        if !self.moving() || switch == 0 {
            return Vec::new();
        }
        self.ring((switch - 1) * self.step as u64 + self.subscribed as u64, self.step)
    }

    /// Tracks dropped at switch `j >= 1`, ascending track index.
    pub fn leaving(&self, switch: u64) -> Vec<u16> {
        if !self.moving() || switch == 0 {
            return Vec::new();
        }
        self.ring((switch - 1) * self.step as u64, self.step)
    }

    /// The desired window of frame `i` (ledger definition).
    pub fn desired_window(&self, frame: u64) -> Vec<u16> {
        self.window(self.epoch_of_frame(frame))
    }

    /// Every downstream tile incarnation, ordered by (enter switch, track).
    /// The index in this list is the incarnation number `inc` of the logs.
    pub fn incarnations(&self) -> Vec<LedgerInc> {
        let switches = self.switches();
        let leave_after = |track: u16, enter: u64| -> Option<u64> {
            ((enter + 1)..=switches).find(|&j| self.leaving(j).contains(&track))
        };
        let mut out = Vec::new();
        for track in self.window(0) {
            out.push(LedgerInc { track, enter: 0, leave: leave_after(track, 0) });
        }
        for switch in 1..=switches {
            for track in self.entering(switch) {
                out.push(LedgerInc { track, enter: switch, leave: leave_after(track, switch) });
            }
        }
        out
    }
}

/// Run identity shared by ledger, phase file and both logs.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RunIdent {
    pub batch_id: String,
    pub run_id: String,
    /// `direct` or `relay`.
    pub topology: String,
    /// Arm name (`s1` ... `w32`); tests use any label.
    pub arm: String,
}

pub fn safe_id(value: &str) -> bool {
    !value.is_empty()
        && value.len() <= 128
        && value.bytes().all(|b| b.is_ascii_alphanumeric() || matches!(b, b'_' | b'.' | b'-'))
}

/// The ledger content the binaries require (every key listed here must be
/// present in the runner's ledger with exactly this value; other keys are
/// ignored). Times are relative: `t0` comes from the phase file.
pub fn ledger_value(plan: &Plan, ident: &RunIdent) -> Value {
    let incarnations: Vec<Value> = plan
        .incarnations()
        .iter()
        .enumerate()
        .map(|(index, inc)| {
            json!({
                "inc": index,
                "track": track_name(inc.track),
                "ti": inc.track,
                "enter": inc.enter,
                "leave": inc.leave,
            })
        })
        .collect();
    let windows: Vec<Value> = (0..=plan.switches())
        .map(|epoch| {
            let first = epoch * plan.switch_period_frames;
            let last = if epoch == plan.switches() {
                plan.frames - 1
            } else {
                first + plan.switch_period_frames - 1
            };
            json!({
                "switch": epoch,
                "offset_us": plan.switch_offset_us(epoch),
                "first_frame": if plan.moving() { first } else { 0 },
                "last_frame": if plan.moving() { last } else { plan.frames - 1 },
                "tracks": plan.window(epoch),
            })
        })
        .collect();
    json!({
        "schema": LEDGER_SCHEMA,
        "batch_id": ident.batch_id,
        "run_id": ident.run_id,
        "topology": ident.topology,
        "arm": ident.arm,
        "subscribed": plan.subscribed,
        "universe": plan.universe,
        "step": plan.step,
        "frames": plan.frames,
        "warmup_frames": plan.warmup_frames,
        "pc_rate_hz": plan.pc_rate_hz,
        "haptic_rate_hz": plan.haptic_rate_hz,
        "haptic_ticks": plan.haptic_ticks(),
        "warmup_ticks": plan.warmup_ticks(),
        "switch_period_us": plan.frame_offset_us(plan.switch_period_frames),
        "switches": plan.switches(),
        "tile_filler_bytes": plan.tile_bytes,
        "duration_us": plan.duration_us(),
        "read_horizon_us": plan.read_horizon_offset_us(),
        "exit_deadline_us": plan.exit_offset_us(),
        "incarnations": incarnations,
        "windows": windows,
    })
}

pub fn sha256_hex(bytes: &[u8]) -> String {
    format!("{:x}", Sha256::digest(bytes))
}

/// Compare the runner's ledger with the binary's own schedule; returns the
/// sha256 of the ledger file bytes.
pub fn check_ledger(bytes: &[u8], plan: &Plan, ident: &RunIdent) -> Result<String> {
    let got: Value = serde_json::from_slice(bytes).context("ledger is not JSON")?;
    let got = got.as_object().context("ledger is not a JSON object")?;
    let want = ledger_value(plan, ident);
    for (key, expected) in want.as_object().expect("ledger_value is an object") {
        match got.get(key) {
            None => bail!("ledger lacks the key '{key}'"),
            Some(value) if value != expected => {
                bail!("ledger key '{key}' differs from the binary's schedule")
            }
            Some(_) => {}
        }
    }
    Ok(sha256_hex(bytes))
}

/// Phase file written by the runner after both endpoints are ready.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PhaseFile {
    pub schema: String,
    pub batch_id: String,
    pub run_id: String,
    pub topology: String,
    pub arm: String,
    pub frames: u64,
    pub created_us: u64,
    pub warmup_start_us: u64,
    pub t0_us: u64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Phase {
    pub created_us: u64,
    pub warmup_start_us: u64,
    pub t0_us: u64,
}

pub fn parse_phase(bytes: &[u8], plan: &Plan, ident: &RunIdent) -> Result<Phase> {
    let file: PhaseFile = serde_json::from_slice(bytes).context("parse the phase file")?;
    ensure!(file.schema == PHASE_SCHEMA, "unsupported phase schema");
    ensure!(
        (file.batch_id.as_str(), file.run_id.as_str(), file.topology.as_str(), file.arm.as_str())
            == (ident.batch_id.as_str(), ident.run_id.as_str(), ident.topology.as_str(), ident.arm.as_str()),
        "phase file identity mismatch"
    );
    ensure!(file.frames == plan.frames, "phase file frame count differs");
    ensure!(
        file.t0_us.checked_sub(file.warmup_start_us) == Some(plan.warmup_us()),
        "warm-up window must be exactly {} us",
        plan.warmup_us()
    );
    ensure!(
        file.warmup_start_us.checked_sub(file.created_us).is_some_and(|lead| lead >= PHASE_LEAD_US),
        "phase file lead is shorter than {PHASE_LEAD_US} us"
    );
    Ok(Phase {
        created_us: file.created_us,
        warmup_start_us: file.warmup_start_us,
        t0_us: file.t0_us,
    })
}

/// Deterministic filler byte at payload offset `p`.
fn filler_byte(offset: usize) -> u8 {
    ((offset as u32).wrapping_mul(2_654_435_761) >> 24) as u8
}

/// The shared filler body: payload offsets `TAG_BYTES..tile_bytes`.
pub fn filler_body(tile_bytes: u32) -> Bytes {
    let body: Vec<u8> = (TAG_BYTES..tile_bytes as usize).map(filler_byte).collect();
    Bytes::from(body)
}

/// The eight tag bytes that open the filler of one tile object.
pub fn tile_tag(tile: u16, subscribed: u16, seq: u32) -> [u8; TAG_BYTES] {
    let mut tag = [0u8; TAG_BYTES];
    tag[0..2].copy_from_slice(&tile.to_le_bytes());
    tag[2..4].copy_from_slice(&subscribed.to_le_bytes());
    tag[4..8].copy_from_slice(&seq.to_le_bytes());
    tag
}

/// True when `payload` (the bytes after the 32-byte header) is exactly the
/// tag of (tile, subscribed, seq) followed by the shared filler body.
pub fn tile_payload_ok(payload: &[u8], tile: u16, subscribed: u16, seq: u32, body: &[u8]) -> bool {
    payload.len() == TAG_BYTES + body.len()
        && payload[..TAG_BYTES] == tile_tag(tile, subscribed, seq)
        && &payload[TAG_BYTES..] == body
}

#[cfg(test)]
mod tests {
    use super::*;

    fn ident(arm: &str) -> RunIdent {
        RunIdent {
            batch_id: "batch-1".into(),
            run_id: "run-1".into(),
            topology: "direct".into(),
            arm: arm.into(),
        }
    }

    #[test]
    fn payload_sizes_are_the_frozen_ones() {
        assert_eq!(tile_bytes(1), 457_295);
        assert_eq!(tile_bytes(16), 28_581);
        assert_eq!(tile_bytes(32), 14_291);
        assert_eq!(tile_bytes(64), 7_146);
        for (s, excess) in [(1u64, 0u64), (16, 1), (32, 17), (64, 49)] {
            assert_eq!(s * tile_bytes(s as u16) as u64 - REGISTERED_FRAME_BYTES, excess);
        }
    }

    #[test]
    fn frozen_plans_have_the_registered_boundaries() {
        for arm in [Arm::S1, Arm::S16, Arm::S32, Arm::S64, Arm::W16, Arm::W32] {
            let plan = Plan::frozen(arm, FROZEN_FRAMES).unwrap();
            assert_eq!(plan.duration_us(), 40_000_000);
            assert_eq!(plan.read_horizon_offset_us(), 42_000_000);
            assert_eq!(plan.exit_offset_us(), 47_000_000);
            assert_eq!(plan.warmup_us(), 3_000_000);
            assert_eq!(plan.haptic_ticks(), 3_600);
            assert_eq!(plan.switches(), if arm.moving() { 79 } else { 0 });
            assert_eq!(plan.frame_offset_us(1_199), 39_966_666);
        }
        let w16 = Plan::frozen(Arm::W16, FROZEN_FRAMES).unwrap();
        assert_eq!((w16.subscribed, w16.universe, w16.step), (16, 32, 4));
        let w32 = Plan::frozen(Arm::W32, FROZEN_FRAMES).unwrap();
        assert_eq!((w32.subscribed, w32.universe, w32.step), (32, 64, 8));
        // One SUBSCRIBE per incarnation plus the vibration track (review Q1).
        assert_eq!(w16.incarnations().len() + 1, 333);
        assert_eq!(w32.incarnations().len() + 1, 665);
        assert_eq!(Plan::frozen(Arm::S64, FROZEN_FRAMES).unwrap().incarnations().len() + 1, 65);
    }

    #[test]
    fn switch_instants_are_frame_instants_and_epochs_are_half_open() {
        let plan = Plan::frozen(Arm::W16, FROZEN_FRAMES).unwrap();
        for j in 1..=79u64 {
            assert_eq!(plan.switch_offset_us(j), j * 500_000);
            assert_eq!(plan.frame_offset_us(15 * j), j * 500_000);
            // The frame whose instant coincides with the switch is in the new epoch.
            assert_eq!(plan.epoch_of_frame(15 * j), j);
            assert_eq!(plan.epoch_of_frame(15 * j - 1), j - 1);
            assert_eq!(plan.desired_window(15 * j), plan.window(j));
            assert_eq!(plan.desired_window(15 * j - 1), plan.window(j - 1));
        }
        assert_eq!(plan.epoch_of_frame(1_199), 79);
        assert_eq!(plan.epoch_of_frame(0), 0);
    }

    #[test]
    fn ring_window_steps_by_a_quarter_and_a_track_returns_after_four_steps() {
        for arm in [Arm::W16, Arm::W32] {
            let plan = Plan::frozen(arm, FROZEN_FRAMES).unwrap();
            let s = plan.subscribed as usize;
            let quarter = s / 4;
            assert_eq!(plan.window(0), (0..plan.subscribed).collect::<Vec<_>>());
            for j in 1..=plan.switches() {
                let (before, after) = (plan.window(j - 1), plan.window(j));
                let (enter, leave) = (plan.entering(j), plan.leaving(j));
                assert_eq!((before.len(), after.len()), (s, s));
                assert_eq!((enter.len(), leave.len()), (quarter, quarter));
                assert!(enter.windows(2).all(|w| w[0] < w[1]), "ascending");
                assert!(leave.windows(2).all(|w| w[0] < w[1]), "ascending");
                assert!(leave.iter().all(|t| before.contains(t) && !after.contains(t)));
                assert!(enter.iter().all(|t| after.contains(t) && !before.contains(t)));
                assert!(enter.iter().all(|t| !leave.contains(t)), "disjoint at one switch");
                // A track that leaves at j re-enters at j + 4 (2 s later).
                if j + 4 <= plan.switches() {
                    assert_eq!(plan.entering(j + 4), leave);
                }
                for k in 1..4 {
                    if j + k <= plan.switches() {
                        assert!(plan.entering(j + k).iter().all(|t| !leave.contains(t)));
                    }
                }
            }
        }
    }

    #[test]
    fn incarnations_match_the_windows_and_stay_two_seconds() {
        let plan = Plan::frozen(Arm::W32, FROZEN_FRAMES).unwrap();
        let list = plan.incarnations();
        assert_eq!(list.len(), 32 + 79 * 8);
        for (index, inc) in list.iter().enumerate() {
            if index > 0 {
                let prev = list[index - 1];
                assert!((prev.enter, prev.track) < (inc.enter, inc.track), "ordered");
            }
            match inc.leave {
                Some(leave) => {
                    assert!(leave > inc.enter && leave <= inc.enter + 4);
                    if inc.enter > 0 {
                        assert_eq!(leave, inc.enter + 4, "a normal residence is four steps");
                    }
                }
                None => assert!(inc.enter + 4 > plan.switches(), "only the last ones stay"),
            }
        }
        // Per frame, the live incarnations are exactly the desired window.
        for frame in [0u64, 14, 15, 16, 599, 600, 1_184, 1_185, 1_199] {
            let epoch = plan.epoch_of_frame(frame);
            let mut live: Vec<u16> = list
                .iter()
                .filter(|inc| inc.enter <= epoch && inc.leave.is_none_or(|leave| leave > epoch))
                .map(|inc| inc.track)
                .collect();
            live.sort_unstable();
            assert_eq!(live, plan.desired_window(frame), "frame {frame}");
        }
    }

    #[test]
    fn static_arms_never_switch() {
        let plan = Plan::frozen(Arm::S16, FROZEN_FRAMES).unwrap();
        assert_eq!(plan.switches(), 0);
        assert!(plan.entering(1).is_empty() && plan.leaving(1).is_empty());
        assert_eq!(plan.desired_window(1_199), (0..16).collect::<Vec<_>>());
        assert!(plan.incarnations().iter().all(|inc| inc.enter == 0 && inc.leave.is_none()));
    }

    #[test]
    fn track_names_round_trip_and_reject_other_shapes() {
        assert_eq!(track_name(7), "pc-t007");
        assert_eq!(parse_track("pc-t063"), Some(63));
        for bad in ["pc-t7", "pc-t0007", "pc-tabc", "pc", "haptic", "pc-t-01", "PC-t001"] {
            assert_eq!(parse_track(bad), None, "{bad}");
        }
    }

    #[test]
    fn ledger_check_accepts_extra_keys_and_refuses_any_difference() {
        let plan = Plan::frozen(Arm::W16, FROZEN_FRAMES).unwrap();
        let id = ident("w16");
        let mut ledger = ledger_value(&plan, &id);
        ledger["runner_note"] = json!("extra keys are ignored");
        let bytes = serde_json::to_vec(&ledger).unwrap();
        assert_eq!(check_ledger(&bytes, &plan, &id).unwrap(), sha256_hex(&bytes));

        let mut other = ledger.clone();
        other["incarnations"][20]["leave"] = json!(9);
        assert!(check_ledger(&serde_json::to_vec(&other).unwrap(), &plan, &id).is_err());
        let mut other = ledger.clone();
        other["run_id"] = json!("run-2");
        assert!(check_ledger(&serde_json::to_vec(&other).unwrap(), &plan, &id).is_err());
        let mut other = ledger.clone();
        other.as_object_mut().unwrap().remove("windows");
        assert!(check_ledger(&serde_json::to_vec(&other).unwrap(), &plan, &id).is_err());
        assert!(check_ledger(&bytes, &Plan::frozen(Arm::W32, FROZEN_FRAMES).unwrap(), &ident("w32")).is_err());
        assert_eq!(ledger["windows"][79]["last_frame"], json!(1_199));
        assert_eq!(ledger["windows"][1]["first_frame"], json!(15));
    }

    #[test]
    fn phase_file_rules() {
        let plan = Plan::frozen(Arm::S16, FROZEN_FRAMES).unwrap();
        let id = ident("s16");
        let phase = |created: u64, warm: u64, t0: u64| {
            json!({"schema": PHASE_SCHEMA, "batch_id": "batch-1", "run_id": "run-1",
                   "topology": "direct", "arm": "s16", "frames": 1_200,
                   "created_us": created, "warmup_start_us": warm, "t0_us": t0})
        };
        let ok = serde_json::to_vec(&phase(1_000_000, 1_250_000, 4_250_000)).unwrap();
        assert_eq!(
            parse_phase(&ok, &plan, &id).unwrap(),
            Phase { created_us: 1_000_000, warmup_start_us: 1_250_000, t0_us: 4_250_000 }
        );
        for bad in [
            phase(1_000_000, 1_249_999, 4_249_999), // lead too short
            phase(1_000_000, 1_250_000, 4_250_001), // warm-up not exactly 3 s
        ] {
            assert!(parse_phase(&serde_json::to_vec(&bad).unwrap(), &plan, &id).is_err());
        }
        let mut extra = phase(1_000_000, 1_250_000, 4_250_000);
        extra["unknown"] = json!(1);
        assert!(parse_phase(&serde_json::to_vec(&extra).unwrap(), &plan, &id).is_err());
        assert!(parse_phase(&ok, &plan, &ident("s32")).is_err());
    }

    #[test]
    fn tile_payload_is_tag_plus_shared_filler() {
        let body = filler_body(64);
        assert_eq!(body.len(), 64 - TAG_BYTES);
        let mut payload = tile_tag(3, 16, 77).to_vec();
        payload.extend_from_slice(&body);
        assert!(tile_payload_ok(&payload, 3, 16, 77, &body));
        assert!(!tile_payload_ok(&payload, 4, 16, 77, &body));
        assert!(!tile_payload_ok(&payload, 3, 16, 78, &body));
        payload[20] ^= 1;
        assert!(!tile_payload_ok(&payload, 3, 16, 77, &body));
        assert_eq!(filler_body(64), filler_body(64), "deterministic");
    }
}
