//! The stage-2a verification profile: one frozen file, no serde defaults,
//! every input read once and validated together before anything is exposed.
use super::LABEL;
use anyhow::{ensure, Context, Result};
use moq_native_ietf::quic::{CongestionChoice, TransportProfile};
use mv_chooser::{content::Ladder, sha256, Arm, Context as Owner, Plan, Profile, Rates, Snapshot};
use serde::{Deserialize, Serialize};
use std::path::{Path, PathBuf};

pub(in crate::mv) const PROFILE_LABEL: &str = "STAGE-2A VERIFICATION PROFILE — not a registration";
pub(in crate::mv) const SCHEMA: &str = "mv-s2a-profile-1";
pub(in crate::mv) const STATUS: &str = "provisional: none of these values is an investigator decision";
/// The only stale-report policy the compiled crate implements: the latest
/// complete report persists until a newer complete report replaces it.
pub(in crate::mv) const STALE_POLICY: &str = "persist_until_replaced";
/// The compiled startup rule (crate `Arm::rule`): before the first complete
/// report every arm uses gate gS and key I.
pub(in crate::mv) const STARTUP_RULE: &str = "gS-and-I-before-first-complete-report/CutB-v1";
pub(in crate::mv) const FIRST_REPORT: &str = "first-complete-report-installs-at-its-batch/CutB-v1";
pub(in crate::mv) const WAKE_RULE: &str = "actual-time-batches,requested-and-actual-logged,no-backdating/v1";

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(in crate::mv) struct Lane {
    pub slot: u8,
    /// Member of the scripted membership this lane stands for.
    pub member: String,
    /// Declared cutoff z in ms (the scripted reports must carry the same).
    pub cutoff_ms: u8,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(in crate::mv) struct ScriptedRates {
    /// Crate time (µs from t0) at which the observation is delivered.
    pub at_us: u64,
    pub rates: Rates,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(in crate::mv) struct ScriptedReport {
    pub at_us: u64,
    pub snapshot: Snapshot,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(in crate::mv) struct Script {
    pub rates: Vec<ScriptedRates>,
    pub reports: Vec<ScriptedReport>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(in crate::mv) struct Transport {
    pub congestion: String,
    pub send_window: u64,
    pub stream_receive_window: u32,
    pub receive_window: u32,
    pub max_concurrent_uni_streams: u32,
    pub max_concurrent_bidi_streams: u32,
    pub segmentation_offload: bool,
    pub priority_mapping: String,
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(in crate::mv) struct Caps {
    /// Released but unadmitted keys (the application queue).
    pub queue_keys: usize,
    /// Writer records alive at once (outstanding permits plus settled
    /// records kept until drain are counted separately).
    pub pending_tasks: usize,
    /// Bytes exposed to the transport whose writer has not reported a terminal.
    pub retained_bytes: u64,
    /// Decision journal plus sidecar bytes.
    pub audit_bytes: u64,
    /// Bound on each drain phase after shutdown.
    pub drain_us: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(in crate::mv) struct ContextTemplate {
    pub process: String,
    pub hop: String,
    pub connection: String,
    pub session: String,
    pub request: String,
    pub generation: u64,
    pub membership: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(in crate::mv) struct Verification {
    pub label: String,
    pub schema: String,
    pub status: String,
    pub run_label: String,
    pub plan_path: PathBuf,
    /// Literal pin. Never computed from the offered plan.
    pub plan_sha256: String,
    pub metadata_root: PathBuf,
    pub driver: Arm,
    pub crate_profile: Profile,
    pub context: ContextTemplate,
    pub lanes: Vec<Lane>,
    pub startup_rule: String,
    pub first_report_policy: String,
    pub stale_report_policy: String,
    pub stale_report_policy_status: String,
    pub wake_rule: String,
    pub script: Script,
    /// Crate time of the single Shutdown event.
    pub horizon_us: u64,
    pub transport: Transport,
    pub caps: Caps,
}

/// Everything the owner needs, derived from bytes read exactly once.
pub(in crate::mv) struct Bound {
    pub v: Verification,
    pub profile_sha256: String,
    pub plan: Plan,
    pub plan_bytes_sha256: String,
    pub transport: TransportProfile,
}

impl Transport {
    pub fn native(&self) -> Result<TransportProfile> {
        let congestion = match self.congestion.as_str() {
            "bbr" => CongestionChoice::Bbr,
            "cubic" => CongestionChoice::Cubic,
            other => anyhow::bail!("unsupported congestion controller {other}"),
        };
        ensure!(self.priority_mapping == "moqt-v2", "the publisher maps priorities with moqt-v2 only");
        ensure!(self.send_window > 0 && self.stream_receive_window > 0 && self.receive_window > 0
            && self.max_concurrent_uni_streams > 0 && self.max_concurrent_bidi_streams > 0,
            "transport profile values must be positive");
        Ok(TransportProfile {
            congestion,
            send_window: self.send_window,
            stream_receive_window: self.stream_receive_window,
            receive_window: self.receive_window,
            max_concurrent_uni_streams: self.max_concurrent_uni_streams,
            max_concurrent_bidi_streams: self.max_concurrent_bidi_streams,
            segmentation_offload: self.segmentation_offload,
        })
    }
}

pub(in crate::mv) fn hex_ok(s: &str) -> bool {
    s.len() == 64 && s.bytes().all(|b| b.is_ascii_hexdigit() && !b.is_ascii_uppercase())
}

impl Verification {
    pub fn owner(&self, run: &str, attempt: u32) -> Owner {
        let c = &self.context;
        Owner {
            run: run.to_owned(), attempt, process: c.process.clone(), hop: c.hop.clone(),
            connection: c.connection.clone(), session: c.session.clone(), request: c.request.clone(),
            generation: c.generation, membership: c.membership,
        }
    }

    /// Literal checks that need no other file.
    pub fn check_literals(&self) -> Result<()> {
        ensure!(self.label == PROFILE_LABEL, "profile label must be {PROFILE_LABEL:?}");
        ensure!(self.schema == SCHEMA && self.status == STATUS, "profile schema or status");
        ensure!(self.run_label == LABEL, "run label must be {LABEL:?}");
        ensure!(hex_ok(&self.plan_sha256), "plan pin must be a lowercase SHA-256 literal");
        ensure!(self.crate_profile.plan_sha256 == self.plan_sha256, "crate profile and file pin disagree");
        ensure!(self.startup_rule == STARTUP_RULE, "startup rule is not the compiled one");
        ensure!(self.first_report_policy == FIRST_REPORT, "first-report policy is not the compiled one");
        // Required declared input: only the compiled persistence is supported,
        // and it is marked provisional (not a registration decision).
        ensure!(self.stale_report_policy == STALE_POLICY, "unsupported stale-report policy");
        ensure!(self.stale_report_policy_status == "provisional", "stale-report policy must be marked provisional");
        ensure!(self.wake_rule == WAKE_RULE, "wake rule is not the implemented one");
        let n = self.crate_profile.opening8.len();
        ensure!(self.lanes.len() == n, "lane mapping must cover every membership slot");
        for (k, lane) in self.lanes.iter().enumerate() {
            ensure!(lane.slot as usize == k && !lane.member.is_empty()
                && (125..=250).contains(&lane.cutoff_ms), "invalid lane {k}");
        }
        let mut last = None;
        for r in &self.script.rates {
            ensure!(r.rates.sample_us <= r.at_us && last.is_none_or(|l| l < r.at_us),
                "scripted rates must be delivered in strictly increasing time after sampling");
            last = Some(r.at_us);
        }
        let mut last = None;
        for (i, r) in self.script.reports.iter().enumerate() {
            let s = &r.snapshot;
            ensure!(s.complete_us <= r.at_us && s.sample_us <= s.complete_us
                && last.is_none_or(|l| l < r.at_us) && s.epoch == self.context.membership,
                "scripted report {i}: causal times and membership epoch");
            ensure!(s.lanes.len() == n, "scripted report {i} must be complete");
            for lane in &s.lanes {
                let k = lane.slot as usize;
                ensure!(k < n && self.lanes[k].cutoff_ms == lane.z,
                    "scripted report {i}: lane {k} must carry its declared cutoff");
            }
            last = Some(r.at_us);
        }
        let c = &self.caps;
        ensure!(c.queue_keys > 0 && c.pending_tasks > 0 && c.retained_bytes > 0 && c.audit_bytes > 0
            && c.drain_us > 0, "caps must be positive");
        self.transport.native()?;
        Ok(())
    }
}

fn read(path: &Path) -> Result<Vec<u8>> {
    std::fs::read(path).with_context(|| format!("read {}", path.display()))
}

/// Read the profile, plan and registered metadata once; validate the plan
/// against the literal pin, the regenerated ledger, the stage boundary and
/// `State::new` on the same immutable values.
pub(in crate::mv) fn bind(path: &Path, run: &str, attempt: u32) -> Result<Bound> {
    let raw = read(path)?;
    let profile_sha256 = sha256(&raw);
    let v: Verification = serde_json::from_slice(&raw).context("parse verification profile")?;
    v.check_literals()?;
    let plan_raw = read(&v.plan_path)?;
    let plan_bytes_sha256 = sha256(&plan_raw);
    ensure!(plan_bytes_sha256 == v.plan_sha256, "plan file differs from the pinned literal");
    let plan: Plan = serde_json::from_slice(&plan_raw).context("parse plan")?;
    let root = &v.metadata_root;
    let ladder = Ladder::validate(
        &read(&root.join("w_density_ladder/ladder_objects.csv"))?,
        &read(&root.join("w_density_layers_pack/objects.csv"))?,
        &read(&root.join("w_density_ladder/manifest.json"))?,
    ).map_err(anyhow::Error::msg).context("registered metadata")?;
    ladder.verify(&plan, v.crate_profile.mandatory_expiry_us, &v.plan_sha256)
        .map_err(anyhow::Error::msg).context("Ladder::verify")?;
    mv_chooser::validate_stage2a(&v.crate_profile, v.driver).map_err(anyhow::Error::msg)?;
    mv_chooser::State::new(v.owner(run, attempt), v.crate_profile.clone(), &plan, v.driver)
        .map_err(anyhow::Error::msg).context("State::new")?;
    let transport = v.transport.native()?;
    Ok(Bound { v, profile_sha256, plan, plan_bytes_sha256, transport })
}
