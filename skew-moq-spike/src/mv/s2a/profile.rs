//! The stage-2a verification profile: one frozen file, no serde defaults,
//! every input read once and validated together before anything is exposed.
use super::LABEL;
use anyhow::{ensure, Context, Result};
use moq_native_ietf::quic::{CongestionChoice, TransportProfile};
use mv_chooser::{content::Ladder, sha256, Arm, Context as Owner, Plan, Profile, Rates, Snapshot};
use serde::{Deserialize, Serialize};
use std::path::{Path, PathBuf};

pub(in crate::mv) const PROFILE_LABEL: &str = "STAGE-2A VERIFICATION PROFILE — not a registration";
pub(in crate::mv) const SCHEMA: &str = "mv-s2a-profile-3";
/// The crate's control pool is declared and validated only: no application
/// or transport reservation exists (S8, CR18).
pub(in crate::mv) const CONTROL_STATUS: &str = "declared, not enforced";
/// Audit space reserved before every batch and verified after it (S7/S8).
pub(in crate::mv) const AUDIT_BATCH_RESERVE: u64 = 4 << 20;
/// Audit space kept for the final rows: failures, outstanding keys, the
/// journal summary and the footer (S8).
pub(in crate::mv) const AUDIT_FINAL_RESERVE: u64 = 1 << 20;
pub(in crate::mv) const STATUS: &str = "provisional: none of these values is an investigator decision";
/// The only stale-report policy the compiled crate implements: the latest
/// complete report persists until a newer complete report replaces it.
pub(in crate::mv) const STALE_POLICY: &str = "persist_until_replaced";
/// Historical script label. B2/N2 have D2 rank at startup in both profiles.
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

/// The relay's ingress stream limits (T9, CR6 part): the peer-initiated
/// stream limits the default-mode relay advertises to every connection,
/// configured with its opt-in flags and attested by the relay's own
/// transport file. Relay policy stays default. The publisher only records
/// them; the launcher configures the relay and the census binds the
/// attestation to the run.
#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub(in crate::mv) struct RelayIngress {
    pub max_concurrent_uni_streams: u32,
    pub max_concurrent_bidi_streams: u32,
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(in crate::mv) struct Caps {
    /// Released but unadmitted keys (the application queue), after a batch.
    pub queue_keys: usize,
    /// Writer records whose permit has not settled (= outstanding permits).
    /// Settled records are kept to observe late callbacks and are reported
    /// separately (bounded by the plan size).
    pub unsettled_writers: usize,
    /// Planned bytes of exposed objects whose writer has not settled.
    pub unsettled_writer_bytes: u64,
    /// Bytes held in the track store's history. Nothing is evicted in this
    /// stage, so this is the cumulative exposed application bytes.
    pub track_history_bytes: u64,
    /// Decision journal, sidecar rows and the input mirror, every write
    /// including the final rows.
    pub audit_bytes: u64,
    /// Bound on each drain phase after shutdown and on every task join.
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
    /// Filler seed of every object body (S5, CR5): bound here, never taken
    /// from the bed plan (which must carry the same value).
    pub seed: u64,
    pub driver: Arm,
    pub crate_profile: Profile,
    /// Must read "declared, not enforced" (S8).
    pub control_pool_status: String,
    pub context: ContextTemplate,
    pub lanes: Vec<Lane>,
    pub startup_rule: String,
    pub first_report_policy: String,
    pub stale_report_policy: String,
    pub stale_report_policy_status: String,
    pub wake_rule: String,
    pub script: Script,
    #[serde(skip_serializing_if="Option::is_none")]
    pub live: Option<crate::mv::rpath::Live>,
    /// Crate time of the single Shutdown event.
    pub horizon_us: u64,
    pub transport: Transport,
    pub relay_ingress: RelayIngress,
    pub caps: Caps,
}

/// Everything the owner needs, derived from bytes read exactly once.
pub(in crate::mv) struct Bound {
    pub v: Verification,
    pub profile_sha256: String,
    /// Planned application bytes of all keys and the largest number of keys
    /// that can be released and unexpired at once (the queue bound).
    pub plan_bytes: u64,
    pub live_key_bound: usize,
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

    /// Literal checks that need no other file (S5): unique and complete
    /// slots and members, valid rates, ordered sequence and sample times.
    pub fn check_literals(&self) -> Result<()> {
        if let Some(live) = &self.live {
            live.validate(self)?;
        } else {
            ensure!(self.label == PROFILE_LABEL, "profile label must be {PROFILE_LABEL:?}");
            ensure!(self.schema == SCHEMA && self.status == STATUS, "profile schema or status");
            ensure!(self.startup_rule == STARTUP_RULE, "startup rule is not the compiled one");
        }
        ensure!(self.run_label == LABEL, "run label must be {LABEL:?}");
        ensure!(hex_ok(&self.plan_sha256), "plan pin must be a lowercase SHA-256 literal");
        ensure!(self.crate_profile.plan_sha256 == self.plan_sha256, "crate profile and file pin disagree");
        ensure!(self.control_pool_status == CONTROL_STATUS, "control pool status must be {CONTROL_STATUS:?}");
        ensure!(self.first_report_policy == FIRST_REPORT, "first-report policy is not the compiled one");
        // Required declared input: only the compiled persistence is supported,
        // and it is marked provisional (not a registration decision).
        ensure!(self.stale_report_policy == STALE_POLICY, "unsupported stale-report policy");
        ensure!(self.stale_report_policy_status == "provisional", "stale-report policy must be marked provisional");
        ensure!(self.wake_rule == WAKE_RULE, "wake rule is not the implemented one");
        let n = self.crate_profile.opening8.len();
        ensure!(n > 0 && self.lanes.len() == n, "lane mapping must cover every membership slot");
        let mut members = std::collections::BTreeSet::new();
        for (k, lane) in self.lanes.iter().enumerate() {
            ensure!(lane.slot as usize == k && !lane.member.is_empty()
                && (125..=250).contains(&lane.cutoff_ms), "invalid lane {k}");
            ensure!(members.insert(lane.member.as_str()), "lane {k}: duplicate member {:?}", lane.member);
        }
        let init = &self.crate_profile.initial;
        for (what, r) in [("initial p0", init.p0), ("initial fast", init.fast)] {
            ensure!(r.check().is_ok(), "{what}: invalid rate");
        }
        let (mut last_at, mut last_sample) = (None, init.sample_us);
        for (i, r) in self.script.rates.iter().enumerate() {
            ensure!(r.rates.p0.check().is_ok() && r.rates.fast.check().is_ok(), "scripted rates {i}: invalid rate");
            ensure!(r.rates.sample_us <= r.at_us && last_at.is_none_or(|l| l < r.at_us),
                "scripted rates {i}: must be delivered in strictly increasing time after sampling");
            ensure!(r.rates.sample_us > last_sample,
                "scripted rates {i}: sample times must strictly increase (after the initial sample)");
            last_at = Some(r.at_us);
            last_sample = r.rates.sample_us;
        }
        let (mut last_at, mut last_seq, mut last_sample) = (None, 0u64, 0u64);
        for (i, r) in self.script.reports.iter().enumerate() {
            let s = &r.snapshot;
            ensure!(s.complete_us <= r.at_us && s.sample_us <= s.complete_us
                && last_at.is_none_or(|l| l < r.at_us) && s.epoch == self.context.membership,
                "scripted report {i}: causal times and membership epoch");
            ensure!(s.seq > last_seq && s.sample_us >= last_sample,
                "scripted report {i}: sequence must strictly increase and sample times must not decrease");
            ensure!(s.lanes.len() == n, "scripted report {i} must be complete");
            let mut slots = std::collections::BTreeSet::new();
            for lane in &s.lanes {
                let k = lane.slot as usize;
                ensure!(k < n && slots.insert(k), "scripted report {i}: slot {k} out of range or duplicated");
                ensure!(self.lanes[k].cutoff_ms == lane.z,
                    "scripted report {i}: lane {k} must carry its declared cutoff");
            }
            ensure!(slots.len() == n, "scripted report {i}: slots must be unique and complete");
            last_at = Some(r.at_us);
            last_seq = s.seq;
            last_sample = s.sample_us;
        }
        let c = &self.caps;
        ensure!(c.queue_keys > 0 && c.unsettled_writers > 0 && c.unsettled_writer_bytes > 0
            && c.track_history_bytes > 0 && c.audit_bytes > 0 && c.drain_us > 0, "caps must be positive");
        self.transport.native()?;
        ensure!(self.relay_ingress.max_concurrent_uni_streams > 0 && self.relay_ingress.max_concurrent_bidi_streams > 0,
            "relay ingress stream limits must be positive");
        Ok(())
    }

    /// L2: the lanes' members, in slot order, must be exactly the launched
    /// topology's members (uniqueness alone does not prove membership).
    pub fn check_members(&self, members: &[String]) -> Result<()> {
        let lanes: Vec<&str> = self.lanes.iter().map(|l| l.member.as_str()).collect();
        let launched: Vec<&str> = members.iter().map(String::as_str).collect();
        ensure!(lanes == launched, "lane members {lanes:?} differ from the launched topology {launched:?}");
        Ok(())
    }

    /// Capacity preflight (S7): every cap is checked against what the plan
    /// and the pools can demand before anything is admitted, so no cap can
    /// be crossed by a committed batch. Runtime checks stay as a guard.
    pub fn check_caps(&self, plan_bytes: u64, live_key_bound: usize) -> Result<()> {
        let c = &self.caps;
        let pools = &self.crate_profile.pools;
        let objects: u64 = pools.iter().map(|p| u64::from(p.objects)).sum();
        let bytes: u64 = pools.iter().map(|p| p.bytes).sum();
        ensure!(c.unsettled_writers as u64 >= objects,
            "cap preflight: unsettled_writers {} below the pools' {objects} permits", c.unsettled_writers);
        ensure!(c.unsettled_writer_bytes >= bytes,
            "cap preflight: unsettled_writer_bytes {} below the pools' {bytes} B", c.unsettled_writer_bytes);
        ensure!(c.queue_keys >= live_key_bound,
            "cap preflight: queue_keys {} below the plan's {live_key_bound} simultaneously live keys", c.queue_keys);
        ensure!(c.track_history_bytes >= plan_bytes,
            "cap preflight: track_history_bytes {} below the plan's {plan_bytes} B (no eviction in this stage)",
            c.track_history_bytes);
        let audit_min = AUDIT_BATCH_RESERVE + AUDIT_FINAL_RESERVE;
        ensure!(c.audit_bytes >= audit_min,
            "cap preflight: audit_bytes {} below the {audit_min} B batch and final reserves", c.audit_bytes);
        Ok(())
    }
}

/// Largest number of planned keys released and not yet purged at any instant
/// (a key is queued from its release through its expiry, purged after it).
pub(in crate::mv) fn live_key_bound(plan: &Plan) -> usize {
    let mut edges: Vec<(u64, i32)> = Vec::with_capacity(plan.objects.len() * 2);
    for item in &plan.objects {
        edges.push((item.release_us, 1));
        edges.push((item.part.expiry.saturating_add(1), -1));
    }
    edges.sort();
    let (mut live, mut most) = (0i64, 0i64);
    for (_, d) in edges {
        live += i64::from(d);
        most = most.max(live);
    }
    most as usize
}

fn read(path: &Path) -> Result<Vec<u8>> {
    std::fs::read(path).with_context(|| format!("read {}", path.display()))
}

/// Read the profile, plan and registered metadata once. The raw profile
/// bytes must equal the launcher's expected digest (S5: computed from the
/// launcher's own canonical bytes, never from the offered file); then the
/// plan is validated against the literal pin, the regenerated ledger, the
/// stage boundary and `State::new` on the same immutable values, and every
/// cap is preflighted.
pub(in crate::mv) fn bind(path: &Path, expected_sha256: &str, run: &str, attempt: u32, members: &[String])
    -> Result<Bound> {
    ensure!(hex_ok(expected_sha256), "expected profile digest must be a lowercase SHA-256 literal");
    let raw = read(path)?;
    let profile_sha256 = sha256(&raw);
    ensure!(profile_sha256 == expected_sha256,
        "profile bytes differ from the launcher's expected digest ({profile_sha256} != {expected_sha256})");
    let v: Verification = serde_json::from_slice(&raw).context("parse verification profile")?;
    v.check_literals()?;
    v.check_members(members)?;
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
    let plan_bytes = plan.objects.iter().map(|o| u64::from(o.part.w)).sum();
    let live = live_key_bound(&plan);
    v.check_caps(plan_bytes, live)?;
    let transport = v.transport.native()?;
    Ok(Bound { v, profile_sha256, plan_bytes, live_key_bound: live, plan, plan_bytes_sha256, transport })
}
