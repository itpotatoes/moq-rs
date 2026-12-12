//! Stage 2a (flag on): the bed publisher holds every planned part in the
//! decision crate's application queue and exposes a subgroup to the
//! transport only after the crate commits a keyed permit for it. All arms
//! are evaluated on the same pre-commit state; only the driver commits.
//! localhost, unshaped — wiring check, not a result.
pub mod check;
pub(in crate::mv) mod content;
pub(in crate::mv) mod owner;
pub(in crate::mv) mod profile;
pub(in crate::mv) mod sidecar;
pub(in crate::mv) mod ticket;
#[cfg(test)]
mod tests;

use super::{plan::{Kind, Plan as BedPlan, TRACKS}, until, Common};
use crate::now_us;
use super::rpath::{self,origin::Origin,broker::Broker};
use anyhow::{bail, ensure, Context, Result};
use moq_native_ietf::{quic, tls};
use moq_transport::{
    serve::{ServeError, Track},
    session::{DataPriorityMapping, Session, SessionConfig, SessionError},
};
use mv_chooser::{audit::{Header, Journal}, sha256};
use serde_json::{json, Value};
use std::{
    collections::{BTreeMap, BTreeSet, VecDeque},
    io::Write,
    path::{Path, PathBuf},
    sync::Arc,
};
use tokio::{sync::{mpsc, watch, Notify}, task::JoinSet};

/// Carried by every stage-2a output file name and census row.
pub const LABEL: &str = "localhost, unshaped — wiring check, not a result";

pub(in crate::mv) fn file_name(stem: &str, ext: &str) -> String {
    format!("{stem} {LABEL}.{ext}")
}

pub(in crate::mv) struct Files {
    pub events: PathBuf,
    pub inputs: PathBuf,
    pub decisions: PathBuf,
    pub ledger: PathBuf,
}

impl Files {
    pub fn new(dir: &Path) -> Self {
        Self {
            events: dir.join(file_name("s2a_events", "jsonl")),
            inputs: dir.join(file_name("s2a_inputs", "jsonl")),
            decisions: dir.join(file_name("decisions", "jsonl")),
            ledger: dir.join(file_name("ledger", "jsonl")),
        }
    }
}

fn create_new(path: &Path, bytes: &[u8]) -> Result<()> {
    let mut f = std::fs::File::create_new(path).with_context(|| format!("create {}", path.display()))?;
    f.write_all(bytes)?;
    f.sync_all()?;
    Ok(())
}

/// Parse `name: value,` pairs out of quinn's TransportConfig Debug output.
pub(in crate::mv) fn applied_fields(debug: &str) -> Value {
    let mut out = serde_json::Map::new();
    for key in ["max_concurrent_bidi_streams", "max_concurrent_uni_streams", "stream_receive_window",
                "receive_window", "send_window", "enable_segmentation_offload", "max_idle_timeout",
                "keep_alive_interval", "mtu_discovery_config", "send_fairness"] {
        // A leading space keeps `receive_window` from matching inside
        // `stream_receive_window`.
        let needle = format!(" {key}: ");
        let value = debug.find(&needle).map(|at| {
            let rest = &debug[at + needle.len()..];
            let mut depth = 0i32;
            let end = rest.char_indices().find(|&(_, c)| {
                match c { '(' | '{' | '[' => depth += 1, ')' | '}' | ']' => depth -= 1, _ => {} }
                (c == ',' && depth == 0) || depth < 0
            }).map_or(rest.len(), |(i, _)| i);
            rest[..end].trim().to_owned()
        });
        out.insert(key.to_owned(), json!(value));
    }
    Value::Object(out)
}

/// Failure evidence retained through shutdown (R7, CR1, S2). Every fault is
/// kept with its own stamp (in-task for task ends, the callback stamp for a
/// terminal); the earliest is named in the footer. Rows are written through
/// to the sidecar as they occur (bounded; the rest are counted).
struct Failures {
    first: Option<(u64, String, String)>,
    count: u64,
    pending: Vec<Value>,
    written: u64,
    dropped: u64,
    horizon_abs: Option<u64>,
}

const MAX_FAILURE_ROWS: u64 = 256;

impl Failures {
    fn new() -> Self {
        Self { first: None, count: 0, pending: Vec::new(), written: 0, dropped: 0, horizon_abs: None }
    }

    fn record(&mut self, t_us: u64, kind: &str, what: String) {
        self.count += 1;
        if self.written + (self.pending.len() as u64) < MAX_FAILURE_ROWS {
            self.pending.push(json!({"rec":"s2a_failure", "t_us":t_us, "kind":kind, "what":what, "fatal":true,
                "before_horizon":self.horizon_abs.map(|h| t_us < h)}));
        } else {
            self.dropped += 1;
        }
        if self.first.as_ref().is_none_or(|f| t_us < f.0) {
            self.first = Some((t_us, kind.to_owned(), what));
        }
    }

    fn any(&self) -> bool {
        self.first.is_some()
    }

    fn flush_into(&mut self, sidecar: &mut sidecar::Sidecar) -> Result<()> {
        while let Some(row) = self.pending.first() {
            sidecar.row(row.clone())?;
            self.pending.remove(0);
            self.written += 1;
        }
        Ok(())
    }
}

/// `members`: the launched topology's members in slot order (L2), checked
/// against the profile's lanes before anything else is bound.
pub async fn publish_s2a(common: Common, profile: PathBuf, expected_sha256: String, members: Vec<String>) -> Result<()> {
    ensure!(common.run_dir.is_dir(), "missing run directory");
    let files = Files::new(&common.run_dir);
    let mut sidecar = sidecar::Sidecar::new(&common.run_id, &files.events, &files.inputs)?;
    sidecar.row(json!({"rec":"s2a_start", "evidence_version":8, "t_us":now_us(), "t0_us":common.t0_us, "profile":profile,
        "expected_profile_sha256":expected_sha256, "mode":"verification", "network_result":false,
        "score_eligible":false}))?;
    sidecar.flush()?;
    let mut failures = Failures::new();
    let result = run(&common, &profile, &expected_sha256, &members, &files, &mut sidecar, &mut failures).await;
    if let Err(error) = &result {
        failures.record(now_us(), "exit", format!("{error:#}"));
    }
    // Final rows may use the audit reserve (S8).
    sidecar.enter_reserve();
    failures.flush_into(&mut sidecar)?;
    let status = if result.is_ok() && !failures.any() { "ok" } else { "error" };
    let summary = result.as_ref().ok().cloned().unwrap_or(Value::Null);
    sidecar.row(json!({"rec":"s2a_done", "t_us":now_us(), "status":status,
        "first_failure":failures.first.as_ref().map(|f| &f.2),
        "first_failure_at":failures.first.as_ref().map(|f| json!({"t_us":f.0, "kind":f.1})),
        "faults":failures.count, "fault_rows_dropped":failures.dropped, "summary":summary,
        "audit_bytes_before_footer":sidecar.total()}))?;
    sidecar.flush()?;
    match (result, failures.first) {
        (Ok(_), None) => Ok(()),
        (Err(error), _) => Err(error),
        (Ok(_), Some((_, _, what))) => bail!("{what}"),
    }
}

/// How a task ended, stamped inside the task (S2).
enum Ended {
    /// The task's own work returned (normal: an orderly end of that work).
    Own { normal: bool, result: String },
    /// The task observed the owner's local stop signal.
    Stopped,
}

struct TaskEnd {
    name: String,
    end_us: u64,
    how: Ended,
}

/// Witness of an exceptional exit (T4): a guard inside every task stamps the
/// instant its future is dropped without returning (panic unwind or abort).
#[derive(Clone, Copy, Debug)]
struct GuardEnd {
    end_us: u64,
    panicking: bool,
}

type GuardSlot = Arc<std::sync::Mutex<Option<GuardEnd>>>;

struct TaskGuard {
    slot: GuardSlot,
    returned: bool,
}

impl Drop for TaskGuard {
    fn drop(&mut self) {
        if !self.returned {
            let end = GuardEnd { end_us: now_us(), panicking: std::thread::panicking() };
            if let Ok(mut slot) = self.slot.lock() {
                slot.get_or_insert(end);
            }
        }
    }
}

type Joined = Result<(tokio::task::Id, TaskEnd), tokio::task::JoinError>;

/// One task set's stop and join, collected in bounded memory before any
/// evidence is written (T5).
struct Drained {
    started_us: u64,
    finished_us: u64,
    set: &'static str,
    stop_us: Option<u64>,
    bound_us: u64,
    joined: Vec<(u64,Joined)>,
    overflow: u64,
    timed_out: bool,
    abort_timed_out: bool,
    unjoined: Vec<String>,
    elapsed_us: u64,
}

/// At most this many join results are kept per set; the rest are counted.
const MAX_JOIN_RESULTS: usize = 64;

/// The network/session task and the serve tasks, each with a local stop
/// signal whose issue time is recorded before it is sent (S2).
struct Tasks {
    servers: JoinSet<TaskEnd>,
    network: JoinSet<TaskEnd>,
    serve_stop: watch::Sender<bool>,
    serve_stop_us: Option<u64>,
    net_stop: watch::Sender<bool>,
    net_stop_us: Option<u64>,
    /// Every spawned task: name, set (true = network) and its guard.
    names: BTreeMap<tokio::task::Id, (String, bool, GuardSlot)>,
    joined_ids: BTreeSet<tokio::task::Id>,
}

impl Tasks {
    fn new() -> Self {
        Self { servers: JoinSet::new(), network: JoinSet::new(), serve_stop: watch::channel(false).0,
            serve_stop_us: None, net_stop: watch::channel(false).0, net_stop_us: None, names: BTreeMap::new(),
            joined_ids: BTreeSet::new() }
    }

    /// Spawn one task with its exit guard (T4).
    fn spawn_in(&mut self, network: bool, name: String,
                work: impl std::future::Future<Output = TaskEnd> + Send + 'static) {
        let slot: GuardSlot = Arc::default();
        let guard_slot = slot.clone();
        moq_transport::evidence::push(||json!({"event":"spawn","task":name}));
        let observed = moq_transport::evidence::stamp().map(|_| name.clone());
        let task = async move {
            let mut guard = TaskGuard { slot: guard_slot, returned: false };
            let end = work.await;
            moq_transport::evidence::push(||json!({"event":"exit","task":observed}));
            guard.returned = true;
            end
        };
        let set = if network { &mut self.network } else { &mut self.servers };
        let handle = set.spawn(task);
        self.names.insert(handle.id(), (name, network, slot));
    }

    fn spawn_network(&mut self, session: Session) {
        let mut stop = self.net_stop.subscribe();
        self.spawn_in(true, "session".into(), async move {
            tokio::select! {
                biased;
                result = session.run() => TaskEnd { name: "session".into(), end_us: now_us(),
                    how: Ended::Own { normal: result.is_ok(), result: format!("{result:?}") } },
                _ = stop.wait_for(|s| *s) => TaskEnd { name: "session".into(), end_us: now_us(), how: Ended::Stopped },
            }
        });
    }

    fn spawn_serve(&mut self, kind: Kind, sub: moq_transport::session::Subscribed,
                   reader: moq_transport::serve::TrackReader, policy: Arc<ticket::Policy>,
                   route_tx: mpsc::UnboundedSender<(Kind, u64)>) {
        let mut stop = self.serve_stop.subscribe();
        let name = format!("serve {}", kind.name());
        let task_name = name.clone();
        self.spawn_in(false, name, async move {
            let run = async {
                let mut sub = sub;
                sub.accept(&reader).await?;
                let _ = route_tx.send((kind, now_us()));
                sub.serve_accepted_live(reader, Some(policy)).await
            };
            // The task's own work is polled first, so a result that is ready
            // when the stop arrives is reported as its own end, never hidden
            // behind the stop (T4).
            tokio::select! {
                biased;
                result = run => {
                    let end_us = now_us();
                    let normal = matches!(result, Ok(()) | Err(SessionError::Serve(ServeError::Done | ServeError::Cancel)));
                    TaskEnd { name: task_name, end_us, how: Ended::Own { normal, result: format!("{result:?}") } }
                }
                _ = stop.wait_for(|s| *s) => TaskEnd { name: task_name, end_us: now_us(), how: Ended::Stopped },
            }
        });
    }

    /// Record the stop time, then signal (never the other way round).
    fn stop_servers(&mut self) {
        if self.serve_stop_us.is_none() {
            self.serve_stop_us = Some(now_us());
            self.serve_stop.send_replace(true);
        }
    }

    fn stop_network(&mut self) {
        if self.net_stop_us.is_none() {
            self.net_stop_us = Some(now_us());
            self.net_stop.send_replace(true);
        }
    }

    /// The one classifier for every join (S2, T4). A task end is excused
    /// only on the explicit stop-observed branch at or after a recorded local
    /// stop. A task whose own work ended is never excused, even after the
    /// stop: its result may have been ready before the stop was observed. An
    /// exceptional exit (panic, abort) is stamped by the task's guard.
    fn classify(&mut self, joined: Joined, failures: &mut Failures) -> Value {
        self.classify_at(joined, failures, now_us())
    }

    fn classify_at(&mut self, joined: Joined, failures: &mut Failures, joined_us: u64) -> Value {
        match joined {
            Ok((id, end)) => {
                self.joined_ids.insert(id);
                let stop_us = if end.name == "session" { self.net_stop_us } else { self.serve_stop_us };
                let (how, result, normal, excused) = match &end.how {
                    Ended::Stopped => ("stopped", None, None, stop_us.is_some_and(|s| end.end_us >= s)),
                    Ended::Own { normal, result } => ("own", Some(result.clone()), Some(*normal), false),
                };
                if !excused {
                    let why = match (&end.how, stop_us) {
                        (_, Some(s)) if end.end_us < s => format!("before the local stop at {s}"),
                        (Ended::Own { .. }, Some(s)) =>
                            format!("by its own work, not on the stop-observed branch (local stop at {s})"),
                        (_, None) => "without a prior local stop".to_owned(),
                        _ => "abnormally after the local stop".to_owned(),
                    };
                    failures.record(end.end_us, "task", format!("{} ended at {} {why}: {}", end.name, end.end_us,
                        result.as_deref().unwrap_or("stopped")));
                }
                json!({"rec":"s2a_task_end", "task":end.name, "end_us":end.end_us, "stop_us":stop_us,
                    "how":how, "result":result, "normal":normal, "class":if excused {"excused"} else {"fault"},
                    "joined_us":joined_us})
            }
            Err(join) => {
                self.joined_ids.insert(join.id());
                let (name, guard) = match self.names.get(&join.id()) {
                    Some((name, _, slot)) => (name.clone(), slot.lock().ok().and_then(|g| *g)),
                    None => ("unknown task".to_owned(), None),
                };
                let how = if join.is_panic() { "panic" } else if join.is_cancelled() { "aborted" } else { "join_error" };
                let stamp = guard.map_or(joined_us, |g| g.end_us);
                failures.record(stamp, "task", format!("{name} did not end by itself ({how}): {join}; guard stamp {:?}",
                    guard.map(|g| g.end_us)));
                json!({"rec":"s2a_task_end", "task":name, "end_us":guard.map(|g| g.end_us),
                    "guard":guard.map(|g| json!({"end_us":g.end_us, "panicking":g.panicking})),
                    "how":how, "result":format!("{join}"), "class":"fault", "joined_us":joined_us})
            }
        }
    }

    /// Stop one set and join it under an absolute deadline, then abort and
    /// collect under a second absolute deadline; no evidence is written here
    /// and nothing here can fail (T5).
    async fn drain_set(&mut self, network: bool, bound_us: u64) -> Drained {
        if network { self.stop_network() } else { self.stop_servers() }
        let start = now_us();
        let deadline = start + bound_us;
        let abort_deadline = deadline + bound_us;
        let mut d = Drained { started_us: start, finished_us: start, set: if network { "network" } else { "serve" },
            stop_us: if network { self.net_stop_us } else { self.serve_stop_us }, bound_us, joined: Vec::new(),
            overflow: 0, timed_out: false, abort_timed_out: false, unjoined: Vec::new(), elapsed_us: 0 };
        let set = if network { &mut self.network } else { &mut self.servers };
        let mut seen = BTreeSet::new();
        let mut take = |d: &mut Drained, j: Joined| {
            seen.insert(match &j { Ok((id, _)) => *id, Err(e) => e.id() });
            if d.joined.len() < MAX_JOIN_RESULTS { d.joined.push((now_us(),j)) } else { d.overflow += 1 }
        };
        for (limit, aborting) in [(deadline, false), (abort_deadline, true)] {
            if aborting {
                if !d.timed_out {
                    break;
                }
                set.abort_all();
            }
            loop {
                if now_us() > limit {
                    if aborting { d.abort_timed_out = true } else { d.timed_out = true }
                    break;
                }
                if set.is_empty() {
                    break;
                }
                let next = tokio::select! {
                    biased;
                    joined = set.join_next_with_id() => Some(joined),
                    _ = until(limit) => None,
                };
                match next {
                    Some(Some(j)) => take(&mut d, j),
                    Some(None) => break,
                    None => {
                        if aborting { d.abort_timed_out = true } else { d.timed_out = true }
                        break;
                    }
                }
            }
        }
        if !set.is_empty() {
            // Tasks that did not yield to the abort: detach them and name them.
            set.detach_all();
        }
        d.unjoined = self.names.iter()
            .filter(|(id, (_, net, _))| *net == network && !seen.contains(id) && !self.joined_ids.contains(id))
            .map(|(_, (name, _, _))| name.clone()).collect();
        d.finished_us = now_us();
        d.elapsed_us = d.finished_us.saturating_sub(start);
        d.timed_out |= d.finished_us > deadline;
        d
    }

    /// Every task is stopped and joined under deadlines before success can
    /// be written: serve tasks first, then the session. Both sets are drained
    /// whatever happens to evidence writes; rows are written afterwards, and
    /// any timeout, unjoined task or write failure vetoes success (T5).
    async fn finish(&mut self, bound_us: u64, failures: &mut Failures, sidecar: &mut sidecar::Sidecar) -> Result<()> {
        let serve = self.drain_set(false, bound_us).await;
        if !moq_transport::evidence::confirmed(serve.started_us+bound_us).await {
            failures.record(now_us(),"terminal","missing relay confirmation".into());
        }
        let network = self.drain_set(true, bound_us).await;
        let mut rows = Vec::new();
        for d in [serve, network] {
            let n = d.joined.len();
            let mut members = Vec::with_capacity(n);
            for (at,j) in d.joined {
                let row = self.classify_at(j, failures, at);
                members.push(row["task"].as_str().unwrap_or_default().to_owned());
                rows.push(row);
            }
            members.sort();
            let now = now_us();
            if d.overflow > 0 {
                failures.record(now, "task", format!("{} join results of the {} set beyond the bound were counted only",
                    d.overflow, d.set));
            }
            if d.timed_out {
                failures.record(now, "task", format!("the {} set did not end within {} µs of its local stop", d.set, d.bound_us));
            }
            if d.abort_timed_out || !d.unjoined.is_empty() {
                failures.record(now, "task", format!("the {} set left tasks unjoined after abort: {:?}", d.set, d.unjoined));
            }
            rows.push(json!({"rec":"s2a_task_drain", "set":d.set, "stop_us":d.stop_us, "bound_us":d.bound_us,
                "members":members, "joined":n, "overflow":d.overflow, "timed_out":d.timed_out, "abort_timed_out":d.abort_timed_out,
                "unjoined":d.unjoined, "elapsed_us":d.elapsed_us, "started_us":d.started_us, "finished_us":d.finished_us}));
        }
        for row in rows {
            if let Err(error) = sidecar.row(row) {
                failures.record(now_us(), "audit", format!("task-end rows not written: {error:#}"));
                return Err(error.context("task-end rows"));
            }
        }
        Ok(())
    }
}

async fn run(common: &Common, profile_path: &Path, expected_sha256: &str, members: &[String], files: &Files,
             sidecar: &mut sidecar::Sidecar, failures: &mut Failures) -> Result<Value> {
    // 1. Bind every immutable input once, before anything else (S5): the raw
    //    profile against the launcher's digest, then validation and the cap
    //    preflight. A refusal here happens before any connection.
    let bound = profile::bind(profile_path, expected_sha256, &common.run_id, 1, members)?;
    let v = &bound.v;
    sidecar.set_budget(sidecar::Budget { cap: v.caps.audit_bytes, final_reserve: profile::AUDIT_FINAL_RESERVE });
    failures.horizon_abs = Some(common.t0_us + v.horizon_us);
    let bed = BedPlan::load(common)?;
    let content = Arc::new(content::Content::new(&bound.plan, &bed, &common.run_id, common.t0_us, v.seed)?);
    let mut ledger = Vec::new();
    for e in content.by_id.values() {
        serde_json::to_writer(&mut ledger, &content.ledger_row(e)?)?;
        ledger.push(b'\n');
    }
    sidecar.admit(ledger.len() as u64)?;
    create_new(&files.ledger, &ledger)?;
    let ledger_sha256 = sha256(&std::fs::read(&files.ledger)?);
    let header = Header { context: v.owner(&common.run_id, 1), driver: v.driver,
        profile: v.crate_profile.clone(), plan: bound.plan.clone(), script: None };
    let journal = Journal::new(&header).map_err(anyhow::Error::msg)?;
    sidecar.set_journal_bytes(journal.record_len() as u64);
    sidecar.row(json!({"rec":"s2a_bound", "profile_sha256":bound.profile_sha256,
        "expected_profile_sha256":expected_sha256, "profile_digest_equal":bound.profile_sha256 == expected_sha256,
        "plan_sha256":bound.plan_bytes_sha256, "ledger_sha256":ledger_sha256, "seed":v.seed, "driver":v.driver,
        "stale_report_policy":v.stale_report_policy, "stale_report_policy_status":v.stale_report_policy_status,
        "startup_rule":v.startup_rule, "first_report_policy":v.first_report_policy, "wake_rule":v.wake_rule,
        "lanes":v.lanes, "members":members, "relay_ingress":v.relay_ingress, "caps":v.caps, "horizon_us":v.horizon_us, "pools":v.crate_profile.pools,
        "control_pool":v.crate_profile.control, "control_pool_status":v.control_pool_status,
        "plan_application_bytes":bound.plan_bytes, "plan_live_key_bound":bound.live_key_bound,
        "audit_reserves":{"batch":profile::AUDIT_BATCH_RESERVE, "final":profile::AUDIT_FINAL_RESERVE},
        "library_subgroup_history_cap":"moq_transport::serve::subgroup::MAX_SUBGROUP_HISTORY (library constant, above every track length here: no eviction)"}))?;
    sidecar.flush()?;
    let namespace = common.validate()?;
    ensure!(now_us() < common.t0_us, "relay setup deadline passed");

    // 2. Connect with the explicit transport profile and attest applied values.
    let establish = async {
        let tls = tls::Args { disable_verify: true, ..Default::default() }.load()?;
        let config = quic::Config::new(common.bind, None, tls)?.with_transport_profile(bound.transport);
        let (config, mut telemetry) = config.with_telemetry();
        let endpoint = quic::Endpoint::new(config)?;
        let transport_debug = endpoint.client.transport_debug();
        let (session, _, transport) = endpoint.client.connect(&common.relay_url, None).await?;
        let handle = telemetry.try_recv().context("missing native telemetry handle")?;
        let controller = handle.controller();
        let mapping = DataPriorityMapping::MoqtV2;
        let config = SessionConfig { max_request_id: 4096, data_priority_mapping: mapping };
        let (session, publisher, subscriber) = Session::connect_with_config(session, None, transport, config).await?;
        let attestation = json!({"rec":"s2a_transport", "requested":{
                "congestion":v.transport.congestion, "send_window":v.transport.send_window,
                "stream_receive_window":v.transport.stream_receive_window,
                "receive_window":v.transport.receive_window,
                "max_concurrent_uni_streams":v.transport.max_concurrent_uni_streams,
                "max_concurrent_bidi_streams":v.transport.max_concurrent_bidi_streams,
                "segmentation_offload":v.transport.segmentation_offload,
                "priority_mapping":v.transport.priority_mapping},
            "applied_config_debug":transport_debug, "applied":applied_fields(&transport_debug),
            "live_controller":controller,
            "priority_mapping":mapping.as_str(), "quinn_priority":{"tick":mapping.to_quinn(0), "pc":mapping.to_quinn(1)},
            "control_reserve":"none: the crate's control pool is declared, not enforced; MoQ control is not gated by data permits but shares the send window and connection flow control with data (CR18)",
            "peer_limits":"not observed (current peer credit unknown)",
            "socket_buffers":"not set; OS defaults, not attested",
            "segmentation_note":"enabled offload does not prove a batched send",
            "connect_us":now_us()});
        Ok::<_, anyhow::Error>((endpoint, session, publisher, subscriber, attestation, handle, transport_debug))
    };
    let (endpoint, session, mut publisher, subscriber, attestation, handle, debug) = tokio::select! {
        biased;
        _ = until(common.t0_us) => bail!("relay setup deadline passed"),
        result = establish => result?,
    };
    let transport_ok = attestation["live_controller"] == json!(v.transport.congestion)
        && attestation["applied"]["send_window"] == json!(v.transport.send_window.to_string())
        && attestation["applied"]["max_concurrent_uni_streams"] == json!(v.transport.max_concurrent_uni_streams.to_string())
        && attestation["applied"]["max_concurrent_bidi_streams"] == json!(v.transport.max_concurrent_bidi_streams.to_string())
        && attestation["applied"]["stream_receive_window"] == json!(v.transport.stream_receive_window.to_string())
        && attestation["applied"]["receive_window"] == json!(v.transport.receive_window.to_string())
        && attestation["applied"]["enable_segmentation_offload"] == json!(v.transport.segmentation_offload.to_string());
    let mut attestation = attestation;
    attestation["applied_equals_requested"] = json!(transport_ok);
    sidecar.row(attestation)?;
    sidecar.flush()?;
    ensure!(transport_ok, "applied transport settings differ from the profile");

    // 3. Tracks and announcement. From the session spawn on, every exit goes
    //    through the task joins below (S2, S7).
    let mut readers = BTreeMap::new();
    let mut tracks = BTreeMap::new();
    for kind in TRACKS {
        let (writer, reader) = Track::new(namespace.clone(), kind.name()).produce();
        readers.insert(kind.name(), (kind, reader));
        tracks.insert(kind, writer.subgroups()?);
    }
    let mut telemetry=v.live.as_ref().map(|_|rpath::telemetry(&handle,&debug));
    let mut handle=Some(handle);
    let origin=if let Some(live)=v.live.clone(){
        let origin=Origin::new(common.t0_us,&common.run_id,expected_sha256,publisher.trace_session(),live)?;
        subscriber.audit_subgroups(origin.clone())?;
        subscriber.check_incoming_objects(Arc::new(|_|true))?;
        Some(origin)
    }else{handle.take();None};
    let announcement = publisher.publish_namespace_open(namespace)?;
    let mut tasks = Tasks::new();
    tasks.spawn_network(session);
    let drain_us = v.caps.drain_us;
    let announced: Result<()> = async {
        tokio::select! {
            result = announcement.ok() => result.context("announce refused")?,
            _ = until(common.t0_us) => bail!("announcement missed release"),
            ended = tasks.network.join_next_with_id() => {
                if let Some(joined) = ended {
                    let row = tasks.classify(joined, failures);
                    sidecar.row(row)?;
                }
                bail!("session ended during announce")
            }
        }
        let announced = now_us();
        sidecar.row(json!({"rec":"s2a_announce_ok", "t_us":announced,"session":publisher.trace_session(),"request":announcement.info.request_id}))?;
        sidecar.flush()?;
        ensure!(announced < common.t0_us, "announcement missed release");
        Ok(())
    }.await;
    if let Err(error) = announced {
        failures.record(now_us(), "setup", format!("{error:#}"));
        // Join first, whatever the evidence writes do (T5).
        let finished = tasks.finish(drain_us, failures, sidecar).await;
        let flushed = failures.flush_into(sidecar);
        finished?;
        flushed?;
        return Err(error);
    }

    let wake = Arc::new(Notify::new());
    let claims = ticket::Claims::default();
    let script = &v.script;
    if let Some(receiver)=origin.clone(){
        let dir=common.run_dir.clone();
        let mut stop=tasks.serve_stop.subscribe();
        let name=String::from("feedback");
        tasks.spawn_in(false,name.clone(),async move{
            tokio::select!{
                biased;
                result=receiver.subscribe(subscriber,dir)=>TaskEnd{name,end_us:now_us(),how:Ended::Own{
                    normal:false,result:format!("{result:?}")}},
                _=stop.wait_for(|s|*s)=>TaskEnd{name,end_us:now_us(),how:Ended::Stopped},
            }
        });
    }
    let mut owner = owner::Owner {
        broker:origin.clone().map(|s|Broker::new(s,v.crate_profile.initial.p0)),
        journal, content: content.clone(), claims: claims.clone(), wake: wake.clone(),
        writers: BTreeMap::new(), settled: BTreeMap::new(), tracks, routes: BTreeSet::new(),
        sidecar,
        caps: v.caps, rates: script.rates.iter().filter(|r|r.at_us<=v.horizon_us).map(|r| (r.at_us, r.rates)).collect::<VecDeque<_>>(),
        reports: script.reports.iter().filter(|r|r.at_us<=v.horizon_us).map(|r| (r.at_us, r.snapshot.clone())).collect(),
        horizon_us: v.horizon_us, early_stop_us: None, shutdown_sent: false, cancels: BTreeSet::new(),
        queue: BTreeMap::new(), buffered: Vec::new(), last_batch_us: None, high_queue: 0,
        high_writers: 0, high_unsettled_bytes: 0, history_bytes: 0, anomalies: 0, batches: 0, poll: 0, watermarks: Vec::new(),
        faults: Vec::new(), orphans: Vec::new(), t0_us: common.t0_us, carry: None,
        outstanding_persisted: false,
    };
    let driven = drive(common, drain_us, &mut owner, &announcement, &mut readers, claims, &mut tasks, failures,
        &mut telemetry,handle.as_ref()).await;
    if let (Some(stats),Some(h))=(&mut telemetry,&handle){
        stats["decision_end"]=rpath::counters(h);
        if driven.is_ok() && !failures.any() {
            until(common.t0_us+rpath::RECEIPT+200_000).await;
        }
        stats["receipt_end"]=rpath::counters(h);
    }
    let finished = finish_owner(&mut owner, &mut tasks, drain_us, failures, driven.is_err()).await;
    let owner::Owner { journal, batches, high_queue, high_writers, high_unsettled_bytes, history_bytes,
        anomalies, settled, sidecar, .. } = owner;
    // Every task is joined under deadlines before success can be written,
    // whatever the evidence writes do (T5).

    if let (Some(receiver),Some(mut stats),Some(h))=(origin,telemetry,handle){
        stats["stop"]=rpath::counters(&h);
        let (ok,mut evidence)=receiver.finish();
        evidence["stats"]=stats;
        sidecar.row(evidence)?;
        if !ok {failures.record(now_us(),"feedback","missing reports or receive fault".into());}
    }
    let flushed = failures.flush_into(sidecar);
    finished?;
    flushed?;
    let drained = driven?;

    // 4. The crate must close cleanly; only then is the journal complete.
    let completed = journal.complete(None).map_err(anyhow::Error::msg).context("journal drain")?;
    sidecar.enter_reserve();
    sidecar.set_journal_bytes(completed.log.len() as u64);
    sidecar.admit(0).context("audit storage including the journal summary")?;
    create_new(&files.decisions, &completed.log)?;
    let replayed = mv_chooser::audit::replay(&completed.log).map_err(anyhow::Error::msg)
        .context("in-process replay of the decision log")?;
    ensure!(replayed == completed.summary, "replay summary differs");
    drop((announcement, publisher, endpoint));
    Ok(json!({"decisions":completed.summary.decisions, "opportunities":completed.summary.census.opportunities,
        "admitted":completed.summary.admitted, "retired":completed.summary.retired,
        "outstanding":completed.summary.outstanding, "balance":completed.summary.balance,
        "log_sha256":sha256(&completed.log), "replay_exact":true, "batches":batches,
        "high_queue":high_queue, "high_unsettled_writers":high_writers,
        "high_unsettled_writer_bytes":high_unsettled_bytes,
        "track_history_bytes_peak":history_bytes,
        "track_history_note":"no eviction in this stage: the peak equals the exposed application bytes",
        "settled_records":settled.len(), "anomalies":anomalies, "drain":drained}))
}

// No snapshot is final while a writer can still report. Join both sets even
// on a write error. Their channels retain callbacks until this last detach.
async fn finish_owner(owner: &mut owner::Owner<'_>, tasks: &mut Tasks, bound: u64,
                      failures: &mut Failures, failed: bool) -> Result<()> {
    owner.sidecar.enter_reserve();
    if failed {
        if let Err(e) = owner.stop_all_for_cleanup() {
            failures.record(now_us(), "audit", format!("cleanup stop evidence: {e:#}"));
        }
    }
    let finished = tasks.finish(bound, failures, owner.sidecar).await;
    owner.collect();
    let late = !owner.buffered.is_empty();
    owner.absorb(None);
    if late && !failed {
        failures.record(now_us(), "terminal", "callback after journal close".into());
    }
    for f in std::mem::take(&mut owner.faults) {
        failures.record(f.t_us, f.kind, f.what);
    }
    if failed || late || !owner.closed() {
        if let Err(e) = owner.persist_outstanding(now_us(), "final collection after task drain") {
            failures.record(now_us(), "audit", format!("outstanding keys not persisted: {e:#}"));
        }
    }
    failures.flush_into(owner.sidecar)?;
    finished
}

// The deterministic feedback probe exercises the same biased selection
// with synthetic readiness for the timer and writer.
macro_rules! select_wake {
    ($wake:ident, $feedback:ident, $timer:expr, $($other:tt)*) => {
        tokio::select! {
            biased;
            _ = $wake.notified() => Woke::Writer,
            _ = async { $feedback.as_ref().unwrap().notify.notified().await },
                if $feedback.is_some() => Woke::Feedback,
            $($other)*
            _ = $timer => Woke::Timer,
        }
    };
}

#[cfg(test)]
pub(super) async fn probe_wake(source: Arc<Origin>, writer: bool) -> &'static str {
    let feedback = Some(source);
    let wake = Notify::new();
    if writer { wake.notify_one(); }
    match select_wake!(wake, feedback, std::future::ready(()),) {
        Woke::Writer => "writer",
        Woke::Feedback => "feedback",
        Woke::Timer => "timer",
        _ => unreachable!(),
    }
}

enum Woke {
    Feedback,
    Writer,
    Timer,
    Route((Kind, u64)),
    Subscribed(Result<Option<moq_transport::session::Subscribed>, ServeError>),
    Served(Joined),
    Session(Joined),
}

#[derive(PartialEq, Eq, Clone, Copy, Debug)]
enum Phase {
    Running,
    Confirming,
    Teardown,
}

#[allow(clippy::too_many_arguments)]
async fn drive(
    common: &Common, drain_us: u64, owner: &mut owner::Owner<'_>,
    announcement: &moq_transport::session::PublishNamespace,
    readers: &mut BTreeMap<&'static str, (Kind, moq_transport::serve::TrackReader)>,
    claims: ticket::Claims, tasks: &mut Tasks, failures: &mut Failures,
    stats:&mut Option<Value>,handle:Option<&quic::telemetry::Telemetry>,
) -> Result<Value> {
    let t0 = common.t0_us;
    let feedback=owner.broker.as_ref().map(|b|b.source.clone());
    let (route_tx, mut route_rx) = mpsc::unbounded_channel::<(Kind, u64)>();
    let mut shutdown_us: Option<u64> = None;
    let mut phase = Phase::Running;
    let mut teardown_deadline: Option<u64> = None;
    let mut routes_checked = false;
    let mut wake_errors = 0u32;
    let mut hard = false;
    let mut namespace_open = true;
    let rel = |abs: u64| abs.saturating_sub(t0);
    let failed_closed = loop {
        failures.flush_into(owner.sidecar)?;
        if owner.closed() {
            break false;
        }
        // A fault requests the early stop; the configured horizon stays (S2).
        if failures.any() && owner.early_stop_us.is_none() && !owner.shutdown_sent {
            let at = rel(now_us());
            owner.early_stop_us = Some(at);
            owner.sidecar.row(json!({"rec":"s2a_early_stop", "at_rel_us":at, "horizon_us":owner.horizon_us,
                "first_failure":failures.first.as_ref().map(|f| &f.2)}))?;
        }
        let now_rel = rel(now_us());
        // One bounded cleanup for every exit (S7): wait for confirmations,
        // then stop every writer locally and wait again, then fail closed.
        let to_teardown = match (phase, shutdown_us) {
            (Phase::Confirming, Some(sent)) => hard || now_rel >= sent + drain_us,
            (Phase::Running, _) | (Phase::Confirming, _) => hard,
            _ => false,
        };
        if to_teardown {
            phase = Phase::Teardown;
            // Stop flags and stop times first, then revoke what is unclaimed.
            let stopped = match owner.stop_all_for_cleanup() {
                Ok(n) => Some(n),
                Err(error) => {
                    failures.record(now_us(), "audit", format!("cleanup stop rows not written: {error:#}"));
                    None
                }
            };
            let revoked = claims.revoke_all(ticket::Revoke::Teardown);
            tasks.stop_servers();
            owner.sidecar.row(json!({"rec":"s2a_teardown", "t_us":now_us(), "revoked":revoked.len(),
                "stopped":stopped, "outstanding":owner.journal.state().outstanding(), "hard":hard,
                "serve_stop_us":tasks.serve_stop_us}))?;
            owner.sidecar.flush()?;
            teardown_deadline = Some(now_rel + drain_us);
        } else if phase == Phase::Teardown && teardown_deadline.is_some_and(|d| now_rel >= d) {
            break true;
        }
        let armed = owner.next_target();
        let bound = match (phase, shutdown_us, teardown_deadline) {
            (Phase::Confirming, Some(sent), _) => Some(sent + drain_us),
            (Phase::Teardown, _, Some(d)) => Some(d),
            _ => None,
        };
        let requested = [armed, bound].into_iter().flatten().min();
        let timer = async {
            match requested {
                Some(r) => until(t0 + r).await,
                None => std::future::pending().await,
            }
        };
        let wake = owner.wake.clone();
        let woke = select_wake!(wake, feedback, timer,
            Some(route) = route_rx.recv() => Woke::Route(route),
            request = announcement.subscribed(), if phase == Phase::Running && namespace_open => Woke::Subscribed(request),
            Some(joined) = tasks.servers.join_next_with_id(), if !tasks.servers.is_empty() => Woke::Served(joined),
            Some(joined) = tasks.network.join_next_with_id(), if !tasks.network.is_empty() => Woke::Session(joined),
        );
        let trigger = match woke {
            Woke::Writer => "writer",
            Woke::Feedback=>"feedback",
            Woke::Timer => "timer",
            Woke::Route((kind, at)) => {
                owner.routes.insert(kind);
                owner.sidecar.row(json!({"rec":"s2a_route", "track":kind, "t_us":at}))?;
                owner.sidecar.flush()?;
                continue;
            }
            Woke::Subscribed(request) => {
                match request {
                    Ok(Some(sub)) => {
                        let name = sub.info.track_name.to_string_lossy().into_owned();
                        if let Some((kind, reader)) = readers.remove(name.as_str()) {
                            let policy = Arc::new(ticket::Policy { claims: claims.clone() });
                            owner.sidecar.row(json!({"rec":"s2a_subscribed", "track":kind, "t_us":now_us(),"session":sub.trace_session(),"request":sub.id,"alias":sub.id}))?;
                            tasks.spawn_serve(kind, sub, reader, policy, route_tx.clone());
                        } else {
                            let at = now_us();
                            owner.sidecar.row(json!({"rec":"s2a_refused", "track":name, "t_us":at}))?;
                            failures.record(at, "route", format!("unexpected SUBSCRIBE for track {name:?} (unknown or second)"));
                            let _ = sub.close(ServeError::NotFound);
                        }
                    }
                    ended => {
                        namespace_open = false;
                        failures.record(now_us(), "route", format!("namespace ended: {:?}", ended.err()));
                    }
                }
                continue;
            }
            Woke::Served(joined) => {
                let row = tasks.classify(joined, failures);
                if let Some(kind) = TRACKS.into_iter().find(|k| row["task"] == json!(format!("serve {}", k.name()))) {
                    owner.routes.remove(&kind);
                    let revoked = claims.revoke_track(kind, ticket::Revoke::NoRoute);
                    owner.sidecar.row(json!({"rec":"s2a_route_lost", "track":kind, "revoked":revoked.len()}))?;
                }
                owner.sidecar.row(row)?;
                "serve_end"
            }
            Woke::Session(joined) => {
                let row = tasks.classify(joined, failures);
                owner.sidecar.row(row)?;
                "session_end"
            }
        };
        #[cfg(test)]
        tests::owner_pause_hook(&common.run_id, trigger, rel(now_us()));
        // S3: every planned track must have a route by t0.
        if !routes_checked && now_us() >= t0 {
            routes_checked = true;
            if let (Some(s),Some(h))=(stats.as_mut(),handle){s["t0"]=rpath::counters(h);}
            if feedback.as_ref().is_some_and(|o|!o.ready()){
                failures.record(t0,"feedback","feedback route missing at t0".into());
            }
            for kind in TRACKS {
                if !owner.routes.contains(&kind) {
                    failures.record(t0, "route", format!("NoRoute: planned track {} has no route at t0", kind.name()));
                }
            }
            if failures.any() && owner.early_stop_us.is_none() {
                owner.early_stop_us = Some(0);
                owner.sidecar.row(json!({"rec":"s2a_early_stop", "at_rel_us":0, "horizon_us":owner.horizon_us,
                    "first_failure":failures.first.as_ref().map(|f| &f.2), "cause":"route check at t0"}))?;
            }
        }
        let requested_for_row = (trigger == "timer").then_some(requested).flatten();
        match owner.wake_now(trigger, armed, requested_for_row) {
            Ok(Some(applied)) => {
                if shutdown_us.is_none() && owner.shutdown_sent {
                    let at = now_us();
                    shutdown_us = Some(rel(at));
                    if phase == Phase::Running {
                        phase = Phase::Confirming;
                    }
                    owner.sidecar.row(json!({"rec":"s2a_shutdown", "batch":applied.batch, "t_us":at,
                        "reason":if owner.early_stop_us.is_some_and(|s| s < owner.horizon_us) {"early_stop"} else {"horizon"}}))?;
                }
            }
            Ok(None) => {}
            Err(error) => {
                wake_errors += 1;
                failures.record(now_us(), "owner", format!("{error:#}"));
                if wake_errors >= 2 || owner.shutdown_sent {
                    hard = true;
                }
            }
        }
        for f in std::mem::take(&mut owner.faults) {
            failures.record(f.t_us, f.kind, f.what);
        }
    };
    let closed_us = now_us();
    if shutdown_us.is_some_and(|sent| rel(closed_us) > sent.saturating_add(drain_us)) {
        failures.record(closed_us, "drain", "confirmation deadline exceeded".to_owned());
    }
    if failed_closed {
        failures.record(closed_us, "drain", format!("drain failed closed: {} permits outstanding after teardown",
            owner.journal.state().outstanding()));
        failures.flush_into(owner.sidecar)?;

        bail!("drain failed closed: {} permits outstanding after teardown", owner.journal.state().outstanding());
    }
    // Late callbacks after close are recorded as anomalies.
    owner.wake_now("after_close", None, None)?;
    Ok(json!({"closed_us":closed_us, "phase":format!("{phase:?}"), "shutdown_rel_us":shutdown_us,
        "early_stop_rel_us":owner.early_stop_us, "horizon_us":owner.horizon_us}))
}

#[test]
fn applied_fields_do_not_confuse_nested_names() {
    let debug = "TransportConfig { max_concurrent_bidi_streams: 7, stream_receive_window: 11, receive_window: 22, send_window: 33, enable_segmentation_offload: false, .. }";
    let v = applied_fields(debug);
    assert_eq!(v["stream_receive_window"], "11");
    assert_eq!(v["receive_window"], "22");
    assert_eq!(v["send_window"], "33");
    assert_eq!(v["enable_segmentation_offload"], "false");
    assert_eq!(v["max_concurrent_uni_streams"], serde_json::Value::Null);
}
