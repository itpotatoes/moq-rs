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
        for row in std::mem::take(&mut self.pending) {
            self.written += 1;
            sidecar.row(row)?;
        }
        Ok(())
    }
}

pub async fn publish_s2a(common: Common, profile: PathBuf, expected_sha256: String) -> Result<()> {
    ensure!(common.run_dir.is_dir(), "missing run directory");
    let files = Files::new(&common.run_dir);
    let mut sidecar = sidecar::Sidecar::new(&common.run_id, &files.events, &files.inputs)?;
    sidecar.row(json!({"rec":"s2a_start", "t_us":now_us(), "t0_us":common.t0_us, "profile":profile,
        "expected_profile_sha256":expected_sha256, "mode":"verification", "network_result":false,
        "score_eligible":false}))?;
    sidecar.flush()?;
    let mut failures = Failures::new();
    let result = run(&common, &profile, &expected_sha256, &files, &mut sidecar, &mut failures).await;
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
        "audit_bytes":sidecar.total()}))?;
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

/// The network/session task and the serve tasks, each with a local stop
/// signal whose issue time is recorded before it is sent (S2).
struct Tasks {
    servers: JoinSet<TaskEnd>,
    network: JoinSet<TaskEnd>,
    serve_stop: watch::Sender<bool>,
    serve_stop_us: Option<u64>,
    net_stop: watch::Sender<bool>,
    net_stop_us: Option<u64>,
    names: BTreeMap<tokio::task::Id, String>,
}

impl Tasks {
    fn new() -> Self {
        Self { servers: JoinSet::new(), network: JoinSet::new(), serve_stop: watch::channel(false).0,
            serve_stop_us: None, net_stop: watch::channel(false).0, net_stop_us: None, names: BTreeMap::new() }
    }

    fn spawn_network(&mut self, session: Session) {
        let mut stop = self.net_stop.subscribe();
        let handle = self.network.spawn(async move {
            tokio::select! {
                biased;
                result = session.run() => TaskEnd { name: "session".into(), end_us: now_us(),
                    how: Ended::Own { normal: result.is_ok(), result: format!("{result:?}") } },
                _ = stop.wait_for(|s| *s) => TaskEnd { name: "session".into(), end_us: now_us(), how: Ended::Stopped },
            }
        });
        self.names.insert(handle.id(), "session".into());
    }

    fn spawn_serve(&mut self, kind: Kind, sub: moq_transport::session::Subscribed,
                   reader: moq_transport::serve::TrackReader, policy: Arc<ticket::Policy>,
                   route_tx: mpsc::UnboundedSender<(Kind, u64)>) {
        let mut stop = self.serve_stop.subscribe();
        let name = format!("serve {}", kind.name());
        let task_name = name.clone();
        let handle = self.servers.spawn(async move {
            let run = async {
                let mut sub = sub;
                sub.accept(&reader).await?;
                let _ = route_tx.send((kind, now_us()));
                sub.serve_accepted_live(reader, Some(policy)).await
            };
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
        self.names.insert(handle.id(), name);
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

    /// The one classifier for every join (S2): a task end is excused only as
    /// a confirmed response to a prior local stop; anything else is a fault
    /// stamped with the task's own end.
    fn classify(&self, joined: Result<TaskEnd, tokio::task::JoinError>, failures: &mut Failures) -> Value {
        let joined_us = now_us();
        match joined {
            Ok(end) => {
                let stop_us = if end.name == "session" { self.net_stop_us } else { self.serve_stop_us };
                let after_stop = stop_us.is_some_and(|s| end.end_us >= s);
                let (how, result, excused) = match &end.how {
                    Ended::Stopped => ("stopped", None, after_stop),
                    Ended::Own { normal, result } => ("own", Some(result.clone()), after_stop && *normal),
                };
                if !excused {
                    let why = match (&end.how, stop_us) {
                        (_, None) => "without a prior local stop".to_owned(),
                        (_, Some(s)) if end.end_us < s => format!("before the local stop at {s}"),
                        _ => "abnormally after the local stop".to_owned(),
                    };
                    failures.record(end.end_us, "task", format!("{} ended at {} {why}: {}", end.name, end.end_us,
                        result.as_deref().unwrap_or("stopped")));
                }
                json!({"rec":"s2a_task_end", "task":end.name, "end_us":end.end_us, "stop_us":stop_us,
                    "how":how, "result":result, "class":if excused {"excused"} else {"fault"}, "joined_us":joined_us})
            }
            Err(join) => {
                let name = self.names.get(&join.id()).cloned().unwrap_or_else(|| "unknown task".into());
                failures.record(joined_us, "task", format!("{name} did not end by itself: {join}"));
                json!({"rec":"s2a_task_end", "task":name, "end_us":null, "how":format!("{join}"),
                    "class":"fault", "joined_us":joined_us})
            }
        }
    }

    /// Stop and join one set under a deadline; abort and record what is left.
    async fn finish_set(&mut self, network: bool, bound_us: u64, failures: &mut Failures,
                        sidecar: &mut sidecar::Sidecar) -> Result<()> {
        if network { self.stop_network() } else { self.stop_servers() }
        let deadline = now_us() + bound_us;
        loop {
            let set = if network { &mut self.network } else { &mut self.servers };
            if set.is_empty() {
                return Ok(());
            }
            let joined = tokio::select! {
                biased;
                joined = set.join_next() => joined,
                _ = until(deadline) => None,
            };
            match joined {
                Some(joined) => {
                    let row = self.classify(joined, failures);
                    sidecar.row(row)?;
                }
                None => {
                    let set = if network { &mut self.network } else { &mut self.servers };
                    failures.record(now_us(), "task", format!("{} task(s) did not end within {bound_us} µs of the local stop",
                        set.len()));
                    set.abort_all();
                    let mut rest = Vec::new();
                    while let Some(joined) = set.join_next().await {
                        rest.push(joined);
                    }
                    for joined in rest {
                        let row = self.classify(joined, failures);
                        sidecar.row(row)?;
                    }
                    return Ok(());
                }
            }
        }
    }

    /// Every task is stopped and joined under a deadline before success
    /// can be written: serve tasks first, then the session.
    async fn finish(&mut self, bound_us: u64, failures: &mut Failures, sidecar: &mut sidecar::Sidecar) -> Result<()> {
        self.finish_set(false, bound_us, failures, sidecar).await?;
        self.finish_set(true, bound_us, failures, sidecar).await
    }
}

async fn run(common: &Common, profile_path: &Path, expected_sha256: &str, files: &Files,
             sidecar: &mut sidecar::Sidecar, failures: &mut Failures) -> Result<Value> {
    // 1. Bind every immutable input once, before anything else (S5): the raw
    //    profile against the launcher's digest, then validation and the cap
    //    preflight. A refusal here happens before any connection.
    let bound = profile::bind(profile_path, expected_sha256, &common.run_id, 1)?;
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
        "lanes":v.lanes, "caps":v.caps, "horizon_us":v.horizon_us, "pools":v.crate_profile.pools,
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
        let (session, publisher, _) = Session::connect_with_config(session, None, transport, config).await?;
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
        drop(handle);
        Ok::<_, anyhow::Error>((endpoint, session, publisher, attestation))
    };
    let (endpoint, session, mut publisher, attestation) = tokio::select! {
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
    let announcement = publisher.publish_namespace_open(namespace)?;
    let mut tasks = Tasks::new();
    tasks.spawn_network(session);
    let drain_us = v.caps.drain_us;
    let announced: Result<()> = async {
        tokio::select! {
            result = announcement.ok() => result.context("announce refused")?,
            _ = until(common.t0_us) => bail!("announcement missed release"),
            ended = tasks.network.join_next() => {
                if let Some(joined) = ended {
                    let row = tasks.classify(joined, failures);
                    sidecar.row(row)?;
                }
                bail!("session ended during announce")
            }
        }
        let announced = now_us();
        sidecar.row(json!({"rec":"s2a_announce_ok", "t_us":announced}))?;
        sidecar.flush()?;
        ensure!(announced < common.t0_us, "announcement missed release");
        Ok(())
    }.await;
    if let Err(error) = announced {
        failures.record(now_us(), "setup", format!("{error:#}"));
        failures.flush_into(sidecar)?;
        tasks.finish(drain_us, failures, sidecar).await?;
        return Err(error);
    }

    let wake = Arc::new(Notify::new());
    let claims = ticket::Claims::default();
    let script = &v.script;
    let mut owner = owner::Owner {
        journal, content: content.clone(), claims: claims.clone(), wake: wake.clone(),
        writers: BTreeMap::new(), settled: BTreeMap::new(), tracks, routes: BTreeSet::new(),
        sidecar,
        caps: v.caps, rates: script.rates.iter().map(|r| (r.at_us, r.rates)).collect::<VecDeque<_>>(),
        reports: script.reports.iter().map(|r| (r.at_us, r.snapshot.clone())).collect(),
        horizon_us: v.horizon_us, early_stop_us: None, shutdown_sent: false, cancels: BTreeSet::new(),
        queue: BTreeMap::new(), buffered: Vec::new(), last_batch_us: None, high_queue: 0,
        high_writers: 0, high_unsettled_bytes: 0, history_bytes: 0, anomalies: 0, batches: 0,
        faults: Vec::new(), orphans: Vec::new(), t0_us: common.t0_us,
    };
    let driven = drive(common, drain_us, &mut owner, &announcement, &mut readers, claims, &mut tasks, failures).await;
    let owner::Owner { journal, batches, high_queue, high_writers, high_unsettled_bytes, history_bytes,
        anomalies, settled, sidecar, .. } = owner;
    // Every task is joined under a deadline before success can be written.
    failures.flush_into(sidecar)?;
    tasks.finish(drain_us, failures, sidecar).await?;
    failures.flush_into(sidecar)?;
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

enum Woke {
    Writer,
    Timer,
    Route((Kind, u64)),
    Subscribed(Result<Option<moq_transport::session::Subscribed>, ServeError>),
    Served(Result<TaskEnd, tokio::task::JoinError>),
    Session(Result<TaskEnd, tokio::task::JoinError>),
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
) -> Result<Value> {
    let t0 = common.t0_us;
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
            let stopped = owner.stop_all_for_cleanup();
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
        let woke = tokio::select! {
            biased;
            _ = wake.notified() => Woke::Writer,
            Some(route) = route_rx.recv() => Woke::Route(route),
            request = announcement.subscribed(), if phase == Phase::Running && namespace_open => Woke::Subscribed(request),
            Some(joined) = tasks.servers.join_next(), if !tasks.servers.is_empty() => Woke::Served(joined),
            Some(joined) = tasks.network.join_next(), if !tasks.network.is_empty() => Woke::Session(joined),
            _ = timer => Woke::Timer,
        };
        let trigger = match woke {
            Woke::Writer => "writer",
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
                            owner.sidecar.row(json!({"rec":"s2a_subscribed", "track":kind, "t_us":now_us()}))?;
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
            for kind in TRACKS {
                if !owner.routes.contains(&kind) {
                    failures.record(t0, "route", format!("NoRoute: planned track {} has no route at t0", kind.name()));
                }
            }
            if failures.any() && owner.early_stop_us.is_none() {
                owner.early_stop_us = Some(0);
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
    if failed_closed {
        failures.record(closed_us, "drain", format!("drain failed closed: {} permits outstanding after teardown",
            owner.journal.state().outstanding()));
        failures.flush_into(owner.sidecar)?;
        owner.sidecar.row(json!({"rec":"s2a_outstanding", "t_us":closed_us,
            "crate_outstanding":owner.journal.state().outstanding(), "keys":owner.outstanding_keys()}))?;
        owner.sidecar.flush()?;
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
