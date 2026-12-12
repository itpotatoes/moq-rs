//! Deterministic JSONL. Typed inputs drive reconstruction. No logged winner
//! or balance is an input to replay.
use crate::*;
use serde::{Deserialize,Serialize};

pub const LABEL: &str = "EMULATION ONLY";
pub const BANNER: &str = "EMULATION ONLY mode=verification service=synthetic_timer network_result=false score_eligible=false";
pub const SCHEMA: &str = "mv-audit-2";

#[derive(Debug,Clone,PartialEq,Eq,Serialize,Deserialize)]
pub struct Header {
    pub context: Context, pub driver: Arm, pub profile: Profile, pub plan: Plan,
    pub script: Option<sim::Script>,
}
#[derive(Debug,Clone,PartialEq,Eq,Serialize,Deserialize)]
pub struct Input {
    pub now_us: u64, pub trigger: String, pub events: Vec<Event>,
}

#[derive(Serialize)]
struct Binding {
    schema: &'static str, rules: &'static str, inequality: &'static str,
    mode: &'static str, service: &'static str, network_result: bool, score_eligible: bool,
    label: &'static str, context: Context, driver: Arm, plan_sha256: String,
    profile_sha256: String, config_id: String, p0_source: String, fast_source: String,
}
#[derive(Serialize)]
struct Line<'a,T> {
    #[serde(flatten)]
    binding: &'a Binding,
    row: u64,
    kind: &'a str, payload: &'a T,
}
#[derive(Serialize)]
struct BatchRow<'a> { input: &'a Input, transition: &'a Batch }
#[derive(Serialize)]
struct Role {
    arm: Arm, role: &'static str, chosen: Option<u32>, bytes: Option<u32>,
    permit: Option<PermitId>, reason: Reason, permitted: &'static str,
}
#[derive(Serialize)]
struct DecisionRow<'a> {
    state_id: (u64,u32), trigger: &'a str, arms: Vec<Role>,
    denied_reads: Vec<&'a Action>, step: &'a Step,
}

#[derive(Debug,Clone,PartialEq,Eq,Serialize,Deserialize)]
pub struct Summary {
    pub replay_sha256: String, pub rows_before_summary: u64,
    pub decisions: u64, pub admitted: [u64;3], pub max_wait_us: [u64;3],
    pub max_outstanding: usize, pub retired: usize, pub outstanding: usize,
    pub balance: Pools, pub census: Census, pub timer: Option<sim::Totals>,
    pub diagnostics: coverage::Diagnostics,
}
pub struct Completed { pub log: Vec<u8>, pub summary: Summary }

pub struct Journal {
    state: State, binding: Binding, record: Vec<u8>, rows: u64,
    census: Census, decisions: u64, admitted: [u64;3], max_wait: [u64;3], high: usize,
    monitor: coverage::Monitor,
}
impl Journal {
    pub fn new(h: &Header) -> Result<Self> {
        let state = State::new(h.context.clone(),h.profile.clone(),&h.plan,h.driver)?;
        let (service,label) = if h.script.is_some() {("synthetic_timer",LABEL)}
                              else {("ordered_events","EVENT REPLAY ONLY")};
        let binding = Binding { schema:SCHEMA, rules:RULES,
            inequality:INEQUALITY, mode:"verification", service, label,
            network_result:false, score_eligible:false, context:h.context.clone(),driver:h.driver,
            plan_sha256:sha256(&json_bytes(&h.plan)?), profile_sha256:sha256(&json_bytes(&h.profile)?),
            config_id:sha256(&json_bytes(h)?), p0_source:h.profile.p0_source.clone(),
            fast_source:h.profile.fast_source.clone() };
        let mut j = Self { state,binding,record:vec![],rows:0,census:Census::new(h.driver),
            decisions:0,admitted:[0;3],max_wait:[0;3],high:0,monitor:coverage::Monitor::new(&h.plan) };
        j.line("header",h)?;
        Ok(j)
    }
    pub(crate) fn line<T: Serialize>(&mut self, kind: &str, payload: &T) -> Result<()> {
        let line = Line {binding:&self.binding,row:self.rows,kind,payload};
        serde_json::to_writer(&mut self.record,&line).map_err(|e|e.to_string())?;
        self.record.push(b'\n');
        self.rows += 1;
        Ok(())
    }
    pub fn state(&self) -> &State { &self.state }
    /// Bytes buffered so far (for an external storage cap).
    pub fn record_len(&self) -> usize { self.record.len() }

    /// Returns only actual commitments for the owning connection to expose.
    pub fn batch(&mut self, input: &Input) -> Result<(Batch,Vec<Admission>)> {
        let b = apply_batch(&mut self.state,input.now_us,&input.events)?;
        self.monitor.transition(&b);
        self.line("batch",&BatchRow {input,transition:&b})?;
        let mut admissions = vec![];
        // A capability check is evaluated once per batch, at its first probe:
        // record its denials on that row only.
        let mut first = true;
        while self.state.active() {
            let row = step(&mut self.state)?;
            let d = &row.decision;
            self.census.observe(d)?;
            self.monitor.decision(d);
            self.decisions += 1;
            self.high = self.high.max(row.outstanding);
            if let Some(a) = d.recommended {
                let j = a.class as usize;
                self.admitted[j] += 1;
                self.max_wait[j] = self.max_wait[j].max(a.release_wait_us);
                admissions.push(a);
            }
            let arms = ARMS.iter().map(|&arm| {
                let driver = arm==d.driver;
                let mut role = Role {arm,role:if driver {"driver"} else {"shadow"},
                    chosen:d.recommended.map(|a|a.token.id),bytes:d.recommended.map(|a|a.bytes),
                    permit:d.recommended.filter(|_|driver).map(|a|a.token),
                    reason:d.reason,permitted:"mandatory/empty bypass"};
                if let Some(e) = d.evaluations.get(arm as usize) {
                    role.chosen = e.choice.chosen;
                    role.bytes = e.candidates.iter().find(|c|Some(c.part.id)==role.chosen).map(|c|c.part.w);
                    role.permitted = match (e.rule.gate,e.rule.count_source) {
                        (_,CountSource::None) => "released,fit,p0,fast",
                        (_,CountSource::Opening) => "released,fit,p0,N(opening,cutoffs)",
                        (Gate::N,_) => "released,fit,p0,N(live,cutoffs)",
                        (Gate::S,_) => "released,fit,p0,fast,N(live,cutoffs)",
                    };
                    role.reason = if role.chosen.is_some() {Reason::Ranked}
                        else if d.opportunity {Reason::Masked} else {Reason::NoCredit};
                }
                role
            }).collect();
            self.line("decision",&DecisionRow { state_id:(d.batch,d.ordinal),trigger:&input.trigger,
                arms,denied_reads:b.actions.iter().filter(|a|first && matches!(a,Action::DeniedRead(..))).collect(),
                step:&row })?;
            first = false;
        }
        Ok((b,admissions))
    }

    pub fn complete(mut self, timer: Option<sim::Totals>) -> Result<Completed> {
        self.state.drain()?;
        let summary = Summary {replay_sha256:sha256(&self.record),rows_before_summary:self.rows,
            decisions:self.decisions,admitted:self.admitted,max_wait_us:self.max_wait,
            max_outstanding:self.high,retired:self.state.retired(),outstanding:self.state.outstanding(),
            balance:self.state.balances(),census:self.census.clone(),timer,
            diagnostics:self.monitor.finish(self.state.balances())};
        self.line("summary",&summary)?;

        Ok(Completed {log:self.record,summary})
    }
}

#[derive(Deserialize)]
struct Initial { schema: String, payload: Header }
#[derive(Deserialize)]
struct Kind { kind: String }
#[derive(Deserialize)]
struct RecordedInput { payload: BatchInput }
#[derive(Deserialize)]
struct BatchInput { input: Input }

fn decode<T: serde::de::DeserializeOwned>(bytes: &[u8]) -> Result<T> {
    serde_json::from_slice(bytes).map_err(|e|e.to_string())
}

/// Scripted logs reproduce the service schedule as well. External publishers
/// supply only batch input rows. Require canonical bytes, order and final drain.
pub fn replay(bytes: &[u8]) -> Result<Summary> {
    let mut lines = bytes.split(|&b|b==b'\n');
    let initial = decode::<Initial>(lines.next().ok_or("missing header")?)?;
    require(initial.schema==SCHEMA, "audit schema differs from this replayer")?;
    let h = initial.payload;
    let rebuilt = if let Some(script) = h.script {
        sim::run(&h.plan,&script)?
    } else {
        let mut j = Journal::new(&h)?;
        for line in lines.filter(|l|!l.is_empty()) {
            if decode::<Kind>(line)?.kind=="batch" {
                j.batch(&decode::<RecordedInput>(line)?.payload.input)?;
            }
        }
        j.complete(None)?
    };
    if bytes!=rebuilt.log {
        let pos = bytes.iter().zip(&rebuilt.log).take_while(|(a,b)|a==b).count();
        let line = 1+bytes[..pos].iter().filter(|&&b|b==b'\n').count();
        return Err(format!("replay mismatch at line {line}, byte {pos}"))
    }
    Ok(rebuilt.summary)
}
