//! Single-owner publisher. Only a committed reservation authorizes exposure.
//!
//! # Decision opportunities (critique §14)
//!
//! After every batch the owner compares the *decision state* of the fully
//! installed batch with the decision state at which it last parked. Only a
//! difference starts a probe; intermediate values inside one batch never
//! reach a pick. The decision state is
//!
//! * the queued keys with their ready flags, the three class balances, the
//!   exact rate values p₀ and fast (rationally reduced; provenance and sample
//!   times excluded), the installed report columns (live words and cutoffs;
//!   sequence and times excluded) and whether shutdown was requested, and
//! * while no mandatory key is queued, the outcome of every time-dependent
//!   prediction that any arm reads, for every ready queued optional part
//!   that fits the optional balance.
//!
//! The decision state changes with time alone only at these instants, which
//! are therefore the complete list of wakes (`next_wake`):
//!
//! 1. a scheduled release time `release_us`;
//! 2. a strict purge instant `expiry + 1` of a queued key (optional r+E,
//!    mandatory r + the registered mandatory lifetime);
//! 3. the scalar gate gS of a counted part flipping to fail, at
//!    `D − 25000 − ⌈L(y,p₀)+L(w,fast)⌉ + 1`;
//! 4. a live-lane matched prediction of a counted part flipping to fail, at
//!    `r + 1000·z_k − 25000 − ⌈L(y,p₀)+L(w,rate8_k/8)⌉ + 1` (read by GI, N2, SN
//!    after the first report);
//! 5. an opening-prior lane prediction flipping to fail, the same with
//!    `opening8_k/8` (read by GS after the first report).
//!
//! A counted part is a ready queued optional part that fits while no
//! mandatory key is queued, i.e. exactly the candidates of an opportunity.
//! Predictions only turn from pass to fail as time grows. A lane flip that
//! changes a matched count N without changing any order still changes the
//! decision state and counts. Predictions of parts that do not fit, are not
//! ready, or wait behind mandatory work are not wakes: they cannot change a
//! fitting order until an input changes, and any input change is compared in
//! full. Every other quantity (rates, reports, readiness, credit, permits)
//! changes only with inputs. `Batch.flipped` names the predictions whose
//! outcome differs from the last parked decision state.
use crate::{evaluate, last_passing_us, require, sha256, json_bytes, Arm, Evaluation, Item, Part, Plan, Rate,
            Result, Signals, ARMS, CUTOFF_MS, FORECAST_US, HORIZON_US};
use serde::{Deserialize,Serialize};
use std::collections::{BTreeMap,BTreeSet};

#[derive(Debug,Clone,Copy,PartialEq,Eq,Serialize,Deserialize)]
pub enum Class { Tick, Base, Optional }

impl Part {
    pub fn class(self) -> Class {
        match self.layer { -1 => Class::Tick, 0 => Class::Base, _ => Class::Optional }
    }
}

#[derive(Debug,Clone,Copy,Default,PartialEq,Eq,Serialize,Deserialize)]
pub struct Pool {
    pub bytes: u64,
    pub objects: u32,
    pub streams: u32,
}
pub type Pools = [Pool;3];
impl Pool {
    fn valid(self) -> bool { self.bytes>0 && self.objects>0 && self.streams>0 }
    fn available(self) -> u64 {
        if self.objects==0 || self.streams==0 {0} else {self.bytes}
    }
    fn fits(self, p: Part) -> bool { self.available()>=p.w as u64 }
}

#[derive(Debug,Clone,PartialEq,Eq,Serialize,Deserialize)]
pub struct Context {
    pub run: String, pub attempt: u32, pub process: String, pub hop: String,
    pub connection: String, pub session: String, pub request: String,
    pub generation: u64, pub membership: u64,
}
#[derive(Debug,Clone,Copy,PartialEq,Eq,Serialize,Deserialize)]
pub struct Rates { pub sample_us: u64, pub p0: Rate, pub fast: Rate }

/// Rule definitions compiled into this crate version. A profile must name each
/// one explicitly (`Declared`); `State::new` rejects any other value. They are
/// declared and validated, not variable.
pub const RULES: &str = "CutB-v1/R0-9/UB1.1";
pub const INEQUALITY: &str = "X<=edge,expire>r+life";
pub const OPPORTUNITY: &str = "decision-state+prediction-flip/v1";
pub const SETTLEMENT: &str = "keyed-writer-terminal/v1";
pub const RATE_SAMPLES: &str = "time-ordered,reject-equal-time-conflict/v1";
/// Arms that may drive. N2 and SN are gate-matched controls computed in
/// shadow only (slice §3).
pub const DRIVING_ARMS: [Arm;4] = [Arm::PR,Arm::B2,Arm::GS,Arm::GI];

/// Registration declarations of the compiled rule version. No serde defaults.
#[derive(Debug,Clone,PartialEq,Eq,Serialize,Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Declared {
    pub rules: String, pub inequality: String,
    /// Forecast propagation term of X and the S horizon D−r, in µs.
    pub forecast_us: u64, pub horizon_us: u64,
    /// Inclusive cutoff range in ms.
    pub cutoff_ms: [u8;2],
    pub opportunity: String, pub settlement: String, pub rate_samples: String,
}
impl Declared {
    pub fn check(&self) -> Result<()> {
        require(self.rules==RULES && self.inequality==INEQUALITY && self.forecast_us==FORECAST_US &&
                self.horizon_us==HORIZON_US && self.cutoff_ms==[CUTOFF_MS.0,CUTOFF_MS.1] &&
                self.opportunity==OPPORTUNITY && self.settlement==SETTLEMENT &&
                self.rate_samples==RATE_SAMPLES,
                "declared rule version differs from the compiled rules")
    }
}

/// Every field is a required registration input; serde supplies no default.
#[derive(Debug,Clone,PartialEq,Eq,Serialize,Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Profile {
    /// Tick, base, optional. Control is separately reserved and never spendable by data.
    pub pools: Pools, pub control: Pool,
    /// Optional lifetime E and mandatory (tick/base) lifetime, both from r.
    pub expiry_us: u64, pub mandatory_expiry_us: u64,
    pub opening8: Vec<u32>, pub initial: Rates,
    pub p0_source: String, pub fast_source: String,
    /// Registered driver population: a subset of `DRIVING_ARMS`.
    pub drivers: Vec<Arm>,
    /// SHA-256 of `json_bytes(plan)`: the frozen ledger this owner may use.
    pub plan_sha256: String,
    pub declared: Declared,
}

/// Stage 2a integration boundary: one optional object and stream slot, and a
/// driver from the registered population.
pub fn validate_stage2a(profile: &Profile, driver: Arm) -> Result<()> {
    let o = profile.pools[Class::Optional as usize];
    require(o.objects==1 && o.streams==1, "stage 2a allows exactly one optional permit")?;
    require(profile.drivers.contains(&driver) && DRIVING_ARMS.contains(&driver), "driver not registered")
}
#[derive(Debug,Clone,PartialEq,Eq,Serialize,Deserialize)]
pub struct Lane { pub slot: u8, pub rate8: u32, pub z: u8 }
#[derive(Debug,Clone,PartialEq,Eq,Serialize,Deserialize)]
pub struct Snapshot {
    pub epoch: u64, pub seq: u64, pub sample_us: u64, pub complete_us: u64, pub lanes: Vec<Lane>,
}

#[derive(Debug,Clone,PartialEq,Eq,Serialize,Deserialize)]
pub struct Stamp {
    pub epoch: u64, pub seq: u64, pub sample_us: u64, pub complete_us: u64,
    pub install_us: u64, pub age_us: u64,
}

#[derive(Debug,Clone,Copy,PartialEq,Eq,PartialOrd,Ord,Serialize,Deserialize)]
pub struct PermitId {
    pub generation: u64, pub membership: u64, pub id: u32, pub serial: u64,
}
#[derive(Debug,Clone,Copy,PartialEq,Eq,Serialize,Deserialize)]
pub enum Terminal {
    Success, LocalFailure, Skip, NoRoute, OpenError, Timeout, Reset, TaskDrop, Shutdown,
}
#[derive(Debug,Clone,PartialEq,Eq,Serialize,Deserialize)]
pub enum Field {
    Fast, P0, MatchedCount, RawRates, RawCutoffs, OpeningPriors,
    Identity, Grant, FutureService, ObserverTruth, PeerOutcome,
}

/// Why the owner asked a writer to stop. The request holds the full charge;
/// only the writer's own terminal (`Finish`) settles the permit.
#[derive(Debug,Clone,Copy,PartialEq,Eq,Serialize,Deserialize)]
pub enum Stop { Cancel, Shutdown }

#[derive(Debug,Clone,PartialEq,Eq,Serialize,Deserialize)]
pub enum Event {
    /// Diagnostic capability check at this batch's first probe. No value
    /// or provider is passed into the chooser.
    CheckAccess(Arm,Field),
    /// Withdraw uncommitted (scheduled or queued) work by object ID. A
    /// committed object is rejected: it needs `CancelPermit` with its key.
    Cancel(u32),
    /// Ask the writer of exactly this permit to stop. Nothing is released
    /// until that writer reports a terminal through `Finish`.
    CancelPermit(PermitId),
    Open(PermitId),
    Start(PermitId),
    Prefix(PermitId,u32),
    Finish(PermitId,Terminal),
    Ready(u32),
    Rates(Rates),
    Report(Snapshot),
    Shutdown,
}
impl Event {
    fn phase(&self) -> u8 {
        match self {
            Self::Cancel(_)|Self::CancelPermit(_) => 0,
            Self::Open(_)|Self::Start(_)|Self::Prefix(..)|Self::Finish(..) => 1,
            Self::Ready(_) => 2,
            Self::Rates(_)|Self::Report(_)|Self::CheckAccess(..) => 3,
            Self::Shutdown => 4,
        }
    }
}

#[derive(Debug,Clone,PartialEq,Eq,Serialize,Deserialize)]
pub enum End { Expired, Cancelled, Shutdown, Settled(Terminal) }

#[derive(Debug,Clone,PartialEq,Eq,Serialize,Deserialize)]
pub enum Action {
    DeniedRead(Arm,Field),
    Release(u32), Enqueue(u32), Ready(u32),
    Open(PermitId), Start(PermitId), AcceptedPrefix(PermitId,u32),
    StopRequested(PermitId,Stop),
    Completion(PermitId,Terminal,u32),
    Retire(u32,End), CreditReturn(PermitId,Class,u32),
    RejectReport(u64,String), InstallReport(u64), InstallRates(u64), RejectRates(u64),
}

/// One time-dependent prediction of the broker for one candidate. Lane
/// indices are membership slots.
#[derive(Debug,Clone,Copy,PartialEq,Eq,PartialOrd,Ord,Serialize,Deserialize)]
pub enum Predicate { Scalar, Live(u8), Opening(u8) }
#[derive(Debug,Clone,Copy,PartialEq,Eq,Serialize,Deserialize)]
pub struct Flip { pub id: u32, pub predicate: Predicate, pub passes: bool }

#[derive(Debug,Clone,Default,PartialEq,Eq)]
struct DecisionState {
    closing: bool,
    waiting: Vec<(u32,bool)>,
    balance: Pools,
    rates: [(u32,u32);2],
    report: Option<(Vec<u32>,Vec<u8>)>,
    predictions: BTreeMap<(u32,Predicate),bool>,
}
fn reduced(r: Rate) -> (u32,u32) {
    let (mut a,mut b) = (r.num,r.den);
    while b!=0 { (a,b) = (b,a%b) }
    if r.num==0 {(0,1)} else {(r.num/a,r.den/a)}
}

#[derive(Debug,Clone,PartialEq,Eq,Serialize,Deserialize)]
pub struct Batch {
    pub batch: u64, pub t_us: u64, pub changed: bool, pub flipped: Vec<Flip>,
    pub event_indices: Vec<usize>, pub actions: Vec<Action>,
    pub next_wake: Option<u64>, pub balances: Pools, pub outstanding: usize,
}

#[derive(Debug,Clone,Copy,PartialEq,Eq,Serialize,Deserialize)]
pub struct Admission {
    pub token: PermitId, pub class: Class, pub bytes: u32,
    pub release_wait_us: u64, pub enqueue_wait_us: u64,
}

#[derive(Debug,Clone,Copy,PartialEq,Eq,Serialize,Deserialize)]
pub enum Reason { Mandatory, MandatoryBlocked, Empty, NotReady, NoCredit, Masked, Ranked }

#[derive(Debug,Clone,PartialEq,Eq,Serialize,Deserialize)]
pub struct Decision {
    pub batch: u64, pub ordinal: u32, pub t_us: u64,
    pub driver: Arm, pub reason: Reason, pub mandatory_heads: [Option<Part>;2],
    pub before: Pools, pub rates: Option<Rates>, pub report: Option<Stamp>,
    pub startup: bool, pub evaluations: Vec<Evaluation>, pub opportunity: bool,
    pub recommended: Option<Admission>, pub next_wake: Option<u64>,
}

#[derive(Debug,Clone)]
struct Pending {
    part: Part, opened: bool, started: bool, prefix: u32, stop: Option<Stop>,
}
#[derive(Debug,Clone)]
struct Waiting { item: Item, enqueue_us: u64 }

#[derive(Debug,Clone)]
struct Installed { stamp: Stamp, live: Vec<u32>, cuts: Vec<u8> }

#[derive(Debug,Clone)]
pub struct State {
    context: Context, profile: Profile, driver: Arm,
    now: u64, batch: u64, ordinal: u32, serial: u64,
    scheduled: BTreeMap<(u64,u32),Item>, waiting: BTreeMap<u32,Waiting>,
    pending: BTreeMap<PermitId,Pending>, balance: Pools, planned: usize, retired: usize,
    rates: Rates, report: Option<Installed>, active: bool,
    /// Shutdown requested: no further admissions. Closed once every
    /// outstanding writer has confirmed its terminal.
    closing: bool,
    /// Decision state now, and at the last park. `flip` is the earliest
    /// future instant at which a counted prediction of `current` fails.
    current: DecisionState, last: DecisionState, flip: Option<u64>,
}

impl State {
    pub fn new(context: Context, profile: Profile, plan: &Plan, driver: Arm) -> Result<Self> {
        require(profile.pools.iter().all(|p|p.valid()) && profile.control.valid(), "empty reservation")?;
        require(!profile.opening8.is_empty() && profile.opening8.len()<=255, "membership size")?;
        require(profile.initial.sample_us==0 && !profile.p0_source.is_empty() &&
                !profile.fast_source.is_empty(), "missing initial rate provenance")?;
        profile.initial.fast.check()?;
        profile.initial.p0.check()?;
        require(profile.expiry_us==plan.optional_expiry_us, "expiry profile mismatch")?;
        require(profile.mandatory_expiry_us>0, "missing mandatory lifetime")?;
        profile.declared.check()?;
        let mut seen = BTreeSet::new();
        require(!profile.drivers.is_empty() && profile.drivers.iter().all(|a|DRIVING_ARMS.contains(a) && seen.insert(*a)),
                "driver population must be distinct driving arms")?;
        require(profile.drivers.contains(&driver), "driver outside the registered population")?;
        require(sha256(&json_bytes(plan)?)==profile.plan_sha256, "plan differs from the pinned ledger digest")?;
        match plan.schema.as_str() {
            "mv-plan-1" => require(plan.layout=="111" && plan.ladder_sha256==crate::content::LADDER &&
                                   plan.pack_sha256==crate::content::PACK && plan.manifest_sha256==crate::content::MANIFEST,
                                   "registered plan without its metadata pins")?,
            "synthetic" => {}
            _ => return Err("plan schema must be mv-plan-1 or synthetic".into()),
        }
        let mut scheduled = BTreeMap::new();
        let mut ids = BTreeSet::new();
        let mut ties = BTreeSet::new();
        for item in &plan.objects {
            let p = item.part;
            p.check()?;
            require(ids.insert(p.id) && (p.layer<0 || ties.insert(p.tie())), "duplicate planned key")?;
            require(item.release_us>=p.r && p.w==p.y, "invalid whole-object release")?;
            let life = if p.layer>0 {profile.expiry_us} else {profile.mandatory_expiry_us};
            require(p.r.checked_add(life)==Some(p.expiry), "wrong expiry boundary")?;
            require(profile.pools[p.class() as usize].fits(p), "class too small for plan")?;
            scheduled.insert((item.release_us,p.id),item.clone());
        }
        let mut s = Self { context, driver, balance:profile.pools, rates:profile.initial, profile,
            planned:scheduled.len(), retired:0, scheduled, waiting:BTreeMap::new(),
            pending:BTreeMap::new(), now:0, batch:0, ordinal:0, serial:0,
            report:None, active:false, closing:false,
            current:DecisionState::default(), last:DecisionState::default(), flip:None };
        s.refresh()?;
        s.last = s.current.clone();
        Ok(s)
    }

    /// Recompute the decision state at `now` and the earliest prediction flip.
    fn refresh(&mut self) -> Result<()> {
        let mut predictions = BTreeMap::new();
        let mut flip: Option<u64> = None;
        let mandatory = self.waiting.values().any(|w|w.item.part.layer<=0);
        if !self.closing && !mandatory {
            let free = self.balance[Class::Optional as usize].available();
            for w in self.waiting.values() {
                let p = w.item.part;
                if !p.ready || p.w as u64>free {continue}
                let mut checks = vec![(Predicate::Scalar,self.rates.fast,p.deadline)];
                if let Some(r) = &self.report {
                    for (k,(&z,(&live,&open))) in r.cuts.iter().zip(r.live.iter().zip(&self.profile.opening8)).enumerate() {
                        let edge = p.r.checked_add(1000*z as u64).ok_or("edge overflow")?;
                        checks.push((Predicate::Live(k as u8),Rate::eighths(live),edge));
                        checks.push((Predicate::Opening(k as u8),Rate::eighths(open),edge));
                    }
                }
                for (which,rate,edge) in checks {
                    let last = last_passing_us(p,self.rates.p0,rate,edge)?;
                    let passes = last.is_some_and(|l|self.now<=l);
                    if passes {
                        let at = last.unwrap()+1;
                        flip = Some(flip.map_or(at,|f:u64|f.min(at)));
                    }
                    predictions.insert((p.id,which),passes);
                }
            }
        }
        self.current = DecisionState { closing:self.closing,
            waiting:self.waiting.values().map(|w|(w.item.part.id,w.item.part.ready)).collect(),
            balance:self.balance, rates:[reduced(self.rates.p0),reduced(self.rates.fast)],
            report:self.report.as_ref().map(|r|(r.live.clone(),r.cuts.clone())), predictions };
        self.flip = flip;
        Ok(())
    }

    /// Earliest instant at which the decision state can change without input:
    /// a release, a strict purge or a counted prediction flip (module docs).
    pub fn next_wake(&self) -> Option<u64> {
        let due = self.scheduled.keys().next().map(|k| k.0);
        let purge = self.waiting.values().map(|w|w.item.part.expiry+1).min();
        due.into_iter().chain(purge).chain(self.flip).min()
    }
    /// Diagnostic, side-effect free: every wake instant up to `until`
    /// (inclusive) that the parked state already implies — scheduled
    /// releases, strict purges and the time-only flips of the counted parts
    /// at the current instant. Boundaries that only a missed boundary itself
    /// would create (e.g. flips of a part it releases) are not listed. Used
    /// to log missed boundaries; it never feeds a decision.
    pub fn wakes_until(&self, until: u64) -> Result<Vec<u64>> {
        let mut wakes: BTreeSet<u64> = self.scheduled.keys().map(|k|k.0).filter(|&t|t<=until).collect();
        wakes.extend(self.waiting.values().map(|w|w.item.part.expiry+1).filter(|&t|t<=until));
        let mandatory = self.waiting.values().any(|w|w.item.part.layer<=0);
        if !self.closing && !mandatory {
            let free = self.balance[Class::Optional as usize].available();
            for w in self.waiting.values() {
                let p = w.item.part;
                if !p.ready || p.w as u64>free {continue}
                let mut checks = vec![(self.rates.fast,p.deadline)];
                if let Some(r) = &self.report {
                    for (&z,(&live,&open)) in r.cuts.iter().zip(r.live.iter().zip(&self.profile.opening8)) {
                        let edge = p.r.checked_add(1000*z as u64).ok_or("edge overflow")?;
                        checks.push((Rate::eighths(live),edge));
                        checks.push((Rate::eighths(open),edge));
                    }
                }
                for (rate,edge) in checks {
                    if let Some(last) = last_passing_us(p,self.rates.p0,rate,edge)? {
                        if self.now<=last && last<until { wakes.insert(last+1); }
                    }
                }
            }
        }
        Ok(wakes.into_iter().collect())
    }
    pub fn outstanding(&self) -> usize { self.pending.len() }
    pub fn balances(&self) -> Pools { self.balance }
    pub fn retired(&self) -> usize { self.retired }
    pub fn active(&self) -> bool { self.active }
    pub fn closing(&self) -> bool { self.closing }
    pub fn closed(&self) -> bool { self.closing && self.pending.is_empty() }

    pub fn check(&self) -> Result<()> {
        let mut sums = self.balance;
        for p in self.pending.values() {
            let pool = &mut sums[p.part.class() as usize];
            pool.bytes = pool.bytes.checked_add(p.part.w as u64).ok_or("credit overflow")?;
            pool.objects = pool.objects.checked_add(1).ok_or("object overflow")?;
            pool.streams = pool.streams.checked_add(1).ok_or("stream overflow")?;
        }
        require(sums==self.profile.pools, "non-conserving permit state")?;
        require(self.planned==self.retired+self.waiting.len()+self.pending.len()+self.scheduled.len(),
                "unaccounted planned key")
    }
    pub fn drain(&self) -> Result<()> {
        self.check()?;
        require(self.pending.is_empty() && self.retired==self.planned, "unsettled or missing key")
    }

    /// Callbacks are routed by the full key: generation, membership, object and serial.
    fn routed(&self, k: PermitId) -> Result<()> {
        require(k.generation==self.context.generation && k.membership==self.context.membership,
                "callback for another owner generation or membership")
    }

    /// Settle only on the writer's own terminal for exactly this permit.
    fn finish(&mut self, k: PermitId, end: Terminal, log: &mut Vec<Action>) -> Result<()> {
        self.routed(k)?;
        let p = self.pending.remove(&k).ok_or("unknown, stale or already settled token")?;
        let class = p.part.class();
        let pool = &mut self.balance[class as usize];
        // A matching outstanding permit holds one object and exactly w bytes.
        pool.bytes += p.part.w as u64;
        pool.objects += 1;
        pool.streams += 1;
        let accepted = if end==Terminal::Success { p.part.w } else { p.prefix };
        log.push(Action::Completion(k,end,accepted));
        log.push(Action::Retire(k.id,End::Settled(end)));
        log.push(Action::CreditReturn(k,class,p.part.w));
        self.retired += 1;
        Ok(())
    }

    /// Retire uncommitted work only. A committed ID never settles here.
    fn retire(&mut self, id: u32, end: End, log: &mut Vec<Action>) -> Result<()> {
        require(self.pending.keys().all(|k|k.id!=id),
                "committed work is settled only by its writer's keyed terminal")?;
        if self.waiting.remove(&id).is_none() {
            let key = self.scheduled.keys().find(|k|k.1==id).copied().ok_or("unknown retirement")?;
            self.scheduled.remove(&key);
        }
        log.push(Action::Retire(id,end));
        self.retired += 1;
        Ok(())
    }

    fn install(&mut self, s: &Snapshot) -> Result<bool> {
        require(s.epoch==self.context.membership, "membership")?;
        require(s.sample_us<=s.complete_us && s.complete_us<=self.now, "future or incomplete")?;
        if let Some(old) = &self.report {
            require(s.seq>old.stamp.seq && s.sample_us>=old.stamp.sample_us, "stale")?;
        }
        let n = self.profile.opening8.len();
        require(s.lanes.len()==n, "incomplete lanes")?;
        let (mut live,mut cuts) = (vec![0;n],vec![0;n]);
        for lane in &s.lanes {
            let i = lane.slot as usize;
            require(i<n && cuts[i]==0 && (125..=250).contains(&lane.z), "invalid or duplicate lane")?;
            live[i] = lane.rate8;
            cuts[i] = lane.z;
        }
        let changed = self.report.as_ref().is_none_or(|p| p.live!=live || p.cuts!=cuts);
        // Columns are part of the decision state; the stamp is provenance only.
        let stamp = Stamp {epoch:s.epoch,seq:s.seq,sample_us:s.sample_us,complete_us:s.complete_us,
                           install_us:self.now,age_us:self.now-s.sample_us};
        self.report = Some(Installed {stamp,live,cuts});
        Ok(changed)
    }

    fn lifecycle(&mut self, event: &Event, log: &mut Vec<Action>) -> Result<bool> {
        match *event {
            Event::Cancel(id) => self.retire(id,End::Cancelled,log)?,
            Event::CancelPermit(k) => {
                self.routed(k)?;
                let p = self.pending.get_mut(&k).ok_or("cancel request for an unknown or settled permit")?;
                require(p.stop.is_none(), "duplicate stop request")?;
                p.stop = Some(Stop::Cancel);
                log.push(Action::StopRequested(k,Stop::Cancel));
                return Ok(false)
            }
            Event::Finish(k,t) => {
                if t==Terminal::Success {
                    // Success is the writer's report that every byte was written:
                    // it needs open, start and a cumulative prefix equal to w.
                    let p = self.pending.get(&k).ok_or("unknown, stale or already settled token")?;
                    require(p.opened && p.started && p.prefix==p.part.w,
                            "success without complete writer evidence")?;
                }
                self.finish(k,t,log)?
            }
            Event::Open(k) => {
                self.routed(k)?;
                let p = self.pending.get_mut(&k).ok_or("unknown open")?;
                require(!p.opened, "duplicate open")?;
                p.opened = true;
                log.push(Action::Open(k));
                return Ok(false)
            }
            Event::Start(k) => {
                self.routed(k)?;
                let p = self.pending.get_mut(&k).ok_or("unknown start")?;
                require(p.opened && !p.started, "invalid start")?;
                p.started = true;
                log.push(Action::Start(k));
                return Ok(false)
            }
            Event::Prefix(k,bytes) => {
                self.routed(k)?;
                let p = self.pending.get_mut(&k).ok_or("unknown prefix")?;
                require(p.started && p.prefix<bytes && bytes<=p.part.w, "invalid cumulative prefix")?;
                p.prefix = bytes;
                log.push(Action::AcceptedPrefix(k,bytes));
                return Ok(false)
            }
            _ => return Err("unexpected lifecycle event".into()),
        }
        Ok(true)
    }

    fn purge(&mut self, log: &mut Vec<Action>) -> Result<()> {
        let expired: Vec<_> = self.waiting.values().filter(|w|w.item.part.expiry<self.now)
            .map(|w|w.item.part.id).collect();
        for id in expired { self.retire(id,End::Expired,log)? }
        Ok(())
    }

    fn update(&mut self, now: u64, events: &[Event]) -> Result<Batch> {
        require(!self.closed() && now>=self.now, "closed or backward clock")?;
        require(!self.active, "finish the current batch before applying another")?;
        self.now = now;
        self.batch = self.batch.checked_add(1).ok_or("batch overflow")?;
        self.ordinal = 0;
        let mut order: Vec<_> = (0..events.len()).collect();
        order.sort_by_key(|&i|events[i].phase());
        let mut log = Vec::new();
        for &idx in order.iter().filter(|&&i|events[i].phase()<=1) {
            self.lifecycle(&events[idx],&mut log)?;
        }
        // Rule 1 (critique §4): terminals are settled above; purge expired
        // queued work, install observations, and only then stage due parts.
        // Nothing is exposed before the first probe of the installed batch.
        self.purge(&mut log)?;
        for &idx in &order {
            match &events[idx] {
                Event::Rates(r) => {
                    r.p0.check()?;
                    r.fast.check()?;
                    // Samples are ordered by time. Two different values for one
                    // sample time have no defined order and are rejected.
                    let same = r.p0.same_value(self.rates.p0) && r.fast.same_value(self.rates.fast);
                    if r.sample_us>now || r.sample_us<self.rates.sample_us ||
                       (r.sample_us==self.rates.sample_us && !same) {
                        log.push(Action::RejectRates(r.sample_us));
                        continue
                    }
                    self.rates = *r;
                    log.push(Action::InstallRates(r.sample_us));
                }
                Event::Report(s) => match self.install(s) {
                    Ok(_) => log.push(Action::InstallReport(s.seq)),
                    Err(e) => log.push(Action::RejectReport(s.seq,e)),
                }
                _ => {}
            }
        }
        while self.scheduled.keys().next().is_some_and(|k|k.0<=now) {
            let ((_,id),item) = self.scheduled.pop_first().unwrap();
            log.push(Action::Release(id));
            self.waiting.insert(id,Waiting{item, enqueue_us:now});
            log.push(Action::Enqueue(id));
        }
        for &idx in &order {
            if let Event::Ready(id) = events[idx] {
                let p = &mut self.waiting.get_mut(&id).ok_or("unknown ready key")?.item.part;
                if !p.ready {
                    p.ready = true;
                    log.push(Action::Ready(id));
                }
            }
        }
        // A part released after a missed wake can already be past its lifetime.
        self.purge(&mut log)?;
        if events.iter().any(|e|*e==Event::Shutdown) {
            // Retire uncommitted keys now. Outstanding writers are asked to
            // stop and keep their charge until each confirms a terminal.
            require(!self.closing && events.iter().filter(|e|**e==Event::Shutdown).count()==1,
                    "duplicate shutdown")?;
            let ids: Vec<_> = self.waiting.keys().copied()
                .chain(self.scheduled.keys().map(|k|k.1)).collect();
            for id in ids { self.retire(id,End::Shutdown,&mut log)? }
            for (k,p) in self.pending.iter_mut().filter(|(_,p)|p.stop.is_none()) {
                p.stop = Some(Stop::Shutdown);
                log.push(Action::StopRequested(*k,Stop::Shutdown));
            }
            self.closing = true;
        }
        for event in events {
            if let Event::CheckAccess(arm,field) = event {
                let optional = !self.closing && self.waiting.values().all(|w|w.item.part.layer>0)
                    && self.waiting.values().any(|w|w.item.part.ready);
                let rule = arm.rule(self.report.is_some());
                let allowed = optional && match field {
                    Field::P0 => true,
                    Field::Fast => rule.gate==crate::Gate::S,
                    Field::MatchedCount => rule.count_source!=crate::CountSource::None,
                    _ => false,
                };
                if !allowed { log.push(Action::DeniedRead(*arm,field.clone())) }
            }
        }
        // One comparison of the installed batch against the last parked state.
        self.refresh()?;
        let changed = self.current!=self.last;
        let flipped = self.current.predictions.iter().filter_map(|(&(id,predicate),&passes)|
            self.last.predictions.get(&(id,predicate)).filter(|&&was|was!=passes)
                .map(|_|Flip{id,predicate,passes})).collect();
        self.active = changed && !self.closing;
        if !self.active { self.last = self.current.clone(); }
        self.check()?;
        Ok(Batch {batch:self.batch,t_us:now,changed,flipped,event_indices:order,actions:log,
                  next_wake:self.next_wake(),balances:self.balance,outstanding:self.pending.len()})
    }
}

/// Transactional. A bad event cannot cause a partial credit return or consume a key.
pub fn apply_batch(state: &mut State, now_us: u64, ordered_events: &[Event]) -> Result<Batch> {
    let mut next = state.clone();
    let batch = next.update(now_us,ordered_events)?;
    *state = next;
    Ok(batch)
}

pub fn probe(s: &State) -> Result<Decision> {
    require(s.active, "no decision due")?;
    let mut heads: [Option<Part>;2] = [None,None];
    let mut optional = vec![];
    for w in s.waiting.values() {
        let p = w.item.part;
        if p.class()==Class::Optional {
            if p.ready {optional.push(p)}
        } else {
            let head = &mut heads[p.class() as usize];
            let age = |p:Part|(p.r,p.i,p.q,p.id);
            if head.is_none_or(|h|age(p)<age(h)) {*head=Some(p)}
        }
    }
    let mut evals = vec![];
    let mut opportunity = false;
    let mut report = None;
    let mut rates = None;
    let (choice,reason) = if heads.iter().any(Option::is_some) {
        let mandatory = heads.iter().flatten().find(|p|p.ready && s.balance[p.class() as usize].fits(**p));
        if let Some(p) = mandatory {(Some(p.id),Reason::Mandatory)}
        else {(None,Reason::MandatoryBlocked)}
    } else if optional.is_empty() {
        (None,if s.waiting.is_empty() {Reason::Empty} else {Reason::NotReady})
    } else {
        let available = s.balance[Class::Optional as usize].available();
        opportunity = optional.iter().any(|p|p.w as u64<=available);
        rates = Some(s.rates);
        let snapshot = s.report.as_ref().map(|r| {
            let mut st = r.stamp.clone();
            st.age_us = s.now-st.sample_us;
            report = Some(st);
            (r.live.as_slice(),r.cuts.as_slice())
        });
        let signals = Signals { p0:s.rates.p0, fast:s.rates.fast, opening8:&s.profile.opening8, snapshot };
        for arm in ARMS { evals.push(evaluate(arm,s.now,&optional,available,signals)?) }
        let id = evals.iter().find(|e|e.arm==s.driver).unwrap().choice.chosen;
        let why = if id.is_some(){Reason::Ranked} else if opportunity {Reason::Masked} else {Reason::NoCredit};
        (id,why)
    };
    let recommended = if let Some(id) = choice {
        let w = &s.waiting[&id];
        let p = w.item.part;
        let token = PermitId {generation:s.context.generation,membership:s.context.membership,id,
                              serial:s.serial.checked_add(1).ok_or("serial overflow")?};
        Some(Admission {token,class:p.class(),bytes:p.w,release_wait_us:s.now-w.item.release_us,
                        enqueue_wait_us:s.now-w.enqueue_us})
    } else {None};
    Ok(Decision {batch:s.batch,ordinal:s.ordinal,t_us:s.now,driver:s.driver,reason,
        mandatory_heads:heads,before:s.balance,rates,report,startup:s.report.is_none(),
        evaluations:evals,opportunity,recommended,next_wake:s.next_wake()})
}

/// Revalidate the driver's immutable recommendation at the reservation boundary.
pub fn commit(s: &mut State, chosen: u32, permit_id: PermitId) -> Result<Admission> {
    let a = probe(s)?.recommended.ok_or("no admission due")?;
    require(permit_id==a.token && chosen==a.token.id, "stale, shadow or wrong commitment")?;
    let ordinal = s.ordinal.checked_add(1).ok_or("ordinal overflow")?;
    let part = s.waiting.remove(&chosen).unwrap().item.part;
    let pool = &mut s.balance[a.class as usize];
    pool.bytes -= a.bytes as u64;
    pool.objects -= 1;
    pool.streams -= 1;
    s.pending.insert(permit_id,Pending{part,opened:false,started:false,prefix:0,stop:None});
    s.serial = permit_id.serial;
    s.ordinal = ordinal;
    s.refresh()?;
    s.check()?;
    Ok(a)
}

#[derive(Debug,Clone,PartialEq,Eq,Serialize,Deserialize)]
pub struct Step {
    pub decision: Decision, pub after: Pools, pub outstanding: usize, pub next_wake: Option<u64>,
}

/// Produce a pre-commit row and reserve once, or park after one no-action probe.
pub fn step(s: &mut State) -> Result<Step> {
    let decision = probe(s)?;
    if let Some(a) = decision.recommended { commit(s,a.token.id,a.token)?; }
    else { s.active = false; s.last = s.current.clone(); }
    Ok(Step {decision,after:s.balance,outstanding:s.outstanding(),next_wake:s.next_wake()})
}
