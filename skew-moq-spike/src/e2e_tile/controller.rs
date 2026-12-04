//! Receiver policy with an injected monotonic instant and a synchronous link adapter.
//! No filesystem, transport, pose loader, real clock, or runtime is used here.
use super::{contract::{actions, Arm, Catalogue, Class, ControlRecord, Phase, Track, MAX_REQUEST_ID}, log::*};
use super::setup::HeldPose;
use anyhow::{ensure, Result};
use std::collections::{BTreeMap, VecDeque};

pub const EPOCH_US: u64 = 100_000;
pub const ACTIVATION_US: u64 = 300_000;
pub const RETIRE_US: u64 = 200_000;
pub const LIVE_LIMIT: usize = 40;
type Id = (Track, u64);
fn id(s: &SubscriptionKey) -> Id { (s.track.clone(), s.incarnation) }
fn object_id(o: &ObjectKey) -> (Id, bool, u64) { (id(&o.subscription), o.phase == Phase::Run, o.frame) }

/// Allocating and sending are separate: request evidence precedes the wire call.
/// Err reports a fatal adapter fault. Protocol/local request outcomes are
/// timestamped observations delivered with Input::Result after issuance.
pub trait Link {
    fn allocate(&mut self, track: &Track, incarnation: u64) -> Result<u64>;
    fn subscribe(&mut self, at: u64, key: &SubscriptionKey) -> Result<()>;
    fn unsubscribe(&mut self, at: u64, key: &SubscriptionKey);
}
#[derive(Clone)]
pub struct Completion {
    pub object: ObjectKey, pub bytes: u64, pub first_us: u64, pub last_us: u64,
    pub completed_us: u64, pub valid: bool,
}
#[derive(Clone)]
pub enum Input {
    Activation(ControlRecord), Completion(Completion),
    /// Runtime control-object completion, distinct from actor processing time.
    ActivationObserved {control:ControlRecord, completed_us:u64},
    Result { subscription: SubscriptionKey, outcome: RequestOutcome, code: Option<u64>, detail: String },
}
impl Input {
    fn order(&self) -> (u8, Id) {
        match self {
            Self::Activation(c) => (0, (c.track.clone(), c.incarnation)),
            Self::ActivationObserved {control:c,..} => (0, (c.track.clone(), c.incarnation)),
            Self::Completion(c) => (1, id(&c.object.subscription)),
            Self::Result { subscription, .. } => (2, id(subscription)),
        }
    }
}
#[derive(Clone)]
pub struct Emission { pub at: u64, pub ordinal: u64, pub row: Row }
#[derive(Clone)]
struct Buffered { completion: Completion, ordinal: u64 }
#[derive(Clone)]
struct Subscription {
    key: SubscriptionKey, issued: u64, closed: Option<u64>, activation: Option<ControlRecord>,
    activation_received: Option<u64>, retirement: Option<u64>, ready: Option<ObjectKey>,
    transaction: Option<u64>, instance: u64, probe: Option<u64>,
    buffer: VecDeque<Buffered>, overflows: u64,
}
impl Subscription {
    fn member(&self) -> TransactionMember {
        TransactionMember { subscription: self.key.clone(), first_retirement_deadline_us: self.retirement,
            ready_object: self.ready.clone() }
    }
    fn eligible(&self, phase: Phase, frame: u64) -> bool {
        self.activation.as_ref().is_some_and(|c| c.phase == Phase::Warmup && phase == Phase::Run
            || c.phase == phase && frame >= c.first_frame)
    }
}
#[derive(Clone)]
struct Transaction { id: u64, instance: u64, deadline: u64, entering: Vec<Id>, leaving: Vec<Id>, cuts: Vec<MemberCut> }
struct Frame {
    index: u64, reference: u64, instance: u64, demand: Vec<Demand>,
    requests: Vec<SubscriptionKey>, target: Vec<Track>,
    obligations: Vec<ObjectKey>, evaluated: bool,
}
struct WindowEntry { frame: u64, success: bool, positive: bool }

pub struct Controller {
    session: String, arm: Arm, t0: u64, fixed: bool, catalogue: Catalogue,
    now: u64, rung: usize, instance: u64, started: u64, probe_from: Option<usize>,
    hold: u64, target: Vec<Track>, subs: BTreeMap<Id, Subscription>, incarnations: BTreeMap<Track,u64>,
    transaction: Option<Transaction>, transaction_next: u64, next_epoch: u64, next_frame: u64,
    frames: Vec<Frame>, window: VecDeque<WindowEntry>, completions: BTreeMap<(Id,bool,u64),u64>,
    rows: Vec<Emission>, ordinal: u64, max_live: usize, allocation_uses: u64,
    scheduled: bool, pending_epoch: bool, last_azimuth: f64, last_pose_slot: usize,
    timer_watermark: Option<u64>, deferred_decisions: Vec<(u64,Row)>,
}
impl Controller {
    pub fn new(session: String, arm: Arm, t0: u64, fixed: bool, catalogue: Catalogue) -> Result<Self> {
        ensure!(!session.is_empty(), "empty session");
        catalogue.validate()?;
        Ok(Self { session, arm, t0, fixed, catalogue, now: 0, rung: 0, instance: 0,
            started: t0, probe_from: None, hold: 0, target: actions(arm)[0].parse::<super::contract::Action>()?.subscribed_tracks(arm,0.37)?,
            subs: BTreeMap::new(), incarnations: BTreeMap::new(), transaction: None, transaction_next: 1,
            next_epoch: 0, next_frame: 0, frames: Vec::new(), window: VecDeque::new(), completions: BTreeMap::new(),
            rows: Vec::new(), ordinal: 1, max_live: 0, allocation_uses: 0,
            scheduled: true, pending_epoch: false, last_azimuth: 0.37, last_pose_slot: 0,
            timer_watermark:None,deferred_decisions:Vec::new() })
    }
    /// Warm-up requests precede the externally agreed phase file. No run timers
    /// or pose epoch exist until `schedule_run` receives that genuine agreement.
    pub fn new_before_phase(session: String, arm: Arm, fixed: bool, catalogue: Catalogue) -> Result<Self> {
        let mut controller=Self::new(session,arm,0,fixed,catalogue)?;
        controller.scheduled=false; Ok(controller)
    }
    pub fn schedule_run(&mut self,t0:u64)->Result<()> {
        ensure!(!self.scheduled && t0>self.now,"run epoch already set or not future");
        self.t0=t0;self.started=t0;self.scheduled=true;Ok(())
    }
    pub fn drain_rows(&mut self) -> Vec<Emission> { std::mem::take(&mut self.rows) }
    pub fn rung(&self) -> usize { self.rung }
    pub fn hold_us(&self) -> u64 { self.hold }
    pub fn live_count(&self) -> usize { self.subs.values().filter(|s| s.closed.is_none()).count() }
    pub fn max_live(&self) -> usize { self.max_live }
    pub fn allocation_uses(&self) -> u64 { self.allocation_uses }
    pub fn target(&self) -> &[Track] { &self.target }
    pub fn live_keys(&self)->Vec<SubscriptionKey> {self.subs.values().filter(|s|s.closed.is_none()).map(|s|s.key.clone()).collect()}
    pub fn shutdown(&mut self,at:u64,link:&mut impl Link) {
        let keys:Vec<_>=self.subs.keys().cloned().collect();let mut cuts=Vec::new();
        for key in keys {if let Some(c)=self.cut(at,&key,"transport release",link){cuts.push(c);}}
        if let Some(t)=self.transaction.take(){self.close_transaction(at,t,TransactionOutcome::Stopped,cuts);}
    }
    fn emit(&mut self, at: u64, row: Row) -> u64 {
        let ordinal = self.ordinal; self.ordinal += 1;
        self.rows.push(Emission { at, ordinal, row }); ordinal
    }
    pub fn warmup(&mut self, at: u64, link: &mut impl Link) -> Result<()> {
        ensure!((!self.scheduled || at < self.t0) && self.subs.is_empty(), "warm-up must precede t0, once");
        self.now = at;
        for track in self.target.clone() { self.issue(at, track, None, None, link)?; }
        Ok(())
    }
    pub fn initial_ready(&self) -> bool {
        self.target.iter().all(|t| self.subs.values().any(|s| &s.key.track == t && s.closed.is_none() && s.activation.is_some()))
    }
    fn issue(&mut self, at: u64, track: Track, transaction: Option<u64>, probe: Option<u64>, link: &mut impl Link) -> Result<()> {
        let incarnation = self.incarnations.entry(track.clone()).or_default(); *incarnation += 1;
        let mut key = SubscriptionKey { track, incarnation: *incarnation, request: None };
        let request = link.allocate(&key.track,key.incarnation); self.allocation_uses += 1;
        self.emit(at, Row::RequestAllocation { direction: Direction::ReceiverToPublisher, request: request.as_ref().ok().copied(),
            uses_including_setup: self.allocation_uses, exhausted: request.is_err(), purpose: "subscribe".into() });
        let request = request?; ensure!(request <= MAX_REQUEST_ID, "request credit exhausted"); key.request = Some(request);
        self.subs.insert(id(&key), Subscription { key: key.clone(), issued: at, closed: None, activation: None, activation_received: None,
            retirement: None, ready: None, transaction, instance: self.instance, probe, buffer: VecDeque::new(), overflows: 0 });
        self.emit(at, Row::RequestIssued { subscription: key.clone(), transaction, instance: self.instance, activation_deadline_us: at+ACTIVATION_US });
        self.max_live = self.max_live.max(self.live_count());
        link.subscribe(at,&key)?;
        Ok(())
    }
    /// Earliest required timer. Call `process` at every timer (including nominal
    /// references) and with every timestamped input batch; never backdate a pose read.
    pub fn next_timer(&self) -> Option<u64> {
        let mut times = Vec::new();
        if self.scheduled && self.next_epoch < 400 && !self.pending_epoch { times.push(self.t0+self.next_epoch*EPOCH_US); }
        if self.scheduled && self.next_frame < 1200 { times.push(self.t0+self.next_frame*1_000_000/30); }
        if let Some(f) = self.frames.iter().find(|f| !f.evaluated && self.timer_watermark.is_none_or(|w|f.reference+100_000>w)) { times.push(f.reference+100_000); }
        for s in self.subs.values().filter(|s| s.closed.is_none()) {
            if s.activation.is_none() && self.timer_watermark.is_none_or(|w|s.issued+ACTIVATION_US>w) { times.push(s.issued+ACTIVATION_US); }
            if let Some(t) = s.retirement {if self.timer_watermark.is_none_or(|w|t>w){times.push(t);}}
        }
        for s in self.subs.values().filter(|s|s.closed.is_some() && !s.buffer.is_empty()) {
            if self.timer_watermark.is_none_or(|w|s.issued+ACTIVATION_US>w){times.push(s.issued+ACTIVATION_US);}
        }
        if let Some(t) = &self.transaction {if self.timer_watermark.is_none_or(|w|t.deadline>w){times.push(t.deadline);}}
        times.into_iter().min()
    }
    pub fn process(&mut self, at: u64, mut inputs: Vec<Input>, pose: Option<HeldPose>, link: &mut impl Link) -> Result<()> {
        self.process_inner(at,std::mem::take(&mut inputs),pose,link,false,false)
    }
    /// A late runtime wake freezes nominal reference/maturity facts first, but
    /// defers the pose read and request issuance to their actual observed time.
    pub fn process_elapsed_timer(&mut self,at:u64,link:&mut impl Link)->Result<()> {
        self.process_inner(at,Vec::new(),None,link,true,true)
    }
    pub fn process_observations(&mut self,at:u64,inputs:Vec<Input>,link:&mut impl Link)->Result<()> {
        self.process_inner(at,inputs,None,link,true,false)
    }
    pub fn epoch_pending(&self)->bool {self.pending_epoch}
    fn process_inner(&mut self, at: u64, mut inputs: Vec<Input>, pose: Option<HeldPose>, link: &mut impl Link, defer_epoch:bool,historical:bool) -> Result<()> {
        ensure!(at >= self.now, "clock moved backwards");
        ensure!(self.next_timer().is_none_or(|t| t >= at), "required timer skipped");
        self.now = at;
        if historical {self.timer_watermark=Some(at);}
        if !historical {self.overdue(at,&inputs,link)?;}
        inputs.sort_by_key(Input::order);
        for event in inputs {
            match event {
                Input::Activation(c) => self.activation(at,c)?,
                Input::ActivationObserved {control,completed_us} => {
                    ensure!(completed_us<=at,"activation observed in the future");
                    self.activation_at(at,completed_us,control)?;
                },
                Input::Completion(c) => self.completion(at,c)?,
                Input::Result { subscription, outcome, code, detail } => self.result(at,subscription,outcome,code,detail,link)?,
            }
        }
        let due: Vec<_> = self.subs.iter().filter(|(_,s)| !historical && s.closed.is_none() && s.activation.is_none() && s.issued+ACTIVATION_US<=at)
            .map(|(k,_)| k.clone()).collect();
        for key in due {
            if self.subs[&key].closed.is_some() { continue; }
            let s = self.subs[&key].clone();
            self.emit(at, Row::Timeout { subscription: s.key.clone(), transaction: s.transaction, instance: s.instance,
                deadline_us: s.issued+ACTIVATION_US, reason: "activation_timeout".into() });
            self.failed(at,&key,link)?;
        }
        let buffers:Vec<_>=self.subs.iter().filter(|(_,s)|!historical && !s.buffer.is_empty() && s.issued+ACTIVATION_US<=at)
            .map(|(k,_)|k.clone()).collect();
        for key in buffers {self.drop_buffer(at,&key);}
        if !historical{self.retire(at,link);}
        // Reader stamps, not a delayed actor wake, decide timely completion.
        // Reconstruct references first, then evaluate with the queued evidence.
        if !historical {self.mature(at)?;}
        for (at,row) in std::mem::take(&mut self.deferred_decisions){self.emit(at,row);}
        if self.scheduled && self.next_epoch<400 && (self.pending_epoch || at == self.t0+self.next_epoch*EPOCH_US) {
            if defer_epoch {self.pending_epoch=true;}
            else {
            let pose = pose.ok_or_else(||anyhow::anyhow!("epoch requires causal pose sample"))?;
            ensure!(at<self.t0+(self.next_epoch+1)*EPOCH_US,"missed a full controller epoch");
            if self.next_epoch == 0 { ensure!(self.initial_ready(), "initial identities not established at t0"); }
            self.epoch(at,pose,link)?; self.next_epoch+=1;self.pending_epoch=false;
            }
        } else { ensure!(pose.is_none(), "pose supplied outside an epoch"); }
        if self.scheduled && self.next_frame<1200 && at == self.t0+self.next_frame*1_000_000/30 {
            self.snapshot(at)?; self.next_frame+=1;
        }
        if !historical{self.retire(at,link);}
        Ok(())
    }
    fn activation(&mut self, at: u64, c: ControlRecord) -> Result<()> {
        self.activation_at(at,at,c)
    }
    fn activation_at(&mut self,at:u64,observed:u64,c:ControlRecord)->Result<()> {
        c.validate()?; ensure!(c.session == self.session, "activation session mismatch");
        let key = (c.track.clone(),c.incarnation);
        let s = self.subs.get(&key).ok_or_else(||anyhow::anyhow!("activation without request"))?;
        ensure!(s.key.request == Some(c.request), "activation request mismatch");
        let disposition = if s.closed.is_some() { ActivationDisposition::IgnoredClosed } else { ActivationDisposition::Established };
        self.emit(at, Row::ActivationReceived { control: c.clone(), disposition });
        if disposition == ActivationDisposition::IgnoredClosed { return Ok(()); }
        let s = self.subs.get_mut(&key).unwrap();
        ensure!(s.activation.is_none(), "duplicate activation");
        s.activation=Some(c); s.activation_received=Some(observed);
        let mut buffered = std::mem::take(&mut s.buffer);
        while let Some(b) = buffered.pop_front() {
            self.emit(at,Row::PreActivationBuffer { object:b.completion.object.clone(), disposition:BufferDisposition::Applied,
                reason:BufferReason::ActivationReceived, original_completed_us:b.completion.completed_us, arrival_ordinal:b.ordinal,
                occupancy_before:buffered.len() as u64+1, occupancy_after:buffered.len() as u64,
                cumulative_overflow:self.subs[&key].overflows, control_accounted:true });
            self.apply_completion(b.completion);
        }
        for index in 0..self.frames.len() { self.add_obligation(index,&key,at)?; }
        Ok(())
    }
    fn overdue(&mut self,at:u64,inputs:&[Input],link:&mut impl Link)->Result<()> {
        let activation_before=|key:&Id,deadline:u64|inputs.iter().find_map(|input|match input {
            Input::ActivationObserved {control,completed_us} if (control.track.clone(),control.incarnation)==*key && *completed_us<=deadline=>Some(control),
            Input::Activation(control) if (control.track.clone(),control.incarnation)==*key && at<=deadline=>Some(control),
            _=>None,
        });
        loop {
            let timeout=self.subs.iter().filter(|(key,s)|s.closed.is_none() && s.activation.is_none()
                && s.issued+ACTIVATION_US<at && activation_before(key,s.issued+ACTIVATION_US).is_none())
                .map(|(key,s)|(s.issued+ACTIVATION_US,key.clone())).min();
            let transaction=self.transaction.as_ref().filter(|t|t.deadline<at && !t.entering.iter().all(|key| {
                let s=&self.subs[key];
                let timely=|c:&Completion|id(&c.object.subscription)==*key && c.valid && c.completed_us<=t.deadline && (
                        s.eligible(c.object.phase,c.object.frame) || activation_before(key,t.deadline).is_some_and(|a|
                            a.phase==Phase::Warmup && c.object.phase==Phase::Run || a.phase==c.object.phase && c.object.frame>=a.first_frame));
                s.closed.is_some() || s.ready.is_some() || s.buffer.iter().any(|b|timely(&b.completion)) || inputs.iter().any(|input|match input {
                    Input::Completion(c)=>timely(c),_=>false,
                })
            })).map(|t|t.deadline);
            if let Some((deadline,key))=timeout.as_ref().filter(|(d,_)|transaction.is_none_or(|t|*d<=t)) {
                let s=self.subs[key].clone();
                self.emit(at,Row::Timeout {subscription:s.key,transaction:s.transaction,instance:s.instance,
                    deadline_us:*deadline,reason:"activation_timeout".into()});
                self.failed(at,key,link)?;
            } else if transaction.is_some() {
                let t=self.transaction.take().unwrap();let mut cuts=Vec::new();
                for key in &t.leaving {if let Some(cut)=self.cut(at,key,"transaction deadline",link){cuts.push(cut);}}
                self.close_transaction(at,t,TransactionOutcome::Deadline,cuts);
            } else {break;}
        }
        Ok(())
    }
    fn completion(&mut self, at: u64, c: Completion) -> Result<()> {
        ensure!(c.first_us<=c.last_us && c.last_us<=c.completed_us && c.completed_us<=at, "invalid byte times");
        let key=id(&c.object.subscription);
        let s=self.subs.get(&key).ok_or_else(||anyhow::anyhow!("completion without request"))?;
        ensure!(s.key==c.object.subscription, "completion request mismatch");
        let known=s.activation.is_some(); let closed=s.closed.is_some();
        let ordinal=self.emit(at, Row::ObjectCompletion { object:c.object.clone(), bytes_including_header:c.bytes,
            first_byte_us:Some(c.first_us), last_byte_us:Some(c.last_us), completed_us:c.completed_us, valid:c.valid, activation_known:known });
        if !c.valid { return Ok(()); }
        if known { self.apply_completion(c); }
        else if !closed {
            let s=self.subs.get_mut(&key).unwrap(); let before=s.buffer.len();
            if before==64 {
                s.overflows+=1; let overflow=s.overflows;
                self.emit(at, Row::PreActivationBuffer { object:c.object.clone(), disposition:BufferDisposition::Overflow,
                    reason:BufferReason::CapacityExceeded, original_completed_us:c.completed_us, arrival_ordinal:ordinal,
                    occupancy_before:64,occupancy_after:64,cumulative_overflow:overflow,control_accounted:false });
                anyhow::bail!("pre-activation buffer overflow");
            }
            s.buffer.push_back(Buffered {completion:c.clone(),ordinal}); let overflow=s.overflows;
            self.emit(at, Row::PreActivationBuffer {object:c.object, disposition:BufferDisposition::Retained,
                reason:BufferReason::ActivationUnknown, original_completed_us:c.completed_us,arrival_ordinal:ordinal,
                occupancy_before:before as u64,occupancy_after:before as u64+1,cumulative_overflow:overflow,control_accounted:false});
        }
        Ok(())
    }
    fn apply_completion(&mut self,c: Completion) {
        if !self.subs[&id(&c.object.subscription)].eligible(c.object.phase,c.object.frame) { return; }
        self.completions.entry(object_id(&c.object)).and_modify(|t|*t=(*t).min(c.completed_us)).or_insert(c.completed_us);
        let s=self.subs.get_mut(&id(&c.object.subscription)).unwrap();
        if s.ready.is_none() { s.ready=Some(c.object); }
    }
    fn result(&mut self,at:u64,key:SubscriptionKey,outcome:RequestOutcome,code:Option<u64>,detail:String,link:&mut impl Link)->Result<()> {
        let s=self.subs.get(&id(&key)).ok_or_else(||anyhow::anyhow!("result without request"))?;
        ensure!(s.key==key,"request result identity mismatch");
        let (transaction,instance,closed)=(s.transaction,s.instance,s.closed.is_some());
        self.emit(at,Row::RequestResult {subscription:key.clone(),transaction,instance,outcome,code,detail});
        if outcome!=RequestOutcome::Accepted && !closed { self.failed(at,&id(&key),link)?; }
        Ok(())
    }
    fn cut(&mut self,at:u64,key:&Id,reason:&str,link:&mut impl Link)->Option<MemberCut> {
        let s=self.subs.get_mut(key).unwrap(); if s.closed.is_some(){return None;}
        s.closed=Some(at);
        let cut=MemberCut {subscription:s.key.clone(),effective_us:at,retirement_deadline_us:s.retirement,
            outcome:if s.activation.is_none(){MemberOutcome::CancelledPending}else{MemberOutcome::Unsubscribed}};
        let row=Row::UnsubscribeIssued {subscription:s.key.clone(),transaction:s.transaction,instance:self.instance,reason:reason.into()};
        self.emit(at,row); link.unsubscribe(at,&cut.subscription);
        Some(cut)
    }
    fn drop_buffer(&mut self,at:u64,key:&Id) {
        let s=self.subs.get_mut(key).unwrap();
        let buffer=std::mem::take(&mut s.buffer);let overflow=s.overflows;
        let count=buffer.len();
        for (i,b) in buffer.into_iter().enumerate() {
            self.emit(at,Row::PreActivationBuffer {object:b.completion.object,disposition:BufferDisposition::Dropped,
                reason:BufferReason::ActivationTimeout,original_completed_us:b.completion.completed_us,arrival_ordinal:b.ordinal,
                occupancy_before:(count-i) as u64,occupancy_after:(count-i-1) as u64,cumulative_overflow:overflow,control_accounted:false});
        }
    }
    fn members(&self,ids:&[Id])->Vec<TransactionMember> {ids.iter().map(|k|self.subs[k].member()).collect()}
    fn close_transaction(&mut self,at:u64,t:Transaction,outcome:TransactionOutcome,mut cuts:Vec<MemberCut>) {
        cuts.splice(0..0,t.cuts.clone());
        self.emit(at,Row::TransactionClose {transaction:t.id,instance:t.instance,effective_us:at,outcome,
            entering:self.members(&t.entering),leaving:self.members(&t.leaving),cuts});
    }
    fn failed(&mut self,at:u64,key:&Id,link:&mut impl Link)->Result<()> {
        let probe=self.subs[key].probe;
        if let Some(cut)=self.cut(at,key,"failed request",link) {
            if let Some(transaction)=&mut self.transaction {transaction.cuts.push(cut);}
        }
        if !self.fixed && probe==Some(self.instance) && self.probe_from.is_some() && (!self.scheduled || at<self.t0+40_000_000) {
            if let Some(t)=self.transaction.take() {
                let mut cuts=Vec::new();
                for k in &t.entering {if let Some(c)=self.cut(at,k,"failed probe",link){cuts.push(c);}}
                self.close_transaction(at,t,TransactionOutcome::FailedProbe,cuts);
            }
            let remaining:Vec<_>=self.subs.iter().filter(|(_,s)|s.closed.is_none() && s.probe==Some(self.instance)).map(|(k,_)|k.clone()).collect();
            for key in remaining {self.cut(at,&key,"failed probe entrant",link);}
            let rollback=self.probe_from.unwrap(); self.hold=(self.hold.max(500_000)*2).min(8_000_000);
            self.change_instance(at,rollback,false);
            let target=actions(self.arm)[rollback].parse::<super::contract::Action>()?.subscribed_tracks(self.arm,self.last_azimuth)?;
            self.transition(at,target.clone(),false,link)?;
            self.deferred_decisions.push((at,Row::EpochDecision {epoch:self.next_epoch.saturating_sub(1),effective_us:at,rung:actions(self.arm)[rollback].parse()?,
                instance:self.instance,target,pose_slot:self.last_pose_slot,hold_us:self.hold,applied:true,reason:"failed_probe_rollback".into()}));
        }
        Ok(())
    }
    fn retire(&mut self,at:u64,link:&mut impl Link) {
        let due:Vec<_>=self.subs.iter().filter(|(_,s)|s.closed.is_none() && s.retirement.is_some_and(|d|d<=at))
            .map(|(k,_)|k.clone()).collect();
        let mut cuts=Vec::new();
        for k in due {if let Some(c)=self.cut(at,&k,"retirement deadline",link){cuts.push(c);}}
        if let Some(mut t)=self.transaction.take() {
            let ready=t.entering.iter().all(|k|self.subs[k].closed.is_some() || self.subs[k].ready.is_some());
            if ready || at>=t.deadline {
                for k in &t.leaving {if let Some(c)=self.cut(at,k,"transaction complete",link){cuts.push(c);}}
                let outcome=if t.entering.is_empty(){TransactionOutcome::EmptyEntering}
                    else if ready{TransactionOutcome::Ready}else{TransactionOutcome::Deadline};
                self.close_transaction(at,t,outcome,cuts);
            } else {t.cuts.extend(cuts);self.transaction=Some(t);}
        }
    }
    fn change_instance(&mut self,at:u64,rung:usize,up:bool) {
        let old=self.rung; self.rung=rung;self.instance+=1;self.started=at;self.window.clear();
        self.probe_from=if up{Some(old)}else{None}; self.hold=self.hold.max(500_000);
    }
    fn transition(&mut self,at:u64,target:Vec<Track>,up:bool,link:&mut impl Link)->Result<()> {
        let new_id=self.transaction_next;self.transaction_next+=1;
        let old=self.transaction.take(); let mut cuts=Vec::new();
        let live:Vec<_>=self.subs.iter().filter(|(_,s)|s.closed.is_none()).map(|(k,_)|k.clone()).collect();
        let mut leaving=Vec::new();
        for k in live {
            let s=self.subs.get_mut(&k).unwrap();
            if target.contains(&k.0) {
                if let Some(deadline)=s.retirement.take() {cuts.push(MemberCut {subscription:s.key.clone(),effective_us:at,
                    retirement_deadline_us:Some(deadline),outcome:MemberOutcome::ReturnedActive});}
            } else if s.activation.is_none() {
                if let Some(c)=self.cut(at,&k,"obsolete pending entrant",link){cuts.push(c);}
            } else {
                s.retirement.get_or_insert(at+RETIRE_US); leaving.push(k);
            }
        }
        for track in &target {
            if !self.subs.values().any(|s|s.closed.is_none() && &s.key.track==track) {
                self.issue(at,track.clone(),Some(new_id),if up{Some(self.instance)}else{None},link)?;
            }
        }
        let entering:Vec<_>=self.subs.iter().filter(|(_,s)|s.closed.is_none() && target.contains(&s.key.track) && s.ready.is_none())
            .map(|(k,_)|k.clone()).collect();
        if let Some(old)=old {
            let mut dispositions=cuts.clone();dispositions.extend(old.cuts.clone());
            for k in old.entering.iter().chain(&old.leaving) {
                if !dispositions.iter().any(|c|id(&c.subscription)==*k) {
                    let s=&self.subs[k]; dispositions.push(MemberCut {subscription:s.key.clone(),effective_us:at,
                        retirement_deadline_us:s.retirement,outcome:if leaving.contains(k){MemberOutcome::StillLeaving}
                        else if entering.contains(k){MemberOutcome::StillEntering}else{MemberOutcome::Retained}});
                }
            }
            self.emit(at,Row::TransactionSupersede {transaction:old.id,replacement:new_id,instance:self.instance,effective_us:at,
                entering:self.members(&old.entering),leaving:self.members(&old.leaving),cuts:dispositions.clone()});
            let mut old=old;old.cuts.clear();self.close_transaction(at,old,TransactionOutcome::Superseded,dispositions);
        }
        self.target=target;
        let t=Transaction {id:new_id,instance:self.instance,deadline:at+RETIRE_US,entering,leaving,cuts:Vec::new()};
        self.emit(at,Row::TransactionOpen {transaction:t.id,instance:t.instance,decision_us:at,deadline_us:t.deadline,
            target:self.target.clone(),entering:self.members(&t.entering),leaving:self.members(&t.leaving)});
        self.transaction=Some(t); self.retire(at,link);Ok(())
    }
    fn epoch(&mut self,at:u64,pose:HeldPose,link:&mut impl Link)->Result<()> {
        self.last_azimuth=pose.azimuth_deg;self.last_pose_slot=pose.slot;
        if self.probe_from.is_some() && at-self.started>=2_000_000 {self.hold=500_000;}
        let mut next=self.rung;let mut reason="hold";let mut up=false;
        if self.fixed {if self.next_epoch==0{next=actions(self.arm).len()-1;reason="fixed_start";}}
        else if self.window.iter().filter(|f|!f.success).count()>=2 && self.rung>0 {next-=1;reason="step_down";}
        else {
            let needed=if self.instance==0{5}else{15};
            if self.window.len()>=needed && self.window.iter().all(|f|f.success && (self.rung==0 || f.positive))
                && at-self.started>=self.hold && next+1<actions(self.arm).len() {
                next+=1;reason="step_up";up=true;
            }
        }
        let target=actions(self.arm)[next].parse::<super::contract::Action>()?.subscribed_tracks(self.arm,pose.azimuth_deg)?;
        let new_count=target.iter().filter(|t|!self.subs.values().any(|s|s.closed.is_none() && &s.key.track==*t)).count();
        let applied=self.live_count()+new_count<=LIVE_LIMIT;
        if applied {
            if next!=self.rung {
                if !up && self.probe_from.is_some() && at-self.started<=2_000_000 {self.hold=(self.hold.max(500_000)*2).min(8_000_000);}
                self.change_instance(at,next,up);
            }
            let missing=new_count>0;
            if target!=self.target || missing {self.transition(at,target.clone(),up,link)?;}
        }
        self.emit(at,Row::EpochDecision {epoch:self.next_epoch,effective_us:at,rung:actions(self.arm)[next].parse()?,
            instance:self.instance,target,pose_slot:pose.slot,hold_us:self.hold,applied,reason:if applied{reason.into()}else{"live_limit_deferred".into()}});
        Ok(())
    }
    fn snapshot(&mut self,at:u64)->Result<()> {
        let frame=self.next_frame;
        let live:Vec<_>=self.subs.values().filter(|s|s.closed.is_none()).cloned().collect();
        let mut target_demand=Vec::new();let mut retiring_surplus=Vec::new();
        for track in &self.target {if matches!(track.class(),Class::Base|Class::Enhancement) {
            target_demand.push(Demand {track:track.clone(),bytes_including_header:self.catalogue.payload((frame%300) as usize,track)?.bytes+32});}}
        for s in &live {if s.retirement.is_some() && matches!(s.key.track.class(),Class::Base|Class::Enhancement) {
            retiring_surplus.push(Demand {track:s.key.track.clone(),bytes_including_header:self.catalogue.payload((frame%300) as usize,&s.key.track)?.bytes+32});}}
        self.emit(at,Row::ReceiverSnapshot {phase:Phase::Run,frame,reference_us:at,instance:self.instance,target:self.target.clone(),
            requests:live.iter().map(|s|RequestFact {subscription:s.key.clone(),issued_us:s.issued,closed_us:None}).collect(),
            target_demand:target_demand.clone(),retiring_surplus,complete:true});
        self.frames.push(Frame {index:frame,reference:at,instance:self.instance,demand:target_demand,
            requests:live.iter().map(|s|s.key.clone()).collect(),target:self.target.clone(),obligations:Vec::new(),evaluated:false});
        for s in live {self.add_obligation(self.frames.len()-1,&id(&s.key),at)?;}
        Ok(())
    }
    fn add_obligation(&mut self,index:usize,key:&Id,at:u64)->Result<()> {
        let s=&self.subs[key];let f=&mut self.frames[index];
        if f.evaluated || !f.requests.contains(&s.key) || !s.eligible(Phase::Run,f.index)
            || s.activation_received.is_none_or(|received|received>f.reference+100_000)
            || !matches!(s.key.track.class(),Class::Base|Class::Enhancement) {return Ok(());}
        let object=ObjectKey {subscription:s.key.clone(),phase:Phase::Run,frame:f.index};
        if f.obligations.contains(&object){return Ok(());}
        f.obligations.push(object.clone());
        let row=Row::ObligationCreated {object,instance:f.instance,reference_us:f.reference,deadline_us:f.reference+100_000,
            bytes_including_header:self.catalogue.payload((f.index%300) as usize,&s.key.track)?.bytes+32,
            target_member:f.demand.iter().any(|d|d.track==s.key.track)};
        self.emit(at,row);Ok(())
    }
    fn mature(&mut self,at:u64)->Result<()> {
        for index in 0..self.frames.len() {
            let f=&mut self.frames[index];if f.evaluated || f.reference+100_000>at{continue;}
            f.evaluated=true;
            let timely=|track:&Track|f.obligations.iter().filter(|o|&o.subscription.track==track)
                .any(|o|self.completions.get(&object_id(o)).is_some_and(|t|*t<=f.reference+100_000));
            let base=timely(&"base".parse()?);
            let mut demand=0u64;let mut received=0u64;
            // C4 third amendment: keep cancelled target obligations, but exclude
            // retiring surplus from both sides of the byte-completion ratio.
            // Membership is frozen at reference, not taken from today's target.
            for o in &f.obligations {if o.subscription.track.class()==Class::Enhancement
                && f.target.contains(&o.subscription.track) {
                let bytes=self.catalogue.payload((f.index%300) as usize,&o.subscription.track)?.bytes+32;
                demand+=bytes;
                if self.completions.get(&object_id(o)).is_some_and(|t|*t<=f.reference+100_000){received+=bytes;}
            }}
            let positive=demand>0;
            // C4 section-4 amendment: uncertainty is observed at maturity, not
            // frozen at reference. Only reference-time target requests qualify;
            // a later request cannot retroactively become this frame's demand.
            let unresolved:Vec<_>=f.requests.iter().filter(|request| {
                let s=&self.subs[&id(request)];
                f.target.contains(&request.track) && s.activation_received.is_none_or(|t|t>f.reference+100_000)
                    && s.issued+ACTIVATION_US>f.reference+100_000
            }).cloned().collect();
            let outcome=if !unresolved.is_empty(){FrameOutcome::Skipped}
                else if base && (!positive || (received as u128)*10>=(demand as u128)*9){FrameOutcome::Success}else{FrameOutcome::Failure};
            let before=self.window.iter().map(|w|FrameIdentity {phase:Phase::Run,frame:w.frame}).collect();
            let included=f.instance==self.instance && outcome!=FrameOutcome::Skipped;
            if included {self.window.push_back(WindowEntry {frame:f.index,success:outcome==FrameOutcome::Success,positive});
                if self.window.len()>15{self.window.pop_front();}}
            let row=Row::MatureFrameEvaluation {phase:Phase::Run,frame:f.index,instance:f.instance,reference_us:f.reference,evaluated_us:at,
                outcome,unresolved_at_maturity:unresolved,obligation_bytes:demand,timely_bytes:received,
                window:WindowEvidence {instance:self.instance,before,
                    after:self.window.iter().map(|w|FrameIdentity {phase:Phase::Run,frame:w.frame}).collect(),included}};
            self.emit(at,row);
        }
        Ok(())
    }
}
