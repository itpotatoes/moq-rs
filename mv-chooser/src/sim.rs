//! EMULATION ONLY. One FIFO serializer for the single modeled ingress hop.
//! It is outside the policy and never lends or returns real transport credit.
use crate::{audit::*, *};
use serde::{Deserialize,Serialize};
use std::collections::VecDeque;

#[derive(Debug,Clone,PartialEq,Eq,Serialize,Deserialize)]
pub struct Change { pub ms: u32, pub bytes_per_100ms: u32 }
#[derive(Debug,Clone,PartialEq,Eq,Serialize,Deserialize)]
pub struct Stimulus {pub ms:u32, pub events:Vec<Event>}

#[derive(Debug,Clone,PartialEq,Eq,Serialize,Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Script {
    pub mode:String, pub service:String, pub network_result:bool,
    pub score_eligible:bool, pub label:String,
    pub context:Context, pub driver:Arm, pub profile:Profile,
    pub end_ms:u32, pub calendar:Vec<Change>, pub stimuli:Vec<Stimulus>,
}
#[derive(Debug,Clone,Default,PartialEq,Eq,Serialize,Deserialize)]
pub struct Totals {
    pub grants:u64, pub debited:u64, pub idle:u64, pub discarded_hundredths:u64,
    pub max_virtual_wait_us:u64, pub max_wake_overshoot_us:u64, pub returns:u64,
    pub real_wait_us:Option<u64>, pub real_returns:Option<u64>,
    pub idle_slots:u64, pub zero_grant_slots:u64,
    pub positive_debits:u64, pub optional_debits:u64,
    /// Sum of accepted bytes over completions. Must equal `debited`.
    pub completed_bytes:u64,
}

#[derive(Serialize)]
struct Metadata {
    simulator:&'static str, topology:&'static str, rate_units:&'static str,
    clock:&'static str, seed:Option<u64>, transport_window:Option<u64>,
    calendar_sha256:String, observations_sha256:String,
}
#[derive(Serialize)]
struct Debit {
    t_us:u64, token:PermitId, grant_remaining_before:u64,
    within_slot:u32, optional_ordinal:Option<u32>,
    bytes:u32, cumulative_prefix:u32, virtual_return_us:Option<u64>, real_return_us:Option<u64>,
}
struct Job { a:Admission, enqueued:u64, paid:u32 }
struct Serializer {
    queue:VecDeque<Job>, fraction:u64, totals:Totals, journal:Journal,
}
impl Serializer {
    /// The serializer is the only emulated writer. It opens every admission,
    /// and it answers each stop request with its own terminal for that key,
    /// in a follow-up batch at the same virtual time.
    fn feed(&mut self,t:u64,events:Vec<Event>,trigger:&str) -> Result<()> {
        let mut input = Input{now_us:t,trigger:trigger.into(),events};
        loop {
            let (batch,admitted) = self.journal.batch(&input)?;
            let mut next = vec![];
            for action in batch.actions {
                match action {
                    Action::Completion(k,_,accepted) => {
                        // Per-token reconciliation: the engine's accepted bytes must be
                        // exactly what this serializer paid for that key.
                        let job = self.queue.iter().find(|x|x.a.token==k).ok_or("missing serializer key")?;
                        require(job.paid==accepted, "completion bytes differ from serializer debits")?;
                        self.totals.completed_bytes += accepted as u64;
                    }
                    Action::CreditReturn(k,_,_) => {
                        let pos = self.queue.iter().position(|x|x.a.token==k).ok_or("missing serializer key")?;
                        self.queue.remove(pos);
                        self.totals.returns+=1;
                    }
                    Action::StopRequested(k,why) => {
                        require(self.queue.iter().any(|x|x.a.token==k),"stop for a key the writer does not hold")?;
                        next.push(Event::Finish(k,match why {Stop::Cancel=>Terminal::TaskDrop,Stop::Shutdown=>Terminal::Shutdown}));
                    }
                    _ => {}
                }
            }
            for a in admitted {
                self.queue.push_back(Job{a,enqueued:t,paid:0});
                next.push(Event::Open(a.token));
            }
            if next.is_empty() {break}
            input = Input{now_us:t,trigger:"writer".into(),events:next};
        }
        require(self.queue.len()==self.journal.state().outstanding(),"serializer drift")
    }
    fn discard_fraction(&mut self) {
        self.totals.discarded_hundredths+=self.fraction;
        self.fraction=0;
    }
    fn slot(&mut self,t:u64,rate:u32) -> Result<()> {
        // Hundredths of one byte per millisecond. A continuously busy FIFO
        // receives floor(sum(rate)/100), even across service-rate changes.
        self.fraction += rate as u64;
        let mut grant = self.fraction/100;
        self.fraction %= 100;
        self.totals.grants+=grant;
        self.totals.zero_grant_slots+=(grant==0) as u64;
        self.totals.idle_slots+=self.queue.is_empty() as u64;
        let (mut within_slot,mut optional) = (0,0);
        while grant>0 && !self.queue.is_empty() {
            let job = self.queue.front_mut().unwrap();
            let k = job.a.token;
            let mut events = vec![];
            if job.paid==0 {
                events.push(Event::Start(k));
                self.totals.max_virtual_wait_us=self.totals.max_virtual_wait_us.max(t-job.enqueued);
            }
            let paid = grant.min((job.a.bytes-job.paid) as u64) as u32;
            job.paid+=paid;
            events.push(Event::Prefix(k,job.paid));
            let done = job.paid==job.a.bytes;
            if done {events.push(Event::Finish(k,Terminal::Success))}
            let optional_ordinal = (job.a.class==Class::Optional).then_some(optional);
            self.journal.line("debit",&Debit {t_us:t,token:k,grant_remaining_before:grant,
                within_slot,optional_ordinal,
                bytes:paid,cumulative_prefix:job.paid,virtual_return_us:done.then_some(t),real_return_us:None})?;
            within_slot += 1;
            self.totals.positive_debits += 1;
            if optional_ordinal.is_some() {
                optional += 1;
                self.totals.optional_debits += 1;
            }
            grant-=paid as u64;
            self.totals.debited+=paid as u64;
            self.feed(t,events,"synthetic debit")?;
        }
        self.totals.idle+=grant;
        if self.queue.is_empty() {self.discard_fraction()}
        Ok(())
    }
}

pub fn run(plan:&Plan, script:&Script) -> Result<Completed> {
    require(script.label==LABEL && script.mode=="verification" && script.service=="synthetic_timer" &&
            !script.score_eligible && !script.network_result, "invalid emulation labels")?;
    require(script.calendar.first().is_some_and(|x|x.ms==0) &&
            script.calendar.windows(2).all(|w|w[0].ms<w[1].ms) &&
            script.calendar.iter().all(|x|x.ms<script.end_ms), "invalid service calendar")?;
    require(script.stimuli.windows(2).all(|w|w[0].ms<=w[1].ms) &&
            script.stimuli.iter().all(|x|x.ms<script.end_ms && !x.events.contains(&Event::Shutdown)),
            "invalid scripted inputs")?;
    // Only the serializer opens, starts, writes and succeeds. A script may
    // inject failures and cancellation requests, never service.
    require(script.stimuli.iter().flat_map(|x|&x.events).all(|e|!matches!(e,
            Event::Open(_)|Event::Start(_)|Event::Prefix(..)|Event::Finish(_,Terminal::Success))),
            "scripted writer progress or success bypasses the serializer")?;
    let header = Header {context:script.context.clone(),driver:script.driver,profile:script.profile.clone(),
                         plan:plan.clone(),script:Some(script.clone())};
    let mut journal = Journal::new(&header)?;
    journal.line("manifest",&Metadata {simulator:"mv-slot-1",topology:"one publisher ingress FIFO",
        rate_units:"B/100ms",clock:"virtual us from 0, 1000 us slots",seed:None,transport_window:None,
        calendar_sha256:sha256(&json_bytes(&script.calendar)?),
        observations_sha256:sha256(&json_bytes(&script.stimuli)?)})?;
    let mut serial = Serializer {queue:VecDeque::new(),fraction:0,totals:Totals::default(),journal};
    let mut changes = script.calendar.iter().peekable();
    let mut stimuli = script.stimuli.iter().peekable();
    let mut rate = 0;
    for ms in 0..script.end_ms {
        let t = ms as u64*1000;
        if changes.peek().is_some_and(|c|c.ms==ms) {
            rate = changes.next().unwrap().bytes_per_100ms;
        }
        let mut events = vec![];
        while stimuli.peek().is_some_and(|s|s.ms==ms) {
            events.extend_from_slice(&stimuli.next().unwrap().events);
        }
        let wake = serial.journal.state().next_wake();
        if !events.is_empty() || wake.is_some_and(|w|w<=t) {
            if let Some(w) = wake {
                serial.totals.max_wake_overshoot_us=serial.totals.max_wake_overshoot_us.max(t.saturating_sub(w));
            }
            serial.feed(t,events,"slot inputs")?;
        }
        serial.slot(t,rate)?;
    }
    serial.feed(script.end_ms as u64*1000,vec![Event::Shutdown],"drain")?;
    serial.discard_fraction();
    let tot = serial.totals;
    require(tot.grants==tot.debited+tot.idle && tot.debited==tot.completed_bytes &&
            serial.queue.is_empty(), "unreconciled service")?;
    serial.journal.complete(Some(tot))
}
