//! Decode the source observations before trusting their derived events.
use super::*;
use super::super::ticket::{Note, Revoke, Status, STOP_CANCEL, STOP_SHUTDOWN};
use anyhow::{bail, ensure, Context, Result};
use mv_chooser::{PermitId, Stop, Terminal};

#[derive(Default)]
struct Writer {
    bytes: u32,
    next: u64,
    time: u64,
    batch: u64,
    claimed: bool,
    opened: bool,
    started: bool,
    prefix: u32,
    stop: Option<(Stop, bool, u64)>, // reason, unclaimed, request stamp
    acknowledged: bool,
    finished: bool,
}

fn number(row: &Value, name: &str) -> Result<u64> {
    row[name].as_u64().with_context(|| format!("invalid {name}"))
}

fn key(row: &Value) -> Result<PermitId> {
    let k: PermitId = serde_json::from_value(row["token"].clone())?;
    ensure!(json!(k) == row["token"], "noncanonical token");
    Ok(k)
}

impl Writer {
    fn observe(&mut self, k: PermitId, row: &Value, cuts: &BTreeMap<u64,u64>) -> Result<()> {
        let before = number(row,"before_batch")?;
        let start = number(row,"t_first_us")?;
        let end = number(row,"t_us")?;
        let count = number(row,"coalesced")?;
        let last = number(row,"seq_end")?;
        ensure!(!self.finished && before>=self.batch && self.time<=start && start<=end
            && end<=*cuts.get(&before).context("unknown cut")?, "late, reordered or trailing observation");
        ensure!(number(row,"seq")?==self.next && count>0 && self.next.checked_add(count-1)==Some(last)
            && last<=u32::MAX as u64, "invalid sequence interval");
        let first: Note = serde_json::from_value(row["observation"].clone())?;
        let final_note: Note = serde_json::from_value(row["last_observation"].clone())?;
        ensure!(row["observation"]==json!(first) && row["last_observation"]==json!(final_note)
            && row["note"]==format!("{first:?}") && row.get("anomaly")==Some(&Value::Null)
            && row["open_attempt_us"]==json!((first==Note::Claimed).then_some(start)), "contradictory note");
        if count==1 {
            ensure!(first==final_note && start==end, "non-singleton observation");
        } else {
            ensure!(matches!(first,Note::Accepted(_)), "non-progress interval");
        }
        if self.acknowledged {
            ensure!(matches!(first,Note::Dropped{..}), "unexplained observation after StopAck");
        }
        let event = match first {
            Note::Claimed if self.next==0 && !self.claimed => {self.claimed=true; None}
            Note::Opened if self.claimed && !self.opened => {self.opened=true; Some(Event::Open(k))}
            Note::FirstWrite if self.opened && !self.started => {self.started=true; Some(Event::Start(k))}
            Note::Accepted(a) if self.started && self.prefix<a => {
                let Note::Accepted(z)=final_note else { bail!("progress ended with a different note") };
                ensure!(z<=self.bytes && u64::from(a)+count-1<=u64::from(z), "invalid progress interval");
                if self.prefix<32 && z>=32 {
                    let seq=number(row,"header_seq")?;
                    ensure!(a<=32 && self.next<=seq && seq<=last && seq-self.next<=u64::from(32-a)
                        && (seq==self.next)==(a==32) && (seq==last)==(z==32)
                        && last-seq<=u64::from(z-32), "B11 impossible header boundary");
                } else { ensure!(row["header_seq"].is_null(),"B11 extra boundary"); }
                self.prefix=z;
                Some(Event::Prefix(k,z))
            }
            Note::Finish(Status::Forwarded) if self.started && self.prefix==self.bytes && self.stop.is_none() =>
                Some(Event::Finish(k,Terminal::Success)),
            Note::StopAck{reset} if self.claimed && reset==self.opened => {
                ensure!(self.stop.is_some_and(|(_,revoked,t)|!revoked && t<=start), "ack without signal");
                self.acknowledged=true;
                None
            }
            Note::Dropped{stop} if self.acknowledged => {
                let terminal=match self.stop {
                    Some((Stop::Shutdown,false,_)) if stop==STOP_SHUTDOWN => Terminal::Shutdown,
                    Some((Stop::Cancel,false,_)) if stop==STOP_CANCEL => Terminal::TaskDrop,
                    _=>bail!("unmatched drop"),
                };
                Some(Event::Finish(k,terminal))
            }
            Note::Revoked(why) if self.next==0 && !self.claimed => {
                let terminal=match (why,self.stop) {
                    (Revoke::Teardown,Some((Stop::Shutdown,true,t))) if t<=start => Terminal::Shutdown,
                    (Revoke::Skip,Some((Stop::Cancel,true,t))) if t<=start => Terminal::Skip,
                    _=>bail!("unmatched revocation"),
                };
                Some(Event::Finish(k,terminal))
            }
            _=>bail!("unexpected handoff observation {first:?}"),
        };
        self.finished=matches!(event,Some(Event::Finish(..)));
        ensure!(row.get("event")==Some(&json!(event)) && row["forward"]==event.is_some()
            && row.get("forwarded")==Some(&json!(event.as_ref().map(|e|format!("{e:?}"))))
            && row.get("batch")==Some(&json!(event.as_ref().map(|_|before)))
            && row.get("class")==Some(&json!(self.finished.then_some("expected"))),
            "observation does not yield recorded event");
        self.next=last+1;
        self.time=end;
        self.batch=before;
        Ok(())
    }
}

pub(super) fn verify(p:&Parsed, side:&Lines) -> Result<()> {
    let mut stops = BTreeMap::new();
    for b in &p.batches {
        for a in &b.transition.actions {
            if let Action::StopRequested(k,why)=*a {
                ensure!(stops.insert(k,(b.transition.batch,why)).is_none(), "repeated stop action");
            }
        }
    }
    let mut cuts=BTreeMap::new();
    let mut commits=BTreeMap::new();
    for row in &side.rows {
        match row["rec"].as_str() {
            Some("s2a_wake")=>{cuts.insert(number(row,"batch")?,number(row,"batch_abs_us")?);}
            Some("s2a_state")=>{commits.insert(number(row,"batch")?,number(row,"commit_execution_us")?);}
            _=>{}
        }
    }
    let mut writers=BTreeMap::new();
    let mut batch=0;
    for row in &side.rows {
        match row["rec"].as_str() {
            Some("s2a_wake")=>batch=number(row,"batch")?,
            Some("s2a_expose")=>{
                let k=key(row)?;
                let time=number(row,"expose_us")?;
                let done=number(row,"expose_done_us")?;
                ensure!(row["batch"]==batch && *commits.get(&batch).context("exposure batch")?<=time
                    && time<=done && cuts.get(&(batch+1)).is_none_or(|&t|done<=t), "misplaced exposure");
                let writer=Writer{bytes:number(row,"bytes")?.try_into()?,time,batch:batch+1,..Writer::default()};
                ensure!(writers.insert(k,writer).is_none(),"duplicate exposure");
            }
            Some("s2a_stop_request")=>{
                let k=key(row)?;
                let w=writers.get_mut(&k).context("stop before exposure")?;
                let (n,why)=stops.remove(&k).context("no stop action")?;
                let time=number(row,"t_us")?;
                let revoked=row["path"]=="revoked_unclaimed";
                ensure!(batch==n && row["batch"]==n && row["why"]==format!("{why:?}") && !w.finished
                    && why==Stop::Shutdown && time>=*commits.get(&n).context("stop batch")? && time>=w.time
                    && cuts.get(&(n+1)).is_some_and(|&t|time<=t), "invalid stop time or reason");
                ensure!((revoked && !w.claimed && row.get("delivered")==Some(&Value::Null))
                    || (row["path"]=="signalled" && row["delivered"]==true), "unconfirmed stop path");
                w.stop=Some((why,revoked,time));
            }
            Some("s2a_callback")=>{
                let k=key(row)?;
                ensure!(number(row,"before_batch")?==batch+1, "callback outside detached cut");
                writers.get_mut(&k).context("callback before exposure")?.observe(k,row,&cuts)
                    .with_context(||format!("writer {k:?}"))?;
            }
            _=>{}
        }
    }
    ensure!(stops.is_empty() && writers.values().all(|w|w.finished), "missing request or completion");
    Ok(())
}
