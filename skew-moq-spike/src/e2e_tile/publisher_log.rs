//! Bounded evidence queue; a dedicated writer never runs under production locks.
//! An interrupted process has an incomplete log, never certified missing data.
use anyhow::{ensure, Result};
use std::{fs::{File,OpenOptions},io::{BufWriter,Write},path::Path,sync::{Arc,Mutex,mpsc},time::Duration};
use moq_transport::session::{PublicationEvent as E, PublicationMetadata, PublicationObserver, PublicationStage};
use super::{contract::Phase,log::{Endpoint,LogRecord,Row,Stage,ObjectKey,SubscriptionKey,WaitOutcome,LOG_SCHEMA}};

const CAPACITY: usize=65_536;
/// Rows a binary reserves when it creates its log (pa-fp): they take seq
/// 1..=k directly after `opening`, in this order, outside the 65,536-row
/// pre-opening buffer. Each slot takes exactly one valid row through
/// `supply_head`, and `open` refuses while a slot is empty.
const PUBLISHER_HEAD: [HeadKind;2]=[HeadKind::SocketReceipt,HeadKind::OptionalPolicyBinding];
const RECEIVER_HEAD: [HeadKind;1]=[HeadKind::SocketReceipt];
#[derive(Debug,Clone,Copy,PartialEq,Eq)]
enum HeadKind { SocketReceipt, OptionalPolicyBinding }
impl HeadKind {
    fn of(row:&Row)->Option<Self> {
        match row { Row::SocketReceipt{..}=>Some(Self::SocketReceipt),Row::OptionalPolicyBinding{..}=>Some(Self::OptionalPolicyBinding),_=>None }
    }
}
/// A file in production; injectable blocking I/O in the subprocess tests.
pub trait LogOutput: Write + Send { fn sync_all(&mut self)->std::io::Result<()>; }
impl LogOutput for File {fn sync_all(&mut self)->std::io::Result<()>{File::sync_all(self)}}
enum Message { Row(LogRecord), Finish(LogRecord) }
struct State {
    rows: Vec<LogRecord>, opened:bool, sequence:u64, ordinal:u64,
    /// Reserved head slots; empty for every log created without a head.
    head: Vec<(HeadKind,Option<LogRecord>)>,
    dropped:u64, errors:u64, after_close:u64, closed:bool,
    file:Option<Box<dyn LogOutput>>,
    tx:Option<mpsc::SyncSender<Message>>,
    writer:Option<std::thread::JoinHandle<Result<bool>>>,
}
pub struct PublisherLog { session:String, endpoint:Endpoint, created_us:u64, state:Mutex<State>,
    transport:std::sync::OnceLock<Arc<super::transport_record::TransportRecord>> }
impl PublisherLog {
    pub fn create(path:&Path,session:&str)->Result<Arc<Self>> {
        ensure!(!session.is_empty(),"empty session");
        let file=OpenOptions::new().write(true).create_new(true).open(path)?;
        Self::with_output(Box::new(file),session)
    }
    pub fn create_receiver(path:&Path,session:&str)->Result<Arc<Self>> {
        let file=OpenOptions::new().write(true).create_new(true).open(path)?;
        Self::with_endpoint(Box::new(file),session,Endpoint::Receiver)
    }
    #[doc(hidden)]
    pub fn with_output(file:Box<dyn LogOutput>,session:&str)->Result<Arc<Self>> {
        Self::with_endpoint(file,session,Endpoint::Publisher)
    }
    /// The publisher binary's log: seq 1 `socket_receipt` and seq 2
    /// `optional_policy_binding` are reserved and must be supplied before `open`.
    pub fn create_publisher_with_head(path:&Path,session:&str)->Result<Arc<Self>> {
        ensure!(!session.is_empty(),"empty session");
        let file=OpenOptions::new().write(true).create_new(true).open(path)?;
        Self::with_output_and_head(Box::new(file),session,Endpoint::Publisher)
    }
    /// The receiver binary's log: seq 1 `socket_receipt` is reserved and must
    /// be supplied before `open`.
    pub fn create_receiver_with_head(path:&Path,session:&str)->Result<Arc<Self>> {
        ensure!(!session.is_empty(),"empty session");
        let file=OpenOptions::new().write(true).create_new(true).open(path)?;
        Self::with_output_and_head(Box::new(file),session,Endpoint::Receiver)
    }
    /// Injectable output with the endpoint's reserved head (tests and samples).
    #[doc(hidden)]
    pub fn with_output_and_head(file:Box<dyn LogOutput>,session:&str,endpoint:Endpoint)->Result<Arc<Self>> {
        Self::with_head(file,session,endpoint,if endpoint==Endpoint::Publisher {&PUBLISHER_HEAD[..]}else{&RECEIVER_HEAD[..]})
    }
    fn with_endpoint(file:Box<dyn LogOutput>,session:&str,endpoint:Endpoint)->Result<Arc<Self>> {
        Self::with_head(file,session,endpoint,&[])
    }
    fn with_head(file:Box<dyn LogOutput>,session:&str,endpoint:Endpoint,head:&[HeadKind])->Result<Arc<Self>> {
        ensure!(!session.is_empty(),"empty session");
        let first=1+head.len() as u64;
        Ok(Arc::new(Self { session:session.into(),endpoint,created_us:crate::now_us(),transport:Default::default(),state:Mutex::new(State {
            rows:Vec::new(),opened:false,sequence:first,ordinal:first,head:head.iter().map(|k|(*k,None)).collect(),
            dropped:0,errors:0,after_close:0,closed:false,file:Some(file),tx:None,writer:None }) }))
    }
    /// Supply one reserved head row before `open`: `seq` and
    /// `processing_ordinal` are its slot's reserved number. Refused for a row
    /// without a reserved slot, a slot already filled, an invalid row, or after
    /// `open`/`close`; a refused row is not written.
    pub fn supply_head(&self,t_us:u64,row:Row)->Result<()> {
        let kind=HeadKind::of(&row).ok_or_else(||anyhow::anyhow!("not a head row"))?;
        let mut s=self.state.lock().unwrap();
        ensure!(!s.opened && !s.closed,"head rows must be supplied before the opening");
        let index=s.head.iter().position(|(k,_)|*k==kind).ok_or_else(||anyhow::anyhow!("no reserved head slot for this row"))?;
        ensure!(s.head[index].1.is_none(),"head row already supplied");
        let seq=index as u64+1;
        let record=self.record_value(seq,seq,t_us,row);
        record.validate()?;
        s.head[index].1=Some(record);
        Ok(())
    }
    pub fn open(&self,row:Row)->Result<()> {
        ensure!(matches!(row,Row::Opening{..}),"opening required");
        self.record_value(0,0,self.created_us,row.clone()).validate()?;
        let mut s=self.state.lock().unwrap(); ensure!(!s.opened,"log already opened");
        // Checked before the file is taken: nothing is written without the head.
        ensure!(s.head.iter().all(|(_,r)|r.is_some()),"reserved head rows not supplied; the log cannot open");
        let file=s.file.take().unwrap();let (tx,rx)=mpsc::sync_channel(CAPACITY);
        let opening=self.record_value(0,0,self.created_us,row);
        let head:Vec<LogRecord>=s.head.iter().filter_map(|(_,r)|r.clone()).collect();
        let startup=std::mem::take(&mut s.rows);
        s.writer=Some(std::thread::spawn(move||{
            let mut writer=BufWriter::new(file);
            writer.write_all(opening.to_json_line()?.as_bytes())?;
            for r in head {writer.write_all(r.to_json_line()?.as_bytes())?;}
            for r in startup {writer.write_all(r.to_json_line()?.as_bytes())?;}
            loop {
                match rx.recv_timeout(Duration::from_millis(100)) {
                    Ok(Message::Row(r))=>writer.write_all(r.to_json_line()?.as_bytes())?,
                    Ok(Message::Finish(r))=>{
                        writer.flush()?;writer.get_mut().sync_all()?;
                        let clean=matches!(&r.row,Row::Closing{clean:true,..});
                        writer.write_all(r.to_json_line()?.as_bytes())?;writer.flush()?;writer.get_mut().sync_all()?;
                        return Ok(clean);
                    },
                    Err(mpsc::RecvTimeoutError::Timeout)=>writer.flush()?,
                    Err(mpsc::RecvTimeoutError::Disconnected)=>anyhow::bail!("log producer vanished without closing"),
                }
            }
        }));
        s.opened=true;s.tx=Some(tx);Ok(())
    }
    fn record_value(&self,seq:u64,processing_ordinal:u64,t_us:u64,row:Row)->LogRecord {
        LogRecord { schema:LOG_SCHEMA.into(),session:self.session.clone(),endpoint:self.endpoint,
            seq,processing_ordinal,t_us,row }
    }
    pub fn emit(&self,t_us:u64,row:Row) {
        self.emit_observed(t_us,row);
    }
    /// Return the independently assigned processing ordinal for buffer joins.
    pub fn emit_observed(&self,t_us:u64,row:Row)->u64 {
        if let Some(record)=self.transport.get() {
            if let Row::Production {object,production:super::log::Production::Produced {bytes_including_header},..}=&row {
                record.produced(object,*bytes_including_header,t_us);
            }
            if let Row::Lifecycle {point:super::log::LifecyclePoint::TransportReleased,effective_us,..}=&row {
                record.release(*effective_us);
            }
        }
        let mut s=self.state.lock().unwrap();
        if s.closed { s.after_close+=1; return 0; }
        let (seq,ordinal)=(s.sequence,s.ordinal); s.sequence+=1; s.ordinal+=1;
        // A log with a reserved head takes its head rows only through
        // `supply_head`: one emitted here would be a second copy.
        let duplicate_head=!s.head.is_empty() && HeadKind::of(&row).is_some();
        let record=self.record_value(seq,ordinal,t_us,row);
        if duplicate_head || record.validate().is_err() { s.errors+=1; s.dropped+=1; return ordinal; }
        if let Some(tx)=&s.tx {
            if tx.try_send(Message::Row(record)).is_err(){s.dropped+=1;}
        } else if s.rows.len()<CAPACITY {s.rows.push(record);} else {s.dropped+=1;}
        ordinal
    }
    pub fn error(&self) { self.state.lock().unwrap().errors+=1; }
    pub fn attach_transport(&self,record:Arc<super::transport_record::TransportRecord>)->Result<()> {
        self.transport.set(record).map_err(|_|anyhow::anyhow!("transport recorder already attached"))
    }
    pub fn measurement_errors(&self)->u64 { self.state.lock().unwrap().errors }
    /// Caller has joined every producer, forwarder, and session task. Success
    /// means the closing row itself was flushed and fsynced; report externally.
    pub fn close(&self,complete_through_us:u64,producers_joined:bool)->Result<bool> {
        let mut s=self.state.lock().unwrap(); ensure!(!s.closed,"log already closed"); s.closed=true;
        let tx=s.tx.take().ok_or_else(||anyhow::anyhow!("no agreed phase; log cannot certify an opening"))?;
        let mut tail=Vec::new();
        if s.dropped>0 {
            let gap=self.record_value(s.sequence,s.ordinal,crate::now_us(),Row::LogGap { start_us:self.created_us,
                end_us:crate::now_us(),dropped_rows:s.dropped,errors:s.errors,reason:"publisher evidence overflow or invalid row".into() });
            tail.push(Message::Row(gap));s.sequence+=1;s.ordinal+=1;
        }
        let clean=s.dropped==0 && s.errors==0 && s.after_close==0 && producers_joined;
        tail.push(Message::Finish(self.record_value(s.sequence,s.ordinal,crate::now_us(),Row::Closing { rows_before_closing:s.sequence-s.dropped,
            dropped_rows:s.dropped,io_errors:0,after_close:s.after_close,measurement_errors:s.errors,
            complete_through_us,producers_joined,clean })));
        let writer=s.writer.take().unwrap();drop(s);
        let mut enqueue_ok=true;
        for message in tail {if tx.send(message).is_err(){enqueue_ok=false;break;}}
        drop(tx);
        let result=writer.join().map_err(|_|anyhow::anyhow!("log writer panicked"))?;
        ensure!(enqueue_ok,"log writer stopped before close");result
    }
}
fn stage(s:PublicationStage)->Stage {
    match s { PublicationStage::Waiting=>Stage::Waiting,PublicationStage::Admitted=>Stage::Admitted,
        PublicationStage::Opening=>Stage::Opening,PublicationStage::Writing=>Stage::Writing,
        PublicationStage::AckWaiting=>Stage::AckWaiting,PublicationStage::Closed=>Stage::Closed }
}
impl PublicationObserver for PublisherLog {
    fn now_us(&self)->u64 { crate::now_us() }
    fn stage(&self,m:&PublicationMetadata,s:PublicationStage) {if let Some(r)=self.transport.get(){r.stage(m,s);}}
    fn write_begin(&self,m:&PublicationMetadata) {if let Some(r)=self.transport.get(){r.stage(m,PublicationStage::Writing);}}
    fn open_begin(&self,m:&PublicationMetadata) {if let Some(r)=self.transport.get(){r.open_begin(m);}}
    fn open_return(&self,m:&PublicationMetadata) {if let Some(r)=self.transport.get(){r.open_return(m);}}
    fn open_error(&self,m:&PublicationMetadata,end:bool) {if let Some(r)=self.transport.get(){r.open_error(m,end);}}
    fn record(&self,m:&PublicationMetadata,event:E) {
        if let Some(r)=self.transport.get(){r.event(m,&event);}
        let object=ObjectKey { subscription:SubscriptionKey { track:m.track.parse().expect("validated e2e track"),
            incarnation:m.incarnation,request:Some(m.request) },phase:if m.warmup {Phase::Warmup}else{Phase::Run},frame:m.frame };
        let row=match event {
            E::WaitStart{bytes}=>Row::AdmissionWaitStart{object,bytes_including_header:bytes,charge_bytes:0},
            E::WaitEnd{outcome,charge}=>Row::AdmissionWaitEnd{object,outcome:match outcome {
                "admitted"=>WaitOutcome::Admitted,"expired"=>WaitOutcome::Expired,"cancelled"=>WaitOutcome::Cancelled,_=>WaitOutcome::Error },charge_bytes:charge},
            E::Expiry{stage:s,released}=>Row::Expiry{object,stage:stage(s),expiry_us:m.expiry_us.unwrap(),released_charge_bytes:released},
            E::Cancellation{stage:s,released,waiter_unregistered,retained_quic_bytes}=>Row::Cancellation{object,stage:stage(s),released_charge_bytes:released,waiter_unregistered,retained_quic_bytes},
            E::Reset{stage:s,released,outcome}=>Row::Reset{object,stage:stage(s),released_charge_bytes:released,retained_quic_bytes:None,outcome:outcome.into()},
            E::Handoff{bytes}=>Row::HandoffCompleted{object,bytes_including_header:bytes},
            E::Close{released,outcome}=>Row::StreamClose{object,released_charge_bytes:released,outcome:outcome.into()},
        };
        self.emit(crate::now_us(),row);
    }
}

#[cfg(test)]
mod head_tests;
#[cfg(test)]
mod tests {
    use super::*;
    use crate::e2e_tile::{contract::Arm,log::{EnginePolicies,JoinOutcome}};

    fn opening()->Row {
        Row::Opening{source_commit:"a".repeat(40),catalogue_sha256:"b".repeat(64),pose_sha256:"c".repeat(64),
            t0_us:4_000_000,arm:Arm::T,host_clock_id:"logger-test".into(),clock:"CLOCK_MONOTONIC".into(),
            max_request_id:16_384,policies:EnginePolicies::clarification4()}
    }
    #[test]
    fn closing_counts_persisted_rows_and_declares_every_reserved_gap() {
        for overflow in [false,true] {
            let path=Path::new("/home/yjlee/Skew_offsync/work_20261201/w_e2e_pkg_d_clar13")
                .join(format!("logger_{}_{}_{}.jsonl",std::process::id(),crate::now_us(),overflow));
            let logger=PublisherLog::create(&path,"logger-test").unwrap();
            let count=if overflow {CAPACITY+3}else{3};
            for i in 0..count {
                logger.emit(i as u64,Row::TaskJoin{task:"fixture".into(),forced:false,outcome:JoinOutcome::Completed});
            }
            logger.open(opening()).unwrap();
            assert_eq!(logger.close(10_000_000,true).unwrap(),!overflow);
            let records:Vec<LogRecord>=std::fs::read_to_string(path).unwrap().lines()
                .map(|line|serde_json::from_str::<LogRecord>(line).unwrap()).collect();
            for record in &records {record.validate().unwrap();}
            let last=records.last().unwrap();
            let Row::Closing{rows_before_closing,dropped_rows,clean,..}=&last.row else {panic!("missing closing");};
            assert_eq!(*rows_before_closing,records.len() as u64-1,"must count persisted rows, not reserved sequence positions");
            assert_eq!(last.seq,rows_before_closing+dropped_rows);
            assert_eq!(*dropped_rows,if overflow {3}else{0});
            assert_eq!(*clean,!overflow);
            let gaps:u64=records.iter().map(|r|match r.row {Row::LogGap{dropped_rows,..}=>dropped_rows,_=>0}).sum();
            assert_eq!(gaps,*dropped_rows);
        }
    }
}
