//! Passive e2e-transport-1 recorder. Neither endpoint policy reads this state.
//! Typed open events are queued without serialization under production locks.
use anyhow::{ensure, Context, Result};
use moq_native_ietf::quic::telemetry::{AppliedTransport, Telemetry};
use moq_transport::session::{ObjectClass, PublicationEvent, PublicationMetadata, PublicationStage};
use serde::Serialize;
use serde_json::{json, Value};
use std::{collections::BTreeMap, fs::OpenOptions, io::{BufWriter, Write}, path::Path,
    sync::{Arc, Mutex, mpsc, atomic::{AtomicU64, Ordering}}, time::Duration};
use super::{contract::Phase, log::{ObjectKey, SubscriptionKey}, publisher_log::LogOutput};

pub const CAPACITY: usize = 4096;
pub const SAMPLE_US: u64 = 20_000;
const CLASSES: [&str; 4] = ["haptic", "control", "base", "enhancement"];
fn index(c: ObjectClass) -> usize { match c { ObjectClass::Haptic=>0,ObjectClass::Control=>1,ObjectClass::Base=>2,ObjectClass::Enhancement=>3 } }
type Key = (String, u64, u64, bool, u64);
fn key(m: &PublicationMetadata) -> Key { (m.track.clone(),m.incarnation,m.request,m.warmup,m.frame) }
fn object(m: &PublicationMetadata) -> ObjectKey {
    ObjectKey { subscription: SubscriptionKey { track:m.track.parse().expect("pilot track"),incarnation:m.incarnation,request:Some(m.request) },
        phase:if m.warmup {Phase::Warmup}else{Phase::Run},frame:m.frame }
}
#[derive(Clone, Serialize)]
#[serde(untagged)]
enum Target { Object { object:ObjectKey }, Persistent { persistent:Persistent } }
#[derive(Clone, Serialize)]
struct Persistent {subscription:SubscriptionKey,first:First}
#[derive(Clone, Serialize)]
struct First {phase:Phase,frame:u64}
#[derive(Clone, Serialize)]
struct EndCause { cause:&'static str, t_us:u64 }
#[derive(Clone, Serialize)]
struct OpenRow { kind:&'static str, ordinal:u64, class:&'static str, target:Target, enter_us:u64,
    return_us:Option<u64>, end:Option<EndCause> }
#[derive(Serialize)]
struct NotStarted {kind:&'static str,class:&'static str,target:Target,end:EndCause}
#[derive(Serialize)]
#[serde(untagged)]
enum Row { Open(OpenRow), NotStarted(NotStarted), Other(Value) }
enum Message { Row(u64,Row), End(u64,Value) }
#[derive(Default)]
struct Counts { begun:u64,returned:u64,ended:[u64;4],before:u64,max:[u64;4] }
struct Pending { class:usize,bytes:u64,produced:u64,stage:PublicationStage,call:Option<OpenRow>,called:bool }
#[derive(Clone,Copy,Default)]
struct Gauges { pending_objects:u64,pending_bytes:u64,writing:u64,awaiting_local_close:u64 }
#[derive(Default)]
struct State {
    pending:BTreeMap<Key,Pending>, awaiting_close:BTreeMap<Key,usize>,
    gauges:[Gauges;4], ages:[BTreeMap<u64,u64>;4],
    counts:Counts,handed:[u64;4],in_open:[u64;4],release:Option<u64>,
    #[cfg(test)] sample_age_queries:u64,
}
impl State {
    fn remove_pending(&mut self,k:&Key)->Option<Pending> {
        let p=self.pending.remove(k)?;
        let g=&mut self.gauges[p.class];g.pending_objects-=1;g.pending_bytes-=p.bytes;
        if matches!(p.stage,PublicationStage::Writing){g.writing-=1;}
        let ages=&mut self.ages[p.class];let count=ages.get_mut(&p.produced).expect("pending age indexed");
        *count-=1;if *count==0 {ages.remove(&p.produced);}
        Some(p)
    }
    fn resolve(&mut self,k:&Key,cause:Option<&'static str>,at:u64)->Option<OpenRow> {
        let p=self.pending.get_mut(k)?;let mut row=p.call.take()?;let i=p.class;
        self.in_open[i]-=1;
        if let Some(cause)=cause {row.end=Some(EndCause {cause,t_us:at});self.counts.ended[cause_index(cause)]+=1;}
        else {row.return_us=Some(at);self.counts.returned+=1;}
        Some(row)
    }
}
/// Observation only: never an input to endpoint release or error policy.
#[derive(Clone,Debug,Serialize,PartialEq,Eq)]
pub struct SessionTaskEnd {result:&'static str,t_us:Option<u64>,detail:Option<String>}
impl SessionTaskEnd {
    pub fn cancelled_at_release()->Self {Self {result:"cancelled_at_release",t_us:None,detail:None}}
    pub fn not_observed()->Self {Self {result:"not_observed",t_us:None,detail:None}}
    pub fn observed<E:std::fmt::Display>(at:u64,result:&std::result::Result<(),E>)->Self {
        Self {result:if result.is_ok(){"ok"}else{"error"},t_us:Some(at),detail:result.as_ref().err().map(ToString::to_string)}
    }
}
#[derive(Default)]
pub struct SessionTaskObserver(Mutex<Option<SessionTaskEnd>>);
impl SessionTaskObserver {
    pub fn completed<E:std::fmt::Display>(&self,at:u64,result:&std::result::Result<(),E>) {
        self.0.lock().unwrap().get_or_insert_with(||SessionTaskEnd::observed(at,result));
    }
    pub fn end(&self,cancelled_at_release:bool)->SessionTaskEnd {
        self.0.lock().unwrap().clone().unwrap_or_else(||if cancelled_at_release {
            SessionTaskEnd::cancelled_at_release()}else{SessionTaskEnd::not_observed()})
    }
}
pub struct TransportRecord {
    tx:mpsc::SyncSender<Message>, dropped:Arc<AtomicU64>, errors:Arc<AtomicU64>,
    state:Mutex<State>, writer:Mutex<Option<std::thread::JoinHandle<Result<()>>>>,
    publisher:bool,
}
pub struct Recording {
    pub record:Arc<TransportRecord>, stop:tokio::sync::watch::Sender<bool>, sampler:Option<tokio::task::JoinHandle<&'static str>>,
    pub connection_close:&'static str,
}
impl Drop for Recording {
    fn drop(&mut self) { let _=self.stop.send(true);if let Some(s)=self.sampler.take(){s.abort();} }
}

pub fn settings(s:&AppliedTransport)->Value {
    json!({"max_concurrent_uni_streams":s.max_concurrent_uni_streams,"max_concurrent_bidi_streams":s.max_concurrent_bidi_streams,
        "stream_receive_window":s.stream_receive_window,"receive_window":s.receive_window,"send_window":s.send_window,
        "max_idle_timeout_ms":s.max_idle_timeout_ms,"keep_alive_interval_ms":s.keep_alive_interval_ms,
        "mtu_discovery":s.mtu_discovery,"congestion":s.congestion,"segmentation_offload":s.segmentation_offload})
}
pub fn process()->Result<Value> {
    let mut ts=libc::timespec {tv_sec:0,tv_nsec:0};
    ensure!(unsafe {libc::clock_gettime(libc::CLOCK_PROCESS_CPUTIME_ID,&mut ts)}==0,"process clock");
    let status=std::fs::read_to_string("/proc/self/status")?;
    let field=|name:&str|->Result<u64> {status.lines().find_map(|line|line.strip_prefix(name))
        .and_then(|v|v.split_whitespace().next()).context("process status field")?.parse().context("process status integer")};
    Ok(json!({"cpu_us":ts.tv_sec as u64*1_000_000+ts.tv_nsec as u64/1000,"threads":field("Threads:")?,"rss_bytes":field("VmRSS:")?*1024}))
}
fn end_process()->Result<Value> {
    let p=process()?;
    let mut usage:libc::rusage=unsafe {std::mem::zeroed()};
    ensure!(unsafe {libc::getrusage(libc::RUSAGE_SELF,&mut usage)}==0,"process peak RSS");
    Ok(json!({"cpu_us":p["cpu_us"],"peak_rss_bytes":usage.ru_maxrss as u64*1024}))
}

impl Recording {
    pub fn start(path:&Path,session:&str,endpoint:&str,commit:&str,withhold:Vec<String>,handle:Telemetry)->Result<Self> {
        let file=OpenOptions::new().write(true).create_new(true).open(path)?;
        let config=json!({"kind":"config","source_commit":commit,
            "boot_id":std::fs::read_to_string("/proc/sys/kernel/random/boot_id")?.trim(),
            "libraries":{"quinn":"0.11.9","quinn_proto":"0.11.13","web_transport_quinn":"0.11.8","web_transport":"0.10.4"},
            "transport":settings(&handle.applied),"sample_interval_us":SAMPLE_US,"queue_capacity_rows":CAPACITY,
            "open_interval":"stream_wait_and_header_write_combined","stream_identifier":"ordinal","withhold":withhold});
        let record=TransportRecord::with_output(Box::new(file),session,endpoint,config,CAPACITY)?;
        let (stop,mut stopped)=tokio::sync::watch::channel(false);
        let output=record.clone();
        let sampler=tokio::spawn(async move {
            let mut timer=tokio::time::interval(Duration::from_micros(SAMPLE_US));
            timer.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
            loop {
                tokio::select! {biased; _=stopped.changed()=>break, _=timer.tick()=>{} }
                let start=crate::now_us();let stats=handle.stats();let end=crate::now_us();
                // The native connection lock is already released before any
                // process I/O, ledger lock, allocation or serialization here.
                let p=match process(){Ok(p)=>p,Err(_)=>{output.errors.fetch_add(1,Ordering::Relaxed);continue;}};
                macro_rules! frames {($v:expr)=>{json!({"stream":$v.stream,"reset_stream":$v.reset_stream,
                    "stop_sending":$v.stop_sending,"max_streams_uni":$v.max_streams_uni,"max_data":$v.max_data,
                    "max_stream_data":$v.max_stream_data,"acks":$v.acks})};}
                macro_rules! blocks {($v:expr)=>{json!({"data_blocked":$v.data_blocked,
                    "stream_data_blocked":$v.stream_data_blocked,"streams_blocked_uni":$v.streams_blocked_uni})};}
                let mut row=json!({"kind":"sample","read_start_us":start,"read_end_us":end,
                    "path":{"cwnd":stats.path.cwnd,"rtt_us":stats.path.rtt.as_micros() as u64,
                        "congestion_events":stats.path.congestion_events,"lost_packets":stats.path.lost_packets,
                        "lost_bytes":stats.path.lost_bytes,"sent_packets":stats.path.sent_packets},
                    "udp_tx":{"datagrams":stats.udp_tx.datagrams,"bytes":stats.udp_tx.bytes},
                    "udp_rx":{"datagrams":stats.udp_rx.datagrams,"bytes":stats.udp_rx.bytes},
                    "frame_tx":frames!(stats.frame_tx),"frame_rx":frames!(stats.frame_rx),
                    "unsupported_block_indicators":{"tx":blocks!(stats.frame_tx),"rx":blocks!(stats.frame_rx)},"process":p});
                if output.publisher {row["publisher"]=output.sample_publisher(end);}
                output.enqueue(Row::Other(row));
            }
            let observed=handle.close_observation();
            drop(handle); // Explicit native connection release on joined stop.
            observed
        });
        Ok(Self {record,stop,sampler:Some(sampler),connection_close:"not_observed"})
    }
    pub async fn stop(&mut self,deadline:u64)->Result<()> {
        let _=self.stop.send(true);
        if let Some(mut sampler)=self.sampler.take() {
            let joined=tokio::time::timeout(Duration::from_micros(deadline.saturating_sub(crate::now_us())),&mut sampler).await;
            if joined.is_err(){sampler.abort();let _=sampler.await;anyhow::bail!("transport sampler deadline");}
            self.connection_close=joined.unwrap()?;
        }
        Ok(())
    }
}
impl TransportRecord {
    #[doc(hidden)]
    pub fn with_output(file:Box<dyn LogOutput>,session:&str,endpoint:&str,config:Value,capacity:usize)->Result<Arc<Self>> {
        ensure!(capacity>0 && matches!(endpoint,"publisher"|"receiver"),"record configuration");
        let (tx,rx)=mpsc::sync_channel(capacity);
        let dropped=Arc::new(AtomicU64::new(0));let errors=Arc::new(AtomicU64::new(0));
        let d=dropped.clone();let e=errors.clone();let session=session.to_owned();let endpoint=endpoint.to_owned();
        let publisher=endpoint=="publisher";let created=crate::now_us();
        let writer=std::thread::Builder::new().name("transport-record".into()).spawn(move|| {
            let result=(||->Result<()> {
                let mut out=BufWriter::new(file);let mut seq=0u64;
                let write=|out:&mut BufWriter<Box<dyn LogOutput>>,seq:u64,t_us:u64,row:Row|->Result<()> {
                    #[derive(Serialize)] struct Envelope<'a> {schema:&'static str,session:&'a str,endpoint:&'a str,seq:u64,t_us:u64,row:Row}
                    serde_json::to_writer(&mut *out,&Envelope {schema:"e2e-transport-1",session:&session,endpoint:&endpoint,seq,t_us,row})?;
                    out.write_all(b"\n")?;Ok(())
                };
                write(&mut out,seq,created,Row::Other(config))?;seq+=1;
                loop { match rx.recv_timeout(Duration::from_millis(100)) {
                    Ok(Message::Row(at,row))=>{write(&mut out,seq,at,row)?;seq+=1;},
                    Ok(Message::End(at,mut row))=>{
                        out.flush()?;out.get_mut().sync_all()?;
                        row["rows"]=json!(seq+1);row["dropped_rows"]=json!(d.load(Ordering::Relaxed));row["io_errors"]=json!(e.load(Ordering::Relaxed));
                        write(&mut out,seq,at,Row::Other(row))?;out.flush()?;out.get_mut().sync_all()?;return Ok(());
                    },
                    Err(mpsc::RecvTimeoutError::Timeout)=>out.flush()?,
                    Err(mpsc::RecvTimeoutError::Disconnected)=>anyhow::bail!("transport record cancelled before end"),
                }}
            })();
            if result.is_err(){e.fetch_add(1,Ordering::Relaxed);}result
        })?;
        Ok(Arc::new(Self {tx,dropped,errors,state:Mutex::new(State::default()),writer:Mutex::new(Some(writer)),publisher}))
    }
    fn enqueue(&self,row:Row) {
        if self.tx.try_send(Message::Row(crate::now_us(),row)).is_err(){self.dropped.fetch_add(1,Ordering::Relaxed);}
    }
    pub fn produced(&self,object:&ObjectKey,bytes:u64,produced:u64) {
        let class=match object.subscription.track.class(){super::contract::Class::Haptic=>0,
            super::contract::Class::Control=>1,super::contract::Class::Base=>2,super::contract::Class::Enhancement=>3};
        let key=(object.subscription.track.to_string(),object.subscription.incarnation,object.subscription.request.unwrap(),object.phase==Phase::Warmup,object.frame);
        let mut s=self.state.lock().unwrap();
        s.remove_pending(&key);
        s.pending.insert(key,Pending {class,bytes,produced,stage:PublicationStage::Admitted,call:None,called:false});
        s.gauges[class].pending_objects+=1;s.gauges[class].pending_bytes+=bytes;
        *s.ages[class].entry(produced).or_default()+=1;
    }
    pub fn release(&self,at:u64) {self.state.lock().unwrap().release.get_or_insert(at);}
    pub fn stage(&self,m:&PublicationMetadata,stage:PublicationStage) {
        let k=key(m);let mut s=self.state.lock().unwrap();
        if let Some(p)=s.pending.get_mut(&k){
            let i=p.class;let was=matches!(p.stage,PublicationStage::Writing);p.stage=stage;
            let writing=matches!(stage,PublicationStage::Writing);
            if was!=writing {if writing {s.gauges[i].writing+=1;}else{s.gauges[i].writing-=1;}}
        }
    }
    pub fn open_begin(&self,m:&PublicationMetadata) {
        let k=key(m);let i=index(m.class);
        let target=if m.class.long_lived(){let o=object(m);Target::Persistent {persistent:Persistent {subscription:o.subscription,first:First {phase:o.phase,frame:o.frame}}}}else{Target::Object {object:object(m)}};
        let mut s=self.state.lock().unwrap();
        let row=OpenRow {kind:"open",ordinal:s.counts.begun,class:CLASSES[i],
            target,enter_us:0,return_us:None,end:None};
        s.counts.begun+=1;s.in_open[i]+=1;s.counts.max[i]=s.counts.max[i].max(s.in_open[i]);
        if let Some(p)=s.pending.get_mut(&k){
            p.called=true;p.call=Some(row);
            // Last bookkeeping operation: no recorder wait/allocation is
            // charged to the wrapper call that immediately follows this hook.
            p.call.as_mut().unwrap().enter_us=crate::now_us();
        }else{self.errors.fetch_add(1,Ordering::Relaxed);}
    }
    fn resolved(&self,m:&PublicationMetadata,cause:Option<&'static str>) {
        let at=crate::now_us();let k=key(m);
        let row=self.state.lock().unwrap().resolve(&k,cause,at);
        if let Some(row)=row {self.enqueue(Row::Open(row));}
    }
    pub fn open_return(&self,m:&PublicationMetadata){self.resolved(m,None);}
    pub fn open_error(&self,m:&PublicationMetadata,session_end:bool){self.resolved(m,Some(if session_end {"session_end"}else{"error"}));}
    pub fn event(&self,m:&PublicationMetadata,event:&PublicationEvent) {
        let at=crate::now_us();let k=key(m);let mut s=self.state.lock().unwrap();let mut not_started=None;
        let resolved=match event {
            PublicationEvent::Expiry{..}=>s.resolve(&k,Some("expiry"),at),
            PublicationEvent::Cancellation{..}=>s.resolve(&k,Some("cancellation"),at),_=>None,
        };
        match event {
            PublicationEvent::Handoff{bytes}=>{
                s.handed[index(m.class)]+=bytes;
                if let Some(p)=s.remove_pending(&k){
                    s.awaiting_close.insert(k,p.class);s.gauges[p.class].awaiting_local_close+=1;
                }
            },
            PublicationEvent::Expiry{stage,..}|PublicationEvent::Cancellation{stage,..}=>{
                // Handed identities remain in awaiting_close, even on abort.
                if let Some(p)=s.remove_pending(&k){if *stage==PublicationStage::Opening && !p.called{
                    s.counts.before+=1;not_started=Some(NotStarted {kind:"open_not_started",class:CLASSES[p.class],
                        target:Target::Object {object:object(m)},end:EndCause {t_us:crate::now_us(),
                            cause:if matches!(event,PublicationEvent::Expiry{..}){"expiry"}else{"cancellation"}}});
                }}
            },
            PublicationEvent::Close{..}=>{
                s.remove_pending(&k);
                if let Some(i)=s.awaiting_close.remove(&k){s.gauges[i].awaiting_local_close-=1;}
            },_=>{}
        }
        drop(s);
        if let Some(row)=resolved {self.enqueue(Row::Open(row));}
        if let Some(row)=not_started {self.enqueue(Row::NotStarted(row));}
    }
    pub(super) fn sample_publisher(&self,at:u64)->Value {
        // Copy plain counters while holding only our own telemetry lock.
        let (begun,returned,ended,before,handed,in_open,parts)={
            #[allow(unused_mut)] let mut s=self.state.lock().unwrap();
            let parts=std::array::from_fn::<_,4,_>(|i|{
                let g=s.gauges[i];let age=s.ages[i].first_key_value().map(|(produced,_)|at.saturating_sub(*produced));
                (g.pending_objects,g.pending_bytes,age,g.writing,g.awaiting_local_close)
            });
            #[cfg(test)] {s.sample_age_queries+=4;}
            (s.counts.begun,s.counts.returned,s.counts.ended.iter().sum::<u64>(),s.counts.before,s.handed,s.in_open,parts)
        };
        let mut by_class=serde_json::Map::new();for i in 0..4 {let p=parts[i];by_class.insert(CLASSES[i].into(),json!({
            "in_open_call":in_open[i],"writing":p.3,"pending_objects":p.0,"pending_bytes":p.1,
            "pending_oldest_age_us":p.2,"handed_bytes":handed[i],"awaiting_local_close":p.4}));}
        json!({"opens":{"begun":begun,"returned":returned,"ended_without_stream":ended,"not_started":before},"by_class":by_class})
    }
    pub async fn finish(&self,production_stopped:bool,session_task:&SessionTaskEnd,connection_close:&str,deadline:u64)->Result<()> {
        let (begun,returned,ended,before,max,quiescent,unresolved,release)={let mut s=self.state.lock().unwrap();
            let unresolved=s.pending.values_mut().filter_map(|p|p.call.take()).collect::<Vec<_>>();
            (s.counts.begun,s.counts.returned,s.counts.ended,s.counts.before,s.counts.max,
                production_stopped&&s.pending.is_empty(),unresolved,s.release)};
        let unresolved_count=unresolved.len();for row in unresolved {self.enqueue(Row::Open(row));}
        let mut end=json!({"kind":"end","rows":0,"dropped_rows":0,"io_errors":0,"process":end_process()?,
            "session_task":session_task,"release_t_us":release,"connection_close":connection_close});
        if self.publisher {
            end["opens"]=json!({"begun":begun,"returned":returned,"ended_without_stream":{
                "expiry":ended[0],"cancellation":ended[1],"error":ended[2],"session_end":ended[3]},
                "unresolved":unresolved_count,"not_started":before});
            end["producer_quiescent"]=json!(quiescent);
            end["allocation_upper_bound"]=json!(1+begun);
            end["max_in_open_call"]=json!({"haptic":max[0],"control":max[1],"base":max[2],"enhancement":max[3]});
        }
        let mut message=Message::End(crate::now_us(),end);
        loop {match self.tx.try_send(message) {
            Ok(())=>break,
            Err(mpsc::TrySendError::Full(value))=>message=value,
            Err(mpsc::TrySendError::Disconnected(_))=>anyhow::bail!("transport writer disconnected"),
        } ensure!(crate::now_us()<=deadline,"transport writer enqueue deadline");tokio::time::sleep(Duration::from_millis(1)).await;}
        let writer=self.writer.lock().unwrap().take().context("transport writer already joined")?;
        while !writer.is_finished(){ensure!(crate::now_us()<=deadline,"transport writer join deadline");tokio::time::sleep(Duration::from_millis(1)).await;}
        writer.join().map_err(|_|anyhow::anyhow!("transport writer panic"))??;
        ensure!(self.dropped.load(Ordering::Relaxed)==0 && self.errors.load(Ordering::Relaxed)==0,"transport evidence loss");
        Ok(())
    }
}
fn cause_index(cause:&str)->usize {match cause {"expiry"=>0,"cancellation"=>1,"error"=>2,"session_end"=>3,_=>unreachable!()}}

#[cfg(test)]
include!("transport_record_regressions.rs");
#[cfg(test)]
include!("transport_record_gauge_tests.rs");
