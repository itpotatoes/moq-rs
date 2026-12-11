//! Publisher only: phase clock, atomic activation, nominal production and drain.
use anyhow::{ensure,Context,Result};
use bytes::Bytes;
use moq_transport::{coding::TrackNamespace,serve::ServeError,session::{Publisher,Subscribed,
    PublicationMetadata,PublicationSender,PublicationHold,PublicationStage,ObjectClass,OptionalPolicy,SessionError}};
use serde::Deserialize;
use std::{collections::{BTreeMap,HashMap},path::{Path,PathBuf},sync::{Arc,Mutex},time::Duration};
use tokio::{sync::{watch,Notify},task::JoinSet};
use super::{contract::{Arm,Class,ControlRecord,Phase,Track,CONTROL_VERSION,MAX_REQUEST_ID},
    content::{Content,tracks},wire::{IncarnationRegistry,encode_control,encode_media},publisher_log::PublisherLog,
    log::{Row,EnginePolicies,SubscriptionKey,ObjectKey,ActivationFact,Production,LifecyclePoint,Direction,JoinOutcome}};

pub mod stop;
use stop::StopWatch;

pub const SCORED_FRAMES:u64=1200;
pub const WARMUP_FRAMES:u64=90;
pub const HORIZON_OFFSET_US:u64=40_366_666;
pub const RELEASE_OFFSET_US:u64=40_500_000;
pub const FINAL_OFFSET_US:u64=42_366_666;

#[derive(Debug,Clone,Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PhaseFile {
    pub schema:String,pub batch_id:String,pub run_id:String,pub topology:String,pub arm:String,
    pub frames:u64,pub created_us:u64,pub warmup_start_us:u64,pub t0_us:u64,
}
impl PhaseFile {
    pub fn read(path:&Path,config:&PublisherConfig)->Result<Self> {
        let phase:Self=serde_json::from_slice(&std::fs::read(path)?)?;
        ensure!(phase.schema=="tile-probe-phase-v1" && phase.batch_id==config.batch && phase.run_id==config.session
            && phase.topology=="direct" && phase.arm==format!("{:?}",config.arm) && phase.frames==SCORED_FRAMES,
            "phase identity mismatch");
        ensure!(phase.t0_us.checked_sub(phase.warmup_start_us)==Some(3_000_000)
            && phase.warmup_start_us.checked_sub(phase.created_us).is_some_and(|v|v>=250_000),"invalid phase lead/warmup");
        ensure!(crate::now_us()<=phase.warmup_start_us,"phase observed after warmup start");
        ensure!(phase.t0_us.checked_add(FINAL_OFFSET_US).is_some(),"phase horizon overflows clock");
        Ok(phase)
    }
}
#[derive(Clone)]
pub struct Withhold { pub track:Track,pub phase:Phase,pub frame:u64,pub stage:PublicationStage }
pub struct PublisherConfig {
    pub session:String,pub batch:String,pub arm:Arm,pub phase_path:PathBuf,
    pub source_commit:String,pub pose_sha256:String,pub host_clock_id:String,
    pub withhold:Vec<Withhold>,pub setup_timeout:Duration,
    /// Enabled only by the endpoint binary; in-process fixtures own their exit.
    pub process_watchdog:bool,
}
struct Entry { fact:ActivationFact,sender:Option<PublicationSender>,ctl_next:[u64;2] }
struct Registry {
    incarnations:IncarnationRegistry,
    entries:BTreeMap<(Track,u64),Entry>,
    pending_control:Vec<(ControlRecord,u64)>,
    pending_removed:BTreeMap<(Track,u64),u64>,
    phase:Option<PhaseFile>,
    next_frames:[u64;2],next_ticks:[u64;2],
    order:u64,last_event_us:u64,closed:bool,
    #[cfg(test)] on_stamp:Option<Arc<dyn Fn()+Send+Sync>>,
}
impl Default for Registry {
    fn default()->Self { Self { incarnations:Default::default(),entries:Default::default(),pending_control:Vec::new(),
        pending_removed:Default::default(),phase:None,next_frames:[0;2],next_ticks:[0;2],order:0,last_event_us:0,closed:false,
        #[cfg(test)] on_stamp:None } }
}
fn pi(phase:Phase)->usize { if phase==Phase::Warmup {0}else{1} }
fn offset(index:u64,haptic:bool)->u64 { index*1_000_000/if haptic {90}else{30} }
fn reference(timing:&PhaseFile,phase:Phase,index:u64,haptic:bool)->u64 {
    (if phase==Phase::Warmup {timing.warmup_start_us}else{timing.t0_us})+offset(index,haptic)
}
fn class(track:&Track)->ObjectClass {
    match track.class() {Class::Haptic=>ObjectClass::Haptic,Class::Control=>ObjectClass::Control,
        Class::Base=>ObjectClass::Base,Class::Enhancement=>ObjectClass::Enhancement}
}
fn sub(control:&ControlRecord)->SubscriptionKey {
    SubscriptionKey{track:control.track.clone(),incarnation:control.incarnation,request:Some(control.request)}
}
fn metadata(key:&ObjectKey,reference_us:u64,policy:OptionalPolicy)->PublicationMetadata {
    let c=key.subscription.track.class();
    PublicationMetadata{class:class(&key.subscription.track),frame:key.frame,warmup:key.phase==Phase::Warmup,
        reference_us,expiry_us:c.absolute_expiry_us_with(reference_us,policy).expect("validated monotonic horizon"),
        track:key.subscription.track.to_string(),incarnation:key.subscription.incarnation,request:key.subscription.request.unwrap()}
}
/// The engine's freezing boundary, the first statement of `run`: fix the
/// session's pair (the default when nothing was bound) into `slot` before any
/// subscription is served. Public for the binary's socket-free tests only.
#[doc(hidden)]
pub fn freeze_optional(slot:&std::sync::OnceLock<OptionalPolicy>,session:&moq_transport::session::PublicationSession)->Result<OptionalPolicy> {
    let policy=session.freeze_optional_policy();
    ensure!(slot.set(policy).is_ok(),"publisher engine already ran");
    Ok(policy)
}
/// The first statement of `run_expecting` (pa-fp r3): freeze the served
/// session's pair exactly as `freeze_optional` does, then compare it once with
/// `expected`, the pair the endpoint binary validated from its command line
/// (the default for an omitted option). A difference is an error naming both
/// pairs, returned before any subscription is served and before any
/// production row. `None` (in-process engines and fixtures) compares nothing.
/// Public for the binary's socket-free tests only.
#[doc(hidden)]
pub fn freeze_and_compare_optional(slot:&std::sync::OnceLock<OptionalPolicy>,session:&moq_transport::session::PublicationSession,
    expected:Option<OptionalPolicy>)->Result<OptionalPolicy> {
    let frozen=freeze_optional(slot,session)?;
    if let Some(expected)=expected {
        ensure!(frozen==expected,"optional policy mismatch: the served publication session froze (gate {} B, expiry age {} us) but the command line validated (gate {} B, expiry age {} us)",
            frozen.gate_bytes(),frozen.expiry_age_us(),expected.gate_bytes(),expected.expiry_age_us());
    }
    Ok(frozen)
}
/// One object's production-row deadline (absent and produced rows alike) and
/// the metadata sent for it, under the pair frozen in `slot` (the default for
/// fixtures that never ran `run`). Public for the binary's socket-free tests only.
#[doc(hidden)]
pub fn derive_object(key:&ObjectKey,reference_us:u64,slot:&std::sync::OnceLock<OptionalPolicy>)->Result<(Option<u64>,PublicationMetadata)> {
    let policy=slot.get().copied().unwrap_or(OptionalPolicy::DEFAULT);
    let expiry_us=key.subscription.track.class().absolute_expiry_us_with(reference_us,policy)?;
    Ok((expiry_us,metadata(key,reference_us,policy)))
}

impl Registry {
    /// Every production-lock event reads the real clock, never a fabricated
    /// timestamp. If two serialized observations land in one microsecond, wait
    /// for the next reading (as the inherited activation boundary does).
    /// Hence a newly observed activation/unsubscribe cannot acquire the same
    /// timestamp as an already processed production event. Within production,
    /// entries are visited in bytewise track/incarnation order.
    fn stamp(&mut self)->u64 {
        let mut now=crate::now_us();
        while now<=self.last_event_us { std::hint::spin_loop();now=crate::now_us(); }
        self.last_event_us=now;
        #[cfg(test)] if let Some(hook)=self.on_stamp.take(){hook();}
        now
    }
    fn reserve(&self,track:&Track,at:u64)->Option<(Phase,u64)> {
        if self.closed {return None;}
        if track.as_str()=="ctl" {
            return Some((if self.phase.as_ref().is_some_and(|p|at>=p.t0_us){Phase::Run}else{Phase::Warmup},0));
        }
        let haptic=track.as_str()=="haptic";
        let next=if haptic {self.next_ticks}else{self.next_frames};
        if let Some(timing)=&self.phase {
            for (phase,count) in [(Phase::Warmup,WARMUP_FRAMES),(Phase::Run,SCORED_FRAMES)] {
                if phase==Phase::Warmup && track.class()==Class::Enhancement {continue;}
                let count=if haptic {count*3}else{count};
                for index in next[pi(phase)]..count {
                    if reference(timing,phase,index,haptic)>=at { return Some((phase,index)); }
                }
            }
            None
        } else {
            Some((if track.class()==Class::Enhancement {Phase::Run}else{Phase::Warmup},0))
        }
    }
    fn eligible(entry:&Entry,phase:Phase,index:u64,at:u64)->bool {
        let c=&entry.fact.control;
        entry.fact.registered_us<=at && entry.fact.removed_us.is_none_or(|removed|removed>at)
            && (pi(phase)>pi(c.phase) || phase==c.phase && index>=c.first_frame)
    }
    fn activate(&mut self,session:&str,request:u64,incarnation:u64,track:Track,at:u64,
        sender:Option<PublicationSender>)->Result<ControlRecord> {
        let(phase,first_frame)=self.reserve(&track,at).context("no eligible future slot")?;
        let control=ControlRecord{version:CONTROL_VERSION.into(),session:session.into(),request,
            incarnation,track:track.clone(),first_frame,phase};
        self.entries.insert((track,incarnation),Entry{fact:ActivationFact{control:control.clone(),registered_us:at,
            removed_us:None},sender,ctl_next:[0;2]});
        self.pending_control.push((control.clone(),at));
        Ok(control)
    }
}
fn next_order(order:&mut u64)->u64 {*order+=1;*order}

#[cfg(not(test))]
type ProductionMutex=Mutex<Registry>;
#[cfg(test)]
struct ProductionMutex {inner:Mutex<Registry>,acquisitions:Arc<std::sync::atomic::AtomicU64>}
#[cfg(test)]
impl ProductionMutex {
    fn new(value:Registry)->Self {Self{inner:Mutex::new(value),acquisitions:Arc::new(0.into())}}
    fn lock(&self)->std::sync::LockResult<std::sync::MutexGuard<'_,Registry>> {
        let guard=self.inner.lock();
        if guard.is_ok(){self.acquisitions.fetch_add(1,std::sync::atomic::Ordering::SeqCst);}
        guard
    }
}
pub struct PublisherEngine {
    config:PublisherConfig,content:Arc<Content>,log:Arc<PublisherLog>,registry:ProductionMutex,changed:Notify,
    completion:Mutex<Option<super::finalization::Finalization>>,
    /// The publication session's (c, a), frozen at the start of `run`.
    optional:std::sync::OnceLock<OptionalPolicy>,
    #[cfg(test)] boundary:Mutex<Option<Arc<dyn Fn(&str)+Send+Sync>>>,
}
fn record_forwarder_join(log:&PublisherLog,tasks:&mut HashMap<tokio::task::Id,u64>,
    result:std::result::Result<(tokio::task::Id,std::result::Result<(),SessionError>),tokio::task::JoinError>) {
    let (id,forced,outcome)=match result {
        Ok((id,result))=>{
            if !matches!(result,Ok(())|Err(SessionError::Serve(ServeError::Cancel|ServeError::Done))){log.error();}
            (id,false,JoinOutcome::Completed)
        },
        Err(error) if error.is_cancelled()=>(error.id(),true,JoinOutcome::CancelledAndJoined),
        Err(error)=>{log.error();(error.id(),false,JoinOutcome::Panicked)},
    };
    let request=tasks.remove(&id).expect("tracked publication task");
    log.emit(crate::now_us(),Row::TaskJoin{task:format!("publication request {request}"),forced,outcome});
}
impl PublisherEngine {
    pub fn new(config:PublisherConfig,content:Arc<Content>,log:Arc<PublisherLog>)->Arc<Self> {
        Arc::new(Self{config,content,log,registry:ProductionMutex::new(Registry::default()),changed:Notify::new(),completion:Mutex::new(None),
            optional:std::sync::OnceLock::new(),#[cfg(test)] boundary:Mutex::new(None)})
    }
    /// Default only for fixtures that drive production without `run`.
    fn optional(&self)->OptionalPolicy {self.optional.get().copied().unwrap_or(OptionalPolicy::DEFAULT)}
    #[cfg(test)]
    fn boundary(&self,point:&str){if let Some(hook)=self.boundary.lock().unwrap().clone(){hook(point);}}
    fn initial_identities(&self)->Option<Vec<SubscriptionKey>> {
        let r=self.registry.lock().unwrap();
        let mut identities=Vec::new();
        for name in ["haptic","ctl","base"] {
            let entry=r.entries.values().find(|e|e.fact.control.track.as_str()==name && e.sender.is_some())?;
            identities.push(sub(&entry.fact.control));
        }
        Some(identities)
    }
    fn removed(&self,track:Track,incarnation:u64,request:u64) {
        #[cfg(test)] self.boundary("unsubscribe_attempt");
        let mut r=self.registry.lock().unwrap();let at=r.stamp();
        if let Some(entry)=r.entries.get_mut(&(track.clone(),incarnation)) {
            if entry.fact.removed_us.is_none() {
                entry.fact.removed_us=Some(at);entry.sender.take();
                let subscription=sub(&entry.fact.control);
                self.log.emit(at,Row::UnsubscribeObserved{subscription,removed_us:at,production_lock_order:next_order(&mut r.order)});
            }
        } else if r.pending_removed.insert((track.clone(),incarnation),at).is_none() {
            self.log.emit(at,Row::UnsubscribeObserved{subscription:SubscriptionKey{track,incarnation,request:Some(request)},removed_us:at,production_lock_order:next_order(&mut r.order)});
        }
        self.changed.notify_one();
    }
    fn drain_control(&self,r:&mut Registry,at:u64)->Result<()> {
        if !r.entries.values().any(|e|e.fact.control.track.as_str()=="ctl" && e.sender.is_some()) {return Ok(());}
        let records=std::mem::take(&mut r.pending_control);
        for (record,registered_us) in records {
            let phase=if r.phase.as_ref().is_some_and(|p|at>=p.t0_us){Phase::Run}else{Phase::Warmup};
            let Registry{entries,order,..}=r;
            for entry in entries.values_mut().filter(|e|e.fact.control.track.as_str()=="ctl" && e.sender.is_some()) {
                let frame=entry.ctl_next[pi(phase)];entry.ctl_next[pi(phase)]+=1;
                let object=ObjectKey{subscription:sub(&entry.fact.control),phase,frame};
                let generated=crate::now_us();let bytes=encode_control(&record,phase,frame,generated)?;
                self.log.emit(generated,Row::Production{object:object.clone(),reference_us:registered_us,expiry_us:None,
                    production:Production::Produced{bytes_including_header:bytes.len() as u64},production_lock_order:next_order(order)});
                entry.sender.as_mut().unwrap().send(metadata(&object,registered_us,self.optional()),Bytes::from(bytes),PublicationHold::None)?;
            }
        }
        Ok(())
    }
    async fn accept(self:&Arc<Self>,mut subscribed:Subscribed)->Result<impl std::future::Future<Output=Result<(),SessionError>>+Send+'static> {
        let track:Track=subscribed.info.track_name.to_string_lossy().parse()?;
        ensure!(tracks(self.config.arm).contains(&track),"track outside arm");
        let incarnation={
            let mut r=self.registry.lock().unwrap();
            ensure!(!r.closed,"publisher production ended");
            r.incarnations.observe(track.clone(),&subscribed.info.params,&self.config.session)?
        };
        let key=SubscriptionKey{track:track.clone(),incarnation,request:Some(subscribed.info.id)};
        self.log.emit(crate::now_us(),Row::SubscriptionObserved{subscription:key});
        let weak=Arc::downgrade(self);let removed_track=track.clone();let request=subscribed.info.id;
        let callback=Arc::new(move|| {if let Some(engine)=weak.upgrade(){engine.removed(removed_track.clone(),incarnation,request);}});
        let (sender,receiver)=subscribed.accept_publication(class(&track),incarnation,self.log.clone(),callback).await?;
        {
            let mut r=self.registry.lock().unwrap();let at=r.stamp();
            if !r.pending_removed.contains_key(&(track.clone(),incarnation)) {
            let record=r.activate(&self.config.session,subscribed.info.id,incarnation,track,at,Some(sender))?;
            self.log.emit(at,Row::ActivationRegistered{control:record.clone(),registered_us:at,production_lock_order:next_order(&mut r.order)});
            self.drain_control(&mut r,at)?;
            #[cfg(test)] self.boundary("activated");
            r.last_event_us=crate::now_us();
            }
        }
        self.changed.notify_one();
        Ok(async move{subscribed.serve_publication(receiver).await})
    }
    fn produce(&self,phase:Phase,index:u64,haptic:bool)->Result<()> {
        #[cfg(test)] self.boundary("production_attempt");
        let mut r=self.registry.lock().unwrap();let start=r.stamp();
        let timing=r.phase.as_ref().context("no phase")?;
        let at=reference(timing,phase,index,haptic);
        if !haptic {
            let eligible=r.entries.values().filter(|e|{
                let c=&e.fact.control;
                let own_index=if c.track.as_str()=="haptic" {index*3}else{index};
                Self::entry_eligible(e,phase,own_index,at)
            }).map(|e|e.fact.clone()).collect();
            self.log.emit(start,Row::PublisherSnapshot{phase,frame:index,reference_us:at,eligible,complete:true,production_lock_order:next_order(&mut r.order)});
            // Shared reference: one census, then both anchors under this same
            // guard. No activation/removal can split the two productions.
            self.produce_locked(&mut r,phase,index*3,true,start,at)?;
        }
        self.produce_locked(&mut r,phase,index,haptic,start,at)?;
        r.last_event_us=crate::now_us();
        Ok(())
    }
    fn produce_locked(&self,r:&mut Registry,phase:Phase,index:u64,haptic:bool,start:u64,at:u64)->Result<()> {
        if haptic {ensure!(r.next_ticks[pi(phase)]==index,"tick skipped");r.next_ticks[pi(phase)]+=1;}
        else {ensure!(r.next_frames[pi(phase)]==index,"frame skipped");r.next_frames[pi(phase)]+=1;}
        let late=start.saturating_sub(at);
        self.log.emit(start,Row::FrameClockLateness{phase,frame:index,reference_us:at,production_start_us:start,late_us:late,over_5ms:late>5000,haptic_tick:haptic});
        let Registry{entries,order,..}=r;
        for entry in entries.values_mut() {
            let track=&entry.fact.control.track;
            if (track.as_str()=="haptic")!=haptic || track.as_str()=="ctl" || !Self::entry_eligible(entry,phase,index,at) {continue;}
            let object=ObjectKey{subscription:sub(&entry.fact.control),phase,frame:index};
            let (expiry_us,sent)=derive_object(&object,at,&self.optional)?;
            if entry.sender.is_none() {
                self.log.emit(crate::now_us(),Row::Production{object,reference_us:at,expiry_us,production:Production::Absent{reason:"subscription removed before delayed production".into()},production_lock_order:next_order(order)});
                continue;
            }
            let payload=self.content.payload(track,index)?;
            let generated=crate::now_us();let bytes=encode_media(track,phase,index,generated,&payload)?;
            let hold=self.config.withhold.iter().find(|w|w.track==*track && w.phase==phase && w.frame==index)
                .map_or(PublicationHold::None,|w|PublicationHold::At(w.stage));
            self.log.emit(generated,Row::Production{object:object.clone(),reference_us:at,expiry_us,
                production:Production::Produced{bytes_including_header:bytes.len() as u64},production_lock_order:next_order(order)});
            entry.sender.as_mut().unwrap().send(sent,Bytes::from(bytes),hold)?;
        }
        Ok(())
    }
    fn entry_eligible(entry:&Entry,phase:Phase,index:u64,at:u64)->bool { Registry::eligible(entry,phase,index,at) }
    async fn clock(&self,timing:&PhaseFile)->Result<()> {
        for (phase,count) in [(Phase::Warmup,WARMUP_FRAMES),(Phase::Run,SCORED_FRAMES)] {
            let start=if phase==Phase::Warmup{timing.warmup_start_us}else{timing.t0_us};
            sleep_until(start).await;
            self.log.emit(crate::now_us(),Row::Lifecycle{point:if phase==Phase::Warmup{LifecyclePoint::Warmup}else{LifecyclePoint::RunStart},effective_us:start,identities:Vec::new()});
            let(mut frame,mut tick)=(0,0);
            while frame<count || tick<count*3 {
                let ft=if frame<count {reference(timing,phase,frame,false)}else{u64::MAX};
                let ht=if tick<count*3 {reference(timing,phase,tick,true)}else{u64::MAX};
                sleep_until(ft.min(ht)).await;
                // A visual slot and its haptic anchor share one locked tick;
                // transport class priorities are unchanged.
                if ht==ft {self.produce(phase,frame,false)?;frame+=1;tick+=1;}
                else if ht<ft {self.produce(phase,tick,true)?;tick+=1;}
                else {anyhow::bail!("visual slot has no shared haptic anchor");}
            }
        }
        Ok(())
    }
    /// In-process engines and fixtures: no pair is carried, nothing is compared.
    pub async fn run(self:&Arc<Self>,publisher:Publisher,stopped:StopWatch)->Result<u64> {self.run_expecting(publisher,stopped,None).await}
    /// `expected`: the pair the endpoint binary validated from its command line.
    pub async fn run_expecting(self:&Arc<Self>,mut publisher:Publisher,mut stopped:StopWatch,expected:Option<OptionalPolicy>)->Result<u64> {
        // The pair bound by the binary (the default when none was bound) is
        // frozen before any subscription is served; rows and sent metadata use it.
        // A carried pair that differs from it ends the run here (pa-fp r3).
        freeze_and_compare_optional(&self.optional,&publisher.publication_session(),expected)?;
        let log=self.log.clone();
        publisher.observe_request_allocations(Arc::new(move|o| {
            if o.exhausted {log.error();}
            log.emit(crate::now_us(),Row::RequestAllocation{direction:Direction::PublisherToReceiver,request:o.request,
                uses_including_setup:o.uses,exhausted:o.exhausted,purpose:"session allocator, including namespace and retries".into()});
        }))?;
        let namespace=publisher.publish_namespace_open(TrackNamespace::from_utf8_path(&self.config.session))?;
        let (end,end_rx)=watch::channel(false);let engine=self.clone();
        let accept_task=tokio::spawn(async move{
            let result=async {
            let mut children=JoinSet::new();let mut tasks=HashMap::new();let mut end_rx=end_rx;
            loop {
                tokio::select! {
                    biased;
                    _=end_rx.changed()=>break,
                    result=children.join_next_with_id(),if !children.is_empty()=>{
                        record_forwarder_join(&engine.log,&mut tasks,result.unwrap());
                    },
                    subscription=namespace.subscribed()=>match subscription {
                        Ok(Some(subscription))=>{let request=subscription.info.id;match tokio::select! {
                            biased;
                            _=end_rx.changed()=>break,
                            result=engine.accept(subscription)=>result,
                        } {
                            Ok(forward)=>{let handle=children.spawn(forward);tasks.insert(handle.id(),request);},
                            Err(error)=>{if !matches!(error.downcast_ref::<SessionError>(),Some(SessionError::Serve(ServeError::Cancel))){engine.log.error();}},
                        }},
                        Ok(None)=>break,
                        Err(_)=>{
                            // The peer may release the namespace at the same
                            // agreed 40.5 s boundary as this engine's drain.
                            if !engine.registry.lock().unwrap().phase.as_ref().is_some_and(|p|
                                crate::now_us()>=p.t0_us+RELEASE_OFFSET_US){engine.log.error();}
                            break;
                        },
                    },
                }
            }
            children.abort_all();
            while let Some(result)=children.join_next_with_id().await {
                record_forwarder_join(&engine.log,&mut tasks,result);
            }
            assert!(tasks.is_empty());
            Ok::<(),anyhow::Error>(())
            }.await;
            AcceptorExit {finished_us:crate::now_us(),result}
        });
        let work=async {
            let identities=tokio::time::timeout(self.config.setup_timeout,async {
                loop {let notified=self.changed.notified();if let Some(ids)=self.initial_identities(){break ids;} notified.await;}
            }).await.context("initial subscriptions not ready")?;
            self.log.emit(crate::now_us(),Row::Lifecycle{point:LifecyclePoint::InitialIdentitiesEstablished,effective_us:crate::now_us(),identities});
            println!("{}",serde_json::json!({"event":"ready","session":self.config.session,"initial_identities":true}));
            let timing=tokio::time::timeout(self.config.setup_timeout,async {
                loop {
                    if self.config.phase_path.exists(){return PhaseFile::read(&self.config.phase_path,&self.config);}
                    tokio::time::sleep(Duration::from_millis(10)).await;
                }
            }).await.context("no phase file")??;
            if self.config.process_watchdog {
                *self.completion.lock().unwrap()=Some(super::finalization::Finalization::arm(
                    &self.config.session,timing.t0_us+FINAL_OFFSET_US));
            }
            self.log.open(Row::Opening{source_commit:self.config.source_commit.clone(),catalogue_sha256:self.content.catalogue_sha256.clone(),
                pose_sha256:self.config.pose_sha256.clone(),t0_us:timing.t0_us,arm:self.config.arm,host_clock_id:self.config.host_clock_id.clone(),
                clock:"CLOCK_MONOTONIC".into(),max_request_id:MAX_REQUEST_ID,policies:EnginePolicies::clarification4()})?;
            self.registry.lock().unwrap().phase=Some(timing.clone());
            self.clock(&timing).await?;
            sleep_until(timing.t0_us+40_000_000).await;
            {let mut r=self.registry.lock().unwrap();r.closed=true;for entry in r.entries.values_mut(){entry.sender.take();}}
            self.log.emit(crate::now_us(),Row::Lifecycle{point:LifecyclePoint::DecisionsStopped,effective_us:timing.t0_us+40_000_000,identities:Vec::new()});
            sleep_until(timing.t0_us+HORIZON_OFFSET_US).await;
            self.log.emit(crate::now_us(),Row::Lifecycle{point:LifecyclePoint::ScoringFrozen,effective_us:timing.t0_us+HORIZON_OFFSET_US,identities:Vec::new()});
            sleep_until(timing.t0_us+RELEASE_OFFSET_US).await;
            self.log.emit(crate::now_us(),Row::Lifecycle{point:LifecyclePoint::TransportReleased,effective_us:timing.t0_us+RELEASE_OFFSET_US,identities:Vec::new()});
            Ok::<u64,anyhow::Error>(timing.t0_us+HORIZON_OFFSET_US)
        };
        let result=finish_publisher_work(work,accept_task,&mut stopped,end,&self.log,
            ||self.release_instant_us(),
            ||{let mut r=self.registry.lock().unwrap();r.closed=true;for entry in r.entries.values_mut(){entry.sender.take();}}).await;
        let balance=publisher.publication_session().balance();
        if result.is_err() || balance.outstanding_bytes!=0 || balance.waiters!=0 || balance.streams!=0 {self.log.error();}
        self.log.emit(crate::now_us(),Row::ChargeBalance{admitted_bytes:balance.admitted_bytes,released_bytes:balance.released_bytes,
            outstanding_bytes:balance.outstanding_bytes,waiters:balance.waiters,streams:balance.streams});
        result
    }
    /// Test support for `e2e_tile_pub`'s socket-free tests only (pa-fp r3; no
    /// caller outside `#[cfg(test)]` code). Without a connection: what
    /// `run_expecting` does before serving (`freeze_and_compare_optional` on
    /// `session` with `expected`), the registry activation `accept` performs
    /// after its subscription handshake for each (track, request, incarnation,
    /// sender) at `at` (`None`: removed before production), then one real
    /// `produce_locked` of visual frame `index` of `phase` at planned reference
    /// `at`, under the production lock.
    #[doc(hidden)]
    pub fn produce_once_for_test(&self,session:&moq_transport::session::PublicationSession,expected:Option<OptionalPolicy>,
        activations:Vec<(Track,u64,u64,Option<PublicationSender>)>,phase:Phase,index:u64,at:u64)->Result<()> {
        freeze_and_compare_optional(&self.optional,session,expected)?;
        let mut r=self.registry.lock().unwrap();
        for (track,request,incarnation,sender) in activations {r.activate(&self.config.session,request,incarnation,track,at,sender)?;}
        let start=r.stamp();
        self.produce_locked(&mut r,phase,index,false,start,at)
    }
    pub fn final_deadline_us(&self)->Option<u64> {self.registry.lock().unwrap().phase.as_ref().map(|p|p.t0_us+FINAL_OFFSET_US)}
    pub fn release_instant_us(&self)->Option<u64> {self.registry.lock().unwrap().phase.as_ref().map(|p|p.t0_us+RELEASE_OFFSET_US)}
    pub fn finish_process(&self,clean:bool,errors:u64)->! {
        if let Some(completion)=self.completion.lock().unwrap().as_ref(){completion.finish_and_exit(clean,errors);}
        super::finalization::Finalization::failed_before_phase(&self.config.session,errors)
    }
}
#[derive(Debug)]
struct AcceptorExit {finished_us:u64,result:Result<()>}

fn record_acceptor_end(log:&PublisherLog,joined:std::result::Result<AcceptorExit,tokio::task::JoinError>,release:Option<u64>)->Result<()> {
    log.emit(crate::now_us(),Row::TaskJoin {task:"subscription acceptor".into(),forced:false,
        outcome:if joined.is_ok(){JoinOutcome::Completed}else{JoinOutcome::Panicked}});
    if matches!(&joined,Ok(exit) if exit.result.is_ok() && release.is_some_and(|r|exit.finished_us>=r)){return Ok(());}
    log.error();anyhow::bail!("accept task ended early or abnormally: {joined:?}")
}

async fn finish_publisher_work(work:impl std::future::Future<Output=Result<u64>>,
    mut accept_task:tokio::task::JoinHandle<AcceptorExit>,stopped:&mut StopWatch,
    end:watch::Sender<bool>,log:&PublisherLog,release:impl Fn()->Option<u64>,cleanup:impl Fn())->Result<u64> {
    tokio::pin!(work);
    let mut accept_joined=false;
    let mut stop_open=true;
    let mut result=loop {
        // A ready work/join branch cannot conceal an earlier observed stop.
        if let Err(error)=stopped.borrow_and_update().check(release()){log.error();break Err(error);}
        tokio::select! {
            biased;
            result=&mut work=>break result,
            result=&mut accept_task,if !accept_joined=>{
                accept_joined=true;
                if let Err(error)=record_acceptor_end(log,result,release()){break Err(error);}
                // Keep polling both work and stop after a normal acceptor end.
            },
            changed=stopped.changed(),if stop_open=>{stop_open=changed.is_ok();},
        }
    };
    cleanup();let _=end.send(true);
    if !accept_joined {
        let joined=accept_task.await;
        if let Err(error)=record_acceptor_end(log,joined,release()){result=Err(error);}
    }
    // Includes a stop recorded during the winning work poll or cleanup/join.
    if let Err(error)=stopped.borrow().check(release()){log.error();result=Err(error);}
    result
}

#[cfg(test)]
mod release_tests {
    use super::*;
    use std::sync::atomic::{AtomicBool,Ordering};
    #[tokio::test]
    async fn acceptor_release_uses_its_finish_time_in_both_poll_orders() {
        let mut failures=Vec::new();
        for stamp in [999,1000,1001] {for work_first in [false,true] {for normal in [false,true] {
            let path=PathBuf::from("/home/yjlee/Skew_offsync/work_20261201/w_e2e_pkg_d_clar13")
                .join(format!("release_{}_{}.jsonl",std::process::id(),crate::now_us()));
            let log=PublisherLog::create(&path,"release-order").unwrap();
            log.open(Row::Opening {source_commit:"a".repeat(40),catalogue_sha256:"b".repeat(64),pose_sha256:"c".repeat(64),
                t0_us:1,arm:Arm::W,host_clock_id:"synthetic".into(),clock:"CLOCK_MONOTONIC".into(),max_request_id:16384,
                policies:EnginePolicies::clarification4()}).unwrap();
            let accept=tokio::spawn(async move{AcceptorExit {finished_us:stamp,result:if normal{Ok(())}else{Err(anyhow::anyhow!("abnormal acceptor"))}}});
            while !accept.is_finished(){tokio::task::yield_now().await;}
            let finished=AtomicBool::new(false);
            let work=async {
                if !work_first {tokio::time::sleep(Duration::from_millis(5)).await;}
                finished.store(true,Ordering::SeqCst);Ok(900)
            };
            let (_stop,mut stopped)=stop::channel();let (end,_end_rx)=watch::channel(false);
            let result=finish_publisher_work(work,accept,&mut stopped,end,&log,||Some(1000),||{}).await;
            let expected=normal && stamp>=1000;
            let clean=log.close(900,true).unwrap();
            if result.is_ok()!=expected || clean!=expected || expected && !finished.load(Ordering::SeqCst) {
                failures.push(format!("stamp={stamp}, work_first={work_first}, normal={normal}: result={result:?}, clean={clean}"));
            }
        }}}
        assert!(failures.is_empty(),"release classification: {failures:?}");
    }
}
#[cfg(test)]
mod concurrency_tests;
#[cfg(test)]
mod frozen_fixture;
#[cfg(test)]
mod frozen_tests;
#[cfg(test)]
mod policy_tests;
pub async fn sleep_until(target:u64) {
    loop {let now=crate::now_us();if now>=target{return;}tokio::time::sleep(Duration::from_micros(target-now)).await;}
}

#[cfg(test)]
mod tests {
    use super::*;
    fn timeline()->PhaseFile {PhaseFile{schema:"tile-probe-phase-v1".into(),batch_id:"test".into(),run_id:"test".into(),
        topology:"direct".into(),arm:"T".into(),frames:1200,created_us:0,warmup_start_us:1_000_000,t0_us:4_000_000}}
    #[test]
    fn activation_reserves_nominal_eligibility_across_phase_and_late_clock() {
        let mut r=Registry{phase:Some(timeline()),..Default::default()};
        let base:Track="base".parse().unwrap();let tile:Track="t0-v8".parse().unwrap();let haptic:Track="haptic".parse().unwrap();
        assert_eq!(r.reserve(&tile,0),Some((Phase::Run,0))); // base-only warmup
        assert_eq!(r.reserve(&base,4_000_000),Some((Phase::Run,0)));
        // Clock still has old work to do: do not announce an ineligible old slot.
        assert_eq!(r.reserve(&base,4_000_001),Some((Phase::Run,1)));
        assert_eq!(r.reserve(&haptic,4_033_333),Some((Phase::Run,3)));
        r.next_frames[1]=10;
        assert_eq!(r.reserve(&base,4_000_000),Some((Phase::Run,10)));
        r.next_frames[1]=1200;assert_eq!(r.reserve(&base,44_000_000),None);
    }
    #[test]
    fn activation_and_concurrent_production_share_one_atomic_boundary() {
        for attempt in 0..128 {
            let mut registry=Registry{phase:Some(timeline()),..Default::default()};
            registry.next_frames=[90,10];registry.next_ticks=[270,30];
            let shared=Arc::new(Mutex::new(registry));let barrier=Arc::new(std::sync::Barrier::new(2));
            let reference=reference(&timeline(),Phase::Run,10,false);
            let activation_state=shared.clone();let gate=barrier.clone();
            let activation_thread=std::thread::spawn(move||{
                gate.wait();if attempt%2==0{std::thread::yield_now();}
                let mut r=activation_state.lock().unwrap();
                // Models the production-boundary clock read: an observation
                // after the tick is strictly later, never backdated to ref.
                let observed=reference+u64::from(r.next_frames[1]>10);
                r.activate("test",2,1,"t0-v8".parse().unwrap(),observed,None).unwrap()
            });
            let production_state=shared.clone();
            let production_thread=std::thread::spawn(move||{
                barrier.wait();if attempt%2!=0{std::thread::yield_now();}
                let mut r=production_state.lock().unwrap();
                let eligible=r.entries.values().any(|e|Registry::eligible(e,Phase::Run,10,reference));
                r.next_frames[1]=11;eligible
            });
            let control=activation_thread.join().unwrap();let produced=production_thread.join().unwrap();
            assert_eq!(produced,control.first_frame==10);
            let r=shared.lock().unwrap();
            assert_eq!(r.pending_control.len(),1);assert_eq!(r.pending_control[0].0,control);
            assert!(r.entries.values().all(|e|Registry::eligible(e,Phase::Run,11,reference+33_333)));
            assert!([10,11].contains(&control.first_frame));
        }
    }
}

#[cfg(test)]
mod review_parked_stop {
    use super::*;
    use std::{future::Future,sync::Arc,task::{Context,Poll,Wake,Waker}};
    struct Noop;impl Wake for Noop{fn wake(self:Arc<Self>){}}
    #[tokio::test]
    async fn already_running_publisher_loses_early_stop_after_delayed_poll() {
        let mut failures=Vec::new();
        for session_end in [false,true] {for work_first in [false,true] {
            let path=PathBuf::from("/home/yjlee/Skew_offsync/work_20261201/w_e2e_pkg_d_clar13").join(format!("parked-stop-{}.jsonl",crate::now_us()));
            let log=PublisherLog::create(&path,"parked-stop").unwrap();
            log.open(Row::Opening{source_commit:"a".repeat(40),catalogue_sha256:"b".repeat(64),pose_sha256:"c".repeat(64),t0_us:1,arm:Arm::T,
                host_clock_id:"review-clock".into(),clock:"CLOCK_MONOTONIC".into(),max_request_id:16384,policies:EnginePolicies::clarification4()}).unwrap();
            let release=crate::now_us()+100_000;
            let work=async {sleep_until(release+if work_first{0}else{30_000}).await;Ok(900)};
            let accept=tokio::spawn(async move{sleep_until(release+1_000).await;AcceptorExit{finished_us:crate::now_us(),result:Ok(())}});
            let (stop,mut stopped)=stop::channel();let (end,_rx)=watch::channel(false);
            let mut running=Box::pin(finish_publisher_work(work,accept,&mut stopped,end,&log,||Some(release),||{}));
            let waker=Waker::from(Arc::new(Noop));let mut context=Context::from_waker(&waker);
            assert!(matches!(running.as_mut().poll(&mut context),Poll::Pending));
            let stop_at=crate::now_us();assert!(stop_at<release);
            if session_end {stop.session_finished(&Ok(()));}else{stop.signal("SIGTERM",&Ok(()));}
            // The publisher was already awaiting its release. Delay only its
            // next poll, while its acceptor and timers continue to run.
            sleep_until(release+10_000).await;
            let result=running.await;if result.is_err(){log.error();}
            let clean=log.close(900,true).unwrap();
            if result.is_ok() || clean {failures.push(format!("session_end={session_end}, work_first={work_first}, stop_margin={}, result={result:?}, clean={clean}",release-stop_at));}
        }}
        assert!(failures.is_empty(),"early session/signal stop lost after a delayed poll: {failures:?}");
    }
}

#[cfg(test)]
mod stop_tests;
