//! Direct receiver adapter. All policy and subscription decisions live in controller.
use anyhow::{ensure,Context,Result};
use moq_transport::{coding::TrackNamespace,serve::{Track as MoqTrack,TrackReader,TrackReaderMode,SubgroupReader},
    session::{Subscriber,Subscribe}};
use std::{collections::{BTreeMap,BTreeSet},path::PathBuf,sync::{Arc,atomic::{AtomicU64,Ordering}},time::Duration};
use tokio::{sync::{mpsc,watch},task::JoinSet};
use super::{content::Content,contract::{Arm,Class,Phase,Track,MAX_REQUEST_ID},controller::{Controller,Completion,Input,Link},
    finalization::Finalization,log::*,publisher::{PhaseFile,HORIZON_OFFSET_US,RELEASE_OFFSET_US,FINAL_OFFSET_US,sleep_until},
    publisher_log::PublisherLog,wire::{SubscriptionBinding,decode_control,decode_media}};
use super::setup::{bind_run,BoundPoseReader};
use super::retirement::RetainedRoutes;

type Id=(Track,u64);
#[derive(Clone,Debug)]
pub struct SessionEnd {pub at:u64,pub cause:String}
/// The real session's cause, kept distinct from an application's stop request.
pub fn spawn_receiver_session(session:moq_transport::session::Session,subscriber:Subscriber)
    ->(tokio::task::JoinHandle<std::result::Result<(),moq_transport::session::SessionError>>,watch::Receiver<Option<SessionEnd>>) {
    spawn_receiver_session_observed(session,subscriber,None)
}
/// Optional passive completion capture; the existing SessionEnd timestamp and
/// pending-response dispatch remain in the same order and use the same clock.
pub fn spawn_receiver_session_observed(session:moq_transport::session::Session,subscriber:Subscriber,
    observation:Option<Arc<super::transport_record::SessionTaskObserver>>)
    ->(tokio::task::JoinHandle<std::result::Result<(),moq_transport::session::SessionError>>,watch::Receiver<Option<SessionEnd>>) {
    let (ended,rx)=watch::channel(None);
    let task=tokio::spawn(async move {
        let result=session.run().await;
        let event=SessionEnd {at:crate::now_us(),cause:match &result {Ok(())=>"session ended without a request answer".into(),Err(e)=>e.to_string()}};
        // Record all unresolved causes before waking the owner into clean-up.
        // This opt-in path leaves other transport callers' closure unchanged.
        subscriber.end_pending_responses(event.at,&event.cause);
        if let Some(observation)=observation {observation.completed(event.at,&result);}
        let _=ended.send(Some(event));result
    });
    (task,rx)
}
enum Received {
    Object {subscription:SubscriptionKey,bytes:Vec<u8>,first:u64,last:u64,completed:u64},
    Result {subscription:SubscriptionKey,outcome:RequestOutcome,code:Option<u64>,detail:String},
    Fault(String),
}
pub struct ReceiverConfig {
    pub session:String,pub batch:String,pub arm:Arm,pub fixed:bool,pub phase_path:PathBuf,pub pose_path:PathBuf,
    pub pose_sha256:String,pub source_commit:String,pub host_clock_id:String,pub setup_timeout:Duration,
}
pub struct ReceiverLink {
    subscriber:Subscriber, session:String,content:Arc<Content>,tx:mpsc::Sender<Received>,
    prepared:BTreeMap<Id,(Subscribe,TrackReader)>,live:BTreeMap<Id,ReceiveRoute>,
    retained:RetainedRoutes<Id,ReceiveRoute>,route_error:bool,
    horizon:Arc<AtomicU64>,
    pending_answers:Arc<AtomicU64>,
    tasks:JoinSet<(String,Result<()>)>,log:Arc<PublisherLog>,
}
struct ReceiveRoute {handle:Arc<Subscribe>,stop:watch::Sender<bool>,until:Arc<AtomicU64>}
struct PendingAnswer(Arc<AtomicU64>);
impl Drop for PendingAnswer {fn drop(&mut self){self.0.fetch_sub(1,Ordering::SeqCst);}}
impl ReceiveRoute {
    fn release(&self){self.handle.release_receive_route();let _=self.stop.send(true);}
}
impl Drop for ReceiveRoute {fn drop(&mut self){self.release();}}
impl ReceiverLink {
    fn expire_routes(&mut self,at:u64){drop(self.retained.expire(at));}
    fn stop_receiving(&mut self,at:u64) {
        self.retained.set_horizon(at);self.expire_routes(at);
        for route in self.live.values(){route.release();}
    }
}
impl Link for ReceiverLink {
    fn allocate(&mut self,track:&Track,incarnation:u64)->Result<u64> {
        let (writer,reader)=MoqTrack::new(TrackNamespace::from_utf8_path(&self.session),track.as_str()).produce();
        let handle=self.subscriber.prepare_subscribe_with_params(writer,SubscriptionBinding::encode(&self.session,incarnation)?)?;
        let request=handle.info.id;
        ensure!(self.prepared.insert((track.clone(),incarnation),(handle,reader)).is_none(),"duplicate preparation");
        Ok(request)
    }
    fn subscribe(&mut self,_at:u64,key:&SubscriptionKey)->Result<()> {
        let (mut handle,reader)=self.prepared.remove(&(key.track.clone(),key.incarnation)).context("missing prepared subscription")?;
        ensure!(key.request==Some(handle.info.id),"prepared request identity mismatch");
        // The identity already exists. The checked path retains a known enqueue
        // failure for the same waiter, which emits local_error with that identity.
        let _=handle.send_request_checked();
        let (cancel,mut cancelled)=watch::channel(false);
        let handle=Arc::new(handle);
        let until=Arc::new(AtomicU64::new(u64::MAX));let horizon=self.horizon.clone();
        self.live.insert((key.track.clone(),key.incarnation),ReceiveRoute {handle:handle.clone(),stop:cancel,until:until.clone()});
        let key=key.clone();let tx=self.tx.clone();let content=self.content.clone();let log=self.log.clone();
        self.pending_answers.fetch_add(1,Ordering::SeqCst);
        let pending=PendingAnswer(self.pending_answers.clone());
        self.tasks.spawn(async move {
            let name=format!("subscription {}/{}",key.track,key.incarnation);
            let result=async {
                let Some(answer)=super::request_result::observe(&handle,&mut cancelled,&horizon).await else{return Ok(());};
                let outcome=answer.outcome;
                tx.send(Received::Result {subscription:key.clone(),outcome,code:answer.code,detail:answer.detail}).await.context("receiver event channel closed")?;
                drop(pending);
                if outcome!=RequestOutcome::Accepted{return Ok(());}
                read_track(reader,key,content,tx.clone(),log,cancelled,until,horizon).await
            }.await;
            if let Err(error)=&result {let _=tx.send(Received::Fault(format!("{name}: {error:#}"))).await;}
            (name,result)
        });
        Ok(())
    }
    fn unsubscribe(&mut self,at:u64,key:&SubscriptionKey) {
        self.expire_routes(at);
        let id=(key.track.clone(),key.incarnation);
        if let Some(route)=self.live.remove(&id) {
            route.until.store(at.saturating_add(super::retirement::ROUTE_DRAIN_US),Ordering::SeqCst);
            route.handle.unsubscribe_retain_route();
            if self.retained.retain(id,at,route).is_err(){self.log.error();self.route_error=true;}
            self.expire_routes(at);
        }
    }
}
async fn read_track(reader:TrackReader,key:SubscriptionKey,content:Arc<Content>,tx:mpsc::Sender<Received>,log:Arc<PublisherLog>,mut stopped:watch::Receiver<bool>,until:Arc<AtomicU64>,horizon:Arc<AtomicU64>)->Result<()> {
    if *stopped.borrow(){return Ok(());}
    let mode=tokio::select! {mode=reader.mode()=>match mode {Ok(mode)=>mode,Err(_)=>return Ok(())},_=stopped.changed()=>return Ok(())};
    let TrackReaderMode::Subgroups(mut groups)=mode else {anyhow::bail!("unexpected track mode");};
    let mut tasks=JoinSet::new();
    let mut forced=false;
    loop {
        tokio::select! {
            _=stopped.changed()=>{forced=true;tasks.abort_all();break;},
            joined=tasks.join_next(),if !tasks.is_empty()=>{group_join(&log,joined.unwrap(),false)?;},
            next=groups.next()=>match next {
                Ok(Some(group))=>{
                    ensure!(tasks.len()<128,"receiver subgroup task bound exceeded");
                    let priority=match key.track.class(){Class::Haptic=>0,Class::Control=>1,Class::Base=>2,Class::Enhancement=>3};
                    ensure!(group.priority==priority,"unexpected object priority");
                    let name=format!("group {}/{}/{}",key.track,key.incarnation,group.group_id);
                    let key=key.clone();let content=content.clone();let tx=tx.clone();let until=until.clone();let horizon=horizon.clone();
                    tasks.spawn(async move{(name,read_group(group,key,content,tx,until,horizon).await)});
                },
                Ok(None)|Err(_)=>break,
            }
        }
    }
    while !tasks.is_empty() {
        tokio::select! {
            _=stopped.changed(),if !forced=>{forced=true;tasks.abort_all();},
            joined=tasks.join_next()=>{group_join(&log,joined.unwrap(),forced)?;},
        }
    }
    Ok(())
}
fn group_join(log:&PublisherLog,joined:std::result::Result<(String,Result<()>),tokio::task::JoinError>,forced:bool)->Result<()> {
    match joined {
        Ok((task,result))=>{log.emit(crate::now_us(),Row::TaskJoin {task,forced:false,outcome:JoinOutcome::Completed});result},
        Err(error) if error.is_cancelled() && forced=>{log.emit(crate::now_us(),Row::TaskJoin {task:format!("group task {}",error.id()),forced:true,outcome:JoinOutcome::CancelledAndJoined});Ok(())},
        Err(error)=>{log.error();log.emit(crate::now_us(),Row::TaskJoin {task:format!("group task {}",error.id()),forced,outcome:JoinOutcome::Panicked});Err(error.into())},
    }
}
async fn read_group(mut group:SubgroupReader,key:SubscriptionKey,content:Arc<Content>,tx:mpsc::Sender<Received>,until:Arc<AtomicU64>,horizon:Arc<AtomicU64>)->Result<()> {
    let max=if key.track.as_str()=="ctl"{16_384}else if key.track.as_str()=="haptic"{4096}
        else{(0..300).map(|i|content.catalogue.payload(i,&key.track).unwrap().bytes).max().unwrap()+32} as usize;
    loop {
        let mut object=match group.next().await {Ok(Some(o))=>o,Ok(None)|Err(_)=>return Ok(())};
        let mut bytes=Vec::new();let mut first=None;let mut last=0;
        loop {
            match object.read().await {
                Ok(Some(chunk))=>{
                    let at=crate::now_us();if first.is_none(){first=Some(at);}last=at;
                    ensure!(bytes.len()+chunk.len()<=max,"object exceeds catalogued receive bound");
                    bytes.extend_from_slice(&chunk);
                },
                Ok(None)=>break,
                // An expired/cancelled partial stream supplies no completion.
                // Its terminal evidence belongs to the publisher, not a fabricated loss row.
                Err(_)=>return Ok(()),
            }
        }
        let first=first.context("zero-byte transport object")?;
        let completed=crate::now_us();
        // A late actor wake cannot extend either receive bound. The route map
        // is released on that wake; no bytes completed beyond it become evidence.
        if completed>until.load(Ordering::SeqCst).min(horizon.load(Ordering::SeqCst)){return Ok(());}
        tx.send(Received::Object {subscription:key.clone(),bytes,first,last,completed}).await.context("receiver event channel closed")?;
    }
}

pub struct ReceiverEngine {
    config:ReceiverConfig,content:Arc<Content>,pub log:Arc<PublisherLog>,
    pub finalization:Option<Finalization>,ordinals:BTreeMap<u64,u64>,seen:BTreeSet<(Track,u64,bool,u64)>,
    session_ended:Option<watch::Receiver<Option<SessionEnd>>>,
}
impl ReceiverEngine {
    pub fn new(config:ReceiverConfig,content:Arc<Content>,log:Arc<PublisherLog>)->Self {
        Self {config,content,log,finalization:None,ordinals:BTreeMap::new(),seen:BTreeSet::new(),session_ended:None}
    }
    pub fn observe_session_end(&mut self,ended:watch::Receiver<Option<SessionEnd>>){self.session_ended=Some(ended);}
    async fn check_session_end(&mut self,link:&mut ReceiverLink,controller:&mut Controller,rx:&mut mpsc::Receiver<Received>)->Result<()> {
        if let Some(end)=self.session_ended.as_ref().and_then(|w|w.borrow().clone()) {
            if end.at>=link.horizon.load(Ordering::SeqCst){return Ok(());}
            // Every pending response was captured before the notification.
            // Drain those responses before controller/route shutdown can mark
            // anything local. Already accepted object readers need not finish.
            let mut events=Vec::new();
            tokio::time::timeout(Duration::from_secs(1),async {
                while link.pending_answers.load(Ordering::SeqCst)>0 {
                    tokio::select! {
                        Some(event)=rx.recv()=>events.push(event),
                        _=tokio::time::sleep(Duration::from_millis(1))=>{},
                    }
                }
            }).await.context("session-end result waiters did not settle")?;
            while let Ok(event)=rx.try_recv(){events.push(event);}
            // The attempt is already a transport fault. Preserve every result
            // input even if unrelated object readers also report that fault.
            events.retain(|e|matches!(e,Received::Result {..}));
            self.apply_terminal_results(controller,link,events)?;
            anyhow::bail!("receiver session ended: {}",end.cause);
        }
        Ok(())
    }
    fn apply_terminal_results(&mut self,controller:&mut Controller,link:&mut ReceiverLink,events:Vec<Received>)->Result<()> {
        let at=crate::now_us();
        while controller.next_timer().is_some_and(|t|t<at) {
            controller.process_elapsed_timer(controller.next_timer().unwrap(),link)?;self.flush(controller);
        }
        let inputs=self.decode(at,events)?;
        controller.process_observations(at,inputs,link)?;self.flush(controller);Ok(())
    }
    fn flush(&mut self,controller:&mut Controller) {
        for mut event in controller.drain_rows() {
            // The transport observer counts every allocation. The pure module's
            // parallel fixture counter is not emitted a second time by this adapter.
            if matches!(event.row,Row::RequestAllocation {..}) {continue;}
            if let Row::PreActivationBuffer {arrival_ordinal,..}=&mut event.row {
                *arrival_ordinal=*self.ordinals.get(arrival_ordinal).expect("completion ordinal assigned before buffer row");
            }
            // A delayed wake reconstructs reference/deadline facts without
            // claiming that its CPU work occurred at that nominal instant.
            let observed=crate::now_us();
            let at=match &mut event.row {
                Row::ReceiverSnapshot {..}|Row::ObligationCreated {..}=>observed,
                Row::MatureFrameEvaluation {evaluated_us,..}=>{*evaluated_us=observed;observed},
                _=>event.at,
            };
            let ordinal=self.log.emit_observed(at,event.row);
            self.ordinals.insert(event.ordinal,ordinal);
        }
    }
    fn decode(&mut self,at:u64,events:Vec<Received>)->Result<Vec<Input>> {
        let mut inputs=Vec::new();
        for event in events {match event {
            Received::Fault(error)=>anyhow::bail!("{error}"),
            Received::Result {subscription,outcome,code,detail}=>inputs.push(Input::Result {subscription,outcome,code,detail}),
            Received::Object {subscription,bytes,first,last,completed}=>{
                ensure!(completed<=at,"completion observed in the future");
                let (phase,frame)=if subscription.track.as_str()=="ctl" {
                    let (_,phase,frame,control)=decode_control(&bytes)?;
                    ensure!(control.session==self.config.session,"control session mismatch");
                    inputs.push(Input::ActivationObserved {control,completed_us:completed});(phase,frame)
                }else{
                    let (_,phase,frame,payload)=decode_media(&subscription.track,&bytes)?;
                    let count=if subscription.track.as_str()=="haptic"{3600}else{1200};
                    ensure!(frame<if phase==Phase::Run{count}else{count*3/40},"media phase index outside ledger");
                    ensure!(payload==self.content.payload(&subscription.track,frame)?.as_ref(),"payload differs from catalogue/waveform");
                    (phase,frame)
                };
                ensure!(self.seen.insert((subscription.track.clone(),subscription.incarnation,phase==Phase::Run,frame)),"duplicate complete object identity");
                inputs.push(Input::Completion(Completion {object:ObjectKey {subscription,phase,frame},bytes:bytes.len() as u64,
                    first_us:first,last_us:last,completed_us:completed,valid:true}));
            },
        }}
        Ok(inputs)
    }
    fn phase(&self)->Result<PhaseFile> {
        let p:PhaseFile=serde_json::from_slice(&std::fs::read(&self.config.phase_path)?)?;
        ensure!(p.schema=="tile-probe-phase-v1" && p.batch_id==self.config.batch && p.run_id==self.config.session
            && p.topology=="direct" && p.arm==format!("{:?}",self.config.arm) && p.frames==1200,"phase identity mismatch");
        ensure!(p.t0_us.checked_sub(p.warmup_start_us)==Some(3_000_000)
            && p.warmup_start_us.checked_sub(p.created_us).is_some_and(|v|v>=250_000)
            && crate::now_us()<=p.warmup_start_us && p.t0_us.checked_add(FINAL_OFFSET_US).is_some(),"invalid phase timing");
        Ok(p)
    }
    pub async fn run(&mut self,mut subscriber:Subscriber,mut stopped:watch::Receiver<bool>)->Result<u64> {
        let log=self.log.clone();
        subscriber.observe_request_allocations(Arc::new(move|a|{
            log.emit(crate::now_us(),Row::RequestAllocation {direction:Direction::ReceiverToPublisher,request:a.request,
                uses_including_setup:a.uses,exhausted:a.exhausted,purpose:"session allocator".into()});
            if a.exhausted || a.uses>=4096{log.error();}
        }))?;
        let mut namespace=tokio::time::timeout(self.config.setup_timeout,subscriber.published_namespace()).await?.context("publisher namespace missing")?;
        namespace.ok()?;
        let (tx,mut rx)=mpsc::channel(256);
        let mut link=ReceiverLink {subscriber,session:self.config.session.clone(),content:self.content.clone(),tx,
            prepared:BTreeMap::new(),live:BTreeMap::new(),retained:RetainedRoutes::new(u64::MAX),route_error:false,
            horizon:Arc::new(AtomicU64::new(u64::MAX)),pending_answers:Arc::new(AtomicU64::new(0)),
            tasks:JoinSet::new(),log:self.log.clone()};
        let mut controller=Controller::new_before_phase(self.config.session.clone(),self.config.arm,self.config.fixed,self.content.catalogue.clone())?;
        controller.warmup(crate::now_us(),&mut link)?;self.flush(&mut controller);
        let setup_end=crate::now_us()+self.config.setup_timeout.as_micros() as u64;
        let mut phase:Option<PhaseFile>=None;let mut pose:Option<BoundPoseReader>=None;
        let (mut ready,mut run_started,mut decisions_stopped)=(false,false,false);
        let mut result:Result<u64>=async {
            loop {
                self.check_session_end(&mut link,&mut controller,&mut rx).await?;
                ensure!(!*stopped.borrow(),"receiver stopped before observation horizon");
                let mut events=Vec::new();while let Ok(event)=rx.try_recv(){events.push(event);}
                let now=crate::now_us();
                link.expire_routes(now);
                ensure!(!link.route_error,"retained receive route limit exceeded");
                if let Some(p)=&phase {
                    if now>=p.t0_us+HORIZON_OFFSET_US {
                        link.stop_receiving(p.t0_us+HORIZON_OFFSET_US);
                        while controller.next_timer().is_some_and(|t|t<=p.t0_us+HORIZON_OFFSET_US) {
                            let t=controller.next_timer().unwrap();controller.process_elapsed_timer(t,&mut link)?;self.flush(&mut controller);
                        }
                        let inputs=self.decode(now,events)?;
                        controller.process_observations(now,inputs,&mut link)?;self.flush(&mut controller);
                        self.log.emit(now,Row::Lifecycle {point:LifecyclePoint::ScoringFrozen,effective_us:p.t0_us+HORIZON_OFFSET_US,identities:Vec::new()});
                        return Ok(p.t0_us+HORIZON_OFFSET_US);
                    }
                }else{ensure!(now<=setup_end,"phase agreement timeout");}
                while controller.next_timer().is_some_and(|t|t<now) {
                    let t=controller.next_timer().unwrap();controller.process_elapsed_timer(t,&mut link)?;self.flush(&mut controller);
                }
                // Observation belongs to the single controller actor; byte stamps
                // retain the reader's own times. No completion is backdated.
                let inputs=self.decode(now,events)?;
                controller.process_observations(now,inputs,&mut link)?;self.flush(&mut controller);
                if controller.epoch_pending() {
                    let sample=pose.as_ref().context("pose was not bound during warm-up")?.sample_now().context("pose not available at t0")?;
                    let mut decision_at=crate::now_us();while decision_at<=now{decision_at=crate::now_us();}
                    while controller.next_timer().is_some_and(|t|t<decision_at) {
                        let t=controller.next_timer().unwrap();controller.process_elapsed_timer(t,&mut link)?;self.flush(&mut controller);
                    }
                    controller.process(decision_at,Vec::new(),Some(sample),&mut link)?;self.flush(&mut controller);
                }
                if !ready && controller.initial_ready() {
                    ready=true;
                    self.log.emit(now,Row::Lifecycle {point:LifecyclePoint::InitialIdentitiesEstablished,effective_us:now,identities:controller.live_keys()});
                    println!("{}",serde_json::json!({"event":"ready","session":self.config.session,"initial_identities":true}));
                }
                if ready && phase.is_none() && self.config.phase_path.exists() {
                    let p=self.phase()?;controller.schedule_run(p.t0_us)?;
                    link.retained.set_horizon(p.t0_us+HORIZON_OFFSET_US);
                    link.horizon.store(p.t0_us+HORIZON_OFFSET_US,Ordering::SeqCst);
                    self.finalization=Some(Finalization::arm_receiver(&self.config.session,p.t0_us+FINAL_OFFSET_US));phase=Some(p);
                }
                if let Some(p)=&phase {
                    if pose.is_none() && now>=p.warmup_start_us {
                        let (reader,bound)=bind_run(&self.config.pose_path,p.t0_us)?;
                        ensure!(bound==p.t0_us && reader.bound_t0_us()==bound && reader.sha256()==self.config.pose_sha256,"pose binding/hash mismatch");
                        self.log.open(Row::Opening {source_commit:self.config.source_commit.clone(),catalogue_sha256:self.content.catalogue_sha256.clone(),
                            pose_sha256:reader.sha256().into(),t0_us:reader.bound_t0_us(),arm:self.config.arm,host_clock_id:self.config.host_clock_id.clone(),
                            clock:"CLOCK_MONOTONIC".into(),max_request_id:MAX_REQUEST_ID,policies:EnginePolicies::clarification4()})?;
                        pose=Some(reader);
                        self.log.emit(now,Row::Lifecycle {point:LifecyclePoint::Warmup,effective_us:p.warmup_start_us,identities:controller.live_keys()});
                    }
                    if !run_started && now>=p.t0_us {run_started=true;
                        self.log.emit(now,Row::Lifecycle {point:LifecyclePoint::RunStart,effective_us:p.t0_us,identities:controller.live_keys()});}
                    if !decisions_stopped && now>=p.t0_us+40_000_000 {decisions_stopped=true;
                        self.log.emit(now,Row::Lifecycle {point:LifecyclePoint::DecisionsStopped,effective_us:p.t0_us+40_000_000,identities:Vec::new()});}
                }
                while let Some(joined)=link.tasks.try_join_next() {
                    let (name,result)=joined?;
                    self.log.emit(crate::now_us(),Row::TaskJoin {task:name,forced:false,outcome:JoinOutcome::Completed});result?;
                }
                let mut wake=now+1000;
                if let Some(t)=controller.next_timer(){wake=wake.min(t);}
                if let Some(p)=&phase {for t in [p.warmup_start_us,p.t0_us,p.t0_us+40_000_000,p.t0_us+HORIZON_OFFSET_US]{if t>now{wake=wake.min(t);}}}
                tokio::select! {_=sleep_until(wake)=>{},_=stopped.changed()=>{}}
            }
        }.await;
        if result.is_ok() {sleep_until(phase.as_ref().unwrap().t0_us+RELEASE_OFFSET_US).await;}
        let at=crate::now_us();controller.shutdown(at,&mut link);self.flush(&mut controller);
        link.stop_receiving(at);
        self.log.emit(at,Row::Lifecycle {point:LifecyclePoint::TransportReleased,effective_us:at,identities:Vec::new()});
        let joined=tokio::time::timeout(Duration::from_secs(1),async {
        while let Some(joined)=link.tasks.join_next().await {
            match joined {
                Ok((task,task_result))=>{if task_result.is_err(){self.log.error();}
                    self.log.emit(crate::now_us(),Row::TaskJoin {task,forced:false,outcome:JoinOutcome::Completed});},
                Err(error)=>{let outcome=if error.is_cancelled(){JoinOutcome::CancelledAndJoined}else{self.log.error();JoinOutcome::Panicked};
                    self.log.emit(crate::now_us(),Row::TaskJoin {task:format!("subscription task {}",error.id()),forced:true,outcome});},
            }
        }
        }).await;
        if joined.is_err(){
            self.log.error();link.tasks.abort_all();
            while let Some(joined)=link.tasks.join_next().await {
                self.log.emit(crate::now_us(),Row::TaskJoin {task:format!("late subscription {joined:?}"),forced:true,outcome:JoinOutcome::TimedOut});
            }
        }
        // A dispatcher may already have taken a real peer answer when H or a
        // local cut releases its route. Joining its waiter must not discard the
        // queued evidence, including a contradictory peer refusal after H.
        let mut answers=Vec::new();while let Ok(event)=rx.try_recv(){if matches!(event,Received::Result {..}){answers.push(event);}}
        if !answers.is_empty(){if let Err(error)=self.apply_terminal_results(&mut controller,&mut link,answers){self.log.error();result=Err(error);}}
        if controller.max_live()>40 || controller.allocation_uses()>=4096 {self.log.error();}
        println!("{}",serde_json::json!({"event":"receiver_counts","session":self.config.session,"max_live":controller.max_live(),"max_retained_routes":link.retained.peak(),"requests":controller.allocation_uses()}));
        drop(namespace);result
    }
}

#[cfg(test)]
mod end_tests;
