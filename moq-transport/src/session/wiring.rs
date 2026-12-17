//! Opt-in I1 session. Installed once on the shared request allocator, including
//! both external handles and both IO handles. No process-global "current peer".
use super::*;
mod output;
#[cfg(all(debug_assertions,feature="i2-offline"))]
#[doc(hidden)]
pub mod offline;
pub mod sub;
mod meter;
mod close;
mod interlock;
pub use output::lengths;
use crate::{i1::wire,serve::{Track,TrackReader,TrackReaderMode},coding::Encode};
use serde_json::{json,Value};
use std::{collections::{BTreeMap,BTreeSet},net::SocketAddr,sync::{OnceLock,atomic::{AtomicBool,Ordering}}};
use web_transport::quinn::{self,quinn as raw};

type Result<T> = std::result::Result<T,SessionError>;
// Reserved for cancellation at the inclusive D fence, never a policy reset.
pub(super) const DRAIN_RESET:u32=0x10d;
pub type Sink=Arc<dyn Fn(Value)+Send+Sync>;
pub struct Observer {
    pub run:u64, pub clock:fn()->u64,pub sink:Sink,
    tracks:Mutex<Vec<Arc<Track>>>, identities:Mutex<BTreeSet<(u64,u64)>>, peers:Mutex<BTreeSet<Option<u8>>>,
}
impl Observer {
    pub fn new(run:u64,clock:fn()->u64,sink:Sink)->Arc<Self>{
        raw::ConnectionStats::i1_clock(clock);
        Arc::new(Self{run,clock,sink,tracks:Default::default(),identities:Default::default(),peers:Default::default()})
    }
    fn incarnation(&self,track:&Arc<Track>)->Result<usize>{
        let mut t=self.tracks.lock().unwrap();
        if let Some(i)=t.iter().position(|x|Arc::ptr_eq(x,track)){return Ok(i+1);}
        if t.len()>=512{return Err(SessionError::TooManyRequests);}
        t.push(track.clone());Ok(t.len())
    }
    pub fn link(self:&Arc<Self>,relay:bool,viewer:Option<u8>,peer:SocketAddr,drain:u64)->Result<Arc<Link>> {
        if peer.ip()!=std::net::Ipv4Addr::LOCALHOST || peer.port()==0 || viewer.is_some_and(|v|v>2) ||
           !self.peers.lock().unwrap().insert(viewer){return Err(SessionError::RoleViolation);}
        Ok(Arc::new(Link{
            #[cfg(test)]
            pause_writers:OnceLock::new(),
            serving:OnceLock::new(),dispatch:OnceLock::new(),tasks:Default::default(),barrier:OnceLock::new(),i2:OnceLock::new(),observer:self.clone(),relay,viewer,peer,drain,since:(self.clock)(),counts:Default::default(),interlock:OnceLock::new(),
            session:crate::object_trace::next_session_ordinal(),catalogue:Default::default(),declared:Default::default(),meter:Default::default(),native:OnceLock::new(),
            revoked:AtomicBool::new(false),queue:Default::default(),rx:Default::default(),
            opened:Default::default(),acks:Default::default(), gate:OnceLock::new(),drain_ids:Default::default(),
            local_end:OnceLock::new(),proof:Default::default(),control_read:AtomicBool::new(false),control_write:AtomicBool::new(false),
            tick_fin:OnceLock::new(),finished:Default::default(), completion:Default::default(),active:Default::default(),cursors:Default::default(),draining:tokio::sync::watch::Sender::new(false),
            drained_io:tokio::sync::watch::Sender::new(false),owners_done:tokio::sync::watch::Sender::new(false)}))
    }
}

/// Receiver state survives control cleanup. A cancelled binding stays live until
/// the inclusive inventory fence even when a matching Done arrives.
#[derive(Default)]
pub struct Lifetime {
    pub ids:BTreeSet<u64>, active:BTreeSet<u64>, pub done:Option<(u64,u64)>,
    refused:bool, pub cancelled:bool, pub closed:bool, joined:bool, pub retired:bool,
}
impl Lifetime{
    pub fn begin(&mut self,id:u64)->Result<()>{
        if self.refused{return Err(SessionError::RoleViolation);}
        if self.closed || self.done.is_some_and(|(n,_)|self.ids.len() as u64>=n) || !self.ids.insert(id){return Err(SessionError::Duplicate);}
        self.active.insert(id);Ok(())
    }
    pub fn settle(&mut self,id:u64)->Result<()>{
        if !self.active.remove(&id){return Err(SessionError::Internal);}Ok(())
    }
    pub fn end(&mut self,count:u64,status:u64)->Result<()>{
        if self.done.is_some(){return Err(SessionError::Duplicate);}
        self.done=Some((count,status));
        if count<self.ids.len() as u64 {return Err(SessionError::ProtocolViolation("stream_count".into()));}
        Ok(())
    }
    pub fn can_close(&self,fence:bool)->bool{
        !self.closed && self.active.is_empty() && (fence ||
            !self.cancelled && self.done.is_some_and(|(n,_)|n==self.ids.len() as u64))
    }
    pub fn close(&mut self,fence:bool)->Result<()>{
        if !self.can_close(fence){return Err(SessionError::ProtocolViolation("premature_retirement".into()));}
        self.closed=true; Ok(())
    }
    pub fn join(&mut self)->Result<()>{
        if !self.closed || self.joined{return Err(SessionError::ProtocolViolation("join_before_close".into()));}
        self.joined=true;Ok(())
    }
    pub fn retire(&mut self)->Result<()>{
        if !self.joined || self.retired{return Err(SessionError::ProtocolViolation("premature_retirement".into()));}
        self.retired=true;Ok(())
    }
}
pub(super) struct Receiver{
    pub validated:bool,pub life:Lifetime, pub track:Arc<Track>, pub incarnation:usize, pub report:bool
}
pub struct Link{
    #[cfg(test)]
    pause_writers:OnceLock<tokio::sync::Notify>,
    serving:OnceLock<std::sync::Weak<Link>>,
    dispatch:OnceLock<Arc<Mutex<crate::i1::dispatch::Relay>>>,
    i2:OnceLock<sub::Port>,
    barrier:OnceLock<sub::Barrier>,
    tasks:Mutex<sub::Tasks>,
    pub observer:Arc<Observer>,pub relay:bool,pub viewer:Option<u8>,pub session:u64,
    since:u64,counts:Mutex<(u64,u64)>,interlock:OnceLock<interlock::Binding>,
    catalogue:OnceLock<Arc<crate::i1::fanout::Table>>,
    declared:Mutex<(BTreeSet<crate::i1::gate::Key>,usize)>,
    meter:Mutex<meter::Meter>,
    peer:SocketAddr,pub drain:u64,native:OnceLock<quinn::Session>,revoked:AtomicBool,
    pub(super) queue:Mutex<()>,pub(super) rx:Mutex<BTreeMap<u64,Receiver>>,
    opened:Mutex<BTreeMap<u64,BTreeSet<u64>>>,finished:Mutex<BTreeSet<u64>>,
    pub(super) acks:Mutex<tokio::task::JoinSet<()>>,
    pub(super) gate:OnceLock<Arc<crate::i1::Viewer>>,
    pub(super) completion:Mutex<BTreeMap<(u64,u64),u64>>,
    local_end:OnceLock<u64>,
    proof:close::Proof,
    pub(super) control_read:AtomicBool,
    pub(super) control_write:AtomicBool,
    pub(super) tick_fin:OnceLock<u64>,
    draining:tokio::sync::watch::Sender<bool>,
    drain_ids:Mutex<BTreeSet<u64>>,
    drained_io:tokio::sync::watch::Sender<bool>,
    owners_done:tokio::sync::watch::Sender<bool>,
    cursors:Mutex<BTreeMap<u64,usize>>,
    pub(super) active:Mutex<BTreeSet<u64>>,
}
impl fmt::Debug for Link {
    fn fmt(&self,f:&mut fmt::Formatter)->fmt::Result{f.debug_tuple("I1").field(&self.session).finish()}
}
tokio::task_local! {pub(super) static SETUP: Arc<Link>;}
pub(super) fn before_priority(){
    let _=SETUP.try_with(|_|raw::ConnectionStats::i1_take_priority());
}
pub(super) fn verify_priority()->Result<()>{
    SETUP.try_with(|link|{
        let installed=raw::ConnectionStats::i1_take_priority();
        link.event(json!({"kind":"control_priority","installed":installed}));
        if installed!=Some(CONTROL_STREAM_PRIORITY){return Err(SessionError::RoleViolation);}
        Ok(())
    }).unwrap_or(Ok(()))
}
pub(super) fn setup(stage:&str,side:&str,limit:u64){
    let _=SETUP.try_with(|l|l.event(json!({"kind":"setup","stage":stage,"side":side,"limit":limit,"priority":CONTROL_STREAM_PRIORITY})));
}
impl Link {
    pub fn install_catalogue(&self,table:Arc<crate::i1::fanout::Table>)->Result<()>{
        if table.len()>11816 || table.iter().any(|(&(i,t),&n)| i>=420 || !(1..=32).contains(&t) || !(33..=262144).contains(&n))
            || table.values().sum::<usize>()+264320>96*1024*1024 {return Err(SessionError::WrongSize);}
        if self.catalogue.get().is_some_and(|existing|existing.as_ref()!=table.as_ref()){return Err(SessionError::Duplicate);}
        self.catalogue.get_or_init(||table);
        Ok(())
    }
    pub(super) fn reserve_visual(&self,key:crate::i1::gate::Key,n:usize)->Result<()>{
        if self.catalogue.get().and_then(|t|t.get(&key))!=Some(&n){return Err(SessionError::WrongSize);}
        if let Some(port)=self.serving.get(){
            let port=port.upgrade().ok_or(SessionError::Internal)?;
            port.sub_publish(key,sub::Publish::IngressRegistered)?;
            port.sub_publish(key,sub::Publish::Empty)?;
            port.sub_publish(key,sub::Publish::Visible)?;
        }
        let mut store=self.declared.lock().unwrap();
        if self.dynamic().is_some() && store.0.contains(&key){
            self.event(json!({"kind":"sub_duplicate","key":key,"stage":"header"}));
            return Err(SessionError::Duplicate);
        }
        if store.0.len()>=11816 || store.1+n+264320>96*1024*1024 || !store.0.insert(key){return Err(SessionError::TooManyRequests);}
        store.1+=n;
        self.event(json!({"kind":"declared","key":key,"bytes":n,"total":store.1,"objects":store.0.len()}));
        Ok(())
    }
    pub fn drained(&self,id:u64)->Result<()>{
        let mut map=self.rx.lock().unwrap();
        let r=map.get_mut(&id).ok_or(SessionError::InvalidRequestId)?;
        if !r.life.closed || r.validated {return Err(SessionError::Internal);}
        r.validated=true;
        self.event(json!({"kind":"drained","id":id}));
        Ok(())
    }
    pub fn now(&self)->u64{(self.observer.clock)()}
    pub fn event(&self,mut row:Value){
        row["session"]=json!(self.session);
        row["connection"]=json!(self.viewer.map_or(0,|v|v+1));
        row["peer"]=json!(self.peer.port());
        row["at"]=json!(self.now());
        (self.observer.sink)(row)
    }
    pub fn revoke(&self,cause:&str){
        if self.relay && self.dynamic().is_some(){
            self.revoke_sub(cause);
        }else{
            self.revoke_binding();
            self.event(json!({"kind":"revoke","cause":cause}));
        }
    }
    fn revoke_binding(&self){
        if let Some(binding)=self.interlock.get(){
            if binding.revoke(self).is_err(){
                self.revoked.store(true,Ordering::Release);
                self.event(json!({"kind":"interlock_failure"}));
            }
        }else{self.revoked.store(true,Ordering::Release);}
    }
    pub fn live(&self)->bool{!self.revoked.load(Ordering::Acquire)}
    pub fn native(&self)->Result<&quinn::Session>{self.native.get().ok_or(SessionError::Internal)}
    pub fn attach_gate(&self,gate:Arc<crate::i1::Viewer>)->Result<()>{
        if !self.relay||self.viewer.is_none(){return Err(SessionError::RoleViolation);}
        self.gate.set(gate).map_err(|_|SessionError::Duplicate)
    }
    fn treatment(&self,path:&str,query:Option<&str>,protocol:Option<&str>,cc:&str)->bool{
        path=="/" && query.is_none() && protocol==Some("moqt-16") && cc==if self.relay {"cubic"} else {"bbr"}
    }
    pub async fn establish(self:&Arc<Self>,native:quinn::Session)->Result<(Session,Publisher,Subscriber)> {
        let wt=web_transport::Session::from(native.clone());
        let state=native.congestion_state().into_any();
        let cc=if state.is::<raw::congestion::Bbr>() {"bbr"} else if state.is::<raw::congestion::Cubic>() {"cubic"} else {"unknown"};
        let cfg=SessionConfig{max_request_id:self.request_limit(),data_priority_mapping:DataPriorityMapping::MoqtV2,
            handoff_limit:None,publisher_delivery_timeouts:vec![]};
        self.event(json!({"kind":"connection","path":wt.url().path(),"protocol":wt.protocol(),
            "remote":native.remote_address().to_string(),"cc":cc,"cid":native.stable_id(),
            "mapping":cfg.data_priority_mapping.as_str(),"limiter":cfg.handoff_limit.is_some(),
            "timeouts":cfg.publisher_delivery_timeouts.len()}));
        if native.remote_address()!=self.peer || !self.treatment(wt.url().path(),wt.url().query(),wt.protocol(),cc) {return Err(SessionError::RoleViolation);}
        self.native.set(native).map_err(|_|SessionError::Duplicate)?;
        if !self.i2_meter(){self.sample(self.now(),true)?;}
        let (session,p,s)=SETUP.scope(self.clone(),async{
            if self.relay {
                let (session,p,s)=Session::accept_with_config(wt,None,Transport::WebTransport,cfg).await?;
                Ok((session,p.ok_or(SessionError::Internal)?,s.ok_or(SessionError::Internal)?))
            }else{Session::connect_with_config(wt,None,Transport::WebTransport,cfg).await}
        }).await?;
        session.request_id.attach(self.clone())?;
        Ok((session,p,s))
    }
    pub(super) fn control(&self,stage:&str,msg:&Message){
        match self.control_order(){
            Ok(order)=>self.control_at(stage,msg,order),
            Err(_)=>self.revoke("control_clock"),
        }
    }
    pub(super) fn control_at(&self,stage:&str,msg:&Message,order:Option<sub::Order>){
        // A pre-production terminal can invalidate a ready generation even
        // after the last readback. Revoke under the owner's interlock first.
        let lost_setup=order.is_some_and(|o|if self.request_limit()==8192 {o.at_us<self.drain-17_000_000}else{o.at_us<self.i2_epoch()}) && match msg {
            Message::PublishDone(d)=>self.dynamic().is_none() || d.id<=self.report_alias(),
            Message::RequestError(e)=>self.dynamic().is_none() || e.id<=self.report_alias(),
            Message::Unsubscribe(u)=>self.dynamic().is_none() || u.id<=self.report_alias(),
            _=>false,
        };
        if lost_setup {self.revoke("setup_binding_lost");}
        let mut bytes=Vec::new();
        let ok=msg.encode(&mut bytes).is_ok();
        // Exact draft-16 message bytes, including ID, alias, parameters and reason.
        let hex:String=bytes.iter().map(|b|format!("{b:02x}")).collect();
        let done=if let Message::PublishDone(d)=msg {Some((d.id,d.stream_count,d.status_code))}else{None};
        let mut row=json!({"kind":"control","stage":stage,"name":msg.name(),"hex":hex,"encodable":ok,"done":done});
        if let Some(o)=order {
            row["order"]=json!(o);
            row["request"]=json!(match msg {
                Message::SubscribeOk(x)=>Some(x.id),Message::PublishOk(x)=>Some(x.id),
                Message::RequestOk(x)=>Some(x.id),Message::RequestError(x)=>Some(x.id),
                Message::Unsubscribe(x)=>Some(x.id),Message::PublishDone(x)=>Some(x.id),
                Message::PublishNamespaceDone(x)=>Some(x.id),Message::PublishNamespaceCancel(x)=>Some(x.id),
                Message::RequestsBlocked(x)=>Some(x.max_request_id),
                _=>msg.sequenced_request_id(),
            });
        }
        self.event(row);
        self.setup_control(stage,msg);
        let local=self.sub_control(msg) || self.i2.get().is_some() &&
            matches!(msg,Message::PublishDone(d) if d.status_code==2);
        if !lost_setup && (!ok || !local && matches!(msg,Message::RequestError(_)|Message::Unsubscribe(_)|Message::PublishDone(_)|
            Message::PublishNamespaceDone(_)|Message::PublishNamespaceCancel(_)|Message::GoAway(_))){
            self.revoke(msg.name());
        }
    }
    pub(super) fn check(&self,msg:&Message,incoming:bool)->Result<()>{
        let from_client=self.relay==incoming;
        match msg {
            Message::PublishNamespace(m) if from_client && self.viewer.is_none() && m.id==0 &&
                m.track_namespace==self.namespace(false)=>{},
            Message::Subscribe(m) if self.dynamic().is_some() && m.id!=0=>{
                if !from_client || m.track_namespace!=self.namespace(false){return Err(SessionError::RoleViolation);}
                self.dynamic().unwrap().decode(m)?;
            }
            Message::Subscribe(m)=>{
                let t=wire::tier(m.track_name.as_ref()).map_err(|_|SessionError::RoleViolation)?;
                if self.dynamic().is_some() && t!=0 || from_client!=self.viewer.is_some() || m.id!=t as u64*2+(!from_client as u64) ||
                    m.track_namespace!=self.namespace(false) || !m.params.forward()?.unwrap_or(true)
                    || m.params.delivery_timeout()?.is_some() || m.params.subscription_filter()?.is_some()
                    || m.params.subscriber_priority()?.unwrap_or(128)!=128 ||
                    !matches!(m.params.group_order()?,None|Some(message::GroupOrder::Publisher)){return Err(SessionError::RoleViolation);}
            }
            Message::Publish(m)=>{
                let v=self.viewer.ok_or(SessionError::RoleViolation)?;
                if !from_client || m.id!=self.report_alias() || m.track_alias!=self.report_alias() || m.track_namespace!=self.namespace(true) ||
                    m.track_name.as_ref()!=format!("view.v{v}").as_bytes() || !m.track_extensions.is_empty() ||
                    m.params.forward()?!=Some(true) || m.params.delivery_timeout()?.is_some(){return Err(SessionError::RoleViolation);}
            }
            Message::PublishOk(m) if self.viewer.is_some() && !from_client && m.id==self.report_alias() && m.params.forward()?==Some(true)=>{},
            Message::SubscribeOk(m) if from_client==self.viewer.is_none() && m.id==m.track_alias && (if self.dynamic().is_some(){m.id%2==0 && m.id<=6722 && m.id!=18}else{m.id<=65}) &&
                m.params.delivery_timeout()?.is_none()=>{},
            Message::RequestOk(m) if self.viewer.is_none() && m.id==0 && !from_client=>{},
            Message::Unsubscribe(_) if self.sub_control(msg) && !from_client=>return Err(SessionError::RoleViolation),
            Message::PublishDone(_)|Message::RequestError(_) if self.sub_control(msg) && from_client=>return Err(SessionError::RoleViolation),
            Message::PublishDone(_)|Message::RequestError(_)|Message::Unsubscribe(_)|
            Message::PublishNamespaceDone(_)|Message::PublishNamespaceCancel(_)|Message::RequestsBlocked(_)=>{},
            _=>return Err(SessionError::RoleViolation),
        }
        Ok(())
    }
    pub(super) fn bind(&self,id:u64,track:&Arc<Track>,incoming:bool,report:bool)->Result<()>{
        let inc=if self.i2.get().is_some(){
            let mut history=self.observer.identities.lock().unwrap();
            if history.len()>=16384{return Err(SessionError::TooManyRequests);}
            if !history.insert((self.session,id)){return Err(SessionError::Duplicate);}
            // Nonzero, session-scoped and identical at the two endpoints.
            id as usize+1
        }else{self.observer.incarnation(track)?};
        if incoming {
            let mut rx=self.rx.lock().unwrap();
            if rx.contains_key(&id)||rx.values().any(|r|Arc::ptr_eq(track,&r.track)){return Err(SessionError::Duplicate);}
            rx.insert(id,Receiver{validated:false,track:track.clone(),incarnation:inc,life:Lifetime::default(),report});
        }
        self.setup_binding(id,track,incoming);
        self.event(json!({"kind":"bind","id":id,"inc":inc,"in":incoming,"report":report,"track":track.name.to_string_lossy(),"namespace":track.namespace.to_string()}));
        Ok(())
    }
    pub fn opened(&self,alias:u64,raw:u64,group:u64)->Result<()>{
        let mut all=self.opened.lock().unwrap();
        if raw%4!=if self.relay{3}else{2} || self.finished.lock().unwrap().contains(&alias) ||
          all.values().any(|s|s.contains(&raw)) {return Err(SessionError::Duplicate);}
        all.entry(alias).or_default().insert(raw);
        self.event(json!({"kind":"open","alias":alias,"stream":raw,"group":group}));
        Ok(())
    }
    pub fn finish_binding(&self,alias:u64)->u64{
        let all=self.opened.lock().unwrap();
        self.finished.lock().unwrap().insert(alias);
        let count=all.get(&alias).map_or(0,|s|s.len() as u64);
        drop(all);
        self.cancel_queued(Some(alias));
        self.event(json!({"kind":"fence","alias":alias,"count":count}));
        count
    }
    pub fn lookup(&self,id:u64,raw:u64,track:&Arc<Track>,group:u64)->Result<()>{
        let mut rx=self.rx.lock().unwrap();
        let r=rx.get_mut(&id).ok_or(SessionError::RoleViolation)?;
        if raw%4!=if self.relay{2}else{3} || !Arc::ptr_eq(track,&r.track) || (r.report||track.name.as_ref()==b"tick") &&
           (group!=0 || !r.life.ids.is_empty()) {return Err(SessionError::RoleViolation);}
        r.life.begin(raw)?;
        self.event(json!({"kind":"lookup","alias":id,"stream":raw,"inc":r.incarnation,"group":group,"report":r.report}));
        Ok(())
    }
    pub(super) fn complete(&self,stream:u64,id:u64,read:u64){
        self.counts.lock().unwrap().0+=1;
        self.completion.lock().unwrap().insert((stream,id),read);
        self.event(json!({"kind":"receipt","stream":stream,"object":id,"read":read}));
    }
    pub fn attested(&self){self.counts.lock().unwrap().1+=1;}
    pub fn balances(&self)->[usize;3]{
        let aliases=self.rx.lock().unwrap().values().filter(|r|!r.life.retired).count();
        let readers=self.active.lock().unwrap().len();
        let pending=self.completion.lock().unwrap().len();
        [readers,pending,aliases]
    }
    pub fn receiver_inventory(&self)->Result<()>{
        let rx=self.rx.lock().unwrap();
        let active=self.active.lock().unwrap();
        let pending=self.completion.lock().unwrap();
        let (reads,attested)=*self.counts.lock().unwrap();
        let through=self.now();
        if through<=self.drain || reads!=attested || !pending.is_empty() || !active.is_empty()
            || rx.values().any(|r|!r.life.retired || !r.validated) {return Err(SessionError::Internal);}
        self.event(json!({"kind":"receiver_inventory","clock":"CLOCK_MONOTONIC","through":through,
            "since":self.since,"reads":reads,"attested":attested,"readers":active.len(),
            "validations":pending.len(),"aliases":rx.values().filter(|r|!r.life.retired).count()}));
        Ok(())
    }
    pub fn read_stamp(&self,obj:&crate::serve::SubgroupObject)->Result<(u64,u64,u64)>{
        let (raw,id)=obj.stamp.and_then(|s|s.wire).ok_or(SessionError::Internal)?;
        let at=self.completion.lock().unwrap().remove(&(raw,id)).ok_or(SessionError::Internal)?;
        Ok((raw,id,at))
    }
    pub async fn publish_reports(&self,p:&mut Publisher,reader:TrackReader)->Result<Published>{
        let mut params=KeyValuePairs::default();params.set_forward(true);
        let mut published=p.publish(reader,params).await?;
        published.ok().await?;
        if published.id!=self.report_alias(){return Err(SessionError::InvalidRequestId);}
        Ok(published)
    }
    pub fn accept_reports(&self,mut handle:PublishReceived)->Result<(PublishReceived,TrackReader)>{
        let v=self.viewer.ok_or(SessionError::RoleViolation)?;
        if !self.relay || handle.track_alias()!=self.report_alias() || !handle.initial_forward() ||
           handle.namespace()!=&self.namespace(true) || handle.name().as_ref()!=format!("view.v{v}").as_bytes() {
            return Err(SessionError::RoleViolation);
        }
        let reader=handle.take_reader()?;
        self.bind(self.report_alias(),&reader.info,true,true)?;
        handle.accept(true)?;
        Ok((handle,reader))
    }
    pub async fn pressure_reports(&self,reader:TrackReader,t0:u64,n:usize)->Result<usize>{
        if n!=120{return Err(SessionError::WrongSize);}
        self.drain_reports(reader,t0,n,None).await
    }
    pub async fn drain_reports(&self,reader:TrackReader,t0:u64,n:usize,viewer:Option<&crate::i1::Viewer>)->Result<usize>{
        let v=self.viewer.ok_or(SessionError::RoleViolation)?;
        let mut reports=wire::Reports::new(self.observer.run,v,t0,n).map_err(|_|SessionError::RoleViolation)?;
        let TrackReaderMode::Subgroups(mut groups)=reader.mode().await? else{return Err(SessionError::RoleViolation)};
        let mut group=groups.next().await?.ok_or(SessionError::WrongSize)?;
        let mut count=0;
        while let Some(mut object)=group.next().await?{
            let b=match object.read_all().await{
                Ok(bytes)=>bytes,
                Err(crate::serve::ServeError::Size) if self.report_drain().is_some()=>break,
                Err(e)=>return Err(e.into()),
            };
            let (stream,id,read)=self.read_stamp(&object)?;
            let report=reports.receive(v,id,object.object_id,&b,read).map_err(|e|SessionError::ProtocolViolation(e.into()))?;
            let commit=if let Some(owner)=viewer{
                owner.with(|s|{s.commit(report,||self.now())?;Ok(s.commits()[report.j])}).map_err(|e|SessionError::ProtocolViolation(e.into()))?
            }else if n==120{
                Some(crate::i1::Commit{record:report,seq:count as u64+1,commit_us:self.now(),
                    first_index:report.j+3,first_us:crate::i1::g(t0,report.j+3)})
            }else{None};
            self.attested();
            self.event(json!({"kind":"report","record":report,"commit":commit,"validated":self.now(),"stream":stream}));
            count+=1;
        }
        if groups.next().await?.is_some(){return Err(SessionError::Duplicate);}
        let done=self.rx.lock().unwrap()[&self.report_alias()].life.done;
        let drain_stream=self.report_drain();
        self.event(json!({"kind":"report_suffix","received":count,"expected":n,"done":done,"drain_stream":drain_stream}));
        if let Some((_,code))=done {
            match code {
                2=>{},
                3 if self.rx.lock().unwrap()[&self.report_alias()].life.cancelled=>return Err(SessionError::Serve(crate::serve::ServeError::Cancel)),
                5=>return Err(SessionError::ProtocolViolation("expired".into())),
                18=>return Err(SessionError::ProtocolViolation("invalid content".into())),
                _=>return Err(SessionError::ProtocolViolation(format!("unexpected Done {code}"))),
            }
        }
        if count!=n && drain_stream.is_none() && done.is_none_or(|(_,code)|code==message::PublishDoneCode::TrackEnded as u64) {
            return Err(SessionError::ProtocolViolation("short report stream".into()));
        }
        self.drained(self.report_alias())?;
        Ok(count)
    }
}

pub(super) struct StreamGuard(pub Subscriber,pub u64,pub u64);
impl Drop for StreamGuard {
    fn drop(&mut self){
        let l=self.0.request_id.link().unwrap();
        let settled=l.rx.lock().unwrap().get_mut(&self.1).unwrap().life.settle(self.2);
        if settled.is_err() || self.0.i1_close(self.1,l.now()>l.drain).is_err(){l.revoke("settle_error");}
    }
}
fn error_class(e:&SessionError)->&'static str{
    match e {
        SessionError::RoleViolation|SessionError::ProtocolViolation(_)|SessionError::WrongSize|
        SessionError::Duplicate|SessionError::Decode(_)|SessionError::Encode(_)=>"integrity",
        SessionError::WebTransport(_)|SessionError::Serve(_)=>"transport",
        _=>"unresolved",
    }
}
fn receive_cause(error:&SessionError)->Option<&quinn::SessionError>{
    use web_transport::Error;
    match error {
        SessionError::WebTransport(Error::Session(e) | Error::Read(quinn::ReadError::SessionError(e)))=>Some(e),
        _=>None,
    }
}
fn quinn_cause(e:&raw::ConnectionError)->Value{
    use raw::ConnectionError::*;
    match e {
        ApplicationClosed(c)=>json!({"application":c.error_code.into_inner()}),
        LocallyClosed=>json!("LocallyClosed"), TimedOut=>json!("TimedOut"), Reset=>json!("Reset"),
        ConnectionClosed(_)=>json!("ConnectionClosed"), TransportError(_)=>json!("TransportError"),
        VersionMismatch=>json!("VersionMismatch"), CidsExhausted=>json!("CidsExhausted"),
    }
}
fn wt_cause(e:&quinn::SessionError)->Value{
    use quinn::{SessionError::*,WebTransportError as Wt};
    match e {
        ConnectionError(c)=>quinn_cause(c),
        WebTransportError(Wt::Closed(code,_))=>json!({"capsule":code}),
        WebTransportError(Wt::UnknownSession)=>json!("UnknownSession"),
        WebTransportError(Wt::ReadError(_))=>json!("ReadError"),
        WebTransportError(Wt::WriteError(_))=>json!("WriteError"),
        SendDatagramError(_)=>json!("SendDatagramError"),
    }
}
fn confirmed_close(original:&SessionError,wt:Option<&quinn::SessionError>,
                   raw:Option<raw::ConnectionError>,intent:bool)->bool{
    match wt {
        None | Some(quinn::SessionError::ConnectionError(raw::ConnectionError::LocallyClosed))=>
            original.orderly_receive(raw,intent),
        Some(reason)=>SessionError::from(web_transport::Error::Session(reason.clone())).orderly_receive(raw,intent),
    }
}
struct RawGuard(Arc<Link>,u64,bool);
impl Drop for RawGuard{
    fn drop(&mut self){
        if !self.2 && self.0.abort_unfinished(self.1,"cancel").is_err(){self.0.revoke("raw abort");}
        self.0.active.lock().unwrap().remove(&self.1);
        self.0.event(json!({"kind":if self.2{"rx_end"}else{"rx_aborted"},"stream":self.1}));
    }
}
impl Link{
    pub(super) fn encoded(&self,msg:&Message,ok:bool){
        self.control(if ok {"encoded"}else{"encode_failed"},msg);
        if !ok{self.revoke("encode_failed");}
    }
    fn reserve_reader(&self,count:usize,id:u64)->bool{
        count<16384 && self.active.lock().unwrap().insert(id)
    }
    pub(super) fn raw_progress(&self,id:u64,cursor:usize){
        self.cursors.lock().unwrap().insert(id,cursor);
    }
    /// A dropped subgroup writer alone cannot distinguish FIN from drain.
    pub fn tick_finished(&self,stream:u64)->bool{
        self.tick_fin.get()==Some(&stream)
    }
    // Each shared/viewer client owns exactly one CONNECT send. The relay's
    // WT reader owns the reply, even when the relay joins its IO first.
    fn begin_i2_end(&self,s:&quinn::Session){
        if !self.relay && s.close_reason().is_none(){
            self.local_end.get_or_init(||self.now());
            s.close(0,b"end");
        }
    }
    pub fn local_close_us(&self)->Option<u64>{self.local_end.get().copied()}
    fn idle_receive(&self,kind:&str)->bool{
        let idle=kind=="datagrams" || (kind=="control_in" && !self.control_read.load(Ordering::Acquire));
        idle && self.i2.get().is_some() && *self.draining.borrow() && self.now()>self.drain
    }
    #[cfg(test)]
    fn orderly_idle(&self,kind:&str,error:&SessionError)->bool{
        self.idle_receive(kind) && error.orderly_receive(
            self.native.get().and_then(|s|raw::Connection::close_reason(s)), self.local_close_us().is_some())
    }
    pub fn close_i2_inputs(&self)->Result<()>{
        if !self.i2_meter() || self.now()<=self.drain{return Err(SessionError::RoleViolation);}
        self.signal_drain();
        Ok(())
    }
    fn signal_drain(&self){
        self.draining.send_replace(true);
    }
    pub(super) fn mark_drain(&self,id:u64){
        self.drain_ids.lock().unwrap().insert(id);
    }
    fn report_drain(&self)->Option<u64>{
        let rx=self.rx.lock().unwrap();
        let ids=self.drain_ids.lock().unwrap();
        rx.get(&self.report_alias())?.life.ids.intersection(&ids).next().copied()
    }
    async fn wait(signal:&tokio::sync::watch::Sender<bool>){
        let _=signal.subscribe().wait_for(|v|*v).await;
    }
    pub async fn readers_done(&self){
        Self::wait(&self.drained_io).await;
    }
    pub fn owners_done(&self){self.owners_done.send_replace(true);}
    async fn raw_task(self:Arc<Self>,subscriber:Subscriber,id:u64,reader:impl Into<sub::MediaReader>)->Result<()>{
        let mut reader=reader.into();
        let mut guard=RawGuard(self.clone(),id,false);
        let read=async {
            reader.observe(self.clone());
            for b in super::subscribed::diagnostic_prefix(){
                let bytes=reader.read_chunk(1).await?.ok_or(SessionError::WrongSize)?;
                if bytes.as_ref()!=[b]{return Err(SessionError::RoleViolation);}
            }
            self.event(json!({"kind":"prefix_read","stream":id}));
            subscriber.recv_stream(reader).await
        };
        tokio::pin!(read);
        let (result,drained,peer_reset)=tokio::select!{
            biased;
            _=Self::wait(&self.draining)=>{self.mark_drain(id);(Ok(()),true,false)},
            r=&mut read=>match r{
                Err(SessionError::DrainReset)=>(Ok(()),true,true),
                Err(e) if self.pending_v1_reset(id,&e)=>(Ok(()),false,true),
                Err(e) if self.sub_reset(id,&e)=>{
                    self.event(json!({"kind":"sub_reset","stream":id,"code":sub::SUB_RESET}));
                    (Ok(()),false,true)
                }
                other=>(other,false,false)
            }
        };
        self.abort_unfinished(id,if drained{"drain"}else{"cancel"})?;
        let cursor=self.cursors.lock().unwrap().remove(&id).unwrap_or_default();
        self.event(json!({"kind":"rx_terminal","stream":id,"cursor":cursor,"drain_stop":drained,"peer_reset":peer_reset,
            "class":result.as_ref().err().map(error_class),"error":result.as_ref().err().map(|e|e.to_string())}));
        guard.2=true;
        drop(guard);
        result
    }
    pub(super) async fn receive_streams(self:&Arc<Self>,s:Subscriber)->Result<()>{
        let native=self.native()?;
        let mut tasks=FuturesUnordered::new();
        let mut accepting=true;
        let mut first=None;
        while accepting || !tasks.is_empty(){
            tokio::select!{
                biased;
                _=Self::wait(&self.draining),if accepting=>{
                    accepting=false;
                    if self.i2_meter(){self.i2_accept_stop(self.now(),"drain")?;}
                }
                res=raw::Connection::accept_uni(native),if accepting=>{
                    let Ok(stream)=res else {
                        accepting=false;
                        let closed=native.close_reason().is_some();
                        if closed && self.i2_meter() && self.now()<=self.drain {self.proof.fail();}
                        if self.i2_meter(){self.i2_accept_stop(self.now(),if closed{"closed"}else{"error"})?;}
                        self.revoke("accept failed");
                        // A witnessed connection close is a terminal input.
                        // Keep every child error and collect outstanding readers.
                        if self.i2_meter() && closed {continue;}
                        first.get_or_insert(SessionError::Internal);
                        continue;
                    };
                    let id=u64::from(stream.id());
                    self.i2_raw(id,"accept",self.now(),0,0,"ok")?;
                    self.event(json!({"kind":"raw_accept","stream":id}));
                    if !self.reserve_reader(tasks.len(),id){
                        self.abort_unfinished(id,"cancel")?;
                        if self.i2_meter(){self.i2_accept_stop(self.now(),"error")?;}
                        accepting=false;
                        first.get_or_insert(SessionError::TooManyRequests);
                        continue;
                    }
                    tasks.push(self.clone().raw_task(s.clone(),id,sub::MediaReader::new(self.clone(),stream)));
                }
                Some(result)=tasks.next(),if !tasks.is_empty()=>{
                    if let Err(e)=result{self.revoke("reader error");first.get_or_insert(e);}
                }
            }
        }
        self.drained_io.send_replace(true);
        first.map_or(Ok(()),Err)
    }
}

#[cfg(test)] mod tests;

struct IoGuard(Arc<Link>,&'static str,bool);
impl Drop for IoGuard{
    fn drop(&mut self){
        if !self.2{self.0.event(json!({"kind":"io_end","work":self.1,"cancelled":true}));}
    }
}
fn keep_error(slot:&mut Option<SessionError>,res:Result<()>){
    let error=slot;
    if let Err(e)=res{error.get_or_insert(e);}
}
type IoResult=(&'static str,Result<()>);
// The I2 supervisor owns its IO futures directly. Dropping it synchronously
// destroys even never-polled children before releasing any of their permits.
// The inherited sessions keep the original independently spawned workers.
struct IoSet {
    // Only the idle datagram and control readers can leave a pending EOF.
    pending: Arc<Mutex<Vec<(&'static str,SessionError,bool)>>>,
    rechecked: BTreeMap<&'static str,Value>,
    link:Arc<Link>,
    spawned:tokio::task::JoinSet<IoResult>,
    children:FuturesUnordered<futures::future::BoxFuture<'static,IoResult>>,
    permits:Vec<sub::TaskPermit>,
    started:Vec<&'static str>,
}
impl IoSet {
    fn reserve(l:Arc<Link>)->Result<Self>{
        let mut names=vec!["control_in","control_out","meter","uni","datagrams","timeouts"];
        if l.dynamic().is_some() && l.relay {names.push("sub_output");}
        let permits=names.into_iter().map(|name|l.task_permit(name)).collect::<Result<Vec<_>>>()?;
        Ok(Self{link:l,spawned:Default::default(),children:Default::default(),permits,started:vec![],
            pending:Default::default(),rechecked:Default::default()})
    }
    fn spawn(&mut self,name:&'static str,work:impl std::future::Future<Output=IoResult>+Send+'static){
        if self.link.i2.get().is_some(){
            self.started.push(name);
            self.children.push(Box::pin(work));
        }else{self.spawned.spawn(work);}
    }
    fn start(&mut self,kind:&'static str,work:impl std::future::Future<Output=Result<()>>+Send+'static){
        let link=self.link.clone();
        link.event(json!({"kind":"io_start","work":kind}));
        let guard=IoGuard(link.clone(),kind,false);
        let pending=self.pending.clone();
        self.spawn(kind,async move{
            let mut guard=guard;
            let res=work.await;
            guard.2=true;drop(guard);
            let mut close=Value::Null;
            let mut deferred=false;
            let orderly=res.as_ref().is_err_and(|e|{
                let Some(wt)=receive_cause(e) else{return false};
                let raw=link.native.get().and_then(|s|raw::Connection::close_reason(s));
                let local=link.local_close_us();
                let eligible=link.idle_receive(kind);
                if link.i2.get().is_some(){
                    link.proof.observe(wt,raw.as_ref());
                    if !eligible {link.proof.fail();}
                }
                let ok=eligible && e.orderly_receive(raw.clone(),local.is_some());
                deferred=eligible && !ok && matches!(wt,quinn::SessionError::ConnectionError(raw::ConnectionError::LocallyClosed))
                    && matches!(raw,None|Some(raw::ConnectionError::LocallyClosed));
                if deferred { pending.lock().unwrap().push((kind,e.clone(),local.is_some())); }
                close=json!({"wt":wt_cause(wt),"quinn":raw.as_ref().map(quinn_cause),
                    "local_us":local,"draining":*link.draining.borrow(),"drain_us":link.drain,"pending":deferred});
                ok
            });
            link.event(json!({"kind":"io_end","work":kind,"class":res.as_ref().err().map(error_class),
                "error":res.as_ref().err().map(|e|e.to_string()),"orderly":orderly,"close":close}));
            if deferred { return (kind,Ok(())); }
            (kind,if orderly{Ok(())}else{res})
        });
    }
    async fn join_next(&mut self)->Option<std::result::Result<IoResult,tokio::task::JoinError>>{
        if self.link.i2.get().is_some(){self.children.next().await.map(Ok)}
        else{self.spawned.join_next().await}
    }
    fn recheck(&mut self,error:&mut Option<SessionError>){
        // A teardown initiated after the observation cannot prove that EOF.
        for (work,original,intent) in self.pending.lock().unwrap().drain(..){
            let native=self.link.native.get();
            let wt=native.and_then(|s|s.close_reason());
            let raw=native.and_then(|s|raw::Connection::close_reason(s));
            if let Some(e)=wt.as_ref(){self.link.proof.observe(e,raw.as_ref());}
            let accepted=self.link.proof.confirm(&original,wt.as_ref(),raw.clone(),intent);
            self.rechecked.insert(work,json!({"quinn":raw.as_ref().map(quinn_cause),
                "wt":wt.as_ref().map(wt_cause),"local_us":self.link.local_close_us(),
                "at":self.link.now(),"accepted":accepted}));
            if !accepted { error.get_or_insert(original); }
        }
    }
    fn abort_all(&mut self){
        self.spawned.abort_all();
        self.children.clear();
        for work in self.started.drain(..){
            self.link.event(json!({"kind":"io_join","work":work,"inline":true,"recheck":self.rechecked.remove(work)}));
        }
    }
}
impl Drop for IoSet {
    fn drop(&mut self){
        self.abort_all();
        self.permits.clear();
    }
}
impl Session {
    // IO termination is scoped to this connection. A lost control stream
    // revokes readiness immediately, but cannot discard already readable data.
    pub(super) async fn run_i1(self,l:Arc<Link>)->Result<()>{
        let mut set=IoSet::reserve(l.clone())?;
        set.start("control_in",Self::run_recv(self.recver,self.publisher.clone(),self.subscriber.clone(),self.mlog.clone(),
            self.request_id.clone(),self.pending_requests.clone(),self.trace_session));
        set.start("control_out",Self::run_send(self.sender,self.outgoing,self.mlog.clone(),self.trace_session,self.request_id.clone()));
        if l.dynamic().is_some() && l.relay {
            let output=l.clone();
            set.start("sub_output",async move{output.run_sub_output().await});
        }
        if !l.i2_meter(){
            let meter=l.clone();
            set.start("meter",async move{meter.monitor().await});
        }
        set.start("uni",Self::run_streams(self.webtransport.clone(),self.subscriber.clone(),None));
        set.start("datagrams",Self::run_datagrams(self.webtransport,self.subscriber.clone()));
        set.start("timeouts",Self::run_pending_timeouts(self.publisher,self.subscriber,self.pending_requests));
        let mut error=None;
        let end=tokio::time::sleep(std::time::Duration::from_micros(l.drain.saturating_sub(l.now())+1));
        #[cfg(all(debug_assertions,feature="i2-offline"))]
        let end=async {
            if offline::active(){
                while l.now()<=l.drain{tokio::task::yield_now().await;}
            }else{end.await;}
        };
        tokio::pin!(end);
        loop{
            tokio::select!{
                biased;
                _=&mut end=>break,
                _=Link::wait(&l.draining)=>break,
                event=set.join_next()=>match event{
                    Some(Ok((kind,res)))=>{
                        keep_error(&mut error,res);
                        if l.dynamic().is_some() && l.relay {
                            keep_error(&mut error,l.sub_stop("disconnect"));
                        }
                        l.revoke(kind);
                        if kind=="uni" && l.native()?.close_reason().is_some(){break;}
                    }
                    Some(Err(_))=>{l.revoke("panic");error.get_or_insert(SessionError::Internal);}
                    None=>break
                }
            }
        }
        if let Err(e)=l.sample(l.now(),true){error.get_or_insert(e);}
        // Snapshot before waking blocked writers. Keep both controls live
        // through producer retirement and the last queued Done.
        if l.dynamic().is_some() && l.relay {
            keep_error(&mut error,l.sub_stop("terminal"));
        }
        set.settle(error,#[cfg(test)] None).await
    }
}

#[cfg(test)] mod settle_tests;

impl IoSet {
    async fn settle(self,mut error:Option<SessionError>,#[cfg(test)] timer_first:Option<bool>)->Result<()>{
        let mut set=self;
        let l=set.link.clone();
        l.signal_drain();
        let budget=std::time::Duration::from_micros((l.drain+1_800_000).saturating_sub(l.now()));
        let settle=tokio::time::timeout(budget,async{
            Link::wait(&l.owners_done).await;
            tokio::time::sleep(std::time::Duration::from_millis(100)).await;
        });
        tokio::pin!(settle);
        loop {
            // Exercise both tie orders without depending on Tokio's random start.
            #[cfg(test)]
            if let Some(first)=timer_first {
                let event=if first {
                    tokio::select!{biased;
                        _=&mut settle=>break,
                        Some(event)=set.children.next()=>event,
                    }
                }else{
                    tokio::select!{biased;
                        Some(event)=set.children.next()=>event,
                        _=&mut settle=>break,
                    }
                };
                keep_error(&mut error,event.1);
                continue;
            }
            tokio::select!{
                _=&mut settle=>break,
                Some((_,result))=set.children.next(),if !set.children.is_empty()=>keep_error(&mut error,result),
            }
        }
        if l.i2.get().is_some() && !*l.owners_done.borrow(){
            error.get_or_insert(SessionError::Internal);
        }
        set.recheck(&mut error);
        set.abort_all();
        while let Some(r)=set.join_next().await{
            if let Ok((_,Err(e)))=r{error.get_or_insert(e);continue;}
            if let Err(e)=r{l.event(json!({"kind":"io_join","cancelled":e.is_cancelled(),"id":e.id().to_string()}));}
        }
        drop(set);
        if l.i2.get().is_some() && (l.control_read.load(Ordering::Acquire) || l.control_write.load(Ordering::Acquire)){
            error.get_or_insert(SessionError::WrongSize);
        }
        if l.i2_meter(){keep_error(&mut error,l.i2_ingress_end());}
        l.cancel_queued(None);
        if let Err(e)=l.join_observers().await{error.get_or_insert(e);}
        if !l.i2_meter(){
            if let Err(e)=l.sample(l.now(),true){error.get_or_insert(e);}
        }
        l.event(json!({"kind":"io_stopped","active":l.active.lock().unwrap().len()}));
        error.map_or(Ok(()),Err)
    }
}

#[cfg(test)] mod loopback;
