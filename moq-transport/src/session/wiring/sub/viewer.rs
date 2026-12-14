use super::*;
use crate::i1::Report;
use bytes::Bytes;
use relay::cyclic;

#[derive(Default)]
pub(super) struct Viewer {
    next:usize,
    active:BTreeMap<u8,u64>,
    history:BTreeMap<u64,Name>,
    sealed:bool,
}

struct Name {
    tier:u8,
    target:usize,
    response:Option<bool>,
    ended:bool,
    // Compact terminal evidence survives removal of the live receiver.
    observed:u64,
    done:Option<(u64,u64)>,
}

#[derive(Debug,Eq,PartialEq)]
pub struct Change {
    pub desired:Vec<u8>,
    pub removed:Vec<u64>,
    pub added:Vec<(u8,u64)>,
}

impl Viewer {
    pub(super) fn names(&self)->BTreeMap<u8,u64>{self.active.clone()}
    fn desired(&self,i:usize,occupied:u16,usable:Option<u16>)->Result<Vec<u8>>{
        let bit=|t:u8|1u16<<((t-1)/2);
        match usable {
            Some(mask) if i>=3 && mask.count_ones()==3=>Ok(cyclic(i).filter(|&t|
                mask&bit(t)!=0 && (occupied&bit(t)!=0 || self.active.contains_key(&t))
            ).collect()),
            Some(_)=>Err(SessionError::RoleViolation),
            None=>Ok(cyclic(i).filter(|&t|occupied&bit(t)!=0).take(8).collect()),
        }
    }
}

impl Subscriber {
    /// Caller supplies the raw usable mask, never the occupied intent S.
    /// Prebind after tick 0 and before PUBLISH 18. No await for a response.
    pub fn sub_decision(&mut self,i:usize,occupied:u16,usable:Option<u16>)->Result<Change>{
        self.change(i,occupied,usable,false)
    }

    /// Ordered teardown, including pending adds.
    pub fn sub_teardown(&mut self)->Result<Change>{
        self.change(419,0,None,true)
    }

    fn change(&mut self,i:usize,occupied:u16,usable:Option<u16>,teardown:bool)->Result<Change>{
        let ids=self.request_id.clone();
        let l=ids.link().ok_or(SessionError::RoleViolation)?;
        let p=l.port(false)?;
        let _dispatch=ids.dispatch()?;
        let mut s=p.state.lock().unwrap();
        if s.viewer.sealed || i>=420 || !teardown && i!=s.viewer.next {
            return Err(SessionError::RoleViolation);
        }
        let desired=s.viewer.desired(i,occupied,usable)?;
        if i==0 && desired.len()!=8{return Err(SessionError::WrongSize);}
        let order=s.stamp(l)?;
        if !teardown && i>0 && order.at_us<=g(l.t0(),i){return Err(SessionError::RoleViolation);}
        let mut diff=Change{desired,removed:vec![],added:vec![]};
        l.event(json!({"kind":"sub_target","target":i,"order":order,"names":diff.desired,"teardown":teardown}));
        s.viewer.sealed=teardown;
        s.viewer.next+=1;
        for t in cyclic(i).filter(|t|!diff.desired.contains(t)){
            if let Some(&id)=s.viewer.active.get(&t) {
                let enqueue=self.sub_send(message::Unsubscribe{id})?;
                s.viewer.active.remove(&t);
                let mut rx=l.rx.lock().unwrap();
                rx.get_mut(&id).ok_or(SessionError::InvalidRequestId)?.life.cancelled=true;
                diff.removed.push(id);
                l.event(json!({"kind":"sub_request","action":"remove","target":i,"tier":t,
                    "id":id,"order":enqueue}));
            }
        }
        for &tier in &diff.desired {
            if s.viewer.active.contains_key(&tier){continue;}
            let track=Arc::new(Track::new(l.namespace(false),wire::media_name(tier)));
            let params=p.start.unwrap().params(i)?;
            let id=self.sub_allocate()?;
            let result=(|| {
                l.bind(id,&track,true,false)?;
                self.sub_send(message::Subscribe{id,track_namespace:track.namespace.clone(),
                    track_name:track.name.clone(),params})
            })();
            let enqueue=result.inspect_err(|_|ids.fail())?;
            s.viewer.active.insert(tier,id);
            s.viewer.history.insert(id,Name{tier,target:i,response:None,ended:false,observed:0,done:None});
            diff.added.push((tier,id));
            l.event(json!({"kind":"sub_request","action":"add","target":i,"tier":tier,
                "id":id,"start":p.start,"order":enqueue}));
        }
        Ok(diff)
    }

    /// Settlement runs after all uni handlers, including validation, have
    /// joined. Keep the compact response history and receipts through seal.
    pub fn sub_retire(&mut self)->Result<usize>{
        let l=self.request_id.link().cloned().ok_or(SessionError::RoleViolation)?;
        let mut s=l.port(false)?.state.lock().unwrap();
        if l.now()<=l.drain || !*l.drained_io.borrow() || !l.active.lock().unwrap().is_empty() ||
            !l.completion.lock().unwrap().is_empty() || s.retired {
            return Err(SessionError::RoleViolation);
        }
        let count=s.viewer.history.len();
        for (&id,entry) in &mut s.viewer.history{
            self.i1_close(id,true)?;
            l.drained(id)?;
            self.i1_retire(id)?;
            let r=l.rx.lock().unwrap().remove(&id).ok_or(SessionError::InvalidRequestId)?;
            entry.observed=r.life.ids.len() as u64;
            let order=l.control_order()?.ok_or(SessionError::Internal)?;
            l.event(json!({"kind":"sub_tombstone","id":id,"target":entry.target,
                "order":order,"observed":entry.observed,"done":entry.done}));
        }
        s.viewer.active.clear();
        s.viewer.sealed=true;
        s.retired=true;
        l.event(json!({"kind":"sub_retire","count":count,"order":s.stamp(&l)?}));
        Ok(count)
    }
}

impl Link {
    pub(in crate::session) fn sub_response(&self,msg:&Message)->Result<()>{
        let _transition=self.decision_guard();
        let mut s=self.port(false)?.state.lock().unwrap();
        let (id,answer,done)=match msg {
            Message::SubscribeOk(m) if m.track_alias==m.id && m.params.delivery_timeout()?.is_none()=>(m.id,Some(true),None),
            Message::RequestError(m)=>(m.id,Some(false),None),
            Message::PublishDone(m)=>(m.id,None,Some((m.stream_count,m.status_code))),
            _=>return Err(SessionError::RoleViolation),
        };
        let retired=s.retired;
        let order=s.stamp(self)?;
        let v=&mut s.viewer;
        let entry=v.history.get_mut(&id).ok_or(SessionError::InvalidRequestId)?;
        if entry.ended || entry.done.is_some() || answer.is_some() && entry.response.is_some(){
            return Err(SessionError::Duplicate);
        }
        if let Some(ok)=answer {entry.response=Some(ok);}
        if done.is_some() || answer==Some(false){
            entry.done=done;
            let observed=if retired {
                entry.observed
            }else{
                let mut rx=self.rx.lock().unwrap();
                let r=rx.get_mut(&id).ok_or(SessionError::InvalidRequestId)?;
                if let Some((n,code))=done {r.life.end(n,code)?;}
                if answer==Some(false){r.life.refused=true;}
                r.life.ids.len() as u64
            };
            entry.observed=observed;
            // More opens than decoded headers require the paired sender ledger.
            if done.is_some_and(|(n,_)|n<observed){
                return Err(SessionError::ProtocolViolation("stream_count".into()));
            }
            if answer==Some(false) && observed!=0{return Err(SessionError::RoleViolation);}
            entry.ended=true;
            if v.active.get(&entry.tier)==Some(&id){v.active.remove(&entry.tier);}
        }
        self.event(json!({"kind":"sub_response","id":id,"tier":entry.tier,"target":entry.target,
            "order":order,"ok":answer,"done":done,"retired":retired,"observed":entry.observed,"active":v.active.get(&entry.tier)==Some(&id)}));
        self.port(false)?.ready.notify_waiters();
        Ok(())
    }

    /// Wait only at the setup barrier, not on dynamic control turns.
    pub async fn sub_setup_ready(&self)->Result<()>{
        let p=self.port(false)?;
        loop {
            let wake=p.ready.notified();
            {
                let s=p.state.lock().unwrap();
                let v=&s.viewer;
                if v.next!=1 || v.active.len()!=8 || !self.live(){return Err(SessionError::RoleViolation);}
                if v.active.values().all(|id|v.history[id].response==Some(true)){return Ok(());}
            }
            tokio::select!{
                _=wake=>{},
                _=Self::wait(&self.draining)=>return Err(SessionError::Internal),
            }
        }
    }

    pub(in crate::session) fn sub_track(&self,id:u64)->Result<Arc<Track>>{
        let s=self.port(false)?.state.lock().unwrap();
        let name=s.viewer.history.get(&id).ok_or(SessionError::InvalidRequestId)?;
        if name.response==Some(false) || s.retired{return Err(SessionError::RoleViolation);}
        self.rx.lock().unwrap().get(&id).map(|r|r.track.clone()).ok_or(SessionError::InvalidRequestId)
    }

    pub(in crate::session) fn sub_validate(&self,id:u64,i:usize,raw:u64,body:&[u8])->Result<()>{
        let s=self.port(false)?.state.lock().unwrap();
        let entry=s.viewer.history.get(&id).ok_or(SessionError::InvalidRequestId)?;
        if entry.response==Some(false) || s.retired{return Err(SessionError::RoleViolation);}
        let tier=entry.tier;
        let length=self.visual_size((i,tier))?;
        let read=self.completion.lock().unwrap().remove(&(raw,0)).ok_or(SessionError::Internal)?;
        let result=wire::Media{t0:self.t0(),tier,index:i,length}.validate(0,0,body,read);
        let validated=self.now();
        self.event(json!({"kind":"sub_validation","id":id,"inc":id+1,"stream":raw,"key":[i,tier],
            "read":read,"validated":validated,"valid":result.is_ok(),"reason":result.err(),
            "target":entry.target,"response":entry.response}));
        self.attested();
        result.map_err(|e|SessionError::ProtocolViolation(e.into()))?;
        Ok(())
    }

    /// Successful application FIFO commit. Serialize W2's local history
    /// callback here. A meter reservation alone confers no availability.
    pub fn i2_report(&self,group:&mut serve::SubgroupWriter,report:Report,commit:impl FnOnce(Order))->Result<()>{
        let mut s=self.i2.get().ok_or(SessionError::RoleViolation)?.state.lock().unwrap();
        let id=self.report_alias();
        let record=report.encode();
        if self.relay || self.viewer!=Some(report.viewer) || report.run!=self.observer.run ||
            report.j!=s.reports || report.j>=self.i2.get().unwrap().count || report.mask.count_ones()!=3 ||
            report.sample_us!=g(self.t0(),report.j) || report.generation_us<report.sample_us ||
            report.generation_us>self.now() || group.group_id!=0 || group.subgroup_id!=0 ||
            group.priority!=0 || group.len()!=report.j || !self.report_writer(group) ||
            group.track.namespace!=self.namespace(true) ||
            group.track.name.as_ref()!=format!("view.v{}",report.viewer).as_bytes() {
            return Err(SessionError::RoleViolation);
        }
        if !self.live(){return Err(serve::ServeError::Cancel.into());}
        self.enqueue_object((id,0,report.j as u64),"report",record.len())?;
        let (write,order)=self.ordered_action(||group.write(Bytes::copy_from_slice(&record)))?;
        write?;
        let order=order.ok_or(SessionError::Internal)?;
        s.reports+=1;
        commit(order);
        self.event(json!({"kind":"sub_fifo","id":id,"ordinal":report.j,"order":order,"bytes":record}));
        Ok(())
    }
}
