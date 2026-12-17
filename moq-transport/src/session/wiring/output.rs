//! A fresh native stream per visual and one stream per persistent binding.
//! All physical progress is recorded at the poll that made it.
use super::*;
use crate::{data,serve, i1::gate::{Key,Poll as Stage}};
use std::{future::{poll_fn,Future},pin::Pin,task::Poll};

pub fn framing(alias:u64,group:u64,priority:u8,length:usize,first:bool)->Result<Vec<u8>>{
    let mut b=Vec::new();
    if first{
        data::SubgroupHeader{header_type:data::StreamHeaderType::SubgroupIdExt,track_alias:alias,group_id:group,
            subgroup_id:Some(0),publisher_priority:priority}.encode(&mut b)?;
    }
    wire::object_header(length).encode(&mut b)?;
    Ok(b)
}
pub fn lengths(alias:u64,group:u64,length:usize)->Result<(usize,usize)>{
    Ok((subscribed::diagnostic_prefix().len(),framing(alias,group,1,length,true)?.len()))
}

struct Output{
    totals:super::meter::PollTotals,
    link:Arc<Link>,alias:u64,key:Option<Key>,stream:Option<raw::SendStream>,
    offset:usize,ordinal:u64,waiting:Option<u64>,class:&'static str,group:u64,
}
impl Drop for Output{
    fn drop(&mut self){
        self.summary();
        if let (Some(key),Some(owner))=(self.key,self.link.dispatch.get()){
            let mut gate=owner.lock().unwrap();
            let job=(key,self.alias+1);
            if gate.work(job).is_some() && gate.cancel(job).is_err(){self.link.revoke("dispatch cancellation");}
        }
        if let (Some(key),Some(gate))=(self.key,self.link.gate.get()){
            if gate.with(|s|{
                let g=s.gate();
                if g.get(key)?.job_releases==0 {
                    let now=self.link.now();
                    g.cancel(key,now)?;
                    self.link.event(json!({"kind":"writer_cancel","key":key,"cancel":now,"seq":g.sequence()}));
                }
                Ok(())
            }).is_err(){self.link.revoke("cancel");}
        }
        let _gate=self.link.output_guard();
        let mut meter=self.link.meter.lock().unwrap();
        let key=(self.alias,self.group,self.ordinal);
        if let Some(mut s)=self.stream.take(){
            let order=self.link.control_order().unwrap_or_else(|_|{
                self.link.event(json!({"kind":"sub_clock_error","stage":"Reset"}));
                None
            });
            let issued=order.map_or_else(||self.link.now(),|o|o.at_us);
            let code=if self.link.i2.get().is_some() && issued>self.link.drain {
                DRAIN_RESET
            }else if self.key.is_some() && self.link.relay && self.link.dynamic().is_some()
                && issued<=self.link.drain && self.link.finished.lock().unwrap().contains(&self.alias){
                sub::SUB_RESET
            }else{self.link.reset_code(issued)};
            let reset=s.reset(raw::VarInt::from_u32(code)).is_ok();
            let end=self.link.now();
            self.terminal_span("Reset",order,end,s.id().into(),if reset{"reset"}else{"error"});
            meter.abandon(key,Some(s.id().into()),reset);
            self.link.event(json!({"kind":"reset","stream":u64::from(s.id()),"cursor":self.offset,
                "wait":self.waiting,"object":self.ordinal,"reset":reset,"issued":issued,"code":code}));
        }else if self.ordinal==0{
            meter.abandon(key,None,false);
            self.link.event(json!({"kind":"open_cancel","job":key,"wait":self.waiting}));
        }
        if self.key.is_some() && self.link.i2.get().is_some(){
            let order=self.link.control_order().ok().flatten();
            self.link.event(json!({"kind":"writer_charge","alias":self.alias,"group":self.group,
                "action":"release","order":order}));
        }
    }
}
impl Output {
    fn terminal_span(&self,stage:&str,order:Option<sub::Order>,end:u64,stream:u64,result:&str){
        if let Some(order)=order {
            self.link.event(json!({"kind":"sub_poll_span","stage":stage,"order":order,"end":end,
                "crosses_D":order.at_us<=self.link.drain && end>self.link.drain,
                "stream":stream,"cursor":self.offset,"offered":0,"accepted":0,"result":result,
                "id":self.alias,"key":self.key,"group":self.group,"object":self.ordinal}));
        }
    }

    fn summary(&mut self){
        if self.totals.empty(){return;}
        self.totals.settle(self.link.now());
        self.link.event(json!({"kind":"poll_totals","alias":self.alias,"group":self.group,"object":self.ordinal,
            "stream":self.stream.as_ref().map(|s|u64::from(s.id())),"cursor":self.offset,
            "data":std::mem::take(&mut self.totals)}));
    }
    #[cfg(test)]
    fn poll<T>(&mut self,stage:Stage,offered:usize,op:impl FnOnce(Option<&mut raw::SendStream>)->Poll<Result<(usize,T)>>)->Poll<Result<T>>{
        self.poll_live(stage,offered,None,op)
    }
    fn poll_live<T>(&mut self,stage:Stage,offered:usize,waker:Option<std::task::Waker>,op:impl FnOnce(Option<&mut raw::SendStream>)->Poll<Result<(usize,T)>>)->Poll<Result<T>>{
        self.poll_physical(stage,offered,waker,None,op)
    }
    fn poll_physical<T>(&mut self,stage:Stage,offered:usize,waker:Option<std::task::Waker>,
        acquired:Option<&std::sync::OnceLock<u64>>,
        op:impl FnOnce(Option<&mut raw::SendStream>)->Poll<Result<(usize,T)>>)->Poll<Result<T>>{
        let link=self.link.clone();
        let mut result=Poll::Pending;
        let failed=std::cell::Cell::new(false);
        let mut cursor_fault=false;
        let alias=self.alias;
        let key=self.key;
        let drive=|start,meter:&mut super::meter::Meter,order:Option<sub::Order>|{
            let poll=meter.poll_id();
            let live=link.live() && link.native().is_ok_and(|s|s.close_reason().is_none())
                && self.stream.as_ref().is_none_or(|s|s.priority().is_ok());
            if link.i2.get().is_some() && (!live || start>link.drain){
                failed.set(true);
                result=Poll::Ready(Err(serve::ServeError::Cancel.into()));
                return (0,start);
            }
            #[cfg(test)]
            let hold = alias == 20 && key == Some((147,13)) && stage != Stage::Open
                && sub::tests::meters::stop_at() == Some(self.offset);
            #[cfg(all(not(test),debug_assertions,feature="i2-offline"))]
            let hold = stage!=Stage::Open && super::offline::limit(alias,key)==Some(self.offset);
            #[cfg(all(not(test),not(all(debug_assertions,feature="i2-offline"))))]
            let hold = false;
            let res=if hold { Poll::Pending } else { raw::ConnectionStats::i1_poll(poll,||op(self.stream.as_mut())) };
            let end=link.now();
            let (accepted,state)=match res{
                Poll::Ready(Ok((n,v)))=>{result=Poll::Ready(Ok(v));(n,"positive")},
                Poll::Ready(Err(e))=>{result=Poll::Ready(Err(e));(0,"error")},
                Poll::Pending=>(0,"pending")
            };
            failed.set(state=="error");
            if stage!=Stage::Open{
                self.totals.add(poll,start,end,accepted as u64,state,link.drain);
                let class=match self.class{"visual"=>0,"tick"=>1,_=>2};
                let t=&mut meter.traffic[class];
                t[0]+=u64::from(accepted>0);
                t[1]+=u64::from(state=="pending");
                t[2]+=accepted as u64;
            }
            if accepted>0 && stage==Stage::Application {
                if let Some(stream)=self.stream.as_ref() {
                    let key=(self.alias,self.group,self.ordinal);
                    if let Err(e)=meter.accepted(key,stream.id().into(),self.offset as u64,accepted as u64){
                        result=Poll::Ready(Err(e));
                        cursor_fault=true;
                    }
                }
            }
            if let Some(order)=order {
                link.event(json!({"kind":"sub_poll_span","poll":poll,"id":alias,"key":key,
                    "stage":stage,"order":order,"end":end,"crosses_D":end>link.drain,
                    "cursor":self.offset,"offered":if stage==Stage::Open{0}else{offered},
                    "accepted":if stage==Stage::Open{0}else{accepted},"result":state}));
            }
            link.event(json!({"kind":"poll","poll":poll,"class":self.class,"alias":self.alias,"group":self.group,
                "object":self.ordinal,"stream":self.stream.as_ref().map(|s|u64::from(s.id())),
                "stage":stage,"live":live,"start":start,"end":end,"cursor":self.offset,"offered":offered,
                "accepted":accepted,"result":state,"wait":self.waiting}));
            if state=="pending"{self.waiting.get_or_insert(end);}else{self.waiting=None;}
            if stage!=Stage::Open{self.offset+=accepted;}
            (accepted,end)
        };
        if let Some(key)=key.filter(|_|link.dynamic().is_some() && link.relay) {
            let issued=link.sub_poll(alias,key,waker,|order,meter|drive(order.at_us,meter,Some(order)));
            if let Err(e)=issued{return Poll::Ready(Err(e));}
        }else if let (Some(key),Some(owner))=(key,link.dispatch.get()){
            use crate::i1::dispatch::PollResult;
            let mut issued=false;
            let mut owner=owner.lock().unwrap();
            let result=owner.poll_b((key,alias+1),stage,|_order,_work|{
                issued=true;
                let mut meter=link.meter.lock().unwrap();
                let Ok(Some(order))=link.control_order() else{issued=false;return PollResult::Reset};
                let (n,_)=drive(order.at_us,&mut meter,Some(order));
                if failed.get(){PollResult::Reset}
                else if n==0{PollResult::Pending}
                else if stage==Stage::Open{
                    PollResult::Acquired(acquired.and_then(|c|c.get().copied()).expect("successful raw open"))
                }else{PollResult::Progress(n)}
            },|id|link.acquired_v1(id.0).map_err(|_|"B cancellation"));
            if result.is_err(){return Poll::Ready(Err(SessionError::Internal));}
            if !issued{return Poll::Ready(Err(serve::ServeError::Cancel.into()));}
        }else if let (Some(key),Some(gate))=(self.key,link.gate.get()){
            let issued=gate.with(|s|{
                let mut meter=link.meter.lock().unwrap();
                let start=link.now();
                let gate=s.gate();
                let result=gate.poll(key,stage,start,||drive(start,&mut meter,None));
                if result==Ok(true) && gate.polls.last().is_some_and(|p|p.accepted==0){
                    if let Some(w)=waker {gate.wait_writer(key,&w);}
                }
                if let Some(p)=gate.polls.pop(){
                    link.event(json!({"kind":"gate_poll","data":p}));
                }
                result
            });
            if issued!=Ok(true){return Poll::Ready(Err(SessionError::Serve(serve::ServeError::Cancel)));}
        }else{
            // Serialize dynamic ticks against visual admission before taking
            // the meter. No meter holder can contend for the admission clock.
            let _state=link.output_guard();
            let mut meter=link.meter.lock().unwrap();
            let order=link.control_order()?;
            let start=order.map_or_else(||link.now(),|o|o.at_us);
            if start>link.drain{return Poll::Ready(Err(SessionError::Serve(serve::ServeError::Cancel)));}
            drive(start,&mut meter,order);
        }
        if cursor_fault{link.revoke("cursor");}
        result
    }
    async fn write(&mut self,stage:Stage,mut b:&[u8])->Result<()> {
        while !b.is_empty(){
            #[cfg(test)]
            let offered=if self.alias==20 && self.key==Some((147,13)){
                let n=sub::tests::meters::stop_at().unwrap_or(usize::MAX).saturating_sub(self.offset);
                if n>0{&b[..b.len().min(n)]}else{b}
            }else{b};
            #[cfg(all(not(test),debug_assertions,feature="i2-offline"))]
            let offered=match super::offline::limit(self.alias,self.key){
                Some(limit) if limit>self.offset=>&b[..b.len().min(limit-self.offset)],
                _=>b
            };
            #[cfg(all(not(test),not(all(debug_assertions,feature="i2-offline"))))]
            let offered=b;
            let n=poll_fn(|cx|self.poll_live(stage,offered.len(),Some(cx.waker().clone()),|s|{
                match Pin::new(s.unwrap()).poll_write(cx,offered){
                    Poll::Pending=>Poll::Pending,
                    Poll::Ready(Ok(n)) if n>0=>Poll::Ready(Ok((n,n))),
                    Poll::Ready(Err(raw::WriteError::Stopped(code)))=>Poll::Ready(Err(serve::ServeError::Closed(code.into_inner()).into())),
                    Poll::Ready(Err(e))=>Poll::Ready(Err(SessionError::Serve(serve::ServeError::internal_ctx(e.to_string())))),
                    _=>Poll::Ready(Err(SessionError::WrongSize))
                }
            })).await?;
            b=&b[n..];
        }
        Ok(())
    }
    fn readback(&self,installed:i32)->Result<i32>{
        let out=self;
        let handoff=out.stream.as_ref().unwrap().priority().map_err(|_|SessionError::Internal)?;
        if handoff!=installed{return Err(SessionError::RoleViolation);}
        Ok(handoff)
    }
    fn send_fin(stream:&mut raw::SendStream)->bool{
        let finished=stream.finish().is_ok();
        finished
    }
    fn finish(&mut self,order:Option<sub::Order>)->Result<()>{
        let mut stream=self.stream.take().unwrap();
        let id=u64::from(stream.id());
        let finished=Self::send_fin(&mut stream);
        let end=self.link.now();
        self.terminal_span("Finish",order,end,id,if finished{"finished"}else{"error"});
        self.link.event(json!({"kind":"fin","stream":id,"ok":finished,"cursor":self.offset}));
        let stop=stream.stopped();
        let observer=self.link.observer.clone();
        let session=self.link.session;
        let peer=self.link.peer.port();
        let connection=self.link.viewer.map_or(0,|v|v+1);
        let mut acks=self.link.acks.lock().unwrap();
        while let Some(res)=acks.try_join_next(){res.map_err(|_|SessionError::Internal)?;}
        if acks.len()>=16384{return Err(SessionError::TooManyRequests);}
        let deadline=self.link.drain;
        acks.spawn(async move{
            let now=(observer.clock)();
            let status=if now>deadline {"unobserved_D".into()} else {match tokio::time::timeout(std::time::Duration::from_micros(deadline-now+1),stop).await{
                Ok(Ok(None))=>"ack".into(),Ok(Ok(Some(c)))=>format!("stop:{}",c.into_inner()),
                Ok(Err(e))=>format!("error:{e}"),Err(_)=>"pending_D".into()
            }};
            (observer.sink)(json!({"kind":"stopped","stream":id,"session":session,"connection":connection,
                "peer":peer,"at":(observer.clock)(),"status":status}));
        });
        if !finished{return Err(SessionError::Internal);}
        Ok(())
    }
}
impl Link{
    fn reset_code(&self,issued:u64)->u32{
        if issued>self.drain && *self.draining.borrow(){DRAIN_RESET}else{0x10c}
    }
    pub fn has_observers(&self)->bool{!self.acks.lock().unwrap().is_empty()}
    pub async fn join_observers(&self)->Result<()>{
        let mut tasks=std::mem::take(&mut *self.acks.lock().unwrap());
        let mut failed=false;
        while let Some(result)=tasks.join_next().await{failed|=result.is_err();}
        let active=self.acks.lock().unwrap().len();
        self.event(json!({"kind":"observer_join","active":active,"failed":failed}));
        if failed || active!=0{return Err(SessionError::Internal);}
        Ok(())
    }
    pub(in crate::session) async fn send_group(self:&Arc<Self>,header:data::SubgroupHeader,group:serve::SubgroupReader,
        first:serve::SubgroupObjectReader)->Result<()> {
        let _uni=self.permit("writer",true)?;
        self.until_drain(self.write_group(header,group,first)).await
    }
    async fn until_drain(&self,write:impl Future<Output=Result<()>>)->Result<()>{
        tokio::select!{
            biased;
            _=Self::wait(&self.draining)=>Err(SessionError::Serve(serve::ServeError::Cancel)),
            res=write=>res
        }
    }
    async fn write_group(self:&Arc<Self>,header:data::SubgroupHeader,mut group:serve::SubgroupReader,
        first:serve::SubgroupObjectReader)->Result<()> {
        let alias=header.track_alias;
        let report=self.viewer.is_some() && !self.relay && alias==self.report_alias();
        if report && (group.track.namespace!=self.namespace(true) ||
            group.track.name.as_ref()!=format!("view.v{}",self.viewer.unwrap()).as_bytes()) {
            return Err(SessionError::RoleViolation);
        }
        let tier=if report {0}else{wire::tier(group.track.name.as_ref()).map_err(|_|SessionError::RoleViolation)?};
        let priority=(tier!=0) as u8;
        if group.priority!=priority || group.subgroup_id!=0 || tier==0 && group.group_id!=0 {return Err(SessionError::RoleViolation);}
        let class=if report{"report"}else if tier==0{"tick"}else{"visual"};
        let native=self.native()?;
        // Do not install a second cancellation owner if a queued job was already abandoned.
        if self.relay && tier>0 && self.dynamic().is_some(){
            self.claim_sub(alias,(group.group_id as usize,tier),first.size)?;
        }else{self.begin_output((alias,group.group_id,0),class,first.size,None)?;}
        let mut out=Output{totals:Default::default(),link:self.clone(),alias,stream:None,offset:0,waiting:None,ordinal:0,
            key:(tier>0).then_some((group.group_id as usize,tier)),group:group.group_id,class};
        if tier>0 && self.i2.get().is_some(){
            self.event(json!({"kind":"writer_charge","alias":alias,"group":group.group_id,"size":first.size,
                "action":"acquire","order":self.control_order()?}));
        }
        let open=raw::Connection::open_uni(native);
        tokio::pin!(open);
        let id_group=group.group_id;
        let acquired=std::sync::OnceLock::new();
        let stream=poll_fn(|cx|out.poll_physical(Stage::Open,1,Some(cx.waker().clone()),Some(&acquired),|_|{
            match open.as_mut().poll(cx){
                Poll::Pending=>Poll::Pending,
                Poll::Ready(Err(_))=>Poll::Ready(Err(SessionError::Internal)),
                Poll::Ready(Ok(s))=>{
                    self.opened(alias,u64::from(s.id()),id_group)?;
                    acquired.set(u64::from(s.id())).map_err(|_|SessionError::Internal)?;
                    Poll::Ready(Ok((1,s)))
                }
            }
        })).await?;
        let id=u64::from(stream.id());
        self.meter.lock().unwrap().bind((alias,id_group,0),id)?;
        out.stream=Some(stream);
        let installed=DataPriorityMapping::MoqtV2.to_quinn(priority);
        let stream=out.stream.as_ref().unwrap();
        stream.set_priority(installed).map_err(|_|SessionError::Internal)?;
        let actual=stream.priority().map_err(|_|SessionError::Internal)?;
        self.event(json!({"kind":"priority","stream":id,"installed":actual,"wire":priority,"permit":false,"expiry":false}));
        if installed!=actual{return Err(SessionError::RoleViolation);}
        self.before_prefix(out.key).await?;
        out.write(Stage::Prefix,&subscribed::diagnostic_prefix()).await?;
        #[cfg(test)]
        if let Some(pause)=self.pause_writers.get().filter(|_|id_group==147){
            if alias==20{
                out.stream.as_ref().unwrap().stopped().await.unwrap();
            }else{pause.notified().await;}
        }
        let mut next=Some(first);
        while let Some(mut obj)=next{
            wire::check_id(obj.object_id,out.ordinal,tier==0).map_err(|_|SessionError::WrongSize)?;
            if out.ordinal!=0{self.begin_output((alias,id_group,out.ordinal),out.class,obj.size,Some(id))?;}
            #[cfg(all(debug_assertions,feature="i2-offline"))]
            if report && self.viewer==Some(0) {
                while super::offline::DRIVER.get().is_some_and(|p|p.fifo){tokio::task::yield_now().await;}
            }
            let frame=framing(alias,id_group,priority,obj.size,out.ordinal==0)?;
            out.write(Stage::Framing,&frame).await?;
            let mut remain=obj.size;
            while remain>0{
                let chunk=obj.read().await?.ok_or(SessionError::WrongSize)?;
                remain=remain.checked_sub(chunk.len()).ok_or(SessionError::WrongSize)?;
                out.write(Stage::Application,&chunk).await?;
            }
            let handoff=out.readback(installed)?;
            self.event(json!({"kind":"handoff","stream":id,"object":out.ordinal,"priority":handoff,"length":obj.size}));
            if handoff!=installed{return Err(SessionError::RoleViolation);}
            out.summary();
            out.ordinal+=1;
            next=group.next().await?;
        }
        if let Some(key)=out.key.filter(|_|self.dynamic().is_some() && self.relay) {
            self.sub_poll(alias,key,None,|order,_|out.finish(Some(order)))?
        }else{
            let _gate=self.output_guard();
            let _meter=self.meter.lock().unwrap();
            out.finish(self.control_order()?)
        }
    }
}

#[cfg(test)]
mod tests{
    use super::*;
    #[test]
    fn interrupted_spans_and_outstanding_wait(){
        for stage in [Stage::Prefix,Stage::Framing,Stage::Application] {
            let rows=Arc::new(Mutex::new(Vec::new()));
            let sink=rows.clone();
            let l=Observer::new(1,||12,Arc::new(move|r|sink.lock().unwrap().push(r)))
                .link(false,None,"127.0.0.1:47800".parse().unwrap(),100).unwrap();
            let mut out=Output{totals:Default::default(),link:l,alias:1,key:None,stream:None,offset:0,ordinal:0,waiting:None,class:"tick",group:0};
            assert!(out.poll(stage,7,|_|Poll::Ready(Ok((3,())))).is_ready());
            assert!(out.poll::<()>(stage,4,|_|Poll::Pending).is_pending());
            drop(out);
            let rows=rows.lock().unwrap();
            assert_eq!(rows[0]["accepted"],3);assert_eq!(rows[1]["cursor"],3);assert_eq!(rows[1]["result"],"pending");
        }
    }
}
#[cfg(test)]
#[test]
fn disconnect_wakes_pending_writer(){
    use crate::i1::{Viewer,gate::Ingress};
    struct Wake(std::sync::atomic::AtomicBool);
    impl std::task::Wake for Wake{
        fn wake(self:Arc<Self>){self.0.store(true,Ordering::SeqCst);}
    }
    let owner=Arc::new(Viewer::new(1,0,0,vec![1;30]).unwrap());
    let link=Observer::new(1,||1,Arc::new(|_|{})).link(true,Some(0),"127.0.0.1:47802".parse().unwrap(),4000000).unwrap();
    link.attach_gate(owner.clone()).unwrap();
    let key=(0,1);
    let mut data=Ingress::new(key,33).unwrap();
    data.append(&[1;33],1).unwrap();
    data.validate(1,|_|true).unwrap();
    owner.with(|s|{
        let g=s.gate();
        g.register(key,33)?;
        g.freeze(0,1,&[1])?;
        g.ingress(key,1,data.result().unwrap())?;
        g.anchor(0,1)?;
        Ok(())
    }).unwrap();
    let w=Arc::new(Wake(Default::default()));
    let mut out=Output{totals:Default::default(),link,alias:2,key:Some(key),stream:None,
        offset:0,ordinal:0,waiting:None,class:"visual",group:0};
    assert!(out.poll_live::<()>(Stage::Open,1,Some(w.clone().into()),|_|Poll::Pending).is_pending());
    owner.with(|s|s.gate().disconnect(1)).unwrap();
    assert!(w.0.load(Ordering::SeqCst));
    assert!(matches!(out.poll::<()>(Stage::Open,1,|_|panic!("post-cancel poll")),Poll::Ready(Err(_))));
    drop(out);
    owner.with(|s|{assert_eq!(s.gate().get(key)?.job_releases,1);Ok(())}).unwrap();
}

#[test]
fn review_d_crossing_and_drop(){
    use crate::i1::{Viewer,gate::Ingress};
    use std::sync::atomic::{AtomicU64,Ordering};
    static CLOCK:AtomicU64=AtomicU64::new(0);
    const D:u64=4000000;
    for crossing in [true,false]{
        CLOCK.store(1,Ordering::SeqCst);
        let owner=Arc::new(Viewer::new(1,0,0,vec![1;30]).unwrap());
        let link=Observer::new(1,||CLOCK.load(Ordering::SeqCst),Arc::new(|_|{}))
            .link(true,Some(0),"127.0.0.1:47802".parse().unwrap(),D).unwrap();
        link.attach_gate(owner.clone()).unwrap();
        let key=(0,1);
        let mut data=Ingress::new(key,33).unwrap();
        data.append(&[1;33],1).unwrap();
        data.validate(1,|_|true).unwrap();
        owner.with(|s|{
            let g=s.gate();
            g.register(key,33)?;
            g.freeze(0,1,&[1])?;
            g.ingress(key,1,data.result().unwrap())?;
            g.anchor(0,1)?;
            Ok(())
        }).unwrap();
        let mut out=Output{totals:Default::default(),link,alias:2,key:Some(key),stream:None,offset:0,ordinal:0,
            waiting:None,class:"visual",group:0};
        if crossing {
            assert!(matches!(out.poll(Stage::Open,1,|_|Poll::Ready(Ok((1,())))),Poll::Ready(Ok(()))));
            CLOCK.store(D,Ordering::SeqCst);
            assert!(matches!(out.poll(Stage::Prefix,1,|_|{
                CLOCK.store(D+1,Ordering::SeqCst);
                Poll::Ready(Ok((1,())))
            }),Poll::Ready(Ok(()))));
        }else{
            assert!(out.poll::<()>(Stage::Open,1,|_|Poll::Pending).is_pending());
        }
        drop(out);
        owner.with(|s|{
            let g=s.gate();
            if crossing{
                g.advance(D+1)?;
                let c=g.get(key)?;
                assert_eq!((c.prefix,c.at_d.as_ref().unwrap().cursor),(1,0));
            }else{
                let c=g.get(key)?;
                assert_eq!((g.jobs(),c.job_releases,c.cancel),(0,1,Some(1)));
            }
            Ok(())
        }).unwrap();
    }
}

#[tokio::test]
async fn interrupted_native_stream(){
    let (c,s)=super::loopback::endpoints().await;
    let l=Observer::new(1,||12,Arc::new(|_|{})).link(false,None,c.remote_address(),100).unwrap();
    let mut stream=raw::Connection::open_uni(&c).await.unwrap();
    let id=u64::from(stream.id());
    stream.set_priority(7).unwrap();
    stream.write_all(&[42;128]).await.unwrap();
    let mut rx=raw::Connection::accept_uni(&s).await.unwrap();
    l.offer((1,0,0),"tick",208,Some(id)).unwrap();
    let out=Output{totals:Default::default(),link:l.clone(),alias:1,key:None,stream:Some(stream),
        offset:128,ordinal:0,waiting:None,class:"tick",group:0};
    assert!(out.readback(255).is_err());
    drop(out);
    assert_eq!(l.meter.lock().unwrap().pending(&[]).unwrap()[1],[0;5]);
    let mut buf=[0;512];
    let end=tokio::time::timeout(std::time::Duration::from_secs(2),async{
        loop{match rx.read(&mut buf).await {Ok(Some(_))=>continue,other=>break other}}
    }).await.unwrap();
    assert!(matches!(end,Err(raw::ReadError::Reset(code)) if code.into_inner()==0x10c));
    let mut fin=raw::Connection::open_uni(&c).await.unwrap();
    assert!(Output::send_fin(&mut fin));
    assert!(fin.finish().is_err());
}

#[cfg(test)]
#[tokio::test]
async fn lite_blocked_writer(){
    use std::sync::atomic::AtomicU64;
    static NOW:AtomicU64=AtomicU64::new(100);
    let log=Arc::new(Mutex::new(Vec::new()));
    let sink=log.clone();
    let l=Observer::new(1,||NOW.load(Ordering::SeqCst),Arc::new(move|r|sink.lock().unwrap().push(r)))
        .link(true,Some(0),"127.0.0.1:47802".parse().unwrap(),100).unwrap();
    l.offer((2,30,0),"visual",16416,None).unwrap();
    l.begin_output((2,30,0),"visual",16416,None).unwrap();
    let mut out=Output{totals:Default::default(),link:l.clone(),alias:2,key:Some((30,1)),stream:None,
        offset:0,ordinal:0,waiting:None,class:"visual",group:30};
    let write=l.until_drain(async move{
        poll_fn(|cx|out.poll_live::<()>(Stage::Open,1,Some(cx.waker().clone()),|_|{
            NOW.store(101,Ordering::SeqCst);
            Poll::Pending
        })).await
    });
    tokio::pin!(write);
    struct Notified(AtomicBool);
    impl std::task::Wake for Notified {
        fn wake(self:Arc<Self>){self.0.store(true,Ordering::SeqCst);}
    }
    let flag=Arc::new(Notified(AtomicBool::new(false)));
    let waker=std::task::Waker::from(flag.clone());
    let mut cx=std::task::Context::from_waker(&waker);
    assert!(write.as_mut().poll(&mut cx).is_pending());
    l.cancel_queued(None);
    assert_eq!(l.meter.lock().unwrap().pending(&[]).unwrap()[0][0],16416);
    l.signal_drain();
    assert!(flag.0.load(Ordering::SeqCst),"drain explicitly wakes writer");
    assert!(matches!(futures::poll!(&mut write),Poll::Ready(Err(SessionError::Serve(serve::ServeError::Cancel)))),"pending writer drain");
    assert_eq!(l.meter.lock().unwrap().pending(&[]).unwrap()[0],[0;5],"released suffix");
    let log=log.lock().unwrap();
    assert_eq!((&log[0]["kind"],&log[1]["start"],&log[1]["end"]),(&json!("offer"),&json!(100),&json!(101)));
    assert_eq!(log.last().unwrap()["kind"],"open_cancel");
}

#[tokio::test]
async fn unfinished_tick_at_drain(){
    use super::sub::tests::{rows,time,D};
    let (_client,server)=super::loopback::endpoints().await;
    let (tx,log)=super::sub::tests::fixture(sub::Start::LargestObject);
    time(D);
    let stream=raw::Connection::open_uni(&server).await.unwrap();
    let out=Output{totals:Default::default(),link:tx.clone(),alias:0,key:None,stream:Some(stream),
        offset:208,ordinal:1,waiting:None,class:"tick",group:0};
    let write=tx.until_drain(async move{
        std::future::pending::<()>().await;
        drop(out);
        Ok(())
    });
    tokio::pin!(write);
    assert!(futures::poll!(&mut write).is_pending());
    assert!(rows(&log,"reset").is_empty());
    time(D+1);
    tx.signal_drain();
    assert!(write.await.is_err());
    assert_eq!(rows(&log,"reset")[0]["code"],0x10d);
    assert!(rows(&log,"fin").is_empty());
}

#[tokio::test]
async fn staggered_report_drain(){
    use std::sync::atomic::AtomicU64;
    static STAMP:AtomicU64=AtomicU64::new(16_000_000);
    const D:u64=16_000_000;
    tokio::time::timeout(std::time::Duration::from_secs(4),async{
        let (client,server)=super::loopback::endpoints().await;
        let events=Arc::new(Mutex::new(Vec::new()));
        let link=|relay,addr|{
            let rows=events.clone();
            Observer::new(0x0102030405060708,||STAMP.load(Ordering::SeqCst),
                Arc::new(move|r|rows.lock().unwrap().push(r))).link(relay,Some(0),addr,D).unwrap()
        };
        let tx=link(false,client.remote_address());
        let rx=link(true,server.remote_address());
        tx.native.set(client.clone()).unwrap();
        let (mut sub,mut messages)=super::tests::incoming(&rx);
        sub.recv_message(super::tests::publish(0).into()).unwrap();
        let (_handle,reader)=rx.accept_reports(sub.publish_received().await.unwrap()).unwrap();
        messages.pop().await.unwrap();
        let stream=raw::Connection::open_uni(&client).await.unwrap();
        let id=u64::from(stream.id());
        let mut out=Output{totals:Default::default(),link:tx.clone(),alias:66,key:None,stream:Some(stream),
            offset:0,ordinal:0,waiting:None,class:"report",group:0};
        out.write(Stage::Prefix,&subscribed::diagnostic_prefix()).await.unwrap();
        for j in 0..2{
            tx.offer((66,0,j),"report",32,Some(id)).unwrap();
            out.ordinal=j;
            out.write(Stage::Framing,&framing(66,0,0,32,j==0).unwrap()).await.unwrap();
            let payload=super::tests::record(0,j as usize).encode();
            out.write(Stage::Application,&payload[..if j==0{32}else{12}]).await.unwrap();
            if j==0{out.summary();}
        }
        let cursor=out.offset;
        let stream=raw::Connection::accept_uni(&server).await.unwrap();
        assert!(rx.reserve_reader(0,id));
        let raw=tokio::spawn(rx.clone().raw_task(sub.clone(),id,Reader::raw(stream)));
        let reports=tokio::spawn({let rx=rx.clone();async move{rx.pressure_reports(reader,1_000_000,120).await}});
        let write=tx.until_drain(async move{
            poll_fn(|cx|out.poll_live::<()>(Stage::Application,20,Some(cx.waker().clone()),|_|Poll::Pending)).await
        });
        tokio::pin!(write);
        assert!(futures::poll!(&mut write).is_pending());
        while !events.lock().unwrap().iter().any(|x|x["kind"]=="payload" && x["remaining"]==20){
            tokio::task::yield_now().await;
        }
        STAMP.store(D+1,Ordering::SeqCst);
        assert_eq!(tx.reset_code(D+1),0x10c,"unexplained reset stays fatal");
        tx.signal_drain();
        assert_eq!(tx.reset_code(D),0x10c,"inclusive D reset stays fatal");
        assert!(write.await.is_err());
        assert!(raw.await.unwrap().is_ok(),"post-D reset preserved receiver");
        assert!(!*rx.draining.borrow(),"receiver fence still delayed");
        rx.signal_drain();
        assert_eq!(reports.await.unwrap().ok(),Some(1),"short validated suffix");
        sub.i1_retire(66).unwrap();
        rx.receiver_inventory().unwrap();
        tx.join_observers().await.unwrap();
        let rows=events.lock().unwrap();
        assert!(rows.iter().any(|r|r["kind"]=="reset" && r["cursor"]==cursor && r["wait"]==D && r["code"]==0x10d),"drain wire code");
        assert!(rows.iter().any(|r|r["kind"]=="rx_terminal" && r["stream"]==id && r["cursor"]==cursor &&
            r["drain_stop"]==true && r["peer_reset"]==true && r["error"].is_null()),"peer reset terminal");
        assert!(rows.iter().any(|r|r["kind"]=="report_suffix" && r["drain_stream"]==id && r["received"]==1),"suffix evidence");
        for k in ["rx_end","join","retire","report","receiver_inventory","observer_join"]{
            assert_eq!(rows.iter().filter(|r|r["kind"]==k).count(),1,"settled {k}");
        }
        assert_eq!(rx.balances(),[0;3]);
    }).await.unwrap();
}

#[tokio::test]
async fn refuse_unproved_reset(){
    for (wire,stamp) in [(0x10c,101),(0x10d,100),(0x10d,99)]{
        let (client,server)=super::loopback::endpoints().await;
        static STAMP:std::sync::atomic::AtomicU64=std::sync::atomic::AtomicU64::new(0);
        STAMP.store(stamp,Ordering::SeqCst);
        let rx=Observer::new(1,||STAMP.load(Ordering::SeqCst),Arc::new(|_|{}))
            .link(true,Some(0),server.remote_address(),100).unwrap();
        let mut stream=raw::Connection::open_uni(&client).await.unwrap();
        stream.write_all(&[subscribed::diagnostic_prefix()[0]]).await.unwrap();
        let reader=Reader::raw(raw::Connection::accept_uni(&server).await.unwrap());
        let id=u64::from(stream.id());
        let (s,_)=super::tests::incoming(&rx);
        assert!(rx.reserve_reader(0,id));
        stream.reset(raw::VarInt::from_u32(wire)).unwrap();
        let result=rx.clone().raw_task(s,id,reader).await;
        assert!(result.is_err(),"unproved reset rejected");
        assert!(rx.drain_ids.lock().unwrap().is_empty(),"no fabricated drain");
    }
}

#[cfg(test)]
#[tokio::test]
async fn sub_cancel_poll_orders() {
    use sub::tests::{add,complete,fixture,join,rows,time,visible,BASE,D,G};
    struct Wake(AtomicBool);
    impl std::task::Wake for Wake {
        fn wake(self:Arc<Self>){self.0.store(true,Ordering::SeqCst);}
    }
    for phase in 0..6 {
        let (_client,server)=super::loopback::endpoints().await;
        time(G+1);
        let (l,log)=fixture(sub::Start::LargestObject);
        l.native.set(server).unwrap();
        add(&l,20,BASE,147);
        visible(&l,147,BASE);
        join(&l,147);
        complete(&l,147,BASE);
        let work=l.next_work().unwrap().unwrap();
        l.begin_output((20,147,0),"visual",33,None).unwrap();
        let mut out=Output{totals:Default::default(),link:l.clone(),alias:20,key:Some((147,BASE)),
            stream:None,offset:0,ordinal:0,waiting:None,class:"visual",group:147};
        let wake=Arc::new(Wake(false.into()));
        if phase==0 {
            assert!(out.poll_live::<()>(Stage::Open,1,Some(wake.clone().into()),|_|Poll::Pending).is_pending());
        } else {
            let open=raw::Connection::open_uni(l.native().unwrap());
            tokio::pin!(open);
            let stream=poll_fn(|cx|out.poll_live(Stage::Open,1,Some(cx.waker().clone()),|_|{
                let stream=std::task::ready!(open.as_mut().poll(cx)).map_err(|_|SessionError::Internal)?;
                l.opened(20,stream.id().into(),147)?;
                Poll::Ready(Ok((1,stream)))
            })).await.unwrap();
            l.meter.lock().unwrap().bind((20,147,0),stream.id().into()).unwrap();
            out.stream=Some(stream);
            if phase>1 {out.write(Stage::Prefix,&subscribed::diagnostic_prefix()).await.unwrap();}
            if phase>2 {out.write(Stage::Framing,&framing(20,147,1,33,true).unwrap()).await.unwrap();}
            if phase>3 {out.write(Stage::Application,&[1;7]).await.unwrap();}
            if phase==5 {
                time(D);
                // A positive poll begun at D still owns its crossing result.
                let n=poll_fn(|cx|out.poll_live(Stage::Application,1,None,|s|{
                    let n=std::task::ready!(Pin::new(s.unwrap()).poll_write(cx,&[2])).map_err(|_|SessionError::Internal)?;
                    time(D+1);
                    Poll::Ready(Ok((n,n)))
                })).await.unwrap();
                assert_eq!(n,1);
                let span=rows(&log,"sub_poll_span").pop().unwrap();
                assert_eq!(span["crosses_D"],true);
                assert_eq!(span["accepted"],1);
                assert!(matches!(out.poll::<()>(Stage::Application,1,|_|panic!("past D")),Poll::Ready(Err(_))));
                let poll=rows(&log,"poll").pop().unwrap();
                assert_eq!((poll["start"].as_u64(),poll["end"].as_u64(),poll["accepted"].as_u64()),(Some(D),Some(D+1),Some(1)));
            } else {
                let stage=[Stage::Open,Stage::Prefix,Stage::Framing,Stage::Application,Stage::Application][phase];
                assert!(out.poll_live::<()>(stage,1,Some(wake.clone().into()),|_|Poll::Pending).is_pending());
            }
        }
        assert_eq!(l.remove_sub(20).unwrap().stream_count,u64::from(phase!=0));
        if phase!=5 {assert!(wake.0.load(Ordering::SeqCst),"wake on withdrawal");}
        add(&l,22,BASE,147);
        let mut polled=false;
        let denied=out.poll::<()>(if phase>=4{Stage::Application}else{Stage::Open},1,|_|{polled=true;Poll::Pending});
        assert!(!polled && matches!(denied,Poll::Ready(Err(_))),"poll after withdrawal");
        let cursor=out.offset;
        drop(out);
        drop(work);
        assert_eq!(rows(&log,"sub_admission").len(),1,"no second charge");
        assert_eq!(rows(&log,"sub_charge").last().unwrap()["total"],0);
        assert_eq!(rows(&log,"open_cancel").len(),usize::from(phase==0));
        if phase!=0 {
            let reset=rows(&log,"reset").pop().unwrap();
            assert_eq!(reset["cursor"],cursor);
            let span=rows(&log,"sub_poll_span").pop().unwrap();
            assert_eq!(span["stage"],"Reset");
            assert_eq!(span["cursor"],cursor);
            assert!(span["order"]["seq"].as_u64()>rows(&log,"sub_fence")[0]["order"]["seq"].as_u64());
            assert_eq!(reset["code"],if phase==5{DRAIN_RESET}else{sub::SUB_RESET});
            assert!(reset["reset"].as_bool().unwrap());
        }
        assert_eq!(l.meter.lock().unwrap().pending(&[]).unwrap()[0][0],0,"no unsettled writer");
    }
}

#[tokio::test]
async fn revoked_writer_never_invokes_raw(){
    let (_client,server)=super::loopback::endpoints().await;
    let l=Observer::new(1,||18_000_000,Arc::new(|_|{})).link(true,Some(0),server.remote_address(),18_000_000).unwrap();
    l.configure_i2(sub::Profile::Persistent).unwrap();
    l.native.set(server).unwrap();
    let mut out=Output{totals:Default::default(),link:l.clone(),alias:0,key:None,stream:None,
        offset:0,ordinal:0,waiting:None,class:"tick",group:0};
    let mut invoked=false;
    l.revoke("test");
    let result=out.poll::<()>(Stage::Open,1,|_|{invoked=true;Poll::Pending});
    assert!(!invoked && matches!(result,Poll::Ready(Err(_))),"revoked raw poll");
}

#[tokio::test]
async fn terminal_source_clock(){
    use sub::tests::{add,complete,join,rows,visible,BASE,D,G};
    use std::cell::Cell;
    thread_local! {
        static NOW:Cell<u64>=const{Cell::new(G+1)};
        static STEP:Cell<u64>=const{Cell::new(0)};
    }
    fn clock()->u64{
        let at=NOW.get();
        NOW.set(at+STEP.get());
        at
    }
    for finish in [false,true]{
        for crossing in [false,true]{
            NOW.set(G+1);
            STEP.set(0);
            let (_client,server)=super::loopback::endpoints().await;
            let log=Arc::new(Mutex::new(Vec::new()));
            let sink=log.clone();
            let l=Observer::new(5,clock,Arc::new(move|e|{
                if matches!(e["kind"].as_str(),Some("fin"|"reset"|"sub_poll_span")){
                    STEP.set(0);
                    NOW.set(D+90);
                }
                sink.lock().unwrap().push(e);
            })).link(true,Some(0),server.remote_address(),D).unwrap();
            l.configure_i2(sub::Profile::Sub(sub::Start::LargestObject)).unwrap();
            l.native.set(server).unwrap();
            l.install_catalogue(Arc::new([((147,BASE),33)].into())).unwrap();
            add(&l,20,BASE,147);
            visible(&l,147,BASE);
            join(&l,147);
            complete(&l,147,BASE);
            let work=l.next_work().unwrap().unwrap();
            let stream=raw::Connection::open_uni(l.native().unwrap()).await.unwrap();
            let id=u64::from(stream.id());
            l.opened(20,id,147).unwrap();
            l.begin_output((20,147,0),"visual",33,Some(id)).unwrap();
            let mut out=Output{totals:Default::default(),link:l.clone(),alias:20,key:Some((147,BASE)),
                stream:Some(stream),offset:7,ordinal:0,waiting:None,class:"visual",group:147};
            if !finish{l.remove_sub(20).unwrap();}
            NOW.set(D);
            STEP.set(u64::from(crossing));
            if finish{
                l.sub_poll(20,(147,BASE),None,|order,_|out.finish(Some(order))).unwrap().unwrap();
            }
            drop(out);
            STEP.set(0);
            drop(work);
            let span=rows(&log,"sub_poll_span").pop().unwrap();
            assert_eq!(span["stage"],if finish{"Finish"}else{"Reset"});
            assert_eq!(span["result"],if finish{"finished"}else{"reset"});
            assert_eq!(span["stream"],id);
            assert_eq!(span["order"]["at_us"],D);
            assert_eq!(span["end"],D+u64::from(crossing));
            assert_eq!(span["crosses_D"],crossing);
            assert_eq!(span["cursor"],7);
            assert_eq!(NOW.get(),D+90);
            l.join_observers().await.unwrap();
        }
    }
}

#[cfg(test)]
#[tokio::test]
async fn tick_waits_for_meter_inside_admission() {
    use std::sync::atomic::AtomicU64;
    use sub::tests::D;
    static CLOCK:AtomicU64=AtomicU64::new(D);
    let (_client,server)=super::loopback::endpoints().await;
    let link=Observer::new(1,||CLOCK.load(Ordering::SeqCst),Arc::new(|_|{}))
        .link(true,Some(0),server.remote_address(),D).unwrap();
    link.configure_i2(sub::Profile::Sub(sub::Start::LargestObject)).unwrap();
    link.native.set(server).unwrap();
    let meter=link.meter.lock().unwrap();
    let peer=link.clone();
    let writer=std::thread::spawn(move ||{
        let mut out=Output{totals:Default::default(),link:peer,alias:0,key:None,stream:None,
            offset:0,ordinal:0,waiting:None,class:"tick",group:0};
        let mut called=false;
        let result=out.poll::<()>(Stage::Open,1,|_|{called=true;Poll::Pending});
        !called && matches!(result,Poll::Ready(Err(_)))
    });
    let limit=std::time::Instant::now()+std::time::Duration::from_secs(2);
    while !link.admission_busy() && std::time::Instant::now()<limit {std::thread::yield_now();}
    let guarded=link.admission_busy();
    CLOCK.store(D+1,Ordering::SeqCst);
    drop(meter);
    let denied=writer.join().unwrap();
    assert!(guarded,"tick took meter before admission guard");
    assert!(denied,"tick did not recheck D after meter wait");
}

#[cfg(test)]
#[tokio::test]
async fn persistent_visual_permission_after_meter_wait() {
    use crate::i1::dispatch as d;
    use std::sync::atomic::AtomicU64;
    const T:u64=20_000_000;
    const D:u64=T+17_000_000;
    static PHYSICAL:AtomicU64=AtomicU64::new(D);
    struct Clock(AtomicU64);
    impl d::Capture for Clock {
        fn now(&self)->u64{self.0.load(Ordering::SeqCst)}
        fn record(&self,_:u64,_:Value)->d::Ref{d::Ref{role:"relay".into(),seq:1}}
        fn sha256(&self,_:&[u8])->String{"b".repeat(64)}
    }
    for late in [false,true] {
        let (_client,server)=super::loopback::endpoints().await;
        let link=Observer::new(26,||PHYSICAL.load(Ordering::SeqCst),Arc::new(|_|{}))
            .link(true,Some(1),server.remote_address(),D).unwrap();
        link.configure_i2(sub::Profile::Persistent).unwrap();
        link.native.set(server).unwrap();
        let clock=Arc::new(Clock(AtomicU64::new(T+1)));
        let mut frame=[[0,0];16];
        frame[..4].fill([8,2]);
        let p=d::Plan::new(26,T,"b".repeat(64),d::Fixture::Comparison,Some(d::Arm::Full),
            &[frame;15],0).unwrap();
        let mut hub=d::Fanout::new(p.clone(),clock.clone()).unwrap();
        let leg=hub.viewer(1).unwrap();
        let read=d::Read{work:Value::Null,stream:1,complete:d::Ref{role:"shared".into(),seq:1},complete_us:T+1};
        leg.lock().unwrap().install(|_|Ok(d::Binding{tier:1,request:2,alias:2,incarnation:3,
            client_session:7,relay_session:8,lower:(0,0),install:read.complete.clone()})).unwrap();
        leg.lock().unwrap().scheduled(0).unwrap();
        let media=wire::Media{tier:1,index:0,t0:T,length:p.table()[&(0,1)]};
        hub.visual((0,1),media.encode(T).unwrap(),0,0,read.clone()).unwrap();
        let tick=wire::Media{tier:0,index:0,t0:T,length:wire::tick_len(0)};
        hub.tick(0,tick.encode(T).unwrap(),0,0,read,|_,_,_|Ok(())).unwrap();
        clock.0.store(D,Ordering::SeqCst);
        leg.lock().unwrap().advance().unwrap();
        assert_eq!(leg.lock().unwrap().next_open(),Some(((0,1),3)));
        link.attach_i2_gate(leg.clone()).unwrap();
        PHYSICAL.store(D,Ordering::SeqCst);
        let meter=link.meter.lock().unwrap();
        let peer=link.clone();
        let writer=std::thread::spawn(move||{
            let mut out=Output{totals:Default::default(),link:peer,alias:2,key:Some((0,1)),stream:None,
                offset:0,ordinal:0,waiting:None,class:"visual",group:0};
            let mut called=false;
            let result=out.poll::<()>(Stage::Open,1,|_|{called=true;Poll::Pending});
            (called,result.is_pending())
        });
        let deadline=std::time::Instant::now()+std::time::Duration::from_secs(2);
        while leg.try_lock().is_ok() && std::time::Instant::now()<deadline {std::thread::yield_now();}
        let waiting=leg.try_lock().is_err();
        PHYSICAL.store(D+u64::from(late),Ordering::SeqCst);
        drop(meter);
        let result=writer.join().unwrap();
        assert!(waiting,"dispatch did not wait inside owner");
        assert_eq!(result,(!late,!late),"physical permission after meter wait");
    }
}
