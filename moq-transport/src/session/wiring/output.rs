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
        let mut meter=self.link.meter.lock().unwrap();
        let key=(self.alias,self.group,self.ordinal);
        if let Some(mut s)=self.stream.take(){
            let reset=s.reset(raw::VarInt::from_u32(0x10c)).is_ok();
            meter.abandon(key,Some(s.id().into()),reset);
            self.link.event(json!({"kind":"reset","stream":u64::from(s.id()),"cursor":self.offset,
                "wait":self.waiting,"object":self.ordinal,"reset":reset}));
        }else{meter.abandon(key,None,false);}
    }
}
impl Output {
    fn summary(&mut self){
        if self.totals.empty(){return;}
        self.totals.settle(self.link.now());
        self.link.event(json!({"kind":"poll_totals","alias":self.alias,"group":self.group,"object":self.ordinal,
            "stream":self.stream.as_ref().map(|s|u64::from(s.id())),"cursor":self.offset,
            "data":std::mem::take(&mut self.totals)}));
    }
    fn poll<T>(&mut self,stage:Stage,offered:usize,op:impl FnOnce(Option<&mut raw::SendStream>)->Poll<Result<(usize,T)>>)->Poll<Result<T>>{
        let link=self.link.clone();
        let mut result=Poll::Pending;
        let drive=|start|{
            let mut meter=link.meter.lock().unwrap();
            let poll=meter.poll_id();
            let res=raw::ConnectionStats::i1_poll(poll,||op(self.stream.as_mut()));
            let end=link.now();
            let (accepted,state)=match res{
                Poll::Ready(Ok((n,v)))=>{result=Poll::Ready(Ok(v));(n,"positive")},
                Poll::Ready(Err(e))=>{result=Poll::Ready(Err(e));(0,"error")},
                Poll::Pending=>(0,"pending")
            };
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
                        link.revoke("cursor");
                    }
                }
            }
            link.event(json!({"kind":"poll","poll":poll,"class":self.class,"alias":self.alias,"group":self.group,
                "object":self.ordinal,"stream":self.stream.as_ref().map(|s|u64::from(s.id())),
                "stage":stage,"start":start,"end":end,"cursor":self.offset,"offered":offered,
                "accepted":accepted,"result":state,"wait":self.waiting}));
            if state=="pending"{self.waiting.get_or_insert(end);}else{self.waiting=None;}
            if stage!=Stage::Open{self.offset+=accepted;}
            (accepted,end)
        };
        if let (Some(key),Some(gate))=(self.key,link.gate.get()){
            let issued=gate.with(|s|{
                let start=link.now();
                let gate=s.gate();
                let result=gate.poll(key,stage,start,||drive(start));
                if let Some(p)=gate.polls.pop(){
                    link.event(json!({"kind":"gate_poll","data":p}));
                }
                result
            });
            if issued!=Ok(true){return Poll::Ready(Err(SessionError::Serve(serve::ServeError::Cancel)));}
        }else{
            let start=link.now();
            if start>link.drain{return Poll::Ready(Err(SessionError::Serve(serve::ServeError::Cancel)));}
            drive(start);
        }
        result
    }
    async fn write(&mut self,stage:Stage,mut b:&[u8])->Result<()> {
        while !b.is_empty(){
            let n=poll_fn(|cx|self.poll(stage,b.len(),|s|{
                match Pin::new(s.unwrap()).poll_write(cx,b){
                    Poll::Pending=>Poll::Pending,
                    Poll::Ready(Ok(n)) if n>0=>Poll::Ready(Ok((n,n))),
                    Poll::Ready(Err(e))=>Poll::Ready(Err(SessionError::Serve(serve::ServeError::internal_ctx(e.to_string())))),
                    _=>Poll::Ready(Err(SessionError::WrongSize))
                }
            })).await?;
            b=&b[n..];
        }
        Ok(())
    }
    fn finish(&mut self)->Result<()>{
        let mut stream=self.stream.take().unwrap();
        let id=u64::from(stream.id());
        let finished=stream.finish().is_ok();
        self.link.event(json!({"kind":"fin","stream":id,"ok":finished,"cursor":self.offset}));
        let stop=stream.stopped();
        let observer=self.link.observer.clone();
        let session=self.link.session;
        let peer=self.link.peer.port();
        let connection=self.link.viewer.map_or(0,|v|v+1);
        let mut acks=self.link.acks.lock().unwrap();
        while acks.try_join_next().is_some(){}
        if acks.len()>=16384{return Err(SessionError::TooManyRequests);}
        let timeout=self.link.drain.saturating_sub(self.link.now())+1;
        acks.spawn(async move{
            let status=match tokio::time::timeout(std::time::Duration::from_micros(timeout),stop).await{
                Ok(Ok(None))=>"ack".into(),Ok(Ok(Some(c)))=>format!("stop:{}",c.into_inner()),
                Ok(Err(e))=>format!("error:{e}"),Err(_)=>"pending_D".into()
            };
            (observer.sink)(json!({"kind":"stopped","stream":id,"session":session,"connection":connection,
                "peer":peer,"at":(observer.clock)(),"status":status}));
        });
        if !finished{return Err(SessionError::Internal);}
        Ok(())
    }
}
impl Link{
    pub async fn join_observers(&self)->Result<()>{
        let mut tasks=std::mem::take(&mut *self.acks.lock().unwrap());
        while let Some(result)=tasks.join_next().await{result.map_err(|_|SessionError::Internal)?;}
        Ok(())
    }
    pub(in crate::session) async fn send_group(self:&Arc<Self>,header:data::SubgroupHeader,mut group:serve::SubgroupReader,
        first:serve::SubgroupObjectReader)->Result<()> {
        let alias=header.track_alias;
        let report=alias==66 && self.viewer.is_some() && !self.relay;
        let tier=if report {0}else{wire::tier(group.track.name.as_ref()).map_err(|_|SessionError::RoleViolation)?};
        let priority=(tier!=0) as u8;
        if group.priority!=priority || group.subgroup_id!=0 || tier==0 && group.group_id!=0 {return Err(SessionError::RoleViolation);}
        let mut out=Output{totals:Default::default(),link:self.clone(),alias,stream:None,offset:0,waiting:None,ordinal:0,
            key:(tier>0).then_some((group.group_id as usize,tier)),group:group.group_id,
            class:if report{"report"}else if tier==0{"tick"}else{"visual"}};
        let native=self.native()?;
        self.offer((alias,group.group_id,0),out.class,first.size,None)?;
        let open=raw::Connection::open_uni(native);
        tokio::pin!(open);
        let id_group=group.group_id;
        let stream=poll_fn(|cx|out.poll(Stage::Open,1,|_|{
            match open.as_mut().poll(cx){
                Poll::Pending=>Poll::Pending,
                Poll::Ready(Err(_))=>Poll::Ready(Err(SessionError::Internal)),
                Poll::Ready(Ok(s))=>{
                    self.opened(alias,u64::from(s.id()),id_group)?;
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
        out.write(Stage::Prefix,&subscribed::diagnostic_prefix()).await?;
        let mut next=Some(first);
        while let Some(mut obj)=next{
            wire::check_id(obj.object_id,out.ordinal,tier==0).map_err(|_|SessionError::WrongSize)?;
            if out.ordinal!=0{self.offer((alias,id_group,out.ordinal),out.class,obj.size,Some(id))?;}
            let frame=framing(alias,id_group,priority,obj.size,out.ordinal==0)?;
            out.write(Stage::Framing,&frame).await?;
            let mut remain=obj.size;
            while remain>0{
                let chunk=obj.read().await?.ok_or(SessionError::WrongSize)?;
                remain=remain.checked_sub(chunk.len()).ok_or(SessionError::WrongSize)?;
                out.write(Stage::Application,&chunk).await?;
            }
            let handoff=out.stream.as_ref().unwrap().priority().map_err(|_|SessionError::Internal)?;
            self.event(json!({"kind":"handoff","stream":id,"object":out.ordinal,"priority":handoff,"length":obj.size}));
            if handoff!=installed{return Err(SessionError::RoleViolation);}
            out.summary();
            out.ordinal+=1;
            next=group.next().await?;
        }
        out.finish()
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