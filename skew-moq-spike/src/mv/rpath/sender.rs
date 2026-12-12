use super::*;
use crate::mv::{until,Common};
use anyhow::bail;
use moq_transport::{
    serve::{Subgroup,SubgroupObject,Track},
    session::{HandoffStatus,ObjectHandoff,SingleObjectPolicy,Publisher,PublishNamespace}
};
use std::{io::Write,sync::{Arc,Mutex}};
use meter::{Meter,Register};

#[derive(Default,Serialize)]
struct SendSlot{
    offer:Option<Value>,submit:Option<u64>,open:Option<u64>,opened:Option<u64>,
    first:Option<u64>,prefix:Vec<(u64,usize)>,accepted:usize,end:Option<(u64,&'static str)>
}
#[derive(Serialize)]
pub(in crate::mv) struct History{
    changes:Vec<(usize,u64,u8)>,
    slots:Vec<SendSlot>,opens:usize,writes:usize,peak_open:usize,peak_write:usize,
    route:Option<Value>,stop:Option<u64>,faults:usize
}
impl Default for History {
    fn default()->Self{
        Self{changes:Vec::with_capacity(3*SLOTS),slots:(0..SLOTS).map(|_|SendSlot::default()).collect(),opens:0,writes:0,peak_open:0,peak_write:0,
            route:None,stop:None,faults:0}
    }
}
impl History {
    pub fn ok(&self)->bool{
        self.faults==0 && self.opens==0 && self.writes==0 && self.stop.is_some()
            && self.slots.iter().all(|s|s.accepted==64 && matches!(s.end,Some((_, "forwarded"))))
    }
}
pub(in crate::mv) type HistoryRef=Arc<Mutex<History>>;
struct Policy{history:HistoryRef,live:Live}
struct Handoff{h:HistoryRef,i:usize,open:bool,finished:bool}
impl Policy {
    // Reserve writing capacity before opening. No queued stream can
    // wake up to find there is no write permit.
    fn claim(&self,i:usize)->Option<Handoff>{
        let mut h=self.history.lock().unwrap();
        if i>=SLOTS || h.opens>=self.live.open_cap || h.writes+h.opens>=self.live.write_cap || h.slots[i].open.is_some(){
            h.faults+=1;return None;
        }
        let stamp=now_us();h.changes.push((i,stamp,0));h.slots[i].open=Some(stamp); h.opens+=1; h.peak_open=h.peak_open.max(h.opens);
        Some(Handoff{h:self.history.clone(),i,open:false,finished:false})
    }
}
impl SingleObjectPolicy for Policy {
    fn before_open(&self,o:&SubgroupObject)->Option<Box<dyn ObjectHandoff>>{
        if o.object_id!=0 || o.subgroup_id!=0 || o.size!=64 || !o.extension_headers.is_empty(){
            self.history.lock().unwrap().faults+=1;return None;
        }
        Some(Box::new(self.claim(o.group_id.try_into().ok()?)?))
    }
}
impl Handoff{
    fn settle(&mut self,why:&'static str){
        let mut h=self.h.lock().unwrap();
        if self.open {h.writes-=1;}else{h.opens-=1;}
        if why!="forwarded" || h.slots[self.i].accepted!=64 {h.faults+=1;}
        let stamp=now_us();h.changes.push((self.i,stamp,2));h.slots[self.i].end=Some((stamp,why));self.finished=true;
    }
}
impl Drop for Handoff{fn drop(&mut self){if !self.finished{self.settle("drop");}}}
impl ObjectHandoff for Handoff{
    fn opened(&mut self){
        let mut h=self.h.lock().unwrap();h.opens-=1;h.writes+=1;self.open=true;
        h.peak_write=h.peak_write.max(h.writes);let stamp=now_us();h.changes.push((self.i,stamp,1));h.slots[self.i].opened=Some(stamp);
    }
    fn first_write(&mut self){self.h.lock().unwrap().slots[self.i].first.get_or_insert_with(now_us);}
    fn accepted(&mut self,n:usize){
        let mut h=self.h.lock().unwrap();let s=&mut h.slots[self.i];s.accepted+=n;
        if n>0 && s.accepted<=64{s.prefix.push((now_us(),s.accepted));}else{h.faults+=1;}
    }
    fn finish(mut self:Box<Self>,status:HandoffStatus){
        self.settle(match status{HandoffStatus::Forwarded=>"forwarded",HandoffStatus::Error=>"error",
            HandoffStatus::OpenTimeout=>"timeout",HandoffStatus::Reset=>"reset"});
    }
}

pub(in crate::mv) async fn announce(common:&Common,k:usize,mut publisher:Publisher,digest:&str)
    ->Result<PublishNamespace>{
    let (ns,name)=identity(&common.run_id,digest,k)?;
    let session=publisher.trace_session();
    let ann=publisher.publish_namespace_open(ns.clone())?;
    ann.ok().await?;
    let row=json!({"run_id":common.run_id,"namespace":ns.to_utf8_path(),"track":name,"request":ann.info.request_id,
        "ok_us":now_us(),"session":session,"schema":"mv-rpath-1","label":crate::mv::s2a::LABEL});
    let mut f=common.create(&ready(k))?;
    writeln!(f,"{row}")?;f.flush()?;
    Ok(ann)
}

pub(in crate::mv) async fn serve(ann:PublishNamespace,k:usize,t0:u64,meter:Arc<Meter>,h:HistoryRef,live:Live,opening:u32)->Result<()>{
    let name=format!("completion-{k}");
    let mut sub=tokio::select!{
        _=until(t0)=>bail!("feedback source request deadline"),
        r=ann.subscribed()=>r?.context("feedback namespace closed")?,
    };
    ensure!(sub.track_name.as_ref()==name.as_bytes() && sub.track_namespace==ann.info.namespace,"foreign subscription");
    let (track,reader)=Track::new(ann.info.namespace.clone(),name.as_str()).produce();
    let mut groups=track.subgroups()?;
    sub.accept(&reader).await?;
    let alias=sub.id;
    let source=now_us();
    ensure!(source<t0,"late feedback route");
    h.lock().unwrap().route=Some(json!({"accepted_us":source,"session":sub.trace_session(),"request":sub.id,
        "alias":alias,"name":name,"namespace":sub.track_namespace.to_utf8_path()}));
    let policy=Arc::new(Policy{history:h.clone(),live:live.clone()});
    let schedule=async {
        let mut register=Register::new(opening)?;
        for seq in 0..SLOTS as u64 {
            until(t0+seq*BIN).await;
            let attempt=now_us();
            let sample=if seq==0{None}else{meter.close(seq,live.hold_ms[k],live.barrier_us).await?};
            let packet=register.packet(k,seq,sample.as_ref(),t0)?;
            let bytes=packet.encode()?;
            {
                let mut h=h.lock().unwrap();
                if seq>0 && sample.is_none(){h.faults+=1;}
                h.slots[seq as usize].offer=Some(json!({"attempt":attempt,"sample":sample,"packet":packet,
                    "register":register,"wire":bytes.as_slice(),"cost":cost(alias,seq)}));
            }
            let mut g=groups.create(Subgroup{group_id:seq,subgroup_id:0,priority:live.priority})?;
            let submit=now_us();
            g.write(bytes::Bytes::copy_from_slice(&bytes))?;
            h.lock().unwrap().slots[seq as usize].submit=Some(submit);
        }
        until(t0+RECEIPT+50_000).await;
        h.lock().unwrap().stop=Some(now_us());
        ensure!(h.lock().unwrap().ok(),"feedback send gap, bound or terminal fault");
        Ok(())
    };
    tokio::select!{
        biased;
        r=sub.serve_accepted_live(reader,Some(policy))=>bail!("early feedback serve end {r:?}"),
        _=ann.subscribed()=>bail!("replacement or early announcement end"),
        r=schedule=>r,
    }
}

#[cfg(test)]
pub(in crate::mv) fn test_policy(history:HistoryRef)->Arc<dyn SingleObjectPolicy>{
    Arc::new(Policy{history,live:super::config()})
}
#[test]
fn blocked_open_budget_and_unfinished_writes(){
    let policy=Policy{history:HistoryRef::default(),live:super::config()};
    let mut held:Vec<_>=(0..8).map(|i|policy.claim(i).unwrap()).collect();
    assert!(policy.claim(8).is_none());
    for x in &mut held{x.opened();}
    assert!(policy.claim(8).is_none());
    drop(held);
    let h=policy.history.lock().unwrap();
    assert_eq!((h.opens,h.writes,h.faults),(0,0,10));
    assert!(!h.ok());
}
