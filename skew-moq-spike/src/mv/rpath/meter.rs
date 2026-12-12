//! A reservation covers the stamp and publication, never an outstanding read.
//! After E a zero count is a cut: any subsequent reservation stamps >= E.
//! Take a copy under the marker lock, then filter again by stamp.
use super::*;
use crate::{now_us,HDR,mv::{plan::{Kind,hash},receive::Receipt,sink::Row}};
use std::{collections::BTreeMap,sync::{Arc,Mutex,atomic::{AtomicUsize,Ordering::SeqCst}}};
type Key=(Kind,u64);
#[derive(Clone,Copy,Default,Serialize)]
struct Marker{start_version:usize,end_version:usize,start:Option<u64>,end:Option<u64>,valid:bool,published:Option<u64>}
pub(in crate::mv) struct Meter {
    ledger:Arc<BTreeMap<Key,Row>>, markers:Mutex<BTreeMap<Key,Marker>>,
    version:AtomicUsize,pending:AtomicUsize,t0:u64
}
pub(in crate::mv) struct Reservation<'a>(&'a Meter);
impl Drop for Reservation<'_>{fn drop(&mut self){self.0.pending.fetch_sub(1,SeqCst);}}
impl Meter {
    pub fn new(ledger:Arc<BTreeMap<Key,Row>>,t0:u64)->Self {
        let markers=Mutex::new(ledger.keys().map(|&k|(k,Marker::default())).collect());
        Self{ledger,markers,t0,version:AtomicUsize::new(0),pending:AtomicUsize::new(0)}
    }
    pub fn reserve(&self)->Reservation<'_>{ self.pending.fetch_add(1,SeqCst); Reservation(self) }
    pub fn start(&self,key:Key,stamp:u64){
        if let Some(m)=self.markers.lock().unwrap().get_mut(&key){if m.start.is_none(){m.start_version=self.version.fetch_add(1,SeqCst)+1;m.start=Some(stamp);}}
    }
    pub fn finish(&self,r:&Receipt){
        let key=(r.kind,r.group);
        if let Some(row)=self.ledger.get(&key){
            let valid=r.partial.is_none() && r.object==0 && r.subgroup==0 && r.bytes==row.bytes as usize
                && r.data.get(..HDR)==Some(row.header().as_slice())
                && r.data.get(HDR..).is_some_and(|b|hash(b)==row.payload_sha256);
            self.publish(key,r.end_us,valid);
        }
    }
    fn publish(&self,key:Key,end:u64,valid:bool){
        let mut markers=self.markers.lock().unwrap();
        let m=markers.get_mut(&key).unwrap();
        if m.end.is_none(){m.end_version=self.version.fetch_add(1,SeqCst)+1;m.end=Some(end);m.valid=valid;m.published=Some(now_us());}
    }
    pub fn evidence(&self)->Vec<serde_json::Value>{
        self.markers.lock().unwrap().iter().filter(|(_,m)|m.start.is_some()).map(|(&(kind,group),m)|
            serde_json::json!({"kind":kind,"group":group,"marker":m})).collect()
    }
    pub(super) async fn close(&self,seq:u64,h:u8,wait:u64)->Result<Option<Sample>>{
        let edge=self.t0+seq*BIN;
        ensure!(seq>0 && seq<SLOTS as u64 && now_us()>=edge,"early sample");
        loop {
            if now_us()>edge+wait{return Ok(None);}
            if self.pending.load(SeqCst)==0 {
                let copy=self.markers.try_lock().ok().map(|m|(m.clone(),self.version.load(SeqCst)));
                if let Some((copy,version))=copy {
                    let cut=now_us();
                    if cut>edge+wait{return Ok(None);}
                    let mut sample=self.sample(&copy,edge,h,cut)?; sample.version=version; return Ok(Some(sample))
                }
            }
            tokio::task::yield_now().await;
        }
    }
    fn sample(&self,markers:&BTreeMap<Key,Marker>,edge:u64,h:u8,cut:u64)->Result<Sample>{
        let low=edge-BIN;
        let(mut u,mut starts,mut ends,mut failures)=(0u32,0,0,0);
        let mut intervals=Vec::new();
        let mut holes=[None,None]; let mut coverage=[0;2]; let mut frontiers=[4_000_000;2];
        for (&key,m) in markers {
            let row=&self.ledger[&key];
            let done=m.valid && m.end.is_some_and(|t|t<edge);
            if let Some(i)=match key.0{Kind::Pc0=>Some(0),Kind::Tick=>Some(1),_=>None}{
                if done {coverage[i]+=1;} else if holes[i].is_none(){holes[i]=Some(key.1);frontiers[i]=row.pts_us;}
            }
            let Some(start)=m.start.filter(|&t|t<edge) else {continue};
            starts+=u32::from(start>=low);
            if let Some(end)=m.end.filter(|t|(low..edge).contains(t)){
                ensure!(end>=start,"negative interval");
                ends+=1;
                if done {u=u.checked_add(row.bytes).context("bin bytes")?;} else {failures+=1;}
            }
            let end=m.end.unwrap_or(edge).min(edge);
            if end>low{intervals.push((start.max(low),end));}
        }
        let uncovered=uncovered(intervals,low,edge);
        let frontier=frontiers[0].min(frontiers[1]);
        let target=i128::from(edge-self.t0)-1000*i128::from(h);
        Ok(Sample{version:0,pending:0,cut_us:cut-self.t0,u,starts,ends,failures,uncovered,d:uncovered==0,holes,coverage,frontiers,frontier,
            ahead:i32::try_from(i128::from(frontier)-target)?,startup:target<0,end:frontier==4_000_000})
    }
}
fn uncovered(mut spans:Vec<(u64,u64)>,mut cursor:u64,edge:u64)->u64{
    spans.sort_unstable();
    let mut gaps=0;
    for (a,b) in spans {gaps+=a.saturating_sub(cursor);cursor=cursor.max(b);}
    gaps+edge-cursor
}
#[derive(Debug,Serialize)]
pub(super) struct Sample{
    version:usize,pending:usize,cut_us:u64,u:u32,starts:u32,ends:u32,failures:u32,uncovered:u64,d:bool,
    holes:[Option<u64>;2],coverage:[u32;2],frontiers:[u64;2],frontier:u64,
    ahead:i32,startup:bool,end:bool
}
#[derive(Serialize)]
pub(super) struct Register{v:u32,refresh:Option<u64>,burst:u32}
impl Register{
    pub fn new(opening8:u32)->Result<Self>{
        ensure!(opening8%8==0,"fractional opening");
        Ok(Self{v:opening8/8,refresh:None,burst:0})
    }
    pub fn packet(&mut self,k:usize,seq:u64,s:Option<&Sample>,t0:u64)->Result<Packet>{
        self.burst=0;
        let (mut flags,mut ahead)=(RETAINED|if seq==0{STARTUP}else{UNAVAILABLE},0);
        if let Some(s)=s {
            if s.d{self.v=s.u;self.refresh=Some(seq);}
            self.burst=s.u.saturating_sub(self.v);
            flags=if s.d{DEMAND}else{RETAINED};
            if s.startup{flags|=STARTUP;}
            if s.end{flags|=END;}
            ahead=s.ahead;
        }
        let rate8=rate8(self.v.checked_add(self.burst).context("burst")?)?;
        Ok(Packet{slot:k as u8,flags,seq,generation:now_us()-t0,rate8,ahead})
    }
}
#[cfg(test)]
mod tests{
    use super::*;
    fn fixture()->Meter{
        let rows=[(Kind::Pc0,0),(Kind::Tick,0),(Kind::Tick,1),(Kind::Pc1,0),(Kind::Pc2,0)];
        Meter::new(Arc::new(rows.into_iter().map(|(k,i)|((k,i),serde_json::from_value(serde_json::json!({
            "kind":k,"index":i,"group":i,"ref_us":0,"bytes":100,"payload_sha256":"","pts_us":k.pts(i as u32),"event_id":0
        })).unwrap())).collect()),0)
    }
    #[test]
    fn edges_delayed_fin_reset_duplicate_followers(){
        let m=fixture();
        for (key,end,valid) in [((Kind::Tick,0),BIN-1,true),((Kind::Pc0,0),BIN,true),
            ((Kind::Pc1,0),BIN+1,true),((Kind::Pc2,0),BIN-2,false)]{
            m.start(key,0);m.publish(key,end,valid);
        }
        m.publish((Kind::Pc2,0),BIN-1,true);
        let markers=m.markers.lock().unwrap();
        let a=m.sample(&markers,BIN,125,BIN+5).unwrap();
        assert_eq!((a.u,a.failures,a.frontier,a.ahead,a.d),(100,1,0,25000,true));
        let b=m.sample(&markers,2*BIN,125,2*BIN).unwrap();
        assert_eq!((b.u,b.holes,b.frontier,b.ahead),(200,[None,Some(1)],11111,-63889));
        assert_eq!(b.uncovered,99999);
        assert_eq!(uncovered(vec![(500,1000),(0,500)],0,1000),0);
        assert_eq!(uncovered(vec![(501,1000),(0,500)],0,1000),1);
    }
    #[tokio::test]
    async fn late_validation_waits_but_never_waits_for_fin(){
        let mut m=fixture();m.t0=now_us()-BIN;
        let guard=m.reserve();let edge=m.t0+BIN;
        m.start((Kind::Tick,0),edge-100);
        let (s,_)=tokio::join!(m.close(1,125,20000),async{tokio::task::yield_now().await;
            m.publish((Kind::Tick,0),edge-1,true);drop(guard);});
        assert_eq!(s.unwrap().unwrap().u,100);
        let _pending=m.reserve();
        assert!(m.close(1,125,1000).await.unwrap().is_none());
    }
    #[test]
    fn register_prior_burst_missing_zero_recovery(){
        assert!(Register::new(7).is_err());
        let mut r=Register::new(80).unwrap();
        let m=fixture();let mut s=m.sample(&m.markers.lock().unwrap(),BIN,125,BIN).unwrap();
        s.u=20;assert_eq!(r.packet(0,1,Some(&s),0).unwrap().rate8,160);
        assert_eq!(r.packet(0,2,None,0).unwrap().rate8,80);
        s.d=true;s.u=0;assert_eq!(r.packet(0,3,Some(&s),0).unwrap().rate8,0);
        s.d=false;s.u=1;assert_eq!(r.packet(0,4,Some(&s),0).unwrap().rate8,8);
        assert_eq!(r.v,0);
    }
}

#[tokio::test]
async fn read_marker_precedes_actual_fin_and_recorder() {
    use crate::mv::{receive::Cutoff, s2a::content::opportunity};
    use moq_transport::{coding::TrackNamespace, serve::{Track, Subgroup, TrackReaderMode}};
    let t0 = now_us();
    let row = opportunity("unit", Kind::Tick, 0, t0, 208, 17).unwrap();
    let mut data = row.header(row.ref_us).to_vec();
    data.extend(row.payload(17));
    let key = (Kind::Tick, 0);
    let planned: Row = serde_json::from_value(serde_json::to_value(&row).unwrap()).unwrap();
    let meter = Arc::new(Meter::new(Arc::new(BTreeMap::from([(key, planned)])), t0));
    let (track, reader) = Track::new(TrackNamespace::from_utf8_path("unit"), "tick").produce();
    let mut groups = track.subgroups().unwrap();
    let mut group = groups.create(Subgroup { group_id: 0, subgroup_id: 0, priority: 0 }).unwrap();
    let mut writer = group.create(data.len(), None).unwrap();
    meter.start(key, now_us());
    writer.write(data.into()).unwrap();
    let TrackReaderMode::Subgroups(mut subs) = reader.mode().await.unwrap() else { panic!() };
    let mut sub = subs.next().await.unwrap().unwrap();
    let obj = sub.next().await.unwrap().unwrap();
    let receipt = Receipt::new(Kind::Tick, &sub, obj.object_id);
    let (_stop, mut cutoff) = Cutoff::new(t0 + 2_000_000);
    cutoff.meter = Some(meter.clone());
    let capture = receipt.capture(obj, 208, &mut cutoff, None);
    tokio::pin!(capture);
    tokio::select! {
        _ = &mut capture => panic!("reader ended before FIN"),
        _ = crate::mv::until(t0 + BIN) => (),
    }
    let sample = meter.close(1, 125, 20_000).await.unwrap().unwrap();
    assert_eq!(sample.u, 208);
    assert!(!sample.d);
    drop(writer);
    let r = capture.await;
    assert!(r.end_us < t0 + BIN && r.final_us.unwrap() >= t0 + BIN);
}
