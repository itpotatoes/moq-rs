//! Origin receives feedback in the existing explicit stream tasks. One
//! bounded read slot lives from stream acceptance through a confirmed FIN.
use super::*;
use crate::mv::{until,sink};
use anyhow::bail;
use moq_transport::{data::StreamHeaderType,serve::Track,session::{
    IncomingObject,Subscriber,StreamReport,SubgroupAudit,WireEnd}};
use std::{sync::{Arc,Mutex},path::PathBuf,collections::BTreeMap};
use tokio::sync::Notify;

#[derive(Clone,Serialize,Deserialize,Debug)]
#[serde(deny_unknown_fields)]
pub(in crate::mv) struct Received{
    pub packet:Packet,pub serial:u64,pub wire:Vec<u8>,pub read:u64,pub fin:u64,
    pub validated:u64,pub enqueued:u64,pub order:u64,pub alias:u64
}
#[derive(Default)]
struct Stream{key:Option<(usize,u64,u64)>,bytes:Vec<u8>,read:Option<u64>}
struct Intake{
    changes:Vec<(u64,u64,bool)>,
    attempts:u64,active:usize,peak:usize,streams:BTreeMap<u64,Stream>,routes:Vec<(u64,u64,u64)>,
    queue:Vec<Received>,expired:Vec<Received>,receipts:Vec<Received>,count:u64,faults:usize,errors:Vec<(u64,String)>,
    seen:[[bool;3];SLOTS]
}
impl Default for Intake{
    fn default()->Self{
        Self{changes:Vec::with_capacity(240),attempts:0,active:0,peak:0,streams:BTreeMap::new(),routes:Vec::with_capacity(3),
            queue:Vec::with_capacity(120),expired:Vec::with_capacity(120),receipts:Vec::with_capacity(120),count:0,faults:0,errors:Vec::with_capacity(128),
            seen:[[false;3];SLOTS]}
    }
}
impl Intake{
    fn fault(&mut self,msg:String){
        self.faults+=1;
        if self.errors.len()<128 {self.errors.push((now_us(),msg));}
    }
    fn receive(&mut self, mut row:Received) {
        // Keep the physical receipt even after the decision owner closes.
        // The half-open receipt interval covers validation and publication.
        if row.enqueued >= RECEIPT {
            self.expired.push(row);
            self.fault("receipt horizon".into());
            return;
        }
        self.count += 1;
        row.order = self.count;
        self.receipts.push(row.clone());
        self.queue.push(row);
    }
    fn complete(&self)->bool{
        self.faults==0 && self.active==0 && self.queue.is_empty() && self.expired.is_empty() && self.routes.len()==3 && self.streams.is_empty()
            && self.attempts==120 && self.count==120 && self.seen.iter().flatten().all(|x|*x)
    }
}
// Count actual calls, not delivered permits (Notify coalesces permits).
#[derive(Default)]
pub(in crate::mv) struct Signals {
    inner: Notify,
    keys:Mutex<Vec<(u64,u64)>>,
    calls: std::sync::atomic::AtomicU64,
}
impl Signals {
    fn notify_one(&self,serial:u64) {
        let mut keys=self.keys.lock().unwrap();
        if keys.len()<120 {keys.push((serial,now_us()));}
        self.calls.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        self.inner.notify_one();
    }
    pub async fn notified(&self) { self.inner.notified().await; }
    fn count(&self) -> u64 { self.calls.load(std::sync::atomic::Ordering::Relaxed) }
}

pub(in crate::mv) struct Origin{
    t0:u64,session:u64,live:Live,tracks:Vec<(TrackNamespace,String)>,state:Mutex<Intake>,pub notify:Signals
}
impl Origin{
    pub fn new(t0:u64,run:&str,digest:&str,session:u64,live:Live)->Result<Arc<Self>>{
        let tracks=(0..3).map(|k|identity(run,digest,k)).collect::<Result<_>>()?;
        Ok(Arc::new(Self{t0,session,live,tracks,state:Mutex::new(Intake{
            queue:Vec::with_capacity(120),routes:Vec::with_capacity(3),..Default::default()}),notify:Signals::default()}))
    }
    pub async fn subscribe(&self,mut sub:Subscriber,dir:PathBuf)->Result<()>{
        let mut retained=Vec::with_capacity(3);
        for (k,(ns,name)) in self.tracks.iter().enumerate(){
            // Local setup barrier only. No rates, media state or meter
            // signals pass through the filesystem.
            let path=dir.join(ready(k));
            while !path.exists(){until(now_us()+2_000).await;}
            let (writer,reader)=Track::new(ns.clone(),name.as_str()).produce();
            let handle=sub.subscribe_open_with_params(writer,sink::params()?).await?;
            let alias=handle.accepted_alias().context("missing SUBSCRIBE_OK alias")?;
            let ok=now_us();
            ensure!(ok<self.t0,"feedback subscription after t0");
            self.state.lock().unwrap().routes.push((handle.id,alias,ok));
            retained.push((handle,reader));
        }
        tokio::select!{
            biased;
            r=retained[0].0.closed()=>bail!("lane 0 ended early {r:?}"),
            r=retained[1].0.closed()=>bail!("lane 1 ended early {r:?}"),
            r=retained[2].0.closed()=>bail!("lane 2 ended early {r:?}"),
            _=until(self.t0+RECEIPT)=>(),
        }
        // Hold both halves through the common drain, even if the last
        // report was already received.
        std::future::pending::<()>().await;
        drop(retained);Ok(())
    }
    pub fn ready(&self)->bool{self.state.lock().unwrap().routes.len()==3}
    pub fn take(&self)->(u64,u64,Vec<Received>){
        let mut s=self.state.lock().unwrap();
        let cut=now_us().saturating_sub(self.t0);
        let queue=if s.queue.is_empty(){Vec::new()}else{
            std::mem::replace(&mut s.queue,Vec::with_capacity(120))
        };
        (cut,s.count,queue)
    }
    pub fn finish(&self)->(bool,Value){
        let s=self.state.lock().unwrap();
        let ok=s.complete() && self.notify.count()==120;
        (ok,json!({"rec":"rpath_origin_v1","notifications":self.notify.count(),"notified":*self.notify.keys.lock().unwrap(),"changes":s.changes,"session":self.session,"routes":s.routes,
            "tracks":self.tracks.iter().map(|(ns,n)|(ns.to_utf8_path(),n)).collect::<Vec<_>>(),
            "attempts":s.attempts,"peak":s.peak,"active":s.active,"pending":s.streams.keys().collect::<Vec<_>>(),
            "faults":s.faults,"errors":s.errors,"late":s.queue,"expired":s.expired,"receipts":s.receipts,"count":s.count,"ok":ok}))
    }
    fn validate_end(&self,s:&mut Intake,r:&StreamReport<'_>,fin:u64)->Result<()>{
        let stream=s.streams.remove(&r.serial).context("unreserved report")?;
        let (k,seq,alias)=stream.key.context("unbound report")?;
        ensure!(*r.end==WireEnd::Fin && r.alias==Some(alias) && r.objects==1 && r.group==Some(seq)
            && r.subgroup==Some(0) && r.track.is_some_and(|t|t.as_ref()==self.tracks[k].1.as_bytes()),"end {:?}",r.end);
        let read=stream.read.context("short report")?;
        let packet=Packet::decode(&stream.bytes,k,seq,read)?;
        let validated=now_us()-self.t0;
        ensure!(read<=fin && fin<=validated && s.count<120,"receive time or budget");
        let entry=&mut s.seen[seq as usize][k];
        ensure!(!*entry,"second physical report");
        *entry=true;
        let enqueued=now_us()-self.t0;
        s.receive(Received{packet,serial:r.serial,wire:stream.bytes,read,fin,validated,enqueued,order:0,alias});
        Ok(())
    }
}
impl SubgroupAudit for Origin{
    fn required_header_bytes(&self) -> Option<usize> { Some(9) }
    fn explicit_stream_ends(&self)->bool{true}
    fn try_accept(&self)->Option<u64>{
        let mut s=self.state.lock().unwrap();
        s.attempts+=1;
        let serial=s.attempts;
        if s.active>=self.live.read_cap || serial>120 {
            s.fault("read budget".into());
            return None;
        }
        s.streams.insert(serial,Stream{bytes:Vec::with_capacity(64),..Default::default()});
        s.changes.push((serial,now_us(),true));s.active+=1;
        s.peak=s.peak.max(s.active);
        Some(serial)
    }
    fn reader_released(&self,serial:u64){
        let mut s=self.state.lock().unwrap();
        if s.changes.len()<240 {s.changes.push((serial,now_us(),false));}
        s.active-=1;
    }
    fn bound_header(&self,id:u64,o:IncomingObject<'_>,ext:bool)->bool{
        let mut s=self.state.lock().unwrap();
        let Some(k)=self.tracks.iter().position(|(ns,n)|o.track.namespace==*ns && o.track.name.as_ref()==n.as_bytes())
            else{return false;};
        let h=o.header;
        if ext || o.session!=self.session || o.object_id!=0 || o.bytes!=64 || o.duplicate
            || h.group_id>=SLOTS as u64 || h.subgroup_id!=Some(0) || h.publisher_priority!=self.live.priority
            || h.header_type!=StreamHeaderType::SubgroupIdExt
            || !s.routes.get(k).is_some_and(|&(r,a,_)|r==o.request_id && a==h.track_alias){return false;}
        let Some(stream)=s.streams.get_mut(&id) else{return false};
        if stream.key.is_some(){return false;}
        stream.key=Some((k,h.group_id,h.track_alias));true
    }
    fn admit(&self,_:&moq_transport::coding::TrackName,_:u64,_:u64,_:u64,_:bool)->bool{false}
    fn admit_stream(&self,id:u64,_:&moq_transport::coding::TrackName,_:u64,_:u64,_:u64,first:bool)->bool{
        first && self.state.lock().unwrap().streams.get(&id).is_some_and(|x|x.key.is_some())
    }
    fn interrupted(&self,_:Option<&moq_transport::coding::TrackName>,_:Option<u64>,why:&str){
        self.state.lock().unwrap().fault(why.into());
    }
    fn payload(&self,id:u64,chunk:&[u8]){
        let stamp=now_us().saturating_sub(self.t0);
        let mut s=self.state.lock().unwrap();
        if let Some(stream)=s.streams.get_mut(&id){
            if stream.bytes.len()+chunk.len()<=64{
                stream.bytes.extend_from_slice(chunk);
                if stream.bytes.len()==64{stream.read=Some(stamp);}
                return;
            }
        }
        s.fault("unexpected payload".into());
    }
    fn stream_end(&self,r:&StreamReport<'_>){
        let fin=now_us().saturating_sub(self.t0);
        let mut s=self.state.lock().unwrap();
        if let Err(e)=self.validate_end(&mut s,r,fin){s.fault(format!("stream {} {e:#}",r.serial));}
        drop(s);self.notify.notify_one(r.serial);
    }
}

#[test]
fn missing_final_subgroup_and_read_limit(){
    let o=Origin::new(0,"case",&"a".repeat(64),1,super::config()).unwrap();
    for _ in 0..25 {o.try_accept();}
    assert_eq!(o.state.lock().unwrap().faults,1);
    let mut s=Intake{routes:vec![(0,0,0);3],count:119,attempts:119,seen:[[true;3];SLOTS],..Default::default()};
    s.seen[39][2]=false;assert!(!s.complete());
    s.attempts=120;s.count=120;assert!(!s.complete());
    s.seen[39][2]=true;assert!(s.complete());
}

#[test]
fn validate_route_before_registration_and_require_the_final_fin() {
    use moq_transport::{
        coding::TrackName,
        data::SubgroupHeader,
        serve::FullTrackName,
    };
    let t0 = now_us() - 4_000_000;
    let o = Origin::new(t0, "case", &"d".repeat(64), 41, super::config()).unwrap();
    o.state.lock().unwrap().routes = (1..4).map(|i| (2*i, i+31, t0-1)).collect();
    for seq in 0..40 {
        for k in 0..3 {
            let serial = o.try_accept().unwrap();
            let alias = 32 + k as u64;
            let track = FullTrackName {
                namespace: o.tracks[k].0.clone(),
                name: TrackName::new(o.tracks[k].1.as_bytes().to_vec()),
            };
            let header = SubgroupHeader {
                header_type: StreamHeaderType::SubgroupIdExt, group_id: seq,
                subgroup_id: Some(0), publisher_priority: 1, track_alias: alias,
            };
            let request = 2 * (1 + k as u64);
            let object = |session, request_id| IncomingObject {
                session, request_id, track: &track, header: &header, object_id: 0, bytes: 64, duplicate: false,
            };
            assert!(!o.bound_header(serial, object(42, request), false));
            assert!(!o.bound_header(serial, object(41, request + 2), false));
            assert!(!o.bound_header(serial, object(41, request), true));
            assert!(o.bound_header(serial, object(41, request), false));
            assert!(!o.bound_header(serial, object(41, request), false));
            let target = (BIN * seq) as i32 - 1000 * i32::from(Z[k]);
            let packet = Packet {
                seq, slot: k as u8, rate8: 800000, generation: seq * BIN,
                ahead: if seq == 0 { 0 } else { -target },
                flags: RETAINED | if target < 0 { STARTUP } else { 0 },
            };
            let wire = packet.encode().unwrap();
            o.payload(serial, &wire[..63]);
            o.payload(serial, &wire[63..]);
            if serial == 120 {
                // A control-plane end here would overtake the FIN.
                assert_eq!(o.state.lock().unwrap().count, 119);
                assert!(!o.finish().0);
            }
            o.stream_end(&StreamReport {
                serial, alias: Some(alias), track: Some(&track.name),
                group: Some(seq), subgroup: Some(0), objects: 1, end: &WireEnd::Fin,
            });
            o.reader_released(serial);
        }
    }
    assert!(!o.finish().0);
    assert_eq!(o.take().2.len(), 120);
    assert!(o.finish().0);
    o.try_accept();
    assert!(!o.finish().0);
}

#[test]
fn receipt_boundary_is_independent_of_writer_and_owner_lifetime() {
    use super::broker::Table;
    for closed in [false, true] {
        for delta in [-1_i64, 0, 1] {
            let t=RECEIPT.checked_add_signed(delta).unwrap();
            let mut s=Intake::default();
            // Hold the final stream through the horizon, then finish its
            // read. An omitted final stream cannot satisfy completeness.
            assert!(!s.complete());
            for k in 0..3 {
                let packet=Packet{seq:39,slot:k,rate8:8,generation:3_900_000,
                    flags:RETAINED,ahead:0};
                s.receive(Received{serial:1+k as u64,wire:packet.encode().unwrap().to_vec(),
                    packet,read:t-1,fin:t,validated:t,enqueued:t,order:0,alias:2});
            }
            let mut table=Table::new(Rate::integer(100000));
            if !closed {
                let (events,state)=table.apply(&s.queue,t,true).unwrap();
                assert!(events.is_empty());
                if delta < 0 {assert_eq!(state["disposition"],json!(vec!["shutdown"; 3]));}
            }
            assert_eq!(s.count,if delta<0 {3}else{0});
            assert_eq!(s.expired.len(),if delta<0 {0}else{3});
            assert_eq!(s.queue.len(),s.count as usize);
            println!("owner_closed={closed} receipt_delta={delta} ontime={} late={}",s.count,s.expired.len());
        }
    }
}

#[tokio::test]
async fn diagnostic_slack_does_not_select_or_suppress_wakes() {
    use crate::mv::s2a::probe_wake;
    use moq_transport::coding::TrackName;
    async fn exercise(ahead:i32) -> (u64,Vec<&'static str>) {
        let o=Origin::new(now_us()-4_000_000,"probe",&"a".repeat(64),1,super::config()).unwrap();
        let mut triggers=vec![probe_wake(o.clone(),false).await];
        for seq in [10,11] {
            let serial=o.try_accept().unwrap();
            o.state.lock().unwrap().streams.get_mut(&serial).unwrap().key=Some((0,seq,2));
            let packet=Packet{slot:0,seq,generation:seq*BIN,flags:RETAINED,rate8:8,ahead};
            o.payload(serial,&packet.encode().unwrap());
            let name=TrackName::new(b"completion-0".to_vec());
            o.stream_end(&StreamReport{serial,alias:Some(2),track:Some(&name),group:Some(seq),
                subgroup:Some(0),objects:1,end:&WireEnd::Fin});
            o.reader_released(serial);
            if seq==10 {triggers.push(probe_wake(o.clone(),true).await);}
            triggers.push(probe_wake(o.clone(),false).await);
            triggers.push(probe_wake(o.clone(),false).await);
            assert_eq!(o.take().2.len(),1);
        }
        (o.notify.count(),triggers)
    }
    let positive=exercise(125000).await;
    let negative=exercise(-125000).await;
    println!("upstream M2 + {positive:?} - {negative:?}");
    assert_eq!(positive,negative);
    assert_eq!(positive,(2,vec!["timer","writer","feedback","timer","feedback","timer"]));
}
