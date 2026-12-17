//! Native process journal. Same byte format as i1/records.py.
//! The application supplies the SHA-256 implementation from its TLS dependency.
#[path="queue.rs"] mod queue;
use super::Result;
use crate::session::wiring::Sink;
use serde_json::{Value,json};
use std::{collections::{BTreeMap,VecDeque}, fs::{File,OpenOptions}, io::{Seek,Write},
    path::{Path,PathBuf},sync::{Arc,Mutex,mpsc},thread};

// Inherent observer methods take precedence in a prepared I2 build.
#[allow(dead_code)]
trait NoOrder {fn i2_order()->u64{0}}
impl NoOrder for web_transport::quinn::quinn::ConnectionStats {}
fn stamp_order(row:&mut Value,order:u64){
    if matches!(row["kind"].as_str(),Some("offer"|"poll"|"abandon"|"reset"|"open_cancel"|"writer_interval"|"stopped")){
        row["lock_order"]=json!(order);
    }
}
const WIDTH:usize=1024;
const QUEUE:usize=32768;
const SHARD:u64=65536;
const RESERVE:usize=1<<20;

pub trait Hash:Default+Send+'static{
    fn update(&mut self,bytes:&[u8]);
    fn finish(self)->String;
}
fn hash<H:Hash>(bytes:&[u8])->String{
    let mut h=H::default();
    h.update(bytes);
    h.finish()
}
fn encode(v:&Value)->Vec<u8>{
    let mut sorted=v.clone();
    sorted.sort_all_objects();
    let mut bytes=serde_json::to_vec(&sorted).unwrap();
    bytes.push(b'\n');
    bytes
}
fn create(path:&Path)->Result<File>{
    OpenOptions::new().create_new(true).write(true).open(path).map_err(|_|"new journal")
}

// Whole-record admission, byte-packed slots. A line of at most WIDTH bytes
// crosses at most one slot boundary. Reserve the second slot and its wake
// before touching the tail. A failed enqueue leaves only complete records.
struct Slot<const W:usize>{len:usize,bytes:[u8;W]}
#[derive(Default)]
struct State<const W:usize>{
    budget:u64,
    encoded:u64,queued:u64,drained:u64,loss_start:Option<u64>,
    attempted:BTreeMap<String,u64>,
    n:u64,bytes:usize,slots:VecDeque<Slot<W>>,high:usize,peak:usize,
    loss:Option<Value>, closed:bool,
    inhibit:Option<Arc<dyn Fn()+Send+Sync>>,
}
impl<const W:usize> State<W>{
    fn lose(&mut self,at:Option<u64>,role:&str,why:&str){
        // The shared decision precedes even constructing the first local
        // failure row. No other producer can observe an intermediate state.
        if let Some(f)=&self.inhibit{f();}
        self.loss=Some(json!([self.n,at,role,why]));
    }
    fn put(&mut self,tx:&mpsc::SyncSender<bool>,role:&str,cap:u64,mut row:Value){
        self.n+=1;
        let at=row["at"].as_u64();
        let kind=row["kind"].as_str().filter(|k|!k.is_empty() && k.len()<=48 && k.is_ascii());
        let kind=kind.filter(|k|self.attempted.len()<128 || self.attempted.contains_key(*k)).unwrap_or("schema_error").to_owned();
        *self.attempted.entry(kind.clone()).or_default()+=1;
        if self.loss.is_some(){return;}
        if self.closed || self.n>cap || at.is_none() || kind=="schema_error"{
            self.lose(at,role,"quota or schema");return;
        }
        row.as_object_mut().unwrap().remove("at");
        row.as_object_mut().unwrap().remove("kind");
        let entry=json!([self.n,at,kind,role,row]);
        let raw=encode(&entry);
        // The whole reservation is made before opening the directory. Count
        // header, trailer and the reserved failure file even on a partial write.
        let bound=RESERVE as u64+2*W as u64*self.n.div_ceil(SHARD)+self.encoded+raw.len() as u64;
        if W!=WIDTH && bound>self.budget{
            self.lose(at,role,"reservation");return;
        }
        if raw.len()>W || self.encoded+raw.len() as u64>cap*WIDTH as u64{
            self.lose(at,role,"width");return;
        }
        let encoded=raw.len();
        let packed=if W==1792 {queue::frame(&entry)}else{None};
        let raw=packed.as_deref().filter(|v|v.len()<encoded).unwrap_or(&raw);
        let head=self.slots.back().map_or(0,|s|(W-s.len).min(raw.len()));
        if head<raw.len() && (self.slots.len()==QUEUE || tx.try_send(true).is_err()){
            self.lose(at,role,"queue");return;
        }
        if head!=0 {
            let tail=self.slots.back_mut().unwrap();
            tail.bytes[tail.len..tail.len+head].copy_from_slice(&raw[..head]);
            tail.len+=head;
        }
        if head<raw.len(){
            let mut slot=Slot{len:raw.len()-head,bytes:[0;W]};
            slot.bytes[..slot.len].copy_from_slice(&raw[head..]);
            self.slots.push_back(slot);
        }
        self.encoded+=encoded as u64;
        self.queued+=raw.len() as u64;
        self.bytes+=raw.len();
        self.high=self.high.max(self.slots.len());
        self.peak=self.peak.max(self.bytes);
    }
}

struct Consumer<H>{
    root:PathBuf,id:Value,chain:String,shards:u64,n:u64,first:u64,last:u64,
    counts:BTreeMap<String,u64>,hash:H,file:Option<File>,
}
impl<H:Hash> Consumer<H>{
    fn write(&mut self,raw:&[u8])->Result<()>{
        self.file.as_mut().ok_or("file")?.write_all(raw).map_err(|_|"write")?;
        self.hash.update(raw);Ok(())
    }
    fn record(&mut self,raw:&[u8])->Result<()>{
        let value:Value=serde_json::from_slice(raw).map_err(|_|"shape")?;
        if value[0].as_u64()!=Some(self.n+1){return Err("sequence");}
        self.last=value[1].as_u64().ok_or("stamp")?;
        if self.file.is_none(){
            self.first=self.last;
            let header=json!([self.id[0],self.id[1],self.id[2],self.shards,self.n+1,self.chain]);
            self.file=Some(create(&self.root.join(format!("{:05}.i1",self.shards)))?);
            self.write(&encode(&header))?;
        }
        self.write(raw)?;
        self.n+=1;
        *self.counts.entry(value[2].as_str().ok_or("kind")?.into()).or_default()+=1;
        if self.n%SHARD==0{self.finish()?;}
        Ok(())
    }
    fn finish(&mut self)->Result<()>{
        if let Some(mut f)=self.file.take(){
            let end=encode(&json!(["end",self.shards*SHARD+1,self.n,self.first,self.last,
                std::mem::take(&mut self.hash).finish()]));
            f.write_all(&end).and_then(|_|f.sync_all()).map_err(|_|"trailer")?;
            self.chain=hash::<H>(&end);
            self.shards+=1;
        }
        Ok(())
    }
}

/// Slots fit a maximum compact event. Total admitted row bytes are still
/// capped at 1 KiB times the role cap, including framing and LF.
pub type I2Journal<H> = Journal<H,1792>;

pub struct Journal<H:Hash,const W:usize=WIDTH>{
    stop:mpsc::SyncSender<bool>,sink:Sink,state:Arc<Mutex<State<W>>>,
    writer:thread::JoinHandle<Result<Consumer<H>>>,reserve:File,cap:u64,
}
impl<H:Hash,const W:usize> Journal<H,W>{
    pub fn start(root:&Path,run:u64,role:&'static str)->Result<Self>{
        Self::start_after(root,run,role,||{})
    }
    fn start_after(root:&Path,run:u64,role:&'static str,before_drain:impl FnOnce()+Send+'static)->Result<Self>{
        if W!=WIDTH{return Err("I2 reservation required");}
        Self::reserved(root,run,role,0,Arc::new(||{}),before_drain)
    }
    /// Caller reserves all bytes first. The nonblocking stop callback is
    /// independent of the full queue and cannot grant another attempt.
    pub fn start_i2(root:&Path,run:u64,role:&'static str,budget:u64,stop:Arc<dyn Fn()+Send+Sync>)->Result<Self>{
        if W!=1792 || budget<RESERVE as u64 || budget>12<<30{return Err("reservation");}
        Self::reserved(root,run,role,budget,stop,||{})
    }
    fn reserved(root:&Path,run:u64,role:&'static str,budget:u64,on_loss:Arc<dyn Fn()+Send+Sync>,
                before_drain:impl FnOnce()+Send+'static)->Result<Self>{
        let cap=match role{"relay"=>2097152,"shared"|"v0"|"v1"|"v2"=>1048576,_=>return Err("role")};
        std::fs::create_dir(root).map_err(|_|"journal directory")?;
        let mut reserve=create(&root.join("seal"))?;
        reserve.write_all(&vec![0;RESERVE]).and_then(|_|reserve.sync_all()).map_err(|_|"reserve")?;
        let version=if W==WIDTH{"mv.i1.records.1"}else{"mv.i2.native.1"};
        let id=json!([version,format!("{run:016x}"),role]);
        let mut consumer=Consumer::<H>{root:root.into(),chain:hash::<H>(&encode(&id)),id,
            shards:0,n:0,first:0,last:0,counts:Default::default(),hash:H::default(),file:None};
        let (tx,rx)=mpsc::sync_channel::<bool>(QUEUE+1);
        let stop=tx.clone();
        let inhibit=(W!=WIDTH).then(||on_loss.clone());
        let state=Arc::new(Mutex::new(State::<W>{budget,inhibit,slots:VecDeque::with_capacity(QUEUE),..State::default()}));
        let s=state.clone();
        let writer_loss=on_loss.clone();
        let sink:Sink=Arc::new(move|mut row|{
            let mut state=s.lock().unwrap();
            if W!=WIDTH {stamp_order(&mut row,web_transport::quinn::quinn::ConnectionStats::i2_order());}
            let at=row["at"].as_u64().unwrap_or(0);
            let clean=state.loss.is_none();
            state.put(&tx,role,cap,row);
            if state.loss.is_some(){
                // Producer timestamps can regress across unrelated workers.
                state.loss_start=Some(state.loss_start.unwrap_or(at).min(at));
            }
            let failed=clean && state.loss.is_some();
            drop(state);
            if W==WIDTH && failed{on_loss();}
        });
        let s=state.clone();
        let writer=thread::spawn(move||{
            // A failed writer cannot wait for another producer to notice
            // channel disconnection. Also cover unwinding before join.
            struct Guard(Option<Arc<dyn Fn()+Send+Sync>>);
            impl Drop for Guard{fn drop(&mut self){if let Some(f)=self.0.take(){f();}}}
            let mut guard=Guard((W!=WIDTH).then_some(writer_loss));
            before_drain();
            let mut line=Vec::with_capacity(2*W);
            for more in rx{
                if !more{break;}
                let slot={
                    let mut state=s.lock().unwrap();
                    let slot=state.slots.pop_front().ok_or("missing slot")?;
                    state.drained+=slot.len as u64;
                    state.bytes-=slot.len;
                    slot
                };
                let raw=&slot.bytes[..slot.len];
                line.extend_from_slice(raw);
                queue::drain::<_,W>(&mut consumer,&mut line,role)?;
            }
            if !line.is_empty(){return Err("partial record");}
            consumer.finish()?;
            guard.0=None;
            Ok(consumer)
        });
        Ok(Self{stop,sink,state,writer,reserve,cap})
    }
    /// Apply a larger role reservation only after W8 has charged the
    /// corresponding increase against the media budget under the barrier.
    pub fn extend_i2(&self,budget:u64)->Result<()> {
        let mut s=self.state.lock().unwrap();
        if W!=1792 || s.loss.is_some() || budget<=s.budget || budget>12<<30{return Err("budget increase");}
        s.budget=budget;
        Ok(())
    }
    /// Queue peak (bytes, slots), cumulative admitted bytes and sticky loss.
    pub fn watermark(&self)->(usize,usize,u64,bool) {
        let s=self.state.lock().unwrap();
        (s.peak,s.high,s.encoded,s.loss.is_some())
    }
    pub fn sink(&self)->Sink{self.sink.clone()}
    pub fn seal(self,through:u64,balances:Value,status:&str)->Result<Value>{
        self.seal_with(through,balances,status,|_|{})
    }
    /// Notify the owner after both syncs, including a fully framed failure
    /// seal. No callback for incomplete bytes or an unproved directory sync.
    pub fn seal_with(mut self,through:u64,balances:Value,status:&str,retained:impl FnOnce(&Value))->Result<Value>{
        let outstanding=Arc::strong_count(&self.sink)!=1;
        self.state.lock().unwrap().closed=true;
        drop(self.sink);
        // The extra stop notification cannot consume a data slot. It also
        // prevents outstanding producer handles from delaying termination.
        let _=self.stop.send(false);
        drop(self.stop);
        let outcome=self.writer.join().unwrap_or(Err("journal join"));
        let c=match outcome {
            Ok(c)=>c,
            Err(reason)=>{
                let state=self.state.lock().unwrap();
                let failure=json!({"error":reason,"attempted":state.attempted,"first_loss":state.loss,
                    "earliest_loss_us":state.loss_start,
                    "lost":state.loss.as_ref().map(|l|state.n+1-l[0].as_u64().unwrap()),
                    "last_attempt":state.n,"through":through,"status":"failed","balances":balances});
                let bytes=encode(&json!([failure,hash::<H>(&encode(&failure))]));
                if bytes.len()<=RESERVE {
                    self.reserve.rewind().and_then(|_|self.reserve.write_all(&bytes))
                        .and_then(|_|self.reserve.set_len(bytes.len() as u64)).and_then(|_|self.reserve.sync_all())
                        .map_err(|_|"failure seal")?;
                }
                return Err(reason);
            }
        };
        let state=self.state.lock().unwrap();
        let error=outstanding.then_some("outstanding producers");
        let status=if outstanding || state.loss.is_some() {"failed"} else {status};
        let mut seal=json!({"id":c.id,"cap":self.cap,"queue":QUEUE,"shard":SHARD,"shards":c.shards,
            "chain":c.chain,"attempted":state.attempted,"persisted":c.counts,"last":c.n,"lost":state.n-c.n,
            "high":state.high,"bytes_high":state.peak,"first_loss":state.loss,"through":through,
            "balances":balances,"status":status,"error":error});
        if W!=WIDTH{
            seal["encoded_B"]=json!(state.encoded);
            seal["reserved_B"]=json!(state.budget);
            seal["slot_B"]=json!(W);
            seal["earliest_loss_us"]=json!(state.loss_start);
            seal["queued_B"]=json!(state.queued);
            seal["drained_B"]=json!(state.drained);
        }
        let raw=encode(&json!([seal,hash::<H>(&encode(&seal))]));
        if raw.len()>RESERVE{return Err("seal overflow");}
        self.reserve.rewind().and_then(|_|self.reserve.write_all(&raw))
            .and_then(|_|self.reserve.set_len(raw.len() as u64)).and_then(|_|self.reserve.sync_all())
            .map_err(|_|"seal")?;
        File::open(c.root).and_then(|d|d.sync_all()).map_err(|_|"directory")?;
        retained(&seal);
        if W!=WIDTH && !matches!(status,"closed"|"reset"|"drain_stop"){return Err("failed I2 seal");}
        Ok(seal)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::{BufRead,BufReader};

    // The native dependency implements Hash on the non-test crate instance.
    #[derive(Default)]
    pub(super) struct TestHash;
    impl Hash for TestHash{
        fn update(&mut self,_:&[u8]){}
        fn finish(self)->String{"unused".into()}
    }

    #[test]
    fn lite_gate_burst(){
        use crate::i1::fanout::{Relay,Table};
        let path=std::env::temp_dir().join(format!("gate-{}",uuid::Uuid::new_v4()));
        let (resume,wait)=mpsc::channel();
        let journal=Journal::<TestHash>::start_after(&path,1,"relay",move||{let _=wait.recv();}).unwrap();
        let table:Table=(0..420).flat_map(|i|(1..=if i<28{30}else{28}).map(move|t|((i,t),1640))).collect();
        assert_eq!(table.len(),11816);
        let mut relay=Relay::new(1,9_000_010_000_000,420,table,||9_000_027_000_001,journal.sink()).unwrap();
        for v in 0..3 {
            let (owner,_)=relay.register(v).unwrap();
            owner.with(|s|{
                let gate=s.gate();
                for i in 0..420{
                    let stamp=crate::i1::g(9_000_010_000_000,i)+1;
                    let tiers:Vec<u8>=(1..=if i<28{30}else{28}).collect();
                    gate.freeze(i,stamp,&tiers)?;
                    for tier in tiers{
                        let key=(i,tier);
                        let mut ingress=crate::i1::gate::Ingress::new(key,1640)?;
                        ingress.append(&[0;1640],stamp)?;
                        ingress.validate(stamp,|_|true)?;
                        gate.ingress(key,stamp,ingress.result().unwrap())?;
                    }
                    gate.anchor(i*3,stamp+1)?;
                }
                Ok(())
            }).unwrap();
        }
        relay.finish().unwrap();
        let started=std::time::Instant::now();
        relay.audit().unwrap();
        drop(relay);
        resume.send(()).unwrap();
        let sealed=journal.seal(9_000_027_000_002,json!({}),"closed").unwrap();
        println!("gate burst {:?} {}",started.elapsed(),sealed);
        assert_eq!(sealed["first_loss"],Value::Null,"gate loss");
        assert_eq!(sealed["persisted"]["clone_state"],35448,"clone inventory");
        assert_eq!(sealed["persisted"]["join_state"],1260);
        assert_eq!(sealed["persisted"]["charge"],70896,"charge inventory");
        assert!(sealed["high"].as_u64().unwrap()<QUEUE as u64);
    }

    #[test]
    fn stalled_snapshot_and_sticky_queue_loss(){
        // Upper bound: a full Quinn ring, every registered job with a
        // positive range, then two full-width summaries. No consumer progress.
        const BRANCHES:usize=32768;
        const JOBS:usize=13496;
        const SNAPSHOT:usize=BRANCHES+JOBS+2;
        let max=u64::MAX;
        for overflow in [false,true]{
            let path=std::env::temp_dir().join(format!("i1-burst-{}",uuid::Uuid::new_v4()));
            let (resume,wait)=mpsc::channel();
            let journal=Journal::<TestHash>::start_after(
                &path,1,"relay",move||{let _=wait.recv();}).unwrap();
            let sink=journal.sink();
            for i in 0..BRANCHES+JOBS{
                let mut row=if i<BRANCHES{
                    json!({"kind":"quinn_branch","seq":max,"event":[max,max,max,max,max,max,max,max]})
                }else{
                    json!({"kind":"pending_range","actual":max,"span":[max,max,max,max,max]})
                };
                row["session"]=json!(max);
                row["connection"]=json!(max);
                row["peer"]=json!(max);
                row["at"]=json!(max);
                sink(row);
            }
            let large=|kind:&str|json!({"kind":kind,"at":max,"pad":"x".repeat(930)});
            sink(large("stats"));
            sink(large("writer_interval"));
            let used={
                let state=journal.state.lock().unwrap();
                assert_eq!(state.loss,None,"snapshot packing");
                assert_eq!(state.high,state.bytes.div_ceil(WIDTH),"tight packing");
                assert_eq!(state.n,SNAPSHOT as u64);
                assert!(state.high<=(BRANCHES+JOBS).div_ceil(2)+2);
                state.high
            };
            if overflow{
                for _ in 0..=QUEUE{
                    if journal.state.lock().unwrap().loss.is_some(){break;}
                    sink(large("padding"));
                }
                assert!(journal.state.lock().unwrap().loss.is_some(),"queue overflow evidence");
                sink(json!({"kind":"disconnect","at":max}));
            }
            drop(sink);
            resume.send(()).unwrap();
            let sealed=journal.seal(max,json!({}),"closed").expect("complete packed lines");
            let bytes=std::fs::read(path.join("seal")).unwrap();
            let disk:Value=serde_json::from_slice(&bytes).unwrap();
            assert_eq!(disk[0],sealed);
            let kept=sealed["last"].as_u64().unwrap() as usize;
            assert!(if overflow{kept>SNAPSHOT}else{kept==SNAPSHOT},"snapshot prefix");
            assert_eq!(sealed["last"],kept);
            assert_eq!(sealed["high"],if overflow{QUEUE}else{used});
            assert_eq!(sealed["lost"],if overflow{2}else{0});
            assert_eq!(sealed["first_loss"],if overflow{json!([kept+1,max,"relay","queue"])}else{Value::Null});
            if overflow{assert_eq!(sealed["attempted"]["disconnect"],1);}
            let file=File::open(path.join("00000.i1")).unwrap();
            let mut lines=BufReader::new(file).lines().skip(1);
            for n in 1..=kept{
                let row:Value=serde_json::from_str(&lines.next().unwrap().unwrap()).unwrap();
                assert_eq!(row[0],n);
            }
            assert!(lines.next().unwrap().unwrap().starts_with("[\"end\","));
            assert!(lines.next().is_none());
            println!("snapshot={SNAPSHOT} slots={used} high={} bytes={} kept={kept} lost={} first_loss={}",
                     sealed["high"],sealed["bytes_high"],sealed["lost"],sealed["first_loss"]);
            std::fs::remove_file(path.join("00000.i1")).unwrap();
            std::fs::remove_file(path.join("seal")).unwrap();
            std::fs::remove_dir(path).unwrap();
        }
    }
}

#[test]
fn lite_outstanding_sink() {
    #[derive(Default)] struct Stub;
    impl Hash for Stub {
        fn update(&mut self,_:&[u8]){}
        fn finish(self)->String{"fixture".into()}
    }
    let path=std::env::temp_dir().join(format!("lost-{}",uuid::Uuid::new_v4()));
    let journal=Journal::<Stub>::start(&path,1,"relay").unwrap();
    let late=journal.sink();
    late(json!({"kind":"ready","at":1}));
    let _=journal.seal(2,json!({}),"closed");
    let bytes=std::fs::read(path.join("seal")).unwrap();
    let seal:Value=serde_json::from_slice(&bytes).unwrap_or(Value::Null);
    assert_eq!(seal[0]["status"],"failed","reserved failure seal");
    assert_eq!(seal[0]["error"],"outstanding producers");
    assert_eq!(seal[0]["last"],1,"recoverable prefix");
    drop(late);
}

/// Lowercase hex, little-endian u64 arrays. No float or delimiter ambiguity.
pub fn packed<const N:usize>(rows:&[[u64;N]])->String {
    const HEX:&[u8]=b"0123456789abcdef";
    let mut out=String::with_capacity(rows.len()*N*16);
    for byte in rows.iter().flatten().flat_map(|x|x.to_le_bytes()) {
        out.push(HEX[(byte>>4) as usize] as char);
        out.push(HEX[(byte&15) as usize] as char);
    }
    out
}

#[test]
fn w4_aggregate_and_burst(){
    let (tx,_rx)=mpsc::sync_channel(QUEUE+1);
    let mut state=State::<1792>{budget:12<<30,..Default::default()};
    assert_eq!(packed(&[[1,0x1234]]),"01000000000000003412000000000000");
    let mut row=json!({"kind":"poll","at":2,"data":"a".repeat(1120)});
    stamp_order(&mut row,42);
    assert_eq!(row["lock_order"],42);
    state.put(&tx,"relay",2,row.clone());
    assert_eq!(state.loss,None);
    state.put(&tx,"relay",2,row);
    assert!(state.loss.is_some(),"total encoded cap");
}

#[test]
fn w4_reservation(){
    let path=std::env::temp_dir().join(format!("w4-{}",uuid::Uuid::new_v4()));
    type J=I2Journal<tests::TestHash>;
    assert!(J::start(&path,1,"relay").is_err());
    assert!(!path.exists());
    let failures=Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let seen=failures.clone();
    let stop=Arc::new(move||{seen.fetch_add(1,std::sync::atomic::Ordering::Relaxed);});
    assert!(J::start_i2(&path,1,"relay",1,stop.clone()).is_err());
    let j=J::start_i2(&path,1,"relay",RESERVE as u64+3584,stop).unwrap();
    j.sink()(json!({"kind":"poll","at":1}));
    j.sink()(json!({"kind":"disconnect","at":2}));
    assert!(j.watermark().3);
    assert_eq!(failures.load(std::sync::atomic::Ordering::Relaxed),1);
    assert!(j.seal(3,json!({}),"closed").is_err());
    let bytes=std::fs::read(path.join("seal")).unwrap();
    let seal:Value=serde_json::from_slice(&bytes).unwrap();
    assert_eq!(seal[0]["lost"],2);
    assert_eq!(seal[0]["status"],"failed");
    assert!(!path.join("00000.i1").exists());
    std::fs::remove_file(path.join("seal")).unwrap();
    std::fs::remove_dir(path).unwrap();
}

#[test]
fn w4_extension(){
    let path=std::env::temp_dir().join(format!("w4-{}",uuid::Uuid::new_v4()));
    let j=I2Journal::<tests::TestHash>::start_i2(&path,1,"relay",RESERVE as u64,Arc::new(||{})).unwrap();
    assert!(j.extend_i2(RESERVE as u64).is_err());
    j.extend_i2(2<<20).unwrap();
    j.sink()(json!({"kind":"ready","at":1}));
    assert!(!j.watermark().3);
    let seal=j.seal(2,json!({}),"closed").unwrap();
    assert_eq!(seal["reserved_B"],2<<20);
    std::fs::remove_file(path.join("00000.i1")).unwrap();
    std::fs::remove_file(path.join("seal")).unwrap();
    std::fs::remove_dir(path).unwrap();
}

#[test]
fn w4_stalled(){
    use std::io::{BufRead,BufReader};
    #[derive(Default)]
    struct LocalHash(moq_native_ietf::I1Hash);
    impl Hash for LocalHash{
        fn update(&mut self,b:&[u8]){moq_native_ietf::JournalHash::update(&mut self.0,b)}
        fn finish(self)->String{moq_native_ietf::JournalHash::finish(self.0)}
    }
    let export=std::env::var_os("I2_QUEUE_EVIDENCE");
    let path=export.as_ref().map(PathBuf::from).unwrap_or_else(||
        std::env::temp_dir().join(format!("w4-{}",uuid::Uuid::new_v4())));
    let (resume,wait)=mpsc::channel();
    let (stop,observed)=mpsc::channel();
    let j=I2Journal::<LocalHash>::reserved(&path,1,"relay",1<<30,
        Arc::new(move||stop.send(()).unwrap()),move||{let _=wait.recv();}).unwrap();
    let sink=j.sink();
    let max=u64::MAX;
    let branches=packed(&[[max;8];6]);
    let pending=packed(&[[max;5];10]);
    let mut n=0u64;
    for (kind,count,data) in [("i2_branches",4*32768usize.div_ceil(6),&branches),
        ("i2_pending",4*13496usize.div_ceil(10),&pending),
        ("i2_tail",4*32768usize.div_ceil(6),&branches),
        ("i2_branches",2*QUEUE,&branches)] {
        for _ in 0..count{
            sink(json!({"at":max,"kind":kind,"connection":3,"session":max,
                "actual":max,"peer":47805,"first":max,"data":data}));
            if j.watermark().3{break;}
            n+=1;
        }
        if j.watermark().3{break;}
    }
    sink(json!({"kind":"disconnect","at":499}));
    drop(sink);
    assert_eq!(j.watermark().1,QUEUE);
    observed.try_recv().unwrap();
    resume.send(()).unwrap();
    assert!(j.seal(max,json!({}),"closed").is_err());
    let bytes=std::fs::read(path.join("seal")).unwrap();
    let seal:Value=serde_json::from_slice(&bytes).unwrap();
    assert_eq!(seal[0]["first_loss"],json!([n+1,max,"relay","queue"]));
    assert_eq!(seal[0]["lost"],2);
    assert_eq!(seal[0]["earliest_loss_us"],499,"loss lower bound");
    assert_eq!(seal[0]["last"],n);
    assert_eq!(seal[0]["queued_B"],seal[0]["drained_B"]);
    assert!(observed.try_recv().is_err(),"one stop notification");
    if export.is_some(){return;}
    assert_eq!(seal[0]["attempted"]["disconnect"],1);
    println!("W4 stalled prefix {n} bytes {}",seal[0]["bytes_high"]);
    let mut i=0;
    for shard in 0..n.div_ceil(SHARD){
        let name=path.join(format!("{shard:05}.i1"));
        let mut lines=BufReader::new(File::open(&name).unwrap()).lines().skip(1);
        while i<n.min((shard+1)*SHARD){
            i+=1;
            let row:Value=serde_json::from_str(&lines.next().unwrap().unwrap()).unwrap();
            assert_eq!(row[0],i);
        }
        assert!(lines.next().unwrap().unwrap().starts_with("[\"end\","));
        assert!(lines.next().is_none());
        std::fs::remove_file(name).unwrap();
    }
    std::fs::remove_file(path.join("seal")).unwrap();
    std::fs::remove_dir(path).unwrap();
}

#[test]
fn i2_concurrent_envelope() {
    // No drain credit. Feed the real byte packer a simultaneous terminal
    // snapshot from four sessions, then terminal, gate and churn traffic.
    let (tx,_rx)=mpsc::sync_channel(QUEUE+1);
    let mut state=State::<1792>{budget:935<<20,..Default::default()}; // RECORD 22 concurrent relay share
    let m=u64::MAX;
    let branches=packed(&[[m;8];6]);
    let pending=packed(&[[m;5];10]);
    let order=json!({"at_us":m,"seq":m});
    let mut push=|mut x:Value,n:usize|{
        x["at"]=json!(m);
        for _ in 0..n {state.put(&tx,"relay",2097152,x.clone());}
    };
    for c in 0..4{
        push(json!({"kind":"i2_branches","connection":c,"session":m,"actual":m,"peer":47805,
                    "lock_order":m,"first":m,"data":branches}),32768usize.div_ceil(6));
        push(json!({"kind":"i2_pending","connection":c,"session":m,"actual":m,"peer":47805,
                    "lock_order":m,"data":pending}),13496usize.div_ceil(10));
        push(json!({"kind":"i2_tail","observer":m,"data":branches}),32768usize.div_ceil(6));
        push(json!({"kind":"i2_counters","actual":m,"last":m,"data":packed(&[[m;16];2])}),1);
        push(json!({"kind":"writer_interval","scheduled":m,"actual":m,"classes":vec![vec![m;3];3]}),1);
        push(json!({"kind":"i2_disposal","observer":m,"rows":32768,"lost":0,"counters":vec![m;16]}),1);
    }
    push(json!({"kind":"sub_charge","connection":1,"session":m,"action":"release","id":6722,
                "group":419,"bytes":262144,"attempt":11816,"order":order,"jobs":11815,"total":100663296}),11816);
    push(json!({"kind":"sub_fence","id":6722,"cause":"removal","order":order,"track_seq":m}),3360);
    push(json!({"kind":"sub_task","id":m,"work":"writer","action":"free","count":16383}),16384);
    push(json!({"kind":"poll_totals","alias":6722,"group":419,"object":0,"session":m,
                "connection":1,"peer":47805,"bytes":262144,"pending":m,"progress":m}),3*11816);
    drop(push);
    println!("I2 envelope {} attempted, {} B, {} slots, loss {:?}",state.n,state.encoded,state.high,state.loss);
    assert_eq!((state.n,state.high),(116116,27640));
    assert!(state.loss.is_none(),"original combined envelope");
    for _ in 0..QUEUE{
        state.put(&tx,"relay",2097152,json!({"at":m,"kind":"shutdown","detail":"x".repeat(1500)}));
        if state.loss.is_some(){break;}
    }
    let watermark=state.encoded;
    assert_eq!(state.high,QUEUE);
    let first=state.loss.clone().expect("stalled envelope must refuse");
    assert_eq!(first[3],"queue");
    state.put(&tx,"relay",2097152,json!({"kind":"shutdown","at":m}));
    assert_eq!(state.encoded,watermark);
    assert_eq!(state.loss,Some(first));
}

#[cfg(test)]
mod loss_checks {
    use super::*;
    use super::tests::TestHash;
    include!("record_loss_checks.rs");
}
