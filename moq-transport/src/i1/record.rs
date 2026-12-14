//! Native process journal. Same byte format as i1/records.py.
//! The application supplies the SHA-256 implementation from its TLS dependency.
use super::Result;
use crate::session::wiring::Sink;
use serde_json::{Value,json};
use std::{collections::{BTreeMap,VecDeque}, fs::{File,OpenOptions}, io::{Seek,Write},
    path::{Path,PathBuf},sync::{Arc,Mutex,mpsc},thread};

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
    encoded:u64,
    attempted:BTreeMap<String,u64>,
    n:u64,bytes:usize,slots:VecDeque<Slot<W>>,high:usize,peak:usize,
    loss:Option<Value>, closed:bool,
}
impl<const W:usize> State<W>{
    fn put(&mut self,tx:&mpsc::SyncSender<bool>,role:&str,cap:u64,mut row:Value){
        self.n+=1;
        let at=row["at"].as_u64();
        let kind=row["kind"].as_str().filter(|k|!k.is_empty() && k.len()<=48 && k.is_ascii());
        let kind=kind.filter(|k|self.attempted.len()<128 || self.attempted.contains_key(*k)).unwrap_or("schema_error").to_owned();
        *self.attempted.entry(kind.clone()).or_default()+=1;
        if self.loss.is_some(){return;}
        if self.closed || self.n>cap || at.is_none() || kind=="schema_error"{
            self.loss=Some(json!([self.n,at,role,"quota or schema"]));return;
        }
        row.as_object_mut().unwrap().remove("at");
        row.as_object_mut().unwrap().remove("kind");
        let raw=encode(&json!([self.n,at,kind,role,row]));
        if raw.len()>W || self.encoded+raw.len() as u64>cap*WIDTH as u64{
            self.loss=Some(json!([self.n,at,role,"width"]));return;
        }
        let head=self.slots.back().map_or(0,|s|(W-s.len).min(raw.len()));
        if head<raw.len() && (self.slots.len()==QUEUE || tx.try_send(true).is_err()){
            self.loss=Some(json!([self.n,at,role,"queue"]));return;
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
        self.encoded+=raw.len() as u64;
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
        if W!=WIDTH && W!=1792{return Err("queue size");}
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
        let state=Arc::new(Mutex::new(State::<W>{slots:VecDeque::with_capacity(QUEUE),..State::default()}));
        let s=state.clone();
        let sink:Sink=Arc::new(move|row|s.lock().unwrap().put(&tx,role,cap,row));
        let s=state.clone();
        let writer=thread::spawn(move||{
            before_drain();
            let mut line=Vec::with_capacity(W);
            for more in rx{
                if !more{break;}
                let slot={
                    let mut state=s.lock().unwrap();
                    let slot=state.slots.pop_front().ok_or("missing slot")?;
                    state.bytes-=slot.len;
                    slot
                };
                for raw in slot.bytes[..slot.len].split_inclusive(|&b|b==b'\n'){
                    if line.len()+raw.len()>W{return Err("record width");}
                    line.extend_from_slice(raw);
                    if raw.ends_with(b"\n"){
                        consumer.record(&line)?;
                        line.clear();
                    }
                }
            }
            if !line.is_empty(){return Err("partial record");}
            consumer.finish()?;
            Ok(consumer)
        });
        Ok(Self{stop,sink,state,writer,reserve,cap})
    }
    /// Queue peak (bytes, slots), cumulative admitted bytes and sticky loss.
    pub fn watermark(&self)->(usize,usize,u64,bool) {
        let s=self.state.lock().unwrap();
        (s.peak,s.high,s.encoded,s.loss.is_some())
    }
    pub fn sink(&self)->Sink{self.sink.clone()}
    pub fn seal(mut self,through:u64,balances:Value,status:&str)->Result<Value>{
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
            seal["slot_B"]=json!(W);
        }
        let raw=encode(&json!([seal,hash::<H>(&encode(&seal))]));
        if raw.len()>RESERVE{return Err("seal overflow");}
        self.reserve.rewind().and_then(|_|self.reserve.write_all(&raw))
            .and_then(|_|self.reserve.set_len(raw.len() as u64)).and_then(|_|self.reserve.sync_all())
            .map_err(|_|"seal")?;
        File::open(c.root).and_then(|d|d.sync_all()).map_err(|_|"directory")?;
        Ok(seal)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::{BufRead,BufReader};

    // The native dependency implements Hash on the non-test crate instance.
    #[derive(Default)]
    struct TestHash;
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
    let mut state=State::<1792>::default();
    assert_eq!(packed(&[[1,0x1234]]),"01000000000000003412000000000000");
    let max=u64::MAX;
    let cap=2097152;
    // No consumer. Four simultaneous branch rings and full job inventories,
    // churn, then full bursts of compact terminal and poll records.
    for (n,bytes,kind) in [
        (4*32768usize.div_ceil(6),768,"i2_branches"),
        (4*13496usize.div_ceil(10),800,"i2_pending"),
        (4*3,1300,"i2_stats"),
        (3360*2,256,"control"),
        (53564,64,"terminal"),
        (53564,64,"poll_totals")
    ] {
        let row=json!({"kind":kind,"at":max,"data":"f".repeat(bytes),"connection":3,
            "session":max,"peer":47805,"actual":max,"first":max});
        for _ in 0..n {state.put(&tx,"relay",cap,row.clone());}
    }
    assert_eq!(state.loss,None,"combined burst");
    assert_eq!(state.high,state.bytes.div_ceil(1792));
    assert!(state.high<QUEUE);
    println!("W4 peak slots={} bytes={} rows={}",state.high,state.bytes,state.n);
    state.encoded=cap*1024;
    state.put(&tx,"relay",cap,json!({"kind":"disconnect","at":max}));
    assert!(state.loss.is_some(),"total encoded cap");
}
