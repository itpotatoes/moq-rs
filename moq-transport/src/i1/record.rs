//! Native process journal. Same byte format as i1/records.py.
//! The application supplies the SHA-256 implementation from its TLS dependency.
use super::Result;
use crate::session::wiring::Sink;
use serde_json::{Value,json};
use std::{collections::BTreeMap, fs::{File,OpenOptions}, io::{Seek,Write},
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

struct Row{len:u16,bytes:[u8;WIDTH]}
#[derive(Default)]
struct State{
    attempted:BTreeMap<String,u64>,
    n:u64,bytes:usize,depth:usize,high:usize,peak:usize,
    loss:Option<Value>, closed:bool,
}
impl State{
    fn put(&mut self,tx:&mpsc::SyncSender<Row>,role:&str,cap:u64,mut row:Value){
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
        if raw.len()>WIDTH{
            self.loss=Some(json!([self.n,at,role,"width"]));return;
        }
        let mut slot=Row{len:raw.len() as u16,bytes:[0;WIDTH]};
        slot.bytes[..raw.len()].copy_from_slice(&raw);
        if self.depth==QUEUE || tx.try_send(slot).is_err(){
            self.loss=Some(json!([self.n,at,role,"queue"]));return;
        }
        self.bytes+=raw.len();
        self.depth+=1;
        self.high=self.high.max(self.depth);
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
    fn record(&mut self,row:Row)->Result<()>{
        let raw=&row.bytes[..row.len as usize];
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

pub struct Journal<H:Hash>{
    sink:Sink,state:Arc<Mutex<State>>,
    writer:thread::JoinHandle<Result<Consumer<H>>>,reserve:File,cap:u64,
}
impl<H:Hash> Journal<H>{
    pub fn start(root:&Path,run:u64,role:&'static str)->Result<Self>{
        let cap=match role{"relay"=>2097152,"shared"|"v0"|"v1"|"v2"=>1048576,_=>return Err("role")};
        std::fs::create_dir(root).map_err(|_|"journal directory")?;
        let mut reserve=create(&root.join("seal"))?;
        reserve.write_all(&vec![0;RESERVE]).and_then(|_|reserve.sync_all()).map_err(|_|"reserve")?;
        let id=json!(["mv.i1.records.1",format!("{run:016x}"),role]);
        let mut consumer=Consumer::<H>{root:root.into(),chain:hash::<H>(&encode(&id)),id,
            shards:0,n:0,first:0,last:0,counts:Default::default(),hash:H::default(),file:None};
        let (tx,rx)=mpsc::sync_channel::<Row>(QUEUE);
        let state=Arc::new(Mutex::new(State::default()));
        let s=state.clone();
        let sink:Sink=Arc::new(move|row|s.lock().unwrap().put(&tx,role,cap,row));
        let s=state.clone();
        let writer=thread::spawn(move||{
            for row in rx{
                {
                    let mut state=s.lock().unwrap();
                    state.depth-=1;
                    state.bytes-=row.len as usize;
                }
                consumer.record(row)?;
            }
            consumer.finish()?;
            Ok(consumer)
        });
        Ok(Self{sink,state,writer,reserve,cap})
    }
    pub fn sink(&self)->Sink{self.sink.clone()}
    pub fn seal(mut self,through:u64,balances:Value,status:&str)->Result<Value>{
        if Arc::strong_count(&self.sink)!=1{return Err("outstanding producers");}
        self.state.lock().unwrap().closed=true;
        drop(self.sink);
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
        let seal=json!({"id":c.id,"cap":self.cap,"queue":QUEUE,"shard":SHARD,"shards":c.shards,
            "chain":c.chain,"attempted":state.attempted,"persisted":c.counts,"last":c.n,"lost":state.n-c.n,
            "high":state.high,"bytes_high":state.peak,"first_loss":state.loss,"through":through,
            "balances":balances,"status":status,"error":null});
        let raw=encode(&json!([seal,hash::<H>(&encode(&seal))]));
        if raw.len()>RESERVE{return Err("seal overflow");}
        self.reserve.rewind().and_then(|_|self.reserve.write_all(&raw))
            .and_then(|_|self.reserve.set_len(raw.len() as u64)).and_then(|_|self.reserve.sync_all())
            .map_err(|_|"seal")?;
        File::open(c.root).and_then(|d|d.sync_all()).map_err(|_|"directory")?;
        Ok(seal)
    }
}
