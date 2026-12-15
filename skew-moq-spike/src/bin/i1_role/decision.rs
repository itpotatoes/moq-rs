//! Cross-process ordering with i2.entry. Every call opens its own flock
//! description. The only shared mutable data is a two-line append-only file.
use super::{canonical, encode};
use anyhow::{bail, ensure, Result};
use serde_json::json;
use std::{fs::{File, OpenOptions, Permissions}, io::{Read, Write},
    os::unix::fs::{MetadataExt,OpenOptionsExt,PermissionsExt},
    path::{Path,PathBuf}, time::{Duration, Instant}};

#[derive(Clone)]
pub struct Decision {
    path: PathBuf,
    id: (u64,u64),
    run: String,
}
#[derive(Default)]
struct State {
    published: Option<u64>,
    inhibited: bool,
}

impl Decision {
    pub fn open(dir:&Path, run:&str)->Result<Self> {
        let path=dir.join("decision.lock");
        let m=std::fs::symlink_metadata(&path)?;
        let gate=Self{path,id:(m.dev(),m.ino()),run:run.into()};
        gate.read(|_,_|Ok(()))?;
        Ok(gate)
    }

    fn read<T>(&self, f:impl FnOnce(&mut File,State)->Result<T>)->Result<T>{
        let mut file=OpenOptions::new().read(true).append(true).custom_flags(libc::O_NOFOLLOW|libc::O_NONBLOCK).open(&self.path)?;
        let start=Instant::now();
        loop {
            match file.try_lock(){
                Ok(())=>break,
                Err(std::fs::TryLockError::WouldBlock) if start.elapsed()<Duration::from_millis(20)=>std::thread::yield_now(),
                Err(e)=>bail!("decision lock: {e}"),
            }
        }
        let m=file.metadata()?;
        ensure!(m.is_file() && m.nlink()==1 && m.mode()&0o777==0o600 && (m.dev(),m.ino())==self.id && m.len()<=1024,"decision identity");
        let mut bytes=Vec::new();
        file.read_to_end(&mut bytes)?;
        let mut state=State::default();
        for (i,line) in bytes.split_inclusive(|c|*c==b'\n').enumerate(){
            let doc=canonical(line)?;
            let at=doc["at"].as_u64().ok_or_else(||anyhow::anyhow!("decision clock"))?;
            let source=doc["source"].as_str().unwrap_or("");
            let action=doc["state"].as_str().unwrap_or("");
            ensure!(line.len()<=512 && !state.inhibited && doc==json!({
                "version":"mv.i2.decision.1","run":self.run,"at":at,"order":i+1,"state":action,"source":source
            }),"decision sequence");
            match (source,action) {
                ("launcher","PUBLISHED") if i==0=>state.published=Some(at),
                ("guard"|"launcher"|"relay"|"shared"|"proxy"|"v0"|"v1"|"v2","INHIBITED")
                    if state.published.is_none_or(|p|at>=p)=>state.inhibited=true,
                _=>bail!("decision history"),
            }
        }
        f(&mut file,state)
    }

    pub fn running(&self)->Result<()>{
        self.read(|_,s|{ensure!(!s.inhibited,"inhibited");Ok(())})
    }

    pub fn healthy(&self, published:bool)->Result<()> {
        self.read(|_,s|{ensure!(!s.inhibited && s.published.is_some()==published,"inactive release");Ok(())})
    }

    pub fn observed(&self, earliest:u64, now:u64, latest:u64)->Result<()>{
        self.read(|_,s|{ensure!(s.published.is_some_and(|t|earliest<=t && t<=now.min(latest)),"publication order");Ok(())})
    }

    // The first loss is ordered synchronously. Sync after unlocking on a
    // separate thread, joined by the recorder during teardown.
    pub fn inhibit(&self, source:&str, clock:fn()->u64)->Result<File>{
        let r=self.read(|file,state|{
            if !state.inhibited {
                let line=encode(&json!({"version":"mv.i2.decision.1","run":self.run,
                    "source":source,"at":clock(),"state":"INHIBITED","order":1+usize::from(state.published.is_some())}))?;
                ensure!(file.write(&line)?==line.len(),"decision append");
            }
            file.unlock()?;
            Ok(file.try_clone()?)
        });
        if r.is_err(){self.poison();}
        r
    }
    pub fn poison(&self){
        if std::fs::symlink_metadata(&self.path).is_ok_and(|m|(m.dev(),m.ino())==self.id){
            let _=std::fs::set_permissions(&self.path,Permissions::from_mode(0));
        }
    }
}

pub struct Trip {
    gate:Decision,
    source:&'static str,
    clock:fn()->u64,
    lost:std::sync::atomic::AtomicBool,
    sync:std::sync::Mutex<Option<std::thread::JoinHandle<Result<()>>>>,
}
impl Trip {
    pub fn new(gate:Decision,source:&'static str,clock:fn()->u64)->Self{
        Self{gate,source,clock,lost:false.into(),sync:Default::default()}
    }
    pub fn failed(&self)->bool{self.lost.load(std::sync::atomic::Ordering::Acquire)}
    pub fn trigger(&self){
        let mut job=self.sync.lock().unwrap();
        if self.failed(){return;}
        let result=self.gate.inhibit(self.source,self.clock);
        self.lost.store(true,std::sync::atomic::Ordering::Release);
        if let Ok(file)=result{
            let gate=self.gate.clone();
            *job=std::thread::Builder::new().name("decision-sync".into()).spawn(move||{
                file.sync_all().inspect_err(|_|gate.poison())?;
                Ok(())
            }).ok();
            if job.is_none(){self.gate.poison();}
        }
    }
}
impl Drop for Trip {
    fn drop(&mut self){
        if let Some(job)=self.sync.get_mut().unwrap().take(){
            if !matches!(job.join(),Ok(Ok(()))){self.gate.poison();}
        }
    }
}

#[cfg(test)]
pub fn init(dir:&Path){
    OpenOptions::new().write(true).create_new(true).mode(0o600).open(dir.join("decision.lock")).unwrap();
}

#[cfg(test)]
pub fn publish(dir:&Path,at:u64){
    // i2.entry.release.Interlock.commit, under its independent decision fd.
    let mut f=OpenOptions::new().append(true).open(dir.join("decision.lock")).unwrap();
    f.lock().unwrap();
    assert_eq!(f.metadata().unwrap().len(),0);
    std::fs::hard_link(dir.join("release.staged"),dir.join("release.json")).unwrap();
    f.write_all(&encode(&json!({"version":"mv.i2.decision.1","run":dir.file_name().unwrap().to_str().unwrap(),
        "at":at,"source":"launcher","order":1,"state":"PUBLISHED"})).unwrap()).unwrap();
    f.unlock().unwrap();
    f.sync_all().unwrap();
}

#[cfg(test)]
#[test]
fn w8_a01_both_orders(){
    for first in [false,true]{
        let d=std::env::temp_dir().join(uuid::Uuid::new_v4().to_string()).join("00000000000000a1");
        std::fs::create_dir_all(&d).unwrap();
        init(&d);
        let gate=Decision::open(&d,"00000000000000a1").unwrap();
        let lock=OpenOptions::new().append(true).open(d.join("decision.lock")).unwrap();
        File::create_new(d.join("release.staged")).unwrap();
        if first {lock.lock().unwrap();}
        let g=gate.clone();
        let t=std::thread::spawn(move||g.inhibit("relay",||100).unwrap().sync_all().unwrap());
        if first {
            std::fs::hard_link(d.join("release.staged"),d.join("release.json")).unwrap();
            (&lock).write_all(&encode(&json!({"version":"mv.i2.decision.1","run":"00000000000000a1",
                "at":100,"source":"launcher","order":1,"state":"PUBLISHED"})).unwrap()).unwrap();
            lock.unlock().unwrap();
        }
        t.join().unwrap();
        gate.inhibit("v0",||101).unwrap();
        assert_eq!(gate.observed(100,100,100).is_ok(),first);
        assert!(gate.healthy(first).is_err());
        assert_eq!(d.join("release.json").exists(),first);
        let bytes=std::fs::read(d.join("decision.lock")).unwrap();
        assert_eq!(bytes.split_inclusive(|b|*b==b'\n').count(),1+usize::from(first));
        super::golden(if first{"post.decision"}else{"pre.decision"},&bytes);
    }
}

#[cfg(test)]
#[path="decision_checks.rs"]
mod contract;
