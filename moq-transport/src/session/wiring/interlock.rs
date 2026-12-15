//! Cooperative lock shared with i1.launch.Interlock. Arm before readiness.
use super::*;
use std::{fs::{File,OpenOptions},io::{self,Write},os::unix::fs::OpenOptionsExt,path::{Path,PathBuf}};

pub(super) struct Binding{
    directory:PathBuf,role:String,key:String,generation:u64,
}
impl Link{
    // Keep the inherited I1 path unchanged. An I2 binding becomes visible to
    // revoke only after the arm witness and its directory have been synced.
    pub fn arm_release_i2(&self,directory:&Path,generation:u64)->Result<()>{
        if !(1..1<<63).contains(&generation) || !self.live(){return Err(SessionError::RoleViolation);}
        let role=if self.relay{"relay".to_string()}else{self.viewer.map_or("shared".into(),|v|format!("v{v}"))};
        let leg=self.viewer.map_or("upload".to_string(),|v|v.to_string());
        let key=self.viewer.map_or("upload".to_string(),|v|format!("{v}/session"));
        let record=(||->io::Result<()>{
            let lock=OpenOptions::new().create(true).append(true).open(directory.join("release.lock"))?;
            lock.lock()?;
            let path=directory.join(format!("{role}.arm.{leg}"));
            let tmp=directory.join(format!(".{role}.arm.{leg}.tmp"));
            let mut doc=json!({"version":"mv.i2.arm.1","run":format!("{:016x}",self.observer.run),
                "role":role,"binding":key,"generation":generation,"at":self.now()});
            doc.sort_all_objects();
            let mut f=OpenOptions::new().create_new(true).write(true).mode(0o400).open(&tmp)?;
            serde_json::to_writer(&mut f,&doc)?;
            f.write_all(b"\n")?;
            f.sync_all()?;
            std::fs::hard_link(&tmp,&path)?;
            std::fs::remove_file(tmp)?;
            File::open(directory)?.sync_all()
        })();
        record.map_err(|_|SessionError::Internal)?;
        self.arm_release(directory,generation)
    }
    pub fn arm_release(&self,directory:&Path,generation:u64)->Result<()>{
        let role=if self.relay{"relay".to_string()}else{self.viewer.map_or("shared".into(),|v|format!("v{v}"))};
        let key=self.viewer.map_or("upload".into(),|v|format!("{v}/session"));
        if generation==0 || !self.live() || !directory.is_dir() {return Err(SessionError::RoleViolation);}
        self.interlock.set(Binding{directory:directory.into(),role,key,generation}).map_err(|_|SessionError::Duplicate)?;
        if !self.live(){return Err(SessionError::Internal);}
        Ok(())
    }
}
impl Binding{
    pub(super) fn revoke(&self,link:&Link)->io::Result<()>{
        let lock=OpenOptions::new().create(true).append(true).open(self.directory.join("release.lock"))?;
        lock.lock()?;
        if link.revoked.swap(true,Ordering::AcqRel){return Ok(());}
        let path=self.directory.join(format!("{}.revoked",self.role));
        if path.try_exists()?{return Ok(());} // another link already revoked this role
        let mut doc=json!({"at":link.now(),"binding":self.key,"generation":self.generation,
            "post":self.directory.join("release.json").try_exists()?});
        doc.sort_all_objects();
        let mut f=OpenOptions::new().write(true).create_new(true).mode(0o400).open(path)?;
        serde_json::to_writer(&mut f,&doc)?;
        f.write_all(b"\n")?;
        f.sync_all()?;
        File::open(&self.directory)?.sync_all()
    }
}

#[cfg(test)]
#[test]
fn locked_revocation(){
    for post in [false,true]{
        let dir=std::env::temp_dir().join(format!("revocation-{}",uuid::Uuid::new_v4()));
        std::fs::create_dir(&dir).unwrap();
        let link=Observer::new(1,||99,Arc::new(|_|{})).link(true,Some(0),"127.0.0.1:47800".parse().unwrap(),100).unwrap();
        link.arm_release(&dir,3).unwrap();
        let lock=File::create_new(dir.join("release.lock")).unwrap();
        lock.lock().unwrap();
        let child=link.clone();
        let (tx,rx)=std::sync::mpsc::channel();
        let work=std::thread::spawn(move||{tx.send(()).unwrap();child.revoke("end");});
        rx.recv().unwrap();
        std::thread::sleep(std::time::Duration::from_millis(20));
        assert!(link.live());
        if post{File::create_new(dir.join("release.json")).unwrap();}
        drop(lock);
        work.join().unwrap();
        assert!(!link.live());
        let doc=std::fs::read(dir.join("relay.revoked")).unwrap();
        assert_eq!(serde_json::from_slice::<Value>(&doc).unwrap(),json!({"at":99,"generation":3,"binding":"0/session","post":post}));
        for f in ["release.lock","relay.revoked","release.json"].into_iter().take(if post{3}else{2}){
            std::fs::remove_file(dir.join(f)).unwrap();
        }
        std::fs::remove_dir(dir).unwrap();
    }
}

// W8: live generation readback for the I2 release interlock. Appended so the
// registered revocation site above keeps its location.
impl Link{
    /// (role, binding key, armed generation) for the ready document, only while
    /// the armed session is live. A revoked or unarmed session fails closed.
    pub fn release_readback(&self)->Result<(String,String,u64)>{
        let b=self.interlock.get().ok_or(SessionError::RoleViolation)?;
        if !self.live(){return Err(SessionError::Internal);}
        Ok((b.role.clone(),b.key.clone(),b.generation))
    }
}

#[cfg(test)]
#[test]
fn release_readback(){
    let dir=std::env::temp_dir().join(format!("readback-{}",uuid::Uuid::new_v4()));
    std::fs::create_dir(&dir).unwrap();
    let link=Observer::new(1,||99,Arc::new(|_|{})).link(false,Some(2),"127.0.0.1:47800".parse().unwrap(),100).unwrap();
    assert!(link.release_readback().is_err());
    link.arm_release(&dir,7).unwrap();
    assert_eq!(link.release_readback().unwrap(),("v2".to_string(),"2/session".to_string(),7));
    link.revoke("end");
    assert!(link.release_readback().is_err());
    let doc:Value=serde_json::from_slice(&std::fs::read(dir.join("v2.revoked")).unwrap()).unwrap();
    assert_eq!(doc,json!({"at":99,"binding":"2/session","generation":7,"post":false}));
    std::fs::remove_dir_all(dir).unwrap();
}
