//! Cooperative lock shared with i1.launch.Interlock. Arm before readiness.
use super::*;
use std::{fs::{File,OpenOptions},io::{self,Write},os::unix::fs::OpenOptionsExt,path::{Path,PathBuf}};

pub(super) struct Binding{
    directory:PathBuf,role:String,key:String,generation:u64,
}
impl Link{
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
