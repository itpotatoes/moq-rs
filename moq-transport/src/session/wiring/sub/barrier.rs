//! Lifecycle B only. W2 connects the three signals to its exercise.
//! No mask, time, availability or payload goes through the barrier.
use super::*;

#[derive(Debug,Clone,Copy,Eq,PartialEq)]
pub enum Signal { Visible, Partial, OpenBeforePrefix }

pub(in crate::session::wiring) struct Barrier {
    tier:u8,
    visible:AtomicBool,
    partial:AtomicBool,
    acquired:AtomicBool,
    cancel:tokio::sync::watch::Sender<bool>,
    notify:Arc<dyn Fn(Key,Signal)+Send+Sync>,
}

impl Link {
    /// Only the relay upload and v1 leg participate. Disabled on I2 arms.
    pub fn lifecycle_b(&self,tier:u8,notify:Arc<dyn Fn(Key,Signal)+Send+Sync>)->Result<()>{
        if !(1..=32).contains(&tier) || !self.relay || !matches!(self.viewer,None|Some(1)) ||
            self.i2.get().is_some() {return Err(SessionError::RoleViolation);}
        self.barrier.set(Barrier{tier,visible:false.into(),partial:false.into(),acquired:false.into(),
            cancel:tokio::sync::watch::Sender::new(false),notify}).map_err(|_|SessionError::Duplicate)
    }

    pub(in crate::session) fn barrier_read(&self,id:u64,group:u64,partial:bool){
        let Some(b)=self.barrier.get() else{return;};
        if self.viewer.is_some() || group!=3{return;}
        let rx=self.rx.lock().unwrap();
        let tier=rx.get(&id).and_then(|r|wire::tier(r.track.name.as_ref()).ok());
        drop(rx);
        if tier!=Some(b.tier){return;}
        let (flag,signal)=if partial {(&b.partial,Signal::Partial)}else{(&b.visible,Signal::Visible)};
        if !flag.swap(true,Ordering::AcqRel){(b.notify)((3,b.tier),signal);}
    }

    pub(in crate::session::wiring) async fn before_prefix(&self,key:Option<Key>)->Result<()>{
        let (Some(b),Some(key))=(self.barrier.get(),key) else{return Ok(())};
        if self.viewer!=Some(1) || key.0<4{return Ok(());}
        if !b.acquired.swap(true,Ordering::AcqRel){(b.notify)(key,Signal::OpenBeforePrefix);}
        Self::wait(&b.cancel).await;
        Err(serve::ServeError::Cancel.into())
    }

    pub fn cancel_lifecycle_v1(&self)->Result<()>{
        let b=self.barrier.get().ok_or(SessionError::RoleViolation)?;
        if self.viewer!=Some(1) || !b.acquired.load(Ordering::Acquire) || *b.cancel.borrow() {
            return Err(SessionError::RoleViolation);
        }
        let gate=self.gate.get().ok_or(SessionError::Internal)?;
        gate.with(|s|s.gate().disconnect(self.now())).map_err(|_|SessionError::Internal)?;
        b.cancel.send_replace(true);
        Ok(())
    }
}
