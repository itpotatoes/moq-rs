//! Current-thread debug driver for the role unit test. The clock, the
//! transport and all meter and dispatch operations remain owned by Link.
use super::Link;
use std::cell::Cell;
#[derive(Clone, Copy, Default)]
pub struct Pause {
    pub control: bool,
    pub report: [bool;3],
    pub downstream: bool,
    pub deferred: [Option<u64>;2],
    pub fifo: bool,
    pub stop: Option<(u64,(usize,u8),usize)>,
}
thread_local! {pub static DRIVER:Cell<Option<Pause>>=const{Cell::new(None)};}
pub(super) fn active()->bool {DRIVER.get().is_some()}
pub(super) fn limit(alias:u64,key:Option<(usize,u8)>)->Option<usize>{
    DRIVER.get()?.stop.filter(|(id,k,_)|*id==alias && Some(*k)==key).map(|s|s.2)
}
pub(in crate::session) async fn ready(link:&Link){
    let Some(v)=link.viewer else{return};
    while let Some(p)=DRIVER.get(){
        if !(link.relay && v==0 && p.control){break}
        tokio::task::yield_now().await;
    }
}

// A delay before polling is a real delay to the native read operation.
// In particular a held report must not acquire a spurious early read stamp.
pub(super) async fn read<T>(link:&Link,id:u64,read:impl std::future::Future<Output=T>)->T{
    let mut read=std::pin::pin!(read);
    std::future::poll_fn(|cx|{
        if let (Some(p),Some(v))=(DRIVER.get(),link.viewer){
            if if link.relay {p.report[v as usize]} else {v==0 && (p.downstream || p.deferred.contains(&Some(id)))} {
                cx.waker().wake_by_ref();
                return std::task::Poll::Pending;
            }
        }
        read.as_mut().poll(cx)
    }).await
}

// Synthetic transport boundary for the role upload test. Feed the same
// stamped object and completion map used after a native stream read.
use crate::serve::{ObjectStamp, SubgroupObjectWriter, SubgroupsWriter, Track};
use std::sync::Arc;

impl Link {
    pub fn offline_track(&self, alias:u64, track:&Arc<Track>) {
        self.bind(alias,track,true,false).unwrap();
    }
    pub fn offline_visual(&self, groups:&mut SubgroupsWriter, tier:u8, raw:u64, size:usize)
        -> SubgroupObjectWriter {
        let mut group=groups.append(1).unwrap();
        self.lookup(2*tier as u64+1,raw,&groups.info,group.group_id).unwrap();
        self.reserve_visual((group.group_id as usize,tier),size).unwrap();
        let stamp=ObjectStamp{origin_us:self.now(),wire:Some((raw,0))};
        group.create_stamped(size,None,tokio::time::Instant::now(),Some(stamp)).unwrap()
    }
    pub fn offline_settle(&self, tier:u8, raw:u64, complete:bool) {
        if complete { self.complete(raw,0,self.now()); }
        let mut rx=self.rx.lock().unwrap();
        rx.get_mut(&(2*tier as u64+1)).unwrap().life.settle(raw).unwrap();
    }
    pub fn offline_close(&self, tier:u8) {
        let mut rx=self.rx.lock().unwrap();
        let life=&mut rx.get_mut(&(2*tier as u64+1)).unwrap().life;
        life.end(life.ids.len() as u64,0).unwrap();
        life.close(false).unwrap();
        life.join().unwrap();
        life.retire().unwrap();
    }
}
