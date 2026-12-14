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
