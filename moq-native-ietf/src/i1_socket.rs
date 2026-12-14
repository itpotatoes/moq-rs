//! I1 only. Count below Quinn's conversion of non-WouldBlock send errors to Ok.
use crate::quic::clock_monotonic_us as now;
use quinn::{udp::{RecvMeta, Transmit, UdpSocketState}, AsyncUdpSocket, UdpPoller};
use std::{collections::BTreeMap, io::{self, IoSliceMut}, net::SocketAddr,
          os::fd::AsRawFd, pin::Pin, sync::{Arc,Mutex}, task::{ready,Context,Poll}};
use tokio::{io::Interest, net::UdpSocket};

#[derive(Default,Clone,Debug,PartialEq)]
pub struct Traffic {
    pub bytes:u64, pub datagrams:u64, pub batches:u64,
    pub segmented:u64, pub short:u64, pub short_bytes:u64,
}
impl Traffic {
    fn add(&mut self,len:usize,stride:usize){
        self.batches+=1;
        self.bytes+=len as u64;
        let n=if stride==0{1}else{len.div_ceil(stride).max(1)};
        self.datagrams+=n as u64;
        if n>1{
            self.segmented+=n as u64;
            if len%stride!=0{
                self.short+=1;
                self.short_bytes+=(len%stride) as u64;
            }
        }
    }
}

#[derive(Default,Clone,Debug)]
pub struct Peer {
    pub sent:Traffic, pub read:Traffic, pub unread:Traffic,
    pub deferred:Traffic, pub failed:Traffic, pub post:Traffic,
}
#[derive(Clone,Debug,Default)]
pub struct Fence {
    pub at:u64, pub sequence:u64, pub drops:u64, pub inode:u64,
    pub peers:BTreeMap<SocketAddr,Peer>, pub errors:u64, pub batches:u64,
    pub stopped:bool, pub overflow:bool, pub truncated:u64,
    peer_cut:std::collections::BTreeSet<SocketAddr>,
    pub windows:Option<Windows>,
}
/// Physical return-time cut. A delayed snapshot never supplies an earlier D.
#[derive(Clone,Debug,Default)]
pub struct Windows {
    pub t0:u64, pub drain:u64, pub last:u64,
    pub bins:BTreeMap<(SocketAddr,i64,bool),Peer>,
    pub cut:BTreeMap<SocketAddr,Peer>,
}

#[derive(Copy,Clone)]
enum Side { Sent, Read, Unread, Deferred, Failed, Post }

impl Peer {
    fn add(&mut self,kind:Side,len:usize,stride:usize){
        match kind {
            Side::Sent=>&mut self.sent, Side::Read=>&mut self.read,
            Side::Unread=>&mut self.unread, Side::Deferred=>&mut self.deferred,
            Side::Failed=>&mut self.failed, Side::Post=>&mut self.post,
        }.add(len,stride);
    }
}
impl Fence {
    fn account(&mut self,at:u64,addr:SocketAddr,kind:Side,len:usize,stride:usize) {
        let Some(peer)=self.peer(addr) else{return};
        peer.add(kind,len,stride);
        if let Some(w)=self.windows.as_mut(){
            let bin=(at as i128-w.t0 as i128).div_euclid(100_000);
            if at<w.last || !(-200..=250).contains(&bin){
                self.overflow=true;
                return;
            }
            w.last=at;
            if at<=w.drain {
                w.cut.entry(addr).or_default().add(kind,len,stride);
            }
            w.bins.entry((addr,bin as i64,at<=w.drain)).or_default().add(kind,len,stride);
        }
    }
    fn peer(&mut self,addr:SocketAddr)->Option<&mut Peer>{
        if !addr.ip().is_loopback() || (!self.peers.contains_key(&addr) && self.peers.len()>=8){
            self.overflow=true;
            return None;
        }
        Some(self.peers.entry(addr).or_default())
    }
    fn close_identity(&mut self,id:u64,drops:u64)->io::Result<()>{
        if self.inode!=id || drops<self.drops{return Err(io::ErrorKind::InvalidData.into());}
        self.drops=drops;
        Ok(())
    }
    fn receive(&mut self,at:u64,meta:&[RecvMeta],drain:bool){
        self.sequence+=1;
        self.batches+=1;
        for item in meta{
            self.account(at,item.addr,if drain{Side::Unread}else{Side::Read},item.len,item.stride);
        }
    }
}
#[derive(Debug)]
pub struct Socket {
    io:UdpSocket, state:UdpSocketState, arm:Fence, totals:Mutex<Fence>
}
fn identity(io:&UdpSocket)->io::Result<(u64,u64)>{
    let path=std::fs::read_link(format!("/proc/self/fd/{}",io.as_raw_fd()))?;
    let inode=path.to_str().and_then(|p|p.strip_prefix("socket:[")).and_then(|p|p.strip_suffix(']'))
        .ok_or(io::ErrorKind::InvalidData)?;
    let table=std::fs::read_to_string("/proc/self/net/udp")?;
    for line in table.lines().skip(1){
        let fields:Vec<_>=line.split_whitespace().collect();
        if fields.get(9)==Some(&inode){
            return Ok((inode.parse().map_err(|_|io::ErrorKind::InvalidData)?,
                fields.last().unwrap().parse().map_err(|_|io::ErrorKind::InvalidData)?));
        }
    }
    Err(io::ErrorKind::NotFound.into())
}
impl Socket {
    /// Construct immediately after bind, before creating the endpoint. Supply
    /// this same socket via Config::with_socket_wrapper and retain a fence handle.
    pub fn arm(bound:&std::net::UdpSocket)->io::Result<Arc<Self>>{
        Self::arm_inner(bound,None)
    }
    pub fn arm_i2(bound:&std::net::UdpSocket,t0:u64,drain:u64)->io::Result<Arc<Self>>{
        if drain<=t0{return Err(io::ErrorKind::InvalidInput.into());}
        Self::arm_inner(bound,Some(Windows{t0,drain,..Default::default()}))
    }
    fn arm_inner(bound:&std::net::UdpSocket,windows:Option<Windows>)->io::Result<Arc<Self>>{
        if !bound.local_addr()?.ip().is_loopback() || !bound.local_addr()?.is_ipv4(){
            return Err(io::ErrorKind::InvalidInput.into());
        }
        let socket=bound.try_clone()?;
        socket.set_nonblocking(true)?;
        let state=UdpSocketState::new((&socket).into())?;
        let io=UdpSocket::from_std(socket)?;
        let (inode,drops)=identity(&io)?;
        let arm=Fence{inode,drops,at:now(),windows,..Default::default()};
        Ok(Arc::new(Self{io,state,totals:Mutex::new(arm.clone()),arm}))
    }
    /// The caller holds the common leg fence while stopping the peer receiver.
    pub fn fence_destination(&self,peer:SocketAddr)->io::Result<Fence>{
        let mut state=self.totals.lock().unwrap();
        if state.peer(peer).is_none() || !state.peer_cut.insert(peer){return Err(io::ErrorKind::InvalidInput.into());}
        state.sequence+=1;
        state.at=now();
        Ok(state.clone())
    }
    pub fn start(&self)->Fence{self.arm.clone()}
    pub fn snapshot(&self)->Fence{
        let mut s=self.totals.lock().unwrap();
        s.sequence+=1;
        let mut out=s.clone();
        out.at=now();
        out
    }
    /// Caller has fenced senders. Consume unread inventory to EAGAIN and
    /// irrevocably close receive admission under the same lock as poll_recv.
    pub fn cutoff(&self)->io::Result<Fence>{
        let mut s=self.totals.lock().unwrap();
        if s.stopped{return Err(io::ErrorKind::AlreadyExists.into());}
        let mut buf=[0u8;65536];
        let mut meta=[RecvMeta::default()];
        loop {
            match self.state.recv((&self.io).into(),&mut [IoSliceMut::new(&mut buf)],&mut meta) {
                Ok(1)=>s.receive(now(),&meta,true),
                Err(e) if e.kind()==io::ErrorKind::WouldBlock=>break,
                Err(e)=>return Err(e),
                _=>return Err(io::ErrorKind::InvalidData.into()),
            }
        }
        s.stopped=true;
        s.sequence+=1;
        s.at=now();
        let (id,drops)=identity(&self.io)?;
        s.close_identity(id,drops)?;
        Ok(s.clone())
    }
}
struct Writable{
    socket:Arc<Socket>,
    wait:Option<Pin<Box<dyn std::future::Future<Output=io::Result<()>>+Send+Sync>>>,
}
impl std::fmt::Debug for Writable{
    fn fmt(&self,f:&mut std::fmt::Formatter<'_>)->std::fmt::Result{f.write_str("I1Writable")}
}
impl UdpPoller for Writable {
    fn poll_writable(mut self:Pin<&mut Self>,cx:&mut Context<'_>)->Poll<io::Result<()>>{
        if self.wait.is_none(){
            let socket=self.socket.clone();
            self.wait=Some(Box::pin(async move{socket.io.writable().await}));
        }
        let result=self.wait.as_mut().unwrap().as_mut().poll(cx);
        if result.is_ready(){self.wait=None;}
        result
    }
}
impl AsyncUdpSocket for Socket {
    fn create_io_poller(self:Arc<Self>)->Pin<Box<dyn UdpPoller>>{Box::pin(Writable{socket:self,wait:None})}
    fn try_send(&self,t:&Transmit<'_>)->io::Result<()>{
        let mut s=self.totals.lock().unwrap();
        let result=self.io.try_io(Interest::WRITABLE,||self.state.try_send((&self.io).into(),t));
        let returned=now();
        #[cfg(test)] delay_observer();
        let deferred=matches!(&result,Err(e) if e.kind()==io::ErrorKind::WouldBlock);
        let stopped=s.peer_cut.contains(&t.destination);
        s.sequence+=1;
        let kind=if deferred{Side::Deferred}else if result.is_err(){Side::Failed}
            else if stopped || s.stopped{Side::Post}else{Side::Sent};
        s.account(returned,t.destination,kind,t.contents.len(),t.segment_size.unwrap_or(0));
        result
    }
    fn poll_recv(&self,cx:&mut Context<'_>,bufs:&mut [IoSliceMut<'_>],meta:&mut [RecvMeta])->Poll<io::Result<usize>>{
        loop{
            ready!(self.io.poll_recv_ready(cx))?;
            let mut s=self.totals.lock().unwrap();
            if s.stopped{return Poll::Pending;}
            match self.io.try_io(Interest::READABLE,||self.state.recv((&self.io).into(),bufs,meta)){
                Ok(n)=>{
                    let returned=now();
                    #[cfg(test)] delay_observer();
                    for (item,buf) in meta[..n].iter().zip(bufs.iter()){
                        if item.len>=buf.len() && buf.len()<65536 {
                            s.truncated+=1;
                        }
                    }
                    s.receive(returned,&meta[..n],false);return Poll::Ready(Ok(n));
                }
                Err(e) if e.kind()==io::ErrorKind::WouldBlock=>continue,
                Err(e)=>{s.errors+=1;return Poll::Ready(Err(e));}
            }
        }
    }
    fn local_addr(&self)->io::Result<SocketAddr>{self.io.local_addr()}
    fn max_receive_segments(&self)->usize{self.state.gro_segments()}
    fn max_transmit_segments(&self)->usize{self.state.max_gso_segments()}
    fn may_fragment(&self)->bool{self.state.may_fragment()}
}

#[cfg(test)]
mod tests {
    use super::*;
    #[tokio::test]
    async fn peer_cut_and_unread(){
        let local=std::net::UdpSocket::bind("127.0.0.1:0").unwrap();
        let peer=std::net::UdpSocket::bind("127.0.0.1:0").unwrap();
        let a=Socket::arm(&local).unwrap();
        let b=Socket::arm(&peer).unwrap();
        let destination=peer.local_addr().unwrap();
        let src=local.local_addr().unwrap();
        let t=Transmit{destination,ecn:None,contents:&[0;107],segment_size:None,src_ip:None};
        a.io.writable().await.unwrap();
        a.try_send(&t).unwrap();
        assert_eq!(a.fence_destination(destination).unwrap().peers[&destination].sent.bytes,107);
        assert!(a.fence_destination(destination).is_err());
        let fence=b.cutoff().unwrap();
        assert_eq!(fence.peers[&src].unread.bytes,107);
        assert_eq!(b.start().drops,fence.drops);
        a.try_send(&t).unwrap();
        let snapshot=a.snapshot();
        assert_eq!(snapshot.peers[&destination].post.bytes,107);
        assert_eq!(snapshot.peers[&destination].sent.datagrams,1);
        let hard=Transmit{contents:&[1;66000],..t};
        assert!(a.try_send(&hard).is_err());
        assert_eq!(a.snapshot().peers[&destination].failed.bytes,66000);
    }
    #[tokio::test]
    async fn socket_boundaries(){
        let local=std::net::UdpSocket::bind("127.0.0.1:0").unwrap();
        let peer=std::net::UdpSocket::bind("127.0.0.1:0").unwrap();
        let b=Socket::arm(&peer).unwrap();
        local.send_to(&[1;8],peer.local_addr().unwrap()).unwrap();
        let mut buf=[0;8];
        let mut meta=[RecvMeta::default()];
        std::future::poll_fn(|cx|b.poll_recv(cx,&mut [IoSliceMut::new(&mut buf)],&mut meta)).await.unwrap();
        let mut fence=b.cutoff().unwrap();
        assert_eq!(fence.truncated,1);
        fence.close_identity(fence.inode,3).unwrap();
        assert_eq!(fence.drops,3);
        assert!(fence.close_identity(fence.inode,2).is_err());
    }
    #[test]
    fn segments_and_bounded_peer_identity(){
        let mut f=Fence::default();
        let mut m=RecvMeta::default();
        m.addr="127.0.0.1:47800".parse().unwrap();
        m.len=3290;m.stride=1200;
        f.receive(now(),&[m],false);
        f.receive(now(),&[m],true);
        let p=&f.peers[&m.addr];
        assert_eq!(p.unread,p.read);
        assert_eq!(p.read.datagrams,3);
        assert_eq!(p.read.short_bytes,890);
        for port in 47801..47810{m.addr.set_port(port);f.receive(now(),&[m],false);}
        assert_eq!(f.peers.len(),8);
        assert!(f.overflow);
    }
}

#[test]
fn w4_socket_cut(){
    let addr="127.0.0.1:47800".parse().unwrap();
    let mut f=Fence{windows:Some(Windows{t0:100,drain:100100,..Default::default()}),..Default::default()};
    f.account(99,addr,Side::Deferred,10,0);
    f.account(100100,addr,Side::Sent,2410,1200);
    f.account(100101,addr,Side::Post,23,0);
    let b=&f.windows.as_ref().unwrap().bins;
    let cut=&f.windows.as_ref().unwrap().cut[&addr];
    assert_eq!((cut.sent.bytes,cut.post.bytes),(2410,0));
    assert_eq!(b[&(addr,-1,true)].deferred.bytes,10);
    assert_eq!(b[&(addr,1,true)].sent.datagrams,3);
    assert_eq!(b[&(addr,1,true)].sent.short_bytes,10);
    assert_eq!(b[&(addr,1,false)].post.bytes,23);
    f.account(100100,addr,Side::Read,5,0);
    assert!(f.overflow);
}

#[cfg(test)]
thread_local! {static DELAY:std::cell::Cell<bool>=const{std::cell::Cell::new(false)};}
#[cfg(test)]
fn delay_observer(){
    if DELAY.get(){std::thread::sleep(std::time::Duration::from_millis(45));}
}

#[tokio::test]
async fn w4_return_clock(){
    let local=std::net::UdpSocket::bind("127.0.0.1:0").unwrap();
    let peer=std::net::UdpSocket::bind("127.0.0.1:0").unwrap();
    let destination=peer.local_addr().unwrap();
    let src=local.local_addr().unwrap();
    let t=Transmit{destination,ecn:None,contents:&[1;37],segment_size:None,src_ip:None};
    let a=Socket::arm_i2(&local,1,2).unwrap();
    let b=Socket::arm_i2(&peer,1,2).unwrap();
    a.io.writable().await.unwrap();
    DELAY.set(true);
    let arm=|s:&Socket|{
        let mut guard=s.totals.lock().unwrap();
        let w=guard.windows.as_mut().unwrap();
        w.t0=now();
        w.drain=w.t0+30000;
    };
    arm(&a);
    a.try_send(&t).unwrap();
    b.io.readable().await.unwrap();
    arm(&b);
    let mut buf=[0;128];
    let mut meta=[RecvMeta::default()];
    std::future::poll_fn(|cx|b.poll_recv(cx,&mut [IoSliceMut::new(&mut buf)],&mut meta)).await.unwrap();
    DELAY.set(false);
    let tx=a.snapshot().windows.unwrap();
    let rx=b.cutoff().unwrap().windows.unwrap();
    assert!(now()>rx.drain);
    assert_eq!((tx.cut[&destination].sent.bytes,rx.cut[&src].read.bytes),(37,37));
}
