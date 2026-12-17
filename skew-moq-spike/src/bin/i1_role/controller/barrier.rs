//! Lifecycle B only. W8 passes a fresh, connected private socket pair.
//! The fixed packet contains just the run and object identity and one bit.
use super::*;
use std::os::unix::net::UnixDatagram;
use moq_transport::i1::gate::Key;

pub struct Barrier {
    socket:UnixDatagram, key:Key, plan:Arc<Plan>, sink:Sink,
}
impl Barrier {
    pub fn new(plan:Arc<Plan>,sink:Sink,socket:UnixDatagram)->Result<Self>{
        ensure!(plan.fixture()==Fixture::LifeB,"B only");
        let tier=checked(plan.row(3))?.layers(3).next().context("empty picture")?;
        socket.peer_addr()?;
        socket.set_nonblocking(true)?;
        Ok(Self{socket,key:(3,tier),plan,sink})
    }
    fn packet(&self,bit:u8)->[u8;11]{
        let mut p=[0;11];
        p[..8].copy_from_slice(&self.plan.run.to_le_bytes());
        p[8..].copy_from_slice(&[3,self.key.1,bit]);
        p
    }
    fn record(&self,signal:&str){
        self.sink.record(self.sink.now(),json!({"kind":"Barrier","signal":signal,
            "opportunity":self.plan.key(None,"visual",3,Some(self.key.1))}));
    }
    /// W3 calls once on reader visibility and once on the first positive
    /// partial payload read. Do not signal on a header or a complete read.
    pub fn signal(&self,key:Key,partial:Option<usize>)->Result<()>{
        ensure!(key==self.key,"wrong object");
        // The subscriber counts application header bytes in the body.
        let bit=match partial.map(|bytes|bytes.saturating_sub(32)){
            None=>1,
            Some(n) if n>0 && n<self.plan.table()[&key]-32=>2,
            _=>anyhow::bail!("not partial")
        };
        self.record(if bit==1{"visible"}else{"partial"});
        ensure!(self.socket.send(&self.packet(bit))?==11,"short signal");
        Ok(())
    }
    pub(super) async fn hold(&self,tracks:&Mutex<Tracks>,key:Key,bytes:Bytes)->Result<()>{
        ensure!(key==self.key && bytes.len()==self.plan.table()[&key],"barrier identity");
        let socket=tokio::net::UnixDatagram::from_std(self.socket.try_clone()?)?;
        let (mut object,tail)=checked(tracks.lock().unwrap().partial_visual(key,bytes))?;
        let mut mask=0;
        while mask!=3{
            let mut message=[0;12];
            let left=self.plan.drain().saturating_sub(self.sink.now());
            let n=tokio::time::timeout(Duration::from_micros(left),socket.recv(&mut message)).await??;
            let bit=message[10];
            ensure!(n==11 && matches!(bit,1|2) && message[..11]==self.packet(bit) && mask&bit==0,"B signal");
            #[cfg(all(test, feature = "i2-offline"))]
            if crate::i2_glue::joined::active() {
                self.sink.record(self.sink.now(), json!({"kind":"JoinedPacket","packet":&message[..n]}));
            }
            mask|=bit;
        }
        ensure!(self.sink.now()<=self.plan.drain(),"late B");
        object.write(tail)?;
        self.record("release_chunk");
        Ok(())
    }
    pub(super) fn bound_to(&self,p:&Plan)->bool{
        self.plan.run==p.run && self.plan.slot==p.slot && self.plan.t0==p.t0
    }
    pub(super) fn matches(&self,key:Key)->bool{self.key==key}
}
