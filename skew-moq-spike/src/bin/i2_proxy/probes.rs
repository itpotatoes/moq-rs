//! Fixed UDP-only offers. The endpoint worker and proxy have independent
//! loops. The supervisor closes the proxy input only after TX has finished.
use crate::{link::{Plan,Profile,Read,Stage},socket::Socket};
use anyhow::{ensure,Result};
use moq_native_ietf::quic::clock_monotonic_us as now;
use serde::Serialize;

#[derive(Debug,Serialize,Clone,PartialEq,Eq)]
#[serde(rename_all="lowercase")]
pub enum Observation {
    Tx(u64,usize,usize,u64,u64,u64), // id,side,n,scheduled,start,end
    Rx(u64,usize,usize,u64),
}
pub fn offer(plan:&Plan,i:usize)->Option<(u64,usize,usize)>{
    match plan.stage {
        Stage::Light if i<60=>Some((i as u64*25_000,i%2,96)),
        Stage::Saturated if i<70_000=>Some((i as u64*100,0,1200)),
        Stage::Preload if i<2=>Some((i as u64*60_000,0,4096)),
        Stage::Preload if i<2+if plan.profile==Profile::Pressure {192}else{384}=>Some((480_000,0,1000)),
        Stage::Peak if i<30*204=>Some(((i/204) as u64*1_000_000/30,0,1200)),
        _=>None,
    }
}
pub fn payload(id:u64,side:usize,n:usize)->Vec<u8>{
    let mut data=vec![0;n];
    data[..8].copy_from_slice(&id.to_le_bytes());
    data[8..10].copy_from_slice(&(n as u16).to_le_bytes());
    data[10]=side as u8;
    data
}
pub fn marker(data:&[u8],side:usize)->Result<u64>{
    ensure!(data.len()>=11 && data.len()==u16::from_le_bytes([data[8],data[9]]) as usize
        && data[10]==side as u8 && data[11..].iter().all(|&v|v==0),"probe marker");
    let id=u64::from_le_bytes(data[..8].try_into().unwrap());
    ensure!(id>0,"probe id");
    Ok(id)
}

pub trait Endpoints {
    fn now(&self)->u64;
    fn write(&mut self,side:usize,data:&[u8])->Result<usize>;
    fn read(&mut self,index:usize)->Result<Read>;
}
impl Endpoints for [Socket;2] {
    fn now(&self)->u64{now()}
    fn write(&mut self,side:usize,data:&[u8])->Result<usize>{self[side].write(side,data)}
    fn read(&mut self,index:usize)->Result<Read>{self[index].read()}
}

/// Notify TX-fenced after the minimum drain. Continue reading until the
/// supervisor observes the proxy drain and both sockets return EAGAIN.
pub fn collect(io:&mut impl Endpoints,plan:&Plan,deadline:u64,
    mut drain:impl FnMut()->Result<bool>,mut emit:impl FnMut(Observation)->Result<()>)->Result<()> {
    plan.check()?;
    ensure!(plan.stage!=Stage::Media && io.now()<plan.t0,"probe epoch");
    let mut i=0;
    let mut last=plan.t0;
    loop {
        let t=io.now();
        ensure!(t<deadline,"suite wall");
        if let Some((offset,side,n))=offer(plan,i){
            let scheduled=plan.t0+offset;
            if t>=scheduled {
                let id=i as u64+1;
                let data=payload(id,side,n);
                let start=io.now();
                ensure!(start<deadline,"TX wall");
                let written=io.write(side,&data)?;
                last=io.now();
                ensure!(last<deadline,"TX return wall");
                ensure!(written==n,"probe short send");
                emit(Observation::Tx(id,side,n,scheduled,start,last))?;
                i+=1;
                continue;
            }
        }
        let drained=offer(plan,i).is_none() && t>=last+160_000 && drain()?;
        let mut empty=true;
        for index in 0..2 {
            ensure!(io.now()<deadline,"RX wall");
            let read=io.read(index)?;
            ensure!(io.now()<deadline,"RX return wall");
            match read {
                Read::Empty=>(),
                Read::Interrupted=>empty=false,
                Read::Packet(side,data,at)=>{
                    let id=marker(&data,side)?;
                    ensure!(side!=index && id<=i as u64,"misdelivery");
                    emit(Observation::Rx(id,side,data.len(),at))?;
                    empty=false;
                }
            }
        }
        if drained && empty {return Ok(());}
    }
}
