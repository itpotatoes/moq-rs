//! Linux IPv4 loopback only. Bind once, arm before readiness, and sample
//! kernel drops again after the final fenced EAGAIN, while the fd is live.
use crate::link::{Plan,Port,Read,Wake};
use anyhow::{bail,ensure,Context,Result};
use moq_native_ietf::quic::clock_monotonic_us as now;
use std::{fs,io,mem,net::{Ipv4Addr,UdpSocket},os::fd::AsRawFd};
use serde::Serialize;

const REQUEST: i32=4_194_304;
#[derive(Clone,Debug,Serialize,PartialEq,Eq)]
pub struct Arm {
    pub port:u16, pub requested:i32, pub readback:i32, pub overflow:i32,
    pub inode:u64, pub drops:u64, pub at:u64,
}

fn option(fd:i32,opt:i32,value:i32)->Result<i32>{
    let mut read=0i32;
    let mut len=4;
    // All options used here take a single int.
    unsafe {
        ensure!(libc::setsockopt(fd,libc::SOL_SOCKET,opt,(&value as *const i32).cast(),4)==0,"socket option");
        ensure!(libc::getsockopt(fd,libc::SOL_SOCKET,opt,(&mut read as *mut i32).cast(),&mut len)==0 && len==4,"socket readback");
    }
    Ok(read)
}

fn kernel(sock:&UdpSocket)->Result<(u64,u64)>{
    let id=fs::read_link(format!("/proc/self/fd/{}",sock.as_raw_fd()))?;
    let inode=id.to_str().and_then(|s|s.strip_prefix("socket:[")).and_then(|s|s.strip_suffix(']')).context("fd identity")?;
    for line in fs::read_to_string("/proc/self/net/udp")?.lines().skip(1){
        let cols:Vec<_>=line.split_whitespace().collect();
        if cols.get(9)==Some(&inode) {return Ok((inode.parse()?,cols.last().unwrap().parse()?));}
    }
    bail!("missing socket")
}

fn destination(index:usize,side:usize)->Result<usize>{
    ensure!(side<2 && (index==2 || index==side),"sender");
    Ok(if index==2 {1-side} else {2})
}

fn source(ports:[u16;3],index:usize,peer:u16)->Result<usize>{
    if index==2 {
        ports[..2].iter().position(|&p|p==peer).context("unregistered peer")
    }else{
        ensure!(peer==ports[2],"proxy bypass");
        Ok(1-index)
    }
}

fn validate(flags:i32,ip:[u8;4],loss:u32)->Result<()>{
    ensure!(flags & (libc::MSG_TRUNC|libc::MSG_CTRUNC)==0,"truncation");
    ensure!(ip==[127,0,0,1],"foreign host");
    ensure!(loss==0,"socket overflow");
    Ok(())
}

fn send_datagram(index:usize,ports:[u16;3],side:usize,data:&[u8],
    send:impl FnOnce(&[u8],(Ipv4Addr,u16))->io::Result<usize>)->Result<usize>{
    let dest=destination(index,side)?;
    let n=send(data,(Ipv4Addr::LOCALHOST,ports[dest]))?;
    ensure!(n==data.len(),"partial UDP datagram");
    Ok(n)
}

pub struct Socket {sock:UdpSocket,ports:[u16;3],index:usize,pub arm:Arm}
impl Socket {
    pub fn open(plan:&Plan,index:usize)->Result<Self>{
        plan.check()?;
        ensure!(index==2 || (index<2 && plan.stage!=crate::link::Stage::Media),"socket role");
        Self::bind(plan.ports,index)
    }
    fn bind(ports:[u16;3],index:usize)->Result<Self>{
        let sock=UdpSocket::bind((Ipv4Addr::LOCALHOST,ports[index]))?;
        sock.set_nonblocking(true)?;
        let fd=sock.as_raw_fd();
        let readback=option(fd,libc::SO_RCVBUF,REQUEST)?;
        let overflow=option(fd,libc::SO_RXQ_OVFL,1)?;
        let (inode,drops)=kernel(&sock)?;
        let arm=Arm{port:sock.local_addr()?.port(),requested:REQUEST,readback,overflow,inode,drops,at:now()};
        ensure!(readback==8_388_608 && overflow==1 && drops==0,"socket arm {arm:?}");
        Ok(Self{sock,ports,index,arm})
    }
    pub fn finish(&self)->Result<(u64,u64,u64)> {
        ensure!(matches!(self.read()?,Read::Empty),"late socket input");
        let (inode,drops)=kernel(&self.sock)?;
        ensure!(inode==self.arm.inode && drops==0,"terminal socket drops or reuse");
        Ok((inode,drops,now()))
    }
    pub fn write(&self,side:usize,data:&[u8])->Result<usize>{
        send_datagram(self.index,self.ports,side,data,|buf,addr|self.sock.send_to(buf,addr))
    }
    pub fn read(&self)->Result<Read>{
        Self::receive_message(self.ports,self.index,
            |msg|unsafe{libc::recvmsg(self.sock.as_raw_fd(),msg,0)},now)
    }
    fn receive_message(ports:[u16;3],index:usize,recv:impl FnOnce(&mut libc::msghdr)->isize,
                       clock:impl FnOnce()->u64)->Result<Read>{
        // MSG_TRUNC rejects datagrams larger than the bucket on either path.
        let mut data=[0u8;4096];
        unsafe {
            let mut addr:libc::sockaddr_in=mem::zeroed();
            let mut ancillary=[0usize;8];
            let mut iov=libc::iovec{iov_base:data.as_mut_ptr().cast(),iov_len:data.len()};
            let mut msg:libc::msghdr=mem::zeroed();
            msg.msg_name=(&mut addr as *mut libc::sockaddr_in).cast();
            msg.msg_namelen=mem::size_of_val(&addr) as _;
            msg.msg_iov=&mut iov;
            msg.msg_iovlen=1;
            msg.msg_control=ancillary.as_mut_ptr().cast();
            msg.msg_controllen=mem::size_of_val(&ancillary);
            let n=recv(&mut msg);
            if n<0 {
                let e=io::Error::last_os_error();
                return match e.kind(){
                    io::ErrorKind::WouldBlock=>Ok(Read::Empty),
                    io::ErrorKind::Interrupted=>Ok(Read::Interrupted),
                    _=>Err(e.into())
                };
            }
            // Capture immediately on success, before validation, lookup or copying.
            let at=clock();
            ensure!(addr.sin_family as i32==libc::AF_INET,"address family");
            let mut loss=0;
            let mut c=libc::CMSG_FIRSTHDR(&msg);
            while !c.is_null(){
                if (*c).cmsg_level==libc::SOL_SOCKET && (*c).cmsg_type==libc::SO_RXQ_OVFL {
                    ensure!((*c).cmsg_len>=libc::CMSG_LEN(4) as usize,"short overflow ancillary");
                    loss |= std::ptr::read_unaligned(libc::CMSG_DATA(c).cast::<u32>());
                }
                c=libc::CMSG_NXTHDR(&msg,c);
            }
            let peer=u16::from_be(addr.sin_port);
            validate(msg.msg_flags,addr.sin_addr.s_addr.to_ne_bytes(),loss)?;
            let side=source(ports,index,peer)?;
            Ok(Read::Packet(side,data[..n as usize].to_vec(),at))
        }
    }
}
impl Port for Socket {
    fn now(&self)->u64 {now()}
    fn send(&mut self,side:usize,data:&[u8])->Result<usize>{self.write(side,data)}
    fn receive(&mut self)->Result<Read>{self.read()}
    fn poll(&mut self,request:u64)->Result<(u64,u64,u64,Wake)>{
        let mut fds=libc::pollfd{fd:self.sock.as_raw_fd(),events:libc::POLLIN,revents:0};
        let check=now();
        if check>=request {return Ok((check,0,check,Wake::Recheck));}
        let wait=request-check;
        let timeout=libc::timespec{tv_sec:0,tv_nsec:(wait*1000) as _};
        let n=unsafe{libc::ppoll(&mut fds,1,&timeout,std::ptr::null())};
        let returned=now();
        let cause=match n {
            0=>Wake::Timer,
            1 if fds.revents==libc::POLLIN=>Wake::Input,
            -1 if io::Error::last_os_error().kind()==io::ErrorKind::Interrupted=>Wake::Interrupt,
            _=>bail!("proxy ppoll")
        };
        Ok((check,wait,returned,cause))
    }
}
#[cfg(test)]
mod tests{
    use super::*;
    #[test]
    fn peer_and_rx_checks(){
        let ports=[47810,47811,47812];
        for side in 0..2 {
            assert_eq!(source(ports,2,ports[side]).unwrap(),side);
            assert_eq!(source(ports,1-side,47812).unwrap(),side);
            assert_eq!(destination(2,side).unwrap(),1-side);
            assert_eq!(destination(side,side).unwrap(),2);
        }
        assert!(source(ports,2,47803).is_err());
        assert!(source(ports,0,47811).is_err());
        assert!(destination(0,1).is_err());
        let mut sent=Vec::new();
        for (index,side) in [(2,0),(2,1),(1,1)]{
            assert!(send_datagram(index,ports,side,&[19;3],|buf,addr|{
                sent.push((addr,buf.to_vec()));Ok(buf.len())
            }).is_ok());
        }
        let dst=|port|((Ipv4Addr::LOCALHOST,port),vec![19;3]);
        assert_eq!(sent,vec![dst(47811),dst(47810),dst(47812)]);
        assert!(send_datagram(2,ports,0,&[1],|_,_|Ok(0)).is_err());
        let ip=[127,0,0,1];
        assert!(validate(0,ip,0).is_ok());
        assert!(validate(libc::MSG_TRUNC,ip,0).is_err());
        assert!(validate(libc::MSG_CTRUNC,ip,0).is_err());
        assert!(validate(0,ip,1).is_err());
        assert!(validate(0,[127,0,0,2],0).is_err());
    }
    #[test]
    fn receive_boundary(){
        // Fill the same sockaddr, iovec and ancillary buffer used with recvmsg.
        // Even invalid returns must be dated before ancillary parsing.
        for (loss,short) in [(0u32,false),(1,false),(0,true)] {
            let sampled=std::cell::Cell::new(false);
            let result=Socket::receive_message([47810,47811,47812],2,|msg| unsafe {
                let addr=&mut *msg.msg_name.cast::<libc::sockaddr_in>();
                addr.sin_family=libc::AF_INET as _;
                addr.sin_addr.s_addr=u32::from_ne_bytes([127,0,0,1]);
                addr.sin_port=47811u16.to_be();
                std::ptr::copy_nonoverlapping([19u8,20,21].as_ptr(),(*msg.msg_iov).iov_base.cast(),3);
                msg.msg_controllen=libc::CMSG_SPACE(4) as usize;
                let c=libc::CMSG_FIRSTHDR(msg);
                (*c).cmsg_level=libc::SOL_SOCKET;
                (*c).cmsg_type=libc::SO_RXQ_OVFL;
                (*c).cmsg_len=libc::CMSG_LEN(if short {3}else{4}) as usize;
                std::ptr::write_unaligned(libc::CMSG_DATA(c).cast::<u32>(),loss);
                3
            },||{sampled.set(true);499999});
            assert!(sampled.get());
            if loss>0 || short {assert!(result.is_err());}
            else if let Ok(Read::Packet(side,data,rx))=result {
                assert_eq!((side,data,rx),(1,vec![19,20,21],499999));
            } else {panic!("missing receipt");}
        }
    }
    #[test]
    fn empty_loopback_fd(){
        // No traffic and no host changes. A small host limit is preflight-blocked.
        assert_eq!(REQUEST,4194304);
        let sock=Socket::bind([0;3],2);
        if let Err(e)=&sock {
            assert!(e.to_string().contains("socket arm"));
            eprintln!("UNAVAILABLE: actual socket arm, poll and finish: {e}");
            return;
        }
        let mut s=sock.unwrap();
        assert_eq!(s.arm.requested,4_194_304);
        assert_eq!(s.arm.overflow,1);
        assert_eq!(s.poll(0).unwrap().3,Wake::Recheck);
        let request=now()+1000;
        let (check,wait,returned,cause)=s.poll(request).unwrap();
        assert_eq!(cause,Wake::Timer);
        assert_eq!(wait,request-check);
        assert!(returned>=request);
        let id=s.arm.inode;
        assert!(id>0);
        assert_eq!(s.finish().unwrap().0,id);
    }
}

#[cfg(test)]
impl Socket {
    /// Empty ephemeral fd for the real finish/cutoff. The plan-facing arm
    /// fields are synthetic. No fixed port or proxy traffic is used.
    pub(crate) fn empty_fixture(plan: &Plan) -> Result<Self> {
        let sock = UdpSocket::bind((Ipv4Addr::LOCALHOST, 0))?;
        sock.set_nonblocking(true)?;
        let (inode,drops) = kernel(&sock)?;
        let arm = Arm { port:plan.ports[2], requested:4_194_304, readback:8_388_608,
            overflow:1, inode, drops, at:now() };
        Ok(Self { sock, ports:plan.ports, index:2, arm })
    }
}
