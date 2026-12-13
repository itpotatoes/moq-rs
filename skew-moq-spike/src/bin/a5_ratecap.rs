//! Loopback-only, single socket. Meter UDP payload octets before the propagation delay.
//! All counters and packet timing metadata remain in RAM until both paths drain.
use anyhow::{bail, ensure, Context, Result};
use clap::Parser;
use moq_native_ietf::quic::clock_monotonic_us as now;
use serde::Serialize;
use serde_json::json;
use std::{
    collections::{BTreeMap, VecDeque},
    fs::File, io::{self, BufWriter, Write},
    net::{Ipv4Addr, SocketAddr, UdpSocket},
    os::fd::AsRawFd, path::PathBuf,
    sync::atomic::{AtomicBool, Ordering},
};

static STOP: AtomicBool = AtomicBool::new(false);
extern "C" fn stop(_: libc::c_int) {
    STOP.store(true, Ordering::Relaxed);
}

#[derive(Parser)]
struct Args {
    #[arg(long)] port: u16,
    #[arg(long)] relay: u16,
    #[arg(long)] viewer: u16,
    #[arg(long)] t0_us: u64,
    #[arg(long)] bps: u64,
    /// JSON array of [offset_us_from_t0, bits_per_second] in increasing time order.
    #[arg(long)] schedule: Option<PathBuf>,
    /// Defaults to 50 ms at the minimum cap. Fixed across edges to avoid evictions.
    #[arg(long)] queue_bytes: Option<usize>,
    #[arg(long, default_value_t=4096)] bucket_bytes: usize,
    #[arg(long, default_value_t=10000)] delay_us: u64,
    #[arg(long)] output: PathBuf,
}

const UNIT: u64 = 8_000_000; // one byte in bit-microseconds
const MAX_EVENTS: usize = 250_000;
struct Bucket {
    last: u64, rate: u64, credit: u64, capacity: u64,
    steps: VecDeque<(u64,u64)>, edges: Vec<(u64,u64,u64,usize)>,
}
impl Bucket {
    fn fill(&mut self, t:u64) {
        self.credit = self.capacity.min(self.credit.saturating_add((t-self.last).saturating_mul(self.rate)));
        self.last=t;
    }
    fn update(&mut self,t:u64,queued:usize) {
        while let Some(&(edge,rate))=self.steps.front() {
            if edge>t { break; }
            self.fill(edge);
            self.rate=rate;
            self.edges.push((edge,t,rate,queued));
            self.steps.pop_front();
        }
        self.fill(t);
    }
    fn wait(&self,n:usize)->u64 {
        (n as u64 * UNIT).saturating_sub(self.credit).div_ceil(self.rate)
    }
}

#[derive(Default,Serialize)]
struct Counts {
    in_datagrams:u64, in_bytes:u64, out_datagrams:u64, out_bytes:u64,
    queue_dropped_datagrams:u64, queue_dropped_bytes:u64,
    max_queue_bytes:usize, max_datagram:usize, max_busy_gap_us:u64,
    max_delay_excess_us:u64, sent_bytes_per_100ms:BTreeMap<i64,u64>,
}
#[derive(Serialize)]
struct Event {
    down:bool, received_us:u64, bytes:usize, queue_before:usize,
    dropped:bool, service_us:Option<u64>, sent_us:Option<u64>,
}
struct Packet { index:usize, data:Vec<u8> }
struct Path {
    dest:SocketAddr, stats:Counts, propagation:VecDeque<(u64,Packet)>,
}

impl Path {
    fn stage(&mut self, p:Packet, t:u64, delay:u64, events:&mut [Event]) {
        events[p.index].service_us=Some(t);
        self.propagation.push_back((t+delay,p));
    }
    fn send_due(&mut self, sock:&UdpSocket, args:&Args, events:&mut [Event])->Result<()> {
        while let Some((due,_))=self.propagation.front() {
            if *due>now() {break;}
            let (due,p)=self.propagation.pop_front().unwrap();
            let n=sock.send_to(&p.data,self.dest)?;
            let sent=now();
            ensure!(n==p.data.len(),"short send");
            events[p.index].sent_us=Some(sent);
            let s=&mut self.stats;
            s.out_datagrams+=1;
            s.out_bytes+=n as u64;
            s.max_delay_excess_us=s.max_delay_excess_us.max(sent-due);
            let bin=(sent as i64-args.t0_us as i64).div_euclid(100_000);
            *s.sent_bytes_per_100ms.entry(bin).or_default()+=n as u64;
        }
        Ok(())
    }
}

// Linux SO_RXQ_OVFL reports cumulative socket drops up to this received datagram.
// A full-sized buffer and MSG_TRUNC check exclude silent truncation.
fn receive(sock:&UdpSocket,buf:&mut [u8])->Result<Option<(usize,u16)>> {
    unsafe {
        let mut addr:libc::sockaddr_in=std::mem::zeroed();
        let mut ancillary=[0usize;8];
        let mut iov=libc::iovec{iov_base:buf.as_mut_ptr().cast(),iov_len:buf.len()};
        let mut msg:libc::msghdr=std::mem::zeroed();
        msg.msg_name=(&mut addr as *mut libc::sockaddr_in).cast();
        msg.msg_namelen=std::mem::size_of_val(&addr) as _;
        msg.msg_iov=&mut iov;
        msg.msg_iovlen=1;
        msg.msg_control=ancillary.as_mut_ptr().cast();
        msg.msg_controllen=std::mem::size_of_val(&ancillary);
        let size=libc::recvmsg(sock.as_raw_fd(),&mut msg,0);
        if size<0 {
            let e=io::Error::last_os_error();
            if matches!(e.kind(),io::ErrorKind::WouldBlock|io::ErrorKind::Interrupted) {return Ok(None);}
            return Err(e.into());
        }
        ensure!(msg.msg_flags & (libc::MSG_TRUNC|libc::MSG_CTRUNC)==0,"truncated message");
        ensure!(addr.sin_family as i32==libc::AF_INET && addr.sin_addr.s_addr.to_ne_bytes()==[127,0,0,1],"foreign IP");
        let mut c=libc::CMSG_FIRSTHDR(&msg);
        while !c.is_null() {
            if (*c).cmsg_level==libc::SOL_SOCKET && (*c).cmsg_type==libc::SO_RXQ_OVFL {
                ensure!(std::ptr::read_unaligned(libc::CMSG_DATA(c).cast::<u32>())==0,"socket overflow");
            }
            c=libc::CMSG_NXTHDR(&msg,c);
        }
        Ok(Some((size as usize,u16::from_be(addr.sin_port))))
    }
}

fn main()->Result<()> {
    let args=Args::parse();
    let ports=[args.port,args.relay,args.viewer];
    for (i,p) in ports.iter().enumerate() {
        ensure!(*p>0 && !ports[..i].contains(p),"invalid ports");
    }
    let mut steps=VecDeque::new();
    let mut min_rate=args.bps;
    ensure!((1..=10_000_000_000).contains(&args.bps),"invalid rate");
    if let Some(path)=&args.schedule {
        for (offset,rate) in serde_json::from_reader::<_,Vec<(u64,u64)>>(File::open(path)?)? {
            let at=args.t0_us.checked_add(offset).context("step overflow")?;
            ensure!((1..=10_000_000_000).contains(&rate) && steps.back().is_none_or(|&(last,_)|at>last),"invalid step");
            min_rate=min_rate.min(rate);
            steps.push_back((at,rate));
        }
    }
    let limit=args.queue_bytes.unwrap_or((min_rate/160) as usize);
    ensure!(limit>0 && (1..=65535).contains(&args.bucket_bytes) && args.delay_us<=500_000,"invalid bound");
    let socket=UdpSocket::bind((Ipv4Addr::LOCALHOST,args.port))?;
    socket.set_nonblocking(true)?;
    let fd=socket.as_raw_fd();
    let requested: libc::c_int = 4_194_304;
    let mut rcvbuf: libc::c_int = 0;
    let mut len: libc::socklen_t = 4;
    unsafe {
        ensure!(libc::setsockopt(fd,libc::SOL_SOCKET,libc::SO_RCVBUF,(&requested as *const i32).cast(),4)==0,"SO_RCVBUF");
        ensure!(libc::getsockopt(fd,libc::SOL_SOCKET,libc::SO_RCVBUF,(&mut rcvbuf as *mut i32).cast(),&mut len)==0,"read buffer");
        ensure!(rcvbuf == 2 * requested,"unexpected Linux SO_RCVBUF {rcvbuf}");
        let one:libc::c_int=1;
        ensure!(libc::setsockopt(fd,libc::SOL_SOCKET,libc::SO_RXQ_OVFL,(&one as *const i32).cast(),4)==0,"SO_RXQ_OVFL");
        ensure!(libc::signal(libc::SIGTERM,stop as *const () as usize)!=libc::SIG_ERR,"SIGTERM");
    }
    let mut paths=[args.viewer,args.relay].map(|p|Path {
        dest:(Ipv4Addr::LOCALHOST,p).into(),stats:Counts::default(),propagation:VecDeque::new()
    });
    let mut queue=VecDeque::<Packet>::new();
    let mut events=Vec::with_capacity(32768);
    let mut buf=[0u8;65536];
    let (mut queued,mut busy_since)=(0usize,0u64);
    let capacity=args.bucket_bytes as u64 * UNIT;
    let start=now();
    ensure!(steps.front().is_none_or(|&(at,_)|at>start),"missed rate edge");
    let mut bucket=Bucket{last:start,rate:args.bps,credit:capacity,capacity,steps,edges:vec![]};
    File::create_new(args.output.with_extension("ready"))?;
    loop {
        let t=now();
        bucket.update(t,queued);
        if let Some(p)=queue.front() {
            if bucket.wait(p.data.len())==0 {
                let p=queue.pop_front().unwrap();
                queued-=p.data.len();
                bucket.credit-=p.data.len() as u64 * UNIT;
                let gap=&mut paths[0].stats.max_busy_gap_us;
                *gap=(*gap).max(t-busy_since);
                busy_since=t;
                paths[0].stage(p,t,args.delay_us,&mut events);
                continue;
            }
        }
        for path in &mut paths {path.send_due(&socket,&args,&mut events)?;}
        if let Some((n,source))=receive(&socket,&mut buf)? {
            let received_us=now();
            let down=source==args.relay;
            ensure!(down || source==args.viewer,"unregistered UDP peer");
            ensure!(!down || n<=args.bucket_bytes,"datagram {n} exceeds bucket");
            ensure!(events.len()<MAX_EVENTS,"metadata overflow");
            let s=&mut paths[usize::from(!down)].stats;
            s.in_datagrams+=1;
            s.in_bytes+=n as u64;
            s.max_datagram=s.max_datagram.max(n);
            let dropped=down && queued+n>limit;
            let index=events.len();
            events.push(Event{down,bytes:n,received_us,dropped,queue_before:if down {queued} else {0},service_us:None,sent_us:None});
            if dropped {
                s.queue_dropped_datagrams+=1;
                s.queue_dropped_bytes+=n as u64;
            } else {
                let packet=Packet{index,data:buf[..n].to_vec()};
                if down {
                    if queue.is_empty() {busy_since=received_us;}
                    queued+=n;
                    s.max_queue_bytes=s.max_queue_bytes.max(queued);
                    queue.push_back(packet);
                } else {
                    paths[1].stage(packet,received_us,args.delay_us,&mut events);
                }
            }
            continue;
        }
        if STOP.load(Ordering::Relaxed) && queue.is_empty() && paths.iter().all(|p|p.propagation.is_empty()) {break;}
        let mut wake=t+10_000;
        if let Some(p)=queue.front(){wake=wake.min(t+bucket.wait(p.data.len()));}
        if let Some(&(at,_))=bucket.steps.front(){wake=wake.min(at);}
        for path in &paths {
            if let Some((due,_))=path.propagation.front(){wake=wake.min(*due);}
        }
        let wait=wake.saturating_sub(now());
        if wait>0 {
            let mut fds=libc::pollfd{fd,events:libc::POLLIN,revents:0};
            let timeout=libc::timespec{tv_sec:0,tv_nsec:(wait*1000) as _};
            let rc=unsafe{libc::ppoll(&mut fds,1,&timeout,std::ptr::null())};
            if rc<0 && io::Error::last_os_error().kind()!=io::ErrorKind::Interrupted {bail!("ppoll error");}
        }
    }
    let end=now();
    let mut out=BufWriter::new(File::create_new(&args.output)?);
    for (dir,path) in ["down","up"].iter().zip(paths.iter_mut()) {
        let s=&mut path.stats;
        for bin in (start as i64-args.t0_us as i64).div_euclid(100000)..=(end as i64-args.t0_us as i64).div_euclid(100000) {
            s.sent_bytes_per_100ms.entry(bin).or_default();
        }
        ensure!(s.in_datagrams==s.out_datagrams+s.queue_dropped_datagrams && s.in_bytes==s.out_bytes+s.queue_dropped_bytes,"drain mismatch");
        writeln!(out,"{}",json!({"direction":dir,"receive_requested":requested,"receive_readback":rcvbuf,"t0_us":args.t0_us,"start_us":start,"end_us":end,
            "delay_us":args.delay_us,"initial_bps":args.bps,"queue_bound":limit,"bucket_bytes":args.bucket_bytes,
            "steps_planned_applied_bps_backlog":bucket.edges,"stats":s}))?;
    }
    out.flush()?;
    let mut metadata=BufWriter::new(File::create_new(args.output.with_extension("timing.jsonl"))?);
    for row in events { serde_json::to_writer(&mut metadata,&row)?; writeln!(metadata)?; }
    metadata.flush()?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn integrates_and_wakes_at_rise() {
        let mut b=Bucket{last:0,rate:2_400_000,capacity:UNIT*4096,credit:0,steps:VecDeque::from([(2000,16_000_000)]),edges:vec![]};
        b.update(2000,1200);
        assert_eq!(b.credit,600*UNIT);
        assert_eq!(b.wait(1200),300);
        b.update(2299,1200);
        assert_eq!(b.wait(1200),1);
        b.update(2300,1200);
        assert_eq!(b.wait(1200),0);
        b.update(999999,0);
        assert_eq!(b.credit,b.capacity);
    }
}
