use super::*;
const REQUEST:i32=4_194_304;

fn buffers(socket:&UdpSocket)->Result<[i32;2]>{
    let mut sizes=[0;2];
    for (out,opt) in sizes.iter_mut().zip([libc::SO_RCVBUF,libc::SO_SNDBUF]){
        let mut n=std::mem::size_of::<i32>() as libc::socklen_t;
        // SAFETY: live UDP fd and one correctly sized native integer in each call.
        unsafe{
            ensure!(libc::setsockopt(socket.as_raw_fd(),libc::SOL_SOCKET,opt,(&REQUEST as *const i32).cast(),n)==0,"set buffer");
            ensure!(libc::getsockopt(socket.as_raw_fd(),libc::SOL_SOCKET,opt,(out as *mut i32).cast(),&mut n)==0,"get buffer");
        }
    }
    ensure!(sizes==[2*REQUEST;2],"socket capacity");
    Ok(sizes)
}
pub fn endpoint(p:&Plan,tls_fd:&str,cert:&Path,sink:&Sink)->Result<(quic::Endpoint,Arc<Socket>)>{
    make_endpoint(p,tls_fd,cert,sink,false)
}
pub fn endpoint_i2(p:&Plan,tls_fd:&str,cert:&Path,sink:&Sink)->Result<(quic::Endpoint,Arc<Socket>)>{
    ensure!(raw::ConnectionStats::i2_enable(now),"missing I2 dependency");
    make_endpoint(p,tls_fd,cert,sink,true)
}
fn make_endpoint(p:&Plan,tls_fd:&str,cert:&Path,sink:&Sink,i2:bool)->Result<(quic::Endpoint,Arc<Socket>)>{
    let server=p.role=="relay";
    let mut args=tls::Args{root:vec![cert.into()],..Default::default()};
    if server {
        args.cert=args.root.clone();
        args.key.push(format!("/proc/self/fd/{}",tls_fd.parse::<u32>()?).into());
    }
    let tls=args.load()?;
    let bound=UdpSocket::bind(p.address(&p.role))?;
    let sizes=buffers(&bound)?;
    let socket=if i2{Socket::arm_i2(&bound,p.t0_us,p.drain())?}else{Socket::arm(&bound)?};
    let armed=socket.start();
    sink(json!({"kind":"socket_arm","at":armed.at,"inode":armed.inode,"drops":armed.drops,
        "requested":REQUEST,"buffers":sizes,"port":bound.local_addr()?.port()}));
    let wrapper=socket.clone();
    let cfg=quic::Config::with_socket(bound,None,tls)
        .with_socket_wrapper(move|_|wrapper.clone())
        .with_congestion(if server{quic::CongestionChoice::Cubic}else{quic::CongestionChoice::Bbr});
    Ok((quic::Endpoint::new(cfg)?,socket))
}

fn totals(x:&Traffic)->Value{
    json!([x.bytes,x.datagrams,x.batches,x.segmented,x.short,x.short_bytes])
}
pub(super) fn record(f:&Fence,phase:&str,sink:&Sink){
    for (addr,x) in &f.peers {
        sink(json!({"kind":"socket_counts","at":f.at,"phase":phase,"port":addr.port(),
            "sequence":f.sequence,"inode":f.inode,"drops":f.drops,"truncated":f.truncated,
            "errors":f.errors,"overflow":f.overflow,"stopped":f.stopped,
            "sent":totals(&x.sent),"read":totals(&x.read),"unread":totals(&x.unread),
            "post":totals(&x.post),"failed":totals(&x.failed),"deferred":totals(&x.deferred)}));
    }
}
// A process advertises quiescence only after dropping the endpoint and
// joining the runtime. All sockets stay open until every sender has stopped.
pub fn settle(socket:&Socket,d:Fence,role:&str,sink:&Sink,deadline:u64,dir:&Path)->Result<()>{
    record(&d,if d.windows.is_some(){"snapshot"}else{"D"},sink);
    let at=now();
    sink(json!({"kind":"quiescent","at":at}));
    File::create_new(dir.join(format!("{role}.quiet")))?;
    while !dir.join("drain").exists() {
        ensure!(now()+1_000_000<deadline,"drain fence");
        std::thread::sleep(Duration::from_millis(2));
    }
    let f=socket.cutoff()?;
    record(&f,"final",sink);
    if let Some(w)=&f.windows {
        for ((addr,bin,in_d),x) in &w.bins {
            sink(json!({"kind":"i2_socket_bin","at":f.at,"port":addr.port(),"inode":f.inode,
                "bin":bin,"through_D":in_d,"D":w.drain,"t0":w.t0,"sent":totals(&x.sent),
                "read":totals(&x.read),"post":totals(&x.post),"unread":totals(&x.unread),
                "deferred":totals(&x.deferred),"failed":totals(&x.failed)}));
        }
        sink(json!({"kind":"i2_socket_end","at":f.at,"sequence":f.sequence,"batches":f.batches,
            "inode":f.inode,"last":w.last,"bins":w.bins.len(),"drops":f.drops,"stopped":f.stopped}));
    }
    ensure!(f.stopped && !f.overflow && f.errors==0 && f.truncated==0 && f.drops==socket.start().drops,"socket loss");
    Ok(())
}

/// Call once after dropping endpoints and joining the runtime, even on error.
/// Input is ConnectionStats::i2_disposals() from the pinned I2 preparation.
type Tail=(u64,u64,Vec<[u64;8]>,u64,[u64;7],[u64;4]);
// The pinned I1 dependency lacks both methods. Inherent I2 methods take
// precedence. Fail closed on an attempt to enter I2 with the I1 preparation.
#[allow(dead_code)]
trait MissingObserver {
    fn i2_enable(_:fn()->u64)->bool {false}
    fn i2_disposals()->(Vec<Tail>,u64){(vec![],1)}
}
impl MissingObserver for raw::ConnectionStats {}

pub fn after_runtime(expected:usize,sink:&Sink)->Result<()>{
    disposals(raw::ConnectionStats::i2_disposals(),expected,sink)
}
pub fn disposals((tails,overflow):(Vec<Tail>,u64),expected:usize,sink:&Sink)->Result<()>{
    let mut ids=std::collections::BTreeSet::new();
    let mut ok=overflow==0 && tails.len()==expected;
    for (id,at,rows,lost,counts,udp) in tails {
        ok &= id>0 && ids.insert(id) && lost==0;
        for chunk in rows.chunks(6) {
            sink(json!({"kind":"i2_tail","at":at,"observer":id,"data":i1::record::packed(chunk)}));
        }
        sink(json!({"kind":"i2_disposal","at":at,"observer":id,"rows":rows.len(),
            "lost":lost,"counters":counts,"udp":udp}));
    }
    sink(json!({"kind":"i2_disposals","at":now(),"overflow":overflow,"expected":expected,"seen":ids.len(),"ok":ok}));
    ensure!(ok,"incomplete transport disposal");
    Ok(())
}

#[test]
fn w4_disposals(){
    let rows=Arc::new(Mutex::new(Vec::new()));
    let log=rows.clone();
    let sink:Sink=Arc::new(move|r|log.lock().unwrap().push(r));
    let t=(1,91,vec![[3;8];7],0,[0;7],[0;4]);
    assert!(disposals((vec![t.clone()],0),1,&sink).is_ok());
    assert_eq!(rows.lock().unwrap()[2]["rows"],7);
    assert!(disposals((vec![t.clone(),t],0),2,&sink).is_err());
    assert!(disposals((vec![],1),0,&sink).is_err());
}
