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
    let server=p.role=="relay";
    let mut args=tls::Args{root:vec![cert.into()],..Default::default()};
    if server {
        args.cert=args.root.clone();
        args.key.push(format!("/proc/self/fd/{}",tls_fd.parse::<u32>()?).into());
    }
    let tls=args.load()?;
    let bound=UdpSocket::bind(p.address(&p.role))?;
    let sizes=buffers(&bound)?;
    let socket=Socket::arm(&bound)?;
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
    record(&d,"D",sink);
    let at=now();
    sink(json!({"kind":"quiescent","at":at}));
    File::create_new(dir.join(format!("{role}.quiet")))?;
    while !dir.join("drain").exists() {
        ensure!(now()+1_000_000<deadline,"drain fence");
        std::thread::sleep(Duration::from_millis(2));
    }
    let f=socket.cutoff()?;
    record(&f,"final",sink);
    ensure!(f.stopped && !f.overflow && f.errors==0 && f.truncated==0 && f.drops==socket.start().drops,"socket loss");
    Ok(())
}
