//! A current-thread runtime and a real UDP socket with controllable write readiness.
//! Discard the relay's bulk flight to deny ACKs, then deliver the WT transaction.
use super::*;
use raw::{AsyncUdpSocket,UdpPoller,udp::{RecvMeta,Transmit}};
use std::{io, pin::Pin, task::{Context,Poll,Waker}};
use tokio::net::UdpSocket;

#[derive(Default, Debug)]
struct Gate {
    bulk: Option<usize>,
    hold: bool,
    blocked: Option<Waker>,
    drop_reply: bool,
    attempts: Vec<usize>,
    sent: Vec<usize>,
}
#[derive(Debug)]
struct Wire {
    inner: Arc<dyn AsyncUdpSocket>,
    gate: Arc<Mutex<Gate>>,
}
#[derive(Debug)]
struct Writable(Arc<Wire>,Pin<Box<dyn UdpPoller>>);
impl UdpPoller for Writable {
    fn poll_writable(mut self:Pin<&mut Self>,cx:&mut Context<'_>)->Poll<io::Result<()>> {
        {
            let mut g=self.0.gate.lock().unwrap();
            if g.hold {
                g.blocked=Some(cx.waker().clone());
                return Poll::Pending;
            }
        }
        self.1.as_mut().poll_writable(cx)
    }
}
impl AsyncUdpSocket for Wire {
    fn create_io_poller(self:Arc<Self>)->Pin<Box<dyn UdpPoller>> {
        Box::pin(Writable(self.clone(),self.inner.clone().create_io_poller()))
    }
    fn try_send(&self,t:&Transmit<'_>)->io::Result<()> {
        let mut g=self.gate.lock().unwrap();
        let n=t.contents.len();
        if let Some(count)=g.bulk.as_mut().filter(|_|n==1200) {
            *count+=1;
            return Ok(());
        }
        g.attempts.push(n);
        if g.drop_reply {return Ok(());}
        self.inner.try_send(t)?;
        g.sent.push(n);
        Ok(())
    }
    fn poll_recv(&self,cx:&mut Context<'_>,bufs:&mut [io::IoSliceMut<'_>],meta:&mut [RecvMeta])->Poll<io::Result<usize>> {
        self.inner.poll_recv(cx,bufs,meta)
    }
    fn local_addr(&self)->io::Result<SocketAddr>{self.inner.local_addr()}
}

type GateRef=Arc<Mutex<Gate>>;
async fn pair<F:std::future::Future<Output=()>>(v:Option<u8>,test:impl FnOnce(Arc<Link>,Arc<Link>,GateRef)->F){
    let proxy=UdpSocket::bind("127.0.0.1:0").await.unwrap();
    let server=Cell::new(None);
    let flow=async {
        let gate=GateRef::default();
        let hold=gate.clone();
        let (c,r)=super::super::loopback::wrapped(|addr|{
            server.set(Some(addr));
            if v.is_some(){proxy.local_addr().unwrap()}else{addr}
        },move |inner|Arc::new(Wire{inner,gate:hold.clone()})).await;
        BASE.set(Some(Instant::now()-Duration::from_millis(1)));
        let (client,_)=link(false,v);
        let (relay,_)=link(true,v);
        for (l,s) in [(&client,c),(&relay,r)] {
            assert_eq!(s.remote_address()==proxy.local_addr().unwrap(),v.is_some());
            l.native.set(s).unwrap();
            l.close_i2_inputs().unwrap();
            l.owners_done();
        }
        test(client,relay,gate).await;
    };
    let forward=async {
        let mut buf=[0;65536];
        let mut client=None;
        loop {
            let (n,from)=proxy.recv_from(&mut buf).await.unwrap();
            let to=if from==server.get().unwrap(){client.unwrap()}else{client=Some(from);server.get().unwrap()};
            assert_eq!(proxy.send_to(&buf[..n],to).await.unwrap(),n);
        }
    };
    tokio::select! {
        _=flow=>(),
        _=forward=>unreachable!(),
        _=tokio::time::sleep(Duration::from_secs(5))=>panic!("stalled close fixture"),
    }
}

// What the relay sends once the window is full. Every variant except Typed
// must fail the initiator, and Empty or Nonzero must actually arrive first.
#[derive(Clone,Copy,Debug,PartialEq)]
enum Reply {Typed,Dropped,Empty,Nonzero}

async fn pressure(v:Option<u8>,receiver_first:bool,reply:Reply){
    pair(v,|client,relay,gate|async move {
        let r=relay.native().unwrap();
        let c=client.native().unwrap();
        let mut fin=c.open_uni().await.unwrap();
        fin.write_all(&[42]).await.unwrap();
        fin.finish().unwrap();
        let mut recv=r.accept_uni().await.unwrap();
        let mut byte=[0];
        recv.read_exact(&mut byte).await.unwrap();
        fin.stopped().await.unwrap();
        if receiver_first {assert_eq!(recv.read(&mut byte).await.unwrap(),None);}

        let mut media=r.open_uni().await.unwrap();
        gate.lock().unwrap().bulk=Some(0);
        let size=media.write(&vec![17;5_000_000]).await.unwrap();
        let sample=||raw::ConnectionStats::i1_sample(
            vec![[media.quic_id().into(),0,size as u64,0,0]],||raw::Connection::stats(r));
        let (before,unsent,denied)=loop {
            tokio::task::yield_now().await;
            let (stats,ranges,_,lost,counts,_)=sample();
            assert_eq!(lost,0);
            if counts[3]>0 && counts[7]+1200>=stats.path.cwnd {
                assert!(ranges[0][3]>0 && counts[7]>0);
                eprintln!("v={v:?} receiver_first={receiver_first} flight={} cwnd={} unsent={} denies={}",counts[7],stats.path.cwnd,ranges[0][3],counts[3]);
                break (stats,ranges[0][3],counts[3]);
            }
        };
        {
            let mut g=gate.lock().unwrap();
            assert!(g.bulk.unwrap()>0);
            g.sent.clear();
            g.attempts.clear();
            g.drop_reply=reply==Reply::Dropped;
        }
        if let Some((code,reason))=match reply {
            Reply::Empty=>Some((0,&b""[..])),
            Reply::Nonzero=>Some((7,&b"end"[..])),
            _=>None,
        } {
            // The capsule is queued, then the relay closes on its own.
            let mut a=Box::pin(client.finish_i2_connection());
            assert!(futures::poll!(&mut a).is_pending());
            raw::Connection::close(r,quinn::proto::error_to_http3(code).try_into().unwrap(),reason);
            let (x,y)=tokio::join!(a,relay.finish_i2_connection());
            let (after,ranges,_,_,_,_)=sample();
            assert!(x.1.is_err() && y.1.is_err());
            assert!(matches!(raw::Connection::close_reason(c),Some(raw::ConnectionError::ApplicationClosed(e))
                if e.reason.as_ref()==reason && e.error_code.into_inner()==quinn::proto::error_to_http3(code)),
                "malformed reply crossed the full window");
            assert_eq!(after.frame_tx.connection_close,1);
            assert_eq!(after.frame_tx.stream,before.frame_tx.stream);
            assert_eq!(ranges[0][3],unsent);
            return;
        }
        let mut a=Box::pin(client.finish_i2_connection());
        let mut b=Box::pin(relay.finish_i2_connection());
        if receiver_first {assert!(futures::poll!(&mut b).is_pending());}
        let start=Instant::now();
        assert!(futures::poll!(&mut a).is_pending());
        assert!(matches!(r.closed().await,quinn::SessionError::WebTransportError(
            quinn::WebTransportError::Closed(0,reason)) if reason=="end"));
        if !receiver_first {assert_eq!(recv.read(&mut byte).await.unwrap(),None);}
        let (x,y)=tokio::join!(a,b);
        let (after,ranges,_,_,counts,_)=sample();
        let g=gate.lock().unwrap();
        eprintln!("elapsed_us={} down_attempts={:?} socket_ok={:?} extra_denials={} client={:?} relay={:?}",
            start.elapsed().as_micros(),g.attempts,g.sent,counts[3]-denied,raw::Connection::close_reason(c),y.1);
        if reply==Reply::Dropped {
            assert!(!g.attempts.is_empty() && g.sent.is_empty());
            assert!(x.1.is_err());
            assert!(matches!(raw::Connection::close_reason(c),Some(raw::ConnectionError::LocallyClosed)));
        } else {
            assert!(x.1.is_ok(),"initiator needs the reply");
            assert!(!g.sent.is_empty());
            assert!(matches!(raw::Connection::close_reason(c),Some(raw::ConnectionError::ApplicationClosed(e))
                if e.error_code.into_inner()==quinn::proto::error_to_http3(0) && e.reason.as_ref()==b"end"));
        }
        // The relay accepted, its reply was handed off once and no STREAM
        // frame left after the window filled.
        assert!(y.1.is_ok());
        assert_eq!(after.frame_tx.connection_close,1);
        assert_eq!(after.frame_tx.stream,before.frame_tx.stream);
        assert_eq!(ranges[0][3],unsent);
    }).await
}

#[tokio::test]
async fn direct_fin_first(){pressure(None,true,Reply::Typed).await;}
#[tokio::test]
async fn direct_capsule_first(){pressure(None,false,Reply::Typed).await;}
#[tokio::test]
async fn proxy_fin_first(){pressure(Some(0),true,Reply::Typed).await;}
#[tokio::test]
async fn proxy_capsule_first(){pressure(Some(0),false,Reply::Typed).await;}
#[tokio::test]
async fn lost_reply(){
    for v in [None,Some(0)] {pressure(v,true,Reply::Dropped).await;}
}
#[tokio::test]
async fn empty_reply(){
    for v in [None,Some(0)] {pressure(v,true,Reply::Empty).await;}
}
#[tokio::test]
async fn nonzero_reply(){
    for v in [None,Some(0)] {pressure(v,true,Reply::Nonzero).await;}
}

#[tokio::test]
async fn teardown_fence(){
    for v in [None,Some(0)] {
        pair(v,|client,relay,gate|async move {
            gate.lock().unwrap().hold=true;
            let mut a=Box::pin(client.finish_i2_connection());
            let mut b=Box::pin(relay.finish_i2_connection());
            assert!(futures::poll!(&mut a).is_pending());
            relay.native().unwrap().closed().await;
            while gate.lock().unwrap().blocked.is_none(){tokio::task::yield_now().await;}
            let sent=gate.lock().unwrap().sent.len();
            assert!(futures::poll!(&mut b).is_pending(),"relay cannot release a blocked reply");
            let wake={
                let mut g=gate.lock().unwrap();
                g.hold=false;
                g.blocked.take().unwrap()
            };
            wake.wake();
            assert!(b.await.1.is_ok(),"flush after readiness");
            assert!(gate.lock().unwrap().sent.len()>sent,"socket send before owner return");
            assert!(a.await.1.is_ok());
        }).await;
    }
}

#[test]
fn drop_with_buffered_reply(){
    // Reproduce unguarded runtime destruction at the same raw close call
    // used by WT. No task runs between blocking writes and closing.
    let rt=tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap();
    let held=Arc::new(Mutex::new(None));
    let out=held.clone();
    rt.block_on(pair(None,|_client,relay,gate|async move {
        let r=relay.native().unwrap();
        gate.lock().unwrap().hold=true;
        let before=raw::Connection::stats(r).udp_tx.datagrams;
        raw::Connection::close(r,quinn::proto::error_to_http3(0).try_into().unwrap(),b"end");
        while gate.lock().unwrap().blocked.is_none(){tokio::task::yield_now().await;}
        let stats=raw::Connection::stats(r);
        assert_eq!(stats.udp_tx.datagrams,before+1);
        assert_eq!(stats.frame_tx.connection_close,0);
        let sent=gate.lock().unwrap().sent.len();
        *out.lock().unwrap()=Some((gate,sent));
    }));
    drop(rt);
    let (gate,sent)=held.lock().unwrap().take().unwrap();
    let mut g=gate.lock().unwrap();
    g.blocked.take();
    assert_eq!(g.sent.len(),sent);
}

#[tokio::test]
async fn never_writable(){
    pair(None,|client,relay,gate|async move {
        gate.lock().unwrap().hold=true;
        let mut a=Box::pin(client.finish_i2_connection());
        let mut b=Box::pin(relay.finish_i2_connection());
        assert!(futures::poll!(&mut a).is_pending());
        relay.native().unwrap().closed().await;
        tokio::time::pause();
        assert!(futures::poll!(&mut b).is_pending());
        advance(Duration::from_secs(2)).await;
        let std::task::Poll::Ready((_,end))=futures::poll!(&mut b) else {panic!("relay wait exceeds the join budget")};
        assert!(end.is_err(),"unsent reply fails the relay");
        assert!(a.await.1.is_err(),"unsent reply fails the initiator");
        gate.lock().unwrap().blocked.take();
    }).await
}

#[tokio::test]
async fn malformed_reply(){
    for (code,reason) in [(0,&b""[..]),(7,&b"end"[..])] {
        pair(None,|client,relay,_|async move {
            let mut a=Box::pin(client.finish_i2_connection());
            assert!(futures::poll!(&mut a).is_pending());
            raw::Connection::close(relay.native().unwrap(),quinn::proto::error_to_http3(code).try_into().unwrap(),reason);
            assert!(a.await.1.is_err());
            assert!(matches!(raw::Connection::close_reason(client.native().unwrap()),
                Some(raw::ConnectionError::ApplicationClosed(e)) if e.reason.as_ref()==reason
                && e.error_code.into_inner()==quinn::proto::error_to_http3(code)));
        }).await;
    }
}
