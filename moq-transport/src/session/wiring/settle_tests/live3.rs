//! Single-threaded scheduling lets a test withhold each end's next poll.
//! A v0 fixture forwards encrypted packets both ways through an ephemeral socket.
use super::*;
use std::future::Future;
use tokio::net::UdpSocket;

async fn pair<F: Future<Output=()>>(v:Option<u8>, test:impl FnOnce(Arc<Link>,Rows,Arc<Link>,Rows)->F) {
    let proxy=UdpSocket::bind("127.0.0.1:0").await.unwrap();
    let server=Cell::new(None);
    let flow=async {
        let (c,r)=super::super::loopback::routed(|addr|{
            server.set(Some(addr));
            if v.is_some(){proxy.local_addr().unwrap()}else{addr}
        }).await;
        BASE.set(Some(Instant::now()-Duration::from_millis(1)));
        let (client,cs)=link(false,v);
        let (relay,rs)=link(true,v);
        for (l,s) in [(&client,c),(&relay,r)] {
            assert_eq!(s.remote_address()==proxy.local_addr().unwrap(),v.is_some());
            l.native.set(s).unwrap();
            l.close_i2_inputs().unwrap();
            l.owners_done();
        }
        test(client,cs,relay,rs).await;
    };
    let mut seen=[0;2];
    let forward=async {
        let mut buf=[0;65536];
        let mut client=None;
        loop {
            let (n,from)=proxy.recv_from(&mut buf).await.unwrap();
            let down=from==server.get().unwrap();
            seen[usize::from(down)]+=1;
            let to=if down{client.unwrap()}else{client=Some(from);server.get().unwrap()};
            assert_eq!(proxy.send_to(&buf[..n],to).await.unwrap(),n);
        }
    };
    tokio::select! {
        _=flow=>(),
        _=forward=>unreachable!(),
        _=tokio::time::sleep(Duration::from_secs(5))=>panic!("close deadlock"),
    }
    assert_eq!(seen.iter().all(|n| *n>0),v.is_some());
}

async fn finish(l:&Link)->Result<()> {
    l.finish_i2_connection().await.1
}

async fn wire(v:Option<u8>,fin_first:bool) {
    pair(v,|client,cs,relay,rs|async move {
        let c=client.native().unwrap();
        let r=relay.native().unwrap();
        // Independent streams: make the FIN readable, then choose whether to
        // consume it before or after the authenticated close. No polling sleeps.
        let mut send=c.open_uni().await.unwrap();
        send.write_all(&[42]).await.unwrap();
        send.finish().unwrap();
        let mut recv=r.accept_uni().await.unwrap();
        let mut byte=[0];
        recv.read_exact(&mut byte).await.unwrap();
        assert_eq!(byte,[42]);
        send.stopped().await.unwrap();
        if fin_first {assert_eq!(recv.read(&mut byte).await.unwrap(),None);}
        let mut a=Box::pin(finish(&client));
        let mut b=Box::pin(finish(&relay));
        if fin_first {
            assert!(futures::poll!(&mut b).is_pending(),"relay waits for capsule");
            assert!(relay.local_close_us().is_none());
        }
        assert!(futures::poll!(&mut a).is_pending(),"client must await typed delivery");
        assert!(client.local_close_us().is_some());
        let terminal=r.read_datagram().await.unwrap_err();
        assert!(matches!(&terminal,quinn::SessionError::WebTransportError(
            quinn::WebTransportError::Closed(0,reason)) if reason=="end"),"capsule code and payload");
        if !fin_first {assert_eq!(recv.read(&mut byte).await.unwrap(),None);}
        let (one,two)=tokio::join!(a,b);
        one.expect("client response");
        two.expect("receiver capsule");
        for (rows,initiated) in [(cs,true),(rs,false)] {
            let ends=log(&rows,"connection_end");
            assert_eq!(ends.len(),1,"one terminal");
            let end=&ends[0];
            assert_eq!(end["closed"],true);
            assert_eq!(end["local_us"].is_number(),initiated);
            assert_eq!(end["close"]["accepted"],true,"terminal classification");
            assert_eq!(end["close"]["first"],json!({"webtransport":0,"length":3,"prefix":b"end"}),"first typed reason");
            assert_eq!(end["close"]["wt"]["capsule"],0,"session readback");
            if initiated {
                assert_eq!(end["close"]["quinn"]["application"],quinn::proto::error_to_http3(0));
            }else{assert_eq!(end["close"]["quinn"],"LocallyClosed");}
        }
    }).await
}

#[tokio::test]
async fn upload_fin_first(){wire(None,true).await;}
#[tokio::test]
async fn upload_capsule_first(){wire(None,false).await;}
#[tokio::test]
async fn v0_fin_first(){wire(Some(0),true).await;}
#[tokio::test]
async fn v0_capsule_first(){wire(Some(0),false).await;}

#[tokio::test]
async fn interrupted_close(){
    for v in [None,Some(0)] {
        for from_relay in [false,true] {
            for race in [false,true] {
                pair(v,|client,_,relay,_|async move{
                    let (src,dst)=if from_relay{(relay,client)}else{(client,relay)};
                    let s=src.native().unwrap();
                    if race {
                        // The capsule writer cannot run until this task yields.
                        s.close(0,b"end");
                        raw::Connection::close(s,7u32.into(),b"conflict");
                    }else{
                        // Intent and even an identical reason on raw QUIC are
                        // insufficient to prove the CONNECT transaction.
                        src.local_end.set(src.now()).unwrap();
                        raw::Connection::close(s,0u32.into(),b"end");
                    }
                    raw::Connection::closed(dst.native().unwrap()).await;
                    assert!(finish(&dst).await.is_err(),"raw peer teardown");
                    assert!(finish(&src).await.is_err(),"unconfirmed local teardown");
                }).await;
            }
        }
    }
}

#[tokio::test(start_paused=true)]
async fn first_cause_survives() {
    let local=raw::ConnectionError::LocallyClosed;
    let eof=session(local.clone().into());
    let code=|n|quinn::SessionError::from(quinn::WebTransportError::Closed(n,"end".into()));
    let ack=application(quinn::proto::error_to_http3(0));
    for v in [None,Some(0)] {
        for relay in [true,false] {
            for eof_first in [false,true] {
                BASE.set(Some(Instant::now()));
                let (l,rows)=link(relay,v);
                advance(Duration::from_millis(1)).await;
                l.i2_accept_stop(clock(),"drain").unwrap();
                let mut set=IoSet::reserve(l.clone()).unwrap();
                let (tx,rx)=oneshot::channel();
                let (tx2,rx2)=oneshot::channel();
                set.start("control_in",async move{Err(rx.await.unwrap())});
                set.start("datagrams",async move{Err(rx2.await.unwrap())});
                let mut settle=Box::pin(set.settle(None,None));
                assert!(futures::poll!(&mut settle).is_pending());
                tx.send(if eof_first{eof.clone()}else{close(0)}).unwrap();
                assert!(futures::poll!(&mut settle).is_pending());
                tx2.send(if eof_first{close(0)}else{eof.clone()}).unwrap();
                assert!(futures::poll!(&mut settle).is_pending());
                // At recheck neither current native view is available.
                assert_eq!(l.proof.evidence()["webtransport"],0,"capture on receive");
                l.owners_done();
                assert!(settle.await.is_ok(),"same-link retained proof");
                check(&l,&rows);
                let raw=if relay{&local}else{&ack};
                assert!(l.proof.delivered(relay,!relay,Some(raw)),"both close roles");
                assert!(!l.proof.delivered(relay,relay,Some(raw)),"wrong initiator");
                l.proof.observe(&code(7),Some(&local));
                l.proof.observe(&code(0),Some(raw));
                assert_eq!(l.proof.evidence()["webtransport"],0,"first cause immutable");
                assert!(!l.proof.delivered(relay,!relay,Some(raw)),"sticky later conflict");
            }
        }
    }
    let vacant=super::super::close::Proof::default();
    vacant.observe(&local.clone().into(),Some(&local));
    assert!(!vacant.delivered(true,false,Some(&local)),"intent without capsule");
    assert!(!vacant.delivered(false,true,Some(&local)),"timeout is local only");
    vacant.observe(&code(0),Some(&local));
    assert!(!vacant.delivered(false,true,Some(&local)),"no response");
    assert!(!vacant.delivered(false,true,Some(&application(0))),"unmapped raw zero");
    let mut empty=ack.clone();
    if let raw::ConnectionError::ApplicationClosed(c)=&mut empty {c.reason=bytes::Bytes::new();}
    assert!(!vacant.delivered(false,true,Some(&empty)),"empty CONNECT fallback");
    vacant.observe(&code(0),Some(&application(7)));
    assert!(!vacant.confirm(&eof,Some(&code(0)),Some(local),false),"raw contradiction retained");
}

#[tokio::test]
async fn end_transaction() {
    for v in [None,Some(0)] {
        let (c,r)=super::super::loopback::endpoints().await;
        BASE.set(Some(Instant::now()-Duration::from_millis(1)));
        let (client,cs)=link(false,v);
        let (relay,rs)=link(true,v);
        client.native.set(c).unwrap();
        relay.native.set(r).unwrap();
        assert!(finish(&client).await.is_err(),"no drain");
        assert!(client.local_close_us().is_none());
        client.signal_drain();
        relay.signal_drain();
        let mut receiver=Box::pin(finish(&relay));
        assert!(futures::poll!(&mut receiver).is_pending(),"receiver waits");
        assert!(relay.local_close_us().is_none(),"single initiator");
        let mut sender=Box::pin(finish(&client));
        assert!(futures::poll!(&mut sender).is_pending(),"asynchronous delivery");
        assert!(client.local_close_us().is_some(),"client close");
        let (a,b)=tokio::join!(sender,receiver);
        assert!(a.is_ok() && b.is_ok(),"typed bidirectional proof");
        for logbook in [cs,rs] {
            let rows=log(&logbook,"connection_end");
            let event=rows.last().unwrap();
            assert_eq!(event["close"]["first"]["prefix"],json!(b"end"),"CONNECT payload");
            assert_eq!(event["close"]["accepted"],true,"connection_end verdict");
            assert_eq!(event["close"]["wt"]["capsule"],0,"session close readback");
            assert!(!event["close"]["quinn"].is_null(),"Quinn close readback");
        }
    }
}

#[tokio::test]
async fn connect_stream_orders() {
    use quinn::proto::{Capsule,Frame,Http3CapsuleReader,VarInt};
    use tokio::io::AsyncWriteExt;
    let capsule=Capsule::CloseWebTransportSession{code:0,reason:"end".into()};
    let mut encoded=Vec::new();
    capsule.encode(&mut encoded);
    let mut data=Vec::new();
    Frame::DATA.encode(&mut data);
    VarInt::try_from(encoded.len()).unwrap().encode(&mut data);
    data.extend_from_slice(&encoded);
    for v in [None,Some(0)] {
        for relay in [true,false] {
            for n in [0,data.len()-1,data.len()] {
                let (mut tx,rx)=tokio::io::duplex(64);
                let mut reader=Http3CapsuleReader::new(rx);
                let (l,_)=link(relay,v);
                tx.write_all(&data[..n]).await.unwrap();
                if n==data.len(){
                    assert_eq!(reader.read().await.unwrap(),Some(capsule.clone()));
                    tx.shutdown().await.unwrap();
                    assert_eq!(reader.read().await.unwrap(),None);
                }else{
                    // A real CONNECT EOF is terminal. Unlike an idle local
                    // notification it cannot be followed by more stream bytes.
                    tx.shutdown().await.unwrap();
                    let first=reader.read().await;
                    if n==0{assert_eq!(first.unwrap(),None);}else{assert!(first.is_err());}
                    assert!(tx.write_all(&data[n..]).await.is_err());
                    assert!(!l.proof.delivered(relay,!relay,Some(&raw::ConnectionError::LocallyClosed)));
                }
            }
        }
    }
}
