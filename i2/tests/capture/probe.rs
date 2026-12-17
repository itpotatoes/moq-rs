// Detached Quinn states and in-memory Initial datagrams. Run against the I2 preparation.
use quinn_proto::ConnectionStats as Stats;
fn main() {
    Stats::i2_enable(||91);
    Stats::i2_probe();
    let (mut tails,overflow)=Stats::i2_disposals();
    assert_eq!((tails.len(),overflow),(1,0));
    let (id,at,rows,lost,_,_)=tails.pop().unwrap();
    assert_eq!((id,at,lost),(1,91,0));
    assert!(rows.iter().enumerate().all(|(i,r)|r[7]&65535==i as u64 && r[7]>>16>0));
    assert!(rows.windows(2).all(|r|r[0][7]>>16<r[1][7]>>16));
    let tags:Vec<_>=rows.iter().map(|r|r[2]).collect();
    assert_eq!(tags[0],12);
    assert!(tags.contains(&10));
    for tag in [7,9] {
        assert!(rows.iter().any(|r|r[2..7]==[tag,10,0,90,1]));
    }
    assert_eq!(tags.iter().filter(|&&x|x==6).count(),3);
    for tag in [6,7,8,9]{
        assert!(rows.iter().any(|r|r[2..6]==[tag,10,0,90]),"missing tag {tag}");
    }
    assert!(Stats::i2_disposals().0.is_empty());
    for _ in 0..5 {Stats::i2_probe();}
    assert_eq!(Stats::i2_disposals().1,1);
    initial();
}
// Real quinn-proto endpoints, no socket. The client only sends Initial.
// No credential or PKI fixture is needed to observe acceptance at the server.
fn initial() {
    use quinn_proto::{ClientConfig, DatagramEvent, Endpoint, ServerConfig};
    use quinn_proto::crypto::rustls::{QuicClientConfig, QuicServerConfig};
    use std::{sync::Arc,time::Instant};
    #[derive(Debug)]
    struct Mock;
    impl rustls::sign::SigningKey for Mock {
        fn choose_scheme(&self,_:&[rustls::SignatureScheme])->Option<Box<dyn rustls::sign::Signer>> {
            Some(Box::new(Mock))
        }
        fn algorithm(&self)->rustls::SignatureAlgorithm {rustls::SignatureAlgorithm::ED25519}
    }
    impl rustls::sign::Signer for Mock {
        fn sign(&self,_:&[u8])->Result<Vec<u8>,rustls::Error>{Ok(vec![0;64])}
        fn scheme(&self)->rustls::SignatureScheme{rustls::SignatureScheme::ED25519}
    }
    impl rustls::server::ResolvesServerCert for Mock {
        fn resolve(&self,_:rustls::server::ClientHello<'_>)->Option<Arc<rustls::sign::CertifiedKey>>{
            Some(Arc::new(rustls::sign::CertifiedKey::new(vec![vec![1;16].into()],Arc::new(Mock))))
        }
    }
    let provider=Arc::new(rustls::crypto::ring::default_provider());
    let tls=rustls::ServerConfig::builder_with_provider(provider.clone())
        .with_protocol_versions(&[&rustls::version::TLS13]).unwrap()
        .with_no_client_auth().with_cert_resolver(Arc::new(Mock));
    let tls_client=rustls::ClientConfig::builder_with_provider(provider)
        .with_protocol_versions(&[&rustls::version::TLS13]).unwrap()
        .with_root_certificates(rustls::RootCertStore::empty()).with_no_client_auth();
    let mut server=Endpoint::new(Default::default(),Some(Arc::new(ServerConfig::with_crypto(
        Arc::new(QuicServerConfig::try_from(tls).unwrap())))),false,Some([7;32]));
    let mut client=Endpoint::new(Default::default(),None,false,Some([9;32]));
    let config=ClientConfig::new(Arc::new(QuicClientConfig::try_from(tls_client).unwrap()));
    let now=Instant::now();
    let remote="127.0.0.1:5700".parse().unwrap();
    let (_,mut tx)=client.connect(now,config,remote,"localhost").unwrap();
    let mut wire=Vec::new();
    let n=tx.poll_transmit(now,1,&mut wire).unwrap().size;
    assert!(n>=1200);
    let coalesced=[&wire[..n],&wire[..n]].concat();
    let mut buf=Vec::new();
    let DatagramEvent::NewConnection(incoming)=server.handle(now,remote,None,None,
        coalesced.as_slice().into(),&mut buf).unwrap() else {panic!("Initial")};
    let (_,mut rx)=server.accept(incoming,now,&mut buf,None).unwrap();
    assert_eq!(rx.stats().udp_rx.bytes,0);
    let mut reply=Vec::new();
    let sent=rx.poll_transmit(now,1,&mut reply).unwrap().size;
    let DatagramEvent::ConnectionEvent(_,event)=server.handle(now,remote,None,None,
        coalesced.as_slice().into(),&mut buf).unwrap() else {panic!("next datagram")};
    rx.handle_event(event);
    drop(rx);
    let (mut tails,lost)=Stats::i2_disposals();
    assert_eq!((tails.len(),lost),(1,0));
    let (_,_,rows,dropped,_,udp)=tails.pop().unwrap();
    assert_eq!(dropped,0);
    let first:Vec<_>=rows.iter().filter(|r|r[2]==11).map(|r|(r[5],r[6])).collect();
    assert_eq!(first,vec![(2*n as u64,1)]);
    assert_eq!(udp,[sent as u64,1,2*n as u64,1]);
    drop(tx);
    assert_eq!(Stats::i2_disposals().0[0].5,[n as u64,1,0,0]);

    // The same synthetic endpoints, this time through handshake. Hold time
    // fixed while filling either the window or just the pacing bucket.
    // RFC 9000 §10.2.1-10.2.2: a peer packet re-arms a closing endpoint and a
    // peer close allows one draining reply. Both keep every send limit.
    for (paced,padded,draining) in [(false,false,false),(true,false,false),(false,true,false),(false,false,true)] {
        use quinn_proto::{Dir,TransportConfig,congestion::CubicConfig};
        let provider=Arc::new(rustls::crypto::ring::default_provider());
        let tls=rustls::ServerConfig::builder_with_provider(provider.clone())
            .with_protocol_versions(&[&rustls::version::TLS13]).unwrap()
            .with_no_client_auth().with_cert_resolver(Arc::new(Mock));
        let client_tls=rustls::ClientConfig::builder_with_provider(provider)
            .with_protocol_versions(&[&rustls::version::TLS13]).unwrap()
            .dangerous().with_custom_certificate_verifier(Arc::new(Synthetic)).with_no_client_auth();
        let mut cfg=ServerConfig::with_crypto(Arc::new(QuicServerConfig::try_from(tls).unwrap()));
        let mut transport=TransportConfig::default();
        transport.mtu_discovery_config(None).pad_to_mtu(padded);
        if paced {
            let mut cc=CubicConfig::default();
            cc.initial_window(120_000);
            transport.congestion_controller_factory(Arc::new(cc));
        }
        cfg.transport_config(Arc::new(transport));
        let mut server=Endpoint::new(Default::default(),Some(Arc::new(cfg)),false,Some([7;32]));
        let mut client=Endpoint::new(Default::default(),None,false,Some([9;32]));
        let config=ClientConfig::new(Arc::new(QuicClientConfig::try_from(client_tls).unwrap()));
        let (ch,mut peer)=client.connect(now,config,remote,"localhost").unwrap();
        let mut packet=Vec::new();
        let _=peer.poll_transmit(now,1,&mut packet).unwrap();
        let DatagramEvent::NewConnection(hello)=server.handle(now,remote,None,None,
            packet.as_slice().into(),&mut buf).unwrap() else {panic!("hello")};
        let (sh,mut relay)=server.accept(hello,now,&mut buf,None).unwrap();
        let mut at=now;
        for _ in 0..8 {
            transfer(&mut server,sh,&mut relay,&mut client,&mut peer,remote,at);
            at+=std::time::Duration::from_millis(10);
            transfer(&mut client,ch,&mut peer,&mut server,&mut relay,remote,at);
            at+=std::time::Duration::from_millis(10);
        }
        assert!(!relay.is_handshaking() && !relay.is_closed());
        let id=relay.streams().open(Dir::Uni).unwrap();
        let accepted=relay.send_stream(id).write(&[0;200_000]).unwrap();
        loop {
            packet.clear();
            if relay.poll_transmit(at,1,&mut packet).is_none(){break;}
        }
        let sample=|c:&quinn_proto::Connection|Stats::i1_sample(
            vec![[id.into(),0,accepted as u64,0,0]],||c.stats());
        let (before,ranges,_,_,counts,_)=sample(&relay);
        eprintln!("paced={paced} padded={padded} draining={draining} flight={} cwnd={} unsent={} denies={:?}",
            counts[7],before.path.cwnd,ranges[0][3],&counts[3..5]);
        assert!(ranges[0][3]>0 && counts[7]>0);
        assert!(counts[if paced{4}else{3}]>0,"pre-close stream denial");
        assert_eq!(counts[7]+1200<before.path.cwnd,paced);
        assert_eq!(before.frame_tx.connection_close,0);
        if draining {
            peer.close(at,0u32.into(),b"end".to_vec().into());
            packet.clear();
            assert!(peer.poll_transmit(at,1,&mut packet).is_some());
            let Some(DatagramEvent::ConnectionEvent(_,event))=server.handle(at,remote,None,None,
                packet.as_slice().into(),&mut buf) else {panic!("peer close")};
            relay.handle_event(event);
            assert_eq!(relay.stats().frame_rx.connection_close,1);
            packet.clear();
            assert!(relay.poll_transmit(at,1,&mut packet).is_none(),"draining reply keeps the window");
        } else {
            relay.close(at,0u32.into(),b"end".to_vec().into());
            packet.clear();
            let reply=relay.poll_transmit(at,1,&mut packet);
            assert_eq!(reply.is_some(),!padded,"first eligible terminal poll");
            assert_eq!(relay.stats().frame_tx.connection_close,0,"encoding is not handoff");
            if !padded {
                assert!(packet.len()<1200);
                // A peer packet sent before the close arrives re-arms the relay.
                let mut wire=Vec::new();
                peer.ping();
                assert!(peer.poll_transmit(at,1,&mut wire).is_some());
                let Some(DatagramEvent::ConnectionEvent(_,event))=server.handle(at,remote,None,None,
                    wire.as_slice().into(),&mut buf) else {panic!("peer packet")};
                relay.handle_event(event);
                let rx=peer.stats().frame_rx;
                let Some(DatagramEvent::ConnectionEvent(_,event))=client.handle(at,remote,None,None,
                    packet.as_slice().into(),&mut buf) else {panic!("terminal packet")};
                peer.handle_event(event);
                let got=peer.stats().frame_rx;
                assert_eq!((got.connection_close,got.stream,got.ping),(rx.connection_close+1,rx.stream,rx.ping));
                packet.clear();
                assert!(relay.poll_transmit(at,1,&mut packet).is_none(),"repeat close keeps every limit");
                assert_eq!(relay.stats().frame_tx.connection_close,1,"driver resumed after send");
            }
        }
        let (after,remaining,_,_,end,_)=sample(&relay);
        assert_eq!(after.frame_tx.stream,before.frame_tx.stream);
        assert_eq!((remaining,end[7]),(ranges,counts[7]));
        drop((peer,relay));
        Stats::i2_disposals();
    }
    assert!(Stats::i2_reply_handoff(),"prepared Quinn counts the handoff");
}

// Test-only mock for the synthetic in-memory signer above. No sockets.
#[derive(Debug)]
struct Synthetic;
use rustls::{client::danger::{HandshakeSignatureValid,ServerCertVerified,ServerCertVerifier},
    pki_types::{CertificateDer,ServerName,UnixTime},DigitallySignedStruct};
impl ServerCertVerifier for Synthetic {
    fn verify_server_cert(&self,_:&CertificateDer<'_>,_:&[CertificateDer<'_>],_:&ServerName<'_>,
        _:&[u8],_:UnixTime)->Result<ServerCertVerified,rustls::Error>{Ok(ServerCertVerified::assertion())}
    fn verify_tls12_signature(&self,_:&[u8],_:&CertificateDer<'_>,_:&DigitallySignedStruct)
        ->Result<HandshakeSignatureValid,rustls::Error>{unreachable!()}
    fn verify_tls13_signature(&self,_:&[u8],_:&CertificateDer<'_>,_:&DigitallySignedStruct)
        ->Result<HandshakeSignatureValid,rustls::Error>{Ok(HandshakeSignatureValid::assertion())}
    fn supported_verify_schemes(&self)->Vec<rustls::SignatureScheme>{vec![rustls::SignatureScheme::ED25519]}
}
fn transfer(src:&mut quinn_proto::Endpoint,handle:quinn_proto::ConnectionHandle,
    conn:&mut quinn_proto::Connection,dst:&mut quinn_proto::Endpoint,other:&mut quinn_proto::Connection,
    addr:std::net::SocketAddr,now:std::time::Instant){
    while let Some(e)=conn.poll_endpoint_events(){
        if let Some(response)=src.handle_event(handle,e){conn.handle_event(response);}
    }
    let mut wire=Vec::new();
    while conn.poll_transmit(now,1,&mut wire).is_some() {
        let Some(quinn_proto::DatagramEvent::ConnectionEvent(_,event))=
            dst.handle(now,addr,None,None,wire.as_slice().into(),&mut Vec::new()) else {panic!("handshake")};
        other.handle_event(event);
        wire.clear();
    }
}
