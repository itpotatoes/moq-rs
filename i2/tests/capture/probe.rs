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
}
