use super::*;

// Compile the actual pilot constructors, rather than reproducing their settings.
// This keeps access to Quinn's connection statistics inside the native crate;
// neither public transport APIs nor the endpoint logs need a statistics hook.
mod pilot {
    use crate as moq_native_ietf;
    include!("../../../skew-moq-spike/src/e2e_tile/endpoint.rs");
}

const BYTES_EACH_DIRECTION: usize = 4 * 1024 * 1024;

#[test]
fn only_pilot_paths_override_offload_and_mtu_contract_is_preserved() {
    let ordinary_new = Config::new("127.0.0.1:0".parse().unwrap(), None, tests::test_tls(false)).unwrap();
    let ordinary_socket = Config::with_socket(net::UdpSocket::bind("127.0.0.1:0").unwrap(), None, tests::test_tls(false));
    let publisher = pilot::publisher(tests::test_tls(false)).unwrap();
    let receiver = pilot::receiver(net::UdpSocket::bind("127.0.0.1:0").unwrap(), tests::test_tls(true));
    let library = format!("{:?}", quinn::TransportConfig::default());
    assert!(library.contains("enable_segmentation_offload: true"));
    assert!(library.contains("max_concurrent_uni_streams: 100,"));
    for (config, expected) in [(ordinary_new, None), (ordinary_socket, None), (publisher, Some(false)), (receiver, Some(false))] {
        assert_eq!(config.segmentation_offload, expected);
        assert_eq!(config.max_concurrent_uni_streams,expected.map(|_|65_536));
        // Quinn has no getters for these fields. Inspect its Debug view of the
        // actual builder output, not a separate description of our intention.
        let transport = build_transport_config(config.congestion, config.segmentation_offload, config.max_concurrent_uni_streams);
        let view = format!("{transport:?}");
        assert!(view.contains("initial_mtu: 1200,"), "{view}");
        assert!(view.contains("min_mtu: 1200,"), "{view}");
        assert!(view.contains("mtu_discovery_config: None,"), "{view}");
        assert!(view.contains(&format!("enable_segmentation_offload: {}", expected.unwrap_or(true))), "{view}");
        let applied=telemetry::AppliedTransport::capture(config.congestion,config.segmentation_offload,config.max_concurrent_uni_streams);
        for field in [format!("max_concurrent_uni_streams: {},",applied.max_concurrent_uni_streams),
            format!("max_concurrent_bidi_streams: {},",applied.max_concurrent_bidi_streams),
            format!("stream_receive_window: {},",applied.stream_receive_window),
            format!("receive_window: {},",applied.receive_window),format!("send_window: {},",applied.send_window),
            "max_idle_timeout: Some(10000),".into(),"keep_alive_interval: Some(4s),".into()] {
            assert!(view.contains(&field),"{field}: {view}");
        }
    }
}

async fn traffic(pilot_settings: bool) -> [quinn::ConnectionStats; 2] {
    let socket = net::UdpSocket::bind("127.0.0.1:0").unwrap();
    let addr = socket.local_addr().unwrap();
    let server_config = if pilot_settings {
        pilot::receiver(socket, tests::test_tls(true))
    } else {
        Config::with_socket(socket, None, tests::test_tls(true))
            .with_congestion(CongestionChoice::Cubic)
    };
    let client_config = if pilot_settings {
        pilot::publisher(tests::test_tls(false)).unwrap()
    } else {
        Config::new("[::]:0".parse().unwrap(), None, tests::test_tls(false)).unwrap()
            .with_congestion(CongestionChoice::Cubic)
    };
    let server = Endpoint::new(server_config).unwrap();
    let client = Endpoint::new(client_config).unwrap();
    // Use the endpoint's real server transport and its real client transport.
    // Raw QUIC makes the connection statistics accessible without a new API.
    let mut crypto = client.client.config.clone();
    crypto.alpn_protocols = vec![moq_transport::setup::ALPN.to_vec()];
    let crypto: quinn::crypto::rustls::QuicClientConfig = crypto.try_into().unwrap();
    let mut config = quinn::ClientConfig::new(Arc::new(crypto));
    config.transport_config(client.client.transport.clone());
    let incoming = async { server.server.as_ref().unwrap().quic.accept().await.unwrap().await.unwrap() };
    let outgoing = async { client.client.quic.connect_with(config, addr, "localhost").unwrap().await.unwrap() };
    let (publisher, receiver) = tokio::join!(outgoing, incoming);
    async fn transfer(sender: &quinn::Connection, receiver: &quinn::Connection) {
        let send = async {
            let mut stream = sender.open_uni().await.unwrap();
            stream.write_all(&vec![0x5a; BYTES_EACH_DIRECTION]).await.unwrap();
            stream.finish().unwrap();
            assert_eq!(stream.stopped().await.unwrap(), None);
        };
        let receive = async {
            let mut stream = receiver.accept_uni().await.unwrap();
            let bytes = stream.read_to_end(BYTES_EACH_DIRECTION).await.unwrap();
            assert_eq!(bytes.len(), BYTES_EACH_DIRECTION);
            assert!(bytes.iter().all(|&b| b == 0x5a));
        };
        tokio::join!(send, receive);
    }
    tokio::join!(transfer(&publisher, &receiver), transfer(&receiver, &publisher));
    let stats = [publisher.stats(), receiver.stats()];
    for (role, stat) in ["publisher", "receiver"].into_iter().zip(stats) {
        println!("C12 pilot={pilot_settings} role={role} application_bytes={BYTES_EACH_DIRECTION} datagrams={} ios={} udp_bytes={} mtu={} mtu_probes={}",
            stat.udp_tx.datagrams, stat.udp_tx.ios, stat.udp_tx.bytes, stat.path.current_mtu, stat.path.sent_plpmtud_probes);
        assert_eq!(stat.path.current_mtu, 1200);
        assert_eq!(stat.path.sent_plpmtud_probes, 0);
        assert!(stat.udp_tx.bytes >= BYTES_EACH_DIRECTION as u64);
        assert!(stat.udp_tx.datagrams >= BYTES_EACH_DIRECTION as u64 / 1200);
    }
    publisher.close(0u32.into(), b"regression complete");
    stats
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn pilot_disables_batching_in_both_directions_and_default_batches() {
    tokio::time::timeout(time::Duration::from_secs(30), async {
        let control = traffic(false).await;
        let pilot = traffic(true).await;
        for stat in control {
            assert!(stat.udp_tx.datagrams > stat.udp_tx.ios,
                "UNTESTED precondition: default did not batch on this host: {:?}", stat.udp_tx);
        }
        for stat in pilot {
            assert_eq!(stat.udp_tx.datagrams, stat.udp_tx.ios,
                "pilot must construct one transmit per datagram");
        }
    }).await.unwrap();
}
