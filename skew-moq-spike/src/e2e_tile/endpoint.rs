// Configuration paths shared by the pilot binaries and their transport regression.
use moq_native_ietf::{quic, tls};
use std::net::UdpSocket;

pub fn publisher(tls: tls::Config) -> anyhow::Result<quic::Config> {
    Ok(quic::Config::new("[::]:0".parse()?, None, tls)?
        .with_congestion(quic::CongestionChoice::Cubic)
        .with_segmentation_offload(false)
        .with_max_concurrent_uni_streams(65_536))
}

pub fn receiver(socket: UdpSocket, tls: tls::Config) -> quic::Config {
    quic::Config::with_socket(socket, None, tls)
        .with_congestion(quic::CongestionChoice::Cubic)
        .with_segmentation_offload(false)
        .with_max_concurrent_uni_streams(65_536)
}
