pub mod telemetry;
// SPDX-FileCopyrightText: 2024-2026 Cloudflare Inc., Luke Curley, Mike English and contributors
// SPDX-License-Identifier: MIT OR Apache-2.0

use std::{
    collections::HashSet,
    fmt,
    fs::File,
    io::BufWriter,
    net::{self, IpAddr},
    path::PathBuf,
    sync::{Arc, Mutex},
    time,
};

use anyhow::Context;
use clap::Parser;
use socket2::{Domain, Protocol, Socket, Type};
use url::Url;

use moq_transport::session::Transport;

use crate::tls;

use futures::future::BoxFuture;
use futures::stream::{FuturesUnordered, StreamExt};
use futures::FutureExt;

/// Represents the address family of the local QUIC socket.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AddressFamily {
    Ipv4,
    Ipv6,
    /// IPv6 with dual-stack support (IPV6_V6ONLY=false)
    Ipv6DualStack,
}

pub enum Host {
    Ip(IpAddr),
    Name(String),
}

impl fmt::Display for AddressFamily {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            AddressFamily::Ipv4 => write!(f, "IPv4"),
            AddressFamily::Ipv6 => write!(f, "IPv6"),
            AddressFamily::Ipv6DualStack => write!(f, "IPv6 (dual stack)"),
        }
    }
}

/// Bind a UDP socket, attempting dual-stack if the address is IPv6.
///
/// For IPv6 addresses, attempts to set `IPV6_V6ONLY = false` to enable
/// dual-stack operation (accepting both IPv4 and IPv6 traffic). This is
/// the default on Linux but must be explicitly requested on macOS/Windows.
///
/// Returns `(socket, is_dual_stack)` where `is_dual_stack` indicates
/// whether the socket can handle both IPv4 and IPv6 destinations.
fn bind_smart(addr: net::SocketAddr) -> anyhow::Result<(net::UdpSocket, bool)> {
    let domain = if addr.is_ipv6() {
        Domain::IPV6
    } else {
        Domain::IPV4
    };
    let socket = Socket::new(domain, Type::DGRAM, Some(Protocol::UDP))
        .context("failed to create UDP socket")?;

    let mut is_dual_stack = false;

    if addr.is_ipv6() {
        match socket.set_only_v6(false) {
            Ok(()) => {
                is_dual_stack = true;
                tracing::debug!(addr = %addr, "IPv6 dual-stack enabled (IPV6_V6ONLY=false)");
            }
            Err(e) => {
                tracing::warn!(
                    addr = %addr,
                    error = %e,
                    "Could not enable dual-stack on IPv6 socket; \
                     IPv4-only destinations may be unreachable"
                );
            }
        }
    }

    socket
        .bind(&addr.into())
        .with_context(|| format!("failed to bind UDP socket to {}", addr))?;

    let local_addr = match socket.local_addr() {
        Ok(a) => a
            .as_socket()
            .map(|s| s.to_string())
            .unwrap_or_else(|| "<non-IP address>".to_string()),
        Err(e) => {
            tracing::warn!(error = %e, "failed to get local address after successful bind");
            "<unknown>".to_string()
        }
    };

    tracing::info!(
        bind = %addr,
        local = %local_addr,
        dual_stack = is_dual_stack,
        "UDP socket bound"
    );

    Ok((socket.into(), is_dual_stack))
}

/// QUIC congestion controller used by every connection of an [`Endpoint`].
///
/// The default, [`CongestionChoice::Bbr`], is the controller moq-rs has always
/// set explicitly; quinn's own default would be CUBIC. Both variants use the
/// quinn config defaults (`BbrConfig::default()` / `CubicConfig::default()`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, clap::ValueEnum)]
pub enum CongestionChoice {
    /// quinn BBR (`BbrConfig::default()`): the historical moq-rs setting.
    #[default]
    Bbr,
    /// quinn CUBIC (`CubicConfig::default()`).
    Cubic,
}

impl CongestionChoice {
    /// The CLI spelling (`bbr` / `cubic`).
    pub fn as_str(self) -> &'static str {
        match self {
            CongestionChoice::Bbr => "bbr",
            CongestionChoice::Cubic => "cubic",
        }
    }
}

impl fmt::Display for CongestionChoice {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

/// Build a TransportConfig with our standard settings
///
/// This is used both for the base endpoint config and when creating
/// per-connection configs with qlog enabled.
fn build_transport_config(congestion: CongestionChoice, segmentation_offload: Option<bool>, max_uni: Option<u32>) -> quinn::TransportConfig {
    build_transport_config_limits(congestion, segmentation_offload, max_uni, None)
}

/// [`build_transport_config`] plus an optional peer-initiated bidi stream
/// limit (opt-in; `None` keeps quinn's default exactly as before).
fn build_transport_config_limits(congestion: CongestionChoice, segmentation_offload: Option<bool>, max_uni: Option<u32>,
                                 max_bidi: Option<u32>) -> quinn::TransportConfig {
    let mut transport = quinn::TransportConfig::default();
    transport.max_idle_timeout(Some(time::Duration::from_secs(10).try_into().unwrap()));
    transport.keep_alive_interval(Some(time::Duration::from_secs(4))); // TODO make this smarter
    match congestion {
        CongestionChoice::Bbr => transport
            .congestion_controller_factory(Arc::new(quinn::congestion::BbrConfig::default())),
        CongestionChoice::Cubic => transport
            .congestion_controller_factory(Arc::new(quinn::congestion::CubicConfig::default())),
    };
    transport.mtu_discovery_config(None); // Disable MTU discovery
    if let Some(enabled) = segmentation_offload {
        transport.enable_segmentation_offload(enabled);
    }
    if let Some(limit) = max_uni { transport.max_concurrent_uni_streams(limit.into()); }
    if let Some(limit) = max_bidi { transport.max_concurrent_bidi_streams(limit.into()); }
    transport
}

/// Explicit, opt-in transport profile (stage 2a). Every field is applied with
/// its quinn setter on top of [`build_transport_config`]; nothing is left to a
/// library default silently. Without a profile nothing here runs.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct TransportProfile {
    pub congestion: CongestionChoice,
    /// Local send window W in bytes (`TransportConfig::send_window`).
    pub send_window: u64,
    /// Advertised per-stream and connection receive windows in bytes.
    pub stream_receive_window: u32,
    pub receive_window: u32,
    /// Peer-initiated stream limits this endpoint advertises.
    pub max_concurrent_uni_streams: u32,
    pub max_concurrent_bidi_streams: u32,
    pub segmentation_offload: bool,
}

/// The base settings of [`build_transport_config`] plus every profile field.
pub fn profiled_transport_config(profile: &TransportProfile) -> quinn::TransportConfig {
    let mut transport = build_transport_config(
        profile.congestion,
        Some(profile.segmentation_offload),
        Some(profile.max_concurrent_uni_streams),
    );
    transport.send_window(profile.send_window);
    transport.stream_receive_window(quinn::VarInt::from_u32(profile.stream_receive_window));
    transport.receive_window(quinn::VarInt::from_u32(profile.receive_window));
    transport.max_concurrent_bidi_streams(quinn::VarInt::from_u32(profile.max_concurrent_bidi_streams));
    transport
}

/// CLOCK_MONOTONIC in µs, the clock of the skew logs (`t_gen`/`t_recv`).
/// Used only to anchor a client qlog's relative event times.
fn clock_monotonic_us() -> u64 {
    let mut ts = libc::timespec {
        tv_sec: 0,
        tv_nsec: 0,
    };
    // SAFETY: `ts` is a valid, writable timespec; CLOCK_MONOTONIC always exists on Linux.
    unsafe {
        libc::clock_gettime(libc::CLOCK_MONOTONIC, &mut ts);
    }
    (ts.tv_sec as u64) * 1_000_000 + (ts.tv_nsec as u64) / 1000
}

#[derive(Parser, Clone)]
pub struct Args {
    /// Listen for UDP packets on the given address.
    ///
    /// Defaults to [::]:0 (IPv6 with dual-stack). If the default IPv6 bind
    /// fails, automatically falls back to 0.0.0.0 (IPv4-only) with a warning.
    /// Explicitly provided IPv6 addresses will not fall back.
    #[arg(long, default_value = Args::DEFAULT_BIND)]
    pub bind: net::SocketAddr,

    /// Directory to write qlog files (one per connection)
    #[arg(long)]
    pub qlog_dir: Option<PathBuf>,

    #[command(flatten)]
    pub tls: tls::Args,
}

impl Default for Args {
    fn default() -> Self {
        Self {
            bind: Self::DEFAULT_BIND.parse().unwrap(),
            qlog_dir: None,
            tls: Default::default(),
        }
    }
}

impl Args {
    /// The default bind address used when `--bind` is not explicitly provided.
    const DEFAULT_BIND: &str = "[::]:0";

    pub fn load(&self) -> anyhow::Result<Config> {
        let tls = self.tls.load()?;

        match Config::new(self.bind, self.qlog_dir.clone(), tls.clone()) {
            Ok(config) => Ok(config),
            Err(e) if self.bind.to_string() == Self::DEFAULT_BIND => {
                // IPv6 default bind failed -- try falling back to IPv4.
                // Only do this for the default; if the user explicitly
                // requested an IPv6 address, respect that and propagate
                // the error.
                let fallback = net::SocketAddr::new(
                    net::IpAddr::V4(net::Ipv4Addr::UNSPECIFIED),
                    self.bind.port(),
                );
                tracing::warn!(
                    requested = %self.bind,
                    fallback = %fallback,
                    error = %e,
                    "IPv6 bind failed, falling back to IPv4"
                );
                Config::new(fallback, self.qlog_dir.clone(), tls).with_context(|| {
                    format!("IPv4 fallback also failed (original IPv6 error: {})", e)
                })
            }
            Err(e) => Err(e),
        }
    }
}

/// A hook to wrap the endpoint's [`quinn::AsyncUdpSocket`] before it is handed
/// to quinn.
///
/// This lets callers interpose custom socket behavior — for example,
/// byte-counting for metrics — without this crate depending on the caller's
/// instrumentation. The closure receives the runtime-wrapped socket and
/// returns the socket quinn should actually use (typically the input wrapped
/// in a decorator).
///
/// Construct one via [`Config::with_socket_wrapper`], which accepts any
/// matching closure; this boxed alias is the stored form. `Box` (rather than
/// `Arc`) is sufficient because `Config` is not `Clone` and the wrapper is
/// invoked exactly once, during [`Endpoint::new`].
pub type SocketWrapperFn = Box<
    dyn Fn(Arc<dyn quinn::AsyncUdpSocket>) -> Arc<dyn quinn::AsyncUdpSocket>
        + Send
        + Sync
        + 'static,
>;

pub struct Config {
    pub bind: Option<net::SocketAddr>,
    pub socket: net::UdpSocket,
    pub is_dual_stack: bool,
    pub qlog_dir: Option<PathBuf>,
    pub tls: tls::Config,
    pub tags: HashSet<String>,
    /// Optional hook to wrap the [`quinn::AsyncUdpSocket`] before endpoint
    /// creation. Defaults to `None` (no wrapping). See [`SocketWrapperFn`].
    pub socket_wrapper: Option<SocketWrapperFn>,
    /// Congestion controller for every connection (base and per-connection
    /// qlog transport configs). Defaults to BBR. See [`Config::with_congestion`].
    pub congestion: CongestionChoice,
    /// Optional source-level override; `None` preserves Quinn's default.
    /// This is deliberately not an argument in [`Args`].
    pub segmentation_offload: Option<bool>,
    pub max_concurrent_uni_streams: Option<u32>,
    /// Opt-in peer-initiated bidi stream limit; `None` keeps quinn's default.
    pub max_concurrent_bidi_streams: Option<u32>,
    /// Opt-in explicit profile; `None` keeps every endpoint as before.
    pub transport_profile: Option<TransportProfile>,
    telemetry: Option<tokio::sync::mpsc::Sender<telemetry::Telemetry>>,
    /// Also write a qlog for each outgoing (client) connection into
    /// `qlog_dir`. Defaults to `false`: `qlog_dir` alone covers only accepted
    /// (server) connections, as before. See [`Config::with_client_qlog`].
    pub client_qlog: bool,
}

impl Config {
    pub fn new(
        bind: net::SocketAddr,
        qlog_dir: Option<PathBuf>,
        tls: tls::Config,
    ) -> anyhow::Result<Self> {
        let (socket, is_dual_stack) = bind_smart(bind)?;
        Ok(Self {
            bind: Some(bind),
            socket,
            is_dual_stack,
            qlog_dir,
            tls,
            tags: HashSet::new(),
            socket_wrapper: None,
            congestion: CongestionChoice::default(),
            segmentation_offload: None,
            max_concurrent_uni_streams: None,
            max_concurrent_bidi_streams: None,
            transport_profile: None,
            telemetry: None,
            client_qlog: false,
        })
    }

    pub fn with_socket(
        socket: net::UdpSocket,
        qlog_dir: Option<PathBuf>,
        tls: tls::Config,
    ) -> Self {
        // Probe the socket to detect dual-stack capability rather than assuming.
        let is_dual_stack = socket.local_addr().is_ok_and(|addr| {
            addr.is_ipv6() && {
                let sock_ref = socket2::SockRef::from(&socket);
                sock_ref.only_v6().map(|v6only| !v6only).unwrap_or(false)
            }
        });

        Self {
            bind: None,
            socket,
            is_dual_stack,
            qlog_dir,
            tls,
            tags: HashSet::new(),
            socket_wrapper: None,
            congestion: CongestionChoice::default(),
            segmentation_offload: None,
            max_concurrent_uni_streams: None,
            max_concurrent_bidi_streams: None,
            transport_profile: None,
            telemetry: None,
            client_qlog: false,
        }
    }

    pub fn with_tag(mut self, tag: String) -> Self {
        self.tags.insert(tag);
        self
    }

    /// Attach a closure that wraps the endpoint's [`quinn::AsyncUdpSocket`]
    /// before it is handed to quinn. See [`SocketWrapperFn`].
    pub fn with_socket_wrapper<F>(mut self, wrapper: F) -> Self
    where
        F: Fn(Arc<dyn quinn::AsyncUdpSocket>) -> Arc<dyn quinn::AsyncUdpSocket>
            + Send
            + Sync
            + 'static,
    {
        self.socket_wrapper = Some(Box::new(wrapper));
        self
    }

    /// Select the QUIC congestion controller. Without this call the endpoint
    /// uses [`CongestionChoice::Bbr`], the historical moq-rs setting.
    pub fn with_congestion(mut self, congestion: CongestionChoice) -> Self {
        self.congestion = congestion;
        self
    }

    /// Override segmentation offload for this endpoint, including qlog configs.
    /// Callers that do not opt in retain the library default.
    pub fn with_segmentation_offload(mut self, enabled: bool) -> Self {
        self.segmentation_offload = Some(enabled);
        self
    }

    /// Opt-in initial credit; all other callers retain the library default.
    pub fn with_max_concurrent_uni_streams(mut self, limit: u32) -> Self {
        self.max_concurrent_uni_streams = Some(limit);
        self
    }

    /// Opt-in peer-initiated bidi stream limit (with the uni setter above,
    /// the ingress stream limits a server advertises to every connection).
    /// Unlike [`Config::with_transport_profile`] it changes nothing else.
    pub fn with_max_concurrent_bidi_streams(mut self, limit: u32) -> Self {
        self.max_concurrent_bidi_streams = Some(limit);
        self
    }

    /// Apply an explicit [`TransportProfile`] to every connection of this
    /// endpoint. It replaces the congestion, offload and uni-stream choices.
    /// Qlog transport rebuilds would bypass it, so the two are exclusive.
    pub fn with_transport_profile(mut self, profile: TransportProfile) -> Self {
        self.congestion = profile.congestion;
        self.segmentation_offload = Some(profile.segmentation_offload);
        self.max_concurrent_uni_streams = Some(profile.max_concurrent_uni_streams);
        self.transport_profile = Some(profile);
        self
    }

    /// Fixed four-connection relay audit. No configuration changes.
    pub fn with_relay_telemetry(mut self) -> (Self, tokio::sync::mpsc::Receiver<telemetry::Telemetry>) {
        let (tx, rx) = tokio::sync::mpsc::channel(4);
        self.telemetry = Some(tx);
        (self, rx)
    }

    /// Single-session pilot telemetry, captured before wrapper conversion.
    pub fn with_telemetry(mut self) -> (Self, tokio::sync::mpsc::Receiver<telemetry::Telemetry>) {
        let (tx, rx) = tokio::sync::mpsc::channel(1);
        self.telemetry = Some(tx);
        (self, rx)
    }

    /// When `enabled` and `qlog_dir` is set, every outgoing connection made
    /// through [`Client::connect`] writes `<initial-dcid>_client.qlog` into
    /// `qlog_dir` (the same CID names the peer's `_server.qlog`). Without this
    /// call client connections write no qlog, exactly as before.
    pub fn with_client_qlog(mut self, enabled: bool) -> Self {
        self.client_qlog = enabled;
        self
    }
}

pub struct Endpoint {
    pub client: Client,
    pub server: Option<Server>,
    /// Tags associated with this endpoint
    /// These are used to filter endpoints for different purposes, for eg-
    /// "server" tag is used to filter endpoints for relay server
    /// "forward" tag is used to filter endpoints for forwarder
    /// This is upto the user to define and use
    pub tags: HashSet<String>,
}

impl Endpoint {
    pub fn new(config: Config) -> anyhow::Result<Self> {
        // Validate qlog directory if provided

        if let Some(qlog_dir) = &config.qlog_dir {
            if !qlog_dir.exists() {
                anyhow::bail!("qlog directory does not exist: {}", qlog_dir.display());
            }
            if !qlog_dir.is_dir() {
                anyhow::bail!("qlog path is not a directory: {}", qlog_dir.display());
            }
            tracing::info!("qlog output enabled: {}", qlog_dir.display());
        }

        // Build transport config with our standard settings
        let transport = Arc::new(match &config.transport_profile {
            Some(profile) => {
                anyhow::ensure!(config.qlog_dir.is_none(), "a transport profile excludes qlog rebuilds");
                profiled_transport_config(profile)
            }
            None => build_transport_config_limits(config.congestion, config.segmentation_offload,
                config.max_concurrent_uni_streams, config.max_concurrent_bidi_streams),
        });

        let mut server_config = None;

        if let Some(mut config) = config.tls.server {
            config.alpn_protocols = vec![
                web_transport_quinn::ALPN.as_bytes().to_vec(),
                moq_transport::setup::ALPN.to_vec(),
            ];
            config.key_log = Arc::new(rustls::KeyLogFile::new());

            let config: quinn::crypto::rustls::QuicServerConfig = config.try_into()?;
            let mut config = quinn::ServerConfig::with_crypto(Arc::new(config));
            config.transport_config(transport.clone());

            server_config = Some(config);
        }

        // There's a bit more boilerplate to make a generic endpoint.
        let runtime = quinn::default_runtime().context("no async runtime")?;
        let endpoint_config = quinn::EndpointConfig::default();
        let socket = config.socket;

        // Create the generic QUIC endpoint. When a socket wrapper is configured,
        // wrap the std socket into quinn's AsyncUdpSocket and let the caller
        // interpose (e.g. for byte-counting metrics) before quinn takes it.
        let quic = match config.socket_wrapper {
            Some(wrap) => {
                let async_socket = runtime
                    .wrap_udp_socket(socket)
                    .context("failed to wrap UDP socket")?;
                let wrapped = wrap(async_socket);
                quinn::Endpoint::new_with_abstract_socket(
                    endpoint_config,
                    server_config.clone(),
                    wrapped,
                    runtime,
                )
                .context("failed to create QUIC endpoint")?
            }
            None => quinn::Endpoint::new(endpoint_config, server_config.clone(), socket, runtime)
                .context("failed to create QUIC endpoint")?,
        };

        let qlog_dir = config.qlog_dir.map(Arc::new);
        let client_qlog_dir = if config.client_qlog {
            qlog_dir.clone()
        } else {
            None
        };

        let server = server_config.map(|base_server_config| Server {
            quic: quic.clone(),
            accept: Default::default(),
            qlog_dir,
            base_server_config: Arc::new(base_server_config),
            congestion: config.congestion,
            segmentation_offload: config.segmentation_offload,
            max_concurrent_uni_streams: config.max_concurrent_uni_streams,
            max_concurrent_bidi_streams: config.max_concurrent_bidi_streams,
            telemetry: config.telemetry.clone(),
        });

        let client = Client {
            quic,
            config: config.tls.client,
            transport,
            is_dual_stack: config.is_dual_stack,
            qlog_dir: client_qlog_dir,
            congestion: config.congestion,
            segmentation_offload: config.segmentation_offload,
            max_concurrent_uni_streams: config.max_concurrent_uni_streams,
            max_concurrent_bidi_streams: config.max_concurrent_bidi_streams,
            telemetry: config.telemetry.clone(),
        };

        Ok(Self {
            client,
            server,
            tags: config.tags,
        })
    }
}

pub struct Server {
    quic: quinn::Endpoint,
    accept: FuturesUnordered<
        BoxFuture<'static, anyhow::Result<(web_transport::Session, String, Transport)>>,
    >,
    qlog_dir: Option<Arc<PathBuf>>,
    base_server_config: Arc<quinn::ServerConfig>,
    congestion: CongestionChoice,
    segmentation_offload: Option<bool>,
    max_concurrent_uni_streams: Option<u32>,
    max_concurrent_bidi_streams: Option<u32>,
    telemetry: Option<tokio::sync::mpsc::Sender<telemetry::Telemetry>>,
}

impl Server {
    pub async fn accept(&mut self) -> Option<(web_transport::Session, String, Transport)> {
        loop {
            tokio::select! {
                res = self.quic.accept() => {
                    let conn = res?;
                    let qlog_dir = self.qlog_dir.clone();
                    let base_server_config = self.base_server_config.clone();
                    let congestion = self.congestion;
                    let segmentation_offload = self.segmentation_offload;
                    self.accept.push(Self::accept_session(conn, qlog_dir, base_server_config, congestion, segmentation_offload, self.max_concurrent_uni_streams, self.max_concurrent_bidi_streams, self.telemetry.clone()).boxed());
                },
                res = self.accept.next(), if !self.accept.is_empty() => {
                    match res? {
                        Ok(result) => return Some(result),
                        Err(err) => {
                            tracing::warn!("failed to accept QUIC connection: {}", err.root_cause());
                            continue;
                        }
                    }
                }
            }
        }
    }

    async fn accept_session(
        conn: quinn::Incoming,
        qlog_dir: Option<Arc<PathBuf>>,
        base_server_config: Arc<quinn::ServerConfig>,
        congestion: CongestionChoice,
        segmentation_offload: Option<bool>,
        max_concurrent_uni_streams: Option<u32>,
        max_concurrent_bidi_streams: Option<u32>,
        telemetry: Option<tokio::sync::mpsc::Sender<telemetry::Telemetry>>,
    ) -> anyhow::Result<(web_transport::Session, String, Transport)> {
        // Capture the original destination connection ID BEFORE accepting
        // This is the actual QUIC CID that can be used for qlog/mlog correlation
        let orig_dst_cid = conn.orig_dst_cid();
        let connection_id_hex = orig_dst_cid.to_string();

        // Configure per-connection qlog if enabled
        let mut conn = if let Some(qlog_dir) = qlog_dir {
            // Create qlog file path using connection ID
            let qlog_path = qlog_dir.join(format!("{}_server.qlog", connection_id_hex));

            // Create transport config with our standard settings plus qlog
            let mut transport = build_transport_config_limits(congestion, segmentation_offload, max_concurrent_uni_streams,
                max_concurrent_bidi_streams);

            let file = File::create(&qlog_path).context("failed to create qlog file")?;
            let writer = BufWriter::new(file);

            let mut qlog = quinn::QlogConfig::default();
            qlog.writer(Box::new(writer))
                .title(Some("moq-relay".into()));
            transport.qlog_stream(qlog.into_stream());

            // Create custom server config with qlog-enabled transport
            let mut server_config = (*base_server_config).clone();
            server_config.transport_config(Arc::new(transport));

            tracing::debug!(
                "qlog enabled: cid={} path={}",
                connection_id_hex,
                qlog_path.display()
            );

            // Accept with custom config
            conn.accept_with(Arc::new(server_config))?
        } else {
            // No qlog - use default config
            conn.accept()?
        };

        let handshake = conn
            .handshake_data()
            .await?
            .downcast::<quinn::crypto::rustls::HandshakeData>()
            .unwrap();

        let alpn = handshake.protocol.context("missing ALPN")?;
        let alpn = String::from_utf8_lossy(&alpn);
        let server_name = handshake.server_name.unwrap_or_default();

        tracing::debug!(
            "received QUIC handshake: cid={} ip={} alpn={} server={}",
            connection_id_hex,
            conn.remote_address(),
            alpn,
            server_name,
        );

        // Wait for the QUIC connection to be established.
        let conn = conn.await.context("failed to establish QUIC connection")?;

        tracing::debug!(
            "established QUIC connection: cid={} stable_id={} ip={} alpn={} server={}",
            connection_id_hex,
            conn.stable_id(),
            conn.remote_address(),
            alpn,
            server_name,
        );

        let alpn_bytes = alpn.as_bytes();
        let (session, transport) = if alpn_bytes == web_transport_quinn::ALPN.as_bytes() {
            // Wait for the WebTransport CONNECT request (includes H3 SETTINGS exchange).
            let request = web_transport_quinn::Request::accept(conn)
                .await
                .context("failed to receive WebTransport request")?;

            let moqt_protocol = std::str::from_utf8(moq_transport::setup::ALPN)
                .context("invalid MoQT ALPN")?
                .to_string();
            let response = if request.protocols.contains(&moqt_protocol) {
                web_transport_quinn::proto::ConnectResponse::OK.with_protocol(moqt_protocol)
            } else {
                web_transport_quinn::proto::ConnectResponse::OK
            };

            // Accept the CONNECT request.
            let session = request
                .respond(response)
                .await
                .context("failed to respond to WebTransport request")?;
            (session, Transport::WebTransport)
        } else if alpn_bytes == moq_transport::setup::ALPN {
            // Raw QUIC mode — create a "fake" WebTransport session with no H3 framing.
            let request = url::Url::parse("moqt://localhost").unwrap();
            let session = web_transport_quinn::Session::raw(
                conn,
                request,
                web_transport_quinn::proto::ConnectResponse::default(),
            );
            (session, Transport::RawQuic)
        } else {
            anyhow::bail!("unsupported ALPN: {}", alpn)
        };

        moq_transport::evidence::accepted(&connection_id_hex, session.remote_address());
        if let Some(tx) = telemetry {
            let mut handle = telemetry::Telemetry::new((*session).clone(),
                telemetry::AppliedTransport::capture(congestion, segmentation_offload, max_concurrent_uni_streams));
            handle.accepted_id = Some(connection_id_hex.clone());
            let _ = tx.try_send(handle);
        }
        Ok((session.into(), connection_id_hex, transport))
    }

    pub fn local_addr(&self) -> anyhow::Result<net::SocketAddr> {
        self.quic
            .local_addr()
            .context("failed to get local address")
    }

    /// Debug rendering of the exact transport config this server hands to
    /// quinn for every accepted connection without qlog (see
    /// [`Client::transport_debug`]); the source of an applied-limit record.
    pub fn transport_debug(&self) -> String {
        format!("{:?}", self.base_server_config.transport)
    }
}

/// One `name: value` field of a quinn `TransportConfig` Debug rendering.
pub fn applied_transport_field(debug: &str, key: &str) -> Option<String> {
    let needle = format!(" {key}: ");
    let at = debug.find(&needle)?;
    let rest = &debug[at + needle.len()..];
    let mut depth = 0i32;
    let end = rest.char_indices().find(|&(_, c)| {
        match c { '(' | '{' | '[' => depth += 1, ')' | '}' | ']' => depth -= 1, _ => {} }
        (c == ',' && depth == 0) || depth < 0
    }).map_or(rest.len(), |(i, _)| i);
    Some(rest[..end].trim().to_owned())
}

#[derive(Clone)]
pub struct Client {
    quic: quinn::Endpoint,
    config: rustls::ClientConfig,
    transport: Arc<quinn::TransportConfig>,
    is_dual_stack: bool,
    /// Set only by [`Config::with_client_qlog`]: per-connection client qlog.
    qlog_dir: Option<Arc<PathBuf>>,
    congestion: CongestionChoice,
    segmentation_offload: Option<bool>,
    max_concurrent_uni_streams: Option<u32>,
    max_concurrent_bidi_streams: Option<u32>,
    telemetry: Option<tokio::sync::mpsc::Sender<telemetry::Telemetry>>,
}

impl Client {
    /// Debug rendering of the exact transport config object this client hands
    /// to quinn for every connection without client qlog (all private fields
    /// except the congestion factory, see quinn-proto's `Debug` impl).
    pub fn transport_debug(&self) -> String {
        format!("{:?}", self.transport)
    }

    /// Returns the local address of the QUIC socket.
    pub fn local_addr(&self) -> anyhow::Result<net::SocketAddr> {
        self.quic
            .local_addr()
            .context("failed to get local address")
    }

    /// Returns the address family of the local QUIC socket.
    ///
    /// Uses the dual-stack state determined at bind time rather than
    /// compile-time platform assumptions.
    pub fn address_family(&self) -> anyhow::Result<AddressFamily> {
        let local_addr = self
            .quic
            .local_addr()
            .context("failed to get local socket address")?;

        if local_addr.is_ipv4() {
            Ok(AddressFamily::Ipv4)
        } else if self.is_dual_stack {
            Ok(AddressFamily::Ipv6DualStack)
        } else {
            Ok(AddressFamily::Ipv6)
        }
    }

    pub async fn connect(
        &self,
        url: &Url,
        socket_addr: Option<net::SocketAddr>,
    ) -> anyhow::Result<(web_transport::Session, String, Transport)> {
        let mut config = self.config.clone();

        // TODO support connecting to both ALPNs at the same time
        config.alpn_protocols = vec![match url.scheme() {
            "https" => web_transport_quinn::ALPN.as_bytes().to_vec(),
            "moqt" => moq_transport::setup::ALPN.to_vec(),
            _ => anyhow::bail!("url scheme must be 'https' or 'moqt'"),
        }];

        config.key_log = Arc::new(rustls::KeyLogFile::new());

        let config: quinn::crypto::rustls::QuicClientConfig = config.try_into()?;
        let mut config = quinn::ClientConfig::new(Arc::new(config));

        // Client qlog (opt-in, Config::with_client_qlog): the file is named by
        // the initial destination CID, so that CID is drawn here, before the
        // transport config is built, and handed to the provider below.
        // Without client qlog this is None and nothing below changes.
        let preset_cid = match &self.qlog_dir {
            Some(qlog_dir) => {
                let cid = random_initial_dst_cid();
                let qlog_path = qlog_dir.join(format!("{}_client.qlog", cid));
                let file = File::create(&qlog_path).context("failed to create client qlog file")?;
                let mut qlog = quinn::QlogConfig::default();
                // qlog event times are ms relative to `start`; record the
                // CLOCK_MONOTONIC µs of that instant (read back to back) so
                // they can be aligned with the skew logs' t_gen/t_recv.
                let start = time::Instant::now();
                let start_mono_us = clock_monotonic_us();
                qlog.writer(Box::new(BufWriter::new(file)))
                    .title(Some("moq-client".into()))
                    .description(Some(format!(
                        "congestion={} start_time_clock_monotonic_us={}",
                        self.congestion, start_mono_us
                    )))
                    .start_time(start);
                let mut transport = build_transport_config_limits(self.congestion, self.segmentation_offload,
                    self.max_concurrent_uni_streams, self.max_concurrent_bidi_streams);
                transport.qlog_stream(qlog.into_stream());
                config.transport_config(Arc::new(transport));
                tracing::info!(
                    "client qlog enabled: cid={} path={} congestion={} start_time_clock_monotonic_us={}",
                    cid,
                    qlog_path.display(),
                    self.congestion,
                    start_mono_us
                );
                Some(cid)
            }
            None => {
                config.transport_config(self.transport.clone());
                None
            }
        };

        // Capture the initial destination CID that will be sent to the server
        // This is the CID used for qlog/mlog correlation on the server side
        let cid_capture: Arc<Mutex<Option<quinn::ConnectionId>>> = Arc::new(Mutex::new(None));
        let cid_capture_clone = cid_capture.clone();
        config.initial_dst_cid_provider(Arc::new(move || {
            // Generate a random CID (Quinn's default behavior), unless the
            // client qlog already drew the one its file is named after.
            let cid = preset_cid.unwrap_or_else(random_initial_dst_cid);
            *cid_capture_clone.lock().unwrap() = Some(cid);
            cid
        }));

        let host = match url.host().context("missing host")? {
            url::Host::Domain(d) => d.to_string(),
            url::Host::Ipv4(ip) => ip.to_string(),
            url::Host::Ipv6(ip) => ip.to_string(), // No brackets
        };
        let port = url.port().unwrap_or(443);

        // Look up the DNS entry and filter by socket address family.
        let addr = match socket_addr {
            Some(addr) => addr,
            None => {
                // Default DNS resolution logic
                self.resolve_dns(&host, port, self.address_family()?)
                    .await?
            }
        };

        let connection = self.quic.connect_with(config, addr, &host)?.await?;

        // Extract the CID that was used
        let connection_id_hex = cid_capture
            .lock()
            .unwrap()
            .as_ref()
            .context("CID not captured")?
            .to_string();

        let (session, transport) = match url.scheme() {
            "https" => {
                let moqt_protocol = std::str::from_utf8(moq_transport::setup::ALPN)
                    .context("invalid MoQT ALPN")?
                    .to_string();
                let request = web_transport_quinn::proto::ConnectRequest::new(url.clone())
                    .with_protocol(moqt_protocol);
                (
                    web_transport_quinn::Session::connect(connection, request).await?,
                    Transport::WebTransport,
                )
            }
            "moqt" => (
                web_transport_quinn::Session::raw(
                    connection,
                    url.clone(),
                    web_transport_quinn::proto::ConnectResponse::default(),
                ),
                Transport::RawQuic,
            ),
            _ => unreachable!(),
        };

        if let Some(tx) = &self.telemetry {
            let handle = telemetry::Telemetry::new((*session).clone(),
                telemetry::AppliedTransport::capture(self.congestion, self.segmentation_offload, self.max_concurrent_uni_streams));
            let _ = tx.try_send(handle);
        }
        Ok((session.into(), connection_id_hex, transport))
    }

    /// Default DNS resolution logic that filters results by address family.
    async fn resolve_dns(
        &self,
        host: &str,
        port: u16,
        address_family: AddressFamily,
    ) -> anyhow::Result<net::SocketAddr> {
        let local_addr = self.local_addr()?;

        // Collect all DNS results
        let addrs: Vec<net::SocketAddr> = match Self::parse_socket_addr(host, port) {
            Ok(addr) => {
                vec![addr]
            }
            Err(_) => tokio::net::lookup_host((host, port))
                .await
                .context("failed DNS lookup")?
                .collect(),
        };

        if addrs.is_empty() {
            anyhow::bail!("DNS lookup for host '{}' returned no addresses", host);
        }

        // Log all DNS results for debugging
        tracing::debug!(
            "DNS lookup for {}, family {:?}: found {} results",
            host,
            address_family,
            addrs.len()
        );
        for (i, addr) in addrs.iter().enumerate() {
            tracing::debug!(
                "  DNS[{}]: {} ({})",
                i,
                addr,
                if addr.is_ipv4() { "IPv4" } else { "IPv6" }
            );
        }

        // Filter DNS results to match our local socket's address family
        let compatible_addr = match address_family {
            AddressFamily::Ipv4 => {
                // IPv4 socket: filter to IPv4 addresses
                addrs
                    .iter()
                    .find(|a| a.is_ipv4())
                    .cloned()
                    .context(format!(
                        "No IPv4 address found for host '{}' (local socket is IPv4: {})",
                        host, local_addr
                    ))?
            }
            AddressFamily::Ipv6DualStack => {
                // Dual-stack socket: any address family works, use first result
                tracing::debug!("Using first DNS result (IPv6 dual-stack): {}", addrs[0]);
                addrs[0]
            }
            AddressFamily::Ipv6 => {
                // IPv6-only socket: filter to IPv6 addresses
                addrs
                    .iter()
                    .find(|a| a.is_ipv6())
                    .cloned()
                    .context(format!(
                        "No IPv6 address found for host '{}' (local socket is IPv6: {})",
                        host, local_addr
                    ))?
            }
        };

        tracing::debug!(
            "Connecting from {} to {} (selected from {} DNS results)",
            local_addr,
            compatible_addr,
            addrs.len()
        );

        Ok(compatible_addr)
    }

    fn parse_socket_addr(host: &str, port: u16) -> Result<net::SocketAddr, net::AddrParseError> {
        let host = format!("{}:{}", host, port);
        host.parse::<net::SocketAddr>()
    }
}

/// A random 16-byte initial destination CID (Quinn's default behavior).
fn random_initial_dst_cid() -> quinn::ConnectionId {
    use rand::Rng;
    let mut rng = rand::thread_rng();
    let random_bytes: [u8; 16] = rng.gen();
    quinn::ConnectionId::new(&random_bytes)
}

#[cfg(test)]
mod pilot_tests;

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicBool, Ordering};

    /// Installing a pass-through socket wrapper must still produce a working
    /// endpoint. Exercises the `socket_wrapper` branch of `Endpoint::new`,
    /// including `wrap_udp_socket` and `new_with_abstract_socket`, and verifies
    /// the wrapper closure is actually invoked.
    #[tokio::test]
    async fn socket_wrapper_passthrough_builds_endpoint() {
        let socket = std::net::UdpSocket::bind("127.0.0.1:0").expect("bind UDP socket");

        // Client-only TLS config: no cert/key, so `tls.server` is `None` and
        // `Endpoint::new` builds a client without needing certificates.
        let tls = tls::Args {
            disable_verify: true,
            ..Default::default()
        }
        .load()
        .expect("load client TLS config");

        let called = Arc::new(AtomicBool::new(false));
        let called_in_wrapper = called.clone();
        let config = Config::with_socket(socket, None, tls).with_socket_wrapper(move |inner| {
            called_in_wrapper.store(true, Ordering::SeqCst);
            inner // pass through unchanged
        });

        let endpoint = Endpoint::new(config).expect("endpoint builds with wrapper");

        assert!(
            called.load(Ordering::SeqCst),
            "the socket wrapper closure should have been invoked"
        );
        assert!(
            endpoint.server.is_none(),
            "client-only TLS config should yield no server"
        );
    }

    fn fixture(name: &str) -> PathBuf {
        PathBuf::from(env!("CARGO_MANIFEST_DIR"))
            .join("../moq-relay-ietf/tests/fixtures")
            .join(name)
    }

    pub(super) fn test_tls(server: bool) -> tls::Config {
        let mut args = tls::Args {
            disable_verify: true,
            ..Default::default()
        };
        if server {
            args.cert = vec![fixture("localhost-test-only.crt")];
            args.key = vec![fixture("localhost-test-only.key")];
        }
        args.load().expect("test TLS config")
    }

    /// T9: the opt-in ingress limits reach the server's own transport config
    /// (uni and bidi, nothing else); without them the server's config is the
    /// historical default byte for byte.
    #[tokio::test]
    async fn ingress_stream_limits_are_opt_in_and_the_default_is_untouched() {
        // Fixed local ports of the stage-2a range (127.0.0.1 only).
        let bind: net::SocketAddr = "127.0.0.1:47260".parse().unwrap();
        let limited = Endpoint::new(Config::new(bind, None, test_tls(true)).unwrap()
            .with_max_concurrent_uni_streams(7).with_max_concurrent_bidi_streams(9)).unwrap();
        let debug = limited.server.as_ref().unwrap().transport_debug();
        assert_eq!(applied_transport_field(&debug, "max_concurrent_uni_streams").as_deref(), Some("7"));
        assert_eq!(applied_transport_field(&debug, "max_concurrent_bidi_streams").as_deref(), Some("9"));
        let expected = format!("{:?}", build_transport_config_limits(CongestionChoice::Bbr, None, Some(7), Some(9)));
        assert_eq!(debug, expected, "nothing but the two limits changes");
        let bind: net::SocketAddr = "127.0.0.1:47261".parse().unwrap();
        let default = Endpoint::new(Config::new(bind, None, test_tls(true)).unwrap()).unwrap();
        let debug = default.server.as_ref().unwrap().transport_debug();
        assert_eq!(debug, format!("{:?}", build_transport_config(CongestionChoice::Bbr, None, None)));
        assert_eq!(applied_transport_field(&debug, "max_concurrent_uni_streams").as_deref(), Some("100"));
        assert_eq!(applied_transport_field(&debug, "max_concurrent_bidi_streams").as_deref(), Some("100"));
    }

    /// The opt-in profile reaches every setter; the default builder keeps
    /// quinn's send window and uni-stream limit.
    #[test]
    fn transport_profile_sets_every_field_and_the_default_is_untouched() {
        let profile = TransportProfile {
            congestion: CongestionChoice::Cubic, send_window: 123_457,
            stream_receive_window: 65_537, receive_window: 1_048_579,
            max_concurrent_uni_streams: 333, max_concurrent_bidi_streams: 7,
            segmentation_offload: false,
        };
        let rendered = format!("{:?}", profiled_transport_config(&profile));
        for field in ["max_concurrent_bidi_streams: 7,", "max_concurrent_uni_streams: 333,",
                      "stream_receive_window: 65537,", "receive_window: 1048579,",
                      "send_window: 123457,", "enable_segmentation_offload: false"] {
            assert!(rendered.contains(field), "{field} missing in {rendered}");
        }
        let default = format!("{:?}", build_transport_config(CongestionChoice::Bbr, None, None));
        assert!(default.contains("send_window: 10000000,") && default.contains("max_concurrent_uni_streams: 100,"));
    }

    /// Without the new builders a `Config` keeps today's behaviour: BBR and
    /// no client qlog. The builders set exactly their own field.
    #[test]
    fn congestion_defaults_to_bbr_and_client_qlog_is_opt_in() {
        assert_eq!(CongestionChoice::default(), CongestionChoice::Bbr);
        assert_eq!(CongestionChoice::Bbr.as_str(), "bbr");
        assert_eq!(CongestionChoice::Cubic.to_string(), "cubic");

        let config = Config::new("127.0.0.1:0".parse().unwrap(), None, test_tls(false)).unwrap();
        assert_eq!(config.congestion, CongestionChoice::Bbr);
        assert!(!config.client_qlog);
        let socket = std::net::UdpSocket::bind("127.0.0.1:0").unwrap();
        let config = Config::with_socket(socket, None, test_tls(false));
        assert_eq!(config.congestion, CongestionChoice::Bbr);
        assert!(!config.client_qlog);

        let config = config
            .with_congestion(CongestionChoice::Cubic)
            .with_client_qlog(true);
        assert_eq!(config.congestion, CongestionChoice::Cubic);
        assert!(config.client_qlog);
    }

    /// First `congestion_window` value recorded in a qlog file, once the
    /// buffered writer has flushed it (the stream is flushed when the
    /// connection state is dropped, so poll).
    async fn first_cwnd(path: &std::path::Path) -> (u64, String) {
        let deadline = time::Instant::now() + time::Duration::from_secs(10);
        loop {
            let text = std::fs::read_to_string(path).unwrap_or_default();
            if let Some(at) = text.find("\"congestion_window\":") {
                let digits: String = text[at + "\"congestion_window\":".len()..]
                    .chars()
                    .take_while(|c| c.is_ascii_digit())
                    .collect();
                return (digits.parse().expect("cwnd value"), text);
            }
            assert!(
                time::Instant::now() < deadline,
                "no congestion_window in {}",
                path.display()
            );
            tokio::time::sleep(time::Duration::from_millis(50)).await;
        }
    }

    /// Loopback (127.0.0.1, raw QUIC): the selected controller reaches both
    /// per-connection qlog transport configs, visible as the initial window in
    /// the first metrics_updated (quinn 0.11.13: BBR 200 x 1200 = 240000 B,
    /// CUBIC 14720 clamped to 10 x 1200 = 12000 B). The client qlog exists only
    /// with `with_client_qlog(true)`, is named by the CID `connect` returns
    /// (the server names its file by the same CID), and records the
    /// CLOCK_MONOTONIC anchor of its relative times.
    async fn loopback_qlog(congestion: CongestionChoice, client_qlog: bool) {
        let dir = std::env::temp_dir().join(format!(
            "moq-native-qlog-{}-{}-{}",
            congestion,
            client_qlog,
            std::process::id()
        ));
        std::fs::create_dir(&dir).expect("fresh qlog dir");

        let socket = std::net::UdpSocket::bind("127.0.0.1:0").unwrap();
        let addr = socket.local_addr().unwrap();
        let mut server_endpoint = Endpoint::new(
            Config::with_socket(socket, Some(dir.clone()), test_tls(true))
                .with_congestion(congestion),
        )
        .unwrap();
        let mut server = server_endpoint.server.take().expect("server");
        let accept = tokio::spawn(async move { server.accept().await.expect("inbound session") });

        let mut client_config =
            Config::new("127.0.0.1:0".parse().unwrap(), Some(dir.clone()), test_tls(false))
                .unwrap()
                .with_congestion(congestion);
        if client_qlog {
            client_config = client_config.with_client_qlog(true);
        }
        let client_endpoint = Endpoint::new(client_config).unwrap();
        let url = Url::parse(&format!("moqt://{addr}")).unwrap();
        let (client_session, client_cid, _) = client_endpoint
            .client
            .connect(&url, None)
            .await
            .expect("connect");
        let (server_session, server_cid, _) =
            tokio::time::timeout(time::Duration::from_secs(10), accept)
                .await
                .expect("accept in time")
                .unwrap();
        assert_eq!(client_cid, server_cid, "both ends name the connection by one CID");
        drop((client_session, server_session, client_endpoint, server_endpoint));

        let expected = match congestion {
            CongestionChoice::Bbr => 240_000,
            CongestionChoice::Cubic => 12_000,
        };
        let (server_cwnd, _) = first_cwnd(&dir.join(format!("{server_cid}_server.qlog"))).await;
        assert_eq!(server_cwnd, expected, "server qlog controller ({congestion})");

        let client_path = dir.join(format!("{client_cid}_client.qlog"));
        if client_qlog {
            let (client_cwnd, text) = first_cwnd(&client_path).await;
            assert_eq!(client_cwnd, expected, "client qlog controller ({congestion})");
            assert!(text.contains("\"title\":\"moq-client\""));
            assert!(
                text.contains(&format!("congestion={congestion} start_time_clock_monotonic_us=")),
                "anchor in the client qlog description"
            );
        } else {
            assert!(
                std::fs::symlink_metadata(&client_path).is_err(),
                "no client qlog without with_client_qlog"
            );
            let names: Vec<_> = std::fs::read_dir(&dir).unwrap().map(|e| e.unwrap().file_name()).collect();
            assert_eq!(names.len(), 1, "only the server qlog: {names:?}");
        }
        std::fs::remove_dir_all(&dir).unwrap();
    }

    #[tokio::test]
    async fn loopback_qlog_bbr_default_server_only() {
        loopback_qlog(CongestionChoice::Bbr, false).await;
    }

    #[tokio::test]
    async fn loopback_qlog_bbr_with_client_qlog() {
        loopback_qlog(CongestionChoice::Bbr, true).await;
    }

    #[tokio::test]
    async fn loopback_qlog_cubic_with_client_qlog() {
        loopback_qlog(CongestionChoice::Cubic, true).await;
    }
}
