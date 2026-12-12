//! Opt-in native handle. Dropping it releases its connection clone; callers
//! stop and join their sampler before releasing the handle.
use super::{clock_monotonic_us, CongestionChoice};

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AppliedTransport {
    pub max_concurrent_uni_streams: u32,
    pub max_concurrent_bidi_streams: u32,
    pub stream_receive_window: u64,
    pub receive_window: u64,
    pub send_window: u64,
    pub max_idle_timeout_ms: u64,
    pub keep_alive_interval_ms: u64,
    pub mtu_discovery: bool,
    pub congestion: &'static str,
    pub segmentation_offload: bool,
}
impl AppliedTransport {
    pub(super) fn capture(congestion: CongestionChoice, offload: Option<bool>, uni: Option<u32>) -> Self {
        // Quinn 0.11.9 / quinn-proto 0.11.13 defaults; overrides are applied
        // by the same builder. A regression checks the actual config Debug.
        Self { max_concurrent_uni_streams: uni.unwrap_or(100), max_concurrent_bidi_streams: 100,
            stream_receive_window: 1_250_000, receive_window: quinn::VarInt::MAX.into_inner(),
            send_window: 10_000_000, max_idle_timeout_ms: 10_000, keep_alive_interval_ms: 4_000,
            mtu_discovery: false, congestion: congestion.as_str(), segmentation_offload: offload.unwrap_or(true) }
    }
}

pub struct Telemetry {
    connection: quinn::Connection,
    pub applied: AppliedTransport,
    pub established_us: u64,
    /// Server-side join to accept_session's return value. Never exported.
    pub accepted_id: Option<String>,
}
impl Telemetry {
    pub(super) fn new(connection: quinn::Connection, applied: AppliedTransport) -> Self {
        Self { connection, applied, established_us: clock_monotonic_us(), accepted_id: None }
    }
    /// Exactly one native stats call (one connection lock, fixed-size copy).
    pub fn stats(&self) -> quinn::ConnectionStats { self.connection.stats() }
    /// Test harness access for raw-credit and cancellable-header fixtures.
    /// Pilot binaries never use this path or mutate a connection at runtime.
    #[doc(hidden)]
    pub fn fixture_connection(&self) -> &quinn::Connection { &self.connection }
    /// Type of the congestion controller actually running on this
    /// connection, read from a clone of its live state (not from inputs).
    pub fn controller(&self) -> &'static str {
        let state = self.connection.congestion_state().into_any();
        if state.is::<quinn::congestion::Bbr>() { "bbr" }
        else if state.is::<quinn::congestion::Cubic>() { "cubic" }
        else if state.is::<quinn::congestion::NewReno>() { "newreno" }
        else { "unknown" }
    }
    pub fn close_observation(&self) -> &'static str {
        match self.connection.close_reason() {
            Some(quinn::ConnectionError::LocallyClosed)=>"observed_local",
            Some(quinn::ConnectionError::ApplicationClosed(_)|quinn::ConnectionError::ConnectionClosed(_))=>"observed_peer",
            _=>"not_observed",
        }
    }
}
