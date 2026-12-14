// SPDX-FileCopyrightText: 2024-2026 Cloudflare Inc., Luke Curley, Mike English and contributors
// SPDX-FileCopyrightText: 2023-2024 Luke Curley and contributors
// SPDX-License-Identifier: MIT OR Apache-2.0

//! An implementation of the MoQ Transport protocol.
//!
//! MoQ Transport is a pub/sub protocol over QUIC.
//! While originally designed for live media, MoQ Transport is generic and can be used for other live applications.
//! The specification is a work in progress and will change.
//! See the [specification](https://datatracker.ietf.org/doc/draft-ietf-moq-transport/) and [github](https://github.com/moq-wg/moq-transport) for any updates.
pub mod accept_trace;
pub mod handoff_trace;
#[cfg(feature = "i1")]
pub mod i1;
pub mod coding;
pub mod data;
pub mod error;
pub mod message;
pub mod mlog;
pub mod object_trace;
pub mod serve;
pub mod session;
pub mod setup;
pub mod watch;

#[cfg(not(feature="i1"))]
#[test]
fn observer_size(){
    use web_transport::quinn::quinn::ConnectionStats as Stats;
    let dbg=format!("{:?}",Stats::default());
    println!("N17 feature_off ConnectionStats size={} Debug includes i1={} includes i1_at={}",
        std::mem::size_of::<Stats>(),dbg.contains("i1:"),dbg.contains("i1_at:"));
    assert_eq!(std::mem::size_of::<Stats>(),568);
    assert!(!dbg.contains("i1:") && !dbg.contains("i1_at:"));
}
