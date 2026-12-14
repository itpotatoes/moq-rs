// SPDX-FileCopyrightText: 2024-2026 Cloudflare Inc., Luke Curley, Mike English and contributors
// SPDX-License-Identifier: MIT OR Apache-2.0

pub mod quic;
pub mod tls;

#[cfg(feature = "i1")]
#[cfg(target_os = "linux")]
pub mod i1_socket;

#[cfg(feature = "i1")]
pub struct I1Hash(ring::digest::Context);
#[cfg(feature = "i1")]
impl Default for I1Hash {
    fn default() -> Self { Self(ring::digest::Context::new(&ring::digest::SHA256)) }
}
#[cfg(feature = "i1")]
impl moq_transport::i1::record::Hash for I1Hash {
    fn update(&mut self, bytes: &[u8]) { self.0.update(bytes); }
    fn finish(self) -> String { hex::encode(self.0.finish()) }
}

/// Native SHA-256 journal, including for transport integration tests.
#[cfg(feature = "i1")]
pub type I2Recorder = moq_transport::i1::record::I2Journal<I1Hash>;
#[cfg(feature = "i1")]
pub use moq_transport::i1::record::Hash as JournalHash;
