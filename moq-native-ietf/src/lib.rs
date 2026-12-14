// SPDX-FileCopyrightText: 2024-2026 Cloudflare Inc., Luke Curley, Mike English and contributors
// SPDX-License-Identifier: MIT OR Apache-2.0

pub mod quic;
pub mod tls;

#[cfg(target_os = "linux")]
pub mod i1_socket;

pub struct I1Hash(ring::digest::Context);
impl Default for I1Hash {
    fn default() -> Self { Self(ring::digest::Context::new(&ring::digest::SHA256)) }
}
impl moq_transport::i1::record::Hash for I1Hash {
    fn update(&mut self, bytes: &[u8]) { self.0.update(bytes); }
    fn finish(self) -> String { hex::encode(self.0.finish()) }
}
