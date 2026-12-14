// SPDX-FileCopyrightText: 2024-2026 Cloudflare Inc., Luke Curley, Mike English and contributors
// SPDX-FileCopyrightText: 2023-2024 Luke Curley and contributors
// SPDX-License-Identifier: MIT OR Apache-2.0

use std::io;

use crate::coding::{Encode, EncodeError};

use super::SessionError;
use bytes::Buf;

pub struct Writer {
    stream: web_transport::SendStream,
    buffer: bytes::BytesMut,
    #[cfg(feature = "i1")]
    control: Option<std::sync::Arc<super::wiring::Link>>,
    #[cfg(feature = "i1")]
    cursor: usize,
}

impl Writer {
    pub fn new(stream: web_transport::SendStream) -> Self {
        Self {
            stream,
            buffer: Default::default(),
            #[cfg(feature = "i1")]
            control: super::wiring::SETUP.try_with(std::sync::Arc::clone).ok(),
            #[cfg(feature = "i1")]
            cursor: 0,
        }
    }

    pub async fn encode<T: Encode>(&mut self, msg: &T) -> Result<(), SessionError> {
        self.buffer.clear();
        tracing::trace!(
            "[WRITER] encode: encoding {} to buffer",
            std::any::type_name::<T>()
        );

        msg.encode(&mut self.buffer)?;
        let encoded_len = self.buffer.len();
        tracing::trace!(
            "[WRITER] encode: encoded {} ({} bytes), sending to stream",
            std::any::type_name::<T>(),
            encoded_len
        );

        #[cfg(feature = "i1")]
        if let Some(link)=&self.control{
            link.event(serde_json::json!({"kind":"control_offer","cursor":self.cursor,"length":encoded_len,
                "wire":self.buffer.iter().map(|b|format!("{b:02x}")).collect::<String>()}));
        }
        let mut total_written = 0;
        while !self.buffer.is_empty() {
            #[cfg(feature = "i1")]
            let offered=self.buffer.len();
            let written = self.stream.write_buf(&mut self.buffer).await?;
            #[cfg(feature = "i1")]
            if let Some(link)=&self.control{
                link.event(serde_json::json!({"kind":"control_progress","cursor":self.cursor,
                    "offered":offered,"accepted":written}));
                self.cursor+=written;
            }
            #[cfg(feature = "i1")]
            if written==0 && self.control.is_some(){return Err(SessionError::WrongSize);}
            total_written += written;
            tracing::trace!(
                "[WRITER] encode: wrote {} bytes to stream (total={}/{}, remaining={})",
                written,
                total_written,
                encoded_len,
                self.buffer.len()
            );
        }

        tracing::trace!(
            "[WRITER] encode: finished sending {} ({} bytes total)",
            std::any::type_name::<T>(),
            total_written
        );

        Ok(())
    }

    pub async fn write(&mut self, buf: &[u8]) -> Result<(), SessionError> {
        tracing::trace!("[WRITER] write: writing {} bytes to stream", buf.len());

        let mut cursor = io::Cursor::new(buf);
        let total_len = buf.len();
        let mut total_written = 0;

        while cursor.has_remaining() {
            let size = self.stream.write_buf(&mut cursor).await?;
            if size == 0 {
                tracing::error!(
                    "[WRITER] write: ERROR - wrote 0 bytes with {} bytes remaining",
                    cursor.remaining()
                );
                return Err(EncodeError::More(cursor.remaining()).into());
            }
            total_written += size;
            tracing::trace!(
                "[WRITER] write: wrote {} bytes (total={}/{}, remaining={})",
                size,
                total_written,
                total_len,
                cursor.remaining()
            );
        }

        tracing::trace!("[WRITER] write: finished writing {} bytes", total_written);

        Ok(())
    }

    pub(super) async fn finish_closed(&mut self) -> &'static str {
        if self.stream.finish().is_err() { return "error"; }
        match self.stream.closed().await {
            Ok(None) => "acked",
            Ok(Some(_)) => "stopped",
            Err(_) => "error",
        }
    }

    /// Abruptly reset the underlying WebTransport/QUIC stream.
    pub fn reset(&mut self, code: u32) {
        self.stream.reset(code);
    }
}
