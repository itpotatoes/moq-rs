// SPDX-FileCopyrightText: 2024-2026 Cloudflare Inc., Luke Curley, Mike English and contributors
// SPDX-FileCopyrightText: 2023-2024 Luke Curley and contributors
// SPDX-License-Identifier: MIT OR Apache-2.0

use std::{cmp, io};

use bytes::{Buf, Bytes, BytesMut};

use crate::coding::{Decode, DecodeError};

use super::SessionError;
use crate::serve::ServeError;

fn raw_error(e:web_transport::quinn::quinn::ReadError)->SessionError{
    SessionError::Serve(ServeError::internal_ctx(format!("raw receive {e:?}")))
}
enum Input {
    Raw(web_transport::quinn::quinn::RecvStream),
    #[cfg(test)] Fixture,
    #[cfg(test)] Script(u64,tokio::sync::mpsc::Receiver<Bytes>),
    Generic(web_transport::RecvStream),
    Native(web_transport::quinn::RecvStream),
}

pub struct Reader {
    stream: Input,
    buffer: BytesMut,
    trace: Option<std::sync::Arc<super::wiring::Link>>,
    cursor: usize,
}

impl Reader {
    pub(super) fn raw(s:web_transport::quinn::quinn::RecvStream)->Self{
        Self{stream:Input::Raw(s),buffer:Default::default(),trace:None,cursor:0}
    }
    #[cfg(test)]
    pub(super) fn script(raw:u64)->(tokio::sync::mpsc::Sender<Bytes>,Self){
        let (tx,rx)=tokio::sync::mpsc::channel(8);
        (tx,Self{stream:Input::Script(raw,rx),buffer:Default::default(),trace:None,cursor:0})
    }
    #[cfg(test)]
    pub(super) fn fixture(buffer:BytesMut)->Self{Self{stream:Input::Fixture,buffer,trace:None,cursor:0}}
    pub fn new(stream: web_transport::RecvStream) -> Self {
        Self {
            stream: Input::Generic(stream),
            trace: super::wiring::SETUP.try_with(std::sync::Arc::clone).ok(), cursor:0,
            buffer: Default::default(),
        }
    }

    pub(super) fn native(stream: web_transport::quinn::RecvStream) -> Self {
        Self { stream: Input::Native(stream), buffer: Default::default(),trace:None,cursor:0 }
    }

    pub(super) fn stream_id(&self) -> Option<u64> {
        match &self.stream {
            Input::Native(s) => Some(s.quic_id().into()),
            Input::Raw(s)=>Some(s.id().into()),
            #[cfg(test)] Input::Script(id,_)=>Some(*id),
            #[cfg(test)] Input::Fixture=>Some(6),
            Input::Generic(_) => None,
        }
    }

    pub(super) fn observe(&mut self,link:std::sync::Arc<super::wiring::Link>){self.trace=Some(link);}
    async fn fill(&mut self) -> Result<Option<usize>, SessionError> {
        let result=self.fill_inner().await;
        if let Some(link)=&self.trace{
            let n=result.as_ref().ok().copied().flatten();
            link.event(serde_json::json!({"kind":"input_span","stream":self.stream_id(),
                "cursor":self.cursor,"read":n,"error":result.is_err()}));
            self.cursor+=n.unwrap_or(0);
        }
        result
    }
    async fn fill_inner(&mut self) -> Result<Option<usize>, SessionError> {
        match &mut self.stream {
            Input::Generic(s) => Ok(s.read_buf(&mut self.buffer).await?),
            #[cfg(test)] Input::Script(_,rx)=>Ok(rx.recv().await.map(|b|{self.buffer.extend_from_slice(&b);b.len()})),
            #[cfg(test)] Input::Fixture=>Ok(None),
            Input::Raw(s)=>{
                let Some(chunk)=s.read_chunk(8192,true).await.map_err(raw_error)? else{return Ok(None)};
                self.buffer.extend_from_slice(&chunk.bytes);Ok(Some(chunk.bytes.len()))
            }
            Input::Native(s) => {
                let Some(chunk) = s.read_chunk(8192, true).await.map_err(web_transport::Error::from)? else { return Ok(None) };
                self.buffer.extend_from_slice(&chunk.bytes);
                Ok(Some(chunk.bytes.len()))
            }
        }
    }

    pub async fn decode<T: Decode>(&mut self) -> Result<T, SessionError> {
        tracing::trace!(
            "[READER] decode: attempting to decode {} (buffer_len={})",
            std::any::type_name::<T>(),
            self.buffer.len()
        );

        loop {
            let mut cursor = io::Cursor::new(&self.buffer);

            // Try to decode with the current buffer.
            let required = match T::decode(&mut cursor) {
                Ok(msg) => {
                    let consumed = cursor.position() as usize;
                    self.buffer.advance(consumed);
                    tracing::trace!(
                        "[READER] decode: successfully decoded {} (consumed={} bytes, buffer_remaining={})",
                        std::any::type_name::<T>(),
                        consumed,
                        self.buffer.len()
                    );
                    return Ok(msg);
                }
                Err(DecodeError::More(required)) => {
                    let total_needed = self.buffer.len() + required;
                    tracing::trace!(
                        "[READER] decode: need more data for {} (current={} bytes, need={} more, total_required={})",
                        std::any::type_name::<T>(),
                        self.buffer.len(),
                        required,
                        total_needed
                    );
                    total_needed
                }
                Err(err) => {
                    tracing::error!(
                        "[READER] decode: ERROR decoding {} - {:?} (buffer_len={})",
                        std::any::type_name::<T>(),
                        err,
                        self.buffer.len()
                    );
                    return Err(err.into());
                }
            };

            // Read in more data until we reach the requested amount.
            // We always read at least once to avoid an infinite loop if some dingus puts remain=0
            loop {
                let before_read = self.buffer.len();
                if self.fill().await?.is_none() {
                    tracing::warn!(
                        "[READER] decode: stream ended while waiting for data (have={} bytes, need={})",
                        self.buffer.len(),
                        required
                    );
                    return Err(DecodeError::More(required - self.buffer.len()).into());
                };

                let read_amount = self.buffer.len() - before_read;
                tracing::trace!(
                    "[READER] decode: read {} bytes from stream (buffer_len={})",
                    read_amount,
                    self.buffer.len()
                );

                if self.buffer.len() >= required {
                    tracing::trace!(
                        "[READER] decode: have enough data now (buffer_len={}), retrying decode",
                        self.buffer.len()
                    );
                    break;
                }
            }
        }
    }

    pub async fn read_chunk(&mut self, max: usize) -> Result<Option<Bytes>, SessionError> {
        tracing::trace!(
            "[READER] read_chunk: requested max={} bytes (buffer_len={})",
            max,
            self.buffer.len()
        );

        if !self.buffer.is_empty() {
            let size = cmp::min(max, self.buffer.len());
            let data = self.buffer.split_to(size).freeze();
            tracing::trace!(
                "[READER] read_chunk: returned {} bytes from buffer (buffer_remaining={})",
                data.len(),
                self.buffer.len()
            );
            return Ok(Some(data));
        }

        let chunk = match &mut self.stream {
            Input::Generic(s) => s.read(max).await?,
            Input::Raw(s)=>s.read_chunk(max,true).await.map_err(raw_error)?.map(|c|c.bytes),
            #[cfg(test)] Input::Script(_,rx)=>rx.recv().await,
            #[cfg(test)] Input::Fixture=>None,
            Input::Native(s) => s.read_chunk(max, true).await.map_err(web_transport::Error::from)?
                .map(|c| c.bytes),
        };
        if let Some(ref data) = chunk {
            tracing::trace!("[READER] read_chunk: read {} bytes from stream", data.len());
        } else {
            tracing::trace!("[READER] read_chunk: stream returned None");
        }
        Ok(chunk)
    }

    pub async fn done(&mut self) -> Result<bool, SessionError> {
        if !self.buffer.is_empty() {
            return Ok(false);
        }

        Ok(self.fill().await?.is_none())
    }
}
