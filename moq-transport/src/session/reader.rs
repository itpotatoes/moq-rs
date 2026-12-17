// SPDX-FileCopyrightText: 2024-2026 Cloudflare Inc., Luke Curley, Mike English and contributors
// SPDX-FileCopyrightText: 2023-2024 Luke Curley and contributors
// SPDX-License-Identifier: MIT OR Apache-2.0

use std::{cmp, io};

use bytes::{Buf, Bytes, BytesMut};

use crate::coding::{Decode, DecodeError};

use super::SessionError;
#[cfg(feature = "i1")]
use crate::serve::ServeError;

#[cfg(feature = "i1")]
fn raw_error(e:web_transport::quinn::quinn::ReadError)->SessionError{
    if matches!(e,web_transport::quinn::quinn::ReadError::Reset(code) if code.into_inner()==super::wiring::DRAIN_RESET as u64){
        return SessionError::DrainReset;
    }
    SessionError::Serve(ServeError::internal_ctx(format!("raw receive {e:?}")))
}
enum Input {
    #[cfg(feature = "i1")]
    Raw(web_transport::quinn::quinn::RecvStream),
    #[cfg(feature = "i1")]
    #[cfg(test)] Fixture,
    #[cfg(all(feature="i1",test))] Reset,
    #[cfg(feature = "i1")]
    #[cfg(test)] Script(u64,tokio::sync::mpsc::Receiver<Bytes>),
    Generic(web_transport::RecvStream),
    Native(web_transport::quinn::RecvStream),
}

pub struct Reader {
    stream: Input,
    buffer: BytesMut,
    #[cfg(feature = "i1")]
    trace: Option<std::sync::Arc<super::wiring::Link>>,
    #[cfg(feature = "i1")]
    cursor: usize,
}

impl Reader {
    #[cfg(feature = "i1")]
    pub(super) fn raw(s:web_transport::quinn::quinn::RecvStream)->Self{
        Self{stream:Input::Raw(s),buffer:Default::default(),trace:None,cursor:0}
    }
    #[cfg(feature = "i1")]
    #[cfg(test)]
    pub(super) fn script(raw:u64)->(tokio::sync::mpsc::Sender<Bytes>,Self){
        let (tx,rx)=tokio::sync::mpsc::channel(8);
        (tx,Self{stream:Input::Script(raw,rx),buffer:Default::default(),trace:None,cursor:0})
    }
    #[cfg(feature = "i1")]
    #[cfg(test)]
    pub(super) fn fixture(buffer:BytesMut)->Self{Self{stream:Input::Fixture,buffer,trace:None,cursor:0}}
    #[cfg(all(feature="i1",test))]
    pub(super) fn reset_fixture()->Self{Self{stream:Input::Reset,..Self::fixture(BytesMut::new())}}
    pub fn new(stream: web_transport::RecvStream) -> Self {
        Self {
            stream: Input::Generic(stream),
            #[cfg(feature = "i1")]
            trace: super::wiring::SETUP.try_with(std::sync::Arc::clone).ok(),
            #[cfg(feature = "i1")]
            cursor:0,
            buffer: Default::default(),
        }
    }

    pub(super) fn native(stream: web_transport::quinn::RecvStream) -> Self {
        Self { stream: Input::Native(stream), buffer: Default::default(),#[cfg(feature = "i1")] trace:None,#[cfg(feature = "i1")] cursor:0 }
    }

    pub(super) fn stream_id(&self) -> Option<u64> {
        match &self.stream {
            Input::Native(s) => Some(s.quic_id().into()),
            #[cfg(feature = "i1")]
            Input::Raw(s)=>Some(s.id().into()),
            #[cfg(feature = "i1")]
            #[cfg(test)] Input::Script(id,_)=>Some(*id),
            #[cfg(feature = "i1")]
            #[cfg(test)] Input::Fixture|Input::Reset=>Some(6),
            Input::Generic(_) => None,
        }
    }

    #[cfg(feature = "i1")]
    pub(super) fn observe(&mut self,link:std::sync::Arc<super::wiring::Link>){self.trace=Some(link);}
    #[cfg(not(feature = "i1"))]
    async fn fill(&mut self) -> Result<Option<usize>, web_transport::Error> {
        match &mut self.stream {
            Input::Generic(s) => s.read_buf(&mut self.buffer).await,
            Input::Native(s) => {
                let Some(chunk) = s.read_chunk(8192, true).await? else { return Ok(None) };
                self.buffer.extend_from_slice(&chunk.bytes);
                Ok(Some(chunk.bytes.len()))
            }
        }
    }
    #[cfg(feature = "i1")]
    async fn fill(&mut self) -> Result<Option<usize>, SessionError> {
        self.acquire(None).await.0
    }
    #[cfg(feature = "i1")]
    async fn acquire(&mut self,control:Option<&super::wiring::Link>)
        -> (Result<Option<usize>,SessionError>,u64) {
        let result=self.fill_inner().await;
        let link=control.or(self.trace.as_deref());
        #[cfg(all(debug_assertions,feature="i2-offline"))]
        if let Some(l)=control {
            super::wiring::offline::ready(l).await;
        }
        let read_at=link.map_or(0,|l|l.now());
        if let Some(link)=link {
            if let Some(id)=self.stream_id().filter(|_|control.is_none()) {
                let (action,n,reason)=match &result {
                    Ok(Some(n))=>("read",*n,"ok"),
                    Ok(None)=>("eof",0,"fin"),
                    Err(SessionError::DrainReset)=>("reset",0,"drain"),
                    Err(_)=>("abort",0,"read_error"),
                };
                if let Err(e)=link.i2_raw(id,action,read_at,self.cursor,n,reason){
                    return (Err(e),read_at);
                }
            }
            if matches!(result,Err(SessionError::DrainReset)){
                if read_at<=link.drain{return (Err(SessionError::RoleViolation),read_at);}
                link.mark_drain(self.stream_id().unwrap());
            }
            let n=result.as_ref().ok().copied().flatten();
            link.event(serde_json::json!({"kind":"input_span","stream":self.stream_id(),
                "cursor":self.cursor,"read_at":read_at,"buffered":self.buffer.len(),
                "read":n,"error":result.is_err()}));
            self.cursor+=n.unwrap_or(0);
            if let Some(id)=self.stream_id(){link.raw_progress(id,self.cursor);}
        }
        (result,read_at)
    }
    #[cfg(feature = "i1")]
    async fn fill_inner(&mut self) -> Result<Option<usize>, SessionError> {
        match &mut self.stream {
            Input::Generic(s) => Ok(s.read_buf(&mut self.buffer).await?),
            #[cfg(test)] Input::Script(_,rx)=>Ok(rx.recv().await.map(|b|{self.buffer.extend_from_slice(&b);b.len()})),
            #[cfg(test)] Input::Reset=>Err(SessionError::Serve(ServeError::Cancel)),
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

    // Each endpoint cancels its control writer independently after D. Only a
    // clean FIN *between* messages after D may end the I1 reader successfully.
    #[cfg(feature = "i1")]
    pub(super) async fn control_i1(&mut self, link:&super::wiring::Link)
        -> Result<Option<crate::message::Message>,SessionError> {
        if self.buffer.is_empty() {
            let (result,read_at)=self.acquire(Some(link)).await;
            if result?.is_none() {
                if read_at <= link.drain {return Err(DecodeError::More(1).into());}
                link.event(serde_json::json!({"kind":"control_eof","cursor":self.cursor,
                    "read_at":read_at,"buffered":self.buffer.len()}));
                return Ok(None);
            }
        }
        #[cfg(all(debug_assertions,feature="i2-offline"))]
        super::wiring::offline::ready(link).await;
        link.control_read.store(true,std::sync::atomic::Ordering::Release);
        let decoded=self.decode().await;
        if decoded.is_ok(){link.control_read.store(!self.buffer.is_empty(),std::sync::atomic::Ordering::Release);}
        if decoded.is_err() && link.request_limit()==8192{
            // Decode leaves an incomplete message untouched. Only the
            // bounded control prefix is evidence, never a media body.
            link.event(serde_json::json!({"kind":"control_terminal",
                "prefix":self.buffer.iter().map(|b|format!("{b:02x}")).collect::<String>(),
                "incomplete":matches!(decoded,Err(SessionError::Decode(DecodeError::More(_))))}));
        }
        decoded.map(Some)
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

        // Raw WT prefix and direct payload reads use the same acquisition boundary as headers.
        #[cfg(feature = "i1")]
        if self.trace.is_some() && self.buffer.is_empty() && self.fill().await?.is_none() {
            return Ok(None);
        }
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
            #[cfg(feature = "i1")]
            Input::Raw(s)=>s.read_chunk(max,true).await.map_err(raw_error)?.map(|c|c.bytes),
            #[cfg(feature = "i1")]
            #[cfg(test)] Input::Script(_,rx)=>rx.recv().await,
            #[cfg(feature = "i1")]
            #[cfg(test)] Input::Reset=>return Err(SessionError::Serve(ServeError::Cancel)),
            #[cfg(all(feature="i1",test))] Input::Fixture=>None,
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

#[cfg(all(test,feature="i1"))]
#[tokio::test]
async fn w4_read_return() {
    use super::wiring::Observer;
    use std::sync::{Arc,Mutex};
    let events=Arc::new(Mutex::new(Vec::new()));
    let log=events.clone();
    let link=Observer::new(1,||91,Arc::new(move|r|log.lock().unwrap().push(r)))
        .link(false,Some(0),"127.0.0.1:47801".parse().unwrap(),90).unwrap();
    link.enable_i2_meter().unwrap();
    link.i2_raw(3,"accept",91,0,0,"ok").unwrap();
    let (tx,mut r)=Reader::script(3);
    r.observe(link.clone());
    tx.send(Bytes::from_static(b"abc")).await.unwrap();
    drop(tx);
    assert_eq!(r.read_chunk(1).await.unwrap().unwrap().len(),1);
    assert_eq!(r.read_chunk(2).await.unwrap().unwrap().len(),2);
    assert!(r.done().await.unwrap());
    link.i2_accept_stop(91,"drain").unwrap();
    link.i2_ingress_end().unwrap();
    let e=events.lock().unwrap();
    let raw:Vec<_>=e.iter().filter(|v|v["kind"]=="i2_raw").collect();
    assert_eq!(raw.len(),3);
    assert_eq!(raw[1]["length"],3);
    assert_eq!(raw[2]["action"],"eof");
    assert!(e.iter().any(|row|row["kind"]=="i2_accept_stop" && row["actual"]==91 && row["cause"]=="drain"));
}
