//! Preserve native reset codes and the read-return clock before the legacy
//! reader maps errors to an opaque ServeError. Same parser for all I2 media.
use super::*;
use bytes::{Buf,Bytes,BytesMut};
use crate::coding::{Decode,DecodeError};

pub(in crate::session) enum MediaReader {
    Legacy(Reader),
    Native {
        stream:raw::RecvStream,
        link:Arc<Link>,
        buffer:BytesMut,
        cursor:usize,
        last:u64,
    },
}
impl From<Reader> for MediaReader {
    fn from(r:Reader)->Self {Self::Legacy(r)}
}
impl MediaReader {
    pub(in crate::session) fn new(link:Arc<Link>,stream:raw::RecvStream)->Self{
        if link.i2.get().is_none(){return Self::Legacy(Reader::raw(stream));}
        Self::Native{link,stream,buffer:Default::default(),cursor:0,last:0}
    }
    pub(in crate::session) fn observe(&mut self,l:Arc<Link>){
        if let Self::Legacy(r)=self {r.observe(l);}
    }
    pub(in crate::session) fn stream_id(&self)->Option<u64>{
        match self{Self::Legacy(r)=>r.stream_id(),Self::Native{stream,..}=>Some(stream.id().into())}
    }
    pub(in crate::session) fn consumed(&self)->Option<usize>{
        match self{Self::Legacy(_)=>None,Self::Native{cursor,buffer,..}=>Some(cursor-buffer.len())}
    }
    pub(in crate::session) fn read_return(&self,l:&Link)->u64{
        match self{Self::Legacy(_)=>l.now(),Self::Native{last,..}=>*last}
    }
    async fn fill(&mut self)->Result<bool>{
        let Self::Native{stream,link,buffer,cursor,last}=self else{return Err(SessionError::Internal);};
        #[cfg(all(debug_assertions,feature="i2-offline"))]
        let result=super::super::offline::read(link,stream.id().into(),stream.read_chunk(8192,true)).await;
        #[cfg(not(all(debug_assertions,feature="i2-offline")))]
        let result=stream.read_chunk(8192,true).await;
        *last=link.now();
        let id=u64::from(stream.id());
        let n=result.as_ref().ok().and_then(|r|r.as_ref()).map(|c|c.bytes.len());
        let code=match &result{Err(raw::ReadError::Reset(c))=>Some(c.into_inner()),_=>None};
        let (action,reason)=match (&result,code) {
            (Ok(Some(_)),_)=>("read","ok"),
            (Ok(None),_)=>("eof","fin"),
            (_,Some(c)) if c==DRAIN_RESET as u64 && *last>link.drain=>("reset","drain"),
            (_,Some(c)) if c==SUB_RESET as u64 && link.dynamic().is_some() && !link.relay=>("reset","withdrawal"),
            _=>("abort","read_error"),
        };
        link.i2_raw(id,action,*last,*cursor,n.unwrap_or(0),reason)?;
        link.event(json!({"kind":"input_span","stream":id,"cursor":*cursor,"read_at":*last,
            "buffered":buffer.len(),"read":n,"error":result.is_err(),"reset_code":code}));
        match result {
            Ok(Some(chunk))=>{
                *cursor+=chunk.bytes.len();
                link.raw_progress(id,*cursor);
                buffer.extend_from_slice(&chunk.bytes);
                Ok(true)
            }
            Ok(None)=>Ok(false),
            Err(raw::ReadError::Reset(c)) if c.into_inner()==DRAIN_RESET as u64 && *last>link.drain=>{
                link.mark_drain(id);
                Err(SessionError::DrainReset)
            }
            Err(raw::ReadError::Reset(c))=>Err(serve::ServeError::Closed(c.into_inner()).into()),
            Err(e)=>Err(serve::ServeError::internal_ctx(format!("raw receive {e:?}")).into()),
        }
    }
    pub(in crate::session) async fn decode<T:Decode>(&mut self)->Result<T>{
        loop {
            let Self::Native{buffer,..}=self else{
                let Self::Legacy(r)=self else{unreachable!()};
                return r.decode().await;
            };
            let mut view=&buffer[..];
            match T::decode(&mut view){
                Ok(value)=>{
                    buffer.advance(buffer.len()-view.len());
                    return Ok(value);
                }
                Err(DecodeError::More(n)) if buffer.len().saturating_add(n)<=65536=>{
                    if !self.fill().await? {return Err(DecodeError::More(n).into());}
                }
                Err(e)=>return Err(e.into()),
            }
        }
    }
    pub(in crate::session) async fn done(&mut self)->Result<bool>{
        match self{
            Self::Legacy(r)=>r.done().await,
            Self::Native{buffer,..} if !buffer.is_empty()=>Ok(false),
            _=>Ok(!self.fill().await?),
        }
    }
    pub(in crate::session) async fn read_chunk(&mut self,n:usize)->Result<Option<Bytes>>{
        if let Self::Legacy(r)=self{return r.read_chunk(n).await;}
        if self.done().await?{return Ok(None);}
        let Self::Native{buffer,..}=self else{unreachable!()};
        Ok(Some(buffer.split_to(n.min(buffer.len())).freeze()))
    }
}
