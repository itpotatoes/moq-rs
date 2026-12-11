//! Application-aware forwarding for the opt-in publication interface.
use super::*;
use crate::session::publication::{Transfer, PublicationOutput};
use crate::session::{ObjectClass, PublicationMetadata, PublicationObserver, PublicationSession, PublicationStage};
use bytes::Bytes;
use tokio::sync::mpsc;

#[derive(Clone)]
pub(super) struct UnsubscribeHook(pub Arc<dyn Fn() + Send + Sync>);
impl std::fmt::Debug for UnsubscribeHook {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result { f.write_str("UnsubscribeHook") }
}

/// Test-only experiment fixture, opt-in per object; no production default.
/// Withholds hand-off until expiry/cancellation at the specified stage.
#[derive(Debug, Clone, Copy, Default)]
pub enum PublicationHold {
    #[default] None,
    At(PublicationStage),
}
struct Queued { transfer: Transfer, bytes: Bytes, group: u64, hold: PublicationHold }

/// One producer for one accepted incarnation. The entire object and its
/// application identity enter the session before admission can run.
pub struct PublicationSender {
    tx: mpsc::UnboundedSender<Queued>,
    session: Arc<PublicationSession>,
    observer: Arc<dyn PublicationObserver>,
    track: String,
    request: u64,
    incarnation: u64,
    class: ObjectClass,
    next_group: u64,
    last: Option<(bool,u64)>,
}
impl PublicationSender {
    pub fn send(&mut self, metadata: PublicationMetadata, bytes: Bytes, hold: PublicationHold) -> Result<(), SessionError> {
        if metadata.track != self.track || metadata.request != self.request || metadata.incarnation != self.incarnation
            || metadata.class != self.class || bytes.len() < 32 || self.tx.is_closed() {
            return Err(SessionError::Internal);
        }
        // Per-track producers may skip ineligible slots but cannot repeat or
        // move backwards, including back into warm-up after scored production.
        if let Some((warmup,frame))=self.last {
            if (!warmup && metadata.warmup) || (warmup==metadata.warmup && metadata.frame<=frame) {
                return Err(SessionError::Duplicate);
            }
        }
        let transfer=self.session.register(metadata.clone(),bytes.len() as u64,self.observer.clone())?;
        let group=self.next_group;
        self.next_group=self.next_group.checked_add(1).ok_or(SessionError::Internal)?;
        self.last=Some((metadata.warmup,metadata.frame));
        self.tx.send(Queued { transfer,bytes,group,hold }).map_err(|_| SessionError::Internal)
    }
}

pub struct PublicationReceiver { rx: mpsc::UnboundedReceiver<Queued>, class: ObjectClass }

impl Subscribed {
    /// Call before activation, then place sender in the production registry.
    /// The callback is synchronous, invokes the application's production lock,
    /// and must not call back into this subscription or session.
    pub async fn accept_publication(&mut self, class: ObjectClass, incarnation: u64,
        observer: Arc<dyn PublicationObserver>, unsubscribe: Arc<dyn Fn() + Send + Sync>)
        -> Result<(PublicationSender,PublicationReceiver),SessionError> {
        if incarnation==0 || self.forwarder.publisher.data_priority_mapping()!=super::super::DataPriorityMapping::MoqtV2
            || self.info.filter.is_some() || self.info.delivery_timeout_ms.is_some() {
            return Err(SessionError::Internal);
        }
        {
            let state=self.forwarder.state.lock();
            if state.unsubscribed {
                unsubscribe();
                return Err(SessionError::Serve(ServeError::Cancel));
            }
            state.into_mut().ok_or(SessionError::Internal)?.publication_unsubscribe=Some(UnsubscribeHook(unsubscribe));
        }
        let (_writer,reader)=serve::Track::new(self.info.track_namespace.clone(),self.info.track_name.clone()).produce();
        self.accept(&reader).await?;
        let (tx,rx)=mpsc::unbounded_channel();
        let sender=PublicationSender { tx,session:self.forwarder.publisher.publication_session(),observer,
            track:self.info.track_name.to_string_lossy().into_owned(),request:self.info.id,incarnation,class,next_group:0,last:None };
        Ok((sender,PublicationReceiver { rx,class }))
    }

    pub async fn serve_publication(mut self, mut input: PublicationReceiver) -> Result<(),SessionError> {
        if !self.ok { return Err(SessionError::Internal); }
        let state=self.forwarder.state.clone();
        let closed=forwarder_closed(&state);
        let forwarding=async {
            if input.class.long_lived() { self.forward_long(&mut input).await }
            else { self.forward_visual(&mut input).await }
        };
        let result=tokio::select! {
            biased;
            result=closed => match result { Err(e)=>Err(e.into()),Ok(())=>Err(SessionError::Internal) },
            result=forwarding=>result,
        };
        finish_serve(&state,result)
    }

    async fn forward_visual(&mut self,input:&mut PublicationReceiver)->Result<(),SessionError> {
        let mut children=FuturesUnordered::new(); let mut ended=false;
        loop {
            tokio::select! {
                result=children.next(),if !children.is_empty()=>{ if let Some(result)=result { result?; } },
                queued=input.rx.recv(),if !ended=>match queued {
                    Some(queued)=>children.push(send_visual(queued,self.forwarder.publisher.clone(),self.info.id,self.forwarder.state.clone())),
                    None=>ended=true,
                },
                _=std::future::ready(()),if ended && children.is_empty()=>return Ok(()),
            }
        }
    }
    async fn forward_long(&mut self,input:&mut PublicationReceiver)->Result<(),SessionError> {
        let mut output=None;
        let mut completed:Vec<Transfer>=Vec::new();
        let mut ordinal=0u64;
        while let Some(mut queued)=input.rx.recv().await {
            queued.transfer.output=output.take();
            let sent=send_object(&mut queued,self.forwarder.publisher.clone(),self.info.id,self.forwarder.state.clone(),0,ordinal).await?;
            if !sent { return Err(SessionError::Internal); } // haptic/control have no expiry
            output=queued.transfer.output.take();
            completed.push(queued.transfer);
            ordinal+=1;
        }
        if let Some(mut output)=output {
            let outcome=output.writer.finish_closed().await;
            for transfer in &mut completed { transfer.close(outcome); }
        }
        Ok(())
    }
}

async fn held(hold:PublicationHold,stage:PublicationStage) {
    if matches!(hold,PublicationHold::At(s) if s==stage) { std::future::pending::<()>().await; }
}
async fn send_visual(mut queued:Queued,publisher:Publisher,alias:u64,state:State<ObjectForwarderState>)->Result<(),SessionError> {
    let group=queued.group;
    if send_object(&mut queued,publisher,alias,state,group,0).await? {
        queued.transfer.observer.stage(&queued.transfer.metadata,PublicationStage::AckWaiting);
        held(queued.hold,PublicationStage::AckWaiting).await;
        let outcome=queued.transfer.output.as_mut().unwrap().writer.finish_closed().await;
        queued.transfer.close(outcome);
    }
    Ok(())
}
async fn send_object(queued:&mut Queued,mut publisher:Publisher,alias:u64,state:State<ObjectForwarderState>,group:u64,ordinal:u64)->Result<bool,SessionError> {
    let transfer=&mut queued.transfer;
    // Separate clock observer and immutable expiry avoid borrowing Transfer
    // across its mutable send future. No timer is allowed to expire ACK wait.
    let observer=transfer.observer.clone(); let expiry=transfer.metadata.expiry_us;
    let timer=async {
        match expiry {
            None=>std::future::pending::<()>().await,
            Some(expiry)=>loop {
                let now=observer.now_us(); if now>=expiry { break; }
                tokio::time::sleep(std::time::Duration::from_micros(expiry-now)).await;
            }
        }
    };
    let sending=async {
        transfer.observer.stage(&transfer.metadata,transfer.stage);
        held(queued.hold,transfer.stage).await;
        if !transfer.admit().await { return Ok(false); }
        transfer.observer.stage(&transfer.metadata,PublicationStage::Admitted);
        held(queued.hold,PublicationStage::Admitted).await;
        if transfer.expired() { transfer.expire(); return Ok(false); }
        if transfer.output.is_none() {
            transfer.stage=PublicationStage::Opening;
            transfer.observer.stage(&transfer.metadata,PublicationStage::Opening);
            held(queued.hold,PublicationStage::Opening).await;
            transfer.observer.open_begin(&transfer.metadata);
            let opened=publisher.open_uni().await;
            if opened.is_ok() { transfer.observer.open_return(&transfer.metadata); }
            else { transfer.observer.open_error(&transfer.metadata,
                matches!(&opened,Err(SessionError::WebTransport(web_transport::Error::Session(_))))); }
            let mut stream=opened?;
            stream.set_priority(transfer.metadata.class.quinn_priority());
            state.lock_mut().ok_or_else(|| forwarder_state_vanished(&state))?.record_stream_opened();
            transfer.session.stream_opened();
            transfer.output=Some(PublicationOutput { writer:Writer::new(stream),session:transfer.session.clone() });
        }
        transfer.stage=PublicationStage::Writing;
        transfer.observer.write_begin(&transfer.metadata);
        let output=transfer.output.as_mut().unwrap();
        if ordinal==0 {
            output.writer.encode(&data::SubgroupHeader { header_type:data::StreamHeaderType::SubgroupIdExt,
                track_alias:alias,group_id:group,subgroup_id:Some(0),publisher_priority:transfer.metadata.class.priority() }).await?;
        }
        output.writer.encode(&data::SubgroupObjectExt { object_id_delta:0,payload_length:queued.bytes.len(),
            status:None,extension_headers:Default::default() }).await?;
        // Write the actual 32-byte object header before the writing-stage
        // fixture stalls: its timeout must exercise a real partial reset.
        output.writer.write(&queued.bytes[..32]).await?;
        transfer.observer.stage(&transfer.metadata,PublicationStage::Writing);
        held(queued.hold,PublicationStage::Writing).await;
        output.writer.write(&queued.bytes[32..]).await?;
        // The clock check also covers a write that finished in the same poll
        // after the nominal expiry, before Tokio has scheduled its timer.
        if transfer.expired() { transfer.expire(); return Ok(false); }
        transfer.handed_off();
        Ok(true)
    };
    let result=tokio::select! { biased; _=timer=>None, result=sending=>Some(result) };
    match result { None=>{transfer.expire();Ok(false)},Some(result)=>result }
}

/// Test support for socket-free tests in dependent crates only (pa-fp r3: the
/// endpoint publisher's argv-to-production regression). No caller outside test
/// code; nothing in the library calls these.
impl PublicationSender {
    /// The sender/receiver pair that `Subscribed::accept_publication` returns
    /// for one incarnation, built without a subscription or a connection.
    #[doc(hidden)]
    pub fn detached_for_test(session: Arc<PublicationSession>, observer: Arc<dyn PublicationObserver>, track: &str,
        request: u64, incarnation: u64, class: ObjectClass) -> (Self, PublicationReceiver) {
        let (tx, rx) = mpsc::unbounded_channel();
        (Self { tx, session, observer, track: track.into(), request, incarnation, class, next_group: 0, last: None },
            PublicationReceiver { rx, class })
    }
}
impl PublicationReceiver {
    /// Take the next queued object, if any, and run its real admission
    /// (`Transfer::admit`, which applies the waiting-stage expiry and records
    /// its events). Returns the sent metadata, the group, the byte length and
    /// whether the object was admitted; the transfer is then dropped.
    #[doc(hidden)]
    pub async fn admit_next_for_test(&mut self) -> Option<(PublicationMetadata, u64, usize, bool)> {
        let mut queued = self.rx.try_recv().ok()?;
        let admitted = queued.transfer.admit().await;
        Some((queued.transfer.metadata.clone(), queued.group, queued.bytes.len(), admitted))
    }
}

#[cfg(test)]
mod send_order_tests;
