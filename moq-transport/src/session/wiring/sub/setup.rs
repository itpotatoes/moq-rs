use super::*;

/// Endpoint-local proof. Pair the two readbacks by the manifest connection,
/// never by an alias or by these session-local task/stream ordinals.
#[derive(Default)]
pub(super) struct Setup {
    limits:Option<[u64;2]>,
    bindings:BTreeMap<u64,(bool,String)>,
    media:BTreeSet<u64>,
    report:BTreeSet<u64>,
    fifo:Option<std::sync::Weak<()>>,
    namespace:BTreeSet<u64>,
    duplicate:bool,
}

impl Link {
    pub(in crate::session) fn sub_limits(&self,local:u64,peer:u64)->Result<()>{
        if let Some(p)=self.i2.get(){
            let mut setup=p.setup.lock().unwrap();
            if setup.limits.is_some(){return Err(SessionError::Duplicate);}
            setup.limits=Some([local,peer]);
        }
        Ok(())
    }
    pub(in crate::session::wiring) fn setup_binding(&self,id:u64,track:&Arc<Track>,incoming:bool){
        if let Some(p)=self.i2.get(){
            if id<=self.report_alias() {
                let mut setup=p.setup.lock().unwrap();
                setup.bindings.insert(id,(incoming,track.name.to_string_lossy().into_owned()));
            }
        }
    }
    pub(in crate::session) fn bind_report(&self,id:u64,reader:&TrackReader)->Result<()>{
        self.bind(id,&reader.info,false,true)?;
        if let Some(p)=self.i2.get(){
            if self.relay || self.viewer.is_none() || id!=self.report_alias(){return Err(SessionError::RoleViolation);}
            p.setup.lock().unwrap().fifo=Some(reader.fifo());
        }
        Ok(())
    }
    pub(super) fn report_writer(&self,group:&serve::SubgroupWriter)->bool{
        let Some(p)=self.i2.get() else{return false;};
        let setup=p.setup.lock().unwrap();
        setup.report.contains(&self.report_alias()) &&
            setup.fifo.as_ref().is_some_and(|fifo|group.owns_fifo(fifo))
    }
    pub(in crate::session::wiring) fn setup_control(&self,stage:&str,msg:&Message){
        if !matches!(stage,"encoded"|"decoded"){return;}
        let Some(p)=self.i2.get() else{return;};
        let mut setup=p.setup.lock().unwrap();
        let inserted=match msg {
            Message::SubscribeOk(m) if m.id<=self.report_alias()=>setup.media.insert(m.id),
            Message::PublishOk(m)=>setup.report.insert(m.id),
            Message::RequestOk(m)=>setup.namespace.insert(m.id),
            _=>return,
        };
        setup.duplicate|=!inserted;
        p.ready.notify_waiters();
    }

    pub async fn await_i2_readback(&self,prebind:&[u8])->Result<()>{
        let p=self.i2.get().ok_or(SessionError::RoleViolation)?;
        loop{
            let wake=p.ready.notified();
            let complete={
                let s=p.setup.lock().unwrap();
                s.duplicate || (s.media.len()>=if p.start.is_some(){9}else{33} &&
                    if self.viewer.is_some(){!s.report.is_empty()}else{!s.namespace.is_empty()})
            };
            if complete || !self.live(){return self.i2_readback(prebind);}
            tokio::select!{
                _=wake=>{},
                _=Self::wait(&self.draining)=>return Err(SessionError::Internal),
            }
        }
    }

    /// Invoke after the setup OKs, before dynamic turns. Only SUB v0
    /// supplies the ordered public U(0) tiers. Other legs supply an empty slice.
    pub fn i2_readback(&self,prebind:&[u8])->Result<()>{
        let p=self.i2.get().ok_or(SessionError::RoleViolation)?;
        let mut expected=BTreeMap::new();
        let mut namespace=BTreeSet::new();
        let mut report=BTreeSet::new();
        let mut media=BTreeSet::new();
        let source=self.viewer.is_none();
        let tiers=if p.start.is_some() {
            if prebind.len()!=8 || !prebind.chunks_exact(2).all(|v|
                v[0]>0 && v[0]<=31 && v[0]%2==1 && v[1]==v[0]+1) ||
                !prebind.windows(2).all(|pair|pair[0]<pair[1]) {return Err(SessionError::RoleViolation);}
            prebind.to_vec()
        }else{
            if !prebind.is_empty(){return Err(SessionError::RoleViolation);}
            (1..=32).collect()
        };
        for (k,t) in std::iter::once(0).chain(tiers).enumerate(){
            let id=2*k as u64+u64::from(source);
            media.insert(id);
            expected.insert(id,(self.relay==source,wire::media_name(t)));
        }
        if let Some(v)=self.viewer {
            report.insert(self.report_alias());
            expected.insert(self.report_alias(),(self.relay,format!("view.v{v}")));
        }else{namespace.insert(0);}
        let grants=raw::Connection::stats(self.native()?).a6;
        let rx=self.rx.lock().unwrap();
        let finished=self.finished.lock().unwrap();
        let setup=p.setup.lock().unwrap();
        let valid=self.live() && setup.limits==Some([self.request_limit();2]) && grants[..4]==[16384;4] &&
            !setup.duplicate && setup.media==media && setup.report==report && setup.namespace==namespace &&
            setup.bindings==expected && expected.iter().all(|(id,(incoming,_))|{
                if *incoming {
                    rx.get(id).is_some_and(|r|!r.life.cancelled && !r.life.closed && r.life.done.is_none())
                }else{!finished.contains(id)}
            });
        self.event(json!({"kind":"sub_readback","valid":valid,"relay":self.relay,"limits":setup.limits,
            "grants":&grants[..4],"namespace":setup.namespace,"media":setup.media,
            "publish":setup.report,"bindings":setup.bindings}));
        if valid{Ok(())}else{Err(SessionError::RoleViolation)}
    }
}
