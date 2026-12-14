use super::*;

/// W3 supplies the real installed reader and its frozen lower bound.
/// A later incarnation never inherits this identity or cursor.
#[derive(Clone,Debug)]
pub struct Binding {
    pub tier:u8, pub request:u64, pub alias:u64, pub incarnation:u64,
    pub client_session:u64,pub relay_session:u64,
    pub lower:(usize,u64),pub install:Ref,
}
pub type JobId=(Key,u64);
type Rank=(u64,usize,u8,u64,JobId);

#[derive(Debug)]
pub enum PollResult {Pending, Acquired(u64), Progress(usize), Reset}

/// W3 retains the raw handle and emits Poll. A pending open has no stream.
/// The gate owns authorization and cursors across the nonblocking callback.
pub struct Work {
    pub id:JobId,pub physical:Value,pub body:Bytes,
    pub stage:Poll,pub stream:Option<u64>,pub cursor:usize,pub remaining:usize,
    sizes:[usize;3],charge:u64,
}
impl Work {
    fn charge(&self,line:&mut Line,resource:&str,action:&str)->Result<()>{
        let order=line.at(line.last.at_us)?;
        line.emit(order.at_us,json!({"kind":"Charge","work":self.physical,"resource":resource,
            "charge_id":self.charge,"action":action,"bytes_B":self.body.len(),"order":order}));
        Ok(())
    }
    fn apply(&mut self,result:PollResult)->Result<bool>{
        match result{
            PollResult::Reset=>return Ok(true),
            PollResult::Pending=>(),
            PollResult::Acquired(id) if self.stage==Poll::Open=>{
                self.stream=Some(id);
                self.stage=Poll::Prefix;
                self.remaining=self.sizes[0];
            }
            PollResult::Progress(n) if self.stream.is_some() && n>0 && n<=self.remaining=>{
                self.cursor+=n;
                self.remaining-=n;
                if self.remaining==0{
                    (self.stage,self.remaining)=match self.stage{
                        Poll::Prefix=>(Poll::Framing,self.sizes[1]),
                        Poll::Framing=>(Poll::Application,self.sizes[2]),
                        Poll::Application=>return Ok(true),
                        Poll::Open=>return Err("open cursor"),
                    };
                }
            }
            _=>return Err("poll result")
        }
        Ok(false)
    }
}

#[derive(Default)]
pub(super) struct Output{
    pub active:BTreeMap<u8,Binding>,
    ids:BTreeSet<u64>,requests:BTreeSet<u64>,
    finished:BTreeSet<JobId>,
    waiting:BTreeMap<JobId,Work>,wait_bytes:usize,
    ready:BTreeSet<Rank>, jobs:BTreeMap<JobId,Work>,job_bytes:usize,
    pub closed:bool, pub inversions:usize,
    pub changed:tokio::sync::watch::Sender<u64>,
}
impl Output{
    pub fn install(&mut self,b:Binding,limit:u64)->Result<()>{
        if self.closed || !(1..=32).contains(&b.tier) || b.incarnation==0 || b.client_session==0 ||
            b.relay_session==0 || b.request==0 || b.request%2!=0 || b.request>=limit ||
            self.active.contains_key(&b.tier)||self.ids.contains(&b.incarnation)||self.requests.contains(&b.request){
            return Err("reader identity")
        }
        self.ids.insert(b.incarnation);
        self.requests.insert(b.request);
        self.active.insert(b.tier,b);
        Ok(())
    }
    // W3 retains physical history. This set is only an active-reader
    // admission guard and need not multiply across re-entry.
    pub fn forget(&mut self,incarnation:u64){
        self.finished.retain(|id|id.1!=incarnation);
    }
    pub fn waiting(&self)->(usize,usize){(self.waiting.len(),self.wait_bytes)}
    pub fn jobs(&self)->usize{self.jobs.len()}
    pub fn next(&self)->Option<JobId>{self.ready.first().map(|x|x.4)}
    pub fn work(&self,id:JobId)->Option<&Work>{self.jobs.get(&id)}
    fn release_wait(&mut self,line:&mut Line,id:JobId)->Result<Option<Work>>{
        let Some(w)=self.waiting.remove(&id) else{return Ok(None)};
        self.wait_bytes-=w.body.len();
        w.charge(line,"waiting","release")?;
        Ok(Some(w))
    }
    pub fn retire(&mut self,line:&mut Line,keep:impl Fn(JobId)->bool)->Result<()>{
        let ids:Vec<_>=self.jobs.keys().chain(self.waiting.keys()).filter(|&&id|!keep(id)).copied().collect();
        for id in ids {self.finish(line,id)?;}
        Ok(())
    }
    pub fn finish(&mut self,line:&mut Line,id:JobId)->Result<()>{
        self.release_wait(line,id)?;
        if let Some(w)=self.jobs.remove(&id){
            self.ready.retain(|x|x.4!=id);
            self.job_bytes-=w.body.len();
            w.charge(line,"visual","release")?;
            self.changed.send_replace(line.last.seq);
        }
        self.finished.insert(id);
        Ok(())
    }
    pub fn resolve(&mut self,line:&mut Line,p:&Plan,v:u8,key:Key,body:&Bytes,validation:&Ref,join:Option<&Ref>,ready:Order)->Result<()>{
        let (i,tier)=key;
        let Some(binding)=self.active.get(&tier).cloned() else{return Ok(())};
        let id=(key,binding.incarnation);
        if self.closed || (i,0)<binding.lower || self.jobs.contains_key(&id) || self.finished.contains(&id) ||
            self.waiting.contains_key(&id)&&join.is_none(){return Ok(())}
        let at=line.stamp()?.at_us;
        if at>p.drain() || (join.is_none() && at>p.due(i)+150_000){return Ok(())}
        let mut w=if let Some(w)=self.release_wait(line,id)?{w}else{
            let seq=line.at(at)?.seq;
            let (prefix,frame)=crate::session::wiring::lengths(binding.alias,i as u64,body.len()).map_err(|_|"framing")?;
            let physical=json!({"logical":p.key(Some(v),"visual",i,Some(tier)),"binding":{
                "session":{"run":format!("{:016x}",p.run),"connection":v+1,"client_session":binding.client_session,
                    "relay_session":binding.relay_session},"initiator":"viewer_to_relay","data_direction":"relay_to_viewer",
                "request":binding.request,"alias":binding.alias,"incarnation":binding.incarnation,"track":wire::media_name(tier)},
                "attempt_seq":seq,"location":{"group":i,"object":0},"subgroup":0});
            Work{id,physical,body:body.clone(),stream:None,cursor:0,stage:Poll::Open,remaining:1,
                sizes:[prefix,frame,body.len()],charge:seq}
        };
        let Some(join)=join else{
            let pictures=self.waiting.keys().map(|x|x.0.0).chain([i]).collect::<BTreeSet<_>>();
            if pictures.len()>5 || self.waiting.len()>=160 || self.wait_bytes+body.len()>2*1024*1024{return Err("pre-anchor capacity")}
            w.charge(line,"waiting","acquire")?;
            self.wait_bytes+=body.len();
            self.waiting.insert(id,w);
            return Ok(())
        };
        if self.jobs.len()>=11816 || self.job_bytes+body.len()>96*1024*1024{return Err("visual capacity")}
        // Releasing a wait charge or constructing the work can cross D.
        let order=line.stamp()?;
        let at=order.at_us;
        if at>p.drain(){return Ok(())}
        w.charge=order.seq;
        line.emit(at,json!({"kind":"Admission","work":w.physical,"install":binding.install,"join":join,
            "validation":validation,"order":order,"ready":ready}));
        w.charge(line,"visual","acquire")?;
        let ordinal=(tier-1+32-2*(i%16) as u8)%32;
        self.ready.insert((at,i,ordinal,order.seq,id));
        self.job_bytes+=body.len();
        self.jobs.insert(id,w);
        self.changed.send_replace(line.last.seq);
        Ok(())
    }

    pub fn poll(&mut self,line:&mut Line,id:JobId,stage:Poll,
        op:impl FnOnce(Order,&Work)->PollResult)->Result<Option<u64>>{
        if self.closed || !self.active.get(&id.0.1).is_some_and(|b|b.incarnation==id.1){return Ok(None)}
        let first=self.next();
        let Some(w)=self.jobs.get_mut(&id) else{return Ok(None)};
        if stage!=w.stage{return Ok(None)}
        if stage==Poll::Open && first!=Some(id){self.inversions+=1;}
        let result=op(line.last,w);
        let end=line.stamp()?.at_us;
        let acquired=matches!(result,PollResult::Acquired(_));
        let done=w.apply(result)?;
        if acquired{self.ready.retain(|x|x.4!=id);self.changed.send_replace(line.last.seq);}
        if done{self.finish(line,id)?;}
        Ok(acquired.then_some(end))
    }
}
