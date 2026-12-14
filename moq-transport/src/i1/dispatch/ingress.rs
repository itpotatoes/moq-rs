use super::*;
use std::sync::Mutex;

/// W3 raw completion, including the upstream PhysicalKey before validation.
#[derive(Clone,Serialize)]
pub struct Read {
    pub work:Value, pub stream:u64, pub complete:Ref, pub complete_us:u64,
}

/// One upstream consumer per track irrespective of the installed viewers.
/// Attach all three endpoint owners before releasing any producer.
pub struct Fanout {
    plan:Arc<Plan>,sink:Sink,viewers:Vec<Arc<Mutex<Relay>>>,
    store:BTreeMap<Key,Option<Validated>>,generations:BTreeMap<usize,u64>,ticks:Arc<Mutex<Ticks>>,
}
impl Fanout {
    pub fn new(plan:Arc<Plan>,sink:Sink)->Result<Self>{
        let viewers:Vec<_>=(0..3).map(|v|Relay::new(plan.clone(),v,sink.clone()).map(|r|Arc::new(Mutex::new(r)))).collect::<Result<_>>()?;
        let live=viewers.iter().map(|r|r.lock().unwrap().tick_live.clone()).collect();
        let ticks=Ticks{plan:plan.clone(),sink:sink.clone(),viewers:viewers.clone(),live,next:0};
        Ok(Self{plan,sink,viewers,store:Default::default(),generations:Default::default(),ticks:Arc::new(Mutex::new(ticks))})
    }
    pub fn viewer(&self,v:u8)->Result<Arc<Mutex<Relay>>>{self.viewers.get(v as usize).cloned().ok_or("viewer")}
    pub fn complete(&self)->bool{self.ticks.lock().unwrap().next==3*self.plan.count() && self.store.len()==self.plan.table.len()}
    fn distribute(&mut self,key:Key,validated:Option<Validated>,proof:Ref)->Result<()>{
        let body=validated.as_ref().map(Validated::shared_bytes);
        self.store.insert(key,validated);
        let mut status=Ok(());
        for v in &self.viewers{
            let res=v.lock().map_err(|_|"viewer lock")?.ingress(key,body.clone(),proof.clone());
            status=status.and(res);
        }
        status
    }
    /// An incomplete object remains solely in W3 ingress. A reset after
    /// durable validation cannot erase the result.
    pub fn reset(&mut self,key:Key,proof:Ref)->Result<()>{
        if !self.plan.table.contains_key(&key){return Err("unplanned")}
        if self.store.contains_key(&key){return Ok(())}
        self.distribute(key,None,proof)
    }
    fn validation(&self,read:&Read,valid:bool)->Ref{
        let at=self.sink.now();
        self.sink.record(at,json!({"kind":"Validation","receipt":read,"valid":valid,
            "reason":if valid{"attested"}else{"invalid"},"validated_us":at}))
    }
    pub fn visual(&mut self,key:Key,bytes:Bytes,wire:u64,local:u64,read:Read)->Result<()>{
        if self.store.contains_key(&key){return Err("duplicate ingress")}
        let length=*self.plan.table.get(&key).ok_or("unplanned")?;
        let media=wire::Media{tier:key.1,index:key.0,length,t0:self.plan.t0};
        if read.complete_us>self.sink.now(){return Err("future receipt")}
        let data=Validated::attest(media,bytes,wire,local,read.complete_us,||self.sink.now())
            .and_then(|(data,gen)|if *self.generations.entry(key.0).or_insert(gen)==gen{Ok(data)}else{Err("picture generation")});
        let proof=self.validation(&read,data.is_ok());
        match data{
            Ok(value)=>self.distribute(key,Some(value),proof),
            Err(e)=>{self.distribute(key,None,proof)?;Err(e)}
        }
    }
    /// Take once before releasing W3's tick consumer. No visual store lock
    /// is involved in submission or in the independent viewer continuations.
    pub fn tick_input(&self)->Arc<Mutex<Ticks>>{self.ticks.clone()}

    /// Synchronous virtual-time adapter for the same two production stages.
    pub fn tick(&self,j:usize,bytes:Bytes,wire:u64,local:u64,read:Read,
        forward:impl FnMut(u8,usize,Bytes)->Result<()>)->Result<[bool;3]>{
        let (work,status)=self.ticks.lock().map_err(|_|"tick lock")?.submit(j,bytes,wire,local,read,forward)?;
        let mut pending=[false;3];
        for (v,registration) in work.into_iter().enumerate(){
            if let Some(owner)=registration.register()?{
                pending[v]=true;
                if status.is_err(){owner.lock().map_err(|_|"viewer lock")?.finish_anchor(j/3)?;}
            }
        }
        status.map(|_|pending)
    }
}

/// One ordered tick path. Permission is withdrawn under the tiny submission
/// lock. Never wait for an owner while holding a submission lock.
pub struct Ticks {
    plan:Arc<Plan>,sink:Sink,viewers:Vec<Arc<Mutex<Relay>>>,
    live:Vec<Arc<Mutex<bool>>>,next:usize,
}
pub struct Registration {
    owner:Arc<Mutex<Relay>>, i:usize, read:Ref, proof:Ref, pending:Option<bool>,
}
impl Registration {
    /// A contended viewer registers at its own actual lock order. An
    /// uncontended one already reserved A and its fence at submission.
    pub fn register(self)->Result<Option<Arc<Mutex<Relay>>>>{
        let run={
            let mut owner=self.owner.lock().map_err(|_|"viewer lock")?;
            let run=match self.pending{
                Some(run)=>run,
                None=>owner.anchor(self.i,&self.read,&self.proof)?,
            };
            owner.flush_anchor()?;
            run
        };
        Ok(run.then_some(self.owner))
    }
}
impl Ticks {
    /// Return writer status separately. Even a failed writer must not lose
    /// another owner's registration or continuation.
    pub fn submit(&mut self,j:usize,bytes:Bytes,wire:u64,local:u64,read:Read,
        mut forward:impl FnMut(u8,usize,Bytes)->Result<()>)->Result<(Vec<Registration>,Result<()>)>{
        if j!=self.next || j>=3*self.plan.count(){return Err("tick order")}
        let media=wire::Media{tier:0,index:j,length:wire::tick_len(j),t0:self.plan.t0};
        let valid=media.validate(wire,local,&bytes,read.complete_us);
        let at=self.sink.now();
        if read.complete_us>at{return Err("future receipt")}
        let proof=self.sink.record(at,json!({"kind":"Validation","receipt":read,"valid":valid.is_ok(),
            "reason":if valid.is_ok(){"attested"}else{"invalid"},"validated_us":at}));
        valid?;
        self.next+=1;
        let mut work=Vec::new();
        let mut status=Ok(());
        for (v,owner) in self.viewers.iter().enumerate(){
            {
                let live=self.live[v].lock().map_err(|_|"tick permission")?;
                if *live && self.sink.now()<=self.plan.drain(){
                    status=status.and(forward(v as u8,j,bytes.clone()));
                }
            }
            if j%3==0{
                let pending=match owner.try_lock(){
                    Ok(mut relay)=>relay.try_anchor(j/3,&read.complete,&proof)?,
                    Err(std::sync::TryLockError::WouldBlock)=>None,
                    Err(_)=>return Err("viewer lock"),
                };
                work.push(Registration{owner:owner.clone(),i:j/3,read:read.complete.clone(),proof:proof.clone(),pending});
            }
        }
        Ok((work,status))
    }
}
