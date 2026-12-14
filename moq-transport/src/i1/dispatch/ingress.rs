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
    store:BTreeMap<Key,Option<Validated>>,generations:BTreeMap<usize,u64>,ticks:usize,
}
impl Fanout {
    pub fn new(plan:Arc<Plan>,sink:Sink)->Result<Self>{
        let viewers=(0..3).map(|v|Relay::new(plan.clone(),v,sink.clone()).map(|r|Arc::new(Mutex::new(r)))).collect::<Result<_>>()?;
        Ok(Self{plan,sink,viewers,store:Default::default(),generations:Default::default(),ticks:0})
    }
    pub fn viewer(&self,v:u8)->Result<Arc<Mutex<Relay>>>{self.viewers.get(v as usize).cloned().ok_or("viewer")}
    pub fn complete(&self)->bool{self.ticks==3*self.plan.count() && self.store.len()==self.plan.table.len()}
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
    /// The tick callback only submits to an independent nonblocking writer.
    /// A1 work is dispatched by the registration itself. Return its mask of
    /// pending continuations so the caller can drop the shared store lock.
    pub fn tick(&mut self,j:usize,bytes:Bytes,wire:u64,local:u64,read:Read,
        mut forward:impl FnMut(u8,usize,Bytes)->Result<()>)->Result<[bool;3]>{
        if j!=self.ticks || j>=3*self.plan.count(){return Err("tick order")}
        let media=wire::Media{tier:0,index:j,length:wire::tick_len(j),t0:self.plan.t0};
        let valid=media.validate(wire,local,&bytes,read.complete_us);
        if read.complete_us>self.sink.now(){return Err("future receipt")}
        let proof=self.validation(&read,valid.is_ok());
        valid?;
        self.ticks+=1;
        let mut pending=[false;3];
        let mut status=Ok(());
        for (v,owner) in self.viewers.iter().enumerate(){
            let mut owner=owner.lock().map_err(|_|"viewer lock")?;
            if !owner.out.closed{status=status.and(forward(v as u8,j,bytes.clone()));}
            if j%3==0{pending[v]=owner.anchor(j/3,&read.complete,&proof)?;}
        }
        if let Err(err)=status{
            // A failed tick writer cannot discard any viewer's pending A1.
            for (v,run) in pending.into_iter().enumerate(){
                if run{self.viewers[v].lock().map_err(|_|"viewer lock")?.finish_anchor(j/3)?;}
            }
            return Err(err)
        }
        Ok(pending)
    }
}
