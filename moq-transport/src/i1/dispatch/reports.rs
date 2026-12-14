use super::*;
use choice::{Choice,Site};

#[derive(Clone,Debug,PartialEq,Eq)]
pub struct Receipt {pub generation:Ref,pub read:Ref,pub validation:Ref}

#[derive(Clone)]
pub(super) struct Entry{pub report:Report,pub order:Order,record:Ref}
impl Entry {
    pub(super) fn reference(&self)->Value{
        json!({"record":self.record,"index":self.report.j,"order":self.order})
    }
}
#[derive(Debug,PartialEq,Eq)]
pub enum CommitResult {First,Duplicate,DeferredUntil(u64)}

pub(super) struct History{
    pub plan:Arc<Plan>,pub v:u8,slots:Vec<Option<Entry>>,high:u64,
}
impl History {
    pub fn new(plan:Arc<Plan>,v:u8)->Result<Self>{
        plan.setup(v)?;
        Ok(Self{slots:vec![None;plan.count()],plan,v,high:0})
    }
    pub fn failure(&self,line:&Line,j:usize,stage:&str,reason:&str,evidence:Option<&Ref>){
        line.emit(line.sink.now(),json!({"kind":"ReportFailure","viewer":self.v,"index":j,
            "stage":stage,"reason":reason,"evidence":evidence}));
    }
    pub fn insert(&mut self,line:&Line,report:Report,generation:Ref,validation:Ref,receipt:Option<Ref>)->Result<CommitResult>{
        let j=report.j;
        let order=line.last;
        if j>=self.slots.len() || report.viewer!=self.v || report.run!=self.plan.run ||
            report.sample_us!=self.plan.due(j)||report.mask.count_ones()!=3 ||
            report.generation_us<report.sample_us || report.generation_us>report.read_us || report.read_us>order.at_us {
            self.failure(line,j.min(self.slots.len()-1),"validation","invalid",Some(&validation));
            return Err("invalid report")
        }
        let old=self.slots[j].as_ref();
        if old.is_some_and(|e|e.report.encode()!=report.encode()){
            self.failure(line,j,"commit","conflict",Some(&validation));
            return Err("conflicting report")
        }
        let record=line.emit(order.at_us,json!({"kind":"ReportCommit","viewer":self.v,"index":j,
            "mask":report.mask,"generation":generation,"receipt":receipt,"validation":validation,
            "order":order,"first":old.map(Entry::reference)}));
        if old.is_some(){return Ok(CommitResult::Duplicate)}
        self.slots[j]=Some(Entry{report,order,record});
        self.high=order.seq;
        Ok(CommitResult::First)
    }
    pub fn slice(&self,line:&Line,at:Order,i:usize,fresh:bool)->(Value,Option<Entry>){
        let mut words=[0u32;14];
        let mut candidate=None;
        let mut refs=Vec::new();
        for c in self.slots.iter().flatten(){
            // serde_json feature unification in the role binary may enable
            // preserve_order. W1 hashes sorted keys recursively either way.
            let mut reference=c.reference();
            reference.sort_all_objects();
            refs.push(reference);
            let j=c.report.j;
            let ok=if fresh {j<=i && (c.order.at_us,c.order.seq)<(at.at_us,at.seq)}
                else {j+3<=i && c.order.at_us<=self.plan.due(i)};
            if ok {
                words[j/32]|=1<<(j%32);
                candidate=Some(c.clone());
            }
        }
        let mut bytes=serde_json::to_vec(&refs).expect("serializable CommitRefs");
        bytes.push(b'\n');
        (json!({"eligible_words":words,"high_water_seq":self.high,"slice_sha256":line.sink.sha256(&bytes)}),candidate)
    }
}

/// Producer and dated transitions are independently driven. The only input
/// from the private generator is one current sample. No relay is reachable.
pub struct Local {
    history:History,line:Line,next_sample:usize,next_decision:usize,terminal:bool
}
impl Local {
    pub fn new(plan:Arc<Plan>,viewer:u8,sink:Sink)->Result<Self>{
        Ok(Self{history:History::new(plan,viewer)?,line:Line::new(sink,"viewer"),
            next_sample:0,next_decision:0,terminal:false})
    }
    pub fn terminal(&mut self){self.terminal=true}
    /// W3 signals the failed physical send without withdrawing any
    /// already committed sample from the dated local history.
    pub fn send_failed(&mut self,j:usize,proof:Ref){
        self.history.failure(&self.line,j,"send","writer",Some(&proof));
        self.terminal();
    }
    /// W3 may return Ok only after the exact bytes are in the ordered
    /// PUBLISH FIFO. The meter offer and track OK cannot do that.
    pub fn sample(&mut self,j:usize,mask:u16,enqueue:impl FnOnce(u64,usize,Bytes)->Result<()>)->Result<()>{
        let h=&mut self.history;
        let p=&h.plan;
        let gen=self.line.sink.now();
        if j!=self.next_sample || j>=p.count() || gen<p.due(j){return Err("report schedule")}
        self.next_sample+=1;
        let generation=p.generation(&self.line.sink,Some(h.v),"report",j,gen);
        let report=Report{run:p.run,viewer:h.v,j,mask,sample_us:p.due(j),generation_us:gen,read_us:gen};
        let valid=mask.count_ones()==3;
        let (status,result)=if !valid {("failed",Err("mask"))}
            else if self.terminal {("terminal",Err("terminal"))}
            else {
                let result=enqueue(p.setup(h.v)?.1,j,Bytes::copy_from_slice(&report.encode()));
                (if result.is_ok(){"committed"}else{"failed"},result)
            };
        let at=self.line.stamp()?;
        let sample=self.line.emit(at.at_us,json!({"kind":"ReportSample","viewer":h.v,"index":j,
            "mask":mask,"generation":generation,"valid":valid,"fifo":status}));
        if let Err(e)=result{
            h.failure(&self.line,j,if valid{"enqueue"}else{"validation"},status,Some(&sample));
            return Err(e)
        }
        h.insert(&self.line,report,generation,sample,None)?;
        Ok(())
    }
    /// Call exactly once per sealed SUB picture, with E and enqueue under
    /// the same local serialization. Other viewers have no control loop.
    pub fn decision(&mut self,i:usize,live:&Names,apply:impl FnOnce(&Intent,&mut dyn FnMut()->Result<Order>)->Result<()>)->Result<Intent>{
        let h=&self.history;
        let p=&h.plan;
        if p.arm!=Some(Arm::Sub)||h.v!=0 || i!=self.next_decision || i>=p.count() ||
            live.keys().any(|&t|!(1..=32).contains(&t)){return Err("viewer decision")}
        if self.line.stamp()?.at_us<=p.due(i){return Err("unsealed")}
        let choice=Choice::capture(h,&mut self.line,i,Site::Viewer,&mut None)?;
        let intent=choice.decide(&mut self.line,p.row(i)?,Some(live))?;
        self.next_decision+=1;
        intent.emit(&self.line,true);
        apply(&intent,&mut ||self.line.stamp())?;
        Ok(intent)
    }
}
