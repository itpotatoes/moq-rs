use super::*;
use reports::{Entry,History};

/// Ordered pending and live names, supplied under the viewer's control lock.
pub type Names = BTreeMap<u8,u64>;
#[derive(Debug,Clone,PartialEq,Eq)]
pub enum Change {Remove{tier:u8,request:u64}, Add(u8)}

#[derive(Debug,Clone,PartialEq,Eq)]
pub struct Intent {
    pub version:Value, pub trigger:Ref, pub decision:Option<Order>,
    pub candidate:Option<usize>, pub winner:Option<usize>, pub mask:Option<u16>,
    pub occupied:u16, pub layers:Vec<u8>, pub reason:&'static str,
    pub desired:Option<Vec<u8>>, pub changes:Vec<Change>,
    candidate_ref:Option<Value>,
}
impl Intent {
    pub(super) fn emit(&self,line:&Line,executed:bool)->Ref{
        let unreachable:Vec<_>=self.layers.iter().filter(|x|self.desired.as_ref().is_some_and(|t|!t.contains(x))).collect();
        line.emit(self.decision.unwrap_or(line.last).at_us,json!({"kind":"Intent","version":self.version,
            "trigger":self.trigger,"candidate":self.candidate_ref,"winner":self.winner.and(self.candidate_ref.as_ref()),
            "raw_mask":self.mask,"occupied":self.occupied,"layers":self.layers,"reason":self.reason,
            "decision":self.decision,"executed":executed,"shadow_only":self.decision.is_none(),
            "desired_names":self.desired,"unreachable":unreachable}))
    }
}

/// No eligible history, sizes or previous rankings cross this interface.
fn dense(occupied:u16,points:&[usize;16])->u16{
    let mut ids:Vec<_>=(0..16).filter(|t|occupied&(1<<t)!=0).collect();
    ids.sort_by_key(|&t|(std::cmp::Reverse(points[t]),t));
    ids.into_iter().take(3).fold(0,|bits,t|bits|(1<<t))
}
fn enhancements(occupied:u16,lengths:&[usize;32])->u16{
    let mut left=8192;
    let mut allowed=0;
    for t in 0..16{
        let n=lengths[2*t+1];
        if occupied&(1<<t)!=0 && n<=left {left-=n;allowed|=1<<t;}
    }
    allowed
}

// Offline instrumentation lives at the selector boundary, so replacing
// the call with cached layers cannot manufacture a successful observation.
#[cfg(debug_assertions)]
pub mod probe {
    use super::*;
    type Trace = Box<dyn Fn(Value)>;
    thread_local! {
        static TRACE: std::cell::RefCell<Option<Trace>> = const { std::cell::RefCell::new(None) };
        static INPUT: std::cell::RefCell<Option<(Value,Ref)>> = const { std::cell::RefCell::new(None) };
    }
    pub fn observe(trace:Option<Trace>){
        TRACE.set(trace);
        INPUT.set(None);
    }
    pub(super) fn version(version:&Value,trigger:&Ref){
        TRACE.with_borrow(|t|if t.is_some(){INPUT.set(Some((version.clone(),trigger.clone())))});
    }
    pub(super) fn selected(arm:Arm,v:u8,i:usize,mask:Option<u16>,result:&(Vec<u8>,&str)){
        TRACE.with_borrow(|t|if let Some(f)=t {
            f(json!({"input":INPUT.take(),"arm":arm,"viewer":v,"picture":i,
                "mask":mask,"layers":result.0,"reason":result.1}));
        });
    }
}

/// Pure current-row API, including the synthetic empty-occupancy case.
/// 'usable' is the already aged projection. Never re-age a held version.
pub fn members(arm:Arm,v:u8,i:usize,row:&Row,usable:Option<u16>,reason:&'static str)->(Vec<u8>,&'static str){
    let result=select(arm,v,i,row,usable,reason);
    #[cfg(debug_assertions)]
    probe::selected(arm,v,i,usable,&result);
    result
}
fn select(arm:Arm,v:u8,i:usize,row:&Row,usable:Option<u16>,reason:&'static str)->(Vec<u8>,&'static str){
    if v==0 {
        match arm {
            Arm::Full=>return (row.layers(i).collect(),"full"),
            Arm::AllBase=>{
                let extra=enhancements(row.occupied,&row.lengths);
                return (row.layers(i).filter(|&t|t%2==1 || extra&tile(t)!=0).collect(),"allbase")
            }
            Arm::Blind if i>=3=>{
                let ids=dense(row.occupied,&row.points);
                return (row.layers(i).filter(|&t|ids&tile(t)!=0).collect(),"blind")
            }
            _=>{}
        }
    }
    let class=if v==0{Class::Slow}else{Class::Fast};
    let input=usable.filter(|_|i>=3).map(|mask|Eligible{index:i,mask});
    let s=policy::from_version(class,i,row.occupied,input,reason);
    (s.layers,s.reason)
}

fn names(i:usize,row:&Row,mask:Option<u16>,layers:&[u8],live:&Names)->(Vec<u8>,Vec<Change>){
    let wanted:Vec<_>=cyclic(i).filter(|&t|match mask{
        Some(m)=>tile(t)&m!=0 && (live.contains_key(&t)||row.occupied&tile(t)!=0),
        None=>layers.contains(&t)
    }).collect();
    let mut changes=Vec::new();
    if i!=0 { // U(0) is already requested. No same-index retry.
        for tier in cyclic(i){
            if let Some(&request)=live.get(&tier){
                if !wanted.contains(&tier){changes.push(Change::Remove{tier,request});}
            }
        }
        changes.extend(wanted.iter().filter(|t|!live.contains_key(t)).copied().map(Change::Add));
    }
    (wanted,changes)
}

#[derive(Clone)]
pub(super) struct Slice {
    refresh:usize, cutoff:u64, evidence:Value, candidate:Option<Entry>,
    mask:Option<u16>, reason:&'static str,
}
pub(super) struct Choice{
    i:usize, v:u8, arm:Arm, version:Value, trigger:Ref, slice:Slice, shadow:bool
}
pub(super) enum Site {Scheduled, Viewer, Anchor(Ref,Order), Missed}
impl Choice {
    /// Called by the actual trigger. Only the immutable projection escapes.
    pub(super) fn capture(history:&History,line:&mut Line,i:usize,site:Site,held:&mut Option<Slice>)->Result<Self>{
        let p=&history.plan;
        let arm=p.arm.ok_or("pressure has no selector")?;
        let v=history.v;
        let at=match &site {Site::Anchor(_,order)=>*order,_=>line.last};
        let shadow=matches!(site,Site::Missed);
        let (label,cut,anchor)=match site {
            Site::Scheduled=>("scheduled",if arm.ignores(v){"ignored"}else{"relay_G"},None),
            Site::Viewer=>("viewer_fifo","local_G",None),
            Site::Anchor(a,_)=>("anchor",if arm==Arm::Fresh{"F"}else{"R"},Some(a)),
            Site::Missed=>("missed_J","relay_G",None),
        };
        let r=if i<3{i}else{i-(i-3)%arm.span(v)};
        if r==i{
            let cutoff=if cut=="F"{at.at_us}else{p.due(i)};
            let (evidence,candidate)=if cut=="ignored"{(Value::Null,None)}
                else {history.slice(line,at,i,cut=="F")};
            let (mask,reason)=match candidate.as_ref(){
                _ if i<3=>(None,"startup"),
                None=>(None,"missing"),
                Some(c) if i-c.report.j>6=>(None,"stale"),
                Some(c)=>{
                    let lag=i-c.report.j;
                    let reason=if cut=="F" {
                        match lag {0=>"lag0",1=>"lag1",2=>"lag2",_ if c.order.at_us>p.due(i)=>"dated_recovery",_=>"dated"}
                    }else{"dated"};
                    (Some(c.report.mask),reason)
                }
            };
            *held=Some(Slice{refresh:i,cutoff,evidence,candidate,mask,reason});
        }
        let slice=held.as_ref().filter(|s|s.refresh==r).ok_or("refresh order")?.clone();
        let version=json!({"run":format!("{:016x}",p.run),"viewer":v,"picture":i,"version_seq":at.seq,
            "basis":if shadow{"no_anchor"}else{"actual"}});
        let trigger=line.emit(at.at_us,json!({"kind":"DecisionTrigger","version":version,"site":label,
            "order":at,"scheduled_us":p.due(i),"refresh":r,"cutoff":cut,"cutoff_us":slice.cutoff,
            "anchor":anchor,"history":slice.evidence}));
        Ok(Self{i,v,arm,version,trigger,slice,shadow})
    }
    pub(super) fn decide(self,line:&mut Line,row:&Row,live:Option<&Names>)->Result<Intent>{
        let Self{i,v,arm,slice,version,trigger,shadow}=self;
        #[cfg(debug_assertions)]
        probe::version(&version,&trigger);
        let (layers,reason)=members(arm,v,i,row,slice.mask,slice.reason);
        let (desired,changes)=match live{
            Some(e)=>{let(t,d)=names(i,row,slice.mask,&layers,e);(Some(t),d)}
            None=>(None,Vec::new())
        };
        let candidate=slice.candidate.as_ref().map(|c|c.report.j);
        // Relay commits after draining elapsed boundaries in Relay::decide.
        let decision=if shadow || live.is_none(){None}else{Some(line.stamp()?)};
        Ok(Intent{version,trigger,decision,candidate,winner:slice.mask.and(candidate),
            mask:slice.mask,occupied:row.occupied,layers,reason,desired,changes,
            candidate_ref:slice.candidate.map(|c|c.reference())})
    }
}
