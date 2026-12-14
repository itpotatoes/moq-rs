//! Serialize application cursors with the synchronous Quinn stats read.
//! A submission may remain pending inside Quinn after a successful FIN.
use super::*;

type Key = (u64,u64,u64);

#[derive(Debug,Default,Clone,serde::Serialize)]
pub(super) struct PollTotals{
    first:Option<[u64;3]>,last:Option<[u64;3]>,
    calls:u64,positive:u64,pending:u64,errors:u64,bytes:u64,wait_us:u64,
    start_wait:Option<u64>,crossings:u64,
}
impl PollTotals{
    pub fn empty(&self)->bool{self.calls==0}
    pub fn add(&mut self,id:u64,start:u64,end:u64,n:u64,state:&str,drain:u64){
        let stamps=[id,start,end];
        self.first.get_or_insert(stamps);
        self.last=Some(stamps);
        self.calls+=1;
        self.bytes+=n;
        self.positive+=u64::from(n>0);
        self.errors+=u64::from(state=="error");
        self.crossings+=u64::from(start<=drain && end>drain);
        if state=="pending"{
            self.start_wait.get_or_insert(end);
            self.pending+=1;
        }else{self.settle(end);}
    }
    pub fn settle(&mut self,end:u64){
        if let Some(start)=self.start_wait.take(){self.wait_us+=end.saturating_sub(start);}
    }
}
#[derive(Debug)]
struct Job {
    class:usize,
    offered:u64,
    bound:Option<u64>,
    start:Option<u64>,
    accepted:u64,
    reset:bool,
    claimed:bool,
}
#[derive(Default)]
pub(super) struct Meter {
    jobs:BTreeMap<Key,Job>,
    media_bytes:u64,visual_count:usize,
    poll:u64,
    prior:[u64;16],
    branch:u64,
    sample:Option<u64>,
    pub(super) traffic:[[u64;3];3],
}

impl Meter {
    fn register(&mut self,key:Key,class:usize,n:u64,stream:Option<u64>)->Result<()> {
        if self.jobs.len()>=13496 || self.jobs.contains_key(&key) || n==0 {
            return Err(SessionError::TooManyRequests);
        }
        if class==0 && (n>262144 || key.1>=420 || self.visual_count>=11816) ||
           class==1 && (key.2>=1260 || n!=wire::tick_len(key.2 as usize) as u64) ||
           class==2 && (key.2>=420 || n!=32) {return Err(SessionError::WrongSize);}
        if class!=2{
            if self.media_bytes+n>96*1024*1024{return Err(SessionError::TooManyRequests);}
            self.media_bytes+=n;
            self.visual_count+=usize::from(class==0);
        }
        self.jobs.insert(key,Job{class,offered:n,bound:stream,start:None,accepted:0,reset:false,claimed:false});
        Ok(())
    }
    pub(super) fn poll_id(&mut self)->u64{self.poll+=1;self.poll}
    pub(super) fn bind(&mut self,key:Key,id:u64)->Result<()>{
        let job=self.jobs.get_mut(&key).ok_or(SessionError::Internal)?;
        if job.bound.replace(id).is_some(){return Err(SessionError::Duplicate);}
        Ok(())
    }
    pub(super) fn accepted(&mut self,key:Key,stream:u64,cursor:u64,n:u64)->Result<()> {
        let job=self.jobs.get_mut(&key).ok_or(SessionError::Internal)?;
        if job.reset || job.bound!=Some(stream) || job.accepted+n>job.offered ||
            *job.start.get_or_insert(cursor)+job.accepted!=cursor{return Err(SessionError::WrongSize);}
        job.accepted+=n;
        Ok(())
    }
    pub(super) fn abandon(&mut self,key:Key,stream:Option<u64>,reset:bool){
        if reset && stream.is_some(){
            for j in self.jobs.values_mut().filter(|j| j.bound==stream){j.reset=true;}
        }
        if let Some(j)=self.jobs.get_mut(&key){j.offered=j.accepted;}
    }
    fn ranges(&self)->Vec<[u64;5]>{
        self.jobs.values().filter(|j|!j.reset && j.accepted>0).map(|j|{
            let a=j.start.unwrap();
            [j.bound.unwrap(),a,a+j.accepted,0,0]
        }).collect()
    }
    pub(super) fn pending(&self,spans:&[[u64;5]])->Result<[[u64;5];3]>{
        let mut pending=[[0;5];3];
        let mut spans=spans.iter();
        for j in self.jobs.values().filter(|j|!j.reset){
            let p=&mut pending[j.class];
            let writer=j.offered-j.accepted;
            let (unsent,retry)=if j.accepted==0{(0,0)}else{
                let [id,a,b,u,r]=*spans.next().ok_or(SessionError::Internal)?;
                if Some(id)!=j.bound || Some(a)!=j.start || b!=a+j.accepted || u+r>j.accepted {
                    return Err(SessionError::Internal);
                }
                (u,r)
            };
            p[0]+=writer;p[1]+=unsent;p[2]+=retry;
            p[3]+=writer+unsent+retry;
            p[4]+=u64::from(writer+unsent+retry>0);
        }
        if spans.next().is_some(){return Err(SessionError::Internal);}
        Ok(pending)
    }
}
impl Link {
    /// Record only timing at the sender. Masks stay in the private report record.
    pub fn enqueue_report(&self,report:crate::i1::Report)->Result<[u8;32]>{
        if self.relay || self.viewer!=Some(report.viewer) || report.run!=self.observer.run ||
           report.generation_us<report.sample_us || report.generation_us>self.now(){
            return Err(SessionError::RoleViolation);
        }
        self.event(json!({"kind":"report_sample","ordinal":report.j,"sample":report.sample_us,
            "generation":report.generation_us}));
        self.enqueue_object((66,0,report.j as u64),"report",32)?;
        Ok(report.encode())
    }
    /// Register at producer enqueue, before making the object visible to a track reader.
    pub fn enqueue_object(&self,key:Key,class:&str,n:usize)->Result<()>{
        self.offer(key,class,n,None)?;
        if !self.relay || self.viewer.is_some() && self.gate.get().is_none(){
            self.event(json!({"kind":"generator","job":key,"skipped":false}));
        }
        Ok(())
    }
    pub(super) fn begin_output(&self,key:Key,class:&str,n:usize,stream:Option<u64>)->Result<()>{
        let mut meter=self.meter.lock().unwrap();
        let job=meter.jobs.get_mut(&key).ok_or(SessionError::InvalidRequestId)?;
        if job.claimed || job.reset || job.bound.is_some() || job.offered!=n as u64 || ["visual","tick","report"][job.class]!=class {
            return Err(SessionError::WrongSize);
        }
        job.claimed=true;
        job.bound=stream;
        Ok(())
    }
    pub(super) fn offer(&self,key:Key,class:&str,n:usize,stream:Option<u64>)->Result<()>{
        let mut meter=self.meter.lock().unwrap();
        let kind=match class{"visual"=>0,"tick"=>1,"report"=>2,_=>return Err(SessionError::RoleViolation)};
        meter.register(key,kind,n as u64,stream)?;
        self.event(json!({"kind":"offer","job":key,"class":class,"n":n,"stream":stream}));
        Ok(())
    }
    /// Recover the generation ledger when a producer fails before close.
    /// A registered offer already has a generator row even if publication failed.
    pub fn skipped(&self,key:(u64,u64,u64)) {
        if !self.meter.lock().unwrap().jobs.contains_key(&key) {
            self.event(json!({"kind":"generator","job":key,"skipped":true,"terminal":"drain_stop"}));
        }
    }
    /// Transfer and cancellation share the meter lock. Claimed jobs belong to Output.
    pub(crate) fn cancel_queued(&self,alias:Option<u64>){
        let mut meter=self.meter.lock().unwrap();
        for (&key,j) in &mut meter.jobs{
            if !j.claimed && j.offered>j.accepted && alias.is_none_or(|a|a==key.0){
                let remaining=j.offered-j.accepted;
                j.offered=j.accepted;
                self.event(json!({"kind":"abandon","job":key,"bytes":remaining}));
            }
        }
    }
    /// Called by the connection owner. The inventory grid extends backwards
    /// from D in whole 10 ms slots through setup. Never backfill a missed bin.
    pub(super) async fn monitor(&self)->Result<()>{
        let aligned=|at:u64|self.drain.saturating_sub((self.drain.saturating_sub(at)/10000)*10000);
        let mut slot=aligned(self.now());
        while slot<=self.drain{
            let now=self.now();
            if now<slot{
                tokio::time::sleep(std::time::Duration::from_micros(slot-now)).await;
                continue;
            }
            if now>self.drain{
                self.sample(self.drain,true)?;
                break;
            }
            if now-slot>=10000{
                let skipped=(now-slot)/10000;
                self.event(json!({"kind":"skipped_samples","first":slot,"count":skipped}));
                slot+=skipped*10000;
            }
            self.sample(slot,slot==self.drain)?;
            slot+=10000;
        }
        std::future::pending().await
    }
    /// One t0-aligned slot, or an additional inventory fence explicitly labelled by the caller.
    pub fn sample(&self,scheduled:u64,fence:bool)->Result<()>{
        let connection=self.native()?;
        let mut meter=self.meter.lock().unwrap();
        let (stats,spans,rows,lost,observed,stamp)=raw::ConnectionStats::i1_sample_at(self.observer.clock,meter.ranges(),||raw::Connection::stats(connection));
        let actual=stamp.ok_or(SessionError::Internal)?;
        let pending=meter.pending(&spans)?;
        let duplicate=!fence && meter.sample.is_some_and(|prev|scheduled<=prev);
        let missed=if fence{0}else{meter.sample.map_or(0,|prev|scheduled.saturating_sub(prev)/10000).saturating_sub(1)};
        if !fence{meter.sample=Some(scheduled);}
        let mut cumulative=[0;16];
        cumulative[..7].copy_from_slice(&observed[..7]);
        cumulative[7..].copy_from_slice(&[stats.udp_tx.bytes,stats.udp_tx.datagrams,stats.udp_rx.bytes,
            stats.udp_rx.datagrams,stats.path.lost_packets,stats.path.lost_bytes,stats.frame_tx.data_blocked,
            stats.frame_tx.stream_data_blocked,stats.frame_tx.ping]);
        let mut delta=[0;16];
        for i in 0..16{
            delta[i]=cumulative[i].checked_sub(meter.prior[i]).ok_or(SessionError::Internal)?;
        }
        meter.prior=cumulative;
        for row in rows {
            meter.branch+=1;
            self.event(json!({"kind":"quinn_branch","seq":meter.branch,"event":row}));
        }
        // Positive range deltas only. The summary closes this ordered set.
        let mut ranges=0;
        for span in spans.iter().filter(|s|s[3]+s[4]>0){
            self.event(json!({"kind":"pending_range","actual":actual,"span":span}));
            ranges+=1;
        }
        self.event(json!({"kind":"stats","ranges":ranges,"scheduled":scheduled,"actual":actual,"inventory":fence,
            "cumulative":cumulative,"delta":delta,"a6":stats.a6,"flight":observed[7],
            "cwnd":stats.path.cwnd,"rtt_us":stats.path.rtt.as_micros() as u64,"pending":pending,
            "lost":lost,"duplicate":duplicate,"missed":missed,
            "in_bin":actual>=scheduled && actual-scheduled<10000}));
        self.event(json!({"kind":"writer_interval","scheduled":scheduled,"actual":actual,
            "classes":std::mem::take(&mut meter.traffic)}));
        check_sample(&stats.a6,lost)
    }
}
fn check_sample(grants:&[u64],lost:u64)->Result<()>{
    if grants[..4]!=[16384;4] || lost>0{return Err(SessionError::RoleViolation);}
    Ok(())
}
#[test]
fn installed_grant_in_each_direction(){
    for i in 0..4{
        let mut a=[16384;4];
        a[i]=16383;
        assert!(check_sample(&a,0).is_err());
    }
    assert!(check_sample(&[16384;4],1).is_err());
    check_sample(&[16384;4],0).unwrap();
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn aggregate_logical_budget(){
        let mut m=Meter::default();
        for i in 0..384{m.register((2,i,0),0,262144,None).unwrap();}
        assert!(m.register((2,384,0),0,33,None).is_err());
    }
    #[test]
    fn offer_partial_handoff_queued_ack_fin_and_reset(){
        let mut meter=Meter::default();
        let key=(4,7,0);
        meter.register(key,0,1000,None).unwrap();
        assert_eq!(meter.pending(&[]).unwrap()[0],[1000,0,0,1000,1]);
        meter.bind(key,6).unwrap();
        assert!(meter.accepted(key,10,19,500).is_err());
        meter.accepted(key,6,19,500).unwrap();
        assert!(meter.accepted(key,6,520,500).is_err());
        assert_eq!(meter.ranges(),vec![[6,19,519,0,0]]);
        assert_eq!(meter.pending(&[[6,19,519,300,100]]).unwrap()[0],[500,300,100,900,1]);
        meter.accepted(key,6,519,500).unwrap();
        assert_eq!(meter.pending(&[[6,19,1019,100,130]]).unwrap()[0],[0,100,130,230,1]);
        assert_eq!(meter.pending(&meter.ranges()).unwrap()[0],[0;5]);
        meter.abandon(key,Some(6),true);
        assert_eq!(meter.pending(&[]).unwrap()[0],[0;5]);
    }
    #[test]
    fn waits_and_crossings_are_exact(){
        let mut totals=PollTotals::default();
        totals.add(1,10,11,0,"pending",30);
        totals.add(2,20,20,0,"pending",30);
        totals.add(3,30,31,5,"positive",30);
        assert_eq!((totals.pending,totals.bytes,totals.crossings,totals.wait_us),(2,5,1,20));
        assert_eq!(totals.first,Some([1,10,11]));
        assert_eq!(totals.last,Some([3,30,31]));
        totals.add(4,35,36,0,"pending",40);
        totals.settle(38);
        assert_eq!(totals.wait_us,22);
    }
    #[test]
    fn real_send_buffer_and_branch_counters(){
        let (c,range)=raw::ConnectionStats::i1_probe(&[0,1,2,4,7,8,16],1019,919,29,
            &[(19,119),(69,169)],&[(99,109)],(19,1019));
        assert_eq!(c,[2,2,2,1,1,1,6,0]);
        assert_eq!(range,(100,130));
        let (_,fin)=raw::ConnectionStats::i1_probe(&[],700,700,700,&[(0,700)],&[],(0,700));
        assert_eq!(fin,(0,0));
    }
    #[test]
    fn zero_limits_independent_and_joint(){
        for mask in 0..8{
            let causes=|live|raw::ConnectionStats::i1_causes(live,mask&1!=0,mask&2!=0,mask&4!=0);
            assert_eq!(causes(true),mask);
            assert_eq!(causes(false),0);
        }
    }
}
