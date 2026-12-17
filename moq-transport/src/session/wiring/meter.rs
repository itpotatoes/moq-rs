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
    abandoned:bool,
}
#[derive(Default)]
pub(super) struct Meter {
    i2:bool,
    reporter:Option<(u64,u64,u64)>,
    io_seq:u64,
    accept_stop:Option<u64>,
    monitor_started:bool,
    ingress:BTreeMap<u64,(usize,u64,bool)>,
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
        if class>2 || class==0 && (n>262144 || key.1>=420 || self.visual_count>=11816) ||
           class==1 && (key.2>=1260 || n!=wire::tick_len(key.2 as usize) as u64) ||
           class==2 && (key.2>=420 || n!=32) {return Err(SessionError::WrongSize);}
        if class!=2{
            if self.media_bytes+n>96*1024*1024{return Err(SessionError::TooManyRequests);}
            self.media_bytes+=n;
            self.visual_count+=usize::from(class==0);
        }
        self.jobs.insert(key,Job{class,offered:n,bound:stream,start:None,accepted:0,reset:false,claimed:false,abandoned:false});
        Ok(())
    }
    pub(super) fn poll_id(&mut self)->u64{self.poll+=1;self.poll}
    pub(super) fn bind(&mut self,key:Key,id:u64)->Result<()>{
        let job=self.jobs.get_mut(&key).ok_or(SessionError::Internal)?;
        if job.bound.is_some() || job.abandoned{return Err(SessionError::Duplicate);}
        job.bound=Some(id);
        Ok(())
    }
    pub(super) fn accepted(&mut self,key:Key,stream:u64,cursor:u64,n:u64)->Result<()> {
        let job=self.jobs.get_mut(&key).ok_or(SessionError::Internal)?;
        if job.reset || job.abandoned || job.bound!=Some(stream) || n==0 ||
            n>job.offered-job.accepted || cursor.checked_add(n).is_none() ||
            job.start.is_some_and(|a|a.checked_add(job.accepted)!=Some(cursor)){
            return Err(SessionError::WrongSize);
        }
        job.start.get_or_insert(cursor);
        job.accepted+=n;
        Ok(())
    }
    pub(super) fn abandon(&mut self,key:Key,stream:Option<u64>,reset:bool){
        if reset && stream.is_some(){
            for j in self.jobs.values_mut().filter(|j| j.bound==stream){j.reset=true;}
        }
        if let Some(j)=self.jobs.get_mut(&key){j.abandoned=true;}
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
            let writer=if j.abandoned{0}else{j.offered-j.accepted};
            let (unsent,retry)=if j.accepted==0{(0,0)}else{
                let [id,a,b,u,r]=*spans.next().ok_or(SessionError::Internal)?;
                if Some(id)!=j.bound || Some(a)!=j.start || b!=a+j.accepted || u.checked_add(r).is_none_or(|x|x>j.accepted) {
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
        let alias={
            let m=self.meter.lock().unwrap();
            if m.i2 {m.reporter.ok_or(SessionError::InvalidRequestId)?.1} else {66}
        };
        self.enqueue_object((alias,0,report.j as u64),"report",32)?;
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
        if job.abandoned || job.claimed || job.reset || job.bound.is_some() || job.offered!=n as u64 || ["visual","tick","report"][job.class]!=class {
            return Err(SessionError::WrongSize);
        }
        job.claimed=true;
        job.bound=stream;
        Ok(())
    }
    pub(super) fn offer(&self,key:Key,class:&str,n:usize,stream:Option<u64>)->Result<()>{
        // Source visuals have no relay gate. Stamp before taking the meter,
        // which is also used under the dynamic relay's order lock.
        let order=if class=="visual" && self.i2.get().is_some() && (!self.relay || self.i2_count()==120){
            self.control_order()?
        }else{None};
        let mut meter=self.meter.lock().unwrap();
        let kind=match class{"visual"=>0,"tick"=>1,"report"=>2,_=>return Err(SessionError::RoleViolation)};
        meter.register(key,kind,n as u64,stream)?;
        let mut row=json!({"kind":"offer","job":key,"class":class,"n":n,"stream":stream});
        if let Some(order)=order{row["order"]=json!(order);}
        self.event(row);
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
            if !j.claimed && !j.abandoned && j.offered>j.accepted && alias.is_none_or(|a|a==key.0){
                let remaining=j.offered-j.accepted;
                j.abandoned=true;
                self.event(json!({"kind":"abandon","job":key,"bytes":remaining}));
            }
        }
    }
    /// Called by the connection owner. The inventory grid extends backwards
    /// from D in whole 10 ms slots through setup. Never backfill a missed bin.
    pub async fn monitor(&self)->Result<()>{
        let aligned=|at:u64|self.drain.saturating_sub((self.drain.saturating_sub(at)/10000)*10000);
        let mut slot=aligned(self.now());
        if self.i2_meter(){return Err(SessionError::RoleViolation);}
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
    /// Keep this handle outside the session child set. Send actual terminal
    /// time after endpoint close and await the join before runtime teardown.
    pub fn start_i2_monitor(self:&Arc<Self>,established:u64)
        ->Result<(tokio::sync::oneshot::Sender<u64>,tokio::task::JoinHandle<Result<()>>)>{
        let mut m=self.meter.lock().unwrap();
        if !m.i2 || m.monitor_started || established<self.since || established>self.now(){
            return Err(SessionError::RoleViolation);
        }
        m.monitor_started=true;
        let link=self.clone();
        let (tx,rx)=tokio::sync::oneshot::channel();
        let join=spawn_monitor(async move{
            link.event(json!({"kind":"i2_monitor_start","established":established}));
            let stop=monitor_grid(established,link.drain,rx,||link.now(),|slot,fence,wake|link.sample_at(slot,fence,wake),
                |first,count|link.event(json!({"kind":"skipped_samples","first":first,"count":count}))).await?;
            link.event(json!({"kind":"i2_monitor_end","terminal":stop}));
            Ok(())
        })?;
        Ok((tx,join))
    }
    /// One t0-aligned slot, or an additional inventory fence explicitly labelled by the caller.
    pub fn sample(&self,scheduled:u64,fence:bool)->Result<()>{
        self.sample_at(scheduled,fence,self.now())
    }
    fn sample_at(&self,scheduled:u64,fence:bool,wake:u64)->Result<()>{
        let connection=self.native()?;
        let mut meter=self.meter.lock().unwrap();
        let locked=self.now();
        let (stats,spans,rows,lost,observed,stamp)=raw::ConnectionStats::i1_sample_at(self.observer.clock,meter.ranges(),||raw::Connection::stats(connection));
        let actual=stamp.ok_or(SessionError::Internal)?;
        self.emit_sample(&mut meter,scheduled,fence,actual,stats,spans,rows,lost,observed,[wake,locked])
    }

    fn emit_sample(&self,meter:&mut Meter,scheduled:u64,fence:bool,actual:u64,
        stats:raw::ConnectionStats,spans:Vec<[u64;5]>,rows:Vec<[u64;8]>,lost:u64,observed:[u64;8],timing:[u64;2])->Result<()>{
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
        if meter.i2 {
            for chunk in rows.chunks(6) {
                self.event(json!({"kind":"i2_branches","first":meter.branch+1,
                    "actual":actual,"data":crate::i1::record::packed(chunk)}));
                meter.branch+=chunk.len() as u64;
            }
        }else{
            for row in rows {
                meter.branch+=1;
                self.event(json!({"kind":"quinn_branch","seq":meter.branch,"event":row}));
            }
        }
        // Positive range deltas only. The summary closes this ordered set.
        let mut ranges=0;
        if meter.i2 {
            let active:Vec<_>=spans.into_iter().filter(|s|s[3]+s[4]>0).collect();
            ranges=active.len();
            for part in active.chunks(10){
                self.event(json!({"kind":"i2_pending","actual":actual,"data":crate::i1::record::packed(part)}));
            }
        }else{
            for span in spans.iter().filter(|s|s[3]+s[4]>0){
                self.event(json!({"kind":"pending_range","actual":actual,"span":span}));
                ranges+=1;
            }
        }
        if meter.i2 {
            self.event(json!({"kind":"i2_counters","actual":actual,"last":meter.branch,
                "data":crate::i1::record::packed(&[cumulative,delta])}));
            self.event(json!({"kind":"i2_stats","ranges":ranges,"scheduled":scheduled,"actual":actual,
                "inventory":fence,"a6":stats.a6,"flight":observed[7],"cwnd":stats.path.cwnd,
                "rtt_us":stats.path.rtt.as_micros() as u64,"pending":pending,"lost":lost,
                "duplicate":duplicate,"missed":missed,"in_bin":actual>=scheduled && actual-scheduled<10000}));
        }else{
        self.event(json!({"kind":"stats","ranges":ranges,"scheduled":scheduled,"actual":actual,"inventory":fence,
            "cumulative":cumulative,"delta":delta,"a6":stats.a6,"flight":observed[7],
            "cwnd":stats.path.cwnd,"rtt_us":stats.path.rtt.as_micros() as u64,"pending":pending,
            "lost":lost,"duplicate":duplicate,"missed":missed,
            "in_bin":actual>=scheduled && actual-scheduled<10000}));
        }
        let mut interval=json!({"kind":"writer_interval","scheduled":scheduled,"actual":actual,
            "classes":std::mem::take(&mut meter.traffic)});
        if meter.i2 {
            // Offsets from the original due time. Keep Quinn's under-lock
            // timestamp as the sole sample instant for bin membership.
            interval["elapsed_us"]=json!([timing[0]-scheduled,timing[1]-scheduled,self.now()-scheduled]);
        }
        self.event(interval);
        check_sample(&stats.a6,lost)
    }
}
fn spawn_monitor(work:impl std::future::Future<Output=Result<()>>+Send+'static)
    ->Result<tokio::task::JoinHandle<Result<()>>>{
    // The current-thread fixture executors advance a thread-local clock.
    // Production roles have two workers and need an independent timer.
    if tokio::runtime::Handle::current().runtime_flavor()==tokio::runtime::RuntimeFlavor::CurrentThread {
        return Ok(tokio::spawn(work));
    }
    let timer=tokio::runtime::Builder::new_current_thread().enable_time().build()
        .map_err(|_|SessionError::Internal)?;
    let (lifetime,done)=tokio::sync::oneshot::channel::<()>();
    // Return the actual abortable task. The blocking pool only drives its
    // timer until completion, panic or cancellation drops the sender.
    let monitor=timer.spawn(async move{
        let _lifetime=lifetime;
        work.await
    });
    tokio::task::spawn_blocking(move || { let _=timer.block_on(done); });
    Ok(monitor)
}

async fn monitor_grid(start:u64,epoch:u64,mut stop:tokio::sync::oneshot::Receiver<u64>,
    clock:impl Fn()->u64,mut sample:impl FnMut(u64,bool,u64)->Result<()>,
    mut skip:impl FnMut(u64,u64))->Result<u64>{
    const GRID:u64=10000;
    let mut slot=start+(epoch%GRID+GRID-start%GRID)%GRID;
    loop {
        let delay=slot.saturating_sub(clock());
        #[cfg(all(debug_assertions,feature="i2-offline"))]
        if delay!=0 && super::offline::active() && stop.is_empty(){
            tokio::task::yield_now().await;
            continue;
        }
        let terminal=tokio::select!{
            biased;
            result=&mut stop=>Some(result.map_err(|_|SessionError::Internal)?),
            _=tokio::time::sleep(std::time::Duration::from_micros(delay)),if delay!=0=>None,
            _=std::future::ready(()),if delay==0=>None,
        };
        let now=clock();
        let mut sample=|slot,fence|sample(slot,fence,now);
        let edge=terminal.unwrap_or(now);
        if edge<start || edge>now{return Err(SessionError::Internal);}
        if slot<=edge {
            let missed=(edge-slot)/GRID;
            if missed!=0 {skip(slot,missed);slot+=missed*GRID;}
            sample(slot,false)?;
            slot+=GRID;
        }
        if let Some(end)=terminal {
            sample(end,true)?;
            return Ok(end);
        }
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

// Arm before establish. W3 supplies the verified PUBLISH request and actual
// alias separately, after OK. A numeric alias alone is never a binding.
impl Link {
    pub fn enable_i2_meter(&self)->Result<()> {
        let mut m=self.meter.lock().unwrap();
        if m.i2 || self.native.get().is_some() || !m.jobs.is_empty(){return Err(SessionError::Duplicate);}
        m.i2=true;
        self.event(json!({"kind":"i2_arm","since":self.since,"drain":self.drain}));
        Ok(())
    }

    pub(in crate::session) fn i2_meter(&self)->bool {self.meter.lock().unwrap().i2}

    pub fn bind_i2_report(&self,request:u64,alias:u64,inc:u64)->Result<()> {
        let mut m=self.meter.lock().unwrap();
        if !m.i2 || self.relay || self.viewer.is_none() || inc==0 || m.reporter.is_some() ||
            !(request==66 || self.viewer==Some(0) && request==18) {
            return Err(SessionError::InvalidRequestId);
        }
        m.reporter=Some((request,alias,inc));
        self.event(json!({"kind":"i2_report_binding","request":request,"alias":alias,"inc":inc}));
        Ok(())
    }

    /// Stamp when the accept loop stops, before waiting for any readers.
    /// W5 must independently resolve an irreversible connection terminal.
    pub fn i2_accept_stop(&self,at:u64,cause:&str)->Result<()> {
        let mut m=self.meter.lock().unwrap();
        if !m.i2 || m.accept_stop.is_some() || at<self.since || at>self.now() ||
            !matches!(cause,"drain"|"closed"|"error"|"cancelled"){
            return Err(SessionError::RoleViolation);
        }
        m.accept_stop=Some(at);
        self.event(json!({"kind":"i2_accept_stop","actual":at,"cause":cause,"closed_observed":cause=="closed"}));
        Ok(())
    }

    /// W3 calls accept before spawning, then abort on cancellation without a
    /// read return. read/eof/reset are emitted at Reader::acquire itself.
    pub fn i2_raw(&self,id:u64,action:&str,at:u64,cursor:usize,n:usize,result:&str)->Result<()> {
        let mut m=self.meter.lock().unwrap();
        if !m.i2{return Ok(());}
        if id%4!=if self.relay{2}else{3} || at<self.since || at>self.now() {
            return Err(SessionError::RoleViolation);
        }
        if !matches!((action,result),("accept"|"read","ok")|("eof","fin")|("reset","drain"|"withdrawal")|
            ("abort","cancel"|"read_error"|"drain")) {return Err(SessionError::WrongSize);}
        if action=="accept"{
            if m.accept_stop.is_some(){return Err(SessionError::RoleViolation);}
            if cursor!=0 || n!=0 || m.ingress.len()>=16384 || m.ingress.contains_key(&id) {
                return Err(SessionError::Duplicate);
            }
            m.ingress.insert(id,(0,at,false));
        }else{
            let r=m.ingress.get_mut(&id).ok_or(SessionError::InvalidRequestId)?;
            if r.2 || r.0!=cursor || at<r.1 || !matches!(action,"read"|"eof"|"reset"|"abort") ||
                (action=="read")!=(n>0) {return Err(SessionError::WrongSize);}
            *r=(cursor.checked_add(n).ok_or(SessionError::WrongSize)?,at,action!="read");
        }
        m.io_seq+=1;
        self.event(json!({"kind":"i2_raw","io_seq":m.io_seq,"stream":id,"action":action,
            "actual":at,"cursor":cursor,"length":n,"result":result}));
        Ok(())
    }

    pub fn i2_ingress_end(&self)->Result<()> {
        let m=self.meter.lock().unwrap();
        let open=m.ingress.values().filter(|r|!r.2).count();
        self.event(json!({"kind":"i2_ingress_end","streams":m.ingress.len(),"attempted":m.io_seq,
            "open":open,"through":self.now()}));
        if !m.i2 || open!=0 || m.accept_stop.is_none(){return Err(SessionError::Internal);}
        Ok(())
    }
}

#[cfg(test)]
mod w4 {
    use super::*;
    fn client(v:u8)->Arc<Link>{
        let l=Observer::new(1,||100,Arc::new(|_|{})).link(false,Some(v),"127.0.0.1:47801".parse().unwrap(),90).unwrap();
        l.enable_i2_meter().unwrap();
        l
    }
    #[test]
    fn reporter(){
        for (v,p) in [(0,18),(0,66),(1,66),(2,66)] {
            let l=client(v);
            let r=crate::i1::Report{run:1,viewer:v,j:0,mask:7,sample_us:10,generation_us:11,read_us:0};
            assert!(l.enqueue_report(r).is_err());
            if v!=0 {assert!(l.bind_i2_report(18,45,1).is_err());}
            l.bind_i2_report(p,45,7).unwrap();
            assert!(l.bind_i2_report(p,45,8).is_err());
            assert!(l.enqueue_report(r).is_ok());
            assert!(l.meter.lock().unwrap().jobs.contains_key(&(45,0,0)));
        }
    }
    #[test]
    fn raw(){
        let l=client(0);
        assert!(l.i2_raw(3,"read",100,0,1,"ok").is_err());
        let active=client(1);
        active.i2_raw(3,"accept",100,0,0,"ok").unwrap();
        active.i2_accept_stop(100,"closed").unwrap();
        assert!(active.i2_ingress_end().is_err());
        l.i2_raw(3,"accept",100,0,0,"ok").unwrap();
        assert!(l.i2_ingress_end().is_err());
        assert!(l.i2_raw(3,"read",100,0,1,"read_error").is_err());
        l.i2_raw(3,"read",100,0,1,"ok").unwrap();
        assert!(l.i2_raw(3,"read",100,0,1,"ok").is_err());
        l.i2_raw(3,"abort",100,1,0,"cancel").unwrap();
        assert!(l.i2_raw(3,"read",100,1,1,"ok").is_err());
        assert_eq!(l.meter.lock().unwrap().io_seq,3);
        assert!(l.i2_ingress_end().is_err());
        l.i2_accept_stop(100,"drain").unwrap();
        assert!(l.i2_accept_stop(100,"closed").is_err());
        assert!(l.i2_raw(7,"accept",100,0,0,"ok").is_err());
        assert!(l.i2_ingress_end().is_ok());
    }
    #[test]
    fn batches(){
        let log=Arc::new(Mutex::new(Vec::new()));
        let data=log.clone();
        let l=Observer::new(1,||100,Arc::new(move|v|data.lock().unwrap().push(v)))
            .link(false,Some(0),"127.0.0.1:47801".parse().unwrap(),90).unwrap();
        l.enable_i2_meter().unwrap();
        let mut m=l.meter.lock().unwrap();
        assert!(m.i2);
        let mut stats=raw::ConnectionStats::default();
        stats.a6=[16384,16384,16384,16384,7,42];
        stats.udp_rx.bytes=59;
        for n in 0..11{
            m.register((2,n,0),0,5,Some(3)).unwrap();
            m.accepted((2,n,0),3,n*5,5).unwrap();
        }
        let mut spans=m.ranges();
        for s in &mut spans{s[3]=4;}
        m.traffic[0]=[11,1,55];
        l.emit_sample(&mut m,90,true,100,stats,spans,vec![[4;8];7],0,[0;8],[93,98]).unwrap();
        let r=log.lock().unwrap();
        assert_eq!(r.len(),8);
        assert_eq!(r[1]["data"].as_str().unwrap().len(),768);
        assert_eq!(r[2]["first"],7);
        assert_eq!(r[3]["data"].as_str().unwrap().len(),800);
        assert_eq!(r[4]["kind"],"i2_pending");
        assert_eq!(r[5]["last"],7);
        assert_eq!(&r[5]["data"].as_str().unwrap()[144..146],"3b");
        assert_eq!(r[6]["a6"][5],42);
        assert_eq!(r[6]["pending"][0][1],44);
        assert_eq!(r[7]["classes"][0][2],55);
        assert_eq!(r[7]["elapsed_us"],json!([3,8,10]),"missing wake, lock, completion");
        assert_eq!(m.traffic,[[0;3];3]);
    }
    #[tokio::test(flavor="multi_thread",worker_threads=2)]
    async fn blocked_executor_grid(){
        use std::{sync::{atomic::{AtomicU64,Ordering::SeqCst},mpsc},time::Duration};
        const D:u64=100_000;
        let (ready,blocked)=mpsc::channel();
        let mut release:Vec<mpsc::Sender<()>>=Vec::new();
        let mut workers=Vec::new();
        for _ in 0..2 {
            let (tx,rx)=mpsc::channel();
            release.push(tx);
            let ready=ready.clone();
            workers.push(tokio::spawn(async move{
                ready.send(()).unwrap();
                let _=rx.recv_timeout(Duration::from_secs(10));
            }));
        }
        for _ in 0..2 { blocked.recv_timeout(Duration::from_secs(2)).unwrap(); }
        // Advance the virtual clock one slot at a time. A timeout is only
        // a deadlock guard, never a wider acceptance interval.
        let now=Arc::new(AtomicU64::new(D-20_000));
        let at=now.clone();
        let (sent,seen)=mpsc::channel();
        let (stop,rx)=tokio::sync::oneshot::channel();
        let monitor=spawn_monitor(async move{
            monitor_grid(D-20_000,D,rx,||at.load(SeqCst),|slot,fence,wake|{
                sent.send((slot,fence,wake)).unwrap();
                Ok(())
            },|_,_|panic!("skipped grid")).await?;
            Ok(())
        }).unwrap();
        for slot in (D-20_000..=D+20_000).step_by(10_000) {
            now.store(slot,SeqCst);
            assert_eq!(seen.recv_timeout(Duration::from_secs(2)).ok(),Some((slot,false,slot)),
                "monitor stalled behind synchronous work");
        }
        stop.send(D+20_000).unwrap();
        assert_eq!(seen.recv_timeout(Duration::from_secs(2)).unwrap(),(D+20_000,true,D+20_000));
        drop(release);
        for task in workers { task.await.unwrap(); }
        monitor.await.unwrap().unwrap();
    }
    #[tokio::test(flavor="multi_thread",worker_threads=2)]
    async fn abort_started_monitor(){
        let (ready,started)=tokio::sync::oneshot::channel();
        let (stop,rx)=tokio::sync::oneshot::channel::<()>();
        let mut monitor=spawn_monitor(async move{
            ready.send(()).unwrap();
            let _=rx.await;
            Ok(())
        }).unwrap();
        started.await.unwrap();
        monitor.abort();
        let joined=tokio::time::timeout(std::time::Duration::from_secs(1),&mut monitor).await;
        drop(stop);
        assert!(matches!(joined,Ok(Err(e)) if e.is_cancelled()),"started monitor must be abortable");
    }
    #[tokio::test]
    async fn shutdown(){
        for end in [20100,40051]{
            let (tx,rx)=tokio::sync::oneshot::channel();
            let mut signal=Some(tx);
            let clock=std::cell::Cell::new(10050);
            let mut rows=Vec::new();
            let mut missed=Vec::new();
            let result=monitor_grid(9999,20050,rx,||clock.get(),|slot,fence,_|{
                rows.push((slot,fence));
                if let Some(sender)=signal.take(){clock.set(end);sender.send(end).unwrap();}
                Ok(())
            },|a,b|missed.push((a,b))).await.unwrap();
            assert_eq!(result,end);
            assert_eq!(rows,[(10050,false),(end/10000*10000+50,false),(end,true)]);
            assert_eq!(missed,if end>30000{vec![(20050,2)]}else{vec![]});
        }
        let l=client(0);
        let (stop,join)=l.start_i2_monitor(100).unwrap();
        assert!(l.start_i2_monitor(100).is_err());
        drop(stop);
        assert!(join.await.unwrap().is_err());
    }
    #[test]
    fn suffix(){
        let l=client(0);
        let k=(5,7,0);
        l.enqueue_object(k,"visual",100).unwrap();
        l.cancel_queued(Some(5));
        assert!(l.begin_output(k,"visual",100,None).is_err());
        let mut m=l.meter.lock().unwrap();
        assert_eq!(m.jobs[&k].offered,100);
        assert_eq!(m.pending(&[]).unwrap()[0],[0;5]);
        let k=(7,8,0);
        m.register(k,0,100,Some(3)).unwrap();
        assert!(m.accepted(k,3,u64::MAX,1).is_err());
        m.accepted(k,3,10,50).unwrap();
        assert!(m.pending(&[[3,10,60,u64::MAX,2]]).is_err());
        m.abandon(k,None,false);
        assert_eq!(m.pending(&[[3,10,60,12,8]]).unwrap()[0],[0,12,8,20,1]);
        assert!(m.accepted(k,3,60,1).is_err());
    }
}

impl Link {
    // A parser return or a dropped future may leave a live read boundary.
    // Read errors already recorded by the reader must never be counted twice.
    pub(super) fn abort_unfinished(&self,id:u64,reason:&str)->Result<()> {
        let state=self.meter.lock().unwrap().ingress.get(&id).copied();
        if let Some((cursor,_,false))=state{
            self.i2_raw(id,"abort",self.now(),cursor,0,reason)?;
        }
        Ok(())
    }
}
