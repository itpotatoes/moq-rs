//! A1 uses the upstream W4 meter and the actual tick reader, independent
//! of the viewer decision log. W5 must still verify both sealed streams.
use super::*;

#[derive(Default)]
pub(super) struct Prefix {
    session:Option<u64>,
    established:bool,
    reader:bool,
    raw:u64,
    ticks:u64,
    next:Option<u64>,
    through:Option<u64>,
    broken:bool,
}
impl Prefix {
    fn observe(&mut self,t0:u64,row:&Value)->Option<()>{
        let kind=row["kind"].as_str()?;
        if kind=="Validation"{
            let r=&row["receipt"];
            if r["work"]["job"][0]!=1{return Some(())}
            if !self.reader || self.session!=r["work"]["session"].as_u64() ||
                r["work"]["job"][2]!=self.ticks || row["valid"]!=true ||
                r["complete_us"].as_u64()?>row["validated_us"].as_u64()? {return None;}
            self.ticks+=1;
            return Some(())
        }
        if row["connection"]!=0{return Some(())}
        let s=row["session"].as_u64()?;
        if kind=="i2_arm"{
            if self.session.is_some() || row["since"].as_u64()?>t0{return None;}
            self.session=Some(s);
            return Some(())
        }
        if self.session!=Some(s){return None;}
        match kind{
            "i2_monitor_start"=>{
                let start=row["established"].as_u64()?;
                if self.established || start>t0{return None;}
                self.established=true;
                self.next=Some(t0-(t0-start)/10_000*10_000);
            }
            "AnchorReader"=>{
                if self.reader || row["active"]!=true || row["at"].as_u64()?>t0{return None;}
                self.reader=true;
            }
            "i2_raw"=>{
                if row["io_seq"]!=self.raw+1 || row["actual"].as_u64()?>row["at"].as_u64()? ||
                   row["action"]=="abort" {return None;}
                self.raw+=1;
            }
            "i2_stats"=>{
                if row["inventory"]==true{return Some(())}
                let scheduled=row["scheduled"].as_u64()?;
                let actual=row["actual"].as_u64()?;
                if Some(scheduled)!=self.next || actual<scheduled || actual-scheduled>=10_000 ||
                    actual>row["at"].as_u64()? || row["duplicate"]!=false || row["missed"]!=0 ||
                    row["lost"]!=0 || row["in_bin"]!=true{return None;}
                self.next=Some(scheduled+10_000);
                if self.reader && actual>=t0{self.through=Some(actual);}
            }
            "skipped_samples"|"i2_accept_stop"|"i2_monitor_end"|"revoke"=>return None,
            _=>{}
        }
        Some(())
    }
    pub(super) fn wrap(state:Arc<Mutex<Self>>,t0:u64,sink:Sink)->Sink{
        Arc::new(move|row|{
            if matches!(row["kind"].as_str(),Some("Validation"|"i2_arm"|"i2_monitor_start"|
                "AnchorReader"|"i2_raw"|"i2_stats"|"skipped_samples"|"i2_accept_stop"|"i2_monitor_end"|"revoke")){
                let mut p=state.lock().unwrap();
                if !p.broken && p.observe(t0,&row).is_none(){p.broken=true;}
            }
            sink(row)
        })
    }
}
impl Role{
    pub(crate) fn coverage(&self)->impl Fn(u8,usize)->Option<u64>+Send+Sync+'static+use<>{
        let (prefix,sink,plan)=(self.prefix.clone(),self.sink.clone(),self.plan.clone());
        move|v,i|{
            if v>=3 || i>=plan.count(){return None;}
            let j=plan.due(i)+150_000;
            let at=sink.now();
            if at<=j{return None;}
            let p=prefix.as_ref()?.lock().ok()?;
            let through=p.through?;
            if through<j || through>at {return None;}
            let witness=json!({"kind":"AnchorCoverage","viewer":v,"picture":i,"session":p.session?,
                "through_us":through,"io_seq":p.raw,"validated_ticks":p.ticks,"join_us":j});
            drop(p);
            sink.record(at,witness);
            Some(through)
        }
    }
}

#[cfg(test)]
mod checks {
    use super::*;
    include!("coverage_checks.rs");
}
