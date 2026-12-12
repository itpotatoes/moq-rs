//! Single-owner fixed table for one prevalidated epoch and incarnation.
//! Sequence zero and unavailable inputs never reach the chooser.
use super::{*,origin::{Received,Origin}};
use mv_chooser::{Lane,Snapshot,Rates,Event};
use std::sync::Arc;

pub(in crate::mv) struct Broker{
    pub source:Arc<Origin>,pub pending:Vec<Received>,
    pub cut_us:u64, pub through:u64, pub table:Table
}
impl Broker{
    pub fn new(source:Arc<Origin>,p0:Rate)->Self{
        Self{source,cut_us:0,through:0,pending:Vec::with_capacity(120),table:Table::new(p0)}
    }
    pub fn detach(&mut self){
        let (cut,through,rows)=self.source.take();
        self.cut_us=cut;
        self.through=through;
        self.pending.extend(rows);
    }
}
pub(in crate::mv) struct Table{
    slots:Vec<[Option<Received>;3]>,installed:usize,p0:Rate
}
impl Table{
    pub fn new(p0:Rate)->Self{
        Self{slots:vec![[None,None,None];SLOTS],installed:0,p0}
    }
    fn complete(&self,seq:usize)->bool{
        self.slots[seq].iter().all(|v|v.as_ref().is_some_and(|x|x.packet.measured()))
    }
    pub fn apply(&mut self,inputs:&[Received],now:u64,shutdown:bool)->Result<(Vec<Event>,Value)>{
        let mut completed=Vec::new();
        let mut disposition=Vec::new();
        for input in inputs{
            let packet=&input.packet;
            let k=packet.slot as usize;
            let seq=packet.seq as usize;
            ensure!(Packet::decode(&input.wire,k,packet.seq,input.read)?==*packet &&
                input.read<=input.fin && input.fin<=input.validated && input.validated<=input.enqueued &&
                input.enqueued<=now && input.enqueued<RECEIPT,"foreign packet or time inversion");
            let entry=&mut self.slots[seq][k];
            if let Some(old)=entry{
                ensure!(old.wire==input.wire && old.serial==input.serial,"conflict or physical duplicate");
                disposition.push("duplicate_notification");continue;
            }
            *entry=Some(input.clone());
            disposition.push(if seq==0{"t0"} else if !packet.measured(){"unavailable"}
                else if shutdown{"shutdown"}else if seq<=self.installed{"superseded"}
                else if self.complete(seq){completed.push(seq);"complete"}else{"partial"});
        }
        let mut events=Vec::new();
        let install=completed.iter().max().copied();
        if let Some(seq)=install{
            let rows=&self.slots[seq];
            let sample_us=seq as u64*BIN;
            let lanes=rows.iter().flatten().map(|v|{
                let slot=v.packet.slot;
                Lane{slot,rate8:v.packet.rate8,z:Z[slot as usize]}
            }).collect::<Vec<_>>();
            let complete_us=rows.iter().flatten().map(|v|v.validated).max().unwrap();
            let fast=Rate::integer(lanes.iter().map(|v|v.rate8).max().unwrap()/8);
            events.push(Event::Rates(Rates{sample_us,p0:self.p0,fast}));
            events.push(Event::Report(Snapshot{epoch:EPOCH,seq:seq as u64,sample_us,complete_us,lanes}));
            self.installed=seq;
        }
        Ok((events,json!({"disposition":disposition,"completed":completed,"install":install,
            "coalesced":completed.iter().filter(|&&seq|Some(seq)!=install).collect::<Vec<_>>(),
            "latest":self.installed,"age":(self.installed>0).then(||now-self.installed as u64*BIN)})))
    }
}

#[cfg(test)]
mod tests{
    use super::*;
    fn lane(seq:u64,k:u8)->Received{
        let t=seq*BIN;
        let packet=Packet{seq,slot:k,rate8:8*(k as u32+1),ahead:220000,generation:t,flags:RETAINED};
        Received{serial:seq*3+k as u64,wire:packet.encode().unwrap().to_vec(),packet,
            read:t,fin:t,validated:t+1,enqueued:t+2,order:0,alias:0}
    }
    fn vector(seq:u64)->Vec<Received>{(0..3).map(|k|lane(seq,k)).collect()}
    #[test]
    fn holes_coalescing_duplicates_and_shutdown(){
        let mut t=Table::new(Rate::integer(100000));
        let now=2_000_000;
        assert!(t.apply(&[lane(8,0)],now,false).unwrap().0.is_empty());
        assert_eq!(t.apply(&vector(7),now,false).unwrap().0.len(),2);
        let mut two=vector(9);two.extend(vector(10));
        let (ev,row)=t.apply(&two,now,false).unwrap();
        assert_eq!(row["coalesced"],json!([9]));
        assert!(matches!(ev.as_slice(),[Event::Rates(r),Event::Report(s)] if r.fast==Rate::integer(3) &&
            r.sample_us==s.sample_us && s.seq==10 && s.complete_us==1000001));
        assert!(t.apply(&vector(8),now,false).unwrap().0.is_empty());
        assert!(t.apply(&vector(11),now,true).unwrap().0.is_empty());
        assert_eq!(t.installed,10);
        let mut bad=lane(8,0);bad.serial+=1;
        assert!(t.apply(&[bad],now,false).is_err());
        let mut bad=lane(9,0);bad.wire[48]=16;bad.packet.rate8=16;
        assert!(t.apply(&[bad],now,false).is_err());
        assert!(t.apply(&[lane(12,0)],1_200_001,false).is_err());
    }
}
