//! Fixed three-member, single-incarnation wiring profile. Relative microseconds.
use super::s2a::profile::Verification;
use anyhow::{ensure, Context, Result};
use serde::{Serialize,Deserialize};
use mv_chooser::Rate;
pub(super) const BIN:u64=100_000;
pub(super) const SLOTS:usize=40;
pub(super) const Z:[u8;3]=[125,150,220];
pub(super) const EPOCH:u64=7;
pub(super) const RECEIPT:u64=5_000_000;
const DEMAND:u16=1;
const RETAINED:u16=2;
const UNAVAILABLE:u16=4;
const STARTUP:u16=8;
const END:u16=16;
pub(super) mod meter;
pub(super) mod sender;
pub(super) mod origin;
pub(super) mod broker;
use crate::now_us;
use serde_json::{json,Value};
use moq_native_ietf::quic::telemetry::Telemetry;
use moq_transport::coding::TrackNamespace;

pub(super) fn identity(run:&str,digest:&str,k:usize)->Result<(TrackNamespace,String)>{
    ensure!(k<3 && run.bytes().all(|b|b.is_ascii_alphanumeric()) && digest.len()==64,"feedback identity");
    let ns=format!("fb-{run}-a1-g1-e7-sink_{k}-i1/{digest}");
    Ok((TrackNamespace::try_from(ns.as_str())?,format!("completion-{k}")))
}
pub(super) fn ready(k:usize)->String{super::s2a::file_name(&format!("namespace_{k}"),"json")}
pub(super) fn cost(alias:u64,seq:u64)->Value{
    let width=|n|match n {0..=63=>1,64..=16383=>2,16384..=1073741823=>4,_=>8};
    let stream=71+width(alias)+width(seq);
    json!({"alias":alias,"widths":[1,width(alias),width(seq),1,1,1,1,2],"moq":stream,"https":stream+3,
        "wt_widths":[2,1],"payload":64,"streams":1,"priority":1})
}
pub(super) fn counters(h:&Telemetry)->Value{
    let before=now_us(); let s=h.stats();
    json!({"before":before,"us":now_us(),"tx_bytes":s.udp_tx.bytes,"rx_bytes":s.udp_rx.bytes,
        "tx_datagrams":s.udp_tx.datagrams,"rx_datagrams":s.udp_rx.datagrams,
        "tx_ack":s.frame_tx.acks,"rx_ack":s.frame_rx.acks,"lost":s.path.lost_packets,
        "lost_bytes":s.path.lost_bytes,"tx_stream":s.frame_tx.stream,"rx_stream":s.frame_rx.stream,
        "sent_packets":s.path.sent_packets,"congestion_events":s.path.congestion_events})
}
pub(super) fn telemetry(h:&Telemetry,debug:&str)->Value{
    json!({"initial":counters(h),"established_us":h.established_us,"applied":super::s2a::applied_fields(debug),
        "controller":h.controller(),"mapping":"moqt-v2","feedback_quinn":254,"request_limit":4096,
        "retry_bytes":null,"scope":"connection aggregates including media, ACK and control"})
}

#[derive(Clone,Debug,Serialize,Deserialize,PartialEq)]
#[serde(deny_unknown_fields)]
pub(in crate::mv) struct Live {
    pub hold_ms:[u8;3], pub incarnation:[u32;3], pub upstream_bytes_per_bin:u32,
    pub bin_us:u64,pub slots:usize,pub barrier_us:u64,pub receipt_us:u64,
    pub open_cap:usize,pub write_cap:usize,pub read_cap:usize,pub priority:u8
}
impl Live {
    pub fn validate(&self,v:&Verification)->Result<()> {
        ensure!(v.schema=="mv-rpath-1" && v.label=="fixed upstream, delayed maximum, viewer completions"
            && v.status=="wiring only" && v.startup_rule=="gS, D2 for B2/N2, I otherwise","live identity");
        ensure!(v.script.rates.is_empty() && v.script.reports.is_empty(),"scripts in live profile");
        ensure!(v.context.membership==EPOCH && v.context.generation==1 && v.seed==20261212
            && v.horizon_us==4_600_000 && self==&Self{hold_ms:Z,incarnation:[1;3],
                upstream_bytes_per_bin:100_000,bin_us:BIN,slots:SLOTS,barrier_us:20_000,receipt_us:RECEIPT,
                open_cap:8,write_cap:8,read_cap:24,priority:1},"unbound live parameters");
        let c=&v.crate_profile;
        ensure!(c.opening8.len()==3 && c.opening8.iter().all(|x|x%8==0)
            && v.lanes.len()==3 && v.lanes.iter().enumerate().all(|(k,l)|l.cutoff_ms==Z[k] && l.member==format!("sink_{k}")),"live lanes");
        ensure!(c.initial.sample_us==0 && c.initial.p0==Rate::integer(self.upstream_bytes_per_bin)
            && c.initial.fast==Rate::integer(c.opening8.iter().max().unwrap()/8)
            && c.p0_source=="declared 8000000 bit/s, fixed, no shaping"
            && c.fast_source=="maximum opening then maximum complete vector","live scalar provenance");
        Ok(())
    }
}

#[derive(Clone,Debug,PartialEq,Eq,Serialize,Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Packet {
    pub slot:u8,pub flags:u16,pub seq:u64,pub generation:u64,pub rate8:u32,pub ahead:i32
}
impl Packet {
    pub fn measured(&self)->bool { self.seq>0 && self.flags&UNAVAILABLE==0 }
    fn check(&self,slot:usize,seq:u64,received:u64)->Result<()> {
        ensure!(slot<3 && self.slot as usize==slot && seq<SLOTS as u64 && self.seq==seq,"wrong lane or sequence");
        ensure!(seq*BIN<=self.generation && self.generation<=received && self.generation<=RECEIPT,"noncausal generation");
        ensure!(self.rate8%8==0 && self.rate8<=8*10_976_007,"rate scale");
        if seq==0 {ensure!(self.flags==STARTUP|RETAINED && self.ahead==0,"t0");}
        else if !self.measured(){ensure!(self.flags==UNAVAILABLE|RETAINED && self.ahead==0,"unavailable");}
        else {
            let target=seq as i64*BIN as i64-1000*i64::from(Z[slot]);
            let frontier=i64::from(self.ahead)+target;
            ensure!((0..=4_000_000).contains(&frontier),"ahead range");
            let diagnostic=if target<0 {STARTUP}else{0} | if frontier==4_000_000 {END}else{0};
            ensure!([DEMAND|diagnostic,RETAINED|diagnostic].contains(&self.flags),"flags");
        }
        Ok(())
    }
    pub fn encode(&self)->Result<[u8;64]>{
        self.check(self.slot as usize,self.seq,self.generation)?;
        let mut w=[0;64]; w[..4].copy_from_slice(b"MVFB"); w[4]=1; w[5]=self.slot;
        w[6..8].copy_from_slice(&self.flags.to_le_bytes());
        w[8..16].copy_from_slice(&EPOCH.to_le_bytes());
        w[16..20].copy_from_slice(&1u32.to_le_bytes());
        w[20..24].copy_from_slice(&(self.seq as u32).wrapping_sub(1).to_le_bytes());
        w[24..32].copy_from_slice(&self.seq.to_le_bytes());
        w[32..40].copy_from_slice(&(self.seq*BIN).to_le_bytes());
        w[40..48].copy_from_slice(&self.generation.to_le_bytes());
        w[48..52].copy_from_slice(&self.rate8.to_le_bytes());
        w[52..56].copy_from_slice(&self.ahead.to_le_bytes());
        w[56]=Z[self.slot as usize]; w[57]=7; Ok(w)
    }
    pub fn decode(w:&[u8],slot:usize,seq:u64,received:u64)->Result<Self>{
        ensure!(w.len()==64,"feedback length");
        let p=Self{slot:w[5], flags:u16::from_le_bytes(w[6..8].try_into()?),
            seq:u64::from_le_bytes(w[24..32].try_into()?),generation:u64::from_le_bytes(w[40..48].try_into()?),
            rate8:u32::from_le_bytes(w[48..52].try_into()?),ahead:i32::from_le_bytes(w[52..56].try_into()?)};
        p.check(slot,seq,received)?;
        // Canonical re-encoding checks magic, version, epoch, incarnation, bin,
        // edge, z, membership mask and every padding byte as well.
        ensure!(w==p.encode()?,"noncanonical or foreign report"); Ok(p)
    }
}
fn rate8(p:u32)->Result<u32> {p.checked_mul(8).context("rate overflow")}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn packet_validation(){
        let p=Packet{slot:0,seq:2,flags:DEMAND,generation:200001,rate8:8,ahead:-75000};
        let w=p.encode().unwrap();
        assert_eq!(Packet::decode(&w,0,2,200001).unwrap(),p);
        for i in [0,4,5,6,7,8,16,20,24,32,48,56,57,58,63] {
            let mut bad=w; bad[i]^=1; assert!(Packet::decode(&bad,0,2,200001).is_err(),"{i}");
        }
        assert!(Packet::decode(&w[..63],0,2,200001).is_err());
        assert!(Packet::decode(&w,0,2,200000).is_err());
        assert!(Packet::decode(&w,1,2,200001).is_err());
        assert!(rate8(u32::MAX).is_err());
        assert!(Packet{ahead:i32::MAX,..p}.encode().is_err());
    }
    #[test]
    fn startup_rank(){
        use mv_chooser::{Arm::*,Rank,Gate};
        for a in [PR,B2,GS,GI,N2,SN] {
            assert_eq!(a.rule(false).rank, if matches!(a,B2|N2){Rank::D2}else{Rank::I});
            assert_eq!(a.rule(false).gate,Gate::S);
        }
    }
}

#[cfg(test)]
pub(in crate::mv) fn config()->Live{
    Live{hold_ms:Z,incarnation:[1;3],upstream_bytes_per_bin:100_000,bin_us:BIN,slots:SLOTS,
        barrier_us:20000,receipt_us:RECEIPT,open_cap:8,write_cap:8,read_cap:24,priority:1}
}
#[test]
fn identities_and_price(){
    let run="case1";let digest="a".repeat(64);
    let (ns,name)=identity(run,&digest,1).unwrap();
    assert_eq!(ns.to_utf8_path(),format!("/fb-case1-a1-g1-e7-sink_1-i1/{digest}"));
    assert_ne!(identity(run,&digest,0).unwrap().1,name);
    assert!(identity("foreign/run",&digest,1).is_err());
    for i in 0..40 {assert_eq!(cost(3,i)["https"],76);}
    assert_eq!(cost(64,0)["moq"],74);
}
