//! The entire I1 application payload. No planner or truth input to the decoder.
use super::{g, Report, Result};
use crate::{coding::TrackNamespace, data::SubgroupObjectExt};
use bytes::Bytes;

pub fn namespace(run:u64,reports:bool)->TrackNamespace {
    TrackNamespace::from_utf8_path(&format!("i1/{run:016x}/{}",if reports {"reports"} else {"media"}))
}
pub fn media_name(tier:u8)->String {
    if tier==0 {return "tick".into();}
    format!("pc.t{}.{}",(tier-1)/2,if tier%2==1 {"base"} else {"enh"})
}
pub fn tier(name:&[u8])->Result<u8> {
    (0..=32).find(|&n|media_name(n).as_bytes()==name).ok_or("track")
}
pub fn object_header(size:usize)->SubgroupObjectExt {
    SubgroupObjectExt{object_id_delta:0,extension_headers:Default::default(),payload_length:size,status:None}
}
pub fn ordinal(previous:Option<u64>,delta:u64)->Result<u64>{
    match previous {None=>Ok(delta), Some(prev)=>prev.checked_add(1).and_then(|id|id.checked_add(delta)).ok_or("sequence")}
}
pub fn check_id(wire:u64,local:u64,persistent:bool)->Result<()> {
    if wire!=local || !persistent && local!=0 {return Err("sequence");}
    Ok(())
}
pub fn tick_len(j:usize)->usize {32+2*(8000*(j+1)/90-8000*j/90)}

#[derive(Debug,Clone,Copy)]
pub struct Media {
    pub tier:u8,
    pub index:usize,
    pub length:usize,
    pub t0:u64,
}
impl Media {
    pub fn scheduled(self)->u64{
        if self.tier==0 {self.t0+self.index as u64*1_000_000/90} else {g(self.t0,self.index)}
    }
    fn header(self,gen:u64)->Result<([u8;32],u8)> {
        let tick=self.tier==0;
        if self.tier>32 || self.index>=if tick {1260}else{420} || !(33..=262144).contains(&self.length)
            || tick && tick_len(self.index)!=self.length || gen<self.scheduled(){return Err("schedule");}
        let event=if !tick {self.index+1} else if self.index%3==0 {self.index/3+1} else {0};
        let mut h=[0;32];
        h[0]=1; h[1]=tick as u8; h[2]=self.tier;
        h[4..8].copy_from_slice(&(self.index as u32).to_le_bytes());
        h[8..16].copy_from_slice(&(self.scheduled()-self.t0).to_le_bytes());
        h[16..20].copy_from_slice(&(event as u32).to_le_bytes());
        h[20..28].copy_from_slice(&gen.to_le_bytes());
        h[28..].copy_from_slice(&((self.length-32) as u32).to_le_bytes());
        Ok((h,19^self.index as u8^self.tier.wrapping_mul(31)^((tick as u8)<<7)))
    }
    pub fn encode(self,gen:u64)->Result<Bytes> {
        let (h,b)=self.header(gen)?;
        let mut bytes=vec![b;self.length];bytes[..32].copy_from_slice(&h);
        Ok(bytes.into())
    }
    pub fn validate(self,wire:u64,local:u64,bytes:&[u8],read:u64)->Result<u64>{
        check_id(wire,local,self.tier==0)?;
        if self.tier==0 && wire!=self.index as u64 {return Err("sequence");}
        if bytes.len()!=self.length || bytes.len()<32 {return Err("length");}
        let gen=u64::from_le_bytes(bytes[20..28].try_into().unwrap());
        if gen>read {return Err("future");}
        let (h,b)=self.header(gen)?;
        if bytes[..32]!=h || bytes[32..].iter().any(|&x|x!=b) {return Err("content");}
        Ok(gen)
    }
}
impl Report {
    pub fn encode(self)->[u8;32] {
        let mut b=[0;32];
        b[0]=1;b[1]=self.viewer;
        b[2..4].copy_from_slice(&self.mask.to_le_bytes());
        b[4..8].copy_from_slice(&(self.j as u32).to_le_bytes());
        b[8..16].copy_from_slice(&self.run.to_le_bytes());
        b[16..24].copy_from_slice(&self.sample_us.to_le_bytes());
        b[24..].copy_from_slice(&self.generation_us.to_le_bytes());
        b
    }
}

pub struct Reports {
    run:u64, viewer:u8, t0:u64, limit:usize, next:usize
}
impl Reports {
    pub fn new(run:u64,viewer:u8,t0:u64,limit:usize)->Result<Self> {
        if viewer>2 || !matches!(limit,30|120|420) || t0>u64::MAX-25_000_000 {return Err("route");}
        Ok(Self{run,viewer,t0,limit,next:0})
    }
    pub fn receive(&mut self,peer:u8,wire:u64,local:u64,b:&[u8],read:u64)->Result<Report>{
        if peer!=self.viewer {return Err("route");}
        if b.len()!=32{return Err("length");}
        if b[0]!=1{return Err("version");}
        if b[1]!=peer{return Err("role");}
        let mask=u16::from_le_bytes(b[2..4].try_into().unwrap());
        if mask.count_ones()!=3{return Err("popcount");}
        let j=u32::from_le_bytes(b[4..8].try_into().unwrap()) as usize;
        check_id(wire,local,true)?;
        if j!=self.next || j>=self.limit || wire!=j as u64 {return Err("sequence");}
        let report=self.payload(peer,j,mask,b,read)?;
        self.next+=1;
        Ok(report)
    }
    pub fn identity(&self,peer:u8,b:&[u8],read:u64)->Result<Report>{
        self.rejected_identity(peer,b,read)
    }
    /// Diagnostic identity after a sequence fault. Never advances the
    /// decoder or authorizes insertion of a new logical sample.
    pub(super) fn rejected_identity(&self,peer:u8,b:&[u8],read:u64)->Result<Report>{
        if b.len()!=32 || b[0]!=1 || peer!=self.viewer || b[1]!=peer{return Err("identity")}
        let j=u32::from_le_bytes(b[4..8].try_into().unwrap()) as usize;
        if j>=self.limit{return Err("sequence")}
        let mask=u16::from_le_bytes(b[2..4].try_into().unwrap());
        if mask.count_ones()!=3{return Err("popcount")}
        self.payload(peer,j,mask,b,read)
    }
    fn payload(&self,peer:u8,j:usize,mask:u16,b:&[u8],read:u64)->Result<Report>{
        let word=|offset|u64::from_le_bytes(b[offset..offset+8].try_into().unwrap());
        let (run,sample_us,generation_us)=(word(8),word(16),word(24));
        if run!=self.run{return Err("foreign_run");}
        if sample_us!=g(self.t0,j) || generation_us<sample_us{return Err("schedule");}
        if generation_us>read{return Err("future");}
        Ok(Report{run,viewer:peer,j,mask,sample_us,generation_us,read_us:read})
    }
}
pub fn i2_namespace(run:u64,reports:bool)->TrackNamespace {
    TrackNamespace::from_utf8_path(&format!("i2/{run:016x}/{}",if reports {"reports"} else {"media"}))
}
