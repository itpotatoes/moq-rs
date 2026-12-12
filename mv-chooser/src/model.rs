//! The broker evaluates exact predicates. The picker can only see detached keys.
use crate::{require,Result};
use serde::{Serialize,Deserialize};
use std::{cmp::Ordering,collections::BTreeSet};

#[derive(Debug,Clone,Copy,PartialEq,Eq,PartialOrd,Ord,Serialize,Deserialize)]
pub enum Arm { PR, B2, GS, GI, N2, SN }
pub const ARMS:[Arm;6]=[Arm::PR,Arm::B2,Arm::GS,Arm::GI,Arm::N2,Arm::SN];

#[derive(Debug,Clone,Copy,PartialEq,Eq,Serialize,Deserialize)]
pub struct Rate {pub num:u32, pub den:u32}
impl Rate {
    pub const fn integer(num:u32)->Self {Self{num,den:1}}
    pub const fn eighths(num:u32)->Self {Self{num,den:8}}
    pub fn check(self)->Result<()> {require(self.den>0,"zero rate denominator")}
    pub fn same_value(self, other:Self) -> bool {
        self.num as u64 * other.den as u64 == other.num as u64 * self.den as u64
    }
}

#[derive(Debug,Clone,Copy,PartialEq,Eq,Serialize,Deserialize)]
pub struct Part {
    pub id:u32, pub i:u32,pub layer:i8,pub q:u32,pub n:u32,
    #[serde(rename="M_i")]
    pub m:u32,
    pub w:u32,pub y:u32,pub r:u64,pub deadline:u64,pub expiry:u64,
    pub ready:bool,
}
impl Part {
    pub fn check(self)->Result<()> {
        require(self.w>0 && self.y>0 && self.y<=self.w,"invalid remaining or full size")?;
        require((-1..=2).contains(&self.layer),"invalid layer")?;
        if self.layer>=0 {require(self.n>0 && self.n<=self.m,"invalid mass")?}
        require(self.r.checked_add(HORIZON_US)==Some(self.deadline) && self.expiry>=self.r && self.expiry<u64::MAX,"invalid deadline or expiry")
    }
    pub fn tie(self)->(i64,i8,u32){ (-(self.i as i64),self.layer,self.q) }
}

/// Forecast propagation term of X (critique §9). A declared constant of the
/// pinned rule version; `Profile.declared.forecast_us` must name it.
pub const FORECAST_US: u64 = 25000;
/// S deadline D = r + HORIZON_US (critique §9).
pub const HORIZON_US: u64 = 250000;
/// Accepted cutoff range z in ms, inclusive.
pub const CUTOFF_MS: (u8,u8) = (125,250);

// All raw terms are u32. Registered score numerator < 2^40, denominator
// < 2^64. Both factors remain u64 even for other integer density gains.
#[derive(Debug,Clone,Copy,PartialEq,Eq,Serialize,Deserialize)]
pub struct Score {pub num:u64,pub den:u64}
impl Score {
    pub fn compare(self,other:Self)->Ordering {
        let mul=|x:u64,y:u64|u128::from(x).checked_mul(y.into()).expect("u64 x u64 fits");
        mul(self.num,other.den).cmp(&mul(other.num,self.den))
    }
}

/// Exact rD(g) score. Only the first optional layer is weighted.
pub fn density(part: Part, g: u32) -> Result<Score> {
    part.check()?;
    require(part.layer > 0 && g > 0, "invalid density input")?;
    let gain = if part.layer == 1 { g } else { 1 };
    Ok(weighted_mass(part, gain))
}

fn weighted_mass(part: Part, multiplier: u32) -> Score {
    Score {
        num: u64::from(multiplier) * u64::from(part.n),
        den: u64::from(part.m) * u64::from(part.y),
    }
}

#[derive(Debug,Clone,PartialEq,Eq,Serialize,Deserialize)]
pub enum Duration { Infinite, Fraction{num:u128,den:u128} }
pub fn transfer(b:u32,p:Rate)->Result<Duration>{
    p.check()?;
    Ok(if b==0 {Duration::Fraction{num:0,den:1}}
    else if p.num==0 {Duration::Infinite}
    else {Duration::Fraction{num:100000u128*b as u128*p.den as u128,den:p.num as u128}})
}

// Store the sum of both legs and signed cutoff slack separately. Avoid adding
// the absolute clock to a rational and avoid rounding at the microsecond edge.
#[derive(Debug,Clone,PartialEq,Eq,Serialize,Deserialize)]
pub struct Prediction {pub legs_us:Duration,pub slack_us:i128,pub passes:bool}
fn predict(t:u64,c:Part,p0:Rate,p:Rate,edge:u64)->Result<Prediction> {
    let slack_us=edge as i128-t as i128-FORECAST_US as i128;
    let (legs_us,passes)=match (transfer(c.y,p0)?,transfer(c.w,p)?) {
        (Duration::Fraction{num:a,den:b},Duration::Fraction{num:c,den:d})=>{
            // a,c < 2^81 and b,d < 2^32. Nonnegative slack < 2^64.
            let num=a.checked_mul(d).and_then(|ad|ad.checked_add(c.checked_mul(b)?)).ok_or("time overflow")?;
            let den=b.checked_mul(d).ok_or("time denominator overflow")?;
            let ok=slack_us>=0 && num<=(slack_us as u128).checked_mul(den).ok_or("slack overflow")?;
            (Duration::Fraction{num,den},ok)
        }
        _=>(Duration::Infinite,false)
    };
    Ok(Prediction{legs_us,slack_us,passes})
}

/// Last integer microsecond t at which X(p) <= edge holds for this part, or
/// None if it never holds (infinite leg or negative slack at t=0). Because X
/// grows with t, the prediction passes exactly for t <= this value and first
/// fails one microsecond later. Same exact rationals as `predict`.
pub fn last_passing_us(c:Part,p0:Rate,p:Rate,edge:u64)->Result<Option<u64>> {
    match (transfer(c.y,p0)?,transfer(c.w,p)?) {
        (Duration::Fraction{num:a,den:b},Duration::Fraction{num:c,den:d})=>{
            let num=a.checked_mul(d).and_then(|ad|ad.checked_add(c.checked_mul(b)?)).ok_or("time overflow")?;
            let den=b.checked_mul(d).ok_or("time denominator overflow")?;
            // num < 2^115, so the ceiling fits in i128.
            let last=edge as i128-FORECAST_US as i128-num.div_ceil(den) as i128;
            Ok((last>=0).then_some(last as u64))
        }
        _=>Ok(None)
    }
}

#[derive(Debug,Clone,Copy,PartialEq,Eq,Serialize,Deserialize)]
pub enum Gate { S, N }
#[derive(Debug,Clone,Copy,PartialEq,Eq,Serialize,Deserialize)]
pub enum Rank { I, D2, N }
#[derive(Debug,Clone,Copy,PartialEq,Eq,Serialize,Deserialize)]
pub enum CountSource { None, Opening, Live }
#[derive(Debug,Clone,Copy,PartialEq,Eq,Serialize,Deserialize)]
pub struct Rule {pub gate:Gate,pub rank:Rank,pub count_source:CountSource}
impl Arm {
    pub fn rule(self,arrived:bool)->Rule {
        use Arm::*;
        let count_source=match (self,arrived) {
            (PR|B2,_)|(_,false)=>CountSource::None,
            (GS,true)=>CountSource::Opening,
            _=>CountSource::Live
        };
        let gate=if arrived && matches!(self,GI|GS|N2){Gate::N}else{Gate::S};
        let rank=match self {
            B2|N2=>Rank::D2,
            GI|GS|SN if arrived=>Rank::N,
            _=>Rank::I
        };
        Rule{gate,rank,count_source}
    }
}

#[derive(Debug,Clone,PartialEq,Eq,Serialize,Deserialize)]
pub struct Candidate {
    pub part:Part,pub fit:bool,pub expired:bool,pub eligible:bool,
    pub scalar:Option<Prediction>,pub matched:Option<u32>,pub lanes:Vec<Prediction>,
    pub score:Option<Score>,pub tie:(i64,i8,u32)
}
#[derive(Debug,Clone,PartialEq,Eq,Serialize,Deserialize)]
pub struct Choice {
    pub chosen:Option<u32>,pub unconstrained:Option<u32>,
    pub order:Vec<u32>,pub tied:bool
}
#[derive(Debug,Clone,PartialEq,Eq,Serialize,Deserialize)]
pub struct Evaluation {pub arm:Arm,pub rule:Rule,pub candidates:Vec<Candidate>,pub choice:Choice}

/// Report columns are routed independently. A blind probe needs neither column.
/// Only the broker has access to raw rates, priors and matched pairs.
#[derive(Clone,Copy)]
pub struct Signals<'a> {
    pub p0:Rate,pub fast:Rate,pub opening8:&'a [u32],
    pub snapshot:Option<(&'a [u32],&'a [u8])>,
}
#[derive(Debug,Clone,Copy)]
struct Key {id:u32,fit:bool,score:Option<Score>,tie:(i64,i8,u32)}
pub struct View(Vec<Key>);

/// The anonymous mask and optional matched counts are broker outputs. No
/// future, grant, report, callback or membership object enters this view.
pub fn authorized_view(candidates:&[Candidate])->View {
    View(candidates.iter().filter(|c|c.eligible && !c.expired && c.part.ready).map(|c|Key{
        id:c.part.id,fit:c.fit,score:c.score,tie:c.tie
    }).collect())
}

pub fn choose(mut view:View)->Choice {
    let compare=|a:&Key,b:&Key|match (a.score,b.score) {
        (Some(x),Some(y))=>y.compare(x),
        (None,None)=>Ordering::Equal,
        (Some(_),None)=>Ordering::Less,
        (None,Some(_))=>Ordering::Greater,
    };
    view.0.sort_unstable_by(|a,b|compare(a,b).then(a.tie.cmp(&b.tie)).then(a.id.cmp(&b.id)));
    let unconstrained=view.0.first().map(|k|k.id);
    view.0.retain(|k|k.fit);
    let tied=view.0.len()>1 && view.0[0].score.is_some() && compare(&view.0[0],&view.0[1]).is_eq();
    let order:Vec<_>=view.0.iter().map(|k|k.id).collect();
    Choice{chosen:order.first().copied(),unconstrained,order,tied}
}

pub fn evaluate(arm:Arm,t:u64,parts:&[Part],free_bytes:u64,signals:Signals<'_>)->Result<Evaluation> {
    let rule=arm.rule(signals.snapshot.is_some());
    let columns=match rule.count_source {
        CountSource::None=>None,
        source=>{
            let (live,cuts)=signals.snapshot.ok_or("missing report")?;
            let rates=if source==CountSource::Opening {signals.opening8}else{live};
            require(!cuts.is_empty() && cuts.len()<=255 && cuts.len()==rates.len() && cuts.iter().all(|z|(CUTOFF_MS.0..=CUTOFF_MS.1).contains(z)),"invalid matched lanes")?;
            Some((rates,cuts))
        }
    };
    let mut candidates=vec![];
    let mut ids=BTreeSet::new();
    let mut ties=BTreeSet::new();
    for &part in parts {
        part.check()?;
        require(part.layer>0 && part.r<=t,"unreleased or mandatory part in optional probe")?;
        require(ids.insert(part.id) && ties.insert(part.tie()),"duplicate descriptor")?;
        let scalar=if rule.gate==Gate::S {Some(predict(t,part,signals.p0,signals.fast,part.deadline)?)}else{None};
        let mut lanes=Vec::new();
        let mut matched=None;
        if let Some((rates,cuts))=columns {
            for (&p,&z) in rates.iter().zip(cuts) {
                lanes.push(predict(t,part,signals.p0,Rate::eighths(p),part.r+1000*z as u64)?)
            }
            matched=Some(lanes.iter().filter(|pred|pred.passes).count() as u32);
        }
        let eligible=match rule.gate {Gate::S=>scalar.as_ref().unwrap().passes,Gate::N=>matched.unwrap()>0};
        let score = match rule.rank {
            Rank::I => None,
            Rank::D2 => Some(density(part, 2)?),
            Rank::N => matched.map(|n| weighted_mass(part, n)),
        };
        candidates.push(Candidate{part,fit:part.w as u64<=free_bytes,expired:t>part.expiry,eligible,scalar,matched,lanes,score,tie:part.tie()});
    }
    candidates.sort_unstable_by_key(|c|c.part.id);
    let choice=choose(authorized_view(&candidates));
    Ok(Evaluation{arm,rule,candidates,choice})
}
