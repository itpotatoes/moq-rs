//! Decode only the registered metadata. An m is a partition, never another layer.
use crate::{Part, Result, require, sha256};
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;

pub const LADDER: &str = "389b2ca6092af537977fec6ae5d12a9da97c3f910aa217a25681ed93a6d47a8a";
pub const PACK: &str = "6243002fa3b7bdbcb08f7337f67b7fe6242ae5738aa956c6c0ccdf914b079506";
pub const MANIFEST: &str = "8a6f884476b7df5a6a40527449ec5df6450b79475d12d9358ba2aa9a2831d8a3";
const SPLITS: [&[u32]; 3] = [&[1,2,3], &[1,2,3,4], &[1,2,3,4,6,8]];

#[derive(Deserialize)]
struct Manifest {
    #[serde(rename="M")]
    splits: Vec<Vec<u32>>,
    digests: BTreeMap<String,String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Item {
    pub part: Part,
    pub split_m: Option<u32>,
    pub release_us: u64,
    pub event: u32,
    pub source_frame: Option<u32>,
    pub source_sha256: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Plan {
    pub schema: String,
    pub layout: String,
    pub block: u32,
    pub first: u32,
    pub end_exclusive: u32,
    pub optional_expiry_us: u64,
    pub ladder_sha256: String,
    pub pack_sha256: String,
    pub manifest_sha256: String,
    pub objects: Vec<Item>,
}

#[derive(PartialEq,Eq)]
struct Entry {
    points: u32,
    bytes: u32,
    digest: String,
}
fn num(x: &str) -> Result<u32> { x.parse::<u32>().map_err(|e|e.to_string()) }
fn entry(fields: &[&str]) -> Result<Entry> {
    let e = Entry { points:num(fields[0])?, bytes:num(fields[1])?, digest:fields[2].into() };
    require(e.points>0 && e.bytes>0 && e.bytes<=u32::MAX-32 && e.digest.len()==64 &&
            e.digest.bytes().all(|x|x.is_ascii_hexdigit()), "bad metadata")?;
    Ok(e)
}
fn lines<'a>(bytes: &'a [u8], header: &str) -> Result<std::str::Lines<'a>> {
    let mut lines = std::str::from_utf8(bytes).map_err(|e|e.to_string())?.lines();
    require(lines.next()==Some(header), "unexpected CSV columns")?;
    Ok(lines)
}

pub struct Ladder(BTreeMap<(u32,u32),Entry>);
impl Ladder {
    pub fn validate(csv: &[u8], pack: &[u8], manifest: &[u8]) -> Result<Self> {
        require(sha256(csv)==LADDER && sha256(pack)==PACK && sha256(manifest)==MANIFEST,
                "metadata digest mismatch")?;
        let signed: Manifest = serde_json::from_slice(manifest).map_err(|e|e.to_string())?;
        require(signed.splits==SPLITS && signed.digests.len()==26, "bad manifest")?;
        let mut full = BTreeMap::new();
        for line in lines(pack, "frame,variant,layer,label_first,label_last,points,bytes,sha256,encode_ms,decode_ms,exact")? {
            let r: Vec<_> = line.split(',').collect();
            require(r.len()==11, "pack columns")?;
            if r[1]!="PW" {continue}
            let key = (num(r[0])?,num(r[2])?);
            require((r[3],r[4],r[10])==("0","15","1") &&
                    full.insert(key, entry(&r[5..])?).is_none(), "invalid PW key")?;
        }
        require(full.len()==900, "missing PW rows")?;
        let mut all = BTreeMap::new();
        for line in lines(csv, "frame,layer,m,part,points,bytes,sha256")? {
            let r: Vec<_> = line.split(',').collect();
            require(r.len()==7, "ladder columns")?;
            let key = (num(r[0])?,num(r[1])?,num(r[2])?,num(r[3])?);
            require(all.insert(key,entry(&r[4..])?).is_none(), "duplicate ladder key")?;
        }
        require(all.len()==12000, "missing ladder rows")?;
        for (layer, splits) in SPLITS.into_iter().enumerate() {
            let l = layer as u32;
            for &m in splits {
                let mut channels = [Vec::new(), Vec::new()];
                for i in 0..300 {
                    let whole = full.get(&(i,l)).ok_or("missing PW key")?;
                    let (mut sum, mut lo, mut hi) = (0u64,u32::MAX,0);
                    for q in 0..m {
                        let e = all.get(&(i,l,m,q)).ok_or("missing split")?;
                        require(m!=1 || e==whole, "single part mismatch")?;
                        sum += e.points as u64;
                        lo = lo.min(e.points);
                        hi = hi.max(e.points);
                        channels[0].extend((e.bytes as i64+32).to_le_bytes());
                        channels[1].extend((e.points as i64).to_le_bytes());
                    }
                    require(sum==whole.points as u64 && hi-lo<=1, "inconsistent split")?;
                }
                for (tag,bytes) in ["w","n"].into_iter().zip(channels) {
                    require(signed.digests.get(&format!("{tag}|{l}|{m}"))==Some(&sha256(&bytes)),
                            "signed LE int64 digest mismatch")?;
                }
            }
        }
        Ok(Self(full))
    }

    /// Regenerate the canonical plan from the registered metadata and require
    /// the supplied plan to be byte-identical, with the pinned digest. Any
    /// dropped, duplicated, reordered or altered entry fails before release.
    pub fn verify(&self, plan: &Plan, mandatory: u64, expected_sha256: &str) -> Result<()> {
        require(plan.schema=="mv-plan-1", "not a registered plan")?;
        let canonical = self.plan(plan.block,plan.first,plan.end_exclusive,plan.optional_expiry_us,mandatory)?;
        let (got,want) = (crate::json_bytes(plan)?,crate::json_bytes(&canonical)?);
        require(sha256(&want)==expected_sha256, "pinned digest is not the canonical ledger")?;
        if got!=want {
            let n = plan.objects.len().min(canonical.objects.len());
            let at = (0..n).find(|&i|plan.objects[i]!=canonical.objects[i]).unwrap_or(n);
            return Err(format!("plan differs from the frozen ledger at object index {at} ({} vs {} objects)",
                               plan.objects.len(),canonical.objects.len()))
        }
        Ok(())
    }

    /// A subrange filters visual frames only. Preserve all tick opportunities
    /// and original group, reference, event, and object numbers. `expiry` is
    /// the optional lifetime E and `mandatory` the tick/base lifetime, in µs.
    pub fn plan(&self, block: u32, first: u32, end: u32, expiry: u64, mandatory: u64) -> Result<Plan> {
        require((2..=7).contains(&block) && first<end && end<=120, "invalid block or frame range")?;
        require(mandatory>0, "missing mandatory lifetime")?;
        let mut objects = Vec::new();
        let mut tick_bytes = 0;
        for j in 0..360u32 {
            let r = j as u64*1000000/90;
            let w = 32+2*(8000*(j+1)/90-8000*j/90);
            tick_bytes += w;
            let part = Part { id:j, i:j/3, layer:-1, q:0, n:0, m:0, w, y:w, r,
                              deadline:r+crate::HORIZON_US,
                              expiry:r.checked_add(mandatory).ok_or("expiry overflow")?, ready:true };
            part.check()?;
            objects.push(Item {part, split_m:None, release_us:r.div_ceil(1000)*1000,
                event:if j%3==0 {j/3+1} else {0}, source_frame:None, source_sha256:None});
        }
        require(tick_bytes==75520, "tick total")?;
        for i in first..end {
            let r = i as u64*1000000/30;
            let f = 1+i+150*(block%2);
            let mass: u64 = (0..3).map(|l| self.0[&(f,l)].points as u64).sum();
            for l in 0..3 {
                let e = &self.0[&(f,l)];
                let w = e.bytes+32;
                let part = Part { id:360+3*i+l, i, layer:l as i8, q:0, n:e.points,
                    m:mass.try_into().map_err(|_|"mass overflow")?, w, y:w, r, deadline:r+crate::HORIZON_US,
                    expiry:r.checked_add(if l==0 {mandatory} else {expiry}).ok_or("expiry overflow")?,
                    ready:true };
                part.check()?;
                objects.push(Item {part,split_m:Some(1),release_us:r.div_ceil(1000)*1000,event:i+1,
                    source_frame:Some(f),source_sha256:Some(e.digest.clone())});
            }
        }
        Ok(Plan {schema:"mv-plan-1".into(),layout:"111".into(),block,first,end_exclusive:end,
            optional_expiry_us:expiry,ladder_sha256:LADDER.into(),pack_sha256:PACK.into(),
            manifest_sha256:MANIFEST.into(),objects})
    }
}
