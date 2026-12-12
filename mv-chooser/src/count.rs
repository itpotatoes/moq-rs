//! Same-state comparisons. No joining across independent driver histories.
use crate::{require,Arm,Choice,Decision,Result,ARMS};
use serde::{Deserialize,Serialize};
use std::collections::BTreeSet;

#[derive(Debug,Clone,PartialEq,Eq,Serialize,Deserialize)]
pub struct Witness {
    pub batch: u64, pub ordinal: u32, pub t_us: u64,
    pub left: Option<u32>, pub right: Option<u32>,
}
#[derive(Debug,Clone,Default,PartialEq,Eq,Serialize,Deserialize)]
pub struct Counts {
    pub denominator: u64, pub both_idle: u64, pub same_nonnull: u64,
    pub left_only: u64, pub right_only: u64, pub different_nonnull: u64, pub different: u64,
    pub ties: u64, pub left_ties: u64, pub right_ties: u64,
    pub two_fitting: u64, pub two_common: u64, pub eligible_sets_differ: u64,
    pub common_winner_changes: u64, pub rank_flips: u64, pub inverted_pairs: u64,
    pub first_difference: Option<Witness>, pub first_set_change: Option<Witness>,
    pub first_flip: Option<Witness>,
}
impl Counts {
    pub fn add(&mut self, d: &Decision, fitting: usize, left: &Choice, right: &Choice) -> Result<()> {
        require(d.opportunity && fitting>0, "no opportunity")?;
        let a: BTreeSet<_> = left.order.iter().copied().collect();
        let b: BTreeSet<_> = right.order.iter().copied().collect();
        require(left.chosen==left.order.first().copied() && right.chosen==right.order.first().copied()
            && a.len()==left.order.len() && b.len()==right.order.len(), "invalid ranking")?;
        let witness = || Witness {batch:d.batch,ordinal:d.ordinal,t_us:d.t_us,
                                  left:left.chosen,right:right.chosen};
        self.denominator += 1;
        self.two_fitting += (fitting>=2) as u64;
        match (left.chosen,right.chosen) {
            (None,None) => self.both_idle+=1,
            (Some(_),None) => self.left_only+=1,
            (None,Some(_)) => self.right_only+=1,
            (Some(i),Some(j)) if i==j => self.same_nonnull+=1,
            _ => self.different_nonnull+=1,
        }
        if left.chosen!=right.chosen {
            self.different+=1;
            self.first_difference.get_or_insert_with(witness);
        }
        self.left_ties += left.tied as u64;
        self.right_ties += right.tied as u64;
        self.ties += (left.tied || right.tied) as u64;
        if a!=b {
            self.eligible_sets_differ += 1;
            self.first_set_change.get_or_insert_with(witness);
        }
        let ca: Vec<_> = left.order.iter().filter(|i|b.contains(i)).collect();
        let cb: Vec<_> = right.order.iter().filter(|i|a.contains(i)).collect();
        self.two_common += (ca.len()>=2) as u64;
        self.common_winner_changes += (ca.first()!=cb.first()) as u64;
        if ca!=cb {
            self.rank_flips+=1;
            self.first_flip.get_or_insert_with(witness);
            let positions: Vec<_> = ca.iter().map(|i|cb.iter().position(|j|i==j).unwrap()).collect();
            for (k,pos) in positions.iter().enumerate() {
                self.inverted_pairs += positions[k+1..].iter().filter(|other|*other<pos).count() as u64;
            }
        }
        Ok(())
    }
}

#[derive(Debug,Clone,PartialEq,Eq,Serialize,Deserialize)]
pub struct Pair {pub left:Arm, pub right:Arm, pub counts:Counts}

#[derive(Debug,Clone,PartialEq,Eq,Serialize,Deserialize)]
pub struct Census {
    pub driver: Arm, pub opportunities: u64, pub all_masked: u64,
    pub driver_idle: u64, pub pairs: Vec<Pair>, last: Option<(u64,u32)>,
}
impl Census {
    pub fn new(driver: Arm) -> Self {
        let mut pairs = vec![];
        for (i,&left) in ARMS.iter().enumerate() {
            for &right in &ARMS[i+1..] {
                pairs.push(Pair{left,right,counts:Counts::default()});
            }
        }
        Self {driver,opportunities:0,all_masked:0,driver_idle:0,pairs,last:None}
    }
    pub fn observe(&mut self, d: &Decision) -> Result<()> {
        require(self.driver==d.driver, "mixed driver")?;
        if !d.opportunity {return Ok(())}
        let key = (d.batch,d.ordinal);
        require(self.last.is_none_or(|k|k<key), "duplicate or out-of-order opportunity")?;
        let evals = &d.evaluations;
        require(evals.iter().map(|e|e.arm).eq(ARMS), "missing or duplicate arm")?;
        let fit = evals[0].candidates.iter().filter(|c|c.fit && !c.expired && c.part.ready).count();
        for pair in &mut self.pairs {
            pair.counts.add(d,fit,&evals[pair.left as usize].choice,&evals[pair.right as usize].choice)?;
        }
        self.last = Some(key);
        self.opportunities += 1;
        self.all_masked += evals.iter().all(|e|e.choice.chosen.is_none()) as u64;
        self.driver_idle += d.recommended.is_none() as u64;
        Ok(())
    }
}
