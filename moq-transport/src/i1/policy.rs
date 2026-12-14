//! The complete selection interface. No clock, transport, recorder or planner.
#[derive(Clone, Copy)]
pub(super) enum Class { Slow, Fast }

#[derive(Clone, Copy)]
pub(super) struct Eligible {
    pub index: usize,
    pub mask: u16,
}

pub(super) struct Selection {
    pub winner: Option<usize>,
    pub reason: &'static str,
    pub layers: Vec<u8>,
}

/// Tier IDs 1..=32 in cyclic creation order.
pub(super) fn select(class: Class, i: usize, occupied: u16, candidate: Option<Eligible>) -> Selection {
    let usable = candidate.filter(|r| i - r.index <= 6);
    let reason = match usable {
        Some(r) if i - r.index == 3 => "fresh",
        Some(_) => "held",
        None if i < 3 => "startup",
        None if candidate.is_some() => "stale",
        None => "missing",
    };
    from_version(class,i,occupied,usable,reason)
}

/// Eligibility and age have already been settled at the refresh.
pub(super) fn from_version(class: Class, i: usize, occupied: u16, usable: Option<Eligible>, mut reason: &'static str) -> Selection {
    let fast = matches!(class, Class::Fast);
    let mut layers = Vec::with_capacity(32);
    let mut first = None;
    for k in 0..16 {
        let t = ((i+k)%16) as u8;
        let bit = 1u16 << t;
        if occupied & bit == 0 {continue;}
        let base = 1+2*t;
        first.get_or_insert(base);
        match usable {
            Some(r) if r.mask & bit != 0 => layers.extend([base, base+1]),
            Some(r) if fast && (r.mask.rotate_left(1)|r.mask.rotate_right(1)) & bit != 0 =>
                layers.push(base),
            None if fast || layers.len() < 8 => layers.extend([base, base+1]),
            _ => {}
        }
    }
    if layers.is_empty() {
        if let Some(base) = first {
            layers.push(base);
            reason = "first_base";
        } else {
            reason = "no_occupancy";
        }
    }
    Selection {winner: usable.map(|r| r.index), reason, layers}
}
