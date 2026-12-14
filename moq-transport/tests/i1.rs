//! Deterministic handler tests. No transport, network or background tasks.
use moq_transport::i1::{
    g,
    gate::{Gate, Ingress, Key, Poll},
    Report, Result, Viewer,
};

const D: u64 = 17_000_000;
const SIZE: usize = 1050 + 32;

fn intact(key: Key, stamp: u64) -> Result<Ingress> {
    let mut source = Ingress::new(key, SIZE)?;
    source.append(&[19; SIZE], stamp)?;
    source.validate(stamp, |bytes| bytes.len() == SIZE)?;
    Ok(source)
}

#[test]
fn reset_before_completion_and_late_registration() -> Result<()> {
    let key = (3, 7);
    let mut partial = Ingress::new((3, 8), SIZE)?;
    partial.append(&[19; 40], 100_010)?;
    assert!(partial.result().is_none());
    assert!(partial.validate(100_011, |_| true).is_err());
    partial.reset(100_010)?;
    assert!(matches!(partial.result(), Some(Err(f)) if f.cause == "ingress_incomplete"));
    assert!(partial.append(&[19], 100_012).is_err());

    let mut source = Ingress::new(key, SIZE)?;
    source.append(&[19; 40], 100_010)?;
    source.append(&[19; SIZE - 40], 100_012)?;
    source.reset(100_012)?;
    source.validate(100_013, |bytes| bytes.iter().all(|&b| b == 19))?;
    source.reset(100_013)?;
    assert!(source.validate(100_014, |_| true).is_err());
    let mut viewers = [Gate::new(0, D), Gate::new(0, D)];
    for (v, gate) in viewers.iter_mut().enumerate() {
        gate.register(key, SIZE)?;
        gate.register((3, 8), SIZE)?;
        gate.freeze(3, 100_005, &[7, 8])?;
        gate.ingress((3, 8), 100_010, partial.result().unwrap())?;
        gate.anchor(9, 100_011)?;
        gate.ingress(key, 100_013 + v as u64, source.result().unwrap())?;
        assert_eq!(gate.next_open(), Some(key));
        assert_eq!(gate.disposition((3, 8), false)?, "ingress_incomplete");
    }
    assert_eq!(viewers[0].data(key).unwrap().as_ptr(), viewers[1].data(key).unwrap().as_ptr());
    viewers[0].cancel(key, 100_020)?;
    assert!(viewers[0].data(key).is_none());
    assert_eq!(viewers[1].data(key).unwrap().len(), SIZE);
    assert!(!viewers[0].poll(key, Poll::Open, 100_020, || panic!("cancelled open"))?);
    Ok(())
}

#[test]
fn anchor_identity_and_monotonic_fence() -> Result<()> {
    let mut gate = Gate::new(0, D);
    let key = (15, 1);
    gate.register(key, SIZE)?;
    gate.freeze(15, 500_005, &[1])?;
    assert!(gate.freeze(15, 500_006, &[1]).is_err());
    assert!(gate.anchor(46, 500_010).is_err());
    gate.anchor(42, 500_010)?;
    assert!(gate.join(15)?.activation.is_none());
    assert!(gate.advance(500_009).is_err());
    gate.advance(650_000)?;
    assert!(!gate.join(15)?.closed);
    gate.advance(650_001)?;
    assert!(gate.join(15)?.closed);
    gate.advance(D + 1)?;
    assert_eq!(gate.disposition(key, false)?, "unknown");
    assert_eq!(gate.disposition(key, true)?, "anchor_missing");
    Ok(())
}

#[test]
fn single_lock_preserves_cutoff_even_when_execution_is_late() -> Result<()> {
    let viewer = Viewer::new(7, 0, 0, vec![0xffff; 420])?;
    let key = (15, 1);
    viewer.with(|s| {
        s.gate().register(key, SIZE)?;
        let report = Report {
            run: 7, viewer: 0, j: 9, mask: 7, sample_us: 300_000,
            generation_us: 300_002, read_us: 499_999,
        };
        assert!(s.commit(report, || 500_000)?);
        s.wake(|| 500_000)?;
        assert_eq!(s.snapshots().len(), 15);
        assert!(!s.commit(report, || 500_001)?);
        s.wake(|| 500_002)?;
        assert_eq!(s.snapshots()[15].frames, Some(6));
        assert_eq!(s.commits()[9].unwrap().commit_us, 500_000);
        s.gate().ingress(key, 500_010, intact(key, 500_010)?.result().unwrap())?;
        s.gate().anchor(45, 650_000)?;
        assert_eq!(s.gate().get(key)?.admit, Some(650_000));
        s.wake(|| 690_000)?;
        assert_eq!(s.snapshots()[16].reason, "stale");
        assert_eq!(s.snapshots()[15].winner, Some(9));
        Ok(())
    })
}

#[test]
fn bounded_waits_release_before_the_next_picture() -> Result<()> {
    let mut gate = Gate::new(0, D);
    for i in 0..6 {
        for layer in 1..=32 {
            gate.register((i, layer), SIZE)?;
        }
    }
    let all = (1..=32).collect::<Vec<_>>();
    for i in 0..6 {
        let instant = g(0, i);
        gate.freeze(i, instant + 1, &all)?;
        for layer in 1..=32 {
            let key = (i, layer);
            let result = intact(key, instant + 2)?.result().unwrap();
            gate.ingress(key, instant + 2, result)?;
        }
        let n = 32 * (i+1).min(5);
        assert_eq!(gate.waiting(), (n, n*SIZE));
    }
    gate.advance(D + 1)?;
    assert_eq!(gate.waiting(), (0, 0));
    assert_eq!(gate.charges.len(), 2*6*32);
    Ok(())
}

#[test]
fn suppress_wrong_identity_and_lost_attestation() -> Result<()> {
    let mut gate = Gate::new(0, D);
    let key = (3, 7);
    gate.register(key, SIZE)?;
    gate.register((3, 8), SIZE)?;
    gate.freeze(3, 100_001, &[7])?;
    gate.anchor(9, 100_002)?;
    let source = intact((3, 8), 100_003)?;
    assert!(gate.ingress(key, 100_004, source.result().unwrap()).is_err());
    gate.ingress((3, 8), 100_005, source.result().unwrap())?;
    assert_eq!(gate.disposition((3, 8), true)?, "suppress");
    assert!(!gate.poll((3, 8), Poll::Open, 100_006, || panic!("suppressed open"))?);
    gate.advance(D + 1)?;
    assert_eq!(gate.disposition(key, false)?, "unknown");
    assert_eq!(gate.disposition(key, true)?, "drain_stop");
    Ok(())
}

#[test]
fn segmented_prefix_and_framing_precede_application() -> Result<()> {
    let key = (0, 1);
    let mut gate = Gate::for_viewer(7, 2, 0, D);
    gate.register_framed(key, SIZE, 3, 6)?;
    gate.freeze(0, 5, &[1])?;
    gate.anchor(0, 8)?;
    gate.ingress(key, 10, intact(key, 10)?.result().unwrap())?;
    assert_eq!(gate.join(0)?.version, Some((7, 2, 0)));
    gate.poll(key, Poll::Open, 20, || (1, 20))?;
    for (kind, n) in [(Poll::Prefix, 1), (Poll::Prefix, 2), (Poll::Framing, 5), (Poll::Framing, 1)] {
        assert!(!gate.poll(key, Poll::Application, 30, || panic!("early application"))?);
        assert!(gate.poll(key, kind, 30, || (n, 30))?);
    }
    assert!(!gate.poll(key, Poll::Prefix, 30, || panic!("second prefix"))?);
    assert!(gate.poll(key, Poll::Application, D, || (SIZE, D + 1))?);
    gate.advance(D + 2)?;
    let state = gate.get(key)?;
    assert_eq!(state.handoff, Some(D + 1));
    let cut = state.at_d.as_ref().unwrap();
    assert_eq!((cut.opened, cut.cursor, cut.result), (true, 9, "drain_stop"));
    assert_eq!(state.job_releases, 1);
    Ok(())
}

#[test]
fn failure_after_d_is_only_cleanup() -> Result<()> {
    let mut gate = Gate::new(0, D);
    let key = (0, 1);
    gate.register(key, SIZE)?;
    gate.freeze(0, 5, &[1])?;
    gate.anchor(0, 10)?;
    gate.advance(D + 1)?;
    let mut source = Ingress::new(key, SIZE)?;
    source.reset(D + 2)?;
    gate.ingress(key, D + 2, source.result().unwrap())?;
    assert_eq!(gate.get(key)?.failed_at, Some(D + 2));
    assert_eq!(gate.disposition(key, true)?, "drain_stop");
    assert_eq!(gate.disposition(key, false)?, "unknown");
    Ok(())
}

#[test]
fn failure_is_bound_to_source_and_original_time() -> Result<()> {
    let key = (0, 1);
    let mut gate = Gate::new(0, D);
    gate.register(key, SIZE)?;
    gate.register((0, 2), SIZE)?;
    let mut source = Ingress::new(key, SIZE)?;
    source.append(&[19], 9)?;
    assert!(source.reset(8).is_err());
    source.reset(100)?;
    source.reset(110)?;
    assert!(gate.ingress(key, 12, source.result().unwrap()).is_err());
    assert!(gate.ingress((0, 2), 110, source.result().unwrap()).is_err());
    assert_eq!(gate.get(key)?.failed_at, None);
    gate.ingress(key, 101, source.result().unwrap())?;
    assert_eq!(gate.get(key)?.failed_at, Some(100));
    assert!(gate.ingress(key, 102, source.result().unwrap()).is_err());
    Ok(())
}
