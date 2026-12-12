// Review C1: a bare object ID must not settle a committed permit, and no
// stop request settles a permit before the writer confirms its terminal.
mod common;
use common::*;
use mv_chooser::*;
use Event::*;

#[test]
fn c1_bare_cancel_cannot_release_a_committed_permit() {
    let c=script();
    let mut s=init(&[part(1,1,50),part(2,2,50)],&c);
    let k=token(&batch(&mut s,0,&[]),0);
    batch(&mut s,1,&[Open(k),Start(k),Prefix(k,8)]);
    let held=s.balances();
    assert!(apply_batch(&mut s,2,&[Cancel(k.id)]).is_err());
    assert_eq!((s.balances(),s.outstanding()),(held,1));
}
#[test]
fn c1_replacement_owner_with_same_object_id_settles_only_by_its_own_key() {
    let mut c=script();
    let p=[part(1,1,50)];
    let mut old=init(&p,&c);
    let k_old=token(&batch(&mut old,0,&[]),0);
    c.context.generation+=1;
    let mut new=init(&p,&c);
    let k_new=token(&batch(&mut new,0,&[]),0);
    assert_eq!((k_new.id,k_new.serial),(k_old.id,k_old.serial));
    assert_ne!(k_new.generation,k_old.generation);
    let held=new.balances();
    assert!(apply_batch(&mut new,1,&[Finish(k_old,Terminal::TaskDrop)]).is_err());
    assert!(apply_batch(&mut new,1,&[Cancel(k_old.id)]).is_err());
    assert_eq!((new.balances(),new.outstanding()),(held,1));
}
#[test]
fn c1_shutdown_keeps_the_charge_until_the_writer_confirms() {
    let mut s=init(&[part(0,1,500),at(part(1,0,10),20)],&script());
    let k=token(&batch(&mut s,0,&[]),0);
    let held=s.balances();
    apply_batch(&mut s,1,&[Open(k),Start(k),Prefix(k,7),Shutdown]).unwrap();
    assert_eq!((s.balances(),s.outstanding()),(held,1));
    assert!(s.drain().is_err());
    let b=apply_batch(&mut s,2,&[Finish(k,Terminal::Shutdown)]).unwrap();
    assert!(b.actions.contains(&Action::Completion(k,Terminal::Shutdown,7)));
    s.drain().unwrap();
}

#[test]
fn c1_same_batch_writer_progress_and_cancel_request_keep_the_prefix() {
    let mut s=init(&[part(1,1,50)],&script());
    let k=token(&batch(&mut s,0,&[]),0);
    let held=s.balances();
    let b=apply_batch(&mut s,1,&[Open(k),Start(k),Prefix(k,5),CancelPermit(k)]).unwrap();
    assert_eq!(b.actions[0],Action::StopRequested(k,Stop::Cancel));
    assert_eq!((s.balances(),s.outstanding()),(held,1));
    assert!(apply_batch(&mut s,2,&[CancelPermit(k)]).is_err());
    let b=apply_batch(&mut s,2,&[Prefix(k,9),Finish(k,Terminal::TaskDrop)]).unwrap();
    assert!(b.actions.contains(&Action::Completion(k,Terminal::TaskDrop,9)));
    s.drain().unwrap();
}
#[test]
fn c1_concurrent_cancel_and_finish_settle_once_and_late_request_fails() {
    let mut s=init(&[part(1,1,50)],&script());
    let k=token(&batch(&mut s,0,&[]),0);
    let b=apply_batch(&mut s,1,&[Open(k),Start(k),Prefix(k,50),Finish(k,Terminal::Success),CancelPermit(k)]).unwrap();
    assert_eq!(b.actions.iter().filter(|a|matches!(a,Action::CreditReturn(..))).count(),1);
    assert!(b.actions.contains(&Action::Completion(k,Terminal::Success,50)));
    assert!(apply_batch(&mut s,2,&[CancelPermit(k)]).is_err());
    s.drain().unwrap();
}
#[test]
fn c1_lost_writer_callback_fails_drain_closed() {
    let mut s=init(&[part(1,1,50),at(part(2,1,50),10)],&script());
    let k=token(&batch(&mut s,0,&[]),0);
    batch(&mut s,1,&[CancelPermit(k)]);
    assert!(s.drain().is_err());
    let b=apply_batch(&mut s,2,&[Shutdown]).unwrap();
    // Already asked to stop: no second request. Unreleased work retires at once.
    assert_eq!(b.actions,[Action::Retire(2,End::Shutdown)]);
    assert!(s.drain().is_err() && s.closing() && !s.closed());
    assert!(apply_batch(&mut s,3,&[Shutdown]).is_err());
    apply_batch(&mut s,4,&[Finish(k,Terminal::Shutdown)]).unwrap();
    s.drain().unwrap();
    assert!(s.closed());
}
#[test]
fn c1_old_generation_key_and_bare_cancel_cannot_touch_new_owner() {
    let mut c=script();
    let p=[part(1,1,50),part(2,1,50)];
    let mut old=init(&p,&c);
    let k_old=token(&batch(&mut old,0,&[]),0);
    c.context.generation+=1;
    let mut new=init(&p,&c);
    let k_new=token(&batch(&mut new,0,&[]),0);
    assert_eq!(k_new.id,k_old.id);
    for e in [CancelPermit(k_old),Open(k_old),Finish(k_old,Terminal::Reset),Cancel(k_old.id)] {
        assert!(apply_batch(&mut new,1,&[e]).is_err());
    }
    // Uncommitted work is still withdrawn by ID, without any credit movement.
    let held=new.balances();
    let b=apply_batch(&mut new,1,&[Cancel(1)]).unwrap();
    assert_eq!((b.actions,new.balances()),(vec![Action::Retire(1,End::Cancelled)],held));
    while new.active() {step(&mut new).unwrap();}
    apply_batch(&mut new,2,&[Finish(k_new,Terminal::NoRoute)]).unwrap();
    new.drain().unwrap();
}
