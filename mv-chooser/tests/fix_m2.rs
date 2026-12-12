// Review M2: success needs writer evidence, and a script cannot inject service.
mod common;
use common::*;
use mv_chooser::{sim::*,*};
use Event::*;
use Terminal::Success;

#[test]
fn m2_engine_rejects_success_without_complete_writer_evidence() {
    let mut s=init(&[part(10,1,100)],&script());
    let k=token(&batch(&mut s,0,&[]),0);
    assert!(apply_batch(&mut s,1,&[Finish(k,Success)]).is_err());
    assert!(apply_batch(&mut s,1,&[Open(k),Start(k),Prefix(k,99),Finish(k,Success)]).is_err());
    batch(&mut s,1,&[Open(k),Start(k),Prefix(k,100),Finish(k,Success)]);
    s.drain().unwrap();
}
#[test]
fn m2_script_cannot_inject_success_or_writer_progress() {
    let mut c=script();
    c.calendar[0].bytes_per_100ms=0;
    let p=plan(&[part(10,1,100)]);
    c.profile=profile_for(&c,&p);
    let k=PermitId{generation:1,membership:7,id:10,serial:1};
    for e in [Finish(k,Success),Start(k),Prefix(k,1),Open(k)] {
        c.stimuli=vec![Stimulus{ms:1,events:vec![e]}];
        assert!(run(&p,&c).is_err());
    }
}

#[test]
fn m2_failure_injection_reports_the_serializer_prefix_and_reconciles() {
    // 50 B/ms. Slot 0 pays 50 B of the first 100 B object; a scripted reset at
    // 1 ms settles it with exactly that prefix, and debits equal completed bytes.
    let mut c=script();
    c.calendar[0].bytes_per_100ms=5000;
    let p=plan(&[part(0,1,100),part(1,2,100)]);
    c.profile=profile_for(&c,&p);
    let k=PermitId{generation:1,membership:7,id:1,serial:1};
    c.stimuli=vec![Stimulus{ms:1,events:vec![Finish(k,Terminal::Reset)]}];
    let out=run(&p,&c).unwrap();
    let t=out.summary.timer.unwrap();
    assert_eq!(t.debited,t.completed_bytes);
    let text=String::from_utf8(out.log).unwrap();
    assert!(text.contains(r#"{"Completion":[{"generation":1,"membership":7,"id":1,"serial":1},"Reset",50]}"#));
}
