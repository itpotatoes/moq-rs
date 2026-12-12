//! EMULATION ONLY. In-memory re-journal to stdout: the same batch inputs as a
//! real decision log, with one changed header field or one changed terminal.
//! No packets, no delivery evidence. Ported unchanged in behaviour from the
//! stage-2a second review's regen2.rs (modes other-driver, other-run,
//! other-fast, other-opening, fault). Used only by the offline probes.
use mv_chooser::{audit::{Journal,Header,Input},Arm,Event,Terminal};
use std::io::{BufRead, Write};
fn main() {
    let mode = std::env::args().nth(1).unwrap();
    let mut lines = std::io::stdin().lock().lines();
    let row:serde_json::Value = serde_json::from_str(&lines.next().unwrap().unwrap()).unwrap();
    let mut h:Header=serde_json::from_value(row["payload"].clone()).unwrap();
    match mode.as_str() {
        "other-driver" => h.driver=Arm::B2,
        "other-run" => h.context.run="rv2-other".into(),
        "other-fast" => h.profile.initial.fast.num+=1,
        "other-opening" => h.profile.opening8=vec![0;3],
        "fault" => (),
        _=>panic!()
    }
    let mut j=Journal::new(&h).unwrap();
    let mut changed=false;
    for l in lines {
        let l=l.unwrap();
        if !l.contains("\"kind\":\"batch\"") { continue }
        let row:serde_json::Value=serde_json::from_str(&l).unwrap();
        let mut i:Input=serde_json::from_value(row["payload"]["input"].clone()).unwrap();
        if mode=="fault" && !changed {
            for e in &mut i.events {
                if let Event::Finish(_,ref mut t)=e {
                    *t=Terminal::LocalFailure;
                    changed=true;break
                }
            }
        }
        j.batch(&i).unwrap();
    }
    let done=j.complete(None).unwrap();
    std::io::stdout().write_all(&done.log).unwrap();
}
