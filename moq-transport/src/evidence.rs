//! Bounded, opt-in observations for the fixed localhost verification topology.
//! No file access on transport callbacks. The supervisor requests the seal.
use crate::object_trace::{ControlDirection, ControlMessage};
use serde_json::{json, Value};
use std::{collections::BTreeMap, io::Write, path::PathBuf, sync::{Mutex, OnceLock}};

const CAP: usize = 16_384;
const LABEL: &str = "localhost, unshaped — wiring check, not a result";
static AUDIT: OnceLock<Probe> = OnceLock::new();

struct Probe {
    clock: fn() -> u64,
    dir: PathBuf,
    role: String,
    run: String,
    live: bool,
    state: Mutex<State>,
}

#[derive(Default)]
struct State {
    rows: Vec<Value>,
    lost: usize,
    peers: BTreeMap<String,String>,
    routes: BTreeMap<(u64,u64),String>,
    done: Vec<(String,u64,u64,u64)>,
    sent: usize,
    sealed: bool,
}

pub fn start(clock: fn() -> u64) -> bool {
    let Some(dir)=std::env::var_os("MV_LOCAL_EVIDENCE") else {return false};
    let probe=Probe{clock,dir:dir.into(),role:std::env::var("MV_LOCAL_ROLE").unwrap_or_default(),
        run:std::env::var("MV_LOCAL_RUN").unwrap_or_default(),live:std::env::var_os("MV_LOCAL_LIVE").is_some(),
        state:Mutex::new(State{rows:Vec::with_capacity(CAP),..Default::default()})};
    AUDIT.set(probe).is_ok()
}

// Local stream ordinal for joining disposition and header at this endpoint.
// Never substitute this number for the peer's QUIC stream ID.
pub(crate) fn local_stream()->u64 {
    use std::sync::atomic::{AtomicU64,Ordering};
    static NEXT: AtomicU64=AtomicU64::new(1);
    if AUDIT.get().is_some() {NEXT.fetch_add(1,Ordering::Relaxed)} else {0}
}

pub(crate) fn stamp()->Option<u64>{AUDIT.get().map(|a|(a.clock)())}

pub fn accepted(id: &str, peer: impl ToString) {
    if let Some(a) = AUDIT.get() {
        let mut s = a.state.lock().unwrap();
        if s.peers.len() >= 4 || s.peers.insert(id.into(), peer.to_string()).is_some() {
            s.lost += 1;
        }
    }
}

pub fn established(id: &str, session: u64) {
    if let Some(a) = AUDIT.get() {
        let peer = a.state.lock().unwrap().peers.remove(id);
        push(|| json!({"event":"established","session":session,"peer":peer}));
    }
}

pub fn push(make:impl FnOnce()->Value) {
    if let Some(a)=AUDIT.get() {
        let mut s=a.state.lock().unwrap();
        if s.sealed || s.rows.len()>=CAP {s.lost+=1;return;}
        let mut row=make();
        row["us"]=json!((a.clock)());
        row["ordinal"]=json!(s.rows.len()+1);
        s.rows.push(row);
    }
}

pub(crate) fn control(msg:&crate::message::Message, session:u64, begin:Option<u64>) {
    let Some(a)=AUDIT.get() else {return};
    let Some(m)=ControlMessage::of(msg) else {return};
    let direction=if begin.is_some(){ControlDirection::Sent}else{ControlDirection::Received};
    let us=(a.clock)();
    let mut s=a.state.lock().unwrap();
    if s.sealed || s.rows.len()>=CAP {s.lost+=1;return;}
    let (id,data)=match m {
        ControlMessage::Subscribe(x)=>{
            let name=x.track_name.to_string_lossy().into_owned();
            if begin.is_some() && s.routes.len()<22 { s.routes.insert((session,x.id),name.clone()); }
            (x.id,json!([x.track_namespace.to_utf8_path(),name,format!("{:?}",x.params)]))
        }
        ControlMessage::SubscribeOk(x)=>(x.id,json!([x.track_alias,format!("{:?}",x.params)])),
        ControlMessage::RequestError(x)=>(x.id,json!(x.error_code)),
        ControlMessage::PublishDone(x)=>{
            if begin.is_some(){s.sent+=1;}
            else if s.done.len()<22 {
                let route=s.routes.get(&(session,x.id)).cloned().unwrap_or_default();
                s.done.push((route,session,x.id,us));
            }
            (x.id,json!([x.status_code,x.stream_count,x.reason.0]))
        }
    };
    let ordinal=s.rows.len()+1;
    s.rows.push(json!({"event":m.boundary(direction),"ordinal":ordinal,"us":us,
        "begin":begin,"session":session,"request":id,"data":data}));
}

fn file(a:&Probe, name:&str)->PathBuf {a.dir.join(format!("{name} {LABEL}.json"))}

pub fn seal()->std::io::Result<()> {
    let Some(a)=AUDIT.get() else {return Ok(())};
    let mut f=std::fs::File::create_new(file(a,&format!("transport {}",a.role)))?;
    let mut s=a.state.lock().unwrap();
    s.sealed=true;
    let row=json!({"schema":8,"run":a.run,"label":LABEL,"role":a.role,"pid":std::process::id(),
        "lost":s.lost,"sealed_us":(a.clock)(),"rows":s.rows});
    writeln!(f,"{row}")?;
    if s.lost!=0 {return Err(std::io::Error::other("transport evidence overflow"));}
    Ok(())
}

/// Relay task, independent of the measured connection. A source waits for
/// its own request's DONE at the relay before stopping its session.
pub async fn acknowledgements()->std::io::Result<()> {
    let Some(a)=AUDIT.get() else {return Ok(())};
    let mut next=0;
    loop {
        let item=a.state.lock().unwrap().done.get(next).cloned();
        if let Some((track,session,id,us))=item {
            if !matches!(track.as_str(),"tick"|"pc0"|"pc1"|"pc2"|"completion-0"|"completion-1"|"completion-2") {
                return Err(std::io::Error::other("unbound DONE"));
            }
            let mut f=std::fs::File::create_new(file(a,&format!("done {track}")))?;
            writeln!(f,"{}",json!({"label":LABEL,"run":a.run,"track":track,"session":session,"request":id,"us":us}))?;
            next+=1;
        } else {
            if next==if a.live {7} else {4} {
                if a.live {return Ok(());}
                // Scripted teardown uses SIGTERM without a graceful relay exit.
                if a.state.lock().unwrap().sent==12 {return seal();}
            }
            tokio::time::sleep(std::time::Duration::from_millis(2)).await;
        }
    }
}

pub async fn confirmed(limit:u64)->bool {
    let Some(a)=AUDIT.get() else {return true};
    let tracks=match a.role.as_str() {
        "publisher"=>vec!["tick","pc0","pc1","pc2"],
        _ if !a.live=>return true,
        "sink_0"=>vec!["completion-0"],"sink_1"=>vec!["completion-1"],"sink_2"=>vec!["completion-2"],
        _=>return false,
    };
    while (a.clock)()<=limit {
        if a.state.lock().unwrap().sent==tracks.len() &&
            tracks.iter().all(|k|file(a,&format!("done {k}")).is_file()) {
            push(||json!({"event":"confirmed","limit":limit}));
            return (a.clock)()<=limit;
        }
        tokio::time::sleep(std::time::Duration::from_millis(2)).await;
    }
    false
}
