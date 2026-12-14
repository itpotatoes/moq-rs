//! Offline JSON adapter for deterministic tests of the library handlers.
//! Only inputs cross this boundary. No fixture names or expected outputs.
use moq_transport::i1::{gate::{Gate, Ingress, Key, Poll}, Report, Result, Viewer};
use serde::Deserialize;
use serde_json::{json, Value};
use std::{collections::BTreeMap, io::{self,BufRead}};

#[derive(Deserialize)]
#[serde(tag="mode", deny_unknown_fields)]
enum Script {
    Record {run:u64, events:Vec<Value>, through:u64},
    Catalogue {run:u64, t0:u64, rows:Vec<u16>, offers:Vec<Vec<(u8,usize)>>, reports:Vec<Vec<Report>>},
    Decisions {run:u64, viewer:u8, t0:u64, rows:Vec<u16>, events:Vec<Decision>},
    Gates {run:u64,t0:u64, drain:u64, catalogue:Vec<(usize,Key,usize)>, events:Vec<Event>},
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Decision { at:u64, report:Option<Report> }

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Event {
    at:u64, v:usize, key:Key, op:String,
    #[serde(default)] n:usize,
    end:Option<u64>, layers:Option<Vec<u8>>,
}

fn run(script:Script) -> Result<Value> {
    match script {
        Script::Record {run,events,through} => {
            use moq_transport::i1::record::Journal;
            let journal=Journal::<moq_native_ietf::I1Hash>::start(std::path::Path::new("v0"),run,"v0")?;
            for event in events{(journal.sink())(event);}
            journal.seal(through,json!({"writers":0}),"closed")
        }
        Script::Catalogue {run,t0,rows,offers,reports} => catalogue(run,t0,rows,offers,reports),
        Script::Decisions {run,viewer,t0,rows,events} => {
            let viewer=Viewer::new(run, viewer, t0, rows)?;
            let mut errors=vec![];
            for e in events {
                viewer.with(|s| {
                    if let Some(r)=e.report {
                        if let Err(reason)=s.commit(r,||e.at) {errors.push(reason);}
                    } else {s.wake(||e.at)?;}
                    Ok(())
                })?;
            }
            viewer.with(|s| Ok(json!({"snapshots":s.snapshots(),"duplicates":s.duplicates,
                                      "conflicts":s.conflicts,"errors":errors})))
        }
        Script::Gates {run,t0,drain,catalogue,events} => {
            let mut gates:[Gate;3]=std::array::from_fn(|v|Gate::for_viewer(run,v as u8,t0,drain));
            let mut stores=BTreeMap::new();
            for &(v,key,size) in &catalogue {
                gates[v].register(key,size)?;
                if let std::collections::btree_map::Entry::Vacant(slot) = stores.entry(key) {
                    slot.insert(Ingress::new(key, size)?);
                }
            }
            let mut steps=vec![];
            for e in events {
                let gate=&mut gates[e.v];
                let key=e.key;
                let at=e.at;
                let mut polled=false;
                match e.op.as_str() {
                    "freeze"=>{gate.freeze(key.0,at,&e.layers.ok_or("selection")?)?;},
                    "anchor"=>gate.anchor(key.0*3,at)?,
                    "timer"=>{gate.advance(at)?;},
                    "cancel"=>gate.cancel(key,at)?,
                    "partial"|"complete"|"visual"|"reset"|"validate"|"attach"=>{
                        let store=stores.get_mut(&key).ok_or("unknown object")?;
                        let size=gate.get(key)?.size;
                        let published = store.result().is_some();
                        match e.op.as_str() {
                            "partial"=>{store.append(&[19],at)?;},
                            "complete"|"visual"=>{store.append(&vec![19;size],at)?;},
                            "reset"=>store.reset(at)?,
                            _=>{}
                        }
                        if matches!(e.op.as_str(),"validate"|"visual") {
                            store.validate(at,|b|b.iter().all(|&x|x==19))?;
                        }
                        if e.op == "attach" {
                            let attached = store.result().ok_or("missing ingress")
                                .and_then(|result| gate.ingress(key,at,result));
                            if let Err(reason) = attached {
                                // Keep the accepted prefix for independent replay. No final
                                // inventory exists for an aborted fixture.
                                return Ok(json!({"errors":[reason],"steps":steps,"final":[],
                                                 "logs":[],"stores":stores.len()}));
                            }
                        } else if published {
                            gate.advance(at)?; // reset after a terminal result is audit-only
                        } else if let Some(result) = store.result() {
                            gate.ingress(key,at,result)?;
                        } else {gate.advance(at)?;}
                    }
                    op=>{
                        let kind=match op {
                            "open"=>Poll::Open, "write"=>Poll::Prefix, "frame"=>Poll::Framing,
                            "application"=>Poll::Application, _=>return Err("operation"),
                        };
                        polled=gate.poll(key,kind,at,|| (e.n,e.end.unwrap_or(at)))?;
                    }
                }
                steps.push(json!({"polled":polled,"state":gate.get(key)?,"join":gate.join(key.0)?,
                    "waiting":gate.waiting(),"jobs":gate.jobs(),
                    "result":gate.disposition(key,at>drain)?}));
            }
            let mut final_rows=vec![];
            for (v,key,_) in catalogue {
                let gate=&gates[v];
                final_rows.push(final_row(gate, v, key)?);
            }
            let logs:Vec<_>=gates.iter().enumerate().map(|(v,g)|log(run,v,g)).collect();
            Ok(json!({"steps":steps,"final":final_rows,"logs":logs,"stores":stores.len()}))
        }
    }
}

fn final_row(gate: &Gate, v: usize, key: Key) -> Result<Value> {
    Ok(json!({"v":v,"key":key,"state":gate.get(key)?,"join":gate.join(key.0)?,
              "result":gate.disposition(key,true)?}))
}

fn log(run: u64, v: usize, gate: &Gate) -> Value {
    json!({"run":run,"v":v,"charges":gate.charges,"polls":gate.polls,"receives":[],
           "jobs":gate.jobs(),"waiting":gate.waiting(),"inversions":gate.inversions})
}

// Inject one complete catalogue with ordered validated commits and independent
// tick inputs. Only the current record crosses each per-viewer lock.
fn catalogue(run:u64, t0:u64, rows:Vec<u16>, offers:Vec<Vec<(u8,usize)>>,
             reports:Vec<Vec<Report>>) -> Result<Value> {
    let mut viewers = Vec::new();
    for v in 0..3 {
        let viewer = Viewer::new(run, v, t0, rows.clone())?;
        viewer.with(|state| {
            for (i, picture) in offers.iter().enumerate() {
                for &(tier, size) in picture {
                    state.gate().register((i,tier),size)?;
                }
            }
            Ok(())
        })?;
        viewers.push(viewer);
    }
    let mut sources = 0;
    for (i, picture) in offers.iter().enumerate() {
        let origin = moq_transport::i1::g(t0,i);
        for (v, viewer) in viewers.iter().enumerate() {
            viewer.with(|state| {
                state.commit(reports[v][i], ||origin+2)?;
                state.wake(||origin+5)
            })?;
        }
        for &(tier, size) in picture {
            let key = (i,tier);
            let mut store = Ingress::new(key,size)?;
            store.append(&vec![19;size],origin+9)?;
            store.validate(origin+10, |bytes|bytes.iter().all(|&b|b==19))?;
            sources += 1;
            for viewer in &viewers {
                viewer.with(|s| s.gate().ingress(key,origin+10,store.result().unwrap()))?;
            }
        }
        for viewer in &viewers {
            viewer.with(|state| {
                let gate = state.gate();
                gate.anchor(3*i,origin+20)?;
                while let Some(key) = gate.next_open() {
                    let len = gate.data(key).ok_or("lost reference")?.len();
                    gate.poll(key, Poll::Open, origin+21, ||(1,origin+21))?;
                    gate.poll(key, Poll::Prefix, origin+21, ||(1,origin+21))?;
                    gate.poll(key, Poll::Framing, origin+21, ||(4,origin+21))?;
                    gate.poll(key, Poll::Application, origin+21, ||(len,origin+21))?;
                }
                Ok(())
            })?;
        }
    }
    let mut logs = Vec::new();
    for (v,viewer) in viewers.into_iter().enumerate() {
        logs.push(viewer.with(|state| {
            let gate = state.gate();
            gate.advance(t0+17_000_001)?;
            let mut inventory = Vec::new();
            for (i, picture) in offers.iter().enumerate() {
                for &(tier, _) in picture {
                    inventory.push(final_row(gate, v, (i,tier))?);
                }
            }
            let mut result = log(run, v, gate);
            result["inventory"] = Value::Array(inventory);
            result["snapshots"] = json!(state.snapshots());
            Ok(result)
        })?);
    }
    Ok(json!({"sources":sources,"viewers":logs}))
}

fn main() {
    for line in io::stdin().lock().lines() {
        let script=serde_json::from_str(&line.unwrap()).unwrap();
        println!("{}",run(script).unwrap());
    }
}
