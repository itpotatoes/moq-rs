use mv_chooser::*;
use serde::{Deserialize,Serialize};
use std::io::{self,BufRead,Write};

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Case {
    state:u32,t:u64,p0:u32,fast:u32,opening8:Vec<u32>,rates8:Option<Vec<u32>>,cuts:Vec<u8>,parts:Vec<Part>,
}
#[derive(Serialize)]
struct Answer {
    state:u32,arm:Arm,chosen:Option<u32>,matched:Vec<(u32,Option<u32>)>,
    order:Vec<u32>,singletons:Vec<(u32,Option<u32>)>,pairs:Vec<(u32,u32,Option<u32>)>,
}
fn case_answers(c:Case,out:&mut impl Write)->Result<()> {
    let mut sorted=c.parts.clone();
    sorted.sort_by_key(|p|p.id);
    for arm in [Arm::PR,Arm::B2,Arm::GS,Arm::GI] {
        let signals=Signals{p0:Rate::integer(c.p0),fast:Rate::integer(c.fast),opening8:&c.opening8,
            snapshot:c.rates8.as_deref().map(|r|(r,c.cuts.as_slice()))};
        let probe=|parts:&[Part]|evaluate(arm,c.t,parts,u64::MAX,signals);
        let e=probe(&c.parts)?;
        let matched=e.candidates.iter().map(|k|(k.part.id,k.matched)).collect();
        let mut left=c.parts.clone();
        let mut order=vec![];
        while let Some(id)=probe(&left)?.choice.chosen {
            order.push(id);
            left.retain(|p|p.id!=id);
        }
        if e.choice.order!=order {return Err("inconsistent winner removal".into())}
        let mut singletons=vec![];
        let mut pairs=vec![];
        for (j,&a) in sorted.iter().enumerate() {
            singletons.push((a.id,probe(&[a])?.choice.chosen));
            for &b in &sorted[j+1..] {
                let duo:Vec<_>=c.parts.iter().filter(|p|p.id==a.id || p.id==b.id).copied().collect();
                pairs.push((a.id,b.id,probe(&duo)?.choice.chosen));
            }
        }
        let answer=Answer{state:c.state,arm,chosen:e.choice.chosen,matched,order,singletons,pairs};
        writeln!(out,"{}",serde_json::to_string(&answer).map_err(|e|e.to_string())?).map_err(|e|e.to_string())?;
    }
    Ok(())
}

fn read(path: &str) -> Result<Vec<u8>> {
    std::fs::read(path).map_err(|e|format!("{path} {e}"))
}
fn create(path: &str, bytes: &[u8]) -> Result<()> {
    std::fs::OpenOptions::new().create_new(true).write(true).open(path)
        .and_then(|mut f|f.write_all(bytes)).map_err(|e|format!("{path} {e}"))
}
fn ladder(root:&str) -> Result<content::Ladder> {
    content::Ladder::validate(
        &read(&format!("{root}/w_density_ladder/ladder_objects.csv"))?,
        &read(&format!("{root}/w_density_layers_pack/objects.csv"))?,
        &read(&format!("{root}/w_density_ladder/manifest.json"))?)
}
fn us(s:&str) -> Result<u64> { s.parse().map_err(|_|"expected unsigned microseconds".into()) }
fn plan(root:&str, block:&str, first:&str, end:&str, expiry:&str, mandatory:&str, out:&str) -> Result<()> {
    let data = ladder(root)?;
    let n = |s:&str|s.parse().map_err(|_|"expected unsigned integer");
    let plan = data.plan(n(block)?,n(first)?,n(end)?,us(expiry)?,us(mandatory)?)?;
    let bytes = json_bytes(&plan)?;
    let hash = sha256(&bytes);
    create(out, &bytes)?;
    create(&format!("{out}.sha256"),format!("{hash}  {}\n",out.rsplit('/').next().unwrap()).as_bytes())?;
    println!("{} objects, SHA-256 {hash}",plan.objects.len());
    Ok(())
}

fn run()->Result<()> {
    let args:Vec<String>=std::env::args().skip(1).collect();
    match args.iter().map(String::as_str).collect::<Vec<_>>().as_slice() {
        ["plan",root,block,first,end,expiry,mandatory,out]=>plan(root,block,first,end,expiry,mandatory,out),
        ["verify-plan",root,path,mandatory,sha]=>{
            let plan:Plan = serde_json::from_slice(&read(path)?).map_err(|e|e.to_string())?;
            ladder(root)?.verify(&plan,us(mandatory)?,sha)?;
            println!("plan matches the frozen ledger, SHA-256 {sha}");
            Ok(())
        }
        ["simulate",plan,script,out]=>{
            eprintln!("{}", audit::BANNER);
            let plan = serde_json::from_slice(&read(plan)?).map_err(|e|e.to_string())?;
            let script = serde_json::from_slice(&read(script)?).map_err(|e|e.to_string())?;
            let result = sim::run(&plan,&script)?;
            create(out,&result.log)?;
            println!("{} opportunities={} outstanding={} log_sha256={}",
                audit::BANNER,result.summary.census.opportunities,result.summary.outstanding,sha256(&result.log));
            Ok(())
        }
        ["replay",path]=>{
            let bytes=read(path)?;
            let info=audit::replay(&bytes).map_err(|why| {
                let header=bytes.split(|&b|b==b'\n').next().unwrap_or_default();
                if String::from_utf8_lossy(header).contains(audit::LABEL) {
                    format!("{} {why}",audit::BANNER)
                } else {why}
            })?;
            let label=if info.timer.is_some() {audit::BANNER} else {"EVENT REPLAY ONLY"};
            println!("{label} rows={} decisions={} exact=true log_sha256={}",
                info.rows_before_summary+1,info.decisions,sha256(&bytes));
            Ok(())
        }
        ["corpus"]=>{
            let mut out=io::BufWriter::new(io::stdout().lock());
            for line in io::stdin().lock().lines(){
                let c=serde_json::from_str(&line.map_err(|e|e.to_string())?).map_err(|e|e.to_string())?;
                case_answers(c,&mut out)?;
            }
            out.flush().map_err(|e|e.to_string())
        }
        _=>Err("mv_chooser corpus < snapshots.jsonl | plan ROOT BLOCK FIRST END E_US MANDATORY_US OUT | verify-plan ROOT PLAN MANDATORY_US SHA256 | simulate PLAN SCRIPT OUT | replay LOG".into())
    }
}
fn main(){
    if let Err(e)=run(){eprintln!("{e}"); std::process::exit(1)}
}
