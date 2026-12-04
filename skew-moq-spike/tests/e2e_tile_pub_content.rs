//! Scripted subscriptions only; no receiver policy, pose access or analyzer.
mod tile_probe_common;
use anyhow::{ensure,Result};
use moq_transport::{coding::TrackNamespace,serve::{Track as MoqTrack,TrackReaderMode,ServeError},session::{Subscribe,Session,SessionConfig,DataPriorityMapping}};
use sha2::{Digest,Sha256};
use skew_moq::e2e_tile::{contract::{Arm,Phase,Track},content::{Content,tracks},wire::{SubscriptionBinding,decode_control,decode_media},
    log::{LogRecord,Row,Production,Stage}};
use std::{collections::{BTreeMap,BTreeSet},path::{Path,PathBuf},sync::{Arc,Mutex},time::Duration};
use tokio::{sync::Notify,task::JoinSet};

const CATALOGUE_HASH:&str="4fe8de1342d36f1c4a9621f70383c338a901586c49530f2a1b4844cdd81f091f";
const POSE_HASH:&str="b9b82aeb3e32d70200905c3ce837f2c4739ebf93c998e2ac535d20ad19499052";
const CONTENT_ROOT:&str="/home/yjlee/Skew_offsync/e2e_tiles_20261201";
const WAVEFORM:&str="/home/yjlee/바탕화면/Skew/datasets/haptic/kartLeft8k_resynth.wav";
const SCRATCH:&str="/home/yjlee/Skew_offsync/work_20261201/w_e2e_pkg_d_clar13";

#[derive(Default)]
struct Received {
    objects:BTreeMap<(String,bool,u64),(u64,u64)>, // bytes including header, completion time
    activations:BTreeSet<String>,
    errors:Vec<String>,
}
async fn reader(track_reader:moq_transport::serve::TrackReader,track:Track,content:Arc<Content>,
    session:String,received:Arc<Mutex<Received>>,changed:Arc<Notify>,starved:bool,cancel_ready:Arc<Notify>)->Result<()> {
    let TrackReaderMode::Subgroups(mut groups)=track_reader.mode().await? else {anyhow::bail!("wrong track mode");};
    let mut readers=JoinSet::new();
    loop {
        tokio::select! {
            result=readers.join_next(),if !readers.is_empty()=>{result.unwrap()??;},
            next=groups.next()=>match next {
                Ok(Some(mut group))=>{
                    ensure!(group.priority==match track.as_str(){"haptic"=>0,"ctl"=>1,"base"=>2,_=>3},"wrong wire priority");
                    let track=track.clone();let content=content.clone();let session=session.clone();let received=received.clone();let changed=changed.clone();let cancel_ready=cancel_ready.clone();
                    let expected_reset=starved && group.group_id==0 && matches!(track.as_str(),"t3-v8"|"t4-v8");
                    readers.spawn(async move{
                        loop {
                            let mut object=match group.next().await {Ok(Some(o))=>o,Ok(None)|Err(ServeError::Done)=>break,Err(_) if expected_reset=>break,Err(e)=>return Err(e.into())};
                            let mut bytes=Vec::new();let mut reset=false;
                            loop {match object.read().await {
                                Ok(Some(chunk))=>{
                                    bytes.extend_from_slice(&chunk);
                                    if starved && track.as_str()=="t4-v8" && bytes.len()>=32 && skew_moq::unpack_header(&bytes).unwrap().seq==0 {
                                        cancel_ready.notify_one();
                                    }
                                },
                                Ok(None)=>break,
                                Err(_) if expected_reset=>{reset=true;break;},
                                Err(e)=>return Err(e.into()),
                            }}
                            if reset {break;}
                            let completed=skew_moq::now_us();
                            let (phase,index)=if track.as_str()=="ctl" {
                                let (_,phase,index,record)=decode_control(&bytes)?;
                                ensure!(record.session==session && record.incarnation==1,"activation identity mismatch");
                                received.lock().unwrap().activations.insert(record.track.to_string());changed.notify_one();
                                (phase,index)
                            }else{
                                let (_,phase,index,payload)=decode_media(&track,&bytes)?;
                                let expected=content.payload(&track,index)?;
                                ensure!(payload==expected.as_ref(),"payload bytes differ for {track}/{index}");
                                if track.as_str()!="haptic" {
                                    let descriptor=content.catalogue.payload(index as usize%300,&track)?;
                                    ensure!(format!("{:x}",Sha256::digest(payload))==descriptor.sha256,"wire content hash mismatch");
                                }
                                (phase,index)
                            };
                            ensure!(received.lock().unwrap().objects.insert((track.to_string(),phase==Phase::Warmup,index),(bytes.len() as u64,completed)).is_none(),"duplicate complete identity");
                        }
                        Ok::<(),anyhow::Error>(())
                    });
                },
                Ok(None)|Err(ServeError::Done)=>break,
                Err(_) if starved && track.as_str()=="t4-v8"=>break,
                Err(e)=>return Err(e.into()),
            }
        }
    }
    while let Some(result)=readers.join_next().await{result??;}
    Ok(())
}

fn fresh(arm:Arm)->PathBuf {
    let path=Path::new(SCRATCH).join(format!("full_{arm:?}_{}_{}",std::process::id(),skew_moq::now_us()));
    std::fs::create_dir(&path).unwrap();path
}
async fn full(arm:Arm,starved:bool)->Result<()> {
    publication(arm,starved,false).await
}
fn analyzer_audit(path:&Path,exit_code:i32)->Result<()> {
    // Import the supplied analyzer read-only, with bytecode writes disabled.
    // The receiver envelope is deliberately empty: this isolates publisher
    // lock order and is not an integrated receiver/scoring acceptance claim.
    let script=r#"
import hashlib, json, sys, types
from pathlib import Path
sys.path.insert(0, '/home/yjlee/바탕화면/Skew/scripts')
source_path = Path('/home/yjlee/바탕화면/Skew/scripts/e2e_tile_analyze.py')
# Read once so parallel analyzer edits cannot change the hash of executed code.
source = source_path.read_bytes()
a = types.ModuleType('e2e_tile_analyze')
a.__file__ = str(source_path)
sys.modules[a.__name__] = a
exec(compile(source, str(source_path), 'exec'), a.__dict__)
p = a.read_log(sys.argv[1])
snapshots = {(r['row']['phase'], r['row']['frame']): r['row'] for r in p if r['row']['kind'] == 'publisher_snapshot'}
anchors = {'warmup': 0, 'run': 0}
reversed_anchors = []
for r in p:
    row = r['row']
    if row['kind'] != 'production': continue
    obj = row['object']
    if obj['subscription']['track'] != 'haptic' or obj['frame'] % 3: continue
    key = (obj['phase'], obj['frame']//3)
    snapshot = snapshots[key]
    assert snapshot['reference_us'] == row['reference_us']
    anchors[obj['phase']] += 1
    if snapshot['production_lock_order'] >= row['production_lock_order']: reversed_anchors.append(key)
exit_code = int(sys.argv[2])
path = Path(sys.argv[1])
external = [json.loads(line) for line in path.with_suffix('.stdout').read_text().splitlines() if line.startswith('{')]
external = [r for r in external if r.get('schema') == 'e2e-finalisation-1' and r.get('session') == p[0]['session']]
assert external, 'missing external receipt'
timed_out = any(r['status'] == 'finalisation_timeout' for r in external)
last = external[-1]
complete = exit_code == 0 and not timed_out and last['status'] == 'completed'
digest = hashlib.sha256(path.read_bytes()).hexdigest()
receipt = dict(schema='e2e-receipt-1', attempt=p[0]['session'], endpoint='publisher', log_sha256=digest,
               status='completed' if complete else 'finalisation_timeout', exit_code=exit_code, finished_us=last['finished_us'])
path.with_suffix('.receipt.json').write_text(json.dumps(receipt, indent=2)+'\n')
# Evidence calls the analyzer's audit_order and full consistency_pass; no audit=False bypass.
e = a.Evidence(p, [dict(p[0], endpoint='receiver')], p[0]['row']['t0_us']+40_366_666,
               receipts={'publisher': receipt}, log_sha256={'publisher': digest})
orders = [r['row']['production_lock_order'] for r in p if 'production_lock_order' in r['row']]
result = dict(rows=len(p), ordinal_rows=len(orders), duplicates=len(orders)-len(set(orders)), reasons=e.cover['publisher'].reasons,
              anchors=anchors, reversed_anchors=reversed_anchors, consistency=e.consistency_counts(),
              has_contradiction=e.has_contradiction, diagnostics=e.diagnostics, publisher_receipt=e.receipts['publisher'],
              analyzer_sha256=hashlib.sha256(source).hexdigest())
print(json.dumps(result))
assert anchors['warmup'] == 90 and anchors['run'] > 0, result
if exit_code == 0:
    assert anchors['run'] == 1200, result
    assert e.receipts['publisher']['decision'] == 'completed', result
assert not reversed_anchors, result
assert result['duplicates'] == 0, result
assert all(x < y for x,y in zip(orders, orders[1:])), result
assert 'production_lock_order' not in result['reasons'], result
assert 'publisher_lock_event_order' not in result['reasons'], result
assert 'same_time_event_order' not in result['reasons'], result
assert not e.has_contradiction, result
"#;
    let result=std::process::Command::new("/home/yjlee/바탕화면/Skew/.venv/bin/python")
        .args(["-I","-B","-c",script]).arg(path).arg(exit_code.to_string()).output()?;
    std::fs::write(path.with_extension("analyzer-audit.json"),&result.stdout)?;
    ensure!(result.status.success(),"analyzer rejected actual publisher log: {} {}",
        String::from_utf8_lossy(&result.stdout),String::from_utf8_lossy(&result.stderr));
    Ok(())
}
async fn publication(arm:Arm,starved:bool,short:bool)->Result<()> {
    let scratch=fresh(arm);let session=format!("full-{arm:?}-{}",skew_moq::now_us());
    let content=Arc::new(Content::load(Path::new(CONTENT_ROOT),CATALOGUE_HASH,Path::new(WAVEFORM),arm)?);
    let phase_path=scratch.join("phase.json");let log_path=scratch.join("publisher.jsonl");
    let source=std::process::Command::new("git").args(["rev-parse","HEAD"]).current_dir(env!("CARGO_MANIFEST_DIR")).output()?;
    ensure!(source.status.success(),"source receipt");let source=String::from_utf8(source.stdout)?.trim().to_string();
    let fixture=Path::new(env!("CARGO_MANIFEST_DIR")).join("../moq-relay-ietf/tests/fixtures");
    let tls=moq_native_ietf::tls::Args{cert:vec![fixture.join("localhost-test-only.crt")],key:vec![fixture.join("localhost-test-only.key")],
        disable_verify:true,..Default::default()}.load()?;
    let socket=std::net::UdpSocket::bind("127.0.0.1:0")?;let addr=socket.local_addr()?;
    let mut endpoint=moq_native_ietf::quic::Endpoint::new(moq_native_ietf::quic::Config::with_socket(socket,None,tls)
        .with_congestion(moq_native_ietf::quic::CongestionChoice::Cubic))?;
    let mut server=endpoint.server.take().unwrap();
    let mut command=tokio::process::Command::new(env!("CARGO_BIN_EXE_e2e_tile_pub"));
    command.args(["--relay",&format!("https://{addr}"),"--run-id",&session,"--batch-id","scripted-loopback","--arm",&format!("{arm:?}"),
            "--content-root",CONTENT_ROOT,"--catalogue-sha256",CATALOGUE_HASH,"--pose-sha256",POSE_HASH,"--haptic-wav",WAVEFORM,
            "--phase-control",phase_path.to_str().unwrap(),"--out",log_path.to_str().unwrap(),"--source-commit",&source]);
    if starved {for spec in ["t9-v8:run:0:waiting","t1-v8:run:0:admitted","t2-v8:run:0:opening","t3-v8:run:0:writing","t4-v8:run:0:writing"]{
        command.args(["--withhold",spec]);
    }}
    let publication=command.stdout(std::process::Stdio::piped()).stderr(std::fs::File::create(scratch.join("publisher.stderr"))?).kill_on_drop(true).spawn()?;
    let (transport,_,kind)=tokio::time::timeout(Duration::from_secs(20),server.accept()).await?.context("inbound publisher")?;
    let (sub_session,_,subscriber)=Session::accept_with_config(transport,None,kind,SessionConfig{max_request_id:16384,data_priority_mapping:DataPriorityMapping::MoqtV2}).await?;
    let mut subscriber=subscriber.unwrap();let mut session_task=tokio::spawn(sub_session.run());
    let allocations=Arc::new(Mutex::new(Vec::new()));let a=allocations.clone();
    subscriber.observe_request_allocations(Arc::new(move|o|a.lock().unwrap().push(o)))?;
    let mut namespace=subscriber.published_namespace().await.context("publisher namespace")?;namespace.ok()?;
    let received=Arc::new(Mutex::new(Received::default()));let changed=Arc::new(Notify::new());
    let mut handles:BTreeMap<String,Subscribe>=BTreeMap::new();let mut readers=JoinSet::new();let cancel_ready=Arc::new(Notify::new());
    for track in tracks(arm) {
        let (writer,track_reader)=MoqTrack::new(TrackNamespace::from_utf8_path(&session),track.as_str()).produce();
        let handle=subscriber.subscribe_open_with_params(writer,SubscriptionBinding::encode(&session,1)?).await?;
        handles.insert(track.to_string(),handle);
        readers.spawn(reader(track_reader,track,content.clone(),session.clone(),received.clone(),changed.clone(),starved,cancel_ready.clone()));
    }
    tokio::time::timeout(Duration::from_secs(10),async{loop{
        let notified=changed.notified();if received.lock().unwrap().activations.len()==tracks(arm).len(){break;}notified.await;
    }}).await?;
    let created=skew_moq::now_us();let warmup=created+500_000;let t0=warmup+3_000_000;
    let phase=serde_json::json!({"schema":"tile-probe-phase-v1","batch_id":"scripted-loopback","run_id":session,"topology":"direct",
        "arm":format!("{arm:?}"),"frames":1200,"created_us":created,"warmup_start_us":warmup,"t0_us":t0});
    let temp=phase_path.with_extension("pending");std::fs::write(&temp,serde_json::to_vec(&phase)?)?;std::fs::rename(temp,&phase_path)?;
    if short {
        skew_moq::e2e_tile::publisher::sleep_until(t0+120_000).await;
        // A genuine early stop of the binary: no invented frame/log fixture.
        unsafe {libc::kill(publication.id().unwrap() as i32,libc::SIGTERM);}
    }
    if starved {
        // Unsubscribe only after the receiver observes the actual partial
        // application header of this exact frame; no guessed sleep interval.
        tokio::time::timeout(Duration::from_secs(6),cancel_ready.notified()).await?;
        drop(handles.remove("t4-v8").context("starved cancellation handle")?);
    }
    let output=tokio::time::timeout(Duration::from_secs(49),publication.wait_with_output()).await??;
    std::fs::write(scratch.join("publisher.stdout"),&output.stdout)?;
    if short {
        ensure!(output.status.code()==Some(1),"early stop is incomplete");
        readers.abort_all();while readers.join_next().await.is_some(){}
        session_task.abort();let _=session_task.await;
        analyzer_audit(&log_path,output.status.code().context("publisher exit code")?)?;
        return Ok(());
    }
    ensure!(output.status.success(),"publisher binary exit {}: {}",output.status,scratch.display());
    let stdout=String::from_utf8(output.stdout)?;
    let summary:serde_json::Value=serde_json::from_str(stdout.lines().last().context("process summary")?)?;
    ensure!(summary["log_complete"]==true && summary["within_exit_deadline"]==true,"incomplete process receipt");
    ensure!(summary["schema"]=="e2e-finalisation-1" && summary["status"]=="completed" && summary["exit_code"]==0
        && summary["deadline_us"]==t0+42_366_666 && summary["finished_us"].as_u64().is_some_and(|t|t<=t0+42_366_666),"external completion binding");
    while let Some(result)=tokio::time::timeout(Duration::from_secs(2),readers.join_next()).await? {
        if let Err(error)=result?{received.lock().unwrap().errors.push(error.to_string());}
    }
    session_task.abort();let _=(&mut session_task).await;
    ensure!(skew_moq::now_us()<=t0+42_366_666,"finalization missed H+2 seconds");
    let rows:Vec<LogRecord>=std::fs::read_to_string(&log_path)?.lines().map(LogRecord::from_json_line).collect::<Result<_>>()?;
    ensure!(matches!(&rows.first().context("opening missing")?.row,Row::Opening{source_commit,catalogue_sha256,pose_sha256,t0_us,arm:logged_arm,max_request_id,policies,..}
        if source_commit==&source && catalogue_sha256==CATALOGUE_HASH && pose_sha256==POSE_HASH && *t0_us==t0 && *logged_arm==arm
        && *max_request_id==16_384 && *policies==skew_moq::e2e_tile::log::EnginePolicies::clarification4()),"opening binding mismatch");
    ensure!(matches!(&rows.last().context("closing missing")?.row,Row::Closing{rows_before_closing,dropped_rows,io_errors,after_close,measurement_errors,producers_joined,clean,complete_through_us}
        if *rows_before_closing==rows.len() as u64-1 && (*dropped_rows,*io_errors,*after_close,*measurement_errors)==(0,0,0,0)
        && *producers_joined && *clean && *complete_through_us==t0+40_366_666),"closing reconciliation mismatch");
    let mut produced=BTreeMap::new();let mut handoff=BTreeSet::new();let mut terminal=0;let mut clocks=0;
    let mut final_balance=None;let mut publisher_uses=0;let mut late_over_5ms=0;let mut max_lateness_us=0;
    let mut terminal_stages=BTreeMap::new();let mut resets=BTreeSet::new();
    for (i,r) in rows.iter().enumerate(){
        ensure!(r.seq==i as u64 && r.processing_ordinal==i as u64,"evidence gap");
        match &r.row {
            Row::Production{object,production:Production::Produced{bytes_including_header},..}=>{
                ensure!(produced.insert((object.subscription.track.to_string(),object.phase==Phase::Warmup,object.frame),*bytes_including_header).is_none(),"duplicate production");
            },
            Row::HandoffCompleted{object,..}=>{ensure!(handoff.insert((object.subscription.track.to_string(),object.phase==Phase::Warmup,object.frame)),"duplicate handoff");},
            Row::Expiry{object,stage,..}|Row::Cancellation{object,stage,..}=>{
                terminal+=1;ensure!(terminal_stages.insert((object.subscription.track.to_string(),object.phase==Phase::Warmup,object.frame),
                    (matches!(&r.row,Row::Cancellation{..}),*stage)).is_none(),"duplicate terminal");
            },
            Row::Reset{object,..}=>{resets.insert((object.subscription.track.to_string(),object.phase==Phase::Warmup,object.frame));},
            Row::FrameClockLateness{late_us,over_5ms,..}=>{clocks+=1;late_over_5ms+=usize::from(*over_5ms);max_lateness_us=max_lateness_us.max(*late_us);},
            Row::ChargeBalance{outstanding_bytes,waiters,streams,admitted_bytes,released_bytes}=>{
                ensure!((*outstanding_bytes,*waiters,*streams)==(0,0,0)&&admitted_bytes==released_bytes,"charge leak");
                ensure!(final_balance.replace((*admitted_bytes,*released_bytes)).is_none(),"multiple final balances");
            },
            Row::RequestAllocation{uses_including_setup,exhausted,..}=>{
                ensure!(!exhausted && *uses_including_setup<4096,"publisher request budget");publisher_uses=publisher_uses.max(*uses_including_setup);
            },
            _=>{}
        }
    }
    let got=received.lock().unwrap();ensure!(got.errors.is_empty(),"scripted reader errors: {:?}",got.errors);
    ensure!(got.activations==tracks(arm).into_iter().map(|t|t.to_string()).collect(),"activation coverage mismatch");
    let (admitted_bytes,released_bytes)=final_balance.context("final balance missing")?;
    ensure!(publisher_uses>0,"allocator observations missing");
    let mut expected=BTreeSet::new();
    for track in tracks(arm) {
        if track.as_str()=="ctl" {continue;}
        let haptic=track.as_str()=="haptic";
        for i in 0..if haptic{3600}else if starved && track.as_str()=="t4-v8"{1}else{1200} {expected.insert((track.to_string(),false,i));}
        if matches!(track.as_str(),"base"|"haptic") {for i in 0..if haptic{270}else{90}{expected.insert((track.to_string(),true,i));}}
    }
    for ordinal in 0..tracks(arm).len() as u64 {expected.insert(("ctl".into(),true,ordinal));}
    ensure!(produced.keys().cloned().collect::<BTreeSet<_>>()==expected,"planned/produced identity mismatch");
    let mut expected_received=expected.clone();
    if starved {
        let specified=[("t9-v8",false,Stage::Waiting),("t1-v8",false,Stage::Admitted),("t2-v8",false,Stage::Opening),("t3-v8",false,Stage::Writing),("t4-v8",true,Stage::Writing)];
        let expected_stages=specified.into_iter().map(|(track,cancel,stage)|((track.to_string(),false,0),(cancel,stage))).collect::<BTreeMap<_,_>>();
        ensure!(terminal_stages==expected_stages,"starved terminal mismatch: {terminal_stages:?}");
        ensure!(resets==["t3-v8","t4-v8"].into_iter().map(|t|(t.to_string(),false,0)).collect(),"starved reset identity mismatch");
        for key in expected_stages.keys(){expected_received.remove(key);}
    } else {ensure!(terminal==0,"unexpected ample terminal");}
    ensure!(handoff==expected_received && got.objects.keys().cloned().collect::<BTreeSet<_>>()==expected_received,"identity coverage mismatch: produced={} handoff={} received={} terminals={terminal}",produced.len(),handoff.len(),got.objects.len());
    ensure!(clocks==5160,"nominal clock count");
    let mut base_timely=0;let mut haptic_timely=0;
    for ((track,warmup,index),(bytes,completed)) in &got.objects {
        ensure!(produced[&(track.clone(),*warmup,*index)]==*bytes,"byte reconciliation");
        if !warmup && (track=="base" || track=="haptic") {
            let at=t0+index*1_000_000/if track=="haptic"{90}else{30};
            if *completed<=at+100_000 {if track=="base"{base_timely+=1;}else{haptic_timely+=1;}}
        }
    }
    ensure!(base_timely>=1195 && haptic_timely>=3590,"frozen positive coverage failed");
    let uses=allocations.lock().unwrap();ensure!(uses.len()<4096 && uses.iter().all(|u|!u.exhausted),"allocation budget");
    let receipt=serde_json::json!({"arm":format!("{arm:?}"),"starved":starved,"planned":expected.len(),"produced":produced.len(),"handoff":handoff.len(),
        "received":got.objects.len(),"application_bytes":produced.values().sum::<u64>(),"terminal_events":terminal,"clock_rows":clocks,
        "base_within_100ms":base_timely,"haptic_within_100ms":haptic_timely,"receiver_allocator_uses":uses.len(),"publisher_allocator_uses":publisher_uses,
        "admitted_bytes":admitted_bytes,"released_bytes":released_bytes,"late_over_5ms":late_over_5ms,"max_lateness_us":max_lateness_us,
        "source_commit":source,"rows":rows.len(),"final_charge":0,"publisher_log":log_path});
    std::fs::write(scratch.join("reconciliation.json"),serde_json::to_vec_pretty(&receipt)?)?;
    analyzer_audit(&log_path,output.status.code().context("publisher exit code")?)?;
    println!("reconciliation: {receipt}");drop(handles);drop(namespace);Ok(())
}
use anyhow::Context;
#[tokio::test(flavor="multi_thread",worker_threads=4)]
async fn short_actual_publication_passes_analyzer_lock_audit()->Result<()>{publication(Arm::W,false,true).await}
#[tokio::test(flavor="multi_thread",worker_threads=4)]
#[ignore="real hash-bound content; full 40-second publication plus 3-second warmup"]
async fn full_length_real_content_t()->Result<()>{full(Arm::T,false).await}
#[tokio::test(flavor="multi_thread",worker_threads=4)]
#[ignore="real hash-bound content; full 40-second publication plus 3-second warmup"]
async fn full_length_real_content_w()->Result<()>{full(Arm::W,false).await}
#[tokio::test(flavor="multi_thread",worker_threads=4)]
#[ignore="real content; specified withheld frames and observed partial-object cancellation"]
async fn starved_binary_exact_stages()->Result<()>{full(Arm::T,true).await}
