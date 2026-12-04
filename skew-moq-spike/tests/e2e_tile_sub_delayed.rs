//! Full real-engine C11 regression. Delays are confined to the test observer.
mod tile_probe_common;
use std::{collections::BTreeMap,path::{Path,PathBuf},sync::{Arc,Mutex,atomic::{AtomicUsize,Ordering}},time::Duration};
use moq_transport::{object_trace::{self,Boundary,ControlDirection,ControlMessage},serve::SubgroupObject};
use skew_moq::e2e_tile::{contract::Arm,content::Content,publisher::{PublisherConfig,PublisherEngine,PhaseFile,HORIZON_OFFSET_US},
    receiver::{ReceiverConfig,ReceiverEngine},publisher_log::PublisherLog,log::{Row,LifecyclePoint},wire::SubscriptionBinding};

const ROOT:&str="/home/yjlee/바탕화면/Skew";
const SCRATCH:&str="/home/yjlee/Skew_offsync/work_20261201/w_e2e_pkg_d_clar13";
const DATA:&str="/home/yjlee/Skew_offsync/e2e_tiles_20261201";
const CAT:&str="4fe8de1342d36f1c4a9621f70383c338a901586c49530f2a1b4844cdd81f091f";
const POSE:&str="b9b82aeb3e32d70200905c3ce837f2c4739ebf93c998e2ac535d20ad19499052";
struct Delay {
    session:String,subscriptions:Mutex<BTreeMap<u64,(String,u64)>>,stage:AtomicUsize,
    evidence:Mutex<Vec<serde_json::Value>>,
}
impl object_trace::Observer for Delay {
    fn now_us(&self)->u64 {skew_moq::now_us()}
    fn record(&self,_:Boundary,_:&Arc<SubgroupObject>,_:u64,_:u64){}
    fn observes_control(&self)->bool {true}
    fn record_control(&self,d:ControlDirection,m:ControlMessage<'_>,_:u64,_:u64,_:Option<u64>) {
        if let ControlMessage::Subscribe(s)=m {
            if let Ok(binding)=SubscriptionBinding::decode(&s.params,&self.session) {
                self.subscriptions.lock().unwrap().insert(s.id,(s.track_name.to_string(),binding.incarnation));
            }
        }
        if let (ControlDirection::Received,ControlMessage::SubscribeOk(s))=(d,m) {
            let entry=self.subscriptions.lock().unwrap().get(&s.id).cloned();
            if let Some((track,inc))=entry {
                let stage=self.stage.load(Ordering::SeqCst);
                if track.starts_with('t') && (stage==0 || stage==1 && inc>=2)
                    && self.stage.compare_exchange(stage,stage+1,Ordering::SeqCst,Ordering::SeqCst).is_ok() {
                    let begin=skew_moq::now_us();let delay=if stage==0 {750}else{350};
                    // Bounded fault gate only in this test process: the actor and
                    // publisher run on other workers, while peer answer dispatch
                    // and the receiver session's queued control traffic wait.
                    std::thread::sleep(Duration::from_millis(delay));
                    self.evidence.lock().unwrap().push(serde_json::json!({"request":s.id,"track":track,
                        "incarnation":inc,"begin_us":begin,"end_us":skew_moq::now_us(),"delay_ms":delay}));
                }
            }
        }
    }
}

#[tokio::test(flavor="multi_thread",worker_threads=8)]
async fn delayed_engine_child() {
    let Some(directory)=std::env::var_os("C11_DELAY_DIR").map(PathBuf::from) else{return;};
    let source=String::from_utf8(std::process::Command::new("git").args(["rev-parse","HEAD"])
        .current_dir(Path::new(env!("CARGO_MANIFEST_DIR")).parent().unwrap()).output().unwrap().stdout).unwrap().trim().to_string();
    let session=format!("c11-delay-{}",std::process::id());let batch="c11-delayed-answer";
    let content=Arc::new(Content::load(Path::new(DATA),CAT,&Path::new(ROOT).join("datasets/haptic/kartLeft8k_resynth.wav"),Arm::T).unwrap());
    let mut pair=tile_probe_common::pilot_pair(16384,16384).await;
    let delay=Arc::new(Delay {session:session.clone(),subscriptions:Mutex::new(BTreeMap::new()),stage:AtomicUsize::new(0),evidence:Mutex::new(Vec::new())});
    assert!(object_trace::install(delay.clone()).is_ok());
    let created=skew_moq::now_us();let t0=created+5_000_000;let horizon=t0+HORIZON_OFFSET_US;
    let phase=PhaseFile {schema:"tile-probe-phase-v1".into(),batch_id:batch.into(),run_id:session.clone(),
        topology:"direct".into(),arm:"T".into(),frames:1200,created_us:created,warmup_start_us:t0-3_000_000,t0_us:t0};
    let phase_path=directory.join("phase.json");
    std::fs::write(&phase_path,serde_json::to_vec_pretty(&serde_json::json!({"schema":phase.schema,"batch_id":phase.batch_id,
        "run_id":phase.run_id,"topology":phase.topology,"arm":phase.arm,"frames":phase.frames,
        "created_us":created,"warmup_start_us":phase.warmup_start_us,"t0_us":t0})).unwrap()).unwrap();
    let ledger=std::process::Command::new(Path::new(ROOT).join(".venv/bin/python"))
        .args(["-I","-B","-X"]).arg(format!("pycache_prefix={SCRATCH}/pycache"))
        .arg(Path::new(ROOT).join("analysis_workspace/20261201_e2e_tile_system/pkg_d/run_loopback.py"))
        .args(["--tool","ledger","--arm","T","--pose","P1","--schedule","LOOPBACK_UNSHAPED","--t0-us",&t0.to_string(),
            "--catalogue-sha256",CAT,"--reference-100-sha256","34dfb75bb50d768ad34a9ae0171334dc3c49900afc2e077f37700854c865a596",
            "--reference-150-sha256","9dba9b01c8e302f44ebd50167bab312c92b3450ee8620186678ea00177c11717","--out"])
        .arg(directory.join("ledger.json")).output().unwrap();assert!(ledger.status.success());
    let pub_log=PublisherLog::create(&directory.join("publisher.jsonl"),&session).unwrap();
    let rx_log=PublisherLog::create_receiver(&directory.join("receiver.jsonl"),&session).unwrap();
    let engine=PublisherEngine::new(PublisherConfig {session:session.clone(),batch:batch.into(),arm:Arm::T,phase_path:phase_path.clone(),
        source_commit:source.clone(),pose_sha256:POSE.into(),host_clock_id:"c11-loopback".into(),withhold:Vec::new(),setup_timeout:Duration::from_secs(10),process_watchdog:false},content.clone(),pub_log.clone());
    let mut receiver=ReceiverEngine::new(ReceiverConfig {session:session.clone(),batch:batch.into(),arm:Arm::T,fixed:false,
        phase_path,pose_path:Path::new(DATA).join("pose/P1.npy"),pose_sha256:POSE.into(),source_commit:source,
        host_clock_id:"c11-loopback".into(),setup_timeout:Duration::from_secs(10)},content,rx_log.clone());
    let (_stop,stopped)=tokio::sync::watch::channel(false);
    let (_pub_stop,pub_stopped)=skew_moq::e2e_tile::publisher::stop::channel();
    let (published,received)=tokio::join!(engine.run(pair.publisher.clone(),pub_stopped),receiver.run(pair.subscriber.clone(),stopped));
    assert_eq!(published.unwrap(),horizon);assert_eq!(received.unwrap(),horizon);
    pair.pub_session.shutdown().await;pair.sub_session.shutdown().await;
    let mut receipts=Vec::new();
    for (endpoint,log) in [("publisher",pub_log),("receiver",rx_log)] {
        let now=skew_moq::now_us();log.emit(now,Row::Lifecycle {point:LifecyclePoint::Finalized,effective_us:now,identities:Vec::new()});
        assert!(log.close(horizon,true).unwrap());
        receipts.push(serde_json::json!({"endpoint":endpoint,"session":session,"status":"completed","finished_us":skew_moq::now_us(),"deadline_us":horizon+2_000_000}));
    }
    std::fs::write(directory.join("delay_gate.json"),serde_json::to_vec_pretty(&*delay.evidence.lock().unwrap()).unwrap()).unwrap();
    std::fs::write(directory.join("endpoint_finish.json"),serde_json::to_vec_pretty(&receipts).unwrap()).unwrap();
    assert_eq!(delay.stage.load(Ordering::SeqCst),2);
    // Receiver's genuine process watchdog remains armed; both logs are synced
    // and both session tasks joined before the child ends. Parent writes receipts.
    std::process::exit(0);
}

#[test]
#[ignore="full real-content delayed-answer regression; heavy.lock required"]
fn delayed_answers_over_real_transport_have_no_false_refusal_histories() {
    let directory=Path::new(SCRATCH).join(format!("delayed_{}_{}",std::process::id(),skew_moq::now_us()));
    std::fs::create_dir(&directory).unwrap();
    println!("C11_DELAYED {}",directory.display());
    let output=std::process::Command::new(std::env::current_exe().unwrap())
        .args(["--exact","delayed_engine_child","--nocapture"]).env("C11_DELAY_DIR",&directory).output().unwrap();
    std::fs::write(directory.join("child.stdout"),output.stdout).unwrap();std::fs::write(directory.join("child.stderr"),output.stderr).unwrap();
    assert!(output.status.success(),"child failed: {directory:?}");
    let analyzed=std::process::Command::new(Path::new(ROOT).join(".venv/bin/python")).args(["-I","-B","-X"]).arg(format!("pycache_prefix={SCRATCH}/pycache"))
        .arg(Path::new(ROOT).join("analysis_workspace/20261201_e2e_tile_system/pkg_d/analyze_delayed.py"))
        .arg(&directory).output().unwrap();
    std::fs::write(directory.join("analysis.stdout"),analyzed.stdout).unwrap();std::fs::write(directory.join("analysis.stderr"),analyzed.stderr).unwrap();
    assert!(analyzed.status.success(),"e8 rejects delayed-answer history: {directory:?}");
}
