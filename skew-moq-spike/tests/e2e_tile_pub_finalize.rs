//! A fresh OS process must terminate even inside blocking sink operations.
use std::{fs::{File,OpenOptions},io::{Read,Write},os::unix::net::UnixStream,path::PathBuf,time::{Duration,Instant}};
use skew_moq::e2e_tile::{finalization::Finalization,publisher_log::{PublisherLog,LogOutput},
    contract::Arm,log::{Row,EnginePolicies}};

struct StalledOutput {file:File,mode:String,syncs:u64,socket:UnixStream,_peer:UnixStream}
impl StalledOutput {
    fn block(&mut self){let mut byte=[0];self.socket.read_exact(&mut byte).unwrap();}
}
impl Write for StalledOutput {
    fn write(&mut self,bytes:&[u8])->std::io::Result<usize>{
        if self.mode=="write" {
            // Match the review's unread-socket fault: eventually a real write
            // syscall blocks on the full socket, with its peer kept alive.
            let fill=[0;65_536];loop {self.socket.write_all(&fill)?;}
        }
        self.file.write(bytes)
    }
    fn flush(&mut self)->std::io::Result<()>{if self.mode=="flush"{self.block();}self.file.flush()}
}
impl LogOutput for StalledOutput {
    fn sync_all(&mut self)->std::io::Result<()>{
        self.syncs+=1;
        if self.mode=="before_sync" && self.syncs==1 || self.mode=="after_sync" && self.syncs==2 {self.block();}
        self.file.sync_all()
    }
}
#[test]
fn blocked_writer_child(){
    let Ok(mode)=std::env::var("E2E_FINALIZE_CHILD") else{return;};
    let path=PathBuf::from(std::env::var_os("E2E_FINALIZE_PATH").unwrap());
    let file=OpenOptions::new().write(true).create_new(true).open(path).unwrap();
    let (socket,peer)=UnixStream::pair().unwrap();
    let logger=PublisherLog::with_output(Box::new(StalledOutput{file,mode,syncs:0,socket,_peer:peer}),"blocked-writer").unwrap();
    let deadline=skew_moq::now_us()+300_000;
    let completion=Finalization::arm("blocked-writer",deadline);
    logger.open(Row::Opening{source_commit:"a".repeat(40),catalogue_sha256:"b".repeat(64),pose_sha256:"c".repeat(64),
        t0_us:1,arm:Arm::W,host_clock_id:"injected-sink".into(),clock:"CLOCK_MONOTONIC".into(),
        max_request_id:16384,policies:EnginePolicies::clarification4()}).unwrap();
    let clean=logger.close(1,true).unwrap();
    completion.finish_and_exit(clean,0);
}
#[test]
fn process_deadline_overrides_blocked_write_flush_and_both_fsync_positions(){
    let root=PathBuf::from("/home/yjlee/Skew_offsync/work_20261201/w_e2e_pkg_d_clar13");
    let mut failures=Vec::new();
    for mode in ["write","flush","before_sync","after_sync","complete"] {
        let path=root.join(format!("blocked_{mode}_{}_{}.jsonl",std::process::id(),skew_moq::now_us()));
        let begin=Instant::now();
        let mut child=std::process::Command::new(std::env::current_exe().unwrap())
            .args(["--exact","blocked_writer_child","--nocapture"])
            .env("E2E_FINALIZE_CHILD",mode).env("E2E_FINALIZE_PATH",&path)
            .stdout(std::process::Stdio::piped()).stderr(std::process::Stdio::piped()).spawn().unwrap();
        while child.try_wait().unwrap().is_none() && begin.elapsed()<Duration::from_millis(1300) {
            std::thread::sleep(Duration::from_millis(5));
        }
        let hung=child.try_wait().unwrap().is_none();if hung{child.kill().unwrap();}
        let output=child.wait_with_output().unwrap();
        let stdout=String::from_utf8(output.stdout).unwrap();
        std::fs::write(path.with_extension("stdout"),&stdout).unwrap();
        let receipt=stdout.lines().filter_map(|s|serde_json::from_str::<serde_json::Value>(s).ok()).last();
        let complete=mode=="complete";
        let expected=if complete{0}else{124};
        let good=!hung && output.status.code()==Some(expected) && receipt.as_ref().is_some_and(|r|
            r["schema"]=="e2e-finalisation-1" && r["exit_code"]==expected
            && r["status"]==if complete{"completed"}else{"finalisation_timeout"}
            && r["finished_us"].as_u64().zip(r["deadline_us"].as_u64()).is_some_and(|(t,d)|if complete{t<=d}else{t>d && t-d<200_000}));
        if !good {failures.push(format!("{mode}: hung={hung}, exit={:?}, receipt={receipt:?}",output.status.code()));}
        let file=std::fs::read_to_string(&path).unwrap();
        assert_eq!(file.lines().any(|s|s.contains("\"kind\":\"closing\"")),complete || mode=="after_sync","{mode}");
    }
    assert!(failures.is_empty(),"deadline/receipt failures: {failures:?}");
}
