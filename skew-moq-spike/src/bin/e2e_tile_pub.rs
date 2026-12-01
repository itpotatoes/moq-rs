//! Direct e2e tile pilot publisher. No pose reader, receiver policy or runner.
use anyhow::{ensure,Context,Result};
use clap::Parser;
use moq_native_ietf::{quic,tls};
use moq_transport::session::{Session,SessionConfig,DataPriorityMapping,PublicationStage};
use skew_moq::e2e_tile::{contract::{Arm,Phase,valid_sha256,MAX_REQUEST_ID},content::Content,
    publisher::{PublisherConfig,PublisherEngine,Withhold},publisher_log::PublisherLog,log::{Row,JoinOutcome,LifecyclePoint}};
use std::{path::PathBuf,sync::Arc,time::Duration};

#[derive(Parser)]
struct Args {
    /// Subscriber listener URL. The first pilot uses direct topology.
    #[arg(long)] relay:url::Url,
    #[arg(long)] run_id:String,
    #[arg(long)] batch_id:String,
    #[arg(long,value_parser=["T","W"])] arm:String,
    #[arg(long)] content_root:PathBuf,
    #[arg(long)] catalogue_sha256:String,
    /// Metadata supplied by the run ledger; the publisher never opens a pose.
    #[arg(long)] pose_sha256:String,
    #[arg(long)] haptic_wav:PathBuf,
    #[arg(long)] phase_control:PathBuf,
    #[arg(long)] out:PathBuf,
    /// Source receipt of the binary, supplied by the build/runner.
    #[arg(long)] source_commit:String,
    #[arg(long,default_value_t=30)] setup_timeout_s:u64,
    /// Test fixture: track:phase:frame:waiting|admitted|opening|writing. Repeatable.
    #[arg(long)] withhold:Vec<String>,
}
fn withhold(spec:&str)->Result<Withhold> {
    let parts:Vec<_>=spec.split(':').collect();ensure!(parts.len()==4,"bad --withhold syntax");
    let track:skew_moq::e2e_tile::contract::Track=parts[0].parse()?;
    ensure!(!matches!(track.as_str(),"ctl"|"haptic"),"withhold requires expiring visual class");
    let phase=match parts[1]{"warmup"=>Phase::Warmup,"run"=>Phase::Run,_=>anyhow::bail!("bad withhold phase")};
    let frame=parts[2].parse()?;
    let stage=match parts[3]{"waiting"=>PublicationStage::Waiting,"admitted"=>PublicationStage::Admitted,
        "opening"=>PublicationStage::Opening,"writing"=>PublicationStage::Writing,_=>anyhow::bail!("bad withhold stage")};
    ensure!(stage!=PublicationStage::Waiting || track.as_str()!="base","base bypasses waiting");
    ensure!(frame<if phase==Phase::Run{1200}else{90},"withhold frame out of range");
    Ok(Withhold{track,phase,frame,stage})
}
async fn run()->Result<i32> {
    let args=Args::parse();
    ensure!(args.setup_timeout_s>0 && args.source_commit.len()==40 && args.source_commit.bytes().all(|b|b.is_ascii_hexdigit())
        && valid_sha256(&args.catalogue_sha256) && valid_sha256(&args.pose_sha256),"invalid source/hash/timeout binding");
    for id in [&args.run_id,&args.batch_id] {ensure!(!id.is_empty() && id.len()<=128 && id.bytes().all(|b|b.is_ascii_alphanumeric()||b"._-".contains(&b)),"invalid run identity");}
    let arm=if args.arm=="T"{Arm::T}else{Arm::W};
    let withhold=args.withhold.iter().map(|s|withhold(s)).collect::<Result<Vec<_>>>()?;
    let content=Arc::new(Content::load(&args.content_root,&args.catalogue_sha256,&args.haptic_wav,arm)?);
    let log=PublisherLog::create(&args.out,&args.run_id)?;
    let host_clock_id=std::fs::read_to_string("/proc/sys/kernel/random/boot_id")?.trim().to_owned();
    let (stop,stopped)=tokio::sync::watch::channel(false);
    let signal_stop=stop.clone();
    let signal=tokio::spawn(async move{
        let mut terminate=tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())?;
        tokio::select!{_=tokio::signal::ctrl_c()=>{},_=terminate.recv()=>{}}
        let _=signal_stop.send(true);Ok::<(),std::io::Error>(())
    });
    let timeout=Duration::from_secs(args.setup_timeout_s);
    let tls=tls::Args{disable_verify:true,..Default::default()}.load()?;
    let config=quic::Config::new("[::]:0".parse()?,None,tls)?.with_congestion(quic::CongestionChoice::Cubic);
    let endpoint=quic::Endpoint::new(config)?;
    let setup=async{
        let (transport,_,kind)=endpoint.client.connect(&args.relay,None).await?;
        Ok::<_,anyhow::Error>(Session::connect_with_config(transport,None,kind,SessionConfig{
            max_request_id:MAX_REQUEST_ID,data_priority_mapping:DataPriorityMapping::MoqtV2}).await?)
    };
    let (session,publisher,_)=tokio::time::timeout(timeout,setup).await.context("session setup timeout")??;
    let session_stop=stop.clone();
    let mut session_task=tokio::spawn(async move{let result=session.run().await;let _=session_stop.send(true);result});
    let engine=PublisherEngine::new(PublisherConfig{session:args.run_id.clone(),batch:args.batch_id,arm,phase_path:args.phase_control,
        source_commit:args.source_commit,pose_sha256:args.pose_sha256,host_clock_id,withhold,setup_timeout:timeout},content,log.clone());
    let result=engine.run(publisher,stopped).await;
    let forced=!session_task.is_finished();if forced{session_task.abort();}
    let joined=(&mut session_task).await;
    let outcome=match joined{Ok(_)=>JoinOutcome::Completed,Err(e) if e.is_cancelled()=>JoinOutcome::CancelledAndJoined,Err(_)=>{log.error();JoinOutcome::Panicked}};
    log.emit(skew_moq::now_us(),Row::TaskJoin{task:"MoQ session".into(),forced,outcome});
    let forced=!signal.is_finished();if forced{signal.abort();}
    let outcome=match signal.await {
        Ok(Ok(()))=>JoinOutcome::Completed,
        Ok(Err(_))=>{log.error();JoinOutcome::Completed},
        Err(error) if error.is_cancelled()=>JoinOutcome::CancelledAndJoined,
        Err(_)=>{log.error();JoinOutcome::Panicked},
    };
    log.emit(skew_moq::now_us(),Row::TaskJoin{task:"signal handler".into(),forced,outcome});
    log.emit(skew_moq::now_us(),Row::Lifecycle{point:LifecyclePoint::Finalized,effective_us:skew_moq::now_us(),identities:Vec::new()});
    let through=result.as_ref().copied().unwrap_or(0);
    if result.is_err(){log.error();}
    if engine.final_deadline_us().is_some_and(|t|skew_moq::now_us()>t){log.error();}
    let closed=log.close(through,true);
    let clean=matches!(closed,Ok(true));
    let within_exit_deadline=engine.final_deadline_us().is_some_and(|t|skew_moq::now_us()<=t);
    println!("{}",serde_json::json!({"event":"publisher_end","session":args.run_id,"log_complete":clean,
        "within_exit_deadline":within_exit_deadline,"measurement_errors":log.measurement_errors(),"result":if result.is_ok()&&clean&&within_exit_deadline{"succeeded"}else{"failed"}}));
    if let Err(error)=result{eprintln!("publisher: {error:#}");}
    if let Err(error)=closed{eprintln!("publisher log: {error:#}");}
    Ok(if clean&&within_exit_deadline{0}else{1})
}
#[tokio::main]
async fn main(){match run().await{Ok(code)=>std::process::exit(code),Err(error)=>{eprintln!("e2e_tile_pub: {error:#}");std::process::exit(1);}}}
