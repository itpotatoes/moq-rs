//! Receiver process entry: only this entry supplies the externally agreed pose path.
use anyhow::{ensure,Context,Result};
use clap::Parser;
use moq_native_ietf::{quic,tls};
use moq_transport::session::{Session,SessionConfig,DataPriorityMapping};
use skew_moq::e2e_tile::{contract::{Arm,MAX_REQUEST_ID,valid_sha256},content::Content,
    receiver::{ReceiverConfig,ReceiverEngine,spawn_receiver_session},publisher_log::PublisherLog,finalization::Finalization,
    log::{Row,LifecyclePoint,JoinOutcome}};
use std::{path::PathBuf,sync::Arc,time::Duration};

#[derive(Parser)]
struct Args {
    #[arg(long,default_value="127.0.0.1:0")] listen:std::net::SocketAddr,
    #[arg(long)] cert:PathBuf,#[arg(long)] key:PathBuf,
    #[arg(long)] run_id:String,#[arg(long)] batch_id:String,
    #[arg(long,value_parser=["T","W"])] arm:String,
    #[arg(long)] fixed_rung:bool,
    #[arg(long)] content_root:PathBuf,#[arg(long)] catalogue_sha256:String,
    #[arg(long)] pose:PathBuf,#[arg(long)] pose_sha256:String,#[arg(long)] haptic_wav:PathBuf,
    #[arg(long)] phase_control:PathBuf,#[arg(long)] out:PathBuf,#[arg(long)] source_commit:String,
    #[arg(long,default_value_t=30)] setup_timeout_s:u64,
}
async fn run()->Result<()> {
    let args=Args::parse();
    ensure!(args.setup_timeout_s>0 && args.source_commit.len()==40 && args.source_commit.bytes().all(|b|b.is_ascii_hexdigit())
        && valid_sha256(&args.catalogue_sha256) && valid_sha256(&args.pose_sha256),"invalid source/hash/timeout binding");
    for id in [&args.run_id,&args.batch_id] {ensure!(!id.is_empty() && id.len()<=128 && id.bytes().all(|b|b.is_ascii_alphanumeric()||b"._-".contains(&b)),"invalid run identity");}
    let arm=if args.arm=="T"{Arm::T}else{Arm::W};
    let content=Arc::new(Content::load(&args.content_root,&args.catalogue_sha256,&args.haptic_wav,arm)?);
    let log=PublisherLog::create_receiver(&args.out,&args.run_id)?;
    let tls=tls::Args {cert:vec![args.cert],key:vec![args.key],disable_verify:true,..Default::default()}.load()?;
    let socket=std::net::UdpSocket::bind(args.listen)?;let addr=socket.local_addr()?;
    let mut endpoint=quic::Endpoint::new(quic::Config::with_socket(socket,None,tls).with_congestion(quic::CongestionChoice::Cubic))?;
    let mut server=endpoint.server.take().context("TLS listener unavailable")?;
    println!("{}",serde_json::json!({"event":"listening","session":args.run_id,"address":addr.to_string()}));
    let timeout=Duration::from_secs(args.setup_timeout_s);
    let (transport,_,kind)=tokio::time::timeout(timeout,server.accept()).await?.context("publisher did not connect")?;
    let (session,_,subscriber)=Session::accept_with_config(transport,None,kind,SessionConfig {max_request_id:MAX_REQUEST_ID,data_priority_mapping:DataPriorityMapping::MoqtV2}).await?;
    let subscriber=subscriber.context("session has no subscriber")?;
    let (stop,stopped)=tokio::sync::watch::channel(false);
    let (session_task,ended)=spawn_receiver_session(session,subscriber.clone());
    let signal=tokio::spawn(async move {
        let mut terminate=tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())?;
        tokio::select! {_=tokio::signal::ctrl_c()=>{},_=terminate.recv()=>{}}
        let _=stop.send(true);Ok::<_,std::io::Error>(())
    });
    let mut engine=ReceiverEngine::new(ReceiverConfig {session:args.run_id.clone(),batch:args.batch_id,arm,fixed:args.fixed_rung,
        phase_path:args.phase_control,pose_path:args.pose,pose_sha256:args.pose_sha256,source_commit:args.source_commit,
        host_clock_id:std::fs::read_to_string("/proc/sys/kernel/random/boot_id")?.trim().into(),setup_timeout:timeout},content,log.clone());
    engine.observe_session_end(ended);
    let result=engine.run(subscriber,stopped).await;
    let forced=!session_task.is_finished();if forced{session_task.abort();}
    let outcome=match session_task.await {Ok(_)=>JoinOutcome::Completed,Err(e) if e.is_cancelled()=>JoinOutcome::CancelledAndJoined,Err(_)=>{log.error();JoinOutcome::Panicked}};
    log.emit(skew_moq::now_us(),Row::TaskJoin {task:"MoQ session".into(),forced,outcome});
    let forced=!signal.is_finished();if forced{signal.abort();}
    let outcome=match signal.await {Ok(Ok(()))=>JoinOutcome::Completed,Err(e) if e.is_cancelled()=>JoinOutcome::CancelledAndJoined,_=>{log.error();JoinOutcome::Panicked}};
    log.emit(skew_moq::now_us(),Row::TaskJoin {task:"signal handler".into(),forced,outcome});
    log.emit(skew_moq::now_us(),Row::Lifecycle {point:LifecyclePoint::Finalized,effective_us:skew_moq::now_us(),identities:Vec::new()});
    if let Err(error)=&result{log.error();eprintln!("receiver: {error:#}");}
    let closed=log.close(result.as_ref().copied().unwrap_or(0),true);
    let clean=matches!(closed,Ok(true)) && result.is_ok();
    if let Err(error)=closed{eprintln!("receiver log: {error:#}");}
    if let Some(finalization)=&engine.finalization{finalization.finish_receiver_and_exit(clean,log.measurement_errors());}
    Finalization::receiver_failed_before_phase(&args.run_id,log.measurement_errors());
}
#[tokio::main]
async fn main(){if let Err(error)=run().await{eprintln!("e2e_tile_sub: {error:#}");std::process::exit(1);}}
