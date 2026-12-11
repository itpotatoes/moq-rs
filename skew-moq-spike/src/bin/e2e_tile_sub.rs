//! Receiver process entry: only this entry supplies the externally agreed pose path.
use anyhow::{ensure,Context,Result};
use clap::Parser;
use moq_native_ietf::{quic,tls};
use moq_transport::session::{Session,SessionConfig,DataPriorityMapping};
use skew_moq::e2e_tile::{contract::{Arm,MAX_REQUEST_ID,valid_sha256},content::Content,
    receiver::{ReceiverConfig,ReceiverEngine,spawn_receiver_session_observed},publisher_log::PublisherLog,finalization::Finalization,
    log::{Row,LifecyclePoint,JoinOutcome,Endpoint as LogEndpoint},socket_receipt::{self,SocketProbe}};
use std::{os::fd::AsFd,path::PathBuf,sync::Arc,time::Duration};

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
    #[arg(long)] transport_record:Option<PathBuf>,
    #[arg(long,default_value_t=65_536,value_parser=clap::value_parser!(u32))] max_concurrent_uni_streams:u32,

}
async fn run(args:Args)->Result<()> {
    ensure!(matches!(args.max_concurrent_uni_streams,100|65_536),"pilot stream limit must be 100 or 65536");
    ensure!(args.setup_timeout_s>0 && args.source_commit.len()==40 && args.source_commit.bytes().all(|b|b.is_ascii_hexdigit())
        && valid_sha256(&args.catalogue_sha256) && valid_sha256(&args.pose_sha256),"invalid source/hash/timeout binding");
    for id in [&args.run_id,&args.batch_id] {ensure!(!id.is_empty() && id.len()<=128 && id.bytes().all(|b|b.is_ascii_alphanumeric()||b"._-".contains(&b)),"invalid run identity");}
    let arm=if args.arm=="T"{Arm::T}else{Arm::W};
    let content=Arc::new(Content::load(&args.content_root,&args.catalogue_sha256,&args.haptic_wav,arm)?);
    // seq 1 (socket_receipt) is reserved; the log cannot open until it is supplied.
    let log=PublisherLog::create_receiver_with_head(&args.out,&args.run_id)?;
    let tls=tls::Args {cert:vec![args.cert],key:vec![args.key],disable_verify:true,..Default::default()}.load()?;
    let socket=std::net::UdpSocket::bind(args.listen)?;let addr=socket.local_addr()?;
    let config=skew_moq::e2e_tile::endpoint::receiver(socket,tls).with_max_concurrent_uni_streams(args.max_concurrent_uni_streams);
    let (config,mut telemetry)=if args.transport_record.is_some(){let (c,t)=config.with_telemetry();(c,Some(t))}else{(config,None)};
    let mut recording=None;
    // The duplicate is taken before the socket moves into Quinn, read once
    // after the endpoint exists and before accepting, then released. The
    // address is the one already looked up above.
    let probe=SocketProbe::capture(config.socket.as_fd(),addr);
    let mut endpoint=quic::Endpoint::new(config)?;
    let (receipt_us,receipt)=socket_receipt::read_once(probe,LogEndpoint::Receiver);
    log.supply_head(receipt_us,receipt)?;
    let mut server=endpoint.server.take().context("TLS listener unavailable")?;
    println!("{}",serde_json::json!({"event":"listening","session":args.run_id,"address":addr.to_string()}));
    let timeout=Duration::from_secs(args.setup_timeout_s);
    let (transport,_,kind)=tokio::time::timeout(timeout,server.accept()).await?.context("publisher did not connect")?;
    if let Some(path)=&args.transport_record {
        let handle=telemetry.as_mut().unwrap().recv().await.context("native telemetry unavailable")?;
        let active=skew_moq::e2e_tile::transport_record::Recording::start(path,&args.run_id,"receiver",&args.source_commit,Vec::new(),handle)?;
        log.attach_transport(active.record.clone())?;recording=Some(active);
    }
    let (session,_,subscriber)=Session::accept_with_config(transport,None,kind,SessionConfig {max_request_id:MAX_REQUEST_ID,data_priority_mapping:DataPriorityMapping::MoqtV2}).await?;
    let subscriber=subscriber.context("session has no subscriber")?;
    let (stop,stopped)=tokio::sync::watch::channel(false);
    let session_observation=Arc::new(skew_moq::e2e_tile::transport_record::SessionTaskObserver::default());
    let (session_task,ended)=spawn_receiver_session_observed(session,subscriber.clone(),recording.as_ref().map(|_|session_observation.clone()));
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
    let joined=session_task.await;
    let observed_session_task=session_observation.end(joined.as_ref().is_err_and(|e|e.is_cancelled())&&result.is_ok());
    let outcome=match joined {Ok(_)=>JoinOutcome::Completed,Err(e) if e.is_cancelled()=>JoinOutcome::CancelledAndJoined,Err(_)=>{log.error();JoinOutcome::Panicked}};
    log.emit(skew_moq::now_us(),Row::TaskJoin {task:"MoQ session".into(),forced,outcome});
    let forced=!signal.is_finished();if forced{signal.abort();}
    let outcome=match signal.await {Ok(Ok(()))=>JoinOutcome::Completed,Err(e) if e.is_cancelled()=>JoinOutcome::CancelledAndJoined,_=>{log.error();JoinOutcome::Panicked}};
    log.emit(skew_moq::now_us(),Row::TaskJoin {task:"signal handler".into(),forced,outcome});
    let transport_deadline=engine.finalization.as_ref().map(|f|f.deadline_us).unwrap_or_else(||skew_moq::now_us()+1_000_000);
    if let Some(active)=&mut recording {if let Err(error)=active.stop(transport_deadline).await {log.error();eprintln!("transport stop: {error:#}");}}
    log.emit(skew_moq::now_us(),Row::Lifecycle {point:LifecyclePoint::Finalized,effective_us:skew_moq::now_us(),identities:Vec::new()});
    if let Err(error)=&result{log.error();eprintln!("receiver: {error:#}");}
    let closed=log.close(result.as_ref().copied().unwrap_or(0),true);
    let mut clean=matches!(closed,Ok(true)) && result.is_ok();
    if let Some(active)=recording {if let Err(error)=active.record.finish(true,&observed_session_task,active.connection_close,transport_deadline).await {clean=false;log.error();eprintln!("transport record: {error:#}");}}
    if let Err(error)=closed{eprintln!("receiver log: {error:#}");}
    if let Some(finalization)=&engine.finalization{finalization.finish_receiver_and_exit(clean,log.measurement_errors());}
    Finalization::receiver_failed_before_phase(&args.run_id,log.measurement_errors());
}
fn main(){
    // Parsed before the runtime (as #[tokio::main] built it) exists: clap exits with code 2.
    let args=Args::parse();
    tokio::runtime::Builder::new_multi_thread().enable_all().build().expect("Failed building the Runtime").block_on(async move {
        if let Err(error)=run(args).await{eprintln!("e2e_tile_sub: {error:#}");std::process::exit(1);}
    })
}
