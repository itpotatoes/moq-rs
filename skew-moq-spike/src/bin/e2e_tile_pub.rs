//! Direct e2e tile pilot publisher. No pose reader, receiver policy or runner.
use anyhow::{ensure,Context,Result};
use clap::Parser;
use moq_native_ietf::{quic,tls};
use moq_transport::session::{Session,SessionConfig,DataPriorityMapping,PublicationStage};
use skew_moq::e2e_tile::{contract::{Arm,Phase,valid_sha256,MAX_REQUEST_ID},content::Content,
    publisher::{PublisherConfig,PublisherEngine,Withhold,stop},publisher_log::PublisherLog,log::{Row,JoinOutcome,LifecyclePoint}};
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
    #[arg(long)] transport_record:Option<PathBuf>,
    #[arg(long,default_value_t=65_536,value_parser=clap::value_parser!(u32))] max_concurrent_uni_streams:u32,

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
    ensure!(matches!(args.max_concurrent_uni_streams,100|65_536),"pilot stream limit must be 100 or 65536");
    ensure!(args.setup_timeout_s>0 && args.source_commit.len()==40 && args.source_commit.bytes().all(|b|b.is_ascii_hexdigit())
        && valid_sha256(&args.catalogue_sha256) && valid_sha256(&args.pose_sha256),"invalid source/hash/timeout binding");
    for id in [&args.run_id,&args.batch_id] {ensure!(!id.is_empty() && id.len()<=128 && id.bytes().all(|b|b.is_ascii_alphanumeric()||b"._-".contains(&b)),"invalid run identity");}
    let arm=if args.arm=="T"{Arm::T}else{Arm::W};
    let withhold=args.withhold.iter().map(|s|withhold(s)).collect::<Result<Vec<_>>>()?;
    let content=Arc::new(Content::load(&args.content_root,&args.catalogue_sha256,&args.haptic_wav,arm)?);
    let log=PublisherLog::create(&args.out,&args.run_id)?;
    let host_clock_id=std::fs::read_to_string("/proc/sys/kernel/random/boot_id")?.trim().to_owned();
    let (stop,stopped)=stop::channel();
    let signal_stop=stop.clone();
    let signal=tokio::spawn(async move{
        let mut terminate=match tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate()) {
            Ok(handler)=>handler,
            Err(error)=>{let result=Err(error);signal_stop.signal("SIGTERM install",&result);return result;},
        };
        let (name,result)=tokio::select! {
            result=tokio::signal::ctrl_c()=>("SIGINT",result),
            signal=terminate.recv()=>("SIGTERM",signal.ok_or_else(||std::io::Error::new(
                std::io::ErrorKind::BrokenPipe,"signal stream ended"))),
        };
        signal_stop.signal(name,&result);result
    });
    let timeout=Duration::from_secs(args.setup_timeout_s);
    let tls=tls::Args{disable_verify:true,..Default::default()}.load()?;
    let config=skew_moq::e2e_tile::endpoint::publisher(tls)?.with_max_concurrent_uni_streams(args.max_concurrent_uni_streams);
    let (config,mut telemetry)=if args.transport_record.is_some(){let (c,t)=config.with_telemetry();(c,Some(t))}else{(config,None)};
    let mut recording=None;
    let endpoint=quic::Endpoint::new(config)?;
    let setup=async{
        let (transport,_,kind)=endpoint.client.connect(&args.relay,None).await?;
        if let Some(path)=&args.transport_record {
            let handle=telemetry.as_mut().unwrap().recv().await.context("native telemetry unavailable")?;
            let active=skew_moq::e2e_tile::transport_record::Recording::start(path,&args.run_id,"publisher",&args.source_commit,args.withhold.clone(),handle)?;
            log.attach_transport(active.record.clone())?;recording=Some(active);
        }
        Ok::<_,anyhow::Error>(Session::connect_with_config(transport,None,kind,SessionConfig{
            max_request_id:MAX_REQUEST_ID,data_priority_mapping:DataPriorityMapping::MoqtV2}).await?)
    };
    let (session,publisher,_)=tokio::time::timeout(timeout,setup).await.context("session setup timeout")??;
    let session_stop=stop.clone();
    let session_observation=Arc::new(skew_moq::e2e_tile::transport_record::SessionTaskObserver::default());
    let observation=recording.as_ref().map(|_|session_observation.clone());
    let mut session_task=tokio::spawn(async move {
        let result=session.run().await;
        let completed_us=skew_moq::now_us();
        session_stop.session_finished(&result);
        if let Some(observation)=observation {observation.completed(completed_us,&result);}
        result
    });
    let engine=PublisherEngine::new(PublisherConfig{session:args.run_id.clone(),batch:args.batch_id,arm,phase_path:args.phase_control,
        source_commit:args.source_commit,pose_sha256:args.pose_sha256,host_clock_id,withhold,setup_timeout:timeout,process_watchdog:true},content,log.clone());
    let mut result=engine.run(publisher,stopped.clone()).await;
    let forced=!session_task.is_finished();if forced{session_task.abort();}
    let joined=(&mut session_task).await;
    let observed_session_task=session_observation.end(joined.as_ref().is_err_and(|e|e.is_cancelled())&&result.is_ok());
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
    // Both producers are joined: preserve any cause captured after engine.run
    // returned and before the process's final clean/failed classification.
    if let Err(error)=stopped.borrow().check(engine.release_instant_us()){result=Err(error);}
    let transport_deadline=engine.final_deadline_us().unwrap_or_else(||skew_moq::now_us()+1_000_000);
    if let Some(active)=&mut recording {if let Err(error)=active.stop(transport_deadline).await {log.error();eprintln!("transport stop: {error:#}");}}
    log.emit(skew_moq::now_us(),Row::Lifecycle{point:LifecyclePoint::Finalized,effective_us:skew_moq::now_us(),identities:Vec::new()});
    let through=result.as_ref().copied().unwrap_or(0);
    if result.is_err(){log.error();}
    if engine.final_deadline_us().is_some_and(|t|skew_moq::now_us()>t){log.error();}
    let closed=log.close(through,true);
    let mut clean=matches!(closed,Ok(true));
    if let Some(active)=recording {if let Err(error)=active.record.finish(true,&observed_session_task,active.connection_close,transport_deadline).await {clean=false;log.error();eprintln!("transport record: {error:#}");}}
    let within_exit_deadline=engine.final_deadline_us().is_some_and(|t|skew_moq::now_us()<=t);
    if let Err(error)=&result{eprintln!("publisher: {error:#}");}
    if let Err(error)=closed{eprintln!("publisher log: {error:#}");}
    engine.finish_process(result.is_ok()&&clean&&within_exit_deadline,log.measurement_errors())
}
#[tokio::main]
async fn main(){match run().await{Ok(code)=>std::process::exit(code),Err(error)=>{eprintln!("e2e_tile_pub: {error:#}");std::process::exit(1);}}}
