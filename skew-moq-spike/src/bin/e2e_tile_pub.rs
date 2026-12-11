//! Direct e2e tile pilot publisher. No pose reader, receiver policy or runner.
use anyhow::{ensure,Context,Result};
use clap::Parser;
use moq_native_ietf::{quic,tls};
use moq_transport::session::{Session,SessionConfig,DataPriorityMapping,PublicationStage,PublicationSession};
use skew_moq::e2e_tile::{contract::{Arm,Phase,valid_sha256,MAX_REQUEST_ID},content::Content,
    publisher::{PublisherConfig,PublisherEngine,Withhold,stop},publisher_log::PublisherLog,log::{Row,JoinOutcome,LifecyclePoint,Endpoint as LogEndpoint},
    optional_policy::{self,OptionalBinding},socket_receipt::{self,SocketProbe}};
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
    /// Byte gate c of the optional (enhancement-tile) path [default: 2000000].
    /// Accepted exactly: 500000, 1000000, 2000000.
    #[arg(long,value_name="BYTES",value_parser=optional_policy::parse_gate_bytes)] optional_gate_bytes:Option<u64>,
    /// Expiry age a of the optional class, in microseconds after the planned
    /// reference instant [default: 60000]. Accepted exactly: 15000, 30000, 45000, 60000.
    #[arg(long,value_name="MICROSECONDS",value_parser=optional_policy::parse_expiry_age_us)] optional_expiry_age_us:Option<u64>,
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
/// Everything checked from the command line alone. `main` builds it before the
/// Tokio runtime exists, so a rejected value exits before any socket of any
/// family, any connection or any log file.
struct Startup { args:Args, optional:OptionalBinding, arm:Arm, withhold:Vec<Withhold> }
fn startup(args:Args)->Result<Startup> {
    // The pair is validated once here and is immutable afterwards.
    let optional=OptionalBinding::from_cli(args.optional_gate_bytes,args.optional_expiry_age_us)?;
    ensure!(matches!(args.max_concurrent_uni_streams,100|65_536),"pilot stream limit must be 100 or 65536");
    ensure!(args.setup_timeout_s>0 && args.source_commit.len()==40 && args.source_commit.bytes().all(|b|b.is_ascii_hexdigit())
        && valid_sha256(&args.catalogue_sha256) && valid_sha256(&args.pose_sha256),"invalid source/hash/timeout binding");
    for id in [&args.run_id,&args.batch_id] {ensure!(!id.is_empty() && id.len()<=128 && id.bytes().all(|b|b.is_ascii_alphanumeric()||b"._-".contains(&b)),"invalid run identity");}
    let arm=if args.arm=="T"{Arm::T}else{Arm::W};
    let withhold=args.withhold.iter().map(|s|withhold(s)).collect::<Result<Vec<_>>>()?;
    Ok(Startup{args,optional,arm,withhold})
}
/// Bind the run's pair on the publication session, then read the bound pair
/// back from the session: the `optional_policy_binding` row carries that
/// read-back pair and the two command-line presence flags, and its time is the
/// read-back instant. A refused bind is an error.
fn bind_optional(session:&PublicationSession,optional:&OptionalBinding,now:&dyn Fn()->u64)->Result<(u64,Row)> {
    session.bind_optional_policy(optional.policy).map_err(|_|anyhow::anyhow!("optional policy binding refused"))?;
    let bound=session.optional_policy();
    let read_back_us=now();
    Ok((read_back_us,optional.row_for(bound)))
}
async fn run(startup:Startup)->Result<i32> {
    let Startup{args,optional,arm,withhold}=startup;
    let content=Arc::new(Content::load(&args.content_root,&args.catalogue_sha256,&args.haptic_wav,arm)?);
    // seq 1 (socket_receipt) and seq 2 (optional_policy_binding) are reserved;
    // the log cannot open until both are supplied.
    let log=PublisherLog::create_publisher_with_head(&args.out,&args.run_id)?;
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
    // The duplicate is taken before the socket moves into Quinn, read once
    // after the endpoint exists and before connect, then released. The
    // receipt is held until the binding row exists.
    let probe=SocketProbe::of_udp(&config.socket)?;
    let endpoint=quic::Endpoint::new(config)?;
    let (receipt_us,receipt)=socket_receipt::read_once(probe,LogEndpoint::Publisher);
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
    // Bound before the session task runs and before any subscription is served.
    let (binding_us,binding)=bind_optional(&publisher.publication_session(),&optional,&skew_moq::now_us)?;
    log.supply_head(receipt_us,receipt)?;
    log.supply_head(binding_us,binding)?;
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
fn main(){
    // clap exits here with code 2 on a rejected value and 0 on --help, before
    // the runtime (and its signal driver's socket pair) exists.
    let args=Args::parse();
    let startup=match startup(args){Ok(startup)=>startup,Err(error)=>{eprintln!("e2e_tile_pub: {error:#}");std::process::exit(1);}};
    // The runtime #[tokio::main] built: multi-thread, all drivers enabled.
    tokio::runtime::Builder::new_multi_thread().enable_all().build().expect("Failed building the Runtime").block_on(async move {
        match run(startup).await{Ok(code)=>std::process::exit(code),Err(error)=>{eprintln!("e2e_tile_pub: {error:#}");std::process::exit(1);}}
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use moq_transport::session::{OptionalPolicy,PublicationEvent,PublicationObserver};
    use skew_moq::e2e_tile::{log::{LogRecord,ObjectKey,SubscriptionKey,Production,EnginePolicies},publisher::{freeze_optional,derive_object},
        publisher_log::LogOutput,socket_receipt::{BufferOption,Getsockopt,OptionReader}};
    use std::{os::fd::{AsFd,BorrowedFd},sync::{Mutex,OnceLock}};
    fn parse(extra:&[&str])->std::result::Result<Args,clap::Error> {
        let mut argv=vec!["e2e_tile_pub","--relay","https://localhost:4443","--run-id","r","--batch-id","b","--arm","T",
            "--content-root","/nonexistent","--catalogue-sha256","x","--pose-sha256","x","--haptic-wav","/nonexistent",
            "--phase-control","/nonexistent","--out","/nonexistent","--source-commit","x"];
        argv.extend_from_slice(extra);
        Args::try_parse_from(argv)
    }
    /// Argv that also passes every start-up check of `startup`.
    fn valid(extra:&[&str])->Startup {
        let (commit,catalogue,pose)=("0".repeat(40),"1".repeat(64),"2".repeat(64));
        let mut argv=vec!["e2e_tile_pub","--relay","https://localhost:4443","--run-id","synthetic-run","--batch-id","synthetic-batch","--arm","T",
            "--content-root","/nonexistent","--catalogue-sha256",&catalogue,"--pose-sha256",&pose,"--haptic-wav","/nonexistent",
            "--phase-control","/nonexistent","--out","/nonexistent","--source-commit",&commit];
        argv.extend_from_slice(extra);
        startup(Args::try_parse_from(argv).unwrap()).unwrap()
    }
    #[test]
    fn optional_options_accept_exact_values_and_record_presence() {
        let omitted=parse(&[]).unwrap();
        assert_eq!((omitted.optional_gate_bytes,omitted.optional_expiry_age_us),(None,None));
        let binding=OptionalBinding::from_cli(omitted.optional_gate_bytes,omitted.optional_expiry_age_us).unwrap();
        assert_eq!((binding.policy.gate_bytes(),binding.policy.expiry_age_us(),binding.gate_explicit,binding.expiry_explicit),(2_000_000,60_000,false,false));
        for gate in ["500000","1000000","2000000"] { for age in ["15000","30000","45000","60000"] {
            let args=parse(&["--optional-gate-bytes",gate,"--optional-expiry-age-us",age]).unwrap();
            let binding=OptionalBinding::from_cli(args.optional_gate_bytes,args.optional_expiry_age_us).unwrap();
            assert_eq!((binding.policy.gate_bytes().to_string(),binding.policy.expiry_age_us().to_string()),(gate.to_owned(),age.to_owned()));
            assert!(binding.gate_explicit && binding.expiry_explicit);
        }}
        let only_gate=parse(&["--optional-gate-bytes=500000"]).unwrap();
        assert_eq!((only_gate.optional_gate_bytes,only_gate.optional_expiry_age_us),(Some(500_000),None));
    }
    #[test]
    fn rejected_optional_values_are_parse_errors_before_any_startup_work() {
        for bad in ["0","499999","500001","1500000","1999999","2000001","4000000","18446744073709551615","+500000","0500000",
            "500_000","5e5"," 500000","500000 ","-500000","","abc"] {
            assert!(parse(&["--optional-gate-bytes",bad]).is_err(),"gate {bad:?}");
        }
        for bad in ["0","14999","15001","29999","30001","44999","45001","59999","60001","75000","90000","+15000","015000","15_000","15000.0",""] {
            assert!(parse(&["--optional-expiry-age-us",bad]).is_err(),"age {bad:?}");
        }
        assert!(parse(&["--optional-gate-bytes","500000","--optional-gate-bytes","500000"]).is_err(),"repeated option");
    }
    /// The diagnostics clap gives for the three kinds of rejection: all exit
    /// code 2, with different error kinds. `--help` is exit code 0.
    #[test]
    fn rejections_are_clap_errors_with_exit_code_2_and_these_kinds() {
        use clap::error::ErrorKind::*;
        for (extra,kind,code) in [
            (vec!["--optional-gate-bytes","1"],ValueValidation,2),
            (vec!["--optional-expiry-age-us","59999"],ValueValidation,2),
            (vec!["--optional-gate-bytes","-500000"],UnknownArgument,2),
            (vec!["--optional-expiry-age-us","-15000"],UnknownArgument,2),
            (vec!["--optional-gate-bytes","500000","--optional-gate-bytes","500000"],ArgumentConflict,2),
            (vec!["--optional-expiry-age-us","15000","--optional-expiry-age-us","30000"],ArgumentConflict,2),
            (vec!["--help"],DisplayHelp,0),
        ] {
            let error=parse(&extra).err().expect("rejected");
            assert_eq!((error.kind(),error.exit_code()),(kind,code),"{extra:?}");
            if kind!=DisplayHelp {eprintln!("DIAGNOSTIC {extra:?} => {:?}, exit {}\n{}",error.kind(),error.exit_code(),error.render());}
        }
    }
    #[test]
    fn startup_checks_run_before_the_runtime_and_keep_their_messages() {
        let mut args=parse(&[]).unwrap();args.source_commit="0".repeat(40);
        args.catalogue_sha256="1".repeat(64);args.pose_sha256="2".repeat(64);
        args.max_concurrent_uni_streams=7;
        assert_eq!(startup(args).err().unwrap().to_string(),"pilot stream limit must be 100 or 65536");
        assert!(startup(parse(&[]).unwrap()).err().unwrap().to_string().contains("invalid source/hash/timeout binding"));
        let ok=valid(&["--withhold","t0-v8:run:3:opening"]);
        assert_eq!((ok.arm,ok.withhold.len(),ok.optional),(Arm::T,1,OptionalBinding::from_cli(None,None).unwrap()));
    }

    /// The three argv cases of correction 5: omitted, explicit defaults, one
    /// non-default pair; with the (c, a, gate_explicit, expiry_explicit) each must give.
    fn argv_cases()->[(Vec<&'static str>,(u64,u64,bool,bool));3] {
        [(vec![],(2_000_000,60_000,false,false)),
         (vec!["--optional-gate-bytes","2000000","--optional-expiry-age-us","60000"],(2_000_000,60_000,true,true)),
         (vec!["--optional-gate-bytes","500000","--optional-expiry-age-us","15000"],(500_000,15_000,true,true))]
    }
    fn binding_fields(row:&Row)->(u64,u64,bool,bool) {
        let Row::OptionalPolicyBinding{binding_version,optional_gate_bytes,optional_expiry_age_us,gate_explicit,expiry_explicit}=row else {panic!("binding row: {row:?}")};
        assert_eq!(binding_version,"pa-fp-1");
        (*optional_gate_bytes,*optional_expiry_age_us,*gate_explicit,*expiry_explicit)
    }
    #[test]
    fn the_binding_row_reports_the_pair_read_back_from_the_session_bound_from_argv() {
        let mut cases:Vec<(Vec<String>,(u64,u64,bool,bool))>=argv_cases().into_iter().map(|(a,e)|(a.into_iter().map(String::from).collect(),e)).collect();
        for c in [500_000,1_000_000,2_000_000] {
            cases.push((vec!["--optional-gate-bytes".into(),c.to_string()],(c,60_000,true,false)));
            for a in [15_000,30_000,45_000,60_000] {
                cases.push((vec!["--optional-gate-bytes".into(),c.to_string(),"--optional-expiry-age-us".into(),a.to_string()],(c,a,true,true)));
            }
        }
        for a in [15_000,30_000,45_000,60_000] {cases.push((vec!["--optional-expiry-age-us".into(),a.to_string()],(2_000_000,a,false,true)));}
        assert_eq!(cases.len(),3+3+12+4);
        for (extra,expected) in cases {
            let extra:Vec<&str>=extra.iter().map(String::as_str).collect();
            let startup=valid(&extra);
            let session=PublicationSession::default();
            let (t_us,row)=bind_optional(&session,&startup.optional,&||77).unwrap();
            let bound=session.optional_policy();
            assert_eq!((bound.gate_bytes(),bound.expiry_age_us()),(expected.0,expected.1),"{extra:?}: the session holds the argv pair");
            assert_eq!(binding_fields(&row),expected,"{extra:?}: the row reports the argv pair and presence flags");
            assert_eq!(t_us,77,"{extra:?}: the row's time is the read-back instant");
            assert!(session.bind_optional_policy(OptionalPolicy::DEFAULT).is_err(),"{extra:?}: bound once");
            LogRecord{schema:skew_moq::e2e_tile::log::LOG_SCHEMA.into(),session:"s".into(),endpoint:LogEndpoint::Publisher,seq:2,processing_ordinal:2,t_us,row}
                .validate().unwrap();
        }
        // A session that was already bound refuses: the run ends with an error.
        let session=PublicationSession::default();
        session.bind_optional_policy(OptionalPolicy::new(500_000,15_000).unwrap()).unwrap();
        assert!(bind_optional(&session,&valid(&[]).optional,&||1).is_err());
    }

    struct Synthetic {receive:u64,send:u64}
    impl OptionReader for Synthetic {
        fn get(&self,_fd:BorrowedFd<'_>,option:BufferOption)->std::io::Result<u64> {
            Ok(match option {BufferOption::Receive=>self.receive,BufferOption::Send=>self.send})
        }
    }
    #[derive(Clone,Default)]
    struct Memory(Arc<Mutex<Vec<u8>>>);
    impl std::io::Write for Memory {
        fn write(&mut self,bytes:&[u8])->std::io::Result<usize>{self.0.lock().unwrap().extend_from_slice(bytes);Ok(bytes.len())}
        fn flush(&mut self)->std::io::Result<()>{Ok(())}
    }
    impl LogOutput for Memory {fn sync_all(&mut self)->std::io::Result<()>{Ok(())}}
    impl Memory {
        fn lines(&self)->Vec<String>{String::from_utf8(self.0.lock().unwrap().clone()).unwrap().lines().map(|l|format!("{l}\n")).collect()}
    }
    const SESSION:&str="synthetic-pa-fp-sample";
    const T0:u64=4_000_000;
    /// Planned reference r of run frame 10 at 30 fps: t0 + 10 * 1,000,000 / 30.
    const R:u64=4_333_333;
    fn opening()->Row {
        Row::Opening{source_commit:"0".repeat(40),catalogue_sha256:"1".repeat(64),pose_sha256:"2".repeat(64),t0_us:T0,
            arm:Arm::T,host_clock_id:"synthetic-host".into(),clock:"CLOCK_MONOTONIC".into(),max_request_id:skew_moq::e2e_tile::contract::MAX_REQUEST_ID,
            policies:EnginePolicies::clarification4()}
    }
    fn key(track:&str)->ObjectKey {
        ObjectKey{subscription:SubscriptionKey{track:track.parse().unwrap(),incarnation:2,request:Some(16)},phase:Phase::Run,frame:10}
    }
    fn kind(line:&str)->String {
        let value:serde_json::Value=serde_json::from_str(line).unwrap();value["row"]["kind"].as_str().unwrap().to_owned()
    }
    /// The publisher binary's head, in its order: the receipt is read (a pipe
    /// stands in for the socket) and held, the pair is bound and read back by
    /// `bind_optional`, and both rows are supplied to the reserved head.
    fn publisher_head(startup:&Startup,session:&PublicationSession,reader:&dyn OptionReader)->(Memory,Arc<PublisherLog>) {
        let memory=Memory::default();
        let log=PublisherLog::with_output_and_head(Box::new(memory.clone()),SESSION,LogEndpoint::Publisher).unwrap();
        let (_pipe_reader,pipe_writer)=std::io::pipe().unwrap();
        let (receipt_us,receipt)=SocketProbe::capture(pipe_writer.as_fd(),"[::]:40000".parse().unwrap())
            .read(LogEndpoint::Publisher,reader,&skew_moq::now_us);
        let (binding_us,binding)=bind_optional(session,&startup.optional,&skew_moq::now_us).unwrap();
        log.supply_head(receipt_us,receipt).unwrap();
        log.supply_head(binding_us,binding).unwrap();
        (memory,log)
    }

    /// Correction 5: from parsed argv through the binary's binding function and
    /// the engine's freezing boundary to the deadlines of absent and produced
    /// rows, the sent metadata, and the per-object rows, compared with the
    /// first-commit vectors (r + 60,000 for the defaults; r + a otherwise).
    #[test]
    fn argv_binding_and_freeze_reproduce_the_first_commit_vectors() {
        for (extra,(c,a,gate_explicit,expiry_explicit)) in argv_cases() {
            let startup=valid(&extra);
            let session=PublicationSession::default();
            let (memory,log)=publisher_head(&startup,&session,&Synthetic{receive:212_992,send:212_992});
            let slot=OnceLock::new();
            let frozen=freeze_optional(&slot,&session).unwrap();
            assert_eq!((frozen.gate_bytes(),frozen.expiry_age_us()),(c,a),"{extra:?}");
            assert!(session.bind_optional_policy(OptionalPolicy::DEFAULT).is_err());
            // First-commit vector (publisher/frozen_tests.rs at f0a7709), with a for 60,000.
            for (track,expected) in [("haptic",None),("ctl",None),("base",Some(R+75_000)),
                ("t0-v8",Some(R+a)),("t15-v7",Some(R+a)),("w-v7",Some(R+a)),("w-v8",Some(R+a))] {
                let (row,m)=derive_object(&key(track),R,&slot).unwrap();
                assert_eq!(row,expected,"{extra:?} {track}");
                assert_eq!(m.expiry_us,row,"{extra:?} {track}: the row and the sent metadata agree");
                assert_eq!((m.reference_us,m.frame,m.warmup,m.track.as_str(),m.incarnation,m.request),(R,10,false,track,2,16),"{extra:?} {track}");
                m.validate_with(session.optional_policy()).unwrap();
                let tile=track.starts_with('t')||track.starts_with('w');
                assert_eq!(m.validate().is_ok(),!tile || a==60_000,"{extra:?} {track}: default-age validation");
            }
            assert!(derive_object(&key("t0-v8"),u64::MAX-a+1,&slot).is_err(),"{extra:?}: checked r + a");
            assert_eq!(derive_object(&key("t0-v8"),u64::MAX-a,&slot).unwrap().0,Some(u64::MAX));
            assert!(derive_object(&key("base"),u64::MAX-74_999,&slot).is_err());
            assert_eq!(derive_object(&key("haptic"),u64::MAX,&slot).unwrap().0,None);
            // Per-object rows: an absent and a produced production row, then the
            // waiting-expiry sequence through the logger's observer mapping.
            let (absent_expiry,_)=derive_object(&key("t4-v8"),R,&slot).unwrap();
            log.emit(R+400,Row::Production{object:key("t4-v8"),reference_us:R,expiry_us:absent_expiry,
                production:Production::Absent{reason:"subscription removed before delayed production".into()},production_lock_order:6});
            let (produced_expiry,sent)=derive_object(&key("t3-v8"),R,&slot).unwrap();
            log.emit(R+412,Row::Production{object:key("t3-v8"),reference_us:R,expiry_us:produced_expiry,
                production:Production::Produced{bytes_including_header:48_032},production_lock_order:7});
            log.record(&sent,PublicationEvent::WaitStart{bytes:48_032});
            log.record(&sent,PublicationEvent::WaitEnd{outcome:"expired",charge:0});
            log.record(&sent,PublicationEvent::Expiry{stage:PublicationStage::Waiting,released:0});
            log.open(opening()).unwrap();
            assert!(log.close(T0+40_366_666,true).unwrap(),"{extra:?}");
            let records:Vec<LogRecord>=memory.lines().iter().map(|l|LogRecord::from_json_line(l).unwrap()).collect();
            let kinds:Vec<String>=memory.lines().iter().map(|l|kind(l)).collect();
            assert_eq!(kinds,["opening","socket_receipt","optional_policy_binding","production","production",
                "admission_wait_start","admission_wait_end","expiry","closing"],"{extra:?}");
            assert!(records.iter().enumerate().all(|(i,r)|r.seq==i as u64 && r.processing_ordinal==r.seq),"{extra:?}");
            assert_eq!(binding_fields(&records[2].row),(c,a,gate_explicit,expiry_explicit),"{extra:?}");
            assert!(records[1].t_us<=records[2].t_us,"{extra:?}: the receipt was read before the read-back");
            for record in &records[3..5] {
                let Row::Production{expiry_us,reference_us,..}=&record.row else {panic!()};
                assert_eq!((*reference_us,*expiry_us),(R,Some(R+a)),"{extra:?}: absent and produced deadlines");
            }
            let Row::Expiry{expiry_us,stage,object,..}=&records[7].row else {panic!()};
            assert_eq!((*expiry_us,*stage,object),(R+a,skew_moq::e2e_tile::log::Stage::Waiting,&key("t3-v8")),"{extra:?}");
        }
    }

    /// Synthetic samples for the Python builders, through the real logger and
    /// serializer, written only when PA_FP_SAMPLES_DIR is set (create-only).
    #[test]
    fn synthetic_samples_through_the_real_logger() {
        let synthetic=Synthetic{receive:212_992,send:212_992};
        let mut samples:Vec<(&str,Vec<String>)>=Vec::new();
        for (name,extra) in [("publisher_head_options_omitted.synthetic.jsonl",vec![]),
            ("publisher_head_explicit_defaults.synthetic.jsonl",vec!["--optional-gate-bytes","2000000","--optional-expiry-age-us","60000"]),
            ("publisher_head_c500000_a15000.synthetic.jsonl",vec!["--optional-gate-bytes","500000","--optional-expiry-age-us","15000"])] {
            let startup=valid(&extra);let session=PublicationSession::default();
            let (memory,log)=publisher_head(&startup,&session,&synthetic);
            log.open(opening()).unwrap();assert!(log.close(T0+40_366_666,true).unwrap());
            let head=memory.lines()[..3].to_vec();
            assert_eq!(head.iter().map(|l|kind(l)).collect::<Vec<_>>(),["opening","socket_receipt","optional_policy_binding"]);
            samples.push((name,head));
        }
        // A failed read: the real getsockopt on a pipe (ENOTSOCK) stands in for a socket error.
        let session=PublicationSession::default();
        let (memory,log)=publisher_head(&valid(&[]),&session,&Getsockopt);
        log.open(opening()).unwrap();assert!(log.close(T0+40_366_666,true).unwrap());
        samples.push(("publisher_head_socket_receipt_error.synthetic.jsonl",memory.lines()[..3].to_vec()));
        // Field and arithmetic fixture, not a timeline: (500000, 15000), one
        // production row carrying expiry_us = r + a and one expiry row.
        let startup=valid(&["--optional-gate-bytes","500000","--optional-expiry-age-us","15000"]);
        let session=PublicationSession::default();
        let (memory,log)=publisher_head(&startup,&session,&synthetic);
        let slot=OnceLock::new();freeze_optional(&slot,&session).unwrap();
        let (expiry_us,sent)=derive_object(&key("t3-v8"),R,&slot).unwrap();
        log.emit(R+412,Row::Production{object:key("t3-v8"),reference_us:R,expiry_us,
            production:Production::Produced{bytes_including_header:48_032},production_lock_order:7});
        log.record(&sent,PublicationEvent::Expiry{stage:PublicationStage::Waiting,released:0});
        log.open(opening()).unwrap();assert!(log.close(T0+40_366_666,true).unwrap());
        let rows=memory.lines()[..5].to_vec();
        assert_eq!(rows.iter().map(|l|kind(l)).collect::<Vec<_>>(),["opening","socket_receipt","optional_policy_binding","production","expiry"]);
        let Row::Production{expiry_us,reference_us,..}=LogRecord::from_json_line(&rows[3]).unwrap().row else {panic!()};
        assert_eq!((reference_us,expiry_us),(4_333_333,Some(4_348_333)),"r + a = 4,333,333 + 15,000");
        let Row::Expiry{expiry_us,..}=LogRecord::from_json_line(&rows[4]).unwrap().row else {panic!()};
        assert_eq!(expiry_us,4_348_333);
        samples.push(("publisher_fixture_c500000_a15000_production_expiry.not_a_timeline.synthetic.jsonl",rows));
        // Receiver head through the receiver binary's logger constructor (a file under TMPDIR).
        let path=std::env::temp_dir().join(format!("pa_fp_r2_receiver_{}_{}.jsonl",std::process::id(),skew_moq::now_us()));
        let log=PublisherLog::create_receiver_with_head(&path,SESSION).unwrap();
        let (_pipe_reader,pipe_writer)=std::io::pipe().unwrap();
        let (at,row)=SocketProbe::capture(pipe_writer.as_fd(),"127.0.0.1:4443".parse().unwrap()).read(LogEndpoint::Receiver,&synthetic,&skew_moq::now_us);
        log.supply_head(at,row).unwrap();
        log.open(opening()).unwrap();assert!(log.close(T0+40_366_666,true).unwrap());
        let all:Vec<String>=std::fs::read_to_string(&path).unwrap().lines().map(|l|format!("{l}\n")).collect();
        std::fs::remove_file(&path).unwrap();
        assert_eq!(all[..2].iter().map(|l|kind(l)).collect::<Vec<_>>(),["opening","socket_receipt"]);
        samples.push(("receiver_head.synthetic.jsonl",all[..2].to_vec()));

        for (name,lines) in &samples {
            let mut last_t=0;
            for (seq,line) in lines.iter().enumerate() {
                let record=LogRecord::from_json_line(line).unwrap();
                assert_eq!((record.schema.as_str(),record.session.as_str(),record.seq,record.processing_ordinal),
                    (skew_moq::e2e_tile::log::LOG_SCHEMA,SESSION,seq as u64,seq as u64),"{name}");
                if seq<3 && !name.contains("not_a_timeline") || name.starts_with("receiver") {assert!(record.t_us>=last_t,"{name}: head times in order");last_t=record.t_us;}
            }
        }
        if let Some(dir)=std::env::var_os("PA_FP_SAMPLES_DIR") {
            for (name,lines) in samples {
                let mut file=std::fs::OpenOptions::new().write(true).create_new(true).open(std::path::Path::new(&dir).join(name)).unwrap();
                std::io::Write::write_all(&mut file,lines.concat().as_bytes()).unwrap();
            }
        }
    }
}
