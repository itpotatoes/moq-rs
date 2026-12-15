//! W8 socket owner. Only nonblocking state checks and bounded channel
//! admission run on the media path. The guard owns the loss pipe reader.
use super::*;
use crate::journal::Ordered;
use crate::link::{drive_measured,Read};
use crate::participant::decision::Trip;
use crate::socket::Arm;
use serde_json::{json,Value};
use std::{cell::Cell,fs::File,os::fd::FromRawFd,
    sync::{Arc,atomic::{AtomicBool,AtomicU8,AtomicU64,Ordering::{Acquire,Release}}},
    thread,time::Duration};

pub(super) struct Environment {
    process:String,
    pipe:Option<File>,
}
impl Environment {
    pub(super) fn read(p:&Participant,d:&Descriptor)->Result<Self>{
        Self::parse(p,d,std::env::var("I2_PROXY_PROCESS").unwrap_or_default(),
            std::env::var("I2_LOSS_FD").unwrap_or_default())
    }
    pub(super) fn parse(p:&Participant,d:&Descriptor, process:String, raw:String)->Result<Self>{
        let invalid=|reason:&str|->Result<Self>{
            p.atomic("proxy.fault",&json!({"version":"mv.i2.proxy.fault.1","run":p.run,
                "role":"proxy","at":(p.clock)(),"reason":reason}))?;
            bail!("invalid {reason}")
        };
        if process.len()!=16 || !process.bytes().all(|b|matches!(b,b'0'..=b'9'|b'a'..=b'f')){
            return invalid("I2_PROXY_PROCESS");
        }
        let fd=raw.parse::<i32>().unwrap_or(-1);
        if fd<3 || fd==d.fd || raw!=fd.to_string() || !is_pipe(fd){return invalid("I2_LOSS_FD");}
        // SAFETY: pass_fds transfers this dedicated, validated write end.
        Ok(Self{process,pipe:Some(unsafe{File::from_raw_fd(fd)})})
    }
    #[cfg(test)]
    pub(super) fn fixture()->Self{Self{process:"0011223344556677".into(),pipe:None}}
}

fn is_pipe(fd:i32)->bool{
    let mut st=std::mem::MaybeUninit::<libc::stat>::uninit();
    // SAFETY: fstat initializes st on success. F_GETFL takes no third argument.
    unsafe{
        let flags=libc::fcntl(fd,libc::F_GETFL);
        flags>=0 && flags&libc::O_ACCMODE==libc::O_WRONLY && flags&libc::O_NONBLOCK!=0
            && libc::fstat(fd,st.as_mut_ptr())==0 && st.assume_init().st_mode&libc::S_IFMT==libc::S_IFIFO
    }
}

const GRANTED:u8=1;
const DRAIN:u8=2;
const STOP:u8=4;

#[derive(Default)]
pub(super) struct Signal {
    state:AtomicU8,
    heartbeat:AtomicU64,
    quit:AtomicBool,
}

pub(super) enum Control {
    Worker(Arc<Signal>,thread::JoinHandle<Fence>),
    #[cfg(test)]
    Manual(Fence),
}
impl Control {
    #[cfg(test)]
    pub(super) fn stopped(&self) -> bool {
        matches!(self, Self::Worker(s, h) if s.state.load(Acquire) == STOP || h.is_finished())
    }
    #[cfg(test)]
    pub(super) fn heartbeat(&self) -> u64 {
        let Self::Worker(s, _) = self else { unreachable!() };
        s.heartbeat.load(Acquire)
    }
    pub(super) fn start(mut fence:Fence)->Result<Self>{
        let signal=Arc::new(Signal::default());
        let shared=signal.clone();
        shared.heartbeat.store((fence.p.clock)(),Release);
        let worker=thread::Builder::new().name("proxy-release".into()).spawn(move||{
            while !shared.quit.load(Acquire){
                let now=(fence.p.clock)();
                let state=match fence.fenced(now){
                    Ok(true)=>GRANTED|DRAIN,
                    Ok(false) if fence.released().is_some()=>GRANTED,
                    Ok(false)=>0,
                    Err(e)=>{
                        if fence.stop.is_none(){fence.stop=Some(Stop::Fault(format!("{e:#}")));}
                        STOP
                    }
                };
                shared.state.store(state,Release);
                shared.heartbeat.store(now,Release);
                if state==STOP{break;}
                thread::sleep(Duration::from_micros(250));
            }
            fence
        })?;
        Ok(Self::Worker(signal,worker))
    }
    pub(super) fn sample(&mut self,now:u64)->Result<u8>{
        match self{
            Self::Worker(s,h)=>{
                let state=s.state.load(Acquire);
                ensure!(state!=STOP && !h.is_finished() && now.saturating_sub(s.heartbeat.load(Acquire))<=20_000,
                    "proxy control stopped or stale");
                Ok(state)
            }
            #[cfg(test)]
            Self::Manual(f)=>{
                Ok(if f.fenced(now)?{GRANTED|DRAIN}else if f.released().is_some(){GRANTED}else{0})
            }
        }
    }
    pub(super) fn finish(self)->Result<Fence>{
        match self{
            Self::Worker(s,h)=>{
                s.quit.store(true,Release);
                h.join().map_err(|_|anyhow!("proxy control panic"))
            }
            #[cfg(test)]
            Self::Manual(f)=>Ok(f),
        }
    }
}

pub(super) fn withheld_senders(p:&Participant)->Result<bool>{
    for role in ["relay","v0"] {
        let path=p.dir.join(format!("{role}.closed"));
        let unstarted=role=="v0" && p.dir.join("proxy.unstarted").try_exists()?;
        ensure!(!p.dir.join(format!("{role}.observed")).try_exists()? &&
            !p.dir.join(format!("{role}.end")).try_exists()?,"released sender on withheld attempt");
        if unstarted{
            let bytes=std::fs::read(p.dir.join("proxy.unstarted"))?;
            let doc:Value=serde_json::from_slice(&bytes)?;
            ensure!(!path.try_exists()? && !p.dir.join("v0.ready").try_exists()? &&
                doc["at"].is_u64() && doc["at"].as_u64().unwrap()<=(p.clock)() &&
                bytes==encode(&json!({"version":"mv.i2.unstarted.1","run":p.run,"role":"v0","at":doc["at"]}))?,
                "unstarted sender");
            continue;
        }
        if !path.try_exists()?{return Ok(false);}
        let bytes=std::fs::read(path)?;
        let doc:Value=serde_json::from_slice(&bytes)?;
        ensure!(matches!(doc["cause"].as_str(),Some("bind"|"handshake"|"setup"|"withheld"))
            && doc["at"].is_u64() && doc["at"].as_u64().unwrap()<=(p.clock)()
            && bytes==encode(&json!({"run":p.run,"role":role,"at":doc["at"],
                "cause":doc["cause"],"released":false,"generated":0}))?,"sender shutdown");
    }
    Ok(true)
}

fn discard(io:&mut impl Port,watchdog:u64,counts:&mut [u64;4])->Result<()>{
    loop {
        ensure!(io.now()<watchdog,"discard watchdog");
        match io.receive()?{
            Read::Empty=>return Ok(()),
            Read::Interrupted=>continue,
            Read::Packet(_,data,_)=>{counts[2]+=1;counts[3]+=data.len() as u64;}
        }
    }
}

/// The actual socket arm and final cutoff come from the same port. A
/// deterministic port can supply the same interface without a socket bind.
pub(super) fn forward<P:Port,R>(mut p:Participant,plan:&Plan,watchdog:u64,mut io:P,handoff:&[u8],
    armed:u64,arm:Arm,env:Environment,cutoff:impl FnOnce(P)->Result<(R,(u64,u64,u64))>)->Result<R>{
    let qualified=qualified(handoff,plan)?;
    let doc:Value=serde_json::from_slice(handoff)?;
    ensure!(doc["binding"]["attempt"]["run"]!=p.run,"reused suite run");
    let dir=p.dir.clone();
    let run=u64::from_str_radix(&p.run,16)?;
    let process=&env.process;
    let trip=Arc::new(Trip::new(p.decision.clone(),"proxy",p.clock));
    let mut writer=Writer::open(&dir.join("proxy"),&dir.join("proxy.loss"),BUDGET)?;
    writer.auxiliary("settings",&encode(&serde_json::to_value(plan)?)?).inspect_err(|_|trip.trigger())?;
    ensure!(arm.port==plan.ports[2] && arm.inode>0 && arm.drops==0 && arm.overflow==1 &&
        arm.requested==4_194_304 && arm.readback==8_388_608,"socket arm");
    p.atomic("proxy.arm",&json!({"version":"mv.i2.proxy.arm.1","role":"proxy","run":p.run,
        "arm":arm,"process":process}))?;
    let generations=BTreeMap::from([("armed".into(),armed),("clock".into(),arm.at),
        ("qualified".into(),qualified),("recorder".into(),writer_generation(&dir)?),("resource".into(),arm.inode)]);
    p.mark("link.ready")?;
    p.ready(&generations,&[]).context("proxy ready")?;
    let t0=plan.t0;
    let drain=t0+if plan.profile==Profile::Pressure{7_000_000}else{17_000_000};
    let fence=Fence::new(p,watchdog);
    #[cfg(test)]
    let mut control=if env.pipe.is_none(){Control::Manual(fence)}else{Control::start(fence)?};
    #[cfg(not(test))]
    let mut control=Control::start(fence)?;
    let writer=match Ordered::start(writer,trip.clone(),env.pipe){
        Ok(w)=>w,
        Err(e)=>{trip.trigger();control.finish()?;return Err(e);}
    };
    let mut journal=Journal::default();
    let mut discarded=[0u64;4];
    let granted=Cell::new(false);
    let mut sends=0u64;
    let mut start=0;
    let driven=drive_measured(&mut io,plan,watchdog,&mut journal,&mut start,
        |t|{
            ensure!(!trip.failed(),"proxy writer loss");
            let state=control.sample(t)?;
            granted.set(state&GRANTED!=0);
            ensure!(t<t0 || granted.get(),"setup after release deadline");
            Ok(t>=drain && state&DRAIN!=0)
        },|seq,op|{
            match &op{
                Op::Input(_,_,_,_,n,_,_,_,false)=>{discarded[0]+=1;discarded[1]+=*n as u64;}
                Op::Send(at,_,_,_,n,_)=>{
                    discarded[0]-=1;discarded[1]-=*n as u64;
                    if *at>=t0 && granted.get(){sends+=1;}
                }
                _=>{}
            }
            writer.emit(seq,op)
        });
    if journal.attempted!=journal.persisted {trip.trigger();}
    let through=io.now();
    let fence=control.finish();
    if driven.is_err() && !matches!(&fence, Ok(f) if matches!(&f.stop, Some(Stop::Withheld | Stop::Revoked))){trip.trigger();}
    let sealed=writer.seal(&journal,run,through);
    let (p,grant,closed,stop)=fence?.into_parts();
    let (rows,bytes,shards)=sealed?;
    let status=match (&stop,&grant){
        (None,Some(_)) if closed=>{
            driven?;
            ensure!(discarded==[0;4] && through>=drain,"undrained proxy");
            "done"
        }
        (Some(Stop::Withheld),None)=>{
            while !withheld_senders(&p)?{
                discard(&mut io,watchdog,&mut discarded)?;
                ensure!((p.clock)()<watchdog,"sender fence watchdog");
                thread::sleep(Duration::from_millis(1));
            }
            discard(&mut io,watchdog,&mut discarded)?;
            "withheld"
        }
        (Some(Stop::Revoked),Some(_))=>{
            discard(&mut io,watchdog,&mut discarded)?;
            "revoked"
        }
        (Some(Stop::Fault(reason)),_)=>{
            if let Some(g)=grant{let _=p.end(&g,sends,None);}
            bail!("proxy fault: {reason}");
        }
        _=>{driven?;bail!("missing terminal fence");}
    };
    let (result,finish)=cutoff(io)?;
    let stop=(p.clock)();
    ensure!(arm.at<=start && start<plan.t0 && through>=start && finish.0==arm.inode &&
        finish.1==0 && through<=finish.2 && finish.2<=stop && stop<watchdog,"proxy cutoff");
    if status=="withheld"{ensure!(withheld_senders(&p)?,"senders changed");}
    p.atomic("proxy.facts",&json!({"version":"mv.i2.proxy.facts.1","run":p.run,"role":"proxy",
        "process":process,"arm":arm,"start":start,"through":through,"stop":stop,"finish":finish,
        "rows":rows,"bytes":bytes,"shards":shards,"attempted":journal.attempted,"persisted":journal.persisted,
        "lost":0,"truncated":0,"eagain":true,"granted_sends_after_t0":sends,
        "discarded":discarded,"status":status}))?;
    match grant{
        Some(g)=>p.end(&g,sends,None)?,
        None=>p.close_generator("withheld")?,
    }
    Ok(result)
}
