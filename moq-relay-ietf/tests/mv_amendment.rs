// SPDX-License-Identifier: MIT OR Apache-2.0

//! Amendment 3. Adapted from the independent reviewer’s loopback probes.

use std::{
    collections::HashMap,
    fs::{self, File},
    path::{Path, PathBuf},

    time::Duration,
};

use moq_native_ietf::{quic, tls};
use moq_transport::{
    coding::{KeyValuePairs, Location, TrackNamespace},
    message::{FilterType, SubscriptionFilter},
    serve::{Subgroup, Track, TrackReader, TrackReaderMode},
    session::{Publisher, Session, Subscribe, SubscribeResponse, Subscriber},
};
use serde_json::{json, Value};
use tokio::{
    process::{Child, Command},
    task::{JoinHandle, JoinSet},
    time::{sleep, timeout},
};

const TRACKS: [&str; 4] = ["tick", "pc0", "pc1", "pc2"];
const SIZE: [usize; 4] = [210, 11_000, 30_000, 50_000];
const SETTINGS: [i32; 3] = [125, 150, 220];
const HOLDS: [u32; 3] = [0, 73, 143];
const DECL: u64 = 0xE2A3;

// Precomputed with the pinned skew-moq-spike::pack_header, using a synthetic
// generation epoch of 10^12 us. 360 ticks, then 120 frames per layer.
// The relay and its clients do not need a dependency on the endpoint crate.
const HEADERS: &[u8; 720 * 32] = include_bytes!("fixtures/mv-a-headers.bin");

fn payload(channel: usize, group: u64) -> Vec<u8> {
    let row = [0, 360, 480, 600][channel] + group as usize;
    let mut bytes = HEADERS[32 * row..32 * (row+1)].to_vec();
    bytes.resize(SIZE[channel], row as u8);
    bytes
}

fn now() -> u64 {
    let mut ts = libc::timespec { tv_sec: 0, tv_nsec: 0 };
    // SAFETY: ts points to valid storage for the system call.
    assert_eq!(unsafe { libc::clock_gettime(libc::CLOCK_MONOTONIC, &mut ts) }, 0);
    ts.tv_sec as u64 * 1_000_000 + ts.tv_nsec as u64 / 1_000
}

async fn until(target_us: u64) {
    sleep(Duration::from_micros(target_us.saturating_sub(now()))).await;
}

fn declaration(viewer: u8, incarnation: u32) -> KeyValuePairs {
    let mut value = b"MVA1".to_vec();
    value.extend_from_slice(&[1, viewer, 0, 0]);
    value.extend_from_slice(&incarnation.to_le_bytes());
    value.extend_from_slice(&SETTINGS[viewer as usize].to_le_bytes());
    value.extend_from_slice(&HOLDS[viewer as usize].to_le_bytes());
    value.extend_from_slice(&[0; 4]);
    let mut params = KeyValuePairs::new();
    params.set_bytesvalue(DECL, value);
    params
}

fn fixture(name: &str) -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures").join(name)
}

fn audit(dir: &Path) -> Vec<Value> {
    let log=fs::read_to_string(dir.join("relay_audit.jsonl")).unwrap();
    log.split_inclusive('\n').filter(|s|s.ends_with('\n')).map(|s|serde_json::from_str(s).unwrap()).collect()
}

struct Bed {
    child: Child,
    dir: PathBuf,
    namespace: TrackNamespace,
    url: url::Url,
    t0: u64,
    port: u16,
}

impl Bed {
    async fn start(case: &str, frames:u32) -> Self {
        let dir = std::env::temp_dir().join(format!("mv-rl-{case}-{}-{}", std::process::id(), now()));
        fs::create_dir(&dir).unwrap();
        let ns = format!("skew-mv-{case}");
        let port = match std::env::var("MV_INT_PORTS").as_deref() {
            Ok("46950") => 46990,
            Ok("47250") => 47290, // stage 2a reservation 47290-47299
            _ => 46840,
        };
        let entries=if case=="capacity" {
            let mut v=(0..9).map(|i| json!({"track":"pc1","frame":i,"pred_offset_us":140000})).collect::<Vec<_>>();
            v.push(json!({"track":"pc2","frame":5,"pred_offset_us":140000}));
            v
        } else {vec![]};
        fs::write(dir.join("plan.json"), json!({"run_id":case,"frames":frames,"fps":30,"tick_hz":90,
            "bytes":{"tick":210,"pc0":11000,"pc1":30000,"pc2":50000},"seed":20261212,"drain_us":1500000}).to_string()).unwrap();
        fs::write(dir.join("fixture.json"), json!({"run_id":case,"entries":entries}).to_string()).unwrap();
        let addr = format!("127.0.0.1:{port}");
        let t0 = now() + 800_000;
        let policy = if case=="capacity" {"pf"} else {"pass"};
        // Same public test-only localhost fixture as tests/common.
        let mut child = Command::new(env!("CARGO_BIN_EXE_moq-relay-ietf"))
            .args(["--bind", &addr, "--mv-run-id", case, "--mv-namespace", &ns,
                   "--mv-expect-viewers", "3", "--mv-policy", policy,
                   "--mv-t0-us", &t0.to_string()])
            .arg("--mv-run-dir").arg(&dir)
            .arg("--mv-fixture").arg(dir.join("fixture.json"))
            .arg("--coordinator-file").arg(dir.join("coordinator.json"))
            .arg("--tls-root").arg(fixture("localhost-test-only.crt"))
            .arg("--tls-cert").arg(fixture("localhost-test-only.crt"))
            .arg("--tls-key").arg(fixture("localhost-test-only.key"))
            .env("RUST_LOG", "warn")
            .stdout(File::create(dir.join("relay.stdout")).unwrap())
            .stderr(File::create(dir.join("relay.stderr")).unwrap())
            .kill_on_drop(true).spawn().unwrap();
        eprintln!("case={case} dir={} relay={addr}", dir.display());
        while !dir.join("relay_audit.jsonl").exists() {
            assert!(child.try_wait().unwrap().is_none(), "relay exited during startup");
            sleep(Duration::from_millis(5)).await;
        }
        Self {
            child, dir, namespace: TrackNamespace::from_utf8_path(&ns),
            url: url::Url::parse(&format!("https://{addr}")).unwrap(),
            t0, port,
        }
    }

    async fn stop(&mut self) {
        let pid = self.child.id().unwrap();
        // SAFETY: the child is ours and has not been reaped.
        assert_eq!(unsafe { libc::kill(pid as libc::pid_t, libc::SIGTERM) }, 0);
        assert!(self.child.wait().await.unwrap().success());
    }

    async fn peer(&mut self) -> Peer { self.peer_gate(false).await }
    async fn peer_gate(&mut self, parked:bool) -> Peer {
        self.port += 1;
        assert!(self.port <= match std::env::var("MV_INT_PORTS").as_deref() {
            Ok("46950") => 46999,
            Ok("47250") => 47299,
            _ => 46849,
        });
        let config = tls::Args {
            root: vec![fixture("localhost-test-only.crt")], disable_verify: true, ..Default::default()
        }.load().unwrap();
        let addr = format!("127.0.0.1:{}", self.port);
        let config=quic::Config::new(addr.parse().unwrap(), None, config).unwrap();
        let mut url = self.url.clone();
        let uni = if parked { 8 } else { 100 };
        let config = if parked {
            // The peer reports its configured override in the CONNECT request.
            url.query_pairs_mut().append_pair("mv_initial_max_streams_uni", &uni.to_string());
            config.with_max_concurrent_uni_streams(uni)
        } else { config };
        let (config, mut telemetry) = config.with_telemetry();
        let endpoint=quic::Endpoint::new(config).unwrap();
        let (gate,rx)=tokio::sync::watch::channel(!parked);
        let (raw, _, transport) = endpoint.client.connect(&url, None).await.unwrap();
        let applied = telemetry.recv().await.unwrap().applied;
        assert_eq!(applied.max_concurrent_uni_streams, uni);
        assert_eq!(applied.max_concurrent_bidi_streams, 100);
        assert_eq!(applied.stream_receive_window, 1_250_000);
        assert_eq!(applied.receive_window, (1u64 << 62) - 1);
        assert_eq!(applied.send_window, 10_000_000);
        let (session, publisher, subscriber) = Session::connect(raw.clone(), None, transport)
            .await.unwrap();

        let task = tokio::spawn(async move {
            if let Err(err) = session.run_with_receive_gate(parked.then_some(rx)).await {
                if !err.is_graceful_close() {
                    eprintln!("{addr} unexpected client session end: {err:?}");
                }
            }
        });
        Peer { _gate:gate,raw, publisher, subscriber, task, _endpoint: endpoint }
    }
}

struct Peer {
    _gate:tokio::sync::watch::Sender<bool>,
    raw: web_transport::Session,
    publisher: Publisher,
    subscriber: Subscriber,
    task: JoinHandle<()>,
    _endpoint: quic::Endpoint,
}

impl Drop for Peer {
    fn drop(&mut self) {
        self.raw.close(0, "test end");
        self.task.abort();
    }
}
use moq_transport::serve::{SubgroupsWriter, SubgroupWriter, SubgroupsReader};
use moq_transport::session::PublishNamespace;
type Handle=(Subscribe, TrackReader);
struct Origin {
    _peer:Peer, ns:PublishNamespace, tracks:HashMap<String, SubgroupsWriter>, tasks:JoinSet<()>
}
impl Origin {
    async fn new(b:&mut Bed)->Self {
        let mut p=b.peer().await;
        let ns=p.publisher.publish_namespace_open(b.namespace.clone()).unwrap();
        ns.ok().await.unwrap();
        Self{_peer:p,ns,tracks:HashMap::new(),tasks:JoinSet::new()}
    }
    async fn accept(&mut self,n:usize) {
        for _ in 0..n {
            let mut s=self.ns.subscribed().await.unwrap().unwrap();
            assert!(s.params.0.is_empty());
            let name=s.track_name.to_string_lossy().into_owned();
            let (w,r)=Track::new(s.track_namespace.clone(),s.track_name.clone()).produce();
            self.tracks.insert(name,w.subgroups().unwrap());
            s.accept(&r).await.unwrap();
            self.tasks.spawn(async move{let _=s.serve_accepted(r).await;});
        }
    }
    fn group(&mut self,track:&str,i:u64,k:u64)->SubgroupWriter {
        self.tracks.get_mut(track).unwrap().create(Subgroup{group_id:i,subgroup_id:k,priority:1}).unwrap()
    }
    fn send(&mut self,track:&str,i:u64) {
        self.group(track,i,0).write(payload(TRACKS.iter().position(|&t| t==track).unwrap(),i).into()).unwrap();
    }
}
fn param(v:u8,inc:u32)->KeyValuePairs {
    let mut p=declaration(v.min(2),inc);
    p.set_subscription_filter(&SubscriptionFilter{filter_type:FilterType::AbsoluteStart,start_location: Some(Location::new(0,0)),end_group_id:None}).unwrap();
    let moq_transport::coding::Value::BytesValue(bytes)=&mut p.0[0].value else {panic!()};
    bytes[5]=v;
    p
}
async fn sub(b:&Bed,p:&mut Peer,track:&str,params:KeyValuePairs)->Handle {
    let (w,r)=Track::new(b.namespace.clone(),track).produce();
    (p.subscriber.subscribe_open_with_params(w,params).await.unwrap(),r)
}
async fn all(b:&mut Bed,v:u8,inc:u32,parked:bool)->(Peer,Vec<Handle>) {
    let mut p=b.peer_gate(parked).await;
    let mut subs=Vec::new();
    for t in TRACKS {subs.push(sub(b,&mut p,t,param(v,inc)).await);}
    (p,subs)
}
async fn groups(s:&Handle)->SubgroupsReader {
    match s.1.mode().await.unwrap(){TrackReaderMode::Subgroups(r)=>r,_=>panic!()}
}
async fn get(g:&mut SubgroupsReader)->(u64,u64,usize) {
    let mut group=g.next().await.unwrap().unwrap();
    let mut object=group.next().await.unwrap().unwrap();
    let data=object.read_all().await.unwrap();
    (group.group_id,group.subgroup_id,data.len())
}
async fn settle() { sleep(Duration::from_millis(100)).await; }
fn rows(b:&Bed,kind:&str)->Vec<Value> {
    audit(&b.dir).into_iter().filter(|r|r["rec"]==kind).collect()
}

// Run the synthetic publishers serially in the reserved port range.
async fn probe(future: impl std::future::Future<Output=()>) {
    static LOCK:tokio::sync::Mutex<()>=tokio::sync::Mutex::const_new(());
    let _exclusive=LOCK.lock().await;
    timeout(Duration::from_secs(10),future).await.unwrap();
}

fn range(viewer:u8,inc:u32,start:u64,end:Option<u64>)->KeyValuePairs {
    let mut p=param(viewer,inc);
    p.set_subscription_filter(&SubscriptionFilter {
        filter_type: if end.is_some(){FilterType::AbsoluteRange}else{FilterType::AbsoluteStart},
        start_location:Some(Location::new(start,0)), end_group_id:end,
    }).unwrap();
    p
}

#[tokio::test(flavor="multi_thread",worker_threads=4)]
async fn r1_cached_return_and_absent_copy(){
    probe(async {
        let mut b=Bed::start("cached",68).await;
        let mut o=Origin::new(&mut b).await;
        let mut initial=b.peer().await;
        let original=sub(&b,&mut initial,"pc1",range(1,1,0,Some(44))).await;
        let mut keep=b.peer().await;
        let continuous=sub(&b,&mut keep,"pc1",param(0,1)).await;
        o.accept(1).await;
        drop(original);drop(initial);
        until(b.t0+2_200_000).await;
        o.send("pc1",66);
        assert_eq!(get(&mut groups(&continuous).await).await.0,66);
        let mut returning=b.peer().await;
        let again=sub(&b,&mut returning,"pc1",range(1,2,66,None)).await;
        let delivered=timeout(Duration::from_millis(500),async{get(&mut groups(&again).await).await.0}).await.ok();
        b.stop().await;
        let bounds=rows(&b,"mv_sub_bound").into_iter().find(|r|r["incarnation"]==2);
        let decisions:Vec<_>=rows(&b,"mv_decision").into_iter().filter(|r|r["incarnation"]==2).collect();
        eprintln!("CACHED received={delivered:?} bound={bounds:?} terminals={decisions:?}");
        let bound=bounds.unwrap();
        assert_eq!(bound["first_group"],66);assert_eq!(bound["cached_high"],66);
        assert_eq!(bound.get("last_group"),Some(&Value::Null));
        assert_eq!(decisions.len(),2);
        assert!(decisions.iter().any(|r|r["frame"]==66&&r["decision"]==if delivered==Some(66){"forward"}else{"omitted"}));
        assert!(decisions.iter().any(|r|r["frame"]==67&&r["decision"]=="omitted"&&r["reason"].is_string()));
    }).await;
}

#[tokio::test(flavor="multi_thread",worker_threads=4)]
async fn r1_requires_start_after_release(){
    probe(async {
        let mut b=Bed::start("implicit",1).await;
        let _o=Origin::new(&mut b).await;
        let mut p=b.peer().await;
        until(b.t0).await;
        let (w,_r)=Track::new(b.namespace.clone(),"tick").produce();
        let mut s=p.subscriber.prepare_subscribe_with_params(w,declaration(0,1)).unwrap();
        s.send_request();
        let response=s.response().await;
        b.stop().await;
        eprintln!("IMPLICIT response={response:?} decl={:?}",rows(&b,"mv_decl"));
        assert!(matches!(response,SubscribeResponse::Refused{..}));
        assert_eq!(rows(&b,"mv_decl")[0]["reason"],"missing_start");
    }).await;
}
async fn pressure(limits:bool) {
    let mut b=Bed::start("credit",17).await;
    let mut o=Origin::new(&mut b).await;
    let (_slow,_h0)=all(&mut b,0,1,true).await;
    let (_fast,h1)=all(&mut b,1,1,false).await;
    let _third=all(&mut b,2,1,false).await;
    o.accept(4).await;
    settle().await;
    assert_eq!(rows(&b,"mv_ready").len(),1);
    for i in 0..15 {o.send("pc1",i);}
    settle().await;
    o.send("pc0",16);
    o.send("tick",48);
    o.send("pc1",16);
    o.send("pc2",16);
    let base=get(&mut groups(&h1[1]).await).await;
    let tick=get(&mut groups(&h1[0]).await).await;
    assert_eq!((base.0,tick.0),(16,48));
    settle().await;
    let count=|v:u8|rows(&b,"mv_handoff").into_iter().filter(|r|r["viewer"]==v).count();
    let (a,c)=(count(0),count(1));
    eprintln!("CREDIT before signal slow PC handoffs={a} fast PC handoffs={c}, fast base={base:?} tick={tick:?}");
    b.stop().await;
    let no_attempt=rows(&b,"mv_handoff").into_iter().filter(|r|r["first_write_us"].is_null()).count();
    let done=rows(&b,"mv_relay_done").pop().unwrap();
    eprintln!("CREDIT no first write={no_attempt} {done}");
    assert_eq!(c,18);
    assert!(a<c && no_attempt>0);
    let handoffs=rows(&b,"mv_handoff");
    if limits {
        let sessions=rows(&b,"mv_session_limits");
        let opens=rows(&b,"mv_open_error");
        eprintln!("LIMITS sessions={sessions:?}, open errors={}",opens.len());
        assert_eq!(sessions.len(),4);
        assert_eq!(sessions.iter().filter(|r|r["initial_max_streams_uni"]==100).count(),3);
        assert!(sessions.iter().all(|r| r["initial_max_data"]==(1u64<<62)-1 && r["initial_max_stream_data_uni"]==1_250_000
            && r["initial_max_streams_bidi"]==100 && r["send_window"]==10_000_000));
        let slow=handoffs.iter().find(|r|r["viewer"]==0).unwrap()["session"].clone();
        assert_eq!(sessions.iter().filter(|r|r["session"]==slow).count(),1);
        assert!(sessions.iter().any(|r| r["session"]==slow && r["initial_max_streams_uni"]==8 && r["initial_max_data"].is_u64() && r["initial_max_stream_data_uni"].is_u64()));
        assert!(opens.iter().any(|r|r["viewer"]==0&&r["track"]=="pc0"&&r["group"]==16));
        assert!(opens.iter().any(|r| r["track"]=="tick" && r["group"]==48));
        assert!(opens.iter().all(|r|r["viewer"]==0 && r["waited_us"].as_u64().unwrap()>0));
        assert!(handoffs.iter().filter(|r|r["viewer"]!=0).all(|r|r["open_wait_us"].is_u64() && r["status"]=="ok"));
    }else{
        let forwards=rows(&b,"mv_decision").into_iter().filter(|r|r["decision"]=="forward").count();
        assert_eq!(forwards,51);
        assert_eq!(done["forward_decisions"],forwards);
        assert_eq!(done["handoffs_failed"],no_attempt);
        assert_eq!(done["handoffs_ok"],handoffs.len()-no_attempt);
        assert!(handoffs.iter().any(|r|r["track"]=="pc1"&&r["viewer"]==0&&r["first_write_us"].is_null()&&r["status"]=="cancelled"));
        for r in handoffs{
            if r["first_write_us"].is_null(){
                assert_eq!(r["bytes_written"],0);assert!(r["open_wait_us"].is_null());assert_ne!(r["status"],"ok");
            } else {
                assert_eq!(r["bytes_written"],r["bytes"]);assert_eq!(r["status"],"ok");
                assert!(r["open_wait_us"].is_u64());
            }
        }
    }
}
#[tokio::test(flavor="multi_thread",worker_threads=4)]
async fn r2_no_payload_under_backpressure(){probe(async{pressure(false).await;}).await;}

#[tokio::test(flavor="multi_thread",worker_threads=4)]
async fn r2_partial_bytes(){probe(async{
    let mut b=Bed::start("partial",2).await;
    let mut o=Origin::new(&mut b).await;
    let mut p=b.peer().await;
    let mut params=param(0,1);
    params.set_delivery_timeout(100);
    let slow=sub(&b,&mut p,"pc1",params).await;
    let _other=sub(&b,&mut p,"pc0",param(0,1)).await;
    let mut normal=b.peer().await;
    let fast=sub(&b,&mut normal,"pc1",param(1,1)).await;
    let mut cancelled=b.peer().await;
    let close=sub(&b,&mut cancelled,"pc1",param(2,1)).await;
    o.accept(2).await;
    let mut stream=o.group("pc1",0,0);
    let data=payload(2,0);
    let mut obj=stream.create(data.len(),None).unwrap();
    obj.write(data[..32].to_vec().into()).unwrap();
    let mut client=groups(&close).await;
    let mut subgroup=client.next().await.unwrap().unwrap();
    let mut copy=subgroup.next().await.unwrap().unwrap();
    let got=copy.read().await.unwrap().unwrap().len();
    assert_eq!(got,32);
    drop(close);
    o.send("pc1",1);
    o.send("pc0",1);
    sleep(Duration::from_millis(180)).await;
    obj.write(data[32..].to_vec().into()).unwrap(); drop(obj); drop(stream);
    settle().await;
    let mut g=groups(&fast).await;
    let full=get(&mut g).await;
    eprintln!("PARTIAL partial client read={got} normal first={full:?}");
    assert_eq!(full.2,30000);
    let _keep=&slow;
    b.stop().await;
    let errors:Vec<_>=rows(&b,"mv_handoff").into_iter().filter(|r|r["frame"]==0&&r["status"]!="ok" && r["status"]!="forwarded").collect();
    for e in &errors {eprintln!("PARTIAL {e}");}
    assert_eq!(errors.len(),2);
    assert!(errors.iter().any(|r|r["status"]=="reset"&&r["bytes"]==30000));
    assert!(errors.iter().any(|r|r["status"]=="cancelled"&&r["bytes"]==30000));
    assert!(errors.iter().all(|r|r["bytes_written"]==32&&r["first_write_us"].is_u64()&&r["open_wait_us"].is_u64()));
    assert!(rows(&b,"mv_handoff").iter().any(|r|r["viewer"]==1&&r["bytes_written"]==30000&&r["status"]=="ok"));
}).await;}

#[tokio::test(flavor="multi_thread",worker_threads=4)]
async fn r2_zero_never_ok(){probe(async{let mut b=Bed::start("zero",1).await;
    let mut o=Origin::new(&mut b).await;
    let mut p=b.peer().await;
    let _h=sub(&b,&mut p,"pc0",param(0,1)).await;
    o.accept(1).await;
    o.group("pc0",0,0).write(Vec::<u8>::new().into()).unwrap();
    settle().await;
    b.stop().await;
    let handoffs=rows(&b,"mv_handoff");
    eprintln!("ZERO handoffs={handoffs:?}");
    assert!(handoffs.iter().all(|r|r["status"]!="forwarded"&&r["status"]!="ok"));
    assert!(rows(&b,"mv_relay_done")[0]["errors"].as_u64().unwrap()>0);}).await;}

#[tokio::test(flavor="multi_thread",worker_threads=4)]
async fn r3_expected_roster_and_loss(){probe(async{
    let mut b=Bed::start("pending",2).await;
    let mut o=Origin::new(&mut b).await;
    let (_first,handles)=all(&mut b,0,1,false).await;
    o.accept(4).await;
    until(b.t0).await;
    o.send("pc1",0);
    let first=get(&mut groups(&handles[2]).await).await;
    assert!(rows(&b,"mv_ready").is_empty());
    eprintln!("BEFORE_READY viewer0 received={first:?} while two viewers missing");
    let mut fourth=b.peer().await;
    let extra=sub(&b,&mut fourth,"tick",param(3,1)).await;
    let _second=all(&mut b,1,1,false).await;
    let _third=all(&mut b,2,1,false).await;
    settle().await;
    let while_partial=rows(&b,"mv_ready").len();
    drop(extra);
    fourth.raw.close(0,"extra leaves");
    let _=(&mut fourth.task).await;
    drop(fourth);
    settle().await;
    let before_rejoin=rows(&b,"mv_ready").len();
    for t in TRACKS {o.send(t,1);}
    settle().await;
    let a=rows(&b,"mv_handoff").into_iter().filter(|r|r["frame"]==1).count();
    assert_eq!(a,9);

    eprintln!("EXTRA gone 3x4 active, pc handoffs={a}, ready before retry={before_rejoin}");
    drop(_third);
    settle().await;
    let lost=rows(&b,"mv_ready_lost").len();
    let _successor=all(&mut b,2,2,false).await;
    settle().await;
    b.stop().await;
    let restored=rows(&b,"mv_ready").len();
    eprintln!("ROSTER partial={while_partial} retained={before_rejoin} lost={lost} restored={restored}");
    assert_eq!((while_partial,before_rejoin,lost,restored),(1,1,1,2));
}).await;}

#[tokio::test(flavor="multi_thread",worker_threads=4)]
async fn r4_invalid_before_valid(){probe(async{
    let mut b=Bed::start("identity",2).await;
    let mut o=Origin::new(&mut b).await;
    let (_first,h)=all(&mut b,0,1,false).await;
    let _second=all(&mut b,1,1,false).await;
    let _third=all(&mut b,2,1,false).await;
    o.accept(4).await;
    settle().await;
    for (t,c) in [("pc0",1),("pc1",2)] {
        o.group(t,0,1).write(payload(c,0).into()).unwrap();
    }
    o.group("pc2",0,0).write(Vec::<u8>::new().into()).unwrap();
    settle().await;
    o.send("pc0",0); o.send("pc1",0); o.send("pc2",1);
    settle().await;
    o.send("pc0",1); o.send("pc1",1);
    let mut base=groups(&h[1]).await;
    let mut upper=groups(&h[2]).await;
    let a=get(&mut base).await;
    let a2=get(&mut base).await;
    let c=get(&mut upper).await;
    let e=get(&mut groups(&h[3]).await).await;
    eprintln!("IDENTITY pc0 first/next={a:?}/{a2:?}, pc1 first={c:?}, pc2 first={e:?}");
    b.stop().await;
    let rejected=rows(&b,"mv_identity_error");
    eprintln!("IDENTITY errors={}",rejected.len());
    assert_eq!((a.1,a2.0,c.0,e.0),(0,1,0,1));
    for track in ["pc0","pc1"] {
        assert_eq!(rejected.iter().filter(|r|r["track"]==track&&r["group"]==0&&r["subgroup"]==1&&r["object"]==0).count(),1);
    }
    assert_eq!(rows(&b,"mv_decision").iter().filter(|r|r["track"]=="pc1"&&r["frame"]==0&&r["decision"]=="forward").count(),3);}).await;}

async fn raw_group(raw: &web_transport::Session, alias: u64, object: u64, size: usize) {
    use moq_transport::{coding::Encode, data::*};
    let mut buf = Vec::new();
    SubgroupHeader {
        header_type: StreamHeaderType::SubgroupIdExt,
        track_alias: alias, group_id: 0, subgroup_id: Some(0), publisher_priority: 1,
    }.encode(&mut buf).unwrap();
    SubgroupObjectExt {
        object_id_delta: object, extension_headers: Default::default(),
        payload_length: size, status: None,
    }.encode(&mut buf).unwrap();
    buf.resize(buf.len() + size, 7);
    let mut stream = raw.open_uni().await.unwrap();
    let mut sent = 0;
    while sent < buf.len() {
        sent += stream.write(&buf[sent..]).await.unwrap();
    }
    stream.finish().unwrap();
}

#[tokio::test(flavor="multi_thread",worker_threads=4)]
async fn r4_wire_id_does_not_poison_cache() {
    probe(async {
        let mut b = Bed::start("wire", 1).await;
        let o = Origin::new(&mut b).await;
        let mut p = b.peer().await;
        let h = sub(&b, &mut p, "pc1", param(0,1)).await;
        let mut s = o.ns.subscribed().await.unwrap().unwrap();
        let (_w, r) = Track::new(b.namespace.clone(), "pc1").produce();
        s.accept(&r).await.unwrap();
        raw_group(&o._peer.raw, s.id, 7, 64).await;
        settle().await;
        raw_group(&o._peer.raw, s.id, 0, 8).await;
        settle().await;
        raw_group(&o._peer.raw, s.id, 0, 96).await;
        let received = get(&mut groups(&h).await).await;
        settle().await;
        b.stop().await;
        let errors = rows(&b, "mv_identity_error");
        eprintln!("WIRE received={received:?} errors={errors:?}");
        assert_eq!(received, (0,0,96));
        assert_eq!(errors.len(), 2);
        assert_eq!(errors[0]["object"], 7);
        assert_eq!(errors[1]["bytes"], 8);
        assert_eq!(rows(&b, "mv_decision").len(), 1);
    }).await;
}

#[tokio::test(flavor="multi_thread",worker_threads=4)]
async fn r5_exhaust_only_viewer_track(){probe(async{let mut b=Bed::start("capacity",9).await;
    let mut o=Origin::new(&mut b).await;
    let (_first,h)=all(&mut b,0,1,false).await;
    let _second=all(&mut b,1,1,false).await;
    let _third=all(&mut b,2,1,false).await;
    o.accept(4).await;
    for i in 0..9{o.send("pc1",i);}
    settle().await;
    o.send("pc2",5);
    o.send("pc0",5);
    assert_eq!(get(&mut groups(&h[1]).await).await.0,5);
    until(b.t0+650_000).await;
    b.stop().await;
    let decisions=rows(&b,"mv_decision");
    let errors: Vec<_>=decisions.iter().filter(|r|r["reason"]=="pending_capacity").collect();
    let others=decisions.iter().filter(|r|r["viewer"]!=0&&r["decision"]=="forward").count();
    let pc2=decisions.iter().filter(|r|r["track"]=="pc2"&&r["decision"]=="skip_expired").count();
    eprintln!("POOL exhausted={errors:?} other forwards={others} pc2 skips={pc2}");
    assert_eq!((errors.len(),others,pc2),(1,20,1));
    assert!(errors[0]["viewer"]==0 && errors[0]["track"]=="pc1" && errors[0]["decision"]=="error");
    assert_eq!(decisions.iter().filter(|r|r["decision"]=="skip_expired").count(),9);}).await;}

#[tokio::test(flavor="multi_thread",worker_threads=4)]
async fn r6_starved_stream_credit(){probe(async{pressure(true).await;}).await;}

#[tokio::test(flavor="multi_thread",worker_threads=4)]
async fn r7_replace_only_accepted_track(){probe(async{
    let mut b=Bed::start("takeover",1).await;
    let mut o=Origin::new(&mut b).await;
    let (_first,h)=all(&mut b,0,1,false).await;
    let _second=all(&mut b,1,1,false).await;
    let _third=all(&mut b,2,1,false).await;
    o.accept(4).await;
    settle().await;
    let mut replacement=b.peer().await;
    let _t=sub(&b,&mut replacement,"tick",param(0,2)).await;
    let mut conflict=param(0,2);
    let moq_transport::coding::Value::BytesValue(bytes)=&mut conflict.0[0].value else {panic!()};
    bytes[12]=126;
    let (w,_r)=Track::new(b.namespace.clone(),"pc0").produce();
    let mut req=replacement.subscriber.prepare_subscribe_with_params(w,conflict).unwrap();
    req.send_request();
    let response=req.response().await;
    assert!(matches!(response,SubscribeResponse::Refused{..}));
    let _=h[0].0.closed().await;
    o.send("pc0",0); o.send("pc1",0); o.send("pc2",0);
    settle().await;
    b.stop().await;
    let replaced=rows(&b,"mv_decl").into_iter().filter(|r|r["status"]=="replaced").count();
    let retired=rows(&b,"mv_handoff").into_iter().filter(|r|r["viewer"]==0).count();
    eprintln!("TAKEOVER after one tick declaration, pc0={response:?}, replaced={replaced}, viewer 0 pc handoffs={retired}, footer={}",rows(&b,"mv_relay_done")[0]);
    assert_eq!((replaced,retired),(1,3));
    for handle in &h[1..] {assert_eq!(get(&mut groups(handle).await).await.0,0);}
}).await;}

#[tokio::test(flavor="multi_thread",worker_threads=4)]
async fn r7_not_found_is_not_accepted() {
    probe(async {
        let mut b = Bed::start("lookup", 1).await;
        let mut rejected = b.peer().await;
        let (w, _r) = Track::new(b.namespace.clone(), "pc0").produce();
        let mut request = rejected.subscriber.prepare_subscribe_with_params(w, param(0,1)).unwrap();
        request.send_request();
        assert!(matches!(request.response().await, SubscribeResponse::Refused { .. }));
        let _origin = Origin::new(&mut b).await;
        let mut retry = b.peer().await;
        let (w, _r) = Track::new(b.namespace.clone(), "pc0").produce();
        let mut second = retry.subscriber.prepare_subscribe_with_params(w, param(0,1)).unwrap();
        second.send_request();
        let response = second.response().await;
        b.stop().await;
        let decls = rows(&b, "mv_decl");
        eprintln!("LOOKUP retry={response:?} declarations={decls:?}");
        assert!(matches!(response, SubscribeResponse::Accepted));
        assert_eq!(decls[0]["status"], "rejected");
        assert_eq!(decls[0]["reason"], "not_found");
        assert_eq!(decls[1]["status"], "accepted");
    }).await;
}

#[tokio::test(flavor="multi_thread",worker_threads=4)]
async fn r8_reannounce_suppressed_copy(){probe(async{
    let mut b=Bed::start("reconnect",2).await;
    let mut o=Origin::new(&mut b).await;
    let (mut first,h)=all(&mut b,0,1,false).await;
    let _second=all(&mut b,1,1,false).await;
    let _third=all(&mut b,2,1,false).await;
    o.accept(4).await;
    settle().await;
    o.send("pc1",0); o.send("pc0",0);
    assert_eq!(get(&mut groups(&h[2]).await).await.0,0);
    settle().await;
    o._peer.raw.close(0,"origin exiting");
    let _=(&mut o._peer.task).await;
    drop(o);
    let old=timeout(Duration::from_secs(1),h[2].0.closed()).await;
    eprintln!("RECONNECT original pc1 closed={old:?}");
    assert!(old.is_ok());
    drop(h);
    settle().await;
    let mut o2=Origin::new(&mut b).await;
    assert!(timeout(Duration::from_millis(180),o2.ns.subscribed()).await.is_err());
    let h2=sub(&b,&mut first,"pc1",param(0,1)).await;
    o2.accept(1).await;
    o2.send("pc1",0);
    settle().await;
    o2.send("pc1",1);
    assert_eq!(get(&mut groups(&h2).await).await.0,1);
    settle().await;
    b.stop().await;
    let pc1=rows(&b,"mv_decision").into_iter().filter(|r|r["viewer"]==0&&r["track"]=="pc1").map(|r|(r["request_id"].as_u64().unwrap(),r["frame"].as_u64().unwrap())).collect::<Vec<_>>();
    eprintln!("RECONNECT no automatic request, same-session retry (request,group)={pc1:?}, footer={}",rows(&b,"mv_relay_done")[0]);
    let lost=rows(&b,"mv_source_lost").into_iter().filter(|r|r["track"]=="pc1").count();
    let repeats=rows(&b,"mv_duplicate").into_iter().filter(|r|r["track"]=="pc1" && r["group"]==0 && r["viewer"]==0).count();
    eprintln!("SOURCE pc1 losses={lost} duplicates={repeats}");
    assert_eq!((pc1.len(),repeats),(2,1));
    assert_eq!(lost,2);
    let opens=rows(&b,"mv_source_open").into_iter().filter(|r|r["track"]=="pc1").collect::<Vec<_>>();
    assert_eq!(opens.len(),2);
    assert_ne!(opens[0]["source_id"],opens[1]["source_id"]);
    let log = audit(&b.dir);
    let first_end = log.iter().position(|r|r["rec"]=="mv_source_lost"&&r["source_id"]==opens[0]["source_id"]).unwrap();
    let second_start = log.iter().position(|r|r["rec"]=="mv_source_open"&&r["source_id"]==opens[1]["source_id"]).unwrap();
    assert!(first_end < second_start);
}).await;}

#[tokio::test(flavor="multi_thread",worker_threads=4)]
async fn r8_repeated_upstream_subgroup() {
    probe(async {
        let mut b = Bed::start("repeat",1).await;
        let o = Origin::new(&mut b).await;
        let mut p = b.peer().await;
        let h = sub(&b, &mut p, "pc1", param(0,1)).await;
        let mut s = o.ns.subscribed().await.unwrap().unwrap();
        let (_w, r) = Track::new(b.namespace.clone(), "pc1").produce();
        s.accept(&r).await.unwrap();
        raw_group(&o._peer.raw, s.id, 0, 48).await;
        assert_eq!(get(&mut groups(&h).await).await.2, 48);
        raw_group(&o._peer.raw, s.id, 0, 64).await;
        settle().await;
        b.stop().await;
        let repeats = rows(&b, "mv_source_duplicate");
        eprintln!("REPEAT {repeats:?}");
        assert_eq!(repeats.len(), 1);
        assert_eq!(repeats[0]["group"], 0);
        assert_eq!(repeats[0]["bytes"], 64);
        assert_eq!(rows(&b,"mv_decision").len(), 1);
        assert_eq!(rows(&b,"mv_handoff").len(), 1);
    }).await;
}
