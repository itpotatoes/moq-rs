#[cfg(test)]
mod c13r2_gauges {
    use super::*;
    use super::c13r2_regressions::Memory;
    fn record()->Arc<TransportRecord> {
        TransportRecord::with_output(Box::new(Memory::default()),"gauges","publisher",json!({"kind":"config"}),4096).unwrap()
    }
    fn metadata(id:u64)->PublicationMetadata {
        let classes=[ObjectClass::Haptic,ObjectClass::Control,ObjectClass::Base,ObjectClass::Enhancement];
        let names=["haptic","ctl","base","t0-v8"];
        PublicationMetadata {class:classes[id as usize%4],track:names[id as usize%4].into(),
            incarnation:id/8+1,request:id/8*4+id%4,frame:id/4%2,warmup:id%16<8,
            reference_us:100,expiry_us:None}
    }
    fn cancel(stage:PublicationStage)->PublicationEvent {
        PublicationEvent::Cancellation {stage,released:0,waiter_unregistered:false,retained_quic_bytes:None}
    }
    #[tokio::test]
    async fn c13r2_return_timestamp_precedes_contended_bookkeeping() {
        let memory=Memory::default();let r=TransportRecord::with_output(Box::new(memory.clone()),"return","publisher",json!({"kind":"config"}),16).unwrap();
        let m=metadata(2);r.produced(&object(&m),32,crate::now_us());r.open_begin(&m);
        let guard=r.state.lock().unwrap();let (tx,rx)=mpsc::channel();let copy=r.clone();
        let thread=std::thread::spawn(move||{tx.send(()).unwrap();copy.open_return(&m);});
        rx.recv().unwrap();std::thread::sleep(Duration::from_millis(80));let released=crate::now_us();drop(guard);thread.join().unwrap();
        r.finish(false,&SessionTaskEnd::cancelled_at_release(),"not_observed",crate::now_us()+1_000_000).await.unwrap();
        let rows:Vec<Value>=String::from_utf8(memory.0.lock().unwrap().clone()).unwrap().lines().map(|l|serde_json::from_str(l).unwrap()).collect();
        let row=&rows.iter().find(|r|r["row"]["kind"]=="open").unwrap()["row"];
        assert!(row["return_us"].as_u64().unwrap()<released,"return is observed before recorder lock waiting");
    }
    #[tokio::test]
    async fn c13r2_sampling_work_is_independent_of_handed_history() {
        let r=record();let mut count=0;
        for n in [0,4_000,40_000] {
            while count<n {
                let mut m=metadata(count);m.class=ObjectClass::Haptic;m.track="haptic".into();m.frame=count;
                r.produced(&object(&m),64,10);r.event(&m,&PublicationEvent::Handoff {bytes:64});count+=1;
            }
            // Keep the same live pending set at every history size, including
            // repeated timestamps: only the four age-index heads are queried.
            for id in 0..4 {let mut m=metadata(id);m.incarnation=90_000;m.frame=99;
                r.produced(&object(&m),32,20);}
            let before=r.state.lock().unwrap().sample_age_queries;
            let started=std::time::Instant::now();
            for _ in 0..1000 {
                let a=r.sample_publisher(50);
                assert_eq!(a["by_class"]["haptic"]["awaiting_local_close"],n);
                assert_eq!(a["by_class"]["haptic"]["pending_oldest_age_us"],30);
            }
            let s=r.state.lock().unwrap();assert_eq!(s.pending.len(),4);assert_eq!(s.awaiting_close.len(),n as usize);
            assert_eq!(s.sample_age_queries-before,4000,"four index queries per sample, independent of handed history");
            println!("C13R2_SAMPLE_WORK handed={n} pending=4 samples=1000 age_queries=4000 elapsed_us={}",started.elapsed().as_micros());
        }
        r.finish(false,&SessionTaskEnd::cancelled_at_release(),"not_observed",crate::now_us()+1_000_000).await.unwrap();
    }
    #[derive(Clone)]
    struct Model {m:PublicationMetadata,bytes:u64,produced:u64,stage:PublicationStage,
        live:bool,handed:bool,ever_handed:bool,call:bool,called:bool,returned:bool}
    fn stage_index(s:PublicationStage)->usize {match s {
        PublicationStage::Waiting=>0,PublicationStage::Admitted=>1,PublicationStage::Opening=>2,
        PublicationStage::Writing=>3,PublicationStage::AckWaiting=>4,
        PublicationStage::Closed=>unreachable!("closed objects have no further terminal transition"),
    }}
    fn recount(r:&TransportRecord,models:&[Model],at:u64) {
        let actual=r.sample_publisher(at);
        for i in 0..4 {
            let group:Vec<_>=models.iter().filter(|p|index(p.m.class)==i).collect();
            let pending:Vec<_>=group.iter().copied().filter(|p|p.live&&!p.handed).collect();
            let expected=json!({"pending_objects":pending.len(),"pending_bytes":pending.iter().map(|p|p.bytes).sum::<u64>(),
                "pending_oldest_age_us":pending.iter().map(|p|at.saturating_sub(p.produced)).max(),
                "writing":pending.iter().filter(|p|matches!(p.stage,PublicationStage::Writing)).count(),
                "in_open_call":group.iter().filter(|p|p.call).count(),
                "handed_bytes":group.iter().filter(|p|p.ever_handed).map(|p|p.bytes).sum::<u64>(),
                "awaiting_local_close":group.iter().filter(|p|p.live&&p.handed).count()});
            assert_eq!(actual["by_class"][CLASSES[i]],expected,"recount of class {} at {}",CLASSES[i],at);
        }
    }
    #[tokio::test]
    async fn c13r2_incremental_gauges_match_seeded_transition_recount() {
        const SEED:u64=0xc13a_0005_2026_1204;
        let mut seed=SEED;let mut random=||{seed=seed.wrapping_mul(6364136223846793005).wrapping_add(1442695040888963407);seed>>32};
        let r=record();let mut models=Vec::new();let mut covered=[[[0u64;5];2];4];let mut writes_without_open=0;
        for id in 0..512 {
            let m=metadata(id);let bytes=32+random()%2000;let produced=100+random()%8;
            r.produced(&object(&m),bytes,produced);r.stage(&m,PublicationStage::Waiting);
            models.push(Model {m,bytes,produced,stage:PublicationStage::Waiting,live:true,handed:false,ever_handed:false,call:false,called:false,returned:false});
        }
        for step in 0..15000 {
            let idx=random() as usize%models.len();let p=&mut models[idx];if !p.live {continue;}
            let roll=random()%10;
            if roll<2 {
                let expiry=roll==0;
                covered[index(p.m.class)][usize::from(expiry)][stage_index(p.stage)]+=1;
                r.event(&p.m,&if expiry {PublicationEvent::Expiry {stage:p.stage,released:0}}else{cancel(p.stage)});
                p.call=false;if !p.handed {p.live=false;}
            }else {match p.stage {
                PublicationStage::Waiting=>{p.stage=PublicationStage::Admitted;r.stage(&p.m,p.stage);},
                PublicationStage::Admitted=>{
                    if p.m.class.long_lived() && p.m.frame==1 {p.stage=PublicationStage::Writing;writes_without_open+=1;}
                    else {p.stage=PublicationStage::Opening;}
                    r.stage(&p.m,p.stage);
                },
                PublicationStage::Opening=>{
                    if !p.called {r.open_begin(&p.m);p.called=true;p.call=true;}
                    else if !p.returned {r.open_return(&p.m);p.call=false;p.returned=true;}
                    else {p.stage=PublicationStage::Writing;r.stage(&p.m,p.stage);}
                },
                PublicationStage::Writing=>{
                    // Real publication invokes Writing twice; it is idempotent.
                    r.stage(&p.m,p.stage);r.event(&p.m,&PublicationEvent::Handoff {bytes:p.bytes});
                    p.handed=true;p.ever_handed=true;p.stage=PublicationStage::AckWaiting;
                },
                PublicationStage::AckWaiting=>{r.event(&p.m,&PublicationEvent::Close {released:0,outcome:"observed"});p.live=false;},
                PublicationStage::Closed=>unreachable!("closed objects are no longer live"),
            }}
            recount(&r,&models,200+step);
        }
        for (i,class) in covered.iter().enumerate(){for (cause,stages) in class.iter().enumerate(){
            assert!(stages.iter().all(|n|*n>0),"class={i} cause={cause} stage coverage={stages:?}");
        }}
        assert!(writes_without_open>0);
        println!("C13R2_RECOUNT seed={SEED} objects={} terminal_coverage={covered:?} persistent_writes_without_open={writes_without_open}",models.len());
        for p in &mut models {if p.live {if !p.handed {r.event(&p.m,&cancel(p.stage));p.call=false;}
            r.event(&p.m,&PublicationEvent::Close {released:0,outcome:"observed"});p.live=false;}}
        recount(&r,&models,20_000);
        r.finish(true,&SessionTaskEnd::cancelled_at_release(),"not_observed",crate::now_us()+1_000_000).await.unwrap();
    }
}
