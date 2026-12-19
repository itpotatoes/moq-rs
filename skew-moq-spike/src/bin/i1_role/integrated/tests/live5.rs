//! Real upload, JoinSet, stamped body readers, Fanout, SUB and recorder.
//! Only network delivery and the monotonic clock are driven by the test.
use super::*;
use moq_transport::serve::{ServeError,SubgroupObjectWriter};

const D:u64=T+17_000_000;
const BASE:usize=44;
struct Body { tier:u8, raw:u64, writer:SubgroupObjectWriter, bytes:Bytes }
impl Body {
    fn publish(mut self,l:&Link,reset:bool)->Result<()>{
        l.offline_settle(self.tier,self.raw,!reset);
        if reset { self.writer.abort(ServeError::Cancel)?; }
        else { self.writer.write(self.bytes)?; }
        Ok(())
    }
}

fn held(log:&Rows)->usize{
    log.lock().unwrap().iter().rev().find(|r|r["kind"]=="sub_task" && r["uni"]==false)
        .map_or(0,|r|r["count"].as_u64().unwrap() as usize)
}

async fn wave(limit:usize,deny:bool,at:u64,sub:bool)->Result<()>{
    TIME.set(T);
    let dir=std::env::temp_dir().join(format!("i2-wave-{}",uuid::Uuid::new_v4()));
    fs::create_dir(&dir)?;
    let j=JournalOwner::open(&dir.join("relay"),RUN,"relay",64<<20,&mut Budget(0))?;
    let log=Rows::default();
    let raw=j.sink();
    let capture=log.clone();
    let sink:Sink=Arc::new(move|v|{raw(v.clone());capture.lock().unwrap().push(v);});
    let mut frames=[[[0usize;2];16];15];
    for row in &mut frames { row[..4].fill([8,2]); }
    let config=json!({"schema":"mv.i2.1","kind":"comparison.v1","role":"relay",
        "run":format!("{RUN:016x}"),"pictures":420,"clock":"CLOCK_MONOTONIC","t0_us":T,
        "phase":0,"rows":frames,"transport":{"max_request_id":8192},"policy":if sub{"SUB"}else{"FULL"}});
    let start=sub.then_some(Start::LargestObject);
    let role=Role::prepare(&config,"d".repeat(64),"relay",start,sink,clock,None)?;
    let hub=role.hub.as_ref().unwrap().clone();
    let up=role.observer.link(true,None,"127.0.0.1:9001".parse()?,D)?;
    up.prepare_i2(&role.plan,start)?;
    up.share_dispatch_order(role.sink.clone())?;
    let down=role.observer.link(true,Some(0),"127.0.0.1:9002".parse()?,D)?;
    down.prepare_i2(&role.plan,start)?;
    down.share_dispatch_order(role.sink.clone())?;
    if sub {
        checked(checked(hub.lock().unwrap().viewer(0))?.lock().unwrap().attach_sub(&down))?;
        up.attach_sub_publication(&down)?;
    }
    let controls=(0..BASE).map(|_|up.task_permit("owner")).collect::<Result<Vec<_>,_>>()?;
    let mut tracks=Vec::new();
    let mut owners=Vec::new();
    for tier in 1..=5 {
        let (w,r)=Track::new(up.namespace(false),wire::media_name(tier)).produce();
        let groups=w.subgroups()?;
        up.offline_track(2*tier as u64+1,&groups.info);
        tracks.push(groups);
        owners.push(tokio::spawn(data::upload(up.clone(),r,hub.clone(),None,role.outputs.clone(),role.sink.clone(),tier)));
    }
    TIME.set(T+14_000_000);
    let mut bodies=Vec::new();
    for i in 0..limit-BASE {
        // Leave the two completed children in separate JoinSets. Their
        // parents wait for the next group without collecting either.
        let (tier,index)=match i {0..=212=>(1,i),213=>(2,0),_=>(3+((i-214)%2) as u8,(i-214)/2)};
        let raw=4*i as u64+2;
        let length=role.plan.table()[&(index,tier)];
        let writer=up.offline_visual(&mut tracks[tier as usize-1],tier,raw,length);
        let bytes=checked(wire::Media{tier,index,length,t0:T}.encode(g(T,index)))?;
        let body=Body{tier,raw,writer,bytes};
        if matches!(i,211..=213) || i+1==limit-BASE {
            for _ in 0..64 {
                if held(&log)==BASE+i+1 {break}
                tokio::task::yield_now().await;
            }
            assert_eq!(held(&log),BASE+i+1,"real child reservation");
        }
        if i==212 || i==213 {
            body.publish(&up,false)?;
            wait(&log,"GateInput",3*(i-211)).await;
            assert_eq!(count(&log,"receipt"),i-211);
            assert_eq!(held(&log),BASE+i+1);
        } else { bodies.push(body); }
    }
    assert_eq!(held(&log),limit);
    assert_eq!(count(&log,"GateInput"),6);
    // Tick delivery and anchor consumers can progress behind partial visual
    // readers. Hold one viewer at submission and join it after releasing it.
    let mut driver=TickDriver::new(&hub.lock().unwrap());
    let tick=checked(wire::Media{tier:0,index:0,length:wire::tick_len(0),t0:T}.encode(T))?;
    let read=d::Read{work:json!({"job":[1,0,0]}),stream:9002,complete:d::Ref{role:"relay".into(),seq:1},complete_us:clock()};
    let mut out=Vec::new();
    crate::TEST_ANCHORS.set(2);
    driver.tick(0,tick,0,0,read,|v,_,_|{out.push(v);Ok(())})?;
    tokio::task::yield_now().await;
    assert_eq!(out,[0,1,2]);
    crate::TEST_ANCHORS.set(3);
    driver.finish().await?;
    assert_eq!(held(&log),limit);
    if deny {
        let before=count(&log,"sub_task");
        assert!(matches!(up.task_permit("other"),Err(SessionError::TooManyRequests)));
        let raw=4*(limit-BASE) as u64+2;
        let denied=up.offline_visual(&mut tracks[4],5,raw,role.plan.table()[&(0,5)]);
        up.offline_settle(5,raw,false);
        drop(denied);
        up.offline_close(5);
        let error=owners.pop().unwrap().await?.unwrap_err();
        assert!(matches!(error.downcast_ref::<SessionError>(),Some(SessionError::TooManyRequests)));
        assert_eq!(count(&log,"sub_task"),before,"denial must not create a child or permit");
    }
    // One actual collection unblocks reuse. The remaining children all
    // receive their bodies before any of them can run again.
    up.offline_close(2);
    drop(tracks.remove(1));
    owners.remove(1).await??;
    assert_eq!(held(&log),limit-1);
    let reuse=up.task_permit("reuse")?;
    assert_eq!(log.lock().unwrap().last().unwrap()["id"],limit+1,"no denied serial");
    assert_eq!(held(&log),limit);
    TIME.set(at);
    let d_inventory=bodies.len();
    for (i,body) in bodies.into_iter().enumerate(){body.publish(&up,i==0)?;}
    assert_eq!(count(&log,"GateInput"),6);
    for tier in 1..=if deny{4}else{5} {if tier!=2{up.offline_close(tier);}}
    drop(tracks);
    for owner in owners {owner.await??;}
    assert_eq!(held(&log),BASE+1);
    // Count raw completions at the inclusive fence independently of
    // collections and the later receiver_inventory. One body was reset.
    let through_d=log.lock().unwrap().iter().filter(|x|x["kind"]=="receipt"
        && x["read"].as_u64().unwrap()<=D).count();
    assert_eq!(through_d,2+usize::from(at<=D)*(d_inventory-1));
    assert_eq!(count(&log,"IngressReset"),1);
    assert_eq!(count(&log,"GateInput"),3*(limit-BASE));
    assert_eq!(count(&log,"Validation"),limit-BASE);
    assert_eq!(count(&log,"drained"),5);
    if sub {
        let rows=log.lock().unwrap();
        for stage in ["complete","validated"]{
            assert_eq!(rows.iter().filter(|x|x["kind"]=="sub_publication" && x["stage"]==stage).count(),limit-BASE-1);
        }
    }
    drop(reuse);
    drop(controls);
    assert_eq!(held(&log),0);
    assert_eq!(count(&log,"sub_task"),2*(limit+1));
    assert_eq!(up.balances(),[0;3]);
    TIME.set(D+2);
    up.receiver_inventory()?;
    drop(hub);
    drop(role);
    drop(down);
    assert_eq!(Arc::strong_count(&up),1,"unsettled upload child");
    drop(up);
    let high=j.watermark();
    let mut saved=Value::Null;
    let result=j.seal_with(clock(),json!({}),if deny{"failed"}else{"closed"},|s|saved=s.clone());
    let seal=if deny {
        assert_eq!(result.unwrap_err().to_string(),"failed I2 seal");
        assert_eq!(saved["status"],"failed");
        saved
    }else{result?};
    assert_eq!(seal["lost"],0);
    assert_eq!(seal["queued_B"],seal["drained_B"]);
    println!("peak={limit} denied={deny} at={at} held_before_release={d_inventory} watermark={high:?}");
    Ok(())
}

#[tokio::test]
async fn upload_live5()->Result<()>{
    for (limit,at) in [(478,D-1),(523,D),(665,D+1),(768,D-1),(769,D),(1024,D+1)]{
        wave(limit,false,at,limit==523).await?;
    }
    wave(1024,true,D,false).await
}

#[tokio::test]
async fn failed_owner_live5()->Result<()>{
    for case in ["timeout","abort","child error","child panic"] {
        TIME.set(T);
        let log=Rows::default();
        let rows=log.clone();
        let sink:Sink=Arc::new(move|v|{
            if case=="child panic" && v["kind"]=="Ingress" {panic!("injected child panic");}
            rows.lock().unwrap().push(v);
        });
        let mut frames=[[[0usize;2];16];15];
        for row in &mut frames { row[..4].fill([8,2]); }
        let config=json!({"schema":"mv.i2.1","kind":"comparison.v1","role":"relay",
            "run":format!("{RUN:016x}"),"pictures":420,"clock":"CLOCK_MONOTONIC","t0_us":T,
            "phase":0,"rows":frames,"transport":{"max_request_id":8192},"policy":"FULL"});
        let role=Role::prepare(&config,"d".repeat(64),"relay",None,sink,clock,None)?;
        let up=role.observer.link(true,None,"127.0.0.1:9001".parse()?,D)?;
        up.prepare_i2(&role.plan,None)?;
        let hub=role.hub.as_ref().unwrap().clone();
        let (w,r)=Track::new(up.namespace(false),wire::media_name(1)).produce();
        let mut groups=w.subgroups()?;
        up.offline_track(3,&groups.info);
        let mut owner=role.owner;
        let permit=up.task_permit("upload")?;
        let child=checked(owner.spawn("upload",data::upload(up.clone(),r,hub.clone(),None,
            role.outputs.clone(),role.sink.clone(),1)))?;
        let mut bodies=Vec::new();
        TIME.set(D-1);
        let n=if case.starts_with("child"){1}else{257};
        for i in 0..n {bodies.push(up.offline_visual(&mut groups,1,4*i+2,36));}
        wait(&log,"sub_task",n as usize+1).await;
        assert_eq!(held(&log),n as usize+1);
        TIME.set(D);
        if case.starts_with("child") {
            up.offline_settle(1,2,true);
            bodies.pop().unwrap().write(Bytes::from(vec![0;36]))?;
            up.offline_close(1);
            drop(groups);
        }else if case=="abort"{child.abort();}
        TIME.set(D+1);
        let deadline=if case=="timeout"{clock()}else{D+1_700_000};
        assert!(owner.shutdown(deadline).await.is_err(),"failure must survive the last free");
        drop(permit);
        // Dropping the owner's permit map does not prove child destruction.
        // Only the children and their parent took additional Fanout references.
        tokio::time::timeout(Duration::from_secs(2),async{
            while Arc::strong_count(&hub)!=2 {tokio::task::yield_now().await;}
        }).await?;
        assert_eq!(held(&log),0);
        assert_eq!(count(&log,"sub_task"),2*(n as usize+1));
        let rows=log.lock().unwrap();
        let terminal=rows.iter().find(|x|x["kind"]=="owner_join").unwrap();
        assert_eq!(terminal["active"],0);
        let field=match case{"timeout"=>"timeout","abort"=>"cancelled",_=>"failed"};
        assert_eq!(terminal[field],true,"{case}");
    }
    Ok(())
}

#[test]
fn short_fixture_live5()->Result<()>{
    for (fixture,arm,frames,phase) in [
        (d::Fixture::Pressure,None,vec![],0),
        (d::Fixture::LifeA,Some(d::Arm::L1),vec![[[8,2];16];15],10)
    ]{
        let plan=checked(d::Plan::new(RUN,T,"d".repeat(64),fixture,arm,&frames,phase))?;
        let l=Observer::new(RUN,clock,Arc::new(|_|{})).link(true,Some(0),"127.0.0.1:9002".parse()?,plan.drain())?;
        l.prepare_i2(&plan,None)?;
        let held=(0..1024).map(|_|l.task_permit("owner")).collect::<Result<Vec<_>,_>>()?;
        assert!(matches!(l.task_permit("over"),Err(SessionError::TooManyRequests)));
        drop(held);
    }
    Ok(())
}
