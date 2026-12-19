// W3 correction cases. All clocks and terminal injections are local.
#[test]
fn detached_report() {
    time(T);
    let (l,_v,_q,log)=client();
    let (writer,reader)=Track::new(l.namespace(true),"view.v0").produce();
    l.bind_report(18,&reader).unwrap();
    let mut params=KeyValuePairs::default();
    params.set_forward(true);
    l.control("decoded",&message::PublishOk{id:18,params}.into());
    let (mut detached,_keep)=serve::Subgroups{track:writer.info.clone()}.produce();
    let mut wrong=detached.append(0).unwrap();
    let mut actual=writer.subgroups().unwrap();
    let mut real=actual.append(0).unwrap();
    let r=crate::i1::Report{viewer:0,run:5,j:0,mask:7,sample_us:T,generation_us:T,read_us:0};
    let mut callbacks=0;
    assert!(l.i2_report(&mut wrong,r,|_|callbacks+=1).is_err(),"same Arc, different FIFO");
    assert_eq!((callbacks,wrong.len(),real.len(),rows(&log,"offer").len()),(0,0,0,0));
    l.i2_report(&mut real,r,|_|callbacks+=1).unwrap();
    assert_eq!((callbacks,real.len(),rows(&log,"sub_fifo").len()),(1,1,1));
}

#[tokio::test]
async fn last_prerequisite_clock(){
    for last in ["validated","install","latch"] {
        time(G+1);
        let log=Rows::default();
        let sink=log.clone();
        let link=Observer::new(5,||NOW.get(),Arc::new(move|e|{
            if (last=="validated" && e["stage"]=="validated") ||
                (last=="install" && (e["kind"]=="sub_install" || e["kind"]=="bind")) ||
                (last=="latch" && (e["action"]=="activated" || e["kind"]=="sub_join" && e["latched"]==true)) {
                time(D+1);
            }
            sink.lock().unwrap().push(e);
        })).link(true,Some(0),"127.0.0.1:47802".parse().unwrap(),D).unwrap();
        link.configure_i2(Profile::Sub(if last=="install"{Start::AbsoluteStart}else{Start::LargestObject})).unwrap();
        link.install_catalogue(Arc::new([((147,BASE),33)].into())).unwrap();
        if last!="install"{add(&link,20,BASE,147);}
        if last!="latch"{join(&link,147);}
        visible(&link,147,BASE);
        if last=="validated"{time(D);}
        complete(&link,147,BASE);
        if last=="install"{time(D);add(&link,20,BASE,147);}
        if last=="latch"{time(G+150_000);join(&link,147);}
        let cause=rows(&log,match last{"validated"=>"sub_publication","install"=>"sub_install",_=>"sub_join"}).pop().unwrap();
        let admissions=rows(&log,"sub_admission");
        assert_eq!(admissions.len(),1,"{last} still inclusive despite sink");
        assert_eq!(admissions[0]["order"]["at_us"],cause["order"]["at_us"]);
        assert!(admissions[0]["order"]["seq"].as_u64()>cause["order"]["seq"].as_u64());
        assert_eq!(NOW.get(),D+1);
        let (c,s)=super::super::loopback::endpoints().await;
        link.native.set(s).unwrap();
        Link::dispatch_sub(link.next_work().unwrap().unwrap()).await.unwrap();
        assert!(rows(&log,"open").is_empty());
        assert_eq!(rows(&log,"sub_cancel").len(),1);
        assert_eq!(rows(&log,"sub_charge").len(),2);
        assert_eq!(rows(&log,"sub_charge")[1]["jobs"],0);
        drop(c);
    }
}

#[test]
fn revoke_order(){
    struct Wake(AtomicBool);
    impl std::task::Wake for Wake {
        fn wake(self:Arc<Self>){self.0.store(true,Ordering::SeqCst);}
    }
    for first in [true,false] {
        time(G+1);
        let (l,log)=fixture(Start::LargestObject);
        add(&l,20,BASE,147);
        add(&l,22,BASE+1,147);
        join(&l,147);
        visible(&l,147,BASE);
        complete(&l,147,BASE);
        visible(&l,147,BASE+1);
        let held=l.next_work().unwrap().unwrap();
        let w=Arc::new(Wake(false.into()));
        l.sub_poll(20,(147,BASE),Some(w.clone().into()),|_,_|()).unwrap();
        assert!(l.reserve_reader(0,2));
        time(G+2);
        if first{l.revoke("reader error");}
        complete(&l,147,BASE+1);
        if !first{l.revoke("reader error");}
        assert!(!l.live(),"revoked bit");
        assert_eq!(rows(&log,"sub_fence").len(),2,"no later stop required");
        assert!(w.0.load(Ordering::SeqCst),"wake blocked writer");
        let revocation=rows(&log,"revoke").pop().unwrap();
        assert_eq!(revocation["order"]["at_us"],G+2);
        assert!(revocation["order"]["seq"].as_u64()<rows(&log,"sub_fence")[0]["order"]["seq"].as_u64());
        assert!(l.sub_poll(20,(147,BASE),None,|_,_|panic!("revoked poll")).is_err());
        assert_eq!(rows(&log,"sub_admission").len(),if first{1}else{2});
        let fence=rows(&log,"sub_fence")[1].clone();
        assert_eq!(fence["order"]["at_us"],G+2);
        let validation=rows(&log,"sub_publication").pop().unwrap();
        assert_eq!(fence["order"]["seq"].as_u64()<validation["order"]["seq"].as_u64(),first);
        assert!(l.active.lock().unwrap().remove(&2));
        time(G+50);
        l.sub_stop("disconnect").unwrap();
        assert_eq!(rows(&log,"sub_fence").len(),2);
        drop(held);
        assert_eq!(rows(&log,"sub_charge").last().unwrap()["jobs"],0);
    }
}

#[test]
fn delayed_controls(){
    time(T-1);
    let (v,mut viewer,_q,log)=client();
    let (l,relay_log)=fixture(Start::LargestObject);
    let desired=viewer.sub_decision(0,15,None).unwrap();
    for &(t,id) in &desired.added {
        add(&l,id,t,0);
        v.sub_response(&ok(id)).unwrap();
    }
    time(T+1);
    l.opened(2,3,0).unwrap();
    let track=v.sub_track(2).unwrap();
    v.lookup(2,3,&track,0).unwrap();
    v.rx.lock().unwrap().get_mut(&2).unwrap().life.settle(3).unwrap();
    time(D-10_000);
    let ids=viewer.sub_teardown().unwrap().removed;
    time(D+1);
    l.sub_stop("terminal").unwrap();
    v.drained_io.send_replace(true);
    assert_eq!(viewer.sub_retire().unwrap(),8);
    for id in ids {
        let response=l.remove_sub(id).expect("first delayed UNSUBSCRIBE");
        assert_eq!(response.stream_count,u64::from(id==2));
        assert!(matches!(l.remove_sub(id),Err(SessionError::Duplicate)));
        let msg=decoded(response.into());
        v.sub_response(&msg).expect("first audit-only Done");
        assert!(matches!(v.sub_response(&msg),Err(SessionError::Duplicate)));
        assert!(v.sub_track(id).is_err());
    }
    assert_eq!(rows(&relay_log,"sub_fence").len(),8);
    assert_eq!(rows(&relay_log,"sub_removal").len(),8);
    assert_eq!(rows(&log,"sub_response").iter().filter(|r|r["retired"]==true).count(),8);
    assert_eq!(v.balances(),[0;3]);
}

#[test]
fn retired_count(){
    time(T-1);
    let (l,mut viewer,_q,_log)=client();
    viewer.sub_decision(0,15,None).unwrap();
    l.lookup(2,3,&l.sub_track(2).unwrap(),0).unwrap();
    l.rx.lock().unwrap().get_mut(&2).unwrap().life.settle(3).unwrap();
    time(D+1);
    l.drained_io.send_replace(true);
    viewer.sub_retire().unwrap();
    assert!(matches!(l.sub_response(&done(2,0)),Err(SessionError::ProtocolViolation(_))),"retired count conflict");
    assert!(matches!(l.sub_response(&done(2,1)),Err(SessionError::Duplicate)),"first declaration retained");
    l.sub_response(&done(4,1)).unwrap(); // raw open may have been lost before prefix
}

#[tokio::test]
async fn supervisor_lifetime(){
    for partial in [true,false] {
        time(T-1);
        let (c,s)=super::super::loopback::endpoints().await;
        let log=Rows::default();
        let remote=Observer::new(5,||NOW.get(),Arc::new(|_|{})).link(false,Some(0),c.remote_address(),D).unwrap();
        remote.configure_i2(Profile::Sub(Start::LargestObject)).unwrap();
        let server=Observer::new(5,||NOW.get(),Arc::new({
            let log=log.clone();move|e|log.lock().unwrap().push(e)
        })).link(true,Some(0),s.remote_address(),D).unwrap();
        server.configure_i2(Profile::Sub(Start::LargestObject)).unwrap();
        let (a,b)=tokio::join!(remote.establish(c),server.establish(s));
        let _client=a.unwrap();
        let (session,_p,_r)=b.unwrap();
        let owners=(0..if partial{1023}else{1017}).map(|_|server.task_permit("owner").unwrap()).collect::<Vec<_>>();
        if partial {
            assert!(matches!(session.run().await,Err(SessionError::TooManyRequests)));
            assert!(rows(&log,"io_start").is_empty(),"no child on failed reservation");
        }else{
            let handle=tokio::spawn(session.run());
            tokio::task::yield_now().await;
            assert_eq!(rows(&log,"io_start").len(),7);
            assert!(server.task_permit("over").is_err(),"all internal tasks still held");
            handle.abort();
            assert!(handle.await.unwrap_err().is_cancelled());
            let snapshot=log.lock().unwrap().clone();
            let free=snapshot.iter().position(|e|e["action"]=="free").unwrap();
            for kind in ["io_end","io_join"]{
                assert_eq!(snapshot[..free].iter().filter(|e|e["kind"]==kind).count(),7,"{kind} precedes reuse");
            }
        }
        assert!(server.task_permit("replacement").is_ok());
        drop(owners);
    }
}

#[test]
fn binding_loss(){
    for id in [18,2] {
        for (released,producing) in [(false,false),(true,false),(true,true)] {
            let dir=std::env::temp_dir().join(format!("w3-release-{}",uuid::Uuid::new_v4()));
            std::fs::create_dir(&dir).unwrap();
            time(T-1);
            let (l,_v,_q,_)=client();
            l.arm_release(&dir,7).unwrap();
            if released {
                std::fs::File::create_new(dir.join("release.json")).unwrap();
                if producing{time(T+1);}
            }
            let msg:Message=message::PublishDone{id,stream_count:0,status_code:2,reason:crate::coding::ReasonPhrase("end".into())}.into();
            l.control("decoded",&msg);
            assert_eq!(l.live(),producing,"loss of setup binding {id}");
            let path=dir.join("v0.revoked");
            assert_eq!(path.exists(),!producing);
            if !producing{
                let row:Value=serde_json::from_slice(&std::fs::read(&path).unwrap()).unwrap();
                assert_eq!(row["post"],released);
                assert_eq!(row["generation"],7);
                std::fs::remove_file(path).unwrap();
                std::fs::remove_file(dir.join("release.lock")).unwrap();
            }
            if released{std::fs::remove_file(dir.join("release.json")).unwrap();}
            std::fs::remove_dir(dir).unwrap();
        }
    }
}

#[test]
fn refusal_race(){
    for refusal_first in [true,false] {
        time(T-1);
        let (l,mut viewer,_q,log)=client();
        l.install_catalogue(Arc::new([((0,1),33)].into())).unwrap();
        viewer.sub_decision(0,15,None).unwrap();
        let track=l.sub_track(2).unwrap();
        time(T+1);
        if refusal_first {
            l.sub_response(&refused(2)).unwrap();
            assert!(l.lookup(2,3,&track,0).is_err(),"stale pre-OK lookup");
        }else{
            l.lookup(2,3,&track,0).unwrap();
            assert!(matches!(l.sub_response(&refused(2)),Err(SessionError::RoleViolation)));
        }
        let body=wire::Media{t0:T,tier:1,index:0,length:33}.encode(T).unwrap();
        l.complete(3,0,T+1);
        assert!(l.sub_validate(2,0,3,&body).is_err(),"conflicting validation");
        assert!(rows(&log,"sub_validation").is_empty());
        assert_eq!(l.counts.lock().unwrap().1,0);
    }
}

#[tokio::test]
async fn withdrawal_before_claim(){
    let (_c,s)=super::super::loopback::endpoints().await;
    time(G+1);
    let (l,log)=fixture(Start::LargestObject);
    l.native.set(s).unwrap();
    add(&l,20,BASE,147);
    join(&l,147);
    visible(&l,147,BASE);
    complete(&l,147,BASE);
    let held=l.next_work().unwrap().unwrap();
    l.remove_sub(20).unwrap();
    Link::dispatch_sub(held).await.expect("withdrawal before claim cancels cleanly");
    assert_eq!(rows(&log,"abandon").len(),1);
    assert_eq!(rows(&log,"sub_cancel").len(),1);
    assert_eq!(rows(&log,"sub_charge").len(),2);
    assert!(rows(&log,"open").is_empty());
}
