#[tokio::test]
async fn stopped_writer_sibling(){
    tokio::time::timeout(std::time::Duration::from_secs(5),async{
        let (c,s)=super::super::loopback::endpoints().await;
        time(G+1);
        let (l,log)=fixture(Start::LargestObject);
        l.native.set(s).unwrap();
        l.pause_writers.set(Default::default()).unwrap();
        join(&l,147);
        for (id,tier) in [(20,BASE),(22,BASE+1)]{
            add(&l,id,tier,147);
            visible(&l,147,tier);
            complete(&l,147,tier);
        }
        let owner=l.clone();
        let pump=tokio::spawn(async move{owner.run_sub_output().await});
        let a=raw::Connection::accept_uni(&c).await.unwrap();
        let b=raw::Connection::accept_uni(&c).await.unwrap();
        let id=rows(&log,"open").into_iter().find(|e|e["alias"]==20).unwrap()["stream"].as_u64().unwrap();
        let (mut stopped,mut survivor)=if u64::from(a.id())==id{(a,b)}else{(b,a)};
        stopped.stop(77u32.into()).unwrap();
        while rows(&log,"sub_writer_terminal").is_empty() && !pump.is_finished(){
            tokio::task::yield_now().await;
        }
        assert!(!pump.is_finished(),"peer stop must not terminate pump");
        let event=rows(&log,"sub_writer_terminal")[0].clone();
        assert_eq!(event["id"],20);
        assert_eq!(event["stop"],77);
        assert_eq!(event["class"],"transport");
        assert_eq!(rows(&log,"sub_charge").last().unwrap()["jobs"],1);
        l.pause_writers.get().unwrap().notify_one();
        assert!(survivor.read_to_end(256).await.unwrap().ends_with(&wire::Media{t0:T,tier:BASE+1,index:147,length:33}.encode(G).unwrap()));
        time(g(T,148)+1);
        join(&l,148);
        visible(&l,148,BASE+1);
        complete(&l,148,BASE+1);
        let mut later=raw::Connection::accept_uni(&c).await.unwrap();
        assert!(later.read_to_end(256).await.unwrap().ends_with(&wire::Media{t0:T,tier:BASE+1,index:148,length:33}.encode(g(T,148)).unwrap()));
        assert_eq!(rows(&log,"handoff").len(),2);
        let charges=rows(&log,"sub_charge");
        assert_eq!(charges.len(),6);
        for attempt in 1..=3{
            assert_eq!(charges.iter().filter(|e|e["attempt"]==attempt && e["action"]=="release").count(),1);
        }
        assert_eq!(charges.last().unwrap()["jobs"],0);
        assert!(l.live());
        l.signal_drain();
        pump.await.unwrap().unwrap();
        drop((survivor,later,c));
        l.join_observers().await.unwrap();
    }).await.unwrap();
}

#[tokio::test]
async fn accounting_race(){
    let (_c,s)=super::super::loopback::endpoints().await;
    time(G+1);
    let log=Rows::default();
    let sink=log.clone();
    let reference=Arc::new(OnceLock::<std::sync::Weak<Link>>::new());
    let hook=reference.clone();
    let l=Observer::new(5,||NOW.get(),Arc::new(move|row|{
        // Synchronous injection after the meter has failed, before dispatch
        // receives the result. The task lock is independent of the gate.
        if row["kind"]=="sub_task" && row["action"]=="free" && row["uni"]==true {
            hook.get().unwrap().upgrade().unwrap().remove_sub(20).unwrap();
        }
        sink.lock().unwrap().push(row);
    })).link(true,Some(0),"127.0.0.1:47802".parse().unwrap(),D).unwrap();
    reference.set(Arc::downgrade(&l)).unwrap();
    l.configure_i2(Profile::Sub(Start::LargestObject)).unwrap();
    l.native.set(s).unwrap();
    l.install_catalogue(Arc::new([((147,BASE),33)].into())).unwrap();
    add(&l,20,BASE,147);
    join(&l,147);
    visible(&l,147,BASE);
    complete(&l,147,BASE);
    l.begin_output((20,147,0),"visual",33,None).unwrap(); // inject duplicate claim
    let result=Link::dispatch_sub(l.next_work().unwrap().unwrap()).await;
    assert!(matches!(result,Err(SessionError::WrongSize)),"retain meter error after withdrawal");
    assert_eq!(rows(&log,"sub_fence").len(),1);
    assert_eq!(rows(&log,"sub_writer_terminal")[0]["class"],"integrity");
    assert!(rows(&log,"sub_cancel").is_empty());
    assert_eq!(rows(&log,"sub_charge").last().unwrap()["jobs"],0);
}

#[tokio::test]
async fn native_receipt_clock(){
    let (c,s)=super::super::loopback::endpoints().await;
    time(T-1);
    let log=Rows::default();
    let sink=log.clone();
    let l=Observer::new(5,||NOW.get(),Arc::new(move|e|{
        if e["kind"]=="input_span" {time(NOW.get()+9);}
        sink.lock().unwrap().push(e);
    })).link(false,Some(0),c.remote_address(),D).unwrap();
    l.configure_i2(Profile::Sub(Start::LargestObject)).unwrap();
    l.install_catalogue(Arc::new([((0,1),33)].into())).unwrap();
    let ids=RequestId::new(0,8192,8192,1);
    ids.attach(l.clone()).unwrap();
    let (tx,_q)=Queue::default().split();
    let mut v=Subscriber::new(tx,None,ids,PendingRequests::default());
    v.sub_allocate().unwrap();
    v.sub_decision(0,15,None).unwrap();
    let mut send=raw::Connection::open_uni(&s).await.unwrap();
    let mut bytes=subscribed::diagnostic_prefix().to_vec();
    bytes.extend(output::framing(2,0,1,33,true).unwrap());
    bytes.extend(wire::Media{t0:T,tier:1,index:0,length:33}.encode(T).unwrap());
    send.write_all(&bytes).await.unwrap();
    send.finish().unwrap();
    time(T+1);
    let recv=raw::Connection::accept_uni(&c).await.unwrap();
    let id=recv.id().into();
    assert!(l.reserve_reader(0,id));
    l.clone().raw_task(v,id,MediaReader::new(l.clone(),recv)).await.unwrap();
    let raw=rows(&log,"input_span").into_iter().filter(|e|e["read"].is_number()).last().unwrap();
    let validation=rows(&log,"sub_validation")[0].clone();
    assert_eq!(validation["read"],raw["read_at"]);
    assert!(validation["read"].as_u64()<validation["validated"].as_u64());
}

#[tokio::test]
async fn pump_retains_integrity(){
    tokio::time::timeout(std::time::Duration::from_secs(4),async{
        let (c,s)=super::super::loopback::endpoints().await;
        time(G+1);
        let (l,log)=fixture(Start::LargestObject);
        l.native.set(s).unwrap();
        join(&l,147);
        add(&l,20,BASE,147);
        add(&l,22,BASE+1,147);
        visible(&l,147,BASE);
        complete(&l,147,BASE);
        l.begin_output((20,147,0),"visual",33,None).unwrap();
        let owner=l.clone();
        let pump=tokio::spawn(async move{owner.run_sub_output().await});
        while rows(&log,"sub_writer_terminal").is_empty() && !pump.is_finished(){
            tokio::task::yield_now().await;
        }
        assert!(!pump.is_finished(),"retain original failure and continue receiving work");
        visible(&l,147,BASE+1);
        complete(&l,147,BASE+1);
        let mut later=raw::Connection::accept_uni(&c).await.unwrap();
        later.read_to_end(256).await.unwrap();
        l.signal_drain();
        assert!(matches!(pump.await.unwrap(),Err(SessionError::WrongSize)));
        assert_eq!(rows(&log,"sub_charge").last().unwrap()["jobs"],0);
        drop((later,c));
        l.join_observers().await.unwrap();
    }).await.unwrap();
}
