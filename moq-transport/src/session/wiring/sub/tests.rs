use super::*;
use crate::coding::Decode;
use std::cell::Cell;

const T:u64=1_000_000;
const D:u64=T+17_000_000;
const G:u64=T+4_900_000;
const BASE:u8=13;
type Rows=Arc<Mutex<Vec<Value>>>;
thread_local! {static NOW:Cell<u64>=const {Cell::new(T)};}
fn time(t:u64) {NOW.set(t);}
fn fixture(start:Start)->(Arc<Link>,Rows){
    let rows=Rows::default();
    let recorder=rows.clone();
    let l=Observer::new(5,||NOW.get(),Arc::new(move|row|recorder.lock().unwrap().push(row)))
        .link(true,Some(0),"127.0.0.1:47802".parse().unwrap(),D).unwrap();
    l.configure_i2(Profile::Sub(start)).unwrap();
    l.install_catalogue(Arc::new((0..420).flat_map(|i|(13..=16).map(move |t|((i,t),33))).collect())).unwrap();
    (l,rows)
}

fn decoded(msg:Message)->Message{
    let mut bytes=Vec::new();
    msg.encode(&mut bytes).unwrap();
    Message::decode(&mut &bytes[..]).unwrap()
}
fn add(l:&Link,id:u64,t:u8,i:usize)->message::SubscribeOk{
    let m=message::Subscribe{id,track_namespace:l.namespace(false),track_name:wire::media_name(t).into(),
        params:l.dynamic().unwrap().params(i).unwrap()};
    let Message::Subscribe(m)=decoded(m.into()) else{panic!()};
    l.control("decoded",&Message::Subscribe(m.clone()));
    l.install_sub(&m).unwrap()
}

fn empty(l:&Link,i:usize,t:u8){
    l.sub_publish((i,t),Publish::IngressRegistered).unwrap();
    l.sub_publish((i,t),Publish::Empty).unwrap();
}
fn visible(l:&Link,i:usize,t:u8){
    empty(l,i,t);
    l.sub_publish((i,t),Publish::Visible).unwrap();
}
fn complete(l:&Link,i:usize,t:u8){
    let body=wire::Media{t0:T,tier:t,index:i,length:33}.encode(g(T,i)).unwrap();
    l.sub_publish((i,t),Publish::Complete(body)).unwrap();
    l.sub_publish((i,t),Publish::Validated).unwrap();
}
fn join(l:&Link,i:usize){
    l.sub_join(i,JoinInput::Catalogue).unwrap();
    l.sub_join(i,JoinInput::Anchor).unwrap();
}
fn rows(log:&Rows,kind:&str)->Vec<Value>{
    log.lock().unwrap().iter().filter(|v|v["kind"]==kind).cloned().collect()
}

async fn receive(c:&quinn::Session){
    let mut raw=raw::Connection::accept_uni(c).await.unwrap();
    let mut expected=subscribed::diagnostic_prefix().to_vec();
    expected.extend(output::framing(20,147,1,33,true).unwrap());
    expected.extend(wire::Media{t0:T,tier:BASE,index:147,length:33}.encode(G).unwrap());
    assert_eq!(raw.read_to_end(1024).await.unwrap(),expected,"actual old receipt");
}

#[tokio::test]
async fn negative_reentry(){
    tokio::time::timeout(std::time::Duration::from_secs(10),async{
    for start in [Start::AbsoluteStart,Start::LargestObject] {
        for in_flight in [false,true] {
            let (client,server)=super::super::loopback::endpoints().await;
            time(G-60_000);
            let (l,log)=fixture(start);
            l.native.set(server).unwrap();
            add(&l,20,BASE,145);
            time(G-33_329);
            let remove=decoded(message::Unsubscribe{id:20}.into());
            time(G+5);
            let replacement=decoded(message::Subscribe{id:22,track_namespace:l.namespace(false),
                track_name:wire::media_name(BASE).into(),params:start.params(147).unwrap()}.into());
            time(G+2_000);
            join(&l,147);
            visible(&l,147,BASE);
            complete(&l,147,BASE);
            Link::dispatch_sub(l.next_work().unwrap().unwrap()).await.unwrap();
            time(G+18_000);
            if !in_flight {receive(&client).await;}
            assert_eq!(rows(&log,"handoff").len(),1,"old handoff complete");
            time(G+22_000);
            let Message::Unsubscribe(m)=remove else{panic!()};
            assert_eq!(l.remove_sub(m.id).unwrap().stream_count,1);
            empty(&l,148,BASE);
            visible(&l,146,BASE);
            time(G+23_000);
            let Message::Subscribe(m)=replacement else{panic!()};
            let ok=l.install_sub(&m).unwrap();
            assert_eq!(ok.params.largest_object().unwrap(),Some(Location::new(147,0)));
            let again=l.next_work().unwrap();
            let absolute=start==Start::AbsoluteStart;
            assert_eq!(again.is_some(),absolute,"duplicate dispatch verdict");
            if let Some(work)=again {Link::dispatch_sub(work).await.unwrap();}
            if in_flight {receive(&client).await;}
            let expected=if absolute{2}else{1};
            assert_eq!(rows(&log,"sub_admission").len(),expected,"second admission verdict");
            assert_eq!(rows(&log,"open").len(),expected,"physical opens");
            assert_eq!(rows(&log,"handoff").len(),expected,"physical handoffs");
            assert_eq!(rows(&log,"sub_charge").len(),expected*2,"exact charges");
            assert_eq!(rows(&log,"sub_charge").last().unwrap()["total"],0);
            assert_eq!(rows(&log,"sub_fence")[0]["order"]["at_us"],G+22_000);
            let installs=rows(&log,"sub_install");
            assert_eq!(installs[1]["order"]["at_us"],G+23_000);
            assert_eq!(installs[1]["lower"],json!([147,u8::from(!absolute)]));
            assert_eq!(installs[1]["available"],if absolute{json!([147])}else{json!([])});
            l.join_observers().await.unwrap();
        }
    }
    }).await.unwrap();
}

#[test]
fn frozen_watermark(){
    for start in [Start::AbsoluteStart,Start::LargestObject]{
        for when in 0..=4{
            time(G+40_000);
            let (l,log)=fixture(start);
            if when==4 {visible(&l,149,BASE);}
            if when>=1 {empty(&l,147,BASE);}
            if when>=2 {l.sub_publish((147,BASE),Publish::Visible).unwrap();}
            if when==3 {complete(&l,147,BASE);}
            empty(&l,148,BASE);
            let expected=match when{0|1=>None,4=>Some(149),_=>Some(147)};
            let ok=add(&l,20,BASE,147);
            assert_eq!(ok.params.largest_object().unwrap().map(|p|p.group_id),expected,"visibility snapshot");
            if when==0 {empty(&l,147,BASE);}
            if when<2 {l.sub_publish((147,BASE),Publish::Visible).unwrap();}
            if when!=3 {complete(&l,147,BASE);}
            join(&l,147);
            l.sub_publish((148,BASE),Publish::Visible).unwrap();
            complete(&l,148,BASE);
            join(&l,148);
            visible(&l,146,BASE);
            complete(&l,146,BASE);
            join(&l,146);
            let groups=rows(&log,"sub_admission").into_iter().map(|v|v["key"][0].as_u64().unwrap()).collect::<Vec<_>>();
            let allowed=match (start,when){
                (Start::AbsoluteStart,_)=>vec![147,148],
                (_,0|1)=>vec![147,148,146],
                (_,4)=>vec![],
                _=>vec![148],
            };
            assert_eq!(groups,allowed,"actual admitted groups at {start:?} phase {when}");
            let high=if when==4{149}else{148};
            assert_eq!(rows(&log,"sub_publication").last().unwrap()["high"],json!([high,0]),"late older watermark");
        }
    }
}
