//! Deterministic production-dispatch/retirement interleaving, from R1c review.
use super::*;
use std::{cell::RefCell,sync::{Arc,Barrier}};
thread_local! {static GATE: RefCell<Option<(Arc<Barrier>,Arc<Barrier>)>> = const {RefCell::new(None)};}
pub(crate) fn claimed() {
    GATE.with(|g|if let Some((entered,resume))=&*g.borrow(){entered.wait();resume.wait();});
}

async fn dispatch_race(refusal:bool) {
        let mut subscriber=Subscriber::new(crate::session::Queue::default(),None,
            crate::session::RequestId::new(0,100,100,0),crate::session::PendingRequests::default());
        let (writer,_reader)=serve::Track::new(TrackNamespace::from_utf8_path("dispatch-race"),"base").produce();
        let mut handle=subscriber.prepare_subscribe_with_params(writer,Default::default()).unwrap();handle.send_request();
        let message=if refusal {message::Publisher::RequestError(message::RequestError::new(handle.info.id,
            message::RequestErrorCode::Unauthorized,0,"parsed refusal"))}
        else {message::Publisher::PublishDone(message::PublishDone {id:handle.info.id,status_code:91,stream_count:0,
            reason:crate::coding::ReasonPhrase("peer end".into())})};
        let entered=Arc::new(Barrier::new(2));let resume=Arc::new(Barrier::new(2));
        let during=std::thread::scope(|scope| {
            let e=entered.clone();let r=resume.clone();
            let dispatch=scope.spawn(move||{
                GATE.with(|g|*g.borrow_mut()=Some((e,r)));
                subscriber.recv_message(message)
            });
            entered.wait();handle.release_receive_route();
            let during=handle.response_now();resume.wait();dispatch.join().unwrap().unwrap();during
        });
        let after=handle.response().await;
        for response in [during,Some(after)] {
            assert!(if refusal {matches!(response,Some(SubscribeResponse::Refused{code:1,..}))}
                else {matches!(response,Some(SubscribeResponse::Error(ServeError::Closed(91))))},
                "claimed cause lost (refusal={refusal}): {response:?}");
        }
}
#[tokio::test]
async fn claimed_refusal_survives_expiry_and_waiter_resolution(){dispatch_race(true).await;}
#[tokio::test]
async fn claimed_nonlocal_end_survives_expiry_and_waiter_resolution(){dispatch_race(false).await;}

#[tokio::test]
async fn answer_after_route_removal_is_unobservable_and_session_end_does_not_change_legacy_ok() {
    let mut subscriber=Subscriber::new(crate::session::Queue::default(),None,
        crate::session::RequestId::new(0,100,100,0),crate::session::PendingRequests::default());
    let (writer,_reader)=serve::Track::new(TrackNamespace::from_utf8_path("removed-route"),"base").produce();
    let mut handle=subscriber.prepare_subscribe_with_params(writer,Default::default()).unwrap();handle.send_request();
    subscriber.end_pending_responses(999,"observed session close");
    assert!(matches!(handle.response().await,SubscribeResponse::SessionEnded {at_us:999,..}));
    assert!(tokio::time::timeout(std::time::Duration::from_millis(10),handle.ok()).await.is_err(),"legacy waiter behavior changed");
    handle.release_receive_route();
    assert!(matches!(handle.response().await,SubscribeResponse::SessionEnded {at_us:999,..}));
    let (writer,_reader)=serve::Track::new(TrackNamespace::from_utf8_path("removed-route"),"ctl").produce();
    let mut local=subscriber.prepare_subscribe_with_params(writer,Default::default()).unwrap();local.send_request();
    local.release_receive_route();
    subscriber.recv_request_error(&message::RequestError::new(local.info.id,message::RequestErrorCode::Unauthorized,0,"too late")).unwrap();
    assert!(matches!(local.response().await,SubscribeResponse::LocalEnd));
}
