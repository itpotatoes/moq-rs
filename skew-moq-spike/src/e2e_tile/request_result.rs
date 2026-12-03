//! Initial request evidence, separate from a subscription's local lifetime.
use std::sync::atomic::{AtomicU64, Ordering};
use moq_transport::session::{Subscribe, SubscribeResponse};
use tokio::sync::watch;
use super::log::RequestOutcome;

#[derive(Debug)]
pub struct Answer {
    pub outcome: RequestOutcome,
    pub code: Option<u64>,
    pub detail: String,
}

/// A silent result also means no controller input. Peer answers already
/// observed survive a local cut; session teardown at H is not peer refusal.
pub fn classify(response: SubscribeResponse, now: u64, horizon: u64) -> Option<Answer> {
    let (outcome, code, detail) = match response {
        SubscribeResponse::Accepted => (RequestOutcome::Accepted, None, String::new()),
        SubscribeResponse::Refused { code, reason } => (RequestOutcome::Refused, Some(code), reason),
        SubscribeResponse::LocalEnd => return None,
        SubscribeResponse::SessionEnded {at_us,cause} if at_us < horizon => (RequestOutcome::Error,None,cause),
        SubscribeResponse::Error(error) if now < horizon => (RequestOutcome::Error, None, error.to_string()),
        SubscribeResponse::NotSent(error) if now < horizon => (RequestOutcome::LocalError, None, format!("SUBSCRIBE not queued: {error}")),
        _ => return None,
    };
    Some(Answer { outcome, code, detail })
}

pub async fn observe(handle: &Subscribe, stop: &mut watch::Receiver<bool>, horizon: &AtomicU64) -> Option<Answer> {
    let response = if *stop.borrow() {
        handle.response_now()?
    } else {
        tokio::select! {
            response = handle.response() => response,
            _ = stop.changed() => handle.response_now()?,
        }
    };
    classify(response, crate::now_us(), horizon.load(Ordering::SeqCst))
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn session_end_observation_time_and_post_h_peer_evidence() {
        let end=|at_us|SubscribeResponse::SessionEnded {at_us,cause:"peer closed".into()};
        assert_eq!(classify(end(999),1001,1000).unwrap().outcome,RequestOutcome::Error);
        assert!(classify(end(1000),1001,1000).is_none());
        assert!(classify(end(1001),1001,1000).is_none());
        let refused=classify(SubscribeResponse::Refused {code:83,reason:"peer refusal".into()},1001,1000).unwrap();
        assert_eq!(refused.outcome,RequestOutcome::Refused);assert_eq!(refused.code,Some(83));
        assert_eq!(classify(SubscribeResponse::Accepted,1001,1000).unwrap().outcome,RequestOutcome::Accepted);
    }
}
