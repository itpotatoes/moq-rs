//! Tile-probe (P-T) publisher pattern for the relay lifecycle tests: every
//! SUBSCRIBE that reaches the publisher gets a NEW, empty track
//! (subscription-scoped publication), the subgroup writer is initialised at
//! once (amendment B2), every object carries its upstream incarnation number,
//! and the end of each incarnation is reported to the test.
//!
//! The relay under test is built from this branch and runs in-process. That
//! does NOT certify the pinned relay binary: its flags and behaviour are
//! verified by the tier-3 loopback with the binary itself (amendment B9).
#![allow(dead_code)]

use std::sync::{
    atomic::{AtomicU64, Ordering},
    Arc,
};
use std::time::Duration;

use moq_transport::{
    coding::TrackNamespace,
    serve::{ServeError, Track},
    session::SessionError,
};
use tokio::sync::{mpsc, watch};

use super::common::{Client, STEP};

pub struct ProbePublisher {
    /// SUBSCRIBEs that reached the publisher.
    pub seen: Arc<AtomicU64>,
    /// (upstream incarnation, how its forwarding ended).
    pub ended: mpsc::UnboundedReceiver<(u64, &'static str)>,
    /// Objects are written only while this is true.
    pub produce: watch::Sender<bool>,
    task: tokio::task::JoinHandle<()>,
}

impl ProbePublisher {
    pub async fn stop(self) {
        self.task.abort();
        let _ = self.task.await;
    }

    /// The next incarnation end, or `None` if none arrives within `within`.
    pub async fn next_end(&mut self, within: Duration) -> Option<(u64, &'static str)> {
        tokio::time::timeout(within, self.ended.recv()).await.ok().flatten()
    }
}

/// (incarnation, counter) of one object payload.
pub fn tag(payload: &[u8]) -> (u64, u64) {
    assert_eq!(payload.len(), 16, "probe object payload");
    (
        u64::from_le_bytes(payload[0..8].try_into().unwrap()),
        u64::from_le_bytes(payload[8..16].try_into().unwrap()),
    )
}

/// Publish `namespace` through `client` the way the tile-probe publisher does.
pub async fn probe_publisher(client: &mut Client, namespace: &str, produce_at_start: bool) -> ProbePublisher {
    let ns = TrackNamespace::from_utf8_path(namespace);
    let publish = client.publisher.publish_namespace_open(ns.clone()).expect("PUBLISH_NAMESPACE");
    tokio::time::timeout(STEP, publish.ok()).await.expect("namespace answered in time").expect("namespace accepted");
    let seen = Arc::new(AtomicU64::new(0));
    let (ended_tx, ended) = mpsc::unbounded_channel();
    let (produce, producing) = watch::channel(produce_at_start);
    let counter = seen.clone();
    let task = tokio::spawn(async move {
        let mut children = tokio::task::JoinSet::new();
        loop {
            tokio::select! {
                next = publish.subscribed() => {
                    let Ok(Some(mut subscribed)) = next else { return };
                    let incarnation = counter.fetch_add(1, Ordering::SeqCst) + 1;
                    let (ns, ended_tx, mut producing) = (ns.clone(), ended_tx.clone(), producing.clone());
                    children.spawn(async move {
                        let name = subscribed.info.track_name.clone();
                        // A new, empty track for exactly this SUBSCRIBE.
                        let (writer, reader) = Track::new(ns, name).produce();
                        if subscribed.accept(&reader).await.is_err() {
                            let _ = ended_tx.send((incarnation, "accept_failed"));
                            return;
                        }
                        // B2: initialise the subgroup writer at once.
                        let mut subgroups = writer.subgroups().expect("subgroups");
                        let write = async {
                            let mut index = 0u64;
                            loop {
                                if !*producing.borrow_and_update() {
                                    if producing.changed().await.is_err() {
                                        std::future::pending::<()>().await;
                                    }
                                    continue;
                                }
                                let Ok(mut subgroup) = subgroups.append(1) else { return };
                                let mut payload = incarnation.to_le_bytes().to_vec();
                                payload.extend_from_slice(&index.to_le_bytes());
                                if subgroup.write(payload.into()).is_err() {
                                    return;
                                }
                                drop(subgroup);
                                index += 1;
                                tokio::time::sleep(Duration::from_millis(5)).await;
                            }
                        };
                        let serve = subscribed.serve_accepted(reader);
                        tokio::pin!(serve);
                        tokio::pin!(write);
                        let result = tokio::select! {
                            result = &mut serve => result,
                            _ = &mut write => serve.await,
                        };
                        let cause = match result {
                            Err(SessionError::Serve(ServeError::Cancel)) => "cancel",
                            Ok(()) | Err(SessionError::Serve(ServeError::Done)) => "done",
                            Err(_) => "error",
                        };
                        let _ = ended_tx.send((incarnation, cause));
                    });
                }
                Some(_) = children.join_next(), if !children.is_empty() => {}
            }
        }
    });
    ProbePublisher { seen, ended, produce, task }
}
