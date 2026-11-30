//! Tile probe (P-T): request identifiers and duplicate names.
//!
//! * The request-identifier budget: a small maximum fails as documented (the
//!   local call fails, the session lives); 4,096 passes 700 subscriptions.
//!   The sessions are built here with a configurable maximum (the shared
//!   relay helpers fix 100).
//! * The probe registry refuses a name that is live or pending BEFORE the
//!   transport is called; reuse after a clean departure succeeds.
//! * Documented, not repaired: in the raw transport a rejected duplicate has
//!   already consumed a request identifier, so the next request ends the
//!   session at the peer ("invalid request ID").
mod tile_probe_common;

use std::time::Duration;

use moq_transport::coding::KeyValuePairs;
use moq_transport::serve::{ServeError, Track};
use tile_probe_common::tile_probe::{answer_namespace, Issued, SubController};
use tile_probe_common::*;
use tokio::sync::watch;

struct Setup {
    pair: Pair,
    path: std::path::PathBuf,
    sink: LogSink,
    stop: watch::Sender<bool>,
    engine: tokio::task::JoinHandle<PubReport>,
    _announce: moq_transport::session::PublishedNamespace,
}

/// The publisher engine (eight tile names, no object during the test) and a
/// subscriber session whose request budget is `pub_max`.
async fn setup(arm: &str, pub_max: u64) -> Setup {
    let plan = small_plan(8, 8, 0, 30, 64);
    let mut pair = pair(pub_max, 4_096).await;
    let path = temp_log(&format!("{arm}-pub"));
    let sink = LogSink::create(&path, 1 << 16, Duration::from_millis(10)).unwrap();
    let (stop, stop_rx) = watch::channel(false);
    let engine = tokio::spawn(run_publisher(
        pub_config(arm, &plan, PhaseSource::Fixed(phase_in(&plan, 600_000))),
        pair.publisher.clone(),
        pair.pub_session.clone(),
        stop_rx,
        sink.clone(),
        None,
    ));
    let announce = answer_namespace(&mut pair.subscriber, &namespace(arm), STEP).await.expect("namespace");
    Setup { pair, path, sink, stop, engine, _announce: announce }
}

impl Setup {
    async fn subscribe(&mut self, arm: &str, name: &str) -> Result<moq_transport::session::Subscribe, ServeError> {
        let (writer, _reader) = Track::new(namespace(arm), name).produce();
        tokio::time::timeout(STEP, self.pair.subscriber.subscribe_open_with_params(writer, KeyValuePairs::default()))
            .await
            .expect("an answer in time")
    }

    async fn finish(self) -> PubReport {
        self.stop.send(true).unwrap();
        let report = tokio::time::timeout(STEP, self.engine).await.expect("publisher engine ends").unwrap();
        self.sink.close();
        let _ = std::fs::remove_file(&self.path);
        report
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_small_request_maximum_fails_locally_as_documented() {
    // The publisher advertises 10: the subscriber (server role, odd
    // identifiers 1, 3, 5, 7, 9) may issue five requests in the session's life.
    let mut setup = setup("budget-small", 10).await;
    for index in 0..5 {
        let handle = setup.subscribe("budget-small", &format!("pc-t{index:03}")).await.expect("within the budget");
        assert_eq!(handle.id, 1 + 2 * index as u64);
        drop(handle); // dropping does not give the identifier back
    }
    let error = setup.subscribe("budget-small", "pc-t005").await.err().expect("the sixth request has no identifier");
    // The transport reports the exhausted budget as a generic internal error;
    // its reason text ("request ID limit") goes to the tracing log only.
    assert!(matches!(error, ServeError::Internal(_) | ServeError::InternalWithId(..)), "{error}");
    // A local failure: nothing was sent, both sessions live.
    assert!(setup.pair.pub_session.ended_now().is_none() && setup.pair.sub_session.ended_now().is_none());
    let report = setup.finish().await;
    assert_eq!(report.subscribes_seen, 5);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_probe_maximum_passes_seven_hundred_subscriptions() {
    let mut setup = setup("budget-4096", 4_096).await;
    for index in 0..700u64 {
        let handle = setup
            .subscribe("budget-4096", &format!("pc-t{:03}", index % 8))
            .await
            .unwrap_or_else(|error| panic!("subscription {index} failed: {error}"));
        assert_eq!(handle.id, 1 + 2 * index);
        drop(handle);
    }
    assert!(setup.pair.pub_session.ended_now().is_none() && setup.pair.sub_session.ended_now().is_none());
    let report = setup.finish().await;
    assert_eq!(report.subscribes_seen, 700);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_probe_registry_refuses_a_duplicate_before_the_transport_and_allows_reuse() {
    let setup = setup("registry", 4_096).await;
    let plan = small_plan(8, 8, 0, 30, 64);
    let path = temp_log("registry-sub");
    let sink = LogSink::create(&path, 1 << 12, Duration::from_millis(10)).unwrap();
    let mut control =
        SubController::new(plan, namespace("registry"), setup.pair.subscriber.clone(), sink.clone(), None);

    assert_eq!(control.issue("pc-t000", Some(0), Some(0), 0).await, Issued::Requested);
    // Pending: refused by the registry, the transport is not called.
    assert_eq!(control.issue("pc-t000", Some(1), Some(0), 0).await, Issued::RefusedLocal);
    assert_eq!(control.wait_answers(STEP).await, 0);
    assert!(control.is_live("pc-t000"));
    // Live: refused as well.
    assert_eq!(control.issue("pc-t000", Some(2), Some(0), 0).await, Issued::RefusedLocal);
    // The refused duplicates consumed no identifier: the next request is the
    // next identifier, and it is acknowledged (the session is intact).
    assert_eq!(control.issue("pc-t001", Some(3), Some(1), 0).await, Issued::Requested);
    assert_eq!(control.wait_answers(STEP).await, 0);
    let (first, second) = (control.request_id("pc-t000").unwrap(), control.request_id("pc-t001").unwrap());
    assert_eq!(second, first + 2);

    // Reuse after a clean departure succeeds, with the next identifier.
    assert_eq!(control.depart("pc-t000", Some(1), "scheduled"), "live");
    assert!(!control.is_live("pc-t000") && !control.is_pending("pc-t000"));
    assert_eq!(control.issue("pc-t000", Some(4), Some(0), 1).await, Issued::Requested);
    assert_eq!(control.wait_answers(STEP).await, 0);
    assert_eq!(control.request_id("pc-t000"), Some(second + 2));

    // A request still unacknowledged at its departure is dropped there and
    // classified; the name is free at once.
    assert_eq!(control.issue("pc-t002", Some(5), Some(2), 1).await, Issued::Requested);
    assert_eq!(control.depart("pc-t002", Some(2), "scheduled"), "pending");
    assert_eq!(control.pending_len(), 0);
    assert_eq!(control.issue("pc-t002", Some(6), Some(2), 2).await, Issued::Requested);
    assert_eq!(control.wait_answers(STEP).await, 0);
    assert!(control.is_live("pc-t002"));
    assert!(setup.pair.pub_session.ended_now().is_none() && setup.pair.sub_session.ended_now().is_none());

    control.shutdown("stop").await;
    sink.close();
    let rows = rows(&path);
    let _ = std::fs::remove_file(&path);
    let refused: Vec<_> = kind(&rows, "err").into_iter().filter(|row| row["kind"] == "refused_local").collect();
    assert_eq!(refused.len(), 2);
    assert!(refused.iter().all(|row| row["req"].is_null()), "no request identifier was used");
    let pending: Vec<_> =
        kind(&rows, "drop").into_iter().filter(|row| row["cause"] == "request_pending_at_departure").collect();
    assert_eq!(pending.len(), 1);
    assert_eq!((s(pending[0], "track"), s(pending[0], "state")), ("pc-t002", "pending"));
    let report = setup.finish().await;
    // Requests that reached the publisher: t000, t001, t000 again, t002 (dropped while pending), t002 again.
    assert_eq!(report.subscribes_seen, 5);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn raw_transport_duplicate_then_another_request_ends_the_session_at_the_peer() {
    // Documented, NOT repaired by the probe: this is why the probe registry
    // must refuse a duplicate before the transport is called.
    let mut setup = setup("raw-duplicate", 4_096).await;
    let first = setup.subscribe("raw-duplicate", "pc-t000").await.expect("first SUBSCRIBE");
    assert_eq!(first.id, 1);
    // The duplicate is rejected locally, after it consumed identifier 3.
    let error = setup.subscribe("raw-duplicate", "pc-t000").await.err().expect("duplicate active name");
    assert_eq!(error, ServeError::Duplicate);
    // The next request carries identifier 5; the peer expected 3.
    let (writer, _reader) = Track::new(namespace("raw-duplicate"), "pc-t001").produce();
    let mut subscriber = setup.pair.subscriber.clone();
    let next = tokio::spawn(async move { subscriber.subscribe_open_with_params(writer, KeyValuePairs::default()).await });
    let mut pub_end = setup.pair.pub_end.clone();
    let text = tokio::time::timeout(STEP, async {
        loop {
            if let Some(text) = pub_end.borrow_and_update().clone() {
                return text;
            }
            pub_end.changed().await.expect("session watcher alive");
        }
    })
    .await
    .expect("the publisher-side session ends in time");
    assert!(text.contains("invalid request ID"), "{text}");
    // The request itself is never acknowledged.
    next.abort();
    let _ = next.await;
    drop(first);
    // The publisher engine records the session end as an outcome.
    let report = tokio::time::timeout(STEP, setup.engine).await.expect("publisher engine ends").unwrap();
    assert_eq!(report.cause, EndCause::SessionEnded);
    setup.sink.close();
    let _ = std::fs::remove_file(&setup.path);
}

/// F07: the acknowledgements of one burst are stamped when their futures
/// return, not one after the other while the batch is handled. Every
/// recording of an answer is slowed down here (test hook), so that answers
/// pile up into a batch: the rows of a batch are then 30 ms apart, their
/// `t_ok` are not.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn acknowledgements_of_one_batch_are_stamped_at_their_return() {
    const SLOW: Duration = Duration::from_millis(30);
    let plan = small_plan(8, 8, 0, 15, 64);
    let mut hooks = HookSet::default();
    hooks.pause(|point| matches!(point, HookPoint::Settle), SLOW);
    let out = run_pair_with("tok", plan, 1_500, None, Hooks::default(), hooks.build()).await;
    assert_eq!((out.pub_report.cause, out.sub_report.cause), (EndCause::Completed, EndCause::Completed));
    let oks = kind(&out.sub_rows, "ok");
    assert_eq!(oks.len(), 1 + 8);
    let mut batched = 0;
    for pair in oks.windows(2) {
        // `q` is the enqueue stamp of the row: the recordings are slowed down.
        assert!(u(pair[1], "q") - u(pair[0], "q") >= SLOW.as_micros() as u64 - 1_000, "{} {}", pair[0], pair[1]);
        // Members of one batch: the later answer was stamped BEFORE the
        // earlier one was even recorded. No threshold is involved: a stamp
        // taken at the recording could never precede an earlier row.
        if u(pair[1], "t_ok") < u(pair[0], "q") {
            batched += 1;
        }
    }
    assert!(batched >= 1, "no answer was stamped before the previous one was recorded: they were not stamped at their return");
    for row in &oks {
        assert!(u(row, "t_req") <= u(row, "t_ok") && u(row, "t_ok") <= u(row, "q"), "{row}");
    }
}
