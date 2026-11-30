//! Tile probe (P-T), relay hop, the no-first-stream case (review N01,
//! amendment B2): a downstream subscription that is dropped BEFORE its first
//! upstream stream does not release the relay's lease (the relay notices the
//! cancellation only once its local track has a stream). A return then
//! REUSES the binding: there is no second upstream SUBSCRIBE and the objects
//! come from the retained upstream incarnation.
//!
//! These are OUTCOMES the probe counts and reports, not errors; this test
//! records the behaviour of a relay built from this branch (in-process) and
//! does not certify the pinned relay binary (amendment B9).
mod common;
mod tile_probe_support;

use std::sync::{atomic::Ordering, Arc};
use std::time::Duration;

use common::*;
use tile_probe_support::*;

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_subscription_dropped_before_its_first_upstream_stream_keeps_the_lease_and_a_return_reuses_it() {
    let probe = probe();
    let relay = start_relay();
    let url = relay.url.clone();
    let mut sender = connect(&url).await;
    // The publisher accepts and initialises its track, but writes nothing yet.
    let mut publisher = probe_publisher(&mut sender, "run-n01", false).await;
    let mut receiver = connect(&url).await;

    let (first, reader) = subscribe(&mut receiver, "run-n01", "pc-t000").await;
    let first = first.expect("the relay acknowledges the downstream request");
    eventually("the upstream SUBSCRIBE at the publisher", || publisher.seen.load(Ordering::SeqCst) == 1).await;
    // Dropped before any object exists upstream.
    drop(first);
    drop(reader);

    // Outcome: no upstream UNSUBSCRIBE while the relay-local track has no stream.
    assert_eq!(
        publisher.next_end(Duration::from_millis(500)).await,
        None,
        "the relay kept its lease: the publisher saw no cancellation"
    );

    // Outcome: the return reuses the binding; no second upstream SUBSCRIBE.
    let (second, reader) = subscribe(&mut receiver, "run-n01", "pc-t000").await;
    let second = second.expect("the relay acknowledges the return");
    eventually("the binding of the return", || probe.downstream_links("pc-t000").len() == 2).await;
    let down = probe.downstream_links("pc-t000");
    assert_eq!(down[0].binding.as_str(), "created");
    assert_eq!(down[1].binding.as_str(), "reused", "{down:?}");
    assert!(Arc::ptr_eq(&down[0].track, &down[1].track), "one relay-local incarnation");
    assert_eq!(probe.upstream_links_into(&down[0].track).len(), 1, "one upstream SUBSCRIBE in all");
    assert_eq!(publisher.seen.load(Ordering::SeqCst), 1);

    // Outcome: the objects of the return come from the retained upstream incarnation 1.
    publisher.produce.send(true).unwrap();
    let objects = read_objects(&reader, 2).await;
    assert!(objects.iter().all(|payload| tag(payload).0 == 1), "retained upstream incarnation");

    // With a stream on the relay-local track both cancellations are noticed:
    // when the return leaves too, the lease is released at last.
    drop(second);
    drop(reader);
    assert_eq!(publisher.next_end(STEP).await, Some((1, "cancel")));
    assert_eq!(publisher.seen.load(Ordering::SeqCst), 1);

    publisher.stop().await;
    relay.stop();
}
