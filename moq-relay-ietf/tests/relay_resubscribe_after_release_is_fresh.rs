//! Tile probe (P-T), relay hop: when the last downstream subscriber of a
//! track leaves after objects flowed, the relay releases its lease and the
//! publisher's subscription ends; a later return is a SECOND upstream
//! SUBSCRIBE into a new track incarnation, and the returning subscriber
//! receives only objects of that second incarnation (no history replay,
//! because the publisher answers each SUBSCRIBE with a new, empty track).
//!
//! Real relay built from this branch, real QUIC sessions, one process. This
//! does not certify the pinned relay binary (amendment B9).
mod common;
mod tile_probe_support;

use std::sync::{atomic::Ordering, Arc};

use common::*;
use tile_probe_support::*;

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_return_after_the_last_lease_release_is_a_second_upstream_subscribe_with_new_objects_only() {
    let probe = probe();
    let relay = start_relay();
    let url = relay.url.clone();
    let mut sender = connect(&url).await;
    let mut publisher = probe_publisher(&mut sender, "run-pt", true).await;
    let mut receiver = connect(&url).await;

    // First residence: objects of upstream incarnation 1 arrive.
    let (first, reader) = subscribe(&mut receiver, "run-pt", "pc-t000").await;
    let first = first.expect("first residence accepted");
    let objects = read_objects(&reader, 3).await;
    assert!(objects.iter().all(|payload| tag(payload).0 == 1), "first residence reads incarnation 1");
    assert_eq!(publisher.seen.load(Ordering::SeqCst), 1);

    // The last downstream subscriber leaves: the relay releases its lease and
    // the publisher's subscription ends (it observes the cancellation).
    drop(first);
    drop(reader);
    assert_eq!(publisher.next_end(STEP).await, Some((1, "cancel")), "the last-lease release ends the upstream subscription");

    // The return: a second upstream SUBSCRIBE, a new incarnation, new objects only.
    let (second, reader) = subscribe(&mut receiver, "run-pt", "pc-t000").await;
    let _second = second.expect("return accepted");
    let objects = read_objects(&reader, 4).await;
    let tags: Vec<(u64, u64)> = objects.iter().map(|payload| tag(payload)).collect();
    assert!(tags.iter().all(|(incarnation, _)| *incarnation == 2), "only second-incarnation objects: {tags:?}");
    assert_eq!(tags[0].1, 0, "the return starts at the first object of the new track: {tags:?}");
    assert_eq!(publisher.seen.load(Ordering::SeqCst), 2, "the return reached the publisher as a second SUBSCRIBE");

    // Relay bindings: both downstream requests CREATED their incarnation, the
    // two incarnations differ, and each has exactly one upstream SUBSCRIBE.
    let down = probe.downstream_links("pc-t000");
    assert_eq!(down.len(), 2, "{down:?}");
    assert!(down.iter().all(|link| link.binding.as_str() == "created"), "{down:?}");
    assert!(!Arc::ptr_eq(&down[0].track, &down[1].track), "two relay-local incarnations");
    for link in &down {
        let up = probe.upstream_links_into(&link.track);
        assert_eq!(up.len(), 1, "one upstream SUBSCRIBE per incarnation: {up:?}");
        assert!(probe.row("subscribe_sent", up[0].session, up[0].request_id).is_some());
    }

    publisher.stop().await;
    relay.stop();
}
