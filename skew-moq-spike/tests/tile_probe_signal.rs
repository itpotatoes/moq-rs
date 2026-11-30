//! Tile probe (P-T): a real SIGTERM during the subscriber's final wait
//! (review F09). One test only: the signal goes to the whole test process,
//! which survives it because the probe's own handlers are installed first.
mod tile_probe_common;

use std::time::Duration;

use tile_probe_common::tile_probe::stop_on_signals;
use tile_probe_common::*;
use tokio::sync::watch;

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn sigterm_during_the_subscribers_final_wait_is_honoured_and_reported() {
    // As in the binaries: from here on SIGTERM and SIGINT only set the flag.
    let stop = stop_on_signals().expect("signal handlers");
    let plan = small_plan(2, 2, 0, 15, 64);
    let pair = pair(4_096, 4_096).await;
    let phase = PhaseSource::Fixed(phase_in(&plan, 400));
    let (pub_path, sub_path) = (temp_log("signal-pub"), temp_log("signal-sub"));
    let pub_sink = LogSink::create(&pub_path, 1 << 16, Duration::from_millis(10)).unwrap();
    let sub_sink = LogSink::create(&sub_path, 1 << 16, Duration::from_millis(10)).unwrap();
    let (_never, never_rx) = watch::channel(false);
    let publisher = tokio::spawn(run_publisher(
        pub_config("signal", &plan, phase.clone()),
        pair.publisher.clone(),
        pair.pub_session.clone(),
        never_rx,
        pub_sink.clone(),
        None,
    ));
    // A final wait of ten seconds: the signal arrives inside it.
    let subscriber = tokio::spawn(run_subscriber(
        SubConfig { linger: Duration::from_secs(10), ..sub_config("signal", &plan, phase) },
        pair.subscriber.clone(),
        pair.sub_session.clone(),
        stop,
        sub_sink.clone(),
        None,
    ));

    // The read horizon was reached and every reader has reported its end:
    // the plan is complete and the engine is in its final wait.
    wait_row(&sub_path, "the horizon", |row| row["k"] == "horizon").await;
    let deadline = tokio::time::Instant::now() + STEP;
    while kind(&rows(&sub_path), "track_end").len() < 3 {
        assert!(tokio::time::Instant::now() < deadline, "the readers did not end");
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    assert!(!subscriber.is_finished());
    // SAFETY: a signal to this very process, whose SIGTERM handler is installed.
    assert_eq!(unsafe { libc::kill(libc::getpid(), libc::SIGTERM) }, 0);

    let sub_report = tokio::time::timeout(STEP, subscriber).await.expect("the subscriber engine ends").unwrap();
    let pub_report = tokio::time::timeout(STEP, publisher).await.expect("the publisher engine ends").unwrap();
    pub_sink.close();
    sub_sink.close();
    let rows = rows(&sub_path);
    let _ = std::fs::remove_file(&pub_path);
    let _ = std::fs::remove_file(&sub_path);

    assert_eq!((sub_report.cause, sub_report.detail.as_str()), (EndCause::Stopped, "stop during the final wait"));
    let end = kind(&rows, "end");
    assert_eq!((s(end[0], "cause"), u(end[0], "exit_code")), ("stopped", 15));
    assert_end_is_last(&rows);
    // The run itself was complete before the signal.
    assert_eq!((sub_report.rx_tile_run, sub_report.rx_haptic_run), (2 * 15, 45));
    assert!(kind(&rows, "drop").iter().all(|row| row["cause"] == "horizon"));
    assert_eq!(pub_report.cause, EndCause::Completed, "{}", pub_report.detail);
}
