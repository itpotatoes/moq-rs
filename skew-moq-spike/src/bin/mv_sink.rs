//! Stage 2a plain sink: four subscriptions through the default relay,
//! per-object completion rows, exact per-key size caps from the ledger.
use clap::Parser;
use skew_moq::mv::{exit, sink, Sink};
use std::process::ExitCode;

#[tokio::main(worker_threads = 2)]
async fn main() -> ExitCode {
    exit(sink(Sink::parse()).await)
}
