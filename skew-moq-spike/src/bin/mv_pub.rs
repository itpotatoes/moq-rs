//! Opt-in MV-A relay publisher.
use clap::Parser;
use skew_moq::mv::{exit, publish, Common};
use std::process::ExitCode;

#[tokio::main(worker_threads = 2)]
async fn main() -> ExitCode {
    exit(publish(Common::parse()).await)
}
