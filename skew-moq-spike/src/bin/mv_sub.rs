//! Opt-in MV-A relay viewer.
use clap::Parser;
use skew_moq::mv::{exit, view, Viewer};
use std::process::ExitCode;

#[tokio::main(worker_threads = 2)]
async fn main() -> ExitCode {
    exit(view(Viewer::parse()).await)
}
