//! Opt-in MV-A relay publisher. Without `--s2a-profile` it is the first
//! step's publisher, unchanged. With it, the stage-2a commitment point.
use clap::Parser;
use skew_moq::mv::{exit, publish, publish_s2a, Common};
use std::{path::PathBuf, process::ExitCode};

#[derive(Parser, Debug)]
struct Args {
    #[command(flatten)]
    common: Common,
    /// Stage 2a: bind this STAGE-2A VERIFICATION PROFILE and hand every part
    /// to the transport only through the decision crate.
    #[arg(long)]
    s2a_profile: Option<PathBuf>,
}

#[tokio::main(worker_threads = 2)]
async fn main() -> ExitCode {
    let args = Args::parse();
    match args.s2a_profile {
        None => exit(publish(args.common).await),
        Some(profile) => exit(publish_s2a(args.common, profile).await),
    }
}
