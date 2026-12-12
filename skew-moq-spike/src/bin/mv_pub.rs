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
    #[arg(long, requires = "s2a_profile_sha256")]
    s2a_profile: Option<PathBuf>,
    /// The launcher's expected SHA-256 of the profile's raw bytes, computed
    /// from its own canonical bytes (never from the offered file).
    #[arg(long, requires = "s2a_profile")]
    s2a_profile_sha256: Option<String>,
    /// The launched topology's members in slot order, comma-separated (L2);
    /// the profile's lanes must name exactly these.
    #[arg(long, requires = "s2a_profile", value_delimiter = ',')]
    s2a_members: Vec<String>,
}

#[tokio::main(worker_threads = 2)]
async fn main() -> ExitCode {
    moq_transport::evidence::start(skew_moq::now_us);
    let code = {
    let args = Args::parse();
    match args.s2a_profile {
        None => exit(publish(args.common).await),
        Some(profile) => exit(publish_s2a(args.common, profile, args.s2a_profile_sha256.unwrap_or_default(),
            args.s2a_members).await),
    }
    };
    if moq_transport::evidence::seal().is_err() { return ExitCode::FAILURE; }
    code
}
