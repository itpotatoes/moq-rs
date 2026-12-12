//! EMULATION ONLY: a fault peer for one stage-2a plain sink (MV/SINK-CR).
//! It plays the relay on 127.0.0.1 and writes crafted subgroup streams for
//! one named scenario. localhost, unshaped — wiring check, not a result.
use clap::Parser;
use skew_moq::mv::{exit, fault_peer, FaultPeer};
use std::process::ExitCode;

#[tokio::main(worker_threads = 2)]
async fn main() -> ExitCode {
    exit(fault_peer(FaultPeer::parse()).await)
}
