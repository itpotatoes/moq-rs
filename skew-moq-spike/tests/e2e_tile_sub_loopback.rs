//! Explicit full-length native-binary acceptance; real inputs are opt-in.
//! The helper supplies paths only: pose values are read solely by receiver setup.
use std::process::Command;

fn ample(arm: &str) {
    let status = Command::new("/home/yjlee/바탕화면/Skew/.venv/bin/python")
        .args(["-I", "-B", "/home/yjlee/바탕화면/Skew/analysis_workspace/20261201_e2e_tile_system/pkg_d/run_loopback.py", "--arm", arm])
        .status().expect("start read-only analyzer/loopback helper");
    assert!(status.success(), "{arm} full loopback acceptance failed: {status}");
}

#[test]
#[ignore = "43-second real-content loopback, committed binaries and external heavy.lock required"]
fn ample_t_real_publisher_and_receiver() { ample("T"); }

#[test]
#[ignore = "43-second real-content loopback, committed binaries and external heavy.lock required"]
fn ample_w_real_publisher_and_receiver() { ample("W"); }
