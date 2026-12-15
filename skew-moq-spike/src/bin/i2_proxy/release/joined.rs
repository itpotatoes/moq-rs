//! Driver for capture::forward in the i2-offline libtest executable.
use super::*;
#[cfg(feature = "i2-offline")]
use crate::link::{Read, Wake};
#[cfg(feature = "i2-offline")]
use crate::socket::Arm;
#[cfg(feature = "i2-offline")]
use moq_native_ietf::quic::clock_monotonic_us as now;
#[cfg(feature = "i2-offline")]
use std::{thread, time::Duration};
use std::{fs, sync::atomic::{AtomicU64, Ordering::Relaxed}};

// One ignored libtest per subprocess. Collect intervals in memory only.
static MAX_GAP: AtomicU64 = AtomicU64::new(0);
static GAP_END: AtomicU64 = AtomicU64::new(0);
static INTERVALS: AtomicU64 = AtomicU64::new(0);

pub(super) fn interval(previous: u64, now: u64) {
    let gap = now.saturating_sub(previous);
    if gap > MAX_GAP.fetch_max(gap, Relaxed) {
        GAP_END.store(now, Relaxed);
    }
    INTERVALS.fetch_add(1, Relaxed);
}

#[cfg(feature = "i2-offline")]
struct Memory {
    at: u64,
    t0: u64,
    received: [usize; 2],
    sent: [usize; 2],
    fail: bool,
}

#[cfg(feature = "i2-offline")]
impl Port for Memory {
    fn now(&self) -> u64 { self.at }

    fn receive(&mut self) -> Result<Read> {
        // Same duplex burst as w8_b05_capture_facts. The first 40 fit the
        // bucket. The reverse packet has an independent propagation wake.
        let side = if self.at >= self.t0 - 10_000 && self.received[0] < 50 {
            0
        } else if self.sent[0] >= 41 && self.received[1] == 0 {
            1
        } else {
            return Ok(Read::Empty);
        };
        self.received[side] += 1;
        Ok(Read::Packet(side, vec![side as u8; 100], self.at))
    }

    fn send(&mut self, side: usize, data: &[u8]) -> Result<usize> {
        ensure!(data == [side as u8;100] && self.sent[side] < self.received[side], "unexpected send");
        self.sent[side] += 1;
        Ok(data.len())
    }

    fn poll(&mut self, request: u64) -> Result<(u64,u64,u64,Wake)> {
        if self.fail {
            // Fail both exclusive creates on the first journal emission.
            // No real storage failure or mutation of any existing shard.
            fs::create_dir("proxy/proxy.0000")?;
            fs::create_dir("proxy.loss")?;
            self.fail = false;
        }
        // Pace scripted service times against the same epoch as control.
        // Neither service nor observation can run ahead of the launcher.
        let start = self.at;
        let arrival = self.t0 - 10_000;
        let wake = if start < arrival && arrival < request {
            self.at = arrival;
            Wake::Input
        } else {
            self.at = request;
            Wake::Timer
        };
        thread::sleep(Duration::from_micros(self.at.saturating_sub(now())));
        Ok((start,request-start,self.at,wake))
    }
}

#[cfg(feature = "i2-offline")]
fn drive(args: &[String], fail: bool) -> Result<()> {
    // Same parser, watchdog, projection, plan and handoff as release::entry.
    let d = Descriptor::parse(args, now(), &["proxy"])?;
    arm_watchdog(d.watchdog, now)?;
    let (config, _) = read_projection(&d)?;
    let plan = plan(&config, d.t0)?;
    let dir = std::env::current_dir()?;
    ensure!(config["release_path"] == dir.join("release.json").to_str().context("path")?, "run directory");
    let roles = config["ports"].as_object().context("roster")?.keys().cloned().collect();
    let p = Participant::new(&d, roles, &dir, now)?;
    let handoff = fs::read(dir.join("handoff.json"))?;
    qualified(&handoff, &plan)?;
    let env = capture::Environment::read(&p, &d)?;
    let armed = args[0].parse::<u64>()?;
    let arm = Arm {port:plan.ports[2], requested:4_194_304, readback:8_388_608,
        overflow:1, inode:armed+1, drops:0, at:now()};
    let io = Memory {at:arm.at, t0:d.t0, received:[0;2], sent:[0;2], fail};
    capture::forward(p, &plan, d.watchdog, io, &handoff, armed, arm.clone(), env, |mut port| {
        ensure!(matches!(port.receive()?, Read::Empty), "cutoff");
        if port.at >= d.t0 + 1_000_000 {
            ensure!(port.received == [50,1] && port.sent == port.received, "duplex");
        }
        Ok(((), (arm.inode, 0, now())))
    })
}

#[cfg(feature = "i2-offline")]
#[test]
#[ignore = "requires i2.tests.joined supervisor and sealed descriptors"]
fn participant() -> Result<()> {
    let tail: Vec<_> = std::env::args().skip_while(|s| s != "--").skip(1).collect();
    diagnose(|| drive(&tail[1..], tail[0] == "proxy_loss"))
}

fn diagnose(run: impl FnOnce() -> Result<()>) -> Result<()> {
    let result = run();
    fs::write("proxy.test-heartbeat", format!("intervals={} max_gap_us={} gap_end_us={}\n",
        INTERVALS.load(Relaxed), MAX_GAP.load(Relaxed), GAP_END.load(Relaxed)))?;
    if let Err(e) = &result {
        fs::write("proxy.test-error", format!("{e:#}"))?;
    }
    result
}

#[test]
fn max_over_ordered_intervals() {
    // The ignored driver owns the process-wide counters alone. Give each
    // fixture a fresh process and check its on-disk output from the parent.
    const CASE: &str = "W8_INTERVAL_FIXTURE";
    if let Ok(case) = std::env::var(CASE) {
        let outcome = diagnose(|| {
            let signal = capture::Signal::default();
            for at in [4, 6, 17, 28, 27, 30] { signal.fixture(0, at); }
            if case == "failed" { bail!("fixture"); }
            Ok(())
        });
        assert_eq!(outcome.is_err(), case == "failed");
        return;
    }
    for case in ["complete", "failed"] {
        let dir = std::env::temp_dir().join(format!("interval-{}", uuid::Uuid::new_v4()));
        fs::create_dir(&dir).unwrap();
        let output = std::process::Command::new(std::env::current_exe().unwrap())
            .args(["--exact", "release::joined::max_over_ordered_intervals"])
            .env(CASE, case).current_dir(&dir).output().unwrap();
        assert!(output.status.success());
        assert_eq!(fs::read_to_string(dir.join("proxy.test-heartbeat")).ok().as_deref(),
            Some("intervals=6 max_gap_us=11 gap_end_us=17\n"));
        assert_eq!(fs::read_to_string(dir.join("proxy.test-error")).ok().as_deref(),
            (case == "failed").then_some("fixture"));
        fs::remove_dir_all(dir).unwrap();
    }
}
