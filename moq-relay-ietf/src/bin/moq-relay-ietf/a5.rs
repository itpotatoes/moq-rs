use anyhow::{ensure, Context, Result};
use moq_native_ietf::quic::clock_monotonic_us;
use moq_relay_ietf::Relay;
use moq_transport::session::diagnostic::{Journal, Policy};
use serde::Deserialize;
use std::{collections::BTreeMap, fs::File, net::{Ipv4Addr, SocketAddr}, path::Path};
use tokio::signal::unix::{signal, SignalKind};

pub const LISTENER: (Ipv4Addr, u16) = (Ipv4Addr::LOCALHOST, 47400);

#[derive(Deserialize)]
struct Plan {
    run: String,
    t0_us: u64,
    controls: bool,
    policies: BTreeMap<String, Policy>,
}

fn viewer_for(addr: SocketAddr) -> Result<&'static str> {
    ensure!(addr.ip() == Ipv4Addr::LOCALHOST, "non-loopback peer");
    Ok(match addr.port() {
        47401 => "shared",
        47402 => "v0",
        47403 => "v1",
        47404 => "v2",
        _ => anyhow::bail!("unregistered port"),
    })
}

pub async fn run(relay: Relay, path: &Path) -> Result<()> {
    let dir = path.parent().context("missing run directory")?;
    let plan: Plan = serde_json::from_reader(File::open(path)?)?;
    let log = Journal::new(plan.run, plan.t0_us, "relay".into(), clock_monotonic_us);
    let journal = log.clone();
    let relay = relay.on_diagnostic_session(move |session, native, cid| {
        let viewer = viewer_for(native.remote_address())?;
        let policy = plan.policies.get(viewer).context("unexpected connection")?;
        let sending = viewer != "shared";
        let link = session.diagnose(native, cid, viewer.into(), journal.clone(), sending,
            (sending && plan.controls).then_some(policy))?;
        Ok(link)
    });
    let mut stop = signal(SignalKind::terminate())?;
    File::create_new(dir.join("relay.ready"))?;
    let result = tokio::select! {
        result = relay.run() => result.and_then(|_| anyhow::bail!("relay stopped early")),
        _ = stop.recv() => Ok(()),
    };
    log.seal(&dir.join("relay.jsonl"))?;
    result
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn diagnostic_peer_binding() {
        for (port, viewer) in [(47401,"shared"),(47402,"v0"),(47403,"v1"),(47404,"v2")] {
            assert_eq!(viewer_for((Ipv4Addr::LOCALHOST,port).into()).unwrap(),viewer);
        }
        for other in ["127.0.0.2:47402","127.0.0.1:47405","[::1]:47402"] {
            assert!(viewer_for(other.parse().unwrap()).is_err());
        }
    }
}
