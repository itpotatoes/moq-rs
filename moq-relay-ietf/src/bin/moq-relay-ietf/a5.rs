use anyhow::{Context, Result};
use moq_native_ietf::quic::clock_monotonic_us;
use moq_relay_ietf::Relay;
use moq_transport::session::diagnostic::{Journal, Policy, Ports};
use serde::Deserialize;
use std::{collections::BTreeMap, fs::File, net::SocketAddr, path::Path};
use tokio::signal::unix::{signal, SignalKind};

pub fn listener(path: &Path) -> Result<SocketAddr> {
    let plan: Plan = serde_json::from_reader(File::open(path)?)?;
    plan.ports.address("relay").context("invalid listener")
}

#[derive(Deserialize)]
struct Plan {
    run: String,
    ports: Ports,
    t0_us: u64,
    controls: bool,
    policies: BTreeMap<String, Policy>,
}

pub async fn run(relay: Relay, path: &Path) -> Result<()> {
    let dir = path.parent().context("missing run directory")?;
    let plan: Plan = serde_json::from_reader(File::open(path)?)?;
    let log = Journal::new(plan.run, plan.t0_us, "relay".into(), clock_monotonic_us);
    let journal = log.clone();
    let relay = relay.on_diagnostic_session(move |session, native, cid| {
        let viewer = plan.ports.peer(native.remote_address()).context("unregistered peer")?;
        let policy = plan.policies.get(viewer).context("unexpected connection")?;
        let sending = viewer != "shared";
        let link = session.diagnose(native, cid, viewer.into(), journal.clone(), sending,
            (sending && plan.controls).then_some(policy))?;
        Ok(link)
    });
    let mut stop = signal(SignalKind::terminate())?;
    File::create_new(dir.join("relay.ready"))?;
    let result = relay.run_until(async move { stop.recv().await; }).await;
    log.seal(&dir.join("relay.jsonl"), result.is_ok())?;
    result
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn diagnostic_peer_binding() {
        let ports: Ports = serde_json::from_str(r#"{"relay":47590,"shared":47593,"v0":47599}"#).unwrap();
        assert_eq!(ports.peer("127.0.0.1:47593".parse().unwrap()), Some("shared"));
        for other in ["127.0.0.2:47599","127.0.0.1:47590","[::1]:47599","127.0.0.1:47598"] {
            assert!(ports.peer(other.parse().unwrap()).is_none());
        }
        let dup: Ports = serde_json::from_str(r#"{"relay":47590,"shared":47590}"#).unwrap();
        assert!(dup.address("relay").is_none());
    }
}
