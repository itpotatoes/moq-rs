//! W6 has no launch or release authority. W8 owns release.rs and the entry point.
#[cfg(feature="i1")]
pub mod link;
#[cfg(feature="i1")]
pub mod socket;
#[cfg(feature="i1")]
pub mod probes;
#[cfg(all(test,feature="i1"))]
mod tests;
#[cfg(feature="i1")]
#[path="../i1_role/release.rs"]
mod participant;
#[cfg(feature="i1")]
mod release;
#[cfg(feature="i1")]
mod journal;

fn main() -> anyhow::Result<()> {
    #[cfg(feature="i1")]
    return release::entry(&std::env::args().collect::<Vec<_>>(),moq_native_ietf::quic::clock_monotonic_us);
    #[cfg(not(feature="i1"))]
    anyhow::bail!("I2 proxy requires the reviewed W8 supervisor")
}
