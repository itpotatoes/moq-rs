//! W6 has no launch or release authority. W8 owns release.rs and the entry point.
#[cfg(feature="i1")]
pub mod link;
#[cfg(feature="i1")]
pub mod socket;
#[cfg(feature="i1")]
pub mod probes;
#[cfg(all(test,feature="i1"))]
mod tests;

fn main() -> anyhow::Result<()> {
    anyhow::bail!("I2 proxy requires the reviewed W8 supervisor")
}
