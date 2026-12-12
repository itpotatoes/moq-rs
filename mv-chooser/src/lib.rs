//! Upload decisions, keyed accounting and reproducible audits. No clocks or I/O.
#![forbid(unsafe_code)]
pub mod digest;
pub use digest::{sha256,json_bytes};
pub mod content;
pub use content::{Plan,Item};
pub mod coverage;
pub mod audit;
pub mod sim;
pub mod count;
pub use count::*;
pub mod engine;
pub use engine::*;
pub mod model;
pub use model::*;
pub type Result<T> = std::result::Result<T, String>;
pub(crate) fn require(ok:bool, why:&str)->Result<()> {
    if ok {Ok(())} else {Err(why.to_owned())}
}
