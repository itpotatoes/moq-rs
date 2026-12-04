//! Shared contracts and the publisher for the exploratory e2e tile pilot.
pub mod contract;
pub mod log;
pub mod pose;
pub mod setup;
pub mod wire;
pub mod content;
pub mod publisher_log;
pub mod publisher;
pub mod finalization;
pub mod controller;
pub mod receiver;
pub mod request_result;
pub mod retirement;
pub mod endpoint;
pub mod transport_record;
#[cfg(test)] mod transport_record_tests;
