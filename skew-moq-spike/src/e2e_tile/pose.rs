//! Receiver-facing view: only the bound reader, never a loader or an epoch factory.
pub use super::setup::{BoundPoseReader as PoseSchedule, HeldPose, POSE_SAMPLES};
