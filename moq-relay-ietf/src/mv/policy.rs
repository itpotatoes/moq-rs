// SPDX-License-Identifier: MIT OR Apache-2.0

use std::{collections::BTreeMap, sync::Arc, time::Duration};

use moq_transport::{
    serve::SubgroupObject,
    session::{HandoffStatus, IncomingObject, ObjectHandoff, SingleObjectPolicy},
};
use serde::Serialize;

use super::{audit::{now_us, Event}, registry::RequestId, Policy, Run, State};

pub(super) const LIFETIME_US: u64 = 250_000;

pub(super) fn reference(t0_us: u64, index: u64, hz: u64) -> u64 {
    t0_us + index * 1_000_000 / hz
}

#[derive(Clone, Copy, Serialize)]
pub(super) struct Decision {
    #[serde(flatten)]
    pub id: RequestId,
    pub frame: u64,
    pub group: u64,
    pub ref_us: u64,
    pub cutoff_ms: i32,
    pub pred_us: Option<u64>,
}

impl Decision {
    pub fn limit(&self) -> u64 {
        self.ref_us + self.cutoff_ms as u64 * 1000
    }

    pub fn deadline(&self) -> u64 {
        self.ref_us + LIFETIME_US
    }

    pub fn forward(&self) -> bool {
        self.pred_us.is_none_or(|pred| pred <= self.limit())
    }
}

// Only immutable disposition metadata survives a defer. The forecast is
// fixed, so the bytes can never become eligible. Don't pin a subgroup, a
// lease or a QUIC stream for this viewer. One timer covers all deadlines.
pub(super) type Pending = BTreeMap<(u64, &'static str), BTreeMap<u64, Decision>>;

impl State {
    pub fn expire(&mut self, now: u64, shutdown: bool) -> Option<u64> {
        let mut next: Option<u64> = None;
        self.pending.retain(|_, pool| {
            while let Some((&deadline, _)) = pool.first_key_value() {
                if now <= deadline && !shutdown {
                    next = Some(next.map_or(deadline, |d| d.min(deadline)));
                    return true;
                }
                let (_, object) = pool.pop_first().unwrap();
                if now > deadline {
                    self.audit.decision(object, "skip_expired", "past_deadline");
                } else {
                    self.audit.decision(object, "error", "shutdown_before_expiry");
                }
            }
            false
        });
        next
    }
}

impl Run {
    fn invalid(&self, track: &str, group: u64, subgroup: u64, object: u64, bytes: usize) -> Option<&'static str> {
        let count = self.config.frames * if track == "tick" { 3 } else { 1 };
        if group >= count { return Some("outside_plan"); }
        if subgroup != 0 || object != 0 { return Some("invalid_object_identity"); }
        if bytes < 32 { return Some("short_header"); }
        None
    }

    pub(crate) fn check_wire(&self, incoming: IncomingObject<'_>) -> bool {
        if incoming.track.namespace != self.config.namespace { return true; }
        let name = incoming.track.name.to_string_lossy();
        let Some(track) = super::TRACKS.into_iter().find(|&t| t == name) else { return true; };
        let group = incoming.header.group_id;
        let subgroup = incoming.header.subgroup_id.unwrap_or(0);
        let object = incoming.object_id;
        let bytes = incoming.bytes;
        if incoming.duplicate {
            self.state.lock().unwrap().audit.emit(Event::MvSourceDuplicate {
                session: incoming.session, request_id: incoming.request_id,
                track, group, subgroup, object, bytes,
            });
            return false;
        }
        if let Some(reason) = self.invalid(track, group, subgroup, object, bytes) {
            self.state.lock().unwrap().audit.emit(Event::MvIdentityError {
                side: "upstream", session: incoming.session, request_id: incoming.request_id,
                track, group, subgroup, object, bytes, reason,
            });
            return false;
        }
        true
    }

    pub(crate) async fn expiry_loop(&self) {
        loop {
            let next = self.state.lock().unwrap().expire(now_us(), false);
            match next {
                Some(deadline) => {
                    let wait = Duration::from_micros(deadline.saturating_sub(now_us()).saturating_add(1));
                    tokio::select! {
                        _ = tokio::time::sleep(wait) => {}
                        _ = self.wake.notified() => {}
                    }
                }
                None => self.wake.notified().await,
            }
        }
    }
}

pub(super) struct Admission {
    pub run: Arc<Run>,
    pub id: RequestId,
    pub setting_ms: i32,
}

impl SingleObjectPolicy for Admission {
    fn before_open(&self, object: &SubgroupObject) -> Option<Box<dyn ObjectHandoff>> {
        let frame = object.group_id;
        let config = &self.run.config;
        let mut state = self.run.state.lock().unwrap();
        // Defend the local admission boundary too. Invalid input never claims
        // the terminal of a later valid copy of this group.
        if let Some(reason) = self.run.invalid(self.id.track, frame, object.subgroup_id, object.object_id, object.size) {
            state.audit.emit(Event::MvIdentityError {
                side: "downstream", session: self.id.session, request_id: self.id.request_id,
                track: self.id.track, group: frame, subgroup: object.subgroup_id,
                object: object.object_id, bytes: object.size, reason,
            });
            return None;
        }
        if !state.claim(self.id, frame) {
            return None;
        }
        let decision_us = if matches!(self.id.track, "pc1" | "pc2") {
            let predicted = match config.policy {
                Policy::Pass => None,
                Policy::Pf => config.forecast.get(&(self.id.track, frame)).copied(),
            };
            let decision = Decision {
                id: self.id,
                frame,
                group: frame,
                ref_us: reference(config.t0_us, frame, 30),
                cutoff_ms: self.setting_ms,
                pred_us: predicted,
            };
            if !decision.forward() {
                state.expire(now_us(), false);
                let pool = state.pending.entry((self.id.session, self.id.track)).or_default();
                if pool.len() >= config.pending_per_track {
                    state.audit.decision(decision, "error", "pending_capacity");
                } else {
                    pool.insert(decision.deadline(), decision);
                    state.audit.decision(decision, "defer", "above_cutoff");
                    self.run.wake.notify_one();
                }
                return None;
            }
            let reason = match (config.policy, predicted) {
                (Policy::Pass, _) => "pass",
                (_, None) => "no_forecast",
                (_, Some(_)) => "within_cutoff",
            };
            state.audit.decision(decision, "forward", reason)
        } else {
            now_us()
        };
        Some(Box::new(Handoff {
            run: self.run.clone(), id: self.id, frame, bytes: object.size,
            decision_us, open_wait_us: None, bytes_written: 0,
            first_write_us: None, last_write_us: None, status: "cancelled", open_timeout: false,
        }))
    }
}

struct Handoff {
    run: Arc<Run>,
    id: RequestId,
    frame: u64,
    bytes: usize,
    decision_us: u64,
    open_wait_us: Option<u64>,
    bytes_written: usize,
    first_write_us: Option<u64>,
    last_write_us: Option<u64>,
    status: &'static str,
    open_timeout: bool,
}

impl ObjectHandoff for Handoff {
    fn opened(&mut self) {
        self.open_wait_us = Some(now_us() - self.decision_us);
    }

    fn first_write(&mut self) {
        self.first_write_us.get_or_insert_with(now_us);
    }

    fn accepted(&mut self, bytes: usize) {
        self.bytes_written += bytes;
        if self.bytes_written == self.bytes {
            self.last_write_us = Some(now_us());
        }
    }

    fn finish(mut self: Box<Self>, status: HandoffStatus) {
        self.status = match status {
            HandoffStatus::Forwarded if self.bytes > 0 && self.bytes_written == self.bytes
                && self.first_write_us.is_some() && self.last_write_us.is_some() => "ok",
            HandoffStatus::Forwarded | HandoffStatus::Error => "error",
            HandoffStatus::OpenTimeout => {
                self.open_timeout = true;
                "error"
            }
            HandoffStatus::Reset => "reset",
        };
    }
}

impl Drop for Handoff {
    fn drop(&mut self) {
        let final_us = match self.status {
            "ok" => self.last_write_us.expect("complete positive payload"),
            _ => now_us(),
        };
        // Successful tick handoffs are outside the PC handoff table. Failed
        // opens, including a credit wait cancelled at shutdown, cover all tracks.
        if self.open_wait_us.is_none() {
            let reason = if self.open_timeout { "open_timeout" }
                else if self.status == "cancelled" { "cancelled" }
                else { "open_error" };
            self.run.state.lock().unwrap().audit.emit(Event::MvOpenError {
                id: self.id, group: self.frame, waited_us: final_us - self.decision_us, reason,
            });
        }
        if self.id.track == "tick" { return; }
        self.run.state.lock().unwrap().audit.emit(Event::MvHandoff {
            id: self.id, frame: self.frame, group: self.frame, bytes: self.bytes,
            first_write_us: self.first_write_us, final_us, status: self.status,
            bytes_written: self.bytes_written, open_wait_us: self.open_wait_us,
        });
    }
}
