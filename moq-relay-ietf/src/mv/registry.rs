// SPDX-License-Identifier: MIT OR Apache-2.0

use std::{
    collections::{HashMap, HashSet},
    sync::Arc,
};

use moq_transport::{
    coding::{KeyValuePairs, Location, Value},
    message::{FilterType, SubscriptionFilter},
    serve::{ServeError, Track, TrackReader},
    session::{SessionError, SingleObjectPolicy, Subscribed},
};
use serde::Serialize;
use tokio_util::sync::CancellationToken;

use super::{
    audit::{now_us, Event},
    policy::{reference, Admission, Decision},
    Config, Run, State, TRACKS, VIEWERS,
};

const DECL_KEY: u64 = 0xE2A3;

#[derive(Clone, Copy, PartialEq, Debug)]
pub(super) struct Declaration {
    pub viewer: u8,
    pub incarnation: u32,
    pub setting_ms: i32,
    pub hold_ms: u32,
}

impl Declaration {
    pub fn decode(params: &KeyValuePairs) -> Result<Self, &'static str> {
        let mut keys = params.0.iter().filter(|p| p.key == DECL_KEY);
        let pair = keys.next().ok_or("missing")?;
        if keys.next().is_some() {
            return Err("duplicate_parameter");
        }
        let Value::BytesValue(bytes) = &pair.value else { return Err("wrong_type") };
        if bytes.len() != 24 { return Err("length"); }
        if &bytes[..4] != b"MVA1" { return Err("magic"); }
        if bytes[4] != 1 { return Err("version"); }
        if bytes[6..8] != [0; 2] || bytes[20..24] != [0; 4] { return Err("reserved"); }
        let decl = Self {
            viewer: bytes[5],
            incarnation: u32::from_le_bytes(bytes[8..12].try_into().unwrap()),
            setting_ms: i32::from_le_bytes(bytes[12..16].try_into().unwrap()),
            hold_ms: u32::from_le_bytes(bytes[16..20].try_into().unwrap()),
        };
        if usize::from(decl.viewer) >= VIEWERS { return Err("viewer"); }
        if decl.incarnation == 0 { return Err("incarnation"); }
        if !(0..=250).contains(&decl.setting_ms) { return Err("setting"); }
        Ok(decl)
    }
}

#[derive(Clone, Copy, Serialize)]
pub(super) struct RequestId {
    pub session: u64,
    pub request_id: u64,
    pub viewer: u8,
    pub incarnation: u32,
    pub track: &'static str,
}

fn decl_event(session: u64, request_id: u64, track: &str, decl: Option<Declaration>,
              status: &'static str, reason: &'static str) -> Event {
    Event::MvDecl {
        session, request_id, track: track.to_owned(), status, reason,
        viewer: decl.map(|d| d.viewer),
        incarnation: decl.map(|d| d.incarnation),
        setting_ms: decl.map(|d| d.setting_ms),
        hold_ms: decl.map(|d| d.hold_ms),
    }
}

struct Window {
    id: RequestId,
    first: u64,
    last: u64,
    cached_high: Option<u64>,
}

struct Binding {
    windows: Vec<Window>,
    decl: Declaration,
    cancel: CancellationToken,
    accepted: HashMap<&'static str, (u64, Arc<Track>)>,
    // Retained only for this session, across same-session resubscriptions.
    seen: HashSet<(&'static str, u64)>,
}

#[derive(Default)]
pub(super) struct Registry {
    sessions: HashMap<u64, Binding>,
    // Only this fixed-size high-water mark survives disconnect.
    highest: [u32; VIEWERS],
    upstream: Vec<Arc<Track>>,
    ready: bool,
}

impl State {
    // A retry on the same session may still fill an earlier hole. Close the
    // union of the accepted windows only on final retirement. Deferred copies
    // have already claimed their slot and are finalized by the deadline queue.
    fn close_gaps(&mut self, binding: &mut Binding, config: &Config) {
        for window in &binding.windows {
            let id = window.id;
            for frame in window.first..=window.last {
                if binding.seen.insert((id.track, frame)) {
                    let reason = if window.cached_high.is_some_and(|high| frame <= high) {
                        "not_cached"
                    } else {
                        "subscription_ended"
                    };
                    self.audit.decision(Decision {
                        id, frame, group: frame, ref_us: reference(config.t0_us, frame, 30),
                        cutoff_ms: binding.decl.setting_ms, pred_us: None,
                    }, "omitted", reason);
                }
            }
        }
    }

    fn bind(&mut self, session: &ViewerSession, decl: Declaration) -> Result<(), &'static str> {
        if session.cancel.is_cancelled() { return Err("superseded"); }
        let registry = &mut self.registry;
        if let Some(existing) = registry.sessions.get(&session.id) {
            return if decl == existing.decl { Ok(()) } else { Err("conflict") };
        }
        let highest = &mut registry.highest[usize::from(decl.viewer)];
        if decl.incarnation <= *highest { return Err("stale_incarnation"); }
        *highest = decl.incarnation;
        if let Some(id) = registry.sessions.iter().find_map(|(&id, s)|
            (s.decl.viewer == decl.viewer).then_some(id)) {
            let mut old = registry.sessions.remove(&id).unwrap();
            self.close_gaps(&mut old, &session.run.config);
            old.cancel.cancel();
            for (track, (request_id, _)) in old.accepted {
                self.audit.emit(decl_event(id, request_id, track, Some(old.decl),
                                           "replaced", "higher_incarnation"));
            }
        }
        self.maybe_ready(session.run.config.viewers);
        self.registry.sessions.insert(session.id, Binding {
            windows: Vec::new(),
            decl, cancel: session.cancel.clone(), accepted: HashMap::new(), seen: HashSet::new(),
        });
        Ok(())
    }

    fn maybe_ready(&mut self, viewers: usize) {
        let reg = &mut self.registry;
        // Each expected viewer must have a single complete binding, and
        // all of them must refer to the same four live cache incarnations.
        let first = reg.sessions.values().find(|s| s.decl.viewer == 0 && s.accepted.len() == TRACKS.len());
        let ready = first.is_some_and(|first| {
            first.accepted.values().all(|(_, track)| {
                reg.upstream.iter().any(|source| Arc::ptr_eq(source, track))
            }) && (1..viewers).all(|viewer| {
                reg.sessions.values().any(|s| {
                    usize::from(s.decl.viewer) == viewer && TRACKS.iter().all(|name| {
                        s.accepted.get(name).is_some_and(|(_, track)| {
                            Arc::ptr_eq(track, &first.accepted[name].1)
                        })
                    })
                })
            })
        });
        if reg.ready == ready { return; }
        reg.ready = ready;
        if ready {
            self.audit.emit(Event::MvReady {
                viewers, downstream_subs: viewers * TRACKS.len(), upstream_subs: TRACKS.len(),
            });
        } else {
            self.audit.emit(Event::MvReadyLost { expected_viewers: viewers });
        }
    }

    pub fn claim(&mut self, id: RequestId, frame: u64) -> bool {
        self.registry.sessions.get_mut(&id.session).is_some_and(|s| {
            s.accepted.get(id.track).is_some_and(|(req, _)| *req == id.request_id)
                && s.seen.insert((id.track, frame))
        })
    }
}

pub(crate) struct ViewerSession {
    run: Arc<Run>,
    id: u64,
    cancel: CancellationToken,
}

impl ViewerSession {
    pub fn new(run: Arc<Run>, id: u64) -> Self {
        Self { run, id, cancel: CancellationToken::new() }
    }

    pub fn declare(self: &Arc<Self>, sub: &Subscribed) -> Result<Request, ServeError> {
        let name = sub.track_name.to_string_lossy();
        let decl = Declaration::decode(&sub.params);
        let mut state = self.run.state.lock().unwrap();
        let result = decl.and_then(|decl| {
            if sub.track_namespace != self.run.config.namespace { return Err("namespace"); }
            let track = TRACKS.into_iter().find(|&t| t == name).ok_or("track")?;
            if !sub.forward { return Err("forward_disabled"); }
            // An unfiltered initial request owns the whole plan. After t0 a
            // late join must explicitly name its first owned opportunity.
            let first = match sub.start_location {
                Some(location) if location.object_id == 0 => location.group_id,
                None if sub.filter.is_none() && now_us() < self.run.config.t0_us => 0,
                None => return Err("missing_start"),
                _ => return Err("start_object"),
            };
            let count = self.run.config.frames * if track == "tick" { 3 } else { 1 };
            if first >= count || sub.end_group_id.is_some_and(|last| last < first || last >= count) {
                return Err("invalid_range");
            }
            state.bind(self, decl)?;
            Ok(Request {
                session: self.clone(), first, last: sub.end_group_id,
                id: RequestId { session: self.id, request_id: sub.id, track,
                                viewer: decl.viewer, incarnation: decl.incarnation },
                setting_ms: decl.setting_ms,
            })
        });
        match result {
            Ok(request) => {
                state.audit.emit(decl_event(self.id, sub.id, &name, decl.ok(), "accepted", "valid"));
                Ok(request)
            }
            Err(reason) => {
                state.audit.emit(decl_event(self.id, sub.id, &name, decl.ok(), "rejected", reason));
                Err(ServeError::NotImplemented(format!("MV declaration: {reason}")))
            }
        }
    }
}

impl Drop for ViewerSession {
    fn drop(&mut self) {
        let mut state = self.run.state.lock().unwrap();
        if let Some(mut binding) = state.registry.sessions.remove(&self.id) {
            state.maybe_ready(self.run.config.viewers);
            state.close_gaps(&mut binding, &self.run.config);
        }
    }
}

pub(crate) struct Request {
    session: Arc<ViewerSession>,
    first: u64,
    last: Option<u64>,
    id: RequestId,
    setting_ms: i32,
}

impl Request {
    pub async fn serve(self, mut sub: Subscribed, reader: TrackReader) -> Result<(), SessionError> {
        let run = &self.session.run;
        sub.info.filter = Some(SubscriptionFilter {
            filter_type: if self.last.is_some() { FilterType::AbsoluteRange } else { FilterType::AbsoluteStart },
            start_location: Some(Location::new(self.first, 0)),
            end_group_id: self.last,
        });
        tokio::select! {
            biased;
            _ = self.session.cancel.cancelled() => Err(ServeError::Cancel.into()),
            result = async {
                sub.accept(&reader).await?;
                if sub.forward {
                    let mut state = run.state.lock().unwrap();
                    let binding = state.registry.sessions.get_mut(&self.id.session)
                        .ok_or(ServeError::Cancel)?;
                    binding.accepted.insert(self.id.track, (self.id.request_id, reader.info.clone()));
                    let cached_high = sub.accepted_largest().map(|loc| loc.group_id);
                    if matches!(self.id.track, "pc1" | "pc2") {
                        binding.windows.push(Window {
                            id: self.id, first: self.first, last: self.last.unwrap_or(run.config.frames - 1),
                            cached_high,
                        });
                    }
                    state.audit.emit(Event::MvSubBound {
                        id: self.id, first_group: self.first, last_group: self.last, cached_high,
                    });
                    state.maybe_ready(run.config.viewers);
                }
                let policy = (self.id.track != "tick").then(|| {
                    Arc::new(Admission { run: run.clone(), id: self.id, setting_ms: self.setting_ms })
                        as Arc<dyn SingleObjectPolicy>
                });
                sub.serve_accepted_live(reader, policy).await
            } => result,
        }
    }
}

impl Drop for Request {
    fn drop(&mut self) {
        let mut state = self.session.run.state.lock().unwrap();
        if let Some(binding) = state.registry.sessions.get_mut(&self.id.session) {
            if binding.accepted.get(self.id.track).is_some_and(|(req, _)| *req == self.id.request_id) {
                binding.accepted.remove(self.id.track);
                state.maybe_ready(self.session.run.config.viewers);
            }
        }
    }
}

pub(crate) struct Upstream {
    run: Arc<Run>,
    track: Arc<Track>,
}

impl Run {
    pub(crate) fn upstream(self: &Arc<Self>, track: Arc<Track>) -> Option<Upstream> {
        if track.namespace != self.config.namespace { return None; }
        let mut state = self.state.lock().unwrap();
        state.registry.upstream.push(track.clone());
        state.maybe_ready(self.config.viewers);
        Some(Upstream { run: self.clone(), track })
    }
}

impl Drop for Upstream {
    fn drop(&mut self) {
        let mut state = self.run.state.lock().unwrap();
        state.registry.upstream.retain(|t| !Arc::ptr_eq(t, &self.track));
        state.maybe_ready(self.run.config.viewers);
    }
}
