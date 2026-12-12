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

struct Active {
    request_id: u64,
    source: Arc<Track>,
    cancel: CancellationToken,
}

struct Binding {
    windows: Vec<Window>,
    decl: Declaration,
    accepted: HashMap<&'static str, Active>,
    // Retained only for this session, across same-session resubscriptions.
    seen: HashSet<(&'static str, u64)>,
}

#[derive(Default)]
pub(super) struct Registry {
    sessions: HashMap<u64, Binding>,
    // Only this fixed-size high-water mark survives disconnect.
    highest: [u32; VIEWERS],
    upstream: Vec<Arc<Track>>,
    source_id: u64,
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

    fn validate(&self, session: u64, decl: Declaration) -> Result<(), &'static str> {
        let highest = self.registry.highest[usize::from(decl.viewer)];
        if let Some(existing) = self.registry.sessions.get(&session) {
            if decl != existing.decl { return Err("conflict"); }
            if decl.incarnation == highest { return Ok(()); }
        }
        if decl.incarnation <= highest { return Err("stale_incarnation"); }
        Ok(())
    }

    fn activate(&mut self, request: &Request, source: Arc<Track>, cached_high: Option<u64>) -> CancellationToken {
        let id = request.id;
        let decl = request.decl;
        self.registry.highest[usize::from(id.viewer)] = id.incarnation;
        self.audit.emit(decl_event(id.session, id.request_id, id.track, Some(decl), "accepted", "valid"));
        self.audit.emit(Event::MvSubBound {
            id, first_group: request.first, last_group: request.last, cached_high,
        });
        // Cancel just this track, even if a succession of partial replacements
        // left the other three tracks distributed across older sessions.
        for (&session, old) in &mut self.registry.sessions {
            if old.decl.viewer == id.viewer && old.decl.incarnation < id.incarnation {
                if let Some(active) = old.accepted.remove(id.track) {
                    active.cancel.cancel();
                    self.audit.emit(decl_event(session, active.request_id, id.track,
                        Some(old.decl), "replaced", "higher_incarnation"));
                }
            }
        }
        let binding = self.registry.sessions.entry(id.session).or_insert_with(|| Binding {
            decl, windows: Vec::new(), accepted: HashMap::new(), seen: HashSet::new(),
        });
        let cancel = CancellationToken::new();
        binding.accepted.insert(id.track, Active {
            request_id: id.request_id, source, cancel: cancel.clone(),
        });
        let config = &request.session.run.config;
        if matches!(id.track, "pc1" | "pc2") {
            binding.windows.push(Window {
                id, first: request.first, last: request.last.unwrap_or(config.frames - 1), cached_high,
            });
        }
        self.maybe_ready(config.viewers);
        cancel
    }

    fn maybe_ready(&mut self, viewers: usize) {
        let reg = &mut self.registry;
        // Each expected viewer must have a single complete binding, and
        // all of them must refer to the same four live cache incarnations.
        let first = reg.sessions.values().find(|s| s.decl.viewer == 0 && s.accepted.len() == TRACKS.len());
        let ready = first.is_some_and(|first| {
            first.accepted.values().all(|active| {
                reg.upstream.iter().any(|source| Arc::ptr_eq(source, &active.source))
            }) && (1..viewers).all(|viewer| {
                reg.sessions.values().any(|s| {
                    usize::from(s.decl.viewer) == viewer && TRACKS.iter().all(|name| {
                        s.accepted.get(name).is_some_and(|active| {
                            Arc::ptr_eq(&active.source, &first.accepted[name].source)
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
        let Some(binding) = self.registry.sessions.get_mut(&id.session) else { return false; };
        if !binding.accepted.get(id.track).is_some_and(|active| active.request_id == id.request_id) {
            return false;
        }
        let fresh = binding.seen.insert((id.track, frame));
        if !fresh { self.audit.emit(Event::MvDuplicate { id, group: frame }); }
        fresh
    }
}

pub(crate) struct ViewerSession {
    run: Arc<Run>,
    id: u64,
    accepting: tokio::sync::Mutex<()>,
}

impl ViewerSession {
    pub fn new(run: Arc<Run>, id: u64) -> Self {
        Self { run, id, accepting: Default::default() }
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
            state.validate(self.id, decl)?;
            Ok(Request {
                session: self.clone(), first, last: sub.end_group_id,
                id: RequestId { session: self.id, request_id: sub.id, track,
                                viewer: decl.viewer, incarnation: decl.incarnation },
                decl, rejection: Some("request_abandoned"),
            })
        });
        match result {
            Ok(request) => Ok(request),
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
    decl: Declaration,
    rejection: Option<&'static str>,
}

impl Request {
    pub fn not_found(mut self) {
        self.rejection = Some("not_found");
    }

    pub async fn serve(mut self, mut sub: Subscribed, reader: TrackReader) -> Result<(), SessionError> {
        let session = self.session.clone();
        let run = &session.run;
        sub.info.filter = Some(SubscriptionFilter {
            filter_type: if self.last.is_some() { FilterType::AbsoluteRange } else { FilterType::AbsoluteStart },
            start_location: Some(Location::new(self.first, 0)),
            end_group_id: self.last,
        });
        // Validate again after lookup. Serialize competing commits only for
        // this session and viewer. Never hold the registry over an await.
        let cancel = {
            let _session = session.accepting.lock().await;
            let _viewer = run.accepting[usize::from(self.id.viewer)].lock().await;
            let validation = run.state.lock().unwrap().validate(self.id.session, self.decl);
            if let Err(reason) = validation {
                self.rejection = Some(reason);
                let err = ServeError::NotImplemented(format!("MV declaration: {reason}"));
                sub.close(err.clone())?;
                return Err(err.into());
            }
            self.rejection = Some("accept_failed");
            sub.accept_live_with(&reader, |_| {
                self.rejection = None;
                let mut state = run.state.lock().unwrap();
                // The OK message was prepared before the dequeue wait.
                // Sample the local cache at binding for the audit instead.
                let cached_high = reader.largest_location().map(|loc| loc.group_id);
                state.activate(&self, reader.info.clone(), cached_high)
            }).await?
        };
        let policy = Arc::new(Admission {
            run: run.clone(), id: self.id, setting_ms: self.decl.setting_ms,
        }) as Arc<dyn SingleObjectPolicy>;
        tokio::select! {
            biased;
            _ = cancel.cancelled() => Err(ServeError::Cancel.into()),
            result = sub.serve_accepted_live(reader, Some(policy)) => result,
        }
    }
}

impl Drop for Request {
    fn drop(&mut self) {
        let mut state = self.session.run.state.lock().unwrap();
        if let Some(reason) = self.rejection {
            state.audit.emit(decl_event(self.id.session, self.id.request_id, self.id.track,
                Some(self.decl), "rejected", reason));
            return;
        }
        if let Some(binding) = state.registry.sessions.get_mut(&self.id.session) {
            if binding.accepted.get(self.id.track).is_some_and(|active| active.request_id == self.id.request_id) {
                binding.accepted.remove(self.id.track);
                state.maybe_ready(self.session.run.config.viewers);
            }
        }
    }
}

pub(crate) struct Upstream {
    run: Arc<Run>,
    track: Arc<Track>,
    name: &'static str,
    source_id: u64,
    request_id: u64,
    pub(crate) reason: &'static str,
}

impl Run {
    pub(crate) fn upstream(self: &Arc<Self>, track: Arc<Track>, request_id: u64) -> Option<Upstream> {
        if track.namespace != self.config.namespace { return None; }
        let name = TRACKS.into_iter().find(|&t| t == track.name.to_string_lossy())?;
        let mut state = self.state.lock().unwrap();
        state.registry.source_id += 1;
        let source_id = state.registry.source_id;
        state.audit.emit(Event::MvSourceOpen { source_id, request_id, track: name });
        state.registry.upstream.push(track.clone());
        state.maybe_ready(self.config.viewers);
        Some(Upstream { run: self.clone(), track, name, source_id, request_id, reason: "task_dropped" })
    }
}

impl Drop for Upstream {
    fn drop(&mut self) {
        let mut state = self.run.state.lock().unwrap();
        state.registry.upstream.retain(|t| !Arc::ptr_eq(t, &self.track));
        state.audit.emit(Event::MvSourceLost {
            source_id: self.source_id, request_id: self.request_id, track: self.name, reason: self.reason,
        });
        state.maybe_ready(self.run.config.viewers);
    }
}
