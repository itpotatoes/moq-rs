//! Optional diagnostic handoff observations. Callbacks run on the forwarding
//! task and MUST NOT block or perform I/O; the observer supplies its own clock.
use std::sync::{Arc, OnceLock};

#[derive(Debug, Clone)]
pub struct HandoffEvent {
    pub track_name: String,
    pub track_alias: u64,
    pub group_id: u64,
    pub subgroup_id: u64,
    pub event: &'static str,
    pub need: u64,
    pub charged: u64,
    pub outcome: &'static str,
    pub outstanding_bytes: u64,
    pub outstanding_subgroups: u64,
    pub waiters: usize,
}
pub trait HandoffObserver: Send + Sync + 'static {
    fn on_handoff(&self, event: &HandoffEvent);
}
static OBSERVER: OnceLock<Arc<dyn HandoffObserver>> = OnceLock::new();
pub fn set_observer(observer: Arc<dyn HandoffObserver>) -> Result<(), Arc<dyn HandoffObserver>> {
    OBSERVER.set(observer)
}
#[cfg(test)]
pub(crate) static TEST_EVENTS: std::sync::Mutex<Vec<HandoffEvent>> = std::sync::Mutex::new(Vec::new());
pub(crate) fn emit(event: &HandoffEvent) {
    #[cfg(test)]
    TEST_EVENTS.lock().unwrap().push(event.clone());
    if let Some(observer) = OBSERVER.get() { observer.on_handoff(event); }
}
