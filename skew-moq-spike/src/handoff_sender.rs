//! Bounded, nonblocking diagnostic tap; all JSONL I/O lives on its drain task.
use std::sync::{Arc, Mutex, atomic::{AtomicU64, Ordering}};
use moq_transport::handoff_trace::{HandoffEvent, HandoffObserver};
use skew_moq::{JsonlLogger, now_us};
use tokio::sync::{mpsc, oneshot};
struct Tap { tx: mpsc::Sender<(HandoffEvent, u64)>, lost: Arc<AtomicU64> }
impl HandoffObserver for Tap {
    fn on_handoff(&self, ev: &HandoffEvent) {
        let t_us = now_us();
        if self.tx.try_send((ev.clone(), t_us)).is_err() { self.lost.fetch_add(1, Ordering::Relaxed); }
    }
}
pub struct Trace { stop: oneshot::Sender<()>, task: tokio::task::JoinHandle<std::io::Result<()>>, lost: Arc<AtomicU64> }
impl Trace {
    pub fn install(capacity: usize, logger: Arc<Mutex<JsonlLogger>>) -> anyhow::Result<Self> {
        anyhow::ensure!(capacity > 0, "handoff trace capacity must be positive");
        let (tx, mut rx) = mpsc::channel::<(HandoffEvent, u64)>(capacity);
        let lost = Arc::new(AtomicU64::new(0));
        moq_transport::handoff_trace::set_observer(Arc::new(Tap { tx, lost: lost.clone() }))
            .map_err(|_| anyhow::anyhow!("handoff observer already installed"))?;
        let (stop, mut stopped) = oneshot::channel();
        let task = tokio::spawn(async move {
            loop {
                tokio::select! {
                    _ = &mut stopped => { rx.close(); break; }
                    row = rx.recv() => match row {
                        Some((ev, time)) => logger.lock().unwrap().try_log_handoff(&ev, time)?,
                        None => return Ok(()),
                    }
                }
            }
            while let Some((ev, time)) = rx.recv().await { logger.lock().unwrap().try_log_handoff(&ev, time)?; }
            Ok(())
        });
        Ok(Self { stop, task, lost })
    }
    pub async fn shutdown(self) -> anyhow::Result<()> {
        let _ = self.stop.send(());
        let mut task = self.task;
        match tokio::time::timeout(std::time::Duration::from_secs(2), &mut task).await {
            Ok(result) => result??,
            Err(_) => { task.abort(); anyhow::bail!("handoff trace drain timed out"); }
        }
        anyhow::ensure!(self.lost.load(Ordering::Relaxed) == 0, "handoff trace lost records");
        Ok(())
    }
}
