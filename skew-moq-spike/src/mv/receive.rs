//! Capture at the application reader. Only a tick verifies and arms its
//! own marker here. No reader waits for a timer or writes to a log.
use super::{plan::Kind, until, viewer::TickPath};
use std::sync::Arc;
use crate::now_us;
use anyhow::{bail, Result};
use moq_transport::serve::{
    ServeError, SubgroupObjectReader, SubgroupReader, TrackReader, TrackReaderMode,
};
use tokio::{sync::{mpsc::Sender, watch}, task::JoinSet};

/// A session failure can stop intake earlier than the planned horizon.
#[derive(Clone)]
pub(super) struct Cutoff {
    pub meter: Option<Arc<super::rpath::meter::Meter>>,
    horizon: u64,
    cancel: watch::Receiver<bool>,
    #[cfg(test)]
    delay_drop: bool,
}

impl Cutoff {
    pub(super) fn new(horizon: u64) -> (watch::Sender<bool>, Self) {
        let (tx, cancel) = watch::channel(false);
        (tx, Self {
            meter:None, horizon, cancel,
            #[cfg(test)]
            delay_drop: false,
        })
    }

    pub(super) async fn reached(&mut self) {
        // Simulate a contended timer cancellation only in the E1 regression.
        #[cfg(test)]
        let _delay = self.delay_drop.then_some(()).map(|_| DelayDrop);
        tokio::select! {
            _ = until(self.horizon) => (),
            _ = self.cancel.wait_for(|stop| *stop) => (),
        }
    }
}

pub(super) struct Receipt {
    pub kind: Kind,
    pub group: u64,
    pub subgroup: u64,
    pub object: u64,
    pub first_byte_us: Option<u64>,
    pub last_byte_us: Option<u64>,
    pub bytes: usize,
    pub data: Vec<u8>,
    pub end_us: u64,
    pub partial: Option<String>,
}

/// A receipt and the separate outcome of waiting for object termination.
/// end_us is the completion stamp for a full receipt, or the failure stamp.
pub(super) struct Capture {
    pub receipt: Receipt,
    pub terminal: &'static str,
    pub final_us: Option<u64>,
}

impl std::ops::Deref for Capture {
    type Target = Receipt;
    fn deref(&self) -> &Receipt { &self.receipt }
}

impl Receipt {
    pub(super) fn new(kind: Kind, group: &SubgroupReader, object: u64) -> Self {
        Self {
            kind,
            group: group.group_id,
            subgroup: group.subgroup_id,
            object,
            first_byte_us: None,
            last_byte_us: None,
            bytes: 0,
            data: Vec::new(),
            end_us: 0,
            partial: None,
        }
    }

    pub(super) async fn capture(
        mut self, mut object: SubgroupObjectReader, max_bytes: usize,
        cutoff: &mut Cutoff, ticks: Option<&TickPath>,
    ) -> Capture {
        let meter=cutoff.meter.clone();
        self.data.reserve(object.size.min(max_bytes));
        let mut complete = false;
        let (terminal, final_us) = loop {
            // Sample inside the polled future, before select drops its losing
            // timer and watch wait. Their destructors can take locks.
            let (part, stamp, _reservation) = tokio::select! {
                biased;
                _ = cutoff.reached() => {
                    let guard=meter.as_ref().map(|m|m.reserve());
                    (None, now_us(),guard)
                },
                read = async {
                    use std::future::{poll_fn, Future};
                    let mut read=std::pin::pin!(object.read());
                    poll_fn(|cx|{
                        // A Pending poll releases immediately. A Ready poll
                        // retains the reservation through marker validation.
                        let guard=meter.as_ref().map(|m|m.reserve());
                        read.as_mut().poll(cx).map(|part|(Some(part),now_us(),guard))
                    }).await
                } => read,
            };
            if stamp >= cutoff.horizon || part.is_none() {
                if !complete {
                    self.end_us = stamp;
                    self.partial = Some(if stamp >= cutoff.horizon {
                        "read horizon".into()
                    } else {
                        "intake stopped".into()
                    });
                    if let Some(m)=&meter {m.finish(&self);}
                }
                break ("unconfirmed", None);
            }
            match part.unwrap() {
                Ok(Some(chunk)) => {
                    if chunk.is_empty() { continue; }
                    self.first_byte_us.get_or_insert(stamp);
                    self.last_byte_us = Some(stamp);
                    self.bytes += chunk.len();
                    let keep = chunk.len().min(max_bytes - self.data.len());
                    self.data.extend_from_slice(&chunk[..keep]);
                    if self.bytes == object.size {
                        self.end_us = stamp;
                        complete = true;
                        if let Some(m)=&meter {m.finish(&self);}
                        if let Some(path) = ticks {
                            path.arm(&self);
                        }
                    }
                }
                terminal => {
                    if !complete {
                        self.end_us = stamp;
                        self.partial = Some(match &terminal {
                            Err(error) => error.to_string(),
                            _ => "short or empty object".into(),
                        });
                        if let Some(m)=&meter {m.finish(&self);}
                    }
                    break (if terminal.is_err() { "reset" } else { "end" }, Some(stamp));
                }
            }
        };
        Capture { receipt: self, terminal, final_us }
    }
}

/// Retained-byte cap per object: one size per track (first step). The
/// stage-2a sink claims an exact per-key cap itself (sink.rs).
#[derive(Clone)]
pub(super) enum Caps {
    Uniform(usize),
}

impl Caps {
    pub(super) fn of(&self, _group: u64) -> usize {
        match self {
            Self::Uniform(max) => *max,
        }
    }
}

async fn read_group(
    kind: Kind,
    mut group: SubgroupReader,
    caps: Caps,
    mut cutoff: Cutoff,
    output: Sender<Capture>,
    ticks: Option<Arc<TickPath>>,
) -> Result<()> {
    loop {
        let next = tokio::select! {
            biased;
            _ = cutoff.reached() => return Ok(()),
            next = group.next() => next,
        };
        let receipt = match next {
            Ok(Some(object)) => {
                let max_bytes = caps.of(group.group_id);
                Receipt::new(kind, &group, object.object_id)
                    .capture(object, max_bytes, &mut cutoff, ticks.as_deref()).await
            }
            // Without an object, the stream guard owns the interruption.
            Ok(None) => return Ok(()),
            Err(error) => return Err(error.into()),
        };
        let partial = receipt.partial.is_some();
        // Never wait for a consumer. Capacity covers the entire planned run;
        // an overflow invalidates the viewer instead of silently losing a row.
        output.try_send(receipt)
            .map_err(|_| anyhow::anyhow!("receipt queue unavailable"))?;
        if partial {
            return Ok(());
        }
    }
}

#[cfg(test)]
pub(super) async fn read_track(
    kind: Kind, track: TrackReader, max_bytes: usize, stop_us: u64, output: Sender<Capture>,
) -> Result<()> {
    let (_cancel, cutoff) = Cutoff::new(stop_us);
    read_track_live(kind, track, max_bytes, cutoff, output, None).await
}

pub(super) async fn read_track_live(
    kind: Kind,
    track: TrackReader,
    max_bytes: usize,
    cutoff: Cutoff,
    output: Sender<Capture>,
    ticks: Option<Arc<TickPath>>,
) -> Result<()> {
    read_track_caps(kind, track, Caps::Uniform(max_bytes), cutoff, output, ticks).await
}

pub(super) async fn read_track_caps(
    kind: Kind,
    track: TrackReader,
    caps: Caps,
    mut cutoff: Cutoff,
    output: Sender<Capture>,
    ticks: Option<Arc<TickPath>>,
) -> Result<()> {
    let mode = tokio::select! {
        biased;
        _ = cutoff.reached() => return Ok(()),
        mode = track.mode() => mode?,
    };
    let TrackReaderMode::Subgroups(mut groups) = mode else {
        bail!("expected a subgroup track")
    };
    let mut tasks = JoinSet::new();
    let mut result: Result<()> = loop {
        tokio::select! {
            biased;
            _ = cutoff.reached() => break Ok(()),
            Some(result) = tasks.join_next(), if !tasks.is_empty() => {
                if let Err(err) = result.map_err(anyhow::Error::from).and_then(|r| r) {
                    break Err(err);
                }
            }
            next = groups.next() => match next {
                Ok(Some(group)) => {
                    tasks.spawn(read_group(kind, group, caps.clone(), cutoff.clone(), output.clone(), ticks.clone()));
                }
                Ok(None) | Err(ServeError::Done) => break Ok(()),
                Err(error) => break Err(error.into()),
            }
        }
    };
    while let Some(task) = tasks.join_next().await {
        result = result.and(task.map_err(anyhow::Error::from).and_then(|r| r));
    }
    result
}

#[cfg(test)]
struct DelayDrop;

#[cfg(test)]
impl Drop for DelayDrop {
    fn drop(&mut self) {
        std::thread::sleep(std::time::Duration::from_millis(35));
    }
}

#[tokio::test]
async fn delayed_cancellation_cannot_turn_a_completed_read_into_a_partial() {
    use moq_transport::{coding::TrackNamespace, serve::{Track, Subgroup}};
    let (track, mut reader) = Track::new(TrackNamespace::from_utf8_path("unit"), "tick").produce();
    let mut writers = track.subgroups().unwrap();
    let mut writer = writers.create(Subgroup { group_id: 0, subgroup_id: 0, priority: 0 }).unwrap();
    let TrackReaderMode::Subgroups(mut groups) = reader.mode().await.unwrap() else { panic!() };
    let mut group = groups.next().await.unwrap().unwrap();
    let mut data = writer.create(4, None).unwrap();
    data.write(bytes::Bytes::from_static(b"abcd")).unwrap();
    let object = group.next().await.unwrap().unwrap();
    let receipt = Receipt::new(Kind::Tick, &group, object.object_id);
    let horizon = now_us() + 20_000;
    let (_cancel, mut cutoff) = Cutoff::new(horizon);
    cutoff.delay_drop = true;
    let capture = receipt.capture(object, 4, &mut cutoff, None).await;
    assert!(now_us() >= horizon);
    assert_eq!(capture.bytes, 4);
    assert!(capture.partial.is_none());
    assert!(capture.end_us < horizon);
    assert_eq!(capture.last_byte_us, Some(capture.end_us));
    assert_eq!((capture.terminal, capture.final_us), ("unconfirmed", None));
}
