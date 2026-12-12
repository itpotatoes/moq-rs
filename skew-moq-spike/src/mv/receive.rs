//! Capture at the application reader. Only a tick verifies and arms its
//! own marker here. No reader waits for a timer or writes to a log.
use super::{plan::Kind, until, viewer::TickPath};
use std::sync::Arc;
use crate::now_us;
use anyhow::{bail, Result};
use moq_transport::serve::{
    ServeError, SubgroupObjectReader, SubgroupReader, TrackReader, TrackReaderMode,
};
use tokio::{sync::mpsc::Sender, task::JoinSet};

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
    fn new(kind: Kind, group: &SubgroupReader, object: u64) -> Self {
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

    async fn capture(mut self, mut object: SubgroupObjectReader, max_bytes: usize, stop_us: u64, ticks: Option<&TickPath>) -> Capture {
        self.data.reserve(object.size.min(max_bytes));
        let mut complete = false;
        let (terminal, final_us) = loop {
            let part = tokio::select! {
                biased;
                _ = until(stop_us) => None,
                part = object.read() => Some(part),
            };
            let stamp = now_us();
            if stamp >= stop_us || part.is_none() {
                if !complete {
                    self.end_us = stamp;
                    self.partial = Some("read horizon".into());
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
                    }
                    break (if terminal.is_err() { "reset" } else { "end" }, Some(stamp));
                }
            }
        };
        Capture { receipt: self, terminal, final_us }
    }
}

async fn read_group(
    kind: Kind,
    mut group: SubgroupReader,
    max_bytes: usize,
    stop_us: u64,
    output: Sender<Capture>,
    ticks: Option<Arc<TickPath>>,
) -> Result<()> {
    loop {
        let next = tokio::select! {
            biased;
            _ = until(stop_us) => return Ok(()),
            next = group.next() => next,
        };
        let receipt = match next {
            Ok(Some(object)) => {
                Receipt::new(kind, &group, object.object_id).capture(object, max_bytes, stop_us, ticks.as_deref()).await
            }
            Ok(None) if group.pos() > 0 => return Ok(()),
            ended => {
                let mut receipt = Receipt::new(kind, &group, group.pos() as u64);
                receipt.end_us = now_us();
                let reason = ended.err().map_or_else(|| "empty subgroup".into(), |e| e.to_string());
                receipt.partial = Some(reason);
                Capture { receipt, terminal: "unconfirmed", final_us: None }
            }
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
    read_track_live(kind, track, max_bytes, stop_us, output, None).await
}

pub(super) async fn read_track_live(
    kind: Kind,
    track: TrackReader,
    max_bytes: usize,
    stop_us: u64,
    output: Sender<Capture>,
    ticks: Option<Arc<TickPath>>,
) -> Result<()> {
    let mode = tokio::select! {
        _ = until(stop_us) => return Ok(()),
        mode = track.mode() => mode?,
    };
    let TrackReaderMode::Subgroups(mut groups) = mode else {
        bail!("expected a subgroup track")
    };
    let mut tasks = JoinSet::new();
    let result = loop {
        tokio::select! {
            biased;
            _ = until(stop_us) => break Ok(()),
            Some(result) = tasks.join_next(), if !tasks.is_empty() => result??,
            next = groups.next() => match next {
                Ok(Some(group)) => {
                    tasks.spawn(read_group(kind, group, max_bytes, stop_us, output.clone(), ticks.clone()));
                }
                Ok(None) | Err(ServeError::Done) => break Ok(()),
                Err(error) => break Err(error),
            }
        }
    };
    while let Some(task) = tasks.join_next().await {
        task??;
    }
    Ok(result?)
}
