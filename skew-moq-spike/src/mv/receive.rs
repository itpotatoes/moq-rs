//! Capture at the application reader. Verification, file I/O, and marker
//! waits are deliberately absent from these tasks.
use super::{plan::Kind, until};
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

    async fn capture(&mut self, mut object: SubgroupObjectReader, max_bytes: usize, stop_us: u64) {
        self.data.reserve(object.size.min(max_bytes));
        loop {
            let part = tokio::select! {
                biased;
                _ = until(stop_us) => {
                    self.end_us = now_us();
                    self.partial = Some("read horizon".into());
                    return;
                }
                part = object.read() => part,
            };
            // A clean end, including exactly the announced bytes, is the full
            // read. A reset may follow a prefix, even on a single stream.
            let stamp = now_us();
            match part {
                Ok(Some(chunk)) => {
                    if !chunk.is_empty() {
                        self.first_byte_us.get_or_insert(stamp);
                        self.last_byte_us = Some(stamp);
                    }
                    self.bytes += chunk.len();
                    let keep = chunk.len().min(max_bytes - self.data.len());
                    self.data.extend_from_slice(&chunk[..keep]);
                }
                terminal => {
                    self.end_us = stamp;
                    self.partial = match terminal {
                        Err(error) => Some(error.to_string()),
                        _ if stamp >= stop_us => Some("read horizon".into()),
                        _ if self.bytes != object.size => Some("short object".into()),
                        _ => None,
                    };
                    return;
                }
            }
        }
    }
}

async fn read_group(
    kind: Kind,
    mut group: SubgroupReader,
    max_bytes: usize,
    stop_us: u64,
    output: Sender<Receipt>,
) -> Result<()> {
    loop {
        let next = tokio::select! {
            biased;
            _ = until(stop_us) => return Ok(()),
            next = group.next() => next,
        };
        let receipt = match next {
            Ok(Some(object)) => {
                let mut receipt = Receipt::new(kind, &group, object.object_id);
                receipt.capture(object, max_bytes, stop_us).await;
                receipt
            }
            Ok(None) if group.pos() > 0 => return Ok(()),
            ended => {
                let mut receipt = Receipt::new(kind, &group, group.pos() as u64);
                receipt.end_us = now_us();
                let reason = ended.err().map_or_else(|| "empty subgroup".into(), |e| e.to_string());
                receipt.partial = Some(reason);
                receipt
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

pub(super) async fn read_track(
    kind: Kind,
    track: TrackReader,
    max_bytes: usize,
    stop_us: u64,
    output: Sender<Receipt>,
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
                    tasks.spawn(read_group(kind, group, max_bytes, stop_us, output.clone()));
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
