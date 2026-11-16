// Shared instrumentation for the MoQ B1 test bed — byte-identical to the
// Python `skew_logging.py` spec so `analyze_skew.py` consumes the JSONL
// unchanged.  Header "<BBHIQIQI" (32B LE), CLOCK_MONOTONIC µs clock, the snap
// pairing rule, the PC-tier / haptic-PCM workload loaders, and the JSONL logger.

use std::collections::{BTreeMap, HashMap, VecDeque};
use std::fs::File;
use std::io::{BufWriter, Write};
use std::path::Path;

use anyhow::Context;

pub mod cal_playout;
pub mod exp2_fsm;
pub mod exp2_playout;
pub mod exp2_recorder;
pub mod l2_alsa;
pub mod l2_haptic;
pub mod l2_output;
pub mod l2_pc;
pub mod l2_wayland;
pub mod phase;
pub mod receive_trace;
pub mod playout;
pub mod s3_controller;
pub mod s3_logging;
pub mod s3_producer;
pub mod s3_receiver;
pub mod s3np;
pub mod s3_sender;
pub mod s3_switch;

pub const HDR: usize = 32;
pub const VERSION: u8 = 1;
pub const TRACK_PC: u8 = 0;
pub const TRACK_HAPTIC: u8 = 1;
/// Historical v4 period. New v5 code must use `timestamp_us`/`deadline_ns`.
pub const HAPTIC_TICK_US: u64 = 10_000; // 100 Hz
/// Historical v4 fixed PCM slice. v5 uses `pcm_sample_bounds`.
pub const HAPTIC_SAMPLES_PER_TICK: usize = 80; // 8kHz * 10ms
pub const HAPTIC_TIER_FULL: u16 = 0;
pub const PC_RATE_HZ_V5: u64 = 30;
pub const HAPTIC_RATE_HZ_V5: u64 = 90;
pub const PCM_SAMPLE_RATE_HZ: u64 = 8_000;
pub const PCM_BYTES_PER_SAMPLE: usize = 2;
pub const DEFAULT_CHUNK_BYTES: usize = 178;
pub const CHUNK_HDR: usize = 20;
pub const CHUNK_VERSION: u8 = 1;
/// 종료 프로토콜 세대. meta의 `term_protocol`로 기록되어, 분석기가 TX/RX
/// shutdown 정확히 1개를 무조건 요구하는 근거가 된다. 프로토콜 의미가
/// 바뀌면 올린다(1 = shutdown 레코드 각 1개 + exit_code/ending 기록).
pub const TERM_PROTOCOL_V: u32 = 1;
pub const WARMUP_SEQ_FLAG: u32 = 1 << 31;
pub const WARMUP_SEQ_MASK: u32 = WARMUP_SEQ_FLAG - 1;

/// REQUEST_ERROR code the S3 sender uses for exactly one condition:
/// **this run has ended on the sender side, so no new subscription can ever be
/// served.**
///
/// Two sites produce it, and they are the same contract:
///   * `s3_sender.rs` `run_namespace_inner` — the registry reports
///     `current_routes_completed()`, i.e. the current routes finished
///     producing;
///   * `s3_sender.rs` `drain_children_with` — the namespace is draining after
///     the run end. That drain is reached ONLY from `LoopExit::Drained` (the
///     stop watch fired) and `LoopExit::StateDropped` (the namespace watch
///     peer is gone); every error exit goes to `abandon_children`, which
///     accepts no subscription at all. So reaching the drain already means the
///     run is over.
///
/// It is NOT a claim that the run SUCCEEDED. The sender's own verdict and exit
/// code decide that; this code says only that the subscription arrived too
/// late to ever be served.
///
/// Why a dedicated code and not `DoesNotExist` (0x10): 0x10 is what the sender
/// still answers for an unsupported S3 track name (`role_for_track` refusal),
/// for an invalid route allocation, and what moq-transport's publisher raises
/// for a plain "track not found". Those are real faults and must keep failing
/// the run. Time cannot separate them either: the sender finishes at its last
/// slot (measured: PC `producer_finished` ~31 ms and haptic ~8 ms *before* the
/// receiver's window end), so a legitimate run-ended refusal is routinely
/// observed before the receiver's `t0 + duration`. Only a typed signal is
/// sound.
///
/// Wire round trip (both directions verified against the shared crate):
///   * send — `moq-transport/src/session/subscribed.rs` `request_error_code`
///     passes `ServeError::Closed(code)` through unchanged, so REQUEST_ERROR
///     carries exactly this number;
///   * receive — `moq-transport/src/session/subscriber.rs`
///     `recv_request_error` turns any REQUEST_ERROR for an active SUBSCRIBE
///     back into `ServeError::Closed(msg.error_code)`.
///
/// Value choice: 0x5343 is ASCII `"SC"` and is deliberately outside
/// moq-transport's `RequestErrorCode` registry, which currently holds 0x0,
/// 0x1, 0x2, 0x3, 0x4, 0x5, 0x10, 0x11, 0x12, 0x19, 0x20, 0x30 and 0x32
/// (`moq-transport/src/message/request_error.rs`). It is therefore
/// unambiguous: no other peer or code path in this workspace produces it.
/// `run_ended_code_is_outside_the_request_error_registry` keeps that true.
///
/// The `ServeError::Closed` variant carries no reason string, so the wire
/// ReasonPhrase becomes moq-transport's own `"closed, code=21315"`. The human
/// text stays local (a `tracing::warn!` in `s3_sender::run_ended_refusal`) —
/// the code, not the text, is the contract.
pub const S3_RUN_ENDED_REQUEST_ERROR_CODE: u64 = 0x5343;

pub fn warmup_seq(index: u64) -> anyhow::Result<u32> {
    let index = u32::try_from(index).context("warmup sequence exceeds u32")?;
    anyhow::ensure!(
        index <= WARMUP_SEQ_MASK,
        "warmup sequence uses the reserved flag bit"
    );
    Ok(WARMUP_SEQ_FLAG | index)
}

pub fn is_warmup_seq(seq: u32) -> bool {
    seq & WARMUP_SEQ_FLAG != 0
}

pub fn track_name(track_id: u8) -> &'static str {
    match track_id {
        TRACK_PC => "pc",
        TRACK_HAPTIC => "haptic",
        _ => "unknown",
    }
}

/// System CLOCK_MONOTONIC in µs — matches Python `time.monotonic_ns() // 1000`.
/// System-wide (identical across network namespaces on one kernel), so the
/// one-way delay D = t_recv − t_gen is valid across the tx/rx processes.
pub fn now_us() -> u64 {
    let mut ts = libc::timespec {
        tv_sec: 0,
        tv_nsec: 0,
    };
    unsafe {
        libc::clock_gettime(libc::CLOCK_MONOTONIC, &mut ts);
    }
    (ts.tv_sec as u64) * 1_000_000 + (ts.tv_nsec as u64) / 1000
}

/// PC frame index -> pts(µs). Integer math, drift-free (== skew_logging).
pub fn frame_pts_us(frame_idx: u64, fps: u64) -> u64 {
    frame_idx * 1_000_000 / fps
}

/// Snap rule: haptic tick index that frame `k` belongs to = pts_k // 10ms.
pub fn snap_tick(frame_idx: u64, fps: u64) -> u64 {
    frame_pts_us(frame_idx, fps) / HAPTIC_TICK_US
}

/// v5 rational PTS: floor(index * 1e6 / rate). The u128 intermediate avoids
/// overflow during long-running tests.
pub fn timestamp_us(index: u64, rate_hz: u64) -> u64 {
    assert!(rate_hz > 0, "rate_hz must be positive");
    ((index as u128 * 1_000_000u128) / rate_hz as u128) as u64
}

/// v5 absolute monotonic deadline offset: floor(index * 1e9 / rate).
pub fn deadline_ns(index: u64, rate_hz: u64) -> u64 {
    assert!(rate_hz > 0, "rate_hz must be positive");
    ((index as u128 * 1_000_000_000u128) / rate_hz as u128) as u64
}

pub fn validate_v5_rates(pc_rate_hz: u64, haptic_rate_hz: u64) -> anyhow::Result<u64> {
    anyhow::ensure!(pc_rate_hz > 0, "pc_rate_hz must be positive");
    anyhow::ensure!(haptic_rate_hz > 0, "haptic_rate_hz must be positive");
    anyhow::ensure!(
        haptic_rate_hz % pc_rate_hz == 0,
        "haptic_rate_hz must be an integer multiple of pc_rate_hz"
    );
    let ratio = haptic_rate_hz / pc_rate_hz;
    anyhow::ensure!(ratio == 3, "v5 requires exact PC:haptic rate ratio 1:3");
    Ok(ratio)
}

pub fn anchor_tick(frame_idx: u64, pc_rate_hz: u64, haptic_rate_hz: u64) -> anyhow::Result<u64> {
    Ok(frame_idx * validate_v5_rates(pc_rate_hz, haptic_rate_hz)?)
}

pub fn nearest_tolerance_us(haptic_rate_hz: u64) -> u64 {
    assert!(haptic_rate_hz > 0, "haptic_rate_hz must be positive");
    (1_000_000 + 2 * haptic_rate_hz - 1) / (2 * haptic_rate_hz)
}

pub fn pcm_sample_bounds(tick_idx: u64, sample_rate_hz: u64, haptic_rate_hz: u64) -> (u64, u64) {
    assert!(sample_rate_hz > 0 && haptic_rate_hz > 0);
    (
        ((tick_idx as u128 * sample_rate_hz as u128) / haptic_rate_hz as u128) as u64,
        (((tick_idx + 1) as u128 * sample_rate_hz as u128) / haptic_rate_hz as u128) as u64,
    )
}

/// Copy one rational-rate tick from cyclic PCM without changing the source
/// timebase. The source must contain whole 16-bit samples.
pub fn pcm_tick_payload(
    pcm: &[u8],
    tick_idx: u64,
    sample_rate_hz: u64,
    haptic_rate_hz: u64,
) -> anyhow::Result<Vec<u8>> {
    anyhow::ensure!(
        !pcm.is_empty() && pcm.len() % PCM_BYTES_PER_SAMPLE == 0,
        "PCM must contain whole 16-bit samples"
    );
    let total_samples = pcm.len() / PCM_BYTES_PER_SAMPLE;
    let (start, end) = pcm_sample_bounds(tick_idx, sample_rate_hz, haptic_rate_hz);
    let mut out = Vec::with_capacity((end - start) as usize * PCM_BYTES_PER_SAMPLE);
    for absolute in start..end {
        let sample = absolute as usize % total_samples;
        let off = sample * PCM_BYTES_PER_SAMPLE;
        out.extend_from_slice(&pcm[off..off + PCM_BYTES_PER_SAMPLE]);
    }
    Ok(out)
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, clap::ValueEnum)]
pub enum PayloadMode {
    #[value(name = "frame")]
    Frame,
    #[value(name = "equal_chunk", alias = "equal-chunk")]
    EqualChunk,
}

impl PayloadMode {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Frame => "frame",
            Self::EqualChunk => "equal_chunk",
        }
    }
}

/// PC payload encoding axis of the 4-arm re-run. Orthogonal to `PayloadMode`,
/// which is wire segmentation. The transport carries either as opaque bytes;
/// this only records which dataset tier the frames came from.
#[derive(Debug, Clone, Copy, PartialEq, Eq, clap::ValueEnum)]
pub enum Representation {
    #[value(name = "bin")]
    Bin,
    #[value(name = "draco")]
    Draco,
}

/// Forwarding structure of the arm, recorded in log schema 4
/// (md/20260813_실험1_6팔_토폴로지축_설계개정.md §8.2).
///
/// `Direct` = zero forwarding elements on the shaped path (`W`, `Md`),
/// `Relay` = one (`M`). Required with no default at every writer: a silently
/// defaulted topology would label an `Md` run as `M`, and `Md − M` is exactly
/// the contrast this batch is built to measure. Readers never infer it.
#[derive(Debug, Clone, Copy, PartialEq, Eq, clap::ValueEnum)]
pub enum Topology {
    #[value(name = "direct")]
    Direct,
    #[value(name = "relay")]
    Relay,
}

impl Topology {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Direct => "direct",
            Self::Relay => "relay",
        }
    }
}

impl Representation {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Bin => "bin",
            Self::Draco => "draco",
        }
    }

    /// Frame-file extension the tier directory must hold. A mismatch means the
    /// declared representation does not describe the bytes actually sent.
    pub fn frame_extension(self) -> &'static str {
        match self {
            Self::Bin => "bin",
            Self::Draco => "drc",
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ChunkEnvelope {
    pub version: u8,
    pub flags: u8,
    pub reserved: u16,
    pub logical_id: u32,
    pub chunk_idx: u32,
    pub chunk_total: u32,
    pub valid_bytes: u32,
}

impl ChunkEnvelope {
    pub fn pack(self) -> anyhow::Result<[u8; CHUNK_HDR]> {
        anyhow::ensure!(self.version == CHUNK_VERSION, "unsupported chunk version");
        anyhow::ensure!(
            self.flags == 0 && self.reserved == 0,
            "unsupported chunk flags"
        );
        anyhow::ensure!(self.chunk_total > 0, "chunk_total must be positive");
        anyhow::ensure!(self.chunk_idx < self.chunk_total, "chunk_idx out of range");
        let mut b = [0u8; CHUNK_HDR];
        b[0] = self.version;
        b[1] = self.flags;
        b[2..4].copy_from_slice(&self.reserved.to_le_bytes());
        b[4..8].copy_from_slice(&self.logical_id.to_le_bytes());
        b[8..12].copy_from_slice(&self.chunk_idx.to_le_bytes());
        b[12..16].copy_from_slice(&self.chunk_total.to_le_bytes());
        b[16..20].copy_from_slice(&self.valid_bytes.to_le_bytes());
        Ok(b)
    }

    pub fn unpack(buf: &[u8]) -> anyhow::Result<Self> {
        anyhow::ensure!(
            buf.len() >= CHUNK_HDR,
            "chunk envelope is shorter than {CHUNK_HDR}B"
        );
        let out = Self {
            version: buf[0],
            flags: buf[1],
            reserved: u16::from_le_bytes(buf[2..4].try_into().unwrap()),
            logical_id: u32::from_le_bytes(buf[4..8].try_into().unwrap()),
            chunk_idx: u32::from_le_bytes(buf[8..12].try_into().unwrap()),
            chunk_total: u32::from_le_bytes(buf[12..16].try_into().unwrap()),
            valid_bytes: u32::from_le_bytes(buf[16..20].try_into().unwrap()),
        };
        anyhow::ensure!(out.version == CHUNK_VERSION, "unsupported chunk version");
        anyhow::ensure!(
            out.flags == 0 && out.reserved == 0,
            "unsupported chunk flags"
        );
        anyhow::ensure!(out.chunk_total > 0, "chunk_total must be positive");
        anyhow::ensure!(out.chunk_idx < out.chunk_total, "chunk_idx out of range");
        Ok(out)
    }
}

/// Build fixed-size v5 object payloads (20B envelope + padded chunk).
pub fn equal_chunks(
    payload: &[u8],
    logical_id: u32,
    chunk_bytes: usize,
) -> anyhow::Result<Vec<Vec<u8>>> {
    anyhow::ensure!(chunk_bytes > 0, "chunk_bytes must be positive");
    let total = payload.len().div_ceil(chunk_bytes).max(1);
    anyhow::ensure!(total <= u32::MAX as usize, "too many chunks");
    let mut out = Vec::with_capacity(total);
    for idx in 0..total {
        let start = idx * chunk_bytes;
        let end = (start + chunk_bytes).min(payload.len());
        let part = &payload[start..end];
        let env = ChunkEnvelope {
            version: CHUNK_VERSION,
            flags: 0,
            reserved: 0,
            logical_id,
            chunk_idx: idx as u32,
            chunk_total: total as u32,
            valid_bytes: part.len() as u32,
        };
        let mut object = Vec::with_capacity(CHUNK_HDR + chunk_bytes);
        object.extend_from_slice(&env.pack()?);
        object.extend_from_slice(part);
        object.resize(CHUNK_HDR + chunk_bytes, 0);
        out.push(object);
    }
    Ok(out)
}

/// Pack the 32B header: version, track_id, tier, seq, pts_us, event_id,
/// gen_ts_us, payload_len (little-endian, no padding).
pub fn pack_header(
    track_id: u8,
    tier: u16,
    seq: u32,
    pts_us: u64,
    event_id: u32,
    gen_ts_us: u64,
    payload_len: u32,
) -> [u8; HDR] {
    let mut b = [0u8; HDR];
    b[0] = VERSION;
    b[1] = track_id;
    b[2..4].copy_from_slice(&tier.to_le_bytes());
    b[4..8].copy_from_slice(&seq.to_le_bytes());
    b[8..16].copy_from_slice(&pts_us.to_le_bytes());
    b[16..20].copy_from_slice(&event_id.to_le_bytes());
    b[20..28].copy_from_slice(&gen_ts_us.to_le_bytes());
    b[28..32].copy_from_slice(&payload_len.to_le_bytes());
    b
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Header {
    pub version: u8,
    pub track_id: u8,
    pub tier: u16,
    pub seq: u32,
    pub pts_us: u64,
    pub event_id: u32,
    pub gen_ts_us: u64,
    pub payload_len: u32,
}

#[derive(Debug, Clone, Default)]
pub struct ReassemblyStats {
    pub chunks_received: u64,
    pub frames_completed: u64,
    pub incomplete_frames: u64,
    pub duplicate_chunks: u64,
    pub invalid_chunks: u64,
    pub peak_frames: usize,
    pub peak_bytes: usize,
}

#[derive(Debug)]
struct PendingLogical {
    header: Header,
    chunk_total: u32,
    last_us: u64,
    chunks: BTreeMap<u32, Vec<u8>>,
    stored_bytes: usize,
}

#[derive(Debug)]
pub struct CompletedLogical {
    pub header: Header,
    pub payload: Vec<u8>,
}

/// Bounded equal-chunk reassembler. Capacity eviction and FIN disposal are
/// counted as incomplete logical frames rather than silently forgotten.
pub struct LogicalReassembler {
    chunk_bytes: usize,
    max_pending_frames: usize,
    max_pending_bytes: usize,
    max_age_us: u64,
    pending: HashMap<(u8, u32), PendingLogical>,
    insertion_order: VecDeque<(u8, u32)>,
    pending_bytes: usize,
    pub stats: ReassemblyStats,
}

impl LogicalReassembler {
    pub fn new(
        chunk_bytes: usize,
        max_pending_frames: usize,
        max_pending_bytes: usize,
        max_age_us: u64,
    ) -> anyhow::Result<Self> {
        anyhow::ensure!(chunk_bytes > 0, "chunk_bytes must be positive");
        anyhow::ensure!(
            max_pending_frames > 0,
            "max_pending_frames must be positive"
        );
        anyhow::ensure!(max_pending_bytes > 0, "max_pending_bytes must be positive");
        anyhow::ensure!(max_age_us > 0, "max_age_us must be positive");
        Ok(Self {
            chunk_bytes,
            max_pending_frames,
            max_pending_bytes,
            max_age_us,
            pending: HashMap::new(),
            insertion_order: VecDeque::new(),
            pending_bytes: 0,
            stats: ReassemblyStats::default(),
        })
    }

    fn remove_incomplete(&mut self, key: &(u8, u32)) {
        if let Some(pending) = self.pending.remove(key) {
            self.pending_bytes = self.pending_bytes.saturating_sub(pending.stored_bytes);
            self.stats.incomplete_frames += 1;
        }
        self.insertion_order.retain(|candidate| candidate != key);
    }

    fn evict_oldest(&mut self) -> bool {
        while let Some(key) = self.insertion_order.pop_front() {
            if self.pending.contains_key(&key) {
                self.remove_incomplete(&key);
                return true;
            }
        }
        false
    }

    pub fn dispose_stale(&mut self, now_us: u64) {
        let stale: Vec<_> = self
            .pending
            .iter()
            .filter_map(|(key, p)| {
                (now_us.saturating_sub(p.last_us) > self.max_age_us).then_some(*key)
            })
            .collect();
        for key in stale {
            self.remove_incomplete(&key);
        }
    }

    fn reject<T>(&mut self, message: &str) -> anyhow::Result<T> {
        self.stats.invalid_chunks += 1;
        anyhow::bail!("{message}")
    }

    pub fn feed(
        &mut self,
        header: Header,
        object_payload: &[u8],
        now_us: u64,
    ) -> anyhow::Result<Option<CompletedLogical>> {
        self.stats.chunks_received += 1;
        let env = match ChunkEnvelope::unpack(object_payload) {
            Ok(v) => v,
            Err(e) => {
                self.stats.invalid_chunks += 1;
                return Err(e);
            }
        };
        if object_payload.len() != CHUNK_HDR + self.chunk_bytes {
            return self.reject("chunk object payload length mismatch");
        }
        if env.valid_bytes as usize > self.chunk_bytes {
            return self.reject("valid_bytes exceeds chunk_bytes");
        }
        if header.seq != env.logical_id {
            return self.reject("base header seq/logical_id mismatch");
        }
        self.dispose_stale(now_us);
        let key = (header.track_id, env.logical_id);
        if let Some(p) = self.pending.get(&key) {
            let same = p.chunk_total == env.chunk_total
                && p.header.version == header.version
                && p.header.track_id == header.track_id
                && p.header.tier == header.tier
                && p.header.seq == header.seq
                && p.header.pts_us == header.pts_us
                && p.header.event_id == header.event_id
                && p.header.gen_ts_us == header.gen_ts_us;
            if !same {
                return self.reject("inconsistent logical-frame header or chunk_total");
            }
            if p.chunks.contains_key(&env.chunk_idx) {
                self.stats.duplicate_chunks += 1;
                return Ok(None);
            }
        } else {
            let incoming = env.valid_bytes as usize;
            if incoming > self.max_pending_bytes {
                return self.reject("single chunk exceeds reassembly byte bound");
            }
            while self.pending.len() >= self.max_pending_frames
                || self.pending_bytes + incoming > self.max_pending_bytes
            {
                if !self.evict_oldest() {
                    return self.reject("could not enforce reassembly bounds");
                }
            }
            self.pending.insert(
                key,
                PendingLogical {
                    header,
                    chunk_total: env.chunk_total,
                    last_us: now_us,
                    chunks: BTreeMap::new(),
                    stored_bytes: 0,
                },
            );
            self.insertion_order.push_back(key);
        }

        let valid = env.valid_bytes as usize;
        if self.pending_bytes + valid > self.max_pending_bytes {
            self.remove_incomplete(&key);
            return self.reject("logical frame exceeds reassembly byte bound");
        }
        let data = object_payload[CHUNK_HDR..CHUNK_HDR + valid].to_vec();
        let complete = {
            let pending = self.pending.get_mut(&key).expect("inserted above");
            pending.chunks.insert(env.chunk_idx, data);
            pending.stored_bytes += valid;
            pending.last_us = now_us;
            pending.chunks.len() == pending.chunk_total as usize
        };
        self.pending_bytes += valid;
        self.stats.peak_frames = self.stats.peak_frames.max(self.pending.len());
        self.stats.peak_bytes = self.stats.peak_bytes.max(self.pending_bytes);
        if !complete {
            return Ok(None);
        }

        let pending = self.pending.remove(&key).expect("complete pending frame");
        self.insertion_order.retain(|candidate| candidate != &key);
        self.pending_bytes = self.pending_bytes.saturating_sub(pending.stored_bytes);
        let mut payload = Vec::with_capacity(pending.stored_bytes);
        for idx in 0..pending.chunk_total {
            let Some(part) = pending.chunks.get(&idx) else {
                return self.reject("complete count but missing chunk index");
            };
            payload.extend_from_slice(part);
        }
        let mut logical_header = pending.header;
        logical_header.payload_len = payload.len() as u32;
        self.stats.frames_completed += 1;
        Ok(Some(CompletedLogical {
            header: logical_header,
            payload,
        }))
    }

    pub fn finish(&mut self) -> usize {
        let remaining = self.pending.len();
        let keys: Vec<_> = self.pending.keys().copied().collect();
        for key in keys {
            self.remove_incomplete(&key);
        }
        remaining
    }

    pub fn pending_frames(&self) -> usize {
        self.pending.len()
    }

    pub fn pending_bytes(&self) -> usize {
        self.pending_bytes
    }
}

#[derive(Debug, Clone, Copy, Default)]
pub struct PeriodStats {
    count: u64,
    first_us: u64,
    last_us: u64,
    previous_us: u64,
    intervals: u64,
    mean_us: f64,
    m2_us: f64,
}

impl PeriodStats {
    pub fn observe(&mut self, value_us: u64) {
        if self.count == 0 {
            self.first_us = value_us;
        } else {
            let interval = value_us.saturating_sub(self.previous_us) as f64;
            self.intervals += 1;
            let delta = interval - self.mean_us;
            self.mean_us += delta / self.intervals as f64;
            self.m2_us += delta * (interval - self.mean_us);
        }
        self.count += 1;
        self.previous_us = value_us;
        self.last_us = value_us;
    }

    pub fn count(&self) -> u64 {
        self.count
    }

    pub fn achieved_rate_hz(&self) -> f64 {
        if self.count < 2 || self.last_us <= self.first_us {
            return f64::NAN;
        }
        (self.count - 1) as f64 * 1_000_000.0 / (self.last_us - self.first_us) as f64
    }

    pub fn mean_ms(&self) -> f64 {
        if self.intervals == 0 {
            f64::NAN
        } else {
            self.mean_us / 1_000.0
        }
    }

    pub fn std_ms(&self) -> f64 {
        if self.intervals == 0 {
            f64::NAN
        } else {
            (self.m2_us / self.intervals as f64).sqrt() / 1_000.0
        }
    }
}

pub fn unpack_header(buf: &[u8]) -> Option<Header> {
    if buf.len() < HDR {
        return None;
    }
    Some(Header {
        version: buf[0],
        track_id: buf[1],
        tier: u16::from_le_bytes(buf[2..4].try_into().unwrap()),
        seq: u32::from_le_bytes(buf[4..8].try_into().unwrap()),
        pts_us: u64::from_le_bytes(buf[8..16].try_into().unwrap()),
        event_id: u32::from_le_bytes(buf[16..20].try_into().unwrap()),
        gen_ts_us: u64::from_le_bytes(buf[20..28].try_into().unwrap()),
        payload_len: u32::from_le_bytes(buf[28..32].try_into().unwrap()),
    })
}

// ---- Workload loaders ----

/// Load PC frame payloads: every *.bin (or *.drc) in `dir`, sorted by name.
/// Payload is opaque to transport — uncompressed 8B/point .bin or Draco .drc.
pub fn load_frames(dir: &str) -> anyhow::Result<Vec<Vec<u8>>> {
    let mut paths: Vec<_> = std::fs::read_dir(dir)?
        .filter_map(|e| e.ok().map(|e| e.path()))
        .filter(|p| {
            p.extension()
                .map(|x| x == "bin" || x == "drc")
                .unwrap_or(false)
        })
        .collect();
    paths.sort();
    if paths.is_empty() {
        anyhow::bail!("no *.bin/*.drc frames in {dir}");
    }
    let frames = paths
        .iter()
        .map(std::fs::read)
        .collect::<Result<Vec<_>, _>>()?;
    Ok(frames)
}

/// `load_frames` plus a hard-assert that the tier directory actually holds the
/// declared representation. The payload is opaque on the wire, so a bin tier
/// loaded under `--representation draco` would be mislabelled with no other
/// observable symptom.
pub fn load_frames_checked(
    dir: &str,
    representation: Representation,
) -> anyhow::Result<Vec<Vec<u8>>> {
    let want = representation.frame_extension();
    let mut wrong = 0usize;
    for entry in std::fs::read_dir(dir)? {
        let path = entry?.path();
        match path.extension().and_then(|x| x.to_str()) {
            Some("bin") | Some("drc") => {
                if path.extension().and_then(|x| x.to_str()) != Some(want) {
                    wrong += 1;
                }
            }
            _ => {}
        }
    }
    if wrong > 0 {
        anyhow::bail!(
            "representation={} expects *.{want} frames but {dir} holds {wrong} frame(s) \
             with the other extension",
            representation.as_str()
        );
    }
    load_frames(dir)
}

/// Read raw PCM bytes from a WAV file, asserting 8kHz / mono / 16-bit.
pub fn load_haptic_pcm(path: &str) -> anyhow::Result<Vec<u8>> {
    let bytes = std::fs::read(path)?;
    anyhow::ensure!(
        bytes.len() > 44 && &bytes[0..4] == b"RIFF" && &bytes[8..12] == b"WAVE",
        "not a WAV: {path}"
    );
    // Walk sub-chunks: [id:4][size:4][data:size], starting at offset 12.
    let mut off = 12usize;
    let mut fmt_ok = false;
    while off + 8 <= bytes.len() {
        let id = &bytes[off..off + 4];
        let size = u32::from_le_bytes(bytes[off + 4..off + 8].try_into().unwrap()) as usize;
        let body = off + 8;
        if id == b"fmt " && body + 16 <= bytes.len() {
            let channels = u16::from_le_bytes(bytes[body + 2..body + 4].try_into().unwrap());
            let rate = u32::from_le_bytes(bytes[body + 4..body + 8].try_into().unwrap());
            let bits = u16::from_le_bytes(bytes[body + 14..body + 16].try_into().unwrap());
            anyhow::ensure!(
                rate == 8000 && channels == 1 && bits == 16,
                "haptic WAV must be 8kHz/mono/16bit (got {rate}Hz/{channels}ch/{bits}bit)"
            );
            fmt_ok = true;
        }
        if id == b"data" {
            anyhow::ensure!(fmt_ok, "WAV data before fmt");
            let end = (body + size).min(bytes.len());
            return Ok(bytes[body..end].to_vec());
        }
        off = body + size + (size & 1); // chunks are word-aligned
    }
    anyhow::bail!("no data chunk in WAV: {path}")
}

// ---- JSONL logger (matches skew_logging.JsonlLogger / make_meta) ----

pub struct JsonlLogger {
    w: BufWriter<File>,
}

/// The one log generation this writer produces. Not a `V5Meta` field: a
/// caller-supplied version could emit a schema the analyzer rejects (or, worse,
/// a schema-3 line carrying `topology`), and no writer has a legitimate reason
/// to pick a different one. Mirrors `skew_logging.LOG_SCHEMA_VERSION_V5` and
/// `scripts.phase1_v5_config.WRITER_LOG_SCHEMA_VERSION`.
pub const LOG_SCHEMA_VERSION_V5: u32 = 5;

/// Not `Copy`: `S3npMeta` owns the replayed schedule's provenance strings, and
/// every construction site builds this inline and passes it once.
#[derive(Debug, Clone)]
pub struct V5Meta {
    pub payload_mode: PayloadMode,
    pub representation: Representation,
    /// Log schema 4. Emitted between `representation` and `chunk_bytes`, the
    /// same position `skew_logging.make_meta_v5` writes it at.
    pub topology: Topology,
    pub chunk_bytes: usize,
    /// Stage-5 cause-separation queue policy (`separate` | `shared_fifo`).
    /// `None` keeps the historical meta line byte-identical (S3 logging and
    /// older fixtures); the static sender/receiver always record it so a
    /// consumer can rely on the key in both modes.
    pub queue_policy: Option<&'static str>,
    /// Plan 단계 9 tier-trajectory REPLAY arms (`s3np`, `s3r`). `None` on every
    /// other arm keeps the meta line byte-identical; `Some` is what lets
    /// accounting prove which replay arm ran and which registered S3 run it
    /// replayed.
    pub replay: Option<TierReplayMeta>,
}

/// Replay-arm attestation carried on BOTH endpoints' `role:"meta"` row.
///
/// Two things must be provable from either log alone: **which arm ran**, and
/// **which registered S3 run's trajectory was replayed**. The schedule digest
/// plus the source run id and source-log digests tie the run to the S3 run of
/// its block; the release rule — recorded under an arm-specific KEY — separates
/// `s3np` (pairing-free, two rule variants) from `s3r` (pair-preserving common
/// timeline) and both from closed-loop `s3`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TierReplayMeta {
    /// SHA-256 of the replayed tier-schedule document, as raw bytes;
    /// hex-formatted once, at write time.
    pub tier_schedule_sha256: [u8; 32],
    /// `generation` recorded in that document.
    pub tier_schedule_generation: String,
    /// `run_id` of the S3 run the schedule was extracted from.
    pub tier_schedule_source_run_id: String,
    /// The source S3 run's TX/RX log digests, copied from the document so an
    /// analysis holding only the s3np log can still name its source evidence.
    pub tier_schedule_source_tx_sha256: String,
    pub tier_schedule_source_rx_sha256: String,
    /// Number of entries in that schedule, including the offset-0 initial state.
    pub tier_schedule_switches: usize,
    /// Meta key for `release_rule`: `s3np::S3NP_RELEASE_RULE_KEY` or
    /// `s3np::S3R_RELEASE_RULE_KEY`. Arm-specific so a metadata row cannot be
    /// read as the other replay arm.
    pub release_rule_key: &'static str,
    /// `s3np::ReleaseRule::as_str()` or `s3np::S3R_RELEASE_RULE`. Recorded on
    /// both endpoints: the receiver applies it, the sender echoes it so a
    /// single-log audit cannot confuse the arms or the s3np rule variants.
    pub release_rule: &'static str,
    /// The fixed playout offset, emitted here only when no S1 common-timeline
    /// block is present — i.e. always on the sender, and on the `s3np` receiver.
    /// The `s3r` receiver runs the S1 scheduler, whose own block already records
    /// `d_play_us`, so emitting it here too would put a DUPLICATE key on the
    /// meta line.
    pub d_play_us: Option<u64>,
    /// Release parameters of the pairing-free scheduler. `None` on the sender
    /// (which schedules nothing) and on the `s3r` receiver (whose S1 block
    /// records the same parameters under the same names).
    pub release: Option<ReplayReleaseMeta>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ReplayReleaseMeta {
    /// `s3np::ReleaseRule::playout_clock()`.
    pub playout_clock: &'static str,
    pub late_tolerance_us: u64,
    pub late_policy: &'static str,
    pub max_objects_per_track: usize,
    pub max_span_us: u64,
}

fn hex32(bytes: &[u8; 32]) -> String {
    let mut out = String::with_capacity(64);
    for byte in bytes {
        out.push_str(&format!("{byte:02x}"));
    }
    out
}

fn replay_meta_fields(meta: &TierReplayMeta) -> String {
    let release = match meta.release {
        Some(release) => format!(
            ",\"playout_clock\":\"{}\",\"late_tolerance_us\":{},\"late_policy\":\"{}\",\"buffer_max_objects_per_track\":{},\"buffer_max_span_us\":{}",
            esc(release.playout_clock),
            release.late_tolerance_us,
            esc(release.late_policy),
            release.max_objects_per_track,
            release.max_span_us,
        ),
        None => String::new(),
    };
    let d_play = match meta.d_play_us {
        Some(value) => format!(",\"d_play_us\":{value}"),
        None => String::new(),
    };
    format!(
        ",\"{}\":\"{}\",\"tier_schedule_sha256\":\"{}\",\"tier_schedule_generation\":\"{}\",\"tier_schedule_source_run_id\":\"{}\",\"tier_schedule_source_tx_sha256\":\"{}\",\"tier_schedule_source_rx_sha256\":\"{}\",\"tier_schedule_switches\":{}{}{}",
        esc(meta.release_rule_key),
        esc(meta.release_rule),
        hex32(&meta.tier_schedule_sha256),
        esc(&meta.tier_schedule_generation),
        esc(&meta.tier_schedule_source_run_id),
        esc(&meta.tier_schedule_source_tx_sha256),
        esc(&meta.tier_schedule_source_rx_sha256),
        meta.tier_schedule_switches,
        d_play,
        release,
    )
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Phase4TransportMeta {
    pub arm: &'static str,
    pub pc_subgroup_mapping: &'static str,
    pub pc_publisher_priority: u8,
    pub haptic_publisher_priority: u8,
    pub publisher_priority_profile: &'static str,
    pub data_priority_mapping: &'static str,
    pub pc_delivery_timeout_ms: Option<u64>,
}

fn esc(s: &str) -> String {
    s.replace('\\', "\\\\").replace('"', "\\\"")
}

/// `t_due` field of a release/drop row: the SCHEDULED release instant, on the
/// receiver monotonic clock.
///
/// Stage-9 decision 9-6 defines the L1-R success condition as "released on
/// time": `lateness = t_release - t_due <= late tolerance`, not dropped. The
/// analyzer must read this from the row instead of reconstructing it from
/// metadata, because the epoch that anchors it is a measured receiver event, not
/// a configured value.
///
/// `null` means the object never had a deadline — a drop emitted while no
/// timeline existed (startup timeout, shutdown before epoch, or a buffer bound
/// hit in the same ingress batch that later armed the timeline), or an ingress
/// queue overflow that the scheduler never saw. Those objects are terminal
/// without a scheduling decision, and inventing a deadline for them would make
/// the lateness distribution include values that were never evaluated.
pub(crate) fn t_due_field(t_due: Option<u64>) -> String {
    match t_due {
        Some(value) => format!(",\"t_due\":{value}"),
        None => ",\"t_due\":null".to_string(),
    }
}

impl JsonlLogger {
    /// Open and write the meta line. `c_mbps` is None for the unconstrained run.
    pub fn new(
        path: &Path,
        run_id: &str,
        stack: &str,
        side: &str,
        c_mbps: Option<f64>,
        rtt_ms: f64,
        jitter_ms: f64,
        loss_pct: f64,
        s_bytes: u64,
        fps: u64,
        haptic_hz: u64,
        seed: u64,
        duration_s: Option<f64>,
        haptic_src: Option<&str>,
        // C3: which tracks this side handles ("both" | "pc" | "haptic").
        // The receiver now also records this (the runner passes --tracks),
        // so a C3 rx log stays classifiable even if the tx log is lost.
        tracks: Option<&str>,
        // 종료 프로토콜 세대 마커. meta는 1행이라 후방 절단에도 생존하며,
        // 분석기는 이 값이 있으면 TX/RX shutdown 정확히 1개를 무조건 요구한다.
        // 휴리스틱(tx meta의 tracks 존재)은 tx 로그까지 잃으면 우회되므로
        // rx meta 자체에 명시해야 한다(Codex 7차 P0).
        term_protocol: Option<u32>,
        // Phase 4 S1 only. None preserves existing B1 metadata; Some appends
        // every parameter that can affect a scheduler release/drop decision.
        playout: Option<playout::PlayoutConfig>,
        // M1/S2/S3 transport intervention. None preserves historical B1/S1
        // fields; Some records mapping, priorities, and timeout.
        phase4_transport: Option<Phase4TransportMeta>,
        // Phase-1 reviewer-feedback generation. None preserves byte-identical
        // historical v4 metadata; Some emits the v5 Hz/schema/mode contract.
        v5: Option<V5Meta>,
    ) -> anyhow::Result<Self> {
        Self::new_with_handoff(path, run_id, stack, side, c_mbps, rtt_ms, jitter_ms, loss_pct, s_bytes, fps, haptic_hz, seed, duration_s, haptic_src, tracks, term_protocol, playout, phase4_transport, v5, None)
    }

    #[allow(clippy::too_many_arguments)]
    pub fn new_with_handoff(
        path: &Path,
        run_id: &str,
        stack: &str,
        side: &str,
        c_mbps: Option<f64>,
        rtt_ms: f64,
        jitter_ms: f64,
        loss_pct: f64,
        s_bytes: u64,
        fps: u64,
        haptic_hz: u64,
        seed: u64,
        duration_s: Option<f64>,
        haptic_src: Option<&str>,
        // C3: which tracks this side handles ("both" | "pc" | "haptic").
        // The receiver now also records this (the runner passes --tracks),
        // so a C3 rx log stays classifiable even if the tx log is lost.
        tracks: Option<&str>,
        // 종료 프로토콜 세대 마커. meta는 1행이라 후방 절단에도 생존하며,
        // 분석기는 이 값이 있으면 TX/RX shutdown 정확히 1개를 무조건 요구한다.
        // 휴리스틱(tx meta의 tracks 존재)은 tx 로그까지 잃으면 우회되므로
        // rx meta 자체에 명시해야 한다(Codex 7차 P0).
        term_protocol: Option<u32>,
        // Phase 4 S1 only. None preserves existing B1 metadata; Some appends
        // every parameter that can affect a scheduler release/drop decision.
        playout: Option<playout::PlayoutConfig>,
        // M1/S2/S3 transport intervention. None preserves historical B1/S1
        // fields; Some records mapping, priorities, and timeout.
        phase4_transport: Option<Phase4TransportMeta>,
        // Phase-1 reviewer-feedback generation. None preserves byte-identical
        // historical v4 metadata; Some emits the v5 Hz/schema/mode contract.
        v5: Option<V5Meta>,
        handoff: Option<moq_transport::session::HandoffLimit>,
    ) -> anyhow::Result<Self> {
        Self::new_with_publisher_timeout(path, run_id, stack, side, c_mbps, rtt_ms, jitter_ms, loss_pct, s_bytes, fps, haptic_hz, seed, duration_s, haptic_src, tracks, term_protocol, playout, phase4_transport, v5, handoff, None)
    }

    #[allow(clippy::too_many_arguments)]
    pub fn new_with_publisher_timeout(
        path: &Path,
        run_id: &str,
        stack: &str,
        side: &str,
        c_mbps: Option<f64>,
        rtt_ms: f64,
        jitter_ms: f64,
        loss_pct: f64,
        s_bytes: u64,
        fps: u64,
        haptic_hz: u64,
        seed: u64,
        duration_s: Option<f64>,
        haptic_src: Option<&str>,
        // C3: which tracks this side handles ("both" | "pc" | "haptic").
        // The receiver now also records this (the runner passes --tracks),
        // so a C3 rx log stays classifiable even if the tx log is lost.
        tracks: Option<&str>,
        // 종료 프로토콜 세대 마커. meta는 1행이라 후방 절단에도 생존하며,
        // 분석기는 이 값이 있으면 TX/RX shutdown 정확히 1개를 무조건 요구한다.
        // 휴리스틱(tx meta의 tracks 존재)은 tx 로그까지 잃으면 우회되므로
        // rx meta 자체에 명시해야 한다(Codex 7차 P0).
        term_protocol: Option<u32>,
        // Phase 4 S1 only. None preserves existing B1 metadata; Some appends
        // every parameter that can affect a scheduler release/drop decision.
        playout: Option<playout::PlayoutConfig>,
        // M1/S2/S3 transport intervention. None preserves historical B1/S1
        // fields; Some records mapping, priorities, and timeout.
        phase4_transport: Option<Phase4TransportMeta>,
        // Phase-1 reviewer-feedback generation. None preserves byte-identical
        // historical v4 metadata; Some emits the v5 Hz/schema/mode contract.
        v5: Option<V5Meta>,
        handoff: Option<moq_transport::session::HandoffLimit>,
        publisher_timeout: Option<std::num::NonZeroU64>,
    ) -> anyhow::Result<Self> {
        let f = File::create(path)?;
        let mut w = BufWriter::new(f);
        let cmb = match c_mbps {
            Some(v) => format!("{v}"),
            None => "null".to_string(),
        };
        // 설계값(측정값 아님): duration_s 와 expected_pc_frames = round(duration_s*fps).
        // skew_logging.make_meta 와 동일한 키·위치(clock 뒤, extra 앞)·값 규칙.
        // `{:?}` 는 f64 를 항상 소수점 포함으로 찍어 Python float repr 과 맞춘다.
        let design = match duration_s {
            Some(d) => format!(
                ",\"duration_s\":{:?},\"expected_pc_frames\":{}",
                d,
                (d * fps as f64).round() as i64
            ),
            None => String::new(),
        };
        let extra = match haptic_src {
            Some(h) => format!(",\"haptic_src\":\"{}\"", esc(h)),
            None => String::new(),
        };
        let extra = match handoff {
            Some(limit) => format!("{extra},\"pc_handoff_limit_bytes\":{},\"pc_handoff_order\":\"{}\"", limit.max_outstanding_bytes, limit.order.as_str()),
            None => extra,
        };
        let extra = match publisher_timeout {
            Some(ms) => format!("{extra},\"pc_publisher_delivery_timeout_ms\":{ms}"),
            None => extra,
        };
        let tracks = match tracks {
            Some(t) => format!(",\"tracks\":\"{}\"", esc(t)),
            None => String::new(),
        };
        let term = match term_protocol {
            Some(v) => format!(",\"term_protocol\":{v}"),
            None => String::new(),
        };
        let playout = match playout {
            Some(p) => format!(
                "{}\"playout_clock\":\"receiver_monotonic_us\",\"d_play_us\":{},\"startup_timeout_us\":{},\"startup_rearm_limit\":{},\"late_tolerance_us\":{},\"late_policy\":\"{}\",\"buffer_max_objects_per_track\":{},\"buffer_max_span_us\":{}",
                if phase4_transport.is_some() { "," } else { ",\"arm\":\"s1\"," },
                p.d_play_us,
                p.startup_timeout_us,
                p.startup_rearm_limit,
                p.late_tolerance_us,
                p.late_policy.as_str(),
                p.max_objects_per_track,
                p.max_span_us,
            ),
            None => String::new(),
        };
        let phase4_transport = match phase4_transport {
            Some(t) => format!(
                ",\"arm\":\"{}\",\"pc_subgroup_mapping\":\"{}\",\"pc_publisher_priority\":{},\"haptic_publisher_priority\":{},\"publisher_priority_profile\":\"{}\",\"data_priority_mapping\":\"{}\",\"pc_delivery_timeout_ms\":{}",
                esc(t.arm),
                esc(t.pc_subgroup_mapping),
                t.pc_publisher_priority,
                t.haptic_publisher_priority,
                esc(t.publisher_priority_profile),
                esc(t.data_priority_mapping),
                t.pc_delivery_timeout_ms
                    .map(|value| value.to_string())
                    .unwrap_or_else(|| "null".to_string()),
            ),
            None => String::new(),
        };
        if let Some(v5) = v5 {
            let queue_policy = match v5.queue_policy {
                Some(policy) => format!(",\"queue_policy\":\"{}\"", esc(policy)),
                None => String::new(),
            };
            // `s3r` legitimately carries BOTH the replay provenance and the S1
            // common-timeline block. What must never happen is emitting the same
            // key twice on one line, so the replay block's copies of `d_play_us`
            // and the release parameters are refused when the S1 block is
            // present. `s3np`, which has no S1 block, carries them there.
            if let Some(meta) = &v5.replay {
                if !playout.is_empty() && (meta.d_play_us.is_some() || meta.release.is_some()) {
                    anyhow::bail!(
                        "replay metadata would duplicate d_play_us/release keys already \
                         written by the S1 common-timeline playout block"
                    );
                }
            }
            let replay = match &v5.replay {
                Some(meta) => replay_meta_fields(meta),
                None => String::new(),
            };
            writeln!(
                w,
                "{{\"role\":\"meta\",\"run_id\":\"{}\",\"stack\":\"{}\",\"side\":\"{}\",\"cond\":{{\"C_mbps\":{},\"rtt_ms\":{},\"jitter_ms\":{},\"loss_pct\":{}}},\"S_bytes\":{},\"schema_version\":\"v5\",\"metric_schema_version\":\"v5\",\"log_schema_version\":{},\"pc_rate_hz\":{},\"haptic_rate_hz\":{},\"payload_mode\":\"{}\",\"representation\":\"{}\",\"topology\":\"{}\",\"chunk_bytes\":{},\"seed\":{},\"clock\":\"monotonic_ns/1000\"{}{}{}{}{}{}{}{},\"threshold_profile\":\"lenient\",\"pc_late_threshold_ms\":87.0,\"haptic_late_threshold_ms\":-125.0}}",
                esc(run_id), esc(stack), esc(side), cmb, rtt_ms, jitter_ms, loss_pct,
                s_bytes, LOG_SCHEMA_VERSION_V5, fps, haptic_hz,
                v5.payload_mode.as_str(), v5.representation.as_str(),
                v5.topology.as_str(), v5.chunk_bytes, seed,
                design, extra, tracks, term, phase4_transport, playout, queue_policy, replay
            )?;
        } else {
            writeln!(
                w,
                "{{\"role\":\"meta\",\"run_id\":\"{}\",\"stack\":\"{}\",\"side\":\"{}\",\"cond\":{{\"C_mbps\":{},\"rtt_ms\":{},\"jitter_ms\":{},\"loss_pct\":{}}},\"S_bytes\":{},\"fps\":{},\"haptic_hz\":{},\"seed\":{},\"clock\":\"monotonic_ns/1000\"{}{}{}{}{}{}}}",
                esc(run_id), esc(stack), esc(side), cmb, rtt_ms, jitter_ms, loss_pct,
                s_bytes, fps, haptic_hz, seed, design, extra, tracks, term,
                phase4_transport, playout
            )?;
        }
        w.flush()?;
        Ok(Self { w })
    }

    /// Written by the handoff drain task, never from a forwarding callback.
    pub fn try_log_handoff(&mut self, ev: &moq_transport::handoff_trace::HandoffEvent, t_us: u64) -> std::io::Result<()> {
        let mut row = serde_json::json!({"role":"handoff", "event":ev.event,
            "track":ev.track_name, "group_id":ev.group_id, "subgroup_id":ev.subgroup_id,
            "t_us":t_us, "outstanding_bytes":ev.outstanding_bytes,
            "outstanding_subgroups":ev.outstanding_subgroups, "waiters":ev.waiters});
        if ev.event == "closed" { row["charged"] = ev.charged.into(); row["outcome"] = ev.outcome.into(); }
        else { row["need"] = ev.need.into(); }
        writeln!(self.w, "{row}")?;
        self.w.flush()
    }

    /// tx record. `obj` is the MoQ object identity `(group_id, subgroup_id,
    /// object_id)` this payload was written as — A2 join key for the
    /// `role:"accept"` records. When `None` the line is byte-identical to the
    /// pre-A2 schema and to `skew_logging.py`; when `Some`, three keys are
    /// appended after `t_send`. No existing key changes name, order or meaning.
    #[allow(clippy::too_many_arguments)]
    pub fn log_tx(
        &mut self,
        track: &str,
        tier: u16,
        seq: u32,
        pts_us: u64,
        event_id: u32,
        size: usize,
        t_gen: u64,
        t_send: u64,
        obj: Option<(u64, u64, u64)>,
    ) {
        self.log_tx_transport(
            track, tier, seq, pts_us, event_id, size, t_gen, t_send, obj, None, None,
        );
    }

    /// tx record with an explicit wire track. `transport_track` is `None` for
    /// the separate-track policy (byte-identical to `log_tx`) and
    /// `Some("mixed")` for the stage-5 shared FIFO, where the logical `track`
    /// (pc/haptic, from the 32-byte header) differs from the MoQ track that
    /// carried the object. Accept records name the wire track, so the accept
    /// join must prefer `transport_track` when present.
    ///
    /// `t_ready` (shared_fifo only, else absent) is the monotonic time the
    /// producer had its payload ready and started waiting for the FIFO lock;
    /// `t_gen` is sampled under the lock, so `t_gen - t_ready` is the lock
    /// wait that `t_recv - t_gen` does not contain.
    #[allow(clippy::too_many_arguments)]
    pub fn log_tx_transport(
        &mut self,
        track: &str,
        tier: u16,
        seq: u32,
        pts_us: u64,
        event_id: u32,
        size: usize,
        t_gen: u64,
        t_send: u64,
        obj: Option<(u64, u64, u64)>,
        transport_track: Option<&str>,
        t_ready: Option<u64>,
    ) {
        let objf = match obj {
            Some((g, sg, o)) => format!(",\"group_id\":{g},\"subgroup_id\":{sg},\"object_id\":{o}"),
            None => String::new(),
        };
        let transport = match transport_track {
            Some(name) => format!(",\"transport_track\":\"{}\"", esc(name)),
            None => String::new(),
        };
        let ready = match t_ready {
            Some(t) => format!(",\"t_ready\":{t}"),
            None => String::new(),
        };
        let _ = writeln!(
            self.w,
            "{{\"role\":\"tx\",\"track\":\"{track}\",\"tier\":{tier},\"seq\":{seq},\"pts_us\":{pts_us},\"event_id\":{event_id},\"size\":{size},\"t_gen\":{t_gen},\"t_send\":{t_send}{objf}{transport}{ready}}}"
        );
        let _ = self.w.flush();
    }

    #[allow(clippy::too_many_arguments)]
    pub fn log_rx(
        &mut self,
        track: &str,
        tier: u16,
        seq: u32,
        pts_us: u64,
        event_id: u32,
        size: u32,
        t_recv: u64,
        t_play: u64,
        t_gen: u64,
    ) {
        let _ = writeln!(
            self.w,
            "{{\"role\":\"rx\",\"track\":\"{track}\",\"tier\":{tier},\"seq\":{seq},\"pts_us\":{pts_us},\"event_id\":{event_id},\"size\":{size},\"t_recv\":{t_recv},\"t_play\":{t_play},\"t_gen\":{t_gen}}}"
        );
        let _ = self.w.flush();
    }

    /// Pre-t0 objects are lifecycle evidence, never measurement tx/rx rows.
    /// The optional MoQ identity lets accept-trace integrity join the same
    /// transport object without admitting it to the opportunity ledger.
    #[allow(clippy::too_many_arguments)]
    pub fn try_log_warmup_tx(
        &mut self,
        track: &str,
        tier: u16,
        seq: u32,
        pts_us: u64,
        event_id: u32,
        size: usize,
        t_gen: u64,
        t_send: u64,
        object: Option<(u64, u64, u64)>,
    ) -> std::io::Result<()> {
        self.try_log_warmup_tx_transport(
            track, tier, seq, pts_us, event_id, size, t_gen, t_send, object, None,
        )
    }

    /// Warmup tx record with an explicit wire track (see `log_tx_transport`).
    #[allow(clippy::too_many_arguments)]
    pub fn try_log_warmup_tx_transport(
        &mut self,
        track: &str,
        tier: u16,
        seq: u32,
        pts_us: u64,
        event_id: u32,
        size: usize,
        t_gen: u64,
        t_send: u64,
        object: Option<(u64, u64, u64)>,
        transport_track: Option<&str>,
    ) -> std::io::Result<()> {
        if !matches!(track, "pc" | "haptic") || !is_warmup_seq(seq) || t_send < t_gen {
            return Err(std::io::Error::new(
                std::io::ErrorKind::InvalidInput,
                "invalid warmup tx object",
            ));
        }
        let object = match object {
            Some((group, subgroup, object)) => {
                format!(",\"group_id\":{group},\"subgroup_id\":{subgroup},\"object_id\":{object}")
            }
            None => String::new(),
        };
        let transport = match transport_track {
            Some(name) => format!(",\"transport_track\":\"{}\"", esc(name)),
            None => String::new(),
        };
        writeln!(
            self.w,
            "{{\"role\":\"info\",\"event\":\"warmup_tx\",\"track\":\"{track}\",\"tier\":{tier},\"seq\":{seq},\"pts_us\":{pts_us},\"event_id\":{event_id},\"size\":{size},\"t_gen\":{t_gen},\"t_send\":{t_send}{object}{transport}}}"
        )?;
        self.w.flush()
    }

    #[allow(clippy::too_many_arguments)]
    pub fn try_log_warmup_rx(
        &mut self,
        track: &str,
        tier: u16,
        seq: u32,
        pts_us: u64,
        event_id: u32,
        size: u32,
        t_gen: u64,
        t_recv: u64,
    ) -> std::io::Result<()> {
        if !matches!(track, "pc" | "haptic") || !is_warmup_seq(seq) || t_recv < t_gen {
            return Err(std::io::Error::new(
                std::io::ErrorKind::InvalidInput,
                "invalid warmup rx object",
            ));
        }
        writeln!(
            self.w,
            "{{\"role\":\"info\",\"event\":\"warmup_rx\",\"track\":\"{track}\",\"tier\":{tier},\"seq\":{seq},\"pts_us\":{pts_us},\"event_id\":{event_id},\"size\":{size},\"t_gen\":{t_gen},\"t_recv\":{t_recv}}}"
        )?;
        self.w.flush()
    }

    /// Phase-4 L1-R application-release record. This is not L2 `t_play`.
    ///
    /// `t_due` is appended after every pre-existing field, so a consumer written
    /// against the earlier shape reads the same values at the same keys.
    #[allow(clippy::too_many_arguments)]
    pub fn try_log_release(
        &mut self,
        track: &str,
        tier: u16,
        seq: u32,
        pts_us: u64,
        event_id: u32,
        t_release: u64,
        t_due: Option<u64>,
    ) -> std::io::Result<()> {
        writeln!(
            self.w,
            "{{\"role\":\"release\",\"track\":\"{track}\",\"tier\":{tier},\"seq\":{seq},\"pts_us\":{pts_us},\"event_id\":{event_id},\"t_release\":{t_release}{}}}",
            t_due_field(t_due)
        )?;
        self.w.flush()
    }

    /// One armed playout timeline (stage-9 decision 9-6 evidence).
    ///
    /// `scope` is `"common"` for the S1/M1/S2/S3/S3R common timeline formed from
    /// the first exact PC/haptic anchor pair, or `"pc"`/`"haptic"` for the s3np
    /// per-track timelines. It lets the analyzer verify the `t_due` of every row
    /// independently: `t_due == t_epoch + (pts_us - anchor_pts_us) + d_play_us`.
    ///
    /// The s3np ABSOLUTE variant arms no timeline and therefore emits no such
    /// row; its `t_due` is `t_gen + D_play`, which is self-contained in the row.
    pub fn try_log_timeline_epoch(
        &mut self,
        scope: &str,
        t_epoch: u64,
        anchor_pts_us: u64,
        anchor_event_id: u32,
        d_play_us: u64,
        rearm_index: u8,
    ) -> std::io::Result<()> {
        if !matches!(scope, "common" | "pc" | "haptic") {
            return Err(std::io::Error::new(
                std::io::ErrorKind::InvalidInput,
                "timeline epoch scope must be common, pc or haptic",
            ));
        }
        writeln!(
            self.w,
            "{{\"role\":\"info\",\"event\":\"timeline_epoch\",\"scope\":\"{scope}\",\"t_epoch\":{t_epoch},\"anchor_pts_us\":{anchor_pts_us},\"anchor_event_id\":{anchor_event_id},\"d_play_us\":{d_play_us},\"rearm_index\":{rearm_index}}}"
        )?;
        self.w.flush()
    }

    /// Phase-4 L1-R terminal drop record with the same exact identity as rx.
    ///
    /// `t_due` is appended last and is `null` when the object never had a
    /// deadline (see [`t_due_field`]).
    #[allow(clippy::too_many_arguments)]
    pub fn try_log_drop(
        &mut self,
        track: &str,
        tier: u16,
        seq: u32,
        pts_us: u64,
        event_id: u32,
        t_drop: u64,
        drop_reason: &str,
        t_due: Option<u64>,
    ) -> std::io::Result<()> {
        writeln!(
            self.w,
            "{{\"role\":\"drop\",\"track\":\"{track}\",\"tier\":{tier},\"seq\":{seq},\"pts_us\":{pts_us},\"event_id\":{event_id},\"t_drop\":{t_drop},\"drop_reason\":\"{}\"{}}}",
            esc(drop_reason),
            t_due_field(t_due)
        )?;
        self.w.flush()
    }

    /// Transport-accept record — A2 instrumentation, additive to the tx/rx schema.
    ///
    /// `t_accept` is the monotonic µs at which the QUIC stack **accepted** the
    /// last payload byte of this object (see `moq_transport::accept_trace`).
    /// This is a transport-accept time, NOT an on-the-wire time: the bytes have
    /// been taken into the QUIC send path, not necessarily transmitted, and
    /// certainly not acknowledged. Under congestion, flow-control credit runs
    /// out and this follows send backpressure closely; outside congestion it is
    /// close to a pure application handoff time and says little.
    ///
    /// Join key to the `role:"tx"` line is (`track`, `group_id`,
    /// `subgroup_id`, `object_id`); the tx line carries the same triple.
    ///
    /// NOTE `size` here is the MoQ **object** payload, i.e. HDR(32) + the app
    /// payload, so it is 32 larger than `size` on the matching tx line. This is
    /// deliberate: it is the byte count actually pushed into the QUIC stream.
    ///
    /// Unlike the other loggers this one **propagates I/O errors**: the accept
    /// integrity counters must reflect records that actually reached the file,
    /// not records we merely attempted (A2-c R3).
    #[allow(clippy::too_many_arguments)]
    pub fn log_accept(
        &mut self,
        track: &str,
        group_id: u64,
        subgroup_id: u64,
        object_id: u64,
        t_accept: u64,
        size: usize,
    ) -> std::io::Result<()> {
        writeln!(
            self.w,
            "{{\"role\":\"accept\",\"track\":\"{track}\",\"group_id\":{group_id},\"subgroup_id\":{subgroup_id},\"object_id\":{object_id},\"t_accept\":{t_accept},\"size\":{size}}}"
        )
    }

    /// Flush, propagating the error. `flush()` remains the ignore-error form
    /// used by paths that have no counter to correct.
    pub fn try_flush(&mut self) -> std::io::Result<()> {
        self.w.flush()
    }

    /// Free-form info record (e.g. {"role":"info", ...}). `body` is inner JSON without braces.
    /// A-4: record the epoch every slot deadline is hung off.
    ///
    /// The analyser prefers this over reconstructing t0 from PC slot 0's
    /// `t_gen`; that reconstruction assumes zero gap between the epoch and the
    /// first generated frame, so it overestimates t0 by the first slot's
    /// scheduling delay and shifts every deadline `t0 + pts_k + W_obs` with it.
    /// `capture_span_us` is how far apart the two clock readings were: this
    /// writer reads its scheduling base (`Instant::now()`) and the log clock
    /// (`now_us()`) separately, and a preemption between them is a scheduling
    /// quantum, not a syscall (Codex 88차 P1-3). The analyser refuses a run
    /// whose span exceeds the registered bound.
    ///
    /// Returns `io::Result` rather than swallowing: a run that failed to record
    /// its epoch and then exited 0 would be re-analysed as a normal run through
    /// the slot-0 fallback, which is exactly the bias A-4 removed (88차 P1-2).
    pub fn log_measurement_start(
        &mut self,
        t0_us: u64,
        capture_span_us: u64,
    ) -> std::io::Result<()> {
        writeln!(
            self.w,
            "{{\"role\":\"info\",\"event\":\"measurement_start\",\"t0_us\":{t0_us},\"capture_span_us\":{capture_span_us}}}"
        )?;
        self.w.flush()
    }

    /// Record the application readiness edge used by rev7 §7.1.
    ///
    /// The components are explicit because a UDP listener is not a MoQ-ready
    /// run: the registered M arm needs both sessions and both subscriptions,
    /// while Md needs its direct session and both subscriptions.  Identifiers
    /// are deliberately restricted so this hand-built JSON cannot be escaped
    /// into a different receipt.
    pub fn log_readiness(&mut self, t_us: u64, components: &[&str]) -> std::io::Result<()> {
        if components.is_empty()
            || components.iter().any(|value| {
                value.is_empty()
                    || !value
                        .bytes()
                        .all(|byte| byte.is_ascii_alphanumeric() || byte == b'_')
            })
        {
            return Err(std::io::Error::new(
                std::io::ErrorKind::InvalidInput,
                "readiness components must be non-empty identifiers",
            ));
        }
        let mut unique = std::collections::BTreeSet::new();
        if !components.iter().all(|value| unique.insert(*value)) {
            return Err(std::io::Error::new(
                std::io::ErrorKind::InvalidInput,
                "readiness components must be unique",
            ));
        }
        let encoded = components
            .iter()
            .map(|value| format!("\"{value}\""))
            .collect::<Vec<_>>()
            .join(",");
        writeln!(
            self.w,
            "{{\"role\":\"info\",\"event\":\"readiness\",\"t_us\":{t_us},\"components\":[{encoded}]}}"
        )?;
        self.w.flush()
    }

    pub fn log_info(&mut self, body: &str) {
        let _ = writeln!(self.w, "{{\"role\":\"info\",{body}}}");
        let _ = self.w.flush();
    }

    /// Like `log_info`, but propagates I/O errors.
    ///
    /// The finalizer must use this: a run whose stats record silently failed to
    /// reach disk and then exited 0 is indistinguishable from a run that was
    /// never instrumented, which is precisely the ambiguity the stats record
    /// exists to remove (A2-c R2).
    pub fn try_log_info(&mut self, body: &str) -> std::io::Result<()> {
        writeln!(self.w, "{{\"role\":\"info\",{body}}}")?;
        self.w.flush()
    }

    pub fn flush(&mut self) {
        let _ = self.w.flush();
    }

    /// `(st_dev, st_ino)` of the open log file (fstat), so a second log can
    /// refuse to be the same file. Reads metadata only; writes nothing.
    pub fn file_identity(&self) -> std::io::Result<(u64, u64)> {
        use std::os::unix::fs::MetadataExt;
        let metadata = self.w.get_ref().metadata()?;
        Ok((metadata.dev(), metadata.ino()))
    }
}

#[cfg(test)]
mod phase4_jsonl_tests {
    use super::*;
    use crate::playout::{LatePolicy, PlayoutConfig};

    fn path(name: &str) -> std::path::PathBuf {
        std::env::temp_dir().join(format!(
            "skew-{name}-{}-{}.jsonl",
            std::process::id(),
            now_us()
        ))
    }

    #[test]
    fn publisher_timeout_meta_is_opt_in_and_default_byte_identical() {
        let base = path("pubto-base"); let off = path("pubto-off"); let on = path("pubto-on");
        JsonlLogger::new_with_handoff(&base,"run","moq","tx",None,0.0,0.0,0.0,10,30,90,1,None,None,None,None,None,None,None,None).unwrap();
        JsonlLogger::new_with_publisher_timeout(&off,"run","moq","tx",None,0.0,0.0,0.0,10,30,90,1,None,None,None,None,None,None,None,None,None).unwrap();
        JsonlLogger::new_with_publisher_timeout(&on,"run","moq","tx",None,0.0,0.0,0.0,10,30,90,1,None,None,None,None,None,None,None,None,std::num::NonZeroU64::new(359)).unwrap();
        let baseline = std::fs::read_to_string(&base).unwrap();
        // Frozen row of the base commit (2c527e7) for these arguments: an independent oracle, so a
        // key added to the shared serializer cannot pass by changing both sides of the comparison.
        assert_eq!(baseline, "{\"role\":\"meta\",\"run_id\":\"run\",\"stack\":\"moq\",\"side\":\"tx\",\"cond\":{\"C_mbps\":null,\"rtt_ms\":0,\"jitter_ms\":0,\"loss_pct\":0},\"S_bytes\":10,\"fps\":30,\"haptic_hz\":90,\"seed\":1,\"clock\":\"monotonic_ns/1000\"}\n");
        assert_eq!(baseline,std::fs::read_to_string(&off).unwrap());
        let mut enabled: serde_json::Value = serde_json::from_str(&std::fs::read_to_string(&on).unwrap()).unwrap();
        assert_eq!(enabled.as_object_mut().unwrap().remove("pc_publisher_delivery_timeout_ms"),Some(359.into()));
        assert_eq!(enabled,serde_json::from_str::<serde_json::Value>(&baseline).unwrap());
        for file in [base,off,on] { std::fs::remove_file(file).unwrap(); }
    }

    #[test]
    fn handoff_meta_is_opt_in_and_handoff_rows_have_exact_keys() {
        use moq_transport::session::{HandoffLimit, HandoffOrder};
        let base = path("handoff-base");
        let off = path("handoff-off");
        let on = path("handoff-on");
        JsonlLogger::new(&base,"run","moq","tx",None,0.0,0.0,0.0,10,30,90,1,None,None,None,None,None,None,None).unwrap();
        JsonlLogger::new_with_handoff(&off,"run","moq","tx",None,0.0,0.0,0.0,10,30,90,1,None,None,None,None,None,None,None,None).unwrap();
        let baseline = std::fs::read_to_string(&base).unwrap();
        assert_eq!(baseline,std::fs::read_to_string(&off).unwrap());
        let mut logger = JsonlLogger::new_with_handoff(&on,"run","moq","tx",None,0.0,0.0,0.0,10,30,90,1,None,None,None,None,None,None,None,
            Some(HandoffLimit { max_outstanding_bytes:10,order:HandoffOrder::NewestFirst })).unwrap();
        let mut ev = moq_transport::handoff_trace::HandoffEvent { track_name:"pc".into(),track_alias:7,group_id:1,subgroup_id:2,
            event:"admit",need:10,charged:0,outcome:"",outstanding_bytes:10,outstanding_subgroups:1,waiters:0 };
        logger.try_log_handoff(&ev,123).unwrap();
        ev.event="wait_expired"; logger.try_log_handoff(&ev,124).unwrap();
        ev.event="closed";ev.charged=10;ev.outcome="acked";ev.outstanding_bytes=0;ev.outstanding_subgroups=0;
        logger.try_log_handoff(&ev,125).unwrap(); drop(logger);
        let rows: Vec<serde_json::Value> = std::fs::read_to_string(&on).unwrap().lines().map(|s|serde_json::from_str(s).unwrap()).collect();
        let mut meta=rows[0].clone();
        assert_eq!(meta.as_object_mut().unwrap().remove("pc_handoff_limit_bytes"),Some(10.into()));
        assert_eq!(meta.as_object_mut().unwrap().remove("pc_handoff_order"),Some("newest-first".into()));
        assert_eq!(meta,serde_json::from_str::<serde_json::Value>(&baseline).unwrap());
        assert_eq!(rows[1],serde_json::json!({"role":"handoff","event":"admit","track":"pc","group_id":1,"subgroup_id":2,"t_us":123,"need":10,"outstanding_bytes":10,"outstanding_subgroups":1,"waiters":0}));
        assert_eq!(rows[2]["event"],"wait_expired");assert!(rows[2].get("charged").is_none());
        assert_eq!(rows[3],serde_json::json!({"role":"handoff","event":"closed","track":"pc","group_id":1,"subgroup_id":2,"t_us":125,"charged":10,"outcome":"acked","outstanding_bytes":0,"outstanding_subgroups":0,"waiters":0}));
        for p in [base,off,on] { std::fs::remove_file(p).unwrap(); }
    }

    #[test]
    fn b1_meta_is_unchanged_and_s1_fields_are_append_only() {
        let b1 = path("b1-meta");
        {
            JsonlLogger::new(
                &b1,
                "run",
                "moq",
                "rx",
                None,
                0.0,
                0.0,
                0.0,
                10,
                30,
                100,
                1,
                None,
                None,
                Some("both"),
                Some(TERM_PROTOCOL_V),
                None,
                None,
                None,
            )
            .unwrap();
        }
        let b1_line = std::fs::read_to_string(&b1).unwrap();
        assert_eq!(
            b1_line,
            "{\"role\":\"meta\",\"run_id\":\"run\",\"stack\":\"moq\",\"side\":\"rx\",\"cond\":{\"C_mbps\":null,\"rtt_ms\":0,\"jitter_ms\":0,\"loss_pct\":0},\"S_bytes\":10,\"fps\":30,\"haptic_hz\":100,\"seed\":1,\"clock\":\"monotonic_ns/1000\",\"tracks\":\"both\",\"term_protocol\":1}\n"
        );
        std::fs::remove_file(&b1).unwrap();

        let s1 = path("s1-meta");
        let config = PlayoutConfig {
            d_play_us: 50_000,
            startup_timeout_us: 100_000,
            startup_rearm_limit: 1,
            late_tolerance_us: 5_000,
            max_objects_per_track: 64,
            max_span_us: 250_000,
            late_policy: LatePolicy::DropLate,
        };
        {
            JsonlLogger::new(
                &s1,
                "run",
                "moq",
                "rx",
                None,
                0.0,
                0.0,
                0.0,
                10,
                30,
                100,
                1,
                None,
                None,
                Some("both"),
                Some(TERM_PROTOCOL_V),
                Some(config),
                None,
                None,
            )
            .unwrap();
        }
        let s1_line = std::fs::read_to_string(&s1).unwrap();
        assert!(s1_line.starts_with(b1_line.trim_end_matches("}\n")));
        for field in [
            "\"arm\":\"s1\"",
            "\"d_play_us\":50000",
            "\"startup_timeout_us\":100000",
            "\"startup_rearm_limit\":1",
            "\"late_tolerance_us\":5000",
            "\"late_policy\":\"drop-late\"",
            "\"buffer_max_objects_per_track\":64",
            "\"buffer_max_span_us\":250000",
        ] {
            assert!(s1_line.contains(field), "missing {field}: {s1_line}");
        }
        std::fs::remove_file(&s1).unwrap();
    }

    #[test]
    fn rust_release_and_drop_rows_match_g1_contract() {
        let path = path("release-schema");
        {
            let mut log = JsonlLogger::new(
                &path,
                "run",
                "moq",
                "rx",
                None,
                0.0,
                0.0,
                0.0,
                10,
                30,
                100,
                1,
                None,
                None,
                Some("both"),
                Some(TERM_PROTOCOL_V),
                None,
                None,
                None,
            )
            .unwrap();
            log.try_log_release("pc", 2, 7, 123_000, 8, 456_000, Some(455_000))
                .unwrap();
            log.try_log_drop("haptic", 0, 9, 223_000, 0, 556_000, "late", None)
                .unwrap();
            log.try_log_timeline_epoch("common", 100_000, 123_000, 8, 50_000, 0)
                .unwrap();
        }
        let lines: Vec<String> = std::fs::read_to_string(&path)
            .unwrap()
            .lines()
            .map(str::to_owned)
            .collect();
        // Stage-9 decision 9-6: `t_due` is APPENDED, so every pre-existing field
        // keeps its name, order and position, and a drop with no evaluated
        // deadline says so explicitly instead of inventing one.
        assert_eq!(
            lines[1],
            "{\"role\":\"release\",\"track\":\"pc\",\"tier\":2,\"seq\":7,\"pts_us\":123000,\"event_id\":8,\"t_release\":456000,\"t_due\":455000}"
        );
        assert_eq!(
            lines[2],
            "{\"role\":\"drop\",\"track\":\"haptic\",\"tier\":0,\"seq\":9,\"pts_us\":223000,\"event_id\":0,\"t_drop\":556000,\"drop_reason\":\"late\",\"t_due\":null}"
        );
        assert_eq!(
            lines[3],
            "{\"role\":\"info\",\"event\":\"timeline_epoch\",\"scope\":\"common\",\"t_epoch\":100000,\"anchor_pts_us\":123000,\"anchor_event_id\":8,\"d_play_us\":50000,\"rearm_index\":0}"
        );
        std::fs::remove_file(&path).unwrap();
    }

    #[test]
    fn m1_transport_meta_is_explicit_without_changing_s1_fields() {
        let path = path("m1-meta");
        let config = PlayoutConfig {
            d_play_us: 50_000,
            startup_timeout_us: 100_000,
            startup_rearm_limit: 1,
            late_tolerance_us: 5_000,
            max_objects_per_track: 64,
            max_span_us: 250_000,
            late_policy: LatePolicy::DropLate,
        };
        {
            JsonlLogger::new(
                &path,
                "run",
                "moq",
                "rx",
                None,
                0.0,
                0.0,
                0.0,
                10,
                30,
                100,
                1,
                None,
                None,
                Some("both"),
                Some(TERM_PROTOCOL_V),
                Some(config),
                Some(Phase4TransportMeta {
                    arm: "m1",
                    pc_subgroup_mapping: "frame-per-subgroup",
                    pc_publisher_priority: 128,
                    haptic_publisher_priority: 128,
                    publisher_priority_profile: "equal-128",
                    data_priority_mapping: "legacy-v1",
                    pc_delivery_timeout_ms: None,
                }),
                None,
            )
            .unwrap();
        }
        let line = std::fs::read_to_string(&path).unwrap();
        for field in [
            "\"arm\":\"m1\"",
            "\"pc_subgroup_mapping\":\"frame-per-subgroup\"",
            "\"pc_publisher_priority\":128",
            "\"haptic_publisher_priority\":128",
            "\"publisher_priority_profile\":\"equal-128\"",
            "\"data_priority_mapping\":\"legacy-v1\"",
            "\"pc_delivery_timeout_ms\":null",
            "\"playout_clock\":\"receiver_monotonic_us\"",
        ] {
            assert!(line.contains(field), "missing {field}: {line}");
        }
        assert_eq!(line.matches("\"arm\":").count(), 1);
        std::fs::remove_file(&path).unwrap();
    }

    fn replay_meta(
        arm_key: &'static str,
        rule: &'static str,
        d_play_us: Option<u64>,
        release: Option<ReplayReleaseMeta>,
    ) -> TierReplayMeta {
        TierReplayMeta {
            tier_schedule_sha256: [0xabu8; 32],
            tier_schedule_generation: crate::s3np::TIER_SCHEDULE_GENERATION.to_string(),
            tier_schedule_source_run_id: "epp9_src_s3_rep1".to_string(),
            tier_schedule_source_tx_sha256: "0a".repeat(32),
            tier_schedule_source_rx_sha256: "1b".repeat(32),
            tier_schedule_switches: 4,
            release_rule_key: arm_key,
            release_rule: rule,
            d_play_us,
            release,
        }
    }

    fn transport(arm: &'static str) -> Phase4TransportMeta {
        Phase4TransportMeta {
            arm,
            pc_subgroup_mapping: "frame-per-subgroup",
            pc_publisher_priority: 1,
            haptic_publisher_priority: 0,
            publisher_priority_profile: "relative-haptic0-pc1",
            data_priority_mapping: "moqt-v2",
            pc_delivery_timeout_ms: Some(67),
        }
    }

    #[allow(clippy::too_many_arguments)]
    fn write_meta(
        path: &Path,
        side: &str,
        playout: Option<playout::PlayoutConfig>,
        transport: Phase4TransportMeta,
        replay: TierReplayMeta,
    ) -> anyhow::Result<String> {
        JsonlLogger::new(
            path, "run", "moq", side, None, 0.0, 0.0, 0.0, 10, 30, 90, 1, None, None,
            Some("both"), Some(TERM_PROTOCOL_V), playout, Some(transport),
            Some(V5Meta {
                payload_mode: PayloadMode::Frame,
                representation: Representation::Bin,
                topology: Topology::Relay,
                chunk_bytes: 178,
                queue_policy: Some("separate"),
                replay: Some(replay),
            }),
        )?;
        Ok(std::fs::read_to_string(path)?)
    }

    /// Plan 단계 9 replay arms: one metadata row must name the arm, its release
    /// rule (under an arm-specific key), and the S3 run whose trajectory it
    /// replayed — and must never write a key twice.
    #[test]
    fn replay_arm_metadata_names_the_arm_rule_and_source_run() {
        let common = playout::PlayoutConfig {
            d_play_us: 50_000,
            startup_timeout_us: 2_000_000,
            startup_rearm_limit: 1,
            late_tolerance_us: 5_000,
            max_objects_per_track: 64,
            max_span_us: 250_000,
            late_policy: playout::LatePolicy::DropLate,
        };
        let provenance = [
            "\"tier_schedule_sha256\":\"abababababababababababababababababababababababababababababababab\"",
            "\"tier_schedule_generation\":\"event-pair-plan-20260905-v1\"",
            "\"tier_schedule_source_run_id\":\"epp9_src_s3_rep1\"",
            "\"tier_schedule_source_tx_sha256\":\"0a0a0a0a0a0a0a0a0a0a0a0a0a0a0a0a0a0a0a0a0a0a0a0a0a0a0a0a0a0a0a0a\"",
            "\"tier_schedule_source_rx_sha256\":\"1b1b1b1b1b1b1b1b1b1b1b1b1b1b1b1b1b1b1b1b1b1b1b1b1b1b1b1b1b1b1b1b\"",
            "\"tier_schedule_switches\":4",
        ];

        // s3r receiver: S1 common-timeline block PLUS provenance. Its release
        // parameters live on the S1 block, so the replay block adds only the rule.
        let out = path("meta-s3r-rx");
        let line = write_meta(
            &out,
            "rx",
            Some(common),
            transport("s3r"),
            replay_meta(crate::s3np::S3R_RELEASE_RULE_KEY, crate::s3np::S3R_RELEASE_RULE, None, None),
        )
        .unwrap();
        for field in provenance.iter().copied().chain([
            "\"arm\":\"s3r\"",
            "\"s3r_release_rule\":\"common_timeline_first_exact_pair_epoch_plus_d_play\"",
            "\"pc_delivery_timeout_ms\":67",
            "\"playout_clock\":\"receiver_monotonic_us\"",
            "\"startup_timeout_us\":2000000",
            "\"d_play_us\":50000",
        ]) {
            assert!(line.contains(field), "missing {field}: {line}");
        }
        assert!(!line.contains("s3np_release_rule"), "s3r must not claim the s3np key");
        // Exactly once each: a duplicate key would make the row ambiguous.
        for key in ["\"d_play_us\":", "\"playout_clock\":", "\"late_tolerance_us\":", "\"arm\":"] {
            assert_eq!(line.matches(key).count(), 1, "{key} must appear once: {line}");
        }
        std::fs::remove_file(&out).unwrap();

        // s3np receiver: no S1 block, so the replay block carries D_play and the
        // pairing-free release parameters.
        let out = path("meta-s3np-rx");
        let line = write_meta(
            &out,
            "rx",
            None,
            transport("s3np"),
            replay_meta(
                crate::s3np::S3NP_RELEASE_RULE_KEY,
                crate::s3np::ReleaseRule::PerTrackEpoch.as_str(),
                Some(50_000),
                Some(ReplayReleaseMeta {
                    playout_clock: crate::s3np::ReleaseRule::PerTrackEpoch.playout_clock(),
                    late_tolerance_us: 5_000,
                    late_policy: "drop-late",
                    max_objects_per_track: 64,
                    max_span_us: 250_000,
                }),
            ),
        )
        .unwrap();
        for field in provenance.iter().copied().chain([
            "\"arm\":\"s3np\"",
            "\"s3np_release_rule\":\"per_track_first_object_epoch_plus_d_play\"",
            "\"playout_clock\":\"receiver_monotonic_us\"",
            "\"d_play_us\":50000",
            "\"buffer_max_span_us\":250000",
        ]) {
            assert!(line.contains(field), "missing {field}: {line}");
        }
        assert!(!line.contains("s3r_release_rule"));
        assert!(!line.contains("startup_timeout_us"), "s3np has no startup window");
        for key in ["\"d_play_us\":", "\"playout_clock\":", "\"arm\":"] {
            assert_eq!(line.matches(key).count(), 1, "{key} must appear once: {line}");
        }
        std::fs::remove_file(&out).unwrap();

        // Sender side of either arm: provenance plus the echoed offset and rule,
        // and no release parameters (it schedules nothing).
        let out = path("meta-s3r-tx");
        let line = write_meta(
            &out,
            "tx",
            None,
            transport("s3r"),
            replay_meta(
                crate::s3np::S3R_RELEASE_RULE_KEY,
                crate::s3np::S3R_RELEASE_RULE,
                Some(50_000),
                None,
            ),
        )
        .unwrap();
        for field in provenance.iter().copied().chain([
            "\"arm\":\"s3r\"",
            "\"s3r_release_rule\":\"common_timeline_first_exact_pair_epoch_plus_d_play\"",
            "\"d_play_us\":50000",
        ]) {
            assert!(line.contains(field), "missing {field}: {line}");
        }
        assert!(!line.contains("playout_clock"), "the sender schedules nothing");
        std::fs::remove_file(&out).unwrap();

        // A replay block that would duplicate the S1 block's keys is refused
        // rather than written: an ambiguous meta row is worse than a failed run.
        let out = path("meta-duplicate-keys");
        let error = write_meta(
            &out,
            "rx",
            Some(common),
            transport("s3r"),
            replay_meta(
                crate::s3np::S3R_RELEASE_RULE_KEY,
                crate::s3np::S3R_RELEASE_RULE,
                Some(50_000),
                None,
            ),
        )
        .unwrap_err();
        assert!(error.to_string().contains("duplicate"), "{error}");
        let _ = std::fs::remove_file(&out);
    }
}

#[cfg(test)]
mod phase1_v5_tests {
    use super::*;

    fn header(logical_id: u32, payload_len: usize) -> Header {
        Header {
            version: VERSION,
            track_id: TRACK_PC,
            tier: 2,
            seq: logical_id,
            pts_us: timestamp_us(logical_id as u64, PC_RATE_HZ_V5),
            event_id: logical_id + 1,
            gen_ts_us: 123,
            payload_len: payload_len as u32,
        }
    }

    #[test]
    fn rational_time_and_exact_anchor_hold_for_ten_seconds() {
        assert_eq!(validate_v5_rates(30, 90).unwrap(), 3);
        for frame in 0..300 {
            let tick = anchor_tick(frame, 30, 90).unwrap();
            assert_eq!(tick, 3 * frame);
            assert_eq!(timestamp_us(frame, 30), timestamp_us(tick, 90));
        }
        assert_eq!(deadline_ns(900, 90), 10_000_000_000);
        assert_eq!(nearest_tolerance_us(90), 5_556);
    }

    #[test]
    fn pcm_90hz_distribution_is_exact() {
        let counts: Vec<_> = (0..90)
            .map(|tick| {
                let (start, end) = pcm_sample_bounds(tick, 8_000, 90);
                end - start
            })
            .collect();
        assert_eq!(counts.iter().sum::<u64>(), 8_000);
        assert_eq!(counts.iter().filter(|&&n| n == 89).count(), 80);
        assert_eq!(counts.iter().filter(|&&n| n == 88).count(), 10);
    }

    #[test]
    fn equal_chunk_round_trip_handles_padding_and_out_of_order() {
        let source: Vec<u8> = (0..901).map(|i| (i % 251) as u8).collect();
        let objects = equal_chunks(&source, 7, 178).unwrap();
        let mut r = LogicalReassembler::new(178, 8, 4096, 1_000_000).unwrap();
        let mut complete = None;
        for object in objects.iter().rev() {
            complete = r
                .feed(header(7, object.len()), object, 100)
                .unwrap()
                .or(complete);
        }
        let complete = complete.expect("logical frame completed");
        assert_eq!(complete.header.payload_len as usize, source.len());
        assert_eq!(complete.payload, source);
        assert_eq!(r.stats.frames_completed, 1);
        assert_eq!(r.stats.incomplete_frames, 0);
    }

    #[test]
    fn duplicate_and_missing_chunks_are_accounted() {
        let objects = equal_chunks(&vec![9; 400], 8, 178).unwrap();
        let mut r = LogicalReassembler::new(178, 8, 4096, 1_000_000).unwrap();
        r.feed(header(8, objects[0].len()), &objects[0], 1).unwrap();
        r.feed(header(8, objects[0].len()), &objects[0], 2).unwrap();
        assert_eq!(r.stats.duplicate_chunks, 1);
        assert_eq!(r.finish(), 1);
        assert_eq!(r.stats.incomplete_frames, 1);
    }

    #[test]
    fn inconsistent_total_is_invalid() {
        let objects = equal_chunks(&vec![4; 200], 9, 178).unwrap();
        let mut damaged = objects[1].clone();
        damaged[12..16].copy_from_slice(&3u32.to_le_bytes());
        let mut r = LogicalReassembler::new(178, 8, 4096, 1_000_000).unwrap();
        r.feed(header(9, objects[0].len()), &objects[0], 1).unwrap();
        assert!(r.feed(header(9, damaged.len()), &damaged, 2).is_err());
        assert_eq!(r.stats.invalid_chunks, 1);
    }

    #[test]
    fn reassembly_capacity_eviction_is_accounted() {
        let a = equal_chunks(&vec![1; 200], 1, 178).unwrap();
        let b = equal_chunks(&vec![2; 200], 2, 178).unwrap();
        let mut r = LogicalReassembler::new(178, 1, 4096, 1_000_000).unwrap();
        r.feed(header(1, a[0].len()), &a[0], 1).unwrap();
        r.feed(header(2, b[0].len()), &b[0], 2).unwrap();
        assert_eq!(r.stats.incomplete_frames, 1);
        assert_eq!(r.stats.peak_frames, 1);
    }

    #[test]
    fn logical_frame_byte_bound_is_fail_loud_and_accounted() {
        let objects = equal_chunks(&vec![3; 400], 3, 178).unwrap();
        let mut r = LogicalReassembler::new(178, 8, 200, 1_000_000).unwrap();
        r.feed(header(3, objects[0].len()), &objects[0], 1).unwrap();
        assert!(r.feed(header(3, objects[1].len()), &objects[1], 2).is_err());
        assert_eq!(r.stats.invalid_chunks, 1);
        assert_eq!(r.stats.incomplete_frames, 1);
    }

    #[test]
    fn completed_frames_do_not_accumulate_order_metadata() {
        let object = equal_chunks(&vec![5; 100], 0, 178).unwrap();
        let mut r = LogicalReassembler::new(178, 2, 4096, 1_000_000).unwrap();
        for logical_id in 0_u32..100 {
            let mut one = object[0].clone();
            one[4..8].copy_from_slice(&logical_id.to_le_bytes());
            let completed = r
                .feed(header(logical_id, one.len()), &one, logical_id as u64)
                .unwrap();
            assert!(completed.is_some());
        }
        assert_eq!(r.pending_frames(), 0);
        assert_eq!(r.pending_bytes(), 0);
        assert!(r.insertion_order.is_empty());
    }

    #[test]
    fn v5_meta_uses_hz_names_and_schema_gate() {
        let path = std::env::temp_dir().join(format!(
            "skew-v5-meta-{}-{}.jsonl",
            std::process::id(),
            now_us()
        ));
        {
            JsonlLogger::new(
                &path,
                "v5",
                "moq",
                "tx",
                None,
                0.0,
                0.0,
                0.0,
                10,
                30,
                90,
                1,
                Some(10.0),
                None,
                Some("both"),
                Some(TERM_PROTOCOL_V),
                None,
                None,
                Some(V5Meta {
                    payload_mode: PayloadMode::EqualChunk,
                    representation: Representation::Bin,
                    topology: Topology::Direct,
                    chunk_bytes: 178,
                    queue_policy: None,
                    replay: None,
                }),
            )
            .unwrap();
        }
        let line = std::fs::read_to_string(&path).unwrap();
        assert!(line.contains("\"schema_version\":\"v5\""));
        assert!(line.contains("\"pc_rate_hz\":30"));
        assert!(line.contains("\"haptic_rate_hz\":90"));
        assert!(line.contains("\"payload_mode\":\"equal_chunk\""));
        // Representation is a distinct axis and must survive into the meta row
        // immediately after payload_mode, matching skew_logging.make_meta_v5.
        assert!(line.contains("\"payload_mode\":\"equal_chunk\",\"representation\":\"bin\""));
        // Log schema 5: topology sits between representation and chunk_bytes,
        // the same position skew_logging.make_meta_v5 writes it at, and is
        // written from the declared value with no default.
        assert!(line.contains("\"log_schema_version\":5"));
        assert!(
            line.contains("\"representation\":\"bin\",\"topology\":\"direct\",\"chunk_bytes\":178")
        );
        assert!(!line.contains("\"fps\""));
        std::fs::remove_file(path).unwrap();
    }

    #[test]
    fn measurement_start_records_the_schedule_epoch() {
        // A-4: the MoQ sender hangs every slot deadline off one anchor, and the
        // analyser prefers a recorded epoch over reconstructing it from PC slot
        // 0's t_gen. Without this row the M/Md arms carry the reconstruction,
        // which overestimates t0 by the first slot's scheduling delay.
        let path =
            std::env::temp_dir().join(format!("skew-a4-{}-{}.jsonl", std::process::id(), now_us()));
        {
            let mut logger = JsonlLogger::new(
                &path,
                "a4",
                "moq",
                "tx",
                None,
                0.0,
                0.0,
                0.0,
                10,
                30,
                90,
                1,
                Some(10.0),
                None,
                Some("both"),
                Some(TERM_PROTOCOL_V),
                None,
                None,
                Some(V5Meta {
                    payload_mode: PayloadMode::EqualChunk,
                    representation: Representation::Bin,
                    topology: Topology::Direct,
                    chunk_bytes: 178,
                    queue_policy: None,
                    replay: None,
                }),
            )
            .unwrap();
            logger.log_measurement_start(1_234_567, 7).unwrap();
        }
        let body = std::fs::read_to_string(&path).unwrap();
        // The capture span is part of the record: this writer reads its
        // scheduling base and the log clock separately, so it must declare how
        // far apart they could be rather than assert the gap away (88차 P1-3).
        assert!(body.contains(
            "{\"role\":\"info\",\"event\":\"measurement_start\",\"t0_us\":1234567,\"capture_span_us\":7}"
        ), "got: {body}");
        std::fs::remove_file(path).unwrap();
    }

    #[test]
    fn readiness_records_exact_components_and_rejects_ambiguous_names() {
        let path = std::env::temp_dir().join(format!(
            "skew-readiness-{}-{}.jsonl",
            std::process::id(),
            now_us()
        ));
        {
            let mut logger = JsonlLogger::new(
                &path,
                "ready",
                "moq",
                "rx",
                None,
                0.0,
                0.0,
                0.0,
                10,
                30,
                90,
                1,
                Some(10.0),
                None,
                Some("both"),
                Some(TERM_PROTOCOL_V),
                None,
                None,
                Some(V5Meta {
                    payload_mode: PayloadMode::EqualChunk,
                    representation: Representation::Bin,
                    topology: Topology::Direct,
                    chunk_bytes: 178,
                    queue_policy: None,
                    replay: None,
                }),
            )
            .unwrap();
            logger
                .log_readiness(
                    1_234_567,
                    &[
                        "sender_receiver_session",
                        "pc_subscription",
                        "haptic_subscription",
                    ],
                )
                .unwrap();
            assert!(logger.log_readiness(2, &[]).is_err());
            assert!(logger
                .log_readiness(2, &["pc_subscription", "pc_subscription"])
                .is_err());
            assert!(logger.log_readiness(2, &["pc subscription"]).is_err());
        }
        let body = std::fs::read_to_string(&path).unwrap();
        assert!(body.contains(
            "{\"role\":\"info\",\"event\":\"readiness\",\"t_us\":1234567,\"components\":[\"sender_receiver_session\",\"pc_subscription\",\"haptic_subscription\"]}"
        ), "got: {body}");
        std::fs::remove_file(path).unwrap();
    }

    #[test]
    fn warmup_rows_are_flagged_lifecycle_evidence() {
        let path = std::env::temp_dir().join(format!(
            "skew-warmup-{}-{}.jsonl",
            std::process::id(),
            now_us()
        ));
        {
            let mut logger = JsonlLogger::new(
                &path,
                "warm",
                "moq",
                "tx",
                None,
                0.0,
                0.0,
                0.0,
                10,
                30,
                90,
                1,
                Some(10.0),
                None,
                Some("both"),
                Some(TERM_PROTOCOL_V),
                None,
                None,
                Some(V5Meta {
                    payload_mode: PayloadMode::Frame,
                    representation: Representation::Bin,
                    topology: Topology::Relay,
                    chunk_bytes: 178,
                    queue_policy: None,
                    replay: None,
                }),
            )
            .unwrap();
            let seq = warmup_seq(7).unwrap();
            logger
                .try_log_warmup_tx(
                    "pc",
                    2,
                    seq,
                    233_333,
                    8,
                    10,
                    1_000_000,
                    1_000_010,
                    Some((1, 2, 3)),
                )
                .unwrap();
            logger
                .try_log_warmup_rx("haptic", 0, seq, 233_333, 8, 10, 1_000_000, 1_000_020)
                .unwrap();
            assert!(logger
                .try_log_warmup_tx("pc", 2, 7, 0, 1, 10, 1, 2, None,)
                .is_err());
        }
        let body = std::fs::read_to_string(&path).unwrap();
        assert!(body.contains("\"event\":\"warmup_tx\""));
        assert!(body.contains("\"seq\":2147483655"));
        assert!(body.contains("\"group_id\":1,\"subgroup_id\":2,\"object_id\":3"));
        assert!(body.contains("\"event\":\"warmup_rx\""));
        std::fs::remove_file(path).unwrap();
    }

    #[test]
    fn load_frames_checked_rejects_representation_mismatch() {
        let dir = std::env::temp_dir().join(format!(
            "skew-rep-check-{}-{}",
            std::process::id(),
            now_us()
        ));
        std::fs::create_dir_all(&dir).unwrap();
        std::fs::write(dir.join("f0000.bin"), b"payload").unwrap();
        let dir_str = dir.to_str().unwrap();

        // Declared bin over a bin tier: accepted.
        assert_eq!(
            load_frames_checked(dir_str, Representation::Bin)
                .unwrap()
                .len(),
            1
        );
        // Declared draco over the same bin tier: rejected, because the wire
        // payload is opaque and nothing else would reveal the mislabelling.
        let err = load_frames_checked(dir_str, Representation::Draco).unwrap_err();
        assert!(err.to_string().contains("representation=draco"), "{err}");

        std::fs::remove_dir_all(&dir).unwrap();
    }
}

// ---- A2: transport-accept tap ----------------------------------------------
//
// `moq_transport::accept_trace` invokes the observer on the publisher
// forwarding task, i.e. on the transport hot path. The observer therefore does
// exactly two things: read the monotonic clock, and `try_send` into a bounded
// channel. It never blocks, never locks, never touches the filesystem. If the
// channel is full the record is dropped and counted; the count is written to
// the log at shutdown so a run with lossy instrumentation is identifiable
// rather than silently short.
//
// What is captured is a transport-accept time, not an on-the-wire time. Under
// congestion it follows QUIC send backpressure closely because flow-control
// credit is the binding constraint; outside congestion it degenerates to an
// application handoff time.

use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::Arc;
use std::time::Duration;

/// Track identity for an accept record without allocating for the common tracks.
#[derive(Debug, Clone)]
pub enum TrackTag {
    Pc,
    Haptic,
    Other(String),
}

impl TrackTag {
    fn from_name(name: &str) -> Self {
        match name {
            "pc" => TrackTag::Pc,
            "haptic" => TrackTag::Haptic,
            other => TrackTag::Other(other.to_string()),
        }
    }

    pub fn as_str(&self) -> &str {
        match self {
            TrackTag::Pc => "pc",
            TrackTag::Haptic => "haptic",
            TrackTag::Other(s) => s.as_str(),
        }
    }
}

/// One object's transport-accept observation, moved off the transport path.
#[derive(Debug, Clone)]
pub struct AcceptRec {
    pub track: TrackTag,
    /// Track alias negotiated for this concrete subscription. S3 uses it to
    /// disambiguate repeated subscriptions to the same wire track name.
    pub track_alias: u64,
    pub group_id: u64,
    pub subgroup_id: u64,
    pub object_id: u64,
    /// Transport-accept time (µs, monotonic). Not an on-the-wire time.
    pub t_accept: u64,
    pub size: usize,
}

/// Instrumentation-integrity counters, shared between the observer (transport
/// task), the drain task, and the shutdown path.
///
/// These exist to separate two situations the analyzer must never conflate:
///
/// * **Instrumentation defect** — the hook fired but the record was lost
///   (`dropped_full`, `dropped_closed`, or `written < enqueued`). Any accept
///   coverage shortfall is then an artefact and the run's A2 component is
///   unusable.
/// * **Transport fact** — the hook never fired for an object because QUIC
///   never accepted it (it was still in the send path at shutdown). The
///   instrumentation is intact and a coverage shortfall is a *finding*, not a
///   defect.
///
/// The instrumentation is intact iff
/// `callbacks == written && dropped_full == 0 && dropped_closed == 0 && drain_complete`.
#[derive(Debug, Default)]
pub struct AcceptCounters {
    /// Times `on_object_accepted` was invoked by the transport.
    callbacks: AtomicU64,
    /// Records successfully placed on the channel.
    enqueued: AtomicU64,
    /// Records actually written to the JSONL file.
    written: AtomicU64,
    /// Records discarded because the bounded channel was full.
    dropped_full: AtomicU64,
    /// Records discarded because the tap was closed (shutdown) or the
    /// receiver was gone.
    dropped_closed: AtomicU64,
    /// Writes or flushes that returned an I/O error.
    io_errors: AtomicU64,
    /// Set at shutdown: stop enqueuing so the in-flight set becomes finite.
    closed: AtomicBool,
    /// Incremented on entry to and exit from the observer body, so the
    /// shutdown path can tell whether any callback is still mid-flight.
    in_flight: AtomicU64,
}

/// Immutable snapshot of [`AcceptCounters`] plus the drain outcome.
#[derive(Debug, Clone, Copy)]
pub struct AcceptSnapshot {
    pub callbacks: u64,
    pub enqueued: u64,
    pub written: u64,
    pub dropped_full: u64,
    pub dropped_closed: u64,
    /// Records whose write or flush returned an I/O error. Never counted as
    /// `written`, so an I/O failure can only ever make `intact` false.
    pub io_errors: u64,
    /// Callbacks that were still inside the observer body when the snapshot was
    /// taken. Such a callback has already incremented `callbacks` but has not
    /// yet reached its exit counter, so it is the exact reconciliation term for
    /// conservation leg 1. In a correct shutdown this is 0, because producers
    /// are aborted and joined first.
    pub in_flight: u64,
    pub drain_complete: bool,
    /// Producers were observed to have stopped calling the hook before the
    /// snapshot was taken (the callback counter held steady with nothing
    /// mid-body). This is a *confirmation on top of* a successful join, never a
    /// substitute for one — see `producers_joined`.
    pub producers_quiesced: bool,
    /// Every producer task was provably joined (or never started). False means
    /// a handle was detached after a join timeout, or a task panicked, so no
    /// quiescence observation can be trusted.
    pub producers_joined: bool,
    /// Per-producer join outcome, for diagnosing which one failed.
    pub session_join: JoinOutcome,
    pub ns_join: JoinOutcome,
    pub capacity: usize,
}

impl AcceptSnapshot {
    /// Records that were enqueued but neither confirmed written nor charged to
    /// an I/O error — i.e. still sitting in the queue when the drain deadline
    /// expired. Non-zero means the accept population is short.
    pub fn unwritten(&self) -> u64 {
        self.enqueued
            .saturating_sub(self.written)
            .saturating_sub(self.io_errors)
    }

    /// A2-c R4 conservation law, in two independent legs:
    ///
    /// Sum of the three exits a callback can take.
    pub fn exits(&self) -> u64 {
        self.enqueued + self.dropped_full + self.dropped_closed
    }

    /// A2-c R4 conservation law, in three real legs:
    ///
    /// 1. `callbacks >= exits` — always required. The snapshot read order makes
    ///    this hold for any honest counter set, so a violation means genuine
    ///    double counting or corruption.
    /// 2. `callbacks == exits` — required **when the run claims to be settled**
    ///    (`in_flight == 0` and producers quiesced). This is the strict form and
    ///    the one that matters for a run we intend to use.
    /// 3. `written + io_errors <= enqueued` — the drain cannot have accounted
    ///    for more records than were ever enqueued.
    ///
    /// None is satisfied by construction. A mid-race snapshot legitimately has
    /// `callbacks > exits`; it is not called a conservation violation, because
    /// it is already disqualified by `producers_quiesced == false`.
    pub fn conservation_ok(&self) -> bool {
        if self.callbacks < self.exits() {
            return false;
        }
        if self.in_flight == 0
            && self.producers_joined
            && self.producers_quiesced
            && self.callbacks != self.exits()
        {
            return false;
        }
        self.written + self.io_errors <= self.enqueued
    }

    /// True iff every hook invocation provably reached the file.
    ///
    /// Deliberately conservative: any unexplained counter, any lost record, any
    /// I/O error, an incomplete drain, or producers that were still running at
    /// snapshot time all force this to false. A false-positive here would let a
    /// defective run masquerade as a finding, which is the failure mode this
    /// whole structure exists to prevent.
    pub fn intact(&self) -> bool {
        self.callbacks == self.written
            && self.dropped_full == 0
            && self.dropped_closed == 0
            && self.io_errors == 0
            && self.unwritten() == 0
            && self.in_flight == 0
            && self.drain_complete
            && self.producers_joined
            && self.producers_quiesced
            && self.conservation_ok()
    }

    /// Inner JSON for `JsonlLogger::log_info` (no braces). Every exit path —
    /// normal, signal, and error — emits exactly this shape, so the analyzer
    /// never has to branch on how the run ended.
    pub fn info_body(&self) -> String {
        format!(
            "\"event\":\"accept_trace\",\"accept_callbacks\":{},\"accept_enqueued\":{},\"accept_written\":{},\"accept_unwritten\":{},\"dropped_full\":{},\"dropped_closed\":{},\"io_errors\":{},\"in_flight\":{},\"drain_complete\":{},\"producers_joined\":{},\"producers_quiesced\":{},\"session_join\":\"{}\",\"ns_join\":\"{}\",\"conservation_ok\":{},\"accept_intact\":{},\"accept_capacity\":{}",
            self.callbacks, self.enqueued, self.written, self.unwritten(),
            self.dropped_full, self.dropped_closed, self.io_errors, self.in_flight,
            self.drain_complete, self.producers_joined, self.producers_quiesced,
            self.session_join.as_str(), self.ns_join.as_str(), self.conservation_ok(),
            self.intact(), self.capacity
        )
    }
}

/// Bounded, non-blocking observer installed into `moq_transport::accept_trace`.
pub struct AcceptTap {
    tx: tokio::sync::mpsc::Sender<AcceptRec>,
    c: Arc<AcceptCounters>,
}

impl moq_transport::accept_trace::AcceptObserver for AcceptTap {
    fn on_object_accepted(&self, ev: &moq_transport::accept_trace::ObjectAccepted<'_>) {
        // Runs on the transport forwarding task: clock read, one try_send, a
        // few relaxed atomics. Never blocks, never locks, never does I/O.
        //
        // `in_flight` brackets the whole body so the shutdown path can wait for
        // stragglers that entered before `closed` was set (A2-c R2/R5).
        self.c.in_flight.fetch_add(1, Ordering::SeqCst);
        self.c.callbacks.fetch_add(1, Ordering::SeqCst);

        // Once closed, stop enqueuing so the shutdown path has a finite set to
        // drain. Objects accepted after this point are counted, not recorded.
        if self.c.closed.load(Ordering::Acquire) {
            self.c.dropped_closed.fetch_add(1, Ordering::SeqCst);
            self.c.in_flight.fetch_sub(1, Ordering::SeqCst);
            return;
        }

        // Timestamp with the same clock and epoch as the app's t_gen / t_send,
        // so the analyzer joins without any anchor correction.
        let t_accept = now_us();
        let rec = AcceptRec {
            track: TrackTag::from_name(ev.track_name),
            track_alias: ev.track_alias,
            group_id: ev.group_id,
            subgroup_id: ev.subgroup_id,
            object_id: ev.object_id,
            t_accept,
            size: ev.payload_bytes,
        };
        match self.tx.try_send(rec) {
            Ok(()) => {
                self.c.enqueued.fetch_add(1, Ordering::SeqCst);
            }
            Err(tokio::sync::mpsc::error::TrySendError::Full(_)) => {
                self.c.dropped_full.fetch_add(1, Ordering::SeqCst);
            }
            Err(tokio::sync::mpsc::error::TrySendError::Closed(_)) => {
                self.c.dropped_closed.fetch_add(1, Ordering::SeqCst);
            }
        }
        self.c.in_flight.fetch_sub(1, Ordering::SeqCst);
    }
}

/// Outcome of joining one producer task.
///
/// `producers_quiesced` (the callback counter holding steady) is a *check on
/// top of* a successful join, never a substitute for one: a detached task that
/// happens to be idle for a few milliseconds looks identical to a joined one.
/// So the join result is recorded explicitly and gates `accept_intact`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum JoinOutcome {
    /// Task was never spawned (setup failed earlier). Nothing to join.
    NotStarted,
    /// Task future ran to completion and was joined.
    Completed,
    /// Task was aborted and the abort was joined — the normal shutdown path.
    Cancelled,
    /// Task panicked. It is finished, but this is a defect.
    Panicked,
    /// Join budget expired. The handle is detached and the task may still be
    /// running, so nothing downstream may be trusted.
    TimedOut,
    /// Already consumed elsewhere (e.g. the error branch observed it finish).
    /// Recorded so the finalizer never re-polls a completed `JoinHandle`,
    /// which panics.
    AlreadyJoined,
}

impl JoinOutcome {
    pub fn as_str(self) -> &'static str {
        match self {
            JoinOutcome::NotStarted => "not_started",
            JoinOutcome::Completed => "completed",
            JoinOutcome::Cancelled => "cancelled",
            JoinOutcome::Panicked => "panicked",
            JoinOutcome::TimedOut => "timed_out",
            JoinOutcome::AlreadyJoined => "already_joined",
        }
    }

    /// Whether the task is provably finished and its future dropped, so it can
    /// no longer invoke an accept callback.
    pub fn is_complete(self) -> bool {
        matches!(
            self,
            JoinOutcome::NotStarted
                | JoinOutcome::Completed
                | JoinOutcome::Cancelled
                | JoinOutcome::AlreadyJoined
        )
    }

    /// Classify a `JoinHandle` result.
    pub fn from_join_result<T>(r: &std::result::Result<T, tokio::task::JoinError>) -> Self {
        match r {
            Ok(_) => JoinOutcome::Completed,
            Err(e) if e.is_panic() => JoinOutcome::Panicked,
            Err(_) => JoinOutcome::Cancelled,
        }
    }
}

/// Join outcomes for every producer that could invoke an accept callback.
#[derive(Debug, Clone, Copy)]
pub struct ProducerJoins {
    pub session: JoinOutcome,
    pub ns: JoinOutcome,
}

impl ProducerJoins {
    /// No producers were ever started — nothing can call back.
    pub fn none_started() -> Self {
        Self {
            session: JoinOutcome::NotStarted,
            ns: JoinOutcome::NotStarted,
        }
    }

    pub fn all_complete(self) -> bool {
        self.session.is_complete() && self.ns.is_complete()
    }
}

/// Abort and join one producer within `budget`, never re-polling a handle whose
/// result was already observed.
///
/// `already` carries the outcome if some earlier `select!` arm already drove
/// this handle to completion; a completed `tokio::task::JoinHandle` panics when
/// polled again, so this must not be bypassed.
pub async fn join_producer<T>(
    handle: Option<tokio::task::JoinHandle<T>>,
    already: Option<JoinOutcome>,
    budget: Duration,
) -> JoinOutcome {
    if let Some(o) = already {
        return o;
    }
    let Some(h) = handle else {
        return JoinOutcome::NotStarted;
    };
    h.abort();
    match tokio::time::timeout(budget, h).await {
        Ok(r) => JoinOutcome::from_join_result(&r),
        Err(_) => JoinOutcome::TimedOut,
    }
}

/// Arm the last-resort finalizer watchdog.
///
/// If the finalizer wedges — e.g. inside a synchronous sink write, which
/// `abort` cannot preempt — this exits the process with
/// [`EXIT_WATCHDOG`] so a matrix runner's `pkill` + `wait` cannot hang forever.
/// It deliberately does not touch the logger mutex, which may be the thing that
/// is stuck; every tx record was already flushed at write time, so the A3
/// no-truncation guarantee still holds.
///
/// Cancel by aborting the returned handle.
pub fn spawn_finalize_watchdog(budget: Duration) -> tokio::task::JoinHandle<()> {
    tokio::spawn(async move {
        tokio::time::sleep(budget).await;
        eprintln!("[tx] FATAL: finalizer exceeded {budget:?}; exiting {EXIT_WATCHDOG}");
        std::process::exit(EXIT_WATCHDOG);
    })
}

/// Exit code: the finalizer could not complete honestly — a producer join
/// timed out or panicked, or the stats/shutdown record could not be written.
/// The run's instrumentation must not be trusted.
pub const EXIT_FINALIZE_FAILED: i32 = 2;

/// Exit code: the finalizer watchdog fired.
pub const EXIT_WATCHDOG: i32 = 3;

/// Exit code: a receiver drain task failed or panicked. Reception is incomplete.
pub const EXIT_RX_DRAIN_ERROR: i32 = 4;

/// Exit code: the receiver's session ended before both tracks were fully
/// drained. Distinct from a clean end-of-track FIN.
pub const EXIT_RX_SESSION_ENDED: i32 = 5;

/// Exit code: the receiver hit `--max-duration`. This is **incomplete
/// reception**, not a normal completion: the publisher never closed the tracks.
pub const EXIT_RX_TIMEOUT: i32 = 6;

/// Exit code: a track was cancelled and completeness could not be established.
/// `ServeError::Cancel` is the library's generic teardown state, so it cannot
/// be read as a clean end-of-track on its own.
pub const EXIT_RX_CANCELLED_INCOMPLETE: i32 = 7;

/// Exit code: a track that was expected to carry objects received exactly
/// zero. No loss rate explains this, so unlike a partial shortfall it is an
/// unambiguous failure of that subscription.
pub const EXIT_RX_NO_OBJECTS: i32 = 9;

/// Exit code: a received header failed validation (version, track identity, or
/// declared length). The rx log's measurement integrity is compromised.
pub const EXIT_RX_HEADER_INVALID: i32 = 8;

/// Exit code: an L2 device sink (PC Wayland, haptic ALSA) could not start
/// before the run. The receiver wrote ONE machine-readable stderr line
/// `L2_DEVICE_START_FAILURE {json}` (`l2_output::L2DeviceStartFailure`:
/// track, sink, stage, timeout, whether the lane thread exited and so the
/// device is closed, the start point relative to the session) before
/// exiting; the L2 file holds no meta row.
pub const EXIT_L2_DEVICE_START_FAILED: i32 = 10;

/// Destination for drained accept records.
///
/// Exists so the drain path is generic over the sink: production uses
/// `JsonlLogger`, tests inject a writer that fails, which is the only way to
/// exercise the I/O-error branch deterministically (A2-c R3/R5). Generic, not
/// `dyn`, so there is no dynamic dispatch and the tx logging path is untouched.
pub trait AcceptSink: Send + 'static {
    fn write_accept(&mut self, rec: &AcceptRec) -> std::io::Result<()>;
    fn flush_accept(&mut self) -> std::io::Result<()>;
}

impl AcceptSink for JsonlLogger {
    fn write_accept(&mut self, rec: &AcceptRec) -> std::io::Result<()> {
        self.log_accept(
            rec.track.as_str(),
            rec.group_id,
            rec.subgroup_id,
            rec.object_id,
            rec.t_accept,
            rec.size,
        )
    }
    fn flush_accept(&mut self) -> std::io::Result<()> {
        self.try_flush()
    }
}

/// Owns the installed tap and its drain task, and provides the **bounded**
/// finalizer that every exit path in the sender goes through.
///
/// Shutdown order (A2-c R2 — producers first, then the tap):
///   1. the caller has already aborted **and joined** the session / namespace
///      tasks, so no forwarding future exists that could start a new callback;
///   2. wait for any callback still mid-body to leave (`in_flight` → 0) and for
///      the callback counter to hold steady — recorded as `producers_quiesced`;
///   3. close the tap, so the in-flight record set is finite;
///   4. tell the drain task to flush the remainder and join it;
///   5. return a snapshot including the conservation checks.
///
/// Every wait is deadline-bounded: a matrix run must never be able to wedge here.
pub struct AcceptTrace {
    counters: Arc<AcceptCounters>,
    capacity: usize,
    stop: std::sync::Mutex<Option<tokio::sync::oneshot::Sender<()>>>,
    handle: std::sync::Mutex<Option<tokio::task::JoinHandle<()>>>,
    done: AtomicBool,
}

impl AcceptTrace {
    /// Install the process-global observer and spawn the drain task.
    ///
    /// Must be called before the MoQ session exists, so that no object can be
    /// forwarded before the observer is live.
    pub fn install<S: AcceptSink>(
        capacity: usize,
        sink: Arc<std::sync::Mutex<S>>,
    ) -> anyhow::Result<Arc<Self>> {
        let (tx, rx) = tokio::sync::mpsc::channel::<AcceptRec>(capacity);
        let counters = Arc::new(AcceptCounters::default());
        let tap = Arc::new(AcceptTap {
            tx,
            c: counters.clone(),
        });
        moq_transport::accept_trace::set_observer(tap)
            .map_err(|_| anyhow::anyhow!("accept_trace observer already installed"))?;

        let (stop_tx, stop_rx) = tokio::sync::oneshot::channel();
        let handle = tokio::spawn(drain_task(rx, stop_rx, sink, counters.clone()));

        Ok(Arc::new(Self {
            counters,
            capacity,
            stop: std::sync::Mutex::new(Some(stop_tx)),
            handle: std::sync::Mutex::new(Some(handle)),
            done: AtomicBool::new(false),
        }))
    }

    /// Test-only constructor: same machinery, no global observer. Lets the unit
    /// tests drive the tap directly and run several instances in one process.
    #[cfg(test)]
    fn install_local<S: AcceptSink>(
        capacity: usize,
        sink: Arc<std::sync::Mutex<S>>,
    ) -> (Arc<Self>, Arc<AcceptTap>) {
        let (tx, rx) = tokio::sync::mpsc::channel::<AcceptRec>(capacity);
        let counters = Arc::new(AcceptCounters::default());
        let tap = Arc::new(AcceptTap {
            tx,
            c: counters.clone(),
        });
        let (stop_tx, stop_rx) = tokio::sync::oneshot::channel();
        let handle = tokio::spawn(drain_task(rx, stop_rx, sink, counters.clone()));
        (
            Arc::new(Self {
                counters,
                capacity,
                stop: std::sync::Mutex::new(Some(stop_tx)),
                handle: std::sync::Mutex::new(Some(handle)),
                done: AtomicBool::new(false),
            }),
            tap,
        )
    }

    /// Read the counters into a snapshot.
    ///
    /// **Read order is load-bearing.** The observer increments `callbacks`
    /// first and its exit counter last, so the snapshot must read the exit
    /// counters *first* and `callbacks` *last*. That guarantees
    /// `callbacks >= enqueued + dropped_full + dropped_closed` even while
    /// callbacks are still arriving: any callback included in an exit counter
    /// necessarily incremented `callbacks` earlier, hence before this read.
    ///
    /// Reading in the opposite order lets the snapshot see an exit without its
    /// callback and report a conservation violation that never happened — which
    /// is exactly what the straggler test caught.
    fn snapshot(
        &self,
        drain_complete: bool,
        producers_quiesced: bool,
        joins: ProducerJoins,
    ) -> AcceptSnapshot {
        let enqueued = self.counters.enqueued.load(Ordering::SeqCst);
        let dropped_full = self.counters.dropped_full.load(Ordering::SeqCst);
        let dropped_closed = self.counters.dropped_closed.load(Ordering::SeqCst);
        let written = self.counters.written.load(Ordering::SeqCst);
        let io_errors = self.counters.io_errors.load(Ordering::SeqCst);
        let in_flight = self.counters.in_flight.load(Ordering::SeqCst);
        // Last, for the ordering argument above.
        let callbacks = self.counters.callbacks.load(Ordering::SeqCst);
        AcceptSnapshot {
            callbacks,
            enqueued,
            written,
            dropped_full,
            dropped_closed,
            io_errors,
            in_flight,
            drain_complete,
            producers_quiesced,
            producers_joined: joins.all_complete(),
            session_join: joins.session,
            ns_join: joins.ns,
            capacity: self.capacity,
        }
    }

    /// Wait until no callback is mid-body and the callback count has stopped
    /// moving, or until `deadline`. Returns whether quiescence was observed.
    ///
    /// The caller must already have aborted and joined the producer tasks; this
    /// only confirms it, so that `producers_quiesced` is an observation rather
    /// than an assumption.
    async fn await_quiescence(&self, deadline: tokio::time::Instant) -> bool {
        const STABLE_SAMPLES: u32 = 3;
        let mut stable = 0u32;
        let mut last = self.counters.callbacks.load(Ordering::SeqCst);
        loop {
            tokio::time::sleep(Duration::from_millis(2)).await;
            let now = self.counters.callbacks.load(Ordering::SeqCst);
            let idle = self.counters.in_flight.load(Ordering::SeqCst) == 0;
            if idle && now == last {
                stable += 1;
                if stable >= STABLE_SAMPLES {
                    return true;
                }
            } else {
                stable = 0;
            }
            last = now;
            if tokio::time::Instant::now() >= deadline {
                return false;
            }
        }
    }

    /// Quiesce producers, close the tap, drain, and join — all within `budget`.
    ///
    /// Idempotent: only the first caller gets `Some(snapshot)`. In the sender
    /// there is exactly one caller (the single finalizer in `main`), so this
    /// guard is defence in depth rather than the primary mechanism.
    pub async fn shutdown(&self, budget: Duration, joins: ProducerJoins) -> Option<AcceptSnapshot> {
        if self.done.swap(true, Ordering::SeqCst) {
            return None;
        }
        let deadline = tokio::time::Instant::now() + budget;

        // 2. Confirm producers have stopped. Bounded by a third of the budget:
        //    if they have not stopped, say so rather than waiting them out.
        let quiesce_deadline = std::cmp::min(deadline, tokio::time::Instant::now() + budget / 3);
        let producers_quiesced = self.await_quiescence(quiesce_deadline).await;

        // 3. No further enqueues: the record set is now finite.
        self.counters.closed.store(true, Ordering::SeqCst);

        // Any callback that passed the `closed` check before step 3 is still
        // bracketed by `in_flight`; let it finish its try_send so `enqueued`
        // is final before the drain task decides it is done.
        let straggler_deadline = std::cmp::min(
            deadline,
            tokio::time::Instant::now() + Duration::from_millis(50),
        );
        while self.counters.in_flight.load(Ordering::SeqCst) != 0 {
            if tokio::time::Instant::now() >= straggler_deadline {
                break;
            }
            tokio::time::sleep(Duration::from_millis(1)).await;
        }

        // 4. Tell the drain task to flush what is left and exit.
        if let Some(tx) = self.stop.lock().ok().and_then(|mut g| g.take()) {
            let _ = tx.send(());
        }

        // Join under a hard guard. If the task is wedged inside the sink's
        // synchronous I/O, abort cannot preempt it, so the guard expiring means
        // "unknown", which `drain_complete=false` correctly reports.
        let handle = self.handle.lock().ok().and_then(|mut g| g.take());
        let mut joined = false;
        if let Some(mut h) = handle {
            let remaining = deadline.saturating_duration_since(tokio::time::Instant::now())
                + Duration::from_millis(500);
            match tokio::time::timeout(remaining, &mut h).await {
                Ok(Ok(())) => joined = true,
                Ok(Err(_)) => {} // drain task panicked
                Err(_) => {
                    h.abort();
                    let _ = tokio::time::timeout(Duration::from_millis(200), h).await;
                }
            }
        }

        // `drain_complete` means the drain task finished and *accounted for*
        // every enqueued record — written or failed. It must not be conflated
        // with "no I/O errors", which `io_errors` reports separately; folding
        // them together would hide which defect actually occurred.
        let written = self.counters.written.load(Ordering::SeqCst);
        let io_errors = self.counters.io_errors.load(Ordering::SeqCst);
        let enqueued = self.counters.enqueued.load(Ordering::SeqCst);
        let accounted = written + io_errors >= enqueued;
        Some(self.snapshot(joined && accounted, producers_quiesced, joins))
    }
}

/// Writes accept records to the JSONL file, off the transport path.
///
/// Batches so that the logger mutex — shared with the pc/haptic send loops — is
/// taken once per burst rather than once per record. The lock is never held
/// across an await.
async fn drain_task<S: AcceptSink>(
    mut rx: tokio::sync::mpsc::Receiver<AcceptRec>,
    stop_rx: tokio::sync::oneshot::Receiver<()>,
    sink: Arc<std::sync::Mutex<S>>,
    counters: Arc<AcceptCounters>,
) {
    const BATCH: usize = 256;
    let mut batch: Vec<AcceptRec> = Vec::with_capacity(BATCH);
    let mut stop_rx = stop_rx;

    // Phase 1: normal operation.
    let budget = loop {
        tokio::select! {
            biased;
            _ = &mut stop_rx => break Duration::from_secs(2),
            got = rx.recv() => match got {
                Some(first) => {
                    batch.push(first);
                    while batch.len() < BATCH {
                        match rx.try_recv() {
                            Ok(r) => batch.push(r),
                            Err(_) => break,
                        }
                    }
                    write_batch(&sink, &counters, &mut batch);
                }
                // Sender side gone entirely (tap dropped): nothing more can arrive.
                None => return,
            },
        }
    };

    // Phase 2: bounded final drain. `closed` and the straggler wait in
    // `shutdown` have already made `enqueued` final, so this only has to let
    // `written` (plus `io_errors`) account for it — never past the deadline.
    let deadline = tokio::time::Instant::now() + budget;
    let mut stable = 0u32;
    loop {
        while batch.len() < BATCH {
            match rx.try_recv() {
                Ok(r) => batch.push(r),
                Err(_) => break,
            }
        }
        if !batch.is_empty() {
            write_batch(&sink, &counters, &mut batch);
            continue;
        }
        // Accounted for iff every enqueued record was either written or failed.
        let accounted = counters.written.load(Ordering::SeqCst)
            + counters.io_errors.load(Ordering::SeqCst)
            >= counters.enqueued.load(Ordering::SeqCst);
        if accounted && counters.in_flight.load(Ordering::SeqCst) == 0 {
            // Require the queue to stay empty across consecutive polls rather
            // than returning on a single instantaneous observation, which was
            // the A2-c straggler hole.
            stable += 1;
            if stable >= 3 {
                return;
            }
        } else {
            stable = 0;
        }
        if tokio::time::Instant::now() >= deadline {
            return;
        }
        tokio::time::sleep(Duration::from_millis(1)).await;
    }
}

/// Writes one batch, counting only records that the sink actually accepted.
///
/// A record is `written` only if both its write and the subsequent flush
/// succeeded. If the flush fails we cannot tell which records reached the file,
/// so the whole batch is charged to `io_errors` — deliberately conservative:
/// an I/O failure must never be able to make a run look intact.
fn write_batch<S: AcceptSink>(
    sink: &Arc<std::sync::Mutex<S>>,
    counters: &Arc<AcceptCounters>,
    batch: &mut Vec<AcceptRec>,
) {
    if batch.is_empty() {
        return;
    }
    // Tolerate a poisoned mutex: the records still belong in the file.
    let mut lg = match sink.lock() {
        Ok(g) => g,
        Err(poisoned) => poisoned.into_inner(),
    };
    let mut ok = 0u64;
    let mut failed = 0u64;
    for r in batch.drain(..) {
        match lg.write_accept(&r) {
            Ok(()) => ok += 1,
            Err(_) => failed += 1,
        }
    }
    let flush_failed = lg.flush_accept().is_err();
    drop(lg);

    if flush_failed {
        counters.io_errors.fetch_add(ok + failed, Ordering::SeqCst);
    } else {
        counters.written.fetch_add(ok, Ordering::SeqCst);
        counters.io_errors.fetch_add(failed, Ordering::SeqCst);
    }
}

// ---- A2-c R5: deterministic shutdown tests ---------------------------------
//
// These exist because the straggler and concurrent-shutdown branches were
// previously reasoned-correct but never executed. Each test *forces* its branch
// instead of hoping to observe it.

#[cfg(test)]
mod s3_run_ended_code_tests {
    use super::S3_RUN_ENDED_REQUEST_ERROR_CODE;
    use moq_transport::message::RequestErrorCode;

    /// Map one registry variant to the code it must encode as.
    ///
    /// The `match` is EXHAUSTIVE over `RequestErrorCode`, and the enum is
    /// neither `#[non_exhaustive]` nor otherwise open, so adding a variant
    /// upstream makes this test module fail to COMPILE. That is the only
    /// automatic part: the array in the test below is hand-written and a new
    /// variant must be added to it BY HAND (the compile error points here).
    /// Nothing in this file can discover a new variant on its own.
    fn registry_code(code: RequestErrorCode) -> u64 {
        match code {
            RequestErrorCode::InternalError => 0x0,
            RequestErrorCode::Unauthorized => 0x1,
            RequestErrorCode::Timeout => 0x2,
            RequestErrorCode::NotSupported => 0x3,
            RequestErrorCode::MalformedAuthToken => 0x4,
            RequestErrorCode::ExpiredAuthToken => 0x5,
            RequestErrorCode::DoesNotExist => 0x10,
            RequestErrorCode::InvalidRange => 0x11,
            RequestErrorCode::MalformedTrack => 0x12,
            RequestErrorCode::DuplicateSubscription => 0x19,
            RequestErrorCode::Uninterested => 0x20,
            RequestErrorCode::PrefixOverlap => 0x30,
            RequestErrorCode::InvalidJoiningRequestId => 0x32,
        }
    }

    /// The run-ended signal only works if it can never collide with a code
    /// moq-transport itself can produce. The registry entries are listed by
    /// hand here; `registry_code` above is what stops that list from silently
    /// falling behind, because a new upstream variant breaks its exhaustive
    /// match at compile time and the list must then be extended by hand.
    #[test]
    fn run_ended_code_is_outside_the_request_error_registry() {
        let registry = [
            RequestErrorCode::InternalError,
            RequestErrorCode::Unauthorized,
            RequestErrorCode::Timeout,
            RequestErrorCode::NotSupported,
            RequestErrorCode::MalformedAuthToken,
            RequestErrorCode::ExpiredAuthToken,
            RequestErrorCode::DoesNotExist,
            RequestErrorCode::InvalidRange,
            RequestErrorCode::MalformedTrack,
            RequestErrorCode::DuplicateSubscription,
            RequestErrorCode::Uninterested,
            RequestErrorCode::PrefixOverlap,
            RequestErrorCode::InvalidJoiningRequestId,
        ];
        let codes: Vec<u64> = registry.into_iter().map(u64::from).collect();
        // Every listed variant encodes as the code the exhaustive map says it
        // does, so the array and the compile-time-checked map agree.
        assert_eq!(
            codes,
            registry.into_iter().map(registry_code).collect::<Vec<u64>>(),
            "a listed variant does not encode as its registry code"
        );
        assert_eq!(
            codes,
            vec![0x0, 0x1, 0x2, 0x3, 0x4, 0x5, 0x10, 0x11, 0x12, 0x19, 0x20, 0x30, 0x32],
            "the registry changed; re-check the run-ended code for collisions"
        );
        assert!(
            !codes.contains(&S3_RUN_ENDED_REQUEST_ERROR_CODE),
            "run-ended code {S3_RUN_ENDED_REQUEST_ERROR_CODE:#x} collides with the registry"
        );
        // Pinned so the two sides of the wire cannot drift apart silently.
        assert_eq!(S3_RUN_ENDED_REQUEST_ERROR_CODE, 0x5343);
        // `ServeError::Closed` is the only variant that reaches the wire
        // unchanged; anything else would be remapped to a registry code.
        assert_eq!(
            moq_transport::serve::ServeError::Closed(S3_RUN_ENDED_REQUEST_ERROR_CODE).code(),
            S3_RUN_ENDED_REQUEST_ERROR_CODE
        );
    }
}

#[cfg(test)]
mod accept_shutdown_tests {
    use super::*;
    use moq_transport::accept_trace::{AcceptObserver, ObjectAccepted};
    use std::sync::atomic::AtomicUsize;

    /// Sink that records everything in memory and can be switched to failing.
    struct MemSink {
        lines: Vec<String>,
        fail_writes: bool,
        fail_flush: bool,
    }

    impl MemSink {
        fn new() -> Self {
            Self {
                lines: Vec::new(),
                fail_writes: false,
                fail_flush: false,
            }
        }
    }

    impl AcceptSink for MemSink {
        fn write_accept(&mut self, rec: &AcceptRec) -> std::io::Result<()> {
            if self.fail_writes {
                return Err(std::io::Error::new(
                    std::io::ErrorKind::Other,
                    "injected write failure",
                ));
            }
            self.lines
                .push(format!("{}:{}", rec.track.as_str(), rec.object_id));
            Ok(())
        }
        fn flush_accept(&mut self) -> std::io::Result<()> {
            if self.fail_flush {
                return Err(std::io::Error::new(
                    std::io::ErrorKind::Other,
                    "injected flush failure",
                ));
            }
            Ok(())
        }
    }

    fn fire(tap: &Arc<AcceptTap>, object_id: u64) {
        tap.on_object_accepted(&ObjectAccepted::new("pc", 0, 0, 0, object_id, 100));
    }

    /// Baseline: everything written, all invariants hold, `intact` is true.
    #[tokio::test]
    async fn clean_shutdown_is_intact() {
        let sink = Arc::new(std::sync::Mutex::new(MemSink::new()));
        let (trace, tap) = AcceptTrace::install_local(1024, sink.clone());
        for i in 0..500 {
            fire(&tap, i);
        }
        let s = trace
            .shutdown(Duration::from_secs(2), ProducerJoins::none_started())
            .await
            .expect("first caller");
        assert_eq!(s.callbacks, 500);
        assert_eq!(s.written, 500, "every callback must reach the sink");
        assert_eq!(s.unwritten(), 0);
        assert_eq!(s.io_errors, 0);
        assert!(s.conservation_ok(), "R4 conservation: {s:?}");
        assert!(s.producers_quiesced);
        assert!(s.drain_complete);
        assert!(s.intact());
        assert_eq!(sink.lock().unwrap().lines.len(), 500);
    }

    /// R5 branch 1 — stragglers. A producer keeps firing callbacks *through*
    /// the shutdown, so callbacks land on both sides of the `closed` store.
    /// The point is not that nothing is dropped (drops are expected and
    /// correct here) but that the counters stay conserved and that a run with
    /// stragglers is never reported as intact.
    #[tokio::test]
    async fn straggler_callbacks_during_shutdown_are_accounted() {
        let sink = Arc::new(std::sync::Mutex::new(MemSink::new()));
        let (trace, tap) = AcceptTrace::install_local(4096, sink.clone());

        let stop = Arc::new(AtomicBool::new(false));
        let fired = Arc::new(AtomicUsize::new(0));
        // Producer on a separate blocking thread: it races the shutdown for
        // real rather than cooperatively yielding to it.
        let producer = {
            let tap = tap.clone();
            let stop = stop.clone();
            let fired = fired.clone();
            std::thread::spawn(move || {
                let mut i = 0u64;
                while !stop.load(Ordering::Relaxed) {
                    fire(&tap, i);
                    fired.fetch_add(1, Ordering::Relaxed);
                    i += 1;
                    std::thread::yield_now();
                }
            })
        };

        // Let the producer get going, then shut down underneath it.
        tokio::time::sleep(Duration::from_millis(30)).await;
        let s = trace
            .shutdown(Duration::from_secs(2), ProducerJoins::none_started())
            .await
            .expect("first caller");
        stop.store(true, Ordering::Relaxed);
        producer.join().unwrap();

        assert!(s.callbacks > 0, "producer must have fired");
        // The conservation law is the real assertion: every callback took
        // exactly one exit, even under a live race.
        assert!(
            s.conservation_ok(),
            "R4 conservation under straggler race: {s:?}"
        );
        assert!(
            s.callbacks >= s.exits(),
            "read order must guarantee callbacks >= exits even mid-race: {s:?}"
        );
        // Records the sink accepted must match the written counter exactly.
        assert_eq!(sink.lock().unwrap().lines.len() as u64, s.written);
        // Producers were demonstrably NOT quiesced, so the run must not claim
        // to be intact. This is the false-positive path Codex flagged.
        assert!(
            !s.intact(),
            "a run with callbacks still arriving must never report intact: {s:?}"
        );
    }

    /// R5 branch 1b — a callback that passes the `closed` check must still have
    /// its record drained. Forced by holding the observer mid-body via the
    /// in_flight bracket while shutdown runs.
    #[tokio::test]
    async fn callback_enqueued_just_before_close_is_still_written() {
        let sink = Arc::new(std::sync::Mutex::new(MemSink::new()));
        let (trace, tap) = AcceptTrace::install_local(1024, sink.clone());

        // Fire a burst, then immediately shut down without yielding, so records
        // are still sitting in the channel when `closed` is stored.
        for i in 0..300 {
            fire(&tap, i);
        }
        let s = trace
            .shutdown(Duration::from_secs(2), ProducerJoins::none_started())
            .await
            .expect("first caller");
        assert_eq!(s.enqueued, 300);
        assert_eq!(
            s.written, 300,
            "queued-at-close records must still be drained"
        );
        assert_eq!(s.unwritten(), 0);
        assert!(s.intact(), "{s:?}");
        assert_eq!(sink.lock().unwrap().lines.len(), 300);
    }

    /// R5 branch 2 — concurrent shutdown. Exactly one caller may own the
    /// snapshot; the other must get `None` and must not be able to claim the
    /// stats record. In the sender there is only one caller by construction,
    /// but the guard must hold regardless.
    #[tokio::test]
    async fn concurrent_shutdown_yields_exactly_one_snapshot() {
        let sink = Arc::new(std::sync::Mutex::new(MemSink::new()));
        let (trace, tap) = AcceptTrace::install_local(1024, sink.clone());
        for i in 0..200 {
            fire(&tap, i);
        }

        let a = {
            let t = trace.clone();
            tokio::spawn(async move {
                t.shutdown(Duration::from_secs(2), ProducerJoins::none_started())
                    .await
            })
        };
        let b = {
            let t = trace.clone();
            tokio::spawn(async move {
                t.shutdown(Duration::from_secs(2), ProducerJoins::none_started())
                    .await
            })
        };
        let c = {
            let t = trace.clone();
            tokio::spawn(async move {
                t.shutdown(Duration::from_secs(2), ProducerJoins::none_started())
                    .await
            })
        };
        let rs = vec![a.await.unwrap(), b.await.unwrap(), c.await.unwrap()];
        let some: Vec<_> = rs.into_iter().flatten().collect();
        assert_eq!(some.len(), 1, "exactly one caller may own the stats record");
        assert_eq!(some[0].written, 200);
        assert!(some[0].intact(), "{:?}", some[0]);
    }

    /// R3/R5 — injected write failure. `written` must not count records the
    /// sink rejected, and `intact` must be false.
    #[tokio::test]
    async fn write_errors_are_counted_and_break_intact() {
        let sink = Arc::new(std::sync::Mutex::new(MemSink::new()));
        sink.lock().unwrap().fail_writes = true;
        let (trace, tap) = AcceptTrace::install_local(1024, sink.clone());
        for i in 0..120 {
            fire(&tap, i);
        }
        let s = trace
            .shutdown(Duration::from_secs(2), ProducerJoins::none_started())
            .await
            .expect("first caller");
        assert_eq!(s.callbacks, 120);
        assert_eq!(s.enqueued, 120);
        assert_eq!(s.written, 0, "failed writes must never count as written");
        assert_eq!(s.io_errors, 120);
        // Accounted for as errors, so not "unwritten" (which means unaccounted).
        assert_eq!(s.unwritten(), 0);
        assert!(!s.intact(), "I/O failure must break intact: {s:?}");
        assert!(sink.lock().unwrap().lines.is_empty());
    }

    /// R3/R5 — injected flush failure. Writes "succeeded" into the buffer but
    /// the flush failed, so we cannot know what reached the file: the whole
    /// batch is charged to io_errors, never to written.
    #[tokio::test]
    async fn flush_errors_are_counted_and_break_intact() {
        let sink = Arc::new(std::sync::Mutex::new(MemSink::new()));
        sink.lock().unwrap().fail_flush = true;
        let (trace, tap) = AcceptTrace::install_local(1024, sink.clone());
        for i in 0..80 {
            fire(&tap, i);
        }
        let s = trace
            .shutdown(Duration::from_secs(2), ProducerJoins::none_started())
            .await
            .expect("first caller");
        assert_eq!(s.callbacks, 80);
        assert_eq!(s.written, 0, "unflushed records must not count as written");
        assert_eq!(s.io_errors, 80);
        assert!(!s.intact(), "flush failure must break intact: {s:?}");
    }

    /// Channel saturation must be attributed to `dropped_full`, keep the
    /// conservation law, and break `intact` — the instrumentation-defect case,
    /// as distinct from "QUIC never accepted the object".
    #[tokio::test]
    async fn channel_saturation_is_a_defect_not_a_finding() {
        let sink = Arc::new(std::sync::Mutex::new(MemSink::new()));
        let (trace, tap) = AcceptTrace::install_local(4, sink.clone());
        for i in 0..500 {
            fire(&tap, i);
        }
        let s = trace
            .shutdown(Duration::from_secs(2), ProducerJoins::none_started())
            .await
            .expect("first caller");
        assert_eq!(s.callbacks, 500);
        assert!(s.dropped_full > 0, "a 4-slot channel must overflow: {s:?}");
        assert!(s.conservation_ok(), "R4 conservation under overflow: {s:?}");
        assert!(!s.intact());
    }

    /// The snapshot must be stable: reading it twice cannot change the verdict,
    /// and a second shutdown cannot produce a second record.
    #[tokio::test]
    async fn shutdown_is_idempotent() {
        let sink = Arc::new(std::sync::Mutex::new(MemSink::new()));
        let (trace, tap) = AcceptTrace::install_local(1024, sink.clone());
        for i in 0..50 {
            fire(&tap, i);
        }
        assert!(trace
            .shutdown(Duration::from_secs(2), ProducerJoins::none_started())
            .await
            .is_some());
        assert!(trace
            .shutdown(Duration::from_secs(2), ProducerJoins::none_started())
            .await
            .is_none());
        assert!(trace
            .shutdown(Duration::from_secs(2), ProducerJoins::none_started())
            .await
            .is_none());
    }

    /// Callbacks arriving after the tap is closed are counted as
    /// `dropped_closed` — the case (b) accounting must remain exact.
    #[tokio::test]
    async fn post_close_callbacks_are_dropped_closed() {
        let sink = Arc::new(std::sync::Mutex::new(MemSink::new()));
        let (trace, tap) = AcceptTrace::install_local(1024, sink.clone());
        for i in 0..10 {
            fire(&tap, i);
        }
        let _ = trace
            .shutdown(Duration::from_secs(2), ProducerJoins::none_started())
            .await
            .expect("first caller");
        // Post-shutdown callbacks: the tap is closed, so these are counted.
        for i in 10..25 {
            fire(&tap, i);
        }
        let c = &trace.counters;
        assert_eq!(c.callbacks.load(Ordering::SeqCst), 25);
        assert_eq!(c.dropped_closed.load(Ordering::SeqCst), 15);
        assert_eq!(
            c.callbacks.load(Ordering::SeqCst),
            c.enqueued.load(Ordering::SeqCst)
                + c.dropped_full.load(Ordering::SeqCst)
                + c.dropped_closed.load(Ordering::SeqCst)
        );
    }

    /// The emitted stats body must contain every key the analyzer keys off, and
    /// must be identical in shape regardless of exit path.
    #[test]
    fn info_body_contains_the_documented_keys() {
        // Consistent-but-lossy: 10 callbacks = 8 enqueued + 1 full + 1 closed,
        // of which 7 written and 1 errored. Conservation holds, intact does not.
        let s = AcceptSnapshot {
            callbacks: 10,
            enqueued: 8,
            written: 7,
            dropped_full: 1,
            dropped_closed: 1,
            io_errors: 1,
            in_flight: 0,
            drain_complete: true,
            producers_quiesced: true,
            producers_joined: true,
            session_join: JoinOutcome::Cancelled,
            ns_join: JoinOutcome::Cancelled,
            capacity: 64,
        };
        let body = s.info_body();
        for k in [
            "\"event\":\"accept_trace\"",
            "accept_callbacks",
            "accept_enqueued",
            "accept_written",
            "accept_unwritten",
            "dropped_full",
            "dropped_closed",
            "io_errors",
            "drain_complete",
            "producers_quiesced",
            "conservation_ok",
            "accept_intact",
            "accept_capacity",
        ] {
            assert!(body.contains(k), "missing {k} in {body}");
        }
        assert!(s.conservation_ok(), "counters are self-consistent here");
        assert!(!s.intact(), "but records were lost, so not intact");
        assert_eq!(s.unwritten(), 0);
        assert!(body.contains("\"conservation_ok\":true"));
        assert!(body.contains("\"accept_intact\":false"));
    }

    /// Leg 1 of the conservation law must actually be able to fail: callbacks
    /// that do not decompose into the three exits are reported as inconsistent.
    #[test]
    fn conservation_leg1_detects_unaccounted_callbacks() {
        let s = AcceptSnapshot {
            callbacks: 10,
            enqueued: 8,
            written: 8,
            dropped_full: 0,
            dropped_closed: 0,
            io_errors: 0,
            in_flight: 0,
            drain_complete: true,
            producers_quiesced: true,
            producers_joined: true,
            session_join: JoinOutcome::Cancelled,
            ns_join: JoinOutcome::Cancelled,
            capacity: 64,
        };
        // 10 != 8 + 0 + 0 — two callbacks vanished without an exit.
        assert!(!s.conservation_ok());
        assert!(!s.intact());
        assert!(s.info_body().contains("\"conservation_ok\":false"));
    }

    /// Leg 2 must be able to fail: the drain cannot account for more records
    /// than were enqueued.
    #[test]
    fn conservation_leg2_detects_double_counting() {
        let s = AcceptSnapshot {
            callbacks: 8,
            enqueued: 8,
            written: 7,
            dropped_full: 0,
            dropped_closed: 0,
            io_errors: 3,
            in_flight: 0,
            drain_complete: true,
            producers_quiesced: true,
            producers_joined: true,
            session_join: JoinOutcome::Cancelled,
            ns_join: JoinOutcome::Cancelled,
            capacity: 64,
        };
        // 7 + 3 > 8 — a record was counted twice.
        assert!(!s.conservation_ok());
        assert!(!s.intact());
    }

    /// Producers still running at snapshot time must break `intact` even when
    /// every other counter looks perfect. This is Codex finding 1/2: the
    /// false-positive path where a clean-looking snapshot is taken too early.
    #[test]
    fn non_quiesced_producers_break_intact() {
        let s = AcceptSnapshot {
            callbacks: 100,
            enqueued: 100,
            written: 100,
            dropped_full: 0,
            dropped_closed: 0,
            io_errors: 0,
            in_flight: 0,
            drain_complete: true,
            producers_quiesced: false,
            producers_joined: true,
            session_join: JoinOutcome::Cancelled,
            ns_join: JoinOutcome::Cancelled,
            capacity: 64,
        };
        assert!(s.conservation_ok());
        assert!(!s.intact(), "unquiesced producers must not report intact");
    }

    /// An incomplete drain must break `intact` even with clean counters.
    #[test]
    fn incomplete_drain_breaks_intact() {
        let s = AcceptSnapshot {
            callbacks: 100,
            enqueued: 100,
            written: 100,
            dropped_full: 0,
            dropped_closed: 0,
            io_errors: 0,
            in_flight: 0,
            drain_complete: false,
            producers_quiesced: true,
            producers_joined: true,
            session_join: JoinOutcome::Cancelled,
            ns_join: JoinOutcome::Cancelled,
            capacity: 64,
        };
        assert!(!s.intact());
    }
}

// ---- A2-c R3: deterministic fault injection for the failure paths ----------
//
// The producer-join-timeout, drain-abort and watchdog branches were previously
// reasoned-correct but never executed, which is exactly where the remaining
// false-positive `accept_intact=true` risk lived. Each test below *forces* its
// branch. All injection lives in `#[cfg(test)]`; the production path is
// untouched.

#[cfg(test)]
mod fault_injection_tests {
    use super::*;
    use moq_transport::accept_trace::{AcceptObserver, ObjectAccepted};

    /// Sink whose `write_accept` blocks the calling thread, so the drain task
    /// cannot finish within its budget and `abort` cannot preempt it (abort
    /// only takes effect at an await point).
    struct BlockingSink {
        block: Duration,
    }

    impl AcceptSink for BlockingSink {
        fn write_accept(&mut self, _rec: &AcceptRec) -> std::io::Result<()> {
            std::thread::sleep(self.block);
            Ok(())
        }
        fn flush_accept(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }

    fn fire(tap: &Arc<AcceptTap>, object_id: u64) {
        tap.on_object_accepted(&ObjectAccepted::new("pc", 0, 0, 0, object_id, 100));
    }

    /// R3(a) — producer join timeout.
    ///
    /// The "producer" blocks its thread, so `abort()` cannot preempt it and the
    /// join budget expires. The handle is then detached, which is precisely the
    /// state where a quiescence observation must NOT be accepted as proof.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn producer_join_timeout_is_recorded_and_breaks_intact() {
        let stuck: tokio::task::JoinHandle<()> = tokio::spawn(async {
            std::thread::sleep(Duration::from_millis(1500));
        });
        tokio::time::sleep(Duration::from_millis(20)).await;

        let outcome = join_producer(Some(stuck), None, Duration::from_millis(100)).await;
        assert_eq!(outcome, JoinOutcome::TimedOut, "join must time out");
        assert!(!outcome.is_complete(), "a timed-out join is not complete");

        // A perfectly clean accept run must still be rejected, because the
        // producer could not be proven to have stopped.
        let sink = Arc::new(std::sync::Mutex::new(MemSinkLite::new()));
        let (trace, tap) = AcceptTrace::install_local(1024, sink.clone());
        for i in 0..50 {
            fire(&tap, i);
        }
        let joins = ProducerJoins {
            session: JoinOutcome::TimedOut,
            ns: JoinOutcome::Cancelled,
        };
        let s = trace
            .shutdown(Duration::from_secs(2), joins)
            .await
            .expect("first caller");

        assert_eq!(s.written, 50, "the accept side itself is clean");
        assert!(s.conservation_ok());
        assert!(
            s.producers_quiesced,
            "nothing is calling back, so it looks quiet"
        );
        assert!(!s.producers_joined, "but the join failed");
        assert!(
            !s.intact(),
            "quiescence must not substitute for a successful join: {s:?}"
        );
        let body = s.info_body();
        assert!(body.contains("\"producers_joined\":false"));
        assert!(body.contains("\"session_join\":\"timed_out\""));
        assert!(body.contains("\"accept_intact\":false"));
    }

    /// A panicking producer is finished, but it is a defect and must be visible.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn producer_panic_is_recorded_and_breaks_intact() {
        let boom: tokio::task::JoinHandle<()> = tokio::spawn(async {
            panic!("injected producer panic");
        });
        tokio::time::sleep(Duration::from_millis(50)).await;
        let outcome = join_producer(Some(boom), None, Duration::from_millis(500)).await;
        assert_eq!(outcome, JoinOutcome::Panicked);
        assert!(!outcome.is_complete());

        let joins = ProducerJoins {
            session: JoinOutcome::Panicked,
            ns: JoinOutcome::Cancelled,
        };
        assert!(!joins.all_complete());
    }

    /// The normal shutdown path aborts its producers; an aborted-and-joined
    /// task is a *successful* join, not a defect.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn aborted_producer_joins_cleanly() {
        let looper: tokio::task::JoinHandle<()> = tokio::spawn(async {
            loop {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        });
        let outcome = join_producer(Some(looper), None, Duration::from_secs(2)).await;
        assert_eq!(outcome, JoinOutcome::Cancelled);
        assert!(
            outcome.is_complete(),
            "abort+join is the normal, successful path"
        );
    }

    /// A handle already driven to completion elsewhere must never be re-polled
    /// (tokio panics on that). `join_producer` must return the recorded outcome
    /// without touching the handle.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn already_joined_handle_is_not_repolled() {
        let done: tokio::task::JoinHandle<u32> = tokio::spawn(async { 7 });
        let r = (&mut { done }).await; // consume it, as the error branch does
        let seen = JoinOutcome::from_join_result(&r);
        assert_eq!(seen, JoinOutcome::Completed);
        // Handle is gone; the finalizer must rely on the recorded outcome.
        let outcome = join_producer::<u32>(None, Some(seen), Duration::from_millis(50)).await;
        assert_eq!(outcome, JoinOutcome::Completed);
        assert!(outcome.is_complete());
    }

    /// R3(b) — drain abort.
    ///
    /// The sink blocks far longer than the drain budget, so the join guard
    /// expires, `abort()` cannot preempt the synchronous sleep, and the
    /// finalizer proceeds with `drain_complete=false`. The run must be
    /// rejected, and — critically — the finalizer must still return promptly.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn drain_abort_is_recorded_and_breaks_intact() {
        // 5 ms per record x a full 256-record batch = ~1.3 s of synchronous
        // work inside one `write_batch`, which has no await point. The drain
        // budget below is 100 ms, so the join guard expires while the batch is
        // still running and `abort()` cannot preempt it. Sized so the test
        // itself still finishes in ~1.3 s.
        let sink = Arc::new(std::sync::Mutex::new(BlockingSink {
            block: Duration::from_millis(5),
        }));
        let (trace, tap) = AcceptTrace::install_local(1024, sink.clone());
        for i in 0..600 {
            fire(&tap, i);
        }

        let t0 = std::time::Instant::now();
        let s = trace
            .shutdown(Duration::from_millis(100), ProducerJoins::none_started())
            .await
            .expect("first caller");
        let elapsed = t0.elapsed();

        assert!(
            !s.drain_complete,
            "a drain that overran its budget must not claim completion: {s:?}"
        );
        assert!(s.written < s.enqueued, "records were left unwritten: {s:?}");
        assert!(s.unwritten() > 0);
        assert!(
            !s.intact(),
            "an aborted drain must never report intact: {s:?}"
        );
        assert!(
            elapsed < Duration::from_millis(1200),
            "shutdown must stay bounded, took {elapsed:?}"
        );
        assert!(s.info_body().contains("\"drain_complete\":false"));
    }

    /// R3(c) — watchdog.
    ///
    /// `spawn_finalize_watchdog` really calls `process::exit`, so it cannot be
    /// observed in-process. This test re-executes the test binary as a child,
    /// which arms the real watchdog and then wedges, and asserts the child's
    /// exit status is `EXIT_WATCHDOG`.
    #[test]
    fn watchdog_exits_with_code_3() {
        const TRIGGER: &str = "SKEW_TEST_WATCHDOG_CHILD";

        // Child role: arm the real watchdog, then block forever.
        if std::env::var(TRIGGER).is_ok() {
            let rt = tokio::runtime::Builder::new_multi_thread()
                .worker_threads(2)
                .enable_all()
                .build()
                .unwrap();
            rt.block_on(async {
                let _wd = spawn_finalize_watchdog(Duration::from_millis(200));
                // Wedge the finalizer exactly as a stuck synchronous sink would.
                std::thread::sleep(Duration::from_secs(30));
            });
            unreachable!("watchdog should have exited the process");
        }

        let exe = std::env::current_exe().expect("test binary path");
        let out = std::process::Command::new(exe)
            .args([
                "--exact",
                "fault_injection_tests::watchdog_exits_with_code_3",
            ])
            .arg("--nocapture")
            .env(TRIGGER, "1")
            .output()
            .expect("spawn child");

        assert_eq!(
            out.status.code(),
            Some(EXIT_WATCHDOG),
            "watchdog must exit {EXIT_WATCHDOG}; stderr: {}",
            String::from_utf8_lossy(&out.stderr)
        );
        assert!(
            String::from_utf8_lossy(&out.stderr).contains("finalizer exceeded"),
            "watchdog must say why it fired"
        );
    }

    /// Minimal in-memory sink for the join tests.
    struct MemSinkLite {
        n: usize,
    }
    impl MemSinkLite {
        fn new() -> Self {
            Self { n: 0 }
        }
    }
    impl AcceptSink for MemSinkLite {
        fn write_accept(&mut self, _rec: &AcceptRec) -> std::io::Result<()> {
            self.n += 1;
            Ok(())
        }
        fn flush_accept(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }
}
