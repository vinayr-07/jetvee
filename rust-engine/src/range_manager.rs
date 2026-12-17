use crate::telemetry::SavedChunkState;
use parking_lot::{Mutex, RwLock};
use std::sync::atomic::{AtomicBool, AtomicU32, AtomicU64, Ordering};
use std::sync::Arc;
use tokio::sync::Notify;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ChunkStatus {
    Pending,
    Assigned,
    Completed,
    Failed,
}

#[derive(Debug)]
struct ContiguousRangeTracker {
    base: u64,
    contig_len: u64,
    out_of_order: Vec<(u64, u64)>,
}

impl ContiguousRangeTracker {
    fn new(base: u64, initial_contig: u64) -> Self {
        Self {
            base,
            contig_len: initial_contig,
            out_of_order: Vec::new(),
        }
    }

    fn record(&mut self, offset: u64, len: u64) {
        if len == 0 {
            return;
        }
        let end = offset.saturating_add(len);
        let mut contig_end = self.base.saturating_add(self.contig_len);
        if end <= contig_end {
            return;
        }
        if offset <= contig_end {
            self.contig_len = end.saturating_sub(self.base);
            contig_end = end;
            // Coalesce any queued out-of-order intervals now contiguous
            self.out_of_order.sort_by_key(|r| r.0);
            let mut remaining = Vec::new();
            for (s, e) in self.out_of_order.drain(..) {
                if e <= contig_end {
                    continue;
                }
                if s <= contig_end {
                    contig_end = e;
                    self.contig_len = contig_end.saturating_sub(self.base);
                } else {
                    remaining.push((s, e));
                }
            }
            self.out_of_order = remaining;
        } else {
            self.out_of_order.push((offset, end));
            self.out_of_order.sort_by_key(|r| r.0);
            let mut merged: Vec<(u64, u64)> = Vec::with_capacity(self.out_of_order.len());
            for (s, e) in self.out_of_order.drain(..) {
                if let Some(last) = merged.last_mut() {
                    if s <= last.1 {
                        last.1 = last.1.max(e);
                        continue;
                    }
                }
                merged.push((s, e));
            }
            self.out_of_order = merged;
        }
    }
}

#[derive(Debug)]
pub struct RangeChunk {
    pub index: u32,
    pub start_offset: u64,
    /// Protected by `range_guard` for exact tail-split shrinking; also readable atomically for snapshots.
    pub end_offset: AtomicU64,
    pub written_bytes: AtomicU64,
    accepted_contig: Mutex<ContiguousRangeTracker>,
    pub durable_written_bytes: AtomicU64,
    pub status: RwLock<ChunkStatus>,
    pub assigned_worker_id: AtomicU32,
    pub current_speed_bps: AtomicU64,
    pub last_progress_ms: AtomicU64,
    pub retry_count: AtomicU32,
    pub stall_count: AtomicU32,
    pub generation: AtomicU64,
    pub cancel_notify: Notify,
    /// Coordinates exact atomic advance of `written_bytes` against `end_offset` shrinks during tail-steal.
    pub range_guard: Mutex<()>,
    shared_downloaded: Option<Arc<AtomicU64>>,
}

impl RangeChunk {
    pub fn new(index: u32, start_offset: u64, end_offset: u64) -> Arc<Self> {
        Self::new_with_counter(index, start_offset, end_offset, None)
    }

    pub fn new_with_counter(
        index: u32,
        start_offset: u64,
        end_offset: u64,
        shared_downloaded: Option<Arc<AtomicU64>>,
    ) -> Arc<Self> {
        Arc::new(Self {
            index,
            start_offset,
            end_offset: AtomicU64::new(end_offset),
            written_bytes: AtomicU64::new(0),
            accepted_contig: Mutex::new(ContiguousRangeTracker::new(start_offset, 0)),
            durable_written_bytes: AtomicU64::new(0),
            status: RwLock::new(ChunkStatus::Pending),
            assigned_worker_id: AtomicU32::new(u32::MAX),
            current_speed_bps: AtomicU64::new(0),
            last_progress_ms: AtomicU64::new(0),
            retry_count: AtomicU32::new(0),
            stall_count: AtomicU32::new(0),
            generation: AtomicU64::new(0),
            cancel_notify: Notify::new(),
            range_guard: Mutex::new(()),
            shared_downloaded,
        })
    }

    pub fn current_len(&self) -> u64 {
        let end = self.end_offset.load(Ordering::Acquire);
        if end == u64::MAX {
            self.written_bytes.load(Ordering::Acquire)
        } else if end >= self.start_offset {
            end - self.start_offset + 1
        } else {
            0
        }
    }

    pub fn remaining_bytes(&self) -> u64 {
        let _g = self.range_guard.lock();
        let end = self.end_offset.load(Ordering::Acquire);
        let written = self.written_bytes.load(Ordering::Acquire);
        let pos = self.start_offset.saturating_add(written);
        if end >= pos {
            end - pos + 1
        } else {
            0
        }
    }

    /// Atomically claims up to `requested` bytes starting from `expected_offset`, clamping cleanly
    /// if another worker shrank `end_offset` via tail work-stealing.
    /// Returns `(accepted_bytes, reached_chunk_end)`.
    pub fn accept_received_bytes(&self, expected_offset: u64, requested: usize) -> (usize, bool) {
        let _g = self.range_guard.lock();
        let current_written = self.written_bytes.load(Ordering::Acquire);
        let current_pos = self.start_offset.saturating_add(current_written);

        // Guard against stale response overwriting another attempt's position
        if expected_offset != current_pos {
            return (0, true);
        }

        let end = self.end_offset.load(Ordering::Acquire);
        // Handle unbounded unknown-size streaming (end == u64::MAX)
        if end == u64::MAX {
            self.written_bytes
                .store(current_written + requested as u64, Ordering::Release);
            self.stall_count.store(0, Ordering::Relaxed);
            if let Some(ref total) = self.shared_downloaded {
                total.fetch_add(requested as u64, Ordering::Relaxed);
            }
            return (requested, false);
        }

        if current_pos > end {
            return (0, true);
        }

        let remaining = (end - current_pos + 1) as usize;
        let accept = requested.min(remaining);
        self.written_bytes
            .store(current_written + accept as u64, Ordering::Release);
        if accept > 0 {
            self.stall_count.store(0, Ordering::Relaxed);
            if let Some(ref total) = self.shared_downloaded {
                total.fetch_add(accept as u64, Ordering::Relaxed);
            }
        }
        let reached_end = current_pos + accept as u64 > end;
        (accept, reached_end)
    }

    pub fn add_hedge_written(&self, additional_bytes: u64) {
        if additional_bytes > 0 {
            if let Some(ref total) = self.shared_downloaded {
                total.fetch_add(additional_bytes, Ordering::Relaxed);
            }
        }
    }

    pub fn record_writer_accepted(&self, offset: u64, len: u64) {
        self.accepted_contig.lock().record(offset, len);
    }

    pub fn accepted_contiguous_len(&self) -> u64 {
        self.accepted_contig.lock().contig_len
    }

    pub fn rollback_unaccepted_on_requeue(&self) {
        let _g = self.range_guard.lock();
        let accepted = self.accepted_contig.lock().contig_len;
        let current = self.written_bytes.load(Ordering::Acquire);
        if current > accepted {
            let delta = current - accepted;
            self.written_bytes.store(accepted, Ordering::Release);
            if let Some(ref total) = self.shared_downloaded {
                let mut cur = total.load(Ordering::Relaxed);
                loop {
                    let next = cur.saturating_sub(delta);
                    match total.compare_exchange_weak(cur, next, Ordering::Relaxed, Ordering::Relaxed)
                    {
                        Ok(_) => break,
                        Err(actual) => cur = actual,
                    }
                }
            }
        }
    }
}

#[derive(Debug)]
pub struct SupervisorSnapshot {
    pub downloaded_bytes: u64,
    pub is_finished: bool,
    pub has_pending_or_active: bool,
    pub total_chunks: u32,
    pub stalled_victims: Vec<(Arc<RangeChunk>, u64)>,
}

pub struct RangeManager {
    pub total_size: AtomicU64,
    pub chunk_size: u64,
    pub chunks: RwLock<Vec<Arc<RangeChunk>>>,
    next_index: AtomicU32,
    pub total_downloaded: Arc<AtomicU64>,
    pub unknown_size_mode: AtomicBool,
}

impl RangeManager {
    pub fn new(total_size: u64, nominal_chunk_size: u64) -> Self {
        Self::new_with_workers(total_size, nominal_chunk_size, 8)
    }

    pub fn new_with_workers(total_size: u64, nominal_chunk_size: u64, target_workers: u32) -> Self {
        let total_downloaded = Arc::new(AtomicU64::new(0));
        if total_size == 0 {
            let chunk = RangeChunk::new_with_counter(0, 0, u64::MAX, Some(Arc::clone(&total_downloaded)));
            return Self {
                total_size: AtomicU64::new(0),
                chunk_size: nominal_chunk_size.max(512 * 1024),
                chunks: RwLock::new(vec![chunk]),
                next_index: AtomicU32::new(1),
                total_downloaded,
                unknown_size_mode: AtomicBool::new(true),
            };
        }

        // Split into macro-parts (`total_size / target_workers`) so each socket streams continuously
        // without per-chunk HTTP request RTT gaps. Allow down to 64 KiB parts at >= 256 workers.
        let chunk_size = if target_workers <= 1 {
            nominal_chunk_size.max(256 * 1024).min(total_size)
        } else {
            let min_part = if target_workers >= 256 {
                64 * 1024u64
            } else {
                512 * 1024u64
            };
            let max_parts = ((total_size + min_part - 1) / min_part).max(1);
            let actual_parts = (target_workers as u64).min(max_parts).max(1);
            (total_size / actual_parts).max(min_part).min(total_size)
        };

        let num_chunks = ((total_size + chunk_size - 1) / chunk_size).max(1) as u32;
        let mut chunks = Vec::with_capacity(num_chunks as usize);
        let mut start = 0u64;
        for i in 0..num_chunks {
            let end = if i == num_chunks - 1 {
                total_size - 1
            } else {
                (start + chunk_size - 1).min(total_size - 1)
            };
            chunks.push(RangeChunk::new_with_counter(
                i,
                start,
                end,
                Some(Arc::clone(&total_downloaded)),
            ));
            start = end + 1;
            if start >= total_size {
                break;
            }
        }
        let created = chunks.len() as u32;

        Self {
            total_size: AtomicU64::new(total_size),
            chunk_size,
            chunks: RwLock::new(chunks),
            next_index: AtomicU32::new(created),
            total_downloaded,
            unknown_size_mode: AtomicBool::new(false),
        }
    }

    /// Repartitions an unstarted unknown-size download once its real total_size & range support are probed.
    pub fn repartition_discovered_size(&self, total_size: u64, target_workers: u32) {
        if total_size == 0 {
            return;
        }
        let min_part = if target_workers >= 256 {
            64 * 1024u64
        } else {
            512 * 1024u64
        };
        let max_parts = ((total_size + min_part - 1) / min_part).max(1);
        let actual_parts = (target_workers as u64).min(max_parts).max(1);
        let part_size = (total_size / actual_parts).max(min_part).min(total_size);
        let num_chunks = ((total_size + part_size - 1) / part_size).max(1) as u32;

        let mut chunks_guard = self.chunks.write();
        chunks_guard.clear();
        let mut start = 0u64;
        for i in 0..num_chunks {
            let end = if i == num_chunks - 1 {
                total_size - 1
            } else {
                (start + part_size - 1).min(total_size - 1)
            };
            chunks_guard.push(RangeChunk::new_with_counter(
                i,
                start,
                end,
                Some(Arc::clone(&self.total_downloaded)),
            ));
            start = end + 1;
            if start >= total_size {
                break;
            }
        }
        let created = chunks_guard.len() as u32;
        self.total_size.store(total_size, Ordering::Release);
        self.next_index.store(created, Ordering::Release);
        self.total_downloaded.store(0, Ordering::Release);
        self.unknown_size_mode.store(false, Ordering::Release);
    }

    pub fn from_saved_chunks(total_size: u64, saved: Vec<SavedChunkState>) -> Self {
        if saved.is_empty() {
            return Self::new(total_size, 2 * 1024 * 1024);
        }

        let mut max_idx = 0u32;
        let mut total_done = 0u64;
        let total_downloaded = Arc::new(AtomicU64::new(0));
        let mut chunks = Vec::with_capacity(saved.len());

        for s in saved {
            max_idx = max_idx.max(s.index + 1);
            let chunk = RangeChunk::new_with_counter(
                s.index,
                s.start_offset,
                s.end_offset,
                Some(Arc::clone(&total_downloaded)),
            );
            let len = chunk.current_len();
            let valid_written = if s.end_offset == u64::MAX {
                s.written_bytes
            } else {
                s.written_bytes.min(len)
            };
            chunk.written_bytes.store(valid_written, Ordering::Release);
            chunk.record_writer_accepted(s.start_offset, valid_written);
            chunk
                .durable_written_bytes
                .store(valid_written, Ordering::Release);
            total_done += valid_written;

            let is_done = s.is_completed || (len > 0 && valid_written >= len);
            *chunk.status.write() = if is_done {
                ChunkStatus::Completed
            } else {
                ChunkStatus::Pending
            };
            chunks.push(chunk);
        }
        total_downloaded.store(total_done, Ordering::Release);

        Self {
            total_size: AtomicU64::new(total_size),
            chunk_size: 2 * 1024 * 1024,
            chunks: RwLock::new(chunks),
            next_index: AtomicU32::new(max_idx),
            total_downloaded,
            unknown_size_mode: AtomicBool::new(total_size == 0),
        }
    }

    /// Resets the range manager into a single sequential chunk starting from byte 0
    /// if the origin server ignores Range headers (returns 200 OK instead of 206).
    pub fn fallback_to_single_stream(&self, known_size: Option<u64>) {
        let mut chunks = self.chunks.write();
        chunks.clear();
        let end = match known_size {
            Some(sz) if sz > 0 => {
                self.total_size.store(sz, Ordering::Release);
                self.unknown_size_mode.store(false, Ordering::Release);
                sz - 1
            }
            _ => {
                let ts = self.total_size.load(Ordering::Acquire);
                if ts > 0 {
                    ts - 1
                } else {
                    self.unknown_size_mode.store(true, Ordering::Release);
                    u64::MAX
                }
            }
        };
        chunks.push(RangeChunk::new_with_counter(
            0,
            0,
            end,
            Some(Arc::clone(&self.total_downloaded)),
        ));
        self.next_index.store(1, Ordering::Release);
        self.total_downloaded.store(0, Ordering::Release);
    }

    /// Claims the next pending chunk and binds it to `worker_id` with a fresh generation token.
    pub fn claim_next_pending(
        &self,
        worker_id: u32,
        now_ms: u64,
    ) -> Option<(Arc<RangeChunk>, u64)> {
        let chunks = self.chunks.read();
        for chunk in chunks.iter() {
            let mut status = chunk.status.write();
            if *status == ChunkStatus::Pending {
                *status = ChunkStatus::Assigned;
                chunk.assigned_worker_id.store(worker_id, Ordering::Release);
                chunk.last_progress_ms.store(now_ms, Ordering::Release);
                let gen = chunk.generation.fetch_add(1, Ordering::AcqRel) + 1;
                return Some((Arc::clone(chunk), gen));
            }
        }
        None
    }

    /// Re-queues any previously interrupted `Assigned` / `Failed` chunks back to `Pending` before resume.
    pub fn reset_in_flight_on_resume(&self) {
        let chunks = self.chunks.read();
        for chunk in chunks.iter() {
            let mut status = chunk.status.write();
            if *status == ChunkStatus::Assigned || *status == ChunkStatus::Failed {
                chunk.assigned_worker_id.store(u32::MAX, Ordering::Release);
                chunk.current_speed_bps.store(0, Ordering::Release);
                chunk.generation.fetch_add(1, Ordering::AcqRel);
                let rem = chunk.remaining_bytes();
                *status = if rem == 0 && !self.unknown_size_mode.load(Ordering::Acquire) {
                    ChunkStatus::Completed
                } else {
                    ChunkStatus::Pending
                };
            }
        }
    }

    /// Dynamic atomic in-half tail work-stealing.
    /// Splits the largest remaining active chunk under `range_guard`, atomically shrinks the
    /// parent chunk's `end_offset`, registers the new chunk into `chunks`, and returns `(new_chunk, gen)`.
    pub fn attempt_tail_steal_registered(
        &self,
        min_split_bytes: u64,
        thief_worker_id: u32,
        now_ms: u64,
    ) -> Option<(Arc<RangeChunk>, u64)> {
        if self.unknown_size_mode.load(Ordering::Acquire) {
            return None;
        }

        // Fast read-only pre-check avoids exclusive `chunks.write()` contention when
        // hundreds of idle workers wait on the final < 512 KiB tail chunk.
        if !self.has_stealable_chunk_readonly(min_split_bytes, now_ms) {
            return None;
        }

        let mut chunks_vec = self.chunks.write();
        let mut best_idx: Option<(usize, u64)> = None;

        for (i, chunk) in chunks_vec.iter().enumerate() {
            let status = *chunk.status.read();
            if status == ChunkStatus::Assigned {
                let remaining = chunk.remaining_bytes();
                if remaining >= min_split_bytes * 2 {
                    let speed = chunk.current_speed_bps.load(Ordering::Relaxed);
                    let last_ms = chunk.last_progress_ms.load(Ordering::Relaxed);
                    // Protect healthy active tail chunks (< 1 MiB remaining and < 1s left)
                    // from destructive mid-stream socket teardowns.
                    if speed > 0 && remaining <= speed / 2 {
                        continue;
                    }
                    if remaining <= 1024 * 1024
                        && speed > 512 * 1024
                        && now_ms.saturating_sub(last_ms) < 1000
                        && remaining <= speed
                    {
                        continue;
                    }
                    if best_idx
                        .as_ref()
                        .map_or(true, |(_, best_rem)| remaining > *best_rem)
                    {
                        best_idx = Some((i, remaining));
                    }
                }
            }
        }

        let (idx, _) = best_idx?;
        let parent = Arc::clone(&chunks_vec[idx]);

        // Hold both chunk status read and exact range_guard while mutating parent end_offset
        let status_now = *parent.status.read();
        if status_now != ChunkStatus::Assigned {
            return None;
        }

        let new_chunk = {
            let _g = parent.range_guard.lock();
            let written = parent.written_bytes.load(Ordering::Acquire);
            let current_pos = parent.start_offset.saturating_add(written);
            let old_end = parent.end_offset.load(Ordering::Acquire);

            if old_end == u64::MAX || old_end <= current_pos {
                return None;
            }

            let remaining = old_end - current_pos + 1;
            if remaining < min_split_bytes * 2 {
                return None;
            }

            // Divide second half cleanly, leaving a 64 KiB+ runway for the active parent worker
            let steal_len = remaining / 2;
            let steal_start = old_end - steal_len + 1;
            if steal_start <= current_pos + 64 * 1024 {
                return None;
            }

            let new_parent_end = steal_start - 1;
            parent.end_offset.store(new_parent_end, Ordering::Release);

            let new_idx = self.next_index.fetch_add(1, Ordering::AcqRel);
            let stolen = RangeChunk::new_with_counter(
                new_idx,
                steal_start,
                old_end,
                Some(Arc::clone(&self.total_downloaded)),
            );
            *stolen.status.write() = ChunkStatus::Assigned;
            stolen
                .assigned_worker_id
                .store(thief_worker_id, Ordering::Release);
            stolen.last_progress_ms.store(now_ms, Ordering::Release);
            stolen.generation.store(1, Ordering::Release);
            stolen
        };

        chunks_vec.push(Arc::clone(&new_chunk));
        Some((new_chunk, 1))
    }

    fn has_stealable_chunk_readonly(&self, min_split_bytes: u64, now_ms: u64) -> bool {
        let chunks = self.chunks.read();
        for chunk in chunks.iter() {
            if *chunk.status.read() == ChunkStatus::Assigned {
                let remaining = chunk.remaining_bytes();
                if remaining >= min_split_bytes * 2 {
                    let speed = chunk.current_speed_bps.load(Ordering::Relaxed);
                    let last_ms = chunk.last_progress_ms.load(Ordering::Relaxed);
                    if speed > 0 && remaining <= speed / 2 {
                        continue;
                    }
                    if remaining <= 1024 * 1024
                        && speed > 512 * 1024
                        && now_ms.saturating_sub(last_ms) < 1000
                        && remaining <= speed
                    {
                        continue;
                    }
                    return true;
                }
            }
        }
        false
    }

    pub fn has_pending_or_stealable(&self, min_split_bytes: u64, now_ms: u64) -> bool {
        let chunks = self.chunks.read();
        for chunk in chunks.iter() {
            let status = *chunk.status.read();
            if status == ChunkStatus::Pending {
                return true;
            }
            if status == ChunkStatus::Assigned && !self.unknown_size_mode.load(Ordering::Acquire) {
                let remaining = chunk.remaining_bytes();
                if remaining >= min_split_bytes * 2 {
                    let speed = chunk.current_speed_bps.load(Ordering::Relaxed);
                    let last_ms = chunk.last_progress_ms.load(Ordering::Relaxed);
                    if speed > 0 && remaining <= speed / 2 {
                        continue;
                    }
                    if remaining <= 1024 * 1024
                        && speed > 512 * 1024
                        && now_ms.saturating_sub(last_ms) < 1000
                        && remaining <= speed
                    {
                        continue;
                    }
                    return true;
                }
            }
        }
        false
    }

    /// Legacy tuple API preserved for unit tests and inspection.
    pub fn attempt_tail_steal(&self, min_split_bytes: u64) -> Option<(Arc<RangeChunk>, u64, u64)> {
        let chunks_vec = self.chunks.read();
        let mut best_candidate: Option<(Arc<RangeChunk>, u64)> = None;
        for chunk in chunks_vec.iter() {
            if *chunk.status.read() == ChunkStatus::Assigned {
                let remaining = chunk.remaining_bytes();
                if remaining >= min_split_bytes * 2 {
                    if best_candidate
                        .as_ref()
                        .map_or(true, |(_, rem)| remaining > *rem)
                    {
                        best_candidate = Some((Arc::clone(chunk), remaining));
                    }
                }
            }
        }
        if let Some((chunk, _)) = best_candidate {
            let _g = chunk.range_guard.lock();
            let written = chunk.written_bytes.load(Ordering::Acquire);
            let current_pos = chunk.start_offset.saturating_add(written);
            let old_end = chunk.end_offset.load(Ordering::Acquire);
            if old_end > current_pos {
                let remaining = old_end - current_pos + 1;
                if remaining >= min_split_bytes * 2 {
                    let split_len = remaining / 2;
                    let steal_start = old_end - split_len + 1;
                    if steal_start > current_pos {
                        chunk.end_offset.store(steal_start - 1, Ordering::Release);
                        return Some((Arc::clone(&chunk), steal_start, old_end));
                    }
                }
            }
        }
        None
    }

    pub fn mark_completed(&self, chunk: &RangeChunk) {
        let mut status = chunk.status.write();
        if *status != ChunkStatus::Completed {
            *status = ChunkStatus::Completed;
            chunk.current_speed_bps.store(0, Ordering::Release);
            chunk.assigned_worker_id.store(u32::MAX, Ordering::Release);
            if self.unknown_size_mode.load(Ordering::Acquire) {
                let written = chunk.written_bytes.load(Ordering::Acquire);
                let final_end = chunk.start_offset.saturating_add(written.saturating_sub(1));
                if written > 0 {
                    chunk.end_offset.store(final_end, Ordering::Release);
                    self.total_size
                        .store(chunk.start_offset + written, Ordering::Release);
                }
            }
        }
    }

    pub fn requeue_chunk(&self, chunk: &RangeChunk, expected_gen: u64, permanent_fail: bool) {
        if chunk.generation.load(Ordering::Acquire) != expected_gen {
            return;
        }
        chunk.rollback_unaccepted_on_requeue();
        let mut status = chunk.status.write();
        if *status == ChunkStatus::Completed {
            return;
        }
        chunk.assigned_worker_id.store(u32::MAX, Ordering::Release);
        chunk.current_speed_bps.store(0, Ordering::Release);
        chunk.retry_count.fetch_add(1, Ordering::Relaxed);
        *status = if permanent_fail {
            ChunkStatus::Failed
        } else {
            ChunkStatus::Pending
        };
    }

    /// Returns a chunk to `Pending` when yielding/cancelling a permit wait without counting it
    /// as a network retry failure.
    pub fn requeue_unstarted_chunk(&self, chunk: &RangeChunk, expected_gen: u64) {
        if chunk.generation.load(Ordering::Acquire) != expected_gen {
            return;
        }
        chunk.rollback_unaccepted_on_requeue();
        let mut status = chunk.status.write();
        if *status != ChunkStatus::Assigned {
            return;
        }
        chunk.assigned_worker_id.store(u32::MAX, Ordering::Release);
        chunk.current_speed_bps.store(0, Ordering::Release);
        *status = ChunkStatus::Pending;
    }

    /// Cancels an active slow/stalled worker's generation and returns its chunk to `Pending`
    /// so another worker (or different IP) picks it up cleanly from its current offset.
    /// Bounds consecutive 10s zero-progress stalls so dead ranges fail cleanly instead of hanging.
    pub fn cancel_and_requeue_slow_chunk(&self, chunk: &RangeChunk, now_ms: u64) -> bool {
        let mut status = chunk.status.write();
        if *status != ChunkStatus::Assigned {
            return false;
        }
        chunk.generation.fetch_add(1, Ordering::AcqRel);
        chunk.cancel_notify.notify_waiters();
        chunk.assigned_worker_id.store(u32::MAX, Ordering::Release);
        chunk.current_speed_bps.store(0, Ordering::Release);
        chunk.last_progress_ms.store(now_ms, Ordering::Release);
        let stalls = chunk.stall_count.fetch_add(1, Ordering::Relaxed) + 1;
        if stalls >= 12 {
            *status = ChunkStatus::Failed;
            return false;
        }
        *status = ChunkStatus::Pending;
        true
    }

    /// Detects genuinely dead/hung sockets (`idle_for >= stall_threshold_ms`, default 10s).
    /// Healthy slow workers are NOT killed; instead, finished workers steal half their tail via work-stealing.
    pub fn find_slow_or_stalled_chunks(
        &self,
        now_ms: u64,
        stall_threshold_ms: u64,
    ) -> Vec<(Arc<RangeChunk>, u64)> {
        let chunks = self.chunks.read();
        let mut victims = Vec::new();
        for c in chunks.iter() {
            if *c.status.read() != ChunkStatus::Assigned {
                continue;
            }
            let last_ms = c.last_progress_ms.load(Ordering::Relaxed);
            let idle_for = now_ms.saturating_sub(last_ms);
            if last_ms > 0 && idle_for >= stall_threshold_ms {
                victims.push((Arc::clone(c), c.generation.load(Ordering::Acquire)));
            }
        }
        victims
    }

    /// Finds an active small tail chunk (no pending work left, remaining <= 1 MiB) that is
    /// genuinely slow or idle (>= 1.5s without progress or < 256 KB/s) for speculative hedging.
    pub fn find_tail_hedge_candidate(&self, now_ms: u64) -> Option<(Arc<RangeChunk>, u64, u64, u64)> {
        if self.unknown_size_mode.load(Ordering::Acquire) {
            return None;
        }
        let chunks = self.chunks.read();
        let has_pending = chunks
            .iter()
            .any(|c| *c.status.read() == ChunkStatus::Pending);
        if has_pending {
            return None;
        }
        let active_count = chunks
            .iter()
            .filter(|c| *c.status.read() == ChunkStatus::Assigned)
            .count();
        if active_count == 0 || active_count > 3 {
            return None;
        }
        for c in chunks.iter() {
            if *c.status.read() == ChunkStatus::Assigned {
                let last_ms = c.last_progress_ms.load(Ordering::Relaxed);
                let speed = c.current_speed_bps.load(Ordering::Relaxed);
                let idle_for = now_ms.saturating_sub(last_ms);
                // Do not interrupt healthy high-speed tail sockets; hedge only when slow or idle.
                if idle_for < 1500 && speed >= 256 * 1024 {
                    continue;
                }
                let _g = c.range_guard.lock();
                let written = c.written_bytes.load(Ordering::Acquire);
                let pos = c.start_offset.saturating_add(written);
                let end = c.end_offset.load(Ordering::Acquire);
                if end != u64::MAX && end >= pos {
                    let rem = end - pos + 1;
                    if rem >= 32 * 1024 && rem <= 1024 * 1024 {
                        let gen = c.generation.load(Ordering::Acquire);
                        return Some((Arc::clone(c), pos, end, gen));
                    }
                }
            }
        }
        None
    }

    pub fn has_pending_or_active(&self) -> bool {
        let chunks = self.chunks.read();
        chunks.iter().any(|c| {
            let s = *c.status.read();
            s == ChunkStatus::Pending || s == ChunkStatus::Assigned
        })
    }

    pub fn is_finished(&self) -> bool {
        let chunks = self.chunks.read();
        !chunks.is_empty()
            && chunks
                .iter()
                .all(|c| *c.status.read() == ChunkStatus::Completed)
    }

    pub fn progress_bytes(&self) -> u64 {
        self.total_downloaded.load(Ordering::Relaxed)
    }

    pub fn cancel_all_chunks(&self) {
        let chunks = self.chunks.read();
        for c in chunks.iter() {
            c.generation.fetch_add(1, Ordering::AcqRel);
            c.cancel_notify.notify_waiters();
        }
    }

    pub fn capture_accepted_checkpoint(&self) -> Vec<(Arc<RangeChunk>, u64)> {
        let chunks = self.chunks.read();
        chunks
            .iter()
            .map(|c| {
                let len = c.current_len();
                let accepted = c.accepted_contiguous_len();
                let clamped = if c.end_offset.load(Ordering::Acquire) == u64::MAX {
                    accepted
                } else {
                    accepted.min(len)
                };
                (Arc::clone(c), clamped)
            })
            .collect()
    }

    pub fn commit_durable_checkpoint(
        &self,
        captured: &[(Arc<RangeChunk>, u64)],
    ) -> (u64, Vec<SavedChunkState>) {
        for (chunk, accepted) in captured {
            let len = chunk.current_len();
            let target = if chunk.end_offset.load(Ordering::Acquire) == u64::MAX {
                *accepted
            } else {
                (*accepted).min(len)
            };
            chunk.durable_written_bytes.fetch_max(target, Ordering::AcqRel);
        }

        let chunks = self.chunks.read();
        let mut total_durable = 0u64;
        let mut states: Vec<SavedChunkState> = chunks
            .iter()
            .map(|c| {
                let start_offset = c.start_offset;
                let end_offset = c.end_offset.load(Ordering::Acquire);
                let len = c.current_len();
                let durable = if end_offset == u64::MAX {
                    c.durable_written_bytes.load(Ordering::Acquire)
                } else {
                    c.durable_written_bytes.load(Ordering::Acquire).min(len)
                };
                total_durable += durable;
                let is_completed = end_offset != u64::MAX && len > 0 && durable >= len;
                SavedChunkState {
                    index: c.index,
                    start_offset,
                    end_offset,
                    written_bytes: durable,
                    is_completed,
                }
            })
            .collect();
        states.sort_by_key(|s| s.start_offset);
        (total_durable, states)
    }

    pub fn durable_bytes_total(&self) -> u64 {
        self.chunks
            .read()
            .iter()
            .map(|c| c.durable_written_bytes.load(Ordering::Acquire))
            .sum()
    }

    pub fn snapshot_chunks(&self) -> Vec<(u32, u64, u64, u64, u64, u64, u32, String)> {
        let chunks = self.chunks.read();
        let mut out: Vec<_> = chunks
            .iter()
            .map(|c| {
                let status_str = match *c.status.read() {
                    ChunkStatus::Pending => "Pending",
                    ChunkStatus::Assigned => "Downloading",
                    ChunkStatus::Completed => "Completed",
                    ChunkStatus::Failed => "Failed",
                }
                .to_string();
                let start = c.start_offset;
                let end = c.end_offset.load(Ordering::Acquire);
                let written = c.written_bytes.load(Ordering::Relaxed);
                let total_len = if end == u64::MAX {
                    written
                } else if end >= start {
                    end - start + 1
                } else {
                    0
                };
                let speed = c.current_speed_bps.load(Ordering::Relaxed);
                let worker = c.assigned_worker_id.load(Ordering::Relaxed);
                (
                    c.index,
                    start,
                    end,
                    written.min(total_len.max(written)),
                    total_len,
                    speed,
                    worker,
                    status_str,
                )
            })
            .collect();
        out.sort_by_key(|item| item.1);
        out
    }

    pub fn completed_chunks_count(&self) -> (u32, u32) {
        let chunks = self.chunks.read();
        let total = chunks.len() as u32;
        let completed = chunks
            .iter()
            .filter(|c| *c.status.read() == ChunkStatus::Completed)
            .count() as u32;
        (completed, total)
    }

    /// Computes all supervisor metrics and stalled-chunk candidates in a single `chunks.read()` pass.
    pub fn supervisor_snapshot(&self, now_ms: u64, stall_threshold_ms: u64) -> SupervisorSnapshot {
        let chunks = self.chunks.read();
        let mut downloaded_bytes = 0u64;
        let mut all_completed = !chunks.is_empty();
        let mut has_pending_or_active = false;
        let mut stalled_victims = Vec::new();

        for c in chunks.iter() {
            downloaded_bytes += c.written_bytes.load(Ordering::Relaxed);
            let status = *c.status.read();
            if status != ChunkStatus::Completed {
                all_completed = false;
            }
            if status == ChunkStatus::Pending || status == ChunkStatus::Assigned {
                has_pending_or_active = true;
            }
            if status == ChunkStatus::Assigned {
                let last_ms = c.last_progress_ms.load(Ordering::Relaxed);
                let idle_for = now_ms.saturating_sub(last_ms);
                if last_ms > 0 && idle_for >= stall_threshold_ms {
                    stalled_victims.push((Arc::clone(c), c.generation.load(Ordering::Acquire)));
                }
            }
        }

        SupervisorSnapshot {
            downloaded_bytes,
            is_finished: all_completed,
            has_pending_or_active,
            total_chunks: chunks.len() as u32,
            stalled_victims,
        }
    }
}
