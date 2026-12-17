use crate::buffer_pool::BufferPool;
use crate::disk_writer::DiskWriter;
use crate::errors::DownloadEngineError;
use crate::http_worker::{ChunkOutcome, HttpWorker, PersistentConn, TaskSharedSignals};
use crate::os_dns_cache::OsDnsCache;
use crate::range_manager::RangeManager;
use crate::scheduler::{AdaptiveConcurrencyController, Scheduler};
use crate::telemetry::{
    ChunkSnapshot, DownloadSnapshot, EngineSnapshot, EwmaSpeedEstimator, ProbeResult,
    SavedChunkState,
};
use crate::tls_config::TlsManager;
use crate::worker_pool::{ConcurrencyTier, WorkerPoolManager};

use dashmap::DashMap;
use parking_lot::RwLock;
use std::collections::HashSet;
use std::fs::File;
use std::sync::atomic::{AtomicBool, AtomicU32, AtomicU64, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::sync::Notify;
use url::Url;

pub struct DownloadTask {
    pub id: String,
    pub original_url: String,
    pub resolved_url: RwLock<String>,
    pub expected_etag: RwLock<Option<String>>,
    pub headers: Vec<(String, String)>,
    pub file: Arc<File>,
    pub range_manager: Arc<RangeManager>,
    pub speed_estimator: RwLock<EwmaSpeedEstimator>,
    pub is_active: AtomicBool,
    pub single_stream_active: AtomicBool,
    pub is_completed: AtomicBool,
    pub is_flushed: AtomicBool,
    pub error_message: RwLock<Option<String>>,
    pub prefer_http2: AtomicBool,
    pub throttle_hits: AtomicU64,
    pub hedges_triggered: AtomicU32,
    pub slow_replacements: AtomicU32,
    pub current_optimal_workers: AtomicU32,
    pub active_task_workers: AtomicU32,
    pub active_hedge_workers: AtomicU32,
    pub pause_notify: Arc<Notify>,
    pub start_instant: Instant,
}

struct WorkerDropGuard {
    pool: Arc<WorkerPoolManager>,
    task_workers: Arc<DownloadTask>,
}

impl Drop for WorkerDropGuard {
    fn drop(&mut self) {
        self.pool.decrement_worker();
        self.task_workers
            .active_task_workers
            .fetch_sub(1, Ordering::Relaxed);
    }
}

struct HedgeDropGuard(Arc<DownloadTask>);

impl Drop for HedgeDropGuard {
    fn drop(&mut self) {
        self.0.active_hedge_workers.fetch_sub(1, Ordering::AcqRel);
    }
}

pub struct NativeDownloadEngine {
    dns_cache: Arc<OsDnsCache>,
    tls_manager: Arc<TlsManager>,
    buffer_pool: Arc<BufferPool>,
    disk_writer: Arc<DiskWriter>,
    worker_pool: Arc<WorkerPoolManager>,
    downloads: DashMap<String, Arc<DownloadTask>>,
    _writer_handles: Vec<tokio::task::JoinHandle<()>>,
}

impl NativeDownloadEngine {
    /// Attempts to raise the OS soft file-descriptor limit (RLIMIT_NOFILE) up to 4096 on Unix/Android
    /// so 512 full concurrent TCP sockets + DiskWriter/SQLite FDs never hit EMFILE (1024 default soft cap).
    fn ensure_max_fd_limit() {
        #[cfg(unix)]
        unsafe {
            let mut rlim = libc::rlimit {
                rlim_cur: 0,
                rlim_max: 0,
            };
            if libc::getrlimit(libc::RLIMIT_NOFILE, &mut rlim) == 0 {
                let desired = rlim.rlim_max.min(4096);
                if rlim.rlim_cur < desired {
                    rlim.rlim_cur = desired;
                    if libc::setrlimit(libc::RLIMIT_NOFILE, &rlim) != 0 {
                        log::warn!(
                            "Unable to raise RLIMIT_NOFILE to {} (kept cur={})",
                            desired,
                            rlim.rlim_cur
                        );
                    }
                }
            }
        }
    }

    pub fn new(concurrency_tier: u32, max_memory_mb: usize) -> Arc<Self> {
        Self::ensure_max_fd_limit();
        let (writer, handles) = DiskWriter::new(4096);
        // 512 KiB coalescing buffers (256 KiB at >= 256 tiers) minimize DiskWriter pwrite
        // syscalls and flash write amplification while leaving generous headroom at 256 MiB.
        let buffer_size = if concurrency_tier <= 128 {
            512 * 1024
        } else {
            256 * 1024
        };
        let max_memory = max_memory_mb.max(32) * 1024 * 1024;

        Arc::new(Self {
            dns_cache: OsDnsCache::new(Duration::from_secs(120)),
            tls_manager: TlsManager::new(),
            buffer_pool: BufferPool::new(buffer_size, max_memory),
            disk_writer: writer,
            worker_pool: WorkerPoolManager::new(ConcurrencyTier::from_u32(concurrency_tier)),
            downloads: DashMap::new(),
            _writer_handles: handles,
        })
    }

    pub async fn probe_url(&self, url: &str, headers: Vec<(String, String)>) -> ProbeResult {
        let worker = HttpWorker {
            worker_id: 0,
            dns_cache: Arc::clone(&self.dns_cache),
            tls_manager: Arc::clone(&self.tls_manager),
            buffer_pool: Arc::clone(&self.buffer_pool),
            disk_writer: Arc::clone(&self.disk_writer),
        };
        worker.probe_url(url, &headers).await
    }

    pub async fn add_download(
        self: &Arc<Self>,
        download_id: String,
        url_str: String,
        file: File,
        total_size: u64,
        headers: Vec<(String, String)>,
    ) -> Result<(), DownloadEngineError> {
        self.add_download_internal(download_id, url_str, file, total_size, headers, None, None)
            .await
    }

    pub async fn add_download_with_chunks(
        self: &Arc<Self>,
        download_id: String,
        url_str: String,
        file: File,
        total_size: u64,
        headers: Vec<(String, String)>,
        saved_chunks: Vec<SavedChunkState>,
        etag: Option<String>,
    ) -> Result<(), DownloadEngineError> {
        self.add_download_internal(
            download_id,
            url_str,
            file,
            total_size,
            headers,
            Some(saved_chunks),
            etag,
        )
        .await
    }

    async fn add_download_internal(
        self: &Arc<Self>,
        download_id: String,
        url_str: String,
        file: File,
        total_size: u64,
        headers: Vec<(String, String)>,
        saved_chunks: Option<Vec<SavedChunkState>>,
        etag: Option<String>,
    ) -> Result<(), DownloadEngineError> {
        let url =
            Url::parse(&url_str).map_err(|e| DownloadEngineError::InvalidUrl(e.to_string()))?;
        let file_arc = Arc::new(file);

        // Pre-allocate destination file best-effort when total size is known
        DiskWriter::preallocate(&file_arc, total_size)
            .map_err(|e| DownloadEngineError::IoError(e.to_string()))?;

        self.disk_writer
            .register_file(download_id.clone(), Arc::clone(&file_arc));

        let tier = self.worker_pool.current_tier();
        let nominal_chunk_size = match tier {
            0..=8 => 8 * 1024 * 1024,
            9..=16 => 8 * 1024 * 1024,
            17..=32 => 4 * 1024 * 1024,
            33..=64 => 4 * 1024 * 1024,
            65..=128 => 2 * 1024 * 1024,
            _ => 2 * 1024 * 1024,
        };

        let range_mgr = match saved_chunks {
            Some(saved) if !saved.is_empty() => {
                Arc::new(RangeManager::from_saved_chunks(total_size, saved))
            }
            _ => Arc::new(RangeManager::new_with_workers(
                total_size,
                nominal_chunk_size,
                tier,
            )),
        };

        let initial_progress = range_mgr.progress_bytes();
        let mut estimator = EwmaSpeedEstimator::new(0.25);
        estimator.seed_bytes(initial_progress);
        let already_done = range_mgr.is_finished();

        let task = Arc::new(DownloadTask {
            id: download_id.clone(),
            original_url: url_str.clone(),
            resolved_url: RwLock::new(url.to_string()),
            expected_etag: RwLock::new(etag),
            headers,
            file: file_arc,
            range_manager: range_mgr,
            speed_estimator: RwLock::new(estimator),
            is_active: AtomicBool::new(false),
            single_stream_active: AtomicBool::new(false),
            is_completed: AtomicBool::new(already_done),
            is_flushed: AtomicBool::new(already_done),
            error_message: RwLock::new(None),
            prefer_http2: AtomicBool::new(false),
            throttle_hits: AtomicU64::new(0),
            hedges_triggered: AtomicU32::new(0),
            slow_replacements: AtomicU32::new(0),
            current_optimal_workers: AtomicU32::new(tier.min(8)),
            active_task_workers: AtomicU32::new(0),
            active_hedge_workers: AtomicU32::new(0),
            pause_notify: Arc::new(Notify::new()),
            start_instant: Instant::now(),
        });

        self.downloads.insert(download_id, task);
        Ok(())
    }

    pub fn start_download(self: &Arc<Self>, download_id: &str) -> Result<(), DownloadEngineError> {
        let task = self
            .downloads
            .get(download_id)
            .map(|r| Arc::clone(r.value()))
            .ok_or_else(|| DownloadEngineError::DownloadNotFound(download_id.to_string()))?;

        if task.is_active.swap(true, Ordering::SeqCst) {
            return Ok(());
        }

        if task.range_manager.is_finished() {
            task.is_active.store(false, Ordering::SeqCst);
            task.is_completed.store(true, Ordering::Release);
            task.is_flushed.store(true, Ordering::Release);
            return Ok(());
        }

        *task.error_message.write() = None;
        task.is_completed.store(false, Ordering::Release);
        task.is_flushed.store(false, Ordering::Release);
        self.disk_writer.clear_error(&task.id);
        task.range_manager.reset_in_flight_on_resume();
        task.speed_estimator
            .write()
            .seed_bytes(task.range_manager.progress_bytes());

        let scheduler = Arc::new(Scheduler::new(Arc::clone(&task.range_manager), 256 * 1024));
        let engine = Arc::clone(self);

        tokio::spawn(async move {
            engine.run_download_supervisor(task, scheduler).await;
        });

        Ok(())
    }

    async fn run_download_supervisor(
        self: Arc<Self>,
        task: Arc<DownloadTask>,
        scheduler: Arc<Scheduler>,
    ) {
        let initial_cap = self.worker_pool.current_tier().max(1);

        // If started with unknown total_size (e.g., user tapped Start before Detect Details),
        // auto-probe metadata now so we immediately discover Content-Length, ETag & Range splitting.
        if task.range_manager.unknown_size_mode.load(Ordering::Acquire) {
            let probe_target = task.resolved_url.read().clone();
            let probe = self.probe_url(&probe_target, task.headers.clone()).await;
            if probe.error_message.is_none() {
                *task.resolved_url.write() = probe.resolved_url;
                if let Some(etag) = probe.etag {
                    *task.expected_etag.write() = Some(etag);
                }
                if probe.content_length > 0 && probe.accepts_ranges {
                    let len = probe.content_length as u64;
                    let _ = DiskWriter::preallocate(&task.file, len);
                    task.range_manager
                        .repartition_discovered_size(len, initial_cap);
                }
            }
        }

        let effective_cap = if task.range_manager.unknown_size_mode.load(Ordering::Acquire) {
            1
        } else {
            initial_cap
        };
        let mut controller = AdaptiveConcurrencyController::new(effective_cap);
        let mut tier_rx = self.worker_pool.subscribe();
        let mut worker_handles: Vec<(Arc<AtomicBool>, tokio::task::AbortHandle)> = Vec::new();
        let mut next_worker_id: u32 = 0;
        let active_hedges: Arc<parking_lot::Mutex<HashSet<u32>>> =
            Arc::new(parking_lot::Mutex::new(HashSet::new()));

        let spawn_more =
            |count: usize,
             next_id: &mut u32,
             handles: &mut Vec<(Arc<AtomicBool>, tokio::task::AbortHandle)>| {
                for _ in 0..count {
                    let wid = *next_id;
                    *next_id = next_id.wrapping_add(1);
                    let stop_flag = Arc::new(AtomicBool::new(false));

                    let eng = Arc::clone(&self);
                    let t = Arc::clone(&task);
                    let sched = Arc::clone(&scheduler);
                    let sf = Arc::clone(&stop_flag);
                    let jh = tokio::spawn(async move {
                        eng.run_worker_loop(wid, t, sched, sf).await;
                    });
                    handles.push((stop_flag, jh.abort_handle()));
                }
            };

        // Initial warm start (up to min(user_cap, 64)) primes DNS latency + TLS 1.3 tickets cleanly
        let initial_target = controller.current_target() as usize;
        task.current_optimal_workers
            .store(initial_target as u32, Ordering::Release);
        spawn_more(initial_target, &mut next_worker_id, &mut worker_handles);

        let mut tick = tokio::time::interval(Duration::from_millis(150));
        tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);

        loop {
            tokio::select! {
                _ = tick.tick() => {},
                _ = task.pause_notify.notified() => {
                    break;
                }
                _ = tier_rx.changed() => {
                    // User tapped 8/16/32/64/128/256/512 tier live on UI: react immediately
                }
            }

            if !task.is_active.load(Ordering::Acquire) {
                break;
            }

            // 1. Check disk write error surfaced asynchronously by I/O shards
            if let Some(io_err) = self.disk_writer.get_last_error(&task.id) {
                *task.error_message.write() = Some(io_err);
                task.is_active.store(false, Ordering::SeqCst);
                task.pause_notify.notify_waiters();
                break;
            }

            // 2. Single-pass RangeManager snapshot for completion, stall detection, and AIMD telemetry
            let now_ms = task.start_instant.elapsed().as_millis() as u64;
            let sup = task.range_manager.supervisor_snapshot(now_ms, 10_000);

            // Check completion and execute guaranteed DiskWriter flush barrier
            if sup.is_finished {
                if let Err(flush_err) = self.disk_writer.flush_download(&task.id).await {
                    *task.error_message.write() = Some(flush_err);
                } else {
                    task.is_flushed.store(true, Ordering::Release);
                    task.is_completed.store(true, Ordering::Release);
                }
                task.is_active.store(false, Ordering::SeqCst);
                task.pause_notify.notify_waiters();
                break;
            }

            // Stop early if remaining chunks permanently failed
            if !sup.has_pending_or_active {
                *task.error_message.write() =
                    Some("All remaining range chunks failed after retries".to_string());
                task.is_active.store(false, Ordering::SeqCst);
                task.pause_notify.notify_waiters();
                break;
            }

            // 3. Adaptive Concurrency Control + Live Tier Scaling
            let user_cap = if task.range_manager.unknown_size_mode.load(Ordering::Acquire) {
                1
            } else {
                self.worker_pool.current_tier().max(1)
            };
            let downloaded = sup.downloaded_bytes;
            let now_speed = task.speed_estimator.write().update(downloaded);
            let throttle_hits = task.throttle_hits.load(Ordering::Relaxed);
            let active_now = task.active_task_workers.load(Ordering::Relaxed);
            let observed_rtt = self.dns_cache.average_rtt_ms();

            let (desired_workers, prefer_h2) =
                controller.on_tick(now_speed, active_now, observed_rtt, throttle_hits, user_cap);

            task.current_optimal_workers
                .store(desired_workers, Ordering::Release);
            task.prefer_http2.store(prefer_h2, Ordering::Release);

            // Clean finished handles & adjust live worker pool count
            worker_handles.retain(|(t, h)| !t.load(Ordering::Relaxed) && !h.is_finished());
            let active_token_count = worker_handles.len() as u32;
            if desired_workers > active_token_count {
                let to_add = (desired_workers - active_token_count) as usize;
                spawn_more(to_add, &mut next_worker_id, &mut worker_handles);
            } else if desired_workers < active_token_count {
                let excess = (active_token_count - desired_workers) as usize;
                for (token, _) in worker_handles.iter().rev().take(excess) {
                    token.store(true, Ordering::Release);
                }
            }

            // 4. Dead/hung socket replacement (only if stalled >= 10s with 0 bytes; never kill active slow workers)
            for (victim, _gen) in sup.stalled_victims.into_iter().take(2) {
                if task
                    .range_manager
                    .cancel_and_requeue_slow_chunk(&victim, now_ms)
                {
                    task.slow_replacements.fetch_add(1, Ordering::Relaxed);
                    scheduler.notify_wake();
                }
            }

            // 5. Speculative Tail Hedging (capped by ~10% hedge budget & <= 2 active hedges)
            let max_budget = (sup.total_chunks / 10).max(2);
            if task.hedges_triggered.load(Ordering::Relaxed) < max_budget {
                let active_hedge_len = active_hedges.lock().len();
                if active_hedge_len < 2 {
                    if let Some((chunk, pos, end, gen)) =
                        task.range_manager.find_tail_hedge_candidate(now_ms)
                    {
                        let mut guard = active_hedges.lock();
                        if !guard.contains(&chunk.index) {
                            guard.insert(chunk.index);
                            drop(guard);

                            task.hedges_triggered.fetch_add(1, Ordering::Relaxed);
                            let eng = Arc::clone(&self);
                            let t = Arc::clone(&task);
                            let hedges_ref = Arc::clone(&active_hedges);
                            let hid = next_worker_id;
                            next_worker_id = next_worker_id.wrapping_add(1);
                            task.active_hedge_workers.fetch_add(1, Ordering::AcqRel);

                            tokio::spawn(async move {
                                let _hedge_guard = HedgeDropGuard(Arc::clone(&t));
                                let url_now = t.resolved_url.read().clone();
                                let worker = HttpWorker {
                                    worker_id: hid,
                                    dns_cache: Arc::clone(&eng.dns_cache),
                                    tls_manager: Arc::clone(&eng.tls_manager),
                                    buffer_pool: Arc::clone(&eng.buffer_pool),
                                    disk_writer: Arc::clone(&eng.disk_writer),
                                };
                                let res = worker
                                    .execute_tail_hedge(
                                        &t.id,
                                        &url_now,
                                        Arc::clone(&chunk),
                                        gen,
                                        pos,
                                        end,
                                        &t.headers,
                                        &t.is_active,
                                        &t.pause_notify,
                                    )
                                    .await;
                                if matches!(res, Ok(true)) {
                                    t.range_manager.mark_completed(&chunk);
                                }
                                hedges_ref.lock().remove(&chunk.index);
                            });
                        }
                    }
                }
            }
        }

        // Let workers flush their private buffers before the disk writer's final barrier.
        for (token, _) in &worker_handles {
            token.store(true, Ordering::Release);
        }
        task.pause_notify.notify_waiters();
        while task.active_task_workers.load(Ordering::Acquire) > 0
            || task.active_hedge_workers.load(Ordering::Acquire) > 0
        {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        drop(worker_handles);
        if !task.is_flushed.load(Ordering::Acquire) {
            let _ = self.disk_writer.flush_download(&task.id).await;
            if task.range_manager.is_finished()
                && self.disk_writer.get_last_error(&task.id).is_none()
            {
                task.is_flushed.store(true, Ordering::Release);
                task.is_completed.store(true, Ordering::Release);
            }
        }
        task.speed_estimator.write().reset_speed();
    }

    async fn run_worker_loop(
        &self,
        worker_id: u32,
        task: Arc<DownloadTask>,
        scheduler: Arc<Scheduler>,
        stop_flag: Arc<AtomicBool>,
    ) {
        self.worker_pool.increment_worker();
        task.active_task_workers.fetch_add(1, Ordering::Relaxed);
        let _guard = WorkerDropGuard {
            pool: Arc::clone(&self.worker_pool),
            task_workers: Arc::clone(&task),
        };

        let worker = HttpWorker {
            worker_id,
            dns_cache: Arc::clone(&self.dns_cache),
            tls_manager: Arc::clone(&self.tls_manager),
            buffer_pool: Arc::clone(&self.buffer_pool),
            disk_writer: Arc::clone(&self.disk_writer),
        };

        let mut conn_slot: Option<PersistentConn> = None;

        while task.is_active.load(Ordering::Acquire) && !stop_flag.load(Ordering::Acquire) {
            let now_ms = task.start_instant.elapsed().as_millis() as u64;
            if let Some((chunk, expected_gen)) = scheduler.acquire_work(worker_id, now_ms) {
                let signals = TaskSharedSignals {
                    download_id: &task.id,
                    expected_total_size: &task.range_manager.total_size,
                    is_active: &task.is_active,
                    single_stream_active: &task.single_stream_active,
                    pause_notify: &task.pause_notify,
                    start_instant: task.start_instant,
                    resolved_url: &task.resolved_url,
                    expected_etag: &task.expected_etag,
                    prefer_http2: &task.prefer_http2,
                    throttle_hits: &task.throttle_hits,
                };

                let outcome = worker
                    .download_range(
                        &signals,
                        Arc::clone(&chunk),
                        expected_gen,
                        &task.headers,
                        &mut conn_slot,
                    )
                    .await;

                match outcome {
                    Ok(ChunkOutcome::Completed) => {
                        task.range_manager.mark_completed(&chunk);
                        // Loop immediately with warm PersistentConn keep-alive!
                    }
                    Ok(ChunkOutcome::Paused) => {
                        task.range_manager
                            .requeue_chunk(&chunk, expected_gen, false);
                        break;
                    }
                    Ok(ChunkOutcome::Replaced) => {
                        // Superseded by slow-worker replacement or winning tail hedge
                    }
                    Ok(ChunkOutcome::Redirect { .. }) => {
                        task.range_manager
                            .requeue_chunk(&chunk, expected_gen, false);
                    }
                    Ok(ChunkOutcome::ServerReturnedFullOk { content_length }) => {
                        // Server ignored Range header: safely reset to 1 sequential stream from offset 0
                        if !task.single_stream_active.swap(true, Ordering::SeqCst) {
                            task.range_manager.fallback_to_single_stream(content_length);
                            task.range_manager
                                .unknown_size_mode
                                .store(true, Ordering::Release);
                        } else {
                            break;
                        }
                    }
                    Err(DownloadEngineError::FileMutationDetected)
                    | Err(DownloadEngineError::InvalidUrl(_)) => {
                        task.range_manager.requeue_chunk(&chunk, expected_gen, true);
                        *task.error_message.write() =
                            Some("Origin file changed or invalid URL".to_string());
                        task.is_active.store(false, Ordering::SeqCst);
                        task.pause_notify.notify_waiters();
                        break;
                    }
                    Err(err) => {
                        let retries = chunk.retry_count.load(Ordering::Relaxed);
                        let is_fatal = retries >= 6;
                        task.range_manager
                            .requeue_chunk(&chunk, expected_gen, is_fatal);
                        if !is_fatal {
                            scheduler.notify_one();
                        }
                        if is_fatal {
                            log::warn!(
                                "Chunk {} exhausted retries on {}: {}",
                                chunk.index,
                                task.id,
                                err
                            );
                            break;
                        }
                        // Bounded exponential backoff + jitter on transient failure
                        let backoff_ms =
                            (150u64 << retries.min(4)).min(3000) + ((worker_id as u64 % 5) * 35);
                        tokio::select! {
                            _ = tokio::time::sleep(Duration::from_millis(backoff_ms)) => {},
                            _ = task.pause_notify.notified() => break,
                        }
                    }
                }
            } else {
                if task.range_manager.is_finished() || !task.range_manager.has_pending_or_active() {
                    break;
                }
                let wait_ms = if task
                    .range_manager
                    .has_pending_or_stealable(scheduler.min_split_size(), now_ms)
                {
                    75
                } else {
                    400
                };
                tokio::select! {
                    _ = tokio::time::sleep(Duration::from_millis(wait_ms)) => {},
                    _ = scheduler.wait_for_work() => {},
                    _ = task.pause_notify.notified() => break,
                }
            }
        }
    }

    pub async fn pause_download(&self, download_id: &str) -> Result<(), DownloadEngineError> {
        let task = self
            .downloads
            .get(download_id)
            .map(|entry| Arc::clone(entry.value()))
            .ok_or_else(|| DownloadEngineError::DownloadNotFound(download_id.to_string()))?;

        task.is_active.store(false, Ordering::SeqCst);
        task.pause_notify.notify_waiters();
        while task.active_task_workers.load(Ordering::Acquire) > 0
            || task.active_hedge_workers.load(Ordering::Acquire) > 0
        {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        self.disk_writer
            .flush_download(download_id)
            .await
            .map_err(DownloadEngineError::IoError)?;
        Ok(())
    }

    pub fn remove_download(&self, download_id: &str) {
        if let Some((_, task)) = self.downloads.remove(download_id) {
            task.is_active.store(false, Ordering::SeqCst);
            task.pause_notify.notify_waiters();
        }
        self.disk_writer.unregister_file(download_id);
    }

    pub fn set_concurrency(&self, tier: u32) {
        self.worker_pool.set_tier(ConcurrencyTier::from_u32(tier));
    }

    pub fn invalidate_dns(&self) {
        self.dns_cache.invalidate_all();
    }

    pub fn get_engine_snapshot(&self) -> EngineSnapshot {
        let total_downloaded: u64 = self
            .downloads
            .iter()
            .map(|t| t.range_manager.progress_bytes())
            .sum();

        let aggregate_speed: u64 = self
            .downloads
            .iter()
            .filter(|t| t.is_active.load(Ordering::Relaxed))
            .map(|t| t.speed_estimator.read().current_speed())
            .sum();

        let optimal_sum: u32 = self
            .downloads
            .iter()
            .filter(|t| t.is_active.load(Ordering::Relaxed))
            .map(|t| t.current_optimal_workers.load(Ordering::Relaxed))
            .max()
            .unwrap_or(self.worker_pool.current_tier().min(8));

        let any_h2 = self
            .downloads
            .iter()
            .any(|t| t.is_active.load(Ordering::Relaxed) && t.prefer_http2.load(Ordering::Relaxed));

        let total_hedges: u32 = self
            .downloads
            .iter()
            .map(|t| t.hedges_triggered.load(Ordering::Relaxed))
            .sum();

        let total_replacements: u32 = self
            .downloads
            .iter()
            .map(|t| t.slow_replacements.load(Ordering::Relaxed))
            .sum();

        EngineSnapshot {
            concurrency_tier: self.worker_pool.current_tier(),
            active_workers: self.worker_pool.active_workers(),
            optimal_workers: optimal_sum,
            total_downloaded_bytes: total_downloaded,
            aggregate_speed_bps: aggregate_speed,
            buffer_pool_used_bytes: self.buffer_pool.used_bytes() as u64,
            buffer_pool_capacity_bytes: self.buffer_pool.capacity_bytes() as u64,
            active_downloads_count: self
                .downloads
                .iter()
                .filter(|t| t.is_active.load(Ordering::Relaxed))
                .count() as u32,
            protocol_mode: if any_h2 {
                "HTTP/2+H1".to_string()
            } else {
                "HTTP/1.1 Keep-Alive".to_string()
            },
            hedges_triggered: total_hedges,
            slow_replacements: total_replacements,
        }
    }

    pub fn get_download_snapshot(&self, download_id: &str) -> Option<DownloadSnapshot> {
        let task = self.downloads.get(download_id)?;
        let downloaded = task.range_manager.progress_bytes();
        let total = task.range_manager.total_size.load(Ordering::Acquire);
        let is_active = task.is_active.load(Ordering::Acquire);
        let speed = if is_active {
            // Read supervisor-computed EWMA cleanly without perturbing its sampling window
            let cached = task.speed_estimator.read().current_speed();
            if cached > 0 {
                cached
            } else {
                task.speed_estimator.write().update(downloaded)
            }
        } else {
            0
        };

        let eta = if speed > 0 && total > downloaded {
            (total - downloaded) / speed
        } else {
            0
        };

        let err_msg = task.error_message.read().clone();
        let status = if err_msg.is_some() {
            "Failed".to_string()
        } else if task.is_completed.load(Ordering::Acquire)
            && task.is_flushed.load(Ordering::Acquire)
        {
            "Completed".to_string()
        } else if !is_active {
            "Paused".to_string()
        } else {
            "Downloading".to_string()
        };

        let (completed_chunks, total_chunks) = task.range_manager.completed_chunks_count();
        let protocol = if task.prefer_http2.load(Ordering::Relaxed) {
            "HTTP/2".to_string()
        } else {
            "HTTP/1.1".to_string()
        };

        let resolved_url = task.resolved_url.read().clone();
        let etag = task.expected_etag.read().clone();

        Some(DownloadSnapshot {
            download_id: download_id.to_string(),
            status,
            total_bytes: total,
            downloaded_bytes: downloaded,
            speed_bps: speed,
            eta_seconds: eta,
            active_workers: task.active_task_workers.load(Ordering::Relaxed),
            optimal_workers: task.current_optimal_workers.load(Ordering::Relaxed),
            total_chunks,
            completed_chunks,
            protocol,
            resolved_url,
            etag,
            error_message: err_msg,
        })
    }

    pub fn get_chunks_snapshot(&self, download_id: &str) -> Vec<ChunkSnapshot> {
        let task = match self.downloads.get(download_id) {
            Some(t) => t,
            None => return Vec::new(),
        };

        task.range_manager
            .snapshot_chunks()
            .into_iter()
            .map(
                |(index, start, end, written, total_len, speed_bps, worker_id, status)| {
                    ChunkSnapshot {
                        index,
                        start_offset: start,
                        end_offset: end,
                        written_bytes: written,
                        total_bytes: total_len,
                        speed_bps,
                        worker_id,
                        status,
                    }
                },
            )
            .collect()
    }
}
