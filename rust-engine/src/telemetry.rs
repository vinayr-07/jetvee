use std::time::Instant;

#[derive(Debug, Clone, uniffi::Record)]
pub struct EngineSnapshot {
    pub concurrency_tier: u32,
    pub active_workers: u32,
    pub optimal_workers: u32,
    pub total_downloaded_bytes: u64,
    pub aggregate_speed_bps: u64,
    pub buffer_pool_used_bytes: u64,
    pub buffer_pool_capacity_bytes: u64,
    pub active_downloads_count: u32,
    pub protocol_mode: String,
    pub hedges_triggered: u32,
    pub slow_replacements: u32,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, uniffi::Enum)]
pub enum DurabilityPolicy {
    FlushOnly,
    SyncData,
    SyncAll,
}

#[derive(Debug, Clone, uniffi::Record)]
pub struct DownloadSnapshot {
    pub download_id: String,
    pub status: String,
    pub total_bytes: u64,
    pub downloaded_bytes: u64,
    pub network_received_bytes: u64,
    pub writer_accepted_bytes: u64,
    pub physically_written_bytes: u64,
    pub durably_committed_bytes: u64,
    pub speed_bps: u64,
    pub eta_seconds: u64,
    pub active_workers: u32,
    pub optimal_workers: u32,
    pub total_chunks: u32,
    pub completed_chunks: u32,
    pub protocol: String,
    pub resolved_url: String,
    pub etag: Option<String>,
    pub error_message: Option<String>,
}

#[derive(Debug, Clone, uniffi::Record)]
pub struct CheckpointResult {
    pub download_id: String,
    pub network_received_bytes: u64,
    pub writer_accepted_bytes: u64,
    pub physically_written_bytes: u64,
    pub durably_committed_bytes: u64,
    pub chunks: Vec<SavedChunkState>,
}

#[derive(Debug, Clone, uniffi::Record)]
pub struct ChunkSnapshot {
    pub index: u32,
    pub start_offset: u64,
    pub end_offset: u64,
    pub written_bytes: u64,
    pub total_bytes: u64,
    pub speed_bps: u64,
    pub worker_id: u32,
    pub status: String,
}

#[derive(Debug, Clone, uniffi::Record)]
pub struct SavedChunkState {
    pub index: u32,
    pub start_offset: u64,
    pub end_offset: u64,
    pub written_bytes: u64,
    pub is_completed: bool,
}

#[derive(Debug, Clone, uniffi::Record)]
pub struct ProbeResult {
    pub resolved_url: String,
    pub content_length: i64,
    pub file_name: String,
    pub mime_type: String,
    pub accepts_ranges: bool,
    pub etag: Option<String>,
    pub last_modified: Option<String>,
    pub error_message: Option<String>,
}

/// Exponentially Weighted Moving Average speed estimator
#[derive(Debug)]
pub struct EwmaSpeedEstimator {
    alpha: f64,
    smoothed_speed: f64,
    last_bytes: u64,
    last_sample: Instant,
}

impl EwmaSpeedEstimator {
    pub fn new(alpha: f64) -> Self {
        Self {
            alpha,
            smoothed_speed: 0.0,
            last_bytes: 0,
            last_sample: Instant::now(),
        }
    }

    pub fn seed_bytes(&mut self, initial_bytes: u64) {
        self.last_bytes = initial_bytes;
        self.last_sample = Instant::now();
    }

    pub fn update(&mut self, current_total_bytes: u64) -> u64 {
        let now = Instant::now();
        let elapsed = now.duration_since(self.last_sample).as_secs_f64();
        if elapsed < 0.1 {
            return self.smoothed_speed.max(0.0) as u64;
        }

        let bytes_delta = current_total_bytes.saturating_sub(self.last_bytes);
        let instantaneous_bps = (bytes_delta as f64) / elapsed;

        if self.smoothed_speed == 0.0 {
            self.smoothed_speed = instantaneous_bps;
        } else {
            self.smoothed_speed =
                (self.alpha * instantaneous_bps) + ((1.0 - self.alpha) * self.smoothed_speed);
        }

        self.last_bytes = current_total_bytes;
        self.last_sample = now;
        self.smoothed_speed.max(0.0) as u64
    }

    pub fn reset_speed(&mut self) {
        self.smoothed_speed = 0.0;
        self.last_sample = Instant::now();
    }

    pub fn current_speed(&self) -> u64 {
        self.smoothed_speed.max(0.0) as u64
    }
}
