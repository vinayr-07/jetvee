use crate::engine::NativeDownloadEngine;
use crate::errors::DownloadEngineError;
use crate::telemetry::{
    CheckpointResult, ChunkSnapshot, DownloadSnapshot, DurabilityPolicy, EngineSnapshot,
    ProbeResult, SavedChunkState,
};
use crate::worker_pool::ResourceLimits;
use std::fs::File;
use std::sync::Arc;

#[derive(uniffi::Object)]
pub struct NativeEngineBridge {
    // Field order matters: `engine` MUST drop BEFORE `runtime` so DiskWriter shard
    // channels close cleanly and worker_loop blocking threads exit before runtime shutdown.
    engine: Arc<NativeDownloadEngine>,
    runtime: Arc<tokio::runtime::Runtime>,
}

#[uniffi::export]
impl NativeEngineBridge {
    #[uniffi::constructor]
    pub fn new(concurrency_tier: u32, max_memory_mb: u32) -> Self {
        let runtime = Arc::new(
            tokio::runtime::Builder::new_multi_thread()
                .enable_all()
                .build()
                .expect("Failed to initialize Tokio runtime"),
        );
        let _guard = runtime.enter();
        let engine = NativeDownloadEngine::new(concurrency_tier, max_memory_mb as usize);
        Self { engine, runtime }
    }

    pub fn probe_url(&self, url: String, headers: Vec<HeaderEntry>) -> ProbeResult {
        let header_tuples: Vec<(String, String)> =
            headers.into_iter().map(|h| (h.key, h.value)).collect();
        let _guard = self.runtime.enter();
        self.runtime
            .block_on(async { self.engine.probe_url(&url, header_tuples).await })
    }

    pub fn add_download_with_fd(
        &self,
        download_id: String,
        url: String,
        raw_fd: i32,
        total_size: u64,
        headers: Vec<HeaderEntry>,
    ) -> Result<(), DownloadEngineError> {
        let file = file_from_raw(raw_fd)?;
        let header_tuples = headers.into_iter().map(|h| (h.key, h.value)).collect();

        let _guard = self.runtime.enter();
        self.runtime.block_on(async {
            self.engine
                .add_download(download_id, url, file, total_size, header_tuples)
                .await
        })
    }

    pub fn add_download_resumable(
        &self,
        download_id: String,
        url: String,
        raw_fd: i32,
        total_size: u64,
        headers: Vec<HeaderEntry>,
        saved_chunks: Vec<SavedChunkState>,
        etag: Option<String>,
    ) -> Result<(), DownloadEngineError> {
        let file = file_from_raw(raw_fd)?;
        let header_tuples = headers.into_iter().map(|h| (h.key, h.value)).collect();

        let _guard = self.runtime.enter();
        self.runtime.block_on(async {
            self.engine
                .add_download_with_chunks(
                    download_id,
                    url,
                    file,
                    total_size,
                    header_tuples,
                    saved_chunks,
                    etag,
                )
                .await
        })
    }

    pub fn start_download(&self, download_id: String) -> Result<(), DownloadEngineError> {
        let _guard = self.runtime.enter();
        self.engine.start_download(&download_id)
    }

    pub fn pause_download(&self, download_id: String) -> Result<(), DownloadEngineError> {
        let _guard = self.runtime.enter();
        self.runtime
            .block_on(self.engine.pause_download(&download_id))
    }

    pub fn remove_download(&self, download_id: String) -> Result<(), DownloadEngineError> {
        let _guard = self.runtime.enter();
        self.runtime
            .block_on(self.engine.remove_download(&download_id))
    }

    pub fn remove_download_with_policy(
        &self,
        download_id: String,
        policy: DurabilityPolicy,
    ) -> Result<(), DownloadEngineError> {
        let _guard = self.runtime.enter();
        self.runtime
            .block_on(self.engine.remove_download_with_policy(&download_id, policy))
    }

    pub fn checkpoint_download(
        &self,
        download_id: String,
        policy: DurabilityPolicy,
    ) -> Result<CheckpointResult, DownloadEngineError> {
        let _guard = self.runtime.enter();
        self.runtime
            .block_on(self.engine.checkpoint_download(&download_id, policy))
    }

    pub fn set_resource_limits(
        &self,
        global_capacity: u32,
        per_download_capacity: u32,
        per_host_capacity: u32,
        max_hedges_per_download: u32,
    ) {
        self.engine.set_resource_limits(ResourceLimits {
            global_capacity: global_capacity.max(1),
            default_per_download_capacity: per_download_capacity.max(1),
            default_per_host_capacity: per_host_capacity.max(1),
            max_hedges_per_download: max_hedges_per_download.max(1),
        });
    }

    pub fn set_concurrency_tier(&self, tier: u32) {
        self.engine.set_concurrency(tier);
    }

    pub fn invalidate_dns_cache(&self) {
        self.engine.invalidate_dns();
    }

    pub fn get_engine_snapshot(&self) -> EngineSnapshot {
        self.engine.get_engine_snapshot()
    }

    pub fn get_download_snapshot(&self, download_id: String) -> Option<DownloadSnapshot> {
        self.engine.get_download_snapshot(&download_id)
    }

    pub fn get_chunks_snapshot(&self, download_id: String) -> Vec<ChunkSnapshot> {
        self.engine.get_chunks_snapshot(&download_id)
    }

    pub fn get_engine_version(&self) -> String {
        "Jetvee Native Engine v2.0 (Keep-Alive • TLS 0-RTT • AIMD • pwritev)".to_string()
    }
}

#[derive(Clone, Debug, uniffi::Record)]
pub struct HeaderEntry {
    pub key: String,
    pub value: String,
}

fn file_from_raw(raw_fd: i32) -> Result<File, DownloadEngineError> {
    #[cfg(unix)]
    {
        use std::os::unix::io::FromRawFd;
        if raw_fd < 0 {
            return Err(DownloadEngineError::InvalidFileDescriptor);
        }
        let flags = unsafe { libc::fcntl(raw_fd, libc::F_GETFL) };
        if flags < 0 {
            return Err(DownloadEngineError::InvalidFileDescriptor);
        }
        let file = unsafe { File::from_raw_fd(raw_fd) };
        let access_mode = flags & libc::O_ACCMODE;
        if access_mode != libc::O_WRONLY && access_mode != libc::O_RDWR {
            return Err(DownloadEngineError::InvalidFileDescriptor);
        }
        Ok(file)
    }

    #[cfg(windows)]
    {
        use std::os::windows::io::FromRawHandle;
        if raw_fd <= 0 {
            return Err(DownloadEngineError::InvalidFileDescriptor);
        }
        Ok(unsafe { File::from_raw_handle(raw_fd as usize as *mut _) })
    }
}

#[cfg(test)]
mod ffi_tests {
    use super::*;

    #[test]
    fn rejects_negative_raw_fd_and_reports_unknown_ids() {
        let bridge = NativeEngineBridge::new(8, 32);
        let err = bridge
            .add_download_with_fd(
                "bad-fd".to_string(),
                "https://example.com/a.bin".to_string(),
                -1,
                1024,
                vec![],
            )
            .unwrap_err();
        assert!(matches!(err, DownloadEngineError::InvalidFileDescriptor));

        let cp_err = bridge
            .checkpoint_download("missing".to_string(), DurabilityPolicy::SyncData)
            .unwrap_err();
        assert!(matches!(cp_err, DownloadEngineError::DownloadNotFound(_)));

        assert!(bridge.remove_download("missing".to_string()).is_ok());
    }
}
