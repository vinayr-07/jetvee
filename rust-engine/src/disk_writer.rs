use crate::buffer_pool::PooledBuffer;
use crate::telemetry::DurabilityPolicy;
use parking_lot::{Mutex, RwLock};
use std::collections::HashMap;
use std::fs::File;
use std::io::IoSlice;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use tokio::sync::mpsc::{self, Receiver, Sender};
use tokio::sync::oneshot;

const NUM_SHARDS: usize = 4;

pub enum WritePayload {
    Pooled(PooledBuffer),
    Owned(Vec<u8>),
}

impl WritePayload {
    pub fn as_slice(&self) -> &[u8] {
        match self {
            WritePayload::Pooled(buf) => buf.as_slice(),
            WritePayload::Owned(vec) => vec.as_slice(),
        }
    }

    pub fn len(&self) -> usize {
        self.as_slice().len()
    }
}

pub enum DiskCommand {
    Write {
        download_id: String,
        offset: u64,
        payload: WritePayload,
    },
    Flush {
        download_id: String,
        ack: oneshot::Sender<Result<(), String>>,
    },
}

struct RegisteredFile {
    file: Arc<File>,
    last_error: Arc<Mutex<Option<String>>>,
    accepted_bytes: Arc<AtomicU64>,
    physically_written_bytes: Arc<AtomicU64>,
    durably_committed_bytes: Arc<AtomicU64>,
}

pub struct DiskWriter {
    shards: Vec<Sender<DiskCommand>>,
    files: Arc<RwLock<HashMap<String, RegisteredFile>>>,
    total_written: Arc<AtomicU64>,
    vectored_batches: Arc<AtomicU64>,
}

impl DiskWriter {
    pub fn new(channel_capacity: usize) -> (Arc<Self>, Vec<tokio::task::JoinHandle<()>>) {
        let files = Arc::new(RwLock::new(HashMap::new()));
        let total_written = Arc::new(AtomicU64::new(0));
        let vectored_batches = Arc::new(AtomicU64::new(0));

        let per_shard_cap = (channel_capacity / NUM_SHARDS).max(128);
        let mut shards = Vec::with_capacity(NUM_SHARDS);
        let mut handles = Vec::with_capacity(NUM_SHARDS);

        for _ in 0..NUM_SHARDS {
            let (tx, rx) = mpsc::channel::<DiskCommand>(per_shard_cap);
            let files_clone = Arc::clone(&files);
            let written_clone = Arc::clone(&total_written);
            let batches_clone = Arc::clone(&vectored_batches);

            let handle = tokio::task::spawn_blocking(move || {
                Self::writer_loop(rx, files_clone, written_clone, batches_clone);
            });
            shards.push(tx);
            handles.push(handle);
        }

        let writer = Arc::new(Self {
            shards,
            files,
            total_written,
            vectored_batches,
        });

        (writer, handles)
    }

    pub fn register_file(&self, download_id: String, file: Arc<File>) {
        self.register_file_with_initial_bytes(download_id, file, 0);
    }

    pub fn register_file_with_initial_bytes(
        &self,
        download_id: String,
        file: Arc<File>,
        initial_durable_bytes: u64,
    ) {
        let mut map = self.files.write();
        map.insert(
            download_id,
            RegisteredFile {
                file,
                last_error: Arc::new(Mutex::new(None)),
                accepted_bytes: Arc::new(AtomicU64::new(initial_durable_bytes)),
                physically_written_bytes: Arc::new(AtomicU64::new(initial_durable_bytes)),
                durably_committed_bytes: Arc::new(AtomicU64::new(initial_durable_bytes)),
            },
        );
    }

    pub fn unregister_file(&self, download_id: &str) {
        let removed = {
            let mut map = self.files.write();
            map.remove(download_id)
        };
        if let Some(reg) = removed {
            let _ = reg.file.sync_all();
        }
    }

    pub fn unregister_file_only(&self, download_id: &str) {
        let mut map = self.files.write();
        map.remove(download_id);
    }

    pub fn is_registered(&self, download_id: &str) -> bool {
        self.files.read().contains_key(download_id)
    }

    pub fn set_durably_committed(&self, download_id: &str, durable: u64) {
        if let Some(reg) = self.files.read().get(download_id) {
            reg.durably_committed_bytes.store(durable, Ordering::Release);
        }
    }

    pub fn byte_stages(&self, download_id: &str) -> (u64, u64, u64) {
        self.files
            .read()
            .get(download_id)
            .map(|r| {
                (
                    r.accepted_bytes.load(Ordering::Acquire),
                    r.physically_written_bytes.load(Ordering::Acquire),
                    r.durably_committed_bytes.load(Ordering::Acquire),
                )
            })
            .unwrap_or((0, 0, 0))
    }

    pub fn clear_error(&self, download_id: &str) {
        if let Some(reg) = self.files.read().get(download_id) {
            *reg.last_error.lock() = None;
        }
    }

    pub fn get_last_error(&self, download_id: &str) -> Option<String> {
        self.files
            .read()
            .get(download_id)
            .and_then(|reg| reg.last_error.lock().clone())
    }

    fn shard_index(download_id: &str, offset: u64) -> usize {
        let mut h: usize = 5381;
        for b in download_id.as_bytes() {
            h = h.wrapping_mul(33).wrapping_add(*b as usize);
        }
        // Stripe by 16 MiB sequential regions across the 4 dedicated blocking I/O threads
        // to minimize random flash write amplification on Android UFS/F2FS storage.
        let stripe = (offset >> 24) as usize;
        (h ^ stripe) % NUM_SHARDS
    }

    pub async fn submit_write_payload(
        &self,
        download_id: String,
        offset: u64,
        payload: WritePayload,
    ) -> Result<(), String> {
        let payload_len = payload.len() as u64;
        if payload_len == 0 {
            return Ok(());
        }
        if let Some(err) = self.get_last_error(&download_id) {
            return Err(err);
        }
        if !self.is_registered(&download_id) {
            return Err(format!("Download file not registered: {}", download_id));
        }

        let idx = Self::shard_index(&download_id, offset);
        let permit = self.shards[idx]
            .reserve()
            .await
            .map_err(|_| "Disk writer shard closed".to_string())?;

        {
            let map = self.files.read();
            let reg = map
                .get(&download_id)
                .ok_or_else(|| format!("Download file unregistered: {}", download_id))?;
            if let Some(err) = reg.last_error.lock().clone() {
                return Err(err);
            }
            reg.accepted_bytes.fetch_add(payload_len, Ordering::SeqCst);
        }

        permit.send(DiskCommand::Write {
            download_id,
            offset,
            payload,
        });
        Ok(())
    }

    /// Sends a flush barrier to all shards and waits until every previously submitted write
    /// for `download_id` has been written to the OS file descriptor, synchronizing according to `policy`.
    pub async fn flush_download(&self, download_id: &str) -> Result<(), String> {
        self.flush_download_with_policy(download_id, DurabilityPolicy::SyncData)
            .await
    }

    pub async fn flush_download_with_policy(
        &self,
        download_id: &str,
        policy: DurabilityPolicy,
    ) -> Result<(), String> {
        let mut receivers = Vec::with_capacity(NUM_SHARDS);
        for shard in &self.shards {
            let (tx, rx) = oneshot::channel();
            shard
                .send(DiskCommand::Flush {
                    download_id: download_id.to_string(),
                    ack: tx,
                })
                .await
                .map_err(|_| "Disk writer shard closed before flush".to_string())?;
            receivers.push(rx);
        }

        for rx in receivers {
            rx.await
                .map_err(|_| "Disk writer shard dropped flush acknowledgement".to_string())??;
        }

        if let Some(err) = self.get_last_error(download_id) {
            return Err(err);
        }

        if policy != DurabilityPolicy::FlushOnly {
            let file_opt = self
                .files
                .read()
                .get(download_id)
                .map(|r| Arc::clone(&r.file));
            if let Some(file) = file_opt {
                tokio::task::spawn_blocking(move || match policy {
                    DurabilityPolicy::FlushOnly => Ok(()),
                    DurabilityPolicy::SyncData => file.sync_data(),
                    DurabilityPolicy::SyncAll => file.sync_all(),
                })
                .await
                .map_err(|e| format!("Disk sync task failed: {}", e))?
                .map_err(|e| format!("Disk sync failed: {}", e))?;
            }
        }
        Ok(())
    }

    pub fn total_written_bytes(&self) -> u64 {
        self.total_written.load(Ordering::Relaxed)
    }

    pub fn vectored_batches_saved(&self) -> u64 {
        self.vectored_batches.load(Ordering::Relaxed)
    }

    fn writer_loop(
        mut rx: Receiver<DiskCommand>,
        files: Arc<RwLock<HashMap<String, RegisteredFile>>>,
        total_written: Arc<AtomicU64>,
        vectored_batches: Arc<AtomicU64>,
    ) {
        let mut pending_writes: Vec<(String, u64, WritePayload)> = Vec::with_capacity(64);

        while let Some(first_cmd) = rx.blocking_recv() {
            let mut flush_barriers: Vec<(String, oneshot::Sender<Result<(), String>>)> = Vec::new();
            Self::enqueue_cmd(first_cmd, &mut pending_writes, &mut flush_barriers);

            // Drain any ready commands to coalesce contiguous offsets into pwritev batches
            while pending_writes.len() < 64 && flush_barriers.is_empty() {
                match rx.try_recv() {
                    Ok(cmd) => Self::enqueue_cmd(cmd, &mut pending_writes, &mut flush_barriers),
                    Err(_) => break,
                }
            }

            if !pending_writes.is_empty() {
                Self::execute_write_batch(
                    &mut pending_writes,
                    &files,
                    &total_written,
                    &vectored_batches,
                );
            }

            for (dl_id, ack) in flush_barriers {
                let err = files
                    .read()
                    .get(&dl_id)
                    .and_then(|r| r.last_error.lock().clone());
                let _ = match err {
                    Some(e) => ack.send(Err(e)),
                    None => ack.send(Ok(())),
                };
            }
        }
    }

    fn enqueue_cmd(
        cmd: DiskCommand,
        writes: &mut Vec<(String, u64, WritePayload)>,
        flushes: &mut Vec<(String, oneshot::Sender<Result<(), String>>)>,
    ) {
        match cmd {
            DiskCommand::Write {
                download_id,
                offset,
                payload,
            } => writes.push((download_id, offset, payload)),
            DiskCommand::Flush { download_id, ack } => flushes.push((download_id, ack)),
        }
    }

    fn execute_write_batch(
        writes: &mut Vec<(String, u64, WritePayload)>,
        files: &Arc<RwLock<HashMap<String, RegisteredFile>>>,
        total_written: &AtomicU64,
        vectored_batches: &AtomicU64,
    ) {
        // Sort by (download_id, offset) so adjacent writes coalesce cleanly
        writes.sort_by(|a, b| a.0.cmp(&b.0).then_with(|| a.1.cmp(&b.1)));

        let mut i = 0;
        let mut cached_dl_id: Option<String> = None;
        let mut cached_entry: Option<(Arc<File>, Arc<Mutex<Option<String>>>, Arc<AtomicU64>)> =
            None;

        while i < writes.len() {
            let dl_id = &writes[i].0;
            let base_offset = writes[i].1;
            let mut end_offset = base_offset + writes[i].2.len() as u64;
            let mut j = i + 1;

            while j < writes.len() && &writes[j].0 == dl_id && writes[j].1 == end_offset {
                end_offset += writes[j].2.len() as u64;
                j += 1;
            }

            if cached_dl_id.as_deref() != Some(dl_id.as_str()) {
                cached_dl_id = Some(dl_id.clone());
                let map = files.read();
                cached_entry = map.get(dl_id).map(|r| {
                    (
                        Arc::clone(&r.file),
                        Arc::clone(&r.last_error),
                        Arc::clone(&r.physically_written_bytes),
                    )
                });
            }

            if let Some((ref file, ref err_slot, ref file_physical)) = cached_entry {
                let batch_len = (end_offset - base_offset) as usize;
                let write_res = if j - i == 1 {
                    Self::write_at_pos(file, base_offset, writes[i].2.as_slice())
                } else {
                    vectored_batches.fetch_add((j - i - 1) as u64, Ordering::Relaxed);
                    let slices: Vec<IoSlice<'_>> = writes[i..j]
                        .iter()
                        .map(|w| IoSlice::new(w.2.as_slice()))
                        .collect();
                    Self::write_vectored_at(file, base_offset, &slices)
                };

                match write_res {
                    Ok(()) => {
                        file_physical.fetch_add(batch_len as u64, Ordering::Release);
                        total_written.fetch_add(batch_len as u64, Ordering::Relaxed);
                    }
                    Err(e) => {
                        let msg = format!("Disk write failed at offset {}: {}", base_offset, e);
                        log::error!("{} (download {})", msg, dl_id);
                        *err_slot.lock() = Some(msg);
                    }
                }
            }

            i = j;
        }

        // Clearing drops PooledBuffers right here on the I/O thread, returning capacity to BufferPool
        writes.clear();
    }

    #[cfg(unix)]
    pub fn write_vectored_at(
        file: &File,
        offset: u64,
        slices: &[IoSlice<'_>],
    ) -> std::io::Result<()> {
        if slices.is_empty() {
            return Ok(());
        }
        if slices.len() == 1 {
            return Self::write_at_pos(file, offset, slices[0].as_ref());
        }

        use std::os::unix::io::AsRawFd;
        let fd = file.as_raw_fd();
        let mut cur_offset = offset;
        let mut slice_idx = 0;
        let mut slice_byte_off = 0usize;

        while slice_idx < slices.len() {
            let mut iovecs = [libc::iovec {
                iov_base: std::ptr::null_mut(),
                iov_len: 0,
            }; 16];
            let mut iov_count = 0usize;
            for s in &slices[slice_idx..slices.len().min(slice_idx + 16)] {
                let bytes: &[u8] = s.as_ref();
                let start = if iov_count == 0 { slice_byte_off } else { 0 };
                let part = &bytes[start..];
                if !part.is_empty() {
                    iovecs[iov_count] = libc::iovec {
                        iov_base: part.as_ptr() as *mut libc::c_void,
                        iov_len: part.len(),
                    };
                    iov_count += 1;
                }
            }

            if iov_count == 0 {
                break;
            }

            let written = unsafe {
                libc::pwritev(
                    fd,
                    iovecs.as_ptr(),
                    iov_count as libc::c_int,
                    cur_offset as libc::off_t,
                )
            };

            if written < 0 {
                let err = std::io::Error::last_os_error();
                if err.kind() == std::io::ErrorKind::Interrupted {
                    continue;
                }
                // Fallback to scalar pwrite loop if pwritev unsupported on a specific FUSE kernel
                for s in &slices[slice_idx..] {
                    let b: &[u8] = s.as_ref();
                    let sub = &b[slice_byte_off..];
                    slice_byte_off = 0;
                    Self::write_at_pos(file, cur_offset, sub)?;
                    cur_offset += sub.len() as u64;
                }
                return Ok(());
            }

            if written == 0 {
                return Err(std::io::Error::new(
                    std::io::ErrorKind::WriteZero,
                    "Zero bytes written via pwritev",
                ));
            }

            let mut advance = written as usize;
            cur_offset += written as u64;
            while slice_idx < slices.len() && advance > 0 {
                let avail = slices[slice_idx].len() - slice_byte_off;
                if advance >= avail {
                    advance -= avail;
                    slice_idx += 1;
                    slice_byte_off = 0;
                } else {
                    slice_byte_off += advance;
                    advance = 0;
                }
            }
        }

        Ok(())
    }

    #[cfg(windows)]
    pub fn write_vectored_at(
        file: &File,
        offset: u64,
        slices: &[IoSlice<'_>],
    ) -> std::io::Result<()> {
        let mut cur_offset = offset;
        for slice in slices {
            Self::write_at_pos(file, cur_offset, slice.as_ref())?;
            cur_offset += slice.len() as u64;
        }
        Ok(())
    }

    #[cfg(unix)]
    pub fn write_at_pos(file: &File, offset: u64, data: &[u8]) -> std::io::Result<()> {
        use std::os::unix::fs::FileExt;
        let mut total_written = 0;
        while total_written < data.len() {
            let bytes = file.write_at(&data[total_written..], offset + total_written as u64)?;
            if bytes == 0 {
                return Err(std::io::Error::new(
                    std::io::ErrorKind::WriteZero,
                    "Zero bytes written to file descriptor",
                ));
            }
            total_written += bytes;
        }
        Ok(())
    }

    #[cfg(windows)]
    pub fn write_at_pos(file: &File, offset: u64, data: &[u8]) -> std::io::Result<()> {
        use std::os::windows::fs::FileExt;
        let mut total_written = 0;
        while total_written < data.len() {
            let bytes = file.seek_write(&data[total_written..], offset + total_written as u64)?;
            if bytes == 0 {
                return Err(std::io::Error::new(
                    std::io::ErrorKind::WriteZero,
                    "Zero bytes written to file",
                ));
            }
            total_written += bytes;
        }
        Ok(())
    }

    pub fn preallocate(file: &File, size: u64) -> std::io::Result<()> {
        if size == 0 {
            return Ok(());
        }

        #[cfg(target_os = "android")]
        {
            use std::os::unix::io::AsRawFd;
            let fd = file.as_raw_fd();
            let res = unsafe { libc::fallocate(fd, 0, 0, size as libc::off_t) };
            if res != 0 {
                let _ = file.set_len(size);
            }
        }

        #[cfg(not(target_os = "android"))]
        {
            let _ = file.set_len(size);
        }

        Ok(())
    }
}
