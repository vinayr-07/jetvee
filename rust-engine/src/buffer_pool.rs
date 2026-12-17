use parking_lot::Mutex;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use tokio::sync::Notify;

const NUM_POOL_SHARDS: usize = 8;

pub struct BufferPool {
    buffer_size: usize,
    max_memory: usize,
    current_memory: AtomicUsize,
    active_memory: AtomicUsize,
    shard_cursor: AtomicUsize,
    shards: Vec<Mutex<Vec<Vec<u8>>>>,
    available_notify: Notify,
}

pub struct PooledBuffer {
    data: Option<Vec<u8>>,
    pool: Arc<BufferPool>,
    tracked: bool,
    accounted_size: usize,
}

impl BufferPool {
    pub fn new(buffer_size: usize, max_memory: usize) -> Arc<Self> {
        let mut shards = Vec::with_capacity(NUM_POOL_SHARDS);
        for _ in 0..NUM_POOL_SHARDS {
            shards.push(Mutex::new(Vec::new()));
        }
        Arc::new(Self {
            buffer_size,
            max_memory,
            current_memory: AtomicUsize::new(0),
            active_memory: AtomicUsize::new(0),
            shard_cursor: AtomicUsize::new(0),
            shards,
            available_notify: Notify::new(),
        })
    }

    pub fn buffer_size(&self) -> usize {
        self.buffer_size
    }

    pub fn checkout(self: &Arc<Self>) -> Option<PooledBuffer> {
        let start_shard = self.shard_cursor.fetch_add(1, Ordering::Relaxed) % NUM_POOL_SHARDS;
        for offset in 0..NUM_POOL_SHARDS {
            let idx = (start_shard + offset) % NUM_POOL_SHARDS;
            let mut shard = self.shards[idx].lock();
            if let Some(mut buf) = shard.pop() {
                buf.clear();
                self.active_memory
                    .fetch_add(self.buffer_size, Ordering::AcqRel);
                return Some(PooledBuffer {
                    data: Some(buf),
                    pool: Arc::clone(self),
                    tracked: true,
                    accounted_size: self.buffer_size,
                });
            }
        }

        let mut curr = self.current_memory.load(Ordering::Relaxed);
        loop {
            if curr + self.buffer_size > self.max_memory {
                return None;
            }
            match self.current_memory.compare_exchange_weak(
                curr,
                curr + self.buffer_size,
                Ordering::AcqRel,
                Ordering::Relaxed,
            ) {
                Ok(_) => break,
                Err(actual) => curr = actual,
            }
        }

        self.active_memory
            .fetch_add(self.buffer_size, Ordering::AcqRel);
        let buf = Vec::with_capacity(self.buffer_size);
        Some(PooledBuffer {
            data: Some(buf),
            pool: Arc::clone(self),
            tracked: true,
            accounted_size: self.buffer_size,
        })
    }

    /// Zero-stall async buffer checkout: briefly yields at most 500µs if pool hits memory cap,
    /// falling back immediately to a pooled-size overflow buffer rather than stalling TCP streams.
    pub async fn checkout_async(self: &Arc<Self>) -> PooledBuffer {
        if let Some(buf) = self.checkout() {
            return buf;
        }
        let _ = tokio::time::timeout(
            std::time::Duration::from_micros(500),
            self.available_notify.notified(),
        )
        .await;

        if let Some(buf) = self.checkout() {
            return buf;
        }

        self.active_memory
            .fetch_add(self.buffer_size, Ordering::AcqRel);
        let buf = Vec::with_capacity(self.buffer_size);
        PooledBuffer {
            data: Some(buf),
            pool: Arc::clone(self),
            tracked: false,
            accounted_size: self.buffer_size,
        }
    }

    fn return_buffer(&self, mut buf: Vec<u8>, tracked: bool, accounted_size: usize) {
        self.active_memory.fetch_sub(accounted_size, Ordering::AcqRel);
        if tracked {
            if buf.capacity() == self.buffer_size {
                buf.clear();
                let idx = self.shard_cursor.fetch_add(1, Ordering::Relaxed) % NUM_POOL_SHARDS;
                {
                    let mut shard = self.shards[idx].lock();
                    shard.push(buf);
                }
                self.available_notify.notify_one();
            } else {
                // Avoid leaking arena quota if buffer reallocated away from pooled size
                self.current_memory.fetch_sub(accounted_size, Ordering::AcqRel);
                self.available_notify.notify_one();
            }
        }
    }

    pub fn used_bytes(&self) -> usize {
        self.active_memory.load(Ordering::Acquire)
    }

    pub fn allocated_bytes(&self) -> usize {
        self.current_memory.load(Ordering::Acquire)
    }

    pub fn cached_bytes(&self) -> usize {
        let count: usize = self.shards.iter().map(|s| s.lock().len()).sum();
        count * self.buffer_size
    }

    pub fn capacity_bytes(&self) -> usize {
        self.max_memory
    }
}

impl PooledBuffer {
    pub fn capacity(&self) -> usize {
        self.data.as_ref().map(|v| v.capacity()).unwrap_or(0)
    }

    pub fn len(&self) -> usize {
        self.data.as_ref().map(|v| v.len()).unwrap_or(0)
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    pub fn remaining_capacity(&self) -> usize {
        self.data
            .as_ref()
            .map(|v| v.capacity().saturating_sub(v.len()))
            .unwrap_or(0)
    }

    pub fn extend_up_to_capacity(&mut self, src: &[u8]) -> usize {
        if let Some(ref mut v) = self.data {
            let rem = v.capacity().saturating_sub(v.len());
            let to_copy = src.len().min(rem);
            if to_copy > 0 {
                v.extend_from_slice(&src[..to_copy]);
            }
            to_copy
        } else {
            0
        }
    }

    pub fn as_slice(&self) -> &[u8] {
        self.data.as_ref().map(|v| v.as_slice()).unwrap_or(&[])
    }

    pub fn as_mut_vec(&mut self) -> Option<&mut Vec<u8>> {
        self.data.as_mut()
    }

    pub fn take(mut self) -> Vec<u8> {
        let data = self.data.take().unwrap_or_default();
        self.pool
            .active_memory
            .fetch_sub(self.accounted_size, Ordering::AcqRel);
        if self.tracked {
            self.pool
                .current_memory
                .fetch_sub(self.accounted_size, Ordering::AcqRel);
            self.pool.available_notify.notify_one();
            self.tracked = false;
        }
        self.accounted_size = 0;
        data
    }
}

impl Drop for PooledBuffer {
    fn drop(&mut self) {
        if let Some(buf) = self.data.take() {
            if self.accounted_size > 0 {
                self.pool
                    .return_buffer(buf, self.tracked, self.accounted_size);
                self.accounted_size = 0;
            }
        }
    }
}
