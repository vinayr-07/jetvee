use parking_lot::Mutex;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use tokio::sync::Notify;

pub struct BufferPool {
    buffer_size: usize,
    max_memory: usize,
    current_memory: AtomicUsize,
    pool: Mutex<Vec<Vec<u8>>>,
    available_notify: Notify,
}

pub struct PooledBuffer {
    data: Option<Vec<u8>>,
    pool: Arc<BufferPool>,
    tracked: bool,
}

impl BufferPool {
    pub fn new(buffer_size: usize, max_memory: usize) -> Arc<Self> {
        Arc::new(Self {
            buffer_size,
            max_memory,
            current_memory: AtomicUsize::new(0),
            pool: Mutex::new(Vec::new()),
            available_notify: Notify::new(),
        })
    }

    pub fn buffer_size(&self) -> usize {
        self.buffer_size
    }

    pub fn checkout(self: &Arc<Self>) -> Option<PooledBuffer> {
        {
            let mut pool = self.pool.lock();
            if let Some(mut buf) = pool.pop() {
                buf.clear();
                return Some(PooledBuffer {
                    data: Some(buf),
                    pool: Arc::clone(self),
                    tracked: true,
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

        let buf = Vec::with_capacity(self.buffer_size);
        Some(PooledBuffer {
            data: Some(buf),
            pool: Arc::clone(self),
            tracked: true,
        })
    }

    /// Zero-stall async buffer checkout: briefly yields at most 1ms if pool hits memory cap,
    /// falling back immediately to a pooled-size overflow buffer rather than stalling TCP streams.
    pub async fn checkout_async(self: &Arc<Self>) -> PooledBuffer {
        if let Some(buf) = self.checkout() {
            return buf;
        }
        let _ = tokio::time::timeout(
            std::time::Duration::from_millis(1),
            self.available_notify.notified(),
        )
        .await;

        if let Some(buf) = self.checkout() {
            return buf;
        }

        let buf = Vec::with_capacity(self.buffer_size);
        PooledBuffer {
            data: Some(buf),
            pool: Arc::clone(self),
            tracked: false,
        }
    }

    fn return_buffer(&self, mut buf: Vec<u8>) {
        if buf.capacity() == self.buffer_size {
            buf.clear();
            {
                let mut pool = self.pool.lock();
                pool.push(buf);
            }
            self.available_notify.notify_one();
        }
    }

    pub fn used_bytes(&self) -> usize {
        self.current_memory.load(Ordering::Relaxed)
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
        self.data.take().unwrap_or_default()
    }
}

impl Drop for PooledBuffer {
    fn drop(&mut self) {
        if let Some(buf) = self.data.take() {
            if self.tracked {
                self.pool.return_buffer(buf);
            }
        }
    }
}
