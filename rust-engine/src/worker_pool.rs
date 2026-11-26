use std::sync::atomic::{AtomicU32, Ordering};
use std::sync::Arc;
use tokio::sync::watch;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ConcurrencyTier {
    Tier8 = 8,
    Tier16 = 16,
    Tier32 = 32,
    Tier64 = 64,
    Tier128 = 128,
    Tier256 = 256,
    Tier512 = 512,
}

impl ConcurrencyTier {
    pub fn from_u32(val: u32) -> Self {
        match val {
            0..=8 => ConcurrencyTier::Tier8,
            9..=16 => ConcurrencyTier::Tier16,
            17..=32 => ConcurrencyTier::Tier32,
            33..=64 => ConcurrencyTier::Tier64,
            65..=128 => ConcurrencyTier::Tier128,
            129..=256 => ConcurrencyTier::Tier256,
            _ => ConcurrencyTier::Tier512,
        }
    }

    pub fn as_u32(&self) -> u32 {
        *self as u32
    }
}

pub struct WorkerPoolManager {
    current_tier: AtomicU32,
    active_workers: AtomicU32,
    tier_sender: watch::Sender<u32>,
    tier_receiver: watch::Receiver<u32>,
}

impl WorkerPoolManager {
    pub fn new(initial_tier: ConcurrencyTier) -> Arc<Self> {
        let (tx, rx) = watch::channel(initial_tier.as_u32());
        Arc::new(Self {
            current_tier: AtomicU32::new(initial_tier.as_u32()),
            active_workers: AtomicU32::new(0),
            tier_sender: tx,
            tier_receiver: rx,
        })
    }

    pub fn set_tier(&self, tier: ConcurrencyTier) {
        self.current_tier.store(tier.as_u32(), Ordering::SeqCst);
        let _ = self.tier_sender.send(tier.as_u32());
    }

    pub fn current_tier(&self) -> u32 {
        self.current_tier.load(Ordering::Relaxed)
    }

    pub fn active_workers(&self) -> u32 {
        self.active_workers.load(Ordering::Relaxed)
    }

    pub fn increment_worker(&self) {
        self.active_workers.fetch_add(1, Ordering::Relaxed);
    }

    pub fn decrement_worker(&self) {
        self.active_workers.fetch_sub(1, Ordering::Relaxed);
    }

    pub fn subscribe(&self) -> watch::Receiver<u32> {
        self.tier_receiver.clone()
    }
}
