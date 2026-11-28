use crate::range_manager::{RangeChunk, RangeManager};
use std::sync::Arc;
use tokio::sync::Notify;

pub struct Scheduler {
    range_manager: Arc<RangeManager>,
    min_split_size: u64,
    wake_notify: Arc<Notify>,
}

impl Scheduler {
    pub fn new(range_manager: Arc<RangeManager>, min_split_size: u64) -> Self {
        Self {
            range_manager,
            min_split_size: min_split_size.max(128 * 1024),
            wake_notify: Arc::new(Notify::new()),
        }
    }

    /// Acquires work cleanly in priority order:
    /// 1. Next unclaimed pending chunk
    /// 2. Dynamic atomic tail work-stealing (shrinking parent `end_offset` and registering new chunk)
    pub fn acquire_work(&self, worker_id: u32, now_ms: u64) -> Option<(Arc<RangeChunk>, u64)> {
        if let Some(claimed) = self.range_manager.claim_next_pending(worker_id, now_ms) {
            return Some(claimed);
        }

        if let Some(stolen) =
            self.range_manager
                .attempt_tail_steal_registered(self.min_split_size, worker_id, now_ms)
        {
            return Some(stolen);
        }

        None
    }

    pub fn notify_wake(&self) {
        self.wake_notify.notify_waiters();
    }

    pub async fn wait_for_work(&self) {
        self.wake_notify.notified().await;
    }
}

/// Fast-Ramp AIMD Concurrency Controller.
/// Smoothly paces ramp-up all the way to the user's requested `user_cap` (eliminating SYN bursts
/// without prematurely freezing at 16 connections), scaling back ONLY on real HTTP 429/503 throttling.
#[derive(Debug)]
pub struct AdaptiveConcurrencyController {
    current_target: u32,
    throttle_cap: u32,
    last_throttle_hits: u64,
    cooldown_ticks: u32,
    prefer_http2: bool,
}

impl AdaptiveConcurrencyController {
    pub fn new(initial_user_cap: u32) -> Self {
        // Launch fast right out of the gate (up to 64 initial sockets, e.g. immediate full 32x/64x or rapid wave to 512x)
        let initial = initial_user_cap.clamp(1, 64);
        Self {
            current_target: initial,
            throttle_cap: initial_user_cap.max(1),
            last_throttle_hits: 0,
            cooldown_ticks: 0,
            prefer_http2: false,
        }
    }

    pub fn current_target(&self) -> u32 {
        self.current_target
    }

    pub fn prefer_http2(&self) -> bool {
        self.prefer_http2
    }

    /// Evaluates ramp progression and HTTP 429/503 server throttling without cutting workers on transient variance.
    pub fn on_tick(
        &mut self,
        _now_speed_bps: u64,
        _active_workers: u32,
        _observed_rtt_ms: f64,
        throttle_hits: u64,
        user_cap: u32,
    ) -> (u32, bool) {
        let user_cap = user_cap.max(1);
        let new_throttles = throttle_hits.saturating_sub(self.last_throttle_hits);
        self.last_throttle_hits = throttle_hits;

        if new_throttles > 0 {
            // Multiplicative back-off strictly when origin returns 429 / 503
            self.current_target = ((self.current_target as f64) * 0.7).round().max(4.0) as u32;
            self.current_target = self.current_target.min(user_cap);
            self.throttle_cap = self.current_target.max(4);
            self.cooldown_ticks = 15; // Wait ~3s before attempting additive recovery
            if throttle_hits >= 4 {
                self.prefer_http2 = true;
            }
            return (self.current_target, self.prefer_http2);
        }

        if self.cooldown_ticks > 0 {
            self.cooldown_ticks -= 1;
            self.current_target = self.current_target.min(user_cap);
            return (self.current_target, self.prefer_http2);
        }

        // Allow gradual AIMD recovery above throttle_cap once cooldown completes
        if self.throttle_cap < user_cap && self.current_target >= self.throttle_cap {
            self.throttle_cap = (self.throttle_cap + 4).min(user_cap);
        } else if self.throttle_cap > user_cap {
            self.throttle_cap = user_cap;
        }

        let ceiling = user_cap.min(self.throttle_cap.max(user_cap));
        if self.current_target > ceiling {
            self.current_target = ceiling;
        } else if self.current_target < ceiling {
            // Fast wave doubling (+2x per 150ms tick -> 64 -> 256 -> 512 in 300ms after TLS/DNS warmup)
            let step = (self.current_target * 2).max(ceiling / 3).clamp(8, 256);
            self.current_target = (self.current_target + step).min(ceiling);
        }

        (self.current_target, self.prefer_http2)
    }
}
