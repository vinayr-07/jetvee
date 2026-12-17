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

    pub fn min_split_size(&self) -> u64 {
        self.min_split_size
    }

    pub fn notify_wake(&self) {
        self.wake_notify.notify_waiters();
    }

    pub fn notify_one(&self) {
        self.wake_notify.notify_one();
    }

    pub async fn wait_for_work(&self) {
        self.wake_notify.notified().await;
    }
}

/// Throughput-Aware Fast-Ramp AIMD Concurrency Controller.
/// Ramps rapidly in initial waves, then locks at the throughput plateau to prevent
/// Wi-Fi/radio bufferbloat and synchronized TCP packet-loss waves, scaling back on HTTP 429/503.
#[derive(Debug)]
pub struct AdaptiveConcurrencyController {
    current_target: u32,
    throttle_cap: u32,
    last_throttle_hits: u64,
    cooldown_ticks: u32,
    prefer_http2: bool,
    ticks_elapsed: u32,
    window_ticks: u32,
    window_base_speed: u64,
    baseline_rtt_ms: f64,
    plateau_locked: bool,
    last_user_cap: u32,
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
            ticks_elapsed: 0,
            window_ticks: 0,
            window_base_speed: 0,
            baseline_rtt_ms: 0.0,
            plateau_locked: false,
            last_user_cap: initial_user_cap.max(1),
        }
    }

    pub fn current_target(&self) -> u32 {
        self.current_target
    }

    pub fn prefer_http2(&self) -> bool {
        self.prefer_http2
    }

    /// Evaluates ramp progression, throughput plateau locking, RTT inflation, and HTTP 429/503 throttling.
    pub fn on_tick(
        &mut self,
        now_speed_bps: u64,
        _active_workers: u32,
        observed_rtt_ms: f64,
        throttle_hits: u64,
        user_cap: u32,
    ) -> (u32, bool) {
        let user_cap = user_cap.max(1);
        if user_cap != self.last_user_cap {
            self.last_user_cap = user_cap;
            self.plateau_locked = false;
            self.window_ticks = 0;
        }
        self.ticks_elapsed = self.ticks_elapsed.saturating_add(1);

        if observed_rtt_ms > 0.0 {
            if self.baseline_rtt_ms <= 0.0 {
                self.baseline_rtt_ms = observed_rtt_ms;
            } else {
                self.baseline_rtt_ms = self.baseline_rtt_ms.min(observed_rtt_ms);
            }
        }

        let new_throttles = throttle_hits.saturating_sub(self.last_throttle_hits);
        self.last_throttle_hits = throttle_hits;

        if new_throttles > 0 {
            // Multiplicative back-off strictly when origin returns 429 / 503
            self.current_target = ((self.current_target as f64) * 0.7).round().max(4.0) as u32;
            self.current_target = self.current_target.min(user_cap);
            self.throttle_cap = self.current_target.max(4);
            self.cooldown_ticks = 15; // Wait ~3s before attempting additive recovery
            self.plateau_locked = false;
            self.window_ticks = 0;
            if throttle_hits >= 2 {
                self.prefer_http2 = true;
            }
            return (self.current_target, self.prefer_http2);
        }

        if self.cooldown_ticks > 0 {
            self.cooldown_ticks -= 1;
            self.current_target = self.current_target.min(user_cap);
            return (self.current_target, self.prefer_http2);
        }

        // After the initial fast-ramp window, lock concurrency if throughput has plateaued
        // or RTT inflated > 2.5x baseline (bufferbloat), avoiding 5G/Wi-Fi congestion collapse.
        if self.ticks_elapsed > 4 && self.current_target >= 32 && !self.plateau_locked {
            if self.window_ticks == 0 {
                self.window_base_speed = now_speed_bps;
            }
            self.window_ticks += 1;
            let rtt_bloated = self.baseline_rtt_ms > 0.0
                && observed_rtt_ms > self.baseline_rtt_ms * 2.5
                && observed_rtt_ms > 60.0;
            if rtt_bloated {
                if self.current_target >= 128 {
                    self.current_target =
                        ((self.current_target as f64) * 0.75).round().max(32.0) as u32;
                }
                self.plateau_locked = true;
            } else {
                let eval_ticks = if now_speed_bps >= 20_000_000 { 4 } else { 8 };
                if self.window_ticks >= eval_ticks {
                    if self.window_base_speed > 0
                        && now_speed_bps <= (self.window_base_speed * 103) / 100
                    {
                        self.plateau_locked = true;
                    } else {
                        self.window_base_speed = now_speed_bps;
                        self.window_ticks = 0;
                    }
                }
            }
        }

        if self.plateau_locked {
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
