use parking_lot::Mutex;
use std::collections::{HashMap, VecDeque};
use std::sync::atomic::{AtomicBool, AtomicU32, Ordering};
use std::sync::Arc;
use tokio::sync::{watch, Notify};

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

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ResourceLimits {
    pub global_capacity: u32,
    pub default_per_download_capacity: u32,
    pub default_per_host_capacity: u32,
    pub max_hedges_per_download: u32,
}

impl ResourceLimits {
    pub fn for_tier(tier: u32) -> Self {
        let cap = tier.max(1);
        Self {
            global_capacity: cap,
            default_per_download_capacity: cap,
            default_per_host_capacity: cap,
            max_hedges_per_download: 2,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PermitAcquireError {
    Cancelled,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ResourceSnapshot {
    pub global_capacity: u32,
    pub global_active: u32,
    pub global_active_hedges: u32,
    pub peak_global_active: u32,
    pub registered_downloads: u32,
    pub waiting_requests: u32,
}

#[derive(Debug, Default)]
struct DownloadAllocation {
    registered: bool,
    active_workers: u32,
    active_hedges: u32,
    explicit_cap: Option<u32>,
}

impl DownloadAllocation {
    fn total_active(&self) -> u32 {
        self.active_workers + self.active_hedges
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum WaiterStatus {
    Waiting,
    Granted,
    Claimed,
    Cancelled,
}

struct WaiterSlot {
    id: u64,
    download_id: String,
    host_key: String,
    is_hedge: bool,
    status: WaiterStatus,
    notify: Arc<Notify>,
}

struct ControllerState {
    limits: ResourceLimits,
    global_active_workers: u32,
    global_active_hedges: u32,
    peak_global_active: u32,
    downloads: HashMap<String, DownloadAllocation>,
    host_active: HashMap<String, u32>,
    peak_host_active: HashMap<String, u32>,
    host_caps: HashMap<String, u32>,
    waiters: VecDeque<Arc<Mutex<WaiterSlot>>>,
    next_waiter_id: u64,
}

impl ControllerState {
    fn new(limits: ResourceLimits) -> Self {
        Self {
            limits,
            global_active_workers: 0,
            global_active_hedges: 0,
            peak_global_active: 0,
            downloads: HashMap::new(),
            host_active: HashMap::new(),
            peak_host_active: HashMap::new(),
            host_caps: HashMap::new(),
            waiters: VecDeque::new(),
            next_waiter_id: 1,
        }
    }

    fn total_global_active(&self) -> u32 {
        self.global_active_workers + self.global_active_hedges
    }

    fn effective_download_cap(&self, download_id: &str) -> u32 {
        let base = self
            .downloads
            .get(download_id)
            .and_then(|d| d.explicit_cap)
            .unwrap_or(self.limits.default_per_download_capacity)
            .max(1);
        base.min(self.limits.global_capacity.max(1))
    }

    fn effective_host_cap(&self, host_key: &str) -> u32 {
        let base = self
            .host_caps
            .get(host_key)
            .copied()
            .unwrap_or(self.limits.default_per_host_capacity)
            .max(1);
        base.min(self.limits.global_capacity.max(1))
    }

    fn download_active(&self, download_id: &str) -> u32 {
        self.downloads
            .get(download_id)
            .map(|d| d.total_active())
            .unwrap_or(0)
    }

    fn can_grant(&self, download_id: &str, host_key: &str, is_hedge: bool) -> bool {
        if self.total_global_active() >= self.limits.global_capacity.max(1) {
            return false;
        }
        let dl_entry = self.downloads.get(download_id);
        let dl_active = dl_entry.map(|d| d.total_active()).unwrap_or(0);
        if dl_active >= self.effective_download_cap(download_id) {
            return false;
        }
        if is_hedge {
            let dl_hedges = dl_entry.map(|d| d.active_hedges).unwrap_or(0);
            if dl_hedges >= self.limits.max_hedges_per_download.max(1) {
                return false;
            }
        }
        let host_used = self.host_active.get(host_key).copied().unwrap_or(0);
        if host_used >= self.effective_host_cap(host_key) {
            return false;
        }
        true
    }

    fn record_grant(&mut self, download_id: &str, host_key: &str, is_hedge: bool) {
        let dl = self
            .downloads
            .entry(download_id.to_string())
            .or_default();
        if is_hedge {
            self.global_active_hedges += 1;
            dl.active_hedges += 1;
        } else {
            self.global_active_workers += 1;
            dl.active_workers += 1;
        }
        let g = self.total_global_active();
        if g > self.peak_global_active {
            self.peak_global_active = g;
        }
        let host_entry = self.host_active.entry(host_key.to_string()).or_insert(0);
        *host_entry += 1;
        let host_now = *host_entry;
        let peak_entry = self
            .peak_host_active
            .entry(host_key.to_string())
            .or_insert(0);
        if host_now > *peak_entry {
            *peak_entry = host_now;
        }
    }

    fn record_release(&mut self, download_id: &str, host_key: &str, is_hedge: bool) {
        if is_hedge {
            self.global_active_hedges = self.global_active_hedges.saturating_sub(1);
        } else {
            self.global_active_workers = self.global_active_workers.saturating_sub(1);
        }
        let mut remove_dl = false;
        if let Some(dl) = self.downloads.get_mut(download_id) {
            if is_hedge {
                dl.active_hedges = dl.active_hedges.saturating_sub(1);
            } else {
                dl.active_workers = dl.active_workers.saturating_sub(1);
            }
            if !dl.registered && dl.total_active() == 0 {
                remove_dl = true;
            }
        }
        if remove_dl {
            self.downloads.remove(download_id);
        }
        if let Some(cnt) = self.host_active.get_mut(host_key) {
            *cnt = cnt.saturating_sub(1);
            if *cnt == 0 {
                self.host_active.remove(host_key);
            }
        }
    }

    /// Dispatches waiting requests fairly: among all currently eligible waiters,
    /// always picks the one belonging to the download with the fewest active permits
    /// (breaking ties by waiter FIFO id).
    fn dispatch_waiters(&mut self) {
        loop {
            // Drop any cancelled or already-resolved slots from the front/middle
            self.waiters.retain(|w| w.lock().status == WaiterStatus::Waiting);
            if self.waiters.is_empty() {
                return;
            }

            let mut best_idx: Option<usize> = None;
            let mut best_key: Option<(u32, u64)> = None;

            for (idx, waiter_arc) in self.waiters.iter().enumerate() {
                let (dl_id, host_key, is_hedge, wid) = {
                    let w = waiter_arc.lock();
                    if w.status != WaiterStatus::Waiting {
                        continue;
                    }
                    (w.download_id.clone(), w.host_key.clone(), w.is_hedge, w.id)
                };
                if !self.can_grant(&dl_id, &host_key, is_hedge) {
                    continue;
                }
                let score = (self.download_active(&dl_id), wid);
                if best_key.map_or(true, |cur| score < cur) {
                    best_key = Some(score);
                    best_idx = Some(idx);
                }
            }

            let Some(chosen_idx) = best_idx else {
                break;
            };

            let waiter_arc = self.waiters.remove(chosen_idx).unwrap();
            let (dl_id, host_key, is_hedge, notify) = {
                let mut w = waiter_arc.lock();
                if w.status != WaiterStatus::Waiting {
                    continue;
                }
                w.status = WaiterStatus::Granted;
                (
                    w.download_id.clone(),
                    w.host_key.clone(),
                    w.is_hedge,
                    Arc::clone(&w.notify),
                )
            };
            self.record_grant(&dl_id, &host_key, is_hedge);
            notify.notify_one();
        }
    }
}

/// Normalizes a URL's authority into a canonical host bucket key for per-host concurrency caps.
pub fn normalize_host_key(raw_url: &str) -> String {
    if let Ok(parsed) = url::Url::parse(raw_url) {
        if let Some(host) = parsed.host_str() {
            let lower = host.to_ascii_lowercase();
            if let Some(port) = parsed.port_or_known_default() {
                return format!("{}:{}", lower, port);
            }
            return lower;
        }
    }
    raw_url.to_ascii_lowercase()
}

/// Shared global resource controller enforcing global, per-download, per-host,
/// and hedge worker permits with least-allocated fair scheduling and cancellation safety.
pub struct GlobalResourceController {
    state: Mutex<ControllerState>,
}

impl GlobalResourceController {
    pub fn new(limits: ResourceLimits) -> Arc<Self> {
        Arc::new(Self {
            state: Mutex::new(ControllerState::new(limits)),
        })
    }

    pub fn set_limits(&self, limits: ResourceLimits) {
        let mut st = self.state.lock();
        st.limits = limits;
        st.dispatch_waiters();
    }

    pub fn set_global_capacity(&self, capacity: u32) {
        let cap = capacity.max(1);
        let mut st = self.state.lock();
        let old_cap = st.limits.global_capacity;
        st.limits.global_capacity = cap;
        if st.limits.default_per_download_capacity == old_cap {
            st.limits.default_per_download_capacity = cap;
        }
        if st.limits.default_per_host_capacity == old_cap {
            st.limits.default_per_host_capacity = cap;
        }
        st.dispatch_waiters();
    }

    pub fn set_download_capacity(&self, download_id: &str, cap: Option<u32>) {
        let mut st = self.state.lock();
        let entry = st.downloads.entry(download_id.to_string()).or_default();
        entry.explicit_cap = cap.map(|v| v.max(1));
        st.dispatch_waiters();
    }

    pub fn set_host_capacity(&self, host_key: &str, cap: Option<u32>) {
        let mut st = self.state.lock();
        if let Some(c) = cap {
            st.host_caps.insert(host_key.to_string(), c.max(1));
        } else {
            st.host_caps.remove(host_key);
        }
        st.dispatch_waiters();
    }

    pub fn register_download(&self, download_id: &str, explicit_cap: Option<u32>) {
        let mut st = self.state.lock();
        let entry = st.downloads.entry(download_id.to_string()).or_default();
        entry.registered = true;
        if explicit_cap.is_some() {
            entry.explicit_cap = explicit_cap.map(|v| v.max(1));
        }
        st.dispatch_waiters();
    }

    pub fn unregister_download(&self, download_id: &str) {
        let mut st = self.state.lock();
        for w_arc in &st.waiters {
            let mut w = w_arc.lock();
            if w.download_id == download_id && w.status == WaiterStatus::Waiting {
                w.status = WaiterStatus::Cancelled;
                w.notify.notify_waiters();
            }
        }
        st.waiters.retain(|w| w.lock().status == WaiterStatus::Waiting);
        if let Some(entry) = st.downloads.get_mut(download_id) {
            entry.registered = false;
            if entry.total_active() == 0 {
                st.downloads.remove(download_id);
            }
        }
        st.dispatch_waiters();
    }

    pub fn snapshot(&self) -> ResourceSnapshot {
        let st = self.state.lock();
        ResourceSnapshot {
            global_capacity: st.limits.global_capacity,
            global_active: st.total_global_active(),
            global_active_hedges: st.global_active_hedges,
            peak_global_active: st.peak_global_active,
            registered_downloads: st.downloads.len() as u32,
            waiting_requests: st
                .waiters
                .iter()
                .filter(|w| w.lock().status == WaiterStatus::Waiting)
                .count() as u32,
        }
    }

    pub fn peak_for_host(&self, host_key: &str) -> u32 {
        self.state
            .lock()
            .peak_host_active
            .get(host_key)
            .copied()
            .unwrap_or(0)
    }

    pub fn active_for_download(&self, download_id: &str) -> u32 {
        self.state.lock().download_active(download_id)
    }

    pub fn active_for_host(&self, host_key: &str) -> u32 {
        self.state
            .lock()
            .host_active
            .get(host_key)
            .copied()
            .unwrap_or(0)
    }

    /// Computes fair target worker ceiling for a download given current active sibling downloads.
    pub fn fair_target_for_download(&self, download_id: &str) -> u32 {
        let st = self.state.lock();
        let cap = st.effective_download_cap(download_id);
        let competing = st.downloads.len().max(1) as u32;
        if competing <= 1 {
            return cap;
        }
        let share = (st.limits.global_capacity / competing).max(1);
        cap.min(share)
    }

    /// Returns true when the caller's download is above fair share while another download has an eligible queued waiter,
    /// OR when global/per-download capacity shrunk below current active allocation.
    pub fn should_yield_permit(&self, download_id: &str, host_key: &str) -> bool {
        let st = self.state.lock();
        if st.total_global_active() > st.limits.global_capacity.max(1) {
            return true;
        }
        let my_active = st.download_active(download_id);
        if my_active > st.effective_download_cap(download_id) {
            return true;
        }
        let host_used = st.host_active.get(host_key).copied().unwrap_or(0);
        if host_used > st.effective_host_cap(host_key) {
            return true;
        }
        if my_active <= 1 {
            return false;
        }
        for w_arc in &st.waiters {
            let w = w_arc.lock();
            if w.status == WaiterStatus::Waiting && w.download_id != download_id {
                let other_active = st.download_active(&w.download_id);
                if other_active + 1 < my_active {
                    return true;
                }
            }
        }
        false
    }

    pub fn try_acquire_permit(
        self: &Arc<Self>,
        download_id: &str,
        host_key: &str,
        is_hedge: bool,
    ) -> Option<ResourcePermit> {
        let mut st = self.state.lock();
        if !st.can_grant(download_id, host_key, is_hedge) {
            return None;
        }
        // Respect fairness even on fast-path: don't bypass an eligible waiter from a hungrier download
        let my_active = st.download_active(download_id);
        let hungrier_waiting = st.waiters.iter().any(|w_arc| {
            let w = w_arc.lock();
            w.status == WaiterStatus::Waiting
                && w.download_id != download_id
                && st.can_grant(&w.download_id, &w.host_key, w.is_hedge)
                && st.download_active(&w.download_id) < my_active
        });
        if hungrier_waiting {
            return None;
        }

        st.record_grant(download_id, host_key, is_hedge);
        Some(ResourcePermit {
            controller: Arc::clone(self),
            download_id: download_id.to_string(),
            host_key: host_key.to_string(),
            is_hedge,
            released: false,
        })
    }

    pub async fn acquire_permit(
        self: &Arc<Self>,
        download_id: &str,
        host_key: &str,
        is_hedge: bool,
        is_active: &AtomicBool,
        cancel_notify: &Notify,
        stop_flag: Option<&AtomicBool>,
    ) -> Result<ResourcePermit, PermitAcquireError> {
        if !is_active.load(Ordering::Acquire)
            || stop_flag.is_some_and(|f| f.load(Ordering::Acquire))
        {
            return Err(PermitAcquireError::Cancelled);
        }

        if let Some(permit) = self.try_acquire_permit(download_id, host_key, is_hedge) {
            return Ok(permit);
        }

        let slot = {
            let mut st = self.state.lock();
            let id = st.next_waiter_id;
            st.next_waiter_id = st.next_waiter_id.wrapping_add(1);
            let slot = Arc::new(Mutex::new(WaiterSlot {
                id,
                download_id: download_id.to_string(),
                host_key: host_key.to_string(),
                is_hedge,
                status: WaiterStatus::Waiting,
                notify: Arc::new(Notify::new()),
            }));
            st.waiters.push_back(Arc::clone(&slot));
            st.dispatch_waiters();
            slot
        };

        let _cancel_guard = PendingWaiterGuard {
            controller: Arc::clone(self),
            slot: Arc::clone(&slot),
        };
        let notify = { slot.lock().notify.clone() };

        loop {
            {
                let mut w = slot.lock();
                match w.status {
                    WaiterStatus::Granted => {
                        w.status = WaiterStatus::Claimed;
                        return Ok(ResourcePermit {
                            controller: Arc::clone(self),
                            download_id: download_id.to_string(),
                            host_key: host_key.to_string(),
                            is_hedge,
                            released: false,
                        });
                    }
                    WaiterStatus::Cancelled => return Err(PermitAcquireError::Cancelled),
                    WaiterStatus::Claimed => return Err(PermitAcquireError::Cancelled),
                    WaiterStatus::Waiting => {}
                }
            }

            if !is_active.load(Ordering::Acquire)
                || stop_flag.is_some_and(|f| f.load(Ordering::Acquire))
            {
                return Err(PermitAcquireError::Cancelled);
            }

            tokio::select! {
                _ = notify.notified() => {},
                _ = cancel_notify.notified() => {
                    if !is_active.load(Ordering::Acquire)
                        || stop_flag.is_some_and(|f| f.load(Ordering::Acquire))
                    {
                        return Err(PermitAcquireError::Cancelled);
                    }
                }
            }
        }
    }

    fn release_grant(&self, download_id: &str, host_key: &str, is_hedge: bool) {
        let mut st = self.state.lock();
        st.record_release(download_id, host_key, is_hedge);
        st.dispatch_waiters();
    }
}

struct PendingWaiterGuard {
    controller: Arc<GlobalResourceController>,
    slot: Arc<Mutex<WaiterSlot>>,
}

impl Drop for PendingWaiterGuard {
    fn drop(&mut self) {
        let mut st = self.controller.state.lock();
        let (prev_status, dl_id, host_key, is_hedge) = {
            let mut w = self.slot.lock();
            if w.status == WaiterStatus::Claimed {
                return;
            }
            let prev = w.status;
            w.status = WaiterStatus::Cancelled;
            (
                prev,
                w.download_id.clone(),
                w.host_key.clone(),
                w.is_hedge,
            )
        };
        if prev_status == WaiterStatus::Granted {
            st.record_release(&dl_id, &host_key, is_hedge);
        }
        st.waiters.retain(|w| w.lock().status == WaiterStatus::Waiting);
        st.dispatch_waiters();
    }
}

pub struct ResourcePermit {
    controller: Arc<GlobalResourceController>,
    download_id: String,
    host_key: String,
    is_hedge: bool,
    released: bool,
}

impl ResourcePermit {
    pub fn host_key(&self) -> &str {
        &self.host_key
    }

    pub fn should_yield(&self) -> bool {
        self.controller
            .should_yield_permit(&self.download_id, &self.host_key)
    }

    pub fn release(mut self) {
        if !self.released {
            self.released = true;
            self.controller
                .release_grant(&self.download_id, &self.host_key, self.is_hedge);
        }
    }
}

impl Drop for ResourcePermit {
    fn drop(&mut self) {
        if !self.released {
            self.released = true;
            self.controller
                .release_grant(&self.download_id, &self.host_key, self.is_hedge);
        }
    }
}

pub struct WorkerPoolManager {
    current_tier: AtomicU32,
    active_workers: AtomicU32,
    tier_sender: watch::Sender<u32>,
    tier_receiver: watch::Receiver<u32>,
    controller: Arc<GlobalResourceController>,
}

impl WorkerPoolManager {
    pub fn new(initial_tier: ConcurrencyTier) -> Arc<Self> {
        Self::with_limits(initial_tier, ResourceLimits::for_tier(initial_tier.as_u32()))
    }

    pub fn with_limits(initial_tier: ConcurrencyTier, limits: ResourceLimits) -> Arc<Self> {
        let (tx, rx) = watch::channel(initial_tier.as_u32());
        Arc::new(Self {
            current_tier: AtomicU32::new(initial_tier.as_u32()),
            active_workers: AtomicU32::new(0),
            tier_sender: tx,
            tier_receiver: rx,
            controller: GlobalResourceController::new(limits),
        })
    }

    pub fn controller(&self) -> &Arc<GlobalResourceController> {
        &self.controller
    }

    pub fn set_tier(&self, tier: ConcurrencyTier) {
        self.current_tier.store(tier.as_u32(), Ordering::SeqCst);
        self.controller.set_global_capacity(tier.as_u32());
        let _ = self.tier_sender.send(tier.as_u32());
    }

    pub fn set_limits(&self, limits: ResourceLimits) {
        self.current_tier
            .store(limits.global_capacity.max(1), Ordering::SeqCst);
        self.controller.set_limits(limits);
        let _ = self.tier_sender.send(limits.global_capacity.max(1));
    }

    pub fn current_tier(&self) -> u32 {
        self.current_tier.load(Ordering::Relaxed)
    }

    pub fn active_workers(&self) -> u32 {
        self.controller.snapshot().global_active.max(self.active_workers.load(Ordering::Relaxed))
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
