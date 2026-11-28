use dashmap::DashMap;
use std::net::SocketAddr;
use std::sync::Arc;
use std::time::{Duration, Instant};

#[derive(Clone)]
struct CachedDnsEntry {
    addrs: Vec<SocketAddr>,
    expires_at: Instant,
}

#[derive(Clone, Debug)]
struct IpHealthStats {
    ewma_rtt_ms: f64,
    ewma_speed_bps: f64,
    consecutive_failures: u32,
    cooldown_until: Option<Instant>,
}

pub struct OsDnsCache {
    ttl: Duration,
    cache: DashMap<String, CachedDnsEntry>,
    ip_health: DashMap<SocketAddr, IpHealthStats>,
}

impl OsDnsCache {
    pub fn new(ttl: Duration) -> Arc<Self> {
        Arc::new(Self {
            ttl,
            cache: DashMap::new(),
            ip_health: DashMap::new(),
        })
    }

    pub async fn resolve(&self, host: &str, port: u16) -> Result<Vec<SocketAddr>, std::io::Error> {
        let key = format!("{}:{}", host, port);
        let now = Instant::now();

        if let Some(entry) = self.cache.get(&key) {
            if entry.expires_at > now && !entry.addrs.is_empty() {
                return Ok(entry.addrs.clone());
            }
        }

        // Use OS resolver asynchronously via tokio
        let resolved: Vec<SocketAddr> = tokio::net::lookup_host(&key).await?.collect();
        let interleaved = Self::interleave_families(resolved);

        if !interleaved.is_empty() {
            self.cache.insert(
                key,
                CachedDnsEntry {
                    addrs: interleaved.clone(),
                    expires_at: now + self.ttl,
                },
            );
        }

        Ok(interleaved)
    }

    /// Selects and orders candidate SocketAddrs for a worker using Happy Eyeballs family interleaving,
    /// multi-IP round-robin striping across workers, and latency/failure-aware health ranking.
    pub async fn select_addrs_for_worker(
        &self,
        host: &str,
        port: u16,
        worker_id: u32,
    ) -> Result<Vec<SocketAddr>, std::io::Error> {
        let all = self.resolve(host, port).await?;
        if all.len() <= 1 {
            return Ok(all);
        }

        let now = Instant::now();
        let mut healthy: Vec<SocketAddr> = all
            .iter()
            .copied()
            .filter(|addr| {
                self.ip_health
                    .get(addr)
                    .and_then(|s| s.cooldown_until)
                    .map_or(true, |until| now >= until)
            })
            .collect();

        if healthy.is_empty() {
            healthy = all;
        }

        // Prefer fast IPv4 before IPv6 when untested; once telemetry arrives, rank by throughput/RTT.
        // Only stripe across the fast top tier so bad/slow POPs or broken IPv6 paths stay at the back.
        healthy.sort_by(|a, b| {
            let sa = self
                .ip_health
                .get(a)
                .map(|s| (s.ewma_rtt_ms, s.ewma_speed_bps));
            let sb = self
                .ip_health
                .get(b)
                .map(|s| (s.ewma_rtt_ms, s.ewma_speed_bps));
            let score = |addr: &SocketAddr, st: Option<(f64, f64)>| -> f64 {
                let family_bonus = if addr.is_ipv4() { 1.25 } else { 1.0 };
                match st {
                    Some((r, bw)) if bw > 0.0 => (bw / (r + 1.0)) * family_bonus,
                    Some((r, _)) => (1000.0 / (r + 1.0)) * family_bonus,
                    None => {
                        if addr.is_ipv4() {
                            200.0
                        } else {
                            50.0
                        }
                    }
                }
            };
            score(b, sb)
                .partial_cmp(&score(a, sa))
                .unwrap_or(std::cmp::Ordering::Equal)
        });

        let score_of = |addr: &SocketAddr| -> f64 {
            match self.ip_health.get(addr) {
                Some(s) if s.ewma_speed_bps > 0.0 => {
                    let fam = if addr.is_ipv4() { 1.25 } else { 1.0 };
                    (s.ewma_speed_bps / (s.ewma_rtt_ms + 1.0)) * fam
                }
                _ => {
                    if addr.is_ipv4() {
                        200.0
                    } else {
                        50.0
                    }
                }
            }
        };
        let top_score = score_of(&healthy[0]);
        let fast_count = healthy
            .iter()
            .take_while(|a| score_of(a) >= top_score * 0.5 && a.is_ipv4() == healthy[0].is_ipv4())
            .count()
            .max(1);

        let shift = (worker_id as usize) % fast_count;
        let mut rotated = Vec::with_capacity(healthy.len());
        rotated.extend_from_slice(&healthy[shift..fast_count]);
        rotated.extend_from_slice(&healthy[..shift]);
        rotated.extend_from_slice(&healthy[fast_count..]);
        Ok(rotated)
    }

    pub fn report_ip_success(&self, addr: SocketAddr, rtt_ms: f64, speed_bps: u64) {
        self.ip_health
            .entry(addr)
            .and_modify(|s| {
                s.consecutive_failures = 0;
                s.cooldown_until = None;
                if rtt_ms > 0.0 {
                    s.ewma_rtt_ms = if s.ewma_rtt_ms <= 0.0 {
                        rtt_ms
                    } else {
                        0.3 * rtt_ms + 0.7 * s.ewma_rtt_ms
                    };
                }
                if speed_bps > 0 {
                    s.ewma_speed_bps = if s.ewma_speed_bps <= 0.0 {
                        speed_bps as f64
                    } else {
                        0.3 * (speed_bps as f64) + 0.7 * s.ewma_speed_bps
                    };
                }
            })
            .or_insert(IpHealthStats {
                ewma_rtt_ms: if rtt_ms > 0.0 { rtt_ms.max(1.0) } else { 50.0 },
                ewma_speed_bps: speed_bps as f64,
                consecutive_failures: 0,
                cooldown_until: None,
            });
    }

    pub fn report_ip_failure(&self, addr: SocketAddr) {
        let now = Instant::now();
        self.ip_health
            .entry(addr)
            .and_modify(|s| {
                s.consecutive_failures = s.consecutive_failures.saturating_add(1);
                if s.consecutive_failures >= 2 {
                    let secs = (5 * (1u64 << (s.consecutive_failures - 2).min(4))).min(60);
                    s.cooldown_until = Some(now + Duration::from_secs(secs));
                }
            })
            .or_insert(IpHealthStats {
                ewma_rtt_ms: 1000.0,
                ewma_speed_bps: 0.0,
                consecutive_failures: 1,
                cooldown_until: None,
            });
    }

    fn interleave_families(addrs: Vec<SocketAddr>) -> Vec<SocketAddr> {
        // Place IPv4 first on Android dual-stack links to avoid slow/blackholed carrier IPv6/464XLAT paths,
        // while retaining IPv6 interleaved behind as immediate fallback.
        let v4: Vec<SocketAddr> = addrs.iter().copied().filter(|a| a.is_ipv4()).collect();
        let v6: Vec<SocketAddr> = addrs.iter().copied().filter(|a| a.is_ipv6()).collect();
        let mut out = Vec::with_capacity(addrs.len());
        let max_len = v4.len().max(v6.len());
        for i in 0..max_len {
            if let Some(&addr4) = v4.get(i) {
                out.push(addr4);
            }
            if let Some(&addr6) = v6.get(i) {
                out.push(addr6);
            }
        }
        out
    }

    pub fn average_rtt_ms(&self) -> f64 {
        let mut sum = 0.0;
        let mut count = 0usize;
        for entry in self.ip_health.iter() {
            if entry.ewma_rtt_ms > 0.0 {
                sum += entry.ewma_rtt_ms;
                count += 1;
            }
        }
        if count > 0 {
            sum / count as f64
        } else {
            0.0
        }
    }

    pub fn invalidate_all(&self) {
        self.cache.clear();
        self.ip_health.clear();
    }
}
