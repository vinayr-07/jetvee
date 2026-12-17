use crate::buffer_pool::{BufferPool, PooledBuffer};
use crate::disk_writer::{DiskWriter, WritePayload};
use crate::errors::DownloadEngineError;
use crate::os_dns_cache::OsDnsCache;
use crate::range_manager::{ChunkStatus, RangeChunk};
use crate::telemetry::ProbeResult;
use crate::tls_config::TlsManager;

use bytes::Bytes;
use http_body_util::{BodyExt, Empty};
use hyper::Request;
use socket2::{Domain, Protocol, Socket, TcpKeepalive, Type};
use std::net::SocketAddr;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::net::{TcpSocket, TcpStream};
use tokio::sync::Notify;
use tokio_rustls::TlsConnector;
use url::Url;

const IDLE_FRAME_TIMEOUT: Duration = Duration::from_secs(10);
const CONNECT_TIMEOUT: Duration = Duration::from_secs(6);
const HEADER_TIMEOUT: Duration = Duration::from_secs(12);
const DEFAULT_CHROME_UA: &str = "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/124.0.0.0 Safari/537.36";

pub enum ProtocolSender {
    Http1(hyper::client::conn::http1::SendRequest<Empty<Bytes>>),
    Http2(hyper::client::conn::http2::SendRequest<Empty<Bytes>>),
}

pub struct PersistentConn {
    pub scheme: String,
    pub host: String,
    pub port: u16,
    pub remote_addr: SocketAddr,
    pub allow_h2: bool,
    pub sender: ProtocolSender,
    conn_abort: Option<tokio::task::AbortHandle>,
}

impl Drop for PersistentConn {
    fn drop(&mut self) {
        if let Some(abort) = self.conn_abort.take() {
            abort.abort();
        }
    }
}

impl PersistentConn {
    pub async fn ensure_ready(&mut self) -> bool {
        match &mut self.sender {
            ProtocolSender::Http1(s) => !s.is_closed() && s.ready().await.is_ok(),
            ProtocolSender::Http2(s) => !s.is_closed() && s.ready().await.is_ok(),
        }
    }

    pub async fn send_get(
        &mut self,
        req: Request<Empty<Bytes>>,
    ) -> Result<hyper::Response<hyper::body::Incoming>, hyper::Error> {
        match &mut self.sender {
            ProtocolSender::Http1(s) => s.send_request(req).await,
            ProtocolSender::Http2(s) => s.send_request(req).await,
        }
    }
}

pub enum ChunkOutcome {
    Completed,
    Paused,
    Replaced,
    Redirect {
        new_url: String,
        keep_alive_ok: bool,
    },
    ServerReturnedFullOk {
        content_length: Option<u64>,
    },
}

pub const SAFE_CROSS_ORIGIN_HEADERS: &[&str] = &[
    "accept",
    "accept-language",
    "cache-control",
    "pragma",
];

pub fn is_safe_cross_origin_header(name: &str) -> bool {
    SAFE_CROSS_ORIGIN_HEADERS
        .iter()
        .any(|allowed| name.eq_ignore_ascii_case(allowed))
}

pub fn is_same_origin(a: &Url, b: &Url) -> bool {
    a.scheme().eq_ignore_ascii_case(b.scheme())
        && a.port_or_known_default() == b.port_or_known_default()
        && a.host().is_some()
        && a.host() == b.host()
}

pub fn url_connect_host(url: &Url) -> Option<String> {
    match url.host()? {
        url::Host::Domain(d) => Some(d.to_string()),
        url::Host::Ipv4(ip) => Some(ip.to_string()),
        url::Host::Ipv6(ip) => Some(ip.to_string()),
    }
}

pub fn format_host_header(url: &Url) -> Option<String> {
    let base = match url.host()? {
        url::Host::Domain(d) => d.to_string(),
        url::Host::Ipv4(ip) => ip.to_string(),
        url::Host::Ipv6(ip) => format!("[{}]", ip),
    };
    Some(match url.port() {
        Some(p) => format!("{}:{}", base, p),
        None => base,
    })
}

pub fn filter_headers_for_origin<'a>(
    headers: &'a [(String, String)],
    same_origin: bool,
    is_h2: bool,
) -> Vec<(&'a str, &'a str)> {
    headers
        .iter()
        .filter_map(|(k, v)| {
            if k.eq_ignore_ascii_case("host")
                || k.eq_ignore_ascii_case("content-length")
                || k.eq_ignore_ascii_case("transfer-encoding")
                || k.eq_ignore_ascii_case("range")
                || (is_h2
                    && (k.eq_ignore_ascii_case("connection")
                        || k.eq_ignore_ascii_case("keep-alive")
                        || k.eq_ignore_ascii_case("upgrade")
                        || k.eq_ignore_ascii_case("te")))
            {
                return None;
            }
            if same_origin || is_safe_cross_origin_header(k) {
                Some((k.as_str(), v.as_str()))
            } else {
                None
            }
        })
        .collect()
}

pub struct TaskSharedSignals<'a> {
    pub download_id: &'a str,
    pub original_url: &'a str,
    pub crossed_origin: &'a AtomicBool,
    pub expected_total_size: &'a AtomicU64,
    pub is_active: &'a AtomicBool,
    pub single_stream_active: &'a AtomicBool,
    pub pause_notify: &'a Notify,
    pub start_instant: Instant,
    pub resolved_url: &'a parking_lot::RwLock<String>,
    pub expected_etag: &'a parking_lot::RwLock<Option<String>>,
    pub prefer_http2: &'a AtomicBool,
    pub throttle_hits: &'a AtomicU64,
}

pub struct HttpWorker {
    pub worker_id: u32,
    pub dns_cache: Arc<OsDnsCache>,
    pub tls_manager: Arc<TlsManager>,
    pub buffer_pool: Arc<BufferPool>,
    pub disk_writer: Arc<DiskWriter>,
}

impl HttpWorker {
    /// Downloads an assigned `RangeChunk` using warm Keep-Alive connections, TLS 1.3 session
    /// resumption, Happy Eyeballs multi-IP failover, and pooled write coalescing.
    pub async fn download_range(
        &self,
        signals: &TaskSharedSignals<'_>,
        chunk: Arc<RangeChunk>,
        expected_gen: u64,
        headers: &[(String, String)],
        conn_slot: &mut Option<PersistentConn>,
    ) -> Result<ChunkOutcome, DownloadEngineError> {
        let mut redirect_count = 0u8;
        let max_redirects = 6u8;
        let original_url_parsed = Url::parse(signals.original_url)
            .map_err(|e| DownloadEngineError::InvalidUrl(e.to_string()))?;
        let mut target_url = {
            let s = signals.resolved_url.read();
            Url::parse(&s).map_err(|e| DownloadEngineError::InvalidUrl(e.to_string()))?
        };
        if !is_same_origin(&original_url_parsed, &target_url) {
            signals.crossed_origin.store(true, Ordering::Release);
        }
        let mut retried_stale_socket = false;

        loop {
            if !signals.is_active.load(Ordering::Acquire) {
                return Ok(ChunkOutcome::Paused);
            }
            if chunk.generation.load(Ordering::Acquire) != expected_gen {
                return Ok(ChunkOutcome::Replaced);
            }

            let host = url_connect_host(&target_url).ok_or_else(|| {
                DownloadEngineError::InvalidUrl("Missing hostname in URL".to_string())
            })?;
            let host_header = format_host_header(&target_url).ok_or_else(|| {
                DownloadEngineError::InvalidUrl("Missing hostname in URL".to_string())
            })?;
            let scheme = target_url.scheme().to_string();
            let is_https = scheme.eq_ignore_ascii_case("https");
            let port =
                target_url
                    .port_or_known_default()
                    .unwrap_or(if is_https { 443 } else { 80 });

            let start_pos = {
                let _g = chunk.range_guard.lock();
                let written = chunk.written_bytes.load(Ordering::Acquire);
                let end_pos = chunk.end_offset.load(Ordering::Acquire);
                let pos = chunk.start_offset.saturating_add(written);
                if end_pos != u64::MAX && pos > end_pos {
                    return Ok(ChunkOutcome::Completed);
                }
                (pos, end_pos)
            };

            let (start_offset, end_offset) = start_pos;
            let allow_h2 = signals.prefer_http2.load(Ordering::Acquire);

            // Check whether existing persistent socket matches target and is still healthy
            let can_reuse = match conn_slot.as_mut() {
                Some(c)
                    if c.scheme == scheme
                        && c.host == host
                        && c.port == port
                        && c.allow_h2 == allow_h2 =>
                {
                    c.ensure_ready().await
                }
                _ => false,
            };

            if !can_reuse {
                *conn_slot = None;
                let addrs = self
                    .dns_cache
                    .select_addrs_for_worker(&host, port, self.worker_id)
                    .await
                    .map_err(|e| {
                        DownloadEngineError::NetworkError(format!("DNS failed for {}: {}", host, e))
                    })?;

                if addrs.is_empty() {
                    return Err(DownloadEngineError::NetworkError(format!(
                        "No IP addresses resolved for {}",
                        host
                    )));
                }

                let new_conn = self
                    .establish_connection(&scheme, &host, port, &addrs, allow_h2)
                    .await?;
                *conn_slot = Some(new_conn);
            }

            let conn = conn_slot.as_mut().unwrap();
            let is_h2 = matches!(conn.sender, ProtocolSender::Http2(_));

            let path = match target_url.query() {
                Some(q) => format!("{}?{}", target_url.path(), q),
                None => target_url.path().to_string(),
            };

            let mut req_builder = Request::builder().method("GET").uri(&path);
            if !is_h2 {
                req_builder = req_builder
                    .header("Host", &host_header)
                    .header("Connection", "keep-alive");
            } else {
                // Hyper HTTP/2 uses full authority URI cleanly
                let full_uri = target_url.as_str();
                req_builder = req_builder.uri(full_uri);
            }

            let single_stream = signals.single_stream_active.load(Ordering::Acquire);
            if !single_stream {
                if end_offset != u64::MAX {
                    req_builder = req_builder
                        .header("Range", format!("bytes={}-{}", start_offset, end_offset));
                } else if start_offset > 0 {
                    req_builder = req_builder.header("Range", format!("bytes={}-", start_offset));
                }
            } else if start_offset > 0 {
                req_builder = req_builder.header("Range", format!("bytes={}-", start_offset));
            }

            req_builder = req_builder
                .header("Accept-Encoding", "identity")
                .header("User-Agent", DEFAULT_CHROME_UA);

            let same_origin = !signals.crossed_origin.load(Ordering::Acquire)
                && is_same_origin(&original_url_parsed, &target_url);
            for (k, v) in filter_headers_for_origin(headers, same_origin, is_h2) {
                req_builder = req_builder.header(k, v);
            }

            let req = req_builder
                .body(Empty::<Bytes>::new())
                .map_err(|e| DownloadEngineError::InvalidUrl(e.to_string()))?;

            let req_start = Instant::now();
            let resp_res = tokio::time::timeout(HEADER_TIMEOUT, conn.send_get(req)).await;

            let resp = match resp_res {
                Ok(Ok(r)) => r,
                Ok(Err(e)) => {
                    let remote = conn.remote_addr;
                    *conn_slot = None;
                    if !retried_stale_socket {
                        retried_stale_socket = true;
                        continue;
                    }
                    self.dns_cache.report_ip_failure(remote);
                    return Err(DownloadEngineError::HttpError {
                        status: 0,
                        details: format!("Request dispatch error: {}", e),
                    });
                }
                Err(_) => {
                    let remote = conn.remote_addr;
                    *conn_slot = None;
                    self.dns_cache.report_ip_failure(remote);
                    return Err(DownloadEngineError::NetworkError(
                        "Timed out waiting for HTTP headers".to_string(),
                    ));
                }
            };

            let ttfb_ms = req_start.elapsed().as_secs_f64() * 1000.0;
            let remote_addr = conn.remote_addr;
            self.dns_cache.report_ip_success(remote_addr, ttfb_ms, 0);

            let status = resp.status();
            let server_wants_close = resp
                .headers()
                .get("connection")
                .and_then(|v| v.to_str().ok())
                .map_or(false, |v| v.to_ascii_lowercase().contains("close"));

            // Handle HTTP redirects cleanly and share resolved target across all workers
            if status.is_redirection() {
                if let Some(loc) = resp.headers().get("location").and_then(|v| v.to_str().ok()) {
                    redirect_count += 1;
                    if redirect_count > max_redirects {
                        *conn_slot = None;
                        return Err(DownloadEngineError::HttpError {
                            status: status.as_u16(),
                            details: "Too many HTTP redirects".to_string(),
                        });
                    }
                    let next_url = if loc.starts_with("http://") || loc.starts_with("https://") {
                        Url::parse(loc)
                            .map_err(|e| DownloadEngineError::InvalidUrl(e.to_string()))?
                    } else {
                        target_url
                            .join(loc)
                            .map_err(|e| DownloadEngineError::InvalidUrl(e.to_string()))?
                    };
                    if !next_url.scheme().eq_ignore_ascii_case("http")
                        && !next_url.scheme().eq_ignore_ascii_case("https")
                    {
                        *conn_slot = None;
                        return Err(DownloadEngineError::InvalidUrl(format!(
                            "Unsupported redirect scheme: {}",
                            next_url.scheme()
                        )));
                    }
                    if !is_same_origin(&original_url_parsed, &next_url) {
                        signals.crossed_origin.store(true, Ordering::Release);
                    }
                    *signals.resolved_url.write() = next_url.to_string();
                    target_url = next_url;
                    if server_wants_close {
                        *conn_slot = None;
                    }
                    continue;
                }
            }

            // Detect CDN rate limiting / server overload
            if status == hyper::StatusCode::TOO_MANY_REQUESTS
                || status == hyper::StatusCode::SERVICE_UNAVAILABLE
            {
                signals.throttle_hits.fetch_add(1, Ordering::Relaxed);
                *conn_slot = None;
                self.dns_cache.report_ip_failure(remote_addr);
                return Err(DownloadEngineError::HttpError {
                    status: status.as_u16(),
                    details: format!("Origin rate-limited request ({})", status),
                });
            }

            if status != hyper::StatusCode::PARTIAL_CONTENT && status != hyper::StatusCode::OK {
                *conn_slot = None;
                return Err(DownloadEngineError::HttpError {
                    status: status.as_u16(),
                    details: format!("Server returned unexpected status: {}", status),
                });
            }

            if status == hyper::StatusCode::PARTIAL_CONTENT {
                let content_range = resp
                    .headers()
                    .get("content-range")
                    .and_then(|value| value.to_str().ok())
                    .ok_or_else(|| DownloadEngineError::HttpError {
                        status: status.as_u16(),
                        details: "Partial response is missing a valid Content-Range".to_string(),
                    })?;
                validate_content_range(
                    content_range,
                    start_offset,
                    end_offset,
                    signals.expected_total_size.load(Ordering::Acquire),
                )
                .map_err(|details| DownloadEngineError::HttpError {
                    status: status.as_u16(),
                    details,
                })?;
            }

            // Critical integrity guard: if server ignored Range (returned 200 OK):
            // - If already in single-stream mode starting at offset 0, stream the 200 OK body directly.
            // - Otherwise trigger single-stream fallback and let one worker restart cleanly from offset 0.
            if status == hyper::StatusCode::OK {
                let content_len = resp
                    .headers()
                    .get("content-length")
                    .and_then(|v| v.to_str().ok())
                    .and_then(|s| s.parse::<u64>().ok());
                if !(signals.single_stream_active.load(Ordering::Acquire) && start_offset == 0) {
                    *conn_slot = None;
                    return Ok(ChunkOutcome::ServerReturnedFullOk {
                        content_length: content_len,
                    });
                }
                if let Some(len) = content_len {
                    if len > 0 {
                        signals.expected_total_size.store(len, Ordering::Release);
                    }
                }
            }

            // Validate ETag mutation invariant
            if let Some(etag_val) = resp.headers().get("etag").and_then(|v| v.to_str().ok()) {
                let mut guard = signals.expected_etag.write();
                match guard.as_deref() {
                    Some(expected) if expected != etag_val => {
                        *conn_slot = None;
                        return Err(DownloadEngineError::FileMutationDetected);
                    }
                    None => *guard = Some(etag_val.to_string()),
                    _ => {}
                }
            }

            // Stream body frames with write coalescing into pooled buffers
            let (outcome, keep_socket_usable) = self
                .stream_body_coalesced(
                    signals,
                    &chunk,
                    expected_gen,
                    resp,
                    start_offset,
                    remote_addr,
                    is_h2,
                )
                .await?;

            if server_wants_close || !keep_socket_usable {
                *conn_slot = None;
            }

            return Ok(outcome);
        }
    }

    async fn stream_body_coalesced(
        &self,
        signals: &TaskSharedSignals<'_>,
        chunk: &Arc<RangeChunk>,
        expected_gen: u64,
        resp: hyper::Response<hyper::body::Incoming>,
        initial_offset: u64,
        remote_addr: SocketAddr,
        is_h2: bool,
    ) -> Result<(ChunkOutcome, bool), DownloadEngineError> {
        let mut body = resp.into_body();
        let mut current_offset = initial_offset;
        let mut pooled_buf: Option<PooledBuffer> = None;
        let mut buf_base_offset = current_offset;
        let mut last_speed_window = Instant::now();
        let mut bytes_in_window = 0u64;
        // Register pause & cancel waiters and idle deadline once per response rather than per-frame
        // to eliminate Notify mutex contention across high-concurrency worker pools.
        let pause_notified = signals.pause_notify.notified();
        tokio::pin!(pause_notified);
        pause_notified.as_mut().enable();
        let cancel_notified = chunk.cancel_notify.notified();
        tokio::pin!(cancel_notified);
        cancel_notified.as_mut().enable();
        let idle_sleep = tokio::time::sleep(IDLE_FRAME_TIMEOUT);
        tokio::pin!(idle_sleep);

        loop {
            if !signals.is_active.load(Ordering::Relaxed) {
                Self::flush_pending_buf(
                    &self.disk_writer,
                    signals.download_id,
                    chunk,
                    buf_base_offset,
                    pooled_buf.take(),
                )
                .await?;
                return Ok((ChunkOutcome::Paused, is_h2));
            }
            if chunk.generation.load(Ordering::Relaxed) != expected_gen {
                Self::flush_pending_buf(
                    &self.disk_writer,
                    signals.download_id,
                    chunk,
                    buf_base_offset,
                    pooled_buf.take(),
                )
                .await?;
                return Ok((ChunkOutcome::Replaced, false));
            }

            let frame_opt = tokio::select! {
                biased;
                _ = &mut pause_notified => {
                    Self::flush_pending_buf(&self.disk_writer, signals.download_id, chunk, buf_base_offset, pooled_buf.take()).await?;
                    return Ok((ChunkOutcome::Paused, is_h2));
                }
                _ = &mut cancel_notified => {
                    Self::flush_pending_buf(&self.disk_writer, signals.download_id, chunk, buf_base_offset, pooled_buf.take()).await?;
                    return Ok((ChunkOutcome::Replaced, false));
                }
                res = body.frame() => res,
                _ = &mut idle_sleep => {
                    Self::flush_pending_buf(&self.disk_writer, signals.download_id, chunk, buf_base_offset, pooled_buf.take()).await?;
                    self.dns_cache.report_ip_failure(remote_addr);
                    return Err(DownloadEngineError::NetworkError(
                        "Stream stalled (read timeout)".to_string(),
                    ));
                }
            };

            let Some(frame_result) = frame_opt else {
                // Reached clean HTTP body EOF
                Self::flush_pending_buf(
                    &self.disk_writer,
                    signals.download_id,
                    chunk,
                    buf_base_offset,
                    pooled_buf.take(),
                )
                .await?;
                let requested_end = chunk.end_offset.load(Ordering::Acquire);
                validate_range_eof(current_offset, requested_end)
                    .map_err(DownloadEngineError::NetworkError)?;
                return Ok((ChunkOutcome::Completed, true));
            };

            let frame = match frame_result {
                Ok(f) => f,
                Err(e) => {
                    Self::flush_pending_buf(
                        &self.disk_writer,
                        signals.download_id,
                        chunk,
                        buf_base_offset,
                        pooled_buf.take(),
                    )
                    .await?;
                    return Err(DownloadEngineError::NetworkError(e.to_string()));
                }
            };

            if let Some(data) = frame.data_ref() {
                if data.is_empty() {
                    continue;
                }

                let (accept_len, reached_end) =
                    chunk.accept_received_bytes(current_offset, data.len());
                if accept_len == 0 {
                    Self::flush_pending_buf(
                        &self.disk_writer,
                        signals.download_id,
                        chunk,
                        buf_base_offset,
                        pooled_buf.take(),
                    )
                    .await?;
                    return Ok((ChunkOutcome::Completed, is_h2));
                }

                let mut slice = &data[..accept_len];
                while !slice.is_empty() {
                    if pooled_buf.is_none() {
                        pooled_buf = Some(self.buffer_pool.checkout_async().await);
                        buf_base_offset = current_offset;
                    }
                    let buf = pooled_buf.as_mut().unwrap();
                    let copied = buf.extend_up_to_capacity(slice);
                    slice = &slice[copied..];
                    current_offset += copied as u64;

                    if buf.remaining_capacity() == 0 {
                        let full_buf = pooled_buf.take().unwrap();
                        Self::flush_pending_buf(
                            &self.disk_writer,
                            signals.download_id,
                            chunk,
                            buf_base_offset,
                            Some(full_buf),
                        )
                        .await?;
                    }
                }

                // Update per-chunk speed & progress heartbeat once per 250ms window to cut clock syscalls
                bytes_in_window += accept_len as u64;
                let now = Instant::now();
                let win_elapsed = now.duration_since(last_speed_window).as_secs_f64();
                if win_elapsed >= 0.25 {
                    let inst_bps = ((bytes_in_window as f64) / win_elapsed) as u64;
                    chunk.current_speed_bps.store(inst_bps, Ordering::Relaxed);
                    let now_ms = now.saturating_duration_since(signals.start_instant).as_millis() as u64;
                    chunk.last_progress_ms.store(now_ms, Ordering::Relaxed);
                    bytes_in_window = 0;
                    last_speed_window = now;
                    idle_sleep
                        .as_mut()
                        .reset(tokio::time::Instant::now() + IDLE_FRAME_TIMEOUT);
                }

                if reached_end {
                    Self::flush_pending_buf(
                        &self.disk_writer,
                        signals.download_id,
                        chunk,
                        buf_base_offset,
                        pooled_buf.take(),
                    )
                    .await?;
                    let chunk_speed = chunk.current_speed_bps.load(Ordering::Relaxed);
                    if chunk_speed > 0 {
                        self.dns_cache.report_ip_success(remote_addr, 0.0, chunk_speed);
                    }
                    // If a thief truncated this chunk's end mid-body on HTTP/1.1, drop socket rather
                    // than leaving unread server bytes on the persistent stream (HTTP/2 safely cancels stream).
                    let truncated_early = accept_len < data.len();
                    return Ok((ChunkOutcome::Completed, is_h2 || !truncated_early));
                }
            }
        }
    }

    async fn flush_pending_buf(
        disk_writer: &DiskWriter,
        download_id: &str,
        chunk: &RangeChunk,
        base_offset: u64,
        buf_opt: Option<PooledBuffer>,
    ) -> Result<(), DownloadEngineError> {
        if let Some(buf) = buf_opt {
            let len = buf.len() as u64;
            if len > 0 {
                disk_writer
                    .submit_write_payload(
                        download_id.to_string(),
                        base_offset,
                        WritePayload::Pooled(buf),
                    )
                    .await
                    .map_err(DownloadEngineError::IoError)?;
                chunk.record_writer_accepted(base_offset, len);
            }
        }
        Ok(())
    }

    /// Establishes a tuned TCP (+ optional TLS) + Hyper HTTP/1.1 or HTTP/2 connection
    /// using Happy Eyeballs multi-IP racing.
    pub async fn establish_connection(
        &self,
        scheme: &str,
        host: &str,
        port: u16,
        addrs: &[SocketAddr],
        allow_h2: bool,
    ) -> Result<PersistentConn, DownloadEngineError> {
        let is_https = scheme.eq_ignore_ascii_case("https");
        let (tcp_stream, remote_addr, rtt_ms) =
            Self::happy_eyeballs_connect_for_worker(addrs, self.worker_id)
                .await
                .map_err(|e| {
                    if let Some(&first) = addrs.first() {
                        self.dns_cache.report_ip_failure(first);
                    }
                    e
                })?;
        self.dns_cache.report_ip_success(remote_addr, rtt_ms, 0);

        if is_https {
            let tls_config = self.tls_manager.get_config(host, allow_h2);
            let connector = TlsConnector::from(tls_config);
            let server_name = rustls::pki_types::ServerName::try_from(host.to_string())
                .map_err(|e| DownloadEngineError::TlsError(format!("Invalid SNI: {}", e)))?;

            let tls_stream =
                tokio::time::timeout(CONNECT_TIMEOUT, connector.connect(server_name, tcp_stream))
                    .await
                    .map_err(|_| {
                        DownloadEngineError::TlsError("TLS handshake timed out".to_string())
                    })?
                    .map_err(|e| {
                        DownloadEngineError::TlsError(format!("TLS handshake failed: {}", e))
                    })?;

            let negotiated_h2 = allow_h2
                && tls_stream
                    .get_ref()
                    .1
                    .alpn_protocol()
                    .map_or(false, |p| p == b"h2");

            let io = hyper_util::rt::TokioIo::new(tls_stream);
            if negotiated_h2 {
                let mut h2_builder =
                    hyper::client::conn::http2::Builder::new(hyper_util::rt::TokioExecutor::new());
                h2_builder
                    .initial_stream_window_size(4 * 1024 * 1024)
                    .initial_connection_window_size(16 * 1024 * 1024)
                    .max_frame_size(128 * 1024);

                let (sender, conn) =
                    h2_builder
                        .handshake(io)
                        .await
                        .map_err(|e| DownloadEngineError::HttpError {
                            status: 0,
                            details: format!("HTTP/2 handshake failed: {}", e),
                        })?;
                let conn_task = tokio::spawn(async move {
                    if let Err(err) = conn.await {
                        log::debug!("HTTP/2 connection closed: {:?}", err);
                    }
                });
                return Ok(PersistentConn {
                    scheme: scheme.to_string(),
                    host: host.to_string(),
                    port,
                    remote_addr,
                    allow_h2,
                    sender: ProtocolSender::Http2(sender),
                    conn_abort: Some(conn_task.abort_handle()),
                });
            }

            let mut h1_builder = hyper::client::conn::http1::Builder::new();
            h1_builder.max_buf_size(1024 * 1024);
            let (sender, conn) =
                h1_builder
                    .handshake(io)
                    .await
                    .map_err(|e| DownloadEngineError::HttpError {
                        status: 0,
                        details: format!("HTTP/1.1 handshake failed: {}", e),
                    })?;
            let conn_task = tokio::spawn(async move {
                if let Err(err) = conn.await {
                    log::debug!("HTTP/1.1 TLS connection closed: {:?}", err);
                }
            });
            Ok(PersistentConn {
                scheme: scheme.to_string(),
                host: host.to_string(),
                port,
                remote_addr,
                allow_h2,
                sender: ProtocolSender::Http1(sender),
                conn_abort: Some(conn_task.abort_handle()),
            })
        } else {
            let io = hyper_util::rt::TokioIo::new(tcp_stream);
            let mut h1_builder = hyper::client::conn::http1::Builder::new();
            h1_builder.max_buf_size(1024 * 1024);
            let (sender, conn) =
                h1_builder
                    .handshake(io)
                    .await
                    .map_err(|e| DownloadEngineError::HttpError {
                        status: 0,
                        details: format!("HTTP/1.1 handshake failed: {}", e),
                    })?;
            let conn_task = tokio::spawn(async move {
                if let Err(err) = conn.await {
                    log::debug!("HTTP/1.1 connection closed: {:?}", err);
                }
            });
            Ok(PersistentConn {
                scheme: scheme.to_string(),
                host: host.to_string(),
                port,
                remote_addr,
                allow_h2,
                sender: ProtocolSender::Http1(sender),
                conn_abort: Some(conn_task.abort_handle()),
            })
        }
    }

    /// RFC 8305 Happy Eyeballs connect: configures non-blocking socket with `TCP_NODELAY` &
    /// `TCP_KEEPALIVE` (leaving kernel `tcp_rmem` autotuning active!) and races candidate IPs.
    pub async fn happy_eyeballs_connect(
        addrs: &[SocketAddr],
    ) -> Result<(TcpStream, SocketAddr, f64), DownloadEngineError> {
        Self::happy_eyeballs_connect_for_worker(addrs, 0).await
    }

    /// Connect using single-socket fast path once primary workers have vetted IPs, avoiding
    /// 2x-4x FD fanout explosions (Android RLIMIT_NOFILE EMFILE) at 512 concurrent workers.
    pub async fn happy_eyeballs_connect_for_worker(
        addrs: &[SocketAddr],
        worker_id: u32,
    ) -> Result<(TcpStream, SocketAddr, f64), DownloadEngineError> {
        if addrs.is_empty() {
            return Err(DownloadEngineError::NetworkError(
                "No target addresses".to_string(),
            ));
        }

        if addrs.len() == 1 || worker_id > 3 {
            let mut last_err: Option<DownloadEngineError> = None;
            for &addr in addrs.iter().take(2) {
                let t0 = Instant::now();
                match Self::connect_single_socket(addr).await {
                    Ok(stream) => return Ok((stream, addr, t0.elapsed().as_secs_f64() * 1000.0)),
                    Err(e) => last_err = Some(e),
                }
            }
            return Err(last_err.unwrap_or_else(|| {
                DownloadEngineError::NetworkError("All connection attempts failed".to_string())
            }));
        }

        // Initial probe/warmup workers race up to 2 candidates with 100ms stagger
        let max_race = addrs.len().min(2);
        let (tx, mut rx) = tokio::sync::mpsc::channel(max_race);
        let mut join_handles = Vec::with_capacity(max_race);

        for (i, &addr) in addrs[..max_race].iter().enumerate() {
            let tx_clone = tx.clone();
            let stagger = Duration::from_millis((i as u64) * 150);
            join_handles.push(tokio::spawn(async move {
                if !stagger.is_zero() {
                    tokio::time::sleep(stagger).await;
                }
                let t0 = Instant::now();
                let res = Self::connect_single_socket(addr).await;
                let rtt = t0.elapsed().as_secs_f64() * 1000.0;
                let _ = tx_clone.send(res.map(|s| (s, addr, rtt))).await;
            }));
        }
        drop(tx);

        let mut last_err: Option<DownloadEngineError> = None;
        let deadline = tokio::time::timeout(CONNECT_TIMEOUT, async {
            while let Some(res) = rx.recv().await {
                match res {
                    Ok(winner) => return Some(Ok::<_, DownloadEngineError>(winner)),
                    Err(e) => last_err = Some(e),
                }
            }
            None
        })
        .await;

        for h in join_handles {
            h.abort();
        }

        match deadline {
            Ok(Some(Ok(winner))) => Ok(winner),
            Ok(Some(Err(e))) => Err(e),
            Ok(None) => Err(last_err.unwrap_or_else(|| {
                DownloadEngineError::NetworkError("All connection attempts failed".to_string())
            })),
            Err(_) => Err(DownloadEngineError::NetworkError(
                "Happy Eyeballs connect timed out".to_string(),
            )),
        }
    }

    async fn connect_single_socket(addr: SocketAddr) -> Result<TcpStream, DownloadEngineError> {
        let domain = if addr.is_ipv4() {
            Domain::IPV4
        } else {
            Domain::IPV6
        };
        let socket = Socket::new(domain, Type::STREAM, Some(Protocol::TCP))
            .map_err(|e| DownloadEngineError::NetworkError(e.to_string()))?;

        socket
            .set_nodelay(true)
            .map_err(|e| DownloadEngineError::NetworkError(e.to_string()))?;
        socket
            .set_nonblocking(true)
            .map_err(|e| DownloadEngineError::NetworkError(e.to_string()))?;

        let keepalive = TcpKeepalive::new()
            .with_time(Duration::from_secs(15))
            .with_interval(Duration::from_secs(5));
        let _ = socket.set_tcp_keepalive(&keepalive);

        // Intentionally preserve Linux/Android kernel tcp_moderate_rcvbuf autotuning (no static SO_RCVBUF cap)
        let std_stream: std::net::TcpStream = socket.into();
        let tokio_sock = TcpSocket::from_std_stream(std_stream);
        let stream = tokio::time::timeout(CONNECT_TIMEOUT, tokio_sock.connect(addr))
            .await
            .map_err(|_| {
                DownloadEngineError::NetworkError(format!("TCP connect to {} timed out", addr))
            })?
            .map_err(|e| {
                DownloadEngineError::NetworkError(format!("TCP connect to {} failed: {}", addr, e))
            })?;
        let _ = stream.set_nodelay(true);
        #[cfg(any(target_os = "android", target_os = "linux"))]
        {
            use std::os::unix::io::AsRawFd;
            let fd = stream.as_raw_fd();
            let enable: libc::c_int = 1;
            unsafe {
                libc::setsockopt(
                    fd,
                    libc::IPPROTO_TCP,
                    libc::TCP_QUICKACK,
                    &enable as *const libc::c_int as *const libc::c_void,
                    std::mem::size_of::<libc::c_int>() as libc::socklen_t,
                );
            }
        }
        Ok(stream)
    }

    /// Executes a speculative hedged request for a slow tail segment `[tail_start, tail_end]`,
    /// buffering into memory and committing only bytes not yet committed by the primary worker.
    pub async fn execute_tail_hedge(
        &self,
        download_id: &str,
        original_url_str: &str,
        url_str: &str,
        crossed_origin: &AtomicBool,
        chunk: Arc<RangeChunk>,
        expected_gen: u64,
        tail_start: u64,
        tail_end: u64,
        headers: &[(String, String)],
        is_active: &AtomicBool,
        pause_notify: &Notify,
    ) -> Result<bool, DownloadEngineError> {
        if !is_active.load(Ordering::Acquire) {
            return Ok(false);
        }
        let original_url = Url::parse(original_url_str)
            .map_err(|e| DownloadEngineError::InvalidUrl(e.to_string()))?;
        let url =
            Url::parse(url_str).map_err(|e| DownloadEngineError::InvalidUrl(e.to_string()))?;
        let host = url_connect_host(&url)
            .ok_or_else(|| DownloadEngineError::InvalidUrl("Missing host".to_string()))?;
        let host_header = format_host_header(&url)
            .ok_or_else(|| DownloadEngineError::InvalidUrl("Missing host".to_string()))?;
        let scheme = url.scheme().to_string();
        let port = url
            .port_or_known_default()
            .unwrap_or(if scheme == "https" { 443 } else { 80 });

        let addrs = self
            .dns_cache
            .select_addrs_for_worker(&host, port, self.worker_id.wrapping_add(17))
            .await
            .map_err(|e| DownloadEngineError::NetworkError(e.to_string()))?;

        let mut conn = self
            .establish_connection(&scheme, &host, port, &addrs, false)
            .await?;

        let path = match url.query() {
            Some(q) => format!("{}?{}", url.path(), q),
            None => url.path().to_string(),
        };

        let mut req_builder = Request::builder()
            .method("GET")
            .uri(&path)
            .header("Host", &host_header)
            .header("Range", format!("bytes={}-{}", tail_start, tail_end))
            .header("Accept-Encoding", "identity")
            .header("User-Agent", DEFAULT_CHROME_UA);

        let same_origin =
            !crossed_origin.load(Ordering::Acquire) && is_same_origin(&original_url, &url);
        for (k, v) in filter_headers_for_origin(headers, same_origin, false) {
            req_builder = req_builder.header(k, v);
        }

        let req = req_builder
            .body(Empty::<Bytes>::new())
            .map_err(|e| DownloadEngineError::InvalidUrl(e.to_string()))?;

        let resp = tokio::time::timeout(HEADER_TIMEOUT, conn.send_get(req))
            .await
            .map_err(|_| DownloadEngineError::NetworkError("Hedge header timeout".to_string()))?
            .map_err(|e| DownloadEngineError::NetworkError(e.to_string()))?;

        if resp.status() != hyper::StatusCode::PARTIAL_CONTENT {
            return Ok(false);
        }

        let content_range = resp
            .headers()
            .get("content-range")
            .and_then(|value| value.to_str().ok());
        if !content_range
            .is_some_and(|value| validate_content_range(value, tail_start, tail_end, 0).is_ok())
        {
            return Ok(false);
        }

        let expected_len = (tail_end - tail_start + 1) as usize;
        let mut hedge_buf = Vec::with_capacity(expected_len.min(1024 * 1024));
        let mut body = resp.into_body();

        loop {
            let pause_notified = pause_notify.notified();
            tokio::pin!(pause_notified);
            pause_notified.as_mut().enable();
            if !is_active.load(Ordering::Acquire) {
                return Ok(false);
            }
            let frame_result = tokio::select! {
                biased;
                _ = &mut pause_notified => return Ok(false),
                result = tokio::time::timeout(Duration::from_secs(4), body.frame()) => {
                    result.map_err(|_| DownloadEngineError::NetworkError("Hedge stream timeout".to_string()))?
                }
            };
            let Some(frame_res) = frame_result else {
                break;
            };
            if !is_active.load(Ordering::Acquire)
                || chunk.generation.load(Ordering::Acquire) != expected_gen
                || *chunk.status.read() == ChunkStatus::Completed
            {
                return Ok(false);
            }
            let frame = frame_res.map_err(|e| DownloadEngineError::NetworkError(e.to_string()))?;
            if let Some(data) = frame.data_ref() {
                hedge_buf.extend_from_slice(data);
                if hedge_buf.len() >= expected_len {
                    break;
                }
            }
        }

        if hedge_buf.len() < expected_len {
            return Ok(false);
        }

        // Atomically commit only the un-written remainder of this chunk and cancel slow primary
        let commit_slice_opt = {
            let _g = chunk.range_guard.lock();
            if !is_active.load(Ordering::Acquire)
                || *chunk.status.read() == ChunkStatus::Completed
                || chunk.generation.load(Ordering::Acquire) != expected_gen
            {
                None
            } else {
                let current_written = chunk.written_bytes.load(Ordering::Acquire);
                let current_pos = chunk.start_offset.saturating_add(current_written);
                let chunk_end = chunk.end_offset.load(Ordering::Acquire);
                if current_pos > chunk_end || current_pos < tail_start {
                    None
                } else {
                    let skip = (current_pos - tail_start) as usize;
                    let remain = (chunk_end - current_pos + 1) as usize;
                    if skip + remain <= hedge_buf.len() {
                        chunk.generation.fetch_add(1, Ordering::AcqRel);
                        chunk.cancel_notify.notify_waiters();
                        chunk
                            .written_bytes
                            .store(current_written + remain as u64, Ordering::Release);
                        chunk.add_hedge_written(remain as u64);
                        Some((current_pos, hedge_buf[skip..skip + remain].to_vec()))
                    } else {
                        None
                    }
                }
            }
        };

        if let Some((offset, payload)) = commit_slice_opt {
            let payload_len = payload.len() as u64;
            self.disk_writer
                .submit_write_payload(
                    download_id.to_string(),
                    offset,
                    WritePayload::Owned(payload),
                )
                .await
                .map_err(DownloadEngineError::IoError)?;
            chunk.record_writer_accepted(offset, payload_len);
            Ok(true)
        } else {
            Ok(false)
        }
    }

    /// Native URL probe using Rust's DNS cache & TLS session store so probing warms up
    /// DNS + TLS 1.3 tickets and resolves redirects before workers start.
    pub async fn probe_url(&self, raw_url: &str, headers: &[(String, String)]) -> ProbeResult {
        self.probe_url_with_conn(raw_url, headers).await.0
    }

    pub async fn probe_url_with_conn(
        &self,
        raw_url: &str,
        headers: &[(String, String)],
    ) -> (ProbeResult, Option<PersistentConn>) {
        let trimmed = raw_url.trim();
        let mut current_url = match Url::parse(trimmed) {
            Ok(u) if u.scheme() == "http" || u.scheme() == "https" => u,
            _ => {
                return (
                    ProbeResult {
                        resolved_url: trimmed.to_string(),
                        content_length: -1,
                        file_name: "download".to_string(),
                        mime_type: "application/octet-stream".to_string(),
                        accepts_ranges: false,
                        etag: None,
                        last_modified: None,
                        error_message: Some(
                            "Invalid URL scheme. Must begin with http:// or https://".to_string(),
                        ),
                    },
                    None,
                );
            }
        };

        let original_url = current_url.clone();
        let mut crossed_origin = false;
        let mut redirect_count = 0u8;
        let max_redirects = 6u8;
        let mut use_get_range = false;

        loop {
            let (host, host_header) = match (
                url_connect_host(&current_url),
                format_host_header(&current_url),
            ) {
                (Some(h), Some(hh)) => (h, hh),
                _ => {
                    return (
                        ProbeResult {
                            resolved_url: current_url.to_string(),
                            content_length: -1,
                            file_name: "download".to_string(),
                            mime_type: "application/octet-stream".to_string(),
                            accepts_ranges: false,
                            etag: None,
                            last_modified: None,
                            error_message: Some("Missing hostname".to_string()),
                        },
                        None,
                    );
                }
            };
            let scheme = current_url.scheme().to_string();
            let port = current_url
                .port_or_known_default()
                .unwrap_or(if scheme == "https" { 443 } else { 80 });

            let addrs = match self.dns_cache.resolve(&host, port).await {
                Ok(a) if !a.is_empty() => a,
                Ok(_) => {
                    return (
                        ProbeResult {
                            resolved_url: current_url.to_string(),
                            content_length: -1,
                            file_name: "download".to_string(),
                            mime_type: "application/octet-stream".to_string(),
                            accepts_ranges: false,
                            etag: None,
                            last_modified: None,
                            error_message: Some(format!("No IP addresses found for {}", host)),
                        },
                        None,
                    );
                }
                Err(e) => {
                    return (
                        ProbeResult {
                            resolved_url: current_url.to_string(),
                            content_length: -1,
                            file_name: "download".to_string(),
                            mime_type: "application/octet-stream".to_string(),
                            accepts_ranges: false,
                            etag: None,
                            last_modified: None,
                            error_message: Some(format!("DNS failed: {}", e)),
                        },
                        None,
                    );
                }
            };

            let mut conn = match self
                .establish_connection(&scheme, &host, port, &addrs, false)
                .await
            {
                Ok(c) => c,
                Err(e) => {
                    return (
                        ProbeResult {
                            resolved_url: current_url.to_string(),
                            content_length: -1,
                            file_name: "download".to_string(),
                            mime_type: "application/octet-stream".to_string(),
                            accepts_ranges: false,
                            etag: None,
                            last_modified: None,
                            error_message: Some(e.to_string()),
                        },
                        None,
                    );
                }
            };

            let path = match current_url.query() {
                Some(q) => format!("{}?{}", current_url.path(), q),
                None => current_url.path().to_string(),
            };
            let method = if use_get_range { "GET" } else { "HEAD" };
            let mut builder = Request::builder()
                .method(method)
                .uri(&path)
                .header("Host", &host_header)
                .header("Accept-Encoding", "identity")
                .header("User-Agent", DEFAULT_CHROME_UA);
            if use_get_range {
                builder = builder.header("Range", "bytes=0-0");
            }
            let same_origin = !crossed_origin && is_same_origin(&original_url, &current_url);
            for (k, v) in filter_headers_for_origin(headers, same_origin, false) {
                builder = builder.header(k, v);
            }

            let req = match builder.body(Empty::<Bytes>::new()) {
                Ok(r) => r,
                Err(e) => {
                    return (
                        ProbeResult {
                            resolved_url: current_url.to_string(),
                            content_length: -1,
                            file_name: "download".to_string(),
                            mime_type: "application/octet-stream".to_string(),
                            accepts_ranges: false,
                            etag: None,
                            last_modified: None,
                            error_message: Some(e.to_string()),
                        },
                        None,
                    );
                }
            };

            let resp = match tokio::time::timeout(HEADER_TIMEOUT, conn.send_get(req)).await {
                Ok(Ok(r)) => r,
                Ok(Err(e)) => {
                    return (
                        ProbeResult {
                            resolved_url: current_url.to_string(),
                            content_length: -1,
                            file_name: "download".to_string(),
                            mime_type: "application/octet-stream".to_string(),
                            accepts_ranges: false,
                            etag: None,
                            last_modified: None,
                            error_message: Some(e.to_string()),
                        },
                        None,
                    );
                }
                Err(_) => {
                    return (
                        ProbeResult {
                            resolved_url: current_url.to_string(),
                            content_length: -1,
                            file_name: "download".to_string(),
                            mime_type: "application/octet-stream".to_string(),
                            accepts_ranges: false,
                            etag: None,
                            last_modified: None,
                            error_message: Some("Timed out probing URL".to_string()),
                        },
                        None,
                    );
                }
            };

            let code = resp.status().as_u16();
            if resp.status().is_redirection() {
                if let Some(loc) = resp.headers().get("location").and_then(|v| v.to_str().ok()) {
                    redirect_count += 1;
                    if redirect_count > max_redirects {
                        return (
                            ProbeResult {
                                resolved_url: current_url.to_string(),
                                content_length: -1,
                                file_name: "download".to_string(),
                                mime_type: "application/octet-stream".to_string(),
                                accepts_ranges: false,
                                etag: None,
                                last_modified: None,
                                error_message: Some("Too many redirects".to_string()),
                            },
                            None,
                        );
                    }
                    if let Ok(next) = current_url.join(loc) {
                        if !next.scheme().eq_ignore_ascii_case("http")
                            && !next.scheme().eq_ignore_ascii_case("https")
                        {
                            return (
                                ProbeResult {
                                    resolved_url: next.to_string(),
                                    content_length: -1,
                                    file_name: "download".to_string(),
                                    mime_type: "application/octet-stream".to_string(),
                                    accepts_ranges: false,
                                    etag: None,
                                    last_modified: None,
                                    error_message: Some(format!(
                                        "Unsupported redirect scheme: {}",
                                        next.scheme()
                                    )),
                                },
                                None,
                            );
                        }
                        if !is_same_origin(&original_url, &next) {
                            crossed_origin = true;
                        }
                        current_url = next;
                        continue;
                    }
                }
            }

            if !use_get_range && (code == 405 || code == 403 || code == 400 || code == 501) {
                use_get_range = true;
                continue;
            }

            if code < 200 || code >= 300 {
                return (
                    ProbeResult {
                        resolved_url: current_url.to_string(),
                        content_length: -1,
                        file_name: "download".to_string(),
                        mime_type: "application/octet-stream".to_string(),
                        accepts_ranges: false,
                        etag: None,
                        last_modified: None,
                        error_message: Some(format!("Server returned HTTP status {}", code)),
                    },
                    None,
                );
            }

            let hdrs = resp.headers();
            let disposition = hdrs
                .get("content-disposition")
                .and_then(|v| v.to_str().ok())
                .map(|s| s.to_string());
            let mime = hdrs
                .get("content-type")
                .and_then(|v| v.to_str().ok())
                .map(|s| s.split(';').next().unwrap_or(s).trim().to_string())
                .unwrap_or_else(|| "application/octet-stream".to_string());
            let accept_ranges_hdr = hdrs.get("accept-ranges").and_then(|v| v.to_str().ok());
            let content_range_hdr = hdrs.get("content-range").and_then(|v| v.to_str().ok());
            let etag = hdrs
                .get("etag")
                .and_then(|v| v.to_str().ok())
                .map(|s| s.to_string());
            let last_modified = hdrs
                .get("last-modified")
                .and_then(|v| v.to_str().ok())
                .map(|s| s.to_string());

            let mut length: i64 = hdrs
                .get("content-length")
                .and_then(|v| v.to_str().ok())
                .and_then(|s| s.parse::<i64>().ok())
                .unwrap_or(-1);
            let mut accepts_ranges = accept_ranges_hdr
                .map_or(false, |v| v.to_ascii_lowercase().contains("bytes"))
                || code == 206;

            if let Some(cr) = content_range_hdr {
                if let Some((_, total_str)) = cr.rsplit_once('/') {
                    if let Ok(total_len) = total_str.trim().parse::<i64>() {
                        if total_len > 0 {
                            length = total_len;
                            accepts_ranges = true;
                        }
                    }
                }
            }

            let server_wants_close = hdrs
                .get("connection")
                .and_then(|v| v.to_str().ok())
                .map_or(false, |v| v.to_ascii_lowercase().contains("close"));

            let file_name = Self::extract_filename(&current_url, disposition.as_deref(), &mime);
            // Drive response body briefly (0B for HEAD, 1B for GET 0-0) so rustls processes any
            // post-handshake TLS 1.3 NewSessionTicket before parallel workers launch.
            let _ =
                tokio::time::timeout(Duration::from_millis(50), resp.into_body().collect()).await;

            let reusable_conn = if !server_wants_close && !use_get_range {
                Some(conn)
            } else {
                None
            };

            return (
                ProbeResult {
                    resolved_url: current_url.to_string(),
                    content_length: length,
                    file_name,
                    mime_type: mime,
                    accepts_ranges,
                    etag,
                    last_modified,
                    error_message: None,
                },
                reusable_conn,
            );
        }
    }

    fn extract_filename(url: &Url, disposition: Option<&str>, mime: &str) -> String {
        if let Some(disp) = disposition {
            for part in disp.split(';') {
                let trimmed = part.trim();
                let lower = trimmed.to_ascii_lowercase();
                if let Some(rest) = lower.strip_prefix("filename*=utf-8''") {
                    let orig = &trimmed[trimmed.len() - rest.len()..];
                    let decoded = Self::percent_decode(orig);
                    let clean = Self::sanitize_name(&decoded);
                    if !clean.is_empty() {
                        return clean;
                    }
                } else if lower.starts_with("filename=") {
                    let val = trimmed[9..].trim_matches('"').trim();
                    let decoded = Self::percent_decode(val);
                    let clean = Self::sanitize_name(&decoded);
                    if !clean.is_empty() {
                        return clean;
                    }
                }
            }
        }

        let seg = url
            .path_segments()
            .and_then(|mut s| s.next_back())
            .unwrap_or("");
        let decoded = Self::percent_decode(seg);
        let mut clean = Self::sanitize_name(&decoded);
        if clean.is_empty() || clean == "/" {
            clean = "download".to_string();
        }
        if !clean.contains('.') {
            let lower_mime = mime.to_ascii_lowercase();
            let ext = if lower_mime.contains("mp4") {
                ".mp4"
            } else if lower_mime.contains("webm") {
                ".webm"
            } else if lower_mime.contains("mkv") || lower_mime.contains("matroska") {
                ".mkv"
            } else if lower_mime.contains("video") {
                ".mp4"
            } else if lower_mime.contains("audio") {
                ".mp3"
            } else if lower_mime.contains("pdf") {
                ".pdf"
            } else if lower_mime.contains("zip") {
                ".zip"
            } else {
                ""
            };
            clean.push_str(ext);
        }
        clean
    }

    fn percent_decode(input: &str) -> String {
        let mut bytes = Vec::with_capacity(input.len());
        let raw = input.as_bytes();
        let mut i = 0;
        while i < raw.len() {
            if raw[i] == b'%' && i + 2 < raw.len() {
                if let Ok(val) =
                    u8::from_str_radix(&String::from_utf8_lossy(&raw[i + 1..i + 3]), 16)
                {
                    bytes.push(val);
                    i += 3;
                    continue;
                }
            } else if raw[i] == b'+' {
                bytes.push(b' ');
                i += 1;
                continue;
            }
            bytes.push(raw[i]);
            i += 1;
        }
        String::from_utf8_lossy(&bytes).into_owned()
    }

    fn sanitize_name(name: &str) -> String {
        name.chars()
            .map(|c| match c {
                '\\' | '/' | ':' | '*' | '?' | '"' | '<' | '>' | '|' | '\r' | '\n' => '_',
                _ => c,
            })
            .collect::<String>()
            .trim()
            .to_string()
    }
}

fn validate_content_range(
    value: &str,
    requested_start: u64,
    requested_end: u64,
    expected_total_size: u64,
) -> Result<(), String> {
    let (unit, range) = value
        .trim()
        .split_once(' ')
        .ok_or_else(|| "Malformed Content-Range".to_string())?;
    if !unit.eq_ignore_ascii_case("bytes") {
        return Err("Content-Range unit must be bytes".to_string());
    }
    let (span, total) = range
        .split_once('/')
        .ok_or_else(|| "Malformed Content-Range".to_string())?;
    let (start, end) = span
        .split_once('-')
        .ok_or_else(|| "Malformed Content-Range".to_string())?;
    let start = start
        .parse::<u64>()
        .map_err(|_| "Malformed Content-Range start".to_string())?;
    let end = end
        .parse::<u64>()
        .map_err(|_| "Malformed Content-Range end".to_string())?;
    let total = if total == "*" {
        None
    } else {
        Some(
            total
                .parse::<u64>()
                .map_err(|_| "Malformed Content-Range total".to_string())?,
        )
    };

    if start != requested_start
        || (requested_end != u64::MAX && end != requested_end)
        || end < start
        || total.is_some_and(|total| total <= end)
        || (requested_end == u64::MAX && total.is_none())
        || (requested_end == u64::MAX && total.is_some_and(|total| end + 1 != total))
        || (expected_total_size > 0 && total.is_none())
        || (expected_total_size > 0 && total.is_some_and(|total| total != expected_total_size))
    {
        return Err(format!(
            "Content-Range bytes {}-{}/{:?} does not match requested bytes {}-{}",
            start, end, total, requested_start, requested_end
        ));
    }
    Ok(())
}

fn validate_range_eof(current_offset: u64, requested_end: u64) -> Result<(), String> {
    if requested_end != u64::MAX && current_offset <= requested_end {
        return Err(format!(
            "Response ended at byte {} before requested range ended at byte {}",
            current_offset.saturating_sub(1),
            requested_end
        ));
    }
    Ok(())
}

#[cfg(test)]
mod content_range_tests {
    use super::{validate_content_range, validate_range_eof};

    #[test]
    fn accepts_exact_requested_range() {
        assert!(validate_content_range("bytes 100-199/1000", 100, 199, 1000).is_ok());
        assert!(validate_content_range("bytes 100-199/*", 100, 199, 0).is_ok());
    }

    #[test]
    fn rejects_wrong_start_end_unit_and_total() {
        assert!(validate_content_range("bytes 99-199/1000", 100, 199, 1000).is_err());
        assert!(validate_content_range("bytes 100-198/1000", 100, 199, 1000).is_err());
        assert!(validate_content_range("items 100-199/1000", 100, 199, 1000).is_err());
        assert!(validate_content_range("bytes 100-199/199", 100, 199, 199).is_err());
        assert!(validate_content_range("bytes 100-199/1200", 100, 199, 1000).is_err());
    }

    #[test]
    fn rejects_eof_before_the_requested_end() {
        assert!(validate_range_eof(199, 199).is_err());
        assert!(validate_range_eof(200, 199).is_ok());
        assert!(validate_range_eof(200, u64::MAX).is_ok());
    }
}

#[cfg(test)]
mod redirect_security_tests {
    use super::{filter_headers_for_origin, format_host_header, is_same_origin, url_connect_host};
    use url::Url;

    #[test]
    fn origin_comparison_handles_scheme_host_and_port() {
        let a = Url::parse("https://cdn.example.com/file.bin").unwrap();
        let b_same = Url::parse("HTTPS://CDN.EXAMPLE.COM:443/other/path?x=1").unwrap();
        let b_diff_host = Url::parse("https://evil.example.net/file.bin").unwrap();
        let b_diff_port = Url::parse("https://cdn.example.com:8443/file.bin").unwrap();
        let b_http = Url::parse("http://cdn.example.com/file.bin").unwrap();
        let http_orig = Url::parse("http://cdn.example.com/file.bin").unwrap();
        let http_to_https = Url::parse("https://cdn.example.com/file.bin").unwrap();

        assert!(is_same_origin(&a, &b_same));
        assert!(!is_same_origin(&a, &b_diff_host));
        assert!(!is_same_origin(&a, &b_diff_port));
        assert!(!is_same_origin(&a, &b_http));
        assert!(!is_same_origin(&http_orig, &http_to_https));
    }

    #[test]
    fn host_header_formats_ipv6_and_ports_cleanly() {
        let domain_default = Url::parse("https://example.com:443/x").unwrap();
        let domain_port = Url::parse("https://example.com:8443/x").unwrap();
        let ipv4_port = Url::parse("http://127.0.0.1:8080/x").unwrap();
        let ipv6_default = Url::parse("http://[::1]/x").unwrap();
        let ipv6_port = Url::parse("https://[2001:db8::1]:8443/x").unwrap();

        assert_eq!(format_host_header(&domain_default).as_deref(), Some("example.com"));
        assert_eq!(format_host_header(&domain_port).as_deref(), Some("example.com:8443"));
        assert_eq!(format_host_header(&ipv4_port).as_deref(), Some("127.0.0.1:8080"));
        assert_eq!(format_host_header(&ipv6_default).as_deref(), Some("[::1]"));
        assert_eq!(format_host_header(&ipv6_port).as_deref(), Some("[2001:db8::1]:8443"));
        assert_eq!(url_connect_host(&ipv6_port).as_deref(), Some("2001:db8::1"));
    }

    #[test]
    fn strips_all_non_allowlisted_headers_cross_origin() {
        let supplied = vec![
            ("Authorization".to_string(), "Bearer secret".to_string()),
            ("Cookie".to_string(), "sid=xyz".to_string()),
            ("X-Api-Key".to_string(), "key-123".to_string()),
            ("X-Custom-Token".to_string(), "tok".to_string()),
            ("Accept-Language".to_string(), "en-US".to_string()),
            ("Cache-Control".to_string(), "no-cache".to_string()),
        ];

        let same = filter_headers_for_origin(&supplied, true, false);
        assert_eq!(same.len(), 6);

        let cross = filter_headers_for_origin(&supplied, false, false);
        assert_eq!(cross.len(), 2);
        assert!(cross.iter().any(|(k, _)| k.eq_ignore_ascii_case("Accept-Language")));
        assert!(cross.iter().any(|(k, _)| k.eq_ignore_ascii_case("Cache-Control")));
        assert!(!cross.iter().any(|(k, _)| k.eq_ignore_ascii_case("Authorization")));
        assert!(!cross.iter().any(|(k, _)| k.eq_ignore_ascii_case("Cookie")));
        assert!(!cross.iter().any(|(k, _)| k.eq_ignore_ascii_case("X-Api-Key")));
        assert!(!cross.iter().any(|(k, _)| k.eq_ignore_ascii_case("X-Custom-Token")));
    }
}
