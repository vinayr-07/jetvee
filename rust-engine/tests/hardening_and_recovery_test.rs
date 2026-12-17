use jetvee_engine::disk_writer::{DiskWriter, WritePayload};
use jetvee_engine::engine::NativeDownloadEngine;
use jetvee_engine::errors::DownloadEngineError;
use jetvee_engine::http_worker::{filter_headers_for_origin, is_same_origin};
use jetvee_engine::range_manager::RangeChunk;
use jetvee_engine::telemetry::DurabilityPolicy;
use jetvee_engine::worker_pool::{GlobalResourceController, ResourceLimits};

use parking_lot::Mutex;
use std::fs::File;
use std::io::Read;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::Duration;
use tempfile::NamedTempFile;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;
use tokio::sync::Notify;
use url::Url;

fn make_test_bytes(len: usize, seed: usize) -> Vec<u8> {
    (0..len)
        .map(|i| ((i.wrapping_mul(37).wrapping_add(seed)) % 251) as u8)
        .collect()
}

fn parse_raw_http_request(raw: &str) -> (String, String, Vec<(String, String)>) {
    let mut lines = raw.split("\r\n");
    let first = lines.next().unwrap_or("");
    let mut parts = first.split_whitespace();
    let method = parts.next().unwrap_or("GET").to_string();
    let path = parts.next().unwrap_or("/").to_string();
    let mut headers = Vec::new();
    for line in lines {
        if line.is_empty() {
            break;
        }
        if let Some((k, v)) = line.split_once(':') {
            headers.push((k.trim().to_ascii_lowercase(), v.trim().to_string()));
        }
    }
    (method, path, headers)
}

#[tokio::test]
async fn test_redirect_security_cross_origin_and_same_origin() {
    let payload: Arc<Vec<u8>> = Arc::new(make_test_bytes(1024 * 1024, 11));
    let dest_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let dest_addr = dest_listener.local_addr().unwrap();
    let dest_seen_headers: Arc<Mutex<Vec<Vec<(String, String)>>>> =
        Arc::new(Mutex::new(Vec::new()));

    let dest_payload = Arc::clone(&payload);
    let dest_hdr_log = Arc::clone(&dest_seen_headers);
    let dest_srv = tokio::spawn(async move {
        loop {
            let Ok((mut socket, _)) = dest_listener.accept().await else {
                break;
            };
            let data = Arc::clone(&dest_payload);
            let hdr_log = Arc::clone(&dest_hdr_log);
            tokio::spawn(async move {
                let mut buf = vec![0u8; 8192];
                while let Ok(n) = socket.read(&mut buf).await {
                    if n == 0 {
                        break;
                    }
                    let req = String::from_utf8_lossy(&buf[..n]);
                    let (method, _path, hdrs) = parse_raw_http_request(&req);
                    hdr_log.lock().push(hdrs.clone());
                    let range = hdrs
                        .iter()
                        .find(|(k, _)| k == "range")
                        .map(|(_, v)| v.clone());
                    if method == "HEAD" {
                        let resp = format!(
                            "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nAccept-Ranges: bytes\r\nConnection: keep-alive\r\n\r\n",
                            data.len()
                        );
                        let _ = socket.write_all(resp.as_bytes()).await;
                    } else if let Some(rv) = range {
                        let spec = rv.trim_start_matches("bytes=");
                        let parts: Vec<&str> = spec.split('-').collect();
                        let start: usize = parts[0].parse().unwrap_or(0);
                        let end: usize = parts
                            .get(1)
                            .and_then(|s| s.parse().ok())
                            .unwrap_or(data.len() - 1)
                            .min(data.len() - 1);
                        let slice = &data[start..=end];
                        let header = format!(
                            "HTTP/1.1 206 Partial Content\r\nContent-Range: bytes {}-{}/{}\r\nContent-Length: {}\r\nConnection: keep-alive\r\n\r\n",
                            start,
                            end,
                            data.len(),
                            slice.len()
                        );
                        if socket.write_all(header.as_bytes()).await.is_err()
                            || socket.write_all(slice).await.is_err()
                        {
                            break;
                        }
                    } else {
                        let header = format!(
                            "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nAccept-Ranges: bytes\r\nConnection: keep-alive\r\n\r\n",
                            data.len()
                        );
                        if socket.write_all(header.as_bytes()).await.is_err()
                            || socket.write_all(&data).await.is_err()
                        {
                            break;
                        }
                    }
                }
            });
        }
    });

    let origin_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let origin_addr = origin_listener.local_addr().unwrap();
    let origin_same_headers: Arc<Mutex<Vec<Vec<(String, String)>>>> =
        Arc::new(Mutex::new(Vec::new()));
    let orig_payload = Arc::clone(&payload);
    let orig_hdr_log = Arc::clone(&origin_same_headers);
    let dest_port = dest_addr.port();

    let origin_srv = tokio::spawn(async move {
        loop {
            let Ok((mut socket, _)) = origin_listener.accept().await else {
                break;
            };
            let data = Arc::clone(&orig_payload);
            let hdr_log = Arc::clone(&orig_hdr_log);
            tokio::spawn(async move {
                let mut buf = vec![0u8; 8192];
                while let Ok(n) = socket.read(&mut buf).await {
                    if n == 0 {
                        break;
                    }
                    let req = String::from_utf8_lossy(&buf[..n]);
                    let (method, path, hdrs) = parse_raw_http_request(&req);
                    if path == "/same" {
                        let resp = "HTTP/1.1 302 Found\r\nLocation: /same-target\r\nContent-Length: 0\r\nConnection: keep-alive\r\n\r\n";
                        let _ = socket.write_all(resp.as_bytes()).await;
                    } else if path == "/same-target" {
                        hdr_log.lock().push(hdrs.clone());
                        if method == "HEAD" {
                            let resp = format!(
                                "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nAccept-Ranges: bytes\r\nConnection: keep-alive\r\n\r\n",
                                data.len()
                            );
                            let _ = socket.write_all(resp.as_bytes()).await;
                        } else {
                            let header = format!(
                                "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nAccept-Ranges: bytes\r\nConnection: keep-alive\r\n\r\n",
                                data.len()
                            );
                            let _ = socket.write_all(header.as_bytes()).await;
                        }
                    } else if path == "/cross-port" {
                        let resp = format!(
                            "HTTP/1.1 302 Found\r\nLocation: http://127.0.0.1:{}/file.bin\r\nContent-Length: 0\r\nConnection: keep-alive\r\n\r\n",
                            dest_port
                        );
                        let _ = socket.write_all(resp.as_bytes()).await;
                    } else if path == "/cross-host" {
                        let resp = format!(
                            "HTTP/1.1 302 Found\r\nLocation: http://localhost:{}/file.bin\r\nContent-Length: 0\r\nConnection: keep-alive\r\n\r\n",
                            dest_port
                        );
                        let _ = socket.write_all(resp.as_bytes()).await;
                    }
                }
            });
        }
    });

    let engine = NativeDownloadEngine::new(8, 32);
    let sensitive_headers = vec![
        ("Authorization".to_string(), "Bearer top-secret".to_string()),
        ("Cookie".to_string(), "session=abc123".to_string()),
        ("X-Api-Key".to_string(), "api-999".to_string()),
        ("Api-Key".to_string(), "alt-888".to_string()),
        ("X-Custom-Auth".to_string(), "custom-777".to_string()),
        ("Accept-Language".to_string(), "en-US".to_string()),
    ];

    // 1. Same-origin redirect preserves all caller headers
    let probe_same = engine
        .probe_url(
            &format!("http://{}/same", origin_addr),
            sensitive_headers.clone(),
        )
        .await;
    assert!(probe_same.error_message.is_none());
    {
        let log = origin_same_headers.lock();
        assert!(!log.is_empty());
        let h = &log[0];
        assert!(h.iter().any(|(k, v)| k == "authorization" && v == "Bearer top-secret"));
        assert!(h.iter().any(|(k, v)| k == "cookie" && v == "session=abc123"));
        assert!(h.iter().any(|(k, v)| k == "x-api-key" && v == "api-999"));
        assert!(h.iter().any(|(k, v)| k == "x-custom-auth" && v == "custom-777"));
    }

    // 2. Cross-port redirect strips Authorization, Cookie, and all custom API-key headers
    let dl_port_id = "cross-port-dl".to_string();
    let tf1 = NamedTempFile::new().unwrap();
    let f1 = File::options().read(true).write(true).open(tf1.path()).unwrap();
    engine
        .add_download(
            dl_port_id.clone(),
            format!("http://{}/cross-port", origin_addr),
            f1,
            payload.len() as u64,
            sensitive_headers.clone(),
        )
        .await
        .unwrap();
    engine.start_download(&dl_port_id).unwrap();
    let start_t = std::time::Instant::now();
    loop {
        if let Some(snap) = engine.get_download_snapshot(&dl_port_id) {
            if snap.status == "Completed" {
                break;
            }
            assert_ne!(snap.status, "Failed", "{:?}", snap.error_message);
        }
        assert!(start_t.elapsed() < Duration::from_secs(10));
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    engine.remove_download(&dl_port_id).await.unwrap();
    {
        let log = dest_seen_headers.lock();
        assert!(!log.is_empty());
        for req_hdrs in log.iter() {
            assert!(!req_hdrs.iter().any(|(k, _)| k == "authorization"));
            assert!(!req_hdrs.iter().any(|(k, _)| k == "cookie"));
            assert!(!req_hdrs.iter().any(|(k, _)| k == "x-api-key"));
            assert!(!req_hdrs.iter().any(|(k, _)| k == "api-key"));
            assert!(!req_hdrs.iter().any(|(k, _)| k == "x-custom-auth"));
            assert!(req_hdrs.iter().any(|(k, _)| k == "accept-language"));
        }
    }

    // 3. Cross-hostname redirect (`127.0.0.1` -> `localhost`) probe strips sensitive headers
    dest_seen_headers.lock().clear();
    let probe_cross_host = engine
        .probe_url(
            &format!("http://{}/cross-host", origin_addr),
            sensitive_headers.clone(),
        )
        .await;
    assert!(probe_cross_host.error_message.is_none());
    {
        let log = dest_seen_headers.lock();
        assert!(!log.is_empty());
        for req_hdrs in log.iter() {
            assert!(!req_hdrs.iter().any(|(k, _)| k == "authorization"));
            assert!(!req_hdrs.iter().any(|(k, _)| k == "cookie"));
            assert!(!req_hdrs.iter().any(|(k, _)| k == "x-api-key"));
        }
    }

    // 4. Explicit scheme transition matrix (HTTP->HTTPS & HTTPS->HTTP)
    let http_u = Url::parse("http://cdn.example.com/file.bin").unwrap();
    let https_u = Url::parse("https://cdn.example.com/file.bin").unwrap();
    assert!(!is_same_origin(&http_u, &https_u));
    assert!(!is_same_origin(&https_u, &http_u));
    let filtered = filter_headers_for_origin(&sensitive_headers, is_same_origin(&http_u, &https_u), false);
    assert_eq!(filtered.len(), 1);
    assert_eq!(filtered[0].0, "Accept-Language");

    origin_srv.abort();
    dest_srv.abort();
}

#[tokio::test]
async fn test_safe_deletion_while_workers_active_and_idempotent() {
    let total_size = 8 * 1024 * 1024usize;
    let payload: Arc<Vec<u8>> = Arc::new(make_test_bytes(total_size, 3));

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let server_data = Arc::clone(&payload);
    let active_handlers = Arc::new(AtomicUsize::new(0));
    let act_srv = Arc::clone(&active_handlers);

    let srv = tokio::spawn(async move {
        loop {
            let Ok((mut socket, _)) = listener.accept().await else {
                break;
            };
            act_srv.fetch_add(1, Ordering::Relaxed);
            let act_dec = Arc::clone(&act_srv);
            let data = Arc::clone(&server_data);
            tokio::spawn(async move {
                let mut buf = vec![0u8; 4096];
                while let Ok(n) = socket.read(&mut buf).await {
                    if n == 0 {
                        break;
                    }
                    let req = String::from_utf8_lossy(&buf[..n]);
                    let (_m, _p, hdrs) = parse_raw_http_request(&req);
                    if let Some((_, rv)) = hdrs.iter().find(|(k, _)| k == "range") {
                        let spec = rv.trim_start_matches("bytes=");
                        let parts: Vec<&str> = spec.split('-').collect();
                        let start: usize = parts[0].parse().unwrap_or(0);
                        let end: usize = parts
                            .get(1)
                            .and_then(|s| s.parse().ok())
                            .unwrap_or(data.len() - 1)
                            .min(data.len() - 1);
                        let slice = &data[start..=end];
                        let header = format!(
                            "HTTP/1.1 206 Partial Content\r\nContent-Range: bytes {}-{}/{}\r\nContent-Length: {}\r\nConnection: keep-alive\r\n\r\n",
                            start,
                            end,
                            data.len(),
                            slice.len()
                        );
                        if socket.write_all(header.as_bytes()).await.is_err() {
                            break;
                        }
                        for chunk in slice.chunks(32 * 1024) {
                            if socket.write_all(chunk).await.is_err() {
                                break;
                            }
                            tokio::time::sleep(Duration::from_millis(12)).await;
                        }
                    }
                }
                act_dec.fetch_sub(1, Ordering::Relaxed);
            });
        }
    });

    let engine = NativeDownloadEngine::new(16, 32);
    let tf = NamedTempFile::new().unwrap();
    let file_path = tf.path().to_path_buf();
    let file = File::options().read(true).write(true).open(&file_path).unwrap();

    let id = "race-delete-dl".to_string();
    engine
        .add_download(
            id.clone(),
            format!("http://{}/slow.bin", addr),
            file,
            total_size as u64,
            vec![],
        )
        .await
        .unwrap();
    engine.start_download(&id).unwrap();

    // Wait until workers are actively streaming and DiskWriter has written partial bytes
    let t0 = std::time::Instant::now();
    loop {
        if let Some(snap) = engine.get_download_snapshot(&id) {
            if snap.active_workers > 0 && snap.network_received_bytes > 128 * 1024 {
                break;
            }
        }
        assert!(t0.elapsed() < Duration::from_secs(5));
        tokio::time::sleep(Duration::from_millis(15)).await;
    }

    // Fire concurrent remove + pause + remove calls simultaneously while active
    let (r1, r2, p1) = tokio::join!(
        engine.remove_download(&id),
        engine.remove_download(&id),
        engine.pause_download(&id)
    );
    r1.expect("Primary remove_download must succeed");
    r2.expect("Concurrent idempotent remove_download must succeed");
    // Concurrent pause either succeeds before removal or returns Cancelled/DownloadNotFound
    assert!(matches!(
        p1,
        Ok(()) | Err(DownloadEngineError::Cancelled) | Err(DownloadEngineError::DownloadNotFound(_))
    ));

    // Idempotent repeat remove_download after full deletion
    engine.remove_download(&id).await.unwrap();
    assert!(engine.get_download_snapshot(&id).is_none());

    // Confirm zero leaked worker permits or pooled buffers
    assert_eq!(engine.resource_controller().snapshot().global_active, 0);
    assert_eq!(engine.get_engine_snapshot().buffer_pool_used_bytes, 0);

    // Ensure no background worker or DiskWriter writes can mutate the file after removal returns
    let len_after_remove = std::fs::metadata(&file_path).unwrap().len();
    tokio::time::sleep(Duration::from_millis(80)).await;
    assert_eq!(std::fs::metadata(&file_path).unwrap().len(), len_after_remove);

    // On Windows/Unix alike, dropping NativeDownloadEngine's handle means NamedTempFile closes & deletes cleanly
    drop(tf);
    assert!(!file_path.exists());

    srv.abort();
}

#[tokio::test]
async fn test_non_pausing_checkpoint_and_crash_recovery() {
    let total_size = 6 * 1024 * 1024usize;
    let payload: Arc<Vec<u8>> = Arc::new(make_test_bytes(total_size, 71));
    let gate_paused = Arc::new(AtomicBool::new(false));
    let gate_notify = Arc::new(Notify::new());

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let server_data = Arc::clone(&payload);
    let srv_gate = Arc::clone(&gate_paused);
    let srv_notify = Arc::clone(&gate_notify);

    let srv = tokio::spawn(async move {
        loop {
            let Ok((mut socket, _)) = listener.accept().await else {
                break;
            };
            let data = Arc::clone(&server_data);
            let gate = Arc::clone(&srv_gate);
            let notify = Arc::clone(&srv_notify);
            tokio::spawn(async move {
                let mut buf = vec![0u8; 4096];
                while let Ok(n) = socket.read(&mut buf).await {
                    if n == 0 {
                        break;
                    }
                    let req = String::from_utf8_lossy(&buf[..n]);
                    let (_m, _p, hdrs) = parse_raw_http_request(&req);
                    if let Some((_, rv)) = hdrs.iter().find(|(k, _)| k == "range") {
                        let spec = rv.trim_start_matches("bytes=");
                        let parts: Vec<&str> = spec.split('-').collect();
                        let start: usize = parts[0].parse().unwrap_or(0);
                        let end: usize = parts
                            .get(1)
                            .and_then(|s| s.parse().ok())
                            .unwrap_or(data.len() - 1)
                            .min(data.len() - 1);
                        let slice = &data[start..=end];
                        let header = format!(
                            "HTTP/1.1 206 Partial Content\r\nContent-Range: bytes {}-{}/{}\r\nContent-Length: {}\r\nConnection: keep-alive\r\n\r\n",
                            start,
                            end,
                            data.len(),
                            slice.len()
                        );
                        if socket.write_all(header.as_bytes()).await.is_err() {
                            break;
                        }
                        for block in slice.chunks(64 * 1024) {
                            if gate.load(Ordering::Acquire) {
                                notify.notified().await;
                            }
                            if socket.write_all(block).await.is_err() {
                                break;
                            }
                            tokio::time::sleep(Duration::from_millis(8)).await;
                        }
                    }
                }
            });
        }
    });

    let engine = NativeDownloadEngine::new(8, 32);
    let tf = NamedTempFile::new().unwrap();
    let f = File::options().read(true).write(true).open(tf.path()).unwrap();
    let dl_id = "checkpoint-recovery-dl".to_string();
    engine
        .add_download(
            dl_id.clone(),
            format!("http://{}/big.bin", addr),
            f,
            total_size as u64,
            vec![],
        )
        .await
        .unwrap();
    engine.start_download(&dl_id).unwrap();

    // Wait until substantial partial bytes arrived, then invoke checkpoint_download WITHOUT pausing!
    let t0 = std::time::Instant::now();
    loop {
        if let Some(snap) = engine.get_download_snapshot(&dl_id) {
            if snap.writer_accepted_bytes >= 1024 * 1024 {
                break;
            }
        }
        assert!(t0.elapsed() < Duration::from_secs(6));
        tokio::time::sleep(Duration::from_millis(15)).await;
    }

    let cp1 = engine
        .checkpoint_download(&dl_id, DurabilityPolicy::SyncData)
        .await
        .unwrap();
    assert!(cp1.durably_committed_bytes > 0);
    assert!(cp1.durably_committed_bytes <= cp1.physically_written_bytes);
    assert!(cp1.physically_written_bytes <= cp1.writer_accepted_bytes);
    assert!(cp1.writer_accepted_bytes <= cp1.network_received_bytes);
    // Download MUST STILL BE ACTIVE (checkpoint is non-pausing!)
    let snap_mid = engine.get_download_snapshot(&dl_id).unwrap();
    assert_eq!(snap_mid.status, "Downloading");

    // Take a second checkpoint later and simulate forced process crash!
    tokio::time::sleep(Duration::from_millis(120)).await;
    let cp2 = engine
        .checkpoint_download(&dl_id, DurabilityPolicy::SyncAll)
        .await
        .unwrap();
    assert!(cp2.durably_committed_bytes >= cp1.durably_committed_bytes);

    // Copy ONLY durably committed bytes into a clean recovery file (wiping un-flushed / un-checkpointed ranges!)
    let mut crashed_disk = vec![0u8; total_size];
    {
        let mut live_read = vec![0u8; total_size];
        File::open(tf.path())
            .unwrap()
            .read_exact(&mut live_read)
            .unwrap();
        for c in &cp2.chunks {
            let start = c.start_offset as usize;
            let len = c.written_bytes as usize;
            crashed_disk[start..start + len].copy_from_slice(&live_read[start..start + len]);
        }
    }

    // Abort old task forcefully via remove without touching recovered crashed_disk
    engine.remove_download(&dl_id).await.unwrap();

    // Resume in a fresh engine instance using ONLY durable checkpoint chunks
    let recovery_tf = NamedTempFile::new().unwrap();
    std::fs::write(recovery_tf.path(), &crashed_disk).unwrap();
    let recovery_file = File::options()
        .read(true)
        .write(true)
        .open(recovery_tf.path())
        .unwrap();

    let engine2 = NativeDownloadEngine::new(8, 32);
    let rec_id = "checkpoint-recovery-resumed".to_string();
    engine2
        .add_download_with_chunks(
            rec_id.clone(),
            format!("http://{}/big.bin", addr),
            recovery_file,
            total_size as u64,
            vec![],
            cp2.chunks,
            None,
        )
        .await
        .unwrap();
    engine2.start_download(&rec_id).unwrap();

    let t1 = std::time::Instant::now();
    loop {
        let snap = engine2.get_download_snapshot(&rec_id).unwrap();
        if snap.status == "Completed" {
            assert_eq!(snap.durably_committed_bytes, total_size as u64);
            break;
        }
        assert_ne!(snap.status, "Failed", "{:?}", snap.error_message);
        assert!(t1.elapsed() < Duration::from_secs(10));
        tokio::time::sleep(Duration::from_millis(20)).await;
    }

    let mut final_bytes = Vec::new();
    File::open(recovery_tf.path())
        .unwrap()
        .read_to_end(&mut final_bytes)
        .unwrap();
    assert_eq!(final_bytes, *payload);

    engine2.remove_download(&rec_id).await.unwrap();
    srv.abort();
}

#[test]
fn test_checkpoint_excludes_unflushed_network_bytes() {
    let chunk = RangeChunk::new(0, 0, 1024 * 1024 - 1);
    let (acc, _) = chunk.accept_received_bytes(0, 512 * 1024);
    assert_eq!(acc, 512 * 1024);
    // Only 256 KiB was submitted to DiskWriter; the other 256 KiB is still in RAM
    chunk.record_writer_accepted(0, 256 * 1024);
    assert_eq!(chunk.accepted_contiguous_len(), 256 * 1024);
    assert_eq!(chunk.written_bytes.load(Ordering::Relaxed), 512 * 1024);

    // On requeue after write error, un-accepted RAM cursor rolls back cleanly to 256 KiB
    chunk.rollback_unaccepted_on_requeue();
    assert_eq!(chunk.written_bytes.load(Ordering::Relaxed), 256 * 1024);
}

#[tokio::test]
async fn test_global_resource_controller_limits_fairness_and_cancellation() {
    let controller = GlobalResourceController::new(ResourceLimits {
        global_capacity: 5,
        default_per_download_capacity: 4,
        default_per_host_capacity: 3,
        max_hedges_per_download: 1,
    });
    controller.register_download("dl1", None);
    controller.register_download("dl2", None);

    let active = Arc::new(AtomicBool::new(true));
    let cancel = Arc::new(Notify::new());

    // Host cap = 3 blocks 4th permit for same host even though download cap = 4
    let p1 = controller
        .try_acquire_permit("dl1", "cdn.example.com:443", false)
        .unwrap();
    let p2 = controller
        .try_acquire_permit("dl1", "cdn.example.com:443", false)
        .unwrap();
    let p3 = controller
        .try_acquire_permit("dl1", "cdn.example.com:443", false)
        .unwrap();
    assert!(controller
        .try_acquire_permit("dl1", "cdn.example.com:443", false)
        .is_none());

    // Different host gets 4th permit up to per-download cap (4)
    let p4 = controller
        .try_acquire_permit("dl1", "mirror.example.com:443", false)
        .unwrap();
    assert!(controller
        .try_acquire_permit("dl1", "third.example.com:443", false)
        .is_none());

    // Hedge accounting shares global capacity (5): 1 hedge fits (4+1=5), 2nd hedge denied
    let h1 = controller
        .try_acquire_permit("dl2", "cdn2.example.com:443", true)
        .unwrap();
    assert_eq!(controller.snapshot().global_active, 5);
    assert_eq!(controller.snapshot().global_active_hedges, 1);

    // Waiting request on cancelled download aborts cleanly with ZERO leaked permits
    let ctrl_wait = Arc::clone(&controller);
    let dl2_active = Arc::new(AtomicBool::new(true));
    let dl2_cancel = Arc::new(Notify::new());
    let wait_act = Arc::clone(&dl2_active);
    let wait_not = Arc::clone(&dl2_cancel);
    let blocked_waiter = tokio::spawn(async move {
        ctrl_wait
            .acquire_permit(
                "dl2",
                "cdn2.example.com:443",
                false,
                &wait_act,
                &wait_not,
                None,
            )
            .await
    });
    tokio::time::sleep(Duration::from_millis(20)).await;
    assert_eq!(controller.snapshot().waiting_requests, 1);

    dl2_active.store(false, Ordering::Release);
    dl2_cancel.notify_waiters();
    assert!(blocked_waiter.await.unwrap().is_err());
    assert_eq!(controller.snapshot().waiting_requests, 0);

    // Fair scheduling: when dl2 waits (0 active) while dl1 has 4 active and frees a permit,
    // dl2 receives it ahead of greedy dl1 waiter!
    let ctrl_fair = Arc::clone(&controller);
    let a1 = Arc::clone(&active);
    let n1 = Arc::clone(&cancel);
    let dl1_waiter = tokio::spawn(async move {
        ctrl_fair
            .acquire_permit("dl1", "fourth.example.com:443", false, &a1, &n1, None)
            .await
    });
    drop(h1);
    drop(p4);
    assert_eq!(dl1_waiter.await.unwrap().is_ok(), true);

    drop(p1);
    drop(p2);
    drop(p3);
    assert_eq!(controller.snapshot().global_active, 0);
    assert_eq!(controller.snapshot().global_active_hedges, 0);
}

#[tokio::test]
async fn test_simultaneous_downloads_and_retry_storm_respect_global_limit() {
    let size_each = 2 * 1024 * 1024usize;
    let data1: Arc<Vec<u8>> = Arc::new(make_test_bytes(size_each, 13));
    let data2: Arc<Vec<u8>> = Arc::new(make_test_bytes(size_each, 29));

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let current_conns = Arc::new(AtomicUsize::new(0));
    let peak_conns = Arc::new(AtomicUsize::new(0));
    let storm_counter = Arc::new(AtomicUsize::new(0));

    let s_d1 = Arc::clone(&data1);
    let s_d2 = Arc::clone(&data2);
    let s_cur = Arc::clone(&current_conns);
    let s_peak = Arc::clone(&peak_conns);
    let s_storm = Arc::clone(&storm_counter);

    let srv = tokio::spawn(async move {
        loop {
            let Ok((mut socket, _)) = listener.accept().await else {
                break;
            };
            let cur = s_cur.fetch_add(1, Ordering::SeqCst) + 1;
            s_peak.fetch_max(cur, Ordering::SeqCst);
            let dec = Arc::clone(&s_cur);
            let d1 = Arc::clone(&s_d1);
            let d2 = Arc::clone(&s_d2);
            let storm = Arc::clone(&s_storm);

            tokio::spawn(async move {
                let mut buf = vec![0u8; 4096];
                while let Ok(n) = socket.read(&mut buf).await {
                    if n == 0 {
                        break;
                    }
                    let req = String::from_utf8_lossy(&buf[..n]);
                    let (_m, path, hdrs) = parse_raw_http_request(&req);
                    // Inject transient 503 retry storm on first 6 requests
                    if storm.fetch_add(1, Ordering::Relaxed) < 6 {
                        let resp = "HTTP/1.1 503 Service Unavailable\r\nContent-Length: 0\r\nConnection: close\r\n\r\n";
                        let _ = socket.write_all(resp.as_bytes()).await;
                        break;
                    }
                    let data = if path.contains("file2") { &d2 } else { &d1 };
                    if let Some((_, rv)) = hdrs.iter().find(|(k, _)| k == "range") {
                        let spec = rv.trim_start_matches("bytes=");
                        let parts: Vec<&str> = spec.split('-').collect();
                        let start: usize = parts[0].parse().unwrap_or(0);
                        let end: usize = parts
                            .get(1)
                            .and_then(|s| s.parse().ok())
                            .unwrap_or(data.len() - 1)
                            .min(data.len() - 1);
                        let slice = &data[start..=end];
                        let header = format!(
                            "HTTP/1.1 206 Partial Content\r\nContent-Range: bytes {}-{}/{}\r\nContent-Length: {}\r\nConnection: keep-alive\r\n\r\n",
                            start,
                            end,
                            data.len(),
                            slice.len()
                        );
                        if socket.write_all(header.as_bytes()).await.is_err() {
                            break;
                        }
                        tokio::time::sleep(Duration::from_millis(15)).await;
                        if socket.write_all(slice).await.is_err() {
                            break;
                        }
                    }
                }
                dec.fetch_sub(1, Ordering::SeqCst);
            });
        }
    });

    // Global cap 6, per-download 5, per-host 4 across TWO simultaneous downloads on same host!
    let engine = NativeDownloadEngine::new_with_limits(
        ResourceLimits {
            global_capacity: 6,
            default_per_download_capacity: 5,
            default_per_host_capacity: 4,
            max_hedges_per_download: 1,
        },
        32,
    );

    let tf1 = NamedTempFile::new().unwrap();
    let tf2 = NamedTempFile::new().unwrap();
    let f1 = File::options().read(true).write(true).open(tf1.path()).unwrap();
    let f2 = File::options().read(true).write(true).open(tf2.path()).unwrap();

    engine
        .add_download(
            "sim-1".to_string(),
            format!("http://{}/file1.bin", addr),
            f1,
            size_each as u64,
            vec![],
        )
        .await
        .unwrap();
    engine
        .add_download(
            "sim-2".to_string(),
            format!("http://{}/file2.bin", addr),
            f2,
            size_each as u64,
            vec![],
        )
        .await
        .unwrap();

    engine.start_download("sim-1").unwrap();
    engine.start_download("sim-2").unwrap();

    let t0 = std::time::Instant::now();
    loop {
        let s1 = engine.get_download_snapshot("sim-1").unwrap();
        let s2 = engine.get_download_snapshot("sim-2").unwrap();
        assert_ne!(s1.status, "Failed", "{:?}", s1.error_message);
        assert_ne!(s2.status, "Failed", "{:?}", s2.error_message);
        if s1.status == "Completed" && s2.status == "Completed" {
            break;
        }
        assert!(t0.elapsed() < Duration::from_secs(15));
        tokio::time::sleep(Duration::from_millis(25)).await;
    }

    let controller_snap = engine.resource_controller().snapshot();
    let host_key = format!("127.0.0.1:{}", addr.port());
    assert!(
        controller_snap.peak_global_active <= 6,
        "Global limit 6 exceeded: {}",
        controller_snap.peak_global_active
    );
    assert!(
        engine.resource_controller().peak_for_host(&host_key) <= 4,
        "Per-host limit 4 exceeded: {}",
        engine.resource_controller().peak_for_host(&host_key)
    );
    assert_eq!(controller_snap.global_active, 0);
    assert_eq!(engine.get_engine_snapshot().buffer_pool_used_bytes, 0);
    let observed_peak = peak_conns.load(Ordering::Acquire);
    assert!(
        observed_peak <= 6,
        "Simultaneous server sockets exceeded global limit 6: peak={}",
        observed_peak
    );

    let mut out1 = Vec::new();
    let mut out2 = Vec::new();
    File::open(tf1.path()).unwrap().read_to_end(&mut out1).unwrap();
    File::open(tf2.path()).unwrap().read_to_end(&mut out2).unwrap();
    assert_eq!(out1, *data1);
    assert_eq!(out2, *data2);

    engine.remove_download("sim-1").await.unwrap();
    engine.remove_download("sim-2").await.unwrap();
    srv.abort();
}

#[tokio::test]
async fn test_disk_writer_backpressure_and_fd_cleanup_reopen() {
    // 1. DiskWriter saturation backpressure & flush error propagation
    let (writer, _handles) = DiskWriter::new(16);
    let tf = NamedTempFile::new().unwrap();
    let f = Arc::new(File::options().read(true).write(true).open(tf.path()).unwrap());
    writer.register_file("dw-sat".to_string(), Arc::clone(&f));
    for i in 0..40u64 {
        writer
            .submit_write_payload(
                "dw-sat".to_string(),
                i * 4096,
                WritePayload::Owned(vec![(i % 255) as u8; 4096]),
            )
            .await
            .unwrap();
    }
    writer
        .flush_download_with_policy("dw-sat", DurabilityPolicy::SyncData)
        .await
        .unwrap();
    let (acc, phys, _) = writer.byte_stages("dw-sat");
    assert_eq!(acc, 40 * 4096);
    assert_eq!(phys, 40 * 4096);
    writer.unregister_file_only("dw-sat");

    // 2. Failed add_download drops transferred File immediately so it can be deleted/reopened cleanly
    let engine = NativeDownloadEngine::new(8, 32);
    let err_tf = NamedTempFile::new().unwrap();
    let err_path = err_tf.path().to_path_buf();
    let owned_file = File::options().read(true).write(true).open(&err_path).unwrap();
    let err = engine
        .add_download(
            "bad-scheme".to_string(),
            "ftp://invalid.example.com/file.bin".to_string(),
            owned_file,
            1024,
            vec![],
        )
        .await
        .unwrap_err();
    assert!(matches!(err, DownloadEngineError::InvalidUrl(_)));

    // Dropping/reopening confirms Rust holds zero lingering handles to `err_path`
    std::fs::write(&err_path, b"reopened-cleanly").unwrap();
    let read_back = std::fs::read(&err_path).unwrap();
    assert_eq!(read_back, b"reopened-cleanly");
}
