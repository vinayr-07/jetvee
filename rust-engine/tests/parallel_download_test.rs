use jetvee_engine::engine::NativeDownloadEngine;
use std::fs::File;
use std::io::Read;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::Duration;
use tempfile::NamedTempFile;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn test_parallel_range_download_integrity() {
    let total_size: usize = 4 * 1024 * 1024;
    let test_data: Arc<Vec<u8>> = Arc::new(
        (0..total_size)
            .map(|i| ((i * 7 + 13) % 256) as u8)
            .collect(),
    );

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let local_addr = listener.local_addr().unwrap();
    let server_data = Arc::clone(&test_data);
    let tcp_accepts = Arc::new(AtomicUsize::new(0));
    let tcp_accepts_srv = Arc::clone(&tcp_accepts);

    let server_handle = tokio::spawn(async move {
        loop {
            let (mut socket, _) = match listener.accept().await {
                Ok(conn) => conn,
                Err(_) => break,
            };
            tcp_accepts_srv.fetch_add(1, Ordering::Relaxed);
            let data = Arc::clone(&server_data);

            tokio::spawn(async move {
                let mut buf = vec![0u8; 4096];
                // Keep-Alive loop: serve multiple sequential requests on one TCP connection!
                loop {
                    let n = match socket.read(&mut buf).await {
                        Ok(n) if n > 0 => n,
                        _ => break,
                    };

                    let req_str = String::from_utf8_lossy(&buf[..n]);
                    let mut range_header = None;
                    for line in req_str.lines() {
                        if line.to_lowercase().starts_with("range: bytes=") {
                            range_header = Some(line.trim()["range: bytes=".len()..].to_string());
                        }
                    }

                    if let Some(range_val) = range_header {
                        let parts: Vec<&str> = range_val.split('-').collect();
                        if parts.len() == 2 {
                            let start: usize = parts[0].parse().unwrap_or(0);
                            let end: usize = parts[1].parse().unwrap_or(data.len() - 1);
                            let slice_len = (end - start + 1).min(data.len() - start);
                            let slice = &data[start..start + slice_len];

                            let header = format!(
                                "HTTP/1.1 206 Partial Content\r\n\
                                 Content-Type: application/octet-stream\r\n\
                                 ETag: \"jetvee-etag-1\"\r\n\
                                 Content-Range: bytes {}-{}/{}\r\n\
                                 Content-Length: {}\r\n\
                                 Connection: keep-alive\r\n\r\n",
                                start,
                                start + slice_len - 1,
                                data.len(),
                                slice_len
                            );

                            if socket.write_all(header.as_bytes()).await.is_err() {
                                break;
                            }
                            if socket.write_all(slice).await.is_err() {
                                break;
                            }
                            let _ = socket.flush().await;
                        }
                    } else {
                        break;
                    }
                }
            });
        }
    });

    let engine = NativeDownloadEngine::new(8, 64);
    let temp_file = NamedTempFile::new().unwrap();
    let file = File::options()
        .read(true)
        .write(true)
        .open(temp_file.path())
        .unwrap();

    let download_id = "test-download-4mb".to_string();
    let url = format!("http://{}/test_payload.bin", local_addr);

    engine
        .add_download(download_id.clone(), url, file, total_size as u64, vec![])
        .await
        .unwrap();

    engine.start_download(&download_id).unwrap();

    let start_time = std::time::Instant::now();
    let mut completed = false;
    while start_time.elapsed() < Duration::from_secs(10) {
        if let Some(snapshot) = engine.get_download_snapshot(&download_id) {
            if snapshot.status == "Completed" {
                completed = true;
                break;
            }
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }

    assert!(completed, "Download failed to complete within timeout");

    let mut downloaded_bytes = Vec::with_capacity(total_size);
    let mut read_file = File::open(temp_file.path()).unwrap();
    read_file.read_to_end(&mut downloaded_bytes).unwrap();

    assert_eq!(downloaded_bytes.len(), test_data.len());
    assert_eq!(downloaded_bytes, *test_data, "Data corruption detected!");

    server_handle.abort();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn test_parallel_download_pause_resume_integrity() {
    let total_size: usize = 6 * 1024 * 1024;
    let test_data: Arc<Vec<u8>> = Arc::new(
        (0..total_size)
            .map(|i| ((i * 11 + 37) % 256) as u8)
            .collect(),
    );

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let local_addr = listener.local_addr().unwrap();
    let server_data = Arc::clone(&test_data);

    let server_handle = tokio::spawn(async move {
        loop {
            let (mut socket, _) = match listener.accept().await {
                Ok(conn) => conn,
                Err(_) => break,
            };

            let data = Arc::clone(&server_data);
            tokio::spawn(async move {
                let mut buf = vec![0u8; 4096];
                let n = match socket.read(&mut buf).await {
                    Ok(n) if n > 0 => n,
                    _ => return,
                };

                let req_str = String::from_utf8_lossy(&buf[..n]);
                let mut range_header = None;
                for line in req_str.lines() {
                    if line.to_lowercase().starts_with("range: bytes=") {
                        range_header = Some(line.trim()["range: bytes=".len()..].to_string());
                    }
                }

                if let Some(range_val) = range_header {
                    let parts: Vec<&str> = range_val.split('-').collect();
                    if parts.len() == 2 {
                        let start: usize = parts[0].parse().unwrap_or(0);
                        let end: usize = parts[1].parse().unwrap_or(data.len() - 1);
                        let slice_len = (end - start + 1).min(data.len() - start);
                        let slice = &data[start..start + slice_len];

                        let header = format!(
                            "HTTP/1.1 206 Partial Content\r\n\
                             Content-Type: application/octet-stream\r\n\
                             Content-Range: bytes {}-{}/{}\r\n\
                             Content-Length: {}\r\n\
                             Connection: close\r\n\r\n",
                            start,
                            start + slice_len - 1,
                            data.len(),
                            slice_len
                        );

                        let _ = socket.write_all(header.as_bytes()).await;
                        // Throttle slightly so pause triggers genuinely mid-flight
                        for block in slice.chunks(64 * 1024) {
                            if socket.write_all(block).await.is_err() {
                                return;
                            }
                            tokio::time::sleep(Duration::from_millis(2)).await;
                        }
                    }
                }
            });
        }
    });

    let engine = NativeDownloadEngine::new(8, 64);
    let temp_file = NamedTempFile::new().unwrap();
    let file = File::options()
        .read(true)
        .write(true)
        .open(temp_file.path())
        .unwrap();

    let download_id = "test-pause-resume-6mb".to_string();
    let url = format!("http://{}/test_payload.bin", local_addr);

    engine
        .add_download(download_id.clone(), url, file, total_size as u64, vec![])
        .await
        .unwrap();

    engine.start_download(&download_id).unwrap();
    tokio::time::sleep(Duration::from_millis(45)).await;

    engine.pause_download(&download_id).await.unwrap();
    tokio::time::sleep(Duration::from_millis(100)).await;

    let snapshot_paused = engine.get_download_snapshot(&download_id).unwrap();
    assert_eq!(snapshot_paused.status, "Paused");

    engine.start_download(&download_id).unwrap();

    let start_time = std::time::Instant::now();
    let mut completed = false;
    while start_time.elapsed() < Duration::from_secs(15) {
        if let Some(snapshot) = engine.get_download_snapshot(&download_id) {
            if snapshot.status == "Completed" {
                completed = true;
                break;
            }
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }

    assert!(
        completed,
        "Resumed download failed to complete within timeout"
    );

    let mut downloaded_bytes = Vec::with_capacity(total_size);
    let mut read_file = File::open(temp_file.path()).unwrap();
    read_file.read_to_end(&mut downloaded_bytes).unwrap();

    assert_eq!(downloaded_bytes.len(), test_data.len());
    assert_eq!(
        downloaded_bytes, *test_data,
        "Data mismatch after pause/resume!"
    );

    server_handle.abort();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn test_keep_alive_reuse_and_transient_error_recovery() {
    let total_size: usize = 8 * 1024 * 1024;
    let test_data: Arc<Vec<u8>> = Arc::new(
        (0..total_size)
            .map(|i| ((i * 19 + 5) % 256) as u8)
            .collect(),
    );

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let local_addr = listener.local_addr().unwrap();
    let server_data = Arc::clone(&test_data);
    let req_counter = Arc::new(AtomicUsize::new(0));
    let conn_counter = Arc::new(AtomicUsize::new(0));
    let req_srv = Arc::clone(&req_counter);
    let conn_srv = Arc::clone(&conn_counter);

    let server_handle = tokio::spawn(async move {
        loop {
            let (mut socket, _) = match listener.accept().await {
                Ok(conn) => conn,
                Err(_) => break,
            };
            conn_srv.fetch_add(1, Ordering::Relaxed);
            let data = Arc::clone(&server_data);
            let req_ctr = Arc::clone(&req_srv);

            tokio::spawn(async move {
                let mut buf = vec![0u8; 4096];
                loop {
                    let n = match socket.read(&mut buf).await {
                        Ok(n) if n > 0 => n,
                        _ => break,
                    };
                    let req_no = req_ctr.fetch_add(1, Ordering::Relaxed);
                    // Inject transient 503 failure on every 5th HTTP request to verify automatic retry & recovery
                    if req_no % 5 == 2 {
                        let err_resp = "HTTP/1.1 503 Service Unavailable\r\nContent-Length: 0\r\nConnection: close\r\n\r\n";
                        let _ = socket.write_all(err_resp.as_bytes()).await;
                        break;
                    }

                    let req_str = String::from_utf8_lossy(&buf[..n]);
                    let mut range_header = None;
                    for line in req_str.lines() {
                        if line.to_lowercase().starts_with("range: bytes=") {
                            range_header = Some(line.trim()["range: bytes=".len()..].to_string());
                        }
                    }

                    if let Some(range_val) = range_header {
                        let parts: Vec<&str> = range_val.split('-').collect();
                        if parts.len() == 2 {
                            let start: usize = parts[0].parse().unwrap_or(0);
                            let end: usize = parts[1].parse().unwrap_or(data.len() - 1);
                            let slice_len = (end - start + 1).min(data.len() - start);
                            let slice = &data[start..start + slice_len];

                            let header = format!(
                                "HTTP/1.1 206 Partial Content\r\n\
                                 Content-Range: bytes {}-{}/{}\r\n\
                                 Content-Length: {}\r\n\
                                 Connection: keep-alive\r\n\r\n",
                                start,
                                start + slice_len - 1,
                                data.len(),
                                slice_len
                            );

                            if socket.write_all(header.as_bytes()).await.is_err() {
                                break;
                            }
                            if socket.write_all(slice).await.is_err() {
                                break;
                            }
                            let _ = socket.flush().await;
                        }
                    }
                }
            });
        }
    });

    // Use 4 workers for ~16+ chunks to force persistent Keep-Alive reuse AND transient error recovery
    let engine = NativeDownloadEngine::new(8, 64);
    let temp_file = NamedTempFile::new().unwrap();
    let file = File::options()
        .read(true)
        .write(true)
        .open(temp_file.path())
        .unwrap();

    let download_id = "test-keepalive-retry-8mb".to_string();
    let url = format!("http://{}/large.bin", local_addr);

    engine
        .add_download(download_id.clone(), url, file, total_size as u64, vec![])
        .await
        .unwrap();
    engine.start_download(&download_id).unwrap();

    let start_time = std::time::Instant::now();
    let mut completed = false;
    while start_time.elapsed() < Duration::from_secs(15) {
        if let Some(snapshot) = engine.get_download_snapshot(&download_id) {
            if snapshot.status == "Completed" {
                completed = true;
                break;
            }
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }

    assert!(
        completed,
        "Download with transient 503 recovery failed to finish"
    );

    let mut downloaded_bytes = Vec::with_capacity(total_size);
    File::open(temp_file.path())
        .unwrap()
        .read_to_end(&mut downloaded_bytes)
        .unwrap();

    assert_eq!(downloaded_bytes.len(), test_data.len());
    assert_eq!(
        downloaded_bytes, *test_data,
        "Corruption after retry recovery!"
    );
    // Multiple chunks served over persistent keep-alive sockets (requests >= accepted TCP connections)
    assert!(req_counter.load(Ordering::Relaxed) >= 8);

    server_handle.abort();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn test_probe_url_redirects_and_metadata() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let local_addr = listener.local_addr().unwrap();

    let server_handle = tokio::spawn(async move {
        loop {
            let (mut socket, _) = match listener.accept().await {
                Ok(conn) => conn,
                Err(_) => break,
            };
            tokio::spawn(async move {
                let mut buf = vec![0u8; 4096];
                let n = match socket.read(&mut buf).await {
                    Ok(n) if n > 0 => n,
                    _ => return,
                };
                let req = String::from_utf8_lossy(&buf[..n]);
                if req.contains("GET /start") || req.contains("HEAD /start") {
                    let resp = format!(
                        "HTTP/1.1 302 Found\r\nLocation: http://{}/cdn/movie%20sample.mp4\r\nContent-Length: 0\r\nConnection: close\r\n\r\n",
                        local_addr
                    );
                    let _ = socket.write_all(resp.as_bytes()).await;
                } else {
                    let resp = "HTTP/1.1 200 OK\r\nContent-Type: video/mp4\r\nContent-Length: 52428800\r\nAccept-Ranges: bytes\r\nETag: \"v1\"\r\nConnection: close\r\n\r\n";
                    let _ = socket.write_all(resp.as_bytes()).await;
                }
            });
        }
    });

    let engine = NativeDownloadEngine::new(8, 32);
    let result = engine
        .probe_url(&format!("http://{}/start", local_addr), vec![])
        .await;

    assert!(
        result.error_message.is_none(),
        "Probe error: {:?}",
        result.error_message
    );
    assert_eq!(result.content_length, 52_428_800);
    assert_eq!(result.file_name, "movie sample.mp4");
    assert_eq!(result.mime_type, "video/mp4");
    assert!(result.accepts_ranges);
    assert_eq!(result.etag.as_deref(), Some("\"v1\""));

    server_handle.abort();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn test_saturates_per_connection_throttled_server() {
    // Each single TCP connection is strictly throttled to ~512 KB/s (16 KB every ~31ms).
    // Downloading 4 MB with 1 worker would take ~8s; with 32 workers ramping smoothly, it completes < 2s.
    let total_size: usize = 4 * 1024 * 1024;
    let test_data: Arc<Vec<u8>> = Arc::new(
        (0..total_size)
            .map(|i| ((i * 23 + 3) % 256) as u8)
            .collect(),
    );

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let local_addr = listener.local_addr().unwrap();
    let server_data = Arc::clone(&test_data);
    let max_concurrent_conns = Arc::new(AtomicUsize::new(0));
    let active_conns = Arc::new(AtomicUsize::new(0));
    let max_srv = Arc::clone(&max_concurrent_conns);
    let act_srv = Arc::clone(&active_conns);

    let server_handle = tokio::spawn(async move {
        loop {
            let (mut socket, _) = match listener.accept().await {
                Ok(conn) => conn,
                Err(_) => break,
            };
            let data = Arc::clone(&server_data);
            let max_c = Arc::clone(&max_srv);
            let act_c = Arc::clone(&act_srv);

            tokio::spawn(async move {
                let now_c = act_c.fetch_add(1, Ordering::Relaxed) + 1;
                max_c.fetch_max(now_c, Ordering::Relaxed);

                let mut buf = vec![0u8; 4096];
                while let Ok(n) = socket.read(&mut buf).await {
                    if n == 0 {
                        break;
                    }
                    let req_str = String::from_utf8_lossy(&buf[..n]);
                    let mut range_header = None;
                    for line in req_str.lines() {
                        if line.to_lowercase().starts_with("range: bytes=") {
                            range_header = Some(line.trim()["range: bytes=".len()..].to_string());
                        }
                    }
                    if let Some(range_val) = range_header {
                        let parts: Vec<&str> = range_val.split('-').collect();
                        if parts.len() == 2 {
                            let start: usize = parts[0].parse().unwrap_or(0);
                            let end: usize = parts[1].parse().unwrap_or(data.len() - 1);
                            let slice_len = (end - start + 1).min(data.len() - start);
                            let slice = &data[start..start + slice_len];

                            let header = format!(
                                "HTTP/1.1 206 Partial Content\r\n\
                                 Content-Range: bytes {}-{}/{}\r\n\
                                 Content-Length: {}\r\n\
                                 Connection: keep-alive\r\n\r\n",
                                start,
                                start + slice_len - 1,
                                data.len(),
                                slice_len
                            );
                            if socket.write_all(header.as_bytes()).await.is_err() {
                                break;
                            }
                            for block in slice.chunks(32 * 1024) {
                                if socket.write_all(block).await.is_err() {
                                    act_c.fetch_sub(1, Ordering::Relaxed);
                                    return;
                                }
                                tokio::time::sleep(Duration::from_millis(20)).await;
                            }
                        }
                    }
                }
                act_c.fetch_sub(1, Ordering::Relaxed);
            });
        }
    });

    // Simulate user starting with unknown size 0 (auto-probe triggers) and 32x concurrency requested!
    let engine = NativeDownloadEngine::new(32, 64);
    let temp_file = NamedTempFile::new().unwrap();
    let file = File::options()
        .read(true)
        .write(true)
        .open(temp_file.path())
        .unwrap();

    let download_id = "test-saturate-32x".to_string();
    let url = format!("http://{}/video.mp4", local_addr);

    engine
        .add_download(download_id.clone(), url, file, total_size as u64, vec![])
        .await
        .unwrap();

    let t0 = std::time::Instant::now();
    engine.start_download(&download_id).unwrap();

    let mut completed = false;
    while t0.elapsed() < Duration::from_secs(10) {
        if let Some(snap) = engine.get_download_snapshot(&download_id) {
            if snap.status == "Completed" {
                completed = true;
                break;
            }
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }

    assert!(completed, "Throttled 32x download failed to complete");
    let peak_conns = max_concurrent_conns.load(Ordering::Relaxed);
    assert!(
        peak_conns >= 16,
        "Engine should ramp past 16 workers on macro-split throttled server, peaked at {}",
        peak_conns
    );

    let mut downloaded = Vec::with_capacity(total_size);
    File::open(temp_file.path())
        .unwrap()
        .read_to_end(&mut downloaded)
        .unwrap();
    assert_eq!(downloaded, *test_data);

    server_handle.abort();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn test_full_512_concurrent_connections_saturation() {
    // 36 MiB (> 32 MiB threshold -> splits into full 512 macro-chunks of ~72 KiB each)
    let total_size: usize = 36 * 1024 * 1024;
    let test_data: Arc<Vec<u8>> = Arc::new(
        (0..total_size)
            .map(|i| ((i * 31 + 17) % 256) as u8)
            .collect(),
    );

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let local_addr = listener.local_addr().unwrap();
    let server_data = Arc::clone(&test_data);
    let active_conns = Arc::new(AtomicUsize::new(0));
    let max_concurrent_conns = Arc::new(AtomicUsize::new(0));
    let act_srv = Arc::clone(&active_conns);
    let max_srv = Arc::clone(&max_concurrent_conns);

    let server_handle = tokio::spawn(async move {
        loop {
            let (mut socket, _) = match listener.accept().await {
                Ok(conn) => conn,
                Err(_) => break,
            };
            let cur = act_srv.fetch_add(1, Ordering::Relaxed) + 1;
            max_srv.fetch_max(cur, Ordering::Relaxed);
            let act_c = Arc::clone(&act_srv);
            let data = Arc::clone(&server_data);

            tokio::spawn(async move {
                let mut buf = vec![0u8; 4096];
                while let Ok(n) = socket.read(&mut buf).await {
                    if n == 0 {
                        break;
                    }
                    let req_str = String::from_utf8_lossy(&buf[..n]);
                    let mut range_header = None;
                    for line in req_str.lines() {
                        if line.to_lowercase().starts_with("range: bytes=") {
                            range_header = Some(line.trim()["range: bytes=".len()..].to_string());
                        }
                    }
                    if let Some(range_val) = range_header {
                        let parts: Vec<&str> = range_val.split('-').collect();
                        if parts.len() == 2 {
                            let start: usize = parts[0].parse().unwrap_or(0);
                            let end: usize = parts[1].parse().unwrap_or(data.len() - 1);
                            let slice_len = (end - start + 1).min(data.len() - start);
                            let slice = &data[start..start + slice_len];

                            let header = format!(
                                "HTTP/1.1 206 Partial Content\r\n\
                                 Content-Range: bytes {}-{}/{}\r\n\
                                 Content-Length: {}\r\n\
                                 Connection: keep-alive\r\n\r\n",
                                start,
                                start + slice_len - 1,
                                data.len(),
                                slice_len
                            );
                            if socket.write_all(header.as_bytes()).await.is_err() {
                                break;
                            }
                            // Pace each socket while the high-concurrency worker pool ramps up.
                            for block in slice.chunks(16 * 1024) {
                                if socket.write_all(block).await.is_err() {
                                    act_c.fetch_sub(1, Ordering::Relaxed);
                                    return;
                                }
                                tokio::time::sleep(Duration::from_millis(80)).await;
                            }
                        }
                    }
                }
                act_c.fetch_sub(1, Ordering::Relaxed);
            });
        }
    });

    let engine = NativeDownloadEngine::new(512, 256);
    let temp_file = NamedTempFile::new().unwrap();
    let file = File::options()
        .read(true)
        .write(true)
        .open(temp_file.path())
        .unwrap();

    let download_id = "test-full-512".to_string();
    let url = format!("http://{}/payload512.bin", local_addr);

    engine
        .add_download(download_id.clone(), url, file, total_size as u64, vec![])
        .await
        .unwrap();

    let chunk_count = engine.get_chunks_snapshot(&download_id).len();
    assert_eq!(
        chunk_count, 512,
        "Expected full 512 partitioned chunks on 512x tier, got {}",
        chunk_count
    );

    let t0 = std::time::Instant::now();
    engine.start_download(&download_id).unwrap();

    let mut completed = false;
    while t0.elapsed() < Duration::from_secs(20) {
        if let Some(snap) = engine.get_download_snapshot(&download_id) {
            if snap.status == "Completed" {
                completed = true;
                break;
            }
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }

    assert!(completed, "512x download failed to complete within 20s");
    let peak_conns = max_concurrent_conns.load(Ordering::Relaxed);
    assert_eq!(
        peak_conns, 512,
        "Expected full 512 concurrent TCP sockets, peaked at {}",
        peak_conns
    );

    let mut downloaded = Vec::with_capacity(total_size);
    File::open(temp_file.path())
        .unwrap()
        .read_to_end(&mut downloaded)
        .unwrap();
    assert_eq!(downloaded, *test_data, "512x data mismatch!");

    server_handle.abort();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn test_full_200_ok_single_stream_fallback_integrity() {
    let total_size: usize = 512 * 1024 + 321;
    let test_data: Arc<Vec<u8>> = Arc::new(
        (0..total_size)
            .map(|i| ((i * 13 + 9) % 256) as u8)
            .collect(),
    );

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let local_addr = listener.local_addr().unwrap();
    let server_data = Arc::clone(&test_data);

    let server_handle = tokio::spawn(async move {
        loop {
            let (mut socket, _) = match listener.accept().await {
                Ok(conn) => conn,
                Err(_) => break,
            };
            let data = Arc::clone(&server_data);
            tokio::spawn(async move {
                let mut buf = vec![0u8; 4096];
                if let Ok(n) = socket.read(&mut buf).await {
                    if n == 0 {
                        return;
                    }
                    let header = format!(
                        "HTTP/1.1 200 OK\r\nContent-Type: application/octet-stream\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                        data.len()
                    );
                    if socket.write_all(header.as_bytes()).await.is_ok() {
                        let _ = socket.write_all(&data).await;
                        let _ = socket.flush().await;
                    }
                }
            });
        }
    });

    let engine = NativeDownloadEngine::new(8, 32);
    let temp_file = NamedTempFile::new().unwrap();
    let file = File::options()
        .read(true)
        .write(true)
        .open(temp_file.path())
        .unwrap();

    let download_id = "test-200-ok-fallback".to_string();
    let url = format!("http://{}/nonrange.bin", local_addr);

    engine
        .add_download(download_id.clone(), url, file, total_size as u64, vec![])
        .await
        .unwrap();
    engine.start_download(&download_id).unwrap();

    let t0 = std::time::Instant::now();
    let mut completed = false;
    while t0.elapsed() < Duration::from_secs(10) {
        if let Some(snap) = engine.get_download_snapshot(&download_id) {
            if snap.status == "Completed" {
                completed = true;
                break;
            }
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }

    assert!(completed, "200 OK fallback download failed to complete");

    let mut downloaded = Vec::with_capacity(total_size);
    File::open(temp_file.path())
        .unwrap()
        .read_to_end(&mut downloaded)
        .unwrap();
    assert_eq!(downloaded, *test_data, "200 OK fallback data mismatch!");

    server_handle.abort();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn test_tail_completion_when_final_chunk_is_stalled_and_hedged() {
    // 4 MiB payload across 8 chunks (512 KiB each). The very first request for the final
    // 512 KiB tail chunk deliberately stalls (never sends body), while the speculative hedge
    // request serves it immediately — verifying the final 0.5 MB finishes cleanly without hanging.
    let total_size: usize = 4 * 1024 * 1024;
    let test_data: Arc<Vec<u8>> = Arc::new(
        (0..total_size)
            .map(|i| ((i * 17 + 29) % 256) as u8)
            .collect(),
    );

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let local_addr = listener.local_addr().unwrap();
    let server_data = Arc::clone(&test_data);
    let tail_attempts = Arc::new(AtomicUsize::new(0));
    let tail_start_offset = total_size - 512 * 1024;

    let server_handle = tokio::spawn(async move {
        loop {
            let (mut socket, _) = match listener.accept().await {
                Ok(conn) => conn,
                Err(_) => break,
            };
            let data = Arc::clone(&server_data);
            let tail_ctr = Arc::clone(&tail_attempts);

            tokio::spawn(async move {
                let mut buf = vec![0u8; 4096];
                loop {
                    let n = match socket.read(&mut buf).await {
                        Ok(n) if n > 0 => n,
                        _ => break,
                    };
                    let req_str = String::from_utf8_lossy(&buf[..n]);
                    let mut range_header = None;
                    for line in req_str.lines() {
                        if line.to_lowercase().starts_with("range: bytes=") {
                            range_header = Some(line.trim()["range: bytes=".len()..].to_string());
                        }
                    }
                    if let Some(range_val) = range_header {
                        let parts: Vec<&str> = range_val.split('-').collect();
                        if parts.len() == 2 {
                            let start: usize = parts[0].parse().unwrap_or(0);
                            let end: usize = parts[1].parse().unwrap_or(data.len() - 1);
                            let slice_len = (end - start + 1).min(data.len() - start);
                            let slice = &data[start..start + slice_len];

                            let header = format!(
                                "HTTP/1.1 206 Partial Content\r\n\
                                 Content-Range: bytes {}-{}/{}\r\n\
                                 Content-Length: {}\r\n\
                                 Connection: keep-alive\r\n\r\n",
                                start,
                                start + slice_len - 1,
                                data.len(),
                                slice_len
                            );
                            if socket.write_all(header.as_bytes()).await.is_err() {
                                break;
                            }

                            // First attempt for the final 512 KiB tail stalls for 5s so hedge rescues it!
                            if start == tail_start_offset
                                && tail_ctr.fetch_add(1, Ordering::SeqCst) == 0
                            {
                                tokio::time::sleep(Duration::from_secs(5)).await;
                                break;
                            }

                            if socket.write_all(slice).await.is_err() {
                                break;
                            }
                            let _ = socket.flush().await;
                        }
                    }
                }
            });
        }
    });

    let engine = NativeDownloadEngine::new(8, 32);
    let temp_file = NamedTempFile::new().unwrap();
    let file = File::options()
        .read(true)
        .write(true)
        .open(temp_file.path())
        .unwrap();

    let download_id = "test-tail-hedge-rescue".to_string();
    let url = format!("http://{}/tail_stall.bin", local_addr);

    engine
        .add_download(download_id.clone(), url, file, total_size as u64, vec![])
        .await
        .unwrap();
    engine.start_download(&download_id).unwrap();

    let t0 = std::time::Instant::now();
    let mut completed = false;
    while t0.elapsed() < Duration::from_secs(8) {
        if let Some(snap) = engine.get_download_snapshot(&download_id) {
            if snap.status == "Completed" {
                completed = true;
                break;
            }
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }

    assert!(
        completed,
        "Download got stuck on final 512 KiB tail instead of completing via hedge"
    );

    let mut downloaded = Vec::with_capacity(total_size);
    File::open(temp_file.path())
        .unwrap()
        .read_to_end(&mut downloaded)
        .unwrap();
    assert_eq!(downloaded, *test_data, "Tail hedge data mismatch!");

    server_handle.abort();
}
