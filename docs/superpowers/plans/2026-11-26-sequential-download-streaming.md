# Sequential Download & Live Movie Streaming Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Add a high-speed sequential download mode and localhost HTTP Range proxy so users can watch movies in any Android video player while Jetvee downloads them across parallel connections.

**Architecture:** Sequential mode keeps full multi-connection throughput (`8..512` connections) while replacing scattered full-file macro-splits with ordered micro-chunks (`512 KiB`–`1 MiB`), downloading the file head (`[0..2 MiB)`) and tail (`moov`/`Cues` metadata in the last `2 MiB`) first and claiming remaining chunks strictly in lowest-offset-first order with tail stealing focused on the lowest-offset active chunk. A lightweight loopback HTTP/1.1 Range server (`http://127.0.0.1:<port>/stream/<id>`) inside `rust-engine` streams verified, flushed disk bytes from `Arc<File>` (working seamlessly even when `FUSE-Bypass Staging` writes to app-private `filesDir/staging/`), boosts player seek offsets on demand, and cleanly hands off to the finalized `MediaStore` URI once the download completes.

**Tech Stack:** Rust (`tokio` `"full"`, `hyper`, `parking_lot`, `uniffi` `0.32.2`), Android Kotlin / Jetpack Compose Material 3 (`app`, `data`, `engine-bridge`, `service`), SQLite (`DownloadDatabaseHelper`), `cargo-ndk`, Gradle AGP `9.5.2`.

**Spec:** User request (`/writing-plans I want to add sequential download feature. So that they can watch movies as while it is downloading.`) grounded against existing `jetvee` architecture (`rust-engine/`, `data/`, `engine-bridge/`, `service/`, `app/`).

## Global Constraints

- Preserve existing 16 KB page-size compatibility (`minSdk = 29`, `targetSdk = 37`, `ndkVersion = "27.2.12479018"`, `arm64-v8a` & `x86_64` link flags in `rust-engine/.cargo/config.toml`, `net.java.dev.jna:jna:5.16.0@aar`, `zipalign -c -P 16`).
- Do **not** add external Rust crates to `rust-engine/Cargo.toml` (`tokio` `"full"` and `hyper` `"http1"` already exist) or embed a heavy video SDK; integrate with Android players (`VLC`, `MX Player`, system player) via `Intent.ACTION_VIEW` on the loopback HTTP stream URL (while downloading/paused on staged `.part`) and finalized `destinationUri` (once completed).
- Maintain full `FUSE-Bypass Staging` and pause/resume integrity via SQLite WAL (`DownloadDatabaseHelper`) with non-destructive schema migration (`v1 -> v2`).
- Never serve uninitialized sparse/preallocated zero bytes (`0x00`) or unflushed `BufferPool` bytes to the player; flush pending disk writes before reading disk segments.

## Review Focus

- **MP4 `moov` atom at end of file (`faststart = false`):** Player probes offset `0` then immediately seeks to `[total_size - 2 MiB .. total_size)` before starting playback; head+tail priority chunks (`>= 8 MiB` files) and range readiness tests cover this in Task 1 and Task 3.
- **Unflushed `pwritev` zero-byte read hazard:** `RangeChunk.written_bytes` advances before `DiskWriter` shards write buffers to the OS file descriptor; Task 3 verifies `DiskWriter::flush_download` / verified range reads return exact downloaded bytes and never `0x00`.
- **Player seeks ahead of contiguous frontier or disconnects mid-stream:** Scrubbing requests offset `S > contiguous_bytes`; `stream_server` calls `prioritize_offset(S, 4 MiB)` and awaits `progress_notify`, exiting cleanly without leaking tasks when the client socket closes or the download is paused/removed (Task 1 & Task 3).
- **Server ignores `Range` (`200 OK` fallback), `unknown_size_mode`, or out-of-bounds `Range`:** `stream_server` handles unknown-size streaming until EOF and returns `416 Range Not Satisfiable` for `start >= total_size` (Task 3).
- **Upgrading existing SQLite DB + switching Watch URI after completion:** Migrating `DATABASE_VERSION` `1 -> 2` preserves existing downloads (`is_sequential = 0`), and `DashboardViewModel.resolveWatchUri` switches seamlessly from loopback stream URL to `destinationUri` once `DownloadStatus.COMPLETED` moves staging into `MediaStore` (Task 4).

---

### Task 1: Sequential Chunk Prioritization, Head+Tail Metadata Fetch, & Frontier Tracking in Rust

**Files:**
- Modify: `rust-engine/src/range_manager.rs`
- Modify: `rust-engine/src/scheduler.rs`
- Test: `rust-engine/tests/range_manager_tests.rs`

**Interfaces:**
- Produces in `rust-engine/src/range_manager.rs`:
  - `pub enum DownloadMode { Parallel, Sequential }` (with `AtomicBool` `is_sequential` + `Notify` `progress_notify` on `RangeManager`)
  - `pub fn RangeManager::new_with_mode(total_size: u64, nominal_chunk_size: u64, target_workers: u32, sequential: bool) -> Self`
  - `pub fn RangeManager::set_sequential(&self, enabled: bool)`
  - `pub fn RangeManager::is_sequential(&self) -> bool`
  - `pub fn RangeManager::contiguous_bytes(&self) -> u64`
  - `pub fn RangeManager::is_range_ready(&self, start: u64, end_inclusive: u64) -> bool`
  - `pub fn RangeManager::prioritize_offset(&self, offset: u64, window_bytes: u64)` (marks `Pending` chunks overlapping `[offset, offset + window_bytes)` as `priority_boosted = true`)
  - `pub fn RangeManager::mark_completed(&self, chunk: &Arc<RangeChunk>)` & `RangeManager::notify_progress(&self)`
- Produces in `rust-engine/src/scheduler.rs`:
  - `Scheduler::acquire_work` routes sequential jobs via `claim_next_sequential` (order: boosted seek chunks -> initial head/tail chunks -> lowest `start_offset` pending chunk) and sequential `attempt_tail_steal_sequential` (lowest-offset `Assigned` chunk with `remaining >= min_split_bytes * 2`).

- [ ] **Step 1: Write failing tests for sequential ordering, head+tail priority, contiguous frontier, and seek boost**

Add to `rust-engine/tests/range_manager_tests.rs`:
```rust
#[test]
fn test_sequential_head_tail_priority_and_ascending_order() {
    let total = 32 * 1024 * 1024u64; // 32 MiB
    let rm = RangeManager::new_with_mode(total, 1024 * 1024, 16, true);
    assert!(rm.is_sequential());
    assert_eq!(rm.contiguous_bytes(), 0);

    // First claims prioritize chunk 0 (head) and tail chunk(s) covering last 2 MiB (moov/Cues)
    let (c0, _) = rm.claim_next_pending(0, 10).unwrap();
    assert_eq!(c0.start_offset, 0);

    let (c_tail, _) = rm.claim_next_pending(1, 10).unwrap();
    assert!(
        c_tail.end_offset.load(std::sync::atomic::Ordering::Acquire) >= total - 2 * 1024 * 1024,
        "Expected early tail metadata priority claim, got start={}",
        c_tail.start_offset
    );

    // Subsequent claims advance strictly in ascending offset from the front
    let (c2, _) = rm.claim_next_pending(2, 10).unwrap();
    let (c3, _) = rm.claim_next_pending(3, 10).unwrap();
    assert!(c2.start_offset < c3.start_offset);
    assert_eq!(c2.start_offset, c0.end_offset.load(std::sync::atomic::Ordering::Acquire) + 1);
}

#[test]
fn test_contiguous_frontier_and_seek_prioritization() {
    let total = 16 * 1024 * 1024u64;
    let rm = RangeManager::new_with_mode(total, 1024 * 1024, 8, true);

    // Boost seek target at 10 MiB before claims reach it
    let seek_offset = 10 * 1024 * 1024u64;
    rm.prioritize_offset(seek_offset, 2 * 1024 * 1024);

    let (boosted, _) = rm.claim_next_pending(0, 20).unwrap();
    assert!(
        boosted.start_offset <= seek_offset && boosted.end_offset.load(std::sync::atomic::Ordering::Acquire) >= seek_offset,
        "Expected boosted seek chunk first, got {}..={}",
        boosted.start_offset,
        boosted.end_offset.load(std::sync::atomic::Ordering::Acquire)
    );

    // Verify contiguous frontier only advances strictly across gap-free prefix from offset 0
    let len0 = boosted.current_len() as usize;
    boosted.accept_received_bytes(boosted.start_offset, len0);
    rm.mark_completed(&boosted);
    assert_eq!(rm.contiguous_bytes(), 0);
    assert!(rm.is_range_ready(boosted.start_offset, boosted.start_offset + 4095));
}
```

- [ ] **Step 2: Run unit tests to verify failure**

Run: `cargo test --manifest-path rust-engine\Cargo.toml --test range_manager_tests`
Expected: FAIL (`new_with_mode`, `is_sequential`, `contiguous_bytes`, `prioritize_offset`, `is_range_ready` not found).

- [ ] **Step 3: Implement sequential partitioning, head/tail metadata prioritization, contiguous frontier, and lowest-offset tail stealing**

In `rust-engine/src/range_manager.rs`:
- Add `pub priority_tier: AtomicU8` (`2` = player seek boost, `1` = head `[0..2 MiB)` / tail `[total-2 MiB..total)` metadata when `sequential && total >= 8 MiB`, `0` = normal sequential/parallel) to `RangeChunk`.
- Add `is_sequential: AtomicBool` and `pub progress_notify: Arc<Notify>` to `RangeManager`.
- In `new_with_mode(..., sequential: bool)`:
  - When `sequential == true` and `total_size > 0`: pick ordered micro-chunk size `chunk_size = if total_size <= 256 * 1024 * 1024 { 512 * 1024 } else { 1024 * 1024 }.min(total_size)` so parallel workers stream densely from the front without stalling on giant multi-megabyte ranges.
  - Mark chunks overlapping `[0, 2 MiB)` and `[total_size - 2 MiB, total_size)` with `priority_tier = 1` when `total_size >= 8 * 1024 * 1024`.
- In `repartition_discovered_size`: respect `self.is_sequential.load(Ordering::Acquire)` cleanly.
- In `claim_next_pending`: when `is_sequential` is `true`, pick the `Pending` chunk with highest `priority_tier` and smallest `start_offset` (tiebreak: chunk order), instead of raw first index when boosts exist. Wait: keep fast O(n) pass over `chunks.read()`.
- Implement `attempt_tail_steal_sequential(&self, min_split_bytes, thief_worker_id, now_ms)`: select the **lowest `start_offset`** `Assigned` chunk (helping push the playback frontier forward!) instead of largest `remaining_bytes`, falling back to largest-remaining only when `is_sequential == false`.
- Implement `contiguous_bytes(&self) -> u64`: scan sorted-by-start or ascending chunks starting from `0` while chunk `[start..]` is written up to `start + written_bytes`, returning the highest gap-free byte offset `[0 .. contiguous)`!
- Implement `is_range_ready(&self, start: u64, end_inclusive: u64) -> bool`: verifies every chunk overlapping `[start..=end_inclusive]` has `start + written_bytes > overlap_end`.

In `rust-engine/src/scheduler.rs`:
- Route `Scheduler::acquire_work` to use lowest-offset tail stealing when `self.range_manager.is_sequential()` is `true`.

- [ ] **Step 4: Run tests to verify pass**

Run: `cargo test --manifest-path rust-engine\Cargo.toml --test range_manager_tests`
Expected: All `range_manager_tests` PASS.

- [ ] **Step 5: Commit**

```bash
git add rust-engine/src/range_manager.rs rust-engine/src/scheduler.rs rust-engine/tests/range_manager_tests.rs
git commit -m "feat(rust): add sequential micro-chunk priority scheduling and contiguous frontier tracking"
```

---

### Task 2: Engine Integration, Telemetry (`contiguous_bytes`, `is_sequential`), & UniFFI Export

**Files:**
- Modify: `rust-engine/src/telemetry.rs`
- Modify: `rust-engine/src/engine.rs`
- Modify: `rust-engine/src/ffi.rs`
- Modify: `rust-engine/src/http_worker.rs` (call `chunk_progress` wake signal cleanly on window update / chunk completion)
- Modify: `engine-bridge/src/main/java/com/vr/jetvee/engine/EngineBridge.kt`
- Regenerate: `engine-bridge/src/main/java/uniffi/jetvee_engine/jetvee_engine.kt`
- Test: `rust-engine/tests/parallel_download_test.rs`

**Interfaces:**
- Consumes: `RangeManager::new_with_mode`, `set_sequential`, `is_sequential`, `contiguous_bytes`, `prioritize_offset`, `progress_notify` from Task 1.
- Produces:
  - `DownloadSnapshot` gains `pub is_sequential: bool` and `pub contiguous_bytes: u64`.
  - `NativeDownloadEngine`:
    - `pub async fn add_download_with_mode(&self, download_id: String, url_str: String, file: File, total_size: u64, headers: Vec<(String, String)>, saved_chunks: Option<Vec<SavedChunkState>>, etag: Option<String>, is_sequential: bool) -> Result<(), DownloadEngineError>` (keep `add_download` delegating with `is_sequential = false`).
    - `pub fn set_sequential_mode(&self, download_id: &str, enabled: bool) -> Result<(), DownloadEngineError>`
    - `pub fn prioritize_stream_offset(&self, download_id: &str, offset: u64)`
  - `NativeEngineBridge` UniFFI methods:
    - `add_download_configured(download_id: String, url: String, raw_fd: i32, total_size: u64, headers: Vec<HeaderEntry>, saved_chunks: Vec<SavedChunkState>, etag: Option<String>, is_sequential: bool) -> Result<(), DownloadEngineError>`
    - `set_sequential_mode(download_id: String, enabled: bool) -> Result<(), DownloadEngineError>`

- [ ] **Step 1: Write failing integration test for multi-worker sequential download**

Add to `rust-engine/tests/parallel_download_test.rs`:
```rust
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn test_sequential_parallel_download_advances_contiguous_frontier() {
    // 16 MiB payload served over 16 parallel connections in sequential mode
    let total_size: usize = 16 * 1024 * 1024;
    let test_data: Arc<Vec<u8>> = Arc::new((0..total_size).map(|i| ((i * 13 + 7) % 256) as u8).collect());
    // Spawn local keep-alive Range server (reusing test helper pattern from existing tests)
    // Call engine.add_download_with_mode(..., is_sequential = true), start_download,
    // verify snapshot.is_sequential == true, snapshot.contiguous_bytes grows monotonically before 100%,
    // and final file matches *test_data byte-for-byte.
}
```

- [ ] **Step 2: Run test to verify compilation failure**

Run: `cargo test --manifest-path rust-engine\Cargo.toml --test parallel_download_test test_sequential`
Expected: FAIL (`add_download_with_mode`, `is_sequential`, `contiguous_bytes` do not exist).

- [ ] **Step 3: Wire `telemetry.rs`, `engine.rs`, `http_worker.rs`, `ffi.rs`, regenerate Kotlin UniFFI bindings, and update `EngineBridge.kt`**

- Add `is_sequential: bool` and `contiguous_bytes: u64` to `DownloadSnapshot` in `telemetry.rs`.
- Store `file: Arc<File>`, `is_sequential`, and `contiguous_bytes` in `DownloadTask` / `get_download_snapshot` in `engine.rs`.
- Trigger `task.range_manager.notify_progress()` inside `http_worker.rs` every speed/buffer flush window and upon `mark_completed`.
- Expose `add_download_configured` and `set_sequential_mode` in `ffi.rs` and mirror in `EngineBridge.kt` (`addDownload(..., isSequential: Boolean)` and `addDownloadResumable(..., isSequential: Boolean)`).
- Build Windows host cdylib + run `cargo run --bin uniffi-bindgen generate --library target\release\jetvee_engine.dll --language kotlin --out-dir ..\engine-bridge\src\main\java`.

- [ ] **Step 4: Run Rust integration tests to verify pass**

Run: `cargo test --manifest-path rust-engine\Cargo.toml --release`
Expected: All unit + integration tests PASS (`0 failed`).

- [ ] **Step 5: Commit**

```bash
git add rust-engine/src/ rust-engine/tests/parallel_download_test.rs engine-bridge/src/main/java/
git commit -m "feat(rust,bridge): expose sequential download mode and contiguous progress via UniFFI"
```

---

### Task 3: Built-In Loopback HTTP/1.1 Range Streaming Server (`stream_server.rs`) & Flush-Safe Disk Reads

**Files:**
- Create: `rust-engine/src/stream_server.rs`
- Modify: `rust-engine/src/lib.rs`
- Modify: `rust-engine/src/disk_writer.rs`
- Modify: `rust-engine/src/engine.rs`
- Modify: `rust-engine/src/ffi.rs`
- Modify: `engine-bridge/src/main/java/com/vr/jetvee/engine/EngineBridge.kt`
- Regenerate: `engine-bridge/src/main/java/uniffi/jetvee_engine/jetvee_engine.kt`
- Test: `rust-engine/tests/stream_server_test.rs`

**Interfaces:**
- Consumes: `NativeDownloadEngine::downloads` (`Arc<DownloadTask>`), `DiskWriter::flush_download`, `RangeManager::is_range_ready`, `RangeManager::prioritize_offset`, `RangeManager::progress_notify`.
- Produces:
  - `rust-engine/src/disk_writer.rs`:
    - `pub async fn DiskWriter::read_verified_range(&self, download_id: &str, file: Arc<File>, offset: u64, len: usize) -> Result<Vec<u8>, String>` (flushes pending shard writes for `download_id` if needed, then performs positional pread via `std::os::unix::fs::FileExt::read_at` / `std::os::windows::fs::FileExt::seek_read` on `spawn_blocking` without mutating file seek cursor!).
  - `rust-engine/src/stream_server.rs`:
    - `pub struct StreamServer { port: u16, _handle: tokio::task::JoinHandle<()> }`
    - `pub fn StreamServer::start(downloads: Arc<DashMap<String, Arc<DownloadTask>>>, disk_writer: Arc<DiskWriter>) -> Result<Arc<Self>, DownloadEngineError>`
    - `pub fn StreamServer::url_for(&self, download_id: &str) -> String` -> `"http://127.0.0.1:{port}/stream/{download_id}"`
  - `NativeEngineBridge::get_stream_url(download_id: String) -> Option<String>` and `EngineBridge.getStreamUrl(downloadId: String): String?`.

- [ ] **Step 1: Write failing HTTP Range streaming & tail-seek tests in `rust-engine/tests/stream_server_test.rs`**

Tests to include (covering Review Focus #1–#4):
1. `test_stream_server_serves_range_and_full_body_for_active_download`: serves `206 Partial Content` for `[0..65535]` and last `65536` bytes (`moov` simulation) matching exact payload bytes (never `0x00`!).
2. `test_stream_server_blocks_until_seek_range_arrives_and_prioritizes_offset`: requests an un-downloaded offset `S`, verifies `prioritize_offset` boosts `S`, simulates chunk arrival, verifies HTTP client receives exact bytes cleanly.
3. `test_stream_server_returns_416_on_out_of_bounds_and_404_on_missing`: verifies `Range: bytes=999999999-` -> `416 Range Not Satisfiable`, unknown id -> `404 Not Found`.

- [ ] **Step 2: Run test to verify compilation failure**

Run: `cargo test --manifest-path rust-engine\Cargo.toml --test stream_server_test`
Expected: FAIL (`stream_server` module missing).

- [ ] **Step 3: Implement `disk_writer::read_verified_range` and `stream_server.rs`, bind lazily in `NativeDownloadEngine`, and expose via UniFFI**

Implementation notes:
- Bind `TcpListener::bind("127.0.0.1:0")` inside `StreamServer::start`.
- Parse HTTP/1.1 `GET /stream/<id>` or `HEAD /stream/<id>` + optional `Range: bytes=start-end`.
- Return `200 OK` (`Content-Length: total_size`, `Accept-Ranges: bytes`) for full requests or `206 Partial Content` (`Content-Range: bytes start-end/total_size`, `Content-Length: slice_len`).
- Stream in `256 KiB` slices: for each `[pos ..= slice_end]`, check `task.range_manager.is_range_ready(pos, slice_end)`; if not ready, call `task.range_manager.prioritize_offset(pos, 4 * 1024 * 1024)` and wait on `tokio::select!` (`progress_notify.notified()`, `task.pause_notify.notified()`, `30s` idle timeout) until ready or download fails/closes.
- Once ready, read via `disk_writer.read_verified_range(&task.id, Arc::clone(&task.file), pos, read_len).await` and write over TCP socket (exiting immediately if client closes socket).
- Note: Do **not** hold read locks across `.await`; verify `task` presence cleanly per slice.

- [ ] **Step 4: Run `stream_server_test` and full Rust suite to verify pass**

Run: `cargo test --manifest-path rust-engine\Cargo.toml --release`
Expected: `stream_server_test`, `range_manager_tests`, and `parallel_download_test` all PASS.

- [ ] **Step 5: Commit**

```bash
git add rust-engine/src/ rust-engine/tests/stream_server_test.rs engine-bridge/src/main/java/
git commit -m "feat(rust): implement loopback HTTP Range streaming proxy for live video playback"
```

---

### Task 4: Android Schema Migration (`is_sequential`), Persistence, & Watch URI Resolution

**Files:**
- Modify: `data/src/main/java/com/vr/jetvee/data/model/DownloadJob.kt`
- Modify: `data/src/main/java/com/vr/jetvee/data/local/DownloadDatabaseHelper.kt`
- Modify: `data/src/main/java/com/vr/jetvee/data/repository/DownloadRepository.kt`
- Modify: `app/src/main/java/com/vr/jetvee/ui/DashboardViewModel.kt`
- Modify: `app/src/main/java/com/vr/jetvee/MainActivity.kt`
- Modify: `app/src/main/AndroidManifest.xml` (verify cleartext localhost `127.0.0.1` permission / network security config)
- Test: `data/src/test/java/com/vr/jetvee/data/DownloadJobSequentialTest.kt`

**Interfaces:**
- Consumes: `EngineBridge.addDownload(..., isSequential)`, `EngineBridge.addDownloadResumable(..., isSequential)`, `EngineBridge.getStreamUrl(downloadId)`.
- Produces:
  - `DownloadJob(..., val isSequential: Boolean = false, val contiguousBytes: Long = 0L)`
  - `DownloadDatabaseHelper` (`DATABASE_VERSION = 2`, non-destructive `onUpgrade`: `if (oldVersion < 2) db.execSQL("ALTER TABLE downloads ADD COLUMN is_sequential INTEGER NOT NULL DEFAULT 0")`)
  - `DashboardViewModel.addDownload(url, fileName, totalBytes, concurrencyTier, mimeType, isSequential: Boolean = false)`
  - `DashboardViewModel.resolveWatchUri(job: DownloadJob): Uri?` (returns finalized `destinationUri` if `COMPLETED`, else `EngineBridge.getStreamUrl(job.id)` if `isSequential` and active/paused with native engine attached; re-attaches staged job if cold-restarted and paused before streaming).

- [ ] **Step 1: Write failing JVM unit tests for DB v1 -> v2 non-destructive migration & `DownloadJob.isSequential` defaults**

Create `data/src/test/java/com/vr/jetvee/data/DownloadJobSequentialTest.kt` verifying `DownloadJob` default `isSequential == false`, `contiguousBytes == 0L`, and `DownloadRepository` progress retention of `isSequential` & `contiguousBytes`.

- [ ] **Step 2: Run Gradle `:data:testDebugUnitTest` to verify failure**

Run: `.\gradlew.bat :data:testDebugUnitTest --console=plain`
Expected: FAIL (`isSequential` / `contiguousBytes` unresolved).

- [ ] **Step 3: Implement model, SQLite migration (`v2`), repository fields, ViewModel watch URI resolution, and cleartext localhost config**

- Add `is_sequential INTEGER NOT NULL DEFAULT 0` to `CREATE TABLE downloads` and safe `ALTER TABLE` in `DownloadDatabaseHelper.onUpgrade` (removing destructive `DROP TABLE` for v1 -> v2!).
- Update `DashboardViewModel`: persist `isSequential`, pass `isSequential` on initial start + cold resume, update `contiguousBytes` from `dlSnapshot.contiguousBytes.toLong()`, and add `resolveWatchUri(job: DownloadJob): Uri?` + `toggleSequentialMode(id: String)`.
- Add `res/xml/network_security_config.xml` permitting cleartext strictly for `127.0.0.1` / `localhost` (`android:usesCleartextTraffic` scoped strictly via domain config, not global cleartext!).

- [ ] **Step 4: Run Gradle unit tests to verify pass**

Run: `.\gradlew.bat :data:testDebugUnitTest :app:compileDebugKotlin --console=plain`
Expected: PASS (`BUILD SUCCESSFUL`).

- [ ] **Step 5: Commit**

```bash
git add data/ app/src/main/
git commit -m "feat(android): persist sequential download flag with non-destructive DB migration and stream URI resolution"
```

---

### Task 5: Sequential Toggle UI, Contiguous Frontier Indicator, & "Watch Now" Video Action + Full Build/Device Verification

**Files:**
- Modify: `app/src/main/java/com/vr/jetvee/ui/AddDownloadSheet.kt`
- Modify: `app/src/main/java/com/vr/jetvee/ui/DashboardScreen.kt`

**Interfaces:**
- Consumes: `DashboardViewModel.addDownload(..., isSequential)`, `DashboardViewModel.resolveWatchUri(job)`, `DownloadJob.isSequential`, `DownloadJob.contiguousBytes`.
- Produces:
  - `AddDownloadSheet` `onStartDownload: (url: String, fileName: String, totalBytes: Long, concurrencyTier: Int, mimeType: String, isSequential: Boolean) -> Unit` with an explicit `"Sequential Download (Watch while downloading)"` `Switch` auto-enabled for detected `video/*` or video extensions (`.mp4`, `.mkv`, `.webm`, `.mov`, `.avi`, `.ts`).
  - `DownloadCard` & `DownloadOptionsBottomSheet` show `"Sequential"` badge, dual progress indicator when sequential (`downloaded` + subtle contiguous buffered edge or buffered MB readout), and `"▶ Watch"` button while `DOWNLOADING` or `PAUSED` launching `Intent(Intent.ACTION_VIEW).setDataAndType(uri, job.mimeType)`!

- [ ] **Step 1: Add UI helper test for video extension/MIME auto-sequential detection**

Add `shouldDefaultSequential(fileName: String, mimeType: String): Boolean` + unit test verifying `.mkv` / `.mp4` / `video/*` return `true` while `.zip` / `.iso` / `application/octet-stream` return `false`.

- [ ] **Step 2: Run `:app:testDebugUnitTest` to verify failure**

Run: `.\gradlew.bat :app:testDebugUnitTest --console=plain`
Expected: FAIL (`shouldDefaultSequential` not defined).

- [ ] **Step 3: Implement Sequential Switch in `AddDownloadSheet.kt` and "▶ Watch" + contiguous progress UI in `DashboardScreen.kt`**

- Wire `shouldDefaultSequential` in `AddDownloadSheet.kt` when probe completes (only auto-flipping if the user hasn't manually toggled the switch).
- In `DashboardScreen.kt`: allow opening `resolveWatchUri(job)` via `ACTION_VIEW` with `job.mimeType` while active/paused, showing a helpful `Toast` if no external video player is installed or stream isn't attached yet.

- [ ] **Step 4: Cross-compile Android `.so` libs, verify 16 KB alignment, run Rust + Gradle tests, and package APK**

Run:
```powershell
$env:JAVA_HOME = "C:\Program Files\Android\Android Studio\jbr"
$env:ANDROID_NDK_HOME = "C:\Users\vvvrr\AppData\Local\Android\Sdk\ndk\27.2.12479018"
cargo test --manifest-path rust-engine\Cargo.toml --release
Push-Location rust-engine; cargo ndk -t arm64-v8a -t x86_64 -o ..\engine-bridge\src\main\jniLibs build --release --lib; Pop-Location
.\gradlew.bat :data:testDebugUnitTest :app:testDebugUnitTest :app:assembleDebug --console=plain
C:\Users\vvvrr\AppData\Local\Android\Sdk\build-tools\36.0.0\zipalign.exe -c -P 16 -v 4 app\build\outputs\apk\debug\app-debug.apk
```
Expected: All Rust `--release` tests pass, Gradle tests + `:app:assembleDebug` succeed, and `zipalign -c -P 16 -v 4` prints `Verification successful`.

- [ ] **Step 5: Commit**

```bash
git add app/ engine-bridge/
git commit -m "feat(ui): add sequential download switch and live Watch Now streaming action"
```
