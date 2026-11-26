use jetvee_engine::range_manager::{ChunkStatus, RangeManager};
use jetvee_engine::scheduler::AdaptiveConcurrencyController;
use std::sync::atomic::Ordering;

#[test]
fn test_range_partitioning_exact() {
    let total_size = 10 * 1024 * 1024; // 10 MB
    let chunk_size = 2 * 1024 * 1024; // 2 MB
                                      // Explicit 1 worker ceiling lets nominal chunk_size dominate
    let manager = RangeManager::new_with_workers(total_size, chunk_size, 1);

    let chunks = manager.chunks.read();
    assert_eq!(chunks.len(), 5);
    assert_eq!(chunks[0].start_offset, 0);
    assert_eq!(
        chunks[0].end_offset.load(Ordering::Acquire),
        2 * 1024 * 1024 - 1
    );
    assert_eq!(chunks[4].start_offset, 8 * 1024 * 1024);
    assert_eq!(
        chunks[4].end_offset.load(Ordering::Acquire),
        10 * 1024 * 1024 - 1
    );
}

#[test]
fn test_claim_next_pending() {
    let manager = RangeManager::new_with_workers(5 * 1024 * 1024, 2 * 1024 * 1024, 1);
    let (chunk0, _) = manager.claim_next_pending(0, 100).unwrap();
    assert_eq!(chunk0.index, 0);

    let (chunk1, _) = manager.claim_next_pending(1, 100).unwrap();
    assert_eq!(chunk1.index, 1);

    let (chunk2, _) = manager.claim_next_pending(2, 100).unwrap();
    assert_eq!(chunk2.index, 2);

    assert!(manager.claim_next_pending(3, 100).is_none());
}

#[test]
fn test_tail_work_stealing_shrinks_parent_atomically() {
    let manager = RangeManager::new_with_workers(10 * 1024 * 1024, 5 * 1024 * 1024, 1);
    let (chunk0, _) = manager.claim_next_pending(0, 100).unwrap();
    let orig_end = chunk0.end_offset.load(Ordering::Acquire);

    // Registered split: steals second half AND shrinks parent end_offset atomically
    let (stolen, _) = manager
        .attempt_tail_steal_registered(1024 * 1024, 1, 200)
        .expect("tail steal should succeed");

    let new_parent_end = chunk0.end_offset.load(Ordering::Acquire);
    assert!(new_parent_end < orig_end);
    assert_eq!(stolen.start_offset, new_parent_end + 1);
    assert_eq!(stolen.end_offset.load(Ordering::Acquire), orig_end);
    assert_eq!(*stolen.status.read(), ChunkStatus::Assigned);
    assert_eq!(manager.chunks.read().len(), 3);
}

#[test]
fn test_adaptive_concurrency_ramp_and_429_backoff() {
    let mut acc = AdaptiveConcurrencyController::new(512);
    assert_eq!(acc.current_target(), 64);

    // Ramps swiftly in geometric waves up toward requested 512 cap
    let (target, h2) = acc.on_tick(5_000_000, 64, 25.0, 0, 512);
    assert!(target > 64);
    assert!(!h2);

    let (target2, _) = acc.on_tick(5_000_000, target, 26.0, 0, 512);
    assert!(target2 > target);

    let (target3, _) = acc.on_tick(5_000_000, target2, 26.0, 0, 512);
    assert_eq!(target3, 512);

    // Simulate HTTP 429 throttling -> multiplicative decrease
    let (backed_off, _) = acc.on_tick(8_000_000, target3, 30.0, 2, 512);
    assert!(backed_off < target3);
}
