#[path = "support/try_fair_borrow.rs"]
mod try_fair_borrow;
use aleks_torrserver_rs::elastic_budget::{BudgetError, ElasticBudget};
use try_fair_borrow::TryQueue;

#[tokio::test]
async fn mixed_sizes_cancel_and_wakeup() {
    let pool = ElasticBudget::new(32, 3, 4).unwrap();
    let a = pool.register().unwrap();
    let b = pool.register().unwrap();
    let c = pool.register().unwrap();
    let full = a.reserve(20).unwrap();
    let queue = TryQueue::new(24);
    let mut wake = queue.subscribe();
    assert!(matches!(queue.try_reserve((2, 1), &b, 9), Ok(None)));
    let floor = queue.try_reserve((3, 1), &c, 4).unwrap().unwrap();
    let small = queue.try_reserve((3, 2), &c, 2).unwrap().unwrap();
    drop(small);
    assert!(matches!(queue.try_reserve((2, 1), &b, 8), Err(BudgetError::Invalid)));
    assert_eq!(queue.len(), 1);
    queue.cancel((2, 1));
    wake.changed().await.unwrap();
    let small = queue.try_reserve((3, 2), &c, 2).unwrap().unwrap();
    assert_eq!(queue.len(), 0);
    assert!(pool.used() <= 32);
    drop((small, floor, full));
    assert_eq!(pool.used(), 0);
}

#[tokio::test]
async fn storage_removal_unblocks_next_piece() {
    let pool = ElasticBudget::new(32, 3, 4).unwrap();
    let a = pool.register().unwrap();
    let b = pool.register().unwrap();
    let c = pool.register().unwrap();
    let full = a.reserve(20).unwrap();
    let queue = TryQueue::new(24);
    assert!(matches!(queue.try_reserve((2, 1), &b, 9), Ok(None)));
    assert!(matches!(queue.try_reserve((3, 1), &c, 9), Ok(None)));
    queue.cancel_storage(2);
    drop(full);
    let lease = queue.try_reserve((3, 1), &c, 9).unwrap().unwrap();
    assert_eq!(queue.len(), 0);
    drop(lease);
    assert_eq!(pool.used(), 0);
}

#[test]
fn mixed_workload_seek_and_disconnect_stress() {
    let pool = ElasticBudget::new(48, 4, 6).unwrap();
    let clients: Vec<_> = (0..4).map(|_| pool.register().unwrap()).collect();
    let queue = TryQueue::new(30);
    let mut held: Vec<Vec<(u32, aleks_torrserver_rs::elastic_budget::Lease)>> =
        (0..4).map(|_| Vec::new()).collect();
    let mut pending: [Option<(u32, usize, u32)>; 4] = [None; 4];
    let mut sequence = [0u32; 4];
    let mut grants = [0usize; 4];
    let mut max_wait = [0u32; 4];
    let mut peak = 0;
    let mut rng = 0x1234abcdu32;
    for tick in 0..20000u32 {
        for step in 0..4 {
            let i = ((tick as usize) + step) % 4;
            held[i].retain(|(until, _)| *until > tick);
            if tick > 0 && (tick + i as u32 * 37) % 197 == 0 {
                queue.cancel_storage(i as u64 + 1);
                pending[i] = None;
            }
            rng ^= rng << 13; rng ^= rng >> 17; rng ^= rng << 5;
            if pending[i].is_none() {
                sequence[i] += 1;
                pending[i] = Some((sequence[i], 2 + (rng as usize % 11), tick));
            }
            let (piece, units, since) = pending[i].unwrap();
            if let Some(lease) = queue.try_reserve((i as u64 + 1, piece), &clients[i], units).unwrap() {
                held[i].push((tick + 1 + (rng % 8), lease));
                pending[i] = None;
                grants[i] += 1;
                max_wait[i] = max_wait[i].max(tick - since);
            }
            peak = peak.max(pool.used());
            assert!(peak <= 48);
            assert!(queue.len() <= 4);
        }
    }
    for i in 0..4 { queue.cancel_storage(i as u64 + 1); }
    drop(held);
    assert_eq!(queue.len(), 0);
    assert_eq!(pool.used(), 0);
    assert!(grants.iter().all(|n| *n > 100));
    eprintln!("grants={:?} max_wait_ticks={:?} peak={}", grants, max_wait, peak);
}

#[test]
fn blocked_large_request_does_not_deadlock_small_stream() {
    let pool = ElasticBudget::new(32, 3, 4).unwrap();
    let a = pool.register().unwrap();
    let b = pool.register().unwrap();
    let _c = pool.register().unwrap();
    let resident = a.reserve(20).unwrap();
    let queue = TryQueue::new(24);
    assert!(matches!(queue.try_reserve((1, 2), &a, 9), Ok(None)));
    let floor = queue.try_reserve((2, 1), &b, 4).unwrap().unwrap();
    let small = queue.try_reserve((2, 2), &b, 2).unwrap().unwrap();
    assert_eq!(queue.len(), 1);
    drop((resident, floor, small));
    let large = queue.try_reserve((1, 2), &a, 9).unwrap().unwrap();
    assert_eq!(queue.len(), 0);
    drop(large);
    assert_eq!(pool.used(), 0);
}

#[test]
fn owner_cleanup_releases_pending_registration() {
    let pool = ElasticBudget::new(16, 2, 4).unwrap();
    let a = pool.register().unwrap();
    let b = pool.register().unwrap();
    let full = a.reserve(12).unwrap();
    let queue = std::sync::Arc::new(TryQueue::new(12));
    let owner = queue.owner(b);
    assert!(matches!(owner.try_piece(10, 5), Ok(None)));
    assert_eq!(queue.len(), 1);
    owner.cancel_piece(10);
    assert_eq!(queue.len(), 0);
    assert!(matches!(owner.try_piece(11, 5), Ok(None)));
    owner.clear();
    assert_eq!(queue.len(), 0);
    assert!(matches!(owner.try_piece(12, 5), Ok(None)));
    assert!(pool.register().is_err());
    drop(owner);
    assert_eq!(queue.len(), 0);
    assert!(pool.register().is_ok());
    drop(full);
    assert_eq!(pool.used(), 0);
}

#[tokio::test]
async fn stale_peer_demand_unblocks_other_storage() {
    let pool = ElasticBudget::new(32, 3, 4).unwrap();
    let a = pool.register().unwrap();
    let queue = std::sync::Arc::new(TryQueue::new(24));
    let b = queue.owner(pool.register().unwrap());
    let c = queue.owner(pool.register().unwrap());
    let resident = a.reserve(20).unwrap();
    assert!(matches!(b.try_piece(7, 9), Ok(None)));
    let cutoff = b.snapshot();
    // Peer providing piece 7 disconnected. No other peer can supply it.
    drop(resident);
    assert!(matches!(c.try_piece(8, 6), Ok(None)));
    let mut wake = queue.subscribe();
    b.reconcile(cutoff, &std::collections::HashSet::new());
    wake.changed().await.unwrap();
    let lease = c.try_piece(8, 6).unwrap().unwrap();
    drop(lease);
    assert_eq!(queue.len(), 0);
    assert_eq!(pool.used(), 0);
}

#[test]
fn old_snapshot_preserves_renewed_and_new_requests() {
    let pool = ElasticBudget::new(32, 3, 4).unwrap();
    let a = pool.register().unwrap();
    let queue = std::sync::Arc::new(TryQueue::new(24));
    let b = queue.owner(pool.register().unwrap());
    let c = queue.owner(pool.register().unwrap());
    let resident = a.reserve(20).unwrap();
    assert!(matches!(b.try_piece(1, 9), Ok(None)));
    let cutoff = b.snapshot();
    assert!(matches!(b.try_piece(1, 9), Ok(None))); // renewed demand
    assert!(matches!(b.try_piece(2, 10), Ok(None))); // new demand
    assert!(matches!(c.try_piece(3, 9), Ok(None))); // other storage
    b.reconcile(cutoff, &std::collections::HashSet::new());
    assert_eq!(queue.len(), 3);
    let cutoff = b.snapshot();
    b.reconcile(cutoff, &std::collections::HashSet::from([2]));
    assert_eq!(queue.len(), 2);
    drop(resident);
    let lease = b.try_piece(2, 10).unwrap().unwrap();
    drop(lease);
    c.clear();
    assert_eq!(queue.len(), 0);
    assert_eq!(pool.used(), 0);
}

#[test]
fn seek_and_selection_reconcile_only_current_window() {
    let pool = ElasticBudget::new(32, 3, 4).unwrap();
    let a = pool.register().unwrap();
    let queue = std::sync::Arc::new(TryQueue::new(24));
    let b = queue.owner(pool.register().unwrap());
    let _c = pool.register().unwrap();
    let resident = a.reserve(20).unwrap();
    for piece in 10..14 {
        assert!(matches!(b.try_piece(piece, 9), Ok(None)));
    }
    let cutoff = b.snapshot();
    // Simulated selection, seek window and peer bitfields intersect at 12.
    let selected = std::collections::HashSet::from([11, 12, 13]);
    let window = 12..16;
    let available = [10, 12, 15];
    let live = available.into_iter().filter(|p| selected.contains(p) && window.contains(p)).collect();
    b.reconcile(cutoff, &live);
    assert_eq!(queue.len(), 1);
    drop(resident);
    let lease = b.try_piece(12, 9).unwrap().unwrap();
    drop(lease);
    assert_eq!(queue.len(), 0);
}
