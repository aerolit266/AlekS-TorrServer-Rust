//! Synthetic contention benchmark. No sockets or production storage.
#[path = "support/fair_borrow.rs"]
mod fair_borrow;
use std::time::{Duration, Instant};
use aleks_torrserver_rs::elastic_budget::ElasticBudget;
use tokio::sync::Barrier;
use std::sync::Arc;

async fn run(mode: u8) {
    let pool = ElasticBudget::new(40, 4, 8).unwrap();
    let queue = fair_borrow::Queue::new(12);
    let barrier = Arc::new(Barrier::new(5));
    let mut tasks = Vec::new();
    for hold_ms in [1, 2, 4, 8] {
        let client = pool.register().unwrap();
        let floor = client.reserve(8).unwrap();
        let start = barrier.clone();
        let queue = queue.clone();
        tasks.push(tokio::spawn(async move {
            let mut wake = client.subscribe();
            start.wait().await;
            let mut waits = Vec::new();
            let mut contested = Vec::new();
            for _ in 0..60 {
                let at = Instant::now();
                let mut deferred = false;
                let lease = if mode == 2 {
                    let lease = queue.reserve(&client, 4).await.unwrap();
                    deferred = at.elapsed() > Duration::from_millis(1);
                    lease
                } else { loop {
                    if let Ok(lease) = client.reserve(4) { break lease; }
                    deferred = true;
                    if mode == 1 {
                        let _ = tokio::time::timeout(Duration::from_millis(20), wake.changed()).await;
                    } else {
                        tokio::time::sleep(Duration::from_millis(5)).await;
                    }
                }};
                let elapsed = at.elapsed();
                waits.push(elapsed);
                if deferred { contested.push(elapsed); }
                tokio::time::sleep(Duration::from_millis(hold_ms)).await;
                drop(lease);
            }
            drop(floor);
            waits.sort_unstable();
            contested.sort_unstable();
            let p95 = if contested.is_empty() { Duration::ZERO } else {
                contested[(contested.len() * 95).div_ceil(100) - 1]
            };
            (hold_ms, waits[56], waits[59], contested.len(), p95)
        }));
    }
    let at = Instant::now();
    barrier.wait().await;
    for task in tasks {
        let (hold, p95, max, deferred, contested_p95) = task.await.unwrap();
        eprintln!("mode={} hold_ms={} p95_us={} max_us={} contested={} contested_p95_us={}",
            match mode { 0 => "poll", 1 => "watch", _ => "fifo" }, hold, p95.as_micros(), max.as_micros(),
            deferred, contested_p95.as_micros());
    }
    eprintln!("elapsed_ms={} deferrals={}", at.elapsed().as_millis(), pool.deferrals());
    assert_eq!(pool.used(), 0);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "synthetic timing benchmark"]
async fn uneven_borrow_contention() {
    tokio::time::timeout(Duration::from_secs(30), async {
        run(0).await;
        run(1).await;
        run(2).await;
    }).await.expect("contention benchmark timed out");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn fifo_cancelled_head_does_not_block_next() {
    tokio::time::timeout(Duration::from_secs(5), async {
        let pool = ElasticBudget::new(12, 2, 4).unwrap();
        let a = pool.register().unwrap();
        let b = pool.register().unwrap();
        let full = a.reserve(8).unwrap();
        let floor = b.reserve(4).unwrap();
        let queue = fair_borrow::Queue::new(12);
        let q = queue.clone();
        let first = tokio::spawn(async move { q.reserve(&b, 5).await });
        while queue.queued() != 1 { tokio::task::yield_now().await; }
        let q = queue.clone();
        let second = tokio::spawn(async move { q.reserve(&a, 1).await });
        while queue.queued() != 2 { tokio::task::yield_now().await; }
        first.abort();
        let _ = first.await;
        assert_eq!(queue.queued(), 1);
        drop(full);
        let lease = second.await.unwrap().unwrap();
        assert_eq!(lease.units(), 1);
        drop((lease, floor));
        assert_eq!(pool.used(), 0);
        assert_eq!(queue.queued(), 0);
    }).await.expect("FIFO cancellation timed out");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn protected_floor_bypasses_blocked_borrower() {
    tokio::time::timeout(Duration::from_secs(5), async {
        let pool = ElasticBudget::new(20, 3, 4).unwrap();
        let a = pool.register().unwrap();
        let b = pool.register().unwrap();
        let c = pool.register().unwrap();
        let full = a.reserve(12).unwrap();
        let queue = fair_borrow::Queue::new(12);
        assert!(queue.reserve(&c, 13).await.is_err());
        let q = queue.clone();
        let borrower = tokio::spawn(async move { q.reserve(&b, 5).await });
        while queue.queued() != 1 { tokio::task::yield_now().await; }
        let protected = queue.reserve(&c, 4).await.unwrap();
        assert_eq!(queue.queued(), 1);
        assert_eq!(pool.used(), 16);
        drop(full);
        let borrowed = borrower.await.unwrap().unwrap();
        assert_eq!(borrowed.units(), 5);
        drop((protected, borrowed));
        assert_eq!(pool.used(), 0);
    }).await.expect("protected floor bypass timed out");
}
