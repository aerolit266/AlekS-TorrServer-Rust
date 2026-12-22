//! Opt-in experimental admission. Expiring hints cannot reserve memory.
use std::{
    collections::VecDeque,
    sync::{
        atomic::{AtomicU64, AtomicUsize, Ordering},
        Arc, Mutex,
    },
    time::{Duration, Instant},
};

use crate::elastic_budget::{Client, ElasticBudget, Lease};

const HINT_LIFETIME: Duration = Duration::from_millis(500);

struct Hint {
    owner: u64,
    piece: u64,
    units: usize,
    slot: usize,
    seen: Instant,
}

pub(crate) struct FairQueue {
    pool: ElasticBudget,
    next: AtomicU64,
    hints: Mutex<VecDeque<Hint>>,
    deferrals: AtomicUsize,
    notifications: AtomicUsize,
    #[cfg(test)]
    always_notify: bool,
}

pub(crate) struct FairOwner {
    queue: Arc<FairQueue>,
    client: Mutex<Option<Client>>,
    id: u64,
}

impl FairQueue {
    pub(crate) fn new(pool: ElasticBudget) -> Arc<Self> {
        Arc::new(Self {
            pool,
            next: AtomicU64::new(1),
            hints: Mutex::new(VecDeque::new()),
            deferrals: AtomicUsize::new(0),
            notifications: AtomicUsize::new(0),
            #[cfg(test)]
            always_notify: false,
        })
    }

    pub(crate) fn deferrals(&self) -> usize {
        self.deferrals.load(Ordering::Relaxed)
    }

    fn has_eligible(&self, hints: &VecDeque<Hint>) -> bool {
        #[cfg(test)]
        if self.always_notify {
            return true;
        }
        if hints.is_empty() {
            return false;
        }
        let available = self.pool.availability_snapshot();
        hints.iter().any(|h| available[h.slot] >= h.units)
    }

    fn notify(&self) {
        self.notifications.fetch_add(1, Ordering::Relaxed);
        self.pool.notify_waiters();
    }

    pub(crate) fn owner(self: &Arc<Self>, client: Client) -> Arc<FairOwner> {
        assert!(self.pool.owns(&client), "client belongs to another pool");
        let id = self.next.fetch_add(1, Ordering::Relaxed);
        assert!(id != 0, "fair owner identity exhausted");
        Arc::new(FairOwner {
            queue: self.clone(),
            client: Mutex::new(Some(client)),
            id,
        })
    }
}

impl FairOwner {
    pub(crate) fn reserve(&self, piece: u64, units: usize) -> Option<Lease> {
        if units == 0 {
            return None;
        }
        let client_guard = self.client.lock().unwrap();
        let client = client_guard.as_ref()?;
        let mut hints = self.queue.hints.lock().unwrap();
        let now = Instant::now();
        let before = hints.len();
        hints.retain(|h| now.duration_since(h.seen) < HINT_LIFETIME);
        let mut changed = before != hints.len();
        let pos = hints.iter().position(|h| h.owner == self.id && h.piece == piece);
        let result = if let Ok(lease) = client.reserve_protected(units) {
            if let Some(pos) = pos {
                hints.remove(pos);
                changed = true;
            }
            Some(lease)
        } else {
            if let Some(pos) = pos {
                hints[pos].seen = now;
                hints[pos].units = units;
            } else {
                hints.push_back(Hint {
                    owner: self.id,
                    piece,
                    units,
                    slot: client.slot_index(),
                    seen: now,
                });
            }
            // Skip requests which cannot fit yet, including requests blocked
            // by their own resident data.
            let available = self.queue.pool.availability_snapshot();
            let eligible = hints.iter().position(|h| available[h.slot] >= h.units);
            match eligible {
                Some(index) if hints[index].owner == self.id && hints[index].piece == piece => {
                    match client.reserve(units) {
                        Ok(lease) => {
                            hints.remove(index);
                            changed = true;
                            Some(lease)
                        }
                        Err(_) => None,
                    }
                }
                _ => None,
            }
        };
        // A removed hint only helps waiters when another request can fit.
        let wake = changed && self.queue.has_eligible(&hints);
        drop(hints);
        if wake {
            self.queue.notify();
        }
        if result.is_none() {
            self.queue.deferrals.fetch_add(1, Ordering::Relaxed);
        }
        result
    }

    pub(crate) fn suspend(&self) {
        let mut client = self.client.lock().unwrap();
        self.clear();
        client.take();
    }

    pub(crate) fn resume(&self) -> Result<(), crate::elastic_budget::BudgetError> {
        let mut client = self.client.lock().unwrap();
        if client.is_none() {
            *client = Some(self.queue.pool.register()?);
        }
        Ok(())
    }

    pub(crate) fn subscribe(&self) -> tokio::sync::watch::Receiver<u64> {
        self.queue.pool.subscribe()
    }

    #[cfg(test)]
    fn client(&self) -> Client { self.client.lock().unwrap().as_ref().unwrap().clone() }

    pub(crate) fn retain(&self, keep: &dyn Fn(u64) -> bool) {
        self.remove_hints(|h| h.owner == self.id && !keep(h.piece));
    }

    pub(crate) fn clear(&self) {
        self.remove_hints(|h| h.owner == self.id);
    }

    fn remove_hints(&self, remove: impl Fn(&Hint) -> bool) {
        let mut hints = self.queue.hints.lock().unwrap();
        let before = hints.len();
        hints.retain(|h| !remove(h));
        let wake = before != hints.len() && self.queue.has_eligible(&hints);
        drop(hints);
        if wake {
            self.queue.notify();
        }
    }
}

impl Drop for FairOwner {
    fn drop(&mut self) {
        self.clear();
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    fn simulate_mixed(slots: usize, fair: bool) {
        let pool = ElasticBudget::new(slots * 10, slots, 8).unwrap();
        let queue = FairQueue::new(pool.clone());
        let clients: Vec<_> = (0..slots).map(|_| pool.register().unwrap()).collect();
        let owners: Vec<_> = clients.iter().map(|c| queue.owner(c.clone())).collect();
        let mut held: Vec<Vec<(u32, Lease)>> = (0..slots).map(|_| Vec::new()).collect();
        let mut pending = vec![None; slots];
        let mut sequence = vec![0u64; slots];
        let mut grants = vec![0u64; slots];
        let mut waits = vec![0u32; slots];
        let mut rng: Vec<u32> = (0..slots).map(|i| 0x12345678u32.wrapping_add(i as u32 * 7919)).collect();
        let start = Instant::now();
        for tick in 0..20000u32 {
            for step in 0..slots {
                let i = (tick as usize + step) % slots;
                held[i].retain(|(until, _)| *until > tick);
                rng[i] ^= rng[i] << 13; rng[i] ^= rng[i] >> 17; rng[i] ^= rng[i] << 5;
                let (piece, units, since) = *pending[i].get_or_insert_with(|| {
                    sequence[i] += 1;
                    let units = if i % 2 == 0 { 1 + rng[i] as usize % 3 }
                        else { 12 + rng[i] as usize % 9 };
                    (sequence[i], units, tick)
                });
                let lease = if fair { owners[i].reserve(piece, units) }
                    else { clients[i].reserve(units).ok() };
                if let Some(lease) = lease {
                    held[i].push((tick + 2 + rng[i] % 8, lease));
                    grants[i] += 1;
                    waits[i] = waits[i].max(tick - since);
                    pending[i] = None;
                }
            }
            assert!(pool.used() <= slots * 10);
        }
        // Include unfinished requests so a starved request is not omitted.
        let pending_count = pending.iter().filter(|p| p.is_some()).count();
        let pending_max = pending.iter().flatten().map(|(_, _, since)| 20000 - since).max().unwrap_or(0);
        let max_wait = waits.iter().copied().max().unwrap_or(0).max(pending_max);
        let elapsed = start.elapsed();
        eprintln!("mode={} slots={slots} elapsed_ms={} grants_min={} grants_max={} max_wait_ticks={} pending={} deferrals={} notifications={}",
            if fair { "fair" } else { "greedy" }, elapsed.as_millis(),
            grants.iter().min().unwrap(), grants.iter().max().unwrap(), max_wait, pending_count,
            if fair { queue.deferrals() } else { pool.deferrals() }, queue.notifications.load(Ordering::Relaxed));
        drop(held);
        assert_eq!(pool.used(), 0);
    }

    #[test]
    #[ignore = "synthetic long-run contention benchmark"]
    fn mixed_size_long_run() {
        for slots in [8, 32] {
            simulate_mixed(slots, false);
            simulate_mixed(slots, true);
        }
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    #[ignore = "synthetic concurrent notification policy benchmark"]
    async fn concurrent_wakeup_policies() {
        for slots in [8, 32] {
            for always in [true, false] {
                let pool = ElasticBudget::new(slots * 10, slots, 8).unwrap();
                let mut queue = FairQueue::new(pool.clone());
                Arc::get_mut(&mut queue).unwrap().always_notify = always;
                let start = tokio::time::Instant::now();
                let mut tasks = tokio::task::JoinSet::new();
                for i in 0..slots {
                    let owner = queue.owner(pool.register().unwrap());
                    tasks.spawn(async move {
                        let mut wake = owner.client().subscribe();
                        let mut max_wait = Duration::ZERO;
                        for piece in 0..60u64 {
                            let at = Instant::now();
                            let lease = loop {
                                if let Some(lease) = owner.reserve(piece, if i % 2 == 0 { 3 } else { 16 }) {
                                    break lease;
                                }
                                let _ = tokio::time::timeout(Duration::from_millis(100), wake.changed()).await;
                            };
                            max_wait = max_wait.max(at.elapsed());
                            tokio::time::sleep(Duration::from_millis(1 + (i % 3) as u64)).await;
                            drop(lease);
                        }
                        max_wait
                    });
                }
                let mut max_wait = Duration::ZERO;
                tokio::time::timeout(Duration::from_secs(30), async {
                    while let Some(task) = tasks.join_next().await { max_wait = max_wait.max(task.unwrap()); }
                }).await.expect("concurrent wakeup benchmark timed out");
                eprintln!("slots={slots} always={always} elapsed_ms={} max_wait_ms={} notifications={} deferrals={}",
                    start.elapsed().as_millis(), max_wait.as_millis(),
                    queue.notifications.load(Ordering::Relaxed), queue.deferrals());
                assert_eq!(pool.used(), 0);
            }
        }
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    #[ignore = "synthetic wakeup fanout benchmark"]
    async fn wakeup_fanout() {
        for subscribers in [1, 8, 32, 128] {
            let pool = ElasticBudget::new(8, 1, 8).unwrap();
            let client = pool.register().unwrap();
            let (ack_tx, mut ack_rx) = tokio::sync::mpsc::unbounded_channel();
            let mut tasks = tokio::task::JoinSet::new();
            for _ in 0..subscribers {
                let mut wake = client.subscribe();
                let ack = ack_tx.clone();
                tasks.spawn(async move {
                    for _ in 0..100 {
                        wake.changed().await.unwrap();
                        ack.send(()).unwrap();
                    }
                });
            }
            drop(ack_tx);
            let start = Instant::now();
            for _ in 0..100 {
                pool.notify_waiters();
                for _ in 0..subscribers { ack_rx.recv().await.unwrap(); }
            }
            while let Some(task) = tasks.join_next().await { task.unwrap(); }
            eprintln!("subscribers={subscribers} notifications=100 wakeups={} elapsed_ms={}",
                subscribers * 100, start.elapsed().as_millis());
        }
    }

    #[test]
    #[ignore = "synthetic queue microbenchmark"]
    fn scan_cost_at_scale() {
        for slots in [8, 32, 128] {
            let pool = ElasticBudget::new(slots * 8 + 32, slots, 8).unwrap();
            let queue = FairQueue::new(pool.clone());
            let clients: Vec<_> = (0..slots).map(|_| pool.register().unwrap()).collect();
            let owners: Vec<_> = clients.iter().map(|c| queue.owner(c.clone())).collect();
            let leases: Vec<_> = clients.iter().enumerate()
                .map(|(i, c)| c.reserve(if i == 0 { 40 } else { 8 }).unwrap()).collect();
            {
                let mut hints = queue.hints.lock().unwrap();
                // Keep fixture hints alive throughout the measurement.
                let seen = Instant::now() + std::time::Duration::from_secs(60);
                for owner in &owners {
                    for piece in 0..4 {
                        hints.push_back(Hint { owner: owner.id, piece, units: 1,
                            slot: owner.client().slot_index(), seen });
                    }
                }
            }
            let started = Instant::now();
            for _ in 0..100 { assert!(owners[0].reserve(999, 1).is_none()); }
            eprintln!("slots={slots} hints={} ns_per_attempt={}",
                queue.hints.lock().unwrap().len(), started.elapsed().as_nanos() / 100);
            drop(leases);
        }
    }

    #[test]
    fn cancellation_wakes_only_when_it_unblocks_demand() {
        let pool = ElasticBudget::new(32, 3, 4).unwrap();
        let queue = FairQueue::new(pool.clone());
        let a = queue.owner(pool.register().unwrap());
        let b = queue.owner(pool.register().unwrap());
        let c = queue.owner(pool.register().unwrap());
        let resident = a.reserve(0, 20).unwrap();
        assert!(b.reserve(1, 9).is_none());
        let mut wake = c.client().subscribe();
        b.clear();
        assert!(!wake.has_changed().unwrap());
        assert!(b.reserve(1, 9).is_none());
        drop(resident);
        wake.borrow_and_update();
        assert!(c.reserve(2, 6).is_none());
        b.clear();
        assert!(wake.has_changed().unwrap());
        let lease = c.reserve(2, 6).unwrap();
        drop(lease);
    }

    #[test]
    fn expired_hint_cannot_block_a_live_owner() {
        let pool = ElasticBudget::new(32, 3, 4).unwrap();
        let queue = FairQueue::new(pool.clone());
        let a = queue.owner(pool.register().unwrap());
        let b = queue.owner(pool.register().unwrap());
        let c = queue.owner(pool.register().unwrap());
        let resident = a.reserve(0, 20).unwrap();
        assert!(b.reserve(7, 9).is_none());
        drop(resident);
        assert!(c.reserve(8, 6).is_none());
        {
            let mut hints = queue.hints.lock().unwrap();
            let hint = hints.iter_mut().find(|h| h.owner == b.id).unwrap();
            hint.seen = Instant::now().checked_sub(HINT_LIFETIME * 2).unwrap();
        }
        let lease = c.reserve(8, 6).unwrap();
        drop(lease);
        assert_eq!(pool.used(), 0);
    }
    #[test]
    fn retain_removes_only_obsolete_owner_hints() {
        let pool = ElasticBudget::new(32, 3, 4).unwrap();
        let queue = FairQueue::new(pool.clone());
        let a = queue.owner(pool.register().unwrap());
        let b = queue.owner(pool.register().unwrap());
        let c = queue.owner(pool.register().unwrap());
        let resident = a.reserve(0, 20).unwrap();
        assert!(b.reserve(1, 9).is_none());
        assert!(b.reserve(2, 9).is_none());
        assert!(c.reserve(3, 9).is_none());
        b.retain(&|piece| piece == 2);
        let hints = queue.hints.lock().unwrap();
        assert_eq!(hints.len(), 2);
        assert!(hints.iter().any(|h| h.owner == b.id && h.piece == 2));
        assert!(hints.iter().any(|h| h.owner == c.id && h.piece == 3));
        drop(hints);
        drop(resident);
    }
}
