//! Experimental block-count allocator. Leases are non-preemptible.
//! The RAM storage uses these leases for pre-request reservations. No eviction is performed here.
use std::sync::{Arc, Mutex, atomic::{AtomicUsize, Ordering}};
use tokio::sync::watch;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum BudgetError { Invalid, NoSlot, Exhausted }

struct State { used: Vec<usize>, active: Vec<bool> }
struct Pool { capacity: usize, floor: usize, state: Mutex<State>, deferrals: AtomicUsize, wake: watch::Sender<u64> }

#[derive(Clone)]
pub struct ElasticBudget(Arc<Pool>);

struct Registration { pool: Arc<Pool>, slot: usize }
#[derive(Clone)]
pub struct Client(Arc<Registration>);

pub struct Lease { registration: Arc<Registration>, units: usize }

impl ElasticBudget {
    /// Capacity and minimum are measured in blocks. Reserve a minimum for
    /// every slot, including slots which have not yet been admitted.
    pub fn new(capacity: usize, slots: usize, minimum: usize) -> Result<Self, BudgetError> {
        if slots == 0 || minimum == 0 ||
            slots.checked_mul(minimum).is_none_or(|n| n > capacity) {
            return Err(BudgetError::Invalid);
        }
        Ok(Self(Arc::new(Pool {
            capacity, floor: minimum, deferrals: AtomicUsize::new(0), wake: watch::channel(0).0,
            state: Mutex::new(State { used: vec![0; slots], active: vec![false; slots] }),
        })))
    }
    pub fn register(&self) -> Result<Client, BudgetError> {
        let mut state = self.0.state.lock().unwrap();
        let slot = state.active.iter().position(|v| !*v).ok_or(BudgetError::NoSlot)?;
        state.active[slot] = true;
        Ok(Client(Arc::new(Registration { pool: self.0.clone(), slot })))
    }
    // One coherent snapshot for a queue scan. Reservations still recheck
    // capacity under the pool lock before granting a lease.
    pub(crate) fn availability_snapshot(&self) -> Vec<usize> {
        let state = self.0.state.lock().unwrap();
        let used: usize = state.used.iter().sum();
        let protected: usize = state.used.iter().map(|n| self.0.floor.saturating_sub(*n)).sum();
        state.used.iter().map(|n| {
            let other_protected = protected - self.0.floor.saturating_sub(*n);
            self.0.capacity - used - other_protected
        }).collect()
    }
    pub(crate) fn owns(&self, client: &Client) -> bool {
        Arc::ptr_eq(&self.0, &client.0.pool)
    }
    pub(crate) fn subscribe(&self) -> watch::Receiver<u64> { self.0.wake.subscribe() }
    pub(crate) fn notify_waiters(&self) {
        self.0.wake.send_modify(|n| *n = n.wrapping_add(1));
    }
    /// Guaranteed capacity for a sole slot; otherwise retain the protected floor.
    pub(crate) fn window_quota_blocks(&self) -> usize {
        if self.0.state.lock().unwrap().used.len() == 1 { self.0.capacity } else { self.0.floor }
    }
    pub fn deferrals(&self) -> usize { self.0.deferrals.load(Ordering::Relaxed) }
    pub fn used(&self) -> usize {
        self.0.state.lock().unwrap().used.iter().sum()
    }
}
impl Registration {
    fn available(&self, state: &State) -> usize {
        let used: usize = state.used.iter().sum();
        let protected: usize = state.used.iter().enumerate()
            .filter(|(i, _)| *i != self.slot)
            .map(|(_, n)| self.pool.floor.saturating_sub(*n)).sum();
        self.pool.capacity - used - protected
    }
}
impl Drop for Registration {
    fn drop(&mut self) {
        let mut state = self.pool.state.lock().unwrap();
        debug_assert_eq!(state.used[self.slot], 0);
        state.active[self.slot] = false;
    }
}
impl Client {
    /// Reserve only from this slot's protected minimum. Never borrows.
    pub fn reserve_protected(&self, units: usize) -> Result<Lease, BudgetError> {
        if units == 0 { return Err(BudgetError::Invalid); }
        let mut state = self.0.pool.state.lock().unwrap();
        let used = state.used[self.0.slot];
        if units > self.0.pool.floor.saturating_sub(used) {
            return Err(BudgetError::Exhausted);
        }
        state.used[self.0.slot] += units;
        Ok(Lease { registration: self.0.clone(), units })
    }
    /// Reserve exactly the requested number of blocks or leave state unchanged.
    pub fn reserve(&self, units: usize) -> Result<Lease, BudgetError> {
        if units == 0 { return Err(BudgetError::Invalid); }
        let mut state = self.0.pool.state.lock().unwrap();
        if units > self.0.available(&state) {
            self.0.pool.deferrals.fetch_add(1, Ordering::Relaxed);
            return Err(BudgetError::Exhausted);
        }
        state.used[self.0.slot] += units;
        Ok(Lease { registration: self.0.clone(), units })
    }
    pub(crate) fn slot_index(&self) -> usize { self.0.slot }
    pub fn subscribe(&self) -> watch::Receiver<u64> { self.0.pool.wake.subscribe() }
    pub fn available(&self) -> usize {
        self.0.available(&self.0.pool.state.lock().unwrap())
    }
}
impl Lease {
    pub fn units(&self) -> usize { self.units }
}
impl Drop for Lease {
    fn drop(&mut self) {
        {
            let mut state = self.registration.pool.state.lock().unwrap();
            state.used[self.registration.slot] -= self.units;
        }
        self.registration.pool.wake.send_modify(|generation| *generation = generation.wrapping_add(1));
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test] fn window_quota_preserves_multi_slot_floor() {
        assert_eq!(ElasticBudget::new(32, 1, 8).unwrap().window_quota_blocks(), 32);
        assert_eq!(ElasticBudget::new(32, 2, 8).unwrap().window_quota_blocks(), 8);
    }
    #[test] fn borrowing_preserves_future_minimum() {
        let pool = ElasticBudget::new(100, 3, 20).unwrap();
        let a = pool.register().unwrap();
        let borrowed = a.reserve(60).unwrap();
        assert_eq!(a.available(), 0);
        let b = pool.register().unwrap();
        let c = pool.register().unwrap();
        let lb = b.reserve(20).unwrap();
        let lc = c.reserve(20).unwrap();
        assert_eq!(pool.used(), 100);
        assert!(matches!(b.reserve(1), Err(BudgetError::Exhausted)));
        drop(borrowed);
        assert_eq!(pool.used(), 40);
        let extra = b.reserve(40).unwrap();
        assert_eq!(extra.units(), 40);
        drop((lb, lc, extra));
        assert_eq!(pool.used(), 0);
    }
    #[test] fn availability_snapshot_matches_live_reservations() {
        for slots in [1, 2, 8, 32] {
            let pool = ElasticBudget::new(slots * 8 + 32, slots, 8).unwrap();
            let clients: Vec<_> = (0..slots).map(|_| pool.register().unwrap()).collect();
            let mut leases = Vec::new();
            let mut rng = 0x12345678u32;
            for step in 0..2000 {
                rng ^= rng << 13; rng ^= rng >> 17; rng ^= rng << 5;
                let index = rng as usize % slots;
                if step % 3 == 0 && !leases.is_empty() {
                    let i = (rng as usize >> 8) % leases.len();
                    leases.swap_remove(i);
                } else if let Ok(lease) = clients[index].reserve(1 + ((rng as usize >> 8) % 12)) {
                    leases.push(lease);
                }
                let snapshot = pool.availability_snapshot();
                for (i, client) in clients.iter().enumerate() {
                    assert_eq!(snapshot[client.slot_index()], client.available(), "slot {i}");
                }
            }
            drop(leases);
            assert_eq!(pool.used(), 0);
        }
    }
    #[test] fn protected_reservations_cannot_borrow() {
        let pool = ElasticBudget::new(20, 3, 4).unwrap();
        let a = pool.register().unwrap();
        let b = pool.register().unwrap();
        let c = pool.register().unwrap();
        let borrowed = a.reserve(12).unwrap();
        assert!(matches!(a.reserve_protected(1), Err(BudgetError::Exhausted)));
        assert!(matches!(b.reserve_protected(5), Err(BudgetError::Exhausted)));
        assert!(matches!(b.reserve_protected(0), Err(BudgetError::Invalid)));
        let lb = b.reserve_protected(4).unwrap();
        let lc = c.reserve_protected(4).unwrap();
        assert_eq!(pool.used(), 20);
        drop((borrowed, lb, lc));
        assert_eq!(pool.used(), 0);
    }
    #[test] fn leases_keep_slot_alive() {
        let pool = ElasticBudget::new(8, 1, 2).unwrap();
        let client = pool.register().unwrap();
        let lease = Arc::new(client.reserve(4).unwrap());
        let reader = lease.clone();
        drop(client); drop(lease);
        assert!(matches!(pool.register(), Err(BudgetError::NoSlot)));
        assert_eq!(pool.used(), 4);
        drop(reader);
        assert_eq!(pool.used(), 0);
        assert!(pool.register().is_ok());
    }
    #[test] fn pressure_retry_and_invalid_sizes() {
        assert!(matches!(ElasticBudget::new(10, 0, 1), Err(BudgetError::Invalid)));
        assert!(matches!(ElasticBudget::new(10, usize::MAX, 2), Err(BudgetError::Invalid)));
        let pool = ElasticBudget::new(12, 2, 4).unwrap();
        let a = pool.register().unwrap();
        let b = pool.register().unwrap();
        let lease = a.reserve(8).unwrap();
        assert!(matches!(a.reserve(0), Err(BudgetError::Invalid)));
        assert!(matches!(b.reserve(5), Err(BudgetError::Exhausted)));
        assert!(matches!(b.reserve(usize::MAX), Err(BudgetError::Exhausted)));
        drop(lease);
        assert!(b.reserve(5).is_ok());
    }
    #[tokio::test] async fn release_wakes_all_subscribers_without_lost_change() {
        let pool = ElasticBudget::new(8, 2, 2).unwrap();
        let a = pool.register().unwrap();
        let b = pool.register().unwrap();
        let lease = a.reserve(6).unwrap();
        let mut first = b.subscribe();
        let mut second = b.subscribe();
        assert!(b.reserve(3).is_err());
        drop(lease); // Release occurs before either receiver starts waiting.
        first.changed().await.unwrap();
        second.changed().await.unwrap();
        assert!(b.reserve(3).is_ok());
    }
    #[test] fn concurrent_reservations_stay_bounded() {
        let pool = ElasticBudget::new(128, 8, 8).unwrap();
        let mut threads = Vec::new();
        for _ in 0..8 {
            let client = pool.register().unwrap();
            let p = pool.clone();
            threads.push(std::thread::spawn(move || {
                for i in 0..10000 {
                    if let Ok(lease) = client.reserve(1 + i % 16) {
                        assert!(p.used() <= 128);
                        if i % 13 == 0 { std::thread::yield_now(); }
                        drop(lease);
                    }
                }
            }));
        }
        for thread in threads { thread.join().unwrap(); }
        assert_eq!(pool.used(), 0);
    }
}
