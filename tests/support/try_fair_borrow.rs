//! Nonblocking admission prototype. Test-only until scheduler lifecycle is wired.
use std::{collections::VecDeque, sync::{Arc, Mutex, atomic::{AtomicU64, Ordering}}};
use aleks_torrserver_rs::elastic_budget::{BudgetError, Client, Lease};
use tokio::sync::watch;

type Key = (u64, u32); // storage identity and piece index

struct Request {
    key: Key,
    units: usize,
    client: Client,
    revision: u64,
}


pub struct TryQueue {
    pending: Mutex<VecDeque<Request>>,
    max_units: usize,
    next_owner: AtomicU64,
    revision: AtomicU64,
    wake: watch::Sender<u64>,
}

impl TryQueue {
    pub fn new(max_units: usize) -> Self {
        Self { pending: Mutex::new(VecDeque::new()), max_units, next_owner: AtomicU64::new(1), revision: AtomicU64::new(0), wake: watch::channel(0).0 }
    }

    fn notify(&self) {
        self.wake.send_modify(|v| *v = v.wrapping_add(1));
    }

    pub fn subscribe(&self) -> watch::Receiver<u64> { self.wake.subscribe() }

    // Call while holding the scheduler lock. No waits or async work occur here.
    // The caller must cancel stale keys after seek, disconnect, pause or removal.
    pub fn try_reserve(&self, key: Key, client: &Client, units: usize)
        -> Result<Option<Lease>, BudgetError>
    {
        if units == 0 || units > self.max_units { return Err(BudgetError::Invalid); }
        let mut pending = self.pending.lock().unwrap();
        let pos = pending.iter().position(|r| r.key == key);
        if pos.is_some_and(|p| pending[p].units != units) { return Err(BudgetError::Invalid); }
        // Revision changes on each renewed demand, even if it is still blocked.
        let revision = self.revision.fetch_add(1, Ordering::Relaxed).checked_add(1)
            .expect("demand revision exhausted");
        if let Some(pos) = pos { pending[pos].revision = revision; }
        if let Ok(lease) = client.reserve_protected(units) {
            if let Some(pos) = pos {
                pending.remove(pos);
                drop(pending);
                self.notify();
            }
            return Ok(Some(lease));
        }
        if pos.is_none() {
            pending.push_back(Request { key, units, client: client.clone(), revision });
        }
        // Skip requests which cannot fit now. A large request may depend on
        // this client's own resident data being released by playback.
        let eligible = pending.iter().position(|r| r.client.available() >= r.units);
        let Some(index) = eligible else { return Ok(None); };
        if pending[index].key != key { return Ok(None); }
        match client.reserve(units) {
            Ok(lease) => {
                pending.remove(index);
                drop(pending);
                self.notify();
                Ok(Some(lease))
            }
            Err(BudgetError::Exhausted) => Ok(None),
            Err(error) => Err(error),
        }
    }

    pub fn cancel(&self, key: Key) {
        let mut pending = self.pending.lock().unwrap();
        let before = pending.len();
        pending.retain(|r| r.key != key);
        let changed = before != pending.len();
        drop(pending);
        if changed { self.notify(); }
    }

    pub fn cancel_storage(&self, storage: u64) {
        let mut pending = self.pending.lock().unwrap();
        let before = pending.len();
        pending.retain(|r| r.key.0 != storage);
        let changed = before != pending.len();
        drop(pending);
        if changed { self.notify(); }
    }

    // Snapshot before collecting live scheduler demand outside this lock.
    fn snapshot(&self) -> u64 {
        let _pending = self.pending.lock().unwrap();
        self.revision.load(Ordering::Relaxed)
    }

    fn reconcile(&self, owner: u64, cutoff: u64, live: &std::collections::HashSet<u32>) {
        let mut pending = self.pending.lock().unwrap();
        let before = pending.len();
        pending.retain(|r| r.key.0 != owner || r.revision > cutoff || live.contains(&r.key.1));
        let changed = pending.len() != before;
        drop(pending);
        if changed { self.notify(); }
    }

    pub fn len(&self) -> usize { self.pending.lock().unwrap().len() }
}

// A storage owns its requests. Drop removes stale tickets even on errors.
pub struct Owner {
    queue: Arc<TryQueue>,
    client: Client,
    id: u64,
}

impl TryQueue {
    pub fn owner(self: &Arc<Self>, client: Client) -> Owner {
        let id = self.next_owner.fetch_add(1, Ordering::Relaxed);
        assert!(id != 0, "storage identity exhausted");
        Owner { queue: self.clone(), client, id }
    }
}

impl Owner {
    pub fn try_piece(&self, piece: u32, units: usize) -> Result<Option<Lease>, BudgetError> {
        self.queue.try_reserve((self.id, piece), &self.client, units)
    }

    // Capture before reading peer, selection and stream state. Reasserted or
    // newly created requests survive an older snapshot.
    pub fn snapshot(&self) -> u64 { self.queue.snapshot() }

    pub fn reconcile(&self, cutoff: u64, live: &std::collections::HashSet<u32>) {
        self.queue.reconcile(self.id, cutoff, live);
    }

    pub fn cancel_piece(&self, piece: u32) { self.queue.cancel((self.id, piece)); }

    // Invoke on seek, pause and file selection changes.
    pub fn clear(&self) { self.queue.cancel_storage(self.id); }
}

impl Drop for Owner {
    fn drop(&mut self) { self.clear(); }
}
