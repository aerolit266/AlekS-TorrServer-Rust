//! Experimental FIFO wrapper for the contention benchmark only.
use std::{collections::VecDeque, sync::{Arc, Mutex, atomic::{AtomicU64, Ordering}}};
use aleks_torrserver_rs::elastic_budget::{BudgetError, Client, Lease};
use tokio::sync::watch;

pub struct Queue {
    tickets: Mutex<VecDeque<u64>>,
    next: AtomicU64,
    max_units: usize,
    wake: watch::Sender<u64>,
}

struct Ticket {
    queue: Arc<Queue>,
    id: u64,
}

impl Queue {
    pub fn new(max_units: usize) -> Arc<Self> {
        Arc::new(Self {
            tickets: Mutex::new(VecDeque::new()),
            next: AtomicU64::new(0),
            max_units,
            wake: watch::channel(0).0,
        })
    }

    pub fn queued(&self) -> usize { self.tickets.lock().unwrap().len() }

    fn notify(&self) {
        self.wake.send_modify(|n| *n = n.wrapping_add(1));
    }

    pub async fn reserve(self: &Arc<Self>, client: &Client, units: usize) -> Result<Lease, BudgetError> {
        if units == 0 || units > self.max_units { return Err(BudgetError::Invalid); }
        // Protected capacity bypasses the borrowing queue atomically.
        if let Ok(lease) = client.reserve_protected(units) { return Ok(lease); }
        let mut queue_wake = self.wake.subscribe();
        let mut budget_wake = client.subscribe();
        let id = self.next.fetch_add(1, Ordering::Relaxed);
        self.tickets.lock().unwrap().push_back(id);
        let ticket = Ticket { queue: self.clone(), id };
        self.notify();
        loop {
            let result = {
                let queue = self.tickets.lock().unwrap();
                if queue.front() == Some(&id) { Some(client.reserve(units)) } else { None }
            };
            match result {
                Some(Ok(lease)) => { drop(ticket); return Ok(lease); }
                Some(Err(BudgetError::Exhausted)) | None => {}
                Some(Err(error)) => return Err(error),
            }
            tokio::select! {
                _ = queue_wake.changed() => {},
                _ = budget_wake.changed() => {},
            }
        }
    }
}

impl Drop for Ticket {
    fn drop(&mut self) {
        {
            let mut queue = self.queue.tickets.lock().unwrap();
            if let Some(pos) = queue.iter().position(|id| *id == self.id) {
                queue.remove(pos);
            }
        }
        self.queue.notify();
    }
}
