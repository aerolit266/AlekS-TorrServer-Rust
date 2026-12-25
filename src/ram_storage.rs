//! Experimental RAM-only storage. Capacity exhaustion returns an error.
// Rolling retirement is opt-in and coordinated by the engine.
use std::{collections::BTreeMap, path::Path, sync::{Arc, Mutex, atomic::{AtomicUsize, Ordering}}};
use anyhow::{Context, ensure};
use crate::elastic_budget::{ElasticBudget, Client, Lease};
use crate::fair_admission::{FairQueue, FairOwner};
use librqbit::{ManagedTorrentShared, TorrentMetadata, storage::{StorageFactory, StorageFactoryExt, BoxStorageFactory, TorrentStorage}};

const BLOCK: usize = 16 * 1024;

fn rolling_window_with_headroom(requested: u64, quota: u64, piece: u64) -> u64 {
    // At least four pieces are required by the factory.
    let usable = quota.saturating_sub(piece.saturating_mul(2));
    (requested.min(usable) / piece).max(1) * piece
}

#[cfg(test)]
mod window_tests {
    use super::rolling_window_with_headroom;
    #[test]
    fn single_slot_window_uses_available_capacity() {
        let mib = 1024 * 1024;
        assert_eq!(rolling_window_with_headroom(16*mib, 32*mib, 2*mib), 16*mib);
        assert_eq!(rolling_window_with_headroom(16*mib, 8*mib, 2*mib), 4*mib);
    }
    #[test]
    fn leaves_two_pieces_in_guaranteed_quota() {
        let mib = 1024 * 1024;
        assert_eq!(rolling_window_with_headroom(64*mib, 64*mib, 2*mib), 60*mib);
        assert_eq!(rolling_window_with_headroom(64*mib, 8*mib, 2*mib), 4*mib);
        assert_eq!(rolling_window_with_headroom(64*mib, 128*mib, 2*mib), 64*mib);
        assert_eq!(rolling_window_with_headroom(7*mib, 64*mib, 2*mib), 6*mib);
    }
}

struct Budget { cap: usize, used: AtomicUsize, parent: Option<Arc<Budget>> }
struct Reservation { budget: Arc<Budget>, _parent: Option<Box<Reservation>> }
struct Slots { limit: usize, active: AtomicUsize }
struct Slot { pool: Arc<Slots> }
impl Slots {
    fn acquire(self: &Arc<Self>) -> anyhow::Result<Arc<Slot>> {
        self.active.fetch_update(Ordering::AcqRel, Ordering::Acquire, |n|
            n.checked_add(1).filter(|v| *v <= self.limit)
        ).map_err(|_| anyhow::anyhow!("all rolling RAM slots are occupied"))?;
        Ok(Arc::new(Slot { pool: self.clone() }))
    }
}
impl Drop for Slot {
    fn drop(&mut self) { self.pool.active.fetch_sub(1, Ordering::AcqRel); }
}
impl Budget {
    fn reserve(self: &Arc<Self>) -> anyhow::Result<Reservation> {
        self.used.fetch_update(Ordering::AcqRel, Ordering::Acquire, |n|
            n.checked_add(BLOCK).filter(|v| *v <= self.cap)
        ).map_err(|_| anyhow::anyhow!("RAM payload budget exhausted"))?;
        let parent = match &self.parent {
            Some(parent) => match parent.reserve() {
                Ok(reservation) => Some(Box::new(reservation)),
                Err(error) => {
                    self.used.fetch_sub(BLOCK, Ordering::AcqRel);
                    return Err(error);
                }
            },
            None => None,
        };
        Ok(Reservation { budget: self.clone(), _parent: parent })
    }
}
impl Drop for Reservation {
    fn drop(&mut self) { self.budget.used.fetch_sub(BLOCK, Ordering::AcqRel); }
}
struct Block { bytes: Box<[u8]>, _reservation: Reservation, _elastic: Option<Arc<Lease>> }

#[derive(Clone)]
pub struct Factory { budget: Arc<Budget>, rolling: bool, slots: Option<Arc<Slots>>, elastic: Option<(ElasticBudget, usize)>, fair: Option<Arc<FairQueue>>, suspend_empty: bool }
impl Factory {
    pub fn new(cap: usize) -> Self {
        Self { budget: Arc::new(Budget { cap, used: AtomicUsize::new(0), parent: None }), rolling: false, slots: None, elastic: None, fair: None, suspend_empty: false }
    }
    /// Experimental single-stream mode. Use only in isolated tests.
    pub fn rolling(cap: usize) -> Self {
        Self { budget: Arc::new(Budget { cap, used: AtomicUsize::new(0), parent: None }), rolling: true, slots: None, elastic: None, fair: None, suspend_empty: false }
    }
    /// Fixed equal quotas for up to slots active torrent storages.
    /// Unused quotas are not borrowed. Excess admission fails explicitly.
    pub fn rolling_shared(cap: usize, slots: usize) -> anyhow::Result<Self> {
        ensure!(slots > 0 && cap / slots >= BLOCK * 4, "invalid rolling slot budget");
        Ok(Self {
            budget: Arc::new(Budget { cap, used: AtomicUsize::new(0), parent: None }),
            rolling: true,
            slots: Some(Arc::new(Slots { limit: slots, active: AtomicUsize::new(0) })),
            elastic: None, fair: None, suspend_empty: false,
        })
    }
    /// Experimental elastic mode. Minimum and cap are rounded only by the caller.
    pub fn rolling_elastic(cap: usize, slots: usize, minimum: usize) -> anyhow::Result<Self> {
        ensure!(cap % BLOCK == 0 && minimum % BLOCK == 0, "budgets must align to RAM blocks");
        let pool = ElasticBudget::new(cap / BLOCK, slots, minimum / BLOCK)
            .map_err(|e| anyhow::anyhow!("invalid elastic budget: {:?}", e))?;
        Ok(Self {
            budget: Arc::new(Budget { cap, used: AtomicUsize::new(0), parent: None }),
            rolling: true, slots: None, elastic: Some((pool, minimum)), fair: None, suspend_empty: false,
        })
    }
    /// Experimental fair admission, enabled only for this factory.
    pub fn rolling_elastic_fair(cap: usize, slots: usize, minimum: usize) -> anyhow::Result<Self> {
        let mut factory = Self::rolling_elastic(cap, slots, minimum)?;
        factory.fair = Some(FairQueue::new(factory.elastic.as_ref().unwrap().0.clone()));
        Ok(factory)
    }
    /// Experimental mode that releases an empty slot on pause.
    pub fn rolling_elastic_suspending(cap: usize, slots: usize, minimum: usize) -> anyhow::Result<Self> {
        let mut factory = Self::rolling_elastic_fair(cap, slots, minimum)?;
        factory.suspend_empty = true;
        Ok(factory)
    }
    /// Experimental diagnostics and controlled pressure tests.
    pub fn elastic_budget(&self) -> Option<ElasticBudget> {
        self.elastic.as_ref().map(|(pool, _)| pool.clone())
    }
    pub fn fair_deferrals(&self) -> Option<usize> { self.fair.as_ref().map(|q| q.deferrals()) }
    pub fn used_bytes(&self) -> usize { self.budget.used.load(Ordering::Acquire) }
}
pub struct RamStorage {
    lengths: Vec<u64>,
    offsets: Vec<u64>,
    rolling: bool,
    rolling_window: Option<u64>,
    blocks: Mutex<BTreeMap<(usize, u64), Block>>,
    budget: Arc<Budget>,
    slot: Option<Arc<Slot>>,
    elastic: Option<Client>,
    fair_owner: Option<Arc<FairOwner>>,
    suspend_empty: bool,
    pause_target: Option<u64>,
    padding: Vec<bool>,
}
impl RamStorage {
    fn new(lengths: Vec<u64>, budget: Arc<Budget>) -> Self {
        let mut offset = 0u64;
        let offsets = lengths.iter().map(|&len| { let at = offset; offset = offset.checked_add(len).expect("file lengths overflow"); at }).collect();
        Self { lengths, offsets, rolling: false, rolling_window: None, blocks: Mutex::new(BTreeMap::new()), budget, slot: None, elastic: None, fair_owner: None, suspend_empty: false, pause_target: None, padding: vec![] }
    }
    /// Release whole storage blocks within a file range.
    /// The caller must first invalidate verified engine state and coordinate
    /// active readers, in-flight writes and peer availability. This method
    /// is wired through the experimental engine retirement path.
    pub fn retire_file_range(&self, file: usize, offset: u64, len: usize) -> anyhow::Result<usize> {
        self.check(file, offset, len)?;
        let start = self.offsets[file] + offset;
        let end = start + len as u64;
        let file_start = self.offsets[file];
        let file_end = file_start + self.lengths[file];
        let mut blocks = self.blocks.lock().unwrap();
        if start == end { return Ok(0); }
        let keys: Vec<_> = blocks.range((file, start / BLOCK as u64)..=(file, (end - 1) / BLOCK as u64))
            .filter_map(|(&key, _)| {
                let index = key.1;
                let block_start = (index * BLOCK as u64).max(file_start);
                let block_end = (index * BLOCK as u64).saturating_add(BLOCK as u64).min(file_end);
                (block_start >= start && block_end <= end).then_some(key)
            }).collect();
        for key in &keys { blocks.remove(key); }
        Ok(keys.len() * BLOCK)
    }
    fn check(&self, file: usize, offset: u64, len: usize) -> anyhow::Result<()> {
        let size = *self.lengths.get(file).context("invalid file")?;
        let end = offset.checked_add(u64::try_from(len)?).context("offset overflow")?;
        ensure!(end <= size, "range exceeds file length");
        Ok(())
    }
}
impl StorageFactory for Factory {
    type Storage = RamStorage;
    fn create(&self, _: &ManagedTorrentShared, m: &TorrentMetadata) -> anyhow::Result<RamStorage> {
        let mut storage = RamStorage::new(m.file_infos.iter().map(|f| f.len).collect(), self.budget.clone());
        storage.offsets = m.file_infos.iter().map(|f| f.offset_in_torrent).collect();
        storage.rolling = self.rolling;
        storage.padding = m.file_infos.iter().map(|f| f.attrs.padding).collect();
        if let Some((pool, minimum)) = &self.elastic {
            ensure!(pool.window_quota_blocks() as u64 * BLOCK as u64 >= 4 * u64::from(m.lengths().default_piece_length()),
                "elastic guaranteed quota must hold at least four pieces");
            storage.pause_target = Some(*minimum as u64);
            let client = pool.register().map_err(|e| anyhow::anyhow!("elastic admission: {:?}", e))?;
            storage.fair_owner = self.fair.as_ref().map(|queue| queue.owner(client.clone()));
            storage.suspend_empty = self.suspend_empty;
            if !self.suspend_empty { storage.elastic = Some(client); }
        }
        if let Some(slots) = &self.slots {
            let quota = (self.budget.cap / slots.limit / BLOCK) * BLOCK;
            ensure!(quota as u64 >= 4 * u64::from(m.lengths().default_piece_length()),
                "per-torrent RAM quota must hold at least four pieces");
            storage.slot = Some(slots.acquire()?);
            storage.budget = Arc::new(Budget {
                cap: quota, used: AtomicUsize::new(0), parent: Some(self.budget.clone()),
            });
        }
        if self.rolling {
            let piece = u64::from(m.lengths().default_piece_length());
            ensure!(piece > 0 && piece % BLOCK as u64 == 0, "rolling pieces must align to RAM blocks");
            ensure!(self.budget.cap as u64 >= 4 * piece,
                "rolling RAM budget insufficient: configured {} bytes, piece {} bytes, required at least {} bytes (four pieces)",
                self.budget.cap, piece, 4 * piece);
            // Leave room for boundary pieces and delayed retirement within the
            // guaranteed quota, even when other elastic clients are active.
            let quota = self.elastic.as_ref().map(|(pool, _)| pool.window_quota_blocks() as u64 * BLOCK as u64)
                .unwrap_or(storage.budget.cap as u64);
            storage.rolling_window = Some(rolling_window_with_headroom(
                (self.budget.cap / 2) as u64, quota, piece));
        }
        Ok(storage)
    }
    fn clone_box(&self) -> BoxStorageFactory { self.clone().boxed() }
}
impl TorrentStorage for RamStorage {
    fn suspend_empty_reservation(&self) {
        if self.suspend_empty && self.blocks.lock().unwrap().is_empty() {
            if let Some(owner) = &self.fair_owner { owner.suspend(); }
        }
    }
    fn resume_reservation(&self) -> anyhow::Result<()> {
        if self.suspend_empty {
            if let Some(owner) = &self.fair_owner {
                owner.resume().map_err(|e| anyhow::anyhow!("elastic resume: {:?}", e))?;
            }
        }
        Ok(())
    }
    fn requires_piece_reservation(&self) -> bool { self.elastic.is_some() || self.fair_owner.is_some() }
    fn supports_pending_reconciliation(&self) -> bool { self.fair_owner.is_some() }
    fn retain_pending_reservations(&self, keep: &dyn Fn(u64) -> bool) {
        if let Some(owner) = &self.fair_owner { owner.retain(keep); }
    }
    fn clear_pending_reservations(&self) {
        if let Some(owner) = &self.fair_owner { owner.clear(); }
    }
    fn reservation_retry_delay(&self) -> std::time::Duration {
        if self.fair_owner.is_some() { std::time::Duration::from_millis(100) }
        else { std::time::Duration::from_secs(5) }
    }
    fn reservation_wakeup(&self) -> Option<tokio::sync::watch::Receiver<u64>> {
        self.fair_owner.as_ref().map(|o| o.subscribe()).or_else(|| self.elastic.as_ref().map(Client::subscribe))
    }
    fn try_reserve_piece(&self, start: u64, len: u64) -> bool {
        if self.elastic.is_none() && self.fair_owner.is_none() { return true; }
        let Some(end) = start.checked_add(len) else { return false; };
        if len == 0 { return false; }
        let mut blocks = self.blocks.lock().unwrap();
        let mut missing = Vec::new();
        for (file, (&offset, &size)) in self.offsets.iter().zip(&self.lengths).enumerate() {
            if self.padding.get(file) == Some(&true) { continue; }
            let lo = start.max(offset);
            let hi = end.min(offset.saturating_add(size));
            if lo >= hi { continue; }
            for index in lo / BLOCK as u64..=(hi - 1) / BLOCK as u64 {
                let key = (file, index);
                if !blocks.contains_key(&key) { missing.push(key); }
            }
        }
        if missing.is_empty() { return true; }
        let lease = match &self.fair_owner {
            Some(owner) => match owner.reserve(start, missing.len()) { Some(lease) => lease, None => return false },
            None => match self.elastic.as_ref().unwrap().reserve(missing.len()) { Ok(lease) => lease, Err(_) => return false },
        };
        let lease = Arc::new(lease);
        let mut pending = Vec::with_capacity(missing.len());
        for key in missing {
            let Ok(reservation) = self.budget.reserve() else { return false; };
            pending.push((key, Block {
                bytes: vec![0; BLOCK].into_boxed_slice(),
                _reservation: reservation, _elastic: Some(lease.clone()),
            }));
        }
        blocks.extend(pending);
        true
    }
    fn pause_trim_usage(&self) -> Option<(u64, u64)> {
        self.pause_target.map(|target| (target, (self.blocks.lock().unwrap().len() * BLOCK) as u64))
    }
    fn pause_resident_pieces(&self, piece_length: u32) -> Vec<u32> {
        if !self.rolling || piece_length == 0 { return Vec::new(); }
        let blocks = self.blocks.lock().unwrap();
        let mut pieces: Vec<u32> = blocks.keys().filter_map(|&(_, index)|
            u32::try_from(index * BLOCK as u64 / u64::from(piece_length)).ok()).collect();
        pieces.sort_unstable();
        pieces.dedup();
        pieces
    }
    fn supports_retirement(&self) -> bool { true }
    fn rolling_window_bytes(&self) -> Option<u64> {
        self.rolling_window
    }
    fn retire_file_range(&self, file: usize, offset: u64, len: usize) -> anyhow::Result<usize> {
        RamStorage::retire_file_range(self, file, offset, len)
    }
    fn init(&mut self, _: &ManagedTorrentShared, _: &TorrentMetadata) -> anyhow::Result<()> { Ok(()) }
    fn pread_exact(&self, file: usize, offset: u64, buf: &mut [u8]) -> anyhow::Result<()> {
        self.check(file, offset, buf.len())?;
        let blocks = self.blocks.lock().unwrap();
        let mut done = 0;
        while done < buf.len() {
            let at = self.offsets[file] + offset + done as u64;
            let key = (file, at / BLOCK as u64);
            let within = (at % BLOCK as u64) as usize;
            let count = (BLOCK - within).min(buf.len() - done);
            let block = blocks.get(&key).context("RAM block unavailable")?;
            buf[done..done+count].copy_from_slice(&block.bytes[within..within+count]);
            done += count;
        }
        Ok(())
    }
    fn pwrite_all(&self, file: usize, offset: u64, buf: &[u8]) -> anyhow::Result<()> {
        self.check(file, offset, buf.len())?;
        if buf.is_empty() { return Ok(()); }
        let first = (self.offsets[file] + offset) / BLOCK as u64;
        let last = (self.offsets[file] + offset + buf.len() as u64 - 1) / BLOCK as u64;
        let mut blocks = self.blocks.lock().unwrap();
        // Reserve all missing blocks before changing any existing data.
        let mut pending = Vec::new();
        for index in first..=last {
            if !blocks.contains_key(&(file, index)) {
                ensure!(self.elastic.is_none() && self.fair_owner.is_none(), "elastic write without piece reservation");
                let reservation = self.budget.reserve()?;
                pending.push(((file, index), Block {
                    bytes: vec![0; BLOCK].into_boxed_slice(), _reservation: reservation, _elastic: None,
                }));
            }
        }
        blocks.extend(pending);
        let mut done = 0;
        while done < buf.len() {
            let at = self.offsets[file] + offset + done as u64;
            let key = (file, at / BLOCK as u64);
            let within = (at % BLOCK as u64) as usize;
            let count = (BLOCK - within).min(buf.len() - done);
            blocks.get_mut(&key).unwrap().bytes[within..within+count].copy_from_slice(&buf[done..done+count]);
            done += count;
        }
        Ok(())
    }
    fn remove_file(&self, file: usize, _: &Path) -> anyhow::Result<()> {
        self.blocks.lock().unwrap().retain(|(id, _), _| *id != file);
        Ok(())
    }
    fn remove_directory_if_empty(&self, _: &Path) -> anyhow::Result<()> { Ok(()) }
    fn ensure_file_length(&self, file: usize, length: u64) -> anyhow::Result<()> {
        ensure!(self.lengths.get(file) == Some(&length), "unexpected file length");
        Ok(())
    }
    fn take(&self) -> anyhow::Result<Box<dyn TorrentStorage>> {
        let blocks = std::mem::take(&mut *self.blocks.lock().unwrap());
        Ok(Box::new(Self { lengths: self.lengths.clone(), offsets: self.offsets.clone(), rolling: self.rolling, rolling_window: self.rolling_window, blocks: Mutex::new(blocks), budget: self.budget.clone(), slot: self.slot.clone(), elastic: self.elastic.clone(), fair_owner: self.fair_owner.clone(), suspend_empty: self.suspend_empty, pause_target: self.pause_target, padding: self.padding.clone() }))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    fn storage(cap: usize) -> (Factory, RamStorage) {
        let f = Factory::new(cap);
        let s = RamStorage::new(vec![(BLOCK * 3) as u64, BLOCK as u64], f.budget.clone());
        (f, s)
    }
    #[test] fn cross_block() {
        let (f, s) = storage(BLOCK*2);
        let data = vec![37; 512];
        s.pwrite_all(0, (BLOCK-256) as u64, &data).unwrap();
        let mut out = vec![0;512];
        s.pread_exact(0, (BLOCK-256) as u64, &mut out).unwrap();
        assert_eq!(out, data);
        assert_eq!(f.used_bytes(), BLOCK*2);
        drop(s);
        assert_eq!(f.used_bytes(), 0);
    }
    #[test] fn atomic_capacity_failure() {
        let (f, s) = storage(BLOCK);
        s.pwrite_all(0, 0, &[1; 8]).unwrap();
        assert!(s.pwrite_all(0, (BLOCK-4) as u64, &[2;8]).is_err());
        let mut out = [0;8];
        s.pread_exact(0, 0, &mut out).unwrap();
        assert_eq!(out, [1;8]);
        assert_eq!(f.used_bytes(), BLOCK);
        assert!(s.pread_exact(0, BLOCK as u64, &mut out).is_err());
    }
    #[test] fn global_budget_and_take() {
        let (f, s) = storage(BLOCK);
        let other = RamStorage::new(vec![BLOCK as u64], f.budget.clone());
        s.pwrite_all(0, 0, &[4]).unwrap();
        let moved = s.take().unwrap();
        assert!(other.pwrite_all(0, 0, &[5]).is_err());
        let mut out = [0];
        assert!(s.pread_exact(0, 0, &mut out).is_err());
        moved.pread_exact(0, 0, &mut out).unwrap();
        assert_eq!(out, [4]);
        drop(moved);
        other.pwrite_all(0, 0, &[5]).unwrap();
    }
    #[test] fn rolling_retirement_and_refill() {
        let f = Factory::new(2 * BLOCK);
        let s = RamStorage::new(vec![(1000 * BLOCK) as u64], f.budget.clone());
        let data = vec![9; BLOCK];
        for i in 0..1000 {
            let offset = (i * BLOCK) as u64;
            if i >= 2 {
                assert_eq!(s.retire_file_range(0, ((i-2)*BLOCK) as u64, BLOCK).unwrap(), BLOCK);
            }
            s.pwrite_all(0, offset, &data).unwrap();
            assert!(f.used_bytes() <= 2 * BLOCK);
        }
        let mut out = [0; 8];
        assert!(s.pread_exact(0, 0, &mut out).is_err());
        s.retire_file_range(0, (998*BLOCK) as u64, 2*BLOCK).unwrap();
        s.pwrite_all(0, 0, &data).unwrap();
        s.pread_exact(0, 0, &mut out).unwrap();
        assert_eq!(out, [9; 8]);
    }
    #[test] fn retirement_preserves_partial_blocks() {
        let (f, s) = storage(2*BLOCK);
        s.pwrite_all(0, 0, &vec![3; 2*BLOCK]).unwrap();
        assert_eq!(s.retire_file_range(0, 1, 2*BLOCK-2).unwrap(), 0);
        assert_eq!(f.used_bytes(), 2*BLOCK);
        assert_eq!(s.retire_file_range(0, 0, BLOCK).unwrap(), BLOCK);
        assert_eq!(f.used_bytes(), BLOCK);
    }
    #[test] fn unaligned_file_boundary_retirement() {
        let f = Factory::new(8 * BLOCK);
        let s = RamStorage::new(vec![1000, (3 * BLOCK) as u64], f.budget.clone());
        let data = vec![7; 2 * BLOCK];
        s.pwrite_all(1, 0, &data).unwrap();
        let boundary = BLOCK as u64 - 1000;
        assert_eq!(s.retire_file_range(1, 0, boundary as usize).unwrap(), BLOCK);
        assert!(s.pread_exact(1, 0, &mut [0]).is_err());
        let mut out = [0; 8];
        s.pread_exact(1, boundary, &mut out).unwrap();
        assert_eq!(out, [7; 8]);
        assert_eq!(s.retire_file_range(1, boundary, BLOCK).unwrap(), BLOCK);
        s.pwrite_all(1, 0, &data[..boundary as usize]).unwrap();
        s.pread_exact(1, 0, &mut out).unwrap();
        assert_eq!(out, [7; 8]);
    }
    #[test] fn elastic_preallocation_borrows_and_releases() {
        let f = Factory::rolling_elastic(16 * BLOCK, 2, 4 * BLOCK).unwrap();
        let pool = &f.elastic.as_ref().unwrap().0;
        let mut a = RamStorage::new(vec![(32 * BLOCK) as u64], f.budget.clone());
        let mut b = RamStorage::new(vec![(32 * BLOCK) as u64], f.budget.clone());
        a.padding = vec![false]; b.padding = vec![false];
        a.elastic = Some(pool.register().unwrap());
        b.elastic = Some(pool.register().unwrap());
        assert!(!a.try_reserve_piece(0, (13 * BLOCK) as u64));
        assert!(a.try_reserve_piece(0, (12 * BLOCK) as u64));
        assert!(b.try_reserve_piece(0, (4 * BLOCK) as u64));
        assert!(!b.try_reserve_piece((4 * BLOCK) as u64, BLOCK as u64));
        assert_eq!(f.used_bytes(), 16 * BLOCK);
        a.pwrite_all(0, 0, &[7; 8]).unwrap();
        a.retire_file_range(0, 0, 12 * BLOCK).unwrap();
        assert_eq!(f.used_bytes(), 4 * BLOCK);
        assert!(b.try_reserve_piece((4 * BLOCK) as u64, (8 * BLOCK) as u64));
        drop(a); drop(b);
        assert_eq!(f.used_bytes(), 0);
    }
    #[test] fn shared_quota_and_slot_recovery() {
        let f = Factory::rolling_shared(8 * BLOCK, 2).unwrap();
        let slots = f.slots.as_ref().unwrap();
        let a = slots.acquire().unwrap();
        let b = slots.acquire().unwrap();
        assert!(slots.acquire().is_err());
        drop(a);
        let c = slots.acquire().unwrap();
        let local = Arc::new(Budget { cap: 2 * BLOCK, used: AtomicUsize::new(0), parent: Some(f.budget.clone()) });
        let one = local.reserve().unwrap();
        let two = local.reserve().unwrap();
        assert!(local.reserve().is_err());
        assert_eq!(f.used_bytes(), 2 * BLOCK);
        drop(one); drop(two); drop(b); drop(c);
        assert_eq!(f.used_bytes(), 0);
        assert_eq!(slots.active.load(Ordering::Acquire), 0);
    }
    #[test] fn invalid_ranges() {
        let (_, s) = storage(BLOCK);
        assert!(s.pwrite_all(9, 0, &[1]).is_err());
        assert!(s.pwrite_all(0, u64::MAX, &[1]).is_err());
        assert!(s.pread_exact(0, 0, &mut [0]).is_err());
    }
}
