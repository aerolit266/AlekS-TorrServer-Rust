//! Experimental bounded piece cache. Not yet connected to librqbit.
use std::collections::BTreeMap;

pub struct RamWindow {
    limit: usize,
    used: usize,
    pieces: BTreeMap<u64, Vec<u8>>,
}
impl RamWindow {
    pub fn new(limit: usize) -> Self {
        Self { limit, used: 0, pieces: BTreeMap::new() }
    }
    pub fn used(&self) -> usize { self.used }
    pub fn get(&self, index: u64) -> Option<&[u8]> {
        self.pieces.get(&index).map(Vec::as_slice)
    }
    pub fn retain_window(&mut self, first: u64, last: u64) {
        self.pieces.retain(|i, bytes| {
            let keep = *i >= first && *i <= last;
            if !keep { self.used -= bytes.len(); }
            keep
        });
    }
    // Backpressure rather than evicting pieces still required by a reader.
    pub fn insert(&mut self, index: u64, bytes: Vec<u8>) -> Result<(), Vec<u8>> {
        let old = self.pieces.get(&index).map_or(0, Vec::len);
        if bytes.len() > self.limit.saturating_sub(self.used - old) {
            return Err(bytes);
        }
        self.used = self.used - old + bytes.len();
        self.pieces.insert(index, bytes);
        Ok(())
    }
}
#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn bounded_and_reclaims_behind() {
        let mut c = RamWindow::new(8);
        c.insert(0, vec![1;4]).unwrap();
        c.insert(1, vec![2;4]).unwrap();
        assert!(c.insert(2, vec![3;4]).is_err());
        c.retain_window(1, 2);
        assert!(c.get(0).is_none());
        c.insert(2, vec![3;4]).unwrap();
        assert_eq!(c.used(), 8);
        assert_eq!(c.get(1), Some(&[2;4][..]));
    }
    #[test]
    fn replacement_and_seek() {
        let mut c = RamWindow::new(8);
        c.insert(1, vec![0;8]).unwrap();
        c.insert(1, vec![1;2]).unwrap();
        assert_eq!(c.used(), 2);
        c.retain_window(100, 110);
        assert_eq!(c.used(), 0);
        assert!(c.insert(100, vec![0;9]).is_err());
    }
}
