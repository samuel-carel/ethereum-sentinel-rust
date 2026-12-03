use std::collections::{HashSet, VecDeque};

/// A bounded set of hashes with first-in, first-out eviction.
///
/// Used to remember which transactions a given peer already knows (it sent or
/// announced them to us, or we sent them to it), so we never send a
/// transaction back to a peer that has it. Geth keeps the same kind of
/// per-peer set, capped at 32,768 entries.
#[derive(Debug)]
pub struct KnownSet {
    capacity: usize,
    set: HashSet<[u8; 32]>,
    order: VecDeque<[u8; 32]>,
}

impl KnownSet {
    pub fn new(capacity: usize) -> Self {
        Self {
            capacity: capacity.max(1),
            set: HashSet::new(),
            order: VecDeque::new(),
        }
    }

    pub fn contains(&self, hash: &[u8; 32]) -> bool {
        self.set.contains(hash)
    }

    /// Inserts a hash, evicting the oldest entry when full. Returns `true` if
    /// the hash was not already present.
    pub fn insert(&mut self, hash: [u8; 32]) -> bool {
        if !self.set.insert(hash) {
            return false;
        }
        self.order.push_back(hash);
        while self.order.len() > self.capacity {
            if let Some(oldest) = self.order.pop_front() {
                self.set.remove(&oldest);
            }
        }
        true
    }

    pub fn len(&self) -> usize {
        self.set.len()
    }

    pub fn is_empty(&self) -> bool {
        self.set.is_empty()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn evicts_oldest_entry_when_full() {
        let mut known = KnownSet::new(2);
        assert!(known.insert([1; 32]));
        assert!(known.insert([2; 32]));
        assert!(!known.insert([2; 32]));
        assert!(known.insert([3; 32]));
        assert_eq!(known.len(), 2);
        assert!(!known.contains(&[1; 32]));
        assert!(known.contains(&[2; 32]));
        assert!(known.contains(&[3; 32]));
    }
}
