use ethereum_protocol::Transaction;
use std::collections::{HashMap, VecDeque};
use std::sync::Arc;
use std::time::{Duration, Instant};

/// What the sentinel remembers about one transaction hash.
#[derive(Clone, Debug)]
pub struct SeenEntry {
    /// When the hash was first observed (announcement or full body).
    pub first_seen: Instant,
    /// Node ID of the peer that told us first.
    pub first_peer: [u8; 64],
    /// Transaction type, from the announcement or the body.
    pub tx_type: Option<u8>,
    /// Encoded size in bytes, from the announcement or the body.
    pub size: Option<u32>,
    /// Number of times the hash was announced to us.
    pub announcements: u32,
    /// Number of times the full transaction was delivered to us.
    pub deliveries: u32,
    /// The full transaction, once received. Shared so relaying does not copy it.
    pub body: Option<Arc<Transaction>>,
}

/// Bounded, time-limited memory of observed transaction hashes.
///
/// Entries are evicted oldest-first when either the capacity is exceeded or
/// the entry is older than the time-to-live. Both limits keep memory bounded
/// on mainnet, where hundreds of thousands of transactions pass every day.
#[derive(Debug)]
pub struct SeenCache {
    capacity: usize,
    ttl: Duration,
    entries: HashMap<[u8; 32], SeenEntry>,
    order: VecDeque<[u8; 32]>,
    evicted: u64,
}

impl SeenCache {
    pub fn new(capacity: usize, ttl: Duration) -> Self {
        Self {
            capacity: capacity.max(1),
            ttl,
            entries: HashMap::new(),
            order: VecDeque::new(),
            evicted: 0,
        }
    }

    pub fn get(&self, hash: &[u8; 32]) -> Option<&SeenEntry> {
        self.entries.get(hash)
    }

    pub fn get_mut(&mut self, hash: &[u8; 32]) -> Option<&mut SeenEntry> {
        self.entries.get_mut(hash)
    }

    pub fn contains(&self, hash: &[u8; 32]) -> bool {
        self.entries.contains_key(hash)
    }

    /// Inserts a newly observed hash. Returns `false` (and changes nothing) if
    /// the hash is already known.
    pub fn insert(&mut self, hash: [u8; 32], entry: SeenEntry) -> bool {
        if self.entries.contains_key(&hash) {
            return false;
        }
        self.entries.insert(hash, entry);
        self.order.push_back(hash);
        while self.order.len() > self.capacity {
            self.evict_oldest();
        }
        true
    }

    /// Removes entries older than the time-to-live. Returns how many were removed.
    pub fn expire(&mut self, now: Instant) -> usize {
        let mut removed = 0;
        while let Some(oldest) = self.order.front() {
            let expired = self
                .entries
                .get(oldest)
                .is_none_or(|entry| now.saturating_duration_since(entry.first_seen) >= self.ttl);
            if !expired {
                break;
            }
            self.evict_oldest();
            removed += 1;
        }
        removed
    }

    fn evict_oldest(&mut self) {
        if let Some(oldest) = self.order.pop_front()
            && self.entries.remove(&oldest).is_some()
        {
            self.evicted += 1;
        }
    }

    pub fn len(&self) -> usize {
        self.entries.len()
    }

    pub fn is_empty(&self) -> bool {
        self.entries.is_empty()
    }

    /// Total number of entries evicted since creation (capacity or TTL).
    pub fn evicted(&self) -> u64 {
        self.evicted
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn entry(first_seen: Instant) -> SeenEntry {
        SeenEntry {
            first_seen,
            first_peer: [0; 64],
            tx_type: None,
            size: None,
            announcements: 1,
            deliveries: 0,
            body: None,
        }
    }

    #[test]
    fn rejects_duplicate_insert() {
        let now = Instant::now();
        let mut cache = SeenCache::new(10, Duration::from_secs(60));
        assert!(cache.insert([1; 32], entry(now)));
        assert!(!cache.insert([1; 32], entry(now)));
        assert_eq!(cache.len(), 1);
    }

    #[test]
    fn evicts_oldest_when_capacity_exceeded() {
        let now = Instant::now();
        let mut cache = SeenCache::new(2, Duration::from_secs(60));
        cache.insert([1; 32], entry(now));
        cache.insert([2; 32], entry(now));
        cache.insert([3; 32], entry(now));
        assert_eq!(cache.len(), 2);
        assert!(!cache.contains(&[1; 32]));
        assert_eq!(cache.evicted(), 1);
    }

    #[test]
    fn expires_entries_older_than_ttl() {
        let start = Instant::now();
        let mut cache = SeenCache::new(10, Duration::from_secs(60));
        cache.insert([1; 32], entry(start));
        cache.insert([2; 32], entry(start + Duration::from_secs(30)));
        assert_eq!(cache.expire(start + Duration::from_secs(59)), 0);
        assert_eq!(cache.expire(start + Duration::from_secs(61)), 1);
        assert!(!cache.contains(&[1; 32]));
        assert!(cache.contains(&[2; 32]));
        assert_eq!(cache.expire(start + Duration::from_secs(100)), 1);
        assert!(cache.is_empty());
    }
}
