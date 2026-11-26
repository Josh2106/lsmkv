//! A sharded LRU cache of decoded data blocks.
//!
//! Point lookups and scans first consult the cache, keyed by
//! `(table file number, block index)`. File numbers are never reused, so
//! entries of deleted tables can never be returned for a new table; they
//! simply age out. Each shard is an exact LRU (a hash map plus a
//! `BTreeMap` ordered by last-use tick) behind its own mutex, so threads
//! reading different blocks rarely contend.

use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use parking_lot::Mutex;

use crate::sstable::Block;

const SHARDS: usize = 16;

type Key = (u64, u32);

struct Shard {
    map: HashMap<Key, (Arc<Block>, u64)>,
    lru: BTreeMap<u64, Key>,
    tick: u64,
    used: usize,
    capacity: usize,
}

impl Shard {
    fn get(&mut self, key: &Key) -> Option<Arc<Block>> {
        let (block, last) = self.map.get_mut(key)?;
        self.lru.remove(last);
        self.tick += 1;
        *last = self.tick;
        self.lru.insert(self.tick, *key);
        Some(block.clone())
    }

    fn insert(&mut self, key: Key, block: Arc<Block>) {
        let size = block.memory_size();
        if size > self.capacity {
            return;
        }
        if let Some((old, last)) = self.map.remove(&key) {
            self.lru.remove(&last);
            self.used -= old.memory_size();
        }
        while self.used + size > self.capacity {
            let Some((_, victim)) = self.lru.pop_first() else {
                break;
            };
            if let Some((b, _)) = self.map.remove(&victim) {
                self.used -= b.memory_size();
            }
        }
        self.tick += 1;
        self.lru.insert(self.tick, key);
        self.map.insert(key, (block, self.tick));
        self.used += size;
    }
}

/// Shared block cache with a fixed byte budget.
pub(crate) struct BlockCache {
    shards: Vec<Mutex<Shard>>,
    hits: AtomicU64,
    misses: AtomicU64,
}

impl BlockCache {
    /// Creates a cache holding roughly `capacity` bytes of blocks.
    pub(crate) fn new(capacity: usize) -> Self {
        let per_shard = capacity.div_ceil(SHARDS);
        BlockCache {
            shards: (0..SHARDS)
                .map(|_| {
                    Mutex::new(Shard {
                        map: HashMap::new(),
                        lru: BTreeMap::new(),
                        tick: 0,
                        used: 0,
                        capacity: per_shard,
                    })
                })
                .collect(),
            hits: AtomicU64::new(0),
            misses: AtomicU64::new(0),
        }
    }

    fn shard(&self, key: &Key) -> &Mutex<Shard> {
        // Mix both parts so consecutive blocks of one table spread out.
        let h = key.0.wrapping_mul(0x9e37_79b9_7f4a_7c15) ^ u64::from(key.1);
        &self.shards[(h.wrapping_mul(0xff51_afd7_ed55_8ccd) >> 60) as usize % SHARDS]
    }

    pub(crate) fn get(&self, table: u64, block: u32) -> Option<Arc<Block>> {
        let key = (table, block);
        let found = self.shard(&key).lock().get(&key);
        let counter = if found.is_some() {
            &self.hits
        } else {
            &self.misses
        };
        counter.fetch_add(1, Ordering::Relaxed);
        found
    }

    pub(crate) fn insert(&self, table: u64, block: u32, value: Arc<Block>) {
        let key = (table, block);
        self.shard(&key).lock().insert(key, value);
    }

    /// `(hits, misses)` since creation.
    pub(crate) fn hit_stats(&self) -> (u64, u64) {
        (
            self.hits.load(Ordering::Relaxed),
            self.misses.load(Ordering::Relaxed),
        )
    }

    /// Bytes currently cached.
    pub(crate) fn used(&self) -> usize {
        self.shards.iter().map(|s| s.lock().used).sum()
    }
}

impl std::fmt::Debug for BlockCache {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("BlockCache")
            .field("used", &self.used())
            .finish_non_exhaustive()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::sstable::BlockBuilder;
    use bytes::Bytes;

    fn block(fill: u8, n: usize) -> Arc<Block> {
        let mut b = BlockBuilder::new();
        for i in 0..n {
            b.add(format!("key{i:04}").as_bytes(), Some(&[fill; 32]));
        }
        Arc::new(Block::decode(Bytes::from(b.finish())).unwrap())
    }

    #[test]
    fn hit_miss_and_eviction_order() {
        let one = block(1, 10).memory_size();
        // Room for three blocks in every shard.
        let cache = BlockCache::new(one * 3 * SHARDS);
        // Find keys that land in the same shard so eviction is observable.
        let same: Vec<u32> = (0..10_000u32)
            .filter(|&b| std::ptr::eq(cache.shard(&(1, b)), cache.shard(&(1, 0))))
            .take(4)
            .collect();
        for &b in &same[..3] {
            cache.insert(1, b, block(b as u8, 10));
        }
        assert!(cache.get(1, same[0]).is_some()); // same[0] is now most recent
        cache.insert(1, same[3], block(9, 10)); // evicts same[1], the LRU
        assert!(cache.get(1, same[1]).is_none());
        assert!(cache.get(1, same[0]).is_some());
        assert!(cache.get(1, same[2]).is_some());
        assert!(cache.get(1, same[3]).is_some());
        let (hits, misses) = cache.hit_stats();
        assert_eq!((hits, misses), (4, 1));
        assert!(cache.used() <= one * 3 * SHARDS);
    }

    #[test]
    fn oversized_blocks_are_not_cached() {
        let cache = BlockCache::new(SHARDS * 64);
        cache.insert(1, 0, block(1, 50));
        assert!(cache.get(1, 0).is_none());
        assert_eq!(cache.used(), 0);
    }
}
