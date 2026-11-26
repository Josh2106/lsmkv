//! In-memory write buffer.
//!
//! The memtable is a `BTreeMap<Bytes, Option<Bytes>>` behind a
//! `parking_lot::RwLock`; `None` values are tombstones. See the README for
//! why a B-tree was chosen over a skip list: writes are already serialised
//! by the WAL mutex, so the main advantage of a lock-free skip list
//! (concurrent inserts) would not buy anything, while the B-tree is in
//! `std`, cache friendly and needs no `unsafe`.

use std::collections::BTreeMap;
use std::ops::Bound;
use std::sync::atomic::{AtomicUsize, Ordering};

use bytes::Bytes;
use parking_lot::RwLock;

use crate::batch::WriteBatch;

/// A key and its value, or `None` for a tombstone.
pub(crate) type Entry = (Bytes, Option<Bytes>);

/// Per-entry bookkeeping overhead added to the size estimate, roughly the
/// cost of a B-tree slot plus two `Bytes` headers.
const ENTRY_OVERHEAD: usize = 48;

/// A sorted, concurrently readable write buffer.
pub(crate) struct MemTable {
    map: RwLock<BTreeMap<Bytes, Option<Bytes>>>,
    approximate_size: AtomicUsize,
    /// File number of the WAL that holds this memtable's contents.
    wal_number: u64,
}

impl MemTable {
    pub(crate) fn new(wal_number: u64) -> Self {
        MemTable {
            map: RwLock::new(BTreeMap::new()),
            approximate_size: AtomicUsize::new(0),
            wal_number,
        }
    }

    /// Applies every operation of `batch` under a single write lock, so
    /// readers never observe half a batch.
    pub(crate) fn apply(&self, batch: &WriteBatch) {
        let mut added = 0usize;
        let mut map = self.map.write();
        for (key, value) in batch.ops() {
            let new_len = value.as_ref().map_or(0, Bytes::len);
            match map.insert(key.clone(), value.clone()) {
                Some(old) => {
                    // Key already present: only the value size changes. The
                    // estimate never shrinks, which keeps it monotonic and
                    // cheap; it is an upper bound.
                    let old_len = old.as_ref().map_or(0, Bytes::len);
                    added += new_len.saturating_sub(old_len);
                }
                None => added += key.len() + new_len + ENTRY_OVERHEAD,
            }
        }
        drop(map);
        self.approximate_size.fetch_add(added, Ordering::Relaxed);
    }

    /// Looks up `key`. `Some(None)` means "deleted here" and must stop the
    /// search; `None` means "not in this memtable".
    pub(crate) fn get(&self, key: &[u8]) -> Option<Option<Bytes>> {
        self.map.read().get(key).cloned()
    }

    /// Approximate memory footprint in bytes.
    pub(crate) fn approximate_size(&self) -> usize {
        self.approximate_size.load(Ordering::Relaxed)
    }

    pub(crate) fn len(&self) -> usize {
        self.map.read().len()
    }

    pub(crate) fn is_empty(&self) -> bool {
        self.map.read().is_empty()
    }

    pub(crate) fn wal_number(&self) -> u64 {
        self.wal_number
    }

    /// Copies the entries within `(start, end)` out of the memtable.
    ///
    /// Iterators work on this point-in-time copy so they never hold the
    /// memtable lock while the caller consumes them. `Bytes` clones are
    /// reference-count bumps, so the copy costs one allocation per entry
    /// slot rather than copying keys and values.
    pub(crate) fn range(&self, start: Bound<&[u8]>, end: Bound<&[u8]>) -> Vec<Entry> {
        // BTreeMap::range panics on inverted ranges; treat them as empty.
        if crate::iterator::is_empty_range(start, end) {
            return Vec::new();
        }
        self.map
            .read()
            .range::<[u8], _>((start, end))
            .map(|(k, v)| (k.clone(), v.clone()))
            .collect()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn b(s: &str) -> Bytes {
        Bytes::copy_from_slice(s.as_bytes())
    }

    #[test]
    fn put_get_delete() {
        let m = MemTable::new(1);
        let mut batch = WriteBatch::new();
        batch.put("a", "1").put("b", "2").delete("c");
        m.apply(&batch);
        assert_eq!(m.get(b"a"), Some(Some(b("1"))));
        assert_eq!(m.get(b"c"), Some(None));
        assert_eq!(m.get(b"zz"), None);
        let mut batch = WriteBatch::new();
        batch.delete("a");
        m.apply(&batch);
        assert_eq!(m.get(b"a"), Some(None));
        assert_eq!(m.len(), 3);
        assert!(m.approximate_size() > 0);
    }

    #[test]
    fn range_respects_bounds_and_handles_inverted_ranges() {
        let m = MemTable::new(1);
        let mut batch = WriteBatch::new();
        for k in ["a", "b", "c", "d"] {
            batch.put(k, k);
        }
        m.apply(&batch);
        let keys = |v: Vec<Entry>| v.into_iter().map(|(k, _)| k).collect::<Vec<_>>();
        assert_eq!(
            keys(m.range(Bound::Included(b"b"), Bound::Excluded(b"d"))),
            vec![b("b"), b("c")]
        );
        assert_eq!(
            keys(m.range(Bound::Excluded(b"a"), Bound::Unbounded)),
            vec![b("b"), b("c"), b("d")]
        );
        assert!(
            m.range(Bound::Included(b"d"), Bound::Included(b"a"))
                .is_empty()
        );
        assert!(
            m.range(Bound::Included(b"b"), Bound::Excluded(b"b"))
                .is_empty()
        );
        assert_eq!(
            keys(m.range(Bound::Included(b"b"), Bound::Included(b"b"))),
            vec![b("b")]
        );
    }
}
