//! Range iteration: a k-way merge over the memtables and every SSTable.
//!
//! Each source yields entries in ascending key order. Sources are ranked by
//! recency (index 0 = newest: the active memtable, then sealed memtables,
//! then L0 tables newest-first, then L1, L2, ...). A binary min-heap keyed
//! on `(key, source rank)` pops the smallest key; when several sources hold
//! the same key the newest one wins and the others are skipped.

use std::cmp::Ordering;
use std::collections::BinaryHeap;
use std::ops::Bound;
use std::sync::Arc;

use bytes::Bytes;

use crate::error::Result;
use crate::memtable::Entry;
use crate::sstable::{Table, TableIter};

/// A boxed, sendable stream of entries in ascending key order.
pub(crate) type Source = Box<dyn Iterator<Item = Result<Entry>> + Send>;

/// `true` if no key can satisfy `start <= key <= end` under the given bound
/// kinds. Used to avoid `BTreeMap::range` panics on inverted ranges.
pub(crate) fn is_empty_range(start: Bound<&[u8]>, end: Bound<&[u8]>) -> bool {
    match (start, end) {
        (Bound::Included(s), Bound::Included(e)) => s > e,
        (Bound::Included(s) | Bound::Excluded(s), Bound::Included(e) | Bound::Excluded(e)) => {
            s >= e
        }
        _ => false,
    }
}

/// `true` if `key` is beyond the upper bound `end`.
pub(crate) fn past_end(key: &[u8], end: &Bound<Bytes>) -> bool {
    match end {
        Bound::Unbounded => false,
        Bound::Included(e) => key > e.as_ref(),
        Bound::Excluded(e) => key >= e.as_ref(),
    }
}

pub(crate) fn bound_as_slice(b: &Bound<Bytes>) -> Bound<&[u8]> {
    match b {
        Bound::Included(k) => Bound::Included(k.as_ref()),
        Bound::Excluded(k) => Bound::Excluded(k.as_ref()),
        Bound::Unbounded => Bound::Unbounded,
    }
}

/// Inclusive-ish key limits for overlap checks against table ranges.
/// Excluded bounds are widened to included, which can only add tables that
/// turn out to contribute nothing; it never drops a relevant one.
pub(crate) fn bound_key(b: &Bound<Bytes>) -> Option<&[u8]> {
    match b {
        Bound::Included(k) | Bound::Excluded(k) => Some(k.as_ref()),
        Bound::Unbounded => None,
    }
}

/// Concatenates the tables of one sorted, non-overlapping level (L1+),
/// opening each table's iterator only when the previous one is exhausted.
pub(crate) struct LevelIter {
    tables: std::vec::IntoIter<Arc<Table>>,
    current: Option<TableIter>,
    start: Bound<Bytes>,
    fill_cache: bool,
}

impl LevelIter {
    /// `tables` must be sorted by key and already filtered to the range.
    pub(crate) fn new(tables: Vec<Arc<Table>>, start: Bound<Bytes>) -> Self {
        LevelIter {
            tables: tables.into_iter(),
            current: None,
            start,
            fill_cache: true,
        }
    }

    /// Controls whether blocks read through this iterator populate the
    /// block cache.
    pub(crate) fn fill_cache(mut self, fill: bool) -> Self {
        self.fill_cache = fill;
        self
    }
}

impl Iterator for LevelIter {
    type Item = Result<Entry>;

    fn next(&mut self) -> Option<Self::Item> {
        loop {
            if let Some(cur) = &mut self.current {
                if let Some(item) = cur.next() {
                    return Some(item);
                }
                self.current = None;
            }
            let table = self.tables.next()?;
            // Only the first table can start before the lower bound, but
            // seeking the rest is a cheap no-op compared to a block read.
            self.current =
                Some(TableIter::new(table, self.start.clone()).fill_cache(self.fill_cache));
        }
    }
}

struct HeapItem {
    key: Bytes,
    value: Option<Bytes>,
    rank: usize,
}

impl PartialEq for HeapItem {
    fn eq(&self, other: &Self) -> bool {
        self.cmp(other) == Ordering::Equal
    }
}
impl Eq for HeapItem {}
impl PartialOrd for HeapItem {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}
impl Ord for HeapItem {
    /// Reversed so `BinaryHeap` (a max-heap) pops the smallest key first,
    /// and for equal keys the lowest rank (newest source) first.
    fn cmp(&self, other: &Self) -> Ordering {
        other
            .key
            .cmp(&self.key)
            .then_with(|| other.rank.cmp(&self.rank))
    }
}

/// Merges ranked sources into one deduplicated, ascending stream that still
/// contains tombstones (`None` values). Compaction consumes this directly;
/// user-facing scans wrap it in [`DbIterator`].
pub(crate) struct MergingIter {
    sources: Vec<Source>,
    heap: BinaryHeap<HeapItem>,
    end: Bound<Bytes>,
    pending_error: Option<crate::Error>,
    done: bool,
}

impl MergingIter {
    /// `sources[i]` must be newer than `sources[i + 1]`.
    pub(crate) fn new(sources: Vec<Source>, end: Bound<Bytes>) -> Self {
        let mut it = MergingIter {
            heap: BinaryHeap::with_capacity(sources.len()),
            sources,
            end,
            pending_error: None,
            done: false,
        };
        for rank in 0..it.sources.len() {
            it.advance(rank);
        }
        it
    }

    /// Pulls the next entry of source `rank` into the heap.
    fn advance(&mut self, rank: usize) {
        match self.sources[rank].next() {
            Some(Ok((key, value))) => self.heap.push(HeapItem { key, value, rank }),
            Some(Err(e)) => {
                // Keep the first error; it is reported after the current entry.
                self.pending_error.get_or_insert(e);
            }
            None => {}
        }
    }
}

impl Iterator for MergingIter {
    type Item = Result<Entry>;

    fn next(&mut self) -> Option<Self::Item> {
        if self.done {
            return None;
        }
        if let Some(e) = self.pending_error.take() {
            self.done = true;
            return Some(Err(e));
        }
        let Some(top) = self.heap.pop() else {
            self.done = true;
            return None;
        };
        self.advance(top.rank);
        // Drop older versions of the same key from lower-ranked sources.
        while self.heap.peek().is_some_and(|next| next.key == top.key) {
            if let Some(dup) = self.heap.pop() {
                self.advance(dup.rank);
            }
        }
        // An error raised while refilling the heap is reported on the next
        // call, after the (valid) entry we already popped.
        if past_end(&top.key, &self.end) {
            self.done = true;
            return None;
        }
        Some(Ok((top.key, top.value)))
    }
}

/// Iterator returned by [`Db::scan`](crate::Db::scan) and
/// [`Db::iter`](crate::Db::iter).
///
/// Yields live `(key, value)` pairs in ascending key order; deleted keys
/// are skipped. The iterator reads from a consistent snapshot of the table
/// set taken at creation time plus a copy of the memtable range, so writes
/// that happen afterwards are not visible. It keeps the SSTables it needs
/// alive even if they are compacted away while it runs.
///
/// If an I/O error or corruption is hit, the error is yielded once and the
/// iterator ends.
pub struct DbIterator {
    inner: MergingIter,
}

impl DbIterator {
    pub(crate) fn new(inner: MergingIter) -> Self {
        DbIterator { inner }
    }
}

impl Iterator for DbIterator {
    type Item = Result<(Bytes, Bytes)>;

    fn next(&mut self) -> Option<Self::Item> {
        loop {
            match self.inner.next()? {
                Ok((k, Some(v))) => return Some(Ok((k, v))),
                Ok((_, None)) => continue, // tombstone
                Err(e) => return Some(Err(e)),
            }
        }
    }
}

impl std::fmt::Debug for DbIterator {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("DbIterator")
            .field("sources", &self.inner.sources.len())
            .finish_non_exhaustive()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn src(entries: &[(&str, Option<&str>)]) -> Source {
        let v: Vec<Result<Entry>> = entries
            .iter()
            .map(|(k, v)| {
                Ok((
                    Bytes::copy_from_slice(k.as_bytes()),
                    v.map(|v| Bytes::copy_from_slice(v.as_bytes())),
                ))
            })
            .collect();
        Box::new(v.into_iter())
    }

    fn collect(it: MergingIter) -> Vec<(String, Option<String>)> {
        it.map(|r| {
            let (k, v) = r.unwrap();
            (
                String::from_utf8(k.to_vec()).unwrap(),
                v.map(|v| String::from_utf8(v.to_vec()).unwrap()),
            )
        })
        .collect()
    }

    #[test]
    fn newest_source_wins() {
        let newest = src(&[("a", Some("new")), ("c", None)]);
        let older = src(&[("a", Some("old")), ("b", Some("b1")), ("c", Some("c-old"))]);
        let oldest = src(&[("b", Some("b0")), ("d", Some("d0"))]);
        let out = collect(MergingIter::new(
            vec![newest, older, oldest],
            Bound::Unbounded,
        ));
        assert_eq!(
            out,
            vec![
                ("a".into(), Some("new".into())),
                ("b".into(), Some("b1".into())),
                ("c".into(), None),
                ("d".into(), Some("d0".into())),
            ]
        );
    }

    #[test]
    fn db_iterator_hides_tombstones_and_respects_end() {
        let s = src(&[
            ("a", Some("1")),
            ("b", None),
            ("c", Some("3")),
            ("d", Some("4")),
        ]);
        let it = DbIterator::new(MergingIter::new(
            vec![s],
            Bound::Excluded(Bytes::from_static(b"d")),
        ));
        let keys: Vec<_> = it.map(|r| r.unwrap().0).collect();
        assert_eq!(
            keys,
            vec![Bytes::from_static(b"a"), Bytes::from_static(b"c")]
        );
    }

    #[test]
    fn errors_are_surfaced_once() {
        let bad: Source = Box::new(
            vec![
                Ok((Bytes::from_static(b"a"), Some(Bytes::from_static(b"1")))),
                Err(crate::Error::corruption("boom")),
            ]
            .into_iter(),
        );
        let mut it = MergingIter::new(vec![bad], Bound::Unbounded);
        assert!(it.next().unwrap().is_ok());
        assert!(it.next().unwrap().is_err());
        assert!(it.next().is_none());
    }

    #[test]
    fn empty_range_detection() {
        use Bound::*;
        assert!(is_empty_range(Included(b"b"), Included(b"a")));
        assert!(!is_empty_range(Included(b"a"), Included(b"a")));
        assert!(is_empty_range(Included(b"a"), Excluded(b"a")));
        assert!(is_empty_range(Excluded(b"a"), Excluded(b"a")));
        assert!(!is_empty_range(Unbounded, Excluded(b"a")));
    }
}
