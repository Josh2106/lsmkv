//! An immutable snapshot of the live SSTables, organised by level.
//!
//! * **L0** holds freshly flushed tables whose key ranges may overlap. They
//!   are kept in file-number order (oldest first) and searched newest-first.
//! * **L1..L6** each hold tables with disjoint key ranges sorted by their
//!   smallest key, so at most one table per level can contain a given key.
//!
//! A `Version` is never mutated; flushes and compactions build a new one
//! and swap it in, so readers holding an `Arc<Version>` see a stable view.

use std::ops::Bound;
use std::sync::Arc;

use bytes::Bytes;

use crate::error::Result;
use crate::iterator::{LevelIter, Source, bound_key};
use crate::options::Options;
use crate::sstable::{Table, TableIter};

/// The set of live tables at one point in time.
#[derive(Debug, Clone)]
pub(crate) struct Version {
    pub levels: Vec<Vec<Arc<Table>>>,
}

impl Version {
    /// Builds a version from per-level table lists, normalising order.
    pub(crate) fn from_levels(mut levels: Vec<Vec<Arc<Table>>>) -> Self {
        levels.resize(Options::NUM_LEVELS, Vec::new());
        for (l, tables) in levels.iter_mut().enumerate() {
            sort_level(l, tables);
        }
        Version { levels }
    }

    /// Returns a new version with `deleted` removed and `added` inserted.
    pub(crate) fn apply(&self, deleted: &[(usize, u64)], added: &[(usize, Arc<Table>)]) -> Self {
        let mut levels = self.levels.clone();
        for &(level, number) in deleted {
            levels[level].retain(|t| t.number() != number);
        }
        for (level, table) in added {
            levels[*level].push(table.clone());
        }
        Version::from_levels(levels)
    }

    pub(crate) fn num_files(&self, level: usize) -> usize {
        self.levels[level].len()
    }

    pub(crate) fn level_bytes(&self, level: usize) -> u64 {
        self.levels[level].iter().map(|t| t.file_size()).sum()
    }

    /// Point lookup across all levels, newest data first.
    pub(crate) fn get(&self, key: &[u8]) -> Result<Option<Option<Bytes>>> {
        for table in self.levels[0].iter().rev() {
            if let Some(v) = table.get(key)? {
                return Ok(Some(v));
            }
        }
        for tables in &self.levels[1..] {
            let i = tables.partition_point(|t| t.largest().as_ref() < key);
            if let Some(t) = tables.get(i)
                && t.smallest().as_ref() <= key
                && let Some(v) = t.get(key)?
            {
                return Ok(Some(v));
            }
        }
        Ok(None)
    }

    /// Tables at `level` whose range intersects `[start, end]`
    /// (`None` = unbounded).
    pub(crate) fn overlapping(
        &self,
        level: usize,
        start: Option<&[u8]>,
        end: Option<&[u8]>,
    ) -> Vec<Arc<Table>> {
        self.levels[level]
            .iter()
            .filter(|t| t.overlaps(start, end))
            .cloned()
            .collect()
    }

    /// Iterator sources for a range scan, ranked newest first.
    pub(crate) fn sources(&self, start: &Bound<Bytes>, end: &Bound<Bytes>) -> Vec<Source> {
        let (lo, hi) = (bound_key(start), bound_key(end));
        let mut out: Vec<Source> = Vec::new();
        for t in self.levels[0].iter().rev() {
            if t.overlaps(lo, hi) {
                out.push(Box::new(TableIter::new(t.clone(), start.clone())));
            }
        }
        for level in 1..Options::NUM_LEVELS {
            let tables = self.overlapping(level, lo, hi);
            if !tables.is_empty() {
                out.push(Box::new(LevelIter::new(tables, start.clone())));
            }
        }
        out
    }
}

fn sort_level(level: usize, tables: &mut [Arc<Table>]) {
    if level == 0 {
        tables.sort_by_key(|t| t.number());
    } else {
        tables.sort_by(|a, b| a.smallest().cmp(b.smallest()));
    }
}
