//! Leveled compaction.
//!
//! Each level `n >= 1` has a byte budget `max_bytes_for_level_base *
//! multiplier^(n-1)`; L0 is budgeted by file count. A level's *score* is
//! its usage divided by its budget, and the level with the highest score
//! `>= 1` is compacted next:
//!
//! * **L0 -> L1**: all L0 files (they may overlap each other) are merged
//!   with every L1 file they overlap.
//! * **Ln -> Ln+1**: one file is picked round-robin (a per-level
//!   "compaction pointer" remembers where the last one ended) and merged
//!   with the overlapping files of the next level. If nothing overlaps, the
//!   file is *moved* by a manifest edit without rewriting any bytes.
//!
//! Merging uses the same k-way [`MergingIter`] as range scans, so the
//! newest version of each key wins. Tombstones are dropped only when no
//! deeper level could still hold an older value for the key.

use std::ops::Bound;
use std::path::Path;
use std::sync::Arc;

use bytes::Bytes;

use crate::error::Result;
use crate::iterator::{LevelIter, MergingIter, Source};
use crate::options::Options;
use crate::sstable::{Table, TableBuilder, TableInfo, TableIter};
use crate::version::Version;

/// A chosen unit of compaction work.
#[derive(Debug)]
pub(crate) struct CompactionTask {
    /// Source level.
    pub level: usize,
    /// Files taken from `level`.
    pub inputs: Vec<Arc<Table>>,
    /// Overlapping files taken from `level + 1`.
    pub next_inputs: Vec<Arc<Table>>,
}

/// Per-level compaction pressure; `>= 1.0` means the level needs work.
pub(crate) fn level_score(version: &Version, opts: &Options, level: usize) -> f64 {
    if level == 0 {
        version.num_files(0) as f64 / opts.l0_compaction_trigger as f64
    } else {
        version.level_bytes(level) as f64 / opts.max_bytes_for_level(level) as f64
    }
}

/// Picks the most urgent compaction, if any level is over budget.
pub(crate) fn pick(
    version: &Version,
    opts: &Options,
    pointers: &[Option<Bytes>],
) -> Option<CompactionTask> {
    // The last level has nowhere to go.
    let (level, score) = (0..Options::NUM_LEVELS - 1)
        .map(|l| (l, level_score(version, opts, l)))
        .max_by(|a, b| a.1.total_cmp(&b.1))?;
    if score < 1.0 {
        return None;
    }

    let inputs: Vec<Arc<Table>> = if level == 0 {
        version.levels[0].clone()
    } else {
        let tables = &version.levels[level];
        let after = pointers.get(level).and_then(|p| p.as_ref());
        let pick = after
            .and_then(|p| tables.iter().find(|t| t.smallest() > p))
            .or_else(|| tables.first())?;
        vec![pick.clone()]
    };
    let (lo, hi) = key_range(&inputs)?;
    let next_inputs = version.overlapping(level + 1, Some(&lo), Some(&hi));
    Some(CompactionTask {
        level,
        inputs,
        next_inputs,
    })
}

/// Smallest and largest key covered by `tables`.
fn key_range(tables: &[Arc<Table>]) -> Option<(Bytes, Bytes)> {
    let lo = tables.iter().map(|t| t.smallest()).min()?.clone();
    let hi = tables.iter().map(|t| t.largest()).max()?.clone();
    Some((lo, hi))
}

impl CompactionTask {
    pub(crate) fn output_level(&self) -> usize {
        self.level + 1
    }

    /// A single Ln file with no overlap below can simply change level.
    /// (Not done for L0, whose files may overlap each other.)
    pub(crate) fn is_trivial_move(&self) -> bool {
        self.level > 0 && self.inputs.len() == 1 && self.next_inputs.is_empty()
    }

    /// Largest key of the inputs; the next round-robin pick starts after it.
    pub(crate) fn largest_input_key(&self) -> Option<Bytes> {
        key_range(&self.inputs).map(|(_, hi)| hi)
    }

    /// `(level, file number)` of every input, for the manifest edit.
    pub(crate) fn deleted_files(&self) -> Vec<(usize, u64)> {
        let mut out: Vec<_> = self
            .inputs
            .iter()
            .map(|t| (self.level, t.number()))
            .collect();
        out.extend(
            self.next_inputs
                .iter()
                .map(|t| (self.level + 1, t.number())),
        );
        out
    }

    pub(crate) fn input_bytes(&self) -> u64 {
        self.inputs
            .iter()
            .chain(&self.next_inputs)
            .map(|t| t.file_size())
            .sum()
    }

    /// Sources ranked newest-first: inputs from `level` (newest L0 file
    /// first) and then the older next-level files as one sorted run.
    fn sources(&self) -> Vec<Source> {
        let mut out: Vec<Source> = Vec::new();
        let mut inputs = self.inputs.clone();
        inputs.sort_by_key(|t| std::cmp::Reverse(t.number()));
        if self.level == 0 {
            for t in inputs {
                out.push(Box::new(
                    TableIter::new(t, Bound::Unbounded).fill_cache(false),
                ));
            }
        } else {
            out.push(Box::new(
                LevelIter::new(inputs, Bound::Unbounded).fill_cache(false),
            ));
        }
        if !self.next_inputs.is_empty() {
            out.push(Box::new(
                LevelIter::new(self.next_inputs.clone(), Bound::Unbounded).fill_cache(false),
            ));
        }
        out
    }
}

/// A table written by a compaction.
#[derive(Debug)]
pub(crate) struct OutputTable {
    pub number: u64,
    pub info: TableInfo,
}

/// Merges the task's inputs into new tables at the output level.
///
/// `new_file` allocates a file number and returns the path to write. On
/// error, any partially written outputs are removed.
pub(crate) fn run(
    task: &CompactionTask,
    version: &Version,
    opts: &Options,
    mut new_file: impl FnMut() -> (u64, std::path::PathBuf),
) -> Result<Vec<OutputTable>> {
    let out_level = task.output_level();
    // Tombstones can be discarded only if no deeper level may still hold
    // an older value they are shadowing.
    let all: Vec<Arc<Table>> = task
        .inputs
        .iter()
        .chain(&task.next_inputs)
        .cloned()
        .collect();
    let drop_tombstones = key_range(&all).is_some_and(|(lo, hi)| {
        (out_level + 1..Options::NUM_LEVELS)
            .all(|l| version.overlapping(l, Some(&lo), Some(&hi)).is_empty())
    });

    let mut outputs: Vec<(u64, std::path::PathBuf, Option<TableInfo>)> = Vec::new();
    let result = (|| -> Result<()> {
        let mut builder: Option<TableBuilder> = None;
        for item in MergingIter::new(task.sources(), Bound::Unbounded) {
            let (key, value) = item?;
            if value.is_none() && drop_tombstones {
                continue;
            }
            let b = match &mut builder {
                Some(b) => b,
                None => {
                    let (number, path) = new_file();
                    outputs.push((number, path.clone(), None));
                    builder.insert(TableBuilder::create(
                        &path,
                        opts.block_size,
                        opts.bloom_bits_per_key,
                    )?)
                }
            };
            b.add(&key, value.as_deref())?;
            if b.estimated_size() >= opts.target_file_size
                && let Some(done) = builder.take()
            {
                finish_into(done, &mut outputs)?;
            }
        }
        if let Some(done) = builder.take() {
            finish_into(done, &mut outputs)?;
        }
        Ok(())
    })();

    match result {
        Ok(()) => Ok(outputs
            .into_iter()
            .filter_map(|(number, _, info)| info.map(|info| OutputTable { number, info }))
            .collect()),
        Err(e) => {
            for (_, path, _) in &outputs {
                let _ = std::fs::remove_file(path);
            }
            Err(e)
        }
    }
}

fn finish_into(
    builder: TableBuilder,
    outputs: &mut [(u64, std::path::PathBuf, Option<TableInfo>)],
) -> Result<()> {
    let path: &Path = builder.path();
    let path = path.to_path_buf();
    let info = builder.finish()?;
    if let Some(slot) = outputs.iter_mut().rev().find(|o| o.1 == path) {
        slot.2 = Some(info);
    }
    Ok(())
}
