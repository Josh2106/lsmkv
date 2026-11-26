//! Tunable knobs for a [`Db`](crate::Db).

/// Configuration for opening a database.
///
/// The defaults are tuned for a laptop-sized workload: 4 MiB memtables,
/// 4 KiB data blocks, 10 bloom bits per key (~1% false positives), a 32 MiB
/// block cache and a leveled layout whose first level holds 10 MiB.
#[derive(Debug, Clone)]
pub struct Options {
    /// Create the directory and an empty database if none exists.
    pub create_if_missing: bool,
    /// Approximate memtable size (keys + values + overhead) that triggers a
    /// flush to an L0 SSTable.
    pub memtable_size: usize,
    /// Maximum number of sealed memtables waiting to be flushed before
    /// writers are stalled.
    pub max_immutable_memtables: usize,
    /// Target uncompressed size of an SSTable data block.
    pub block_size: usize,
    /// Bloom filter bits allocated per key. `0` disables bloom filters.
    pub bloom_bits_per_key: usize,
    /// Capacity in bytes of the shared LRU cache of decoded data blocks.
    /// `0` disables the cache.
    pub block_cache_size: usize,
    /// Number of L0 files that triggers an L0 -> L1 compaction.
    pub l0_compaction_trigger: usize,
    /// Number of L0 files at which writers stall until compaction catches up.
    pub l0_stop_writes_trigger: usize,
    /// Maximum total size of L1. Each deeper level is `level_size_multiplier`
    /// times larger than the previous one.
    pub max_bytes_for_level_base: u64,
    /// Growth factor between adjacent levels.
    pub level_size_multiplier: u64,
    /// Compaction output files are cut once they reach this size.
    pub target_file_size: u64,
    /// `fsync` the write-ahead log after every write. Without it a write is
    /// durable against process crashes (it reached the OS) but not against
    /// power loss.
    pub sync_writes: bool,
    /// Run flushes and compactions on a background thread. When disabled
    /// they only happen through [`Db::flush`](crate::Db::flush) and
    /// [`Db::compact`](crate::Db::compact), which is handy for tests.
    pub background_compaction: bool,
}

impl Default for Options {
    fn default() -> Self {
        Options {
            create_if_missing: true,
            memtable_size: 4 << 20,
            max_immutable_memtables: 2,
            block_size: 4 << 10,
            bloom_bits_per_key: 10,
            block_cache_size: 32 << 20,
            l0_compaction_trigger: 4,
            l0_stop_writes_trigger: 12,
            max_bytes_for_level_base: 10 << 20,
            level_size_multiplier: 10,
            target_file_size: 2 << 20,
            sync_writes: false,
            background_compaction: true,
        }
    }
}

impl Options {
    /// Maximum number of levels (L0 .. L6).
    pub const NUM_LEVELS: usize = 7;

    /// Byte budget for `level` (only meaningful for `level >= 1`).
    pub fn max_bytes_for_level(&self, level: usize) -> u64 {
        let mut bytes = self.max_bytes_for_level_base;
        for _ in 1..level {
            bytes = bytes.saturating_mul(self.level_size_multiplier);
        }
        bytes
    }

    pub(crate) fn validate(&self) -> crate::Result<()> {
        let bad = |m: &str| Err(crate::Error::InvalidArgument(m.to_string()));
        if self.memtable_size < 1024 {
            return bad("memtable_size must be at least 1 KiB");
        }
        if self.block_size < 64 {
            return bad("block_size must be at least 64 bytes");
        }
        if self.max_immutable_memtables == 0 {
            return bad("max_immutable_memtables must be at least 1");
        }
        if self.l0_compaction_trigger == 0
            || self.l0_stop_writes_trigger < self.l0_compaction_trigger
        {
            return bad("l0_stop_writes_trigger must be >= l0_compaction_trigger >= 1");
        }
        if self.level_size_multiplier < 2 {
            return bad("level_size_multiplier must be at least 2");
        }
        if self.target_file_size < 1024 {
            return bad("target_file_size must be at least 1 KiB");
        }
        Ok(())
    }
}
