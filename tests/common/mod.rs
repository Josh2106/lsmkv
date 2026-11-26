//! Helpers shared by the integration tests.
#![allow(dead_code)]

use lsmkv::Options;

/// SplitMix64: a tiny, deterministic PRNG. Tests print their seed so any
/// failure can be replayed exactly.
#[derive(Debug, Clone)]
pub struct Rng(u64);

impl Rng {
    pub fn new(seed: u64) -> Self {
        Rng(seed)
    }

    pub fn next_u64(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9e37_79b9_7f4a_7c15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
        z ^ (z >> 31)
    }

    /// Uniform in `0..n` (`n > 0`).
    pub fn below(&mut self, n: u64) -> u64 {
        self.next_u64() % n
    }

    pub fn chance(&mut self, percent: u64) -> bool {
        self.below(100) < percent
    }

    pub fn bytes(&mut self, len: usize) -> Vec<u8> {
        (0..len).map(|_| self.next_u64() as u8).collect()
    }
}

/// Options with tiny memtables and levels so that a few thousand writes
/// exercise flushes and multi-level compactions.
pub fn tiny_options(background: bool) -> Options {
    Options {
        memtable_size: 8 << 10,
        block_size: 512,
        target_file_size: 16 << 10,
        max_bytes_for_level_base: 64 << 10,
        level_size_multiplier: 4,
        l0_compaction_trigger: 3,
        l0_stop_writes_trigger: 8,
        background_compaction: background,
        ..Options::default()
    }
}

pub fn key(i: u64) -> Vec<u8> {
    format!("key{i:08}").into_bytes()
}

/// Reads the seed from `LSMKV_TEST_SEED` or uses `default`.
pub fn seed(default: u64) -> u64 {
    std::env::var("LSMKV_TEST_SEED")
        .ok()
        .and_then(|s| s.parse().ok())
        .unwrap_or(default)
}
