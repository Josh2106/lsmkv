//! Data blocks: the unit of I/O inside an SSTable.
//!
//! ```text
//! +-------------------------------------------------------------+
//! | entry 0 | entry 1 | ... | entry n-1                         |
//! +-------------------------------------------------------------+
//! | offset[0] u32 | offset[1] u32 | ... | offset[n-1] u32 | n u32 |
//! +-------------------------------------------------------------+
//!
//! entry := key_len u32 | value_len u32 | key | value
//!          value_len == u32::MAX marks a tombstone (no value bytes)
//! ```
//!
//! The trailing offset array lets a reader binary-search a block without
//! scanning it. On disk each block is followed by a CRC32 of its bytes
//! (handled by the table reader/builder, not here).

use std::cmp::Ordering;

use bytes::Bytes;

use crate::coding::{put_u32, read_u32};
use crate::error::{Error, Result};
use crate::memtable::Entry;

/// Sentinel `value_len` for tombstones.
const TOMBSTONE: u32 = u32::MAX;
const ENTRY_HEADER: usize = 8;

/// Accumulates sorted entries into a block.
#[derive(Default)]
pub(crate) struct BlockBuilder {
    buf: Vec<u8>,
    offsets: Vec<u32>,
}

impl BlockBuilder {
    pub(crate) fn new() -> Self {
        Self::default()
    }

    /// Appends an entry. The caller guarantees keys arrive in strictly
    /// increasing order and that lengths fit in `u32` (checked by the table
    /// builder).
    pub(crate) fn add(&mut self, key: &[u8], value: Option<&[u8]>) {
        self.offsets.push(self.buf.len() as u32);
        put_u32(&mut self.buf, key.len() as u32);
        match value {
            Some(v) => put_u32(&mut self.buf, v.len() as u32),
            None => put_u32(&mut self.buf, TOMBSTONE),
        }
        self.buf.extend_from_slice(key);
        if let Some(v) = value {
            self.buf.extend_from_slice(v);
        }
    }

    /// Size the block would have if finished now.
    pub(crate) fn estimated_size(&self) -> usize {
        self.buf.len() + 4 * self.offsets.len() + 4
    }

    pub(crate) fn is_empty(&self) -> bool {
        self.offsets.is_empty()
    }

    /// Serialises the block and resets the builder for reuse.
    pub(crate) fn finish(&mut self) -> Vec<u8> {
        let mut out = std::mem::take(&mut self.buf);
        for &off in &self.offsets {
            put_u32(&mut out, off);
        }
        put_u32(&mut out, self.offsets.len() as u32);
        self.offsets.clear();
        out
    }
}

/// `(key_start, key_end, Some((value_start, value_end)))` offsets of one
/// entry inside the block buffer; `None` for a tombstone.
type EntryRange = (u32, u32, Option<(u32, u32)>);

/// A decoded, validated, immutable block.
#[derive(Debug, Clone)]
pub(crate) struct Block {
    data: Bytes,
    /// `(key_start, key_end, value)` byte ranges per entry, precomputed and
    /// bounds-checked once so later accesses cannot go out of range.
    entries: Vec<EntryRange>,
}

impl Block {
    /// Validates `data` and indexes its entries.
    pub(crate) fn decode(data: Bytes) -> Result<Self> {
        let bad = |m: &str| Error::corruption(format!("data block: {m}"));
        let len = data.len();
        if len < 4 {
            return Err(bad("too short"));
        }
        let n = read_u32(&data[len - 4..]).ok_or_else(|| bad("missing count"))? as usize;
        let offsets_start = n
            .checked_mul(4)
            .and_then(|b| len.checked_sub(4 + b))
            .ok_or_else(|| bad("offset array larger than block"))?;
        let mut entries = Vec::with_capacity(n);
        let mut expected = 0usize;
        for i in 0..n {
            let off =
                read_u32(&data[offsets_start + 4 * i..]).ok_or_else(|| bad("offset"))? as usize;
            if off != expected {
                return Err(bad("offsets are not contiguous"));
            }
            let header = data
                .get(off..off + ENTRY_HEADER)
                .filter(|_| off + ENTRY_HEADER <= offsets_start)
                .ok_or_else(|| bad("entry header out of bounds"))?;
            let klen = read_u32(header).ok_or_else(|| bad("key len"))? as usize;
            let vlen = read_u32(&header[4..]).ok_or_else(|| bad("value len"))?;
            let kstart = off + ENTRY_HEADER;
            let kend = kstart
                .checked_add(klen)
                .ok_or_else(|| bad("key length overflow"))?;
            let (value, end) = if vlen == TOMBSTONE {
                (None, kend)
            } else {
                let vend = kend
                    .checked_add(vlen as usize)
                    .ok_or_else(|| bad("value length overflow"))?;
                (Some((kend as u32, vend as u32)), vend)
            };
            if end > offsets_start {
                return Err(bad("entry out of bounds"));
            }
            entries.push((kstart as u32, kend as u32, value));
            expected = end;
        }
        if expected != offsets_start {
            return Err(bad("unused bytes between entries and offsets"));
        }
        Ok(Block { data, entries })
    }

    pub(crate) fn len(&self) -> usize {
        self.entries.len()
    }

    /// Approximate heap footprint, used for cache accounting.
    pub(crate) fn memory_size(&self) -> usize {
        self.data.len() + self.entries.len() * std::mem::size_of::<EntryRange>() + 64
    }

    /// Key of entry `i` (`i < len()`).
    pub(crate) fn key(&self, i: usize) -> &[u8] {
        let (s, e, _) = self.entries[i];
        &self.data[s as usize..e as usize]
    }

    /// Entry `i` as zero-copy `Bytes` slices of the block buffer.
    pub(crate) fn entry(&self, i: usize) -> Entry {
        let (s, e, v) = self.entries[i];
        let key = self.data.slice(s as usize..e as usize);
        let value = v.map(|(vs, ve)| self.data.slice(vs as usize..ve as usize));
        (key, value)
    }

    /// Index of the first entry whose key is `>= target` (may be `len()`).
    pub(crate) fn seek(&self, target: &[u8]) -> usize {
        self.entries
            .partition_point(|&(s, e, _)| &self.data[s as usize..e as usize] < target)
    }

    /// Point lookup inside this block.
    pub(crate) fn get(&self, key: &[u8]) -> Option<Option<Bytes>> {
        let i = self.seek(key);
        if i < self.len() && self.key(i).cmp(key) == Ordering::Equal {
            Some(self.entry(i).1)
        } else {
            None
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn build(entries: &[(&str, Option<&str>)]) -> Block {
        let mut b = BlockBuilder::new();
        for (k, v) in entries {
            b.add(k.as_bytes(), v.map(str::as_bytes));
        }
        Block::decode(Bytes::from(b.finish())).unwrap()
    }

    #[test]
    fn build_and_lookup() {
        let blk = build(&[("apple", Some("1")), ("banana", None), ("cherry", Some(""))]);
        assert_eq!(blk.len(), 3);
        assert_eq!(blk.get(b"apple"), Some(Some(Bytes::from_static(b"1"))));
        assert_eq!(blk.get(b"banana"), Some(None));
        assert_eq!(blk.get(b"cherry"), Some(Some(Bytes::new())));
        assert_eq!(blk.get(b"blueberry"), None);
        assert_eq!(blk.seek(b"b"), 1);
        assert_eq!(blk.seek(b"zzz"), 3);
        assert_eq!(blk.seek(b""), 0);
    }

    #[test]
    fn empty_block() {
        let blk = build(&[]);
        assert_eq!(blk.len(), 0);
        assert_eq!(blk.get(b"x"), None);
    }

    #[test]
    fn builder_resets_after_finish() {
        let mut b = BlockBuilder::new();
        b.add(b"a", Some(b"1"));
        let first = b.finish();
        assert!(b.is_empty());
        b.add(b"a", Some(b"1"));
        assert_eq!(b.finish(), first);
    }

    #[test]
    fn corrupt_blocks_are_rejected_without_panicking() {
        let mut b = BlockBuilder::new();
        b.add(b"key", Some(b"value"));
        b.add(b"key2", None);
        let good = b.finish();
        // Every truncation and every single-byte corruption must either
        // decode to something self-consistent or return an error.
        for cut in 0..good.len() {
            let _ = Block::decode(Bytes::copy_from_slice(&good[..cut]));
        }
        for i in 0..good.len() {
            for flip in [0x01u8, 0x80, 0xff] {
                let mut bad = good.clone();
                bad[i] ^= flip;
                if let Ok(blk) = Block::decode(Bytes::from(bad)) {
                    for j in 0..blk.len() {
                        let _ = blk.entry(j);
                    }
                }
            }
        }
        assert!(Block::decode(Bytes::from_static(&[255, 255, 255, 255])).is_err());
    }
}
