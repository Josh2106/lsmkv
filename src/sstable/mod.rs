//! Sorted String Tables: immutable, sorted, on-disk runs of key/value pairs.
//!
//! ```text
//! +--------------------+  offset 0
//! | data block 0       |
//! | crc32              |
//! +--------------------+
//! | ...                |
//! +--------------------+
//! | data block N-1     |
//! | crc32              |
//! +--------------------+  bloom_offset
//! | bloom filter       |
//! | crc32              |
//! +--------------------+  index_offset
//! | index block        |
//! | crc32              |
//! +--------------------+  file_size - 48
//! | footer (48 bytes)  |
//! +--------------------+
//!
//! index block := smallest_key (u32 len || bytes) | count u32 |
//!                { last_key (u32 len || bytes) | offset u64 | size u32 }*
//! footer      := bloom_offset u64 | bloom_size u32 |
//!                index_offset u64 | index_size u32 |
//!                num_entries u64  | format_version u32 |
//!                footer_crc u32   | magic u64 ("LSMKVSST")
//! ```
//!
//! Block sizes recorded in handles exclude the trailing CRC32.

mod block;
mod bloom;
mod builder;
mod reader;

pub(crate) use block::{Block, BlockBuilder};
pub(crate) use bloom::{BloomFilter, hash64};
pub(crate) use builder::{TableBuilder, TableInfo};
pub(crate) use reader::{Table, TableIter};

use crate::coding::{Decoder, put_u32, put_u64};
use crate::error::{Error, Result};

/// `b"LSMKVSST"` interpreted as a little-endian `u64`.
pub(crate) const MAGIC: u64 = u64::from_le_bytes(*b"LSMKVSST");
/// On-disk format version written into every footer.
pub(crate) const FORMAT_VERSION: u32 = 1;
/// Fixed footer size in bytes.
pub(crate) const FOOTER_LEN: usize = 48;
/// Size of the CRC32 trailing every block.
pub(crate) const BLOCK_TRAILER_LEN: usize = 4;

/// Location of a block inside a table file.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct BlockHandle {
    pub offset: u64,
    pub size: u32,
}

/// The fixed-size trailer that locates the index and bloom filter.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct Footer {
    pub bloom: BlockHandle,
    pub index: BlockHandle,
    pub num_entries: u64,
}

impl Footer {
    pub(crate) fn encode(&self) -> Vec<u8> {
        let mut out = Vec::with_capacity(FOOTER_LEN);
        put_u64(&mut out, self.bloom.offset);
        put_u32(&mut out, self.bloom.size);
        put_u64(&mut out, self.index.offset);
        put_u32(&mut out, self.index.size);
        put_u64(&mut out, self.num_entries);
        put_u32(&mut out, FORMAT_VERSION);
        let crc = crc32fast::hash(&out);
        put_u32(&mut out, crc);
        put_u64(&mut out, MAGIC);
        debug_assert_eq!(out.len(), FOOTER_LEN);
        out
    }

    pub(crate) fn decode(data: &[u8]) -> Result<Self> {
        if data.len() != FOOTER_LEN {
            return Err(Error::corruption("footer: wrong length"));
        }
        let mut d = Decoder::new(data, "footer");
        let bloom = BlockHandle {
            offset: d.u64()?,
            size: d.u32()?,
        };
        let index = BlockHandle {
            offset: d.u64()?,
            size: d.u32()?,
        };
        let num_entries = d.u64()?;
        let version = d.u32()?;
        let crc = d.u32()?;
        let magic = d.u64()?;
        if magic != MAGIC {
            return Err(Error::corruption("footer: bad magic (not an lsmkv table)"));
        }
        if crc != crc32fast::hash(&data[..36]) {
            return Err(Error::corruption("footer: checksum mismatch"));
        }
        if version != FORMAT_VERSION {
            return Err(Error::corruption(format!(
                "footer: unsupported format version {version}"
            )));
        }
        Ok(Footer {
            bloom,
            index,
            num_entries,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn footer_roundtrip_and_validation() {
        let f = Footer {
            bloom: BlockHandle {
                offset: 100,
                size: 20,
            },
            index: BlockHandle {
                offset: 124,
                size: 50,
            },
            num_entries: 42,
        };
        let enc = f.encode();
        assert_eq!(enc.len(), FOOTER_LEN);
        assert_eq!(Footer::decode(&enc).unwrap(), f);

        let mut bad_magic = enc.clone();
        bad_magic[FOOTER_LEN - 1] ^= 1;
        assert!(Footer::decode(&bad_magic).is_err());

        let mut bad_crc = enc.clone();
        bad_crc[0] ^= 1;
        assert!(Footer::decode(&bad_crc).is_err());

        assert!(Footer::decode(&enc[1..]).is_err());
    }
}
