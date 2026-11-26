//! Streaming SSTable writer.

use std::fs::{File, OpenOptions};
use std::io::{BufWriter, Write};
use std::path::{Path, PathBuf};

use bytes::Bytes;

use super::{BlockBuilder, BlockHandle, BloomFilter, Footer, hash64};
use crate::coding::{len_u32, put_bytes, put_u32, put_u64};
use crate::error::{Error, Result};

/// Summary of a finished table.
#[derive(Debug, Clone)]
pub(crate) struct TableInfo {
    pub file_size: u64,
    pub smallest: Bytes,
    pub largest: Bytes,
}

/// Writes entries (in strictly increasing key order) into a new table file.
///
/// Data blocks are streamed to disk as they fill up; only the index and the
/// key hashes for the bloom filter are kept in memory.
pub(crate) struct TableBuilder {
    path: PathBuf,
    out: BufWriter<File>,
    offset: u64,
    block: BlockBuilder,
    block_size: usize,
    bloom_bits_per_key: usize,
    index: Vec<(Vec<u8>, BlockHandle)>,
    key_hashes: Vec<u64>,
    smallest: Option<Vec<u8>>,
    last_key: Vec<u8>,
    num_entries: u64,
}

impl TableBuilder {
    /// Creates `path` (failing if it already exists, so a bug can never
    /// overwrite a live table).
    pub(crate) fn create(
        path: &Path,
        block_size: usize,
        bloom_bits_per_key: usize,
    ) -> Result<Self> {
        let file = OpenOptions::new().write(true).create_new(true).open(path)?;
        Ok(TableBuilder {
            path: path.to_path_buf(),
            out: BufWriter::with_capacity(64 << 10, file),
            offset: 0,
            block: BlockBuilder::new(),
            block_size,
            bloom_bits_per_key,
            index: Vec::new(),
            key_hashes: Vec::new(),
            smallest: None,
            last_key: Vec::new(),
            num_entries: 0,
        })
    }

    /// Adds an entry; `value == None` writes a tombstone.
    pub(crate) fn add(&mut self, key: &[u8], value: Option<&[u8]>) -> Result<()> {
        len_u32(key.len())?;
        if let Some(v) = value {
            // u32::MAX is reserved as the tombstone marker.
            if len_u32(v.len())? == u32::MAX {
                return Err(Error::InvalidArgument("value too large".into()));
            }
        }
        if self.smallest.is_some() && key <= self.last_key.as_slice() {
            return Err(Error::InvalidArgument(
                "table builder: keys must be added in strictly increasing order".into(),
            ));
        }
        if self.smallest.is_none() {
            self.smallest = Some(key.to_vec());
        }
        if self.bloom_bits_per_key > 0 {
            self.key_hashes.push(hash64(key));
        }
        self.block.add(key, value);
        self.last_key.clear();
        self.last_key.extend_from_slice(key);
        self.num_entries += 1;
        if self.block.estimated_size() >= self.block_size {
            self.flush_block()?;
        }
        Ok(())
    }

    /// Bytes written so far plus the pending block; used to cut files.
    pub(crate) fn estimated_size(&self) -> u64 {
        self.offset + self.block.estimated_size() as u64
    }

    pub(crate) fn path(&self) -> &Path {
        &self.path
    }

    fn write_block(&mut self, data: &[u8]) -> Result<BlockHandle> {
        let handle = BlockHandle {
            offset: self.offset,
            size: len_u32(data.len())?,
        };
        self.out.write_all(data)?;
        self.out.write_all(&crc32fast::hash(data).to_le_bytes())?;
        self.offset += data.len() as u64 + super::BLOCK_TRAILER_LEN as u64;
        Ok(handle)
    }

    fn flush_block(&mut self) -> Result<()> {
        if self.block.is_empty() {
            return Ok(());
        }
        let data = self.block.finish();
        let handle = self.write_block(&data)?;
        self.index.push((self.last_key.clone(), handle));
        Ok(())
    }

    /// Writes the bloom filter, index and footer and `fsync`s the file.
    pub(crate) fn finish(mut self) -> Result<TableInfo> {
        let smallest = self
            .smallest
            .take()
            .ok_or_else(|| Error::InvalidArgument("refusing to write an empty table".into()))?;
        self.flush_block()?;

        let mut bloom_buf = Vec::new();
        if self.bloom_bits_per_key > 0 {
            BloomFilter::from_hashes(&self.key_hashes, self.bloom_bits_per_key)
                .encode(&mut bloom_buf);
        }
        let bloom = self.write_block(&bloom_buf)?;

        let mut index_buf = Vec::new();
        put_bytes(&mut index_buf, &smallest)?;
        put_u32(&mut index_buf, len_u32(self.index.len())?);
        for (last_key, handle) in &self.index {
            put_bytes(&mut index_buf, last_key)?;
            put_u64(&mut index_buf, handle.offset);
            put_u32(&mut index_buf, handle.size);
        }
        let index = self.write_block(&index_buf)?;

        let footer = Footer {
            bloom,
            index,
            num_entries: self.num_entries,
        }
        .encode();
        self.out.write_all(&footer)?;
        self.offset += footer.len() as u64;

        let file = self
            .out
            .into_inner()
            .map_err(|e| Error::Io(e.into_error()))?;
        file.sync_all()?;
        Ok(TableInfo {
            file_size: self.offset,
            smallest: Bytes::from(smallest),
            largest: Bytes::from(self.last_key),
        })
    }
}
