//! SSTable reader and iterator.

use std::fs::File;
use std::ops::Bound;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use bytes::Bytes;

use super::{BLOCK_TRAILER_LEN, Block, BlockHandle, BloomFilter, FOOTER_LEN, Footer};
use crate::cache::BlockCache;
use crate::coding::{Decoder, read_u32};
use crate::error::{Error, Result};
use crate::memtable::Entry;

/// Reads exactly `buf.len()` bytes at `offset` without touching a shared
/// file cursor, so many threads can read one table concurrently.
fn read_exact_at(file: &File, buf: &mut [u8], offset: u64) -> std::io::Result<()> {
    #[cfg(unix)]
    {
        use std::os::unix::fs::FileExt;
        file.read_exact_at(buf, offset)
    }
    #[cfg(windows)]
    {
        use std::os::windows::fs::FileExt;
        let mut done = 0usize;
        while done < buf.len() {
            let n = file.seek_read(&mut buf[done..], offset + done as u64)?;
            if n == 0 {
                return Err(std::io::ErrorKind::UnexpectedEof.into());
            }
            done += n;
        }
        Ok(())
    }
}

/// Deletes the table file when the last reference to the table goes away,
/// if the table was marked obsolete by a compaction.
///
/// This is what lets compactions retire files while iterators are still
/// reading them: the file lives exactly as long as some `Arc<Table>` does.
#[derive(Debug)]
struct DeleteOnDrop {
    path: PathBuf,
    obsolete: AtomicBool,
}

impl Drop for DeleteOnDrop {
    fn drop(&mut self) {
        if self.obsolete.load(Ordering::Acquire) {
            // Best effort: an orphan left behind here is removed on the next
            // open, because it is not referenced by the manifest.
            let _ = std::fs::remove_file(&self.path);
        }
    }
}

#[derive(Debug)]
struct IndexEntry {
    last_key: Bytes,
    handle: BlockHandle,
}

/// An open, immutable SSTable. The index and bloom filter are held in
/// memory; data blocks are read on demand with positional reads and kept in
/// the shared [`BlockCache`] if one is configured.
#[derive(Debug)]
pub(crate) struct Table {
    // NOTE: `file` must be declared before `guard` so the handle is closed
    // before the guard tries to delete the file (required on Windows).
    file: File,
    number: u64,
    file_size: u64,
    index: Vec<IndexEntry>,
    bloom: Option<BloomFilter>,
    num_entries: u64,
    smallest: Bytes,
    largest: Bytes,
    cache: Option<Arc<BlockCache>>,
    guard: DeleteOnDrop,
}

impl Table {
    /// Opens and validates the table at `path`.
    pub(crate) fn open(path: &Path, number: u64, cache: Option<Arc<BlockCache>>) -> Result<Self> {
        let file = File::open(path)?;
        let file_size = file.metadata()?.len();
        if file_size < FOOTER_LEN as u64 {
            return Err(Error::corruption(format!(
                "table {}: file too small ({file_size} bytes)",
                path.display()
            )));
        }
        let mut footer_buf = [0u8; FOOTER_LEN];
        read_exact_at(&file, &mut footer_buf, file_size - FOOTER_LEN as u64)?;
        let footer = Footer::decode(&footer_buf)?;

        let check = |h: &BlockHandle| -> Result<()> {
            let end = h
                .offset
                .checked_add(u64::from(h.size) + BLOCK_TRAILER_LEN as u64)
                .ok_or_else(|| Error::corruption("table: block handle overflow"))?;
            if end > file_size - FOOTER_LEN as u64 {
                return Err(Error::corruption("table: block handle past end of file"));
            }
            Ok(())
        };
        check(&footer.bloom)?;
        check(&footer.index)?;

        let bloom_raw = read_block_raw(&file, footer.bloom)?;
        let bloom = if bloom_raw.is_empty() {
            None
        } else {
            Some(BloomFilter::decode(&bloom_raw)?)
        };

        let index_raw = Bytes::from(read_block_raw(&file, footer.index)?);
        let mut d = Decoder::new(&index_raw, "index block");
        let smallest = Bytes::copy_from_slice(d.bytes()?);
        let count = d.u32()? as usize;
        let mut index = Vec::with_capacity(count.min(1 << 20));
        for _ in 0..count {
            let last_key = Bytes::copy_from_slice(d.bytes()?);
            let handle = BlockHandle {
                offset: d.u64()?,
                size: d.u32()?,
            };
            check(&handle)?;
            index.push(IndexEntry { last_key, handle });
        }
        if !d.is_empty() {
            return Err(Error::corruption("index block: trailing bytes"));
        }
        let largest = index
            .last()
            .map(|e| e.last_key.clone())
            .ok_or_else(|| Error::corruption("table has no data blocks"))?;

        Ok(Table {
            file,
            number,
            file_size,
            index,
            bloom,
            num_entries: footer.num_entries,
            smallest,
            largest,
            cache,
            guard: DeleteOnDrop {
                path: path.to_path_buf(),
                obsolete: AtomicBool::new(false),
            },
        })
    }

    pub(crate) fn number(&self) -> u64 {
        self.number
    }

    pub(crate) fn file_size(&self) -> u64 {
        self.file_size
    }

    pub(crate) fn num_entries(&self) -> u64 {
        self.num_entries
    }

    pub(crate) fn smallest(&self) -> &Bytes {
        &self.smallest
    }

    pub(crate) fn largest(&self) -> &Bytes {
        &self.largest
    }

    /// Schedules the file for deletion once the last reference is dropped.
    pub(crate) fn mark_obsolete(&self) {
        self.guard.obsolete.store(true, Ordering::Release);
    }

    /// `true` if the table's key range intersects `[start, end]`
    /// (`None` = unbounded on that side).
    pub(crate) fn overlaps(&self, start: Option<&[u8]>, end: Option<&[u8]>) -> bool {
        start.is_none_or(|s| self.largest.as_ref() >= s)
            && end.is_none_or(|e| self.smallest.as_ref() <= e)
    }

    /// Point lookup. `Ok(Some(None))` is a tombstone.
    pub(crate) fn get(&self, key: &[u8]) -> Result<Option<Option<Bytes>>> {
        if key < self.smallest.as_ref() || key > self.largest.as_ref() {
            return Ok(None);
        }
        if let Some(bloom) = &self.bloom
            && !bloom.may_contain(key)
        {
            return Ok(None);
        }
        let i = self.index.partition_point(|e| e.last_key.as_ref() < key);
        if i >= self.index.len() {
            return Ok(None);
        }
        Ok(self.read_block(i, true)?.get(key))
    }

    /// Returns data block `i`, from the cache if possible. `fill_cache`
    /// controls whether a block read from disk is added to the cache
    /// (compactions pass `false` so they do not evict hot blocks).
    pub(crate) fn read_block(&self, i: usize, fill_cache: bool) -> Result<Arc<Block>> {
        let idx = u32::try_from(i).map_err(|_| Error::corruption("block index overflow"))?;
        if let Some(cache) = &self.cache
            && let Some(block) = cache.get(self.number, idx)
        {
            return Ok(block);
        }
        let handle = self
            .index
            .get(i)
            .ok_or_else(|| Error::corruption("block index out of range"))?
            .handle;
        let block = Arc::new(Block::decode(Bytes::from(read_block_raw(
            &self.file, handle,
        )?))?);
        if fill_cache && let Some(cache) = &self.cache {
            cache.insert(self.number, idx, block.clone());
        }
        Ok(block)
    }

    fn num_blocks(&self) -> usize {
        self.index.len()
    }

    /// Index of the first block that may contain keys `>= key`.
    fn find_block(&self, key: &[u8]) -> usize {
        self.index.partition_point(|e| e.last_key.as_ref() < key)
    }
}

/// Reads a block and verifies its trailing CRC32.
fn read_block_raw(file: &File, h: BlockHandle) -> Result<Vec<u8>> {
    let mut buf = vec![0u8; h.size as usize + BLOCK_TRAILER_LEN];
    read_exact_at(file, &mut buf, h.offset)?;
    let size = h.size as usize;
    let stored = read_u32(&buf[size..]).ok_or_else(|| Error::corruption("block trailer"))?;
    if crc32fast::hash(&buf[..size]) != stored {
        return Err(Error::corruption(format!(
            "block at offset {} failed checksum",
            h.offset
        )));
    }
    buf.truncate(size);
    Ok(buf)
}

/// Forward iterator over a table, starting at an optional lower bound.
///
/// Construction is free; the first call to `next` performs the seek. The
/// iterator holds an `Arc<Table>`, keeping the file alive even if a
/// compaction retires it mid-scan.
pub(crate) struct TableIter {
    table: Arc<Table>,
    start: Option<Bound<Bytes>>,
    block: Option<Arc<Block>>,
    pos: usize,
    next_block: usize,
    fill_cache: bool,
    done: bool,
}

impl TableIter {
    pub(crate) fn new(table: Arc<Table>, start: Bound<Bytes>) -> Self {
        TableIter {
            table,
            start: Some(start),
            block: None,
            pos: 0,
            next_block: 0,
            fill_cache: true,
            done: false,
        }
    }

    /// Controls whether blocks read by this iterator populate the cache.
    pub(crate) fn fill_cache(mut self, fill: bool) -> Self {
        self.fill_cache = fill;
        self
    }

    fn seek(&mut self, start: Bound<Bytes>) -> Result<()> {
        let (key, exclusive) = match start {
            Bound::Unbounded => return Ok(()),
            Bound::Included(k) => (k, false),
            Bound::Excluded(k) => (k, true),
        };
        let idx = self.table.find_block(&key);
        if idx >= self.table.num_blocks() {
            self.next_block = idx;
            return Ok(());
        }
        let block = self.table.read_block(idx, self.fill_cache)?;
        let mut pos = block.seek(&key);
        if exclusive && pos < block.len() && block.key(pos) == key.as_ref() {
            pos += 1;
        }
        self.block = Some(block);
        self.pos = pos;
        self.next_block = idx + 1;
        Ok(())
    }

    fn step(&mut self) -> Result<Option<Entry>> {
        if let Some(start) = self.start.take() {
            self.seek(start)?;
        }
        loop {
            if let Some(block) = &self.block
                && self.pos < block.len()
            {
                let e = block.entry(self.pos);
                self.pos += 1;
                return Ok(Some(e));
            }
            if self.next_block >= self.table.num_blocks() {
                self.block = None;
                return Ok(None);
            }
            self.block = Some(self.table.read_block(self.next_block, self.fill_cache)?);
            self.pos = 0;
            self.next_block += 1;
        }
    }
}

impl Iterator for TableIter {
    type Item = Result<Entry>;

    fn next(&mut self) -> Option<Self::Item> {
        if self.done {
            return None;
        }
        match self.step() {
            Ok(Some(e)) => Some(Ok(e)),
            Ok(None) => {
                self.done = true;
                None
            }
            Err(e) => {
                self.done = true;
                Some(Err(e))
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::super::TableBuilder;
    use super::*;

    fn key(i: u32) -> Vec<u8> {
        format!("key{i:06}").into_bytes()
    }

    /// Builds a table with even keys 0..2n; every 7th is a tombstone.
    fn build(dir: &Path, n: u32, block_size: usize, bloom: usize) -> Arc<Table> {
        let path = dir.join("000001.sst");
        let mut b = TableBuilder::create(&path, block_size, bloom).unwrap();
        for i in (0..2 * n).step_by(2) {
            let v = format!("value{i}");
            let value = if i % 7 == 0 { None } else { Some(v.as_bytes()) };
            b.add(&key(i), value).unwrap();
        }
        let info = b.finish().unwrap();
        let t = Table::open(&path, 1, None).unwrap();
        assert_eq!(t.num_entries(), u64::from(n));
        assert_eq!(t.file_size(), info.file_size);
        Arc::new(t)
    }

    #[test]
    fn point_lookups() {
        let dir = tempfile::tempdir().unwrap();
        for bloom in [0, 10] {
            let sub = dir.path().join(format!("b{bloom}"));
            std::fs::create_dir(&sub).unwrap();
            let t = build(&sub, 1000, 256, bloom);
            for i in 0..2000 {
                let got = t.get(&key(i)).unwrap();
                if i % 2 == 1 {
                    assert_eq!(got, None, "odd key {i} must be absent");
                } else if i % 7 == 0 {
                    assert_eq!(got, Some(None), "key {i} is a tombstone");
                } else {
                    assert_eq!(got, Some(Some(Bytes::from(format!("value{i}")))));
                }
            }
            assert_eq!(t.get(b"a").unwrap(), None);
            assert_eq!(t.get(b"zzz").unwrap(), None);
        }
    }

    #[test]
    fn iteration_with_bounds() {
        let dir = tempfile::tempdir().unwrap();
        let t = build(dir.path(), 500, 200, 10);
        let all: Vec<_> = TableIter::new(t.clone(), Bound::Unbounded)
            .map(|r| r.unwrap().0)
            .collect();
        assert_eq!(all.len(), 500);
        assert!(all.windows(2).all(|w| w[0] < w[1]));

        let from: Vec<_> = TableIter::new(t.clone(), Bound::Included(Bytes::from(key(101))))
            .map(|r| r.unwrap().0)
            .collect();
        assert_eq!(from[0].as_ref(), key(102).as_slice());

        let excl: Vec<_> = TableIter::new(t.clone(), Bound::Excluded(Bytes::from(key(100))))
            .map(|r| r.unwrap().0)
            .collect();
        assert_eq!(excl[0].as_ref(), key(102).as_slice());

        let past = TableIter::new(t, Bound::Included(Bytes::from_static(b"zzz"))).count();
        assert_eq!(past, 0);
    }

    #[test]
    fn corrupted_data_block_is_reported() {
        let dir = tempfile::tempdir().unwrap();
        let t = build(dir.path(), 100, 128, 10);
        let path = dir.path().join("000001.sst");
        drop(t);
        let mut data = std::fs::read(&path).unwrap();
        data[10] ^= 0xff; // inside the first data block
        std::fs::write(&path, &data).unwrap();
        let t = Arc::new(Table::open(&path, 1, None).unwrap());
        assert!(matches!(t.get(&key(2)), Err(Error::Corruption(_))));
        let first = TableIter::new(t, Bound::Unbounded).next().unwrap();
        assert!(first.is_err());
    }

    #[test]
    fn truncated_file_fails_to_open() {
        let dir = tempfile::tempdir().unwrap();
        drop(build(dir.path(), 50, 128, 10));
        let path = dir.path().join("000001.sst");
        let data = std::fs::read(&path).unwrap();
        std::fs::write(&path, &data[..data.len() - 5]).unwrap();
        assert!(Table::open(&path, 1, None).is_err());
    }

    #[test]
    fn obsolete_table_is_deleted_when_last_reference_drops() {
        let dir = tempfile::tempdir().unwrap();
        let t = build(dir.path(), 10, 128, 10);
        let path = dir.path().join("000001.sst");
        let reader = TableIter::new(t.clone(), Bound::Unbounded);
        t.mark_obsolete();
        drop(t);
        assert!(
            path.exists(),
            "file must survive while an iterator holds it"
        );
        assert_eq!(reader.count(), 10);
        assert!(
            !path.exists(),
            "file must be removed after the last reference"
        );
    }

    #[test]
    fn builder_rejects_unsorted_and_empty() {
        let dir = tempfile::tempdir().unwrap();
        let mut b = TableBuilder::create(&dir.path().join("x.sst"), 4096, 10).unwrap();
        b.add(b"b", Some(b"1")).unwrap();
        assert!(b.add(b"a", Some(b"1")).is_err());
        assert!(b.add(b"b", Some(b"1")).is_err());
        let empty = TableBuilder::create(&dir.path().join("y.sst"), 4096, 10).unwrap();
        assert!(empty.finish().is_err());
    }
}
