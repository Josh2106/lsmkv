//! Write-ahead log.
//!
//! Every [`WriteBatch`] is appended to the active WAL file as one
//! checksummed record (see [`crate::record`]) *before* it is applied to the
//! memtable. Each memtable owns exactly one WAL file (`NNNNNN.wal`); once
//! the memtable has been flushed to an SSTable and the manifest records
//! that, the WAL is deleted.
//!
//! On startup every live WAL is replayed in file-number order. Replay stops
//! at the first torn or corrupt record; that point and everything after it
//! is discarded and the file is truncated, which is exactly the state the
//! store was in when the last *complete* write was acknowledged.

use std::path::Path;

use crate::batch::WriteBatch;
use crate::error::Result;
use crate::record::{RecordWriter, read_records};

/// Appending side of a WAL file.
pub(crate) struct Wal {
    writer: RecordWriter,
    scratch: Vec<u8>,
}

impl Wal {
    /// Creates a fresh, empty WAL at `path`.
    pub(crate) fn create(path: &Path) -> Result<Self> {
        let writer = RecordWriter::create(path)?;
        Ok(Wal {
            writer,
            scratch: Vec::new(),
        })
    }

    /// Appends `batch` and optionally `fsync`s. Returns bytes written.
    pub(crate) fn append(&mut self, batch: &WriteBatch, sync: bool) -> Result<usize> {
        batch.encode(&mut self.scratch)?;
        let n = self.writer.append(&self.scratch)?;
        if sync {
            self.writer.sync()?;
        }
        Ok(n)
    }

    /// Forces everything appended so far to stable storage.
    pub(crate) fn sync(&mut self) -> Result<()> {
        self.writer.sync()
    }
}

/// What replaying one WAL file produced.
#[derive(Debug)]
pub(crate) struct Replay {
    /// Intact batches, oldest first.
    pub batches: Vec<WriteBatch>,
    /// Bytes at the end of the file that were discarded (torn tail).
    pub dropped_bytes: u64,
}

/// Replays the WAL at `path`, truncating any torn tail in place.
pub(crate) fn replay(path: &Path) -> Result<Replay> {
    let outcome = read_records(path)?;
    let mut batches = Vec::with_capacity(outcome.records.len());
    let mut valid_len = 0u64;
    let mut dropped_bytes = outcome.dropped_bytes();
    for rec in &outcome.records {
        match WriteBatch::decode(rec) {
            Ok(b) => {
                batches.push(b);
                valid_len += (crate::record::HEADER_LEN + rec.len()) as u64;
            }
            Err(_) => {
                // A record with a valid checksum but an undecodable body can
                // only come from a bug or a deliberate edit; treat it like a
                // torn tail rather than refusing to open.
                dropped_bytes = outcome.file_len - valid_len;
                break;
            }
        }
    }
    if dropped_bytes > 0 {
        // Physically remove the garbage so a later append cannot be hidden
        // behind it.
        RecordWriter::open_append(path, valid_len)?;
    }
    Ok(Replay {
        batches,
        dropped_bytes,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn batch(i: u32) -> WriteBatch {
        let mut b = WriteBatch::new();
        b.put(format!("k{i}"), format!("v{i}"));
        if i.is_multiple_of(3) {
            b.delete(format!("k{}", i / 2));
        }
        b
    }

    #[test]
    fn append_then_replay() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("000001.wal");
        let mut wal = Wal::create(&path).unwrap();
        for i in 0..50 {
            wal.append(&batch(i), i % 10 == 0).unwrap();
        }
        wal.sync().unwrap();
        drop(wal);
        let r = replay(&path).unwrap();
        assert_eq!(r.dropped_bytes, 0);
        assert_eq!(r.batches.len(), 50);
        assert_eq!(r.batches[7], batch(7));
    }

    #[test]
    fn torn_tail_is_truncated_on_replay() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("000001.wal");
        let mut wal = Wal::create(&path).unwrap();
        for i in 0..10 {
            wal.append(&batch(i), false).unwrap();
        }
        drop(wal);
        let len = std::fs::metadata(&path).unwrap().len();
        let f = std::fs::OpenOptions::new().write(true).open(&path).unwrap();
        f.set_len(len - 3).unwrap();
        drop(f);

        let r = replay(&path).unwrap();
        assert_eq!(r.batches.len(), 9);
        assert!(r.dropped_bytes > 0);
        // The file itself was repaired.
        let again = replay(&path).unwrap();
        assert_eq!(again.batches.len(), 9);
        assert_eq!(again.dropped_bytes, 0);
    }
}
