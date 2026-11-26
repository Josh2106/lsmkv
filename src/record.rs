//! Checksummed record framing shared by the WAL and the manifest.
//!
//! ```text
//! +-----------+-----------+--------------------+
//! | crc32 (4) | len (4)   | payload (len)      |
//! +-----------+-----------+--------------------+
//! ```
//!
//! The CRC32 covers the length field *and* the payload, so a corrupted
//! length is detected rather than causing a huge bogus read. Readers stop at
//! the first record that is incomplete or fails its checksum and report the
//! byte offset of the last good record so the caller can truncate the torn
//! tail.

use std::fs::{File, OpenOptions};
use std::io::{Read, Seek, SeekFrom, Write};
use std::path::Path;

use crate::coding::{len_u32, read_u32};
use crate::error::Result;

/// Size of the per-record header (`crc32 || len`).
pub(crate) const HEADER_LEN: usize = 8;

/// Upper bound on a single record; anything larger is treated as garbage.
pub(crate) const MAX_RECORD_LEN: usize = 1 << 30;

/// Appends framed records to a file.
pub(crate) struct RecordWriter {
    file: File,
    scratch: Vec<u8>,
    len: u64,
}

impl RecordWriter {
    /// Creates (or truncates) `path`.
    pub(crate) fn create(path: &Path) -> Result<Self> {
        let file = OpenOptions::new()
            .write(true)
            .create(true)
            .truncate(true)
            .open(path)?;
        Ok(RecordWriter {
            file,
            scratch: Vec::new(),
            len: 0,
        })
    }

    /// Opens `path` for appending, first truncating it to `valid_len` bytes
    /// (used to cut off a torn tail found during recovery).
    pub(crate) fn open_append(path: &Path, valid_len: u64) -> Result<Self> {
        let mut file = OpenOptions::new().write(true).open(path)?;
        file.set_len(valid_len)?;
        file.sync_all()?;
        file.seek(SeekFrom::Start(valid_len))?;
        Ok(RecordWriter {
            file,
            scratch: Vec::new(),
            len: valid_len,
        })
    }

    /// Appends one record and hands it to the OS with a single `write`
    /// call. Returns the number of bytes written (header included).
    pub(crate) fn append(&mut self, payload: &[u8]) -> Result<usize> {
        let len = len_u32(payload.len())?;
        let len_bytes = len.to_le_bytes();
        let mut hasher = crc32fast::Hasher::new();
        hasher.update(&len_bytes);
        hasher.update(payload);
        let crc = hasher.finalize();

        self.scratch.clear();
        self.scratch.extend_from_slice(&crc.to_le_bytes());
        self.scratch.extend_from_slice(&len_bytes);
        self.scratch.extend_from_slice(payload);
        self.file.write_all(&self.scratch)?;
        self.len += self.scratch.len() as u64;
        Ok(self.scratch.len())
    }

    /// Forces written records to stable storage.
    pub(crate) fn sync(&mut self) -> Result<()> {
        self.file.sync_data()?;
        Ok(())
    }

    /// Current length of the file in bytes.
    pub(crate) fn len(&self) -> u64 {
        self.len
    }
}

/// Result of scanning a record file.
#[derive(Debug)]
pub(crate) struct ReadOutcome {
    /// Payloads of all intact records, in file order.
    pub records: Vec<Vec<u8>>,
    /// Byte length of the intact prefix of the file.
    pub valid_len: u64,
    /// Total file length; `> valid_len` means a torn or corrupt tail.
    pub file_len: u64,
}

impl ReadOutcome {
    /// Number of trailing bytes that did not form a valid record.
    pub(crate) fn dropped_bytes(&self) -> u64 {
        self.file_len - self.valid_len
    }
}

/// Reads every intact record of `path`, stopping at the first torn or
/// corrupt one.
pub(crate) fn read_records(path: &Path) -> Result<ReadOutcome> {
    let mut data = Vec::new();
    File::open(path)?.read_to_end(&mut data)?;
    Ok(parse_records(&data))
}

/// Parses framed records out of an in-memory buffer.
pub(crate) fn parse_records(data: &[u8]) -> ReadOutcome {
    let mut records = Vec::new();
    let mut pos = 0usize;
    while let Some(header) = data.get(pos..pos + HEADER_LEN) {
        let (Some(crc), Some(len)) = (read_u32(header), read_u32(&header[4..])) else {
            break;
        };
        let len = len as usize;
        if len > MAX_RECORD_LEN {
            break;
        }
        let start = pos + HEADER_LEN;
        let Some(payload) = data.get(start..start + len) else {
            break; // torn: payload not fully written
        };
        let mut hasher = crc32fast::Hasher::new();
        hasher.update(&header[4..8]);
        hasher.update(payload);
        if hasher.finalize() != crc {
            break; // torn or bit-rotted record
        }
        records.push(payload.to_vec());
        pos = start + len;
    }
    ReadOutcome {
        records,
        valid_len: pos as u64,
        file_len: data.len() as u64,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn write_all(path: &Path, payloads: &[&[u8]]) -> u64 {
        let mut w = RecordWriter::create(path).unwrap();
        for p in payloads {
            w.append(p).unwrap();
        }
        w.len()
    }

    #[test]
    fn roundtrip_and_empty_payload() {
        let dir = tempfile::tempdir().unwrap();
        let p = dir.path().join("log");
        let len = write_all(&p, &[b"one", b"", b"three"]);
        let out = read_records(&p).unwrap();
        assert_eq!(
            out.records,
            vec![b"one".to_vec(), vec![], b"three".to_vec()]
        );
        assert_eq!(out.valid_len, len);
        assert_eq!(out.dropped_bytes(), 0);
    }

    #[test]
    fn every_truncation_point_yields_a_clean_prefix() {
        let dir = tempfile::tempdir().unwrap();
        let p = dir.path().join("log");
        let payloads: Vec<Vec<u8>> = (0..5u8).map(|i| vec![i; 10 + i as usize]).collect();
        let refs: Vec<&[u8]> = payloads.iter().map(|v| v.as_slice()).collect();
        write_all(&p, &refs);
        let full = std::fs::read(&p).unwrap();
        for cut in 0..=full.len() {
            let out = parse_records(&full[..cut]);
            // Every recovered record must be one of the originals, in order.
            assert_eq!(out.records[..], payloads[..out.records.len()]);
            assert!(out.valid_len as usize <= cut);
        }
    }

    #[test]
    fn bit_flip_stops_replay_at_the_bad_record() {
        let dir = tempfile::tempdir().unwrap();
        let p = dir.path().join("log");
        write_all(&p, &[b"aaaa", b"bbbb", b"cccc"]);
        let mut data = std::fs::read(&p).unwrap();
        // Flip a byte inside the second payload.
        let second_payload = (HEADER_LEN + 4) + HEADER_LEN + 1;
        data[second_payload] ^= 0xff;
        let out = parse_records(&data);
        assert_eq!(out.records, vec![b"aaaa".to_vec()]);
        assert_eq!(out.valid_len as usize, HEADER_LEN + 4);
    }

    #[test]
    fn open_append_truncates_torn_tail() {
        let dir = tempfile::tempdir().unwrap();
        let p = dir.path().join("log");
        write_all(&p, &[b"good"]);
        // Simulate a torn write: a header promising more bytes than exist.
        let mut f = OpenOptions::new().append(true).open(&p).unwrap();
        f.write_all(&[1, 2, 3, 4, 50, 0, 0, 0, 9]).unwrap();
        drop(f);
        let out = read_records(&p).unwrap();
        assert_eq!(out.records.len(), 1);
        let mut w = RecordWriter::open_append(&p, out.valid_len).unwrap();
        w.append(b"next").unwrap();
        drop(w);
        let out = read_records(&p).unwrap();
        assert_eq!(out.records, vec![b"good".to_vec(), b"next".to_vec()]);
        assert_eq!(out.dropped_bytes(), 0);
    }
}
