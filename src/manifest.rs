//! The manifest: a durable log of changes to the set of live SSTables.
//!
//! Every flush and compaction appends one [`VersionEdit`] record (with the
//! same CRC framing as the WAL) and `fsync`s it *before* the change becomes
//! visible or any input file is deleted. Replaying the edits on startup
//! reconstructs exactly which tables belong to which level, so a crash at
//! any point leaves either the old or the new table set, never a mix.
//!
//! The manifest is compacted on every open: the replayed state is written
//! as a single snapshot edit to `MANIFEST.tmp`, synced, and atomically
//! renamed over `MANIFEST`.

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};

use bytes::Bytes;

use crate::coding::{Decoder, put_bytes, put_u8, put_u64};
use crate::error::{Error, Result};
use crate::options::Options;
use crate::record::{RecordWriter, read_records};

pub(crate) const MANIFEST_FILE: &str = "MANIFEST";
pub(crate) const MANIFEST_TMP_FILE: &str = "MANIFEST.tmp";

const TAG_LOG_NUMBER: u8 = 1;
const TAG_NEXT_FILE: u8 = 2;
const TAG_ADD_FILE: u8 = 3;
const TAG_DELETE_FILE: u8 = 4;

/// Metadata describing one table file.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct FileMeta {
    pub number: u64,
    pub size: u64,
    pub smallest: Bytes,
    pub largest: Bytes,
}

/// A delta applied to the table set.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub(crate) struct VersionEdit {
    /// WALs with a number below this have been fully flushed.
    pub log_number: Option<u64>,
    pub next_file_number: Option<u64>,
    pub added: Vec<(usize, FileMeta)>,
    pub deleted: Vec<(usize, u64)>,
}

impl VersionEdit {
    fn encode(&self) -> Result<Vec<u8>> {
        let mut out = Vec::new();
        if let Some(n) = self.log_number {
            put_u8(&mut out, TAG_LOG_NUMBER);
            put_u64(&mut out, n);
        }
        if let Some(n) = self.next_file_number {
            put_u8(&mut out, TAG_NEXT_FILE);
            put_u64(&mut out, n);
        }
        for (level, f) in &self.added {
            put_u8(&mut out, TAG_ADD_FILE);
            put_u8(&mut out, *level as u8);
            put_u64(&mut out, f.number);
            put_u64(&mut out, f.size);
            put_bytes(&mut out, &f.smallest)?;
            put_bytes(&mut out, &f.largest)?;
        }
        for (level, number) in &self.deleted {
            put_u8(&mut out, TAG_DELETE_FILE);
            put_u8(&mut out, *level as u8);
            put_u64(&mut out, *number);
        }
        Ok(out)
    }

    fn decode(data: &[u8]) -> Result<Self> {
        let mut d = Decoder::new(data, "manifest edit");
        let mut edit = VersionEdit::default();
        let level = |d: &mut Decoder<'_>| -> Result<usize> {
            let l = d.u8()? as usize;
            if l >= Options::NUM_LEVELS {
                return Err(Error::corruption(format!("manifest: bad level {l}")));
            }
            Ok(l)
        };
        while !d.is_empty() {
            match d.u8()? {
                TAG_LOG_NUMBER => edit.log_number = Some(d.u64()?),
                TAG_NEXT_FILE => edit.next_file_number = Some(d.u64()?),
                TAG_ADD_FILE => {
                    let l = level(&mut d)?;
                    let number = d.u64()?;
                    let size = d.u64()?;
                    let smallest = Bytes::copy_from_slice(d.bytes()?);
                    let largest = Bytes::copy_from_slice(d.bytes()?);
                    edit.added.push((
                        l,
                        FileMeta {
                            number,
                            size,
                            smallest,
                            largest,
                        },
                    ));
                }
                TAG_DELETE_FILE => {
                    let l = level(&mut d)?;
                    edit.deleted.push((l, d.u64()?));
                }
                t => return Err(Error::corruption(format!("manifest: unknown tag {t}"))),
            }
        }
        Ok(edit)
    }
}

/// The table set reconstructed from the manifest.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub(crate) struct ManifestState {
    pub log_number: u64,
    pub next_file_number: u64,
    /// Per level: file number -> metadata.
    pub levels: Vec<BTreeMap<u64, FileMeta>>,
}

impl ManifestState {
    fn new() -> Self {
        ManifestState {
            log_number: 0,
            next_file_number: 1,
            levels: vec![BTreeMap::new(); Options::NUM_LEVELS],
        }
    }

    /// Applies an edit. Deletions are applied before additions so a trivial
    /// move (delete at L, add at L+1) of the same file works.
    pub(crate) fn apply(&mut self, edit: &VersionEdit) -> Result<()> {
        if let Some(n) = edit.log_number {
            self.log_number = self.log_number.max(n);
        }
        if let Some(n) = edit.next_file_number {
            self.next_file_number = self.next_file_number.max(n);
        }
        for (level, number) in &edit.deleted {
            if self.levels[*level].remove(number).is_none() {
                return Err(Error::corruption(format!(
                    "manifest deletes unknown file {number} at L{level}"
                )));
            }
        }
        for (level, meta) in &edit.added {
            self.levels[*level].insert(meta.number, meta.clone());
        }
        Ok(())
    }

    fn snapshot_edit(&self) -> VersionEdit {
        VersionEdit {
            log_number: Some(self.log_number),
            next_file_number: Some(self.next_file_number),
            added: self
                .levels
                .iter()
                .enumerate()
                .flat_map(|(l, files)| files.values().map(move |f| (l, f.clone())))
                .collect(),
            deleted: Vec::new(),
        }
    }
}

/// Handle to the on-disk manifest log.
pub(crate) struct Manifest {
    dir: PathBuf,
    /// `None` only if rewriting the manifest failed half-way; every later
    /// edit then fails instead of writing to an unknown file.
    writer: Option<RecordWriter>,
    state: ManifestState,
}

impl Manifest {
    /// Loads (or creates) the manifest in `dir` and compacts it.
    pub(crate) fn open(dir: &Path) -> Result<Self> {
        let path = dir.join(MANIFEST_FILE);
        let mut state = ManifestState::new();
        if path.exists() {
            let outcome = read_records(&path)?;
            for rec in &outcome.records {
                state.apply(&VersionEdit::decode(rec)?)?;
            }
            // A torn final edit is simply ignored: its effects were never
            // made visible and its input files were never deleted.
        }
        let writer = Self::write_snapshot(dir, &state)?;
        Ok(Manifest {
            dir: dir.to_path_buf(),
            writer: Some(writer),
            state,
        })
    }

    /// Writes `state` as a fresh one-record manifest and atomically swaps it
    /// in. Returns a writer positioned at the end of the new file.
    fn write_snapshot(dir: &Path, state: &ManifestState) -> Result<RecordWriter> {
        let tmp = dir.join(MANIFEST_TMP_FILE);
        let path = dir.join(MANIFEST_FILE);
        {
            let mut w = RecordWriter::create(&tmp)?;
            w.append(&state.snapshot_edit().encode()?)?;
            w.sync()?;
        }
        std::fs::rename(&tmp, &path)?;
        sync_dir(dir)?;
        let len = std::fs::metadata(&path)?.len();
        RecordWriter::open_append(&path, len)
    }

    pub(crate) fn state(&self) -> &ManifestState {
        &self.state
    }

    /// Durably appends `edit` and applies it to the in-memory state.
    pub(crate) fn log_and_apply(&mut self, edit: &VersionEdit) -> Result<()> {
        // Validate against a copy first so a bad edit never reaches disk.
        let mut next = self.state.clone();
        next.apply(edit)?;
        let writer = self
            .writer
            .as_mut()
            .ok_or_else(|| Error::Background("manifest is unavailable".into()))?;
        writer.append(&edit.encode()?)?;
        writer.sync()?;
        let len = writer.len();
        self.state = next;
        // Keep the log short: once it is much larger than a snapshot,
        // rewrite it. The old handle is closed first so the rename can
        // replace the file on every platform.
        if len > 4 << 20 {
            self.writer = None;
            self.writer = Some(Self::write_snapshot(&self.dir, &self.state)?);
        }
        Ok(())
    }
}

/// `fsync`s a directory so a rename or file creation inside it is durable.
/// Windows has no equivalent (and NTFS journals metadata), so it is a no-op.
pub(crate) fn sync_dir(dir: &Path) -> Result<()> {
    #[cfg(unix)]
    {
        std::fs::File::open(dir)?.sync_all()?;
    }
    #[cfg(not(unix))]
    {
        let _ = dir;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn meta(number: u64, lo: &str, hi: &str) -> FileMeta {
        FileMeta {
            number,
            size: 100 * number,
            smallest: Bytes::copy_from_slice(lo.as_bytes()),
            largest: Bytes::copy_from_slice(hi.as_bytes()),
        }
    }

    #[test]
    fn edit_roundtrip() {
        let e = VersionEdit {
            log_number: Some(7),
            next_file_number: Some(9),
            added: vec![(0, meta(3, "a", "m")), (2, meta(4, "", "z"))],
            deleted: vec![(1, 2)],
        };
        assert_eq!(VersionEdit::decode(&e.encode().unwrap()).unwrap(), e);
        assert!(VersionEdit::decode(&[99]).is_err());
        assert!(VersionEdit::decode(&[TAG_DELETE_FILE, 200, 0]).is_err());
    }

    #[test]
    fn state_survives_reopen_and_torn_tail() {
        let dir = tempfile::tempdir().unwrap();
        {
            let mut m = Manifest::open(dir.path()).unwrap();
            m.log_and_apply(&VersionEdit {
                added: vec![(0, meta(1, "a", "c")), (0, meta(2, "b", "d"))],
                next_file_number: Some(3),
                ..Default::default()
            })
            .unwrap();
            // Trivial move of file 1 to L1 and deletion of file 2.
            m.log_and_apply(&VersionEdit {
                added: vec![(1, meta(1, "a", "c"))],
                deleted: vec![(0, 1), (0, 2)],
                log_number: Some(5),
                ..Default::default()
            })
            .unwrap();
            assert!(
                m.log_and_apply(&VersionEdit {
                    deleted: vec![(3, 42)],
                    ..Default::default()
                })
                .is_err(),
                "deleting an unknown file must be rejected"
            );
        }
        // Append garbage to simulate a torn final record.
        let path = dir.path().join(MANIFEST_FILE);
        let mut data = std::fs::read(&path).unwrap();
        data.extend_from_slice(&[0xde, 0xad, 0xbe]);
        std::fs::write(&path, data).unwrap();

        let m = Manifest::open(dir.path()).unwrap();
        let s = m.state();
        assert_eq!(s.log_number, 5);
        assert_eq!(s.next_file_number, 3);
        assert!(s.levels[0].is_empty());
        assert_eq!(s.levels[1].get(&1), Some(&meta(1, "a", "c")));
        assert!(!dir.path().join(MANIFEST_TMP_FILE).exists());
    }
}
