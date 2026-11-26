//! The public database handle and its write, read, flush and compaction
//! paths.
//!
//! # Concurrency design
//!
//! ```text
//!             writers                         readers
//!                |                               |
//!     Mutex<WriterState> (WAL + active mem)      |
//!                |                               |
//!     append WAL -> MemTable::apply      RwLock<Arc<SuperVersion>>
//!                |  (short write lock)    clone Arc, release lock,
//!                |                        then read with no DB lock
//!                v                               |
//!   rotate: swap SuperVersion  <-----------------+
//!                |
//!   flush (bg thread, or the writer when memtables pile up) and
//!   compaction (bg thread) build new tables with no lock held, then take
//!   Mutex<VersionSet> briefly to log a manifest edit and install a new
//!   SuperVersion
//! ```
//!
//! * Writers are serialised by one mutex that owns the WAL, which gives a
//!   total order of writes without per-key sequence numbers.
//! * Readers take the `SuperVersion` read lock only long enough to clone an
//!   `Arc`; everything they then touch (memtables, `Version`, tables) is
//!   either immutable or internally synchronised. A reader never waits for
//!   disk I/O done by a writer or by compaction.
//! * Flushes and compactions build new immutable tables off to the side and
//!   hold the `VersionSet` mutex only to append the manifest edit and swap
//!   the `SuperVersion` pointer. A flush therefore never waits for a
//!   compaction's merge I/O, which keeps write stalls short.

use std::fs::{File, OpenOptions};
use std::ops::{Bound, RangeBounds};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::thread::JoinHandle;
use std::time::Duration;

use bytes::Bytes;
use parking_lot::{Condvar, Mutex, RwLock};

use crate::batch::WriteBatch;
use crate::cache::BlockCache;
use crate::compaction;
use crate::error::{Error, Result};
use crate::iterator::{DbIterator, MergingIter, Source, bound_as_slice, is_empty_range};
use crate::manifest::{FileMeta, MANIFEST_TMP_FILE, Manifest, VersionEdit};
use crate::memtable::MemTable;
use crate::options::Options;
use crate::sstable::{Table, TableBuilder, TableInfo};
use crate::version::Version;
use crate::wal::{self, Wal};

const LOCK_FILE: &str = "LOCK";

pub(crate) fn wal_file_name(number: u64) -> String {
    format!("{number:06}.wal")
}

pub(crate) fn table_file_name(number: u64) -> String {
    format!("{number:06}.sst")
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum FileKind {
    Wal,
    Table,
}

fn parse_file_name(name: &str) -> Option<(FileKind, u64)> {
    let (stem, kind) = match name.strip_suffix(".wal") {
        Some(s) => (s, FileKind::Wal),
        None => (name.strip_suffix(".sst")?, FileKind::Table),
    };
    stem.parse().ok().map(|n| (kind, n))
}

/// Everything a reader needs, captured atomically.
struct SuperVersion {
    mem: Arc<MemTable>,
    /// Sealed memtables waiting to be flushed, newest first.
    imm: Vec<Arc<MemTable>>,
    version: Arc<Version>,
}

struct WriterState {
    wal: Wal,
    mem: Arc<MemTable>,
}

/// State owned by whoever is flushing or compacting.
struct VersionSet {
    manifest: Manifest,
    /// Per level: largest key of the last compacted file (round-robin).
    pointers: Vec<Option<Bytes>>,
}

#[derive(Default)]
struct BgSignal {
    pending: bool,
    shutdown: bool,
}

#[derive(Default)]
struct Counters {
    user_bytes: AtomicU64,
    wal_bytes: AtomicU64,
    flush_bytes: AtomicU64,
    compaction_read: AtomicU64,
    compaction_written: AtomicU64,
    flushes: AtomicU64,
    compactions: AtomicU64,
    trivial_moves: AtomicU64,
    write_stalls: AtomicU64,
    recovered_bytes_dropped: AtomicU64,
}

fn bump(c: &AtomicU64, by: u64) {
    c.fetch_add(by, Ordering::Relaxed);
}

/// Statistics for one level of the LSM tree.
#[derive(Debug, Clone, PartialEq)]
pub struct LevelStats {
    /// Level number (0 = freshly flushed, overlapping tables).
    pub level: usize,
    /// Number of SSTables in the level.
    pub files: usize,
    /// Total size of those tables in bytes.
    pub bytes: u64,
    /// Compaction pressure; `>= 1.0` means the level is over budget.
    pub score: f64,
}

/// A point-in-time snapshot of engine counters, returned by [`Db::stats`].
#[derive(Debug, Clone, PartialEq)]
pub struct DbStats {
    /// Bytes of keys and values submitted by users (the denominator of
    /// write amplification).
    pub user_bytes_written: u64,
    /// Bytes appended to write-ahead logs (including framing).
    pub wal_bytes_written: u64,
    /// Bytes of SSTables produced by memtable flushes.
    pub flush_bytes_written: u64,
    /// Bytes of SSTables read as compaction input.
    pub compaction_bytes_read: u64,
    /// Bytes of SSTables produced by compactions.
    pub compaction_bytes_written: u64,
    /// Number of memtable flushes.
    pub flushes: u64,
    /// Number of merging compactions.
    pub compactions: u64,
    /// Number of compactions done by moving a file down a level.
    pub trivial_moves: u64,
    /// Number of times a writer had to wait for background work.
    pub write_stalls: u64,
    /// Torn WAL bytes discarded during the last recovery.
    pub recovered_bytes_dropped: u64,
    /// Block cache hits since open.
    pub block_cache_hits: u64,
    /// Block cache misses since open.
    pub block_cache_misses: u64,
    /// Size estimate of the active memtable.
    pub memtable_bytes: u64,
    /// Number of sealed memtables awaiting flush.
    pub immutable_memtables: usize,
    /// Per-level table counts and sizes.
    pub levels: Vec<LevelStats>,
}

impl DbStats {
    /// SSTable bytes written (flush + compaction) per user byte.
    pub fn write_amplification(&self) -> f64 {
        if self.user_bytes_written == 0 {
            return 0.0;
        }
        (self.flush_bytes_written + self.compaction_bytes_written) as f64
            / self.user_bytes_written as f64
    }

    /// Like [`write_amplification`](Self::write_amplification) but also
    /// counting WAL bytes, i.e. every byte the engine wrote to disk.
    pub fn total_write_amplification(&self) -> f64 {
        if self.user_bytes_written == 0 {
            return 0.0;
        }
        (self.wal_bytes_written + self.flush_bytes_written + self.compaction_bytes_written) as f64
            / self.user_bytes_written as f64
    }

    /// Total number of SSTables across all levels.
    pub fn total_files(&self) -> usize {
        self.levels.iter().map(|l| l.files).sum()
    }

    /// Total SSTable bytes across all levels.
    pub fn total_bytes(&self) -> u64 {
        self.levels.iter().map(|l| l.bytes).sum()
    }
}

struct DbInner {
    dir: PathBuf,
    opts: Options,
    writer: Mutex<WriterState>,
    super_version: RwLock<Arc<SuperVersion>>,
    versions: Mutex<VersionSet>,
    /// Serialises flushes (they must happen oldest-first).
    flush_lock: Mutex<()>,
    /// Serialises compactions (one at a time, never conflicting inputs).
    compaction_lock: Mutex<()>,
    next_file_number: AtomicU64,
    bg_signal: Mutex<BgSignal>,
    bg_cv: Condvar,
    done_cv: Condvar,
    shutting_down: AtomicBool,
    bg_error: Mutex<Option<String>>,
    counters: Counters,
    cache: Option<Arc<BlockCache>>,
    /// Held (and OS-locked) for the lifetime of the database.
    _lock: File,
}

/// A persistent, thread-safe key-value store backed by an LSM tree.
///
/// `Db` is `Send + Sync`; share it between threads with an `Arc<Db>`.
/// Dropping it stops the background thread. Unflushed writes are *not*
/// lost on drop or on a crash: they are replayed from the WAL on the next
/// [`Db::open`].
///
/// ```
/// # fn main() -> lsmkv::Result<()> {
/// let dir = tempfile::tempdir()?;
/// let db = lsmkv::Db::open(dir.path(), lsmkv::Options::default())?;
/// db.put("hello", "world")?;
/// assert_eq!(db.get("hello")?.as_deref(), Some(&b"world"[..]));
/// db.delete("hello")?;
/// assert!(db.get("hello")?.is_none());
/// # Ok(()) }
/// ```
pub struct Db {
    inner: Arc<DbInner>,
    bg_thread: Option<JoinHandle<()>>,
}

impl std::fmt::Debug for Db {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Db")
            .field("dir", &self.inner.dir)
            .finish_non_exhaustive()
    }
}

impl Db {
    /// Opens (or creates) the database stored in directory `path`,
    /// recovering any writes that were in the WAL but not yet flushed.
    pub fn open(path: impl AsRef<Path>, opts: Options) -> Result<Db> {
        opts.validate()?;
        let dir = path.as_ref().to_path_buf();
        if !dir.exists() {
            if !opts.create_if_missing {
                return Err(Error::InvalidArgument(format!(
                    "{} does not exist and create_if_missing is false",
                    dir.display()
                )));
            }
            std::fs::create_dir_all(&dir)?;
        }

        let lock = OpenOptions::new()
            .create(true)
            .truncate(false)
            .write(true)
            .open(dir.join(LOCK_FILE))?;
        match lock.try_lock() {
            Ok(()) => {}
            Err(std::fs::TryLockError::WouldBlock) => return Err(Error::Locked(dir)),
            Err(std::fs::TryLockError::Error(e)) => return Err(Error::Io(e)),
        }

        let mut manifest = Manifest::open(&dir)?;
        let state = manifest.state().clone();
        let cache =
            (opts.block_cache_size > 0).then(|| Arc::new(BlockCache::new(opts.block_cache_size)));

        // Open every table the manifest knows about.
        let mut levels: Vec<Vec<Arc<Table>>> = vec![Vec::new(); Options::NUM_LEVELS];
        let mut live_tables = std::collections::HashSet::new();
        for (level, files) in state.levels.iter().enumerate() {
            for meta in files.values() {
                let path = dir.join(table_file_name(meta.number));
                let table =
                    Table::open(&path, meta.number, cache.clone()).map_err(|e| match e {
                        Error::Io(io) if io.kind() == std::io::ErrorKind::NotFound => {
                            Error::corruption(format!("missing table file {}", path.display()))
                        }
                        other => other,
                    })?;
                if table.file_size() != meta.size {
                    return Err(Error::corruption(format!(
                        "table {} has size {} but manifest says {}",
                        meta.number,
                        table.file_size(),
                        meta.size
                    )));
                }
                live_tables.insert(meta.number);
                levels[level].push(Arc::new(table));
            }
        }

        // Find WALs to replay and garbage left by an interrupted flush or
        // compaction.
        let mut wals = Vec::new();
        let mut max_number = 0u64;
        for entry in std::fs::read_dir(&dir)? {
            let entry = entry?;
            let name = entry.file_name();
            let Some(name) = name.to_str() else { continue };
            if name == MANIFEST_TMP_FILE {
                let _ = std::fs::remove_file(entry.path());
                continue;
            }
            let Some((kind, number)) = parse_file_name(name) else {
                continue;
            };
            max_number = max_number.max(number);
            match kind {
                FileKind::Wal if number >= state.log_number => wals.push(number),
                FileKind::Wal => std::fs::remove_file(entry.path())?,
                FileKind::Table if !live_tables.contains(&number) => {
                    std::fs::remove_file(entry.path())?
                }
                FileKind::Table => {}
            }
        }
        wals.sort_unstable();
        let next_file_number = AtomicU64::new(state.next_file_number.max(max_number + 1));
        let alloc = || next_file_number.fetch_add(1, Ordering::Relaxed);

        // Replay WALs, oldest first, into a single memtable.
        let recovered = MemTable::new(0);
        let mut dropped = 0;
        for &number in &wals {
            let replay = wal::replay(&dir.join(wal_file_name(number)))?;
            dropped += replay.dropped_bytes;
            for batch in &replay.batches {
                recovered.apply(batch);
            }
        }

        // Start a fresh WAL, persist recovered data as an L0 table and
        // record both in the manifest before deleting the old WALs.
        let wal_number = alloc();
        let wal = Wal::create(&dir.join(wal_file_name(wal_number)))?;
        let mut edit = VersionEdit {
            log_number: Some(wal_number),
            ..Default::default()
        };
        if !recovered.is_empty() {
            let number = alloc();
            let path = dir.join(table_file_name(number));
            let info = write_memtable(&recovered, &path, &opts)?;
            edit.added.push((0, file_meta(number, &info)));
            levels[0].push(Arc::new(Table::open(&path, number, cache.clone())?));
        }
        edit.next_file_number = Some(next_file_number.load(Ordering::Relaxed));
        manifest.log_and_apply(&edit)?;
        for &number in &wals {
            let _ = std::fs::remove_file(dir.join(wal_file_name(number)));
        }

        let mem = Arc::new(MemTable::new(wal_number));
        let version = Arc::new(Version::from_levels(levels));
        let counters = Counters::default();
        counters
            .recovered_bytes_dropped
            .store(dropped, Ordering::Relaxed);

        let inner = Arc::new(DbInner {
            dir,
            writer: Mutex::new(WriterState {
                wal,
                mem: mem.clone(),
            }),
            super_version: RwLock::new(Arc::new(SuperVersion {
                mem,
                imm: Vec::new(),
                version,
            })),
            versions: Mutex::new(VersionSet {
                manifest,
                pointers: vec![None; Options::NUM_LEVELS],
            }),
            flush_lock: Mutex::new(()),
            compaction_lock: Mutex::new(()),
            next_file_number,
            bg_signal: Mutex::new(BgSignal::default()),
            bg_cv: Condvar::new(),
            done_cv: Condvar::new(),
            shutting_down: AtomicBool::new(false),
            bg_error: Mutex::new(None),
            counters,
            cache,
            opts,
            _lock: lock,
        });

        let bg_thread = if inner.opts.background_compaction {
            let worker = inner.clone();
            let handle = std::thread::Builder::new()
                .name("lsmkv-compaction".into())
                .spawn(move || worker.background_main())?;
            inner.schedule();
            Some(handle)
        } else {
            inner.do_background_work()?;
            None
        };
        Ok(Db { inner, bg_thread })
    }

    /// Sets `key` to `value`.
    pub fn put(&self, key: impl AsRef<[u8]>, value: impl AsRef<[u8]>) -> Result<()> {
        let mut batch = WriteBatch::new();
        batch.put(
            Bytes::copy_from_slice(key.as_ref()),
            Bytes::copy_from_slice(value.as_ref()),
        );
        self.write(&batch)
    }

    /// Deletes `key` (writes a tombstone). Deleting a missing key is not an
    /// error.
    pub fn delete(&self, key: impl AsRef<[u8]>) -> Result<()> {
        let mut batch = WriteBatch::new();
        batch.delete(Bytes::copy_from_slice(key.as_ref()));
        self.write(&batch)
    }

    /// Applies all operations in `batch` atomically.
    pub fn write(&self, batch: &WriteBatch) -> Result<()> {
        if batch.is_empty() {
            return Ok(());
        }
        let inner = &self.inner;
        inner.check_bg_error()?;
        let mut w = inner.writer.lock();
        inner.make_room(&mut w)?;
        let n = match w.wal.append(batch, inner.opts.sync_writes) {
            Ok(n) => n,
            Err(e) => {
                // A failed append may have left a partial record; any later
                // record would be hidden behind it on replay. Refuse writes.
                inner.set_bg_error(&e);
                return Err(e);
            }
        };
        bump(&inner.counters.wal_bytes, n as u64);
        bump(&inner.counters.user_bytes, batch.approximate_size() as u64);
        w.mem.apply(batch);
        Ok(())
    }

    /// Returns the value of `key`, or `None` if it does not exist.
    pub fn get(&self, key: impl AsRef<[u8]>) -> Result<Option<Bytes>> {
        let key = key.as_ref();
        let sv = self.inner.current();
        if let Some(v) = sv.mem.get(key) {
            return Ok(v);
        }
        for m in &sv.imm {
            if let Some(v) = m.get(key) {
                return Ok(v);
            }
        }
        Ok(sv.version.get(key)?.flatten())
    }

    /// Iterates over live keys within `range` in ascending order.
    ///
    /// ```
    /// # fn main() -> lsmkv::Result<()> {
    /// # let dir = tempfile::tempdir()?;
    /// # let db = lsmkv::Db::open(dir.path(), lsmkv::Options::default())?;
    /// for k in ["a", "b", "c", "d"] {
    ///     db.put(k, k)?;
    /// }
    /// let keys: Vec<_> = db
    ///     .scan("b".."d")
    ///     .map(|r| r.map(|(k, _)| k))
    ///     .collect::<lsmkv::Result<_>>()?;
    /// assert_eq!(keys, vec!["b", "c"]);
    /// # Ok(()) }
    /// ```
    pub fn scan<K, R>(&self, range: R) -> DbIterator
    where
        K: AsRef<[u8]> + ?Sized,
        R: RangeBounds<K>,
    {
        let own = |b: Bound<&K>| match b {
            Bound::Included(k) => Bound::Included(Bytes::copy_from_slice(k.as_ref())),
            Bound::Excluded(k) => Bound::Excluded(Bytes::copy_from_slice(k.as_ref())),
            Bound::Unbounded => Bound::Unbounded,
        };
        let (start, end) = (own(range.start_bound()), own(range.end_bound()));
        if is_empty_range(bound_as_slice(&start), bound_as_slice(&end)) {
            return DbIterator::new(MergingIter::new(Vec::new(), end));
        }
        let sv = self.inner.current();
        let (lo, hi) = (bound_as_slice(&start), bound_as_slice(&end));
        let mut sources: Vec<Source> = Vec::with_capacity(2 + sv.imm.len());
        for m in std::iter::once(&sv.mem).chain(&sv.imm) {
            sources.push(Box::new(m.range(lo, hi).into_iter().map(Ok)));
        }
        sources.extend(sv.version.sources(&start, &end));
        DbIterator::new(MergingIter::new(sources, end))
    }

    /// Iterates over every live key in ascending order.
    pub fn iter(&self) -> DbIterator {
        self.scan::<[u8], _>(..)
    }

    /// Seals the active memtable and writes every sealed memtable to L0,
    /// blocking until done.
    pub fn flush(&self) -> Result<()> {
        self.inner.check_bg_error()?;
        {
            let mut w = self.inner.writer.lock();
            if !w.mem.is_empty() {
                self.inner.rotate_memtable(&mut w)?;
            }
        }
        self.inner.flush_all()
    }

    /// Flushes, then runs compactions until every level is within budget,
    /// blocking until done.
    pub fn compact(&self) -> Result<()> {
        self.flush()?;
        let _guard = self.inner.compaction_lock.lock();
        while self.inner.compact_once()? {}
        drop(_guard);
        self.inner.done_cv.notify_all();
        Ok(())
    }

    /// `fsync`s the active WAL, making every acknowledged write durable
    /// against power loss (only needed when `sync_writes` is off).
    pub fn sync_wal(&self) -> Result<()> {
        self.inner.writer.lock().wal.sync()
    }

    /// Returns current engine statistics.
    pub fn stats(&self) -> DbStats {
        let inner = &self.inner;
        let sv = inner.current();
        let c = &inner.counters;
        let load = |a: &AtomicU64| a.load(Ordering::Relaxed);
        let (block_cache_hits, block_cache_misses) =
            inner.cache.as_ref().map_or((0, 0), |c| c.hit_stats());
        DbStats {
            user_bytes_written: load(&c.user_bytes),
            wal_bytes_written: load(&c.wal_bytes),
            flush_bytes_written: load(&c.flush_bytes),
            compaction_bytes_read: load(&c.compaction_read),
            compaction_bytes_written: load(&c.compaction_written),
            flushes: load(&c.flushes),
            compactions: load(&c.compactions),
            trivial_moves: load(&c.trivial_moves),
            write_stalls: load(&c.write_stalls),
            recovered_bytes_dropped: load(&c.recovered_bytes_dropped),
            block_cache_hits,
            block_cache_misses,
            memtable_bytes: sv.mem.approximate_size() as u64,
            immutable_memtables: sv.imm.len(),
            levels: (0..Options::NUM_LEVELS)
                .map(|l| LevelStats {
                    level: l,
                    files: sv.version.num_files(l),
                    bytes: sv.version.level_bytes(l),
                    score: compaction::level_score(&sv.version, &inner.opts, l),
                })
                .collect(),
        }
    }

    /// Number of live entries in the active memtable plus the entry counts
    /// recorded in every SSTable. Cheap, but an *upper bound*: overwritten
    /// keys and tombstones are counted until compaction removes them.
    pub fn approximate_num_entries(&self) -> u64 {
        let sv = self.inner.current();
        let mem: u64 = std::iter::once(&sv.mem)
            .chain(&sv.imm)
            .map(|m| m.len() as u64)
            .sum();
        let tables: u64 = sv
            .version
            .levels
            .iter()
            .flatten()
            .map(|t| t.num_entries())
            .sum();
        mem + tables
    }

    /// Directory this database lives in.
    pub fn path(&self) -> &Path {
        &self.inner.dir
    }
}

impl Drop for Db {
    fn drop(&mut self) {
        self.inner.shutting_down.store(true, Ordering::Release);
        {
            let mut s = self.inner.bg_signal.lock();
            s.shutdown = true;
        }
        self.inner.bg_cv.notify_all();
        if let Some(handle) = self.bg_thread.take() {
            let _ = handle.join();
        }
    }
}

impl DbInner {
    fn current(&self) -> Arc<SuperVersion> {
        self.super_version.read().clone()
    }

    fn alloc_file_number(&self) -> u64 {
        self.next_file_number.fetch_add(1, Ordering::Relaxed)
    }

    fn check_bg_error(&self) -> Result<()> {
        match &*self.bg_error.lock() {
            Some(msg) => Err(Error::Background(msg.clone())),
            None => Ok(()),
        }
    }

    fn set_bg_error(&self, e: &Error) {
        let mut slot = self.bg_error.lock();
        if slot.is_none() {
            *slot = Some(e.to_string());
        }
        drop(slot);
        self.done_cv.notify_all();
    }

    /// Wakes the background thread.
    fn schedule(&self) {
        self.bg_signal.lock().pending = true;
        self.bg_cv.notify_one();
    }

    /// Ensures the active memtable has room, rotating it and stalling for
    /// background work as needed. Called with the writer lock held.
    fn make_room(&self, w: &mut WriterState) -> Result<()> {
        loop {
            self.check_bg_error()?;
            if w.mem.approximate_size() < self.opts.memtable_size {
                return Ok(());
            }
            let sv = self.current();
            let imm_full = sv.imm.len() >= self.opts.max_immutable_memtables;
            let l0_full = sv.version.num_files(0) >= self.opts.l0_stop_writes_trigger;
            if imm_full || l0_full {
                bump(&self.counters.write_stalls, 1);
                if imm_full {
                    // Flush on the writer thread instead of queueing behind a
                    // (possibly long) compaction on the background thread.
                    // Flushes only need the manifest briefly, so they never
                    // wait for a compaction's merge I/O.
                    self.flush_all()?;
                } else if self.opts.background_compaction {
                    let mut s = self.bg_signal.lock();
                    s.pending = true;
                    self.bg_cv.notify_one();
                    // Timed wait: robust against a missed notification.
                    self.done_cv.wait_for(&mut s, Duration::from_millis(10));
                } else {
                    self.do_background_work()?;
                }
                continue;
            }
            self.rotate_memtable(w)?;
            if self.opts.background_compaction {
                self.schedule();
            } else {
                self.do_background_work()?;
            }
            return Ok(());
        }
    }

    /// Seals the active memtable and starts a new one with a new WAL.
    fn rotate_memtable(&self, w: &mut WriterState) -> Result<()> {
        let number = self.alloc_file_number();
        let wal = Wal::create(&self.dir.join(wal_file_name(number)))?;
        let new_mem = Arc::new(MemTable::new(number));
        let old_mem = std::mem::replace(&mut w.mem, new_mem.clone());
        // Dropping the old WAL closes its file; it is deleted after flush.
        w.wal = wal;
        let mut sv = self.super_version.write();
        let mut imm = Vec::with_capacity(sv.imm.len() + 1);
        imm.push(old_mem);
        imm.extend(sv.imm.iter().cloned());
        *sv = Arc::new(SuperVersion {
            mem: new_mem,
            imm,
            version: sv.version.clone(),
        });
        Ok(())
    }

    /// Applies a table-set change to the *current* version (a flush may have
    /// installed new L0 files while a compaction was merging) and publishes
    /// it, optionally removing one flushed memtable. Must be called with the
    /// `versions` lock held, right after the matching manifest edit, so the
    /// in-memory and on-disk histories stay in the same order.
    fn install(
        &self,
        deleted: &[(usize, u64)],
        added: &[(usize, Arc<Table>)],
        flushed: Option<&Arc<MemTable>>,
    ) {
        let mut guard = self.super_version.write();
        let cur = guard.clone();
        let version = cur.version.apply(deleted, added);
        let imm = match flushed {
            Some(f) => cur
                .imm
                .iter()
                .filter(|m| !Arc::ptr_eq(m, f))
                .cloned()
                .collect(),
            None => cur.imm.clone(),
        };
        *guard = Arc::new(SuperVersion {
            mem: cur.mem.clone(),
            imm,
            version: Arc::new(version),
        });
    }

    /// Flushes every sealed memtable, oldest first.
    fn flush_all(&self) -> Result<()> {
        let guard = self.flush_lock.lock();
        while self.flush_oldest_imm()? {}
        drop(guard);
        self.done_cv.notify_all();
        Ok(())
    }

    /// Flushes the oldest sealed memtable to an L0 table. Returns `false`
    /// if there was nothing to flush. Caller holds `flush_lock`.
    fn flush_oldest_imm(&self) -> Result<bool> {
        let sv = self.current();
        let Some(imm) = sv.imm.last().cloned() else {
            return Ok(false);
        };
        // After this flush the oldest WAL still needed is that of the next
        // older memtable (or the active one).
        let next_log = match sv.imm.len() {
            n if n >= 2 => sv.imm[n - 2].wal_number(),
            _ => sv.mem.wal_number(),
        };
        let mut edit = VersionEdit {
            log_number: Some(next_log),
            ..Default::default()
        };
        // Build the table without holding the manifest lock.
        let mut added = Vec::new();
        let mut written = None;
        if !imm.is_empty() {
            let number = self.alloc_file_number();
            let path = self.dir.join(table_file_name(number));
            let info = write_memtable(&imm, &path, &self.opts)?;
            let table = match Table::open(&path, number, self.cache.clone()) {
                Ok(t) => t,
                Err(e) => {
                    let _ = std::fs::remove_file(&path);
                    return Err(e);
                }
            };
            edit.added.push((0, file_meta(number, &info)));
            added.push((0, Arc::new(table)));
            written = Some((path, info.file_size));
        }
        {
            let mut vs = self.versions.lock();
            edit.next_file_number = Some(self.next_file_number.load(Ordering::Relaxed));
            if let Err(e) = vs.manifest.log_and_apply(&edit) {
                if let Some((path, _)) = written {
                    let _ = std::fs::remove_file(path);
                }
                return Err(e);
            }
            self.install(&[], &added, Some(&imm));
        }
        let _ = std::fs::remove_file(self.dir.join(wal_file_name(imm.wal_number())));
        bump(&self.counters.flushes, 1);
        if let Some((_, size)) = written {
            bump(&self.counters.flush_bytes, size);
        }
        Ok(true)
    }

    /// Runs one compaction step. Returns `false` if no level needs work.
    /// Caller holds `compaction_lock`, so at most one compaction runs at a
    /// time; flushes may run concurrently and only ever add L0 files, which
    /// never conflict with a compaction's inputs.
    fn compact_once(&self) -> Result<bool> {
        let (task, version) = {
            let vs = self.versions.lock();
            let version = self.current().version.clone();
            match compaction::pick(&version, &self.opts, &vs.pointers) {
                Some(task) => (task, version),
                None => return Ok(false),
            }
        };
        let out_level = task.output_level();
        let deleted = task.deleted_files();

        if task.is_trivial_move() {
            let t = task.inputs[0].clone();
            let edit = VersionEdit {
                added: vec![(out_level, table_meta(&t))],
                deleted: deleted.clone(),
                ..Default::default()
            };
            let mut vs = self.versions.lock();
            vs.manifest.log_and_apply(&edit)?;
            self.install(&deleted, &[(out_level, t)], None);
            vs.pointers[task.level] = task.largest_input_key();
            bump(&self.counters.trivial_moves, 1);
            return Ok(true);
        }

        // The expensive merge runs without any lock that writers, readers
        // or flushes need.
        let outputs = compaction::run(&task, &version, &self.opts, || {
            let n = self.alloc_file_number();
            (n, self.dir.join(table_file_name(n)))
        })?;
        let cleanup = |outputs: &[compaction::OutputTable]| {
            for o in outputs {
                let _ = std::fs::remove_file(self.dir.join(table_file_name(o.number)));
            }
        };
        let mut added = Vec::with_capacity(outputs.len());
        for o in &outputs {
            let path = self.dir.join(table_file_name(o.number));
            match Table::open(&path, o.number, self.cache.clone()) {
                Ok(t) => added.push((out_level, Arc::new(t))),
                Err(e) => {
                    cleanup(&outputs);
                    return Err(e);
                }
            }
        }
        {
            let mut vs = self.versions.lock();
            let edit = VersionEdit {
                added: outputs
                    .iter()
                    .map(|o| (out_level, file_meta(o.number, &o.info)))
                    .collect(),
                deleted: deleted.clone(),
                next_file_number: Some(self.next_file_number.load(Ordering::Relaxed)),
                ..Default::default()
            };
            if let Err(e) = vs.manifest.log_and_apply(&edit) {
                cleanup(&outputs);
                return Err(e);
            }
            self.install(&deleted, &added, None);
            vs.pointers[task.level] = task.largest_input_key();
        }
        // Inputs are deleted once the last reader lets go of them.
        for t in task.inputs.iter().chain(&task.next_inputs) {
            t.mark_obsolete();
        }
        bump(&self.counters.compactions, 1);
        bump(&self.counters.compaction_read, task.input_bytes());
        bump(
            &self.counters.compaction_written,
            outputs.iter().map(|o| o.info.file_size).sum(),
        );
        Ok(true)
    }

    /// Flushes all sealed memtables, then compacts until no level is over
    /// budget, flushing again between compaction steps and checking for
    /// shutdown.
    fn do_background_work(&self) -> Result<()> {
        loop {
            self.flush_all()?;
            if self.shutting_down.load(Ordering::Acquire) {
                return Ok(());
            }
            let guard = self.compaction_lock.lock();
            let did_work = self.compact_once()?;
            drop(guard);
            if !did_work {
                return Ok(());
            }
            self.done_cv.notify_all();
        }
    }

    fn background_main(&self) {
        loop {
            {
                let mut s = self.bg_signal.lock();
                while !s.pending && !s.shutdown {
                    self.bg_cv.wait(&mut s);
                }
                if s.shutdown {
                    return;
                }
                s.pending = false;
            }
            if self.bg_error.lock().is_some() {
                continue;
            }
            if let Err(e) = self.do_background_work() {
                eprintln!("lsmkv: background work failed: {e}");
                self.set_bg_error(&e);
            }
            self.done_cv.notify_all();
        }
    }
}

/// Writes the full contents of `mem` to a new table at `path`.
fn write_memtable(mem: &MemTable, path: &Path, opts: &Options) -> Result<TableInfo> {
    let mut builder = TableBuilder::create(path, opts.block_size, opts.bloom_bits_per_key)?;
    let result = (|| {
        for (key, value) in mem.range(Bound::Unbounded, Bound::Unbounded) {
            builder.add(&key, value.as_deref())?;
        }
        Ok::<_, Error>(())
    })();
    match result {
        Ok(()) => builder.finish(),
        Err(e) => {
            drop(builder);
            let _ = std::fs::remove_file(path);
            Err(e)
        }
    }
}

fn file_meta(number: u64, info: &TableInfo) -> FileMeta {
    FileMeta {
        number,
        size: info.file_size,
        smallest: info.smallest.clone(),
        largest: info.largest.clone(),
    }
}

fn table_meta(t: &Table) -> FileMeta {
    FileMeta {
        number: t.number(),
        size: t.file_size(),
        smallest: t.smallest().clone(),
        largest: t.largest().clone(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn small_opts() -> Options {
        Options {
            memtable_size: 4 << 10,
            block_size: 256,
            target_file_size: 8 << 10,
            max_bytes_for_level_base: 32 << 10,
            l0_compaction_trigger: 2,
            background_compaction: false,
            ..Options::default()
        }
    }

    #[test]
    fn file_names_roundtrip() {
        assert_eq!(
            parse_file_name(&wal_file_name(12)),
            Some((FileKind::Wal, 12))
        );
        assert_eq!(
            parse_file_name(&table_file_name(7)),
            Some((FileKind::Table, 7))
        );
        assert_eq!(parse_file_name("MANIFEST"), None);
        assert_eq!(parse_file_name("abc.sst"), None);
    }

    #[test]
    fn basic_crud_across_flushes() {
        let dir = tempfile::tempdir().unwrap();
        let db = Db::open(dir.path(), small_opts()).unwrap();
        for i in 0..2000u32 {
            db.put(format!("key{i:05}"), format!("value{i}")).unwrap();
        }
        for i in (0..2000u32).step_by(3) {
            db.delete(format!("key{i:05}")).unwrap();
        }
        let stats = db.stats();
        assert!(stats.flushes > 0, "small memtable must have flushed");
        assert!(stats.compactions + stats.trivial_moves > 0);
        for i in 0..2000u32 {
            let got = db.get(format!("key{i:05}")).unwrap();
            if i % 3 == 0 {
                assert_eq!(got, None);
            } else {
                assert_eq!(got, Some(Bytes::from(format!("value{i}"))));
            }
        }
        assert_eq!(db.iter().count(), 2000 - 667);
    }

    #[test]
    fn second_open_of_same_dir_is_rejected() {
        let dir = tempfile::tempdir().unwrap();
        let _db = Db::open(dir.path(), small_opts()).unwrap();
        assert!(matches!(
            Db::open(dir.path(), small_opts()),
            Err(Error::Locked(_))
        ));
    }

    #[test]
    fn create_if_missing_false() {
        let dir = tempfile::tempdir().unwrap();
        let opts = Options {
            create_if_missing: false,
            ..small_opts()
        };
        assert!(Db::open(dir.path().join("nope"), opts).is_err());
    }

    #[test]
    fn invalid_options_are_rejected() {
        let dir = tempfile::tempdir().unwrap();
        let opts = Options {
            memtable_size: 10,
            ..Options::default()
        };
        assert!(matches!(
            Db::open(dir.path(), opts),
            Err(Error::InvalidArgument(_))
        ));
    }
}
