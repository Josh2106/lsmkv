# lsmkv architecture

This document walks through how lsmkv works, from a `put` call down to the
bytes on disk, and explains the invariants that keep it correct under
concurrency and crashes. The [README](README.md) has the shorter overview.

- [1. Components](#1-components)
- [2. Write path](#2-write-path)
- [3. Read path](#3-read-path)
- [4. Range scans](#4-range-scans)
- [5. Flush](#5-flush)
- [6. Leveled compaction](#6-leveled-compaction)
- [7. The manifest and recovery](#7-the-manifest-and-recovery)
- [8. Concurrency model](#8-concurrency-model)
- [9. File lifecycle](#9-file-lifecycle)
- [10. On-disk formats](#10-on-disk-formats)
- [11. The RESP server](#11-the-resp-server)
- [12. Testing strategy](#12-testing-strategy)
- [13. Known limitations](#13-known-limitations)

## 1. Components

| Module | Responsibility |
|---|---|
| `record.rs` | CRC32-framed append-only record files, torn-tail detection |
| `batch.rs` | `WriteBatch`, the unit of atomicity, and its WAL encoding |
| `wal.rs` | Write-ahead log: append, replay, truncate torn tails |
| `memtable.rs` | `BTreeMap<Bytes, Option<Bytes>>` behind a `RwLock`; `None` = tombstone |
| `sstable/block.rs` | Data block encoding with an offset array for binary search |
| `sstable/bloom.rs` | Bloom filter (MurmurHash64A + Kirsch-Mitzenmacher double hashing) |
| `sstable/builder.rs` | Streams sorted entries into a table file |
| `sstable/reader.rs` | Opens/validates tables, point lookups, `TableIter`, deferred deletion |
| `cache.rs` | Sharded LRU cache of decoded blocks |
| `iterator.rs` | k-way `MergingIter`, `LevelIter`, public `DbIterator` |
| `version.rs` | Immutable snapshot of the table set per level |
| `manifest.rs` | Durable log of `VersionEdit`s; snapshot rewrite on open |
| `compaction.rs` | Leveled compaction picking and merging |
| `db.rs` | `Db`: open/recovery, write/read paths, background thread |
| `server/` | RESP2 codec, command handler, tokio server, blocking client |

## 2. Write path

```text
Db::write(batch)
  ├─ check background error (a failed flush/compaction poisons writes)
  ├─ lock WriterState (one writer at a time)
  ├─ make_room():
  │     memtable below memtable_size?            -> continue
  │     too many sealed memtables?               -> flush them on this thread
  │     L0 has >= l0_stop_writes_trigger files?  -> wait for compaction
  │     otherwise rotate: new WAL file + new memtable, old one becomes "imm",
  │                       wake the background thread
  ├─ WAL append (one write() syscall; fsync if Options::sync_writes)
  └─ MemTable::apply(batch) under the memtable's write lock
```

Ordering matters: the batch reaches the WAL before it becomes visible in the
memtable, so anything a reader can see is recoverable.

If a WAL append fails part-way, the file may now end in a partial record.
Replay would stop at that record and silently drop every later record, so
lsmkv records the error and refuses all further writes (the same policy as
LevelDB/RocksDB). Reopening the database repairs the log.

**Why no sequence numbers?** Many LSM engines tag each entry with a sequence
number to order versions and support snapshots. lsmkv orders versions by
*where they live* instead: the active memtable is newer than sealed memtables,
which are newer than L0 tables (newer file number = newer), which are newer
than L1, and so on. A single writer lock gives a total order of writes, and
compaction only ever merges adjacent "ages" together, so "the first source
that has the key wins" is always correct. The cost is that there is no
`Snapshot` API (see limitations).

## 3. Read path

`Db::get` clones the current `SuperVersion` (an `Arc` holding the active
memtable, the sealed memtables and the current `Version`) and searches:

1. active memtable,
2. sealed memtables, newest first,
3. L0 tables, newest first, skipping tables whose `[smallest, largest]`
   range excludes the key,
4. for each level L1..L6, the single table whose range could contain the
   key (binary search on `largest`).

Inside a table: range check, then the bloom filter, then a binary search of
the in-memory index (last key of each block) to find the one block that could
hold the key, then a binary search inside that block. So a lookup does at most
one block read per level, and usually zero for levels where the key is absent.
A tombstone found at any step ends the search with "not found".

## 4. Range scans

`Db::scan(range)` builds one source per "age":

```text
rank 0: copy of the active memtable's range      (Vec iterator)
rank 1: copy of each sealed memtable's range      (Vec iterator)
rank k: TableIter for each overlapping L0 table, newest first
rank m: LevelIter for each level L1.. (opens one table at a time)
```

`MergingIter` keeps a binary heap of the current head of every source,
ordered by `(key, rank)`. Each step pops the smallest key, discards the same
key from every lower-priority source and advances those sources. The result is
a sorted, de-duplicated, newest-wins stream; `DbIterator` then hides
tombstones and stops at the upper bound.

The memtable part is copied at creation time (cheap: `Bytes` clones are
reference-count bumps) so the iterator never holds a memtable lock while the
caller is consuming it. Tables are immutable, and the iterator holds `Arc`s to
them, so the whole scan is a consistent point-in-time view even if flushes and
compactions run meanwhile.

## 5. Flush

A sealed memtable is written to a new L0 table in key order. Then, under the
`VersionSet` mutex:

1. append a `VersionEdit { add L0 file, log_number = oldest WAL still needed }`
   to the manifest and `fsync` it,
2. install a new `SuperVersion` without that memtable and with the new table,
3. delete the memtable's WAL file.

A crash before step 1 completes leaves an orphan table (deleted on next open)
and the WAL (replayed on next open): no data loss, no duplication. A crash
after step 1 leaves a WAL whose number is below `log_number` (deleted on next
open, never replayed).

Flushes run on the background thread, or on the writing thread if sealed
memtables pile up. Either way they only hold the `VersionSet` mutex for the
manifest append and pointer swap, never while a compaction is merging, so a
long compaction cannot block a flush.

## 6. Leveled compaction

**Why leveled rather than size-tiered?** lsmkv backs a Redis-style point-lookup
workload. Leveled compaction keeps every level below L0 as one sorted run of
non-overlapping tables, so a lookup touches at most one table per level and
space amplification stays near `1 + 1/multiplier` (about 1.1x). Size-tiered
compaction writes less (lower write amplification) but leaves several
overlapping runs per tier, which costs more reads and up to 2x space during
merges. The benchmark section of the README measures the write amplification
this choice costs.

**Scoring.** L0's score is `files / l0_compaction_trigger`; level n's score is
`bytes / (max_bytes_for_level_base * multiplier^(n-1))`. The level with the
highest score `>= 1` is compacted.

**Picking inputs.**
- *L0 to L1*: all L0 files (they can overlap each other, so taking a subset
  could let an older version shadow a newer one), plus every L1 file
  overlapping their combined range.
- *Ln to Ln+1*: one file, chosen round-robin with a per-level compaction
  pointer (the largest key of the previous pick) so the whole key space is
  rewritten evenly, plus the overlapping Ln+1 files.

**Trivial moves.** If an Ln file overlaps nothing in Ln+1 it is moved with a
manifest edit and no I/O. Sequential inserts mostly take this path.

**Merging.** Inputs are fed to the same `MergingIter` as scans (newest rank
first). Output is cut into new tables at `target_file_size`. Tombstones are
dropped only when no level deeper than the output level has a table
overlapping the compaction range, because otherwise the tombstone may still
be hiding an older value down there.

**Concurrency.** A compaction picks its inputs and later commits under the
`VersionSet` mutex but merges with no lock held. Only one compaction runs at a
time (`compaction_lock`). Flushes can run during the merge; they only add L0
files, which are never inputs to the running compaction, and the commit applies
its edit to the then-current version, so nothing is lost.

## 7. The manifest and recovery

The manifest (`MANIFEST`) is a CRC-framed log of `VersionEdit`s:
`log_number`, `next_file_number`, `add_file(level, number, size, smallest,
largest)` and `delete_file(level, number)`. Edits are validated against the
current state before being written (deleting an unknown file is a hard error).

`Db::open` does:

1. take an OS lock on `LOCK` (`File::try_lock`) so two processes cannot open
   the same directory;
2. replay the manifest, ignoring a torn final record (its effects were never
   made visible and its inputs were never deleted), then rewrite it as a
   single snapshot via `MANIFEST.tmp` + `fsync` + atomic rename;
3. open every live table and check its size against the manifest;
4. delete garbage: tables not in the manifest (interrupted flush or
   compaction), WALs below `log_number`, a stray `MANIFEST.tmp`;
5. replay WALs `>= log_number` in order into a memtable, truncating any torn
   tail in place;
6. write the recovered memtable as an L0 table, start a fresh WAL, record both
   in the manifest, then delete the replayed WALs.

## 8. Concurrency model

```text
              writers                              readers
                 |                                    |
     Mutex<WriterState>  (WAL + active memtable)      |
                 |                                    |
     WAL append -> MemTable::apply ---------> RwLock<Arc<SuperVersion>>
                 |   (short write lock)       read lock only to clone the Arc,
                 |                            then search with no db-wide lock
                 v
     rotate memtable: swap SuperVersion (write lock, O(1))

     background thread
       flush_lock      -> build L0 table   -> VersionSet mutex: manifest + swap
       compaction_lock -> merge tables     -> VersionSet mutex: manifest + swap
```

Lock order (outermost first): `WriterState`, then `flush_lock` or
`compaction_lock`, then `VersionSet`, then the `SuperVersion` write lock.
Readers only ever take the `SuperVersion` read lock and per-memtable read
locks, never while holding another lock, so they cannot deadlock with
writers and never wait for disk I/O done by someone else.

All locks are `parking_lot` (no poisoning, so no `unwrap()` on lock results).

## 9. File lifecycle

A compaction marks its input tables obsolete but does not delete them.
`Table` contains a `DeleteOnDrop` guard that removes the file when the last
`Arc<Table>` is dropped, so iterators and in-flight lookups holding an old
`Version` keep working. The file handle field is declared before the guard so
it is closed first, which Windows needs before a file can be deleted. Files
leaked by a crash at the wrong moment are not referenced by the manifest and
are removed by the next `open`.

## 10. On-disk formats

All integers are little-endian and fixed-width.

```text
Record framing (WAL and MANIFEST)
  crc32(len || payload) u32 | len u32 | payload

WAL payload = WriteBatch
  count u32 | { kind u8 (1 = put, 0 = delete) | klen u32 | key | [vlen u32 | value] }*

SSTable
  data block 0 | crc32
  ...
  data block N-1 | crc32
  bloom block | crc32          (bitmap || k u8; empty if bloom disabled)
  index block | crc32          (smallest key, then per block: last key, offset u64, size u32)
  footer (48 bytes)            (bloom handle, index handle, num_entries, version, crc32, magic "LSMKVSST")

Data block
  { klen u32 | vlen u32 (u32::MAX = tombstone) | key | value }*
  offset[0..n] u32 | n u32
```

Every block is checksummed and every length is bounds-checked when decoding, so
a corrupt file yields `Error::Corruption`, never a panic or an out-of-bounds
read (the block decoder is exercised with every truncation and many bit flips
in its unit tests).

## 11. The RESP server

- `server/resp.rs`: incremental RESP2 parser (`Ok(None)` means "need more
  bytes") with limits on bulk length, array length, line length and nesting
  depth, plus inline commands for telnet users. It is binary-safe.
- `server/handler.rs`: maps commands to engine calls. Values are stored with
  a one-byte header that optionally carries an absolute expiry time
  (`server/value.rs`), which gives `SET EX/PX`, `TTL`, `EXPIRE` and `PERSIST`
  without the engine knowing about TTLs. Expired keys are hidden on read and
  deleted lazily.
- Read-modify-write commands (`INCR`, `SET NX/XX/GET`, `DEL`'s count, `MSET`)
  lock 1 of 256 striped mutexes per key, in ascending stripe order to avoid
  deadlocks, so they are atomic with respect to each other without a global
  lock.
- `server/mod.rs`: one tokio task per connection. All complete frames in the
  read buffer are executed and their replies written with one `write`, so
  pipelining is efficient. Commands that can touch many keys (`KEYS`,
  `RANGE`, `DBSIZE`, `FLUSHALL`, `SAVE`) run on the blocking pool so they
  cannot stall other connections.

## 12. Testing strategy

| Layer | What is tested |
|---|---|
| unit (`src/**`) | encoders/decoders round-trip; decoders reject truncation and bit flips; bloom FP rate; block binary search; glob matcher (including a pathological pattern); handler semantics |
| `tests/crash_recovery.rs` | drop without flush; WAL truncated at many offsets (recovers exactly a prefix); bit flips; torn batches are all-or-nothing; orphan tables / `MANIFEST.tmp` cleaned up; torn manifest tail; missing table reported; 8 crash-restart cycles with background compaction |
| `tests/model.rs` | 15k random put/delete/batch/get/scan/flush/reopen ops per seed compared against a `BTreeMap`, with tiny levels so data reaches L2+; inline and background compaction; overwrite-heavy and delete-everything workloads |
| `tests/concurrency.rs` | 4 writers + 4 readers checking per-key monotonicity and sorted scans during compaction; atomic batches checked by an invariant sum; iterators surviving compaction of their tables |
| `tests/resp.rs` | random frames under random chunking; 50k random byte strings and 20k mutated frames never panic; exact redis-cli wire format; binary-safe payloads |
| `tests/server.rs` | TCP commands, 5000-deep pipelines, 8 clients racing `INCR`, inline commands, protocol errors; the **real `lsmkv-server` binary killed mid-write** and restarted with every acknowledged write checked |

The random tests use a built-in SplitMix64 PRNG with fixed seeds, so they are
reproducible; set `LSMKV_TEST_SEED` to explore other seeds.

## 13. Known limitations

- No snapshots / MVCC: iterators are consistent views, but there is no API to
  pin a snapshot for several reads.
- One writer at a time and one `write()` syscall per batch: no group commit,
  so `sync_writes = true` costs one `fsync` per write.
- A single compaction at a time; very write-heavy workloads can hit the L0
  stop trigger.
- No compression and no prefix compression inside blocks.
- `FLUSHALL` writes a tombstone per key, and `DBSIZE` / `KEYS` are full scans.
- Expired keys are only removed when read; there is no background expiry.
- The server is single-database (`SELECT 0` only), RESP2 only, and implements
  strings only (no lists, hashes, sets or pub/sub).
