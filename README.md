# lsmkv

[![CI](https://github.com/Josh2106/lsmkv/actions/workflows/ci.yml/badge.svg)](https://github.com/Josh2106/lsmkv/actions/workflows/ci.yml)
![Rust 1.89+](https://img.shields.io/badge/rust-1.89%2B-orange)
![License: MIT](https://img.shields.io/badge/license-MIT-blue)

**lsmkv** is a persistent key-value store written from scratch in Rust. Its
storage engine is a log-structured merge tree: a checksummed write-ahead log,
an in-memory memtable, immutable SSTables with bloom filters and a block index,
and leveled compaction on a background thread, all tied together by a manifest
so that a crash at any instant leaves a consistent database. On top of the
engine sits `lsmkv-server`, an async (tokio) TCP server that speaks the Redis
wire protocol (RESP2), so `redis-cli` and Redis client libraries can talk to
it. The engine is `#![forbid(unsafe_code)]`, has no `unwrap()` on library
paths, and is tested with crash-injection, model-based randomized and
concurrency tests.

```text
$ lsmkv-server --dir ./data &
lsmkv-server 0.1.0 listening on 127.0.0.1:6379 (data: ./data, 0 tables, 0 bytes)

$ redis-cli SET greeting "hello, lsm world"
OK
$ redis-cli GET greeting
"hello, lsm world"
```

## Contents

- [Features](#features)
- [Architecture](#architecture)
- [On-disk format](#on-disk-format)
- [Design decisions and trade-offs](#design-decisions-and-trade-offs)
- [Benchmarks](#benchmarks)
- [How to run](#how-to-run)
- [Testing](#testing)
- [Project layout](#project-layout)
- [Roadmap](#roadmap)
- [License](#license)

## Features

**Storage engine (`lsmkv` library)**
- `put`, `get`, `delete`, atomic `WriteBatch`, and ordered range scans
  (`db.scan("a".."m")`) that merge the memtables and every SSTable with a
  k-way heap merge (newest version wins).
- Write-ahead log with a CRC32 per record; replay on startup; torn or corrupt
  tails are detected and truncated; batches are all-or-nothing.
- SSTables with 4 KiB data blocks, a block index, a bloom filter (own
  implementation, k probes via double hashing), per-block checksums and a
  footer with magic number and format version.
- Leveled compaction (L0 to L6) on a background thread, with trivial moves,
  round-robin file picking and tombstone garbage collection at the bottom.
- A manifest log of table-set edits, so flushes and compactions are atomic and
  restarts are consistent. Orphaned files from interrupted work are removed.
- Sharded LRU block cache, directory locking, optional `fsync` per write.
- Thread-safe: `Db` is `Send + Sync`; readers never block on I/O done by
  writers or compactions; iterators keep a consistent snapshot even while the
  tables they read are compacted away.

**Server (`lsmkv-server`) and client (`lsmkv-cli`)**
- RESP2 with pipelining and inline commands; works with real `redis-cli`.
- `GET`, `SET` (with `EX`, `PX`, `NX`, `XX`, `KEEPTTL`, `GET`), `MGET`,
  `MSET`, `DEL`, `EXISTS`, `INCR`/`DECR`/`INCRBY`/`DECRBY`, `TTL`/`PTTL`,
  `EXPIRE`/`PEXPIRE`/`PERSIST`, `KEYS pattern` (Redis glob syntax),
  `RANGE start end [LIMIT n]` (custom ordered range scan), `PING`, `ECHO`,
  `INFO`, `DBSIZE`, `FLUSHALL`, `SAVE`, `SELECT 0`, `QUIT`.
- `lsmkv-cli`: a small `redis-cli` look-alike (one-shot, REPL, or `--demo`).
- `lsmkv-server --demo`: starts a throwaway server and runs a scripted
  session, so the project can be demoed with nothing else installed.

## Architecture

```mermaid
flowchart TB
    subgraph clients[Clients]
        RC[redis-cli / Redis libraries]
        LC[lsmkv-cli]
    end
    subgraph server[lsmkv-server - tokio]
        CONN[connection task<br/>RESP2 parser + pipelining]
        H[command handler<br/>striped key locks, TTL encoding]
    end
    subgraph engine[lsmkv engine]
        W[writer: WAL append]
        MT[active memtable<br/>BTreeMap]
        IMM[sealed memtables]
        BG[background thread<br/>flush + leveled compaction]
        MAN[(MANIFEST)]
        WAL[(WAL files)]
        subgraph levels[SSTables]
            L0[(L0: overlapping)]
            L1[(L1: sorted run)]
            LN[(L2 .. L6)]
        end
        CACHE[block cache]
    end
    RC --> CONN
    LC --> CONN
    CONN --> H --> W
    W --> WAL
    W --> MT
    MT -- full --> IMM
    IMM -- flush --> L0
    BG -- compacts --> L0 & L1 & LN
    BG -- logs edits --> MAN
    H -- get / scan --> MT & IMM & L0 & L1 & LN
    L0 & L1 & LN -.-> CACHE
```

The same picture in ASCII, with the read and write paths:

```text
 write: put(k, v)                                   read: get(k)
     |                                                  |
     v                                                  v
 +--------+   append (CRC32)   +-----------+     1. active memtable
 | writer | -----------------> | NNNN.wal  |     2. sealed memtables (newest first)
 +--------+                    +-----------+     3. L0 tables (newest first)
     | apply                                     4. one table per level L1..L6
     v                                              (range check -> bloom ->
 +-----------------+  full   +-----------------+     index -> one block read)
 | active memtable | ------> | sealed memtable |
 +-----------------+         +-----------------+
                                     | flush (background thread or writer)
                                     v
 L0  [sst][sst][sst][sst]      overlapping, newest wins
          |  compaction: all L0 + overlapping L1
          v
 L1  [-----][-----][-----]      10 MiB, sorted, non-overlapping
          |  compaction: one file + overlapping L2 (or a trivial move)
          v
 L2  [--][--][--][--][--]...    100 MiB
 ...                            x10 per level, up to L6

 MANIFEST: durable log of "add/delete table" edits; replayed on open
```

[ARCHITECTURE.md](ARCHITECTURE.md) goes deeper: the exact write, read, flush
and compaction steps, lock ordering, crash-recovery sequence and file
lifecycle.

## On-disk format

A database directory contains `NNNNNN.wal` logs, `NNNNNN.sst` tables, a
`MANIFEST` and a `LOCK` file. All integers are little-endian.

**SSTable file**

```text
+------------------------------+ offset 0
| data block 0                 |  sorted entries, ~4 KiB
| crc32 (u32)                  |
+------------------------------+
| ...                          |
+------------------------------+
| data block N-1               |
| crc32                        |
+------------------------------+ bloom_offset
| bloom filter bitmap | k (u8) |  ~10 bits per key
| crc32                        |
+------------------------------+ index_offset
| smallest key                 |  u32 len + bytes
| block count (u32)            |
| per block:                   |
|   last key | offset u64 | size u32
| crc32                        |
+------------------------------+ file_size - 48
| footer, 48 bytes:            |
|   bloom_offset u64 | bloom_size u32
|   index_offset u64 | index_size u32
|   num_entries u64  | format_version u32
|   footer_crc32 u32 | magic u64 = "LSMKVSST"
+------------------------------+
```

**Data block**

```text
+---------+---------+-----+-----------+---------------------------+-------+
| entry 0 | entry 1 | ... | entry n-1 | offset[0..n] (u32 each)   | n u32 |
+---------+---------+-----+-----------+---------------------------+-------+
entry = key_len u32 | value_len u32 | key | value
        value_len = 0xFFFFFFFF marks a tombstone (no value bytes)
```

The offset array lets a reader binary-search the block without scanning it.

**WAL and MANIFEST records** share one framing:

```text
+--------------+---------+------------------+
| crc32 u32    | len u32 | payload (len)    |   crc covers len + payload
+--------------+---------+------------------+
WAL payload      = WriteBatch: count u32 | { kind u8 | key | [value] }*
MANIFEST payload = VersionEdit: tagged fields (log_number, next_file_number,
                   add_file(level, number, size, smallest, largest),
                   delete_file(level, number))
```

## Design decisions and trade-offs

**Leveled, not size-tiered, compaction.** The target workload is Redis-like:
point reads dominate. Leveled compaction keeps each level below L0 as one
sorted run, so a lookup reads at most one table per level and space
amplification is about 1.1x. The price is write amplification: the benchmark
below measures it at about 5x (SSTable bytes per user byte) for 1M random
inserts. Size-tiered compaction would write less but read more tables per
lookup and temporarily need up to 2x space.

**`BTreeMap` memtable instead of a skip list.** Skip lists are popular in LSM
engines (LevelDB, RocksDB) mainly because they allow lock-free concurrent
inserts and reads. In lsmkv, writes are already serialised by the WAL mutex
(one append per batch), so lock-free inserts would not buy anything. A
`BTreeMap` is in `std`, needs no `unsafe`, has better cache locality, and
gives ordered range iteration for free. Readers take its `RwLock` only for the
microseconds of a lookup; scans copy their range out (reference-count bumps,
no byte copies) so they never hold the lock.

**Recency by position, not sequence numbers.** Versions of a key are ordered
by where they live (memtable > sealed memtables > L0 newest-first > L1 > ...).
With a single writer and compactions that only merge adjacent levels, "first
source that has the key wins" is always correct, which keeps entries and the
merge logic simple. The cost: no multi-read snapshot API (a scan is still a
consistent view).

**Readers never wait for I/O they did not ask for.** The current memtable,
sealed memtables and table set live in one `Arc<SuperVersion>`. Readers take a
read lock just long enough to clone that `Arc`. Flushes and compactions build
new tables with no lock held, then append a manifest edit and swap the
pointer. See [concurrency model](ARCHITECTURE.md#8-concurrency-model).

**Deferred file deletion.** Compacted tables are only marked obsolete; the
file is deleted when the last `Arc<Table>` is dropped. Long-running scans and
lookups on an old version keep working, and there is no reference counting
to get wrong by hand.

**Durability is a choice.** By default each write reaches the OS before it is
acknowledged, which survives a process crash or `kill -9` (tested with the
real server binary) but not power loss. `Options::sync_writes` / `--sync`
makes every write `fsync` the WAL. Manifest edits and new tables are always
`fsync`ed, so the table set itself is never at risk.

**Fail-stop on write errors.** If a WAL append fails half-way, later records
would be hidden behind the partial one on replay. lsmkv therefore poisons the
database for writes after such an error (as LevelDB does); reopening repairs
the log.

**TTL and Redis semantics live in the server.** The engine stores bytes. The
server prefixes values with a 1-byte header that optionally carries an
absolute expiry timestamp, giving `SET EX/PX`, `TTL`, `EXPIRE` and `PERSIST`
without touching the engine. Read-modify-write commands (`INCR`, `SET NX`)
lock one of 256 striped mutexes per key instead of a global lock.

**Few dependencies.** Runtime: `tokio`, `bytes`, `crc32fast`, `thiserror`,
`parking_lot`. Dev: `criterion`, `tempfile`. Hashing (MurmurHash64A), the
bloom filter, glob matching, the RESP codec, the block cache and the test
PRNG are implemented in this repository. Versions are pinned in `Cargo.toml`
and `Cargo.lock`.

## Benchmarks

`cargo bench --bench throughput` runs a db_bench-style workload with
**1,000,000 operations, 16-byte keys and 100-byte values**, timing every
operation individually. Default options: 4 MiB memtable, 4 KiB blocks,
10 bloom bits/key, 32 MiB block cache, `sync_writes = false`.

**Hardware:** AMD Ryzen 7 5800HS (8 cores / 16 threads), 16 GB RAM,
Micron 2450 512 GB NVMe SSD, Windows 11, Rust 1.100 (release profile).
The data directory is in the user temp folder, which Windows Defender
scans, so file-creation and `fsync` outliers are common.

Representative run (run 3 of 3):

| workload | ops | ops/s | MB/s | p50 (us) | p99 (us) | p99.9 (us) | max (us) |
|---|---:|---:|---:|---:|---:|---:|---:|
| fillseq | 1,000,000 | 250,261 | 29.0 | 3.20 | 9.10 | 48.60 | 303,603 |
| fillrandom | 1,000,000 | 193,696 | 22.5 | 3.20 | 8.00 | 49.40 | 802,722 |
| readrandom | 1,000,000 | 198,640 | 23.0 | 5.30 | 11.10 | 21.20 | 344 |
| readmissing (keys inside the key range) | 200,000 | 2,637,997 | 306.0 | 0.30 | 3.00 | 7.70 | 65 |
| readrandom, 4 threads | 1,000,000 | 662,463 | 76.8 | 6.20 | 17.20 | 27.60 | 334 |
| full ordered scan | 1,000,000 | 5,018,070 | 582.1 | - | - | - | - |

Across three runs on the same machine, throughput ranged: fillseq 94k-250k
ops/s, fillrandom 131k-246k, readrandom 115k-199k, 4-thread readrandom
347k-662k, full scan 2.9M-5.0M entries/s. Median latencies were stable
(3.1-3.7 us for writes, 5.3-7.7 us for reads). Throughput differences come
mostly from rare long stalls (the max column): an occasional flush or `fsync`
on this Windows laptop takes hundreds of milliseconds and, on one run, up to
3 s. p99.9 stayed at or below about 120 us in every run.

**Write amplification** (fillrandom, 1M distinct keys, 110.6 MiB of user data):

| measure | value |
|---|---:|
| SSTable bytes written / user bytes, at the end of the load | 3.3-3.5 |
| ... after compaction settles (`db.compact()`) | 4.9-5.3 |
| ... including WAL bytes | 6.1-6.5 |
| sequential inserts (fillseq), after settling | 2.25 (mostly trivial moves) |
| final layout | 62 SSTables, 124.5 MiB on disk; L1 ~8-10 MiB, L2 ~98 MiB, L3 ~14-18 MiB |

Bloom filters do their job: `readmissing` probes keys that fall inside every
table's key range, yet runs about 13x faster than `readrandom` because almost
every table is rejected without a block read.

**Micro-benchmarks** (`cargo bench --bench micro`, criterion, same machine):

| benchmark | time |
|---|---:|
| `put` into memtable + WAL | 4.4 us |
| `get`, hit in memtable | 1.27 us |
| `get`, hit in an SSTable (100k keys, compacted) | 1.50 us |
| `get`, miss filtered by bloom | 149 ns |
| scan 100 keys | 15.0 us |
| RESP parse of a `SET` with a 100-byte value | 347 ns |
| RESP encode of a 100-element array | 6.1 us |

The `put` cost is dominated by the one `write()` syscall per batch; group
commit is the obvious next optimisation (see roadmap). Numbers are from this
specific machine; run the benchmarks yourself to compare.

## How to run

Requires Rust 1.89 or newer.

```sh
git clone https://github.com/Josh2106/lsmkv
cd lsmkv
cargo build --release
```

### Server

```sh
./target/release/lsmkv-server --help
./target/release/lsmkv-server --dir ./lsmkv-data --port 6379
# --sync          fsync the WAL on every write
# --memtable-mb N memtable size before flushing (default 4)
# --bind ADDR     listen address (default 127.0.0.1)
```

Stop it with Ctrl-C. Restarting on the same `--dir` recovers everything,
including writes that were only in the WAL.

### With redis-cli

`redis-cli` was not installed on the machine this was developed on, so the
session below shows the expected output rather than a captured one. Wire
compatibility is verified byte-for-byte by `tests/resp.rs` (the exact frames
`redis-cli` sends) and `tests/server.rs`, and `lsmkv-cli` prints replies in
the same format; its captured output is in the next section.

```text
$ redis-cli -p 6379
127.0.0.1:6379> SET user:1 ada
OK
127.0.0.1:6379> SET session:42 alice EX 60
OK
127.0.0.1:6379> TTL session:42
(integer) 60
127.0.0.1:6379> INCRBY visits 10
(integer) 10
127.0.0.1:6379> MSET user:2 linus user:3 grace
OK
127.0.0.1:6379> KEYS user:*
1) "user:1"
2) "user:2"
3) "user:3"
127.0.0.1:6379> RANGE user: user:3
1) "user:1"
2) "ada"
3) "user:2"
4) "linus"
127.0.0.1:6379> DBSIZE
(integer) 5
```

`RANGE start end [LIMIT n]` returns key/value pairs with
`start <= key < end` in key order as a flat array; use `-` and `+` for open
ends (`RANGE - + LIMIT 10`). It is the ordered scan that Redis' hash-based
`SCAN` cannot provide.

### Without redis-cli

```sh
# one command
./target/release/lsmkv-cli -p 6379 SET hello world
# interactive prompt (quotes and \x escapes work like redis-cli)
./target/release/lsmkv-cli -p 6379
# scripted demo against a running server
./target/release/lsmkv-cli -p 6379 --demo
# zero setup: throwaway server + scripted session in one process
./target/release/lsmkv-server --demo
```

Output of `lsmkv-server --demo` (abridged):

```text
127.0.0.1:49211> SET greeting "hello, lsm world"
OK
127.0.0.1:49211> GET greeting
"hello, lsm world"
127.0.0.1:49211> INCRBY visits 9
(integer) 10
127.0.0.1:49211> KEYS user:*
1) "user:1"
2) "user:2"
3) "user:3"
127.0.0.1:49211> RANGE - + LIMIT 2
1) "greeting"
2) "hello, lsm world"
3) "order:1"
4) "book"
127.0.0.1:49211> INFO storage
# Storage
sstable_files:1
level0:files=1,bytes=294,score=0.25
flushes:1
...
```

### As a library

```rust
use lsmkv::{Db, Options, WriteBatch};

fn main() -> lsmkv::Result<()> {
    let db = Db::open("./my-data", Options::default())?;
    db.put("user:1", "ada")?;

    let mut batch = WriteBatch::new();
    batch.put("user:2", "linus").delete("user:1");
    db.write(&batch)?; // atomic, also across crashes

    for item in db.scan("user:".."user;") {
        let (key, value) = item?;
        println!("{key:?} => {value:?}");
    }
    println!("{:#?}", db.stats()); // levels, write amplification, ...
    Ok(())
}
```

### Building on Windows with the GNU toolchain

`Cargo.lock` pins `tokio`, `parking_lot` and `tempfile` to releases whose
Windows bindings ship import libraries. Newer releases use `raw-dylib`, which
on `x86_64-pc-windows-gnu` needs a full MinGW `dlltool`/`as` installation.
The MSVC toolchain and Linux/macOS are unaffected.

## Testing

```sh
cargo test                          # 90+ unit, integration and doc tests
cargo clippy --all-targets -- -D warnings
cargo fmt --check
LSMKV_TEST_SEED=1234 cargo test --test model   # explore another random seed
```

- **Crash recovery** (`tests/crash_recovery.rs`): drop without flush; WAL
  truncated at 200+ offsets (recovery must yield exactly a prefix of the
  writes); bit flips and garbage tails; torn batches are all-or-nothing;
  orphan tables and half-written manifests are cleaned up; 8 crash/restart
  cycles with background compaction.
- **Process kill** (`tests/server.rs`): the real `lsmkv-server` binary is
  killed (TerminateProcess / SIGKILL) while a client is writing, restarted,
  and every acknowledged write is verified.
- **Model-based** (`tests/model.rs`): tens of thousands of random
  put/delete/batch/get/scan/flush/reopen operations compared against a
  `BTreeMap`, with tiny level sizes so data reaches L2 and beyond.
- **Concurrency** (`tests/concurrency.rs`): readers check that values never
  go back in time and scans stay sorted while writers and compactions run;
  batch atomicity is checked with an invariant sum.
- **RESP fuzzing** (`tests/resp.rs`): random frames under random chunking,
  random bytes and mutated frames must never panic.

CI runs fmt, clippy and the full test suite on Ubuntu and Windows.

## Project layout

```text
lsmkv/
├── src/
│   ├── lib.rs              crate root, public API re-exports
│   ├── db.rs               Db: open/recovery, write/read paths, background thread
│   ├── options.rs          tuning knobs
│   ├── error.rs            Error enum (thiserror)
│   ├── batch.rs            WriteBatch and its WAL encoding
│   ├── record.rs           CRC32 record framing shared by WAL and manifest
│   ├── wal.rs              write-ahead log append / replay / truncation
│   ├── memtable.rs         BTreeMap memtable
│   ├── iterator.rs         k-way merging iterator, level iterator, DbIterator
│   ├── version.rs          immutable per-level table set
│   ├── manifest.rs         VersionEdit log + snapshot rewrite
│   ├── compaction.rs       leveled compaction picking and merging
│   ├── cache.rs            sharded LRU block cache
│   ├── coding.rs           little-endian helpers, bounds-checked decoder
│   ├── sstable/
│   │   ├── mod.rs          file format, footer
│   │   ├── block.rs        data blocks
│   │   ├── bloom.rs        bloom filter + MurmurHash64A
│   │   ├── builder.rs      table writer
│   │   └── reader.rs       table reader, TableIter, deferred deletion
│   ├── server/
│   │   ├── mod.rs          tokio accept loop and connection handling
│   │   ├── resp.rs         RESP2 parser/encoder
│   │   ├── handler.rs      command implementations
│   │   ├── value.rs        TTL value encoding
│   │   ├── glob.rs         Redis glob matching for KEYS
│   │   └── client.rs       blocking client + redis-cli style formatting
│   └── bin/
│       ├── lsmkv-server.rs
│       └── lsmkv-cli.rs
├── tests/                  integration tests (see Testing)
├── benches/
│   ├── throughput.rs       1M-op throughput / latency / write-amp benchmark
│   └── micro.rs            criterion micro-benchmarks
├── ARCHITECTURE.md
└── .github/workflows/ci.yml
```

## Roadmap

- Group commit: batch concurrent writers into one WAL write and `fsync`.
- Snapshots (sequence numbers) for repeatable multi-key reads.
- Prefix compression and optional block compression (LZ4/Snappy).
- Concurrent compactions on disjoint key ranges; sub-compactions for L0.
- Compaction filter that drops expired TTL keys, plus background expiry.
- Range tombstones so `FLUSHALL` and range deletes are O(1).
- Redis hashes and sets on top of the ordered keyspace; RESP3.
- A Linux `io_uring` read path and direct I/O experiments.
- Replication via WAL shipping.

## License

MIT, see [LICENSE](LICENSE). Copyright (c) 2026 Joshua Kumar
([@Josh2106](https://github.com/Josh2106)).
