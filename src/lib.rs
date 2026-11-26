//! # lsmkv
//!
//! A persistent key-value store built on a log-structured merge tree, plus a
//! Redis-protocol (RESP2) server in [`server`].
//!
//! ```text
//!   put/delete --> WAL (fsync optional) --> MemTable (BTreeMap)
//!                                              | full
//!                                              v
//!                                   sealed MemTable --flush--> L0 SSTables
//!                                                                  |
//!                                         leveled compaction (bg thread)
//!                                                                  v
//!                                                     L1 .. L6 SSTables
//! ```
//!
//! * Writes go to a checksummed write-ahead log and then an in-memory
//!   memtable. Full memtables are flushed to immutable SSTables.
//! * SSTables carry an index and a bloom filter, so a point lookup costs
//!   at most one data-block read per level that might hold the key.
//! * A background thread compacts levels to bound read and space
//!   amplification; a manifest log makes the table set crash consistent.
//!
//! ```
//! use lsmkv::{Db, Options, WriteBatch};
//!
//! # fn main() -> lsmkv::Result<()> {
//! let dir = tempfile::tempdir()?;
//! let db = Db::open(dir.path(), Options::default())?;
//!
//! let mut batch = WriteBatch::new();
//! batch.put("user:1", "alice").put("user:2", "bob").delete("user:3");
//! db.write(&batch)?; // atomic
//!
//! for item in db.scan("user:".."user;") {
//!     let (key, value) = item?;
//!     println!("{key:?} = {value:?}");
//! }
//! # Ok(()) }
//! ```

#![warn(missing_docs)]
#![forbid(unsafe_code)]

mod batch;
mod cache;
mod coding;
mod compaction;
mod db;
mod error;
mod iterator;
mod manifest;
mod memtable;
mod options;
mod record;
mod sstable;
mod version;
mod wal;

pub mod server;

pub use batch::WriteBatch;
pub use bytes::Bytes;
pub use db::{Db, DbStats, LevelStats};
pub use error::{Error, Result};
pub use iterator::DbIterator;
pub use options::Options;
