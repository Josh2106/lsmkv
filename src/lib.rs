//! # lsmkv
//!
//! A persistent key-value store built on a log-structured merge tree.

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

pub use batch::WriteBatch;
pub use bytes::Bytes;
pub use db::{Db, DbStats, LevelStats};
pub use error::{Error, Result};
pub use iterator::DbIterator;
pub use options::Options;
