//! # lsmkv
//!
//! A persistent key-value store built on a log-structured merge tree.

#![warn(missing_docs)]
#![forbid(unsafe_code)]

mod batch;
mod cache;
mod coding;
mod error;
mod iterator;
mod memtable;
mod options;
mod record;
mod sstable;
mod wal;

pub use batch::WriteBatch;
pub use bytes::Bytes;
pub use error::{Error, Result};
pub use iterator::DbIterator;
pub use options::Options;
