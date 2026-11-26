//! # lsmkv
//!
//! A persistent key-value store built on a log-structured merge tree.

#![warn(missing_docs)]
#![forbid(unsafe_code)]

mod batch;
mod coding;
mod error;
mod options;
mod record;
mod wal;

pub use batch::WriteBatch;
pub use error::{Error, Result};
pub use options::Options;
