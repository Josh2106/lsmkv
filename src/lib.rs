//! # lsmkv
//!
//! A persistent key-value store built on a log-structured merge tree.

#![warn(missing_docs)]
#![forbid(unsafe_code)]

mod coding;
mod error;
mod options;

pub use error::{Error, Result};
pub use options::Options;
