//! Error type shared by every layer of the storage engine.

use std::io;
use std::path::PathBuf;

/// Convenience alias used throughout the crate.
pub type Result<T> = std::result::Result<T, Error>;

/// Everything that can go wrong inside the storage engine.
#[derive(Debug, thiserror::Error)]
pub enum Error {
    /// An underlying I/O operation failed.
    #[error("I/O error: {0}")]
    Io(#[from] io::Error),

    /// On-disk data failed validation (bad checksum, bad magic, impossible
    /// length, ...). The string describes what was being decoded.
    #[error("corruption detected: {0}")]
    Corruption(String),

    /// The caller passed an argument the engine cannot accept.
    #[error("invalid argument: {0}")]
    InvalidArgument(String),

    /// Another process (or another `Db` in this process) holds the lock on
    /// the database directory.
    #[error("database directory {0} is locked by another instance")]
    Locked(PathBuf),

    /// A background task failed earlier and the database refuses further
    /// writes to avoid making things worse.
    #[error("background error: {0}")]
    Background(String),
}

impl Error {
    /// Shorthand for building an [`Error::Corruption`].
    pub(crate) fn corruption(msg: impl Into<String>) -> Self {
        Error::Corruption(msg.into())
    }
}
