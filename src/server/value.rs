//! How the server stores Redis values (with optional expiry) in the engine.
//!
//! The storage engine knows nothing about TTLs; the server prefixes every
//! value with a one-byte header:
//!
//! ```text
//! 0x00 | data                      no expiry
//! 0x01 | expire_at_ms (u64 LE) | data
//! ```
//!
//! Expired values are treated as absent on read and deleted lazily.

use std::time::{SystemTime, UNIX_EPOCH};

use bytes::Bytes;

const TAG_PLAIN: u8 = 0;
const TAG_EXPIRING: u8 = 1;

/// Milliseconds since the Unix epoch.
pub fn now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| d.as_millis() as u64)
}

/// A decoded stored value.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StoredValue {
    /// The user's bytes.
    pub data: Bytes,
    /// Absolute expiry time in Unix milliseconds, if any.
    pub expire_at_ms: Option<u64>,
}

impl StoredValue {
    /// Encodes for storage.
    pub fn encode(data: &[u8], expire_at_ms: Option<u64>) -> Bytes {
        let mut out = Vec::with_capacity(data.len() + 9);
        match expire_at_ms {
            None => out.push(TAG_PLAIN),
            Some(at) => {
                out.push(TAG_EXPIRING);
                out.extend_from_slice(&at.to_le_bytes());
            }
        }
        out.extend_from_slice(data);
        Bytes::from(out)
    }

    /// Decodes a stored value. Unknown or truncated headers are treated as
    /// a plain value so data written by other tools is still readable.
    pub fn decode(raw: Bytes) -> StoredValue {
        match raw.first() {
            Some(&TAG_PLAIN) => StoredValue {
                data: raw.slice(1..),
                expire_at_ms: None,
            },
            Some(&TAG_EXPIRING) if raw.len() >= 9 => {
                let mut a = [0u8; 8];
                a.copy_from_slice(&raw[1..9]);
                StoredValue {
                    data: raw.slice(9..),
                    expire_at_ms: Some(u64::from_le_bytes(a)),
                }
            }
            _ => StoredValue {
                data: raw,
                expire_at_ms: None,
            },
        }
    }

    /// `true` if the value has expired at time `now`.
    pub fn is_expired(&self, now: u64) -> bool {
        self.expire_at_ms.is_some_and(|at| at <= now)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn roundtrip() {
        let v = StoredValue::decode(StoredValue::encode(b"hello", None));
        assert_eq!(v.data, Bytes::from_static(b"hello"));
        assert_eq!(v.expire_at_ms, None);
        let v = StoredValue::decode(StoredValue::encode(b"", Some(1234)));
        assert_eq!(v.data, Bytes::new());
        assert_eq!(v.expire_at_ms, Some(1234));
        assert!(v.is_expired(1234) && !v.is_expired(1233));
    }

    #[test]
    fn foreign_values_are_passed_through() {
        let v = StoredValue::decode(Bytes::from_static(b"\x07raw"));
        assert_eq!(v.data, Bytes::from_static(b"\x07raw"));
        let v = StoredValue::decode(Bytes::from_static(b"\x01short"));
        assert_eq!(v.data, Bytes::from_static(b"\x01short"));
    }
}
