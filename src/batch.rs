//! Atomic groups of writes.

use bytes::Bytes;

use crate::coding::{Decoder, put_bytes, put_u8, put_u32};
use crate::error::{Error, Result};

const KIND_DELETE: u8 = 0;
const KIND_PUT: u8 = 1;

/// A set of puts and deletes applied atomically: after a crash either every
/// operation in the batch is visible or none is, because the whole batch is
/// a single checksummed WAL record.
///
/// ```
/// use lsmkv::WriteBatch;
/// let mut batch = WriteBatch::new();
/// batch.put("user:1", "alice");
/// batch.delete("user:2");
/// assert_eq!(batch.len(), 2);
/// ```
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct WriteBatch {
    ops: Vec<(Bytes, Option<Bytes>)>,
    approximate_size: usize,
}

impl WriteBatch {
    /// Creates an empty batch.
    pub fn new() -> Self {
        Self::default()
    }

    /// Queues `key = value`.
    pub fn put(&mut self, key: impl Into<Bytes>, value: impl Into<Bytes>) -> &mut Self {
        let (key, value) = (key.into(), value.into());
        self.approximate_size += key.len() + value.len();
        self.ops.push((key, Some(value)));
        self
    }

    /// Queues a delete of `key` (a tombstone).
    pub fn delete(&mut self, key: impl Into<Bytes>) -> &mut Self {
        let key = key.into();
        self.approximate_size += key.len();
        self.ops.push((key, None));
        self
    }

    /// Number of queued operations.
    pub fn len(&self) -> usize {
        self.ops.len()
    }

    /// `true` if no operations are queued.
    pub fn is_empty(&self) -> bool {
        self.ops.is_empty()
    }

    /// Sum of key and value lengths of all queued operations.
    pub fn approximate_size(&self) -> usize {
        self.approximate_size
    }

    /// Removes all queued operations.
    pub fn clear(&mut self) {
        self.ops.clear();
        self.approximate_size = 0;
    }

    pub(crate) fn ops(&self) -> &[(Bytes, Option<Bytes>)] {
        &self.ops
    }

    /// Serialises the batch as a WAL payload:
    /// `count u32 || { kind u8 || key || [value] }*` where `key` and
    /// `value` are `u32 len || bytes`.
    pub(crate) fn encode(&self, out: &mut Vec<u8>) -> Result<()> {
        out.clear();
        out.reserve(4 + self.approximate_size + self.ops.len() * 9);
        put_u32(out, crate::coding::len_u32(self.ops.len())?);
        for (key, value) in &self.ops {
            match value {
                Some(v) => {
                    put_u8(out, KIND_PUT);
                    put_bytes(out, key)?;
                    put_bytes(out, v)?;
                }
                None => {
                    put_u8(out, KIND_DELETE);
                    put_bytes(out, key)?;
                }
            }
        }
        Ok(())
    }

    /// Inverse of [`encode`](Self::encode).
    pub(crate) fn decode(payload: &[u8]) -> Result<Self> {
        let mut d = Decoder::new(payload, "write batch");
        let count = d.u32()? as usize;
        let mut batch = WriteBatch::new();
        for _ in 0..count {
            match d.u8()? {
                KIND_PUT => {
                    let k = Bytes::copy_from_slice(d.bytes()?);
                    let v = Bytes::copy_from_slice(d.bytes()?);
                    batch.put(k, v);
                }
                KIND_DELETE => {
                    batch.delete(Bytes::copy_from_slice(d.bytes()?));
                }
                other => {
                    return Err(Error::corruption(format!(
                        "write batch: unknown op kind {other}"
                    )));
                }
            }
        }
        if !d.is_empty() {
            return Err(Error::corruption("write batch: trailing bytes"));
        }
        Ok(batch)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn encode_decode_roundtrip() {
        let mut b = WriteBatch::new();
        b.put("a", "1")
            .delete("b")
            .put("", "empty key")
            .put("c", "");
        let mut buf = Vec::new();
        b.encode(&mut buf).unwrap();
        let d = WriteBatch::decode(&buf).unwrap();
        assert_eq!(d.ops(), b.ops());
        assert_eq!(d.approximate_size(), b.approximate_size());
    }

    #[test]
    fn decode_rejects_garbage() {
        assert!(WriteBatch::decode(&[1, 0, 0, 0, 9]).is_err());
        assert!(WriteBatch::decode(&[2, 0, 0, 0, 0, 1, 0, 0, 0, b'x']).is_err());
        let mut buf = Vec::new();
        WriteBatch::new().encode(&mut buf).unwrap();
        buf.push(0);
        assert!(WriteBatch::decode(&buf).is_err());
    }
}
