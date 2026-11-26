//! Little-endian encoding helpers and a bounds-checked decoder.
//!
//! Every on-disk structure in lsmkv is encoded with fixed-width
//! little-endian integers. Decoding goes through [`Decoder`], which turns
//! every short read into [`Error::Corruption`] instead of panicking.

use crate::error::{Error, Result};

#[inline]
pub(crate) fn put_u8(buf: &mut Vec<u8>, v: u8) {
    buf.push(v);
}

#[inline]
pub(crate) fn put_u32(buf: &mut Vec<u8>, v: u32) {
    buf.extend_from_slice(&v.to_le_bytes());
}

#[inline]
pub(crate) fn put_u64(buf: &mut Vec<u8>, v: u64) {
    buf.extend_from_slice(&v.to_le_bytes());
}

/// Writes `u32 length || bytes`.
#[inline]
pub(crate) fn put_bytes(buf: &mut Vec<u8>, data: &[u8]) -> Result<()> {
    put_u32(buf, len_u32(data.len())?);
    buf.extend_from_slice(data);
    Ok(())
}

/// Converts a length to `u32`, rejecting values that do not fit.
#[inline]
pub(crate) fn len_u32(len: usize) -> Result<u32> {
    u32::try_from(len).map_err(|_| Error::InvalidArgument(format!("length {len} exceeds u32::MAX")))
}

/// Reads a little-endian `u32` from the first four bytes of `b`.
#[inline]
pub(crate) fn read_u32(b: &[u8]) -> Option<u32> {
    let s = b.get(..4)?;
    Some(u32::from_le_bytes([s[0], s[1], s[2], s[3]]))
}

/// A cursor over a byte slice whose reads fail with
/// [`Error::Corruption`] when the input is too short.
pub(crate) struct Decoder<'a> {
    buf: &'a [u8],
    pos: usize,
    what: &'static str,
}

impl<'a> Decoder<'a> {
    /// `what` names the structure being decoded and ends up in error messages.
    pub(crate) fn new(buf: &'a [u8], what: &'static str) -> Self {
        Decoder { buf, pos: 0, what }
    }

    fn take(&mut self, n: usize) -> Result<&'a [u8]> {
        let end = self
            .pos
            .checked_add(n)
            .filter(|&e| e <= self.buf.len())
            .ok_or_else(|| {
                Error::corruption(format!(
                    "{}: need {n} bytes at offset {}, only {} available",
                    self.what,
                    self.pos,
                    self.buf.len().saturating_sub(self.pos)
                ))
            })?;
        let s = &self.buf[self.pos..end];
        self.pos = end;
        Ok(s)
    }

    pub(crate) fn u8(&mut self) -> Result<u8> {
        Ok(self.take(1)?[0])
    }

    pub(crate) fn u32(&mut self) -> Result<u32> {
        let s = self.take(4)?;
        Ok(u32::from_le_bytes([s[0], s[1], s[2], s[3]]))
    }

    pub(crate) fn u64(&mut self) -> Result<u64> {
        let s = self.take(8)?;
        let mut a = [0u8; 8];
        a.copy_from_slice(s);
        Ok(u64::from_le_bytes(a))
    }

    /// Reads a `u32 length || bytes` field.
    pub(crate) fn bytes(&mut self) -> Result<&'a [u8]> {
        let n = self.u32()? as usize;
        self.take(n)
    }

    pub(crate) fn is_empty(&self) -> bool {
        self.pos >= self.buf.len()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn roundtrip() {
        let mut buf = Vec::new();
        put_u8(&mut buf, 7);
        put_u32(&mut buf, 0xdead_beef);
        put_u64(&mut buf, u64::MAX - 1);
        put_bytes(&mut buf, b"hello").unwrap();
        let mut d = Decoder::new(&buf, "test");
        assert_eq!(d.u8().unwrap(), 7);
        assert_eq!(d.u32().unwrap(), 0xdead_beef);
        assert_eq!(d.u64().unwrap(), u64::MAX - 1);
        assert_eq!(d.bytes().unwrap(), b"hello");
        assert!(d.is_empty());
        assert_eq!(read_u32(&[1, 0, 0, 0, 9]), Some(1));
    }

    #[test]
    fn short_input_is_corruption_not_panic() {
        let mut buf = Vec::new();
        put_u32(&mut buf, 100); // claims 100 bytes follow
        buf.extend_from_slice(b"abc");
        let mut d = Decoder::new(&buf, "test");
        assert!(matches!(d.bytes(), Err(Error::Corruption(_))));
        assert!(matches!(
            Decoder::new(&[1, 2], "t").u32(),
            Err(Error::Corruption(_))
        ));
    }
}
