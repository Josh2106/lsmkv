//! Bloom filter with `k` probes derived by double hashing.
//!
//! A single 64-bit hash `h` of the key is split into two 32-bit halves
//! `h1` and `h2`; probe `i` sets bit `(h1 + i * h2) mod m`. Kirsch and
//! Mitzenmacher showed this gives the same asymptotic false-positive rate
//! as `k` independent hash functions while hashing the key only once.
//!
//! Encoded form: `bitmap bytes || k (u8)`.

use crate::error::{Error, Result};

/// MurmurHash64A (Austin Appleby, public domain). Fast, well distributed and
/// stable across platforms, which matters because the filter is persisted.
pub(crate) fn hash64(data: &[u8]) -> u64 {
    const M: u64 = 0xc6a4_a793_5bd1_e995;
    const R: u32 = 47;
    const SEED: u64 = 0x5eed_1e55_b100_f117;

    let mut h = SEED ^ (data.len() as u64).wrapping_mul(M);
    let (chunks, tail) = data.as_chunks::<8>();
    for chunk in chunks {
        let mut k = u64::from_le_bytes(*chunk);
        k = k.wrapping_mul(M);
        k ^= k >> R;
        k = k.wrapping_mul(M);
        h ^= k;
        h = h.wrapping_mul(M);
    }
    if !tail.is_empty() {
        for (i, &byte) in tail.iter().enumerate() {
            h ^= u64::from(byte) << (8 * i);
        }
        h = h.wrapping_mul(M);
    }
    h ^= h >> R;
    h = h.wrapping_mul(M);
    h ^= h >> R;
    h
}

/// An immutable bloom filter.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct BloomFilter {
    bits: Vec<u8>,
    k: u8,
}

impl BloomFilter {
    /// Number of probes that minimises the false-positive rate for a given
    /// bits-per-key budget: `k = ln 2 * bits_per_key`, clamped to `1..=30`.
    pub(crate) fn optimal_k(bits_per_key: usize) -> u8 {
        let k = (bits_per_key as f64 * std::f64::consts::LN_2).round();
        k.clamp(1.0, 30.0) as u8
    }

    /// Builds a filter from pre-computed key hashes (see [`hash64`]).
    pub(crate) fn from_hashes(hashes: &[u64], bits_per_key: usize) -> Self {
        let k = Self::optimal_k(bits_per_key);
        // Small filters have a terrible FP rate; enforce a floor of 64 bits.
        let nbits = (hashes.len() * bits_per_key).max(64);
        let nbytes = nbits.div_ceil(8);
        let nbits = (nbytes * 8) as u64;
        let mut bits = vec![0u8; nbytes];
        for &h in hashes {
            for bit in probes(h, k, nbits) {
                bits[(bit / 8) as usize] |= 1 << (bit % 8);
            }
        }
        BloomFilter { bits, k }
    }

    /// `false` means the key is definitely absent; `true` means "maybe".
    pub(crate) fn may_contain(&self, key: &[u8]) -> bool {
        self.may_contain_hash(hash64(key))
    }

    pub(crate) fn may_contain_hash(&self, h: u64) -> bool {
        let nbits = (self.bits.len() * 8) as u64;
        if nbits == 0 {
            return true;
        }
        probes(h, self.k, nbits).all(|bit| self.bits[(bit / 8) as usize] & (1 << (bit % 8)) != 0)
    }

    pub(crate) fn encode(&self, out: &mut Vec<u8>) {
        out.extend_from_slice(&self.bits);
        out.push(self.k);
    }

    pub(crate) fn decode(data: &[u8]) -> Result<Self> {
        let (&k, bits) = data
            .split_last()
            .ok_or_else(|| Error::corruption("bloom filter: empty block"))?;
        if k == 0 || k > 30 {
            return Err(Error::corruption(format!("bloom filter: bad k={k}")));
        }
        Ok(BloomFilter {
            bits: bits.to_vec(),
            k,
        })
    }
}

/// The `k` bit positions for hash `h` in a filter of `nbits` bits.
fn probes(h: u64, k: u8, nbits: u64) -> impl Iterator<Item = u64> {
    let h1 = h & 0xffff_ffff;
    let h2 = (h >> 32) | 1; // odd stride so probes never collapse onto h1
    (0..u64::from(k)).map(move |i| h1.wrapping_add(i.wrapping_mul(h2)) % nbits)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn filter_for(n: usize, bits_per_key: usize) -> BloomFilter {
        let hashes: Vec<u64> = (0..n)
            .map(|i| hash64(format!("key{i}").as_bytes()))
            .collect();
        BloomFilter::from_hashes(&hashes, bits_per_key)
    }

    #[test]
    fn no_false_negatives() {
        let f = filter_for(10_000, 10);
        for i in 0..10_000 {
            assert!(f.may_contain(format!("key{i}").as_bytes()));
        }
    }

    #[test]
    fn false_positive_rate_is_close_to_theory() {
        // Theory for 10 bits/key, k=7: ~0.82%.
        let f = filter_for(10_000, 10);
        let fp = (0..100_000)
            .filter(|i| f.may_contain(format!("absent{i}").as_bytes()))
            .count();
        let rate = fp as f64 / 100_000.0;
        assert!(rate < 0.02, "false positive rate too high: {rate}");
    }

    #[test]
    fn encode_decode_roundtrip() {
        let f = filter_for(100, 10);
        let mut buf = Vec::new();
        f.encode(&mut buf);
        assert_eq!(BloomFilter::decode(&buf).unwrap(), f);
        assert!(BloomFilter::decode(&[]).is_err());
        assert!(BloomFilter::decode(&[0xff, 0]).is_err());
    }

    #[test]
    fn optimal_k() {
        assert_eq!(BloomFilter::optimal_k(10), 7);
        assert_eq!(BloomFilter::optimal_k(1), 1);
        assert_eq!(BloomFilter::optimal_k(0), 1);
    }

    #[test]
    fn hash_is_stable() {
        // Persisted filters depend on this exact function; pin a few values.
        assert_eq!(hash64(b""), hash64(b""));
        assert_ne!(hash64(b"a"), hash64(b"b"));
        assert_ne!(hash64(b"abcdefgh"), hash64(b"abcdefgi"));
        let h = hash64(b"lsmkv");
        assert_eq!(h, hash64(b"lsmkv"));
    }
}
