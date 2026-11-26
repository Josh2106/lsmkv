//! Redis-compatible glob matching for `KEYS`.
//!
//! Supports `*`, `?`, `[abc]`, `[^abc]`, `[a-z]` and `\` escapes, matching
//! byte-wise like Redis' `stringmatchlen`. Matching is iterative with
//! single-star backtracking, so it runs in `O(pattern * key)` worst case
//! and cannot blow the stack on hostile patterns.

/// Returns `true` if `key` matches `pattern`.
pub fn glob_match(pattern: &[u8], key: &[u8]) -> bool {
    let (mut p, mut s) = (0usize, 0usize);
    // Position just after the most recent `*` and the key position it is
    // currently assumed to have consumed up to.
    let mut backtrack: Option<(usize, usize)> = None;

    while s < key.len() {
        if p < pattern.len() {
            if pattern[p] == b'*' {
                // Collapse runs of stars.
                while p < pattern.len() && pattern[p] == b'*' {
                    p += 1;
                }
                if p == pattern.len() {
                    return true;
                }
                backtrack = Some((p, s));
                continue;
            }
            if let Some(next) = match_one(pattern, p, key[s]) {
                p = next;
                s += 1;
                continue;
            }
        }
        match backtrack {
            Some((bp, bs)) => {
                // Let the last star swallow one more byte and retry.
                p = bp;
                s = bs + 1;
                backtrack = Some((bp, bs + 1));
            }
            None => return false,
        }
    }
    while p < pattern.len() && pattern[p] == b'*' {
        p += 1;
    }
    p == pattern.len()
}

/// Tries to match a single non-star pattern element at `p` against byte `c`.
/// Returns the index of the next pattern element on success.
fn match_one(pattern: &[u8], p: usize, c: u8) -> Option<usize> {
    match pattern[p] {
        b'?' => Some(p + 1),
        b'\\' if p + 1 < pattern.len() => (pattern[p + 1] == c).then_some(p + 2),
        b'[' => {
            let (matched, next) = match_class(pattern, p + 1, c);
            matched.then_some(next)
        }
        lit => (lit == c).then_some(p + 1),
    }
}

/// Matches a `[...]` class starting just after the `[`. Returns whether
/// `c` is in the class and the index just past the closing `]` (or the end
/// of the pattern if the class is unterminated, as Redis does).
fn match_class(pattern: &[u8], mut i: usize, c: u8) -> (bool, usize) {
    let negate = pattern.get(i) == Some(&b'^');
    if negate {
        i += 1;
    }
    let mut matched = false;
    while i < pattern.len() && pattern[i] != b']' {
        if pattern[i] == b'\\' && i + 1 < pattern.len() {
            matched |= pattern[i + 1] == c;
            i += 2;
        } else if i + 2 < pattern.len() && pattern[i + 1] == b'-' && pattern[i + 2] != b']' {
            let (mut lo, mut hi) = (pattern[i], pattern[i + 2]);
            if lo > hi {
                std::mem::swap(&mut lo, &mut hi);
            }
            matched |= (lo..=hi).contains(&c);
            i += 3;
        } else {
            matched |= pattern[i] == c;
            i += 1;
        }
    }
    let next = if i < pattern.len() { i + 1 } else { i };
    (matched != negate, next)
}

/// The literal prefix every matching key must start with, used to turn a
/// `KEYS prefix*` into a range scan instead of a full scan.
pub fn literal_prefix(pattern: &[u8]) -> Vec<u8> {
    let mut out = Vec::new();
    let mut i = 0;
    while i < pattern.len() {
        match pattern[i] {
            b'*' | b'?' | b'[' => break,
            b'\\' if i + 1 < pattern.len() => {
                out.push(pattern[i + 1]);
                i += 2;
            }
            b'\\' => break,
            c => {
                out.push(c);
                i += 1;
            }
        }
    }
    out
}

/// Smallest key strictly greater than every key starting with `prefix`
/// (`None` if no such key exists, e.g. the prefix is all `0xff`).
pub fn prefix_upper_bound(prefix: &[u8]) -> Option<Vec<u8>> {
    let mut end = prefix.to_vec();
    while let Some(last) = end.pop() {
        if last < 0xff {
            end.push(last + 1);
            return Some(end);
        }
    }
    None
}

#[cfg(test)]
mod tests {
    use super::*;

    fn m(p: &str, k: &str) -> bool {
        glob_match(p.as_bytes(), k.as_bytes())
    }

    #[test]
    fn redis_examples() {
        // From the Redis KEYS documentation.
        assert!(m("h?llo", "hello") && m("h?llo", "hallo") && m("h?llo", "hxllo"));
        assert!(m("h*llo", "hllo") && m("h*llo", "heeeello"));
        assert!(m("h[ae]llo", "hello") && m("h[ae]llo", "hallo") && !m("h[ae]llo", "hillo"));
        assert!(m("h[^e]llo", "hallo") && m("h[^e]llo", "hbllo") && !m("h[^e]llo", "hello"));
        assert!(m("h[a-b]llo", "hallo") && m("h[a-b]llo", "hbllo") && !m("h[a-b]llo", "hcllo"));
    }

    #[test]
    fn stars_and_edges() {
        assert!(m("*", "") && m("*", "anything") && m("**", "x"));
        assert!(m("", "") && !m("", "a"));
        assert!(m("a*b*c", "aXXbYYc") && !m("a*b*c", "aXXbYY"));
        assert!(m("*.txt", "notes.txt") && !m("*.txt", "notes.txt.bak"));
        assert!(m("user:*:name", "user:42:name"));
        assert!(m("\\*", "*") && !m("\\*", "x"));
        assert!(m("[z-a]", "m"), "reversed ranges are swapped like Redis");
        assert!(m("[abc", "b"), "unterminated class");
        assert!(m("a[\\]]b", "a]b"));
    }

    #[test]
    fn pathological_pattern_is_fast() {
        let key = "a".repeat(10_000);
        let pat = format!("{}b", "a*".repeat(50));
        let t = std::time::Instant::now();
        assert!(!glob_match(pat.as_bytes(), key.as_bytes()));
        assert!(t.elapsed().as_secs() < 5);
    }

    #[test]
    fn prefixes() {
        assert_eq!(literal_prefix(b"user:*"), b"user:");
        assert_eq!(literal_prefix(b"a\\*b?"), b"a*b");
        assert_eq!(literal_prefix(b"*x"), b"");
        assert_eq!(prefix_upper_bound(b"ab"), Some(b"ac".to_vec()));
        assert_eq!(prefix_upper_bound(b"a\xff"), Some(b"b".to_vec()));
        assert_eq!(prefix_upper_bound(b"\xff\xff"), None);
        assert_eq!(prefix_upper_bound(b""), None);
    }
}
