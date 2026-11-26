//! RESP2 (REdis Serialization Protocol v2) parsing and encoding.
//!
//! The parser is incremental: [`parse`] returns `Ok(None)` when the buffer
//! does not yet hold a complete frame, so the caller can read more bytes and
//! retry. It enforces size and nesting limits so a malicious client cannot
//! make the server allocate unbounded memory, and it never panics on bad
//! input (see the fuzz-style tests in `tests/resp.rs`).
//!
//! Besides proper RESP arrays the parser accepts *inline commands*
//! (`PING\r\n`), which is what `telnet`/`nc` users type.

use std::fmt;

use bytes::Bytes;

/// Largest bulk string accepted (Redis' default `proto-max-bulk-len` is
/// 512 MiB; we are more conservative).
pub const MAX_BULK_LEN: usize = 64 << 20;
/// Largest array accepted.
pub const MAX_ARRAY_LEN: usize = 1 << 20;
/// Longest inline command or simple-string line accepted.
pub const MAX_INLINE_LEN: usize = 64 << 10;
/// Maximum nesting depth of arrays.
pub const MAX_DEPTH: usize = 32;

/// A RESP2 value.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Frame {
    /// `+OK\r\n`
    Simple(String),
    /// `-ERR message\r\n`
    Error(String),
    /// `:42\r\n`
    Integer(i64),
    /// `$5\r\nhello\r\n`
    Bulk(Bytes),
    /// `$-1\r\n` (the null bulk string)
    Null,
    /// `*2\r\n...`
    Array(Vec<Frame>),
    /// `*-1\r\n`
    NullArray,
}

impl Frame {
    /// `+OK`.
    pub fn ok() -> Frame {
        Frame::Simple("OK".into())
    }

    /// An error reply; `msg` should start with an error code such as `ERR`.
    pub fn error(msg: impl Into<String>) -> Frame {
        Frame::Error(msg.into())
    }

    /// A bulk string reply.
    pub fn bulk(b: impl Into<Bytes>) -> Frame {
        Frame::Bulk(b.into())
    }

    /// Serialises the frame onto `out`.
    pub fn encode(&self, out: &mut Vec<u8>) {
        match self {
            Frame::Simple(s) => {
                out.push(b'+');
                push_line(out, s.as_bytes());
            }
            Frame::Error(s) => {
                out.push(b'-');
                push_line(out, s.as_bytes());
            }
            Frame::Integer(i) => {
                out.push(b':');
                out.extend_from_slice(i.to_string().as_bytes());
                out.extend_from_slice(b"\r\n");
            }
            Frame::Bulk(b) => {
                out.push(b'$');
                out.extend_from_slice(b.len().to_string().as_bytes());
                out.extend_from_slice(b"\r\n");
                out.extend_from_slice(b);
                out.extend_from_slice(b"\r\n");
            }
            Frame::Null => out.extend_from_slice(b"$-1\r\n"),
            Frame::NullArray => out.extend_from_slice(b"*-1\r\n"),
            Frame::Array(items) => {
                out.push(b'*');
                out.extend_from_slice(items.len().to_string().as_bytes());
                out.extend_from_slice(b"\r\n");
                for item in items {
                    item.encode(out);
                }
            }
        }
    }

    /// Convenience wrapper around [`encode`](Self::encode).
    pub fn to_bytes(&self) -> Vec<u8> {
        let mut v = Vec::new();
        self.encode(&mut v);
        v
    }

    /// Builds the frame a client sends for a command.
    pub fn command<I, A>(args: I) -> Frame
    where
        I: IntoIterator<Item = A>,
        A: AsRef<[u8]>,
    {
        Frame::Array(
            args.into_iter()
                .map(|a| Frame::Bulk(Bytes::copy_from_slice(a.as_ref())))
                .collect(),
        )
    }
}

/// Simple strings and errors cannot contain CR or LF; replace them so a
/// stray newline in an error message cannot desynchronise the stream.
fn push_line(out: &mut Vec<u8>, s: &[u8]) {
    out.extend(
        s.iter()
            .map(|&c| if c == b'\r' || c == b'\n' { b' ' } else { c }),
    );
    out.extend_from_slice(b"\r\n");
}

/// The input violated the protocol. The connection should be closed after
/// replying with the error, as Redis does.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ProtocolError(pub String);

impl fmt::Display for ProtocolError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "Protocol error: {}", self.0)
    }
}

impl std::error::Error for ProtocolError {}

fn perr<T>(msg: impl Into<String>) -> Result<T, ProtocolError> {
    Err(ProtocolError(msg.into()))
}

/// Attempts to parse one frame from the start of `buf`.
///
/// Returns `Ok(Some((frame, consumed)))` on success, `Ok(None)` if more
/// data is needed, or an error for malformed input.
pub fn parse(buf: &[u8]) -> Result<Option<(Frame, usize)>, ProtocolError> {
    match buf.first() {
        None => Ok(None),
        Some(b'+' | b'-' | b':' | b'$' | b'*') => parse_at(buf, 0, 0),
        Some(_) => parse_inline(buf),
    }
}

/// Finds `\r\n` starting at `from`; returns the index of `\r`.
fn find_crlf(buf: &[u8], from: usize, limit: usize) -> Result<Option<usize>, ProtocolError> {
    let window = &buf[from..];
    match window.windows(2).position(|w| w == b"\r\n") {
        Some(i) if i > limit => perr("line too long"),
        Some(i) => Ok(Some(from + i)),
        None if window.len() > limit + 1 => perr("line too long"),
        None => Ok(None),
    }
}

fn parse_int(line: &[u8]) -> Result<i64, ProtocolError> {
    std::str::from_utf8(line)
        .ok()
        .filter(|s| !s.is_empty() && !s.starts_with('+'))
        .and_then(|s| s.parse::<i64>().ok())
        .map_or_else(|| perr("invalid integer"), Ok)
}

fn parse_at(buf: &[u8], pos: usize, depth: usize) -> Result<Option<(Frame, usize)>, ProtocolError> {
    if depth > MAX_DEPTH {
        return perr("nesting too deep");
    }
    let Some(&tag) = buf.get(pos) else {
        return Ok(None);
    };
    let Some(eol) = find_crlf(buf, pos + 1, MAX_INLINE_LEN)? else {
        return Ok(None);
    };
    let line = &buf[pos + 1..eol];
    let next = eol + 2;
    match tag {
        b'+' | b'-' => {
            let s = String::from_utf8_lossy(line).into_owned();
            let f = if tag == b'+' {
                Frame::Simple(s)
            } else {
                Frame::Error(s)
            };
            Ok(Some((f, next)))
        }
        b':' => Ok(Some((Frame::Integer(parse_int(line)?), next))),
        b'$' => {
            let len = parse_int(line)?;
            if len == -1 {
                return Ok(Some((Frame::Null, next)));
            }
            let len = usize::try_from(len)
                .ok()
                .filter(|&l| l <= MAX_BULK_LEN)
                .map_or_else(|| perr("invalid bulk length"), Ok)?;
            let end = next + len;
            if buf.len() < end + 2 {
                return Ok(None);
            }
            if &buf[end..end + 2] != b"\r\n" {
                return perr("bulk string not terminated by CRLF");
            }
            Ok(Some((
                Frame::Bulk(Bytes::copy_from_slice(&buf[next..end])),
                end + 2,
            )))
        }
        b'*' => {
            let len = parse_int(line)?;
            if len == -1 {
                return Ok(Some((Frame::NullArray, next)));
            }
            let len = usize::try_from(len)
                .ok()
                .filter(|&l| l <= MAX_ARRAY_LEN)
                .map_or_else(|| perr("invalid multibulk length"), Ok)?;
            // Do not trust `len` for preallocation: each element needs at
            // least 3 bytes, so cap by what could possibly be in the buffer.
            let mut items = Vec::with_capacity(len.min((buf.len() - next) / 3 + 1));
            let mut cur = next;
            for _ in 0..len {
                match parse_at(buf, cur, depth + 1)? {
                    Some((f, n)) => {
                        items.push(f);
                        cur = n;
                    }
                    None => return Ok(None),
                }
            }
            Ok(Some((Frame::Array(items), cur)))
        }
        _ => perr(format!("unexpected byte '{}'", tag.escape_ascii())),
    }
}

/// Parses an inline command: a line of whitespace-separated words, with
/// optional double or single quotes as in `redis-cli`.
fn parse_inline(buf: &[u8]) -> Result<Option<(Frame, usize)>, ProtocolError> {
    let Some(nl) = buf.iter().position(|&b| b == b'\n') else {
        if buf.len() > MAX_INLINE_LEN {
            return perr("too big inline request");
        }
        return Ok(None);
    };
    if nl > MAX_INLINE_LEN {
        return perr("too big inline request");
    }
    let line = buf[..nl].strip_suffix(b"\r").unwrap_or(&buf[..nl]);
    let words = split_args(line).map_or_else(|| perr("unbalanced quotes in request"), Ok)?;
    let frame = Frame::Array(
        words
            .into_iter()
            .map(|w| Frame::Bulk(Bytes::from(w)))
            .collect(),
    );
    Ok(Some((frame, nl + 1)))
}

/// Splits a command line into arguments, honouring `"double"` quotes (with
/// `\n`, `\t`, `\"`, `\\` and `\xHH` escapes) and `'single'` quotes.
/// Returns `None` on unbalanced quotes. Shared with `lsmkv-cli`.
pub fn split_args(line: &[u8]) -> Option<Vec<Vec<u8>>> {
    let mut out = Vec::new();
    let mut i = 0;
    while i < line.len() {
        while i < line.len() && line[i].is_ascii_whitespace() {
            i += 1;
        }
        if i >= line.len() {
            break;
        }
        let mut word = Vec::new();
        match line[i] {
            q @ (b'"' | b'\'') => {
                i += 1;
                loop {
                    let c = *line.get(i)?;
                    i += 1;
                    if c == q {
                        break;
                    }
                    if c == b'\\' && q == b'"' {
                        let e = *line.get(i)?;
                        i += 1;
                        match e {
                            b'n' => word.push(b'\n'),
                            b'r' => word.push(b'\r'),
                            b't' => word.push(b'\t'),
                            b'x' => {
                                let hex = line.get(i..i + 2)?;
                                let s = std::str::from_utf8(hex).ok()?;
                                word.push(u8::from_str_radix(s, 16).ok()?);
                                i += 2;
                            }
                            other => word.push(other),
                        }
                    } else if c == b'\\' && q == b'\'' && line.get(i) == Some(&b'\'') {
                        word.push(b'\'');
                        i += 1;
                    } else {
                        word.push(c);
                    }
                }
                // A closing quote must be followed by whitespace or the end.
                if line.get(i).is_some_and(|c| !c.is_ascii_whitespace()) {
                    return None;
                }
            }
            _ => {
                while i < line.len() && !line[i].is_ascii_whitespace() {
                    word.push(line[i]);
                    i += 1;
                }
            }
        }
        out.push(word);
    }
    Some(out)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn roundtrip(f: Frame) {
        let enc = f.to_bytes();
        assert_eq!(parse(&enc).unwrap(), Some((f, enc.len())));
    }

    #[test]
    fn all_frame_types_roundtrip() {
        roundtrip(Frame::ok());
        roundtrip(Frame::error("ERR bad"));
        roundtrip(Frame::Integer(-42));
        roundtrip(Frame::Integer(i64::MAX));
        roundtrip(Frame::bulk("hello\r\nworld"));
        roundtrip(Frame::bulk(""));
        roundtrip(Frame::Null);
        roundtrip(Frame::NullArray);
        roundtrip(Frame::Array(vec![]));
        roundtrip(Frame::Array(vec![
            Frame::Integer(1),
            Frame::Array(vec![Frame::bulk("x"), Frame::Null]),
        ]));
    }

    #[test]
    fn incomplete_input_needs_more_data() {
        let enc = Frame::command(["SET", "key", "value"]).to_bytes();
        for cut in 0..enc.len() {
            assert_eq!(parse(&enc[..cut]).unwrap(), None, "cut at {cut}");
        }
    }

    #[test]
    fn pipelined_frames_parse_one_at_a_time() {
        let mut buf = Frame::command(["PING"]).to_bytes();
        buf.extend(Frame::command(["GET", "k"]).to_bytes());
        let (f1, n1) = parse(&buf).unwrap().unwrap();
        assert_eq!(f1, Frame::command(["PING"]));
        let (f2, n2) = parse(&buf[n1..]).unwrap().unwrap();
        assert_eq!(f2, Frame::command(["GET", "k"]));
        assert_eq!(n1 + n2, buf.len());
    }

    #[test]
    fn inline_commands() {
        let (f, n) = parse(b"SET k \"hello world\"\r\nrest").unwrap().unwrap();
        assert_eq!(f, Frame::command(["SET", "k", "hello world"]));
        assert_eq!(n, 21);
        assert_eq!(parse(b"PING").unwrap(), None);
        assert_eq!(
            parse(b"ping\n").unwrap().unwrap().0,
            Frame::command(["ping"])
        );
        assert!(parse(b"SET k \"unterminated\r\n").is_err());
    }

    #[test]
    fn rejects_malformed_input() {
        assert!(parse(b"$abc\r\n").is_err());
        assert!(parse(b"$-2\r\n").is_err());
        assert!(parse(b"*-5\r\n").is_err());
        assert!(parse(b"$3\r\nabcXY").is_err());
        assert!(parse(b":12a\r\n").is_err());
        assert!(parse(b":+1\r\n").is_err());
        assert!(parse(format!("${}\r\n", MAX_BULK_LEN + 1).as_bytes()).is_err());
        assert!(parse(format!("*{}\r\n", MAX_ARRAY_LEN + 1).as_bytes()).is_err());
        let deep = "*1\r\n".repeat(MAX_DEPTH + 2);
        assert!(parse(deep.as_bytes()).is_err());
    }

    #[test]
    fn huge_declared_array_does_not_preallocate() {
        // Declares a million elements but provides none: must just wait.
        assert_eq!(parse(b"*1000000\r\n").unwrap(), None);
    }

    #[test]
    fn split_args_handles_quotes_and_escapes() {
        let words = split_args(br#"set "a b" 'c d' "\x41\n" plain"#).unwrap();
        assert_eq!(
            words,
            vec![
                b"set".to_vec(),
                b"a b".to_vec(),
                b"c d".to_vec(),
                b"A\n".to_vec(),
                b"plain".to_vec()
            ]
        );
        assert!(split_args(br#""abc"def"#).is_none());
        assert!(split_args(br#""\x4""#).is_none());
        assert_eq!(split_args(b"   ").unwrap(), Vec::<Vec<u8>>::new());
    }

    #[test]
    fn simple_strings_cannot_inject_newlines() {
        let enc = Frame::error("ERR a\r\nb").to_bytes();
        assert_eq!(enc, b"-ERR a  b\r\n");
    }
}
