//! A minimal blocking RESP client, used by `lsmkv-cli` and the tests.

use std::io::{self, Read, Write};
use std::net::{TcpStream, ToSocketAddrs};
use std::time::Duration;

use super::resp::{self, Frame};

/// A synchronous connection to a RESP server.
#[derive(Debug)]
pub struct Client {
    stream: TcpStream,
    buf: Vec<u8>,
}

impl Client {
    /// Connects to `addr` (e.g. `"127.0.0.1:6379"`).
    pub fn connect(addr: impl ToSocketAddrs) -> io::Result<Client> {
        let stream = TcpStream::connect(addr)?;
        stream.set_nodelay(true)?;
        stream.set_read_timeout(Some(Duration::from_secs(30)))?;
        Ok(Client {
            stream,
            buf: Vec::new(),
        })
    }

    /// Sends one command and waits for its reply.
    pub fn command<A: AsRef<[u8]>>(&mut self, args: &[A]) -> io::Result<Frame> {
        self.send(args)?;
        self.read_reply()
    }

    /// Sends a command without waiting for the reply (for pipelining).
    pub fn send<A: AsRef<[u8]>>(&mut self, args: &[A]) -> io::Result<()> {
        self.stream
            .write_all(&Frame::command(args.iter().map(AsRef::as_ref)).to_bytes())
    }

    /// Reads the next reply from the server.
    pub fn read_reply(&mut self) -> io::Result<Frame> {
        loop {
            match resp::parse(&self.buf) {
                Ok(Some((frame, used))) => {
                    self.buf.drain(..used);
                    return Ok(frame);
                }
                Ok(None) => {}
                Err(e) => return Err(io::Error::new(io::ErrorKind::InvalidData, e)),
            }
            let mut chunk = [0u8; 16 << 10];
            let n = self.stream.read(&mut chunk)?;
            if n == 0 {
                return Err(io::ErrorKind::UnexpectedEof.into());
            }
            self.buf.extend_from_slice(&chunk[..n]);
        }
    }
}

/// The scripted session run by `lsmkv-cli --demo` and `lsmkv-server --demo`.
pub const DEMO_SCRIPT: &[&str] = &[
    "PING",
    "SET greeting \"hello, lsm world\"",
    "GET greeting",
    "SET session:42 alice EX 60",
    "TTL session:42",
    "INCR visits",
    "INCRBY visits 9",
    "MSET user:1 ada user:2 linus user:3 grace order:1 book",
    "KEYS user:*",
    "RANGE user: user:3",
    "RANGE - + LIMIT 2",
    "EXISTS user:1 user:9",
    "DEL user:3",
    "DBSIZE",
    "SAVE",
    "INFO storage",
];

/// Runs [`DEMO_SCRIPT`] against `client`, printing each command and reply
/// in `redis-cli` style to `out`.
pub fn run_demo(client: &mut Client, prompt: &str, out: &mut impl Write) -> io::Result<()> {
    for line in DEMO_SCRIPT {
        let args = resp::split_args(line.as_bytes())
            .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidInput, "bad demo line"))?;
        let reply = client.command(&args)?;
        writeln!(out, "{prompt}> {line}")?;
        writeln!(out, "{}", format_command_reply(&args[0], &reply))?;
    }
    Ok(())
}

/// Like [`format_reply`], but prints the bulk-string reply of `INFO` as raw
/// text, which is what `redis-cli` does.
pub fn format_command_reply(command: &[u8], reply: &Frame) -> String {
    match reply {
        Frame::Bulk(b) if command.eq_ignore_ascii_case(b"info") => String::from_utf8_lossy(b)
            .replace("\r\n", "\n")
            .trim_end()
            .to_string(),
        _ => format_reply(reply),
    }
}

/// Formats a reply the way `redis-cli` does.
pub fn format_reply(frame: &Frame) -> String {
    let mut out = String::new();
    format_into(frame, 0, &mut out);
    out
}

fn format_into(frame: &Frame, indent: usize, out: &mut String) {
    match frame {
        Frame::Simple(s) => out.push_str(s),
        Frame::Error(e) => {
            out.push_str("(error) ");
            out.push_str(e);
        }
        Frame::Integer(i) => out.push_str(&format!("(integer) {i}")),
        Frame::Bulk(b) => out.push_str(&quote(b)),
        Frame::Null | Frame::NullArray => out.push_str("(nil)"),
        Frame::Array(items) if items.is_empty() => out.push_str("(empty array)"),
        Frame::Array(items) => {
            let width = items.len().to_string().len();
            for (i, item) in items.iter().enumerate() {
                if i > 0 {
                    out.push('\n');
                    out.push_str(&" ".repeat(indent));
                }
                let label = format!("{:>width$}) ", i + 1);
                out.push_str(&label);
                format_into(item, indent + label.len(), out);
            }
        }
    }
}

/// Quotes a bulk string, escaping non-printable bytes like `redis-cli`.
fn quote(b: &[u8]) -> String {
    let mut s = String::with_capacity(b.len() + 2);
    s.push('"');
    for &c in b {
        match c {
            b'"' => s.push_str("\\\""),
            b'\\' => s.push_str("\\\\"),
            b'\n' => s.push_str("\\n"),
            b'\r' => s.push_str("\\r"),
            b'\t' => s.push_str("\\t"),
            0x20..=0x7e => s.push(c as char),
            _ => s.push_str(&format!("\\x{c:02x}")),
        }
    }
    s.push('"');
    s
}

#[cfg(test)]
mod tests {
    use super::*;
    use bytes::Bytes;

    #[test]
    fn formatting_matches_redis_cli() {
        assert_eq!(format_reply(&Frame::ok()), "OK");
        assert_eq!(format_reply(&Frame::Integer(3)), "(integer) 3");
        assert_eq!(format_reply(&Frame::Null), "(nil)");
        assert_eq!(format_reply(&Frame::error("ERR x")), "(error) ERR x");
        assert_eq!(
            format_reply(&Frame::Bulk(Bytes::from_static(b"a\"b\n\x01"))),
            "\"a\\\"b\\n\\x01\""
        );
        assert_eq!(format_reply(&Frame::Array(vec![])), "(empty array)");
        assert_eq!(
            format_reply(&Frame::Array(vec![
                Frame::bulk("k"),
                Frame::Array(vec![Frame::Integer(1), Frame::Null])
            ])),
            "1) \"k\"\n2) 1) (integer) 1\n   2) (nil)"
        );
    }
}
