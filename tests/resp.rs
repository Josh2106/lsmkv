//! Fuzz-style tests for the RESP parser: it must never panic, must agree
//! with the encoder, and must be insensitive to how input is chunked.

mod common;

use bytes::Bytes;
use common::Rng;
use lsmkv::server::resp::{Frame, parse};

fn random_frame(rng: &mut Rng, depth: usize) -> Frame {
    match rng.below(if depth > 3 { 6 } else { 7 }) {
        0 => Frame::Simple(format!("simple-{}", rng.below(1000))),
        1 => Frame::Error(format!("ERR e{}", rng.below(1000))),
        2 => Frame::Integer(rng.next_u64() as i64),
        3 => {
            let len = rng.below(64) as usize;
            Frame::Bulk(Bytes::from(rng.bytes(len)))
        }
        4 => Frame::Null,
        5 => Frame::NullArray,
        _ => {
            let n = rng.below(6) as usize;
            Frame::Array((0..n).map(|_| random_frame(rng, depth + 1)).collect())
        }
    }
}

/// Feeds `data` to the parser in random-sized chunks, the way it arrives
/// from a socket, collecting every frame parsed.
fn parse_chunked(data: &[u8], rng: &mut Rng) -> Vec<Frame> {
    let mut buf = Vec::new();
    let mut out = Vec::new();
    let mut pos = 0;
    while pos < data.len() {
        let n = (1 + rng.below(16) as usize).min(data.len() - pos);
        buf.extend_from_slice(&data[pos..pos + n]);
        pos += n;
        while let Some((frame, used)) = parse(&buf).expect("valid stream") {
            out.push(frame);
            buf.drain(..used);
        }
    }
    assert!(buf.is_empty(), "leftover bytes after a complete stream");
    out
}

#[test]
fn random_frames_roundtrip_under_random_chunking() {
    let mut rng = Rng::new(common::seed(1));
    for _ in 0..2_000 {
        let frames: Vec<Frame> = (0..1 + rng.below(5))
            .map(|_| random_frame(&mut rng, 0))
            .collect();
        let mut wire = Vec::new();
        for f in &frames {
            f.encode(&mut wire);
        }
        assert_eq!(parse_chunked(&wire, &mut rng), frames);
    }
}

#[test]
fn random_bytes_never_panic() {
    let mut rng = Rng::new(common::seed(2));
    let alphabet = b"*$+-:\r\n0123456789-abc \"'\\x";
    for _ in 0..50_000 {
        let len = rng.below(48) as usize;
        let data: Vec<u8> = if rng.chance(50) {
            rng.bytes(len)
        } else {
            (0..len)
                .map(|_| alphabet[rng.below(alphabet.len() as u64) as usize])
                .collect()
        };
        if let Ok(Some((_, used))) = parse(&data) {
            assert!(used <= data.len());
        }
    }
}

#[test]
fn mutated_valid_frames_never_panic() {
    let mut rng = Rng::new(common::seed(3));
    for _ in 0..20_000 {
        let mut wire = random_frame(&mut rng, 0).to_bytes();
        for _ in 0..1 + rng.below(3) {
            let i = rng.below(wire.len() as u64) as usize;
            match rng.below(3) {
                0 => wire[i] = rng.next_u64() as u8,
                1 => {
                    wire.remove(i);
                }
                _ => wire.insert(i, b"\r\n*$-:0"[rng.below(7) as usize]),
            }
            if wire.is_empty() {
                break;
            }
        }
        let _ = parse(&wire);
    }
}

#[test]
fn redis_cli_wire_format() {
    // Exactly what `redis-cli SET mykey "hello world"` sends.
    let wire = b"*3\r\n$3\r\nSET\r\n$5\r\nmykey\r\n$11\r\nhello world\r\n";
    let (frame, used) = parse(wire).unwrap().unwrap();
    assert_eq!(used, wire.len());
    assert_eq!(frame, Frame::command(["SET", "mykey", "hello world"]));
    // And the replies it expects.
    assert_eq!(Frame::ok().to_bytes(), b"+OK\r\n");
    assert_eq!(Frame::Null.to_bytes(), b"$-1\r\n");
    assert_eq!(Frame::Integer(7).to_bytes(), b":7\r\n");
    assert_eq!(
        Frame::Array(vec![Frame::bulk("a"), Frame::Null]).to_bytes(),
        b"*2\r\n$1\r\na\r\n$-1\r\n"
    );
}

#[test]
fn binary_safe_bulk_strings() {
    let payload: Vec<u8> = (0..=255u8).collect();
    let f = Frame::command([&b"SET"[..], b"k\r\n", &payload]);
    let wire = f.to_bytes();
    assert_eq!(parse(&wire).unwrap().unwrap().0, f);
}
