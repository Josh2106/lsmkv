//! End-to-end tests of the RESP server, in-process and as a real binary.

mod common;

use std::io::{BufRead, BufReader, Read, Write};
use std::net::{SocketAddr, TcpStream};
use std::path::Path;
use std::process::{Child, Command, Stdio};
use std::sync::Arc;
use std::time::Duration;

use bytes::Bytes;
use lsmkv::server::client::Client;
use lsmkv::server::resp::Frame;
use lsmkv::server::{self, Handler};
use lsmkv::{Db, Options};

/// An in-process server on an ephemeral port.
struct TestServer {
    addr: SocketAddr,
    stop: Option<tokio::sync::oneshot::Sender<()>>,
    thread: Option<std::thread::JoinHandle<()>>,
    _dir: tempfile::TempDir,
}

impl TestServer {
    fn start() -> TestServer {
        let dir = tempfile::tempdir().unwrap();
        let db = Arc::new(Db::open(dir.path(), Options::default()).unwrap());
        let (addr_tx, addr_rx) = std::sync::mpsc::channel();
        let (stop_tx, stop_rx) = tokio::sync::oneshot::channel::<()>();
        let thread = std::thread::spawn(move || {
            let rt = tokio::runtime::Builder::new_multi_thread()
                .worker_threads(2)
                .enable_all()
                .build()
                .unwrap();
            rt.block_on(async move {
                let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
                addr_tx.send(listener.local_addr().unwrap()).unwrap();
                let handler = Arc::new(Handler::new(db, 0));
                server::serve(listener, handler, async {
                    let _ = stop_rx.await;
                })
                .await
                .unwrap();
            });
        });
        TestServer {
            addr: addr_rx.recv().unwrap(),
            stop: Some(stop_tx),
            thread: Some(thread),
            _dir: dir,
        }
    }

    fn client(&self) -> Client {
        Client::connect(self.addr).unwrap()
    }
}

impl Drop for TestServer {
    fn drop(&mut self) {
        if let Some(s) = self.stop.take() {
            let _ = s.send(());
        }
        if let Some(t) = self.thread.take() {
            let _ = t.join();
        }
    }
}

fn bulk(s: &str) -> Frame {
    Frame::Bulk(Bytes::copy_from_slice(s.as_bytes()))
}

#[test]
fn basic_commands_over_tcp() {
    let srv = TestServer::start();
    let mut c = srv.client();
    assert_eq!(c.command(&["PING"]).unwrap(), Frame::Simple("PONG".into()));
    assert_eq!(c.command(&["SET", "k", "v"]).unwrap(), Frame::ok());
    assert_eq!(c.command(&["GET", "k"]).unwrap(), bulk("v"));
    assert_eq!(c.command(&["INCR", "n"]).unwrap(), Frame::Integer(1));
    assert_eq!(c.command(&["DEL", "k", "n"]).unwrap(), Frame::Integer(2));
    assert_eq!(c.command(&["DBSIZE"]).unwrap(), Frame::Integer(0));
    assert!(matches!(c.command(&["INFO"]).unwrap(), Frame::Bulk(_)));
    assert_eq!(c.command(&["QUIT"]).unwrap(), Frame::ok());
}

#[test]
fn pipelining_many_commands() {
    let srv = TestServer::start();
    let mut c = srv.client();
    let n = 5_000;
    for i in 0..n {
        c.send(&["SET".to_string(), format!("key:{i}"), format!("{i}")])
            .unwrap();
    }
    for _ in 0..n {
        assert_eq!(c.read_reply().unwrap(), Frame::ok());
    }
    for i in 0..n {
        c.send(&["GET".to_string(), format!("key:{i}")]).unwrap();
    }
    for i in 0..n {
        assert_eq!(c.read_reply().unwrap(), bulk(&i.to_string()));
    }
    assert_eq!(c.command(&["DBSIZE"]).unwrap(), Frame::Integer(n));
    match c.command(&["KEYS", "key:49??"]).unwrap() {
        Frame::Array(items) => assert_eq!(items.len(), 100),
        other => panic!("unexpected {other:?}"),
    }
    match c
        .command(&["RANGE", "key:1", "key:2", "LIMIT", "3"])
        .unwrap()
    {
        Frame::Array(items) => assert_eq!(
            items,
            vec![
                bulk("key:1"),
                bulk("1"),
                bulk("key:10"),
                bulk("10"),
                bulk("key:100"),
                bulk("100")
            ]
        ),
        other => panic!("unexpected {other:?}"),
    }
}

#[test]
fn concurrent_clients_incr_is_atomic() {
    let srv = TestServer::start();
    let threads: Vec<_> = (0..8)
        .map(|_| {
            let mut c = srv.client();
            std::thread::spawn(move || {
                for _ in 0..250 {
                    assert!(matches!(
                        c.command(&["INCR", "counter"]).unwrap(),
                        Frame::Integer(_)
                    ));
                }
            })
        })
        .collect();
    for t in threads {
        t.join().unwrap();
    }
    assert_eq!(
        srv.client().command(&["GET", "counter"]).unwrap(),
        bulk("2000")
    );
}

#[test]
fn inline_commands_and_protocol_errors() {
    let srv = TestServer::start();
    let mut s = TcpStream::connect(srv.addr).unwrap();
    s.set_read_timeout(Some(Duration::from_secs(5))).unwrap();
    s.write_all(b"PING\r\nSET greeting \"hi there\"\r\nGET greeting\r\n")
        .unwrap();
    let mut expected = b"+PONG\r\n+OK\r\n$8\r\nhi there\r\n".to_vec();
    let mut got = vec![0u8; expected.len()];
    s.read_exact(&mut got).unwrap();
    assert_eq!(got, expected);

    // A malformed frame gets an error reply and the connection is closed.
    s.write_all(b"*1\r\n$abc\r\n").unwrap();
    let mut rest = Vec::new();
    s.read_to_end(&mut rest).unwrap();
    assert!(rest.starts_with(b"-ERR Protocol error"), "{rest:?}");
    expected.clear();
}

#[test]
fn wrong_type_frames_are_rejected() {
    let srv = TestServer::start();
    let mut s = TcpStream::connect(srv.addr).unwrap();
    s.set_read_timeout(Some(Duration::from_secs(5))).unwrap();
    s.write_all(b"*2\r\n$3\r\nGET\r\n*0\r\n").unwrap();
    let mut rest = Vec::new();
    s.read_to_end(&mut rest).unwrap();
    assert!(rest.starts_with(b"-ERR Protocol error"));
}

// ---------------------------------------------------------------------
// Real-process crash test: SIGKILL/TerminateProcess the server while a
// client is writing, restart it, and verify every acknowledged write.
// ---------------------------------------------------------------------

fn spawn_server(dir: &Path) -> (Child, SocketAddr) {
    let mut child = Command::new(env!("CARGO_BIN_EXE_lsmkv-server"))
        .args(["--port", "0", "--memtable-mb", "1", "--dir"])
        .arg(dir)
        .stdout(Stdio::piped())
        .stderr(Stdio::inherit())
        .spawn()
        .expect("failed to start lsmkv-server");
    let stdout = child.stdout.take().unwrap();
    let mut line = String::new();
    BufReader::new(stdout).read_line(&mut line).unwrap();
    // "lsmkv-server x.y.z listening on 127.0.0.1:PORT (data: ...)"
    let addr = line
        .split_whitespace()
        .skip_while(|w| *w != "on")
        .nth(1)
        .unwrap_or_else(|| panic!("unexpected banner: {line}"))
        .parse()
        .unwrap();
    (child, addr)
}

#[test]
fn killed_server_keeps_every_acknowledged_write() {
    use std::sync::atomic::{AtomicU64, Ordering};

    let dir = tempfile::tempdir().unwrap();
    let (mut child, addr) = spawn_server(dir.path());
    let value = "x".repeat(200);
    let acked = Arc::new(AtomicU64::new(0));

    // A client writes as fast as it can; the server is killed under it.
    let writer = {
        let (acked, value) = (acked.clone(), value.clone());
        std::thread::spawn(move || {
            let mut c = Client::connect(addr).unwrap();
            for i in 0u64.. {
                let cmd = [
                    "SET".to_string(),
                    format!("k{i:07}"),
                    format!("{i}:{value}"),
                ];
                match c.command(&cmd) {
                    Ok(reply) => {
                        assert_eq!(reply, Frame::ok());
                        acked.store(i + 1, Ordering::SeqCst);
                    }
                    Err(_) => return, // the server died
                }
            }
        })
    };
    // ~3 MB written with a 1 MB memtable: the kill lands while flushes and
    // compactions are in flight.
    while acked.load(Ordering::SeqCst) < 15_000 {
        std::thread::sleep(Duration::from_millis(5));
    }
    child.kill().unwrap(); // TerminateProcess / SIGKILL: no flush, no cleanup
    child.wait().unwrap();
    writer.join().unwrap();
    let acked = acked.load(Ordering::SeqCst);

    let (mut child, addr) = spawn_server(dir.path());
    let mut c = Client::connect(addr).unwrap();
    // Every acknowledged write survived; at most the one in flight extra.
    let size = match c.command(&["DBSIZE"]).unwrap() {
        Frame::Integer(n) => n as u64,
        other => panic!("unexpected {other:?}"),
    };
    assert!(
        size == acked || size == acked + 1,
        "dbsize {size}, acked {acked}"
    );
    for i in (0..acked).step_by(89).chain([acked - 1]) {
        assert_eq!(
            c.command(&["GET".to_string(), format!("k{i:07}")]).unwrap(),
            bulk(&format!("{i}:{value}")),
            "key {i}"
        );
    }
    child.kill().unwrap();
    child.wait().unwrap();
}
