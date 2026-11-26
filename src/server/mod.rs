//! A Redis-protocol (RESP2) TCP server on top of [`Db`](crate::Db).
//!
//! Each connection is a tokio task that reads into a buffer, parses as many
//! complete frames as are available (so pipelined requests are handled in
//! one go), executes them and writes all replies back with a single write.
//!
//! Engine calls are synchronous. Point operations take microseconds and run
//! inline on the async worker; commands that may scan many keys (`KEYS`,
//! `RANGE`, `DBSIZE`, `FLUSHALL`, `SAVE`) are moved to tokio's blocking pool.

pub mod client;
pub mod glob;
mod handler;
pub mod resp;
pub mod value;

use std::future::Future;
use std::io;
use std::sync::Arc;
use std::sync::atomic::Ordering;

use bytes::{Buf, Bytes, BytesMut};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};

pub use handler::{COMMANDS, Handler, ServerCounters, is_heavy_command};
use resp::Frame;

/// Accepts connections on `listener` until `shutdown` resolves.
///
/// Connections that are open when `shutdown` fires are not waited for;
/// dropping the runtime closes them.
pub async fn serve(
    listener: TcpListener,
    handler: Arc<Handler>,
    shutdown: impl Future<Output = ()>,
) -> io::Result<()> {
    tokio::pin!(shutdown);
    loop {
        tokio::select! {
            accepted = listener.accept() => {
                let (socket, _peer) = match accepted {
                    Ok(v) => v,
                    Err(e) => {
                        // Typically EMFILE or a reset during the handshake;
                        // keep serving the other clients.
                        eprintln!("lsmkv-server: accept failed: {e}");
                        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
                        continue;
                    }
                };
                let handler = handler.clone();
                tokio::spawn(async move {
                    let counters = &handler.counters;
                    counters.connected_clients.fetch_add(1, Ordering::Relaxed);
                    counters.total_connections.fetch_add(1, Ordering::Relaxed);
                    let _ = handle_connection(socket, &handler).await;
                    handler.counters.connected_clients.fetch_sub(1, Ordering::Relaxed);
                });
            }
            () = &mut shutdown => return Ok(()),
        }
    }
}

/// Converts a parsed request frame into command arguments.
fn into_args(frame: Frame) -> Result<Vec<Bytes>, String> {
    match frame {
        Frame::Array(items) => items
            .into_iter()
            .map(|f| match f {
                Frame::Bulk(b) => Ok(b),
                Frame::Simple(s) => Ok(Bytes::from(s)),
                Frame::Integer(i) => Ok(Bytes::from(i.to_string())),
                _ => Err("ERR Protocol error: expected bulk strings".to_string()),
            })
            .collect(),
        _ => Err("ERR Protocol error: expected an array of bulk strings".to_string()),
    }
}

async fn handle_connection(mut socket: TcpStream, handler: &Arc<Handler>) -> io::Result<()> {
    socket.set_nodelay(true)?;
    let mut buf = BytesMut::with_capacity(16 << 10);
    let mut out = Vec::with_capacity(16 << 10);
    loop {
        // Execute every complete request currently buffered.
        loop {
            let (frame, used) = match resp::parse(&buf) {
                Ok(Some(v)) => v,
                Ok(None) => break,
                Err(e) => {
                    Frame::error(format!("ERR {e}")).encode(&mut out);
                    socket.write_all(&out).await?;
                    return Ok(());
                }
            };
            buf.advance(used);
            let args = match into_args(frame) {
                Ok(a) if a.is_empty() => continue, // blank inline line
                Ok(a) => a,
                Err(msg) => {
                    Frame::error(msg).encode(&mut out);
                    socket.write_all(&out).await?;
                    return Ok(());
                }
            };
            let (reply, close) = if is_heavy_command(&args[0]) {
                let h = handler.clone();
                tokio::task::spawn_blocking(move || h.execute(&args))
                    .await
                    .unwrap_or_else(|e| (Frame::error(format!("ERR internal error: {e}")), false))
            } else {
                handler.execute(&args)
            };
            reply.encode(&mut out);
            if close {
                socket.write_all(&out).await?;
                return Ok(());
            }
            // Bound the reply buffer for huge pipelines.
            if out.len() >= 1 << 20 {
                socket.write_all(&out).await?;
                out.clear();
            }
        }
        if !out.is_empty() {
            socket.write_all(&out).await?;
            out.clear();
        }
        if socket.read_buf(&mut buf).await? == 0 {
            return Ok(());
        }
    }
}
