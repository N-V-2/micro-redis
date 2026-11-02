//! micro-redis: a small Redis-compatible server built on tokio.
//!
//! * [`resp`]: RESP2 wire format (pure std, no I/O).
//! * [`session`]: per-connection state and command dispatch (pure std).
//! * [`db`]: the 16 databases, one mutex each (pure std).
//! * [`cli`]: command-line flags.
//! * [`serve`] / [`handle_connection`]: the tokio networking glue.

pub mod cli;
pub mod db;
pub mod resp;
pub mod session;

use std::sync::Arc;
use std::time::Duration;

use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};
use tokio::net::TcpListener;

use crate::db::Store;
use crate::resp::{parse_command, Frame};
use crate::session::Session;

/// Accept connections forever, one tokio task per client.
///
/// The runtime is multi-threaded, so clients are served in parallel on a
/// pool of worker threads. All clients share one [`Store`].
pub async fn serve(listener: TcpListener) {
    let store = Arc::new(Store::new());
    loop {
        match listener.accept().await {
            Ok((socket, _peer)) => {
                // Replies are small and latency matters more than batching.
                let _ = socket.set_nodelay(true);
                let store = Arc::clone(&store);
                tokio::spawn(async move {
                    // An I/O error only ends this client's connection.
                    let _ = handle_connection(socket, store).await;
                });
            }
            Err(e) => {
                // e.g. too many open files. Back off briefly instead of
                // spinning, then keep serving existing and new clients.
                eprintln!("accept failed: {e}");
                tokio::time::sleep(Duration::from_millis(100)).await;
            }
        }
    }
}

/// Serve one client until it disconnects.
///
/// Generic over the stream so tests can drive it with an in-memory pipe
/// (`tokio::io::duplex`) as well as a real `TcpStream`.
///
/// `session.handle` runs synchronously and takes at most one database lock,
/// which it releases before returning, so no lock is ever held across the
/// `.await`s below.
pub async fn handle_connection<S>(mut stream: S, store: Arc<Store>) -> std::io::Result<()>
where
    S: AsyncRead + AsyncWrite + Unpin,
{
    let mut session = Session::new();
    let mut buf: Vec<u8> = Vec::with_capacity(4096);
    let mut out: Vec<u8> = Vec::with_capacity(4096);
    let mut chunk = vec![0u8; 16 * 1024];

    loop {
        // Run every complete command now in the buffer, in order. Clients in
        // this course send one command at a time, so this is usually one.
        let mut used = 0;
        loop {
            match parse_command(&buf[used..]) {
                Ok(Some((args, n))) => {
                    used += n;
                    if !args.is_empty() {
                        session.handle(&store, &args).encode(&mut out);
                    }
                }
                Ok(None) => break,
                Err(protocol_error) => {
                    // Same as Redis: report the error, then hang up, because
                    // we can no longer tell where the next command starts.
                    Frame::error(protocol_error.to_string()).encode(&mut out);
                    stream.write_all(&out).await?;
                    stream.flush().await?;
                    return Ok(());
                }
            }
        }
        buf.drain(..used);

        if !out.is_empty() {
            stream.write_all(&out).await?;
            stream.flush().await?;
            out.clear();
        }

        let n = stream.read(&mut chunk).await?;
        if n == 0 {
            return Ok(()); // client closed the connection
        }
        buf.extend_from_slice(&chunk[..n]);
    }
}
