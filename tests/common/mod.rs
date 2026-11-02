//! Shared helpers for integration tests: start a server on a random port and
//! talk to it over real TCP, exactly like redis-cli would.
#![allow(dead_code)]

use std::net::SocketAddr;
use std::time::Duration;

use micro_redis::resp::{parse_frame, Frame};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};

/// How long a test waits for a reply before failing (instead of hanging).
pub const REPLY_TIMEOUT: Duration = Duration::from_secs(5);

/// Start a fresh server on an OS-chosen port and return its address.
pub async fn start_server() -> SocketAddr {
    let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
    let addr = listener.local_addr().expect("local_addr");
    tokio::spawn(micro_redis::serve(listener));
    addr
}

pub struct Client {
    stream: TcpStream,
    buf: Vec<u8>,
}

impl Client {
    pub async fn connect(addr: SocketAddr) -> Client {
        let stream = TcpStream::connect(addr).await.expect("connect");
        stream.set_nodelay(true).expect("nodelay");
        Client { stream, buf: Vec::new() }
    }

    /// Send a command as an array of bulk strings and wait for the reply.
    pub async fn cmd<A: AsRef<[u8]>>(&mut self, args: &[A]) -> Frame {
        self.send_raw(&Frame::command(args).to_bytes()).await;
        self.read_frame().await
    }

    pub async fn send_raw(&mut self, bytes: &[u8]) {
        self.stream.write_all(bytes).await.expect("write");
    }

    /// Read exactly one reply, failing the test after REPLY_TIMEOUT.
    pub async fn read_frame(&mut self) -> Frame {
        tokio::time::timeout(REPLY_TIMEOUT, self.read_frame_inner())
            .await
            .expect("timed out waiting for a reply")
    }

    async fn read_frame_inner(&mut self) -> Frame {
        loop {
            if let Some((frame, used)) = parse_frame(&self.buf).expect("server sent invalid RESP") {
                self.buf.drain(..used);
                return frame;
            }
            let mut chunk = [0u8; 4096];
            let n = self.stream.read(&mut chunk).await.expect("read");
            assert!(n > 0, "server closed the connection while we waited for a reply");
            self.buf.extend_from_slice(&chunk[..n]);
        }
    }

    /// True if the server closes the connection within REPLY_TIMEOUT.
    pub async fn is_closed_by_server(&mut self) -> bool {
        let mut chunk = [0u8; 64];
        matches!(tokio::time::timeout(REPLY_TIMEOUT, self.stream.read(&mut chunk)).await, Ok(Ok(0)) | Ok(Err(_)))
    }
}

pub fn pong() -> Frame {
    Frame::Simple("PONG".to_string())
}

/// Assert that `frame` is an error whose message starts with `prefix`.
#[track_caller]
pub fn assert_err(frame: &Frame, prefix: &str) {
    match frame {
        Frame::Error(msg) if msg.starts_with(prefix) => {}
        other => panic!("expected error starting with {prefix:?}, got {other:?}"),
    }
}
