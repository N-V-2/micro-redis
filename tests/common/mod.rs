//! Shared helpers for integration tests: start a server on a random port and
//! talk to it over real TCP, exactly like redis-cli would.
#![allow(dead_code)]

use std::net::SocketAddr;
use std::sync::Arc;
use std::time::{Duration, Instant};

use micro_redis::db::Store;
use micro_redis::resp::{parse_frame, Frame};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};

/// How long a test waits for a reply before failing (instead of hanging).
pub const REPLY_TIMEOUT: Duration = Duration::from_secs(5);

/// Tests in one binary run in parallel and some open hundreds of sockets
/// (two file descriptors per connection: client and server). macOS starts
/// processes with a soft limit of only 256, so raise this test process's
/// soft limit toward its hard limit once. Failure is ignored: the tests
/// then simply run with the default limit.
#[cfg(unix)]
fn raise_fd_limit() {
    static ONCE: std::sync::Once = std::sync::Once::new();
    ONCE.call_once(|| {
        #[repr(C)]
        struct Rlimit {
            cur: u64,
            max: u64,
        }
        unsafe extern "C" {
            fn getrlimit(resource: i32, rlim: *mut Rlimit) -> i32;
            fn setrlimit(resource: i32, rlim: *const Rlimit) -> i32;
        }
        #[cfg(target_os = "macos")]
        const RLIMIT_NOFILE: i32 = 8;
        #[cfg(not(target_os = "macos"))]
        const RLIMIT_NOFILE: i32 = 7;
        // macOS rejects values above OPEN_MAX even when the hard limit is "unlimited".
        const WANTED: u64 = 10_240;

        let mut limit = Rlimit { cur: 0, max: 0 };
        // SAFETY: plain libc calls on a correctly laid out `struct rlimit`
        // (two 64-bit `rlim_t` fields on macOS and 64-bit Linux).
        unsafe {
            if getrlimit(RLIMIT_NOFILE, &mut limit) == 0 && limit.cur < WANTED {
                limit.cur = WANTED.min(limit.max);
                setrlimit(RLIMIT_NOFILE, &limit);
            }
        }
    });
}

#[cfg(not(unix))]
fn raise_fd_limit() {}

/// Start a fresh server on an OS-chosen port and return its address.
pub async fn start_server() -> SocketAddr {
    raise_fd_limit();
    let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
    let addr = listener.local_addr().expect("local_addr");
    tokio::spawn(micro_redis::serve(listener));
    addr
}

/// Like [`start_server`], but also return the server's store so the test can
/// see how many clients are blocked.
pub async fn start_server_with_store() -> (SocketAddr, Arc<Store>) {
    raise_fd_limit();
    let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
    let addr = listener.local_addr().expect("local_addr");
    let store = Arc::new(Store::new());
    tokio::spawn(micro_redis::serve_with_store(listener, Arc::clone(&store)));
    (addr, store)
}

/// Wait until exactly `n` clients are blocked in database `db`, failing the
/// test after REPLY_TIMEOUT. This is how tests know for certain that a
/// BLPOP has registered, instead of guessing with sleeps.
pub async fn wait_blocked(store: &Store, db: usize, n: usize) {
    let start = Instant::now();
    loop {
        let blocked = store.lock(db).blocked_count();
        if blocked == n {
            return;
        }
        assert!(start.elapsed() < REPLY_TIMEOUT, "expected {n} blocked clients in db {db}, still {blocked}");
        tokio::time::sleep(Duration::from_millis(1)).await;
    }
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

    /// Send a command without waiting for the reply (for blocking commands;
    /// collect the reply later with [`Client::read_frame`]).
    pub async fn send<A: AsRef<[u8]>>(&mut self, args: &[A]) {
        self.send_raw(&Frame::command(args).to_bytes()).await;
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
