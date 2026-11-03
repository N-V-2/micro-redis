//! Shared helpers for integration tests: start a server on a random port and
//! talk to it over real TCP, exactly like redis-cli would.
#![allow(dead_code)]

use std::net::SocketAddr;
use std::sync::Arc;
use std::time::{Duration, Instant};

use micro_redis::db::Store;
use micro_redis::resp::{Frame, parse_frame};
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
        assert!(
            start.elapsed() < REPLY_TIMEOUT,
            "expected {n} blocked clients in db {db}, still {blocked}"
        );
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
        Client {
            stream,
            buf: Vec::new(),
        }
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
        self.read_raw_inner().await.0
    }

    /// Send a command and return the reply exactly as the server sent it.
    pub async fn cmd_raw<A: AsRef<[u8]>>(&mut self, args: &[A]) -> Vec<u8> {
        self.send(args).await;
        tokio::time::timeout(REPLY_TIMEOUT, self.read_raw_inner())
            .await
            .expect("timed out waiting for a reply")
            .1
    }

    /// One reply: parsed, plus its raw bytes.
    async fn read_raw_inner(&mut self) -> (Frame, Vec<u8>) {
        loop {
            if let Some((frame, used)) = parse_frame(&self.buf).expect("server sent invalid RESP") {
                let raw: Vec<u8> = self.buf.drain(..used).collect();
                return (frame, raw);
            }
            let mut chunk = [0u8; 4096];
            let n = self.stream.read(&mut chunk).await.expect("read");
            assert!(
                n > 0,
                "server closed the connection while we waited for a reply"
            );
            self.buf.extend_from_slice(&chunk[..n]);
        }
    }

    /// Read whatever the server sends until it closes the connection, or until
    /// it has been silent for `idle`. Returns true if it closed. Never fails
    /// the test: for clients that send garbage, either outcome is fine.
    pub async fn drain_until_closed_or_idle(&mut self, idle: Duration) -> bool {
        let mut chunk = [0u8; 4096];
        loop {
            match tokio::time::timeout(idle, self.stream.read(&mut chunk)).await {
                Ok(Ok(0)) | Ok(Err(_)) => return true,
                Ok(Ok(_)) => continue,
                Err(_) => return false,
            }
        }
    }

    /// True if the server closes the connection within REPLY_TIMEOUT.
    pub async fn is_closed_by_server(&mut self) -> bool {
        let mut chunk = [0u8; 64];
        matches!(
            tokio::time::timeout(REPLY_TIMEOUT, self.stream.read(&mut chunk)).await,
            Ok(Ok(0)) | Ok(Err(_))
        )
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

/// Wait until no client is blocked in any database (dropped connections
/// unregister asynchronously), failing the test after REPLY_TIMEOUT.
pub async fn wait_none_blocked(store: &Store) {
    let start = Instant::now();
    loop {
        let blocked = store.total_blocked();
        if blocked == 0 {
            return;
        }
        assert!(
            start.elapsed() < REPLY_TIMEOUT,
            "{blocked} clients still blocked (leaked waiters?)"
        );
        tokio::time::sleep(Duration::from_millis(1)).await;
    }
}

/// A fresh client can still PING and SET/GET: the server survived whatever
/// the test did to it.
pub async fn assert_healthy(addr: SocketAddr) {
    let mut c = Client::connect(addr).await;
    assert_eq!(c.cmd(&["PING"]).await, pong());
    assert_eq!(c.cmd(&["SET", "health-check", "ok"]).await, Frame::ok());
    assert_eq!(c.cmd(&["GET", "health-check"]).await, Frame::bulk("ok"));
}

/// Tiny seeded PRNG (xorshift64*), so a failing random test can be replayed
/// from its printed seed. Not for anything but tests.
#[derive(Debug, Clone)]
pub struct Rng(u64);

impl Rng {
    pub fn new(seed: u64) -> Rng {
        // Mix the seed so that small seeds (0, 1, 2, ...) give unrelated streams.
        let mut r = Rng(seed.wrapping_mul(0x9E37_79B9_7F4A_7C15) | 1);
        r.next_u64();
        r
    }

    pub fn next_u64(&mut self) -> u64 {
        let mut x = self.0;
        x ^= x >> 12;
        x ^= x << 25;
        x ^= x >> 27;
        self.0 = x;
        x.wrapping_mul(0x2545_F491_4F6C_DD1D)
    }

    /// Uniform-ish in `0..n` (n > 0).
    pub fn below(&mut self, n: u64) -> u64 {
        self.next_u64() % n
    }

    /// Uniform-ish in `lo..=hi`.
    pub fn range(&mut self, lo: u64, hi: u64) -> u64 {
        lo + self.below(hi - lo + 1)
    }

    /// True with probability `percent`/100.
    pub fn chance(&mut self, percent: u64) -> bool {
        self.below(100) < percent
    }

    pub fn bytes(&mut self, n: usize) -> Vec<u8> {
        (0..n).map(|_| self.next_u64() as u8).collect()
    }

    pub fn pick<'a, T>(&mut self, items: &'a [T]) -> &'a T {
        &items[self.below(items.len() as u64) as usize]
    }
}

/// A seed for a randomized test: `TEST_SEED` from the environment if set (to
/// replay a failure), otherwise the clock. Printed so failures can be replayed.
pub fn test_seed(name: &str) -> u64 {
    let seed = std::env::var("TEST_SEED")
        .ok()
        .and_then(|s| s.parse().ok())
        .unwrap_or_else(|| {
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .map(|d| d.as_nanos() as u64)
                .unwrap_or(1)
        });
    eprintln!("{name}: seed {seed} (replay with TEST_SEED={seed})");
    seed
}
