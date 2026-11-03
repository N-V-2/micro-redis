//! Day 4: the server survives anything a client does. After every test, a
//! fresh client still gets PONG and can SET/GET, the bookkeeping invariants
//! hold in every database, and no blocked client is left behind.
//!
//! Randomized tests print their seed; replay one with `TEST_SEED=<seed>`.

mod common;

use std::net::SocketAddr;
use std::sync::Arc;
use std::time::{Duration, Instant};

use common::{
    Client, Rng, assert_healthy, start_server_with_store, test_seed, wait_blocked,
    wait_none_blocked,
};
use micro_redis::db::Store;
use micro_redis::resp::Frame;

/// How many misbehaving clients run at the same time.
const PARALLEL: usize = 25;

async fn assert_survived(addr: SocketAddr, store: &Store) {
    assert_healthy(addr).await;
    wait_none_blocked(store).await;
    store.check_invariants();
}

/// Run `rounds` misbehaving clients, `PARALLEL` at a time. Each gets its own
/// seed (derived from `seed`), which is printed if that round panics.
async fn run_rounds<F, Fut>(addr: SocketAddr, seed: u64, rounds: u64, round: F)
where
    F: Fn(SocketAddr, Rng) -> Fut + Copy + Send + 'static,
    Fut: std::future::Future<Output = ()> + Send + 'static,
{
    let mut start = 0;
    while start < rounds {
        let end = (start + PARALLEL as u64).min(rounds);
        let tasks: Vec<_> = (start..end)
            .map(|i| {
                let round_seed = seed ^ i.wrapping_mul(0x9E37_79B9_7F4A_7C15);
                (round_seed, tokio::spawn(round(addr, Rng::new(round_seed))))
            })
            .collect();
        for (round_seed, task) in tasks {
            if task.await.is_err() {
                panic!("round with seed {round_seed} panicked (test seed {seed})");
            }
        }
        start = end;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn random_garbage() {
    let seed = test_seed("random_garbage");
    let (addr, store) = start_server_with_store().await;
    run_rounds(addr, seed, 200, |addr, mut rng| async move {
        let mut c = Client::connect(addr).await;
        let len = rng.range(1024, 4096) as usize;
        // Half the rounds start like a multibulk request, so the RESP parser
        // (not just the inline one) gets fuzzed too.
        let mut garbage = rng.bytes(len);
        if rng.chance(50) {
            garbage[0] = b'*';
        }
        c.send_raw(&garbage).await;
        c.drain_until_closed_or_idle(Duration::from_millis(200))
            .await;
    })
    .await;
    assert_survived(addr, &store).await;
}

/// Valid commands, then damaged: bytes flipped, cut short, chunks repeated,
/// several glued together.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn mutated_valid_commands() {
    let seed = test_seed("mutated_valid_commands");
    let (addr, store) = start_server_with_store().await;
    run_rounds(addr, seed, 400, |addr, mut rng| async move {
        let corpus: &[&[&str]] = &[
            &["SET", "k", "value"],
            &["GET", "k"],
            &["EXISTS", "k", "q", "k"],
            &["RPUSH", "q", "a", "b", "c"],
            &["LPUSH", "q", "z"],
            &["BLPOP", "q", "missing", "0.01"],
            &["BRPOP", "q", "0.02"],
            &["SELECT", "3"],
            &["PING", "hello"],
        ];
        let mut bytes = Vec::new();
        for _ in 0..rng.range(1, 4) {
            // Indexed directly: Rust 1.85 can't infer `rng.pick` here.
            let args = corpus[rng.below(corpus.len() as u64) as usize];
            bytes.extend(Frame::command(args).to_bytes());
        }
        for _ in 0..rng.range(1, 3) {
            match rng.below(4) {
                0 => {
                    let i = rng.below(bytes.len() as u64) as usize;
                    bytes[i] ^= 1 << rng.below(8);
                }
                1 => {
                    let i = rng.below(bytes.len() as u64) as usize;
                    bytes[i] = *rng.pick(b"*$\r\n-0123456789:+".as_slice());
                }
                2 => bytes.truncate(rng.below(bytes.len() as u64) as usize + 1),
                _ => {
                    let from = rng.below(bytes.len() as u64) as usize;
                    let to = (from + rng.range(1, 16) as usize).min(bytes.len());
                    let chunk = bytes[from..to].to_vec();
                    let at = rng.below(bytes.len() as u64) as usize;
                    bytes.splice(at..at, chunk);
                }
            }
        }
        let mut c = Client::connect(addr).await;
        c.send_raw(&bytes).await;
        // A mutation can turn a timeout into 0 (wait forever) or a length into
        // a big number (wait for more bytes): then the server just waits, and
        // dropping the connection must clean up.
        c.drain_until_closed_or_idle(Duration::from_millis(100))
            .await;
    })
    .await;
    assert_survived(addr, &store).await;
}

/// Resident memory of this process (client and server both live here), in
/// KB, or `None` if `ps` isn't available.
fn rss_kb() -> Option<u64> {
    let out = std::process::Command::new("ps")
        .args(["-o", "rss=", "-p", &std::process::id().to_string()])
        .output()
        .ok()?;
    String::from_utf8(out.stdout).ok()?.trim().parse().ok()
}

/// Clients claim huge sizes but never send the data. The server must not
/// allocate what they claim.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn lies_about_size() {
    let (addr, store) = start_server_with_store().await;
    let before = rss_kb();

    // 1M arguments announced, then hang up.
    let mut c = Client::connect(addr).await;
    c.send_raw(b"*1048576\r\n").await;
    drop(c);
    // 512 MB announced, 10 bytes sent, then hang up.
    let mut c = Client::connect(addr).await;
    c.send_raw(b"*1\r\n$536870912\r\n0123456789").await;
    drop(c);

    // 50 liars that stay connected: 25 GB claimed in total.
    let mut liars = Vec::new();
    for i in 0..50 {
        let mut c = Client::connect(addr).await;
        if i % 2 == 0 {
            c.send_raw(b"*1048576\r\n$536870912\r\nabc").await;
        } else {
            c.send_raw(b"*2\r\n$3\r\nSET\r\n$536870912\r\nxyz").await;
        }
        liars.push(c);
    }
    assert_survived(addr, &store).await;

    if let (Some(before), Some(after)) = (before, rss_kb()) {
        let grown_mb = after.saturating_sub(before) / 1024;
        assert!(
            grown_mb < 100,
            "memory grew by {grown_mb} MB for claimed sizes that were never sent"
        );
    }
    drop(liars);
    assert_survived(addr, &store).await;
}

/// One client sends a 2 KB SET one byte per millisecond. Everybody else must
/// not notice.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn slow_client_does_not_slow_others() {
    let (addr, store) = start_server_with_store().await;
    let value: String = (0..2048).map(|i| (b'a' + (i % 26) as u8) as char).collect();
    let request = Frame::command(&["SET", "slow", value.as_str()]).to_bytes();

    let slow = tokio::spawn(async move {
        let mut c = Client::connect(addr).await;
        for byte in &request {
            c.send_raw(std::slice::from_ref(byte)).await;
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
        c.read_frame().await
    });

    let mut fast = Vec::new();
    for id in 0..4 {
        fast.push(tokio::spawn(async move {
            let mut c = Client::connect(addr).await;
            let mut worst = Duration::ZERO;
            for i in 0..300 {
                let start = Instant::now();
                assert_eq!(
                    c.cmd(&["SET", &format!("fast{id}"), &i.to_string()]).await,
                    Frame::ok()
                );
                assert_eq!(
                    c.cmd(&["GET", &format!("fast{id}")]).await,
                    Frame::bulk(i.to_string())
                );
                worst = worst.max(start.elapsed());
            }
            worst
        }));
    }
    for task in fast {
        let worst = task.await.expect("fast client panicked");
        assert!(
            worst < Duration::from_millis(200),
            "a fast client waited {worst:?}"
        );
    }
    assert_eq!(slow.await.expect("slow client panicked"), Frame::ok());
    let mut c = Client::connect(addr).await;
    assert_eq!(c.cmd(&["GET", "slow"]).await, Frame::bulk(value));
    assert_survived(addr, &store).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn disconnect_storm_mid_command() {
    let (addr, store) = start_server_with_store().await;
    let mut clients = Vec::new();
    for i in 0..100 {
        let mut c = Client::connect(addr).await;
        let half: &[u8] = match i % 4 {
            0 => b"*2\r\n$3\r\nGET\r\n$5\r\nab",
            1 => b"*3\r\n$5\r\nRPUSH\r\n",
            2 => b"SET k",
            _ => b"*",
        };
        c.send_raw(half).await;
        clients.push(c);
    }
    drop(clients);
    assert_survived(addr, &store).await;
}

/// 100 clients block (spread over all 16 databases) and then all hang up.
/// No waiter may be left behind, and later pushes must stay in the lists.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn disconnect_storm_while_blocked() {
    let (addr, store) = start_server_with_store().await;
    let mut clients = Vec::new();
    for i in 0..100usize {
        let db = i % 16;
        let mut c = Client::connect(addr).await;
        if db > 0 {
            assert_eq!(c.cmd(&["SELECT", &db.to_string()]).await, Frame::ok());
        }
        let cmd = if i % 2 == 0 { "BLPOP" } else { "BRPOP" };
        c.send(&[cmd, "q", "other", "0"]).await;
        clients.push(c);
    }
    let store_ref: &Arc<Store> = &store;
    let start = Instant::now();
    while store_ref.total_blocked() < 100 {
        assert!(
            start.elapsed() < Duration::from_secs(5),
            "only {} blocked",
            store_ref.total_blocked()
        );
        tokio::time::sleep(Duration::from_millis(1)).await;
    }
    store.check_invariants();
    drop(clients);
    wait_none_blocked(&store).await;
    store.check_invariants();

    for db in 0..16 {
        let mut c = Client::connect(addr).await;
        if db > 0 {
            c.cmd(&["SELECT", &db.to_string()]).await;
        }
        assert_eq!(c.cmd(&["RPUSH", "q", "v"]).await, Frame::Integer(1));
        assert_eq!(
            c.cmd(&["EXISTS", "q"]).await,
            Frame::Integer(1),
            "db {db}: nobody took it"
        );
    }
    assert_survived(addr, &store).await;
}

/// A client that blocks, sends more commands while blocked, then hangs up.
#[tokio::test]
async fn hang_up_with_queued_commands_while_blocked() {
    let (addr, store) = start_server_with_store().await;
    let mut c = Client::connect(addr).await;
    c.send(&["BLPOP", "q", "0"]).await;
    wait_blocked(&store, 0, 1).await;
    c.send(&["SET", "after", "x"]).await;
    c.send_raw(b"*1\r\n$4\r\nPI").await;
    drop(c);
    wait_none_blocked(&store).await;
    let mut d = Client::connect(addr).await;
    assert_eq!(
        d.cmd(&["GET", "after"]).await,
        Frame::NullBulk,
        "queued commands of a dead client never run"
    );
    assert_survived(addr, &store).await;
}
