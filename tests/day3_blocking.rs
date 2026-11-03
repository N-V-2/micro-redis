//! Day 3: BLPOP and BRPOP. Expected replies were captured from a real
//! Redis 7.0.15 server, except where the course spec differs (at most 5 keys,
//! timeout parsing); see the README.

mod common;

use std::collections::HashMap;
use std::time::{Duration, Instant};

use common::{Client, assert_err, pong, start_server, start_server_with_store, wait_blocked};
use micro_redis::resp::Frame;

const WRONGTYPE: &str = "WRONGTYPE Operation against a key holding the wrong kind of value";
const NOT_FLOAT: &str = "ERR timeout is not a float or out of range";

fn kv(key: &str, value: &str) -> Frame {
    Frame::Array(vec![Frame::bulk(key), Frame::bulk(value)])
}

fn int(n: i64) -> Frame {
    Frame::Integer(n)
}

/// The element of a `[key, element]` reply, or `None` for nil.
fn element(frame: Frame) -> Option<String> {
    match frame {
        Frame::NullArray => None,
        Frame::Array(items) => match items.as_slice() {
            [Frame::Bulk(_), Frame::Bulk(v)] => Some(String::from_utf8(v.clone()).unwrap()),
            _ => panic!("unexpected array {items:?}"),
        },
        other => panic!("unexpected reply {other:?}"),
    }
}

async fn client_on_db(addr: std::net::SocketAddr, db: usize) -> Client {
    let mut c = Client::connect(addr).await;
    if db != 0 {
        assert_eq!(c.cmd(&["SELECT", &db.to_string()]).await, Frame::ok());
    }
    c
}

// ---------------------------------------------------------------------------
// One client (section 3.1 of the handoff)
// ---------------------------------------------------------------------------

#[tokio::test]
async fn pops_immediately_when_data_exists() {
    let addr = start_server().await;
    let mut c = Client::connect(addr).await;
    assert_eq!(c.cmd(&["RPUSH", "a", "1", "2", "3"]).await, int(3));
    assert_eq!(c.cmd(&["BLPOP", "a", "0"]).await, kv("a", "1"));
    assert_eq!(c.cmd(&["BRPOP", "a", "0"]).await, kv("a", "3"));
    assert_eq!(c.cmd(&["blpop", "missing", "a", "0"]).await, kv("a", "2"));
    assert_eq!(
        c.cmd(&["EXISTS", "a"]).await,
        int(0),
        "emptied list is deleted"
    );
}

#[tokio::test]
async fn times_out_with_nil_array() {
    let addr = start_server().await;
    let mut c = Client::connect(addr).await;
    let start = Instant::now();
    assert_eq!(c.cmd(&["BLPOP", "nope", "0.3"]).await, Frame::NullArray);
    let waited = start.elapsed();
    assert!(
        waited >= Duration::from_millis(300),
        "returned early after {waited:?}"
    );
    assert!(
        waited < Duration::from_millis(800),
        "returned late after {waited:?}"
    );
    assert_eq!(c.cmd(&["BRPOP", "nope", "0.1"]).await, Frame::NullArray);
}

#[tokio::test]
async fn duplicate_keys_are_allowed() {
    let addr = start_server().await;
    let mut c = Client::connect(addr).await;
    c.cmd(&["RPUSH", "b", "x"]).await;
    assert_eq!(c.cmd(&["BLPOP", "b", "b", "0.1"]).await, kv("b", "x"));
    assert_eq!(c.cmd(&["BLPOP", "b", "b", "0.1"]).await, Frame::NullArray);
}

#[tokio::test]
async fn wrongtype_only_if_a_string_comes_first() {
    let addr = start_server().await;
    let mut c = Client::connect(addr).await;
    c.cmd(&["SET", "s", "str"]).await;
    c.cmd(&["RPUSH", "b", "x"]).await;
    assert_eq!(c.cmd(&["BLPOP", "s", "1"]).await, Frame::error(WRONGTYPE));
    assert_eq!(
        c.cmd(&["BLPOP", "s", "b", "1"]).await,
        Frame::error(WRONGTYPE)
    );
    assert_eq!(c.cmd(&["BRPOP", "s", "1"]).await, Frame::error(WRONGTYPE));
    assert_eq!(c.cmd(&["BLPOP", "b", "s", "0.1"]).await, kv("b", "x"));
}

#[tokio::test]
async fn argument_errors() {
    let addr = start_server().await;
    let mut c = Client::connect(addr).await;
    assert_err(
        &c.cmd(&["BLPOP"]).await,
        "ERR wrong number of arguments for 'blpop' command",
    );
    assert_err(
        &c.cmd(&["BLPOP", "a"]).await,
        "ERR wrong number of arguments for 'blpop' command",
    );
    assert_err(
        &c.cmd(&["BRPOP", "a"]).await,
        "ERR wrong number of arguments for 'brpop' command",
    );
    assert_eq!(
        c.cmd(&["BLPOP", "a", "-1"]).await,
        Frame::error("ERR timeout is negative")
    );
    for bad in ["abc", "nan", " 1", "inf", "-inf", "1e400", "1e999999"] {
        assert_eq!(
            c.cmd(&["BLPOP", "a", bad]).await,
            Frame::error(NOT_FLOAT),
            "timeout {bad:?}"
        );
    }
    assert_eq!(
        c.cmd(&["BLPOP", "k1", "k2", "k3", "k4", "k5", "k6", "0.01"])
            .await,
        Frame::error("ERR too many keys for 'blpop' command (at most 5)")
    );
    assert_eq!(
        c.cmd(&["BRPOP", "k1", "k2", "k3", "k4", "k5", "k6", "0.01"])
            .await,
        Frame::error("ERR too many keys for 'brpop' command (at most 5)")
    );
}

#[tokio::test]
async fn exactly_five_keys_and_float_forms_are_accepted() {
    let addr = start_server().await;
    let mut c = Client::connect(addr).await;
    assert_eq!(
        c.cmd(&["BLPOP", "k1", "k2", "k3", "k4", "k5", "0.01"])
            .await,
        Frame::NullArray
    );
    for ok in ["1e-1", ".05", "0.05"] {
        assert_eq!(
            c.cmd(&["BLPOP", "missing", ok]).await,
            Frame::NullArray,
            "timeout {ok:?}"
        );
    }
    c.cmd(&["RPUSH", "k5", "v"]).await;
    assert_eq!(
        c.cmd(&["BLPOP", "k1", "k2", "k3", "k4", "k5", "0"]).await,
        kv("k5", "v")
    );
}

#[tokio::test]
async fn bad_timeout_is_reported_even_when_data_exists() {
    let addr = start_server().await;
    let mut c = Client::connect(addr).await;
    c.cmd(&["RPUSH", "a", "x"]).await;
    assert_eq!(c.cmd(&["BLPOP", "a", "abc"]).await, Frame::error(NOT_FLOAT));
    assert_eq!(c.cmd(&["EXISTS", "a"]).await, int(1), "nothing was popped");
}

#[tokio::test]
async fn data_command_closes_select_window() {
    let addr = start_server().await;
    let mut c = Client::connect(addr).await;
    assert_eq!(c.cmd(&["BLPOP", "x", "0.01"]).await, Frame::NullArray);
    assert_err(
        &c.cmd(&["SELECT", "1"]).await,
        "ERR SELECT is only allowed at the start",
    );
}

#[tokio::test]
async fn huge_timeout_blocks_without_crashing() {
    let (addr, store) = start_server_with_store().await;
    let mut a = Client::connect(addr).await;
    a.send(&["BLPOP", "q", "1e15"]).await;
    wait_blocked(&store, 0, 1).await;
    let mut b = Client::connect(addr).await;
    assert_eq!(b.cmd(&["RPUSH", "q", "v"]).await, int(1));
    assert_eq!(a.read_frame().await, kv("q", "v"));
}

// ---------------------------------------------------------------------------
// Several clients (section 3.2)
// ---------------------------------------------------------------------------

#[tokio::test]
async fn block_then_push() {
    let (addr, store) = start_server_with_store().await;
    let mut a = Client::connect(addr).await;
    let mut b = Client::connect(addr).await;
    a.send(&["BLPOP", "q", "0"]).await;
    wait_blocked(&store, 0, 1).await;
    assert_eq!(
        b.cmd(&["RPUSH", "q", "v"]).await,
        int(1),
        "length before the handoff"
    );
    assert_eq!(a.read_frame().await, kv("q", "v"));
    assert_eq!(b.cmd(&["EXISTS", "q"]).await, int(0));
    assert_eq!(store.lock(0).blocked_count(), 0);
}

#[tokio::test]
async fn waiters_are_served_first_come_first_served() {
    let (addr, store) = start_server_with_store().await;
    let mut a = Client::connect(addr).await;
    let mut b = Client::connect(addr).await;
    let mut c = Client::connect(addr).await;
    a.send(&["BLPOP", "q", "5"]).await;
    wait_blocked(&store, 0, 1).await;
    b.send(&["BLPOP", "q", "5"]).await;
    wait_blocked(&store, 0, 2).await;
    assert_eq!(c.cmd(&["RPUSH", "q", "a", "b", "c"]).await, int(3));
    assert_eq!(a.read_frame().await, kv("q", "a"));
    assert_eq!(b.read_frame().await, kv("q", "b"));
    assert_eq!(c.cmd(&["BLPOP", "q", "0.01"]).await, kv("q", "c"));
    assert_eq!(c.cmd(&["EXISTS", "q"]).await, int(0));
}

#[tokio::test]
async fn lpush_serves_the_new_head() {
    let (addr, store) = start_server_with_store().await;
    let mut a = Client::connect(addr).await;
    let mut b = Client::connect(addr).await;
    a.send(&["BLPOP", "q", "5"]).await;
    wait_blocked(&store, 0, 1).await;
    assert_eq!(b.cmd(&["LPUSH", "q", "a", "b", "c"]).await, int(3));
    assert_eq!(a.read_frame().await, kv("q", "c"));
    assert_eq!(b.cmd(&["BLPOP", "q", "0.01"]).await, kv("q", "b"));
    assert_eq!(b.cmd(&["BLPOP", "q", "0.01"]).await, kv("q", "a"));
}

#[tokio::test]
async fn brpop_takes_the_tail() {
    let (addr, store) = start_server_with_store().await;
    let mut a = Client::connect(addr).await;
    let mut b = Client::connect(addr).await;
    a.send(&["BRPOP", "q", "5"]).await;
    wait_blocked(&store, 0, 1).await;
    assert_eq!(b.cmd(&["RPUSH", "q", "a", "b", "c"]).await, int(3));
    assert_eq!(a.read_frame().await, kv("q", "c"));
    assert_eq!(b.cmd(&["BLPOP", "q", "0.01"]).await, kv("q", "a"));
    assert_eq!(b.cmd(&["BLPOP", "q", "0.01"]).await, kv("q", "b"));
}

#[tokio::test]
async fn blpop_and_brpop_mixed_on_one_key() {
    let (addr, store) = start_server_with_store().await;
    let mut a = Client::connect(addr).await;
    let mut b = Client::connect(addr).await;
    let mut c = Client::connect(addr).await;
    a.send(&["BLPOP", "q", "5"]).await;
    wait_blocked(&store, 0, 1).await;
    b.send(&["BRPOP", "q", "5"]).await;
    wait_blocked(&store, 0, 2).await;
    assert_eq!(c.cmd(&["RPUSH", "q", "1", "2", "3"]).await, int(3));
    assert_eq!(a.read_frame().await, kv("q", "1"));
    assert_eq!(b.read_frame().await, kv("q", "3"));
    assert_eq!(c.cmd(&["BLPOP", "q", "0.01"]).await, kv("q", "2"));
}

#[tokio::test]
async fn waiter_on_two_keys_is_served_once() {
    let (addr, store) = start_server_with_store().await;
    let mut a = Client::connect(addr).await;
    let mut b = Client::connect(addr).await;
    a.send(&["BLPOP", "k1", "k2", "5"]).await;
    wait_blocked(&store, 0, 1).await;
    assert_eq!(b.cmd(&["RPUSH", "k2", "v"]).await, int(1));
    assert_eq!(a.read_frame().await, kv("k2", "v"));
    assert_eq!(b.cmd(&["EXISTS", "k1", "k2"]).await, int(0));
    assert_eq!(store.lock(0).blocked_count(), 0);
    // A no longer waits on k1, so this element stays.
    assert_eq!(b.cmd(&["RPUSH", "k1", "w"]).await, int(1));
    assert_eq!(b.cmd(&["EXISTS", "k1"]).await, int(1));
}

#[tokio::test]
async fn databases_are_isolated_for_blocking() {
    let (addr, store) = start_server_with_store().await;
    let mut a = client_on_db(addr, 1).await;
    a.send(&["BLPOP", "q", "2"]).await;
    wait_blocked(&store, 1, 1).await;

    let mut db0 = client_on_db(addr, 0).await;
    assert_eq!(db0.cmd(&["RPUSH", "q", "zero"]).await, int(1));
    assert_eq!(
        store.lock(1).blocked_count(),
        1,
        "a push in DB 0 must not serve DB 1"
    );

    let mut db1 = client_on_db(addr, 1).await;
    assert_eq!(db1.cmd(&["RPUSH", "q", "one"]).await, int(1));
    assert_eq!(a.read_frame().await, kv("q", "one"));
    assert_eq!(db0.cmd(&["BLPOP", "q", "0.01"]).await, kv("q", "zero"));
}

#[tokio::test]
async fn one_value_two_waiters() {
    let (addr, store) = start_server_with_store().await;
    let mut a = Client::connect(addr).await;
    let mut b = Client::connect(addr).await;
    let mut c = Client::connect(addr).await;
    a.send(&["BLPOP", "q", "0.5"]).await;
    wait_blocked(&store, 0, 1).await;
    b.send(&["BLPOP", "q", "0.5"]).await;
    wait_blocked(&store, 0, 2).await;
    assert_eq!(c.cmd(&["RPUSH", "q", "only"]).await, int(1));
    assert_eq!(a.read_frame().await, kv("q", "only"));
    assert_eq!(b.read_frame().await, Frame::NullArray);
    assert_eq!(store.lock(0).blocked_count(), 0);
}

#[tokio::test]
async fn set_does_not_wake_a_waiter() {
    let (addr, store) = start_server_with_store().await;
    let mut a = Client::connect(addr).await;
    let mut b = Client::connect(addr).await;
    a.send(&["BLPOP", "q", "0.3"]).await;
    wait_blocked(&store, 0, 1).await;
    assert_eq!(b.cmd(&["SET", "q", "str"]).await, Frame::ok());
    assert_eq!(a.read_frame().await, Frame::NullArray);
    assert_eq!(b.cmd(&["GET", "q"]).await, Frame::bulk("str"));
}

#[tokio::test]
async fn no_lock_is_held_while_waiting() {
    let (addr, store) = start_server_with_store().await;
    let mut a = Client::connect(addr).await;
    a.send(&["BLPOP", "q", "0"]).await;
    wait_blocked(&store, 0, 1).await;

    let quick = Duration::from_millis(500);
    let mut b = Client::connect(addr).await;
    let mut c = Client::connect(addr).await;
    let start = Instant::now();
    assert_eq!(b.cmd(&["SET", "k", "v"]).await, Frame::ok());
    assert_eq!(b.cmd(&["GET", "k"]).await, Frame::bulk("v"));
    assert_eq!(b.cmd(&["RPUSH", "other", "x"]).await, int(1));
    assert_eq!(b.cmd(&["EXISTS", "q", "other"]).await, int(1));
    assert_eq!(c.cmd(&["PING"]).await, pong());
    assert!(
        start.elapsed() < quick,
        "took {:?} while a client was blocked",
        start.elapsed()
    );

    assert_eq!(b.cmd(&["RPUSH", "q", "done"]).await, int(1));
    assert_eq!(a.read_frame().await, kv("q", "done"));
}

#[tokio::test]
async fn disconnect_while_blocked_loses_nothing() {
    let (addr, store) = start_server_with_store().await;
    let mut a = Client::connect(addr).await;
    a.send(&["BLPOP", "q", "0"]).await;
    wait_blocked(&store, 0, 1).await;
    drop(a);
    wait_blocked(&store, 0, 0).await;

    let mut b = Client::connect(addr).await;
    assert_eq!(b.cmd(&["RPUSH", "q", "v"]).await, int(1));
    let mut c = Client::connect(addr).await;
    assert_eq!(c.cmd(&["BLPOP", "q", "0.5"]).await, kv("q", "v"));
}

#[tokio::test]
async fn commands_sent_while_blocked_run_afterwards() {
    let (addr, store) = start_server_with_store().await;
    let mut a = Client::connect(addr).await;
    a.send(&["BLPOP", "q", "0"]).await;
    wait_blocked(&store, 0, 1).await;
    a.send(&["PING"]).await;
    let mut b = Client::connect(addr).await;
    assert_eq!(b.cmd(&["RPUSH", "q", "v"]).await, int(1));
    assert_eq!(a.read_frame().await, kv("q", "v"));
    assert_eq!(a.read_frame().await, pong());
}

// ---------------------------------------------------------------------------
// Races and stress
// ---------------------------------------------------------------------------

/// A BLPOP timing out and an RPUSH arriving at nearly the same moment. Every
/// pushed element must be seen exactly once: either by a waiter, or left in
/// the list. Never lost, never duplicated.
///
/// Each round runs 8 waiter/pusher pairs at once. Most pushes are aimed
/// within about 1 ms of the waiter's 10 ms deadline, where the race is.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn timeout_vs_push_race_delivers_exactly_once() {
    const ROUNDS: u64 = 300;
    const PAIRS: u64 = 8;
    let addr = start_server().await;
    let mut pairs = Vec::new();
    for _ in 0..PAIRS {
        pairs.push((Client::connect(addr).await, Client::connect(addr).await));
    }
    let mut drainer = Client::connect(addr).await;

    let mut seen: HashMap<String, usize> = HashMap::new();
    let (mut by_waiter, mut by_drain) = (0, 0);
    for round in 0..ROUNDS {
        let mut tasks = Vec::new();
        for (p, (mut waiter, mut pusher)) in pairs.drain(..).enumerate() {
            let n = round * PAIRS + p as u64;
            let value = format!("v{n}");
            // 3 of 4 pushes land in 9..11 ms; the rest anywhere in 0..20 ms.
            let jitter = (n * 7919) % 20_000;
            // (A `match`, because `u64::is_multiple_of` needs Rust 1.87.)
            let delay = Duration::from_micros(match n % 4 {
                0 => jitter,
                _ => 9_000 + jitter % 2_000,
            });
            tasks.push(tokio::spawn(async move {
                let (got, pushed) = tokio::join!(waiter.cmd(&["BLPOP", "race", "0.01"]), async {
                    tokio::time::sleep(delay).await;
                    pusher.cmd(&["RPUSH", "race", &value]).await
                });
                assert!(matches!(pushed, Frame::Integer(_)), "push got {pushed:?}");
                (waiter, pusher, element(got))
            }));
        }
        for task in tasks {
            let (waiter, pusher, got) = task.await.expect("pair panicked");
            pairs.push((waiter, pusher));
            if let Some(v) = got {
                *seen.entry(v).or_default() += 1;
                by_waiter += 1;
            }
        }
        // Every push has returned, so each element is now either delivered or
        // in the list.
        while let Some(v) = element(drainer.cmd(&["BLPOP", "race", "0.001"]).await) {
            *seen.entry(v).or_default() += 1;
            by_drain += 1;
        }
    }

    let total = ROUNDS * PAIRS;
    for n in 0..total {
        assert_eq!(
            seen.get(&format!("v{n}")),
            Some(&1),
            "v{n} must be seen exactly once"
        );
    }
    assert_eq!(seen.len() as u64, total);
    // Both outcomes happened, so the race was actually exercised.
    assert!(
        by_waiter > 0 && by_drain > 0,
        "waiters got {by_waiter}, drain got {by_drain}"
    );
}

/// 4 producers push 500 jobs each while 4 consumers BLPOP them. Nothing is
/// lost or duplicated, and each consumer sees each producer's jobs in order.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn producers_and_consumers() {
    const PRODUCERS: usize = 4;
    const CONSUMERS: usize = 4;
    const JOBS: usize = 500;
    let addr = start_server().await;

    let mut consumers = Vec::new();
    for _ in 0..CONSUMERS {
        consumers.push(tokio::spawn(async move {
            let mut c = Client::connect(addr).await;
            let mut got = Vec::new();
            loop {
                match element(c.cmd(&["BLPOP", "jobs", "2"]).await) {
                    Some(job) if job == "stop" => return got,
                    Some(job) => got.push(job),
                    None => {}
                }
            }
        }));
    }
    let mut producers = Vec::new();
    for p in 0..PRODUCERS {
        producers.push(tokio::spawn(async move {
            let mut c = Client::connect(addr).await;
            for seq in 0..JOBS {
                assert!(matches!(
                    c.cmd(&["RPUSH", "jobs", &format!("p{p}-{seq}")]).await,
                    Frame::Integer(_)
                ));
            }
        }));
    }
    for p in producers {
        p.await.expect("producer panicked");
    }
    // Pushed after every job, so the list (FIFO) hands them out last.
    let mut stopper = Client::connect(addr).await;
    for _ in 0..CONSUMERS {
        stopper.cmd(&["RPUSH", "jobs", "stop"]).await;
    }

    let mut all = Vec::new();
    for c in consumers {
        let got = c.await.expect("consumer panicked");
        let mut last_seq: HashMap<usize, usize> = HashMap::new();
        for job in &got {
            let (p, seq) = job[1..].split_once('-').unwrap();
            let (p, seq): (usize, usize) = (p.parse().unwrap(), seq.parse().unwrap());
            if let Some(&prev) = last_seq.get(&p) {
                assert!(seq > prev, "consumer saw p{p}-{seq} after p{p}-{prev}");
            }
            last_seq.insert(p, seq);
        }
        all.extend(got);
    }
    all.sort();
    let mut expected: Vec<String> = (0..PRODUCERS)
        .flat_map(|p| (0..JOBS).map(move |seq| format!("p{p}-{seq}")))
        .collect();
    expected.sort();
    assert_eq!(all, expected, "every job received exactly once");
    assert_eq!(stopper.cmd(&["EXISTS", "jobs"]).await, int(0));
}

/// 200 clients time out at once; none leaks a waiter.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn many_timeouts_at_once() {
    const CLIENTS: usize = 200;
    let (addr, store) = start_server_with_store().await;
    let mut clients = Vec::new();
    for _ in 0..CLIENTS {
        clients.push(Client::connect(addr).await);
    }

    let start = Instant::now();
    let tasks: Vec<_> = clients
        .into_iter()
        .map(|mut c| tokio::spawn(async move { c.cmd(&["BLPOP", "empty", "0.2"]).await }))
        .collect();
    for t in tasks {
        assert_eq!(t.await.expect("client panicked"), Frame::NullArray);
    }
    assert!(
        start.elapsed() < Duration::from_secs(1),
        "took {:?}",
        start.elapsed()
    );
    assert_eq!(store.lock(0).blocked_count(), 0, "leaked waiters");
}
