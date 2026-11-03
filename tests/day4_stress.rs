//! Day 4: concurrency stress. Every value is unique (`d<db>-c<client>-<seq>`),
//! so every one can be accounted for:
//!
//! * **exactly once**: each pushed element is returned by exactly one
//!   BLPOP/BRPOP, or is still in a list at the end. Nothing lost, nothing
//!   duplicated;
//! * every GET returns nil or a value some client really SET;
//! * afterwards, no blocked client is left and the invariants hold in every
//!   database.
//!
//! Randomized tests print their seed; replay one with `TEST_SEED=<seed>`.

mod common;

use std::collections::{HashMap, HashSet};
use std::net::SocketAddr;
use std::time::Duration;

use common::{Client, Rng, start_server, start_server_with_store, test_seed, wait_none_blocked};
use micro_redis::resp::Frame;

/// String ops and list ops use separate keys, so a SET never wipes a list
/// (that would make "still in a list at the end" impossible to account for).
const STR_KEYS: [&str; 2] = ["s0", "s1"];
const LIST_KEYS: [&str; 2] = ["l0", "l1"];

#[derive(Default)]
struct Report {
    /// Every element successfully pushed.
    pushed: Vec<String>,
    /// Every element returned by a BLPOP/BRPOP.
    popped: Vec<String>,
    /// For each string key, every value SET on it.
    set: HashMap<String, HashSet<String>>,
    /// For each string key, every value a GET returned (`None` = nil).
    got: Vec<(String, Option<String>)>,
}

fn text(bytes: &[u8]) -> String {
    String::from_utf8(bytes.to_vec()).expect("test values are UTF-8")
}

async fn connect_to_db(addr: SocketAddr, db: usize) -> Client {
    let mut c = Client::connect(addr).await;
    if db > 0 {
        assert_eq!(c.cmd(&["SELECT", &db.to_string()]).await, Frame::ok());
    }
    c
}

/// One client doing `ops` random operations on the keys above.
async fn random_client(addr: SocketAddr, db: usize, id: usize, ops: usize, mut rng: Rng) -> Report {
    let mut c = connect_to_db(addr, db).await;
    let mut report = Report::default();
    let mut seq = 0;
    let mut fresh = || {
        seq += 1;
        format!("d{db}-c{id}-{seq}")
    };

    for _ in 0..ops {
        match rng.below(100) {
            0..=14 => {
                let key = *rng.pick(&STR_KEYS);
                let value = fresh();
                assert_eq!(c.cmd(&["SET", key, &value]).await, Frame::ok());
                report.set.entry(key.to_string()).or_default().insert(value);
            }
            15..=29 => {
                let key = *rng.pick(&STR_KEYS);
                let got = match c.cmd(&["GET", key]).await {
                    Frame::NullBulk => None,
                    Frame::Bulk(v) => Some(text(&v)),
                    other => panic!("GET {key}: {other:?}"),
                };
                report.got.push((key.to_string(), got));
            }
            30..=34 => {
                // GET on a list key: nil (empty right now) or WRONGTYPE.
                let key = *rng.pick(&LIST_KEYS);
                match c.cmd(&["GET", key]).await {
                    Frame::NullBulk => {}
                    Frame::Error(e) if e.starts_with("WRONGTYPE") => {}
                    other => panic!("GET {key}: {other:?}"),
                }
            }
            35..=44 => {
                let n = rng.range(1, 4) as usize;
                let mut args = vec!["EXISTS".to_string()];
                for _ in 0..n {
                    let all = [STR_KEYS, LIST_KEYS].concat();
                    args.push(rng.pick(&all).to_string());
                }
                match c.cmd(&args).await {
                    Frame::Integer(k) if (0..=n as i64).contains(&k) => {}
                    other => panic!("{args:?}: {other:?}"),
                }
            }
            45..=69 => {
                let cmd = if rng.chance(60) { "RPUSH" } else { "LPUSH" };
                let key = *rng.pick(&LIST_KEYS);
                let values: Vec<String> = (0..rng.range(1, 3)).map(|_| fresh()).collect();
                let mut args = vec![cmd.to_string(), key.to_string()];
                args.extend(values.iter().cloned());
                match c.cmd(&args).await {
                    // The length right after pushing, before any handoff.
                    Frame::Integer(len) if len >= values.len() as i64 => {}
                    other => panic!("{args:?}: {other:?}"),
                }
                report.pushed.extend(values);
            }
            _ => {
                let cmd = if rng.chance(50) { "BLPOP" } else { "BRPOP" };
                let mut args = vec![cmd.to_string()];
                for _ in 0..rng.range(1, 2) {
                    args.push(rng.pick(&LIST_KEYS).to_string());
                }
                // 1..=20 ms. Never 0, which would mean "forever".
                args.push(format!("0.{:03}", rng.range(1, 20)));
                match c.cmd(&args).await {
                    Frame::NullArray => {}
                    Frame::Array(items) => match items.as_slice() {
                        [Frame::Bulk(k), Frame::Bulk(v)] if args.contains(&text(k)) => {
                            report.popped.push(text(v))
                        }
                        _ => panic!("{args:?}: {items:?}"),
                    },
                    other => panic!("{args:?}: {other:?}"),
                }
            }
        }
    }
    report
}

/// Pop everything left in the list keys of `db`.
async fn drain(addr: SocketAddr, db: usize) -> Vec<String> {
    let mut c = connect_to_db(addr, db).await;
    let mut left = Vec::new();
    for key in LIST_KEYS {
        while let Frame::Array(items) = c.cmd(&["BLPOP", key, "0.001"]).await {
            match items.as_slice() {
                [_, Frame::Bulk(v)] => left.push(text(v)),
                other => panic!("drain: {other:?}"),
            }
        }
    }
    left
}

/// `clients` random clients on `db` at once, then the accounting checks.
async fn mixed_workload(addr: SocketAddr, db: usize, clients: usize, ops: usize, seed: u64) {
    let tasks: Vec<_> = (0..clients)
        .map(|id| {
            let rng =
                Rng::new(seed ^ ((db * 1000 + id) as u64).wrapping_mul(0x9E37_79B9_7F4A_7C15));
            tokio::spawn(random_client(addr, db, id, ops, rng))
        })
        .collect();
    let mut all = Report::default();
    for task in tasks {
        let r = task
            .await
            .unwrap_or_else(|_| panic!("client panicked in db {db} (seed {seed})"));
        all.pushed.extend(r.pushed);
        all.popped.extend(r.popped);
        for (key, values) in r.set {
            all.set.entry(key).or_default().extend(values);
        }
        all.got.extend(r.got);
    }

    // Exactly once: popped + left over == pushed, with no repeats.
    let mut received = all.popped.clone();
    received.extend(drain(addr, db).await);
    let mut counts: HashMap<&str, usize> = HashMap::new();
    for v in &received {
        *counts.entry(v).or_default() += 1;
    }
    for (v, n) in &counts {
        assert_eq!(*n, 1, "db {db}: {v} received {n} times (seed {seed})");
    }
    let pushed: HashSet<&str> = all.pushed.iter().map(String::as_str).collect();
    let received_set: HashSet<&str> = counts.keys().copied().collect();
    let lost: Vec<_> = pushed.difference(&received_set).collect();
    let invented: Vec<_> = received_set.difference(&pushed).collect();
    assert!(
        lost.is_empty(),
        "db {db}: lost {} elements, e.g. {:?} (seed {seed})",
        lost.len(),
        &lost[..lost.len().min(5)]
    );
    assert!(
        invented.is_empty(),
        "db {db}: received never-pushed {invented:?} (seed {seed})"
    );
    assert!(
        !all.popped.is_empty(),
        "db {db}: the workload never popped anything"
    );

    // Every GET saw nil or a value really written to that key.
    let no_values = HashSet::new();
    for (key, got) in &all.got {
        if let Some(v) = got {
            let written = all.set.get(key).unwrap_or(&no_values);
            assert!(
                written.contains(v),
                "db {db}: GET {key} returned {v}, never SET there (seed {seed})"
            );
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn mixed_workload_one_database() {
    let seed = test_seed("mixed_workload_one_database");
    let (addr, store) = start_server_with_store().await;
    mixed_workload(addr, 0, 8, 500, seed).await;
    wait_none_blocked(&store).await;
    store.check_invariants();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn mixed_workload_all_sixteen_databases_at_once() {
    let seed = test_seed("mixed_workload_all_sixteen_databases_at_once");
    let (addr, store) = start_server_with_store().await;
    let tasks: Vec<_> = (0..16)
        .map(|db| tokio::spawn(mixed_workload(addr, db, 4, 250, seed)))
        .collect();
    for (db, task) in tasks.into_iter().enumerate() {
        task.await
            .unwrap_or_else(|_| panic!("workload in db {db} failed (seed {seed})"));
    }
    wait_none_blocked(&store).await;
    store.check_invariants();
}

/// 16 clients x 200 RPUSHes on one key: the lengths returned are exactly
/// 1..=3200, so every push was atomic and they were totally ordered.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn push_lengths_are_a_permutation() {
    let addr = start_server().await;
    let tasks: Vec<_> = (0..16)
        .map(|id| {
            tokio::spawn(async move {
                let mut c = Client::connect(addr).await;
                let mut lengths = Vec::new();
                for i in 0..200 {
                    match c.cmd(&["RPUSH", "q", &format!("{id}-{i}")]).await {
                        Frame::Integer(n) => lengths.push(n),
                        other => panic!("{other:?}"),
                    }
                }
                lengths
            })
        })
        .collect();
    let mut all = Vec::new();
    for t in tasks {
        all.extend(t.await.expect("client panicked"));
    }
    all.sort_unstable();
    assert_eq!(all, (1..=3200).collect::<Vec<i64>>());
}

/// 50 clients repeatedly block for 5 ms while 2 producers push 2,000 values at
/// random moments: waiters constantly register, time out and get served.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn waiter_churn() {
    let seed = test_seed("waiter_churn");
    let (addr, store) = start_server_with_store().await;

    let consumers: Vec<_> = (0..50)
        .map(|_| {
            tokio::spawn(async move {
                let mut c = Client::connect(addr).await;
                let mut got = Vec::new();
                for _ in 0..100 {
                    match c.cmd(&["BLPOP", "q", "0.005"]).await {
                        Frame::NullArray => {}
                        Frame::Array(items) => match items.as_slice() {
                            [_, Frame::Bulk(v)] => got.push(text(v)),
                            other => panic!("{other:?}"),
                        },
                        other => panic!("{other:?}"),
                    }
                }
                got
            })
        })
        .collect();
    let producers: Vec<_> = (0..2u64)
        .map(|p| {
            tokio::spawn(async move {
                let mut rng = Rng::new(seed ^ p);
                let mut c = Client::connect(addr).await;
                let mut pushed = Vec::new();
                for i in 0..1000 {
                    tokio::time::sleep(Duration::from_micros(rng.below(1000))).await;
                    let v = format!("p{p}-{i}");
                    assert!(matches!(
                        c.cmd(&["RPUSH", "q", &v]).await,
                        Frame::Integer(_)
                    ));
                    pushed.push(v);
                }
                pushed
            })
        })
        .collect();

    let mut pushed = Vec::new();
    for p in producers {
        pushed.extend(p.await.expect("producer panicked"));
    }
    let mut received = Vec::new();
    for c in consumers {
        received.extend(c.await.expect("consumer panicked"));
    }
    let served = received.len();
    received.extend(drain_key(addr, "q").await);

    pushed.sort();
    received.sort();
    assert_eq!(
        received.len(),
        pushed.len(),
        "lost or duplicated elements (seed {seed})"
    );
    assert_eq!(
        received, pushed,
        "every value received exactly once (seed {seed})"
    );
    assert!(served > 0, "no consumer was ever served");
    wait_none_blocked(&store).await;
    store.check_invariants();
}

async fn drain_key(addr: SocketAddr, key: &str) -> Vec<String> {
    let mut c = Client::connect(addr).await;
    let mut left = Vec::new();
    while let Frame::Array(items) = c.cmd(&["BLPOP", key, "0.001"]).await {
        if let [_, Frame::Bulk(v)] = items.as_slice() {
            left.push(text(v));
        }
    }
    left
}
