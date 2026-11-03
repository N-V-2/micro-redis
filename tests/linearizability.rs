//! Automatic linearizability checking (the assignment's extra challenge).
//!
//! 1. Run random concurrent workloads against a real server and record every
//!    operation with its invoke and return times (one clock for the whole
//!    process). PING is exempt and not recorded.
//! 2. Check every recorded history with the WGL checker in `lincheck/`,
//!    key by key (linearizability is local).
//!
//! The first group of tests proves the checker itself works: it must reject
//! hand-made histories that are not linearizable and accept ones that are.
//!
//! Randomized tests print their seed; replay with `TEST_SEED=<seed>`.

mod common;
mod lincheck;

use std::net::SocketAddr;
use std::time::{Duration, Instant};

use common::{Client, Rng, start_server, test_seed};
use lincheck::{Event, Op, WRONGTYPE, check_history, check_key};
use micro_redis::resp::Frame;

// ---------------------------------------------------------------------------
// The checker rejects what it should, and accepts what it should
// ---------------------------------------------------------------------------

/// Builds hand-made histories with windows given in milliseconds.
struct H {
    base: Instant,
    events: Vec<Event>,
}

impl H {
    fn new() -> H {
        H {
            base: Instant::now(),
            events: Vec::new(),
        }
    }

    fn op(mut self, client: usize, window: (u64, u64), op: Op, result: Frame) -> H {
        let at = |ms| self.base + Duration::from_millis(ms);
        let (invoke, ret) = (at(window.0), at(window.1));
        self.events.push(Event {
            client,
            key: b"k".to_vec(),
            op,
            result,
            invoke,
            ret,
        });
        self
    }

    fn linearizable(&self) -> bool {
        check_key(&self.events)
    }
}

fn set(v: &str) -> Op {
    Op::Set(v.into())
}
fn rpush(vs: &[&str]) -> Op {
    Op::Push {
        left: false,
        values: vs.iter().map(|v| v.as_bytes().to_vec()).collect(),
    }
}
fn lpush(vs: &[&str]) -> Op {
    Op::Push {
        left: true,
        values: vs.iter().map(|v| v.as_bytes().to_vec()).collect(),
    }
}
const BLPOP: Op = Op::Pop { left: true };
const BRPOP: Op = Op::Pop { left: false };
fn popped(v: &str) -> Frame {
    Frame::Array(vec![Frame::bulk("k"), Frame::bulk(v)])
}
fn int(n: i64) -> Frame {
    Frame::Integer(n)
}

#[test]
fn rejects_stale_read_after_completed_set() {
    let h = H::new()
        .op(1, (0, 1), set("1"), Frame::ok())
        .op(2, (2, 3), Op::Get, Frame::NullBulk);
    assert!(!h.linearizable());
}

#[test]
fn rejects_reading_an_overwritten_value() {
    let h = H::new()
        .op(1, (0, 1), set("1"), Frame::ok())
        .op(1, (2, 3), set("2"), Frame::ok())
        .op(2, (4, 5), Op::Get, Frame::bulk("1"));
    assert!(!h.linearizable());
}

#[test]
fn rejects_one_element_delivered_twice() {
    let h = H::new()
        .op(1, (0, 1), rpush(&["v"]), int(1))
        .op(2, (2, 3), BLPOP, popped("v"))
        .op(3, (4, 5), BLPOP, popped("v"));
    assert!(!h.linearizable());
}

#[test]
fn rejects_a_lost_element() {
    // v was pushed and nobody popped it, yet a later BLPOP times out.
    let h = H::new()
        .op(1, (0, 1), rpush(&["v"]), int(1))
        .op(2, (2, 3), BLPOP, Frame::NullArray);
    assert!(!h.linearizable());
}

#[test]
fn rejects_wrong_push_lengths() {
    let h = H::new()
        .op(1, (0, 1), rpush(&["a"]), int(1))
        .op(2, (2, 3), rpush(&["b"]), int(1));
    assert!(!h.linearizable());
}

#[test]
fn rejects_popping_before_the_push_started() {
    let h = H::new()
        .op(1, (0, 1), BLPOP, popped("v"))
        .op(2, (2, 3), rpush(&["v"]), int(1));
    assert!(!h.linearizable());
}

#[test]
fn rejects_popping_the_wrong_end() {
    let h = H::new()
        .op(1, (0, 1), rpush(&["a", "b"]), int(2))
        .op(2, (2, 3), BLPOP, popped("b"));
    assert!(!h.linearizable());
}

#[test]
fn rejects_missing_wrongtype() {
    let h = H::new()
        .op(1, (0, 1), set("s"), Frame::ok())
        .op(2, (2, 3), rpush(&["x"]), int(1));
    assert!(!h.linearizable());
}

#[test]
fn accepts_reads_on_either_side_of_an_overlapping_write() {
    let h = H::new()
        .op(1, (0, 10), set("1"), Frame::ok())
        .op(2, (1, 2), Op::Get, Frame::NullBulk)
        .op(2, (3, 4), Op::Get, Frame::bulk("1"));
    assert!(h.linearizable());
}

#[test]
fn accepts_a_blocked_pop_served_by_a_later_push() {
    let h = H::new()
        .op(1, (0, 10), BLPOP, popped("v"))
        .op(2, (5, 6), rpush(&["v"]), int(1));
    assert!(h.linearizable());
}

#[test]
fn accepts_concurrent_pushes_in_either_order() {
    let h = H::new()
        .op(1, (0, 10), rpush(&["a"]), int(2))
        .op(2, (1, 9), rpush(&["b"]), int(1))
        .op(3, (11, 12), BLPOP, popped("b"))
        .op(3, (13, 14), BRPOP, popped("a"));
    assert!(h.linearizable());
}

#[test]
fn accepts_push_then_two_waiters_served_in_one_step() {
    // The README's timeline: A and B blocked, C pushes a b c.
    let h = H::new()
        .op(1, (0, 20), BLPOP, popped("a"))
        .op(2, (1, 20), BLPOP, popped("b"))
        .op(3, (10, 11), rpush(&["a", "b", "c"]), int(3))
        .op(3, (21, 22), BLPOP, popped("c"))
        .op(3, (23, 24), Op::Exists, int(0));
    assert!(h.linearizable());
}

#[test]
fn accepts_lpush_order_and_wrongtype() {
    let h = H::new()
        .op(1, (0, 1), lpush(&["a", "b"]), int(2))
        .op(1, (2, 3), BLPOP, popped("b"))
        .op(1, (4, 5), Op::Get, Frame::error(WRONGTYPE))
        .op(1, (6, 7), set("s"), Frame::ok())
        .op(1, (8, 9), BRPOP, Frame::error(WRONGTYPE));
    assert!(h.linearizable());
}

#[test]
fn check_history_splits_by_key() {
    let base = Instant::now();
    let at = |ms| base + Duration::from_millis(ms);
    let event = |key: &str, op, result, (i, r)| Event {
        client: 1,
        key: key.as_bytes().to_vec(),
        op,
        result,
        invoke: at(i),
        ret: at(r),
    };
    let ok = vec![
        event("a", set("1"), Frame::ok(), (0, 1)),
        event("b", Op::Get, Frame::NullBulk, (2, 3)),
        event("a", Op::Get, Frame::bulk("1"), (4, 5)),
    ];
    assert!(check_history(&ok).is_ok());
    let bad = vec![
        event("a", set("1"), Frame::ok(), (0, 1)),
        event("b", Op::Get, Frame::NullBulk, (2, 3)),
        event("a", Op::Get, Frame::NullBulk, (4, 5)),
    ];
    let err = check_history(&bad).unwrap_err();
    assert!(err.contains("\"a\""), "{err}");
}

// ---------------------------------------------------------------------------
// Recorded histories from the real server
// ---------------------------------------------------------------------------

/// One client doing `ops` random single-key operations, recording each.
async fn record_client(
    addr: SocketAddr,
    client: usize,
    keys: usize,
    ops: usize,
    mut rng: Rng,
) -> Vec<Event> {
    let mut c = Client::connect(addr).await;
    let mut events = Vec::new();
    for seq in 0..ops {
        let k = rng.below(keys as u64) as usize;
        let key = format!("k{k}");
        let value = format!("c{client}-{seq}");
        // Key k0 never gets SET, so it stays a list key; the others mix
        // strings and lists (and so exercise WRONGTYPE).
        let roll = if k == 0 {
            rng.range(15, 99)
        } else {
            rng.below(100)
        };
        let (op, args): (Op, Vec<String>) = match roll {
            0..=9 => (
                Op::Set(value.clone().into_bytes()),
                vec!["SET".into(), key.clone(), value],
            ),
            10..=24 => (Op::Get, vec!["GET".into(), key.clone()]),
            25..=34 => (Op::Exists, vec!["EXISTS".into(), key.clone()]),
            35..=64 => {
                let left = rng.chance(35);
                let values: Vec<String> = (0..rng.range(1, 2))
                    .map(|i| format!("{value}.{i}"))
                    .collect();
                let mut args = vec![
                    if left { "LPUSH" } else { "RPUSH" }.to_string(),
                    key.clone(),
                ];
                args.extend(values.iter().cloned());
                (
                    Op::Push {
                        left,
                        values: values.into_iter().map(String::into_bytes).collect(),
                    },
                    args,
                )
            }
            _ => {
                let left = rng.chance(50);
                let timeout = format!("0.{:03}", rng.range(1, 20));
                (
                    Op::Pop { left },
                    vec![
                        if left { "BLPOP" } else { "BRPOP" }.to_string(),
                        key.clone(),
                        timeout,
                    ],
                )
            }
        };
        let invoke = Instant::now();
        let result = c.cmd(&args).await;
        let ret = Instant::now();
        events.push(Event {
            client,
            key: key.into_bytes(),
            op,
            result,
            invoke,
            ret,
        });
    }
    events
}

/// Record one history (4-6 clients, 2-3 keys) on a fresh server.
async fn record_history(seed: u64) -> Vec<Event> {
    let mut rng = Rng::new(seed);
    let clients = rng.range(4, 6) as usize;
    let keys = rng.range(2, 3) as usize;
    // About 15-40 operations per key in total.
    let ops = (keys * 28) / clients;
    let addr = start_server().await;
    let tasks: Vec<_> = (0..clients)
        .map(|c| {
            tokio::spawn(record_client(
                addr,
                c,
                keys,
                ops,
                Rng::new(seed ^ (c as u64 + 1) << 32),
            ))
        })
        .collect();
    let mut events = Vec::new();
    for t in tasks {
        events.extend(t.await.expect("client panicked"));
    }
    events.extend(record_final_reads(addr, keys, clients).await);
    events
}

/// After the workload, read every key to the end, recorded like any other
/// client. Without this, an element that the server lost (pushed, never
/// delivered, gone from the list) would go unnoticed whenever no later
/// operation happened to look at that list.
async fn record_final_reads(addr: SocketAddr, keys: usize, client: usize) -> Vec<Event> {
    let mut c = Client::connect(addr).await;
    let mut events = Vec::new();
    for k in 0..keys {
        let key = format!("k{k}");
        let mut record = async |op: Op, args: &[&str]| {
            let invoke = Instant::now();
            let result = c.cmd(args).await;
            let ret = Instant::now();
            events.push(Event {
                client,
                key: key.clone().into_bytes(),
                op,
                result: result.clone(),
                invoke,
                ret,
            });
            result
        };
        record(Op::Exists, &["EXISTS", &key]).await;
        record(Op::Get, &["GET", &key]).await;
        // Pop until nil (or WRONGTYPE, if the key ended up a string).
        while let Frame::Array(_) = record(Op::Pop { left: true }, &["BLPOP", &key, "0.001"]).await
        {
        }
    }
    events
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn random_histories_are_linearizable() {
    const HISTORIES: u64 = 200;
    const PARALLEL: u64 = 10;
    let seed = test_seed("random_histories_are_linearizable");

    let mut checked_ops = 0;
    let mut concurrent_pairs = 0;
    for batch in (0..HISTORIES).step_by(PARALLEL as usize) {
        let tasks: Vec<_> = (batch..batch + PARALLEL)
            .map(|h| {
                let history_seed = seed.wrapping_add(h);
                (history_seed, tokio::spawn(record_history(history_seed)))
            })
            .collect();
        for (history_seed, task) in tasks {
            let events = task.await.expect("recording panicked");
            if let Err(dump) = check_history(&events) {
                panic!("history with seed {history_seed} (test seed {seed}):\n{dump}");
            }
            checked_ops += events.len();
            concurrent_pairs += overlapping_pairs(&events);
        }
    }
    eprintln!(
        "checked {HISTORIES} histories, {checked_ops} operations, {concurrent_pairs} overlapping pairs"
    );
    // The histories really were concurrent, or the check would be trivial.
    assert!(concurrent_pairs > HISTORIES as usize * 10);
}

/// How many pairs of operations on the same key overlap in time.
fn overlapping_pairs(events: &[Event]) -> usize {
    let mut n = 0;
    for (i, a) in events.iter().enumerate() {
        for b in &events[i + 1..] {
            if a.key == b.key && a.invoke < b.ret && b.invoke < a.ret {
                n += 1;
            }
        }
    }
    n
}

/// Many short blocking pops colliding with pushes on one key: the workload
/// most likely to expose a timeout-vs-push race. (The final reads matter
/// here: a lost element is only visible to someone who looks for it.)
async fn record_race_history(seed: u64) -> Vec<Event> {
    const CLIENTS: usize = 5;
    const OPS: usize = 20;
    let addr = start_server().await;
    let tasks: Vec<_> = (0..CLIENTS)
        .map(|client| {
            let mut rng = Rng::new(seed ^ ((client as u64 + 1) << 40));
            tokio::spawn(async move {
                let mut c = Client::connect(addr).await;
                let mut events = Vec::new();
                for seq in 0..OPS {
                    let (op, args) = if rng.chance(65) {
                        let left = rng.chance(50);
                        let timeout = format!("0.00{}", rng.range(1, 3));
                        (
                            Op::Pop { left },
                            vec![
                                if left { "BLPOP" } else { "BRPOP" }.to_string(),
                                "k0".into(),
                                timeout,
                            ],
                        )
                    } else {
                        // Aim the push at the moment other clients' timers fire.
                        tokio::time::sleep(Duration::from_micros(rng.range(500, 3000))).await;
                        let value = format!("c{client}-{seq}");
                        (
                            Op::Push {
                                left: false,
                                values: vec![value.clone().into_bytes()],
                            },
                            vec!["RPUSH".into(), "k0".into(), value],
                        )
                    };
                    let invoke = Instant::now();
                    let result = c.cmd(&args).await;
                    let ret = Instant::now();
                    events.push(Event {
                        client,
                        key: b"k0".to_vec(),
                        op,
                        result,
                        invoke,
                        ret,
                    });
                }
                events
            })
        })
        .collect();
    let mut events = Vec::new();
    for t in tasks {
        events.extend(t.await.expect("client panicked"));
    }
    events.extend(record_final_reads(addr, 1, CLIENTS).await);
    events
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn race_heavy_histories_are_linearizable() {
    const HISTORIES: u64 = 100;
    const PARALLEL: u64 = 10;
    let seed = test_seed("race_heavy_histories_are_linearizable");
    for batch in (0..HISTORIES).step_by(PARALLEL as usize) {
        let tasks: Vec<_> = (batch..batch + PARALLEL)
            .map(|h| {
                let history_seed = seed.wrapping_add(h);
                (
                    history_seed,
                    tokio::spawn(record_race_history(history_seed)),
                )
            })
            .collect();
        for (history_seed, task) in tasks {
            let events = task.await.expect("recording panicked");
            if let Err(dump) = check_history(&events) {
                panic!("history with seed {history_seed} (test seed {seed}):\n{dump}");
            }
        }
    }
}
