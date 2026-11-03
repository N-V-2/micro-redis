//! Day 2: the 16 databases and GET, SET, EXISTS, LPUSH, RPUSH. Expected
//! replies were captured from a real Redis 7.0.15 server.

mod common;

use std::collections::HashSet;

use common::{Client, assert_err, pong, start_server};
use micro_redis::resp::Frame;

const WRONGTYPE: &str = "WRONGTYPE Operation against a key holding the wrong kind of value";

fn int(n: i64) -> Frame {
    Frame::Integer(n)
}

// ---------------------------------------------------------------------------
// Behavior, one row of the Redis ground-truth table at a time
// ---------------------------------------------------------------------------

#[tokio::test]
async fn get_and_set() {
    let addr = start_server().await;
    let mut c = Client::connect(addr).await;
    assert_eq!(c.cmd(&["GET", "missing"]).await, Frame::NullBulk);
    assert_eq!(c.cmd(&["SET", "k", "v"]).await, Frame::ok());
    assert_eq!(c.cmd(&["GET", "k"]).await, Frame::bulk("v"));
    assert_eq!(c.cmd(&["SET", "k", "w"]).await, Frame::ok());
    assert_eq!(c.cmd(&["get", "k"]).await, Frame::bulk("w"));
}

#[tokio::test]
async fn empty_value_is_not_nil() {
    let addr = start_server().await;
    let mut c = Client::connect(addr).await;
    assert_eq!(c.cmd(&["SET", "k", ""]).await, Frame::ok());
    assert_eq!(c.cmd(&["GET", "k"]).await, Frame::bulk(""));
}

#[tokio::test]
async fn set_and_get_argument_errors() {
    let addr = start_server().await;
    let mut c = Client::connect(addr).await;
    assert_err(
        &c.cmd(&["SET", "k"]).await,
        "ERR wrong number of arguments for 'set' command",
    );
    assert_err(
        &c.cmd(&["SET"]).await,
        "ERR wrong number of arguments for 'set' command",
    );
    assert_eq!(
        c.cmd(&["SET", "k", "v", "extra"]).await,
        Frame::error("ERR syntax error")
    );
    assert_eq!(
        c.cmd(&["GET", "k"]).await,
        Frame::NullBulk,
        "a failed SET must not write"
    );
    assert_err(
        &c.cmd(&["GET"]).await,
        "ERR wrong number of arguments for 'get' command",
    );
    assert_err(
        &c.cmd(&["GET", "a", "b"]).await,
        "ERR wrong number of arguments for 'get' command",
    );
}

#[tokio::test]
async fn exists_counts_duplicates() {
    let addr = start_server().await;
    let mut c = Client::connect(addr).await;
    assert_eq!(c.cmd(&["EXISTS", "k"]).await, int(0));
    c.cmd(&["SET", "k", "v"]).await;
    assert_eq!(c.cmd(&["EXISTS", "k"]).await, int(1));
    assert_eq!(c.cmd(&["EXISTS", "k", "k", "missing"]).await, int(2));
    assert_err(
        &c.cmd(&["EXISTS"]).await,
        "ERR wrong number of arguments for 'exists' command",
    );
}

#[tokio::test]
async fn push_returns_new_length() {
    let addr = start_server().await;
    let mut c = Client::connect(addr).await;
    assert_eq!(c.cmd(&["RPUSH", "L", "a", "b", "c"]).await, int(3));
    assert_eq!(c.cmd(&["LPUSH", "L", "x", "y"]).await, int(5));
    assert_eq!(c.cmd(&["lpush", "new", "1"]).await, int(1));
    assert_err(
        &c.cmd(&["RPUSH", "L"]).await,
        "ERR wrong number of arguments for 'rpush' command",
    );
    assert_err(
        &c.cmd(&["LPUSH"]).await,
        "ERR wrong number of arguments for 'lpush' command",
    );
    assert_eq!(
        c.cmd(&["RPUSH", "L", "d"]).await,
        int(6),
        "failed pushes added nothing"
    );
}

#[tokio::test]
async fn wrongtype_errors() {
    let addr = start_server().await;
    let mut c = Client::connect(addr).await;
    c.cmd(&["RPUSH", "L", "a"]).await;
    assert_eq!(c.cmd(&["GET", "L"]).await, Frame::error(WRONGTYPE));

    c.cmd(&["SET", "k", "v"]).await;
    assert_eq!(c.cmd(&["RPUSH", "k", "z"]).await, Frame::error(WRONGTYPE));
    assert_eq!(c.cmd(&["LPUSH", "k", "z"]).await, Frame::error(WRONGTYPE));
    assert_eq!(
        c.cmd(&["GET", "k"]).await,
        Frame::bulk("v"),
        "nothing was pushed"
    );
}

#[tokio::test]
async fn set_overwrites_a_list_and_exists_counts_lists() {
    let addr = start_server().await;
    let mut c = Client::connect(addr).await;
    c.cmd(&["RPUSH", "L", "a", "b"]).await;
    assert_eq!(c.cmd(&["EXISTS", "L"]).await, int(1));
    assert_eq!(c.cmd(&["SET", "L", "str"]).await, Frame::ok());
    assert_eq!(c.cmd(&["GET", "L"]).await, Frame::bulk("str"));
    assert_eq!(c.cmd(&["RPUSH", "L", "x"]).await, Frame::error(WRONGTYPE));
}

#[tokio::test]
async fn keys_are_binary_safe_and_case_sensitive() {
    let addr = start_server().await;
    let mut c = Client::connect(addr).await;
    let key: &[u8] = b"a\0";
    let value: &[u8] = b"\r\n\xff";
    assert_eq!(c.cmd(&[b"SET".as_slice(), key, value]).await, Frame::ok());
    assert_eq!(c.cmd(&[b"GET".as_slice(), key]).await, Frame::bulk(value));
    assert_eq!(c.cmd(&["GET", "a"]).await, Frame::NullBulk);

    assert_eq!(c.cmd(&["SET", "Kk", "vv"]).await, Frame::ok());
    assert_eq!(c.cmd(&["GET", "kk"]).await, Frame::NullBulk);
    assert_eq!(c.cmd(&["GET", "Kk"]).await, Frame::bulk("vv"));
}

// ---------------------------------------------------------------------------
// Databases and the SELECT window
// ---------------------------------------------------------------------------

async fn client_on_db(addr: std::net::SocketAddr, db: usize) -> Client {
    let mut c = Client::connect(addr).await;
    if db != 0 {
        assert_eq!(c.cmd(&["SELECT", &db.to_string()]).await, Frame::ok());
    }
    c
}

#[tokio::test]
async fn databases_are_isolated() {
    let addr = start_server().await;
    let mut a = client_on_db(addr, 1).await;
    assert_eq!(a.cmd(&["SET", "k", "a"]).await, Frame::ok());
    let mut b = client_on_db(addr, 2).await;
    assert_eq!(b.cmd(&["SET", "k", "b"]).await, Frame::ok());
    let mut c = client_on_db(addr, 0).await;
    assert_eq!(c.cmd(&["GET", "k"]).await, Frame::NullBulk);

    assert_eq!(
        client_on_db(addr, 1).await.cmd(&["GET", "k"]).await,
        Frame::bulk("a")
    );
    assert_eq!(
        client_on_db(addr, 2).await.cmd(&["GET", "k"]).await,
        Frame::bulk("b")
    );

    let mut last = client_on_db(addr, 15).await;
    assert_eq!(last.cmd(&["RPUSH", "only15", "x"]).await, int(1));
    assert_eq!(
        client_on_db(addr, 0).await.cmd(&["EXISTS", "only15"]).await,
        int(0)
    );
    assert_eq!(
        client_on_db(addr, 15)
            .await
            .cmd(&["EXISTS", "only15"])
            .await,
        int(1)
    );
}

#[tokio::test]
async fn data_command_closes_select_window() {
    let addr = start_server().await;
    let mut c = Client::connect(addr).await;
    assert_eq!(c.cmd(&["GET", "x"]).await, Frame::NullBulk);
    assert_err(
        &c.cmd(&["SELECT", "1"]).await,
        "ERR SELECT is only allowed at the start",
    );
}

#[tokio::test]
async fn failed_data_command_still_closes_select_window() {
    let addr = start_server().await;
    let mut c = Client::connect(addr).await;
    assert_err(&c.cmd(&["GET"]).await, "ERR wrong number of arguments");
    assert_err(
        &c.cmd(&["SELECT", "1"]).await,
        "ERR SELECT is only allowed at the start",
    );
}

#[tokio::test]
async fn ping_keeps_select_window_open() {
    let addr = start_server().await;
    let mut c = Client::connect(addr).await;
    assert_eq!(c.cmd(&["PING"]).await, pong());
    assert_eq!(c.cmd(&["SELECT", "1"]).await, Frame::ok());
}

#[tokio::test]
async fn completed_write_is_visible_to_other_clients() {
    let addr = start_server().await;
    let mut a = Client::connect(addr).await;
    let mut b = Client::connect(addr).await;
    for i in 0..100 {
        let v = i.to_string();
        assert_eq!(a.cmd(&["SET", "k", &v]).await, Frame::ok());
        // A's SET has returned, so B's later GET must observe it.
        assert_eq!(b.cmd(&["GET", "k"]).await, Frame::bulk(v));
    }
}

// ---------------------------------------------------------------------------
// Concurrency
// ---------------------------------------------------------------------------

/// 20 clients x 100 RPUSHes onto one list. If every push is atomic and the
/// pushes are totally ordered, the lengths they get back are exactly
/// 1, 2, ..., 2000, each handed out once.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn concurrent_pushes_are_atomic_and_totally_ordered() {
    const CLIENTS: i64 = 20;
    const PUSHES: i64 = 100;
    let addr = start_server().await;

    let mut tasks = Vec::new();
    for id in 0..CLIENTS {
        tasks.push(tokio::spawn(async move {
            let mut c = Client::connect(addr).await;
            let mut lengths = Vec::new();
            for i in 0..PUSHES {
                match c.cmd(&["RPUSH", "q", &format!("{id}-{i}")]).await {
                    Frame::Integer(n) => lengths.push(n),
                    other => panic!("unexpected reply {other:?}"),
                }
            }
            lengths
        }));
    }
    let mut all = Vec::new();
    for task in tasks {
        all.extend(task.await.expect("client task panicked"));
    }

    all.sort_unstable();
    let expected: Vec<i64> = (1..=CLIENTS * PUSHES).collect();
    assert_eq!(
        all, expected,
        "every length 1..=2000 must be returned exactly once"
    );

    let mut checker = Client::connect(addr).await;
    assert_eq!(
        checker.cmd(&["RPUSH", "q", "done"]).await,
        int(CLIENTS * PUSHES + 1)
    );
}

/// Writers SET one key while readers GET it. Every read must be nil (only
/// before the first write lands) or a value some writer really wrote.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn concurrent_set_get_never_sees_unknown_values() {
    const WRITERS: usize = 10;
    const READERS: usize = 10;
    const OPS: usize = 200;
    let addr = start_server().await;

    let written: HashSet<Vec<u8>> = (0..WRITERS)
        .flat_map(|w| (0..OPS).map(move |i| format!("w{w}-{i}").into_bytes()))
        .collect();

    let mut tasks = Vec::new();
    for w in 0..WRITERS {
        tasks.push(tokio::spawn(async move {
            let mut c = Client::connect(addr).await;
            for i in 0..OPS {
                assert_eq!(
                    c.cmd(&["SET", "k", &format!("w{w}-{i}")]).await,
                    Frame::ok()
                );
            }
            Vec::new()
        }));
    }
    for _ in 0..READERS {
        tasks.push(tokio::spawn(async move {
            let mut c = Client::connect(addr).await;
            let mut seen = Vec::new();
            for _ in 0..OPS {
                seen.push(c.cmd(&["GET", "k"]).await);
            }
            seen
        }));
    }

    for task in tasks {
        let mut saw_value = false;
        for reply in task.await.expect("client task panicked") {
            match reply {
                // Nothing deletes `k`, so nil is impossible once a reader saw a value.
                Frame::NullBulk => assert!(!saw_value, "GET went back to nil"),
                Frame::Bulk(v) => {
                    assert!(
                        written.contains(&v),
                        "GET returned a value nobody wrote: {v:?}"
                    );
                    saw_value = true;
                }
                other => panic!("unexpected reply {other:?}"),
            }
        }
    }
}

/// One client per database, all pushing to the same key name at once.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn different_databases_in_parallel() {
    const PUSHES: i64 = 100;
    let addr = start_server().await;

    let mut tasks = Vec::new();
    for db in 0..16 {
        tasks.push(tokio::spawn(async move {
            let mut c = client_on_db(addr, db).await;
            for i in 0..PUSHES {
                assert_eq!(
                    c.cmd(&["RPUSH", "q", &format!("{db}-{i}")]).await,
                    int(i + 1)
                );
            }
        }));
    }
    for task in tasks {
        task.await.expect("client task panicked");
    }

    for db in 0..16 {
        let mut c = client_on_db(addr, db).await;
        assert_eq!(
            c.cmd(&["RPUSH", "q", "check"]).await,
            int(PUSHES + 1),
            "db {db}"
        );
    }
}
