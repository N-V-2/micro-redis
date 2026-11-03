//! Day 4: spec edge cases. Expected replies come from real Redis 7.0.15,
//! except where the README's "Differences from real Redis" says otherwise.

mod common;

use common::{Client, assert_err, pong, start_server, start_server_with_store, wait_blocked};
use micro_redis::resp::Frame;

const NOT_INT: &str = "ERR value is not an integer or out of range";
const NOT_FLOAT: &str = "ERR timeout is not a float or out of range";
const WRONGTYPE: &str = "WRONGTYPE Operation against a key holding the wrong kind of value";

fn kv(key: &[u8], value: &[u8]) -> Frame {
    Frame::Array(vec![Frame::bulk(key), Frame::bulk(value)])
}

fn int(n: i64) -> Frame {
    Frame::Integer(n)
}

// ---------------------------------------------------------------------------
// A.1: strict integers
// ---------------------------------------------------------------------------

#[tokio::test]
async fn select_rejects_non_canonical_integers() {
    let addr = start_server().await;
    let mut c = Client::connect(addr).await;
    for bad in [
        "01", "00", "-0", "+1", " 1", "1 ", "1.0", "0x1", "", "1e1", "١",
    ] {
        assert_eq!(
            c.cmd(&["SELECT", bad]).await,
            Frame::error(NOT_INT),
            "SELECT {bad:?}"
        );
    }
    assert_eq!(
        c.cmd(&["SELECT", "99999999999999999999"]).await,
        Frame::error(NOT_INT)
    );
    assert_eq!(
        c.cmd(&["SELECT", "9223372036854775807"]).await,
        Frame::error("ERR DB index is out of range")
    );
    // None of those closed the SELECT window.
    assert_eq!(c.cmd(&["SELECT", "10"]).await, Frame::ok());
}

#[tokio::test]
async fn select_zero_is_fine() {
    let addr = start_server().await;
    let mut c = Client::connect(addr).await;
    assert_eq!(c.cmd(&["SELECT", "0"]).await, Frame::ok());
}

// ---------------------------------------------------------------------------
// A.2: spec checklist
// ---------------------------------------------------------------------------

#[tokio::test]
async fn empty_key() {
    let addr = start_server().await;
    let mut c = Client::connect(addr).await;
    assert_eq!(c.cmd(&["SET", "", "v"]).await, Frame::ok());
    assert_eq!(c.cmd(&["GET", ""]).await, Frame::bulk("v"));
    assert_eq!(c.cmd(&["EXISTS", ""]).await, int(1));
    assert_eq!(c.cmd(&["RPUSH", "", "x"]).await, Frame::error(WRONGTYPE));
}

#[tokio::test]
async fn empty_list_element_is_an_empty_bulk_not_nil() {
    let addr = start_server().await;
    let mut c = Client::connect(addr).await;
    assert_eq!(c.cmd(&["RPUSH", "e", ""]).await, int(1));
    assert_eq!(c.cmd(&["BLPOP", "e", "0"]).await, kv(b"e", b""));
    assert_eq!(c.cmd(&["LPUSH", "e", "", ""]).await, int(2));
    assert_eq!(c.cmd(&["BRPOP", "e", "0"]).await, kv(b"e", b""));
    assert_eq!(c.cmd(&["EXISTS", "e"]).await, int(1));
}

#[tokio::test]
async fn binary_keys_and_values_round_trip() {
    let addr = start_server().await;
    let mut c = Client::connect(addr).await;
    let key: &[u8] = b"k\0\r\n\xff";
    let value: &[u8] = b"\r\n\0\xff\xfe$*-+:";
    assert_eq!(c.cmd(&[b"SET".as_slice(), key, value]).await, Frame::ok());
    assert_eq!(c.cmd(&[b"GET".as_slice(), key]).await, Frame::bulk(value));
    assert_eq!(c.cmd(&[b"EXISTS".as_slice(), key]).await, int(1));

    let list: &[u8] = b"\0list\r\n";
    assert_eq!(
        c.cmd(&[b"RPUSH".as_slice(), list, value, b"\0"]).await,
        int(2)
    );
    assert_eq!(
        c.cmd(&[b"BLPOP".as_slice(), list, b"0"]).await,
        kv(list, value)
    );
    assert_eq!(
        c.cmd(&[b"BRPOP".as_slice(), list, b"0"]).await,
        kv(list, b"\0")
    );
}

#[tokio::test]
async fn five_megabyte_value_round_trips() {
    let addr = start_server().await;
    let mut c = Client::connect(addr).await;
    let big: Vec<u8> = (0..5 * 1024 * 1024).map(|i: u32| (i % 251) as u8).collect();
    assert_eq!(c.cmd(&[b"SET".as_slice(), b"big", &big]).await, Frame::ok());
    assert_eq!(c.cmd(&["GET", "big"]).await, Frame::Bulk(big.clone()));
    assert_eq!(c.cmd(&[b"RPUSH".as_slice(), b"bigl", &big]).await, int(1));
    assert_eq!(c.cmd(&["BLPOP", "bigl", "0"]).await, kv(b"bigl", &big));
}

#[tokio::test]
async fn many_arguments() {
    let addr = start_server().await;
    let mut c = Client::connect(addr).await;
    let mut push = vec!["RPUSH".to_string(), "big".to_string()];
    push.extend((1..=10_000).map(|i| i.to_string()));
    assert_eq!(c.cmd(&push).await, int(10_000));
    assert_eq!(c.cmd(&["BLPOP", "big", "0"]).await, kv(b"big", b"1"));
    assert_eq!(c.cmd(&["BRPOP", "big", "0"]).await, kv(b"big", b"10000"));

    for i in (1..=1000).step_by(3) {
        c.cmd(&["SET", &format!("k{i}"), "v"]).await;
    }
    let mut exists = vec!["EXISTS".to_string()];
    exists.extend((1..=1000).map(|i| format!("k{i}")));
    assert_eq!(c.cmd(&exists).await, int(334));
}

#[tokio::test]
async fn zero_timeouts_wait_forever() {
    let (addr, store) = start_server_with_store().await;
    for zero in ["0", "0.0", "-0", "0e5", ".0"] {
        let mut a = Client::connect(addr).await;
        a.send(&["BLPOP", "q", zero]).await;
        wait_blocked(&store, 0, 1).await;
        // Still blocked well after any "small" timeout would have fired.
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
        assert_eq!(
            store.lock(0).blocked_count(),
            1,
            "timeout {zero:?} must mean forever"
        );
        let mut b = Client::connect(addr).await;
        assert_eq!(b.cmd(&["RPUSH", "q", zero]).await, int(1));
        assert_eq!(a.read_frame().await, kv(b"q", zero.as_bytes()));
    }
}

#[tokio::test]
async fn timeout_formats() {
    let addr = start_server().await;
    let mut c = Client::connect(addr).await;
    // A valid timeout with data present pops at once (so "1." doesn't wait).
    for ok in ["1.", "1e-3", "+0.01", "1E-3", "0.5e1"] {
        c.cmd(&["RPUSH", "q", ok]).await;
        assert_eq!(
            c.cmd(&["BLPOP", "q", ok]).await,
            kv(b"q", ok.as_bytes()),
            "timeout {ok:?}"
        );
    }
    assert_eq!(c.cmd(&["BLPOP", "missing", "1e-3"]).await, Frame::NullArray);
    for bad in [
        "0.01 ", "1e3x", "", ".", "e3", "1,5", "0x10", "inf", "+inf", "NaN",
    ] {
        assert_eq!(
            c.cmd(&["BLPOP", "q", bad]).await,
            Frame::error(NOT_FLOAT),
            "timeout {bad:?}"
        );
        assert_eq!(
            c.cmd(&["BRPOP", "q", bad]).await,
            Frame::error(NOT_FLOAT),
            "timeout {bad:?}"
        );
    }
}

#[tokio::test]
async fn oversized_bulk_length_is_a_protocol_error() {
    let addr = start_server().await;
    let mut c = Client::connect(addr).await;
    c.send_raw(b"*1\r\n$999999999999\r\n").await;
    assert_eq!(
        c.read_frame().await,
        Frame::error("ERR Protocol error: invalid bulk length")
    );
    assert!(c.is_closed_by_server().await);

    let mut c = Client::connect(addr).await;
    c.send_raw(b"*1\r\n$-5\r\n").await;
    assert_eq!(
        c.read_frame().await,
        Frame::error("ERR Protocol error: invalid bulk length")
    );
    assert!(c.is_closed_by_server().await);
}

#[tokio::test]
async fn oversized_multibulk_length_is_a_protocol_error() {
    let addr = start_server().await;
    let mut c = Client::connect(addr).await;
    c.send_raw(b"*99999999999\r\n").await;
    assert_eq!(
        c.read_frame().await,
        Frame::error("ERR Protocol error: invalid multibulk length")
    );
    assert!(c.is_closed_by_server().await);
}

#[tokio::test]
async fn command_names_are_case_insensitive() {
    let addr = start_server().await;
    let mut c = Client::connect(addr).await;
    assert_eq!(c.cmd(&["pInG"]).await, pong());
    assert_eq!(c.cmd(&["sElEcT", "2"]).await, Frame::ok());
    assert_eq!(c.cmd(&["sEt", "k", "v"]).await, Frame::ok());
    assert_eq!(c.cmd(&["gEt", "k"]).await, Frame::bulk("v"));
    assert_eq!(c.cmd(&["eXiStS", "k"]).await, int(1));
    assert_eq!(c.cmd(&["rPuSh", "q", "a", "b"]).await, int(2));
    assert_eq!(c.cmd(&["LpUsH", "q", "z"]).await, int(3));
    assert_eq!(c.cmd(&["bLpOp", "q", "0"]).await, kv(b"q", b"z"));
    assert_eq!(c.cmd(&["BrPoP", "q", "0"]).await, kv(b"q", b"b"));
}

#[tokio::test]
async fn arity_errors_use_the_lowercase_name() {
    let addr = start_server().await;
    let mut c = Client::connect(addr).await;
    let cases: &[&[&str]] = &[
        &["PING", "a", "b"],
        &["SELECT"],
        &["GET"],
        &["SET", "k"],
        &["EXISTS"],
        &["LPUSH", "k"],
        &["RPUSH", "k"],
        &["BLPOP", "k"],
        &["BRPOP", "k"],
    ];
    for args in cases {
        let name = args[0].to_lowercase();
        assert_eq!(
            c.cmd(args).await,
            Frame::error(format!(
                "ERR wrong number of arguments for '{name}' command"
            )),
            "{args:?}"
        );
    }
}

/// Every data command ends the start of the session, even when it fails.
#[tokio::test]
async fn select_window_is_closed_by_every_data_command() {
    let addr = start_server().await;
    let mut setup = Client::connect(addr).await;
    setup.cmd(&["SET", "str", "v"]).await;
    setup.cmd(&["RPUSH", "list", "x"]).await;

    let closers: &[&[&str]] = &[
        &["GET", "k"],
        &["GET"],
        &["GET", "list"],
        &["SET", "k2", "v"],
        &["SET", "k"],
        &["SET", "k", "v", "EX"],
        &["EXISTS", "k"],
        &["EXISTS"],
        &["LPUSH", "q", "v"],
        &["RPUSH", "q2", "v"],
        &["RPUSH", "str", "v"],
        &["LPUSH"],
        &["BLPOP", "nothing", "0.01"],
        &["BRPOP", "nothing", "0.01"],
        &["BLPOP", "str", "1"],
        &["BLPOP", "k", "abc"],
        &["BLPOP", "1", "2", "3", "4", "5", "6", "0"],
        &["BRPOP"],
    ];
    for args in closers {
        let mut c = Client::connect(addr).await;
        let _ = c.cmd(args).await;
        assert_err(
            &c.cmd(&["SELECT", "1"]).await,
            "ERR SELECT is only allowed at the start",
        );
    }
}

#[tokio::test]
async fn select_window_stays_open_after_non_data_commands() {
    let addr = start_server().await;
    let mut c = Client::connect(addr).await;
    c.cmd(&["PING"]).await;
    c.cmd(&["PING", "x"]).await;
    c.cmd(&["PING", "a", "b"]).await;
    c.cmd(&["COMMAND", "DOCS"]).await;
    c.cmd(&["FLUSHALL"]).await;
    c.cmd(&["SELECT"]).await;
    c.cmd(&["SELECT", "16"]).await;
    c.cmd(&["SELECT", "01"]).await;
    c.send_raw(b"\r\n").await; // blank inline line: ignored, no reply
    assert_eq!(c.cmd(&["SELECT", "1"]).await, Frame::ok());
}

// ---------------------------------------------------------------------------
// More edge cases
// ---------------------------------------------------------------------------

#[tokio::test]
async fn everything_works_after_another_client_sends_garbage() {
    let addr = start_server().await;
    let mut before = Client::connect(addr).await;
    assert_eq!(before.cmd(&["SET", "s", "kept"]).await, Frame::ok());
    assert_eq!(before.cmd(&["RPUSH", "l", "a", "b"]).await, int(2));

    let mut bad = Client::connect(addr).await;
    bad.send_raw(b"*2\r\n$3\r\nGET\r\n:oops\r\n").await;
    assert_err(&bad.read_frame().await, "ERR Protocol error");
    assert!(bad.is_closed_by_server().await);

    let mut c = Client::connect(addr).await;
    assert_eq!(c.cmd(&["PING"]).await, pong());
    assert_eq!(
        c.cmd(&["GET", "s"]).await,
        Frame::bulk("kept"),
        "data written before the garbage is still there"
    );
    assert_eq!(c.cmd(&["EXISTS", "s", "l"]).await, int(2));
    assert_eq!(c.cmd(&["SET", "t", "new"]).await, Frame::ok());
    assert_eq!(c.cmd(&["LPUSH", "l", "z"]).await, int(3));
    assert_eq!(c.cmd(&["RPUSH", "l", "c"]).await, int(4));
    assert_eq!(c.cmd(&["BLPOP", "l", "0"]).await, kv(b"l", b"z"));
    assert_eq!(c.cmd(&["BRPOP", "l", "0"]).await, kv(b"l", b"c"));
    let mut d = Client::connect(addr).await;
    assert_eq!(d.cmd(&["SELECT", "3"]).await, Frame::ok());
}

#[tokio::test]
async fn unknown_commands_do_not_close_anything() {
    let addr = start_server().await;
    let mut c = Client::connect(addr).await;
    c.cmd(&["SET", "k", "v"]).await;
    let cases: &[(&[&str], &str)] = &[
        (&["FLUSHALL"], "ERR unknown command 'FLUSHALL'"),
        (
            &["DEL", "k"],
            "ERR unknown command 'DEL', with args beginning with: 'k' ",
        ),
        (
            &["LRANGE", "q", "0", "-1"],
            "ERR unknown command 'LRANGE', with args beginning with: 'q' '0' '-1' ",
        ),
        (
            &["LPOP", "q"],
            "ERR unknown command 'LPOP', with args beginning with: 'q' ",
        ),
    ];
    for (args, expected) in cases {
        assert_eq!(c.cmd(args).await, Frame::error(*expected));
        assert_eq!(
            c.cmd(&["PING"]).await,
            pong(),
            "connection still works after {args:?}"
        );
    }
    assert_eq!(
        c.cmd(&["GET", "k"]).await,
        Frame::bulk("v"),
        "DEL did nothing"
    );
}

#[tokio::test]
async fn five_keys_ok_six_keys_rejected() {
    let addr = start_server().await;
    let mut c = Client::connect(addr).await;
    for (cmd, name) in [("BLPOP", "blpop"), ("BRPOP", "brpop")] {
        assert_eq!(
            c.cmd(&[cmd, "a", "b", "c", "d", "e", "0.01"]).await,
            Frame::NullArray
        );
        assert_eq!(
            c.cmd(&[cmd, "a", "b", "c", "d", "e", "f", "0.01"]).await,
            Frame::error(format!(
                "ERR too many keys for '{name}' command (at most 5)"
            ))
        );
        c.cmd(&["RPUSH", "e", "x"]).await;
        assert_eq!(
            c.cmd(&[cmd, "a", "b", "c", "d", "e", "0"]).await,
            kv(b"e", b"x")
        );
    }
}

#[tokio::test]
async fn same_key_five_times_registers_and_is_served_once() {
    let (addr, store) = start_server_with_store().await;
    let mut a = Client::connect(addr).await;
    a.send(&["BLPOP", "q", "q", "q", "q", "q", "0"]).await;
    wait_blocked(&store, 0, 1).await;
    store.lock(0).check_invariants();

    let mut b = Client::connect(addr).await;
    assert_eq!(b.cmd(&["RPUSH", "q", "a", "b"]).await, int(2));
    assert_eq!(a.read_frame().await, kv(b"q", b"a"));
    assert_eq!(store.lock(0).blocked_count(), 0);
    assert_eq!(
        b.cmd(&["BLPOP", "q", "0"]).await,
        kv(b"q", b"b"),
        "served once: b is still there"
    );
    store.check_invariants();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn blocked_in_every_database_at_once() {
    let (addr, store) = start_server_with_store().await;
    let mut waiters = Vec::new();
    for db in 0..16 {
        let mut c = Client::connect(addr).await;
        if db > 0 {
            assert_eq!(c.cmd(&["SELECT", &db.to_string()]).await, Frame::ok());
        }
        c.send(&["BLPOP", "q", "0"]).await;
        wait_blocked(&store, db, 1).await;
        waiters.push(c);
    }
    assert_eq!(store.total_blocked(), 16);

    for (db, waiter) in waiters.iter_mut().enumerate() {
        let mut pusher = Client::connect(addr).await;
        if db > 0 {
            pusher.cmd(&["SELECT", &db.to_string()]).await;
        }
        let value = format!("for-db-{db}");
        assert_eq!(pusher.cmd(&["RPUSH", "q", &value]).await, int(1));
        assert_eq!(waiter.read_frame().await, kv(b"q", value.as_bytes()));
        assert_eq!(
            store.total_blocked(),
            15 - db,
            "only db {db}'s client was served"
        );
    }
    store.check_invariants();
}
