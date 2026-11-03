//! Differential test: run the same single-client command scripts against a
//! real Redis and against micro-redis, and compare the replies byte for byte.
//!
//! Ignored by default, so `cargo test` never needs Redis. To run it, start a
//! throwaway Redis (it will be FLUSHALLed!) and point the test at its port:
//!
//! ```sh
//! redis-server --port 6399 --save '' --appendonly no
//! REDIS_URL_PORT=6399 cargo test --test differential -- --ignored
//! ```
//!
//! The scripts avoid the documented "Differences from real Redis" (more than
//! 5 BLPOP keys, hex/inf timeouts, SELECT after the start of a session,
//! quoted inline commands).

mod common;

use std::net::SocketAddr;

use common::{Client, start_server};

type Script = &'static [&'static [&'static str]];

const SCRIPTS: &[(&str, Script)] = &[
    (
        "strings",
        &[
            &["GET", "missing"],
            &["SET", "k", "v"],
            &["GET", "k"],
            &["SET", "k", ""],
            &["GET", "k"],
            &["SET", "", "empty key"],
            &["GET", ""],
            &["SET", "Kk", "vv"],
            &["GET", "kk"],
            &["gEt", "Kk"],
        ],
    ),
    (
        "argument errors",
        &[
            &["SET", "k"],
            &["SET"],
            &["SET", "k", "v", "extra"],
            &["GET"],
            &["GET", "a", "b"],
            &["EXISTS"],
            &["RPUSH", "L"],
            &["LPUSH"],
            &["BLPOP", "a"],
            &["BRPOP"],
            &["PING", "a", "b"],
            &["SELECT"],
        ],
    ),
    (
        "exists",
        &[
            &["EXISTS", "k"],
            &["SET", "k", "v"],
            &["RPUSH", "l", "x"],
            &["EXISTS", "k"],
            &["EXISTS", "k", "k", "missing"],
            &["EXISTS", "k", "l", "nope", "l"],
        ],
    ),
    (
        "pushes and order",
        &[
            &["RPUSH", "L", "a", "b", "c"],
            &["LPUSH", "L", "x", "y"],
            &["BLPOP", "L", "0"],
            &["BLPOP", "L", "0"],
            &["BRPOP", "L", "0"],
            &["BLPOP", "L", "0"],
            &["BLPOP", "L", "0"],
            &["EXISTS", "L"],
            &["LPUSH", "new", "1"],
        ],
    ),
    (
        "wrongtype",
        &[
            &["RPUSH", "L", "a"],
            &["GET", "L"],
            &["SET", "k", "v"],
            &["RPUSH", "k", "z"],
            &["LPUSH", "k", "z"],
            &["GET", "k"],
            &["BLPOP", "k", "1"],
            &["BRPOP", "k", "1"],
            &["SET", "L", "str"],
            &["GET", "L"],
        ],
    ),
    (
        "blocking pops that return at once",
        &[
            &["RPUSH", "a", "1", "2", "3"],
            &["BLPOP", "a", "0"],
            &["BRPOP", "a", "0"],
            &["BLPOP", "missing", "a", "0"],
            &["EXISTS", "a"],
            &["RPUSH", "b", "x"],
            &["BLPOP", "b", "b", "0.05"],
            &["BLPOP", "b", "b", "0.05"],
            &["SET", "s", "str"],
            &["RPUSH", "b", "x"],
            &["BLPOP", "s", "b", "1"],
            &["BLPOP", "b", "s", "0.05"],
            &["BLPOP", "k1", "k2", "k3", "k4", "k5", "0.05"],
        ],
    ),
    (
        "timeouts",
        &[
            &["BLPOP", "missing", "0.05"],
            &["BRPOP", "missing", "0.05"],
            &["BLPOP", "missing", "1e-1"],
            &["BLPOP", "missing", ".05"],
            &["BLPOP", "a", "-1"],
            &["BLPOP", "a", "abc"],
            &["BLPOP", "a", "nan"],
            &["BLPOP", "a", " 1"],
            &["BLPOP", "a", "1e3x"],
            &["RPUSH", "a", "x"],
            &["BLPOP", "a", "abc"],
            &["EXISTS", "a"],
        ],
    ),
    (
        "select first",
        &[&["SELECT", "3"], &["SET", "k", "in three"], &["GET", "k"]],
    ),
    (
        "select out of range",
        &[
            &["SELECT", "16"],
            &["SELECT", "-1"],
            &["SELECT", "one"],
            &["SELECT", "01"],
        ],
    ),
    (
        "ping and unknown commands",
        &[
            &["PING"],
            &["PING", "hello world"],
            &["PING", ""],
            &["FOO", "a", "b"],
            &["foo"],
            &["PING"],
        ],
    ),
    (
        "binary",
        &[
            &["SET", "a\0b", "\r\n\0"],
            &["GET", "a\0b"],
            &["GET", "a"],
            &["RPUSH", "\0", "", "\r\n"],
            &["BLPOP", "\0", "0"],
            &["BRPOP", "\0", "0"],
        ],
    ),
];

async fn run_script(addr: SocketAddr, script: Script) -> Vec<Vec<u8>> {
    let mut c = Client::connect(addr).await;
    let mut replies = Vec::new();
    for args in script {
        replies.push(c.cmd_raw(args).await);
    }
    replies
}

fn show(bytes: &[u8]) -> String {
    String::from_utf8_lossy(bytes)
        .replace('\r', "\\r")
        .replace('\n', "\\n")
}

#[tokio::test]
#[ignore = "needs a real Redis: set REDIS_URL_PORT (see the file header)"]
async fn same_replies_as_real_redis() {
    let Some(port) = std::env::var("REDIS_URL_PORT")
        .ok()
        .and_then(|p| p.parse::<u16>().ok())
    else {
        eprintln!("REDIS_URL_PORT not set; skipping");
        return;
    };
    let redis: SocketAddr = ([127, 0, 0, 1], port).into();

    let mut mismatches = Vec::new();
    for (name, script) in SCRIPTS {
        let mut admin = Client::connect(redis).await;
        assert_eq!(
            admin.cmd_raw(&["FLUSHALL"]).await,
            b"+OK\r\n",
            "FLUSHALL on the real Redis"
        );
        let expected = run_script(redis, script).await;
        let ours = run_script(start_server().await, script).await;
        for ((args, want), got) in script.iter().zip(&expected).zip(&ours) {
            if want != got {
                mismatches.push(format!(
                    "[{name}] {args:?}\n    redis:       {}\n    micro-redis: {}",
                    show(want),
                    show(got)
                ));
            }
        }
    }
    let total: usize = SCRIPTS.iter().map(|(_, s)| s.len()).sum();
    eprintln!("compared {total} replies, {} differ", mismatches.len());
    assert!(
        mismatches.is_empty(),
        "replies differ from real Redis:\n{}",
        mismatches.join("\n")
    );
}
