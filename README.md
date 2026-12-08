# micro-redis

A small, in-memory Redis-compatible server built with Rust and Tokio.
micro-redis speaks RESP2, provides 16 independent databases, and makes every
database command **linearizable**, including the blocking pops `BLPOP` and
`BRPOP`. One Tokio task serves each client on a multi-threaded runtime;
each database sits behind its own lock.

micro-redis implements a focused Redis subset, not a production Redis replacement.

## Prerequisites and build

- Rust **1.85 or newer** and Cargo (the crate uses edition 2024). Tokio is the
  only dependency.
- `redis-cli` for the examples below (`brew install redis` on macOS,
  `sudo apt install redis-tools` on Ubuntu). No Redis server is needed to run
  micro-redis.

From the repository root:

```sh
cargo build --release --locked
```

The first build downloads and compiles Tokio, which can take a minute.

## Run and connect

Start the server in one terminal:

```sh
./target/release/micro-redis --port 6380
```

It prints `micro-redis listening on 127.0.0.1:6380`. The examples use port
**6380** so they don't clash with a real Redis on its default port.

micro-redis binds to **127.0.0.1** by default. Omitting `--port` uses **6379**;
`--port 0` selects an available port and prints the actual address.

| Flag | Default | Meaning |
| --- | --- | --- |
| `-p`, `--port PORT` | `6379` | TCP port to listen on |
| `-b`, `--bind ADDR` | `127.0.0.1` | IPv4 or IPv6 address to listen on |
| `-h`, `--help` | | Print usage and exit |

Values may be given as a separate argument or as `--port=6380`. If a flag is
repeated, the last value wins. Invalid arguments exit with status **2**; a bind
failure exits with status **1** without falling back to another address or port.

In another terminal:

```sh
redis-cli -p 6380 PING                 # PONG
redis-cli -p 6380 SET greeting hello   # OK
redis-cli -p 6380 GET greeting         # "hello"
redis-cli -p 6380 -n 15 GET greeting   # (nil): separate database
redis-cli -p 6380 RPUSH q a b          # (integer) 2
redis-cli -p 6380 GET q                # (error) WRONGTYPE ...
```

To try blocking operations, run this in the client terminal:

```sh
redis-cli -p 6380 BLPOP queue 30
```

Before its 30-second timeout, push from a third terminal:

```sh
redis-cli -p 6380 RPUSH queue first second
```

The waiting client receives `queue` and `first`; `second` remains in the list.
Other connections keep working while a client waits. With nothing pushed,
`BLPOP nothing 1.5` returns `(nil)` after about 1.5 seconds.

Stop micro-redis with **Ctrl-C**. All data is lost when the server stops;
restarting creates empty databases.

### Network access

- **No authentication, authorization, or TLS:** anyone who can connect can read
  and modify any database. Traffic is plaintext. Never expose micro-redis to
  the Internet.
- To accept clients from other machines, bind a specific LAN address
  (`--bind 192.168.1.10`) or all interfaces (`--bind 0.0.0.0`, or `--bind ::`
  for IPv6), and restrict the port with a firewall to trusted clients only.
- `--bind` takes one literal IP address, not a hostname or `IP:port`.

## Implemented command and transport contracts

| Area | Supported commands |
| --- | --- |
| Connection | `PING [message]`, `SELECT index` |
| Strings and keys | `GET key`, `SET key value`, `EXISTS key [key ...]` |
| Lists | `LPUSH key value [value ...]`, `RPUSH key value [value ...]` |
| Blocking lists | `BLPOP key [key ...] timeout`, `BRPOP key [key ...] timeout` |

These 9 commands follow the [Redis command reference](https://redis.io/docs/latest/commands/)
and use Redis' exact error wording, with these project-specific restrictions:

<a id="the-select-rule"></a>

- **SELECT:** only at the start of a session, meaning before the client's first
  database command (`GET`, `SET`, `EXISTS`, `LPUSH`, `RPUSH`, `BLPOP`, `BRPOP`,
  even a failed one) or first successful `SELECT`. `PING`, unknown commands and
  failed `SELECT`s do not end the start, which keeps interactive `redis-cli`
  working. Later, `SELECT` fails with `ERR SELECT is only allowed at the start of
  a session, before any other database command`. Databases are **0–15**; the
  default is **0**. The index must be a plain decimal integer (`01`, `+1`, `-0`
  are rejected).
- **SET:** only `SET key value`; extra arguments give `ERR syntax error`.
- **BLPOP / BRPOP:** **1–5 keys**, checked left to right; a sixth gives
  `ERR too many keys for 'blpop' command (at most 5)`. The timeout is a
  floating-point number of seconds (`1`, `0.5`, `.05`, `1e-1`); **0** waits
  forever. Negative timeouts give `ERR timeout is negative`; `inf`, `nan`, hex
  and out-of-range values give `ERR timeout is not a float or out of range`.
  Timeouts use Tokio timers, so they are precise to about a millisecond rather
  than Redis' ~100 ms granularity.
- When several clients wait on one key, the one that blocked **first is served
  first**. One push can serve several waiters: if A and then B run
  `BLPOP q 0` and C runs `RPUSH q a b c`, C gets `3`, A gets `a`, B gets `b`,
  and `q` keeps `c`.

Requests may be RESP2 arrays of bulk strings or inline (plain-text) commands;
inline commands are split on whitespace and do not support quotes. Keys and
values are binary-safe and case-sensitive; command names are not. A request may
arrive split across any number of TCP reads. Malformed input gets
`-ERR Protocol error: ...` and the connection is closed, as in Redis.

Unsupported commands (`DEL`, `LRANGE`, `FLUSHALL`, ...) return
`ERR unknown command` and the connection keeps working. Pipelining, RESP3,
authentication/TLS, pub/sub, transactions, scripting, expiration, persistence,
replication and Redis Cluster are not supported. As in Redis, clients blocked on
a key that `SET` overwrites with a string are not woken; they time out.

## Linearizability and failure contract

Every command except `PING` appears to take effect atomically at a single
instant between the server receiving it and sending the reply, and the replies
match running the commands one at a time in that order.

- **One lock per database, one critical section per command.** Each of the 16
  databases is a `Db` behind its own `std::sync::Mutex`. A command locks its
  database once, does all its reads and writes, builds its reply, and unlocks;
  that critical section is its linearization point. `EXISTS` on several keys is
  one atomic snapshot, and a variadic push is never seen half-done. A failing
  command changes nothing.
- **No lock across `.await`.** Command logic (`src/session.rs`, `src/db.rs`) is
  synchronous Rust, so a task can never be suspended while holding a lock.
- **Locality.** A session is pinned to one database for its whole life (that is
  what the [SELECT rule](#the-select-rule) buys), and databases share no keys.
  Linearizability is compositional, so 16 independently linearizable databases
  make a linearizable server, and clients on different databases never wait for
  each other.
- **Blocking pops.** Waiters are kept inside their database, under the same
  mutex as the data. A client registers only after checking, under the lock,
  that **all** its keys are empty, so no push can slip in between and there is
  no lost wakeup. Every push hands elements to waiters, oldest first, **inside
  its own critical section**. This keeps the invariant: *no client waits on a
  key that holds a non-empty list*. A served waiter linearizes right after the
  push in that critical section, which is why `RPUSH` replies with the length
  after pushing and before the handoffs.
- **Waiting holds no lock.** A blocked client waits in `Blocked::wait`
  (`src/lib.rs`) on a one-shot channel, its timer, and its socket.
- **Timeout vs. push.** When the timer fires, the client takes the lock and
  cancels its registration. If it was still registered, it replies nil, which is
  correct there by the invariant. If a push already served it, the element is
  already in its channel and it returns that instead. An element is never lost
  or delivered twice.
- **Disconnects.** A client that hangs up while blocked unregisters under the
  lock. If a push served it just before, the element goes with it and is not put
  back, since others may already have seen the list without it (Redis does the
  same).

`Cargo.toml` sets `panic = "abort"`: a panic stops the whole process rather
than letting other tasks continue on half-updated state. Client input must
therefore never cause a panic. Non-test code is audited with clippy's
`unwrap_used`, `expect_used`, `indexing_slicing`, `arithmetic_side_effects` and
cast lints, and lengths from clients use checked arithmetic. There is no crash
recovery.

## Operational limits

- 512 MB per bulk string, 1,048,576 arguments per request, and 64 KB per header
  or inline line. Nothing is allocated from a length the client merely claims;
  memory grows only with bytes actually received.
- No connection limit and no global memory bound.
- On an Apple M4 laptop, `redis-benchmark -t ping,set,get,lpush,rpush -n 200000 -c 50 -q`
  measured about 190,000–243,000 requests per second, against about
  229,000–233,000 for Redis 8.10.3 on the same machine.

## Verification

```sh
cargo clippy --all-targets --locked -- -D warnings
cargo test --locked
```

This runs **59 unit tests and 102 integration tests** in about 15 seconds,
with no external Redis. Each integration test starts its own server on a random
port. Tests that need hundreds of connections raise the process's open-file
limit themselves.

| Tests | What they cover |
| --- | --- |
| unit tests in `src/` (59) | RESP2 parsing and encoding, strict integers, timeout parsing, the SELECT rule, every database operation, waiter invariants after every operation, and the exact timeout-vs-push interleaving |
| `tests/protocol.rs` (15) | Inline commands, split reads, protocol errors, 100 concurrent clients |
| `tests/commands.rs` (16) | Command replies, `WRONGTYPE`, database isolation, atomic pushes |
| `tests/blocking.rs` (24) | FIFO order, multiple keys, timeouts, the timeout-vs-push race, disconnects |
| `tests/edge_cases.rs` (20) | Empty and binary data, 5 MB values, 10,000 arguments, timeout formats, the SELECT window |
| `tests/robustness.rs` (7) | Random garbage, mutated commands, false sizes, slow clients, disconnect storms |
| `tests/stress.rs` (4) | Exactly-once delivery under heavy concurrency, in one database and all 16 |
| `tests/linearizability.rs` (16) | Automatic checking of 300 random concurrent histories, and checker self-tests |
| `tests/differential.rs` (1, ignored) | Byte-for-byte comparison with a real Redis |

**Automatic linearizability checking.** `tests/linearizability.rs` records
concurrent histories of `GET`, `SET`, `EXISTS`, `LPUSH`, `RPUSH`, `BLPOP` and
`BRPOP` from a live server. `tests/lincheck/` checks them with the Wing & Gong
algorithm and Lowe's memoization (as in Porcupine and Knossos), one key at a
time by locality. The checker must also reject hand-made broken histories:
stale reads, double delivery, lost elements, wrong push lengths, and pops from
the wrong end.

**Other evidence.** 3,200 concurrent `RPUSH` lengths form an exact permutation
of 1..3200, and every pushed value is popped exactly once or left in the list.
Deliberately broken servers (a timed-out `BLPOP` skipping its recheck, a push
reporting its length after the handoff) fail the race tests, the stress tests
and the checker.

Randomized tests print their seed; replay one with
`TEST_SEED=1234 cargo test --test stress mixed_workload_one_database`.
`./scripts/stress.sh [N]` runs the whole suite N times (default 20) and stops at
the first failure.

To compare with a real Redis, start a disposable one (the test runs `FLUSHALL`):

```sh
redis-server --port 6399 --save '' --appendonly no
REDIS_URL_PORT=6399 cargo test --test differential -- --ignored
```

Against Redis 8.10.3, all 91 replies are identical. macOS on Apple silicon is the
verified platform.
