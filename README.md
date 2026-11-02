# micro-redis

A small Redis-compatible server written in Rust on top of tokio. It speaks
RESP2, so `redis-cli` and normal Redis client libraries can talk to it.

**Status (Day 1):** networking, RESP2, `PING`, and `SELECT` are done.
`GET`, `SET`, `EXISTS`, `LPUSH`, `RPUSH` (Day 2) and `BLPOP`, `BRPOP` (Day 3)
are next.

## Quick start

You need a Rust toolchain (1.85 or newer, for edition 2024) and, to try it by
hand, `redis-cli` (it ships with Redis: `brew install redis`,
`sudo apt install redis-tools`).

1. Build and start the server (default port 6379):

   ```sh
   cargo run --release
   # micro-redis listening on 127.0.0.1:6379
   ```

   If a real Redis already uses 6379, pick another port:

   ```sh
   cargo run --release -- --port 6380
   ```

2. In another terminal, talk to it:

   ```sh
   redis-cli -p 6380 ping            # PONG
   redis-cli -p 6380 ping "hi there" # "hi there"
   redis-cli -p 6380 -n 3 ping       # selects DB 3 first, then PONG
   redis-cli -p 6380                 # interactive prompt
   ```

   It also accepts plain-text (inline) commands, which is handy for seeing
   raw RESP:

   ```sh
   printf 'PING\r\n' | nc 127.0.0.1 6380   # +PONG
   ```

3. Stop the server with `Ctrl-C`.

### Command-line flags

| Flag | Default | Meaning |
|---|---|---|
| `-p`, `--port PORT` | `6379` | TCP port to listen on (`0` = any free port) |
| `-b`, `--bind ADDR` | `127.0.0.1` | IP address to listen on (`0.0.0.0` for all interfaces) |
| `-h`, `--help` | | Print usage |

## Running the tests

```sh
cargo test
```

* **Unit tests** (in `src/`): the RESP2 parser and encoder (every prefix of a
  valid message counts as incomplete, binary safety, malformed input,
  size limits), the session rules for `PING` and `SELECT`, and the CLI.
* **Integration tests** (in `tests/`): each test starts a real server on a
  random port and talks to it over TCP. They cover replies, inline commands,
  commands split across many TCP writes, protocol errors, the `SELECT` rule,
  100 concurrent clients, and clients that hang up mid-command.

## Supported commands

| Command | Notes |
|---|---|
| `PING [message]` | As in Redis. Exempt from linearizability. |
| `SELECT index` | Databases 0 to 15, default 0. Only at the start of a session (see below). |

### Our SELECT rule

The assignment says `SELECT` may only be called at the start of a session.
We define "the start" as: **before the client has run any database
command** (`GET`, `SET`, `EXISTS`, `LPUSH`, `RPUSH`, `BLPOP`, `BRPOP`) and
before any successful `SELECT`.

* `PING`, unknown commands, and failed `SELECT`s (bad index, wrong arity)
  do not end the start of the session. None of them read or write a
  database, so allowing `SELECT` afterwards cannot affect any other client's
  history. This also keeps interactive `redis-cli` working, since it sends
  `COMMAND DOCS` when it connects.
* A second `SELECT` after a successful one is rejected with
  `ERR SELECT is only allowed at the start of a session, ...`.
* Errors use Redis' wording where Redis has one:
  `ERR DB index is out of range`, `ERR value is not an integer or out of range`.

As a result, every database command a client runs uses one fixed database for
the whole connection.

## Design

### Layout

```
src/main.rs     parse flags, build the multi-threaded tokio runtime, bind, serve
src/lib.rs      serve(): accept loop, one tokio task per client
                handle_connection(): read bytes -> parse -> Session::handle -> write reply
src/resp.rs     RESP2 parser and encoder (pure std, no I/O)
src/session.rs  per-connection state (selected DB, SELECT window) and dispatch
src/cli.rs      command-line flags
tests/          integration tests over real TCP
```

Protocol handling and command logic never do I/O, so they are tested
directly. The tokio code only moves bytes.

### Concurrency

The runtime is tokio's multi-threaded scheduler (one worker per core). Each
connection is its own task, so clients are served in parallel and a slow or
blocked client never holds up the others.

### Wire protocol

* Requests are RESP2 arrays of bulk strings (what clients send) or inline
  commands (space-separated text ending in a newline).
* A request may arrive across any number of TCP reads. The connection buffers
  bytes until a whole command has arrived.
* Malformed input gets `-ERR Protocol error: ...` and then the connection is
  closed, as Redis does, because the server can no longer find where the
  next command starts.
* Sizes are bounded (512 MB per bulk string, 1M arguments, 64 KB per header
  or inline line), and we never allocate based on a length the client claims
  before the bytes arrive.

### Linearizability

*To be written on Days 2 and 3.* The plan:

* Each database is a `HashMap` behind its own `std::sync::Mutex`. Every
  command runs in one critical section on its database's lock, and that
  moment is its linearization point. The lock is never held across an
  `.await`.
* The 16 databases share no keys. Linearizability is local (compositional),
  so if each database is linearizable, the whole server is.
* `BLPOP`/`BRPOP` register a waiter under the lock when every list is
  empty. `LPUSH`/`RPUSH` hand elements to waiters, oldest first, inside the
  same critical section as the push. A timeout re-checks under the lock, so a
  value is never both delivered and dropped.
