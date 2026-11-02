# micro-redis

A small Redis-compatible server written in Rust on top of tokio. It speaks
RESP2, so `redis-cli` and normal Redis client libraries can talk to it.

**Status (Day 2):** networking, RESP2, `PING`, `SELECT`, the 16 databases
and `GET`, `SET`, `EXISTS`, `LPUSH`, `RPUSH` are done. `BLPOP` and `BRPOP`
come on Day 3.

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

2. In another terminal, open an interactive session and try some commands
   (type the part after the `>` prompt):

   ```text
   $ redis-cli -p 6380
   127.0.0.1:6380> PING
   PONG
   127.0.0.1:6380> SET name Ann
   OK
   127.0.0.1:6380> GET name
   "Ann"
   127.0.0.1:6380> GET nobody
   (nil)
   127.0.0.1:6380> RPUSH q a b
   (integer) 2
   127.0.0.1:6380> LPUSH q z
   (integer) 3
   127.0.0.1:6380> EXISTS name q nope
   (integer) 2
   127.0.0.1:6380> GET q
   (error) WRONGTYPE Operation against a key holding the wrong kind of value
   127.0.0.1:6380> exit
   ```

   Databases are separate. `-n 3` makes `redis-cli` send `SELECT 3` first,
   so this prints `(nil)` because `name` lives in database 0:

   ```sh
   redis-cli -p 6380 -n 3 get name
   ```

   It also accepts plain-text (inline) commands, which is handy for seeing
   raw RESP. This prints `+PONG`:

   ```sh
   printf 'PING\r\n' | nc 127.0.0.1 6380
   ```

3. Stop the server with `Ctrl-C`. All data is kept in memory only, so it is
   gone after a restart.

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
  size limits), the session rules for `PING` and `SELECT`, the database
  operations with no networking (including list order after `LPUSH`/`RPUSH`,
  which no supported command can read over the wire yet), and the CLI.
* **Integration tests** (in `tests/`): each test starts a real server on a
  random port and talks to it over TCP.
  * `day1_protocol.rs`: replies, inline commands, commands split across many
    TCP writes, protocol errors, the `SELECT` rule, 100 concurrent clients,
    and clients that hang up mid-command.
  * `day2_commands.rs`: every reply of `GET`/`SET`/`EXISTS`/`LPUSH`/`RPUSH`
    checked against real Redis 7.0, `WRONGTYPE`, database isolation, the
    `SELECT` window, and concurrency tests (see
    [Linearizability](#linearizability)).

## Supported commands

| Command | Notes |
|---|---|
| `PING [message]` | As in Redis. Exempt from linearizability. |
| `SELECT index` | Databases 0 to 15, default 0. Only at the start of a session (see below). |
| `GET key` | The string value, or nil if the key is missing. `WRONGTYPE` if it holds a list. |
| `SET key value` | Always `OK`. Replaces a key of any type. No options: extra arguments give `ERR syntax error`. |
| `EXISTS key [key ...]` | How many of the keys exist (any type). Duplicates are counted: `EXISTS k k` is 2. |
| `LPUSH key value [value ...]` | Pushes each value onto the head in turn (`LPUSH k a b` gives `b a`). Returns the new length. `WRONGTYPE` (and nothing pushed) if the key holds a string. |
| `RPUSH key value [value ...]` | Same, at the tail. |

Keys and values are binary-safe, and keys are case-sensitive. Command names
are not. Error messages use Redis' exact wording.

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
* A database command ends the start of the session even if it fails on its
  arguments (for example `GET` with no key).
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
src/db.rs       the 16 databases, one mutex each, and GET/SET/EXISTS/PUSH logic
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

Linearizability means: every command appears to take effect at a single
instant somewhere between the moment the server receives it and the moment
it sends the reply, and the results are the same as if the commands had run
one at a time in the order of those instants. In particular, once a client
gets `OK` for a `SET`, every command that starts afterwards, from any client,
sees that value (or a newer one).

**One lock per database.** Each of the 16 databases is a `HashMap` behind its
own `std::sync::Mutex` (`Store` in `src/db.rs`).

**One critical section per command.** A command locks its database exactly
once, does all of its reading and writing, builds its reply, and unlocks.
Nothing else can touch that database in the meantime, so the command is
atomic. Its **linearization point** is the moment it holds the lock. That
moment falls inside the request/response window: the lock is taken only
after the whole request has been read, and the reply is written to the
socket only after the lock is released. Since the mutex orders all commands
on a database one after another, each command sees exactly the effects of
the commands ordered before it.

* `EXISTS k1 k2 k3` reads all of its keys under that one lock, so it is a
  single atomic snapshot and never mixes states from before and after
  another client's write.
* `LPUSH`/`RPUSH` with several values pushes all of them in one critical
  section. No other client can see a list with only some of them.
* A command that fails (`WRONGTYPE`, wrong arity) changes nothing.

**The lock is never held across `.await`.** The command code
(`Session::handle` and `src/db.rs`) is plain synchronous Rust with no `async`
at all, so it is impossible to `.await` while holding the guard. This is why
we use `std::sync::Mutex` and not `tokio::sync::Mutex`: the critical section
is a few microseconds of in-memory work, and a task can never park while
other tasks wait on its lock.

**Locality.** The databases share no keys, and every command touches exactly
one database, because a session is pinned to one database for its whole life
(see [Our SELECT rule](#our-select-rule)). Linearizability is *local*
(compositional): if the history of each database is linearizable, so is the
history of the whole server. That lets us use 16 independent locks instead of
one global lock. The result is just as correct, and clients on different
databases never wait for each other.

**Crashes.** A panic in the middle of a command could leave a database
half-updated. The spec says a crashed service stops and gives up, so
`Cargo.toml` sets `panic = "abort"`. Any panic ends the whole process, and no
other task can carry on with broken state. The code also never calls
`unwrap()` on anything that comes from a client.

**How the tests check it** (`tests/day2_commands.rs`):

* *Concurrent pushes.* 20 clients each `RPUSH` 100 times onto one list. The
  2000 lengths they get back are exactly 1, 2, ..., 2000, each exactly once.
  A lost update or two pushes overlapping would produce a duplicate or a gap.
  A final `RPUSH` returns 2001.
* *Concurrent SET/GET.* 10 writers and 10 readers share one key. Every `GET`
  returns nil (only before the first write) or a value some writer really
  wrote. It never returns a torn or unknown value, and never goes back to
  nil once a value has been seen.
* *Real-time order.* Client A's `SET` returns `OK`, and only then does
  client B `GET`. B always sees A's value.
* *Parallel databases.* One client per database pushes 100 items to the same
  key name. Each database ends with exactly 100.

**Blocking commands (`BLPOP`/`BRPOP`): coming on Day 3.** The plan: a
blocked client registers as a waiter under the database lock. `LPUSH`/`RPUSH`
hand elements to the oldest waiters inside the same critical section as the
push. A timeout re-checks under the lock, so an element is never both
delivered and lost.
