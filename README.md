# micro-redis

A small Redis-compatible server written in Rust on top of tokio. It speaks
RESP2, so `redis-cli` and normal Redis client libraries can talk to it.

**Status (Day 3):** every command in the assignment works: `PING`,
`SELECT`, `GET`, `SET`, `EXISTS`, `LPUSH`, `RPUSH`, `BLPOP` and `BRPOP`, on
16 databases.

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

   **Blocking pop demo** (two more terminals). In terminal 2, start a
   consumer. It waits, because `jobs` is empty:

   ```sh
   redis-cli -p 6380 blpop jobs 0
   ```

   In terminal 3, push a job:

   ```sh
   redis-cli -p 6380 rpush jobs hello
   ```

   Terminal 3 prints `(integer) 1`, and terminal 2 immediately prints
   `1) "jobs"` and `2) "hello"`. With a timeout instead of `0`, the command
   gives up and prints `(nil)` after that many seconds:

   ```sh
   redis-cli -p 6380 blpop nothing 1.5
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

## Testing

```sh
cargo test
```

This runs everything except the comparison with a real Redis (below). It
takes about 15 seconds. Some tests open hundreds of connections at once; the
test helpers raise the test process's open-file limit (macOS starts it at
only 256), so no `ulimit` change is needed.

| Tests | What they prove |
|---|---|
| unit tests in `src/` | RESP2 parser and encoder, strict integers, session rules, timeout parsing, database logic with no network, the waiter bookkeeping invariants after every operation, and the exact timeout-vs-push interleaving |
| `tests/day1_protocol.rs` | the wire protocol (inline commands, commands split across TCP reads, protocol errors) and the `SELECT` rule |
| `tests/day2_commands.rs` | every string/list command reply, `WRONGTYPE`, database isolation, atomic pushes |
| `tests/day3_blocking.rs` | blocking semantics, FIFO order, which end is popped, timeouts, the timeout-vs-push race, disconnects while blocked |
| `tests/day4_edge.rs` | spec edge cases: strict integers, empty keys and elements, binary data, 5 MB values, 10,000 arguments, timeout formats, protocol limits, the `SELECT` window after every command |
| `tests/day4_robustness.rs` | random garbage, mutated commands, clients that lie about sizes, a slow client, disconnect storms: the server never crashes, never allocates what it is only promised, and leaks no waiters |
| `tests/day4_stress.rs` | exactly-once delivery of every pushed element under heavy concurrency, in one database and in all 16 at once |
| `tests/linearizability.rs` | automatic linearizability checking of 300 random concurrent histories (see below) |
| `tests/differential.rs` | byte-for-byte comparison with a real Redis (ignored unless a Redis is available, see below) |

Randomized tests print their seed. To replay a failure exactly:

```sh
TEST_SEED=1234 cargo test --test day4_stress mixed_workload_one_database
```

### Running it many times

Races are rare by nature, so the whole suite is meant to be run repeatedly.
This runs it 20 times and stops at the first failure:

```sh
scripts/stress.sh
```

(`scripts/stress.sh 100` runs it 100 times.)

### Automatic linearizability checking

`tests/linearizability.rs` records random concurrent histories from a real
server: 4 to 6 clients doing `GET`, `SET`, `EXISTS`, `LPUSH`, `RPUSH`,
`BLPOP` and `BRPOP` on 2 or 3 keys, each operation stamped with the moment it
was sent and the moment its reply arrived. At the end every key is read to
the end, so a lost element cannot hide. Then a checker
(`tests/lincheck/mod.rs`) searches for an order of the operations that
respects real time (an operation that finished before another started must
come first) and in which a simple one-at-a-time model of Redis gives
exactly the replies the server gave. That is the definition of
linearizable. The search is Wing & Gong's algorithm with Lowe's
memoization ("WGL", as used by Porcupine and Knossos). Each key is checked
on its own, which is valid because linearizability is local.

The checker is itself tested: it must reject hand-made histories that are
not linearizable (a stale read, an element delivered twice, a lost
element, wrong push lengths, a pop before the push started) and accept
tricky ones that are. We also deliberately broke the server twice, to check
that the checker notices: once by making a push report the list length
after the handoff, and once by making a timed-out `BLPOP` skip its re-check
under the lock. Both were caught.

### Comparing with a real Redis

`tests/differential.rs` runs the same command scripts against a real Redis
and against micro-redis and compares every reply byte for byte. It skips
the documented [differences](#differences-from-real-redis). It is ignored by
default, so `cargo test` never needs Redis. To run it, start a throwaway
Redis (the test runs `FLUSHALL` on it):

```sh
redis-server --port 6399 --save '' --appendonly no
```

and in another terminal:

```sh
REDIS_URL_PORT=6399 cargo test --test differential -- --ignored
```

Against Redis 8.10, all 91 replies are identical.

## Supported commands

| Command | Notes |
|---|---|
| `PING [message]` | As in Redis. Exempt from linearizability. |
| `SELECT index` | Databases 0 to 15, default 0. Only at the start of a session (see below). |
| `GET key` | The string value, or nil if the key is missing. `WRONGTYPE` if it holds a list. |
| `SET key value` | Always `OK`. Replaces a key of any type. No options: extra arguments give `ERR syntax error`. |
| `EXISTS key [key ...]` | How many of the keys exist (any type). Duplicates are counted: `EXISTS k k` is 2. |
| `LPUSH key value [value ...]` | Pushes each value onto the head in turn (`LPUSH k a b` gives `b a`). Returns the new length. `WRONGTYPE` (and nothing pushed) if the key holds a string. |
| `RPUSH key value [value ...]` | Same, at the tail. If clients are blocked on the key, they are served right away (see below). |
| `BLPOP key [key ...] timeout` | Pops the head of the first non-empty list, checking keys left to right, and replies `[key, element]`. If every key is empty, waits until another client pushes, then replies the same way. After `timeout` seconds (a double, e.g. `0.5`; `0` = wait forever), replies nil. At most 5 keys. `WRONGTYPE` if a string key comes before any non-empty list. |
| `BRPOP key [key ...] timeout` | Same, but pops the tail. |

Keys and values are binary-safe, and keys are case-sensitive. Command names
are not. Error messages use Redis' exact wording.

When several clients are blocked on the same key, the one that blocked first
is served first. A push of several values serves several waiters at once:
if A and then B run `BLPOP q 0` and C runs `RPUSH q a b c`, C gets `3`,
A gets `a`, B gets `b`, and `q` is left holding `c`.

### Differences from real Redis

The assignment's spec wins where it disagrees with Redis:

* **At most 5 keys per `BLPOP`/`BRPOP`.** More gives
  `ERR too many keys for 'blpop' command (at most 5)` (or `'brpop'`).
* **Timeout parsing.** The timeout must be a finite decimal number such as
  `1`, `0.5`, `.05` or `1e-1`. `inf`, `nan`, numbers too large to represent,
  and hex like `0x10` give `ERR timeout is not a float or out of range`.
  (Redis accepts hex, and says "is negative" for `inf`.) A negative number
  gives `ERR timeout is negative`. The timeout is checked before any key is
  looked at.
* **Precise timeouts.** Redis checks timeouts about every 100 ms, so a
  0.001 s timeout really takes about 100 ms there. We use tokio timers, so
  it takes about 1 ms.
* **`SELECT` only at the start of a session** (see [below](#our-select-rule)).
* **Inline commands don't support quotes.** Commands typed as plain text
  (for example with `nc`) are split on spaces only, so `SET "a b" c` does not
  set the key `a b`. Real Redis understands quotes there. `redis-cli` and
  client libraries always send the other (multibulk) format, which has no
  such limit.
* **Same as Redis, but surprising:** if a key that clients are blocked on is
  overwritten with a string by `SET`, they are not woken. They keep waiting
  and time out with nil. (With the supported commands a string key never
  becomes a list again, because there is no `DEL`.)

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
                Blocked::wait(): a blocked BLPOP waits here, holding no lock
src/resp.rs     RESP2 parser and encoder (pure std, no I/O)
src/session.rs  per-connection state (selected DB, SELECT window), dispatch,
                and argument checks (including BLPOP timeout parsing)
src/db.rs       the 16 databases, one mutex each: the data, the blocked
                clients, and all command logic (synchronous, no I/O)
src/cli.rs      command-line flags
tests/          integration tests over real TCP
```

Protocol handling and command logic never do I/O, so they are tested
directly. The tokio code only moves bytes and waits.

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

### Blocking commands (BLPOP / BRPOP)

This is the hard part. A blocked client waits for a long time, but it must
never hold a lock while waiting (or nobody else could push), and yet the
moment it actually takes an element must still be a single atomic step.

**Where blocked clients live.** Each database keeps, next to its data and
under the **same mutex**:

* `waiting_on`: for each key, a queue of the clients blocked on it, oldest
  first;
* `waiters`: for each blocked client, the keys it waits on, which end it
  pops from (left for `BLPOP`, right for `BRPOP`), and a one-shot channel
  for sending it the element.

**The invariant.** At the end of every critical section:

> No blocked client is waiting on a key that holds a non-empty list.

Two rules keep it true:

1. A client registers as a waiter only after checking, under the lock, that
   *all* its keys are empty. If any key has data, it pops right away instead.
2. Every `LPUSH`/`RPUSH`, **in the same critical section as the push**,
   hands elements to the waiters on that key, oldest first, until the list
   is empty or nobody is left waiting on it.

So an element never sits in a list while someone is blocked on that list.
The unit tests check this invariant after every operation.

**Step by step:**

1. `BLPOP q 0` locks the database. `q` is empty, so the client registers as
   a waiter. The lock is released, and the client's task waits on its
   one-shot channel, holding no lock.
2. `RPUSH q v` locks the database, appends `v` (length is now 1, which is
   its reply), then takes the oldest waiter on `q`, removes it from all the
   queues it was on, pops `v`, and sends it down the waiter's channel. Then
   it unlocks.
3. The waiting task wakes up and replies `["q", "v"]`.

**Where each command takes effect (its linearization point):**

* `BLPOP` that finds data right away: its own critical section, like any
  other command.
* `BLPOP` that blocks and is served: **inside the push's critical section**,
  right after the push. Registering changed no data, so nothing observable
  happened before that. The point lies between the BLPOP's request (it had
  already registered) and its reply (sent after the push unlocks), as
  required.
* `BLPOP` that times out: inside the critical section where it removes
  itself from the waiters (see the race below). By the invariant, at that
  moment none of its keys holds a list, so "nothing to pop, reply nil" is
  correct there.

Within one push's critical section the order is: the push, then the oldest
waiter, then the next oldest, and so on. That is why the push returns the
length *after* pushing but *before* handing anything off: in the
linearization, the push really does come before those pops.

```
t1  A: BLPOP q 0      q empty: A registers as waiter #1, lock released, A waits
t2  B: BLPOP q 0      q empty: B registers as waiter #2, lock released, B waits
t3  C: RPUSH q a b c  one critical section:
                        push a, b, c   (length 3, C's reply)
                        pop a -> send to #1 (A)
                        pop b -> send to #2 (B)
                        q = [c]
t4  C gets 3, A gets [q, a], B gets [q, b]

Linearization: RPUSH(C) < BLPOP(A) < BLPOP(B), all at t3.
```

**FIFO.** Each key's queue is in registration order, which is the order of
the critical sections. Pushes serve from the front, so the client that
blocked first is served first.

**The timeout-vs-push race.** A client's timer can fire at the same moment
another client pushes. If the timeout simply replied nil, a push that had
*just* handed this client an element (and removed it from the list) would
lose that element forever. So when the timer fires, the client takes the
lock and calls `cancel`:

* still registered: nobody served it, so it removes itself and replies nil;
* already gone: a push served it first. That push sent the element while
  holding the lock, so it is already in the channel, and the client replies
  with it instead of nil.

Whichever critical section runs first wins, and the other one sees what
happened. Elements are never lost and never delivered twice. The tests
check this both deterministically (by setting up the exact interleaving)
and by racing thousands of timeouts against pushes.

**Disconnects.** While blocked, the connection also watches its socket. If
the client hangs up, it calls `cancel` under the lock and stops waiting, so
later pushes don't send to a dead client. If a push served it just before
it hung up, the element went with the client: that BLPOP really did take
effect at the push, and the client just never read the reply. We don't put
the element back, because other clients may already have seen the list
without it. (Redis does the same.) If a client's task disappears without
cancelling, the push notices that the channel is closed, puts the element
back in the same critical section (so nobody ever saw it missing), and
serves the next waiter.

**No lock while waiting.** All waiting happens in `Blocked::wait` in
`src/lib.rs`, which holds no lock. The database code in `src/db.rs` is
fully synchronous, so it cannot `.await` while holding a lock. A blocked
client never slows down anyone else, not even on the same database.

**Locality still holds.** Waiters live inside their own database, and a push
in database 0 never serves a client blocked in database 1. So the 16
databases stay independent, and each one's history is linearizable on its
own.

### How the tests check it

`tests/day2_commands.rs`:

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

`tests/day3_blocking.rs` and `src/lib.rs`:

* *Timeout vs push, exactly once.* 300 rounds of 8 clients, each running
  `BLPOP race 0.01` while a partner pushes a unique value aimed right at
  the 10 ms deadline. Afterwards every value has been seen **exactly once**,
  either by a waiter or still in the list. We checked that this test fails
  if the timeout skips the re-check under the lock.
* *The exact race, deterministically.* A unit test in `src/lib.rs` lets a
  waiter's timer fire *and* a push serve it before the waiter runs again,
  100 times. The reply must be the element, never nil.
* *Producers and consumers.* 4 producers push 500 jobs each while 4
  consumers loop on `BLPOP`. Every job is received exactly once, and each
  consumer sees each producer's jobs in the order they were pushed.
* *Many timeouts.* 200 clients time out at once. All get nil within a
  second, and no waiter is left registered.
* *No lock while waiting.* While a client is blocked, other clients' `SET`,
  `GET`, `RPUSH` and `PING` on the same database answer immediately.
* *Disconnect.* A client blocked on `q` hangs up. A later push to `q` stays
  in the list for the next client.
