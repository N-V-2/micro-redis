# micro-redis

A small Redis-compatible server in Rust, built on tokio. It speaks the Redis
wire protocol (RESP2), so `redis-cli` and ordinary Redis client libraries
work with it. It supports `PING`, `SELECT`, `GET`, `SET`, `EXISTS`, `LPUSH`,
`RPUSH`, `BLPOP` and `BRPOP` on 16 databases. Every request is
**linearizable**, including the blocking pops. The server is **asynchronous
and multithreaded**: one tokio task per client on a pool of worker threads,
and one lock per database. All data lives in memory.

* [Quick start](#quick-start)
* [Supported commands](#supported-commands)
* [Differences from real Redis](#differences-from-real-redis)
* [Design](#design)
* [Linearizability](#linearizability), and especially
  [blocking commands](#blocking-commands-blpop--brpop)
* [Testing](#testing)
* [Requirements checklist](#requirements-checklist)
* [Limitations and possible extensions](#limitations-and-possible-extensions)

## Quick start

### Requirements

* **Rust 1.85 or newer** (the code uses edition 2024). Check with
  `rustc --version`; update with `rustup update`.
* **`redis-cli`**, to talk to the server. It comes with Redis:
  `brew install redis` on macOS, `sudo apt install redis-tools` on Ubuntu.

### Build and run

```sh
git clone https://github.com/N-V-2/micro-redis.git
cd micro-redis
cargo run --release -- --port 6380
```

The first build downloads and compiles tokio, which can take a minute. Then
the server prints:

```text
micro-redis listening on 127.0.0.1:6380
```

Leave it running and use a second terminal for the steps below. Stop it with
`Ctrl-C`. Data is kept in memory only, so it is gone after a restart.

We use port **6380** because a real Redis may already be running on Redis'
default port 6379. Without `--port`, micro-redis also uses 6379.

### Talk to it

In a second terminal:

```sh
redis-cli -p 6380 ping
redis-cli -p 6380 set name Ann
redis-cli -p 6380 get name
redis-cli -p 6380 get nobody
redis-cli -p 6380 rpush q a b
redis-cli -p 6380 exists name q nope
redis-cli -p 6380 get q
```

These print, in order:

```text
PONG
OK
"Ann"
(nil)
(integer) 2
(integer) 2
(error) WRONGTYPE Operation against a key holding the wrong kind of value
```

The last one fails because `q` holds a list, not a string.

**16 databases.** `-n 3` makes `redis-cli` send `SELECT 3` before the
command. Database 3 is separate from database 0, where `name` was set, so
this prints `(nil)`:

```sh
redis-cli -p 6380 -n 3 get name
```

**`SELECT` only at the start of a session.** Open an interactive session
with `redis-cli -p 6380` and type the commands after the prompt:

```text
127.0.0.1:6380> select 3
OK
127.0.0.1:6380[3]> set k v
OK
127.0.0.1:6380[3]> select 4
(error) ERR SELECT is only allowed at the start of a session, before any other database command
127.0.0.1:6380[3]> exit
```

### See blocking in action

This needs two more terminals. In terminal 2, start a consumer. It waits,
because `jobs` is empty:

```sh
redis-cli -p 6380 blpop jobs 0
```

In terminal 3, push a job:

```sh
redis-cli -p 6380 rpush jobs hello
```

Terminal 3 prints `(integer) 1`, and terminal 2 immediately prints:

```text
1) "jobs"
2) "hello"
```

With a timeout other than `0`, a blocking pop gives up. This prints `(nil)`
after about 1.5 seconds:

```sh
redis-cli -p 6380 blpop nothing 1.5
```

### Raw protocol

The server also understands plain-text ("inline") commands, which makes it
easy to see the raw protocol. This prints `+PONG`:

```sh
printf 'PING\r\n' | nc 127.0.0.1 6380
```

### Command-line flags

| Flag | Default | Meaning |
|---|---|---|
| `-p`, `--port PORT` | `6379` | TCP port to listen on (`0` picks any free port) |
| `-b`, `--bind ADDR` | `127.0.0.1` | IP address to listen on (`0.0.0.0` for all interfaces) |
| `-h`, `--help` | | Print usage and exit |

`--port=6380` works too.

## Supported commands

| Command | Reply | Notes |
|---|---|---|
| `PING [message]` | `PONG`, or the message | Exempt from linearizability, as the assignment says. |
| `SELECT index` | `OK` | Databases 0 to 15, default 0. Only at the start of a session ([below](#the-select-rule)). |
| `GET key` | the value, or nil | nil (`$-1`) for a missing key; an empty string is `""`, not nil. `WRONGTYPE` if the key holds a list. |
| `SET key value` | `OK` | Replaces a key of any type. No options: extra arguments give `ERR syntax error`. |
| `EXISTS key [key ...]` | integer | How many of the keys exist, of any type. Duplicates count: `EXISTS k k` is 2. |
| `LPUSH key value [value ...]` | integer | Pushes each value onto the head in turn, so `LPUSH k a b` gives `b a`. Returns the new length. `WRONGTYPE` (and nothing pushed) if the key holds a string. |
| `RPUSH key value [value ...]` | integer | The same, at the tail. |
| `BLPOP key [key ...] timeout` | `[key, element]`, or nil | Pops the head of the first non-empty list, checking keys left to right. If all are empty, waits until another client pushes. `timeout` is in seconds, a double (`0.5`, `1e-1`); `0` waits forever; when it runs out the reply is nil (`*-1`). At most 5 keys. `WRONGTYPE` if a key holding a string comes before any non-empty list. |
| `BRPOP key [key ...] timeout` | `[key, element]`, or nil | The same, popping the tail. |

Keys and values are binary-safe, and keys are case-sensitive. Command names
are not (`gEt` works). Error messages use Redis' exact wording, checked
against a real Redis by [`tests/differential.rs`](#comparing-with-a-real-redis).

When several clients wait on the same key, **the one that blocked first is
served first**. One push can serve several waiters: if A and then B run
`BLPOP q 0` and C runs `RPUSH q a b c`, C gets `3`, A gets `a`, B gets `b`,
and `q` is left holding `c`.

## Differences from real Redis

The assignment's spec wins where it disagrees with Redis:

* **`SELECT` only at the start of a session.** Details in
  [the SELECT rule](#the-select-rule).
* **At most 5 keys per `BLPOP`/`BRPOP`.** More gives
  `ERR too many keys for 'blpop' command (at most 5)` (or `'brpop'`).
* **Timeouts must be finite decimal numbers**, such as `1`, `0.5`, `.05`,
  `1e-1` or `+0.01`. `inf`, `nan`, hex such as `0x10`, and values too large
  to represent give `ERR timeout is not a float or out of range`. (Redis
  accepts hex, and calls `inf` "negative".) A negative timeout gives
  `ERR timeout is negative`. The timeout is checked before any key is looked
  at.
* **Precise timeouts.** Redis checks timeouts about every 100 ms, so there a
  0.001 s timeout takes about 100 ms. We use tokio timers, so it takes about
  1 ms.
* **Inline commands don't support quotes.** Commands typed as plain text
  (for example with `nc`) are split on spaces only, so `SET "a b" c` does not
  set the key `a b`. `redis-cli` and client libraries always use the other
  (multibulk) format, which has no such limit.
* **Other commands are not supported.** `DEL`, `LRANGE`, `FLUSHALL` and so
  on reply `ERR unknown command '...'`, and the connection keeps working.
* **The same as Redis, but surprising:** clients blocked on a key that is
  then overwritten by `SET` are not woken. They keep waiting and time out
  with nil. (With the supported commands a string key never becomes a list
  again, since there is no `DEL`.)

### The SELECT rule

The assignment says `SELECT` may only be called at the start of a session,
right after the client connects. We define "the start" as: **before the
client's first database command or first successful `SELECT`**.

* **Database commands** are `GET`, `SET`, `EXISTS`, `LPUSH`, `RPUSH`,
  `BLPOP` and `BRPOP`. Any of them ends the start of the session, even if it
  fails (wrong number of arguments, `WRONGTYPE`, a `BLPOP` that times out).
* `PING`, unknown commands and failed `SELECT`s (bad index, wrong arity) do
  not end it. They touch no data, so allowing a `SELECT` after them can't
  affect anyone. This also keeps interactive `redis-cli` working, since it
  sends `COMMAND DOCS` when it connects.
* After that, `SELECT` gives
  `ERR SELECT is only allowed at the start of a session, before any other database command`.
* The index must be a plain decimal integer in 0..15, as in Redis: `01`,
  `+1`, `-0` and `1.0` give `ERR value is not an integer or out of range`,
  and `16` gives `ERR DB index is out of range`.

So every database command a client runs uses one fixed database for the
whole connection. [Locality](#why-one-lock-per-database-is-enough-locality)
relies on that.

Tested by `select_window_is_closed_by_every_data_command` and
`select_window_stays_open_after_non_data_commands` (in `tests/day4_edge.rs`).

## Design

### Architecture

```text
 redis-cli / client libraries
        |  TCP, RESP2
        v
 +--------------------------------------------------------------+
 | tokio multi-threaded runtime (one worker thread per core)    |
 |                                                              |
 |   accept loop --spawns--> one task per connection            |
 |                             |  Session: selected DB,         |
 |                             |  SELECT still allowed?         |
 |                             v                                |
 |   Store: [ Mutex<Db> ; 16 ]          (shared through an Arc) |
 |            Db = data:       key -> string | list             |
 |                 waiters:    clients blocked in BLPOP/BRPOP   |
 |                 waiting_on: key -> queue of waiters, oldest  |
 |                             first                            |
 +--------------------------------------------------------------+
```

### Module map

| File | What it does |
|---|---|
| `src/main.rs` | Parses the flags, starts tokio's multi-threaded runtime, binds the port, serves. |
| `src/cli.rs` | The command-line flags (hand-written, so the only dependency is tokio). |
| `src/lib.rs` | `serve`: the accept loop. `handle_connection`: the per-client loop. `Blocked::wait`: where a blocked client waits, holding no lock. |
| `src/resp.rs` | The RESP2 parser and encoder. No I/O. |
| `src/session.rs` | Per-connection state (selected database, SELECT rule), command dispatch, argument checks and timeout parsing. |
| `src/db.rs` | The 16 databases: the data, the blocked clients and every command's logic. Synchronous, no I/O. |

The protocol and command logic do no I/O, so they are unit-tested
directly. The tokio code only moves bytes and waits.

### Life of a request

```text
bytes from the socket
  -> parse_command         buffers until one whole command has arrived
  -> Session::handle       checks arguments, locks its database once, runs
                           the command, unlocks
       -> Outcome::Reply(frame)              (every command, most of the time)
       -> Outcome::Block { rx, deadline }    (BLPOP/BRPOP with nothing to pop)
            -> Blocked::wait               holds no lock; wakes up when a push
                                           sends an element, the timeout fires,
                                           or the client hangs up
  -> encode -> write the reply to the socket
```

* A request may arrive split across any number of TCP reads.
* Malformed input gets `-ERR Protocol error: ...` and then the connection is
  closed, as in Redis, because the server can no longer tell where the next
  command starts.
* Sizes are bounded: 512 MB per bulk string, 1M arguments, 64 KB per header
  or inline line. Nothing is allocated from a length the client merely
  claims; memory grows only with bytes actually received
  (`lies_about_size` in `tests/day4_robustness.rs`).

## Linearizability

### What we promise

Every request is **linearizable**: each command appears to take effect
atomically, at a single instant between the moment the server receives it
and the moment it sends the reply. The replies are exactly what you would get
by running the commands one at a time in the order of those instants. For
example, once a client receives `OK` for a `SET`, every command that starts
after that, from any client, sees that value or a newer one. `PING` is
exempt, as the assignment allows.

The moment a command takes effect is its **linearization point**. For each
kind of command, the sections below say where that point is and why it
falls inside the command's request-to-reply window.

### Non-blocking commands

* **One lock per database.** Each of the 16 databases is a `Db` behind its
  own `std::sync::Mutex`.
* **One critical section per command.** A command locks its database
  exactly once, does all its reading and writing, builds its reply and
  unlocks. Nothing else can touch that database meanwhile, so the command is
  atomic, and **its critical section is its linearization point**. That point
  is inside the window, because the lock is taken only after the whole
  request has been read, and the reply is written only after the lock is
  released. The mutex orders all commands on a database one after another,
  so each sees exactly the effects of those before it.
* `EXISTS k1 k2 k3` reads all its keys under that one lock: a single atomic
  snapshot, never half before and half after someone else's write.
* `LPUSH`/`RPUSH` with several values pushes them all in one critical
  section. No one ever sees only some of them.
* A command that fails (`WRONGTYPE`, wrong arity) changes nothing.
* **The lock is never held across `.await`.** The command code
  (`Session::handle` and `src/db.rs`) is plain synchronous Rust, so it
  cannot `.await` while holding the lock. This is why the lock is a
  `std::sync::Mutex` and not a `tokio::sync::Mutex`: a critical section is a
  few microseconds of in-memory work, and a task can never be suspended
  while holding the lock.

Tested by `concurrent_pushes_are_atomic_and_totally_ordered`,
`concurrent_set_get_never_sees_unknown_values` and
`completed_write_is_visible_to_other_clients` (in `tests/day2_commands.rs`),
and by `push_lengths_are_a_permutation` (in `tests/day4_stress.rs`).

### Why one lock per database is enough (locality)

Do we need one global lock? No. The databases share no keys, and every
command touches exactly one database, because a session is pinned to one
database for its whole life. That is what [the SELECT rule](#the-select-rule)
buys us. Linearizability is **local** (compositional): a history is
linearizable if and only if the history of each independent object is. So if
each database is linearizable on its own, the whole server is. Sixteen
independent locks are exactly as correct as one global lock, and clients on
different databases never wait for each other.

Tested by `different_databases_in_parallel` (in `tests/day2_commands.rs`) and
`mixed_workload_all_sixteen_databases_at_once` (in `tests/day4_stress.rs`).

### Blocking commands (BLPOP / BRPOP)

The hard part is that a blocked client may wait for a long time, but must
not hold the lock while waiting, or nobody could push. Yet the moment it
actually takes an element must still be one atomic step.

**Where blocked clients live.** Each `Db` keeps, next to its data and under
the **same mutex**: `waiters`, the blocked clients (their keys, which end
they pop from, and a one-shot channel to send them the element); and
`waiting_on`, a queue of waiters per key, oldest first.

**The invariant.** At the end of every critical section:

> No blocked client is waiting on a key that holds a non-empty list.

Two rules keep it true:

1. A client registers as a waiter only after checking, under the lock, that
   **all** its keys are empty. If any has data, it pops at once instead.
2. Every `LPUSH`/`RPUSH`, **inside the same critical section as the push**,
   hands elements to the waiters on that key, oldest first, until the list is
   empty or nobody is left waiting on it.

So an element never sits in a list while someone is blocked on that list.
`Db::check_invariants` checks this, together with the consistency of the
bookkeeping. The unit tests call it after every operation, and the stress
tests at the end, on every database.

**Where each BLPOP takes effect:**

* **Data was there:** in its own critical section, like an ordinary pop.
* **It blocked, then was served:** registering changed no data, so nothing
  observable happened yet. It takes effect **inside the pusher's critical
  section**, right after the push. That moment is after the BLPOP's request
  (it had already registered) and before its reply (sent after the pusher
  unlocks).
* **It timed out:** in the critical section where it removes itself from the
  waiters (see the race below). By the invariant, none of its keys holds a
  list at that moment, so "nothing to pop: reply nil" is correct there.

Within one push's critical section the order is: the push, then the oldest
waiter's pop, then the next oldest, and so on. That is why `RPUSH` replies
with the length right **after pushing and before the handoffs**: in the
linearization the push really does come first.

```text
t1  A: BLPOP q 0      q is empty: A registers as waiter #1, unlocks, waits
t2  B: BLPOP q 0      q is empty: B registers as waiter #2, unlocks, waits
t3  C: RPUSH q a b c  one critical section:
                        push a, b, c         length 3 = C's reply
                        pop a, send to #1    (A)
                        pop b, send to #2    (B)
                        q is now [c]
t4  C gets 3, A gets [q, a], B gets [q, b]

Linearization: RPUSH(C) < BLPOP(A) < BLPOP(B), all at t3.
```

**FIFO fairness.** Each key's queue is in registration order, which is
critical-section order, and pushes serve it from the front.

**The timeout-vs-push race.** A client's timer can fire at the same moment
someone pushes. If the timeout just replied nil, a push that had *just*
handed this client an element (taking it out of the list) would lose it
forever. So when the timer fires, the client takes the lock and calls
`cancel`:

* **still registered:** nobody served it, so it removes itself and replies
  nil;
* **already gone:** a push served it first. That push sent the element
  while holding the lock, so the element is already in the channel, and the
  client replies with it instead of nil.

Whichever critical section comes first wins, and the other sees what
happened, so an element is never lost and never delivered twice.

**Disconnects while blocked.** The waiting client also watches its socket.
If the client hangs up, it calls `cancel` under the lock, so later pushes
don't send to a dead client. If a push served it just before it hung up, the
element went with the client: that BLPOP took effect at the push, and the
client simply never read the reply, which linearizability allows for a
client that vanished. **We never put the element back afterwards.** Other
clients may already have seen the list without it, so reinserting it later
would let them observe something no sequential order explains. (Redis does
the same.) If a waiter's task disappears without cancelling, the push sees
the closed channel, puts the element back *within the same critical
section* (so nobody saw it missing), and serves the next waiter.

**No lock while waiting.** All waiting happens in `Blocked::wait`
(`src/lib.rs`), which holds no lock, so a blocked client never slows anyone
down, even on the same database. Waiters live inside their own database,
so a push in database 0 never serves a client blocked in database 1, and
locality still holds.

Tested by:
* `waiters_are_served_first_come_first_served`,
  `blpop_and_brpop_mixed_on_one_key`, `no_lock_is_held_while_waiting` and
  `disconnect_while_blocked_loses_nothing` (in `tests/day3_blocking.rs`);
* `timeout_vs_push_race_delivers_exactly_once` (in `tests/day3_blocking.rs`)
  and `timeout_after_being_served_returns_the_element`, a unit test in
  `src/lib.rs` that sets up the exact losing interleaving;
* `waiter_churn` (in `tests/day4_stress.rs`);
* `race_heavy_histories_are_linearizable` (in `tests/linearizability.rs`).

### Failures and crashes

The assignment says that if the service crashes, it stops and gives up. A
panic in the middle of a command could leave a database half-updated, so
`Cargo.toml` sets `panic = "abort"`: any panic ends the whole process at
once, instead of one task dying while others carry on with broken state.

That makes "client input can never cause a panic" essential. We audited all
non-test code with clippy's `unwrap_used`, `expect_used`,
`indexing_slicing`, `arithmetic_side_effects` and cast lints. Lengths from
clients go through checked arithmetic and `try_from`. Every remaining index
or `expect` has a comment explaining why it cannot fail. Timeouts use
`Duration::try_from_secs_f64` and `Instant::checked_add`, which never panic
on huge values. `tests/day4_robustness.rs` then throws random garbage,
mutated commands, false sizes and disconnect storms at the server and
checks that it survives.

## Testing

```sh
cargo test
```

This runs **59 unit tests and 102 integration tests**, in about 15 seconds.
Every integration test starts its own server on a random port and talks to it
over TCP. A test that needs to know "this client is now blocked" asks the
server's store instead of sleeping and hoping. Some tests open hundreds of
connections at once; the test helpers raise the test process's open-file
limit (macOS starts it at only 256), so no `ulimit` change is needed.

| Tests | What they prove |
|---|---|
| unit tests in `src/` (59) | The RESP2 parser and encoder (every prefix of a message is "incomplete"), strict integers, timeout parsing, the SELECT rule, every database operation with no network, and the waiter invariants after every operation. Also the exact timeout-vs-push interleaving. |
| `tests/day1_protocol.rs` (15) | The wire protocol: inline commands, commands split across TCP reads, protocol errors, 100 concurrent clients, and the SELECT rule. |
| `tests/day2_commands.rs` (16) | Every string and list command reply, `WRONGTYPE`, database isolation and atomic pushes. |
| `tests/day3_blocking.rs` (24) | Blocking semantics, FIFO order, which end is popped, several keys, timeouts, the timeout-vs-push race and disconnects while blocked. |
| `tests/day4_edge.rs` (20) | Edge cases: empty keys and elements, binary data, 5 MB values, 10,000 arguments, timeout formats, protocol limits, and the SELECT window after every command. |
| `tests/day4_robustness.rs` (7) | Random garbage, mutated commands, clients that lie about sizes, a slow client and disconnect storms. The server survives, allocates only what it receives and leaks no waiters. |
| `tests/day4_stress.rs` (4) | Exactly-once delivery of every pushed element under heavy concurrency, in one database and in all 16 at once. |
| `tests/linearizability.rs` (16) | Automatic linearizability checking of 300 random concurrent histories, plus tests proving the checker rejects broken histories. |
| `tests/differential.rs` (1, ignored by default) | Byte-for-byte comparison with a real Redis. |

**The strongest evidence:**

* **Push lengths form an exact permutation.** 16 clients run 200 `RPUSH`es
  each on one key, and the 3,200 lengths they get back are exactly 1..3200,
  each once. A lost update, or two pushes overlapping, would leave a gap or
  a duplicate (`push_lengths_are_a_permutation`).
* **Exactly-once delivery.** Every value pushed is unique, and every one is
  accounted for: returned by exactly one `BLPOP`/`BRPOP`, or still in the
  list at the end. This holds under random mixed workloads, 50 clients
  timing out and being served in a constant churn, and thousands of
  timeouts racing against pushes (`mixed_workload_*`, `waiter_churn`,
  `timeout_vs_push_race_delivers_exactly_once`).
* **Invariant checks.** After every operation in the unit tests, and at the
  end of every stress and robustness test, on every database.
* **An automatic linearizability checker** (below), which accepts every
  recorded history and rejects broken ones.
* **The tests catch real bugs.** We broke the server on purpose to check
  this: a timed-out `BLPOP` skipping its re-check under the lock, and a push
  reporting the length after the handoff. The race tests, the stress tests
  and the checker each failed on the broken server, and pass on the real
  one.

Randomized tests print their seed when they run. To replay a failure
exactly:

```sh
TEST_SEED=1234 cargo test --test day4_stress mixed_workload_one_database
```

### Running it many times

Races are rare by nature, so the suite is meant to be run repeatedly. This
runs it 20 times, about 5 minutes, and stops at the first failure:

```sh
./scripts/stress.sh
```

`./scripts/stress.sh 100` runs it 100 times.

### Automatic linearizability checking

`tests/linearizability.rs` records random concurrent histories from a real
server: 4 to 6 clients doing `GET`, `SET`, `EXISTS`, `LPUSH`, `RPUSH`,
`BLPOP` and `BRPOP` on 2 or 3 keys. Each operation is stamped with when it
was sent and when its reply arrived. At the end every key is read to the
end, so a lost element cannot hide. A second workload has many short
`BLPOP`s colliding with pushes, to provoke the timeout race.

The checker, `tests/lincheck/mod.rs`, then looks for an order of the
operations that:

1. respects real time: an operation that finished before another started
   comes first;
2. in a simple one-at-a-time model of Redis, produces exactly the replies
   the server gave.

Such an order exists if and only if the history is linearizable. The search
is Wing & Gong's algorithm with Lowe's memoization ("WGL", as in Porcupine
and Knossos). Each key is checked on its own, which is valid by locality.

The checker is tested too. It must reject hand-made histories that are not
linearizable: a stale read, an element delivered twice, a lost element,
wrong push lengths, a pop before its push started, and a pop from the wrong
end. It must also accept tricky histories that are linearizable.

### Comparing with a real Redis

`tests/differential.rs` runs the same command scripts against a real Redis
and against micro-redis and compares every reply byte for byte. The scripts
avoid the [documented differences](#differences-from-real-redis). The test
is ignored by default, so `cargo test` never needs Redis. To run it, start a
throwaway Redis in one terminal (the test runs `FLUSHALL` on it):

```sh
redis-server --port 6399 --save '' --appendonly no
```

and in another:

```sh
REDIS_URL_PORT=6399 cargo test --test differential -- --ignored
```

Against Redis 8.10.3, all 91 replies are identical.

## Requirements checklist

| Requirement | How we meet it | Where | Tested by |
|---|---|---|---|
| Single machine, in memory, no persistence | Everything lives in a `HashMap` per database | `src/db.rs` | all tests |
| Multithreaded and asynchronous | tokio multi-threaded runtime, one task per client, `std::sync::Mutex` per database | `src/main.rs`, `src/lib.rs` | `many_concurrent_clients`, `no_lock_is_held_while_waiting`, `slow_client_does_not_slow_others` |
| Linearizable (PING exempt) | One critical section per command; blocking pops served inside the push's critical section | `src/db.rs`, `src/lib.rs` | [Linearizability](#linearizability), `random_histories_are_linearizable` |
| If it crashes, it stops | `panic = "abort"`; client input cannot cause a panic | `Cargo.toml` | `random_garbage`, `mutated_valid_commands`, `lies_about_size` |
| 16 databases, default 0 | `Store` holds 16 `Mutex<Db>`; a session starts on 0 | `src/db.rs`, `src/session.rs` | `databases_are_isolated`, `blocked_in_every_database_at_once` |
| `SELECT` only at the start of a session | The SELECT window closes at the first database command | `src/session.rs` | `select_window_is_closed_by_every_data_command` |
| RESP2 | Multibulk and inline requests, all RESP2 reply types | `src/resp.rs` | `day1_protocol.rs`, `same_replies_as_real_redis` |
| Port flag, default 6379 | `--port` / `-p` | `src/cli.rs` | unit tests in `src/cli.rs` |
| `GET`, `SET` (no options), `PING`, `EXISTS` | As in Redis | `src/session.rs`, `src/db.rs` | `day2_commands.rs`, `same_replies_as_real_redis` |
| `LPUSH`, `RPUSH` | As in Redis; serve blocked clients in the same critical section | `src/db.rs` | `push_returns_new_length`, `waiters_are_served_first_come_first_served` |
| `BLPOP`, `BRPOP`, at most 5 keys | As in Redis; a 6th key is an error | `src/session.rs`, `src/db.rs` | `day3_blocking.rs`, `five_keys_ok_six_keys_rejected` |
| Timeout is a double | Parsed with `f64::from_str`; `0` = forever | `src/session.rs` | `timeout_formats`, `zero_timeouts_wait_forever`, `times_out_with_nil_array` |
| Extensive programmatic tests | 161 tests, `cargo test`, `./scripts/stress.sh` | `src/`, `tests/` | [Testing](#testing) |
| Automatic linearizability checking (optional) | WGL checker on 300 recorded histories | `tests/lincheck/`, `tests/linearizability.rs` | `random_histories_are_linearizable`, `rejects_*` |
| README: linearizability and how to run | This file | `README.md` | the fresh-clone check |

## Limitations and possible extensions

* **Pipelining** isn't required, and we don't claim it. The connection loop
  already runs every complete command in its buffer, in order. Commands that
  arrive while a client is blocked are kept and run afterwards
  (`commands_sent_while_blocked_run_afterwards`). Full support would mainly
  mean testing it, and capping how many replies are queued for a slow
  reader.
* **No persistence**, by design: everything is lost when the server stops.
* **Only the commands above.** Everything else is an unknown command.
* **Performance** is not a goal, but it is fine. On an Apple M4 laptop,
  `redis-benchmark -t ping,set,get,lpush,rpush -n 200000 -c 50 -q`
  measured about 190,000–243,000 requests per second for micro-redis and
  about 229,000–233,000 for Redis 8.10.3 on the same machine. At this load
  the benchmark client itself is probably the bottleneck for both.
