//! The data: [`NUM_DBS`] independent databases, each behind its own mutex.
//!
//! This module is synchronous: no I/O and no `.await`. A [`Db`] is one
//! keyspace with plain methods that do the work; [`Store`] holds all 16.
//!
//! Linearizability: a command locks its database once, does all of its
//! reading and writing, and unlocks. That critical section is the command's
//! linearization point. The lock is a `std::sync::Mutex` and is never held
//! across an `.await` (nothing in here is async).
//!
//! Blocking pops (BLPOP/BRPOP) are tracked *inside* each `Db`, under the same
//! mutex as the data, so that handing a pushed element to a blocked client
//! happens in the same critical section as the push. Invariant, true at the
//! end of every critical section:
//!
//! > No registered waiter is waiting on a key that holds a non-empty list.
//!
//! A client registers only when all of its keys are empty ([`Db::bpop`]),
//! and every push serves waiters until the list is empty or nobody is
//! waiting on it ([`Db::push`]).

use std::collections::{HashMap, VecDeque};
use std::sync::{Mutex, MutexGuard};

use tokio::sync::oneshot;

use crate::session::NUM_DBS;

/// What a key holds.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Value {
    /// A string (set with SET).
    Str(Vec<u8>),
    /// Never stored empty: a list that would become empty is deleted instead.
    List(VecDeque<Vec<u8>>),
}

/// The key exists but holds the other type (e.g. GET on a list).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct WrongType;

/// Which end of a list to push to or pop from.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum End {
    /// The head: LPUSH, BLPOP.
    Left,
    /// The tail: RPUSH, BRPOP.
    Right,
}

/// Identifies one blocked BLPOP/BRPOP within its database.
pub type WaiterId = u64;

/// What a blocked client receives when a push serves it: `(key, element)`.
pub type Served = (Vec<u8>, Vec<u8>);

/// A client blocked in BLPOP/BRPOP.
#[derive(Debug)]
struct Waiter {
    /// Deduplicated, in the order the client gave them.
    keys: Vec<Vec<u8>>,
    /// `Left` for BLPOP, `Right` for BRPOP.
    end: End,
    tx: oneshot::Sender<Served>,
}

/// Result of [`Db::bpop`].
#[derive(Debug)]
pub enum BPop {
    /// Some key had data: popped right away.
    Popped(Vec<u8>, Vec<u8>),
    /// The first key that exists holds a string.
    WrongType,
    /// Every key was empty: the client is now registered as a waiter. A
    /// later push sends the element through the receiver.
    Blocked(WaiterId, oneshot::Receiver<Served>),
}

/// One database (keyspace). Keys and values are binary-safe and keys are
/// case-sensitive.
#[derive(Debug, Default)]
pub struct Db {
    data: HashMap<Vec<u8>, Value>,
    /// For each key: the clients blocked on it, oldest first.
    waiting_on: HashMap<Vec<u8>, VecDeque<WaiterId>>,
    /// Every client currently blocked in this database.
    waiters: HashMap<WaiterId, Waiter>,
    next_waiter_id: WaiterId,
}

impl Db {
    /// `GET`: the string at `key`, `None` if missing, `WrongType` for a list.
    pub fn get(&self, key: &[u8]) -> Result<Option<Vec<u8>>, WrongType> {
        match self.data.get(key) {
            None => Ok(None),
            Some(Value::Str(s)) => Ok(Some(s.clone())),
            Some(Value::List(_)) => Err(WrongType),
        }
    }

    /// `SET`: store a string, replacing whatever was there (any type).
    /// Blocked clients are not woken, as in Redis: they keep waiting.
    pub fn set(&mut self, key: Vec<u8>, value: Vec<u8>) {
        self.data.insert(key, Value::Str(value));
    }

    /// `EXISTS`: how many of `keys` exist, counting duplicates. Reads every
    /// key under the caller's single lock, so it is one atomic snapshot.
    pub fn exists(&self, keys: &[Vec<u8>]) -> i64 {
        let count = keys
            .iter()
            .filter(|k| self.data.contains_key(k.as_slice()))
            .count();
        i64::try_from(count).unwrap_or(i64::MAX)
    }

    /// `LPUSH` / `RPUSH`: push each value in order, then hand elements to
    /// blocked clients. Returns the length right after pushing, before any
    /// handoff (that is the reply, as in Redis). `LPUSH k a b` leaves `b a`
    /// at the head. Nothing is pushed if `key` holds a string.
    ///
    /// This is the single place that adds to lists.
    pub fn push(&mut self, key: &[u8], values: &[Vec<u8>], end: End) -> Result<i64, WrongType> {
        if !self.data.contains_key(key) {
            if values.is_empty() {
                return Ok(0);
            }
            self.data.insert(key.to_vec(), Value::List(VecDeque::new()));
        }
        let Some(Value::List(list)) = self.data.get_mut(key) else {
            return Err(WrongType);
        };
        for value in values {
            push_end(list, end, value.clone());
        }
        let len = i64::try_from(list.len()).unwrap_or(i64::MAX);
        self.serve_waiters(key);
        Ok(len)
    }

    /// Hand elements of the list at `key` to the clients blocked on it,
    /// oldest first, until the list is empty or nobody is waiting on it.
    fn serve_waiters(&mut self, key: &[u8]) {
        while let Some(Value::List(list)) = self.data.get_mut(key) {
            if list.is_empty() {
                break;
            }
            let Some(id) = self.waiting_on.get_mut(key).and_then(VecDeque::pop_front) else {
                break;
            };
            let Some(waiter) = self.waiters.remove(&id) else {
                continue;
            };
            // Served via this key: stop waiting on all the others too.
            unregister(&mut self.waiting_on, id, &waiter.keys);
            let Some(value) = pop_end(list, waiter.end) else {
                break;
            };
            if let Err((_, value)) = waiter.tx.send((key.to_vec(), value)) {
                // The client's task is gone without cancelling. Undo the pop
                // (same critical section, so nobody saw it) and try the next.
                push_end(list, waiter.end, value);
            }
        }
        if matches!(self.data.get(key), Some(Value::List(list)) if list.is_empty()) {
            self.data.remove(key);
        }
    }

    /// `BLPOP` / `BRPOP` (`end` = `Left` / `Right`): pop from the first key,
    /// left to right, that holds a list. If none does, register as a waiter.
    pub fn bpop(&mut self, keys: &[Vec<u8>], end: End) -> BPop {
        for key in keys {
            match self.data.get_mut(key.as_slice()) {
                None => {}
                Some(Value::Str(_)) => return BPop::WrongType,
                Some(Value::List(list)) => {
                    let Some(value) = pop_end(list, end) else {
                        continue;
                    };
                    if list.is_empty() {
                        self.data.remove(key.as_slice());
                    }
                    return BPop::Popped(key.clone(), value);
                }
            }
        }

        let id = self.next_waiter_id;
        // 2^64 registrations would take centuries; wrapping just avoids a panic.
        self.next_waiter_id = self.next_waiter_id.wrapping_add(1);
        let (tx, rx) = oneshot::channel();
        let mut distinct: Vec<Vec<u8>> = Vec::with_capacity(keys.len());
        for key in keys {
            if !distinct.contains(key) {
                distinct.push(key.clone());
            }
        }
        for key in &distinct {
            self.waiting_on
                .entry(key.clone())
                .or_default()
                .push_back(id);
        }
        self.waiters.insert(
            id,
            Waiter {
                keys: distinct,
                end,
                tx,
            },
        );
        BPop::Blocked(id, rx)
    }

    /// Stop waiting (timeout or disconnect). Returns `true` if `id` was still
    /// waiting, `false` if a push already served it.
    pub fn cancel(&mut self, id: WaiterId) -> bool {
        match self.waiters.remove(&id) {
            Some(waiter) => {
                unregister(&mut self.waiting_on, id, &waiter.keys);
                true
            }
            None => false,
        }
    }

    /// How many clients are blocked in this database. For tests.
    pub fn blocked_count(&self) -> usize {
        self.waiters.len()
    }

    /// Panic if the bookkeeping is inconsistent. For tests: the unit tests
    /// call it after every operation, the stress tests at the end, on every
    /// database. Checks:
    ///
    /// * no empty list is stored;
    /// * no empty queue is left in `waiting_on`;
    /// * every id in a key's queue is a waiter that waits on that key;
    /// * every waiter is in the queue of each of its keys;
    /// * **no waiter is registered on a key holding a non-empty list** (the
    ///   core invariant of the blocking commands).
    #[doc(hidden)]
    #[track_caller]
    pub fn check_invariants(&self) {
        for value in self.data.values() {
            assert!(
                !matches!(value, Value::List(l) if l.is_empty()),
                "empty list stored"
            );
        }
        for (key, queue) in &self.waiting_on {
            assert!(!queue.is_empty(), "empty queue left for {key:?}");
            assert!(
                !matches!(self.data.get(key), Some(Value::List(_))),
                "clients blocked on {key:?}, which holds a non-empty list"
            );
            for id in queue {
                let waiter = self
                    .waiters
                    .get(id)
                    .unwrap_or_else(|| panic!("queued id {id} is not a waiter"));
                assert!(
                    waiter.keys.contains(key),
                    "waiter {id} queued on {key:?} it does not wait on"
                );
            }
        }
        for (id, waiter) in &self.waiters {
            for key in &waiter.keys {
                let queued = self
                    .waiting_on
                    .get(key)
                    .is_some_and(|q| q.iter().filter(|&&w| w == *id).count() == 1);
                assert!(queued, "waiter {id} is not queued exactly once on {key:?}");
            }
        }
    }

    /// The list at `key`, if there is one. For tests.
    pub fn list(&self, key: &[u8]) -> Option<&VecDeque<Vec<u8>>> {
        match self.data.get(key) {
            Some(Value::List(list)) => Some(list),
            _ => None,
        }
    }
}

fn push_end(list: &mut VecDeque<Vec<u8>>, end: End, value: Vec<u8>) {
    match end {
        End::Left => list.push_front(value),
        End::Right => list.push_back(value),
    }
}

fn pop_end(list: &mut VecDeque<Vec<u8>>, end: End) -> Option<Vec<u8>> {
    match end {
        End::Left => list.pop_front(),
        End::Right => list.pop_back(),
    }
}

/// Remove waiter `id` from the queue of each of `keys`, dropping empty queues.
fn unregister(
    waiting_on: &mut HashMap<Vec<u8>, VecDeque<WaiterId>>,
    id: WaiterId,
    keys: &[Vec<u8>],
) {
    for key in keys {
        if let Some(queue) = waiting_on.get_mut(key) {
            queue.retain(|&w| w != id);
            if queue.is_empty() {
                waiting_on.remove(key);
            }
        }
    }
}

/// All databases, shared by every connection (through an `Arc`).
///
/// One mutex per database rather than one global lock: databases share no
/// keys, so commands on different databases never need to wait for each other.
#[derive(Debug)]
pub struct Store {
    dbs: Vec<Mutex<Db>>,
}

impl Default for Store {
    fn default() -> Self {
        Self::new()
    }
}

impl Store {
    /// `NUM_DBS` empty databases.
    pub fn new() -> Self {
        Store {
            dbs: (0..NUM_DBS).map(|_| Mutex::new(Db::default())).collect(),
        }
    }

    /// How many databases there are (always [`NUM_DBS`]).
    pub fn num_dbs(&self) -> usize {
        self.dbs.len()
    }

    /// [`Db::check_invariants`] on every database. For tests.
    #[doc(hidden)]
    #[track_caller]
    pub fn check_invariants(&self) {
        for index in 0..self.dbs.len() {
            self.lock(index).check_invariants();
        }
    }

    /// Total number of blocked clients across all databases. For tests.
    #[doc(hidden)]
    pub fn total_blocked(&self) -> usize {
        (0..self.dbs.len())
            .map(|index| self.lock(index).blocked_count())
            .sum()
    }

    /// Lock database `index`. Keep the guard only for a few synchronous
    /// lines, never across `.await`.
    ///
    /// `index` is always `< NUM_DBS`: `Session` only ever holds a validated
    /// index, so the indexing cannot panic.
    pub fn lock(&self, index: usize) -> MutexGuard<'_, Db> {
        // A mutex is poisoned only if a thread panicked while holding it.
        // With `panic = "abort"` (Cargo.toml) a panic ends the whole process
        // first, so in the server this `expect` can never fire. In tests,
        // which always unwind, it stops other tests using a broken store.
        self.dbs[index].lock().expect("database lock poisoned")
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn b(s: &str) -> Vec<u8> {
        s.as_bytes().to_vec()
    }

    fn bs(words: &[&str]) -> Vec<Vec<u8>> {
        words.iter().map(|w| b(w)).collect()
    }

    fn served(key: &str, value: &str) -> Served {
        (b(key), b(value))
    }

    fn contents(db: &Db, key: &str) -> Vec<Vec<u8>> {
        db.list(key.as_bytes())
            .map(|l| l.iter().cloned().collect())
            .unwrap_or_default()
    }

    /// Register a BLPOP/BRPOP that must block.
    fn block(db: &mut Db, keys: &[&str], end: End) -> (WaiterId, oneshot::Receiver<Served>) {
        match db.bpop(&bs(keys), end) {
            BPop::Blocked(id, rx) => (id, rx),
            other => panic!("expected to block, got {other:?}"),
        }
    }

    fn popped(result: BPop) -> Served {
        match result {
            BPop::Popped(k, v) => (k, v),
            other => panic!("expected a pop, got {other:?}"),
        }
    }

    #[track_caller]
    fn check(db: &Db) {
        db.check_invariants();
    }

    // --- Strings and lists -----------------------------------------------

    #[test]
    fn get_set_round_trip() {
        let mut db = Db::default();
        assert_eq!(db.get(b"k"), Ok(None));
        db.set(b("k"), b("v"));
        assert_eq!(db.get(b"k"), Ok(Some(b("v"))));
        db.set(b("k"), b("w"));
        assert_eq!(db.get(b"k"), Ok(Some(b("w"))));
        db.set(b("k"), b(""));
        assert_eq!(db.get(b"k"), Ok(Some(b(""))));
    }

    #[test]
    fn binary_and_case_sensitive_keys() {
        let mut db = Db::default();
        db.set(b"a\0\r\n".to_vec(), b"\xff\0".to_vec());
        assert_eq!(db.get(b"a\0\r\n"), Ok(Some(b"\xff\0".to_vec())));
        assert_eq!(db.get(b"a"), Ok(None));
        db.set(b("Kk"), b("vv"));
        assert_eq!(db.get(b"kk"), Ok(None));
    }

    #[test]
    fn set_overwrites_a_list() {
        let mut db = Db::default();
        db.push(b"L", &bs(&["a"]), End::Right).unwrap();
        db.set(b("L"), b("str"));
        assert_eq!(db.get(b"L"), Ok(Some(b("str"))));
        assert_eq!(db.list(b"L"), None);
    }

    #[test]
    fn exists_counts_duplicates_and_both_types() {
        let mut db = Db::default();
        assert_eq!(db.exists(&bs(&["missing"])), 0);
        db.set(b("s"), b("v"));
        db.push(b"l", &bs(&["x"]), End::Left).unwrap();
        assert_eq!(db.exists(&bs(&["s", "s", "missing"])), 2);
        assert_eq!(db.exists(&bs(&["s", "l", "nope", "l"])), 3);
    }

    #[test]
    fn push_returns_length_and_keeps_order() {
        let mut db = Db::default();
        assert_eq!(db.push(b"L", &bs(&["a", "b", "c"]), End::Right), Ok(3));
        assert_eq!(db.push(b"L", &bs(&["x", "y"]), End::Left), Ok(5));
        assert_eq!(contents(&db, "L"), bs(&["y", "x", "a", "b", "c"]));
    }

    #[test]
    fn push_onto_string_is_wrongtype_and_changes_nothing() {
        let mut db = Db::default();
        db.set(b("k"), b("v"));
        assert_eq!(db.push(b"k", &bs(&["z"]), End::Right), Err(WrongType));
        assert_eq!(db.push(b"k", &bs(&["z"]), End::Left), Err(WrongType));
        assert_eq!(db.get(b"k"), Ok(Some(b("v"))));
    }

    #[test]
    fn push_nothing_never_stores_an_empty_list() {
        let mut db = Db::default();
        assert_eq!(db.push(b"L", &[], End::Right), Ok(0));
        assert_eq!(db.exists(&bs(&["L"])), 0);
    }

    #[test]
    fn get_on_list_is_wrongtype() {
        let mut db = Db::default();
        db.push(b"L", &bs(&["a"]), End::Right).unwrap();
        assert_eq!(db.get(b"L"), Err(WrongType));
    }

    #[test]
    fn store_has_sixteen_independent_dbs() {
        let store = Store::new();
        assert_eq!(store.num_dbs(), 16);
        store.lock(1).set(b("k"), b("one"));
        store.lock(15).set(b("k"), b("fifteen"));
        assert_eq!(store.lock(0).get(b"k"), Ok(None));
        assert_eq!(store.lock(1).get(b"k"), Ok(Some(b("one"))));
        assert_eq!(store.lock(15).get(b"k"), Ok(Some(b("fifteen"))));
    }

    // --- Blocking pops ---------------------------------------------------

    #[test]
    fn bpop_pops_from_the_right_end_and_deletes_emptied_key() {
        let mut db = Db::default();
        db.push(b"a", &bs(&["1", "2", "3"]), End::Right).unwrap();
        assert_eq!(popped(db.bpop(&bs(&["a"]), End::Left)), served("a", "1"));
        assert_eq!(popped(db.bpop(&bs(&["a"]), End::Right)), served("a", "3"));
        assert_eq!(popped(db.bpop(&bs(&["a"]), End::Left)), served("a", "2"));
        assert_eq!(db.exists(&bs(&["a"])), 0);
        check(&db);
    }

    #[test]
    fn bpop_scans_keys_left_to_right() {
        let mut db = Db::default();
        db.push(b"a", &bs(&["x"]), End::Right).unwrap();
        db.push(b"b", &bs(&["y"]), End::Right).unwrap();
        assert_eq!(
            popped(db.bpop(&bs(&["missing", "b", "a"]), End::Left)),
            served("b", "y")
        );
        assert_eq!(
            popped(db.bpop(&bs(&["missing", "b", "a"]), End::Left)),
            served("a", "x")
        );
        assert_eq!(db.blocked_count(), 0);
        check(&db);
    }

    #[test]
    fn bpop_wrongtype_only_if_string_comes_first() {
        let mut db = Db::default();
        db.set(b("s"), b("str"));
        db.push(b"l", &bs(&["x", "y"]), End::Right).unwrap();
        assert!(matches!(
            db.bpop(&bs(&["s", "l"]), End::Left),
            BPop::WrongType
        ));
        assert!(matches!(
            db.bpop(&bs(&["missing", "s"]), End::Left),
            BPop::WrongType
        ));
        assert_eq!(
            popped(db.bpop(&bs(&["l", "s"]), End::Left)),
            served("l", "x")
        );
        assert_eq!(db.blocked_count(), 0);
        check(&db);
    }

    #[test]
    fn bpop_blocks_only_when_every_key_is_missing() {
        let mut db = Db::default();
        let (_id, mut rx) = block(&mut db, &["a", "b", "a"], End::Left);
        assert_eq!(db.blocked_count(), 1);
        assert!(rx.try_recv().is_err());
        assert_eq!(
            db.waiters.values().next().unwrap().keys,
            bs(&["a", "b"]),
            "keys are deduplicated"
        );
        check(&db);
    }

    #[test]
    fn rpush_serves_waiters_in_order_and_returns_length_before_handoff() {
        let mut db = Db::default();
        let (_, mut first) = block(&mut db, &["q"], End::Left);
        let (_, mut second) = block(&mut db, &["q"], End::Left);
        check(&db);
        assert_eq!(db.push(b"q", &bs(&["a", "b", "c"]), End::Right), Ok(3));
        assert_eq!(first.try_recv(), Ok(served("q", "a")));
        assert_eq!(second.try_recv(), Ok(served("q", "b")));
        assert_eq!(contents(&db, "q"), bs(&["c"]));
        assert_eq!(db.blocked_count(), 0);
        check(&db);
    }

    #[test]
    fn lpush_with_blpop_waiter_gives_the_last_pushed() {
        let mut db = Db::default();
        let (_, mut rx) = block(&mut db, &["q"], End::Left);
        assert_eq!(db.push(b"q", &bs(&["a", "b", "c"]), End::Left), Ok(3));
        assert_eq!(rx.try_recv(), Ok(served("q", "c")));
        assert_eq!(contents(&db, "q"), bs(&["b", "a"]));
        check(&db);
    }

    #[test]
    fn rpush_with_brpop_waiter_gives_the_tail() {
        let mut db = Db::default();
        let (_, mut rx) = block(&mut db, &["q"], End::Right);
        assert_eq!(db.push(b"q", &bs(&["a", "b", "c"]), End::Right), Ok(3));
        assert_eq!(rx.try_recv(), Ok(served("q", "c")));
        assert_eq!(contents(&db, "q"), bs(&["a", "b"]));
        check(&db);
    }

    #[test]
    fn mixed_blpop_and_brpop_on_one_key() {
        let mut db = Db::default();
        let (_, mut left) = block(&mut db, &["q"], End::Left);
        let (_, mut right) = block(&mut db, &["q"], End::Right);
        assert_eq!(db.push(b"q", &bs(&["1", "2", "3"]), End::Right), Ok(3));
        assert_eq!(left.try_recv(), Ok(served("q", "1")));
        assert_eq!(right.try_recv(), Ok(served("q", "3")));
        assert_eq!(contents(&db, "q"), bs(&["2"]));
        check(&db);
    }

    #[test]
    fn waiter_served_via_one_key_leaves_the_others() {
        let mut db = Db::default();
        let (_, mut rx) = block(&mut db, &["k1", "k2"], End::Left);
        db.push(b"k2", &bs(&["v"]), End::Right).unwrap();
        assert_eq!(rx.try_recv(), Ok(served("k2", "v")));
        assert!(db.waiting_on.is_empty());
        assert_eq!(db.exists(&bs(&["k1", "k2"])), 0);
        db.push(b"k1", &bs(&["w"]), End::Right).unwrap();
        assert_eq!(
            contents(&db, "k1"),
            bs(&["w"]),
            "nobody waits on k1 any more"
        );
        check(&db);
    }

    #[test]
    fn fifo_across_single_pushes() {
        let mut db = Db::default();
        let mut rxs: Vec<_> = (0..3)
            .map(|_| block(&mut db, &["q"], End::Left).1)
            .collect();
        for v in ["x", "y", "z"] {
            db.push(b"q", &bs(&[v]), End::Right).unwrap();
            check(&db);
        }
        let got: Vec<_> = rxs.iter_mut().map(|rx| rx.try_recv().unwrap().1).collect();
        assert_eq!(got, bs(&["x", "y", "z"]));
        assert_eq!(db.exists(&bs(&["q"])), 0);
    }

    #[test]
    fn one_value_two_waiters_serves_only_the_oldest() {
        let mut db = Db::default();
        let (_, mut a) = block(&mut db, &["q"], End::Left);
        let (b_id, mut b) = block(&mut db, &["q"], End::Left);
        db.push(b"q", &bs(&["only"]), End::Right).unwrap();
        assert_eq!(a.try_recv(), Ok(served("q", "only")));
        assert!(b.try_recv().is_err());
        assert_eq!(db.blocked_count(), 1);
        assert!(db.cancel(b_id));
        check(&db);
    }

    #[test]
    fn cancel_before_and_after_being_served() {
        let mut db = Db::default();
        let (id, _rx) = block(&mut db, &["q"], End::Left);
        assert!(db.cancel(id));
        assert!(!db.cancel(id));
        check(&db);
        db.push(b"q", &bs(&["v"]), End::Right).unwrap();
        assert_eq!(
            contents(&db, "q"),
            bs(&["v"]),
            "a cancelled waiter takes nothing"
        );

        let mut db = Db::default();
        let (id, mut rx) = block(&mut db, &["q"], End::Left);
        db.push(b"q", &bs(&["v"]), End::Right).unwrap();
        assert!(!db.cancel(id), "already served");
        assert_eq!(rx.try_recv(), Ok(served("q", "v")));
        check(&db);
    }

    #[test]
    fn dropped_receiver_is_skipped_and_value_kept() {
        let mut db = Db::default();
        let (_, rx) = block(&mut db, &["q"], End::Left);
        drop(rx);
        assert_eq!(db.push(b"q", &bs(&["v"]), End::Right), Ok(1));
        assert_eq!(contents(&db, "q"), bs(&["v"]));
        assert_eq!(db.blocked_count(), 0);
        check(&db);

        // With a live waiter behind the dead one, the live one gets it.
        let mut db = Db::default();
        let (_, dead) = block(&mut db, &["q"], End::Right);
        let (_, mut live) = block(&mut db, &["q"], End::Left);
        drop(dead);
        db.push(b"q", &bs(&["1", "2"]), End::Right).unwrap();
        assert_eq!(live.try_recv(), Ok(served("q", "1")));
        assert_eq!(contents(&db, "q"), bs(&["2"]));
        check(&db);
    }

    #[test]
    fn set_does_not_wake_waiters() {
        let mut db = Db::default();
        let (id, mut rx) = block(&mut db, &["q"], End::Left);
        db.set(b("q"), b("str"));
        assert!(rx.try_recv().is_err());
        assert!(db.cancel(id));
    }

    #[test]
    fn push_onto_string_with_waiters_changes_nothing() {
        let mut db = Db::default();
        let (_, mut rx) = block(&mut db, &["q"], End::Left);
        db.set(b("q"), b("str"));
        assert_eq!(db.push(b"q", &bs(&["v"]), End::Right), Err(WrongType));
        assert!(rx.try_recv().is_err());
        assert_eq!(db.blocked_count(), 1);
    }
}
