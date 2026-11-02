//! The data: [`NUM_DBS`] independent databases, each behind its own mutex.
//!
//! This module is pure `std`: no I/O and no async. A [`Db`] is one keyspace
//! with plain methods that do the work; [`Store`] holds all 16 of them.
//!
//! Linearizability: a command locks its database once, does all of its
//! reading and writing, and unlocks. That critical section is the command's
//! linearization point. The lock is a `std::sync::Mutex` and is never held
//! across an `.await` (nothing in here is async).

use std::collections::{HashMap, VecDeque};
use std::sync::{Mutex, MutexGuard};

use crate::session::NUM_DBS;

/// What a key holds.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Value {
    Str(Vec<u8>),
    /// Never stored empty: a list that would become empty is deleted instead.
    List(VecDeque<Vec<u8>>),
}

/// The key exists but holds the other type (e.g. GET on a list).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct WrongType;

/// Which end of a list to push to (and, on Day 3, pop from).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum End {
    Left,
    Right,
}

/// One database (keyspace). Keys and values are binary-safe and keys are
/// case-sensitive.
#[derive(Debug, Default)]
pub struct Db {
    data: HashMap<Vec<u8>, Value>,
    // Day 3: per-key queues of BLPOP/BRPOP waiters go here.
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
    pub fn set(&mut self, key: Vec<u8>, value: Vec<u8>) {
        self.data.insert(key, Value::Str(value));
    }

    /// `EXISTS`: how many of `keys` exist, counting duplicates. Reads every
    /// key under the caller's single lock, so it is one atomic snapshot.
    pub fn exists(&self, keys: &[Vec<u8>]) -> i64 {
        keys.iter().filter(|k| self.data.contains_key(k.as_slice())).count() as i64
    }

    /// `LPUSH` / `RPUSH`: push each value in order and return the new length.
    /// `LPUSH k a b` leaves `b a` at the head, as in Redis. Nothing is pushed
    /// if `key` holds a string.
    ///
    /// This is the single place that adds to lists; Day 3 extends it to hand
    /// elements to blocked clients in the same critical section.
    pub fn push(&mut self, key: &[u8], values: &[Vec<u8>], end: End) -> Result<i64, WrongType> {
        let list = match self.data.get_mut(key) {
            Some(Value::Str(_)) => return Err(WrongType),
            Some(Value::List(list)) => list,
            None if values.is_empty() => return Ok(0),
            None => match self.data.entry(key.to_vec()).or_insert(Value::List(VecDeque::new())) {
                Value::List(list) => list,
                Value::Str(_) => unreachable!("just inserted a list"),
            },
        };
        for value in values {
            match end {
                End::Left => list.push_front(value.clone()),
                End::Right => list.push_back(value.clone()),
            }
        }
        Ok(list.len() as i64)
    }

    /// The list at `key`, if there is one. For tests and Day 3.
    pub fn list(&self, key: &[u8]) -> Option<&VecDeque<Vec<u8>>> {
        match self.data.get(key) {
            Some(Value::List(list)) => Some(list),
            _ => None,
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
        Store { dbs: (0..NUM_DBS).map(|_| Mutex::new(Db::default())).collect() }
    }

    pub fn num_dbs(&self) -> usize {
        self.dbs.len()
    }

    /// Lock database `index` (always `< NUM_DBS`; `Session` guarantees it).
    /// Keep the guard only for a few synchronous lines, never across `.await`.
    pub fn lock(&self, index: usize) -> MutexGuard<'_, Db> {
        // A poisoned lock means some thread panicked mid-update. The release
        // build aborts on panic, so this only matters in tests.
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
        let list: Vec<_> = db.list(b"L").unwrap().iter().cloned().collect();
        assert_eq!(list, bs(&["y", "x", "a", "b", "c"]));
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
}
