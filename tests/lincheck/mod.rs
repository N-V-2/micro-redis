//! A linearizability checker for histories of micro-redis commands.
//!
//! The algorithm is Wing & Gong's backtracking search with Lowe's
//! memoization ("WGL", the algorithm behind Porcupine and Knossos):
//!
//! 1. Among the operations not yet placed, the *candidates* are those that
//!    were invoked before the earliest return of any unplaced operation.
//!    (An operation invoked after some other one returned must come after
//!    it in any linearization.)
//! 2. Try each candidate on a sequential model of the key. If the model's
//!    reply equals the reply the server really gave, place it and recurse;
//!    if the search below fails, undo and try the next candidate.
//! 3. Remember every (set of placed operations, model state) already
//!    explored, so no configuration is searched twice.
//!
//! The history is linearizable iff some branch places every operation.
//!
//! Linearizability is *local*: a history is linearizable iff each object's
//! sub-history is. Every operation here touches exactly one key, so each
//! key is checked on its own ([`check_history`]), which keeps the search
//! small.
#![allow(dead_code)]

use std::collections::{BTreeMap, HashSet, VecDeque};
use std::time::Instant;

use micro_redis::resp::Frame;

pub const WRONGTYPE: &str = "WRONGTYPE Operation against a key holding the wrong kind of value";

/// One single-key command.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Op {
    Get,
    Set(Vec<u8>),
    /// LPUSH (`left`) or RPUSH.
    Push {
        left: bool,
        values: Vec<Vec<u8>>,
    },
    Exists,
    /// BLPOP (`left`) or BRPOP, on this one key.
    Pop {
        left: bool,
    },
}

/// A completed operation: what was asked, what came back, and when.
#[derive(Debug, Clone)]
pub struct Event {
    pub client: usize,
    pub key: Vec<u8>,
    pub op: Op,
    pub result: Frame,
    /// Just before the request was written.
    pub invoke: Instant,
    /// Just after the whole reply was read.
    pub ret: Instant,
}

/// The sequential model: what one key holds.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub enum State {
    Missing,
    Str(Vec<u8>),
    List(VecDeque<Vec<u8>>),
}

impl State {
    /// Run `op` on key `key` in this state, one operation at a time, as the
    /// Redis spec describes. Returns the new state and the exact reply.
    pub fn apply(&self, key: &[u8], op: &Op) -> (State, Frame) {
        let wrongtype = || (self.clone(), Frame::error(WRONGTYPE));
        match (op, self) {
            (Op::Get, State::Missing) => (State::Missing, Frame::NullBulk),
            (Op::Get, State::Str(v)) => (self.clone(), Frame::Bulk(v.clone())),
            (Op::Get, State::List(_)) => wrongtype(),

            (Op::Set(v), _) => (State::Str(v.clone()), Frame::ok()),

            (Op::Exists, State::Missing) => (State::Missing, Frame::Integer(0)),
            (Op::Exists, _) => (self.clone(), Frame::Integer(1)),

            (Op::Push { .. }, State::Str(_)) => wrongtype(),
            (Op::Push { left, values }, State::Missing | State::List(_)) => {
                let mut list = match self {
                    State::List(list) => list.clone(),
                    _ => VecDeque::new(),
                };
                for v in values {
                    if *left {
                        list.push_front(v.clone());
                    } else {
                        list.push_back(v.clone());
                    }
                }
                let len = list.len() as i64;
                (State::List(list), Frame::Integer(len))
            }

            // A blocking pop that was served by a later push is just a pop
            // placed at that push's moment, which is inside its window; one
            // that timed out is "nothing to pop" at some moment inside its
            // window. So the sequential model needs no notion of blocking.
            (Op::Pop { .. }, State::Missing) => (State::Missing, Frame::NullArray),
            (Op::Pop { .. }, State::Str(_)) => wrongtype(),
            (Op::Pop { left }, State::List(list)) => {
                let mut list = list.clone();
                let value = if *left {
                    list.pop_front()
                } else {
                    list.pop_back()
                };
                let value = value.expect("model lists are never empty");
                let next = if list.is_empty() {
                    State::Missing
                } else {
                    State::List(list)
                };
                (
                    next,
                    Frame::Array(vec![Frame::Bulk(key.to_vec()), Frame::Bulk(value)]),
                )
            }
        }
    }
}

/// Is this single-key history linearizable?
pub fn check_key(events: &[Event]) -> bool {
    assert!(
        events.len() <= 128,
        "the bitset holds at most 128 operations per key"
    );
    let Some(first) = events.first() else {
        return true;
    };
    assert!(
        events.iter().all(|e| e.key == first.key),
        "check_key takes one key's events"
    );
    let mut events = events.to_vec();
    events.sort_by_key(|e| e.invoke);
    let all = if events.len() == 128 {
        u128::MAX
    } else {
        (1u128 << events.len()) - 1
    };
    let mut seen = HashSet::new();
    search(&events, &first.key, all, 0, &State::Missing, &mut seen)
}

fn search(
    events: &[Event],
    key: &[u8],
    all: u128,
    done: u128,
    state: &State,
    seen: &mut HashSet<(u128, State)>,
) -> bool {
    if done == all {
        return true;
    }
    let pending = || {
        events
            .iter()
            .enumerate()
            .filter(move |(i, _)| done & (1 << i) == 0)
    };
    let earliest_return = pending()
        .map(|(_, e)| e.ret)
        .min()
        .expect("something is pending");
    for (i, e) in pending() {
        // Sorted by invoke: everything from here on started after some
        // pending operation had already returned.
        if e.invoke > earliest_return {
            break;
        }
        let (next, reply) = state.apply(key, &e.op);
        if reply != e.result {
            continue;
        }
        let placed = done | (1 << i);
        if seen.insert((placed, next.clone())) && search(events, key, all, placed, &next, seen) {
            return true;
        }
    }
    false
}

/// Check every key's sub-history. On failure, returns a readable dump of the
/// first failing key's operations, sorted by invocation time.
pub fn check_history(events: &[Event]) -> Result<(), String> {
    let mut by_key: BTreeMap<&[u8], Vec<Event>> = BTreeMap::new();
    for e in events {
        by_key.entry(&e.key).or_default().push(e.clone());
    }
    for (key, sub) in by_key {
        if !check_key(&sub) {
            return Err(describe(key, &sub));
        }
    }
    Ok(())
}

/// One line per operation: client, window (µs since the first invoke),
/// command and reply.
pub fn describe(key: &[u8], events: &[Event]) -> String {
    let mut sorted = events.to_vec();
    sorted.sort_by_key(|e| e.invoke);
    let start = sorted
        .first()
        .map(|e| e.invoke)
        .unwrap_or_else(Instant::now);
    let us = |t: Instant| t.duration_since(start).as_micros();
    let mut out = format!(
        "history of key {:?} is NOT linearizable:\n",
        String::from_utf8_lossy(key)
    );
    for e in &sorted {
        out.push_str(&format!(
            "  client {:>2}  [{:>7} .. {:>7}] µs  {:<28} -> {}\n",
            e.client,
            us(e.invoke),
            us(e.ret),
            show_op(&e.op),
            show_frame(&e.result)
        ));
    }
    out
}

fn show_op(op: &Op) -> String {
    let s = |v: &[u8]| String::from_utf8_lossy(v).into_owned();
    match op {
        Op::Get => "GET".into(),
        Op::Set(v) => format!("SET {}", s(v)),
        Op::Push { left, values } => {
            let vs: Vec<_> = values.iter().map(|v| s(v)).collect();
            format!("{} {}", if *left { "LPUSH" } else { "RPUSH" }, vs.join(" "))
        }
        Op::Exists => "EXISTS".into(),
        Op::Pop { left } => (if *left { "BLPOP" } else { "BRPOP" }).into(),
    }
}

fn show_frame(frame: &Frame) -> String {
    let s = |v: &[u8]| String::from_utf8_lossy(v).into_owned();
    match frame {
        Frame::Simple(t) => t.clone(),
        Frame::Error(t) => format!("(error) {t}"),
        Frame::Integer(n) => format!("(integer) {n}"),
        Frame::Bulk(v) => format!("{:?}", s(v)),
        Frame::NullBulk | Frame::NullArray => "(nil)".into(),
        Frame::Array(items) => format!(
            "[{}]",
            items.iter().map(show_frame).collect::<Vec<_>>().join(", ")
        ),
    }
}
