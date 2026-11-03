//! Per-connection state and command dispatch.
//!
//! A [`Session`] belongs to exactly one client connection. It remembers which
//! database the client selected and whether SELECT is still allowed. It does
//! no I/O: it takes a parsed command and returns an [`Outcome`], either the
//! reply [`Frame`] or "this client is now blocked".
//!
//! Supported: PING, SELECT, GET, SET, EXISTS, LPUSH, RPUSH, BLPOP, BRPOP.
//! Every data command calls [`Session::close_select_window`] as soon as it
//! is recognized, even if it then fails on its arguments.
//!
//! Each data command locks its database exactly once (see [`crate::db`]):
//! that critical section is the command's linearization point. A BLPOP that
//! blocks releases the lock before returning; the waiting happens in
//! `handle_connection` with no lock held.

use std::time::{Duration, Instant};

use tokio::sync::oneshot;

use crate::db::{BPop, End, Served, Store, WaiterId, WrongType};
use crate::resp::{Frame, parse_int};

/// Most keys one BLPOP/BRPOP may wait on (course rule; Redis has no limit).
pub const MAX_BLOCKING_KEYS: usize = 5;

/// What the connection should do after a command.
#[derive(Debug)]
pub enum Outcome {
    /// Send this reply.
    Reply(Frame),
    /// The client is registered as waiter `id` in database `db`. Wait (with
    /// no lock held) until a push sends an element through `rx`, or until
    /// `deadline` (`None` = forever), then reply.
    Block {
        /// The database the client is blocked in.
        db: usize,
        /// Its waiter id in that database, for `Db::cancel`.
        id: WaiterId,
        /// Where a push will send the `(key, element)`.
        rx: oneshot::Receiver<Served>,
        /// When to give up and reply nil (`None` = never).
        deadline: Option<Instant>,
    },
}

impl From<Frame> for Outcome {
    fn from(frame: Frame) -> Self {
        Outcome::Reply(frame)
    }
}

/// Number of independent databases (namespaces), numbered `0..NUM_DBS`.
pub const NUM_DBS: usize = 16;

/// One client connection's state: its database and whether SELECT is
/// still allowed.
#[derive(Debug)]
pub struct Session {
    db: usize,
    select_allowed: bool,
}

impl Default for Session {
    fn default() -> Self {
        Self::new()
    }
}

impl Session {
    /// A fresh connection: database 0, SELECT still allowed.
    pub fn new() -> Self {
        Session {
            db: 0,
            select_allowed: true,
        }
    }

    /// The database this client works in.
    pub fn db(&self) -> usize {
        self.db
    }

    /// Whether a SELECT would still be accepted.
    pub fn select_allowed(&self) -> bool {
        self.select_allowed
    }

    /// Mark the start of the session as over. Called by a successful SELECT
    /// and by every database command, whether or not it succeeds.
    pub fn close_select_window(&mut self) {
        self.select_allowed = false;
    }

    /// Run one command and produce its reply. `args` must be non-empty.
    ///
    /// Every command checks the number of arguments before it indexes
    /// `args`, so the `args[i]` below cannot go out of bounds.
    pub fn handle(&mut self, store: &Store, args: &[Vec<u8>]) -> Outcome {
        let Some(name) = args.first() else {
            return Frame::error("ERR empty command").into();
        };
        let name = String::from_utf8_lossy(name).to_ascii_uppercase();
        let reply = match name.as_str() {
            "PING" => ping(args),
            "SELECT" => self.select(args),
            "GET" => self.get(store, args),
            "SET" => self.set(store, args),
            "EXISTS" => self.exists(store, args),
            "LPUSH" => self.push(store, args, End::Left),
            "RPUSH" => self.push(store, args, End::Right),
            "BLPOP" => return self.bpop(store, args, End::Left),
            "BRPOP" => return self.bpop(store, args, End::Right),
            _ => unknown_command(args),
        };
        reply.into()
    }

    /// `GET key`: the string, nil if missing, WRONGTYPE for a list.
    fn get(&mut self, store: &Store, args: &[Vec<u8>]) -> Frame {
        self.close_select_window();
        if args.len() != 2 {
            return wrong_arity("get");
        }
        match store.lock(self.db).get(&args[1]) {
            Ok(Some(value)) => Frame::Bulk(value),
            Ok(None) => Frame::NullBulk,
            Err(WrongType) => wrong_type(),
        }
    }

    /// `SET key value`, no options. Overwrites a key of any type.
    fn set(&mut self, store: &Store, args: &[Vec<u8>]) -> Frame {
        self.close_select_window();
        match args.len() {
            0..=2 => return wrong_arity("set"),
            3 => {}
            // Real SET would read the extra words as options (EX, NX, ...).
            _ => return Frame::error("ERR syntax error"),
        }
        store.lock(self.db).set(args[1].clone(), args[2].clone());
        Frame::ok()
    }

    /// `EXISTS key [key ...]`: how many exist, duplicates counted. All keys
    /// are read under one lock, so the answer is one atomic snapshot.
    fn exists(&mut self, store: &Store, args: &[Vec<u8>]) -> Frame {
        self.close_select_window();
        if args.len() < 2 {
            return wrong_arity("exists");
        }
        Frame::Integer(store.lock(self.db).exists(&args[1..]))
    }

    /// `LPUSH` / `RPUSH key value [value ...]`: the list's new length.
    fn push(&mut self, store: &Store, args: &[Vec<u8>], end: End) -> Frame {
        self.close_select_window();
        if args.len() < 3 {
            return wrong_arity(match end {
                End::Left => "lpush",
                End::Right => "rpush",
            });
        }
        match store.lock(self.db).push(&args[1], &args[2..], end) {
            Ok(len) => Frame::Integer(len),
            Err(WrongType) => wrong_type(),
        }
    }

    /// `BLPOP` / `BRPOP key [key ...] timeout`: pop from the first non-empty
    /// list, or block. Errors are checked in this order: arity, key count,
    /// timeout, then (under the lock) WRONGTYPE.
    fn bpop(&mut self, store: &Store, args: &[Vec<u8>], end: End) -> Outcome {
        self.close_select_window();
        let name = match end {
            End::Left => "blpop",
            End::Right => "brpop",
        };
        if args.len() < 3 {
            return wrong_arity(name).into();
        }
        // args = [name, key.., timeout] with len >= 3: keys are 1..len-1.
        let (keys, timeout) = args[1..].split_at(args.len() - 2);
        if keys.len() > MAX_BLOCKING_KEYS {
            return Frame::error(format!(
                "ERR too many keys for '{name}' command (at most {MAX_BLOCKING_KEYS})"
            ))
            .into();
        }
        let deadline = match parse_timeout(&timeout[0]) {
            Ok(deadline) => deadline,
            Err(reply) => return reply.into(),
        };
        // The guard is dropped when this statement ends, before we return:
        // a blocked client never holds the lock while it waits.
        let result = store.lock(self.db).bpop(keys, end);
        match result {
            BPop::Popped(key, value) => key_value(key, value).into(),
            BPop::WrongType => wrong_type().into(),
            BPop::Blocked(id, rx) => Outcome::Block {
                db: self.db,
                id,
                rx,
                deadline,
            },
        }
    }

    /// `SELECT index`. Only valid as the start of a session; see README.
    fn select(&mut self, args: &[Vec<u8>]) -> Frame {
        if args.len() != 2 {
            return wrong_arity("select");
        }
        if !self.select_allowed {
            return Frame::error(
                "ERR SELECT is only allowed at the start of a session, before any other database command",
            );
        }
        let Some(index) = parse_int(&args[1]) else {
            return Frame::error("ERR value is not an integer or out of range");
        };
        let Some(index) = usize::try_from(index).ok().filter(|&i| i < NUM_DBS) else {
            return Frame::error("ERR DB index is out of range");
        };
        self.db = index;
        self.close_select_window();
        Frame::ok()
    }
}

/// `PING [message]`. Touches no database, so it never closes the SELECT window.
fn ping(args: &[Vec<u8>]) -> Frame {
    match args.len() {
        1 => Frame::Simple("PONG".to_string()),
        2 => Frame::Bulk(args[1].clone()),
        _ => wrong_arity("ping"),
    }
}

/// `ERR wrong number of arguments for '<command>' command`.
pub fn wrong_arity(command: &str) -> Frame {
    Frame::error(format!(
        "ERR wrong number of arguments for '{command}' command"
    ))
}

/// The `WRONGTYPE` error, worded as in Redis.
pub fn wrong_type() -> Frame {
    Frame::error("WRONGTYPE Operation against a key holding the wrong kind of value")
}

/// The reply to a successful BLPOP/BRPOP: `[key, element]`.
pub fn key_value(key: Vec<u8>, value: Vec<u8>) -> Frame {
    Frame::Array(vec![Frame::Bulk(key), Frame::Bulk(value)])
}

const TIMEOUT_NOT_FLOAT: &str = "ERR timeout is not a float or out of range";

/// Parse a BLPOP/BRPOP timeout in seconds into a deadline (`None` = wait
/// forever, for a timeout of 0).
///
/// Never uses `Duration::from_secs_f64`, which panics on huge values (and a
/// panic aborts the server).
fn parse_timeout(raw: &[u8]) -> Result<Option<Instant>, Frame> {
    let secs: f64 = std::str::from_utf8(raw)
        .ok()
        .and_then(|text| text.parse().ok())
        // Rust accepts "inf" and "nan"; a timeout must be a real number.
        .filter(|t: &f64| t.is_finite())
        .ok_or_else(|| Frame::error(TIMEOUT_NOT_FLOAT))?;
    if secs < 0.0 {
        return Err(Frame::error("ERR timeout is negative"));
    }
    if secs == 0.0 {
        return Ok(None); // also -0.0
    }
    let duration =
        Duration::try_from_secs_f64(secs).map_err(|_| Frame::error(TIMEOUT_NOT_FLOAT))?;
    // So far in the future that it can't be represented: same as forever.
    Ok(Instant::now().checked_add(duration))
}

/// Same wording as Redis (checked against 8.x by `tests/differential.rs`),
/// so client libraries recognise it. With no arguments there is no "with
/// args" part.
fn unknown_command(args: &[Vec<u8>]) -> Frame {
    let mut msg = format!("ERR unknown command '{}'", shorten(&args[0]));
    if args.len() > 1 {
        msg.push_str(", with args beginning with: ");
    }
    for arg in args.iter().skip(1).take(16) {
        msg.push_str(&format!("'{}' ", shorten(arg)));
    }
    Frame::error(msg)
}

fn shorten(bytes: &[u8]) -> String {
    let text = String::from_utf8_lossy(bytes);
    if text.chars().count() > 128 {
        text.chars().take(128).collect::<String>() + "..."
    } else {
        text.into_owned()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::resp::Command;

    /// Run against a throwaway store (fine for PING/SELECT).
    fn run(session: &mut Session, words: &[&str]) -> Frame {
        run_in(session, &Store::new(), words)
    }

    fn run_in(session: &mut Session, store: &Store, words: &[&str]) -> Frame {
        match outcome(session, store, words) {
            Outcome::Reply(frame) => frame,
            other => panic!("expected a reply, got {other:?}"),
        }
    }

    fn outcome(session: &mut Session, store: &Store, words: &[&str]) -> Outcome {
        let args: Command = words.iter().map(|w| w.as_bytes().to_vec()).collect();
        session.handle(store, &args)
    }

    fn is_err(frame: &Frame, prefix: &str) -> bool {
        matches!(frame, Frame::Error(msg) if msg.starts_with(prefix))
    }

    #[test]
    fn ping_forms() {
        let mut s = Session::new();
        assert_eq!(run(&mut s, &["PING"]), Frame::Simple("PONG".into()));
        assert_eq!(run(&mut s, &["ping", "hi"]), Frame::bulk("hi"));
        assert_eq!(run(&mut s, &["PiNg", ""]), Frame::bulk(""));
        assert!(is_err(
            &run(&mut s, &["PING", "a", "b"]),
            "ERR wrong number of arguments for 'ping'"
        ));
    }

    #[test]
    fn default_db_is_zero() {
        assert_eq!(Session::new().db(), 0);
    }

    #[test]
    fn select_first_command_works() {
        let mut s = Session::new();
        assert_eq!(run(&mut s, &["SELECT", "15"]), Frame::ok());
        assert_eq!(s.db(), 15);
        assert!(!s.select_allowed());
    }

    #[test]
    fn select_only_once() {
        let mut s = Session::new();
        assert_eq!(run(&mut s, &["select", "3"]), Frame::ok());
        assert!(is_err(
            &run(&mut s, &["SELECT", "4"]),
            "ERR SELECT is only allowed"
        ));
        assert_eq!(s.db(), 3);
    }

    #[test]
    fn ping_and_errors_keep_select_window_open() {
        let mut s = Session::new();
        run(&mut s, &["PING"]);
        run(&mut s, &["COMMAND", "DOCS"]);
        assert!(is_err(&run(&mut s, &["SELECT"]), "ERR wrong number"));
        assert!(is_err(
            &run(&mut s, &["SELECT", "abc"]),
            "ERR value is not an integer"
        ));
        assert!(is_err(
            &run(&mut s, &["SELECT", "16"]),
            "ERR DB index is out of range"
        ));
        assert!(is_err(
            &run(&mut s, &["SELECT", "-1"]),
            "ERR DB index is out of range"
        ));
        assert!(is_err(
            &run(&mut s, &["SELECT", "1.5"]),
            "ERR value is not an integer"
        ));
        assert_eq!(s.db(), 0);
        assert_eq!(run(&mut s, &["SELECT", "2"]), Frame::ok());
        assert_eq!(s.db(), 2);
    }

    #[test]
    fn database_command_closes_window() {
        let mut s = Session::new();
        s.close_select_window(); // what GET/SET/... do
        assert!(is_err(
            &run(&mut s, &["SELECT", "1"]),
            "ERR SELECT is only allowed"
        ));
        assert_eq!(s.db(), 0);
    }

    #[test]
    fn bpop_argument_errors() {
        let store = Store::new();
        let mut s = Session::new();
        let mut run = |words: &[&str]| run_in(&mut s, &store, words);
        assert!(is_err(
            &run(&["BLPOP"]),
            "ERR wrong number of arguments for 'blpop' command"
        ));
        assert!(is_err(
            &run(&["BRPOP", "a"]),
            "ERR wrong number of arguments for 'brpop' command"
        ));
        assert_eq!(
            run(&["BLPOP", "1", "2", "3", "4", "5", "6", "0"]),
            Frame::error("ERR too many keys for 'blpop' command (at most 5)")
        );
        assert_eq!(
            run(&["brpop", "1", "2", "3", "4", "5", "6", "abc"]),
            Frame::error("ERR too many keys for 'brpop' command (at most 5)"),
            "key count is checked before the timeout"
        );
        assert_eq!(
            run(&["BLPOP", "a", "-1"]),
            Frame::error("ERR timeout is negative")
        );
        assert_eq!(
            run(&["BLPOP", "a", "-0.001"]),
            Frame::error("ERR timeout is negative")
        );
        for bad in [
            "abc", "nan", "NaN", "inf", "-inf", "infinity", "1e400", "1e999999", " 1", "1 ", "",
            "0x10", "1e300",
        ] {
            assert_eq!(
                run(&["BLPOP", "a", bad]),
                Frame::error(TIMEOUT_NOT_FLOAT),
                "timeout {bad:?}"
            );
        }
    }

    #[test]
    fn timeout_is_parsed_before_keys_are_looked_at() {
        let store = Store::new();
        store
            .lock(0)
            .push(b"a", &[b"x".to_vec()], End::Right)
            .unwrap();
        let mut s = Session::new();
        assert_eq!(
            run_in(&mut s, &store, &["BLPOP", "a", "abc"]),
            Frame::error(TIMEOUT_NOT_FLOAT)
        );
        assert_eq!(
            store.lock(0).exists(&[b"a".to_vec()]),
            1,
            "nothing was popped"
        );
    }

    #[test]
    fn valid_timeouts() {
        assert_eq!(parse_timeout(b"0"), Ok(None));
        assert_eq!(parse_timeout(b"0.0"), Ok(None));
        assert_eq!(parse_timeout(b"-0"), Ok(None));
        for ok in ["1e-1", ".05", "0.05", "1", "2.5", "+3", "1e-300"] {
            assert!(
                matches!(parse_timeout(ok.as_bytes()), Ok(Some(_))),
                "timeout {ok:?}"
            );
        }
        let before = Instant::now();
        let Ok(Some(deadline)) = parse_timeout(b"1.5") else {
            panic!()
        };
        let wait = deadline - before;
        assert!(
            wait >= Duration::from_millis(1500) && wait < Duration::from_millis(1600),
            "{wait:?}"
        );
        // Huge but representable as a Duration: either a far deadline or forever.
        assert!(parse_timeout(b"1e15").is_ok());
    }

    #[test]
    fn bpop_pops_or_blocks() {
        let store = Store::new();
        store
            .lock(3)
            .push(b"q", &[b"a".to_vec(), b"b".to_vec()], End::Right)
            .unwrap();
        let mut s = Session::new();
        assert_eq!(run_in(&mut s, &store, &["SELECT", "3"]), Frame::ok());
        assert_eq!(
            run_in(&mut s, &store, &["BRPOP", "q", "0"]),
            key_value(b"q".to_vec(), b"b".to_vec())
        );
        assert_eq!(
            run_in(&mut s, &store, &["blpop", "q", "0"]),
            key_value(b"q".to_vec(), b"a".to_vec())
        );
        match outcome(&mut s, &store, &["BLPOP", "q", "0"]) {
            Outcome::Block {
                db: 3,
                deadline: None,
                ..
            } => {}
            other => panic!("expected to block forever in db 3, got {other:?}"),
        }
        assert_eq!(store.lock(3).blocked_count(), 1);
        assert_eq!(store.lock(0).blocked_count(), 0);
    }

    #[test]
    fn every_data_command_closes_window_even_on_bad_arity() {
        for name in [
            "GET", "SET", "EXISTS", "LPUSH", "RPUSH", "BLPOP", "BRPOP", "get",
        ] {
            let mut s = Session::new();
            assert!(is_err(&run(&mut s, &[name]), "ERR wrong number"), "{name}");
            assert!(!s.select_allowed(), "{name} left the SELECT window open");
        }
    }

    #[test]
    fn data_commands_use_the_selected_db() {
        let store = Store::new();
        let mut a = Session::new();
        assert_eq!(run_in(&mut a, &store, &["SELECT", "5"]), Frame::ok());
        assert_eq!(run_in(&mut a, &store, &["SET", "k", "v"]), Frame::ok());
        assert_eq!(run_in(&mut a, &store, &["GET", "k"]), Frame::bulk("v"));
        let mut b = Session::new();
        assert_eq!(run_in(&mut b, &store, &["GET", "k"]), Frame::NullBulk);
        assert_eq!(store.lock(5).get(b"k"), Ok(Some(b"v".to_vec())));
    }

    #[test]
    fn data_command_replies() {
        let store = Store::new();
        let mut s = Session::new();
        assert_eq!(
            run_in(&mut s, &store, &["RPUSH", "L", "a", "b", "c"]),
            Frame::Integer(3)
        );
        assert_eq!(
            run_in(&mut s, &store, &["lpush", "L", "x", "y"]),
            Frame::Integer(5)
        );
        assert_eq!(run_in(&mut s, &store, &["GET", "L"]), wrong_type());
        assert_eq!(
            run_in(&mut s, &store, &["EXISTS", "L", "L", "nope"]),
            Frame::Integer(2)
        );
        assert_eq!(
            run_in(&mut s, &store, &["SET", "k", "v", "EX"]),
            Frame::error("ERR syntax error")
        );
        assert!(is_err(
            &run_in(&mut s, &store, &["SET", "k"]),
            "ERR wrong number of arguments for 'set'"
        ));
        assert!(is_err(
            &run_in(&mut s, &store, &["LPUSH", "k"]),
            "ERR wrong number of arguments for 'lpush'"
        ));
    }

    #[test]
    fn unknown_command_matches_redis_wording() {
        let mut s = Session::new();
        assert_eq!(
            run(&mut s, &["FOO", "a", "b"]),
            Frame::error("ERR unknown command 'FOO', with args beginning with: 'a' 'b' ")
        );
        assert_eq!(
            run(&mut s, &["foo"]),
            Frame::error("ERR unknown command 'foo'")
        );
    }
}
