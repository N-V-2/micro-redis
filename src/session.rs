//! Per-connection state and command dispatch.
//!
//! A [`Session`] belongs to exactly one client connection. It remembers which
//! database the client selected and whether SELECT is still allowed. It does
//! no I/O: it takes a parsed command and returns the reply [`Frame`].
//!
//! Day 1 supports PING and SELECT. The data commands (GET, SET, EXISTS,
//! LPUSH, RPUSH, BLPOP, BRPOP) arrive on Days 2 and 3. Each of them must
//! call [`Session::close_select_window`] when it runs.

use crate::resp::{parse_int, Frame};

/// Number of independent databases (namespaces), numbered `0..NUM_DBS`.
pub const NUM_DBS: usize = 16;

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
        Session { db: 0, select_allowed: true }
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
    pub fn handle(&mut self, args: &[Vec<u8>]) -> Frame {
        let Some(name) = args.first() else {
            return Frame::error("ERR empty command");
        };
        let name = String::from_utf8_lossy(name).to_ascii_uppercase();
        match name.as_str() {
            "PING" => ping(args),
            "SELECT" => self.select(args),
            _ => unknown_command(args),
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
        if !(0..NUM_DBS as i64).contains(&index) {
            return Frame::error("ERR DB index is out of range");
        }
        self.db = index as usize;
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

pub fn wrong_arity(command: &str) -> Frame {
    Frame::error(format!("ERR wrong number of arguments for '{command}' command"))
}

/// Same wording as Redis, so client libraries recognise it.
fn unknown_command(args: &[Vec<u8>]) -> Frame {
    let mut msg = format!("ERR unknown command '{}', with args beginning with: ", shorten(&args[0]));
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

    fn run(session: &mut Session, words: &[&str]) -> Frame {
        let args: Command = words.iter().map(|w| w.as_bytes().to_vec()).collect();
        session.handle(&args)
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
        assert!(is_err(&run(&mut s, &["PING", "a", "b"]), "ERR wrong number of arguments for 'ping'"));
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
        assert!(is_err(&run(&mut s, &["SELECT", "4"]), "ERR SELECT is only allowed"));
        assert_eq!(s.db(), 3);
    }

    #[test]
    fn ping_and_errors_keep_select_window_open() {
        let mut s = Session::new();
        run(&mut s, &["PING"]);
        run(&mut s, &["COMMAND", "DOCS"]);
        assert!(is_err(&run(&mut s, &["SELECT"]), "ERR wrong number"));
        assert!(is_err(&run(&mut s, &["SELECT", "abc"]), "ERR value is not an integer"));
        assert!(is_err(&run(&mut s, &["SELECT", "16"]), "ERR DB index is out of range"));
        assert!(is_err(&run(&mut s, &["SELECT", "-1"]), "ERR DB index is out of range"));
        assert!(is_err(&run(&mut s, &["SELECT", "1.5"]), "ERR value is not an integer"));
        assert_eq!(s.db(), 0);
        assert_eq!(run(&mut s, &["SELECT", "2"]), Frame::ok());
        assert_eq!(s.db(), 2);
    }

    #[test]
    fn database_command_closes_window() {
        let mut s = Session::new();
        s.close_select_window(); // what GET/SET/... will do on Day 2
        assert!(is_err(&run(&mut s, &["SELECT", "1"]), "ERR SELECT is only allowed"));
        assert_eq!(s.db(), 0);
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
            Frame::error("ERR unknown command 'foo', with args beginning with: ")
        );
    }
}
