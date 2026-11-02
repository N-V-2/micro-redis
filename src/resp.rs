//! RESP2 (REdis Serialization Protocol, version 2).
//!
//! This module is pure `std`: no I/O and no async. It turns bytes into
//! commands and replies into bytes, which keeps it easy to unit-test.
//!
//! * [`parse_command`] parses what a *client* sends: either a multibulk
//!   request (`*2\r\n$4\r\nPING\r\n$2\r\nhi\r\n`, what redis-cli sends) or an
//!   inline command (`PING hi\r\n`, what you type in telnet/nc).
//! * [`Frame`] is a reply; [`Frame::encode`] writes it to the wire.
//! * [`parse_frame`] parses any RESP2 value. The server never needs it, but
//!   tests (and a future history recorder) use it as a client.

use std::fmt;

/// Largest bulk string we accept (same limit as Redis' `proto-max-bulk-len`).
pub const MAX_BULK_LEN: i64 = 512 * 1024 * 1024;
/// Largest number of arguments in one request (Redis uses 1024*1024 too).
pub const MAX_ARRAY_LEN: i64 = 1024 * 1024;
/// Longest header line or inline command we buffer before giving up.
pub const MAX_INLINE_LEN: usize = 64 * 1024;

/// A parsed client request: the command name followed by its arguments,
/// all binary-safe.
pub type Command = Vec<Vec<u8>>;

/// A RESP2 value.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Frame {
    /// `+OK\r\n`
    Simple(String),
    /// `-ERR something\r\n`. The message includes its prefix (`ERR`, `WRONGTYPE`, ...).
    Error(String),
    /// `:42\r\n`
    Integer(i64),
    /// `$5\r\nhello\r\n`
    Bulk(Vec<u8>),
    /// `$-1\r\n` (GET on a missing key)
    NullBulk,
    /// `*2\r\n...`
    Array(Vec<Frame>),
    /// `*-1\r\n` (BLPOP timing out)
    NullArray,
}

impl Frame {
    pub fn ok() -> Frame {
        Frame::Simple("OK".to_string())
    }

    /// An error reply. Pass the full message, e.g. `"ERR syntax error"`.
    pub fn error(msg: impl Into<String>) -> Frame {
        Frame::Error(msg.into())
    }

    pub fn bulk(data: impl Into<Vec<u8>>) -> Frame {
        Frame::Bulk(data.into())
    }

    /// Build a request the way redis-cli does: an array of bulk strings.
    pub fn command<A: AsRef<[u8]>>(args: &[A]) -> Frame {
        Frame::Array(args.iter().map(|a| Frame::Bulk(a.as_ref().to_vec())).collect())
    }

    /// Append the wire encoding of `self` to `out`.
    pub fn encode(&self, out: &mut Vec<u8>) {
        match self {
            Frame::Simple(s) => {
                out.push(b'+');
                push_line_safe(out, s);
            }
            Frame::Error(s) => {
                out.push(b'-');
                push_line_safe(out, s);
            }
            Frame::Integer(n) => {
                out.push(b':');
                out.extend_from_slice(n.to_string().as_bytes());
                out.extend_from_slice(b"\r\n");
            }
            Frame::Bulk(data) => {
                out.push(b'$');
                out.extend_from_slice(data.len().to_string().as_bytes());
                out.extend_from_slice(b"\r\n");
                out.extend_from_slice(data);
                out.extend_from_slice(b"\r\n");
            }
            Frame::NullBulk => out.extend_from_slice(b"$-1\r\n"),
            Frame::Array(items) => {
                out.push(b'*');
                out.extend_from_slice(items.len().to_string().as_bytes());
                out.extend_from_slice(b"\r\n");
                for item in items {
                    item.encode(out);
                }
            }
            Frame::NullArray => out.extend_from_slice(b"*-1\r\n"),
        }
    }

    pub fn to_bytes(&self) -> Vec<u8> {
        let mut out = Vec::new();
        self.encode(&mut out);
        out
    }
}

/// Simple strings and errors cannot contain CR or LF; replace them with
/// spaces (this is what Redis does for error messages too).
fn push_line_safe(out: &mut Vec<u8>, s: &str) {
    out.extend(s.bytes().map(|b| if b == b'\r' || b == b'\n' { b' ' } else { b }));
    out.extend_from_slice(b"\r\n");
}

/// The client sent bytes that are not valid RESP. Like Redis, the server
/// replies with this error and then closes the connection.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ProtocolError(pub String);

impl fmt::Display for ProtocolError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "ERR Protocol error: {}", self.0)
    }
}

impl std::error::Error for ProtocolError {}

fn proto_err<T>(msg: impl Into<String>) -> Result<T, ProtocolError> {
    Err(ProtocolError(msg.into()))
}

/// Result of a parse attempt on a byte buffer:
/// * `Ok(Some((value, n)))`: a complete value that used the first `n` bytes.
/// * `Ok(None)`: the buffer holds only part of a value; read more bytes.
/// * `Err(_)`: the bytes can never become a valid value.
pub type ParseResult<T> = Result<Option<(T, usize)>, ProtocolError>;

/// Parse one client request from the front of `buf`.
///
/// An empty request (a blank inline line, or `*0\r\n`) parses as an empty
/// `Vec`; the caller should skip it without replying, as Redis does.
pub fn parse_command(buf: &[u8]) -> ParseResult<Command> {
    match buf.first() {
        None => Ok(None),
        Some(b'*') => parse_multibulk(buf),
        Some(_) => parse_inline(buf),
    }
}

fn parse_multibulk(buf: &[u8]) -> ParseResult<Command> {
    let Some((count, mut pos)) = read_header_int(buf, 0, "multibulk count")? else {
        return Ok(None);
    };
    if count > MAX_ARRAY_LEN {
        return proto_err("invalid multibulk length");
    }
    if count <= 0 {
        return Ok(Some((Vec::new(), pos)));
    }
    // Don't trust `count` for the allocation size; it comes from the client.
    let mut args = Vec::with_capacity(count.min(64) as usize);
    for _ in 0..count {
        match buf.get(pos) {
            None => return Ok(None),
            Some(b'$') => {}
            Some(&b) => return proto_err(format!("expected '$', got '{}'", printable(b))),
        }
        let Some((len, start)) = read_header_int(buf, pos, "bulk length")? else {
            return Ok(None);
        };
        if !(0..=MAX_BULK_LEN).contains(&len) {
            return proto_err("invalid bulk length");
        }
        let end = start + len as usize;
        if buf.len() < end + 2 {
            return Ok(None);
        }
        if &buf[end..end + 2] != b"\r\n" {
            return proto_err("bulk string not terminated by CRLF");
        }
        args.push(buf[start..end].to_vec());
        pos = end + 2;
    }
    Ok(Some((args, pos)))
}

fn parse_inline(buf: &[u8]) -> ParseResult<Command> {
    let Some(nl) = buf.iter().position(|&b| b == b'\n') else {
        if buf.len() > MAX_INLINE_LEN {
            return proto_err("too big inline request");
        }
        return Ok(None);
    };
    let mut line = &buf[..nl];
    if let Some(stripped) = line.strip_suffix(b"\r") {
        line = stripped;
    }
    let args = line
        .split(|b| matches!(b, b' ' | b'\t'))
        .filter(|word| !word.is_empty())
        .map(|word| word.to_vec())
        .collect();
    Ok(Some((args, nl + 1)))
}

/// `buf[at]` is a type byte (`*`, `$`, `:`) followed by an integer and CRLF.
/// Returns the integer and the position just after the CRLF.
fn read_header_int(buf: &[u8], at: usize, what: &str) -> ParseResult<i64> {
    let Some(cr) = find_crlf(buf, at + 1) else {
        if buf.len() - at > MAX_INLINE_LEN {
            return proto_err(format!("too big {what}"));
        }
        return Ok(None);
    };
    match parse_int(&buf[at + 1..cr]) {
        Some(n) => Ok(Some((n, cr + 2))),
        None => proto_err(format!("invalid {what}")),
    }
}

/// Index of the `\r` of the first `\r\n` at or after `from`.
fn find_crlf(buf: &[u8], from: usize) -> Option<usize> {
    if from >= buf.len() {
        return None;
    }
    buf[from..].windows(2).position(|w| w == b"\r\n").map(|p| p + from)
}

/// Strict decimal integer: optional `-`, at least one digit, nothing else.
pub fn parse_int(bytes: &[u8]) -> Option<i64> {
    let digits = bytes.strip_prefix(b"-").unwrap_or(bytes);
    if digits.is_empty() || !digits.iter().all(u8::is_ascii_digit) {
        return None;
    }
    std::str::from_utf8(bytes).ok()?.parse().ok()
}

fn printable(b: u8) -> char {
    if b.is_ascii_graphic() { b as char } else { '?' }
}

/// Parse any RESP2 value from the front of `buf` (client side).
pub fn parse_frame(buf: &[u8]) -> ParseResult<Frame> {
    let Some(&tag) = buf.first() else {
        return Ok(None);
    };
    match tag {
        b'+' | b'-' => {
            let Some(cr) = find_crlf(buf, 1) else {
                return Ok(None);
            };
            let text = String::from_utf8_lossy(&buf[1..cr]).into_owned();
            let frame = if tag == b'+' { Frame::Simple(text) } else { Frame::Error(text) };
            Ok(Some((frame, cr + 2)))
        }
        b':' => Ok(read_header_int(buf, 0, "integer")?.map(|(n, used)| (Frame::Integer(n), used))),
        b'$' => {
            let Some((len, start)) = read_header_int(buf, 0, "bulk length")? else {
                return Ok(None);
            };
            if len == -1 {
                return Ok(Some((Frame::NullBulk, start)));
            }
            if !(0..=MAX_BULK_LEN).contains(&len) {
                return proto_err("invalid bulk length");
            }
            let end = start + len as usize;
            if buf.len() < end + 2 {
                return Ok(None);
            }
            if &buf[end..end + 2] != b"\r\n" {
                return proto_err("bulk string not terminated by CRLF");
            }
            Ok(Some((Frame::Bulk(buf[start..end].to_vec()), end + 2)))
        }
        b'*' => {
            let Some((count, mut pos)) = read_header_int(buf, 0, "array length")? else {
                return Ok(None);
            };
            if count == -1 {
                return Ok(Some((Frame::NullArray, pos)));
            }
            if !(0..=MAX_ARRAY_LEN).contains(&count) {
                return proto_err("invalid array length");
            }
            let mut items = Vec::with_capacity(count.min(64) as usize);
            for _ in 0..count {
                let Some((item, used)) = parse_frame(&buf[pos..])? else {
                    return Ok(None);
                };
                items.push(item);
                pos += used;
            }
            Ok(Some((Frame::Array(items), pos)))
        }
        other => proto_err(format!("unknown type byte '{}'", printable(other))),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn cmd(buf: &[u8]) -> ParseResult<Command> {
        parse_command(buf)
    }

    fn args(words: &[&str]) -> Command {
        words.iter().map(|w| w.as_bytes().to_vec()).collect()
    }

    #[test]
    fn multibulk_basic() {
        let raw = b"*2\r\n$4\r\nPING\r\n$5\r\nhello\r\n";
        assert_eq!(cmd(raw), Ok(Some((args(&["PING", "hello"]), raw.len()))));
    }

    #[test]
    fn multibulk_leaves_following_bytes() {
        let raw = b"*1\r\n$4\r\nPING\r\n*1\r\n$4\r\nPI";
        assert_eq!(cmd(raw), Ok(Some((args(&["PING"]), 14))));
    }

    #[test]
    fn multibulk_every_prefix_is_incomplete() {
        let raw = b"*3\r\n$3\r\nSET\r\n$1\r\nk\r\n$5\r\nvalue\r\n";
        for cut in 0..raw.len() {
            assert_eq!(cmd(&raw[..cut]), Ok(None), "prefix of length {cut}");
        }
        assert!(cmd(raw).unwrap().is_some());
    }

    #[test]
    fn multibulk_is_binary_safe() {
        let raw = b"*2\r\n$3\r\nSET\r\n$6\r\na\r\n\0\xffb\r\n";
        let (parsed, used) = cmd(raw).unwrap().unwrap();
        assert_eq!(used, raw.len());
        assert_eq!(parsed[1], b"a\r\n\0\xffb".to_vec());
    }

    #[test]
    fn multibulk_empty_bulk_and_empty_array() {
        let raw = b"*2\r\n$4\r\nPING\r\n$0\r\n\r\n";
        assert_eq!(cmd(raw), Ok(Some((args(&["PING", ""]), raw.len()))));
        assert_eq!(cmd(b"*0\r\n"), Ok(Some((vec![], 4))));
        assert_eq!(cmd(b"*-1\r\n"), Ok(Some((vec![], 5))));
    }

    #[test]
    fn multibulk_errors() {
        assert!(cmd(b"*x\r\n").is_err());
        assert!(cmd(b"*+1\r\n").is_err());
        assert!(cmd(b"*1\r\n+PING\r\n").is_err());
        assert!(cmd(b"*1\r\n$-1\r\n").is_err());
        assert!(cmd(b"*1\r\n$abc\r\n").is_err());
        assert!(cmd(b"*1\r\n$4\r\nPINGxx").is_err());
        assert!(cmd(b"*99999999999\r\n").is_err());
        assert!(cmd(b"*1\r\n$999999999999\r\n").is_err());
    }

    #[test]
    fn header_without_crlf_is_bounded() {
        let mut raw = b"*".to_vec();
        raw.extend(std::iter::repeat_n(b'1', MAX_INLINE_LEN + 10));
        assert!(cmd(&raw).is_err());
    }

    #[test]
    fn inline_commands() {
        assert_eq!(cmd(b"PING\r\n"), Ok(Some((args(&["PING"]), 6))));
        assert_eq!(cmd(b"ping\n"), Ok(Some((args(&["ping"]), 5))));
        assert_eq!(cmd(b"  SET  k\tv \r\n"), Ok(Some((args(&["SET", "k", "v"]), 13))));
        assert_eq!(cmd(b"\r\n"), Ok(Some((vec![], 2))));
        assert_eq!(cmd(b"PIN"), Ok(None));
    }

    #[test]
    fn inline_too_long() {
        let raw = vec![b'a'; MAX_INLINE_LEN + 1];
        assert!(cmd(&raw).is_err());
    }

    #[test]
    fn encode_all_frame_kinds() {
        assert_eq!(Frame::ok().to_bytes(), b"+OK\r\n");
        assert_eq!(Frame::error("ERR bad").to_bytes(), b"-ERR bad\r\n");
        assert_eq!(Frame::error("ERR a\r\nb").to_bytes(), b"-ERR a  b\r\n");
        assert_eq!(Frame::Integer(-7).to_bytes(), b":-7\r\n");
        assert_eq!(Frame::bulk("hi").to_bytes(), b"$2\r\nhi\r\n");
        assert_eq!(Frame::bulk("").to_bytes(), b"$0\r\n\r\n");
        assert_eq!(Frame::NullBulk.to_bytes(), b"$-1\r\n");
        assert_eq!(Frame::NullArray.to_bytes(), b"*-1\r\n");
        assert_eq!(
            Frame::Array(vec![Frame::bulk("k"), Frame::bulk("v")]).to_bytes(),
            b"*2\r\n$1\r\nk\r\n$1\r\nv\r\n"
        );
    }

    #[test]
    fn frames_round_trip() {
        let frames = vec![
            Frame::ok(),
            Frame::error("WRONGTYPE nope"),
            Frame::Integer(0),
            Frame::Integer(i64::MIN),
            Frame::bulk(b"\r\n\0".to_vec()),
            Frame::NullBulk,
            Frame::NullArray,
            Frame::Array(vec![]),
            Frame::Array(vec![Frame::bulk("a"), Frame::Array(vec![Frame::Integer(1)]), Frame::NullBulk]),
        ];
        for f in frames {
            let bytes = f.to_bytes();
            assert_eq!(parse_frame(&bytes), Ok(Some((f.clone(), bytes.len()))), "{f:?}");
            for cut in 0..bytes.len() {
                assert_eq!(parse_frame(&bytes[..cut]), Ok(None), "{f:?} cut at {cut}");
            }
        }
    }

    #[test]
    fn command_frame_parses_as_command() {
        let bytes = Frame::command(&["BLPOP", "a", "b", "0.5"]).to_bytes();
        assert_eq!(cmd(&bytes), Ok(Some((args(&["BLPOP", "a", "b", "0.5"]), bytes.len()))));
    }

    #[test]
    fn strict_ints() {
        assert_eq!(parse_int(b"0"), Some(0));
        assert_eq!(parse_int(b"-12"), Some(-12));
        assert_eq!(parse_int(b"+1"), None);
        assert_eq!(parse_int(b""), None);
        assert_eq!(parse_int(b"-"), None);
        assert_eq!(parse_int(b"1.0"), None);
        assert_eq!(parse_int(b" 1"), None);
        assert_eq!(parse_int(b"99999999999999999999"), None);
    }
}
