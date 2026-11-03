//! Day 1: the server speaks RESP2, answers PING, enforces the SELECT rule,
//! and serves many clients at once.

mod common;

use std::time::Duration;

use common::{Client, assert_err, pong, start_server};
use micro_redis::resp::Frame;

#[tokio::test]
async fn ping_without_and_with_message() {
    let addr = start_server().await;
    let mut c = Client::connect(addr).await;
    assert_eq!(c.cmd(&["PING"]).await, pong());
    assert_eq!(
        c.cmd(&["ping", "hello world"]).await,
        Frame::bulk("hello world")
    );
    assert_eq!(c.cmd(&["PING", ""]).await, Frame::bulk(""));
    assert_err(
        &c.cmd(&["PING", "a", "b"]).await,
        "ERR wrong number of arguments",
    );
}

#[tokio::test]
async fn ping_is_binary_safe() {
    let addr = start_server().await;
    let mut c = Client::connect(addr).await;
    let payload: &[u8] = b"a\r\nb\0\xff";
    assert_eq!(
        c.cmd(&[b"PING".as_slice(), payload]).await,
        Frame::bulk(payload)
    );
}

#[tokio::test]
async fn inline_commands_work() {
    let addr = start_server().await;
    let mut c = Client::connect(addr).await;
    c.send_raw(b"PING\r\n").await;
    assert_eq!(c.read_frame().await, pong());
    c.send_raw(b"ping   hi\n").await;
    assert_eq!(c.read_frame().await, Frame::bulk("hi"));
}

#[tokio::test]
async fn command_split_across_tcp_writes() {
    let addr = start_server().await;
    let mut c = Client::connect(addr).await;
    let bytes = Frame::command(&["PING", "split"]).to_bytes();
    for byte in &bytes {
        c.send_raw(std::slice::from_ref(byte)).await;
        tokio::time::sleep(Duration::from_millis(2)).await;
    }
    assert_eq!(c.read_frame().await, Frame::bulk("split"));
}

#[tokio::test]
async fn blank_lines_are_ignored() {
    let addr = start_server().await;
    let mut c = Client::connect(addr).await;
    c.send_raw(b"\r\n\r\n*0\r\nPING\r\n").await;
    assert_eq!(c.read_frame().await, pong());
}

#[tokio::test]
async fn unknown_command_is_an_error_not_a_disconnect() {
    let addr = start_server().await;
    let mut c = Client::connect(addr).await;
    assert_err(
        &c.cmd(&["FLUSHALL"]).await,
        "ERR unknown command 'FLUSHALL'",
    );
    assert_eq!(c.cmd(&["PING"]).await, pong());
}

#[tokio::test]
async fn protocol_error_replies_then_closes() {
    let addr = start_server().await;
    let mut c = Client::connect(addr).await;
    c.send_raw(b"*1\r\n+PING\r\n").await;
    assert_err(&c.read_frame().await, "ERR Protocol error");
    assert!(c.is_closed_by_server().await);

    // The server itself is still fine.
    let mut other = Client::connect(addr).await;
    assert_eq!(other.cmd(&["PING"]).await, pong());
}

#[tokio::test]
async fn select_valid_index_first() {
    let addr = start_server().await;
    for db in ["0", "7", "15"] {
        let mut c = Client::connect(addr).await;
        assert_eq!(c.cmd(&["SELECT", db]).await, Frame::ok());
    }
}

#[tokio::test]
async fn select_twice_is_rejected() {
    let addr = start_server().await;
    let mut c = Client::connect(addr).await;
    assert_eq!(c.cmd(&["SELECT", "1"]).await, Frame::ok());
    assert_err(
        &c.cmd(&["SELECT", "2"]).await,
        "ERR SELECT is only allowed at the start",
    );
}

#[tokio::test]
async fn select_bad_arguments() {
    let addr = start_server().await;
    let mut c = Client::connect(addr).await;
    assert_err(
        &c.cmd(&["SELECT"]).await,
        "ERR wrong number of arguments for 'select'",
    );
    assert_err(
        &c.cmd(&["SELECT", "1", "2"]).await,
        "ERR wrong number of arguments",
    );
    assert_err(
        &c.cmd(&["SELECT", "16"]).await,
        "ERR DB index is out of range",
    );
    assert_err(
        &c.cmd(&["SELECT", "-1"]).await,
        "ERR DB index is out of range",
    );
    assert_err(
        &c.cmd(&["SELECT", "one"]).await,
        "ERR value is not an integer",
    );
    // None of those counted as the start of the session.
    assert_eq!(c.cmd(&["SELECT", "3"]).await, Frame::ok());
}

#[tokio::test]
async fn ping_before_select_is_allowed() {
    let addr = start_server().await;
    let mut c = Client::connect(addr).await;
    assert_eq!(c.cmd(&["PING"]).await, pong());
    assert_eq!(c.cmd(&["SELECT", "4"]).await, Frame::ok());
}

#[tokio::test]
async fn each_connection_has_its_own_session() {
    let addr = start_server().await;
    let mut a = Client::connect(addr).await;
    let mut b = Client::connect(addr).await;
    assert_eq!(a.cmd(&["SELECT", "1"]).await, Frame::ok());
    // b is a different session, so its SELECT window is still open.
    assert_eq!(b.cmd(&["SELECT", "2"]).await, Frame::ok());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn many_concurrent_clients() {
    let addr = start_server().await;
    let mut tasks = Vec::new();
    for id in 0..100 {
        tasks.push(tokio::spawn(async move {
            let mut c = Client::connect(addr).await;
            for i in 0..50 {
                let msg = format!("client-{id}-msg-{i}");
                let reply = c.cmd(&["PING", msg.as_str()]).await;
                assert_eq!(reply, Frame::bulk(msg));
            }
        }));
    }
    for task in tasks {
        task.await.expect("client task panicked");
    }
}

#[tokio::test]
async fn abrupt_disconnects_do_not_hurt_the_server() {
    let addr = start_server().await;
    for _ in 0..20 {
        let mut c = Client::connect(addr).await;
        c.send_raw(b"*2\r\n$4\r\nPING\r\n$10\r\nhal").await; // half a command
        drop(c);
    }
    let mut c = Client::connect(addr).await;
    assert_eq!(c.cmd(&["PING"]).await, pong());
}

#[tokio::test]
async fn handle_connection_works_over_an_in_memory_pipe() {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    let (mut client, server) = tokio::io::duplex(1024);
    let store = std::sync::Arc::new(micro_redis::db::Store::new());
    tokio::spawn(micro_redis::handle_connection(server, store));
    client.write_all(b"*1\r\n$4\r\nPING\r\n").await.unwrap();
    let mut reply = [0u8; 7];
    client.read_exact(&mut reply).await.unwrap();
    assert_eq!(&reply, b"+PONG\r\n");
}
