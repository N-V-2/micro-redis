//! micro-redis: a small Redis-compatible server built on tokio.
//!
//! * [`resp`]: RESP2 wire format (pure std, no I/O).
//! * [`session`]: per-connection state and command dispatch (synchronous,
//!   no I/O).
//! * [`db`]: the 16 databases, one mutex each, holding the data and the
//!   blocked clients (synchronous, no I/O).
//! * [`cli`]: command-line flags.
//! * [`serve`] / [`handle_connection`]: the tokio networking glue.

pub mod cli;
pub mod db;
pub mod resp;
pub mod session;

use std::sync::Arc;
use std::time::{Duration, Instant};

use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};
use tokio::net::TcpListener;
use tokio::sync::oneshot;

use crate::db::{Served, Store, WaiterId};
use crate::resp::{Frame, parse_command};
use crate::session::{Outcome, Session, key_value};

/// Accept connections forever, one tokio task per client.
///
/// The runtime is multi-threaded, so clients are served in parallel on a
/// pool of worker threads. All clients share one fresh [`Store`].
pub async fn serve(listener: TcpListener) {
    serve_with_store(listener, Arc::new(Store::new())).await
}

/// Like [`serve`], but with a store the caller can also inspect (tests use
/// it to see how many clients are blocked).
pub async fn serve_with_store(listener: TcpListener, store: Arc<Store>) {
    loop {
        match listener.accept().await {
            Ok((socket, _peer)) => {
                // Replies are small and latency matters more than batching.
                let _ = socket.set_nodelay(true);
                let store = Arc::clone(&store);
                tokio::spawn(async move {
                    // An I/O error only ends this client's connection.
                    let _ = handle_connection(socket, store).await;
                });
            }
            Err(e) => {
                // e.g. too many open files. Back off briefly instead of
                // spinning, then keep serving existing and new clients.
                eprintln!("accept failed: {e}");
                tokio::time::sleep(Duration::from_millis(100)).await;
            }
        }
    }
}

/// Serve one client until it disconnects.
///
/// Generic over the stream so tests can drive it with an in-memory pipe
/// (`tokio::io::duplex`) as well as a real `TcpStream`.
///
/// `session.handle` runs synchronously and takes at most one database lock,
/// which it releases before returning, so no lock is ever held across the
/// `.await`s below.
pub async fn handle_connection<S>(mut stream: S, store: Arc<Store>) -> std::io::Result<()>
where
    S: AsyncRead + AsyncWrite + Unpin,
{
    let mut session = Session::new();
    let mut buf: Vec<u8> = Vec::with_capacity(4096);
    let mut out: Vec<u8> = Vec::with_capacity(4096);
    let mut chunk = vec![0u8; 16 * 1024];

    loop {
        // Run every complete command now in the buffer, in order. Clients in
        // this course send one command at a time, so this is usually one.
        let mut used = 0;
        loop {
            match parse_command(&buf[used..]) {
                Ok(Some((args, n))) => {
                    used += n;
                    if args.is_empty() {
                        continue;
                    }
                    match session.handle(&store, &args) {
                        Outcome::Reply(frame) => frame.encode(&mut out),
                        Outcome::Block {
                            db,
                            id,
                            rx,
                            deadline,
                        } => {
                            if !out.is_empty() {
                                stream.write_all(&out).await?;
                                out.clear();
                            }
                            let blocked = Blocked {
                                store: &store,
                                db,
                                id,
                                rx,
                                deadline,
                            };
                            match blocked.wait(&mut stream, &mut buf, &mut chunk).await {
                                Some(frame) => frame.encode(&mut out),
                                None => return Ok(()), // disconnected while blocked
                            }
                        }
                    }
                }
                Ok(None) => break,
                Err(protocol_error) => {
                    // Same as Redis: report the error, then hang up, because
                    // we can no longer tell where the next command starts.
                    Frame::error(protocol_error.to_string()).encode(&mut out);
                    stream.write_all(&out).await?;
                    stream.flush().await?;
                    return Ok(());
                }
            }
        }
        buf.drain(..used);

        if !out.is_empty() {
            stream.write_all(&out).await?;
            stream.flush().await?;
            out.clear();
        }

        // `read` returns n <= chunk.len(), so `chunk[..n]` is in bounds, as
        // is `buf[used..]` above (each n there is a length inside the buffer).
        let n = stream.read(&mut chunk).await?;
        if n == 0 {
            return Ok(()); // client closed the connection
        }
        buf.extend_from_slice(&chunk[..n]);
    }
}

/// A client blocked in BLPOP/BRPOP, registered as waiter `id` in `db`.
struct Blocked<'a> {
    store: &'a Store,
    db: usize,
    id: WaiterId,
    rx: oneshot::Receiver<Served>,
    deadline: Option<Instant>,
}

impl Blocked<'_> {
    /// Wait, holding no lock, until a push serves us, the deadline passes, or
    /// the client disconnects. Returns the reply, or `None` on disconnect.
    ///
    /// Bytes the client sends meanwhile are kept in `buf` for later.
    async fn wait<S>(mut self, stream: &mut S, buf: &mut Vec<u8>, chunk: &mut [u8]) -> Option<Frame>
    where
        S: AsyncRead + Unpin,
    {
        let timer = async {
            match self.deadline {
                Some(deadline) => tokio::time::sleep_until(deadline.into()).await,
                None => std::future::pending().await,
            }
        };
        tokio::pin!(timer);
        loop {
            tokio::select! {
                served = &mut self.rx => {
                    // A push served us inside its critical section; that was
                    // this BLPOP's linearization point.
                    return Some(match served {
                        Ok((key, value)) => key_value(key, value),
                        // Only `cancel` drops our sender without sending, and
                        // only we call it. Unreachable, but answer sensibly.
                        Err(_) => {
                            self.store.lock(self.db).cancel(self.id);
                            Frame::NullArray
                        }
                    });
                }
                () = &mut timer => {
                    // The timer and a push may fire at the same moment. Decide
                    // under the lock: whichever critical section runs first wins.
                    let still_waiting = self.store.lock(self.db).cancel(self.id);
                    if still_waiting {
                        // Linearizes here: by the invariant, none of our keys
                        // holds a list right now, so nil is correct.
                        return Some(Frame::NullArray);
                    }
                    // A push served us just before we took the lock. It sent
                    // while holding the lock, so the element is already in rx.
                    return Some(match self.rx.try_recv() {
                        Ok((key, value)) => key_value(key, value),
                        Err(_) => Frame::NullArray,
                    });
                }
                read = stream.read(chunk) => match read {
                    Ok(0) | Err(_) => {
                        // Disconnected. If a push already served us, the pop
                        // took effect then and the element goes with the
                        // client (as in Redis); putting it back now would
                        // not be linearizable.
                        self.store.lock(self.db).cancel(self.id);
                        return None;
                    }
                    Ok(n) => buf.extend_from_slice(&chunk[..n]),
                },
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::db::{BPop, End};

    fn block(store: &Store, deadline: Option<Instant>) -> Blocked<'_> {
        let BPop::Blocked(id, rx) = store.lock(0).bpop(&[b"q".to_vec()], End::Left) else {
            panic!("expected to block");
        };
        Blocked {
            store,
            db: 0,
            id,
            rx,
            deadline,
        }
    }

    /// The losing interleaving of the timeout-vs-push race, set up exactly:
    /// the waiter's timer has fired *and* a push has served it, before the
    /// waiting task runs again. `select!` picks randomly among ready
    /// branches, so over many rounds the timeout branch runs too, and it must
    /// still return the element, not nil.
    #[tokio::test]
    async fn timeout_after_being_served_returns_the_element() {
        use std::future::Future;
        use std::task::Poll;

        for _ in 0..100 {
            let store = Store::new();
            let blocked = block(&store, Some(Instant::now() + Duration::from_millis(1)));
            let (_client, mut server) = tokio::io::duplex(64);
            let (mut buf, mut chunk) = (Vec::new(), [0u8; 64]);
            let wait = blocked.wait(&mut server, &mut buf, &mut chunk);
            tokio::pin!(wait);

            // Poll once so the timer is registered; nothing is ready yet.
            std::future::poll_fn(|cx| {
                assert!(wait.as_mut().poll(cx).is_pending());
                Poll::Ready(())
            })
            .await;
            // Let the timer driver fire the waiter's timer (it is not polled
            // meanwhile), then serve it with a push.
            tokio::time::sleep(Duration::from_millis(3)).await;
            store
                .lock(0)
                .push(b"q", &[b"v".to_vec()], End::Right)
                .unwrap();

            assert_eq!(wait.await, Some(key_value(b"q".to_vec(), b"v".to_vec())));
            assert_eq!(
                store.lock(0).list(b"q"),
                None,
                "the element was handed over, not left behind"
            );
        }
    }

    #[tokio::test]
    async fn timeout_while_waiting_is_nil_and_unregisters() {
        let store = Store::new();
        let blocked = block(&store, Some(Instant::now()));
        let (_client, mut server) = tokio::io::duplex(64);
        let reply = blocked
            .wait(&mut server, &mut Vec::new(), &mut [0u8; 64])
            .await;
        assert_eq!(reply, Some(Frame::NullArray));
        assert_eq!(store.lock(0).blocked_count(), 0);
        store
            .lock(0)
            .push(b"q", &[b"v".to_vec()], End::Right)
            .unwrap();
        assert_eq!(
            store.lock(0).list(b"q").map(|l| l.len()),
            Some(1),
            "nobody took it"
        );
    }

    #[tokio::test]
    async fn disconnect_while_waiting_unregisters() {
        let store = Store::new();
        let blocked = block(&store, None);
        let (client, mut server) = tokio::io::duplex(64);
        drop(client);
        assert_eq!(
            blocked
                .wait(&mut server, &mut Vec::new(), &mut [0u8; 64])
                .await,
            None
        );
        assert_eq!(store.lock(0).blocked_count(), 0);
    }
}
