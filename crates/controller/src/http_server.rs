//! The small HTTP/1.1 server behind the health and metrics endpoints.
//!
//! Hand-rolled on a `TcpListener` rather than pulling an HTTP server in for two
//! endpoints that only need the request's path. Each connection carries one
//! request, and everything a client can hold is bounded: the size of its
//! request head, the time each step takes, and the number of connections.

use std::collections::VecDeque;
use std::future::Future;
use std::io::{Error, ErrorKind};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::Duration;

use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::task::JoinHandle;
use tracing::{debug, warn};

/// Bound on receiving the request head. A client that connects and never sends
/// would otherwise park one tokio task + fd per connection, forever.
const HEAD_TIMEOUT: Duration = Duration::from_secs(5);

/// Bound on the size of the request head; a longer one is answered `431`.
const MAX_HEAD_BYTES: usize = 16 * 1024;

/// Bound on waiting for the client to close once the response is written.
const LINGER_TIMEOUT: Duration = Duration::from_secs(2);

/// Bound on a whole connection, a client that never reads its response
/// included. It leaves room for the slowest legitimate one: a head, a metrics
/// query (`metrics::QUERY_TIMEOUT`), the response and the linger.
const CONNECTION_TIMEOUT: Duration = Duration::from_secs(20);

/// Connections one endpoint serves at once. A kubelet or a Prometheus server
/// needs one or two.
const MAX_CONNECTIONS: usize = 64;

/// Pause after a failed `accept`. Out of file descriptors it fails at once, and
/// retrying immediately would spin a core and flood the log. Short enough for a
/// probe to be served within the kubelet's default one-second timeout.
const ACCEPT_BACKOFF: Duration = Duration::from_millis(250);

pub(crate) struct Response {
    pub(crate) status: &'static str,
    pub(crate) content_type: &'static str,
    pub(crate) body: String,
}

impl Response {
    pub(crate) fn text(status: &'static str, body: &str) -> Self {
        Self {
            status,
            content_type: "text/plain",
            body: body.to_string(),
        }
    }
}

/// One connection being served.
struct Connection {
    task: JoinHandle<()>,
    /// Its request is read and its response not yet written in full.
    answering: Arc<AtomicBool>,
}

/// Accept connections forever, answering each with what `handler` returns for
/// the path it asks for (empty when the request line holds none).
///
/// Past [`MAX_CONNECTIONS`] a connection is dropped for the new one, rather than
/// the new one kept waiting: clients that connect and send nothing would
/// otherwise keep the kubelet's probe out, and get the container restarted. It
/// is the oldest one not being answered, so that those clients do not cut a
/// scrape waiting for a stuck Sōzu either, and the oldest of all only when every
/// one is being answered.
pub(crate) async fn serve<H, F>(listener: TcpListener, endpoint: &'static str, handler: H)
where
    H: Fn(String) -> F + Clone + Send + 'static,
    F: Future<Output = Response> + Send + 'static,
{
    let mut connections: VecDeque<Connection> = VecDeque::new();
    loop {
        let Some(sock) = accept(&listener, endpoint).await else {
            continue;
        };
        connections.retain(|c| !c.task.is_finished());
        if connections.len() >= MAX_CONNECTIONS {
            let victim = connections
                .iter()
                .position(|c| !c.answering.load(Ordering::Relaxed))
                .unwrap_or(0);
            if let Some(victim) = connections.remove(victim) {
                debug!(endpoint, "too many connections, dropping one");
                victim.task.abort();
            }
        }
        let handler = handler.clone();
        let answering = Arc::new(AtomicBool::new(false));
        let flag = answering.clone();
        let task = tokio::spawn(async move {
            if let Err(e) = serve_connection(sock, handler, &flag).await {
                debug!(error = %e, endpoint, "connection error");
            }
        });
        connections.push_back(Connection { task, answering });
    }
}

/// The next connection, or `None` after a failed `accept` and its pause.
async fn accept(listener: &TcpListener, endpoint: &str) -> Option<TcpStream> {
    match listener.accept().await {
        Ok((sock, _)) => Some(sock),
        Err(e) => {
            warn!(error = %e, endpoint, "accept error");
            tokio::time::sleep(ACCEPT_BACKOFF).await;
            None
        }
    }
}

/// `answering` is held true from the request read to the response written.
async fn serve_connection<H, F>(
    sock: TcpStream,
    handler: H,
    answering: &AtomicBool,
) -> std::io::Result<()>
where
    H: FnOnce(String) -> F,
    F: Future<Output = Response>,
{
    bounded(
        CONNECTION_TIMEOUT,
        "connection timed out",
        exchange(sock, handler, answering),
    )
    .await
}

/// `step` bounded by `limit`, as an ordinary I/O error so the callers' single
/// error path handles it.
async fn bounded<T>(
    limit: Duration,
    what: &'static str,
    step: impl Future<Output = std::io::Result<T>>,
) -> std::io::Result<T> {
    tokio::time::timeout(limit, step)
        .await
        .map_err(|_| Error::new(ErrorKind::TimedOut, what))?
}

async fn exchange<H, F>(
    mut sock: TcpStream,
    handler: H,
    answering: &AtomicBool,
) -> std::io::Result<()>
where
    H: FnOnce(String) -> F,
    F: Future<Output = Response>,
{
    let head = bounded(HEAD_TIMEOUT, "request read timed out", read_head(&mut sock)).await?;
    answering.store(true, Ordering::Relaxed);
    let response = match head {
        Some(head) => handler(request_path(&head).unwrap_or_default().to_string()).await,
        None => Response::text(
            "431 Request Header Fields Too Large",
            "request head too large\n",
        ),
    };
    let head = format!(
        "HTTP/1.1 {}\r\ncontent-type: {}\r\ncontent-length: {}\r\nconnection: close\r\n\r\n",
        response.status,
        response.content_type,
        response.body.len()
    );
    sock.write_all((head + &response.body).as_bytes()).await?;
    sock.shutdown().await?;
    answering.store(false, Ordering::Relaxed);
    // Closing a socket that still holds unread bytes resets the connection, and
    // a reset discards the part of the response still on its way. So read what
    // the client goes on sending until it closes, within a bound.
    bounded(LINGER_TIMEOUT, "client kept the connection open", async {
        let mut discarded = [0u8; 1024];
        while sock.read(&mut discarded).await? != 0 {}
        Ok(())
    })
    .await
}

/// Read up to the blank line that ends a request head, however many segments it
/// comes in. A bare line feed ends a line too, as RFC 9112 allows. `None` when
/// it outgrows [`MAX_HEAD_BYTES`].
async fn read_head(sock: &mut TcpStream) -> std::io::Result<Option<Vec<u8>>> {
    let mut head = Vec::new();
    let mut chunk = [0u8; 1024];
    loop {
        let n = sock.read(&mut chunk).await?;
        if n == 0 {
            return Err(Error::new(
                ErrorKind::UnexpectedEof,
                "connection closed within the request head",
            ));
        }
        // The blank line may straddle two reads; nothing before that can end it.
        let unseen = head.len().saturating_sub(b"\n\r".len());
        head.extend_from_slice(&chunk[..n]);
        let ended = (unseen..head.len())
            .any(|i| head[i..].starts_with(b"\n\n") || head[i..].starts_with(b"\n\r\n"));
        if ended {
            return Ok(Some(head));
        }
        if head.len() > MAX_HEAD_BYTES {
            return Ok(None);
        }
    }
}

/// Extract the request-target path from an HTTP request line
/// (`GET /readyz HTTP/1.1`), stripping any query string.
fn request_path(head: &[u8]) -> Option<&str> {
    let end = head
        .iter()
        .position(|&b| b == b'\r' || b == b'\n')
        .unwrap_or(head.len());
    let line = std::str::from_utf8(&head[..end]).ok()?;
    let mut parts = line.split(' ');
    let _method = parts.next()?;
    let target = parts.next()?;
    Some(target.split('?').next().unwrap_or(target))
}

#[cfg(test)]
mod tests {
    use super::*;

    use tokio::sync::Semaphore;

    /// Answers with the path it was asked for.
    async fn echo(path: String) -> Response {
        Response::text("200 OK", &path)
    }

    /// A client and the server's side of its connection.
    async fn connection() -> (TcpStream, TcpStream) {
        let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
        let addr = listener.local_addr().expect("local addr");
        let client = TcpStream::connect(addr).await.expect("connect");
        let (sock, _) = listener.accept().await.expect("accept");
        (client, sock)
    }

    async fn serve_with<F>(sock: TcpStream, handler: fn(String) -> F) -> std::io::Result<()>
    where
        F: Future<Output = Response>,
    {
        serve_connection(sock, handler, &AtomicBool::new(false)).await
    }

    async fn read_response(client: &mut TcpStream) -> String {
        let mut response = String::new();
        client
            .read_to_string(&mut response)
            .await
            .expect("a response ending in a clean close");
        response
    }

    /// A client that connects and never sends a byte must get a bounded
    /// timeout error, not park the serving task (and its fd) forever.
    /// `start_paused` fast-forwards the timer, so the test is instant.
    #[tokio::test(start_paused = true)]
    async fn silent_connection_times_out_instead_of_parking() {
        let (_client, sock) = connection().await;
        let started = tokio::time::Instant::now();
        let err = serve_with(sock, echo)
            .await
            .expect_err("a silent connection must not be served");
        assert_eq!(err.kind(), ErrorKind::TimedOut);
        assert!(started.elapsed() < CONNECTION_TIMEOUT);
    }

    /// A client that asks and never reads must not hold its connection either,
    /// once the response fills the socket buffers.
    #[tokio::test(start_paused = true)]
    async fn client_that_never_reads_times_out() {
        let (mut client, sock) = connection().await;
        client
            .write_all(b"GET / HTTP/1.1\r\n\r\n")
            .await
            .expect("send request");
        let started = tokio::time::Instant::now();
        let err = serve_with(sock, |_| async {
            Response::text("200 OK", &"x".repeat(64 * 1024 * 1024))
        })
        .await
        .expect_err("an unread response must not be waited for");
        assert_eq!(err.kind(), ErrorKind::TimedOut);
        assert!(started.elapsed() < Duration::from_secs(30));
    }

    /// The request head is read to its end, whatever the segments it comes in.
    #[tokio::test]
    async fn head_in_several_segments_is_read_whole() {
        let (mut client, sock) = connection().await;
        client.set_nodelay(true).expect("nodelay");
        let server = tokio::spawn(serve_with(sock, echo));
        let padding = format!("X-Padding: {}\r", "x".repeat(4096));
        for segment in ["GET /rea", "dyz?x=1 HTTP/1.1\r\n", &padding, "\n\r", "\n"] {
            client
                .write_all(segment.as_bytes())
                .await
                .expect("send segment");
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        let response = read_response(&mut client).await;
        assert!(response.starts_with("HTTP/1.1 200 OK\r\n"), "{response}");
        assert!(response.ends_with("\r\n\r\n/readyz"), "{response}");
        drop(client);
        server
            .await
            .expect("server task")
            .expect("a clean exchange");
    }

    /// Bare line feeds end a head too, as a request typed into `nc` sends them.
    #[tokio::test]
    async fn head_ended_by_bare_line_feeds_is_answered() {
        let (mut client, sock) = connection().await;
        tokio::spawn(serve_with(sock, echo));
        client
            .write_all(b"GET /healthz HTTP/1.1\nHost: x\n\n")
            .await
            .expect("send request");
        let response = read_response(&mut client).await;
        assert!(response.ends_with("\r\n\r\n/healthz"), "{response}");
    }

    /// A head past the bound is refused, and a client still sending when the
    /// refusal comes is read until it closes, not reset.
    #[tokio::test]
    async fn oversized_head_is_refused() {
        let (mut client, sock) = connection().await;
        let server = tokio::spawn(serve_with(sock, echo));
        let request = format!(
            "GET / HTTP/1.1\r\nX-Padding: {}\r\n\r\n",
            "x".repeat(4 * MAX_HEAD_BYTES)
        );
        client
            .write_all(request.as_bytes())
            .await
            .expect("send request");
        let response = read_response(&mut client).await;
        assert!(response.starts_with("HTTP/1.1 431 "), "{response}");
        for _ in 0..2 {
            client
                .write_all(b"more")
                .await
                .expect("the connection must not be reset");
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        assert!(!server.is_finished(), "the client closes first");
        drop(client);
        server
            .await
            .expect("server task")
            .expect("a clean exchange");
    }

    /// Idle clients holding every connection must not keep a probe out: the
    /// oldest makes room for it.
    #[tokio::test]
    async fn idle_connections_make_room_for_a_new_one() {
        let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
        let addr = listener.local_addr().expect("local addr");
        tokio::spawn(serve(listener, "test", echo));
        let mut idle = Vec::new();
        for _ in 0..MAX_CONNECTIONS {
            idle.push(TcpStream::connect(addr).await.expect("connect"));
        }

        let started = std::time::Instant::now();
        let mut probe = TcpStream::connect(addr).await.expect("connect");
        probe
            .write_all(b"GET /healthz HTTP/1.1\r\n\r\n")
            .await
            .expect("send request");
        let response = read_response(&mut probe).await;
        assert!(response.ends_with("/healthz"), "{response}");
        let closed = idle[0].read(&mut [0u8; 1]).await;
        assert!(matches!(closed, Ok(0) | Err(_)), "the oldest is dropped");
        assert!(
            started.elapsed() < HEAD_TIMEOUT,
            "neither may wait for the idle connections to time out"
        );
        let newest = idle.last_mut().expect("idle connections");
        let mut buf = [0u8; 1];
        let still_open = tokio::time::timeout(Duration::from_millis(50), newest.read(&mut buf));
        assert!(still_open.await.is_err(), "only the oldest is dropped");
    }

    /// Idle clients must not cut a request that is being answered, however long
    /// it has been: a scrape waiting for a stuck Sōzu soon is the oldest. When
    /// every connection is being answered, a new one still gets in.
    #[tokio::test]
    async fn idle_connections_do_not_cut_a_request_being_answered() {
        let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
        let addr = listener.local_addr().expect("local addr");
        let started = Arc::new(Semaphore::new(0));
        let release = Arc::new(Semaphore::new(0));
        let handler = {
            let (started, release) = (started.clone(), release.clone());
            move |path: String| {
                let (started, release) = (started.clone(), release.clone());
                async move {
                    if path == "/slow" {
                        started.add_permits(1);
                        let _ = release.acquire().await;
                    }
                    echo(path).await
                }
            }
        };
        tokio::spawn(serve(listener, "test", handler));
        let ask = |path: &'static str| async move {
            let mut client = TcpStream::connect(addr).await.expect("connect");
            client
                .write_all(format!("GET {path} HTTP/1.1\r\n\r\n").as_bytes())
                .await
                .expect("send request");
            client
        };

        let mut scrape = ask("/slow").await;
        started.acquire().await.expect("started").forget();
        let mut idle = Vec::new();
        for _ in 0..2 * MAX_CONNECTIONS {
            idle.push(TcpStream::connect(addr).await.expect("connect"));
        }
        // Answered, so every idle connection before it was accepted.
        read_response(&mut ask("/probe").await).await;
        release.add_permits(1);
        let response = read_response(&mut scrape).await;
        assert!(response.ends_with("/slow"), "{response}");

        // `release` got its permit back when the scrape was answered.
        release.forget_permits(1);
        drop(idle);
        let mut slow = Vec::new();
        for _ in 0..MAX_CONNECTIONS {
            slow.push(ask("/slow").await);
            started.acquire().await.expect("started").forget();
        }
        let response = read_response(&mut ask("/probe").await).await;
        assert!(response.ends_with("/probe"), "{response}");
    }

    /// An `accept` that fails at once, as when file descriptors run out, must
    /// not be retried at once. A socket that never listened fails that way.
    #[tokio::test(start_paused = true)]
    async fn failed_accept_pauses_before_the_next() {
        use std::os::fd::AsFd;

        let socket = tokio::net::TcpSocket::new_v4().expect("socket");
        let fd = socket.as_fd().try_clone_to_owned().expect("dup");
        let listener = TcpListener::from_std(fd.into()).expect("register");
        let started = tokio::time::Instant::now();
        assert!(accept(&listener, "test").await.is_none());
        assert!(started.elapsed() >= ACCEPT_BACKOFF);
    }

    #[test]
    fn parses_request_target() {
        assert_eq!(
            request_path(b"GET /readyz HTTP/1.1\r\nHost: x\r\n\r\n"),
            Some("/readyz")
        );
        assert_eq!(
            request_path(b"GET /healthz?x=1 HTTP/1.1\r\n"),
            Some("/healthz")
        );
        assert_eq!(request_path(b"GET / HTTP/1.1\r\n"), Some("/"));
    }

    #[test]
    fn rejects_garbage_and_empty() {
        assert_eq!(request_path(b""), None);
        assert_eq!(request_path(b"garbage"), None);
    }
}
