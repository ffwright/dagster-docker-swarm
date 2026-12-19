//! Persistent HTTP/1.1 keep-alive client over Unix domain sockets and TCP.
//!
//! Designed specifically for the Docker Engine API:
//! - Runs completely outside the Python GIL (pure Rust std I/O).
//! - Pools keep-alive connections across concurrent daemon threads.
//! - Probes pooled sockets with a non-blocking EOF check before reuse.
//! - Supports Content-Length, Transfer-Encoding: chunked, 100 Continue, and Connection: close.
//! - Retries transparently on stale pooled sockets when safe.

use std::fmt;
use std::io::{self, BufRead, BufReader, Read, Write};
use std::net::{TcpStream, ToSocketAddrs};
#[cfg(unix)]
use std::os::unix::net::UnixStream;
use std::sync::Mutex;
use std::time::{Duration, Instant};

#[derive(Debug, Clone)]
pub enum Endpoint {
    #[cfg(unix)]
    Unix(String),
    Tcp(String),
}

impl Endpoint {
    pub fn parse(raw: &str) -> Result<Self, HttpError> {
        let trimmed = raw.trim();
        if trimmed.is_empty() {
            #[cfg(unix)]
            return Ok(Endpoint::Unix("/var/run/docker.sock".to_string()));
            #[cfg(not(unix))]
            return Err(HttpError::Transport(
                "Unix sockets are not supported on this platform".to_string(),
            ));
        }
        if let Some(rest) = trimmed
            .strip_prefix("unix://")
            .or_else(|| trimmed.strip_prefix("http+unix://"))
        {
            #[cfg(unix)]
            {
                let path = if rest.is_empty() {
                    "/var/run/docker.sock"
                } else {
                    rest
                };
                return Ok(Endpoint::Unix(path.to_string()));
            }
            #[cfg(not(unix))]
            {
                let _ = rest;
                return Err(HttpError::Transport(
                    "Unix sockets are not supported on this platform".to_string(),
                ));
            }
        }
        if let Some(rest) = trimmed
            .strip_prefix("tcp://")
            .or_else(|| trimmed.strip_prefix("http://"))
        {
            let host_port = rest.trim_end_matches('/');
            if host_port.is_empty() {
                return Err(HttpError::Transport(format!("Invalid Docker host: {raw}")));
            }
            return Ok(Endpoint::Tcp(host_port.to_string()));
        }
        #[cfg(unix)]
        if trimmed.starts_with('/') {
            return Ok(Endpoint::Unix(trimmed.to_string()));
        }
        Err(HttpError::Transport(format!(
            "Unsupported native Docker transport: {raw}"
        )))
    }
}

#[derive(Debug)]
pub enum HttpError {
    Transport(String),
    Protocol(String),
    Status { status: u16, message: String },
}

impl fmt::Display for HttpError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            HttpError::Transport(msg) => write!(f, "Docker transport error: {msg}"),
            HttpError::Protocol(msg) => write!(f, "Docker HTTP protocol error: {msg}"),
            HttpError::Status { status, message } => {
                write!(f, "Docker API error ({status}): {message}")
            }
        }
    }
}

impl std::error::Error for HttpError {}

enum RawStream {
    #[cfg(unix)]
    Unix(UnixStream),
    Tcp(TcpStream),
}

impl RawStream {
    fn set_timeouts(&self, timeout: Duration) {
        match self {
            #[cfg(unix)]
            RawStream::Unix(s) => {
                let _ = s.set_read_timeout(Some(timeout));
                let _ = s.set_write_timeout(Some(timeout));
            }
            RawStream::Tcp(s) => {
                let _ = s.set_read_timeout(Some(timeout));
                let _ = s.set_write_timeout(Some(timeout));
            }
        }
    }

    /// Non-blocking liveness probe before reusing a pooled keep-alive socket.
    ///
    /// Returns `true` only if the socket is still open with no unexpected unread bytes
    /// (non-blocking read returns `WouldBlock`). EOF (`Ok(0)`), unexpected bytes, or
    /// any socket error marks the connection stale so it is discarded.
    fn is_idle_alive(&mut self) -> bool {
        let mut probe = [0u8; 1];
        match self {
            #[cfg(unix)]
            RawStream::Unix(s) => {
                if s.set_nonblocking(true).is_err() {
                    return false;
                }
                let alive = matches!(s.read(&mut probe), Err(ref e) if e.kind() == io::ErrorKind::WouldBlock);
                let _ = s.set_nonblocking(false);
                alive
            }
            RawStream::Tcp(s) => {
                if s.set_nonblocking(true).is_err() {
                    return false;
                }
                let alive = matches!(s.peek(&mut probe), Err(ref e) if e.kind() == io::ErrorKind::WouldBlock);
                let _ = s.set_nonblocking(false);
                alive
            }
        }
    }
}

impl Read for RawStream {
    #[inline]
    fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        match self {
            #[cfg(unix)]
            RawStream::Unix(s) => s.read(buf),
            RawStream::Tcp(s) => s.read(buf),
        }
    }
}

impl Write for RawStream {
    #[inline]
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        match self {
            #[cfg(unix)]
            RawStream::Unix(s) => s.write(buf),
            RawStream::Tcp(s) => s.write(buf),
        }
    }

    #[inline]
    fn flush(&mut self) -> io::Result<()> {
        match self {
            #[cfg(unix)]
            RawStream::Unix(s) => s.flush(),
            RawStream::Tcp(s) => s.flush(),
        }
    }
}

struct PooledConn {
    reader: BufReader<RawStream>,
    last_used: Instant,
}

impl PooledConn {
    fn connect(endpoint: &Endpoint, timeout: Duration) -> Result<Self, HttpError> {
        let stream = match endpoint {
            #[cfg(unix)]
            Endpoint::Unix(path) => {
                let mut last_err = None;
                let mut connected = None;
                for attempt in 0..3u32 {
                    match UnixStream::connect(path) {
                        Ok(s) => {
                            connected = Some(s);
                            break;
                        }
                        Err(e)
                            if matches!(
                                e.kind(),
                                io::ErrorKind::ConnectionRefused
                                    | io::ErrorKind::WouldBlock
                                    | io::ErrorKind::Interrupted
                            ) && attempt < 2 =>
                        {
                            last_err = Some(e);
                            std::thread::sleep(Duration::from_millis(2u64 << attempt));
                        }
                        Err(e) => {
                            last_err = Some(e);
                            break;
                        }
                    }
                }
                let s = connected.ok_or_else(|| {
                    HttpError::Transport(format!(
                        "Failed to connect to {path}: {}",
                        last_err.unwrap()
                    ))
                })?;
                let raw = RawStream::Unix(s);
                raw.set_timeouts(timeout);
                raw
            }
            Endpoint::Tcp(addr) => {
                let mut addrs = addr.to_socket_addrs().map_err(|e| {
                    HttpError::Transport(format!("Failed to resolve {addr}: {e}"))
                })?;
                let sock_addr = addrs.next().ok_or_else(|| {
                    HttpError::Transport(format!("No address resolved for {addr}"))
                })?;
                let connect_timeout = timeout.min(Duration::from_secs(10));
                let s = TcpStream::connect_timeout(&sock_addr, connect_timeout).map_err(|e| {
                    HttpError::Transport(format!("Failed to connect to {addr}: {e}"))
                })?;
                let _ = s.set_nodelay(true);
                let raw = RawStream::Tcp(s);
                raw.set_timeouts(timeout);
                raw
            }
        };
        Ok(Self {
            reader: BufReader::with_capacity(16 * 1024, stream),
            last_used: Instant::now(),
        })
    }

    fn is_reusable(&mut self) -> bool {
        // If BufReader still has buffered bytes, the connection is desynchronized; drop it.
        if !self.reader.buffer().is_empty() {
            return false;
        }
        self.reader.get_mut().is_idle_alive()
    }
}

pub struct HttpResponse {
    pub status: u16,
    pub body: Vec<u8>,
}

#[derive(Debug)]
enum SendError {
    WriteFailed { wrote_any: bool, err: HttpError },
    ReadFailed(HttpError),
}

impl SendError {
    fn into_inner(self) -> HttpError {
        match self {
            SendError::WriteFailed { err, .. } | SendError::ReadFailed(err) => err,
        }
    }
}

pub struct HttpPool {
    endpoint: Endpoint,
    timeout: Duration,
    max_pool_size: usize,
    max_idle: Duration,
    pool: Mutex<Vec<PooledConn>>,
}

impl HttpPool {
    pub fn new(endpoint: Endpoint, timeout: Duration, max_pool_size: usize) -> Self {
        Self {
            endpoint,
            timeout,
            max_pool_size: max_pool_size.max(1),
            max_idle: Duration::from_secs(60),
            pool: Mutex::new(Vec::with_capacity(max_pool_size.min(32))),
        }
    }

    fn checkout(&self, timeout: Duration) -> Result<(PooledConn, bool), HttpError> {
        let now = Instant::now();
        loop {
            let popped = {
                let mut guard = self.pool.lock().unwrap_or_else(|e| e.into_inner());
                guard.pop()
            };
            let Some(mut conn) = popped else {
                break;
            };
            if now.duration_since(conn.last_used) <= self.max_idle && conn.is_reusable() {
                conn.reader.get_mut().set_timeouts(timeout);
                return Ok((conn, true));
            }
        }
        Ok((PooledConn::connect(&self.endpoint, timeout)?, false))
    }

    fn checkin(&self, mut conn: PooledConn) {
        conn.reader.get_mut().set_timeouts(self.timeout);
        conn.last_used = Instant::now();
        let mut guard = self.pool.lock().unwrap_or_else(|e| e.into_inner());
        if guard.len() < self.max_pool_size {
            guard.push(conn);
        }
    }

    pub fn close_all(&self) {
        let mut guard = self.pool.lock().unwrap_or_else(|e| e.into_inner());
        guard.clear();
    }

    pub fn request(
        &self,
        method: &str,
        path_and_query: &str,
        extra_headers: &[(&str, &str)],
        body: Option<&[u8]>,
    ) -> Result<HttpResponse, HttpError> {
        self.request_with_timeout(method, path_and_query, extra_headers, body, self.timeout)
    }

    pub fn request_with_timeout(
        &self,
        method: &str,
        path_and_query: &str,
        extra_headers: &[(&str, &str)],
        body: Option<&[u8]>,
        timeout: Duration,
    ) -> Result<HttpResponse, HttpError> {
        let body_bytes = body.unwrap_or(&[]);
        let mut req_buf = Vec::with_capacity(256 + path_and_query.len() + body_bytes.len());
        req_buf.extend_from_slice(method.as_bytes());
        req_buf.push(b' ');
        req_buf.extend_from_slice(path_and_query.as_bytes());
        req_buf.extend_from_slice(
            b" HTTP/1.1\r\nHost: localhost\r\nUser-Agent: dagster-docker-swarm-native/0.3\r\nConnection: keep-alive\r\n",
        );
        for (k, v) in extra_headers {
            req_buf.extend_from_slice(k.as_bytes());
            req_buf.extend_from_slice(b": ");
            req_buf.extend_from_slice(v.as_bytes());
            req_buf.extend_from_slice(b"\r\n");
        }
        if body.is_some() {
            req_buf.extend_from_slice(b"Content-Type: application/json\r\nContent-Length: ");
            req_buf.extend_from_slice(body_bytes.len().to_string().as_bytes());
            req_buf.extend_from_slice(b"\r\n");
        }
        req_buf.extend_from_slice(b"\r\n");
        req_buf.extend_from_slice(body_bytes);

        let (mut conn, was_reused) = self.checkout(timeout)?;
        match send_and_read(&mut conn, &req_buf) {
            Ok((resp, keep_alive)) => {
                if keep_alive {
                    self.checkin(conn);
                }
                Ok(resp)
            }
            Err(err) if was_reused && should_retry_reused(method, &err) => {
                // Reused keep-alive socket died before any byte was sent (any method) or before status (GET/HEAD).
                let mut fresh = PooledConn::connect(&self.endpoint, timeout)?;
                let (resp, keep_alive) =
                    send_and_read(&mut fresh, &req_buf).map_err(SendError::into_inner)?;
                if keep_alive {
                    self.checkin(fresh);
                }
                Ok(resp)
            }
            Err(err) => Err(err.into_inner()),
        }
    }
}

/// Decide whether a failed request on a reused keep-alive socket may be retried
/// on a fresh connection.
///
/// Mutating methods (including `DELETE` and `POST`) are only retried when zero
/// bytes were written (the idle socket was already dead before send). They are
/// never retried after any byte left the client or after a read failure — for
/// `DELETE`, retrying after the server already removed the service turns a
/// successful removal into a spurious 404, causing `_terminate_native` to fail
/// label lookup and report "Unable to find" instead of handing off to cleanup.
fn should_retry_reused(method: &str, err: &SendError) -> bool {
    match err {
        SendError::WriteFailed { wrote_any: false, .. } => true,
        SendError::WriteFailed { wrote_any: true, .. } => matches!(method, "GET" | "HEAD"),
        SendError::ReadFailed(HttpError::Transport(_)) => matches!(method, "GET" | "HEAD"),
        SendError::ReadFailed(_) => false,
    }
}

fn write_all_tracked<W: Write>(writer: &mut W, mut buf: &[u8]) -> Result<(), SendError> {
    let mut wrote_any = false;
    while !buf.is_empty() {
        match writer.write(buf) {
            Ok(0) => {
                return Err(SendError::WriteFailed {
                    wrote_any,
                    err: HttpError::Transport("write failed: unexpected EOF".to_string()),
                });
            }
            Ok(n) => {
                wrote_any = true;
                buf = &buf[n..];
            }
            Err(ref e) if e.kind() == io::ErrorKind::Interrupted => continue,
            Err(e) => {
                return Err(SendError::WriteFailed {
                    wrote_any,
                    err: HttpError::Transport(format!("write failed: {e}")),
                });
            }
        }
    }
    writer.flush().map_err(|e| SendError::WriteFailed {
        wrote_any,
        err: HttpError::Transport(format!("flush failed: {e}")),
    })
}

fn send_and_read(conn: &mut PooledConn, req_buf: &[u8]) -> Result<(HttpResponse, bool), SendError> {
    write_all_tracked(conn.reader.get_mut(), req_buf)?;

    // Read response head, skipping any interim 1xx responses (e.g. 100 Continue).
    let (status, content_length, chunked, mut connection_close) = loop {
        let mut status_line = String::with_capacity(64);
        let n = conn
            .reader
            .read_line(&mut status_line)
            .map_err(|e| SendError::ReadFailed(HttpError::Transport(format!("read status failed: {e}"))))?;
        if n == 0 {
            return Err(SendError::ReadFailed(HttpError::Transport(
                "EOF while reading HTTP status".to_string(),
            )));
        }
        let status = parse_status_code(&status_line).map_err(SendError::ReadFailed)?;

        let mut content_length: Option<usize> = None;
        let mut chunked = false;
        let mut connection_close = status_line.starts_with("HTTP/1.0");
        let mut line = String::with_capacity(128);

        loop {
            line.clear();
            let n = conn
                .reader
                .read_line(&mut line)
                .map_err(|e| SendError::ReadFailed(HttpError::Transport(format!("read header failed: {e}"))))?;
            if n == 0 {
                return Err(SendError::ReadFailed(HttpError::Transport(
                    "EOF while reading headers".to_string(),
                )));
            }
            if line == "\r\n" || line == "\n" {
                break;
            }
            if let Some((name, val)) = line.split_once(':') {
                let name_trim = name.trim();
                let val_trim = val.trim();
                if name_trim.eq_ignore_ascii_case("content-length") {
                    if let Ok(len) = val_trim.parse::<usize>() {
                        content_length = Some(len);
                    }
                } else if name_trim.eq_ignore_ascii_case("transfer-encoding") {
                    if val_trim.to_ascii_lowercase().contains("chunked") {
                        chunked = true;
                    }
                } else if name_trim.eq_ignore_ascii_case("connection") {
                    if val_trim.eq_ignore_ascii_case("close") {
                        connection_close = true;
                    } else if val_trim.eq_ignore_ascii_case("keep-alive") {
                        connection_close = false;
                    }
                }
            }
        }

        if (100..200).contains(&status) {
            continue;
        }
        break (status, content_length, chunked, connection_close);
    };

    // Per RFC 7230 §3.3.3, Transfer-Encoding overrides Content-Length if both appear.
    let body = if status == 204 || status == 304 {
        Vec::new()
    } else if chunked {
        read_chunked_body(&mut conn.reader).map_err(SendError::ReadFailed)?
    } else if let Some(len) = content_length {
        if len == 0 {
            Vec::new()
        } else {
            let mut buf = vec![0u8; len];
            conn.reader
                .read_exact(&mut buf)
                .map_err(|e| SendError::ReadFailed(HttpError::Transport(format!("read body failed: {e}"))))?;
            buf
        }
    } else {
        connection_close = true;
        let mut buf = Vec::new();
        conn.reader
            .read_to_end(&mut buf)
            .map_err(|e| SendError::ReadFailed(HttpError::Transport(format!("read body to EOF failed: {e}"))))?;
        buf
    };

    Ok((HttpResponse { status, body }, !connection_close))
}

fn parse_status_code(status_line: &str) -> Result<u16, HttpError> {
    let mut parts = status_line.split_whitespace();
    let _proto = parts.next();
    let code_str = parts
        .next()
        .ok_or_else(|| HttpError::Protocol(format!("Malformed status line: {status_line:?}")))?;
    code_str
        .parse::<u16>()
        .map_err(|_| HttpError::Protocol(format!("Invalid HTTP status code: {code_str:?}")))
}

fn read_chunked_body<R: BufRead>(reader: &mut R) -> Result<Vec<u8>, HttpError> {
    let mut out = Vec::new();
    let mut size_line = String::with_capacity(32);
    loop {
        size_line.clear();
        let n = reader
            .read_line(&mut size_line)
            .map_err(|e| HttpError::Transport(format!("read chunk size failed: {e}")))?;
        if n == 0 {
            return Err(HttpError::Transport("EOF inside chunked body".to_string()));
        }
        let hex = size_line.split(';').next().unwrap_or("").trim();
        let size = usize::from_str_radix(hex, 16)
            .map_err(|_| HttpError::Protocol(format!("Invalid chunk size: {hex:?}")))?;
        if size == 0 {
            loop {
                size_line.clear();
                let n = reader
                    .read_line(&mut size_line)
                    .map_err(|e| HttpError::Transport(format!("read chunk trailer failed: {e}")))?;
                if n == 0 || size_line == "\r\n" || size_line == "\n" {
                    break;
                }
            }
            break;
        }
        let old_len = out.len();
        out.resize(old_len + size, 0);
        reader
            .read_exact(&mut out[old_len..])
            .map_err(|e| HttpError::Transport(format!("read chunk data failed: {e}")))?;
        let mut crlf = [0u8; 2];
        reader
            .read_exact(&mut crlf)
            .map_err(|e| HttpError::Transport(format!("read chunk CRLF failed: {e}")))?;
    }
    Ok(out)
}

/// Percent-encode a query value (RFC 3986 unreserved characters preserved).
pub fn percent_encode(input: &str) -> String {
    const HEX: &[u8; 16] = b"0123456789ABCDEF";
    let mut out = String::with_capacity(input.len() + 16);
    for &b in input.as_bytes() {
        if b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_' | b'.' | b'~') {
            out.push(b as char);
        } else {
            out.push('%');
            out.push(HEX[(b >> 4) as usize] as char);
            out.push(HEX[(b & 0x0F) as usize] as char);
        }
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    struct FailAfterN {
        fail_after: usize,
        written: usize,
    }

    impl Write for FailAfterN {
        fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
            if self.written >= self.fail_after {
                return Err(io::Error::new(io::ErrorKind::BrokenPipe, "broken pipe"));
            }
            let take = buf.len().min(self.fail_after - self.written);
            self.written += take;
            Ok(take)
        }

        fn flush(&mut self) -> io::Result<()> {
            Ok(())
        }
    }

    #[test]
    fn should_retry_reused_never_retries_delete_or_post_after_send() {
        let cases = [
            // (method, wrote_any, is_read_transport, is_read_protocol, expected)
            ("GET", false, false, false, true),
            ("HEAD", false, false, false, true),
            ("POST", false, false, false, true),
            ("DELETE", false, false, false, true),
            ("GET", true, false, false, true),
            ("HEAD", true, false, false, true),
            ("POST", true, false, false, false),
            ("DELETE", true, false, false, false),
            ("GET", false, true, false, true),
            ("HEAD", false, true, false, true),
            ("POST", false, true, false, false),
            ("DELETE", false, true, false, false),
            ("GET", false, false, true, false),
            ("DELETE", false, false, true, false),
        ];

        for (method, wrote_any, is_read_transport, is_read_protocol, expected) in cases {
            let err = if is_read_transport {
                SendError::ReadFailed(HttpError::Transport("eof".to_string()))
            } else if is_read_protocol {
                SendError::ReadFailed(HttpError::Protocol("bad status".to_string()))
            } else {
                SendError::WriteFailed {
                    wrote_any,
                    err: HttpError::Transport("pipe".to_string()),
                }
            };
            assert_eq!(
                should_retry_reused(method, &err),
                expected,
                "method={method} wrote_any={wrote_any} read_t={is_read_transport} read_p={is_read_protocol}"
            );
        }

        let mut before = FailAfterN { fail_after: 0, written: 0 };
        match write_all_tracked(&mut before, b"DELETE / HTTP/1.1\r\n\r\n") {
            Err(SendError::WriteFailed { wrote_any: false, .. }) => {}
            other => panic!("expected WriteFailed(wrote_any=false), got {other:?}"),
        }

        let mut partial = FailAfterN { fail_after: 5, written: 0 };
        match write_all_tracked(&mut partial, b"DELETE / HTTP/1.1\r\n\r\n") {
            Err(SendError::WriteFailed { wrote_any: true, .. }) => {}
            other => panic!("expected WriteFailed(wrote_any=true), got {other:?}"),
        }
    }

    #[cfg(unix)]
    #[test]
    fn reused_socket_drop_does_not_retry_delete_but_retries_get() {
        use std::os::unix::net::UnixListener;
        use std::sync::atomic::{AtomicUsize, Ordering};
        use std::sync::Arc;

        let sock_path = std::env::temp_dir().join(format!(
            "dagster_swarm_http_test_{}_{}.sock",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        let _ = std::fs::remove_file(&sock_path);
        let listener = UnixListener::bind(&sock_path).unwrap();

        let delete_hits = Arc::new(AtomicUsize::new(0));
        let retry_get_hits = Arc::new(AtomicUsize::new(0));
        let d_hits = Arc::clone(&delete_hits);
        let g_hits = Arc::clone(&retry_get_hits);

        let handle = std::thread::spawn(move || {
            for stream in listener.incoming() {
                let Ok(stream) = stream else { break };
                let mut reader = BufReader::new(stream);
                loop {
                    let mut req_line = String::new();
                    match reader.read_line(&mut req_line) {
                        Ok(0) | Err(_) => break,
                        Ok(_) => {}
                    }
                    // Drain headers
                    loop {
                        let mut hdr = String::new();
                        match reader.read_line(&mut hdr) {
                            Ok(0) | Err(_) => return,
                            Ok(_) if hdr == "\r\n" || hdr == "\n" => break,
                            Ok(_) => {}
                        }
                    }
                    if req_line.starts_with("GET /stop ") {
                        let resp = b"HTTP/1.1 200 OK\r\nContent-Length: 0\r\nConnection: close\r\n\r\n";
                        let _ = reader.get_mut().write_all(resp);
                        return;
                    } else if req_line.starts_with("DELETE ") {
                        d_hits.fetch_add(1, Ordering::SeqCst);
                        // Simulate peer dropping the connection after executing DELETE.
                        break;
                    } else if req_line.starts_with("GET /retry-me ") {
                        let n = g_hits.fetch_add(1, Ordering::SeqCst);
                        if n == 0 {
                            // First attempt on reused socket drops before status line.
                            break;
                        }
                        let resp = b"HTTP/1.1 200 OK\r\nContent-Length: 2\r\nConnection: keep-alive\r\n\r\nok";
                        let _ = reader.get_mut().write_all(resp);
                    } else {
                        let resp = b"HTTP/1.1 200 OK\r\nContent-Length: 2\r\nConnection: keep-alive\r\n\r\nok";
                        let _ = reader.get_mut().write_all(resp);
                    }
                }
            }
        });

        let pool = HttpPool::new(
            Endpoint::Unix(sock_path.to_string_lossy().into_owned()),
            Duration::from_secs(2),
            4,
        );

        // Warm keep-alive socket.
        let warm = pool.request("GET", "/warm", &[], None).unwrap();
        assert_eq!(warm.status, 200);

        // DELETE on reused socket drops after send: MUST error, MUST NOT retry into a 404.
        let del_err = pool.request("DELETE", "/v1.41/services/svc-1", &[], None);
        assert!(matches!(del_err, Err(HttpError::Transport(_))));
        assert_eq!(delete_hits.load(Ordering::SeqCst), 1);

        // Re-warm and verify GET still retries transparently on a dropped reused socket.
        let warm2 = pool.request("GET", "/warm", &[], None).unwrap();
        assert_eq!(warm2.status, 200);
        let retried = pool.request("GET", "/retry-me", &[], None).unwrap();
        assert_eq!(retried.status, 200);
        assert_eq!(retried.body, b"ok");
        assert_eq!(retry_get_hits.load(Ordering::SeqCst), 2);

        let _ = pool.request("GET", "/stop", &[], None);
        let _ = handle.join();
        let _ = std::fs::remove_file(&sock_path);
    }
}
