use crate::range::Range;
use crate::source::Source;
use socket2::{SockRef, TcpKeepalive};
use std::collections::HashMap;
use std::collections::hash_map::RandomState;
use std::hash::{BuildHasher, Hasher};
use std::io::{self, BufRead, BufReader, Read, Write};
use std::net::{SocketAddr, TcpListener, TcpStream};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, RwLock};
use std::thread;
use std::time::Duration;

const INFO_TIMEOUT: Duration = Duration::from_secs(60);
/// How long a kept-alive connection may sit without a request.
const IDLE: Duration = Duration::from_secs(60);
const CHUNK: usize = 1 << 20;
/// Silence before probing a connection's peer, and between probes.
const KEEPALIVE: Duration = Duration::from_secs(30);

/// See `set_stall`; an hour unless set.
static STALL_MS: AtomicU64 = AtomicU64::new(3_600_000);
const MAX_HEAD: usize = 16 * 1024;
/// The largest request body taken: an NZB of a large pack runs to a few hundred MB.
const MAX_BODY: usize = 512 << 20;

type Routes = Arc<RwLock<HashMap<String, Arc<dyn Source>>>>;

/// Answers the requests a server gets outside its routes.
pub trait Handler: Send + Sync {
    fn handle(&self, request: &Request) -> Reply;
}

pub enum Reply {
    /// Served with the request's range, as a route's source is.
    Source(Arc<dyn Source>),
    Body {
        status: u16,
        content_type: &'static str,
        body: Vec<u8>,
    },
}

/// A loopback HTTP server for sources: GET and HEAD with ranges, keep-alive, CORS.
pub struct Server {
    addr: SocketAddr,
    routes: Routes,
    stopping: Arc<AtomicBool>,
    serial: AtomicU64,
}

/// A source's address on the server. Dropping it withdraws the source.
pub struct Route {
    routes: Routes,
    token: String,
    url: String,
}

impl Server {
    pub fn bind(addr: SocketAddr) -> io::Result<Server> {
        Server::bind_with(addr, None)
    }

    pub fn bind_with(addr: SocketAddr, handler: Option<Arc<dyn Handler>>) -> io::Result<Server> {
        let listener = TcpListener::bind(addr)?;
        let addr = listener.local_addr()?;
        let routes: Routes = Arc::default();
        let stopping = Arc::new(AtomicBool::new(false));
        let (accept_routes, accept_stopping) = (routes.clone(), stopping.clone());
        thread::Builder::new()
            .name("stream-accept".into())
            .spawn(move || accept(listener, accept_routes, handler, accept_stopping))?;
        Ok(Server {
            addr,
            routes,
            stopping,
            serial: AtomicU64::new(0),
        })
    }

    pub fn addr(&self) -> SocketAddr {
        self.addr
    }

    /// Serves `source` at a new unguessable path ending in `name`.
    pub fn publish(&self, source: Arc<dyn Source>, name: &str) -> Route {
        let token = self.token();
        self.routes.write().unwrap().insert(token.clone(), source);
        let url = format!("http://{}/s/{token}/{}", self.addr, encode(name));
        Route {
            routes: self.routes.clone(),
            token,
            url,
        }
    }

    fn token(&self) -> String {
        let serial = self.serial.fetch_add(1, Ordering::Relaxed);
        let part = || {
            let mut h = RandomState::new().build_hasher();
            h.write_u64(serial);
            h.finish()
        };
        format!("{:016x}{:016x}", part(), part())
    }
}

impl Drop for Server {
    fn drop(&mut self) {
        self.stopping.store(true, Ordering::SeqCst);
        let _ = TcpStream::connect_timeout(&self.addr, Duration::from_secs(1));
    }
}

impl Route {
    pub fn url(&self) -> &str {
        &self.url
    }
}

impl Drop for Route {
    fn drop(&mut self) {
        self.routes.write().unwrap().remove(&self.token);
    }
}

fn accept(
    listener: TcpListener,
    routes: Routes,
    handler: Option<Arc<dyn Handler>>,
    stopping: Arc<AtomicBool>,
) {
    for conn in listener.incoming() {
        if stopping.load(Ordering::SeqCst) {
            return;
        }
        let Ok(conn) = conn else { continue };
        let (routes, handler) = (routes.clone(), handler.clone());
        let spawned = thread::Builder::new()
            .name("stream-conn".into())
            .spawn(move || {
                if let Err(e) = serve(conn, &routes, handler.as_deref()) {
                    log::debug!("stream connection ended: {e}");
                }
            });
        if let Err(e) = spawned {
            log::warn!("no thread for a stream connection: {e}");
        }
    }
}

pub struct Request {
    pub method: String,
    pub path: String,
    headers: Vec<(String, String)>,
    pub body: Vec<u8>,
    keep_alive: bool,
}

impl Request {
    /// A request read by another process, such as one whose socket it hands over.
    pub fn new(method: &str, path: &str, headers: Vec<(String, String)>) -> Request {
        let mut request = Request {
            method: method.to_string(),
            path: path.to_string(),
            headers,
            body: Vec::new(),
            keep_alive: true,
        };
        if let Some(connection) = request.header("connection") {
            request.keep_alive = !connection.eq_ignore_ascii_case("close");
        }
        request
    }

    pub fn header(&self, name: &str) -> Option<&str> {
        self.headers
            .iter()
            .find(|(k, _)| k.eq_ignore_ascii_case(name))
            .map(|(_, v)| v.as_str())
    }
}

/// Sets how long a player may take no bytes before its connection is dropped, with the
/// fetches its request had under way; zero for never.
pub fn set_stall(stall: Duration) {
    STALL_MS.store(stall.as_millis() as u64, Ordering::Relaxed);
}

fn prepare(conn: &TcpStream) -> io::Result<()> {
    conn.set_nodelay(true)?;
    conn.set_read_timeout(Some(IDLE))?;
    let stall = STALL_MS.load(Ordering::Relaxed);
    conn.set_write_timeout((stall > 0).then(|| Duration::from_millis(stall)))?;
    let keepalive = TcpKeepalive::new().with_time(KEEPALIVE).with_interval(KEEPALIVE);
    SockRef::from(conn).set_tcp_keepalive(&keepalive)
}

/// Resets a connection a response failed on: closing it would queue a FIN behind the
/// bytes a stalled player never took.
fn reset(conn: &TcpStream, e: io::Error) -> io::Error {
    let _ = SockRef::from(conn).set_linger(Some(Duration::ZERO));
    e
}

fn serve(mut conn: TcpStream, routes: &Routes, handler: Option<&dyn Handler>) -> io::Result<()> {
    prepare(&conn)?;
    let mut input = BufReader::new(conn.try_clone()?);
    while let Some(request) = read_request(&mut input)? {
        if !respond(&mut conn, &request, routes, handler).map_err(|e| reset(&conn, e))? {
            return Ok(());
        }
    }
    Ok(())
}

/// What a handed connection has sent, for the process that handed it over.
#[derive(Default)]
pub struct Progress {
    pub bytes: AtomicU64,
    /// Where the latest request's range starts.
    pub start: AtomicU64,
}

/// Answers `request`, which another process read before handing its connection over,
/// with `reply` and `extra` headers, then closes the connection: a proxy or browser may
/// share it with requests that aren't the engine's.
pub fn serve_handed(
    mut conn: TcpStream,
    mut request: Request,
    reply: Reply,
    extra: &[(String, String)],
    progress: &Progress,
) -> io::Result<()> {
    prepare(&conn)?;
    request.keep_alive = false;
    match reply {
        Reply::Source(source) => match request.method.as_str() {
            "OPTIONS" => options(&mut conn, false),
            _ => send(&mut conn, &request, &*source, extra, Some(progress)),
        }
        .map(drop)
        .map_err(|e| reset(&conn, e)),
        Reply::Body {
            status,
            content_type,
            body,
        } => {
            let length = body.len().to_string();
            head(
                &mut conn,
                status,
                false,
                &[("Content-Type", content_type.into()), ("Content-Length", length)],
            )?;
            conn.write_all(&body)
        }
    }
}

fn options(conn: &mut TcpStream, keep: bool) -> io::Result<bool> {
    status(
        conn,
        204,
        keep,
        &[("Access-Control-Allow-Methods", "GET, HEAD, OPTIONS".into())],
    )
}

fn read_request(input: &mut BufReader<TcpStream>) -> io::Result<Option<Request>> {
    let mut line = String::new();
    let mut read = 0;
    if input.read_line(&mut line)? == 0 {
        return Ok(None);
    }
    let mut parts = line.split_whitespace();
    let (Some(method), Some(path), version) = (parts.next(), parts.next(), parts.next()) else {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "bad request line",
        ));
    };
    let mut request = Request {
        method: method.to_string(),
        path: path.to_string(),
        headers: Vec::new(),
        body: Vec::new(),
        keep_alive: version != Some("HTTP/1.0"),
    };
    loop {
        line.clear();
        let n = input.read_line(&mut line)?;
        read += n;
        if n == 0 || read > MAX_HEAD {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "bad request head",
            ));
        }
        let header = line.trim_end();
        if header.is_empty() {
            break;
        }
        if let Some((name, value)) = header.split_once(':') {
            request
                .headers
                .push((name.trim().to_string(), value.trim().to_string()));
        }
    }
    if let Some(connection) = request.header("connection") {
        request.keep_alive = !connection.eq_ignore_ascii_case("close");
    }
    let length = request
        .header("content-length")
        .map_or(Ok(0), str::parse::<usize>)
        .map_err(|_| io::Error::new(io::ErrorKind::InvalidData, "bad content length"))?;
    if length > MAX_BODY {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "request body too large",
        ));
    }
    request.body.resize(length, 0);
    input.read_exact(&mut request.body)?;
    Ok(Some(request))
}

/// Returns whether the connection stays open for another request.
fn respond(
    conn: &mut TcpStream,
    request: &Request,
    routes: &Routes,
    handler: Option<&dyn Handler>,
) -> io::Result<bool> {
    let keep = request.keep_alive;
    if request.method == "OPTIONS" {
        return options(conn, keep);
    }
    let source = match (request.path.strip_prefix("/s/"), handler) {
        (Some(rest), _) => {
            let token = rest.split('/').next().unwrap_or("");
            routes.read().unwrap().get(token).cloned()
        }
        (None, Some(handler)) => match handler.handle(request) {
            Reply::Source(source) => Some(source),
            Reply::Body {
                status,
                content_type,
                body,
            } => {
                let length = body.len().to_string();
                head(
                    conn,
                    status,
                    keep,
                    &[
                        ("Content-Type", content_type.into()),
                        ("Content-Length", length),
                    ],
                )?;
                conn.write_all(&body)?;
                return Ok(keep);
            }
        },
        (None, None) => None,
    };
    match source {
        Some(source) => send(conn, request, &*source, &[], None),
        None => status(conn, 404, keep, &[]),
    }
}

/// Answers a GET or HEAD for `source`'s bytes.
fn send(
    conn: &mut TcpStream,
    request: &Request,
    source: &dyn Source,
    more: &[(String, String)],
    progress: Option<&Progress>,
) -> io::Result<bool> {
    let keep = request.keep_alive;
    if !matches!(request.method.as_str(), "GET" | "HEAD") {
        return status(conn, 405, keep, &[]);
    }
    let info = match source.info(INFO_TIMEOUT) {
        Ok(info) => info,
        Err(e) if e.kind() == io::ErrorKind::TimedOut => return status(conn, 504, keep, &[]),
        Err(_) => return status(conn, 502, keep, &[]),
    };
    let length = info.length;
    let (code, start, end) = match Range::parse(request.header("range"), length) {
        Range::Unsatisfiable => {
            return status(
                conn,
                416,
                keep,
                &[("Content-Range", format!("bytes */{length}"))],
            );
        }
        Range::Whole => (200, 0, length.saturating_sub(1)),
        Range::Part { start, end } => (206, start, end),
    };
    let body = if length == 0 { 0 } else { end - start + 1 };
    let mut extra = vec![
        ("Content-Type", content_type(&info.name).to_string()),
        ("Content-Length", body.to_string()),
        ("Accept-Ranges", "bytes".into()),
    ];
    if code == 206 {
        extra.push(("Content-Range", format!("bytes {start}-{end}/{length}")));
    }
    extra.extend(more.iter().map(|(name, value)| (name.as_str(), value.clone())));
    head(conn, code, keep, &extra)?;
    if request.method == "HEAD" || body == 0 {
        return Ok(keep);
    }
    if let Some(progress) = progress {
        progress.start.store(start, Ordering::Relaxed);
    }
    let mut reader = match request.header("priority").is_some_and(background) {
        true => source.open_background()?,
        false => source.open()?,
    };
    reader.bound(end + 1);
    let mut offset = start;
    while offset <= end {
        let max = (end + 1 - offset).min(CHUNK as u64) as usize;
        let sent = reader.read(offset, max, &mut |bytes| {
            if bytes.is_empty() {
                return still_there(conn);
            }
            conn.write_all(bytes)?;
            if let Some(progress) = progress {
                progress.bytes.fetch_add(bytes.len() as u64, Ordering::Relaxed);
            }
            Ok(())
        })?;
        if sent == 0 {
            return Err(io::Error::new(
                io::ErrorKind::UnexpectedEof,
                "the source ended early",
            ));
        }
        offset += sent as u64;
    }
    Ok(keep)
}

/// Whether the client is still connected. Mid-response it has nothing to send, so the end
/// of its stream or a reset means it left.
fn still_there(conn: &TcpStream) -> io::Result<()> {
    conn.set_nonblocking(true)?;
    let peeked = conn.peek(&mut [0; 1]);
    conn.set_nonblocking(false)?;
    match peeked {
        Ok(0) => Err(io::Error::new(io::ErrorKind::ConnectionAborted, "the client left")),
        Ok(_) => Ok(()),
        Err(e) if e.kind() == io::ErrorKind::WouldBlock => Ok(()),
        Err(e) => Err(e),
    }
}

/// RFC 9218's lowest urgency, `u=7`, which it reserves for background work.
fn background(priority: &str) -> bool {
    priority
        .split(',')
        .any(|item| item.trim().strip_prefix("u=").is_some_and(|u| u.trim() == "7"))
}

fn status(
    conn: &mut TcpStream,
    code: u16,
    keep: bool,
    extra: &[(&str, String)],
) -> io::Result<bool> {
    let mut headers = extra.to_vec();
    headers.push(("Content-Length", "0".into()));
    head(conn, code, keep, &headers)?;
    Ok(keep)
}

fn head(conn: &mut TcpStream, code: u16, keep: bool, extra: &[(&str, String)]) -> io::Result<()> {
    let mut out = format!("HTTP/1.1 {code} {}\r\n", reason(code));
    for (name, value) in extra {
        out.push_str(&format!("{name}: {value}\r\n"));
    }
    out.push_str("Access-Control-Allow-Origin: *\r\n");
    out.push_str("Access-Control-Allow-Headers: Range\r\n");
    out.push_str("Access-Control-Expose-Headers: Content-Range, Content-Length, Accept-Ranges\r\n");
    out.push_str("Cache-Control: no-store\r\n");
    out.push_str(if keep {
        "Connection: keep-alive\r\n\r\n"
    } else {
        "Connection: close\r\n\r\n"
    });
    conn.write_all(out.as_bytes())
}

fn reason(code: u16) -> &'static str {
    match code {
        200 => "OK",
        202 => "Accepted",
        204 => "No Content",
        206 => "Partial Content",
        400 => "Bad Request",
        401 => "Unauthorized",
        404 => "Not Found",
        405 => "Method Not Allowed",
        409 => "Conflict",
        416 => "Range Not Satisfiable",
        500 => "Internal Server Error",
        502 => "Bad Gateway",
        503 => "Service Unavailable",
        504 => "Gateway Timeout",
        _ => "",
    }
}

fn content_type(name: &str) -> &'static str {
    let ext = name
        .rsplit_once('.')
        .map(|(_, e)| e.to_ascii_lowercase())
        .unwrap_or_default();
    match ext.as_str() {
        "mkv" => "video/x-matroska",
        "mp4" | "m4v" => "video/mp4",
        "webm" => "video/webm",
        "avi" => "video/x-msvideo",
        "mov" => "video/quicktime",
        "ts" | "m2ts" | "mts" => "video/mp2t",
        "wmv" => "video/x-ms-wmv",
        "flv" => "video/x-flv",
        "mpg" | "mpeg" => "video/mpeg",
        "mp3" => "audio/mpeg",
        "flac" => "audio/flac",
        "srt" => "application/x-subrip",
        "ass" | "ssa" => "text/x-ssa",
        "tar" => "application/x-tar",
        _ => "application/octet-stream",
    }
}

fn encode(name: &str) -> String {
    let mut out = String::with_capacity(name.len());
    for b in name.bytes() {
        if b.is_ascii_alphanumeric() || matches!(b, b'-' | b'.' | b'_' | b'~') {
            out.push(b as char);
        } else {
            out.push_str(&format!("%{b:02X}"));
        }
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::source::{FileInfo, Reader};
    use std::io::Read;

    struct Bytes(Vec<u8>);

    impl Source for Bytes {
        fn info(&self, _: Duration) -> io::Result<FileInfo> {
            Ok(FileInfo {
                name: "a b.mkv".into(),
                length: self.0.len() as u64,
            })
        }

        fn open(&self) -> io::Result<Box<dyn Reader>> {
            Ok(Box::new(BytesReader(self.0.clone())))
        }
    }

    struct BytesReader(Vec<u8>);

    impl Reader for BytesReader {
        fn read(
            &mut self,
            offset: u64,
            max: usize,
            sink: &mut dyn FnMut(&[u8]) -> io::Result<()>,
        ) -> io::Result<usize> {
            let start = offset as usize;
            let end = (start + max.min(7)).min(self.0.len());
            sink(&self.0[start..end])?;
            Ok(end - start)
        }
    }

    fn exchange(addr: SocketAddr, raw: &str) -> String {
        let mut c = TcpStream::connect(addr).unwrap();
        c.write_all(raw.as_bytes()).unwrap();
        let mut out = String::new();
        c.read_to_string(&mut out).unwrap();
        out
    }

    #[test]
    fn serves_ranges_over_one_connection() {
        let server = Server::bind("127.0.0.1:0".parse().unwrap()).unwrap();
        let data: Vec<u8> = (b'a'..=b'z').collect();
        let route = server.publish(Arc::new(Bytes(data)), "a b.mkv");
        assert!(route.url().ends_with("/a%20b.mkv"));
        let path = route
            .url()
            .split_once(&server.addr().to_string())
            .unwrap()
            .1
            .to_string();
        let both = exchange(
            server.addr(),
            &format!(
                "GET {path} HTTP/1.1\r\nRange: bytes=2-11\r\n\r\nHEAD {path} HTTP/1.1\r\nConnection: close\r\n\r\n"
            ),
        );
        let (first, second) = both.split_once("cdefghijkl").unwrap();
        assert!(first.starts_with("HTTP/1.1 206 Partial Content\r\n"));
        assert!(first.contains("Content-Range: bytes 2-11/26\r\n"));
        assert!(first.contains("Content-Type: video/x-matroska\r\n"));
        assert!(
            second.starts_with("HTTP/1.1 200 OK\r\n") && second.contains("Content-Length: 26\r\n")
        );

        let past = exchange(
            server.addr(),
            &format!("GET {path} HTTP/1.1\r\nRange: bytes=26-\r\nConnection: close\r\n\r\n"),
        );
        assert!(past.starts_with("HTTP/1.1 416") && past.contains("Content-Range: bytes */26"));
        drop(route);
        let gone = exchange(server.addr(), &format!("GET {path} HTTP/1.0\r\n\r\n"));
        assert!(gone.starts_with("HTTP/1.1 404"));
    }

    struct Echo;

    impl Handler for Echo {
        fn handle(&self, request: &Request) -> Reply {
            match request.method.as_str() {
                "POST" => Reply::Body {
                    status: 200,
                    content_type: "text/plain",
                    body: request.body.clone(),
                },
                _ => Reply::Source(Arc::new(Bytes((b'a'..=b'z').collect()))),
            }
        }
    }

    #[test]
    fn hands_other_requests_to_the_handler() {
        let server =
            Server::bind_with("127.0.0.1:0".parse().unwrap(), Some(Arc::new(Echo))).unwrap();
        let out = exchange(
            server.addr(),
            "POST /x HTTP/1.1\r\nContent-Length: 5\r\n\r\nhelloGET /y HTTP/1.1\r\nRange: bytes=0-2\r\nConnection: close\r\n\r\n",
        );
        let (first, second) = out.split_once("hello").unwrap();
        assert!(
            first.starts_with("HTTP/1.1 200 OK\r\n") && first.contains("Content-Length: 5\r\n")
        );
        assert!(second.starts_with("HTTP/1.1 206") && second.ends_with("abc"));
    }
}
