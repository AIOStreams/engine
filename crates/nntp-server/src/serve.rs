use crate::Args;
use crate::faults::{Delivery, Faults};
use crate::shaper::Pace;
use crate::store::{Lookup, Store};
use crate::tls::{self, Stream};
use crate::upstream::Upstream;
use rustls::ServerConfig;
use std::fs::File;
use std::io::{self, BufRead, BufReader, BufWriter, Write};
use std::net::{Shutdown, SocketAddr, TcpListener, TcpStream};
use std::path::Path;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

const CHUNK: usize = 64 << 10;

struct Server {
    store: Store,
    upstream: Option<Upstream>,
    /// A recording holds the bodies its clients read but not the STATs they will ask.
    presume_present: bool,
    faults: Faults,
    tls: Option<Arc<ServerConfig>>,
    login: Option<(String, String)>,
    /// Connections a user may hold; 0 is no limit.
    max_conns: usize,
    latency: Duration,
    miss_latency: Option<Duration>,
    jitter: Duration,
    rate: Option<u64>,
    total: Option<Pace>,
    active: AtomicUsize,
    sent: AtomicU64,
    bodies: AtomicU64,
    missing: AtomicU64,
    /// Articles asked of the upstream provider, found or not.
    recorded: AtomicU64,
    quiet: AtomicBool,
    log: Option<Mutex<BufWriter<File>>>,
    started: Instant,
    connections: AtomicU64,
}

/// Starts serving on its own threads; returns the address it listens on.
pub fn start(args: &Args) -> Result<SocketAddr, String> {
    let store = Store::open(Path::new(args.required("store")?)).map_err(|e| e.to_string())?;
    let login = match (args.get("user"), args.get("pass")) {
        (Some(u), Some(p)) => Some((u.to_string(), p.to_string())),
        (None, None) => None,
        _ => return Err("--user and --pass go together".into()),
    };
    let server = Arc::new(Server {
        store,
        upstream: args
            .get("upstream-env")
            .map(Upstream::from_env)
            .transpose()?,
        presume_present: args.has("presume-present"),
        faults: Faults::from_args(args)?,
        tls: args.has("tls").then(tls::server_config).transpose()?,
        login,
        max_conns: args.number("max-conns", 0)?,
        latency: Duration::from_millis(args.number("latency", 0)?),
        miss_latency: args
            .get("miss-latency")
            .map(|v| v.parse().map(Duration::from_millis))
            .transpose()
            .map_err(|_| "--miss-latency: bad number")?,
        jitter: Duration::from_millis(args.number("jitter", 0)?),
        rate: args.size("rate")?,
        total: args.size("total-rate")?.map(Pace::new),
        active: AtomicUsize::new(0),
        sent: AtomicU64::new(0),
        bodies: AtomicU64::new(0),
        missing: AtomicU64::new(0),
        recorded: AtomicU64::new(0),
        quiet: AtomicBool::new(false),
        log: args
            .get("log")
            .map(|path| File::create(path).map(|f| Mutex::new(BufWriter::new(f))))
            .transpose()
            .map_err(|e| format!("--log: {e}"))?,
        started: Instant::now(),
        connections: AtomicU64::new(0),
    });
    let listen = args.get("listen").unwrap_or("127.0.0.1:1119");
    let listener = TcpListener::bind(listen).map_err(|e| format!("{listen}: {e}"))?;
    let addr = listener.local_addr().map_err(|e| e.to_string())?;
    if args.has("quiet") {
        server.quiet.store(true, Ordering::Relaxed);
    } else {
        eprintln!("nntp-server on {addr}{}", if server.tls.is_some() { " (TLS)" } else { "" });
        let reporter = server.clone();
        thread::spawn(move || reporter.report());
    }
    thread::spawn(move || {
        for tcp in listener.incoming().flatten() {
            let server = server.clone();
            thread::spawn(move || {
                if let Err(e) = server.handle(tcp)
                    && !server.quiet.load(Ordering::Relaxed)
                    && !matches!(
                        e.kind(),
                        io::ErrorKind::UnexpectedEof
                            | io::ErrorKind::ConnectionReset
                            | io::ErrorKind::ConnectionAborted
                    )
                {
                    eprintln!("connection: {e}");
                }
            });
        }
    });
    Ok(addr)
}

impl Server {
    fn handle(&self, tcp: TcpStream) -> io::Result<()> {
        tcp.set_nodelay(true)?;
        let stream = Stream::accept(tcp, self.tls.as_ref())?;
        let mut conn = Conn {
            io: BufReader::with_capacity(CHUNK, stream),
            pace: self.rate.map(Pace::new),
            counted: false,
            rng: seed(),
            id: self.connections.fetch_add(1, Ordering::Relaxed),
        };
        let result = self.session(&mut conn);
        if conn.counted {
            self.active.fetch_sub(1, Ordering::Relaxed);
        }
        result
    }

    fn session(&self, conn: &mut Conn) -> io::Result<()> {
        if self.login.is_none() {
            if !self.admit(conn) {
                return conn.reply("502 too many connections");
            }
            conn.reply("200 nntp-server ready")?;
        } else {
            conn.reply("200 nntp-server ready (auth required)")?;
        }
        let mut user = None;
        let mut authed = self.login.is_none();
        loop {
            let Some(line) = conn.line()? else {
                return Ok(());
            };
            let (verb, arg) = line.split_once(' ').unwrap_or((&line, ""));
            let verb = verb.to_ascii_uppercase();
            let id = arg.trim().trim_start_matches('<').trim_end_matches('>');
            match verb.as_str() {
                "AUTHINFO" => {
                    let (kind, value) = arg.split_once(' ').unwrap_or((arg, ""));
                    match (kind.to_ascii_uppercase().as_str(), &self.login) {
                        (_, None) => conn.reply("281 ok")?,
                        ("USER", Some(_)) => {
                            user = Some(value.to_string());
                            conn.reply("381 password required")?;
                        }
                        ("PASS", Some((u, p))) => {
                            if user.as_deref() != Some(u.as_str()) || value != p {
                                conn.reply("481 authentication failed")?;
                            } else if !conn.counted && !self.admit(conn) {
                                conn.reply("482 too many connections for your user")?;
                            } else {
                                authed = true;
                                conn.reply("281 authentication accepted")?;
                            }
                        }
                        _ => conn.reply("501 bad AUTHINFO")?,
                    }
                }
                "QUIT" => return conn.reply("205 bye"),
                _ if !authed => conn.reply("480 authentication required")?,
                "DATE" => {
                    let now = SystemTime::now()
                        .duration_since(UNIX_EPOCH)
                        .unwrap_or_default();
                    conn.reply(&format!("111 {}", date(now.as_secs())))?;
                }
                "GROUP" => conn.reply(&format!("211 0 0 0 {}", arg.trim()))?,
                "STAT" => {
                    let asked = Instant::now();
                    match self.stat(id) {
                        Ok(present) => {
                            conn.wait(self.answer_latency(present), self.jitter);
                            conn.reply(&if present {
                                format!("223 0 <{id}>")
                            } else {
                                "430 no such article".into()
                            })?;
                            self.log(conn.id, "STAT", id, if present { 223 } else { 430 }, 0, asked);
                        }
                        Err(e) => {
                            conn.reply(&format!("503 upstream: {e}"))?;
                            self.log(conn.id, "STAT", id, 503, 0, asked);
                        }
                    }
                }
                "BODY" => {
                    let asked = Instant::now();
                    let article = self.article(id);
                    conn.wait(
                        self.answer_latency(matches!(article, Ok(Some(_)))),
                        self.jitter,
                    );
                    match article {
                        Ok(Some(body)) => {
                            self.send_body(conn, id, &body)?;
                            self.log(conn.id, "BODY", id, 222, body.len(), asked);
                        }
                        Ok(None) => {
                            self.missing.fetch_add(1, Ordering::Relaxed);
                            conn.reply("430 no such article")?;
                            self.log(conn.id, "BODY", id, 430, 0, asked);
                        }
                        Err(e) => conn.reply(&format!("503 upstream: {e}"))?,
                    }
                }
                _ => conn.reply("500 command not supported")?,
            }
        }
    }

    /// Real providers take far longer to answer 430 than to find an article.
    fn answer_latency(&self, present: bool) -> Duration {
        match (present, self.miss_latency) {
            (false, Some(miss)) => miss,
            _ => self.latency,
        }
    }

    fn admit(&self, conn: &mut Conn) -> bool {
        let n = self.active.fetch_add(1, Ordering::Relaxed);
        if self.max_conns > 0 && n >= self.max_conns {
            self.active.fetch_sub(1, Ordering::Relaxed);
            return false;
        }
        conn.counted = true;
        true
    }

    fn article(&self, id: &str) -> io::Result<Option<Vec<u8>>> {
        if self.faults.is_missing(id) {
            return Ok(None);
        }
        match self.store.get(id)? {
            Lookup::Body(body) => Ok(Some(body)),
            Lookup::Missing if self.upstream.is_none() => Ok(None),
            // Asked again while recording: an earlier run's marker may be stale.
            Lookup::Missing | Lookup::Unknown => {
                let Some(upstream) = &self.upstream else {
                    return Ok(None);
                };
                let body = upstream.body(id)?;
                self.recorded.fetch_add(1, Ordering::Relaxed);
                match &body {
                    Some(b) => self.store.put(id, b)?,
                    None => self.store.put_missing(id)?,
                }
                Ok(body)
            }
        }
    }

    /// An error is the upstream failing, which isn't an answer about the article.
    fn stat(&self, id: &str) -> io::Result<bool> {
        if self.faults.is_missing(id) {
            return Ok(self.faults.stat_lies);
        }
        match (self.store.get(id)?, &self.upstream) {
            (Lookup::Body(_), _) => Ok(true),
            (Lookup::Unknown, _) if self.presume_present => Ok(true),
            (Lookup::Missing | Lookup::Unknown, Some(upstream)) => upstream.stat(id),
            (Lookup::Missing, None) => Ok(self.faults.stat_lies),
            (Lookup::Unknown, None) => Ok(false),
        }
    }

    fn send_body(&self, conn: &mut Conn, id: &str, body: &[u8]) -> io::Result<()> {
        let delivery = self.faults.delivery(id);
        let corrupted;
        let body = if delivery == Delivery::Corrupt {
            corrupted = corrupt(body);
            &corrupted[..]
        } else {
            body
        };
        conn.write(format!("222 0 <{id}>\r\n").as_bytes(), self)?;
        let half = body.len() / 2;
        match delivery {
            Delivery::Stall => {
                conn.write(&body[..half], self)?;
                conn.flush()?;
                thread::sleep(self.faults.stall_for);
                conn.write(&body[half..], self)?;
            }
            Delivery::Drop => {
                conn.write(&body[..half], self)?;
                conn.flush()?;
                let _ = conn.io.get_ref().tcp().shutdown(Shutdown::Both);
                return Err(io::ErrorKind::ConnectionReset.into());
            }
            Delivery::Whole | Delivery::Corrupt => conn.write(body, self)?,
        }
        conn.write(b".\r\n", self)?;
        conn.flush()?;
        self.bodies.fetch_add(1, Ordering::Relaxed);
        Ok(())
    }

    /// One line per answered command: milliseconds since start, connection, verb,
    /// message-id, status, body bytes and milliseconds taken.
    fn log(&self, conn: u64, verb: &str, id: &str, status: u16, bytes: usize, asked: Instant) {
        let Some(log) = &self.log else {
            return;
        };
        let line = format!(
            "{}\t{conn}\t{verb}\t{id}\t{status}\t{bytes}\t{}\n",
            asked.duration_since(self.started).as_millis(),
            asked.elapsed().as_millis()
        );
        let mut log = log.lock().unwrap_or_else(|e| e.into_inner());
        let _ = log.write_all(line.as_bytes()).and_then(|_| log.flush());
    }

    fn report(&self) {
        let mut last = 0;
        loop {
            thread::sleep(Duration::from_secs(5));
            let sent = self.sent.load(Ordering::Relaxed);
            if sent == last {
                continue;
            }
            eprintln!(
                "{} connections, {:.1} MiB/s, {} bodies, {} missing, {} recorded",
                self.active.load(Ordering::Relaxed),
                (sent - last) as f64 / 5.0 / (1 << 20) as f64,
                self.bodies.load(Ordering::Relaxed),
                self.missing.load(Ordering::Relaxed),
                self.recorded.load(Ordering::Relaxed),
            );
            last = sent;
        }
    }
}

struct Conn {
    io: BufReader<Stream>,
    pace: Option<Pace>,
    counted: bool,
    rng: u64,
    id: u64,
}

impl Conn {
    fn line(&mut self) -> io::Result<Option<String>> {
        let mut line = String::new();
        if self.io.read_line(&mut line)? == 0 {
            return Ok(None);
        }
        Ok(Some(line.trim_end().to_string()))
    }

    fn reply(&mut self, line: &str) -> io::Result<()> {
        let out = self.io.get_mut();
        out.write_all(line.as_bytes())?;
        out.write_all(b"\r\n")?;
        out.flush()
    }

    fn write(&mut self, bytes: &[u8], server: &Server) -> io::Result<()> {
        for chunk in bytes.chunks(CHUNK) {
            if let Some(pace) = &self.pace {
                pace.take(chunk.len());
            }
            if let Some(total) = &server.total {
                total.take(chunk.len());
            }
            self.io.get_mut().write_all(chunk)?;
            server.sent.fetch_add(chunk.len() as u64, Ordering::Relaxed);
        }
        Ok(())
    }

    fn flush(&mut self) -> io::Result<()> {
        self.io.get_mut().flush()
    }

    fn wait(&mut self, latency: Duration, jitter: Duration) {
        let extra = if jitter.is_zero() {
            Duration::ZERO
        } else {
            self.rng ^= self.rng << 13;
            self.rng ^= self.rng >> 7;
            self.rng ^= self.rng << 17;
            Duration::from_nanos(self.rng % jitter.as_nanos().max(1) as u64)
        };
        let total = latency + extra;
        if !total.is_zero() {
            thread::sleep(total);
        }
    }
}

/// A copy with one data byte changed, past the `=y` header lines, so the decoded part
/// fails its CRC while the framing stays intact.
fn corrupt(body: &[u8]) -> Vec<u8> {
    let mut out = body.to_vec();
    let mut at = out.len() / 2;
    while at < out.len() && matches!(out[at], b'\r' | b'\n' | b'=' | b'.') {
        at += 1;
    }
    if at < out.len() {
        out[at] = if out[at] == b'A' { b'B' } else { b'A' };
    }
    out
}

fn seed() -> u64 {
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .subsec_nanos();
    u64::from(nanos) | 1
}

/// `YYYYMMDDhhmmss` in UTC.
fn date(secs: u64) -> String {
    let days = secs / 86_400;
    let rem = secs % 86_400;
    // Civil-from-days (Howard Hinnant).
    let z = days as i64 + 719_468;
    let era = z.div_euclid(146_097);
    let doe = z - era * 146_097;
    let yoe = (doe - doe / 1460 + doe / 36_524 - doe / 146_096) / 365;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let day = doy - (153 * mp + 2) / 5 + 1;
    let month = if mp < 10 { mp + 3 } else { mp - 9 };
    let year = yoe + era * 400 + i64::from(month <= 2);
    format!(
        "{year:04}{month:02}{day:02}{:02}{:02}{:02}",
        rem / 3600,
        rem % 3600 / 60,
        rem % 60
    )
}
