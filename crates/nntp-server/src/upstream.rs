use crate::tls::Stream;
use std::io::{self, BufRead, BufReader, Write};
use std::net::TcpStream;
use std::sync::{Condvar, Mutex};
use std::time::Duration;

/// A real provider the store is filled from (record mode), with a capped connection pool.
pub struct Upstream {
    host: String,
    port: u16,
    tls: bool,
    user: Option<String>,
    pass: Option<String>,
    max: usize,
    pool: Mutex<Pool>,
    freed: Condvar,
}

struct Pool {
    idle: Vec<Conn>,
    open: usize,
}

pub struct Conn(BufReader<Stream>);

impl Upstream {
    /// `PREFIX_HOST`, `_PORT`, `_TLS`, `_USER`, `_PASS` and `_CONNS`.
    pub fn from_env(prefix: &str) -> Result<Upstream, String> {
        let var = |name: &str| std::env::var(format!("{prefix}_{name}")).ok();
        let host = var("HOST").ok_or(format!("{prefix}_HOST is not set"))?;
        let tls = var("TLS").is_some_and(|v| matches!(v.as_str(), "1" | "true" | "yes"));
        let port = match var("PORT") {
            Some(p) => p.parse().map_err(|_| format!("{prefix}_PORT: bad port"))?,
            None if tls => 563,
            None => 119,
        };
        Ok(Upstream {
            host,
            port,
            tls,
            user: var("USER"),
            pass: var("PASS"),
            max: var("CONNS").and_then(|c| c.parse().ok()).unwrap_or(8),
            pool: Mutex::new(Pool {
                idle: Vec::new(),
                open: 0,
            }),
            freed: Condvar::new(),
        })
    }

    /// The article body as sent, or `None` when the provider answers 430.
    pub fn body(&self, id: &str) -> io::Result<Option<Vec<u8>>> {
        self.with_conn(|conn| {
            let status = conn.command(&format!("BODY <{id}>"))?;
            match status.get(..3) {
                Some("222") => conn.read_body().map(Some),
                Some("430" | "423" | "451") => Ok(None),
                _ => Err(io::Error::other(format!("upstream BODY: {status}"))),
            }
        })
    }

    pub fn stat(&self, id: &str) -> io::Result<bool> {
        self.with_conn(|conn| {
            let status = conn.command(&format!("STAT <{id}>"))?;
            match status.get(..3) {
                Some("223") => Ok(true),
                Some("430" | "423" | "451") => Ok(false),
                _ => Err(io::Error::other(format!("upstream STAT: {status}"))),
            }
        })
    }

    /// Runs `f` on a pooled connection; one that errors is dropped instead of returned.
    /// An idle connection the provider has since closed gets one retry on a new one.
    fn with_conn<T>(&self, f: impl Fn(&mut Conn) -> io::Result<T>) -> io::Result<T> {
        let (mut conn, idle) = self.checkout()?;
        let mut result = f(&mut conn);
        if result.is_err() && idle {
            match self.dial() {
                Ok(fresh) => {
                    conn = fresh;
                    result = f(&mut conn);
                }
                Err(e) => result = Err(e),
            }
        }
        let mut pool = self.pool.lock().unwrap_or_else(|e| e.into_inner());
        if result.is_ok() {
            pool.idle.push(conn);
        } else {
            pool.open -= 1;
        }
        self.freed.notify_one();
        result
    }

    /// A connection, and whether it sat idle in the pool.
    fn checkout(&self) -> io::Result<(Conn, bool)> {
        let mut pool = self.pool.lock().unwrap_or_else(|e| e.into_inner());
        loop {
            if let Some(conn) = pool.idle.pop() {
                return Ok((conn, true));
            }
            if pool.open < self.max {
                pool.open += 1;
                drop(pool);
                return self.dial().map(|conn| (conn, false)).inspect_err(|_| {
                    self.pool.lock().unwrap_or_else(|e| e.into_inner()).open -= 1;
                    self.freed.notify_one();
                });
            }
            pool = self.freed.wait(pool).unwrap_or_else(|e| e.into_inner());
        }
    }

    pub fn dial(&self) -> io::Result<Conn> {
        let tcp = TcpStream::connect((self.host.as_str(), self.port))?;
        tcp.set_read_timeout(Some(Duration::from_secs(60)))?;
        let mut conn = Conn(BufReader::new(Stream::connect(tcp, &self.host, self.tls)?));
        let greeting = conn.line()?;
        if !greeting.starts_with("200") && !greeting.starts_with("201") {
            return Err(io::Error::other(format!("upstream greeting: {greeting}")));
        }
        if let Some(user) = &self.user {
            let reply = conn.command(&format!("AUTHINFO USER {user}"))?;
            if reply.starts_with("381") {
                let pass = self.pass.as_deref().unwrap_or("");
                let reply = conn.command(&format!("AUTHINFO PASS {pass}"))?;
                if !reply.starts_with("281") {
                    return Err(io::Error::other(format!("upstream auth: {}", &reply[..3])));
                }
            } else if !reply.starts_with("281") {
                return Err(io::Error::other(format!("upstream auth: {reply}")));
            }
        }
        Ok(conn)
    }
}

impl Conn {
    pub fn command(&mut self, line: &str) -> io::Result<String> {
        let stream = self.0.get_mut();
        stream.write_all(line.as_bytes())?;
        stream.write_all(b"\r\n")?;
        stream.flush()?;
        self.line()
    }

    fn line(&mut self) -> io::Result<String> {
        let mut line = String::new();
        if self.0.read_line(&mut line)? == 0 {
            return Err(io::ErrorKind::UnexpectedEof.into());
        }
        Ok(line.trim_end().to_string())
    }

    /// Lines up to the closing `.`, kept dot-stuffed with their CRLFs.
    pub fn read_body(&mut self) -> io::Result<Vec<u8>> {
        let mut body = Vec::with_capacity(1 << 20);
        let mut line = Vec::with_capacity(256);
        loop {
            line.clear();
            if self.0.read_until(b'\n', &mut line)? == 0 {
                return Err(io::ErrorKind::UnexpectedEof.into());
            }
            if line == b".\r\n" || line == b".\n" {
                return Ok(body);
            }
            body.extend_from_slice(&line);
        }
    }
}
