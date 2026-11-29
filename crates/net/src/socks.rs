//! SOCKS5 (RFC 1928, with RFC 1929 passwords): connections and datagrams that
//! leave through a proxy.

use std::io::{self, ErrorKind, Read, Write};
use std::net::{IpAddr, Ipv4Addr, SocketAddr, TcpStream, ToSocketAddrs};

use std::time::Duration;

const VERSION: u8 = 5;
const NO_AUTH: u8 = 0;
const PASSWORD: u8 = 2;
const CONNECT: u8 = 1;
const UDP_ASSOCIATE: u8 = 3;
const IPV4: u8 = 1;
const DOMAIN: u8 = 3;
const IPV6: u8 = 4;
pub(crate) const SETUP: Duration = Duration::from_secs(10);

/// A SOCKS5 proxy, from `socks5://[user:password@]host:port`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Proxy {
    pub host: String,
    pub port: u16,
    pub auth: Option<(String, String)>,
}

impl Proxy {
    pub fn parse(url: &str) -> Option<Proxy> {
        let rest = url
            .strip_prefix("socks5://")
            .or_else(|| url.strip_prefix("socks5h://"))?;
        let (auth, host) = match rest.rsplit_once('@') {
            Some((auth, host)) => {
                let (user, password) = auth.split_once(':')?;
                (Some((user.to_string(), password.to_string())), host)
            }
            None => (None, rest),
        };
        let host = host.trim_end_matches('/');
        let (host, port) = host.rsplit_once(':')?;
        Some(Proxy {
            host: host.trim_matches(['[', ']']).to_string(),
            port: port.parse().ok()?,
            auth,
        })
    }

    /// The proxy's address; looked up once, at start.
    pub fn resolve(&self) -> io::Result<SocketAddr> {
        (self.host.as_str(), self.port)
            .to_socket_addrs()?
            .next()
            .ok_or_else(|| io::Error::new(ErrorKind::NotFound, "the proxy's host did not resolve"))
    }

    /// The URL ureq takes for HTTP trackers, with names resolved by the proxy.
    pub fn url(&self) -> String {
        match &self.auth {
            Some((user, password)) => {
                format!("socks5h://{user}:{password}@{}:{}", self.host, self.port)
            }
            None => format!("socks5h://{}:{}", self.host, self.port),
        }
    }

    /// Asks the proxy, over `stream`, to relay datagrams. The stream must stay open
    /// for as long as they are sent; the address is where to send them.
    pub fn associate(&self, mut stream: TcpStream) -> io::Result<(TcpStream, SocketAddr)> {
        let proxy = stream.peer_addr()?;
        stream.set_read_timeout(Some(SETUP))?;
        stream.set_write_timeout(Some(SETUP))?;
        let mut h = Handshake::new(
            UDP_ASSOCIATE,
            SocketAddr::from((Ipv4Addr::UNSPECIFIED, 0)),
            self.auth.clone(),
        );
        let mut buf = [0u8; 512];
        let relay = loop {
            let out = h.take_output();
            if !out.is_empty() {
                stream.write_all(&out)?;
            }
            let n = stream.read(&mut buf)?;
            if n == 0 {
                return Err(io::Error::new(
                    ErrorKind::UnexpectedEof,
                    "the proxy closed the connection",
                ));
            }
            if let Some(bound) = h.received(&buf[..n])? {
                break bound;
            }
        };
        stream.set_read_timeout(None)?;
        let relay = if relay.ip().is_unspecified() {
            SocketAddr::new(proxy.ip(), relay.port())
        } else {
            relay
        };
        Ok((stream, relay))
    }
}

enum Step {
    Method,
    Password,
    Reply,
    Done,
}

/// One connection's handshake with the proxy, fed bytes as they come.
pub(crate) struct Handshake {
    command: u8,
    target: SocketAddr,
    auth: Option<(String, String)>,
    step: Step,
    out: Vec<u8>,
    inbox: Vec<u8>,
}

impl Handshake {
    pub fn connect(target: SocketAddr, auth: Option<(String, String)>) -> Handshake {
        Handshake::new(CONNECT, target, auth)
    }

    fn new(command: u8, target: SocketAddr, auth: Option<(String, String)>) -> Handshake {
        let mut out = vec![VERSION];
        if auth.is_some() {
            out.extend_from_slice(&[2, NO_AUTH, PASSWORD]);
        } else {
            out.extend_from_slice(&[1, NO_AUTH]);
        }
        Handshake {
            command,
            target,
            auth,
            step: Step::Method,
            out,
            inbox: Vec::new(),
        }
    }

    /// Bytes to send to the proxy now.
    pub fn take_output(&mut self) -> Vec<u8> {
        std::mem::take(&mut self.out)
    }

    /// Takes the proxy's bytes; the address it bound once the handshake is over.
    pub fn received(&mut self, data: &[u8]) -> io::Result<Option<SocketAddr>> {
        self.inbox.extend_from_slice(data);
        loop {
            match self.step {
                Step::Method => {
                    if self.inbox.len() < 2 {
                        return Ok(None);
                    }
                    let method = self.inbox[1];
                    self.inbox.drain(..2);
                    match (method, &self.auth) {
                        (NO_AUTH, _) => self.request(),
                        (PASSWORD, Some((user, password))) => {
                            self.out.push(1);
                            self.out.push(user.len() as u8);
                            self.out.extend_from_slice(user.as_bytes());
                            self.out.push(password.len() as u8);
                            self.out.extend_from_slice(password.as_bytes());
                            self.step = Step::Password;
                        }
                        _ => return Err(refused("the proxy accepts none of our login methods")),
                    }
                }
                Step::Password => {
                    if self.inbox.len() < 2 {
                        return Ok(None);
                    }
                    if self.inbox[1] != 0 {
                        return Err(refused("the proxy refused the user and password"));
                    }
                    self.inbox.drain(..2);
                    self.request();
                }
                Step::Reply => {
                    let Some((bound, len)) = reply(&self.inbox)? else {
                        return Ok(None);
                    };
                    self.inbox.drain(..len);
                    self.step = Step::Done;
                    return Ok(Some(bound));
                }
                Step::Done => return Ok(None),
            }
        }
    }

    fn request(&mut self) {
        self.out.extend_from_slice(&[VERSION, self.command, 0]);
        write_addr(&mut self.out, self.target);
        self.step = Step::Reply;
    }
}

fn refused(why: &str) -> io::Error {
    io::Error::new(ErrorKind::PermissionDenied, why.to_string())
}

fn write_addr(out: &mut Vec<u8>, addr: SocketAddr) {
    match addr.ip() {
        IpAddr::V4(ip) => {
            out.push(IPV4);
            out.extend_from_slice(&ip.octets());
        }
        IpAddr::V6(ip) => {
            out.push(IPV6);
            out.extend_from_slice(&ip.octets());
        }
    }
    out.extend_from_slice(&addr.port().to_be_bytes());
}

/// An address at the start of `b`, and how many bytes it took.
fn read_addr(b: &[u8]) -> Option<(SocketAddr, usize)> {
    let (ip, len): (IpAddr, usize) = match *b.first()? {
        IPV4 if b.len() >= 7 => (<[u8; 4]>::try_from(&b[1..5]).ok()?.into(), 5),
        IPV6 if b.len() >= 19 => (<[u8; 16]>::try_from(&b[1..17]).ok()?.into(), 17),
        DOMAIN if b.len() >= 2 && b.len() >= 2 + b[1] as usize + 2 => {
            (Ipv4Addr::UNSPECIFIED.into(), 2 + b[1] as usize)
        }
        _ => return None,
    };
    let port = u16::from_be_bytes([b[len], b[len + 1]]);
    Some((SocketAddr::new(ip, port), len + 2))
}

/// A reply to a request: the bound address and the reply's length, when it has all arrived.
fn reply(b: &[u8]) -> io::Result<Option<(SocketAddr, usize)>> {
    if b.len() < 4 {
        return Ok(None);
    }
    match b[1] {
        0 => {}
        3..=6 => {
            let why = format!("the proxy could not reach the address (code {})", b[1]);
            return Err(io::Error::new(ErrorKind::ConnectionRefused, why));
        }
        code => return Err(refused(&format!("the proxy refused the request (code {code})"))),
    }
    Ok(read_addr(&b[3..]).map(|(addr, len)| (addr, 3 + len)))
}

/// Whether a failed handshake was the proxy's fault, not the address it was asked for:
/// codes 3 to 6 say the proxy works but the address doesn't answer.
pub(crate) fn proxy_at_fault(e: &io::Error) -> bool {
    e.kind() != ErrorKind::ConnectionRefused
}

/// Wraps a datagram for the proxy's relay.
pub(crate) fn wrap(to: SocketAddr, data: &[u8]) -> Vec<u8> {
    let mut out = Vec::with_capacity(data.len() + 22);
    out.extend_from_slice(&[0, 0, 0]);
    write_addr(&mut out, to);
    out.extend_from_slice(data);
    out
}

/// A datagram from the relay: who sent it and what. Fragments are dropped.
pub(crate) fn unwrap(b: &[u8]) -> Option<(SocketAddr, &[u8])> {
    if b.len() < 4 || b[2] != 0 {
        return None;
    }
    let (from, len) = read_addr(&b[3..])?;
    Some((from, &b[3 + len..]))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn logs_in_and_connects() {
        let target: SocketAddr = "10.0.0.9:6881".parse().unwrap();
        let auth = Some(("u".to_string(), "pw".to_string()));
        let mut h = Handshake::connect(target, auth);
        assert_eq!(h.take_output(), [5, 2, 0, 2]);
        assert_eq!(h.received(&[5, 2]).unwrap(), None);
        assert_eq!(h.take_output(), [1, 1, b'u', 2, b'p', b'w']);
        assert_eq!(h.received(&[1, 0]).unwrap(), None);
        assert_eq!(h.take_output(), [5, 1, 0, 1, 10, 0, 0, 9, 0x1a, 0xe1]);
        assert_eq!(h.received(&[5, 0, 0, 1, 1, 2, 3]).unwrap(), None);
        let bound = h.received(&[4, 0, 80]).unwrap();
        assert_eq!(bound, Some("1.2.3.4:80".parse().unwrap()));
        let packet = wrap(target, b"hi");
        assert_eq!(unwrap(&packet), Some((target, &b"hi"[..])));
        assert_eq!(
            Proxy::parse("socks5://u:pw@proxy.local:1080"),
            Some(Proxy {
                host: "proxy.local".into(),
                port: 1080,
                auth: Some(("u".into(), "pw".into()))
            })
        );
    }
}
