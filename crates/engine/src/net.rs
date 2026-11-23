use socket2::{Domain, Protocol, SockAddr, Socket, Type};
use std::io::{self, ErrorKind};
use std::net::{IpAddr, Ipv4Addr, SocketAddr};

/// Where the engine's traffic must leave from, such as a VPN's interface. While
/// it is gone nothing leaves at all.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Bind {
    Address(IpAddr),
    /// An interface by name: `wg0`, `tun0`, a Windows adapter's name.
    Interface(String),
}

impl Bind {
    /// An address if `s` reads as one, otherwise an interface name.
    pub fn parse(s: &str) -> Bind {
        match s.parse() {
            Ok(ip) => Bind::Address(ip),
            Err(_) => Bind::Interface(s.to_string()),
        }
    }
}

/// Opens sockets the way the host asked.
#[derive(Debug, Clone, Default)]
pub(crate) struct Net {
    bind: Option<Bind>,
}

impl Net {
    pub fn new(bind: Option<Bind>) -> Net {
        Net { bind }
    }

    pub fn bind(&self) -> Option<&Bind> {
        self.bind.as_ref()
    }

    /// Whether traffic can leave as asked right now.
    pub fn available(&self) -> bool {
        match &self.bind {
            None => true,
            Some(Bind::Address(ip)) => interfaces().iter().any(|i| i.ip() == *ip),
            Some(Bind::Interface(name)) => interface_v4(name).is_some(),
        }
    }

    /// Binds a new socket as asked; true when that gave it a local address.
    fn bound(&self, socket: &Socket) -> io::Result<bool> {
        match &self.bind {
            None => Ok(false),
            Some(Bind::Address(ip)) => {
                socket.bind(&SockAddr::from(SocketAddr::new(*ip, 0)))?;
                Ok(true)
            }
            Some(Bind::Interface(name)) => bind_interface(socket, name),
        }
    }

    fn socket(&self, kind: Type, protocol: Protocol) -> io::Result<(Socket, bool)> {
        let socket = Socket::new(Domain::IPV4, kind, Some(protocol))?;
        socket.set_nonblocking(true)?;
        let addressed = self.bound(&socket)?;
        Ok((socket, addressed))
    }

    /// Starts a connection; it completes when the socket turns writable.
    pub fn connect(&self, addr: SocketAddr) -> io::Result<mio::net::TcpStream> {
        let (socket, _) = self.socket(Type::STREAM, Protocol::TCP)?;
        match socket.connect(&SockAddr::from(addr)) {
            Ok(()) => {}
            Err(e) if e.kind() == ErrorKind::WouldBlock || in_progress(&e) => {}
            Err(e) => return Err(e),
        }
        Ok(mio::net::TcpStream::from_std(socket.into()))
    }

    pub fn udp(&self) -> io::Result<mio::net::UdpSocket> {
        let (socket, addressed) = self.socket(Type::DGRAM, Protocol::UDP)?;
        if !addressed {
            socket.bind(&SockAddr::from(SocketAddr::from((
                Ipv4Addr::UNSPECIFIED,
                0,
            ))))?;
        }
        Ok(mio::net::UdpSocket::from_std(socket.into()))
    }

    pub fn listener(&self, port: u16) -> io::Result<mio::net::TcpListener> {
        let socket = Socket::new(Domain::IPV4, Type::STREAM, Some(Protocol::TCP))?;
        socket.set_nonblocking(true)?;
        socket.set_reuse_address(true)?;
        let ip = match &self.bind {
            Some(Bind::Address(ip)) => *ip,
            Some(Bind::Interface(name)) => {
                bind_device(&socket, name)?;
                IpAddr::V4(interface_v4(name).unwrap_or(Ipv4Addr::UNSPECIFIED))
            }
            None => IpAddr::V4(Ipv4Addr::UNSPECIFIED),
        };
        socket.bind(&SockAddr::from(SocketAddr::new(ip, port)))?;
        socket.listen(128)?;
        Ok(mio::net::TcpListener::from_std(socket.into()))
    }

    /// A blocking connection for HTTP trackers, bound the same way.
    pub fn connect_blocking(
        &self,
        addr: SocketAddr,
        timeout: std::time::Duration,
    ) -> io::Result<std::net::TcpStream> {
        if self.bind.is_some() && addr.is_ipv6() {
            return Err(io::Error::new(
                ErrorKind::Unsupported,
                "bound traffic is IPv4 only",
            ));
        }
        let socket = Socket::new(Domain::for_address(addr), Type::STREAM, Some(Protocol::TCP))?;
        self.bound(&socket)?;
        socket.connect_timeout(&SockAddr::from(addr), timeout)?;
        socket.set_tcp_nodelay(true)?;
        Ok(socket.into())
    }
}

#[cfg(unix)]
fn in_progress(e: &io::Error) -> bool {
    e.raw_os_error() == Some(libc::EINPROGRESS)
}

#[cfg(not(unix))]
fn in_progress(_: &io::Error) -> bool {
    false
}

fn interfaces() -> Vec<if_addrs::Interface> {
    if_addrs::get_if_addrs().unwrap_or_default()
}

fn interface_v4(name: &str) -> Option<Ipv4Addr> {
    interfaces().into_iter().find_map(|i| match i.addr {
        if_addrs::IfAddr::V4(v4) if i.name == name => Some(v4.ip),
        _ => None,
    })
}

/// Ties a socket to an interface: by device where the system allows it, so the
/// routing table can't send it out another way, else by the interface's address.
/// True when that gave it a local address.
fn bind_interface(socket: &Socket, name: &str) -> io::Result<bool> {
    if bind_device(socket, name)? {
        return Ok(false);
    }
    let ip = interface_v4(name)
        .ok_or_else(|| io::Error::new(ErrorKind::NotFound, format!("no interface {name}")))?;
    socket.bind(&SockAddr::from(SocketAddr::from((ip, 0))))?;
    Ok(true)
}

/// Returns whether the system bound the socket to the device itself.
#[cfg(any(target_os = "linux", target_os = "android"))]
fn bind_device(socket: &Socket, name: &str) -> io::Result<bool> {
    socket.bind_device(Some(name.as_bytes()))?;
    Ok(true)
}

#[cfg(any(target_os = "macos", target_os = "ios", target_os = "tvos"))]
fn bind_device(socket: &Socket, name: &str) -> io::Result<bool> {
    let index = interfaces()
        .into_iter()
        .find(|i| i.name == name)
        .and_then(|i| i.index)
        .and_then(std::num::NonZeroU32::new)
        .ok_or_else(|| io::Error::new(ErrorKind::NotFound, format!("no interface {name}")))?;
    socket.bind_device_by_index_v4(Some(index))?;
    Ok(true)
}

#[cfg(not(any(
    target_os = "linux",
    target_os = "android",
    target_os = "macos",
    target_os = "ios",
    target_os = "tvos"
)))]
fn bind_device(_: &Socket, _: &str) -> io::Result<bool> {
    Ok(false)
}
