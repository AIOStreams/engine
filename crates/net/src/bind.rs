use crate::status::BindStatus;
use socket2::{Domain, Protocol, SockAddr, Socket, Type};
use std::io::{self, ErrorKind};
use std::net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr};

/// Where all traffic must leave from, such as a VPN's interface. While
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
pub(crate) struct Opener {
    bind: Option<Bind>,
}

impl Opener {
    pub fn new(bind: Option<Bind>) -> Opener {
        Opener { bind }
    }

    pub fn bind(&self) -> Option<&Bind> {
        self.bind.as_ref()
    }

    pub fn status(&self) -> Option<BindStatus> {
        Some(match self.bind.as_ref()? {
            Bind::Address(ip) => BindStatus {
                name: ip.to_string(),
                address: interfaces().iter().any(|i| i.ip() == *ip).then_some(*ip),
            },
            Bind::Interface(name) => BindStatus {
                name: name.clone(),
                address: interface_v4(name).map(IpAddr::V4),
            },
        })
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
    fn bound(&self, socket: &Socket, port: u16) -> io::Result<bool> {
        match &self.bind {
            None => Ok(false),
            Some(Bind::Address(ip)) => {
                socket.bind(&SockAddr::from(SocketAddr::new(*ip, port)))?;
                Ok(true)
            }
            Some(Bind::Interface(name)) => bind_interface(socket, name, port),
        }
    }

    fn socket(
        &self,
        domain: Domain,
        kind: Type,
        protocol: Protocol,
        port: u16,
    ) -> io::Result<(Socket, bool)> {
        let socket = Socket::new(domain, kind, Some(protocol))?;
        socket.set_nonblocking(true)?;
        let addressed = self.bound(&socket, port)?;
        Ok((socket, addressed))
    }

    /// Starts a connection; it completes when the socket turns writable.
    pub fn connect(&self, addr: SocketAddr) -> io::Result<mio::net::TcpStream> {
        if self.bind.is_some() && addr.is_ipv6() {
            return Err(bound_v4());
        }
        let domain = Domain::for_address(addr);
        let (socket, _) = self.socket(domain, Type::STREAM, Protocol::TCP, 0)?;
        match socket.connect(&SockAddr::from(addr)) {
            Ok(()) => {}
            Err(e) if e.kind() == ErrorKind::WouldBlock || in_progress(&e) => {}
            Err(e) => return Err(e),
        }
        Ok(mio::net::TcpStream::from_std(socket.into()))
    }

    /// On `port` when given, so uTP and DHT peers find us where TCP ones do.
    pub fn udp(&self, port: u16) -> io::Result<mio::net::UdpSocket> {
        let (socket, addressed) = self.socket(Domain::IPV4, Type::DGRAM, Protocol::UDP, port)?;
        if !addressed {
            socket.bind(&SockAddr::from(SocketAddr::from((
                Ipv4Addr::UNSPECIFIED,
                port,
            ))))?;
        }
        Ok(mio::net::UdpSocket::from_std(socket.into()))
    }

    /// Whether the host has a global IPv6 address and traffic isn't tied to one network.
    pub fn has_v6(&self) -> bool {
        self.bind.is_none() && !global_v6().is_empty()
    }

    pub fn udp6(&self, port: u16) -> io::Result<mio::net::UdpSocket> {
        let socket = v6_only(Type::DGRAM, Protocol::UDP)?;
        socket.bind(&SockAddr::from(SocketAddr::from((
            Ipv6Addr::UNSPECIFIED,
            port,
        ))))?;
        Ok(mio::net::UdpSocket::from_std(socket.into()))
    }

    pub fn listener6(&self, port: u16) -> io::Result<mio::net::TcpListener> {
        let socket = v6_only(Type::STREAM, Protocol::TCP)?;
        socket.set_reuse_address(true)?;
        socket.bind(&SockAddr::from(SocketAddr::from((
            Ipv6Addr::UNSPECIFIED,
            port,
        ))))?;
        socket.listen(128)?;
        Ok(mio::net::TcpListener::from_std(socket.into()))
    }

    /// Listens to the local network's announces at `group`, beside any other program
    /// doing the same.
    pub fn multicast(&self, group: SocketAddr) -> io::Result<mio::net::UdpSocket> {
        let SocketAddr::V4(group) = group else {
            return Err(io::Error::new(ErrorKind::Unsupported, "IPv4 groups only"));
        };
        let socket = Socket::new(Domain::IPV4, Type::DGRAM, Some(Protocol::UDP))?;
        socket.set_nonblocking(true)?;
        socket.set_reuse_address(true)?;
        #[cfg(all(unix, not(any(target_os = "solaris", target_os = "illumos"))))]
        socket.set_reuse_port(true)?;
        socket.bind(&SockAddr::from(SocketAddr::from((
            Ipv4Addr::UNSPECIFIED,
            group.port(),
        ))))?;
        let joined = local_v4()
            .iter()
            .filter(|ip| socket.join_multicast_v4(group.ip(), ip).is_ok())
            .count();
        if joined == 0 {
            socket.join_multicast_v4(group.ip(), &Ipv4Addr::UNSPECIFIED)?;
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

    /// A blocking connection, bound the same way.
    pub fn connect_blocking(
        &self,
        addr: SocketAddr,
        timeout: std::time::Duration,
    ) -> io::Result<std::net::TcpStream> {
        if self.bind.is_some() && addr.is_ipv6() {
            return Err(bound_v4());
        }
        let socket = Socket::new(Domain::for_address(addr), Type::STREAM, Some(Protocol::TCP))?;
        self.bound(&socket, 0)?;
        socket.connect_timeout(&SockAddr::from(addr), timeout)?;
        socket.set_tcp_nodelay(true)?;
        Ok(socket.into())
    }
}

fn bound_v4() -> io::Error {
    io::Error::new(ErrorKind::Unsupported, "bound traffic is IPv4 only")
}

fn v6_only(kind: Type, protocol: Protocol) -> io::Result<Socket> {
    let socket = Socket::new(Domain::IPV6, kind, Some(protocol))?;
    socket.set_only_v6(true)?;
    socket.set_nonblocking(true)?;
    Ok(socket)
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

/// The host's networks by the names `Bind` takes, with their addresses, loopback aside.
pub fn networks() -> Vec<(String, Vec<IpAddr>)> {
    let mut networks: Vec<(String, Vec<IpAddr>)> = Vec::new();
    for interface in interfaces().into_iter().filter(|i| !i.is_loopback()) {
        match networks.iter_mut().find(|(name, _)| *name == interface.name) {
            Some((_, addresses)) => addresses.push(interface.ip()),
            None => networks.push((interface.name.clone(), vec![interface.ip()])),
        }
    }
    networks
}

/// The host's IPv4 addresses on its networks, loopback aside.
pub(crate) fn local_v4() -> Vec<Ipv4Addr> {
    interfaces()
        .into_iter()
        .filter_map(|i| match i.addr {
            if_addrs::IfAddr::V4(v4) if !v4.ip.is_loopback() => Some(v4.ip),
            _ => None,
        })
        .collect()
}

/// The host's global IPv6 addresses.
pub(crate) fn global_v6() -> Vec<Ipv6Addr> {
    interfaces()
        .into_iter()
        .filter_map(|i| match i.addr {
            if_addrs::IfAddr::V6(v6) if v6.ip.segments()[0] & 0xe000 == 0x2000 => Some(v6.ip),
            _ => None,
        })
        .collect()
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
fn bind_interface(socket: &Socket, name: &str, port: u16) -> io::Result<bool> {
    if bind_device(socket, name)? {
        return Ok(false);
    }
    let ip = interface_v4(name)
        .ok_or_else(|| io::Error::new(ErrorKind::NotFound, format!("no interface {name}")))?;
    socket.bind(&SockAddr::from(SocketAddr::from((ip, port))))?;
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
