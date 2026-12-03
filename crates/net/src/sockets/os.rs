use super::{Handler, found};
use crate::bind::local_v4;
use crate::dns;
use crate::resolver::Resolver;
use crate::route::Route;
use crate::socks::{self, Handshake};
use mio::event::Event;
use mio::net::{TcpListener, TcpStream, UdpSocket};
use mio::{Interest, Registry, Token, Waker};
use std::collections::HashMap;
use std::io::{self, ErrorKind, IoSliceMut, Read as _, Write as _};
use std::net::{IpAddr, SocketAddr};
use std::sync::Arc;
use std::time::{Duration, Instant};

/// Token 0 is left to the owner's waker.
const UDP: Token = Token(1);
const LISTEN: Token = Token(2);
const UDP6: Token = Token(3);
const LISTEN6: Token = Token(4);
const LOCAL: Token = Token(5);
const FIRST_CONN: usize = 6;
/// Reads from one socket before others get a turn.
const READS_PER_EVENT: usize = 64;
/// A stream socket hands over all it holds, so a short read drained it. Windows only
/// signals a socket again after a read that would block, so there it reads on.
const SHORT_READ_DRAINS: bool = !cfg!(windows);
const NET_CHECK: Duration = Duration::from_secs(2);
const LOOKUP_TIMEOUT: Duration = Duration::from_secs(5);

/// Without IPv6 here a name's IPv6 addresses fail at once, so they go when it has IPv4 ones.
fn usable(addrs: Vec<SocketAddr>, ipv6: bool) -> Vec<SocketAddr> {
    if ipv6 || !addrs.iter().any(SocketAddr::is_ipv4) {
        return addrs;
    }
    addrs.into_iter().filter(SocketAddr::is_ipv4).collect()
}

struct Conn {
    id: u64,
    stream: TcpStream,
    connected: bool,
    /// The handshake with the proxy, while the proxy is connecting it.
    socks: Option<Box<Handshake>>,
    /// The peer closed its side, which isn't signalled again: reads go on past a short one.
    peer_closed: bool,
}

/// The system's sockets, straight out, bound or through a proxy.
pub(crate) struct OsSockets {
    registry: Registry,
    route: Arc<Route>,
    /// The proxy's datagram relay: the connection that keeps it open, and its address.
    relay: Option<(std::net::TcpStream, SocketAddr)>,
    resolver: Option<Resolver>,
    /// None while the bound network is gone.
    udp: Option<UdpSocket>,
    udp6: Option<UdpSocket>,
    ipv6: bool,
    /// The local network's announces.
    local: Option<UdpSocket>,
    /// IPv4 and IPv6.
    listeners: [Option<TcpListener>; 2],
    /// The listen port, which datagrams use too when it's free.
    port: u16,
    conns: HashMap<Token, Conn>,
    tokens: HashMap<u64, Token>,
    next_token: usize,
    again: Vec<Token>,
    datagram: Vec<u8>,
    checked: Option<Instant>,
    /// Lookups sent through the proxy, by query id: the caller's id, the port and when.
    lookups: HashMap<u16, (u64, u16, Instant)>,
    next_lookup: u16,
}

impl OsSockets {
    /// `ipv6` if the engine wants it; the route may still rule it out. Through a proxy,
    /// this asks it to relay datagrams; without a relay there are none.
    pub fn new(
        registry: &Registry,
        route: Arc<Route>,
        waker: Arc<Waker>,
        ipv6: bool,
    ) -> io::Result<OsSockets> {
        let relay = route.proxy().and_then(|(proxy, addr)| {
            match route
                .opener()
                .connect_blocking(*addr, socks::SETUP)
                .and_then(|stream| proxy.associate(stream))
            {
                Ok(relay) => {
                    route.proxy_answered();
                    Some(relay)
                }
                Err(e) => {
                    log::warn!("the proxy relays no UDP ({e}): no datagrams");
                    route.proxy_failed(format!("no UDP relay: {e}"));
                    None
                }
            }
        });
        let resolver = route.proxy().is_none().then(|| Resolver::start(waker));
        Ok(OsSockets {
            registry: registry.try_clone()?,
            ipv6: ipv6 && route.has_v6(),
            route,
            relay,
            resolver,
            udp: None,
            udp6: None,
            local: None,
            listeners: [None, None],
            port: 0,
            conns: HashMap::new(),
            tokens: HashMap::new(),
            next_token: FIRST_CONN,
            again: Vec::new(),
            datagram: vec![0; 65536],
            checked: None,
            lookups: HashMap::new(),
            next_lookup: 0,
        })
    }

    /// Takes connections on `port` (any free one for 0); returns the port.
    pub fn listen(&mut self, port: u16) -> io::Result<u16> {
        let opener = self.route.opener();
        let mut l = opener.listener(port)?;
        self.registry.register(&mut l, LISTEN, Interest::READABLE)?;
        let port = l.local_addr()?.port();
        self.listeners[0] = Some(l);
        if self.ipv6 {
            match opener.listener6(port) {
                Ok(mut l) => {
                    self.registry
                        .register(&mut l, LISTEN6, Interest::READABLE)?;
                    self.listeners[1] = Some(l);
                }
                Err(e) => log::debug!("no IPv6 listener: {e}"),
            }
        }
        self.port = port;
        Ok(port)
    }

    /// Hears what's sent to a multicast group on the local network, on a direct route.
    pub fn join_local(&mut self, group: SocketAddr) {
        if !self.route.is_direct() {
            return;
        }
        match self.route.opener().multicast(group) {
            Ok(mut socket) => match self
                .registry
                .register(&mut socket, LOCAL, Interest::READABLE)
            {
                Ok(()) => self.local = Some(socket),
                Err(e) => log::debug!("not listening for local peers: {e}"),
            },
            Err(e) => log::debug!("not listening for local peers: {e}"),
        }
    }

    /// Whether there are reads cut short to give others a turn, so the owner should
    /// call `pump` again without waiting.
    pub fn busy(&self) -> bool {
        !self.again.is_empty()
    }

    /// Checks the network and gives up on lookups; call each time round.
    pub fn tick(&mut self, h: &mut impl Handler) {
        self.check_network(h);
        self.expire_lookups(h);
    }

    /// A readiness event for one of its tokens.
    pub fn ready(&mut self, event: &Event, h: &mut impl Handler) {
        match event.token() {
            UDP => self.receive_datagrams(false, h),
            UDP6 => self.receive_datagrams(true, h),
            LISTEN => self.accept(0, h),
            LISTEN6 => self.accept(1, h),
            LOCAL => self.receive_local(h),
            Token(0) => {}
            token => {
                if event.is_read_closed()
                    && let Some(c) = self.conns.get_mut(&token)
                {
                    c.peer_closed = true;
                }
                let readable = event.is_readable() || event.is_read_closed() || event.is_error();
                self.on_socket(token, readable, event.is_writable(), h);
            }
        }
    }

    /// Reads cut short last time, and lookups answered.
    pub fn pump(&mut self, h: &mut impl Handler) {
        for token in std::mem::take(&mut self.again) {
            self.on_socket(token, true, false, h);
        }
        if let Some(resolver) = &self.resolver {
            for (id, answer) in resolver.answers() {
                match answer {
                    Ok(addrs) => h.resolved(id, found(&usable(addrs, self.ipv6))),
                    Err(e) => h.resolved(id, Err(&e)),
                }
            }
        }
    }

    pub fn connect(&mut self, id: u64, addr: SocketAddr, h: &mut impl Handler) {
        if self.udp.is_none() {
            return h.closed(id, Some("no network"));
        }
        let (to, socks) = match self.route.proxy() {
            Some((proxy, at)) => {
                let handshake = Handshake::connect(addr, proxy.auth.clone());
                (*at, Some(Box::new(handshake)))
            }
            None => (addr, None),
        };
        let mut stream = match self.route.opener().connect(to) {
            Ok(stream) => stream,
            Err(e) => {
                let why = e.to_string();
                if socks.is_some() {
                    self.route.proxy_failed(e);
                }
                return h.closed(id, Some(&why));
            }
        };
        let token = Token(self.next_token);
        self.next_token += 1;
        if let Err(e) = self
            .registry
            .register(&mut stream, token, Interest::READABLE | Interest::WRITABLE)
        {
            return h.closed(id, Some(&e.to_string()));
        }
        let _ = stream.set_nodelay(true);
        self.conns.insert(
            token,
            Conn {
                id,
                stream,
                connected: false,
                socks,
                peer_closed: false,
            },
        );
        self.tokens.insert(id, token);
    }

    /// Closes a connection without telling the handler.
    pub fn close(&mut self, id: u64) {
        if let Some(token) = self.tokens.remove(&id)
            && let Some(mut c) = self.conns.remove(&token)
        {
            let _ = self.registry.deregister(&mut c.stream);
        }
    }

    /// Sends what the connection has to send, as far as the socket takes it.
    pub fn flush(&mut self, id: u64, h: &mut impl Handler) {
        if let Some(&token) = self.tokens.get(&id) {
            self.flush_token(token, h);
        }
    }

    pub fn send_to(&mut self, to: SocketAddr, data: &[u8]) {
        let socket = if to.is_ipv6() { &self.udp6 } else { &self.udp };
        let Some(udp) = socket else {
            return;
        };
        let sent = match (&self.route.proxy(), &self.relay) {
            (None, _) => udp.send_to(data, to),
            (Some(_), Some((_, relay))) => udp.send_to(&socks::wrap(to, data), *relay),
            (Some(_), None) => return,
        };
        if let Err(e) = sent {
            log::trace!("datagram to {to} not sent: {e}");
        }
    }

    /// Out of each of the host's networks, since a group has no route of its own.
    pub fn send_local(&self, group: SocketAddr, data: &[u8]) {
        let Some(local) = self.local.as_ref() else {
            return;
        };
        let socket = socket2::SockRef::from(local);
        for ip in local_v4() {
            if socket.set_multicast_if_v4(&ip).is_ok() {
                let _ = local.send_to(data, group);
            }
        }
    }

    /// Looks a name up the way traffic leaves: the system's resolver, or through the
    /// proxy's relay; with no relay there is no datagram to look it up for.
    pub fn resolve(&mut self, id: u64, host: &str, port: u16, h: &mut impl Handler) {
        if let Ok(ip) = host.parse::<IpAddr>() {
            return h.resolved(id, Ok(&[SocketAddr::new(ip, port)]));
        }
        if let Some(resolver) = &self.resolver {
            return resolver.look_up(id, host.to_string(), port);
        }
        let query_id = self.next_lookup;
        self.next_lookup = self.next_lookup.wrapping_add(1);
        let relay = self.relay.as_ref().map(|(_, a)| *a);
        let (Some(relay), Some(udp)) = (relay, &self.udp) else {
            return h.resolved(id, Err("the proxy relays no UDP to look names up through"));
        };
        let Some(query) = dns::query(query_id, host) else {
            return h.resolved(id, Err("not a name that can be looked up"));
        };
        if let Err(e) = udp.send_to(&socks::wrap(dns::RESOLVER, &query), relay) {
            return h.resolved(id, Err(&format!("the lookup couldn't be sent to the proxy: {e}")));
        }
        self.lookups.insert(query_id, (id, port, Instant::now()));
    }

    /// Drops every connection when the bound network goes, and reopens datagrams when
    /// it returns.
    fn check_network(&mut self, h: &mut impl Handler) {
        let due = self.checked.is_none_or(|at| at.elapsed() >= NET_CHECK);
        if !due || (self.route.bind().is_none() && self.udp.is_some()) {
            return;
        }
        self.checked = Some(Instant::now());
        match (self.route.opener().available(), self.udp.is_some()) {
            (true, false) => match self.udp_socket() {
                Ok(mut udp) => {
                    if let Err(e) = self.registry.register(&mut udp, UDP, Interest::READABLE) {
                        log::warn!("could not watch the UDP socket: {e}");
                        return;
                    }
                    if let Some(bind) = self.route.bind() {
                        log::info!("{bind:?} is up");
                    }
                    self.udp = Some(udp);
                    self.open_udp6();
                    h.online(true);
                }
                Err(e) => log::warn!("could not open the UDP socket: {e}"),
            },
            (false, true) => {
                if let Some(bind) = self.route.bind() {
                    log::warn!("{bind:?} is gone; holding all traffic");
                }
                h.online(false);
                if let Some(mut udp) = self.udp.take() {
                    let _ = self.registry.deregister(&mut udp);
                }
                for (_, mut conn) in self.conns.drain() {
                    let _ = self.registry.deregister(&mut conn.stream);
                    self.tokens.remove(&conn.id);
                    h.closed(conn.id, Some("the network is gone"));
                }
            }
            _ => {}
        }
    }

    /// On the listen port when it's free, else anywhere.
    fn udp_socket(&self) -> io::Result<UdpSocket> {
        let opener = self.route.opener();
        opener.udp(self.port).or_else(|e| {
            log::debug!("UDP port {} taken ({e}); using another", self.port);
            opener.udp(0)
        })
    }

    fn open_udp6(&mut self) {
        if !self.ipv6 || self.udp6.is_some() {
            return;
        }
        let opener = self.route.opener();
        let opened = opener
            .udp6(self.port)
            .or_else(|_| opener.udp6(0))
            .and_then(|mut udp| {
                self.registry.register(&mut udp, UDP6, Interest::READABLE)?;
                Ok(udp)
            });
        match opened {
            Ok(udp) => self.udp6 = Some(udp),
            Err(e) => log::debug!("no IPv6 UDP socket: {e}"),
        }
    }

    fn receive_local(&mut self, h: &mut impl Handler) {
        let Some(local) = self.local.as_ref() else {
            return;
        };
        loop {
            match local.recv_from(&mut self.datagram) {
                Ok((n, from)) => h.datagram(from, &self.datagram[..n]),
                Err(e) if e.kind() == ErrorKind::Interrupted => {}
                Err(_) => return,
            }
        }
    }

    /// Takes every connection waiting on a listen socket.
    fn accept(&mut self, which: usize, h: &mut impl Handler) {
        let Some(listener) = self.listeners[which].as_ref() else {
            return;
        };
        loop {
            let (mut stream, addr) = match listener.accept() {
                Ok(accepted) => accepted,
                Err(e) if e.kind() == ErrorKind::WouldBlock => return,
                Err(e) => {
                    log::debug!("accept failed: {e}");
                    return;
                }
            };
            let Some(id) = h.incoming(addr) else {
                continue;
            };
            let token = Token(self.next_token);
            self.next_token += 1;
            if let Err(e) = self
                .registry
                .register(&mut stream, token, Interest::READABLE | Interest::WRITABLE)
            {
                h.closed(id, Some(&e.to_string()));
                continue;
            }
            let _ = stream.set_nodelay(true);
            self.conns.insert(
                token,
                Conn {
                    id,
                    stream,
                    connected: true,
                    socks: None,
                    peer_closed: false,
                },
            );
            self.tokens.insert(id, token);
        }
    }

    fn drop_conn(&mut self, id: u64, why: Option<&str>, h: &mut impl Handler) {
        self.close(id);
        h.closed(id, why);
    }

    fn on_socket(&mut self, token: Token, readable: bool, writable: bool, h: &mut impl Handler) {
        let Some(c) = self.conns.get_mut(&token) else {
            return;
        };
        if !c.connected {
            let id = c.id;
            if let Ok(Some(e)) | Err(e) = c.stream.take_error() {
                let why = e.to_string();
                if c.socks.is_some() {
                    self.route.proxy_failed(e);
                }
                return self.drop_conn(id, Some(&why), h);
            }
            match c.stream.peer_addr() {
                Ok(_) => {
                    c.connected = true;
                    match c.socks.as_mut() {
                        Some(handshake) => {
                            let greeting = handshake.take_output();
                            if let Err(e) = c.stream.write_all(&greeting) {
                                return self.drop_conn(id, Some(&e.to_string()), h);
                            }
                        }
                        None => h.connected(id),
                    }
                }
                Err(e) if e.kind() == ErrorKind::NotConnected => return,
                Err(e) => return self.drop_conn(id, Some(&e.to_string()), h),
            }
        }
        if self.conns.get(&token).is_some_and(|c| c.socks.is_some()) {
            if readable {
                self.negotiate(token, h);
            }
            return;
        }
        if readable {
            self.receive(token, h);
        }
        if writable {
            self.flush_token(token, h);
        }
    }

    /// Moves a connection's handshake with the proxy along; the handler hears of the
    /// connection once the proxy has made it.
    fn negotiate(&mut self, token: Token, h: &mut impl Handler) {
        loop {
            let Some(c) = self.conns.get_mut(&token) else {
                return;
            };
            let id = c.id;
            let mut buf = [0u8; 512];
            let n = match c.stream.read(&mut buf) {
                Ok(0) => {
                    let why = "the proxy closed the connection";
                    self.route.proxy_failed(why);
                    return self.drop_conn(id, Some(why), h);
                }
                Ok(n) => n,
                Err(e) if e.kind() == ErrorKind::WouldBlock => return,
                Err(e) if e.kind() == ErrorKind::Interrupted => continue,
                Err(e) => {
                    let why = e.to_string();
                    self.route.proxy_failed(e);
                    return self.drop_conn(id, Some(&why), h);
                }
            };
            let Some(handshake) = c.socks.as_mut() else {
                return;
            };
            match handshake.received(&buf[..n]) {
                Ok(None) => {
                    let out = handshake.take_output();
                    if !out.is_empty()
                        && let Err(e) = c.stream.write_all(&out)
                    {
                        return self.drop_conn(id, Some(&e.to_string()), h);
                    }
                }
                Ok(Some(_)) => {
                    c.socks = None;
                    self.route.proxy_answered();
                    h.connected(id);
                    return self.again.push(token);
                }
                Err(e) => {
                    log::debug!("the proxy did not connect {id}: {e}");
                    let why = e.to_string();
                    if socks::proxy_at_fault(&e) {
                        self.route.proxy_failed(e);
                    } else {
                        self.route.proxy_answered();
                    }
                    return self.drop_conn(id, Some(&why), h);
                }
            }
        }
    }

    fn receive(&mut self, token: Token, h: &mut impl Handler) {
        for _ in 0..READS_PER_EVENT {
            let Some(c) = self.conns.get_mut(&token) else {
                return;
            };
            let id = c.id;
            let drains = SHORT_READ_DRAINS && !c.peer_closed;
            let Some([first, then]) = h.recv_bufs(id).filter(|[first, _]| !first.is_empty()) else {
                return self.drop_conn(id, None, h);
            };
            let room = first.len() + then.len();
            match c
                .stream
                .read_vectored(&mut [IoSliceMut::new(first), IoSliceMut::new(then)])
            {
                Ok(0) => return self.drop_conn(id, None, h),
                Ok(n) if drains && n < room => return h.received(id, n),
                Ok(n) => h.received(id, n),
                Err(e) if e.kind() == ErrorKind::WouldBlock => return,
                Err(e) if e.kind() == ErrorKind::Interrupted => {}
                Err(e) => return self.drop_conn(id, Some(&e.to_string()), h),
            }
        }
        self.again.push(token);
    }

    fn flush_token(&mut self, token: Token, h: &mut impl Handler) {
        loop {
            let Some(c) = self.conns.get_mut(&token) else {
                return;
            };
            if !c.connected {
                return;
            }
            let id = c.id;
            let buf = h.send_buf(id);
            if buf.is_empty() {
                return;
            }
            match c.stream.write(buf) {
                Ok(0) => return self.drop_conn(id, None, h),
                Ok(n) => h.sent(id, n),
                Err(e) if e.kind() == ErrorKind::WouldBlock => return,
                Err(e) if e.kind() == ErrorKind::Interrupted => {}
                Err(e) => return self.drop_conn(id, Some(&e.to_string()), h),
            }
        }
    }

    fn receive_datagrams(&mut self, six: bool, h: &mut impl Handler) {
        let socket = if six { &self.udp6 } else { &self.udp };
        let Some(udp) = socket.as_ref() else {
            return;
        };
        let relay = self
            .route
            .proxy()
            .filter(|_| !six)
            .map(|_| self.relay.as_ref().map(|(_, relay)| *relay));
        loop {
            match udp.recv_from(&mut self.datagram) {
                Ok((n, from)) => match relay {
                    None => h.datagram(from, &self.datagram[..n]),
                    Some(Some(relay)) if from == relay => {
                        let Some((from, data)) = socks::unwrap(&self.datagram[..n]) else {
                            continue;
                        };
                        if from == dns::RESOLVER
                            && let Some((query, addrs)) = dns::answer(data)
                            && let Some((id, port, _)) = self.lookups.remove(&query)
                        {
                            let addrs: Vec<SocketAddr> = addrs
                                .into_iter()
                                .map(|ip| SocketAddr::from((ip, port)))
                                .collect();
                            h.resolved(id, found(&addrs));
                        } else {
                            h.datagram(from, data);
                        }
                    }
                    Some(_) => {}
                },
                Err(e) if e.kind() == ErrorKind::WouldBlock => return,
                Err(e) if e.kind() == ErrorKind::Interrupted => {}
                Err(e) if e.kind() == ErrorKind::ConnectionReset => {}
                Err(e) => {
                    log::warn!("UDP receive failed: {e}");
                    return;
                }
            }
        }
    }

    /// Gives up on lookups the resolver didn't answer.
    fn expire_lookups(&mut self, h: &mut impl Handler) {
        if self.lookups.is_empty() {
            return;
        }
        let late: Vec<u16> = self
            .lookups
            .iter()
            .filter(|(_, (_, _, at))| at.elapsed() > LOOKUP_TIMEOUT)
            .map(|(q, _)| *q)
            .collect();
        for q in late {
            if let Some((id, _, _)) = self.lookups.remove(&q) {
                h.resolved(id, Err("the lookup through the proxy timed out"));
            }
        }
    }
}
