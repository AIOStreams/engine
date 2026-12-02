use super::{Handler, found};
use crate::dns;
use crate::tunnel::{Inner, Tunnel};
use mio::Waker;
use smoltcp::iface::SocketHandle;
use smoltcp::socket::{tcp, udp};
use smoltcp::wire::IpEndpoint;
use std::collections::HashMap;
use std::io;
use std::net::{IpAddr, SocketAddr};
use std::sync::{Arc, Mutex};
use std::task::Wake;
use std::time::{Duration, Instant};

const LOOKUP_TIMEOUT: Duration = Duration::from_secs(5);
const LISTENERS: usize = 4;
const DATAGRAM_SLOTS: usize = 256;
const DATAGRAM_BYTES: usize = 256 << 10;

/// Sockets in the tunnel's stack. smoltcp's wakers note what to look at and wake the
/// reactor; `pump` looks.
pub(crate) struct TunnelSockets {
    tunnel: Arc<Inner>,
    /// Keeps the tunnel's thread running.
    _owner: Arc<Tunnel>,
    ready: Arc<Ready>,
    conns: HashMap<u64, Conn>,
    datagrams: Option<SocketHandle>,
    port: u16,
    lookups: Option<SocketHandle>,
    pending: HashMap<u16, (u64, u16, Instant)>,
    next_lookup: u16,
    listeners: Vec<SocketHandle>,
    online: Option<bool>,
}

struct Conn {
    handle: SocketHandle,
    connected: bool,
    recv: std::task::Waker,
    send: std::task::Waker,
}

/// What smoltcp's wakers asked to be looked at.
pub(crate) struct Ready {
    woken: Mutex<Vec<Woken>>,
    waker: Arc<Waker>,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Woken {
    Recv(u64),
    Send(u64),
    Datagrams,
    Lookups,
    Listeners,
}

struct Wakes {
    ready: Arc<Ready>,
    what: Woken,
}

impl Wake for Wakes {
    fn wake(self: Arc<Self>) {
        self.wake_by_ref();
    }

    fn wake_by_ref(self: &Arc<Self>) {
        let mut woken = self.ready.woken.lock().unwrap_or_else(|e| e.into_inner());
        if !woken.contains(&self.what) {
            woken.push(self.what);
        }
        drop(woken);
        let _ = self.ready.waker.wake();
    }
}

impl Ready {
    fn waker(self: &Arc<Self>, what: Woken) -> std::task::Waker {
        Arc::new(Wakes {
            ready: self.clone(),
            what,
        })
        .into()
    }
}

impl TunnelSockets {
    pub fn new(tunnel: &Arc<Tunnel>, waker: Arc<Waker>) -> TunnelSockets {
        let ready = Arc::new(Ready {
            woken: Mutex::new(Vec::new()),
            waker: waker.clone(),
        });
        tunnel.inner().watch(waker);
        let mut sockets = TunnelSockets {
            tunnel: tunnel.inner().clone(),
            _owner: tunnel.clone(),
            ready,
            conns: HashMap::new(),
            datagrams: None,
            port: 0,
            lookups: None,
            pending: HashMap::new(),
            next_lookup: 0,
            listeners: Vec::new(),
            online: None,
        };
        sockets.datagrams = sockets.open_udp(0, Woken::Datagrams);
        sockets.lookups = sockets.open_udp(0, Woken::Lookups);
        sockets
    }

    /// Takes connections on `port`, which only reach it if the VPN forwards the port.
    pub fn listen(&mut self, port: u16) -> io::Result<u16> {
        let port = match port {
            0 => self.tunnel.lock().port(),
            port => port,
        };
        self.port = port;
        if let Some(old) = self.datagrams.take() {
            self.tunnel.lock().sockets.remove(old);
        }
        self.datagrams = self.open_udp(port, Woken::Datagrams);
        while self.listeners.len() < LISTENERS {
            let Some(handle) = self.open_listener() else {
                break;
            };
            self.listeners.push(handle);
        }
        Ok(port)
    }

    pub fn busy(&self) -> bool {
        false
    }

    /// The session hears whether the tunnel is up, and lookups no one answered end.
    pub fn tick(&mut self, h: &mut impl Handler) {
        let up = self.tunnel.is_up();
        if self.online != Some(up) {
            self.online = Some(up);
            h.online(up);
            if !up {
                for id in self.conns.keys().copied().collect::<Vec<_>>() {
                    self.drop_conn(id, Some("the tunnel is down"), h);
                }
            }
        }
        let late: Vec<u16> = self
            .pending
            .iter()
            .filter(|(_, (_, _, at))| at.elapsed() > LOOKUP_TIMEOUT)
            .map(|(q, _)| *q)
            .collect();
        for q in late {
            if let Some((id, _, _)) = self.pending.remove(&q) {
                h.resolved(id, Err("the lookup through the tunnel timed out"));
            }
        }
    }

    pub fn pump(&mut self, h: &mut impl Handler) {
        let woken =
            std::mem::take(&mut *self.ready.woken.lock().unwrap_or_else(|e| e.into_inner()));
        for w in woken {
            match w {
                Woken::Recv(id) => self.receive(id, h),
                Woken::Send(id) => {
                    if self.check_connected(id, h) {
                        self.flush(id, h);
                    }
                }
                Woken::Datagrams => self.datagrams(h),
                Woken::Lookups => self.answers(h),
                Woken::Listeners => self.accept(h),
            }
        }
    }

    pub fn connect(&mut self, id: u64, addr: SocketAddr, h: &mut impl Handler) {
        if self.online != Some(true) {
            return h.closed(id, Some("the tunnel is down"));
        }
        let mut shared = self.tunnel.lock();
        let handle = shared.tcp();
        if let Err(e) = shared.connect(handle, addr) {
            shared.sockets.remove(handle);
            drop(shared);
            return h.closed(id, Some(&e.to_string()));
        }
        let conn = Conn {
            handle,
            connected: false,
            recv: self.ready.waker(Woken::Recv(id)),
            send: self.ready.waker(Woken::Send(id)),
        };
        let socket = shared.sockets.get_mut::<tcp::Socket>(handle);
        socket.register_recv_waker(&conn.recv);
        socket.register_send_waker(&conn.send);
        drop(shared);
        self.conns.insert(id, conn);
        self.tunnel.poke();
    }

    pub fn close(&mut self, id: u64) {
        if let Some(conn) = self.conns.remove(&id) {
            self.tunnel.lock().detach(conn.handle);
            self.tunnel.poke();
        }
    }

    pub fn flush(&mut self, id: u64, h: &mut impl Handler) {
        let Some(conn) = self.conns.get(&id).filter(|c| c.connected) else {
            return;
        };
        let mut shared = self.tunnel.lock();
        let socket = shared.sockets.get_mut::<tcp::Socket>(conn.handle);
        let mut sent = false;
        loop {
            let buf = h.send_buf(id);
            if buf.is_empty() {
                break;
            }
            match socket.send_slice(buf) {
                Ok(0) => {
                    socket.register_send_waker(&conn.send);
                    break;
                }
                Ok(n) => {
                    h.sent(id, n);
                    sent = true;
                }
                Err(_) => {
                    drop(shared);
                    return self.drop_conn(id, None, h);
                }
            }
        }
        drop(shared);
        if sent {
            self.tunnel.poke();
        }
    }

    pub fn send_to(&mut self, to: SocketAddr, data: &[u8]) {
        let Some(handle) = self.datagrams.filter(|_| self.online == Some(true)) else {
            return;
        };
        let sent = self
            .tunnel
            .lock()
            .sockets
            .get_mut::<udp::Socket>(handle)
            .send_slice(data, IpEndpoint::from(to));
        if sent.is_ok() {
            self.tunnel.poke();
        }
    }

    /// Through the tunnel's resolver, so lookups don't leave around it.
    pub fn resolve(&mut self, id: u64, host: &str, port: u16, h: &mut impl Handler) {
        if let Ok(ip) = host.parse::<IpAddr>() {
            return h.resolved(id, Ok(&[SocketAddr::new(ip, port)]));
        }
        let query_id = self.next_lookup;
        self.next_lookup = self.next_lookup.wrapping_add(1);
        let (Some(handle), Some(resolver)) = (self.lookups, self.tunnel.dns) else {
            return h.resolved(id, Err("the tunnel's config names no DNS server"));
        };
        let Some(query) = dns::query(query_id, host) else {
            return h.resolved(id, Err("not a name that can be looked up"));
        };
        let sent = self
            .tunnel
            .lock()
            .sockets
            .get_mut::<udp::Socket>(handle)
            .send_slice(&query, IpEndpoint::from(resolver));
        if sent.is_err() {
            return h.resolved(id, Err("the lookup couldn't be sent through the tunnel"));
        }
        self.pending.insert(query_id, (id, port, Instant::now()));
        self.tunnel.poke();
    }

    /// Notes a connection made; false when it failed instead.
    fn check_connected(&mut self, id: u64, h: &mut impl Handler) -> bool {
        let Some(conn) = self.conns.get_mut(&id) else {
            return false;
        };
        if conn.connected {
            return true;
        }
        let state = self
            .tunnel
            .lock()
            .sockets
            .get::<tcp::Socket>(conn.handle)
            .state();
        match state {
            tcp::State::Established => {
                conn.connected = true;
                h.connected(id);
                true
            }
            tcp::State::SynSent | tcp::State::SynReceived => false,
            _ => {
                self.drop_conn(id, Some("connection refused"), h);
                false
            }
        }
    }

    fn receive(&mut self, id: u64, h: &mut impl Handler) {
        if !self.check_connected(id, h) {
            return;
        }
        let Some(conn) = self.conns.get(&id) else {
            return;
        };
        let mut shared = self.tunnel.lock();
        let socket = shared.sockets.get_mut::<tcp::Socket>(conn.handle);
        let crowded = socket.recv_queue() >= socket.recv_capacity() / 2;
        let mut read = 0;
        let ended = loop {
            let Some([first, then]) = h.recv_bufs(id).filter(|[first, _]| !first.is_empty()) else {
                break true;
            };
            let n = match socket.recv_slice(first) {
                Ok(n) if n == first.len() => n + socket.recv_slice(then).unwrap_or(0),
                Ok(n) => n,
                Err(_) => break true,
            };
            if n == 0 {
                socket.register_recv_waker(&conn.recv);
                break !socket.may_recv() && socket.state() != tcp::State::Established;
            }
            h.received(id, n);
            read += n;
        };
        drop(shared);
        if read > 0 && crowded {
            self.tunnel.poke();
        }
        if ended {
            self.drop_conn(id, None, h);
        }
    }

    fn datagrams(&mut self, h: &mut impl Handler) {
        let Some(handle) = self.datagrams else {
            return;
        };
        let waker = self.ready.waker(Woken::Datagrams);
        let mut shared = self.tunnel.lock();
        let socket = shared.sockets.get_mut::<udp::Socket>(handle);
        while let Ok((data, meta)) = socket.recv() {
            h.datagram(endpoint(meta.endpoint), data);
        }
        socket.register_recv_waker(&waker);
    }

    fn answers(&mut self, h: &mut impl Handler) {
        let Some(handle) = self.lookups else {
            return;
        };
        let waker = self.ready.waker(Woken::Lookups);
        let mut shared = self.tunnel.lock();
        let socket = shared.sockets.get_mut::<udp::Socket>(handle);
        while let Ok((data, _)) = socket.recv() {
            if let Some((query, addrs)) = dns::answer(data)
                && let Some((id, port, _)) = self.pending.remove(&query)
            {
                let addrs: Vec<SocketAddr> = addrs
                    .into_iter()
                    .map(|ip| SocketAddr::from((ip, port)))
                    .collect();
                h.resolved(id, found(&addrs));
            }
        }
        socket.register_recv_waker(&waker);
    }

    /// Hands over listeners a peer connected to, and puts new ones in their place.
    fn accept(&mut self, h: &mut impl Handler) {
        let waker = self.ready.waker(Woken::Listeners);
        let mut shared = self.tunnel.lock();
        let mut taken = Vec::new();
        for (i, &handle) in self.listeners.iter().enumerate() {
            let socket = shared.sockets.get_mut::<tcp::Socket>(handle);
            match (socket.state(), socket.remote_endpoint()) {
                (tcp::State::Established, Some(remote)) => taken.push((i, endpoint(remote))),
                (tcp::State::Listen | tcp::State::SynReceived, _) => {
                    socket.register_recv_waker(&waker);
                    socket.register_send_waker(&waker);
                }
                _ => taken.push((i, SocketAddr::from(([0, 0, 0, 0], 0)))),
            }
        }
        drop(shared);
        for (i, addr) in taken.into_iter().rev() {
            let handle = self.listeners.swap_remove(i);
            match h.incoming(addr).filter(|_| addr.port() != 0) {
                Some(id) => {
                    let conn = Conn {
                        handle,
                        connected: true,
                        recv: self.ready.waker(Woken::Recv(id)),
                        send: self.ready.waker(Woken::Send(id)),
                    };
                    let mut shared = self.tunnel.lock();
                    let socket = shared.sockets.get_mut::<tcp::Socket>(handle);
                    socket.register_recv_waker(&conn.recv);
                    socket.register_send_waker(&conn.send);
                    drop(shared);
                    self.conns.insert(id, conn);
                    self.ready.push(Woken::Recv(id));
                }
                None => self.tunnel.lock().detach(handle),
            }
            if let Some(fresh) = self.open_listener() {
                self.listeners.push(fresh);
            }
        }
    }

    fn drop_conn(&mut self, id: u64, why: Option<&str>, h: &mut impl Handler) {
        self.close(id);
        h.closed(id, why);
    }

    fn open_udp(&mut self, port: u16, what: Woken) -> Option<SocketHandle> {
        let buffer = || {
            udp::PacketBuffer::new(
                vec![udp::PacketMetadata::EMPTY; DATAGRAM_SLOTS],
                vec![0; DATAGRAM_BYTES],
            )
        };
        let mut socket = udp::Socket::new(buffer(), buffer());
        let mut shared = self.tunnel.lock();
        let port = if port == 0 { shared.port() } else { port };
        socket.bind(port).ok()?;
        socket.register_recv_waker(&self.ready.waker(what));
        Some(shared.sockets.add(socket))
    }

    fn open_listener(&mut self) -> Option<SocketHandle> {
        let mut shared = self.tunnel.lock();
        let handle = shared.tcp();
        let socket = shared.sockets.get_mut::<tcp::Socket>(handle);
        if socket.listen(self.port).is_err() {
            shared.sockets.remove(handle);
            return None;
        }
        let waker = self.ready.waker(Woken::Listeners);
        socket.register_recv_waker(&waker);
        socket.register_send_waker(&waker);
        Some(handle)
    }
}

impl Ready {
    fn push(&self, what: Woken) {
        let mut woken = self.woken.lock().unwrap_or_else(|e| e.into_inner());
        if !woken.contains(&what) {
            woken.push(what);
        }
    }
}

impl Drop for TunnelSockets {
    fn drop(&mut self) {
        let mut shared = self.tunnel.lock();
        for conn in self.conns.values() {
            shared.detach(conn.handle);
        }
        for handle in self
            .listeners
            .iter()
            .chain(&self.datagrams)
            .chain(&self.lookups)
        {
            shared.sockets.remove(*handle);
        }
    }
}

fn endpoint(e: IpEndpoint) -> SocketAddr {
    SocketAddr::new(e.addr.into(), e.port)
}
