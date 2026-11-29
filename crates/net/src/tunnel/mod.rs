//! A WireGuard tunnel that every engine's traffic goes through: the protocol and a
//! TCP/IP stack in this process, on a thread of their own. Engines use its sockets
//! under one lock; smoltcp's wakers tell them when to.

mod device;
pub(crate) mod http;

use crate::bind::Opener;
use crate::status::{Failure, TunnelStatus, millis, millis_at};
use device::Packets;
use mio::net::UdpSocket;
use mio::{Events, Interest, Poll, Token, Waker};
use smoltcp::iface::{Config as IfaceConfig, Interface, SocketHandle, SocketSet};
use smoltcp::socket::tcp;
use smoltcp::time::Instant as SmolInstant;
use smoltcp::wire::{HardwareAddress, IpAddress, IpCidr, IpEndpoint};
use std::io::{self, ErrorKind};
use std::net::{IpAddr, SocketAddr};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, MutexGuard};
use std::thread::{self, JoinHandle};
use std::time::{Duration, Instant, SystemTime};
use wireguard::{Config, OVERHEAD, Out};

const DATAGRAMS: Token = Token(0);
const POKED: Token = Token(1);
/// Each connection's buffers: enough in flight for tens of MiB/s at a VPN's round trips.
const TCP_RECEIVE: usize = 1 << 20;
const TCP_SEND: usize = 256 << 10;
const FIRST_PORT: u16 = 49152;

/// The tunnel, while anything uses it; dropping the last handle stops its thread.
pub(crate) struct Tunnel {
    inner: Arc<Inner>,
    thread: Option<JoinHandle<()>>,
}

pub(crate) struct Inner {
    shared: Mutex<Shared>,
    poke: Waker,
    up: AtomicBool,
    stop: AtomicBool,
    endpoint: SocketAddr,
    addresses: Vec<IpAddr>,
    since: AtomicU64,
    handshake: AtomicU64,
    received: AtomicU64,
    sent: AtomicU64,
    last_error: Mutex<Option<Failure>>,
    /// Reactors to wake when the tunnel goes up or down.
    watchers: Mutex<Vec<Arc<Waker>>>,
    /// The resolver to ask through the tunnel.
    pub dns: Option<SocketAddr>,
    pub has_v6: bool,
}

/// The stack, shared by the tunnel's thread and the engines.
pub(crate) struct Shared {
    iface: Interface,
    pub sockets: SocketSet<'static>,
    packets: Packets,
    clock: Instant,
    next_port: u16,
    /// Closed by their owners, removed once they're done closing.
    detached: Vec<SocketHandle>,
}

impl Tunnel {
    pub fn start(config: Config, opener: &Opener) -> io::Result<Tunnel> {
        let endpoint = config.peer.resolve()?;
        let mut socket = match endpoint {
            SocketAddr::V4(_) => opener.udp(0)?,
            SocketAddr::V6(_) => opener.udp6(0)?,
        };
        socket.connect(endpoint)?;
        let poll = Poll::new()?;
        poll.registry()
            .register(&mut socket, DATAGRAMS, Interest::READABLE)?;
        let poke = Waker::new(poll.registry(), POKED)?;
        let mut packets = Packets::new(config.mtu as usize);
        let clock = Instant::now();
        let mut iface_config = IfaceConfig::new(HardwareAddress::Ip);
        iface_config.random_seed = seed();
        let mut iface = Interface::new(iface_config, &mut packets, SmolInstant::ZERO);
        iface.update_ip_addrs(|addrs| {
            for (ip, len) in &config.addresses {
                let _ = addrs.push(IpCidr::new(IpAddress::from(*ip), *len));
            }
        });
        for (ip, _) in &config.addresses {
            let _ = match ip {
                IpAddr::V4(v4) => iface.routes_mut().add_default_ipv4_route(*v4).map(drop),
                IpAddr::V6(v6) => iface.routes_mut().add_default_ipv6_route(*v6).map(drop),
            };
        }
        let inner = Arc::new(Inner {
            shared: Mutex::new(Shared {
                iface,
                sockets: SocketSet::new(Vec::new()),
                packets,
                clock,
                next_port: FIRST_PORT,
                detached: Vec::new(),
            }),
            poke,
            up: AtomicBool::new(false),
            stop: AtomicBool::new(false),
            endpoint,
            addresses: config.addresses.iter().map(|(ip, _)| *ip).collect(),
            since: AtomicU64::new(millis(SystemTime::now())),
            handshake: AtomicU64::new(0),
            received: AtomicU64::new(0),
            sent: AtomicU64::new(0),
            last_error: Mutex::new(None),
            watchers: Mutex::new(Vec::new()),
            dns: config.dns.first().map(|ip| SocketAddr::new(*ip, 53)),
            has_v6: config.addresses.iter().any(|(ip, _)| ip.is_ipv6()),
        });
        let peer = wireguard::Tunnel::new(
            config.private_key,
            config.peer.public_key,
            config.peer.preshared_key,
            config.peer.keepalive,
        );
        let thread = thread::Builder::new().name("net-tunnel".into()).spawn({
            let inner = inner.clone();
            move || run(&inner, poll, socket, peer)
        })?;
        Ok(Tunnel {
            inner,
            thread: Some(thread),
        })
    }

    pub fn inner(&self) -> &Arc<Inner> {
        &self.inner
    }
}

impl Drop for Tunnel {
    fn drop(&mut self) {
        self.inner.stop.store(true, Ordering::SeqCst);
        let _ = self.inner.poke.wake();
        if let Some(thread) = self.thread.take() {
            let _ = thread.join();
        }
    }
}

impl std::fmt::Debug for Tunnel {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("Tunnel")
    }
}

impl Inner {
    pub fn lock(&self) -> MutexGuard<'_, Shared> {
        self.shared.lock().unwrap_or_else(|e| e.into_inner())
    }

    /// Asks the thread to send what the sockets have queued.
    pub fn poke(&self) {
        let _ = self.poke.wake();
    }

    /// Whether the tunnel has a session with the peer.
    pub fn is_up(&self) -> bool {
        self.up.load(Ordering::Relaxed)
    }

    pub fn status(&self) -> TunnelStatus {
        let handshake = self.handshake.load(Ordering::Relaxed);
        TunnelStatus {
            up: self.is_up(),
            since: self.since.load(Ordering::Relaxed),
            endpoint: self.endpoint,
            addresses: self.addresses.clone(),
            handshake: (handshake > 0).then_some(handshake),
            received: self.received.load(Ordering::Relaxed),
            sent: self.sent.load(Ordering::Relaxed),
            last_error: self.last_error.lock().unwrap_or_else(|e| e.into_inner()).clone(),
        }
    }

    fn failed(&self, why: &io::Error) {
        *self.last_error.lock().unwrap_or_else(|e| e.into_inner()) = Some(Failure::now(format!("the endpoint: {why}")));
    }

    pub fn watch(&self, waker: Arc<Waker>) {
        self.watchers
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .push(waker);
    }
}

impl Shared {
    /// A TCP socket, set up the way every connection through the tunnel is.
    pub fn tcp(&mut self) -> SocketHandle {
        let mut socket = tcp::Socket::new(
            tcp::SocketBuffer::new(vec![0u8; TCP_RECEIVE]),
            tcp::SocketBuffer::new(vec![0u8; TCP_SEND]),
        );
        socket.set_nagle_enabled(false);
        socket.set_congestion_control(tcp::CongestionControl::Cubic);
        self.sockets.add(socket)
    }

    pub fn connect(&mut self, handle: SocketHandle, to: SocketAddr) -> io::Result<()> {
        let port = self.port();
        let socket = self.sockets.get_mut::<tcp::Socket>(handle);
        socket
            .connect(self.iface.context(), IpEndpoint::from(to), port)
            .map_err(|e| io::Error::new(ErrorKind::InvalidInput, format!("{e:?}")))
    }

    /// The next port of the ephemeral range, in turn.
    pub fn port(&mut self) -> u16 {
        let port = self.next_port;
        self.next_port = self.next_port.checked_add(1).unwrap_or(FIRST_PORT);
        port
    }

    /// Hands a socket back: it closes on its own and goes once it has.
    pub fn detach(&mut self, handle: SocketHandle) {
        if let smoltcp::socket::Socket::Tcp(s) =
            self.sockets.get_mut::<smoltcp::socket::Socket>(handle)
        {
            s.abort();
        }
        self.detached.push(handle);
    }

    fn now(&self) -> SmolInstant {
        SmolInstant::from_micros(self.clock.elapsed().as_micros() as i64)
    }

    /// Runs the stack: packets in, sockets' sends out. When it next wants to run.
    fn poll(&mut self) -> Option<Duration> {
        let now = self.now();
        let Shared {
            iface,
            sockets,
            packets,
            ..
        } = self;
        iface.poll(now, packets, sockets);
        let sockets = &mut self.sockets;
        self.detached.retain(|&handle| {
            let gone = match sockets.get::<smoltcp::socket::Socket>(handle) {
                smoltcp::socket::Socket::Tcp(s) => s.state() == tcp::State::Closed,
                _ => true,
            };
            if gone {
                sockets.remove(handle);
            }
            !gone
        });
        self.iface
            .poll_delay(now, &self.sockets)
            .map(|d| Duration::from_micros(d.total_micros()))
    }
}

fn run(inner: &Inner, mut poll: Poll, socket: UdpSocket, mut peer: wireguard::Tunnel) {
    let mut events = Events::with_capacity(64);
    let mut datagram = vec![0u8; 65536];
    let mut out = vec![0u8; 65536 + OVERHEAD];
    let mut inbound = Vec::new();
    peer.connect(Instant::now());
    let mut wait = Some(Duration::ZERO);
    let mut handshake = None;
    while !inner.stop.load(Ordering::SeqCst) {
        let timers = peer
            .deadline()
            .map(|at| at.saturating_duration_since(Instant::now()));
        let timeout = [wait, timers].into_iter().flatten().min();
        if let Err(e) = poll.poll(&mut events, timeout)
            && e.kind() != ErrorKind::Interrupted
        {
            log::error!("the tunnel's poll failed: {e}");
            return;
        }
        let now = Instant::now();
        loop {
            let n = match socket.recv(&mut datagram) {
                Ok(n) => n,
                Err(e) if e.kind() == ErrorKind::WouldBlock => break,
                Err(e) if e.kind() == ErrorKind::Interrupted => continue,
                Err(e) => {
                    log::debug!("the tunnel's endpoint: {e}");
                    inner.failed(&e);
                    break;
                }
            };
            inner.received.fetch_add(n as u64, Ordering::Relaxed);
            match peer.receive(&datagram[..n], &mut out, now) {
                Out::Packet(packet) => inbound.push(packet.to_vec()),
                Out::Network(bytes) => send(inner, &socket, bytes),
                Out::Nothing => {}
            }
        }
        let outbound = {
            let mut shared = inner.lock();
            shared.packets.received(&mut inbound);
            wait = shared.poll();
            shared.packets.take_sent()
        };
        for packet in outbound {
            if let Out::Network(bytes) = peer.send(&packet, &mut out, now) {
                send(inner, &socket, bytes);
            }
        }
        while let Out::Network(bytes) = peer.poll(&mut out, now) {
            send(inner, &socket, bytes);
        }
        if peer.handshake_at() != handshake {
            handshake = peer.handshake_at();
            inner.handshake.store(handshake.map_or(0, millis_at), Ordering::Relaxed);
        }
        let up = peer.is_up(now);
        if inner.up.swap(up, Ordering::Relaxed) != up {
            inner.since.store(millis(SystemTime::now()), Ordering::Relaxed);
            log::info!("the tunnel is {}", if up { "up" } else { "down" });
            for waker in inner
                .watchers
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .iter()
            {
                let _ = waker.wake();
            }
        }
    }
}

/// For smoltcp's sequence numbers and ports; it needn't be secret.
fn seed() -> u64 {
    use std::hash::{BuildHasher, Hasher};
    let mut h = std::collections::hash_map::RandomState::new().build_hasher();
    h.write_u128(Instant::now().elapsed().as_nanos());
    h.finish()
}

fn send(inner: &Inner, socket: &UdpSocket, bytes: &[u8]) {
    match socket.send(bytes) {
        Ok(n) => {
            inner.sent.fetch_add(n as u64, Ordering::Relaxed);
        }
        Err(e) => {
            log::trace!("the tunnel's endpoint: {e}");
            inner.failed(&e);
        }
    }
}
