mod os;
mod tunnel;

use crate::route::Route;
use mio::event::Event;
use mio::{Registry, Waker};
use os::OsSockets;
use std::io;
use std::net::SocketAddr;
use std::sync::Arc;
use tunnel::TunnelSockets;

/// A name's addresses, or why there are none.
pub type Lookup<'a> = Result<&'a [SocketAddr], &'a str>;

/// An answer that named no address is a failed lookup too.
fn found(addrs: &[SocketAddr]) -> Lookup<'_> {
    if addrs.is_empty() { Err("no address found") } else { Ok(addrs) }
}

/// The engine whose connections these are: it names them, holds their bytes and
/// hears what happens to them.
pub trait Handler {
    /// Where the connection's next bytes go; `None`, or no room, closes it.
    fn recv_bufs(&mut self, id: u64) -> Option<[&mut [u8]; 2]>;
    fn received(&mut self, id: u64, n: usize);
    /// What the connection has to send.
    fn send_buf(&mut self, id: u64) -> &[u8];
    fn sent(&mut self, id: u64, n: usize);
    fn connected(&mut self, id: u64);
    /// It closed, or never connected; `why` when it failed. The id is not used again.
    fn closed(&mut self, id: u64, why: Option<&str>);
    /// Someone connected from `addr`: the id to know them by, or `None` to turn them away.
    fn incoming(&mut self, addr: SocketAddr) -> Option<u64>;
    fn datagram(&mut self, from: SocketAddr, data: &[u8]);
    fn resolved(&mut self, id: u64, addrs: Lookup);
    /// Whether there is a network to send on. While there isn't, connections fail at once.
    fn online(&mut self, online: bool);
}

/// One reactor's sockets, on its route: connections, datagrams, listeners and name
/// lookups. Token 0 of the reactor's poll is left to its waker, which these use too.
pub struct Sockets(Backend);

enum Backend {
    Os(Box<OsSockets>),
    Tunnel(Box<TunnelSockets>),
}

macro_rules! each {
    ($self:expr, $s:ident => $e:expr) => {
        match $self {
            Backend::Os($s) => $e,
            Backend::Tunnel($s) => $e,
        }
    };
}

impl Sockets {
    /// `ipv6` if the engine wants it; the route may still rule it out.
    pub fn new(
        registry: &Registry,
        route: Arc<Route>,
        waker: Arc<Waker>,
        ipv6: bool,
    ) -> io::Result<Sockets> {
        Ok(Sockets(match route.tunnel() {
            Some(tunnel) => Backend::Tunnel(Box::new(TunnelSockets::new(tunnel, waker))),
            None => Backend::Os(Box::new(OsSockets::new(registry, route, waker, ipv6)?)),
        }))
    }

    /// Takes connections on `port` (any free one for 0); returns the port.
    pub fn listen(&mut self, port: u16) -> io::Result<u16> {
        each!(&mut self.0, s => s.listen(port))
    }

    /// Hears what's sent to a multicast group on the local network, on a direct route.
    pub fn join_local(&mut self, group: SocketAddr) {
        if let Backend::Os(s) = &mut self.0 {
            s.join_local(group);
        }
    }

    /// Whether reads were cut short to give others a turn, so `pump` should run again
    /// without waiting.
    pub fn busy(&self) -> bool {
        each!(&self.0, s => s.busy())
    }

    /// Checks the network and gives up on lookups; call each time round.
    pub fn tick(&mut self, h: &mut impl Handler) {
        each!(&mut self.0, s => s.tick(h))
    }

    /// A readiness event from the reactor's poll.
    pub fn ready(&mut self, event: &Event, h: &mut impl Handler) {
        if let Backend::Os(s) = &mut self.0 {
            s.ready(event, h);
        }
    }

    /// What came in without an event of its own; call each time round.
    pub fn pump(&mut self, h: &mut impl Handler) {
        each!(&mut self.0, s => s.pump(h))
    }

    pub fn connect(&mut self, id: u64, addr: SocketAddr, h: &mut impl Handler) {
        each!(&mut self.0, s => s.connect(id, addr, h))
    }

    /// Closes a connection without telling the handler.
    pub fn close(&mut self, id: u64) {
        each!(&mut self.0, s => s.close(id))
    }

    /// Sends what the connection has to send, as far as the socket takes it.
    pub fn flush(&mut self, id: u64, h: &mut impl Handler) {
        each!(&mut self.0, s => s.flush(id, h))
    }

    pub fn send_to(&mut self, to: SocketAddr, data: &[u8]) {
        each!(&mut self.0, s => s.send_to(to, data))
    }

    /// Out of each of the host's networks, since a group has no route of its own.
    pub fn send_local(&self, group: SocketAddr, data: &[u8]) {
        if let Backend::Os(s) = &self.0 {
            s.send_local(group, data);
        }
    }

    /// Looks a name up the way traffic leaves.
    pub fn resolve(&mut self, id: u64, host: &str, port: u16, h: &mut impl Handler) {
        each!(&mut self.0, s => s.resolve(id, host, port, h))
    }
}
