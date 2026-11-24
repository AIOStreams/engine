//! HTTP through the tunnel, for threads that block: ureq on the tunnel's TCP sockets,
//! names looked up by its resolver.

use super::{Inner, Tunnel};
use crate::dns;
use smoltcp::iface::SocketHandle;
use smoltcp::socket::{tcp, udp};
use smoltcp::wire::IpEndpoint;
use std::net::SocketAddr;
use std::sync::Arc;
use std::task::{Wake, Waker};
use std::thread::{self, Thread};
use std::time::{Duration, Instant};
use ureq::config::Config;
use ureq::http::Uri;
use ureq::unversioned::resolver::{ResolvedSocketAddrs, Resolver};

/// What ureq's address list holds.
const MAX_ADDRS: usize = 16;
use ureq::unversioned::transport::{
    Buffers, ConnectionDetails, Connector, Either, LazyBuffers, NextTimeout, RustlsConnector,
    Transport,
};

pub(crate) fn agent(tunnel: &Arc<Tunnel>, user_agent: String, timeout: Duration) -> ureq::Agent {
    let config = ureq::Agent::config_builder()
        .timeout_global(Some(timeout))
        .user_agent(user_agent)
        .proxy(None)
        .build();
    let through = Through {
        tunnel: tunnel.clone(),
        timeout,
    };
    let connector = ().chain(through.clone()).chain(RustlsConnector::default());
    ureq::Agent::with_parts(config, connector, through)
}

#[derive(Clone)]
struct Through {
    tunnel: Arc<Tunnel>,
    timeout: Duration,
}

impl std::fmt::Debug for Through {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("Through")
    }
}

/// Wakes the thread that registered it.
struct Unpark(Thread);

impl Wake for Unpark {
    fn wake(self: Arc<Self>) {
        self.0.unpark();
    }

    fn wake_by_ref(self: &Arc<Self>) {
        self.0.unpark();
    }
}

fn waker() -> Waker {
    Arc::new(Unpark(thread::current())).into()
}

/// Parks until woken or `deadline`; false once it has passed.
fn wait(deadline: Instant) -> bool {
    let now = Instant::now();
    if now >= deadline {
        return false;
    }
    thread::park_timeout(deadline - now);
    true
}

impl Resolver for Through {
    fn resolve(
        &self,
        uri: &Uri,
        _: &Config,
        timeout: NextTimeout,
    ) -> Result<ResolvedSocketAddrs, ureq::Error> {
        let host = uri.host().ok_or(ureq::Error::HostNotFound)?;
        let port = uri.port_u16().unwrap_or(match uri.scheme_str() {
            Some("https") => 443,
            _ => 80,
        });
        let mut out = self.empty();
        let host = host.trim_start_matches('[').trim_end_matches(']');
        if let Ok(ip) = host.parse() {
            out.push(SocketAddr::new(ip, port));
            return Ok(out);
        }
        let inner = self.tunnel.inner();
        let resolver = inner.dns.ok_or(ureq::Error::HostNotFound)?;
        let query = dns::query(0, host).ok_or(ureq::Error::HostNotFound)?;
        let limit = timeout.not_zero().map_or(self.timeout, |t| *t);
        let deadline = Instant::now() + limit.min(Duration::from_secs(5));
        let waker = waker();
        let handle = {
            let buffer =
                || udp::PacketBuffer::new(vec![udp::PacketMetadata::EMPTY; 4], vec![0; 4096]);
            let mut socket = udp::Socket::new(buffer(), buffer());
            let mut shared = inner.lock();
            let port = shared.port();
            socket.bind(port).map_err(|_| ureq::Error::HostNotFound)?;
            socket.register_recv_waker(&waker);
            let _ = socket.send_slice(&query, IpEndpoint::from(resolver));
            shared.sockets.add(socket)
        };
        inner.poke();
        let answer = loop {
            let mut shared = inner.lock();
            let socket = shared.sockets.get_mut::<udp::Socket>(handle);
            if let Ok((data, _)) = socket.recv() {
                break dns::answer(data);
            }
            socket.register_recv_waker(&waker);
            drop(shared);
            if !wait(deadline) {
                break None;
            }
        };
        inner.lock().sockets.remove(handle);
        for ip in answer.map(|(_, addrs)| addrs).unwrap_or_default() {
            if out.len() < MAX_ADDRS {
                out.push(SocketAddr::from((ip, port)));
            }
        }
        if out.is_empty() {
            return Err(ureq::Error::HostNotFound);
        }
        Ok(out)
    }
}

impl<In: Transport> Connector<In> for Through {
    type Out = Either<In, Stream>;

    fn connect(
        &self,
        details: &ConnectionDetails,
        chained: Option<In>,
    ) -> Result<Option<Self::Out>, ureq::Error> {
        if let Some(chained) = chained {
            return Ok(Some(Either::A(chained)));
        }
        let timeout = details.timeout.not_zero().map_or(self.timeout, |t| *t);
        let deadline = Instant::now() + timeout;
        let inner = self.tunnel.inner().clone();
        for addr in details.addrs.iter() {
            let waker = waker();
            let handle = {
                let mut shared = inner.lock();
                let handle = shared.tcp();
                if shared.connect(handle, *addr).is_err() {
                    shared.sockets.remove(handle);
                    continue;
                }
                shared
                    .sockets
                    .get_mut::<tcp::Socket>(handle)
                    .register_send_waker(&waker);
                handle
            };
            inner.poke();
            let stream = Stream {
                inner: inner.clone(),
                handle,
                waker,
                buffers: LazyBuffers::new(
                    details.config.input_buffer_size(),
                    details.config.output_buffer_size(),
                ),
            };
            if stream.established(deadline) {
                return Ok(Some(Either::B(stream)));
            }
        }
        Err(ureq::Error::Io(std::io::Error::new(
            std::io::ErrorKind::ConnectionRefused,
            "no connection through the tunnel",
        )))
    }
}

/// A TCP connection through the tunnel, for one blocking thread.
pub(crate) struct Stream {
    inner: Arc<Inner>,
    handle: SocketHandle,
    waker: Waker,
    buffers: LazyBuffers,
}

impl std::fmt::Debug for Stream {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("Stream")
    }
}

impl Stream {
    fn established(&self, deadline: Instant) -> bool {
        loop {
            let mut shared = self.inner.lock();
            let socket = shared.sockets.get_mut::<tcp::Socket>(self.handle);
            match socket.state() {
                tcp::State::Established => return true,
                tcp::State::SynSent | tcp::State::SynReceived => {
                    socket.register_send_waker(&self.waker);
                }
                _ => return false,
            }
            drop(shared);
            if !wait(deadline) {
                return false;
            }
        }
    }
}

impl Transport for Stream {
    fn buffers(&mut self) -> &mut dyn Buffers {
        &mut self.buffers
    }

    fn transmit_output(&mut self, amount: usize, timeout: NextTimeout) -> Result<(), ureq::Error> {
        let deadline = Instant::now() + timeout.not_zero().map_or(Duration::from_secs(15), |t| *t);
        let mut at = 0;
        while at < amount {
            let mut shared = self.inner.lock();
            let socket = shared.sockets.get_mut::<tcp::Socket>(self.handle);
            match socket.send_slice(&self.buffers.output()[at..amount]) {
                Ok(0) => socket.register_send_waker(&self.waker),
                Ok(n) => at += n,
                Err(_) => return Err(closed()),
            }
            drop(shared);
            self.inner.poke();
            if at < amount && !wait(deadline) {
                return Err(ureq::Error::Timeout(timeout.reason));
            }
        }
        Ok(())
    }

    fn await_input(&mut self, timeout: NextTimeout) -> Result<bool, ureq::Error> {
        let deadline = Instant::now() + timeout.not_zero().map_or(Duration::from_secs(15), |t| *t);
        loop {
            let mut shared = self.inner.lock();
            let socket = shared.sockets.get_mut::<tcp::Socket>(self.handle);
            match socket.recv_slice(self.buffers.input_append_buf()) {
                Ok(0) => socket.register_recv_waker(&self.waker),
                Ok(n) => {
                    drop(shared);
                    self.buffers.input_appended(n);
                    self.inner.poke();
                    return Ok(true);
                }
                Err(_) => return Ok(false),
            }
            drop(shared);
            if !wait(deadline) {
                return Err(ureq::Error::Timeout(timeout.reason));
            }
        }
    }

    fn is_open(&mut self) -> bool {
        false
    }
}

impl Drop for Stream {
    fn drop(&mut self) {
        self.inner.lock().detach(self.handle);
        self.inner.poke();
    }
}

fn closed() -> ureq::Error {
    ureq::Error::Io(std::io::Error::new(
        std::io::ErrorKind::ConnectionReset,
        "the connection through the tunnel closed",
    ))
}
