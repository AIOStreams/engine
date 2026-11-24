use crate::bind::Opener;
use crate::route::Route;
use socket2::{Domain, Protocol, SockAddr, Socket, Type};
use std::io::{self, Read as _, Write as _};
use std::net::{IpAddr, SocketAddr, TcpStream};
use std::time::Duration;
use ureq::unversioned::resolver::DefaultResolver;
use ureq::unversioned::transport::{
    Buffers, ConnectionDetails, Connector, Either, LazyBuffers, NextTimeout, RustlsConnector,
    Transport,
};

/// Through the route's proxy, else on sockets bound like every other.
pub(crate) fn agent(route: &Route, user_agent: String, timeout: Duration) -> ureq::Agent {
    let proxy = route
        .proxy()
        .and_then(|(p, _)| ureq::Proxy::new(&p.url()).ok());
    let routed = proxy.is_some();
    let config = ureq::Agent::config_builder()
        .timeout_global(Some(timeout))
        .user_agent(user_agent)
        .proxy(proxy)
        .build();
    match route.bind() {
        _ if routed => config.into(),
        None => config.into(),
        Some(_) => {
            let bound = BoundTcp {
                opener: route.opener().clone(),
                timeout,
            };
            let connector = ().chain(bound).chain(RustlsConnector::default());
            ureq::Agent::with_parts(config, connector, DefaultResolver::default())
        }
    }
}

/// To `to` alone, from `local`, whatever host a request names: for a router that only
/// acts for the address a request comes from.
pub(crate) fn pinned(local: IpAddr, to: SocketAddr, timeout: Duration) -> ureq::Agent {
    let config = ureq::Agent::config_builder()
        .timeout_global(Some(timeout))
        .proxy(None)
        .build();
    let connector = ().chain(Pinned { local, to, timeout });
    ureq::Agent::with_parts(config, connector, DefaultResolver::default())
}

#[derive(Debug)]
struct Pinned {
    local: IpAddr,
    to: SocketAddr,
    timeout: Duration,
}

impl<In: Transport> Connector<In> for Pinned {
    type Out = Either<In, BoundStream>;

    fn connect(
        &self,
        details: &ConnectionDetails,
        chained: Option<In>,
    ) -> Result<Option<Self::Out>, ureq::Error> {
        if let Some(chained) = chained {
            return Ok(Some(Either::A(chained)));
        }
        let socket = Socket::new(
            Domain::for_address(self.to),
            Type::STREAM,
            Some(Protocol::TCP),
        )?;
        socket.bind(&SockAddr::from(SocketAddr::new(self.local, 0)))?;
        socket.connect_timeout(&SockAddr::from(self.to), self.timeout)?;
        let c = details.config;
        let buffers = LazyBuffers::new(c.input_buffer_size(), c.output_buffer_size());
        Ok(Some(Either::B(BoundStream {
            stream: socket.into(),
            buffers,
        })))
    }
}

#[derive(Debug)]
struct BoundTcp {
    opener: Opener,
    timeout: Duration,
}

impl<In: Transport> Connector<In> for BoundTcp {
    type Out = Either<In, BoundStream>;

    fn connect(
        &self,
        details: &ConnectionDetails,
        chained: Option<In>,
    ) -> Result<Option<Self::Out>, ureq::Error> {
        if let Some(chained) = chained {
            return Ok(Some(Either::A(chained)));
        }
        let timeout = details.timeout.not_zero().map_or(self.timeout, |t| *t);
        let mut last = io::Error::new(io::ErrorKind::NotFound, "no address to connect to");
        for addr in details.addrs.iter() {
            match self.opener.connect_blocking(*addr, timeout) {
                Ok(stream) => {
                    let c = details.config;
                    let buffers = LazyBuffers::new(c.input_buffer_size(), c.output_buffer_size());
                    return Ok(Some(Either::B(BoundStream { stream, buffers })));
                }
                Err(e) => last = e,
            }
        }
        Err(ureq::Error::Io(last))
    }
}

#[derive(Debug)]
struct BoundStream {
    stream: TcpStream,
    buffers: LazyBuffers,
}

impl Transport for BoundStream {
    fn buffers(&mut self) -> &mut dyn Buffers {
        &mut self.buffers
    }

    fn transmit_output(&mut self, amount: usize, timeout: NextTimeout) -> Result<(), ureq::Error> {
        let timeout = timeout.for_write();
        self.stream
            .set_write_timeout(timeout.not_zero().map(|t| *t))?;
        let output = &self.buffers.output()[..amount];
        self.stream
            .write_all(output)
            .map_err(|e| timed_out(e, timeout))
    }

    fn await_input(&mut self, timeout: NextTimeout) -> Result<bool, ureq::Error> {
        let timeout = timeout.for_read();
        self.stream
            .set_read_timeout(timeout.not_zero().map(|t| *t))?;
        let n = self
            .stream
            .read(self.buffers.input_append_buf())
            .map_err(|e| timed_out(e, timeout))?;
        self.buffers.input_appended(n);
        Ok(n > 0)
    }

    fn is_open(&mut self) -> bool {
        false
    }
}

fn timed_out(e: io::Error, timeout: NextTimeout) -> ureq::Error {
    match e.kind() {
        io::ErrorKind::TimedOut | io::ErrorKind::WouldBlock => ureq::Error::Timeout(timeout.reason),
        _ => ureq::Error::Io(e),
    }
}
