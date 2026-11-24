use crate::bind::{Bind, Opener};
use crate::http;
use crate::socks::Proxy;
use std::io;
use std::net::SocketAddr;
use std::time::Duration;

/// How all of a process's traffic leaves: straight out, out of one network such as a
/// VPN's, or through a SOCKS5 proxy. Every engine in the process shares it.
#[derive(Debug)]
pub struct Route {
    opener: Opener,
    /// With its address, looked up once.
    proxy: Option<(Proxy, SocketAddr)>,
}

impl Route {
    pub fn direct() -> Route {
        Route {
            opener: Opener::new(None),
            proxy: None,
        }
    }

    pub fn new(bind: Option<Bind>, proxy: Option<Proxy>) -> io::Result<Route> {
        let proxy = proxy
            .map(|p| p.resolve().map(|addr| (p, addr)))
            .transpose()?;
        Ok(Route {
            opener: Opener::new(bind),
            proxy,
        })
    }

    pub fn bind(&self) -> Option<&Bind> {
        self.opener.bind()
    }

    /// Neither bound nor proxied, so the local network and the router may be talked to.
    pub fn is_direct(&self) -> bool {
        self.proxy.is_none() && self.opener.bind().is_none()
    }

    pub fn has_v6(&self) -> bool {
        self.proxy.is_none() && self.opener.has_v6()
    }

    /// An HTTP agent whose requests take this route.
    pub fn http(&self, user_agent: String, timeout: Duration) -> ureq::Agent {
        http::agent(self, user_agent, timeout)
    }

    pub(crate) fn opener(&self) -> &Opener {
        &self.opener
    }

    pub(crate) fn proxy(&self) -> Option<&(Proxy, SocketAddr)> {
        self.proxy.as_ref()
    }
}
