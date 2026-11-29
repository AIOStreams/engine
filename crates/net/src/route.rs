use crate::bind::{Bind, Opener};
use crate::http;
use crate::socks::Proxy;
use crate::status::{Failure, ProxyStatus, RouteStatus, millis};
use crate::tunnel::Tunnel;
use std::io;
use std::net::SocketAddr;
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::{Duration, SystemTime};

/// How an engine's traffic leaves: straight out, out of one network such as a VPN's,
/// through a SOCKS5 proxy, or through a WireGuard tunnel of our own. Engines may share one.
#[derive(Debug)]
pub struct Route {
    opener: Opener,
    /// With its address, looked up once.
    proxy: Option<(Proxy, SocketAddr)>,
    proxy_seen: Mutex<ProxySeen>,
    tunnel: Option<Arc<Tunnel>>,
}

#[derive(Debug, Default)]
struct ProxySeen {
    last_ok: Option<u64>,
    last_error: Option<Failure>,
}

impl Route {
    pub fn direct() -> Route {
        Route {
            opener: Opener::new(None),
            proxy: None,
            proxy_seen: Mutex::default(),
            tunnel: None,
        }
    }

    pub fn new(bind: Option<Bind>, proxy: Option<Proxy>) -> io::Result<Route> {
        let proxy = proxy
            .map(|p| p.resolve().map(|addr| (p, addr)))
            .transpose()?;
        Ok(Route {
            opener: Opener::new(bind),
            proxy,
            proxy_seen: Mutex::default(),
            tunnel: None,
        })
    }

    pub fn status(&self) -> RouteStatus {
        RouteStatus {
            bind: self.opener.status(),
            proxy: self.proxy.as_ref().map(|(_, address)| {
                let seen = self.proxy_seen();
                ProxyStatus {
                    address: *address,
                    last_ok: seen.last_ok,
                    last_error: seen.last_error.clone(),
                }
            }),
            tunnel: self.tunnel.as_ref().map(|t| t.inner().status()),
        }
    }

    pub(crate) fn proxy_answered(&self) {
        self.proxy_seen().last_ok = Some(millis(SystemTime::now()));
    }

    pub(crate) fn proxy_failed(&self, why: impl std::fmt::Display) {
        self.proxy_seen().last_error = Some(Failure::now(why.to_string()));
    }

    fn proxy_seen(&self) -> MutexGuard<'_, ProxySeen> {
        self.proxy_seen.lock().unwrap_or_else(|e| e.into_inner())
    }

    /// Through a WireGuard tunnel, whose own datagrams leave as `bind` says. It starts
    /// at once and stays up while anything uses the route.
    pub fn wireguard(config: wireguard::Config, bind: Option<Bind>) -> io::Result<Route> {
        let opener = Opener::new(bind);
        let tunnel = Tunnel::start(config, &opener)?;
        Ok(Route {
            opener,
            proxy: None,
            proxy_seen: Mutex::default(),
            tunnel: Some(Arc::new(tunnel)),
        })
    }

    pub fn bind(&self) -> Option<&Bind> {
        self.opener.bind()
    }

    /// Neither bound nor proxied, so the local network and the router may be talked to.
    pub fn is_direct(&self) -> bool {
        self.proxy.is_none() && self.tunnel.is_none() && self.opener.bind().is_none()
    }

    pub fn has_v6(&self) -> bool {
        match &self.tunnel {
            Some(tunnel) => tunnel.inner().has_v6,
            None => self.proxy.is_none() && self.opener.has_v6(),
        }
    }

    /// An HTTP agent whose requests take this route.
    pub fn http(&self, user_agent: String, timeout: Duration) -> ureq::Agent {
        match &self.tunnel {
            Some(tunnel) => crate::tunnel::http::agent(tunnel, user_agent, timeout),
            None => http::agent(self, user_agent, timeout),
        }
    }

    pub(crate) fn tunnel(&self) -> Option<&Arc<Tunnel>> {
        self.tunnel.as_ref()
    }

    pub(crate) fn opener(&self) -> &Opener {
        &self.opener
    }

    pub(crate) fn proxy(&self) -> Option<&(Proxy, SocketAddr)> {
        self.proxy.as_ref()
    }
}
