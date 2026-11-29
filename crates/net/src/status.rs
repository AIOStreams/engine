//! How a route is doing, for a status page. Times are milliseconds since 1970.

use std::net::{IpAddr, SocketAddr};
use std::time::{Instant, SystemTime, UNIX_EPOCH};

#[derive(Debug, Clone, Default)]
pub struct RouteStatus {
    pub bind: Option<BindStatus>,
    pub proxy: Option<ProxyStatus>,
    pub tunnel: Option<TunnelStatus>,
}

#[derive(Debug, Clone)]
pub struct BindStatus {
    pub name: String,
    /// `None` while it is gone.
    pub address: Option<IpAddr>,
}

#[derive(Debug, Clone)]
pub struct ProxyStatus {
    pub address: SocketAddr,
    pub last_ok: Option<u64>,
    pub last_error: Option<Failure>,
}

#[derive(Debug, Clone)]
pub struct TunnelStatus {
    pub up: bool,
    /// When it last went up or down.
    pub since: u64,
    pub endpoint: SocketAddr,
    pub addresses: Vec<IpAddr>,
    pub handshake: Option<u64>,
    pub received: u64,
    pub sent: u64,
    pub last_error: Option<Failure>,
}

#[derive(Debug, Clone)]
pub struct Failure {
    pub at: u64,
    pub message: String,
}

impl Failure {
    pub(crate) fn now(message: String) -> Failure {
        Failure {
            at: millis(SystemTime::now()),
            message,
        }
    }
}

pub(crate) fn millis(at: SystemTime) -> u64 {
    at.duration_since(UNIX_EPOCH).map_or(0, |d| d.as_millis() as u64)
}

pub(crate) fn millis_at(at: Instant) -> u64 {
    millis(SystemTime::now() - Instant::now().saturating_duration_since(at))
}
