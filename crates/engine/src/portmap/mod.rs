mod gateway;
mod natpmp;
mod upnp;

use natpmp::Protocol;
use std::net::{IpAddr, SocketAddr, UdpSocket};
use std::sync::mpsc::{Receiver, RecvTimeoutError, Sender, channel};
use std::thread::{self, JoinHandle};
use std::time::Duration;

const LEASE: Duration = Duration::from_secs(3600);
const RETRY: Duration = Duration::from_secs(600);

/// Asks the router to forward the listen port, by NAT-PMP or else UPnP, renews the
/// lease while the engine runs, and removes it on the way out.
pub(crate) struct PortMap {
    stop: Option<Sender<()>>,
    thread: Option<JoinHandle<()>>,
}

impl PortMap {
    pub fn start(port: u16) -> PortMap {
        let (stop, stopped) = channel();
        let thread = thread::Builder::new()
            .name("torrent-portmap".into())
            .spawn(move || run(port, &stopped))
            .ok();
        PortMap {
            stop: Some(stop),
            thread,
        }
    }
}

impl Drop for PortMap {
    fn drop(&mut self) {
        self.stop = None;
        if let Some(thread) = self.thread.take() {
            let _ = thread.join();
        }
    }
}

enum Mapping {
    /// With the external port the gateway granted, asked for again on renewal.
    NatPmp {
        gateway: SocketAddr,
        external: u16,
    },
    Upnp(upnp::Gateway),
}

fn run(port: u16, stop: &Receiver<()>) {
    let (mut mapping, mut renew) = loop {
        if let Some(found) = open(port) {
            break found;
        }
        if !matches!(stop.recv_timeout(RETRY), Err(RecvTimeoutError::Timeout)) {
            return;
        }
    };
    while let Err(RecvTimeoutError::Timeout) = stop.recv_timeout(renew) {
        renew = refresh(&mut mapping, port).unwrap_or(RETRY);
    }
    close(&mapping, port);
}

/// Maps the port with whichever protocol the gateway answers; returns when to renew it.
fn open(port: u16) -> Option<(Mapping, Duration)> {
    if let Some(ip) = gateway::default_gateway() {
        let gateway = SocketAddr::new(IpAddr::V4(ip), natpmp::PORT);
        let mut mapping = Mapping::NatPmp {
            gateway,
            external: port,
        };
        if let Some(renew) = refresh(&mut mapping, port) {
            let ip = natpmp::external_ip(gateway).map_or_else(|_| "?".into(), |ip| ip.to_string());
            log::info!("port {port} forwarded by NAT-PMP, reachable at {ip}:{port}");
            return Some((mapping, renew));
        }
    }
    let gateway = upnp::Gateway::find()
        .inspect_err(|e| log::debug!("no gateway to forward port {port}: {e}"))
        .ok()?;
    let ip = gateway
        .external_ip()
        .map_or_else(|_| "?".into(), |ip| ip.to_string());
    let mut mapping = Mapping::Upnp(gateway);
    let renew = refresh(&mut mapping, port)?;
    log::info!("port {port} forwarded by UPnP, reachable at {ip}:{port}");
    Some((mapping, renew))
}

/// Maps TCP and UDP again; returns when to renew, or `None` when the gateway refused.
fn refresh(mapping: &mut Mapping, port: u16) -> Option<Duration> {
    match mapping {
        Mapping::NatPmp { gateway, external } => {
            let mut granted = LEASE;
            for protocol in [Protocol::Tcp, Protocol::Udp] {
                let (given, lifetime) = natpmp::map(*gateway, protocol, port, *external, LEASE)
                    .inspect_err(|e| log::debug!("NAT-PMP did not forward port {port}: {e}"))
                    .ok()?;
                if given != port {
                    log::warn!("NAT-PMP forwarded port {given} instead of {port}");
                }
                *external = given;
                granted = granted.min(lifetime);
            }
            Some(granted / 2)
        }
        Mapping::Upnp(gateway) => {
            let local = local_ip(SocketAddr::new(gateway.host, 1900))?;
            for protocol in ["TCP", "UDP"] {
                if let Err(e) = gateway.add(protocol, port, local, LEASE) {
                    log::debug!("UPnP did not forward port {port}: {e}");
                    return None;
                }
            }
            Some(LEASE / 2)
        }
    }
}

fn close(mapping: &Mapping, port: u16) {
    match mapping {
        Mapping::NatPmp { gateway, .. } => {
            for protocol in [Protocol::Tcp, Protocol::Udp] {
                natpmp::unmap(*gateway, protocol, port);
            }
        }
        Mapping::Upnp(gateway) => {
            for protocol in ["TCP", "UDP"] {
                gateway.remove(protocol, port);
            }
        }
    }
}

/// Our address on the network that leads to `to`.
fn local_ip(to: SocketAddr) -> Option<IpAddr> {
    let socket = UdpSocket::bind("0.0.0.0:0").ok()?;
    socket.connect(to).ok()?;
    Some(socket.local_addr().ok()?.ip())
}
