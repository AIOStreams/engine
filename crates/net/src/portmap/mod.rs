mod gateway;
mod natpmp;
mod pcp;
mod upnp;

use crate::bind::global_v6;
use natpmp::Protocol;
use std::io;
use std::net::{IpAddr, Ipv6Addr, SocketAddr, UdpSocket};
use std::sync::mpsc::{Receiver, RecvTimeoutError, Sender, channel};
use std::thread::{self, JoinHandle};
use std::time::Duration;

const LEASE: Duration = Duration::from_secs(3600);
const RETRY: Duration = Duration::from_secs(600);
/// Global addresses let through an IPv6 firewall, at most.
const PINHOLES: usize = 4;
const PROTOCOLS: [Protocol; 2] = [Protocol::Tcp, Protocol::Udp];

/// Asks the router to forward the listen port, by PCP, NAT-PMP or else UPnP, and with
/// `v6` to let peers through its IPv6 firewall to our global addresses; renews both
/// while the engine runs and removes them on the way out.
pub struct PortMap {
    stop: Option<Sender<()>>,
    thread: Option<JoinHandle<()>>,
}

impl PortMap {
    pub fn start(port: u16, v6: bool) -> PortMap {
        let (stop, stopped) = channel();
        let thread = thread::Builder::new()
            .name("net-portmap".into())
            .spawn(move || run(port, v6, &stopped))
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

/// IPv4 forwarding, with the external port the gateway granted.
enum Forward {
    Pcp {
        gateway: SocketAddr,
        client: IpAddr,
        nonce: [u8; 12],
        external: u16,
    },
    NatPmp {
        gateway: SocketAddr,
        external: u16,
    },
    Upnp,
}

/// One of our addresses let through the router's IPv6 firewall.
enum Pinhole {
    Pcp {
        gateway: SocketAddr,
        client: Ipv6Addr,
        nonce: [u8; 12],
    },
    Upnp {
        firewall: upnp::Firewall,
        /// TCP's and UDP's.
        ids: Vec<String>,
    },
}

/// The router's UPnP service, searched for at most once a round.
#[derive(Default)]
struct Router {
    upnp: Option<upnp::Gateway>,
    searched: bool,
}

impl Router {
    fn upnp(&mut self) -> Option<&upnp::Gateway> {
        if self.upnp.is_none() && !self.searched {
            self.searched = true;
            self.upnp = upnp::Gateway::find()
                .inspect_err(|e| log::debug!("no UPnP router: {e}"))
                .ok();
        }
        self.upnp.as_ref()
    }
}

fn run(port: u16, v6: bool, stop: &Receiver<()>) {
    // One for every PCP mapping: some gateways match a removal by port alone.
    let nonce = nonce();
    let mut router = Router::default();
    let mut forward: Option<Forward> = None;
    let mut pinholes: Vec<Pinhole> = Vec::new();
    loop {
        router.searched = false;
        let mut next = RETRY;
        forward = match forward.take() {
            Some(mut f) => refresh(&mut f, port, &mut router).map(|renew| {
                next = next.min(renew);
                f
            }),
            None => open(port, nonce, &mut router).map(|(f, renew)| {
                next = next.min(renew);
                f
            }),
        };
        if v6 {
            if pinholes.is_empty() {
                pinholes = open_pinholes(port, nonce, &mut router);
            }
            pinholes.retain(|p| match renew_pinhole(p, port) {
                Some(renew) => {
                    next = next.min(renew);
                    true
                }
                None => false,
            });
        }
        if !matches!(stop.recv_timeout(next), Err(RecvTimeoutError::Timeout)) {
            break;
        }
    }
    if let Some(f) = &forward {
        close(f, port, &router);
    }
    for p in &pinholes {
        close_pinhole(p, port);
    }
}

/// Forwards the port with whichever protocol the gateway answers; returns when to renew.
fn open(port: u16, nonce: [u8; 12], router: &mut Router) -> Option<(Forward, Duration)> {
    let gateway =
        gateway::default_gateway().map(|ip| SocketAddr::new(IpAddr::V4(ip), natpmp::PORT));
    if let Some(gateway) = gateway
        && let Some(client) = local_ip(gateway)
    {
        match pcp_map(gateway, client, nonce, port, port) {
            Ok((external, address, renew)) => {
                log::info!("port {port} forwarded by PCP, reachable at {address}:{external}");
                let forward = Forward::Pcp {
                    gateway,
                    client,
                    nonce,
                    external,
                };
                return Some((forward, renew));
            }
            Err(e) if pcp::is_natpmp_only(&e) => {
                let mut forward = Forward::NatPmp {
                    gateway,
                    external: port,
                };
                if let Some(renew) = refresh(&mut forward, port, router) {
                    let ip = natpmp::external_ip(gateway)
                        .map_or_else(|_| "?".into(), |ip| ip.to_string());
                    log::info!("port {port} forwarded by NAT-PMP, reachable at {ip}:{port}");
                    return Some((forward, renew));
                }
            }
            Err(e) => log::debug!("PCP did not forward port {port}: {e}"),
        }
    }
    let gateway = router.upnp()?;
    let ip = gateway
        .external_ip()
        .map_or_else(|_| "?".into(), |ip| ip.to_string());
    let mut forward = Forward::Upnp;
    let renew = refresh(&mut forward, port, router)?;
    log::info!("port {port} forwarded by UPnP, reachable at {ip}:{port}");
    Some((forward, renew))
}

/// Forwards TCP and UDP again; returns when to renew, or `None` when the gateway refused.
fn refresh(forward: &mut Forward, port: u16, router: &mut Router) -> Option<Duration> {
    match forward {
        Forward::Pcp {
            gateway,
            client,
            nonce,
            external,
        } => {
            let (given, _, renew) = pcp_map(*gateway, *client, *nonce, port, *external)
                .inspect_err(|e| log::debug!("PCP did not forward port {port}: {e}"))
                .ok()?;
            *external = given;
            Some(renew)
        }
        Forward::NatPmp { gateway, external } => {
            let mut granted = LEASE;
            for protocol in PROTOCOLS {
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
        Forward::Upnp => {
            let gateway = router.upnp()?;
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

fn close(forward: &Forward, port: u16, router: &Router) {
    match forward {
        Forward::Pcp {
            gateway,
            client,
            nonce,
            ..
        } => {
            for protocol in PROTOCOLS {
                pcp::unmap(*gateway, *client, *nonce, protocol, port);
            }
        }
        Forward::NatPmp { gateway, .. } => {
            for protocol in PROTOCOLS {
                natpmp::unmap(*gateway, protocol, port);
            }
        }
        Forward::Upnp => {
            if let Some(gateway) = &router.upnp {
                for protocol in ["TCP", "UDP"] {
                    gateway.remove(protocol, port);
                }
            }
        }
    }
}

/// Lets peers through the router's IPv6 firewall to each of our global addresses, by
/// PCP to the IPv6 router, else UPnP.
fn open_pinholes(port: u16, nonce: [u8; 12], router: &mut Router) -> Vec<Pinhole> {
    let addrs: Vec<Ipv6Addr> = global_v6().into_iter().take(PINHOLES).collect();
    let mut out = Vec::new();
    let Some(v6_router) = gateway::default_gateway_v6(natpmp::PORT).filter(|_| !addrs.is_empty())
    else {
        return out;
    };
    let gateway = SocketAddr::V6(v6_router);
    for &client in &addrs {
        match pcp_map(gateway, IpAddr::V6(client), nonce, port, port) {
            Ok(_) => {
                log::info!("port {port} let through the IPv6 firewall to {client} by PCP");
                out.push(Pinhole::Pcp {
                    gateway,
                    client,
                    nonce,
                });
            }
            Err(e) => {
                log::debug!("PCP opened no pinhole to {client}: {e}");
                break;
            }
        }
    }
    if !out.is_empty() {
        return out;
    }
    let Some(upnp) = router.upnp() else {
        return out;
    };
    for client in addrs {
        let Some(firewall) = upnp.firewall(client, v6_router) else {
            return out;
        };
        let ids: io::Result<Vec<String>> = [6, 17]
            .into_iter()
            .map(|protocol| firewall.add(client, port, protocol, LEASE))
            .collect();
        match ids {
            Ok(ids) => {
                log::info!("port {port} let through the IPv6 firewall to {client} by UPnP");
                out.push(Pinhole::Upnp { firewall, ids });
            }
            Err(e) => log::debug!("UPnP opened no pinhole to {client}: {e}"),
        }
    }
    out
}

/// Returns when to renew it again, or `None` when the router refused.
fn renew_pinhole(pinhole: &Pinhole, port: u16) -> Option<Duration> {
    match pinhole {
        Pinhole::Pcp {
            gateway,
            client,
            nonce,
        } => pcp_map(*gateway, IpAddr::V6(*client), *nonce, port, port)
            .inspect_err(|e| log::debug!("PCP did not renew the pinhole to {client}: {e}"))
            .ok()
            .map(|(_, _, renew)| renew),
        Pinhole::Upnp { firewall, ids } => ids
            .iter()
            .all(|id| firewall.renew(id, LEASE).is_ok())
            .then_some(LEASE / 2),
    }
}

fn close_pinhole(pinhole: &Pinhole, port: u16) {
    match pinhole {
        Pinhole::Pcp {
            gateway,
            client,
            nonce,
        } => {
            for protocol in PROTOCOLS {
                pcp::unmap(*gateway, IpAddr::V6(*client), *nonce, protocol, port);
            }
        }
        Pinhole::Upnp { firewall, ids } => {
            for id in ids {
                firewall.close(id);
            }
        }
    }
}

/// Maps TCP and UDP with PCP: the external port and address, and when to renew.
fn pcp_map(
    gateway: SocketAddr,
    client: IpAddr,
    nonce: [u8; 12],
    port: u16,
    external: u16,
) -> io::Result<(u16, IpAddr, Duration)> {
    let mut granted = None;
    let mut lifetime = LEASE;
    for protocol in PROTOCOLS {
        let g = pcp::map(gateway, client, nonce, protocol, port, external, LEASE)?;
        lifetime = lifetime.min(g.lifetime);
        granted.get_or_insert((g.port, g.address));
    }
    let (port, address) = granted.expect("two protocols mapped");
    Ok((port, address, lifetime / 2))
}

/// The nonce a PCP mapping is renewed and removed with. It needn't be secret, only
/// unlikely for another client on the network to guess.
fn nonce() -> [u8; 12] {
    use std::hash::{BuildHasher, Hasher};
    let mut out = [0u8; 12];
    for part in out.chunks_mut(8) {
        let mut h = std::collections::hash_map::RandomState::new().build_hasher();
        h.write_u128(
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .map_or(0, |d| d.as_nanos()),
        );
        part.copy_from_slice(&h.finish().to_le_bytes()[..part.len()]);
    }
    out
}

/// Our address on the network that leads to `to`.
fn local_ip(to: SocketAddr) -> Option<IpAddr> {
    let socket = UdpSocket::bind("0.0.0.0:0").ok()?;
    socket.connect(to).ok()?;
    Some(socket.local_addr().ok()?.ip())
}
