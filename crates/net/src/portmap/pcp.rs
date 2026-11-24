//! PCP (RFC 6887): NAT-PMP's successor, on the same port. A MAP request forwards a port
//! through a NAT, or opens a pinhole in an IPv6 firewall, for a lifetime.

use super::natpmp::Protocol;
use std::io::{self, ErrorKind};
use std::net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr, UdpSocket};
use std::time::Duration;

const VERSION: u8 = 2;
const MAP: u8 = 1;
const ANSWER: u8 = 0x80;
const LEN: usize = 60;
const FIRST_WAIT: Duration = Duration::from_millis(250);
const TRIES: u32 = 4;

/// A mapping the gateway made: the external port and address, and how long it lasts.
#[derive(Debug, PartialEq, Eq)]
pub(super) struct Granted {
    pub port: u16,
    pub address: IpAddr,
    pub lifetime: Duration,
}

/// A gateway that answers in NAT-PMP, which PCP clients fall back to.
pub(super) fn is_natpmp_only(e: &io::Error) -> bool {
    e.kind() == ErrorKind::Unsupported
}

/// Asks `gateway` to forward its `external` port (or open a pinhole, for an IPv6 `client`)
/// to `client`'s `port`. The same `nonce` renews or, with no lifetime, removes it.
pub(super) fn map(
    gateway: SocketAddr,
    client: IpAddr,
    nonce: [u8; 12],
    protocol: Protocol,
    port: u16,
    external: u16,
    lifetime: Duration,
) -> io::Result<Granted> {
    let request = request(client, nonce, protocol, port, external, lifetime);
    // From the client's own address, which the gateway checks a request against.
    let socket = UdpSocket::bind(SocketAddr::new(client, 0))?;
    socket.connect(gateway)?;
    let mut wait = FIRST_WAIT;
    let mut buf = [0u8; 1100];
    for _ in 0..TRIES {
        socket.send(&request)?;
        socket.set_read_timeout(Some(wait))?;
        match socket.recv(&mut buf) {
            Ok(n) if n >= 4 && buf[0] == 0 => {
                return Err(io::Error::new(
                    ErrorKind::Unsupported,
                    "the gateway speaks NAT-PMP",
                ));
            }
            Ok(n)
                if n >= LEN
                    && buf[0] == VERSION
                    && buf[1] == ANSWER | MAP
                    && buf[24..36] == nonce =>
            {
                return answer(&buf[..n]);
            }
            Ok(_) => {}
            Err(e) if matches!(e.kind(), ErrorKind::WouldBlock | ErrorKind::TimedOut) => {}
            Err(e) => return Err(e),
        }
        wait *= 2;
    }
    Err(io::Error::new(ErrorKind::TimedOut, "no PCP answer"))
}

/// Removes a mapping, sending once without waiting.
pub(super) fn unmap(
    gateway: SocketAddr,
    client: IpAddr,
    nonce: [u8; 12],
    protocol: Protocol,
    port: u16,
) {
    if let Ok(socket) = UdpSocket::bind(SocketAddr::new(client, 0)) {
        let request = request(client, nonce, protocol, port, 0, Duration::ZERO);
        let _ = socket.send_to(&request, gateway);
    }
}

fn request(
    client: IpAddr,
    nonce: [u8; 12],
    protocol: Protocol,
    port: u16,
    external: u16,
    lifetime: Duration,
) -> Vec<u8> {
    let mut out = vec![VERSION, MAP, 0, 0];
    out.extend_from_slice(&(lifetime.as_secs() as u32).to_be_bytes());
    out.extend_from_slice(&as_v6(client).octets());
    out.extend_from_slice(&nonce);
    out.push(match protocol {
        Protocol::Tcp => 6,
        Protocol::Udp => 17,
    });
    out.extend_from_slice(&[0; 3]);
    out.extend_from_slice(&port.to_be_bytes());
    out.extend_from_slice(&external.to_be_bytes());
    let any = match client {
        IpAddr::V4(_) => Ipv4Addr::UNSPECIFIED.to_ipv6_mapped(),
        IpAddr::V6(_) => Ipv6Addr::UNSPECIFIED,
    };
    out.extend_from_slice(&any.octets());
    out
}

fn answer(b: &[u8]) -> io::Result<Granted> {
    if b[3] != 0 {
        return Err(io::Error::other(format!("PCP refused: code {}", b[3])));
    }
    let address = Ipv6Addr::from(<[u8; 16]>::try_from(&b[44..60]).unwrap());
    Ok(Granted {
        port: u16::from_be_bytes([b[42], b[43]]),
        address: address
            .to_ipv4_mapped()
            .map_or(IpAddr::V6(address), IpAddr::V4),
        lifetime: Duration::from_secs(u32::from_be_bytes(b[4..8].try_into().unwrap()) as u64),
    })
}

fn as_v6(ip: IpAddr) -> Ipv6Addr {
    match ip {
        IpAddr::V4(v4) => v4.to_ipv6_mapped(),
        IpAddr::V6(v6) => v6,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::thread;

    #[test]
    fn maps_and_falls_back_from_a_natpmp_gateway() {
        let gateway = UdpSocket::bind("127.0.0.1:0").unwrap();
        let addr = gateway.local_addr().unwrap();
        thread::spawn(move || {
            let mut buf = [0u8; 1100];
            let (n, from) = gateway.recv_from(&mut buf).unwrap();
            let mut answer = buf[..n].to_vec();
            answer[1] |= ANSWER;
            answer[4..8].copy_from_slice(&600u32.to_be_bytes());
            answer[42..44].copy_from_slice(&51413u16.to_be_bytes());
            answer[44..60]
                .copy_from_slice(&Ipv4Addr::new(203, 0, 113, 7).to_ipv6_mapped().octets());
            gateway.send_to(&answer, from).unwrap();
            let (_, from) = gateway.recv_from(&mut buf).unwrap();
            gateway.send_to(&[0, 129, 0, 1, 0, 0, 0, 0], from).unwrap();
        });
        let client = IpAddr::V4(Ipv4Addr::LOCALHOST);
        let granted = map(
            addr,
            client,
            [7; 12],
            Protocol::Tcp,
            6881,
            6881,
            Duration::from_secs(3600),
        );
        assert_eq!(
            granted.unwrap(),
            Granted {
                port: 51413,
                address: IpAddr::V4(Ipv4Addr::new(203, 0, 113, 7)),
                lifetime: Duration::from_secs(600),
            }
        );
        let again = map(
            addr,
            client,
            [8; 12],
            Protocol::Udp,
            6881,
            6881,
            Duration::from_secs(3600),
        );
        assert!(is_natpmp_only(&again.unwrap_err()));
    }
}
