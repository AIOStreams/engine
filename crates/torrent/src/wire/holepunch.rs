//! BEP 55 hole punching: a peer connected to two others introduces them, and both
//! open uTP connections to each other at once, through their NATs.

use std::net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Holepunch {
    /// Asks the relay to introduce us to this peer.
    Rendezvous(SocketAddr),
    /// From the relay: open a connection to this peer now.
    Connect(SocketAddr),
    Error(SocketAddr, Refusal),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Refusal {
    NoSuchPeer = 1,
    NotConnected = 2,
    NoSupport = 3,
    NoSelf = 4,
}

impl Holepunch {
    pub fn parse(b: &[u8]) -> Option<Holepunch> {
        let (&kind, b) = b.split_first()?;
        let (&family, b) = b.split_first()?;
        let (ip, b): (IpAddr, &[u8]) = match family {
            0 => (
                Ipv4Addr::from(<[u8; 4]>::try_from(b.get(..4)?).ok()?).into(),
                &b[4..],
            ),
            1 => (
                Ipv6Addr::from(<[u8; 16]>::try_from(b.get(..16)?).ok()?).into(),
                &b[16..],
            ),
            _ => return None,
        };
        let port = u16::from_be_bytes(b.get(..2)?.try_into().ok()?);
        let addr = SocketAddr::new(ip, port);
        Some(match kind {
            0 => Holepunch::Rendezvous(addr),
            1 => Holepunch::Connect(addr),
            2 => {
                let code = u32::from_be_bytes(b.get(2..6)?.try_into().ok()?);
                let refusal = match code {
                    1 => Refusal::NoSuchPeer,
                    2 => Refusal::NotConnected,
                    3 => Refusal::NoSupport,
                    _ => Refusal::NoSelf,
                };
                Holepunch::Error(addr, refusal)
            }
            _ => return None,
        })
    }

    pub fn write(&self) -> Vec<u8> {
        let (kind, addr, code) = match *self {
            Holepunch::Rendezvous(a) => (0, a, 0),
            Holepunch::Connect(a) => (1, a, 0),
            Holepunch::Error(a, refusal) => (2, a, refusal as u32),
        };
        let mut out = vec![kind];
        match addr.ip() {
            IpAddr::V4(ip) => {
                out.push(0);
                out.extend_from_slice(&ip.octets());
            }
            IpAddr::V6(ip) => {
                out.push(1);
                out.extend_from_slice(&ip.octets());
            }
        }
        out.extend_from_slice(&addr.port().to_be_bytes());
        out.extend_from_slice(&code.to_be_bytes());
        out
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn round_trips() {
        let v4: SocketAddr = "203.0.113.7:6881".parse().unwrap();
        let v6: SocketAddr = "[2001:db8::7]:51413".parse().unwrap();
        for m in [
            Holepunch::Rendezvous(v4),
            Holepunch::Connect(v6),
            Holepunch::Error(v4, Refusal::NoSupport),
        ] {
            assert_eq!(Holepunch::parse(&m.write()), Some(m));
        }
        assert_eq!(Holepunch::Rendezvous(v4).write().len(), 12);
    }
}
