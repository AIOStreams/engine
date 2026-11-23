//! BEP 11 peer exchange.

use crate::Error;
use crate::bencode;
use std::net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr};

pub(crate) const FLAG_SEED: u8 = 0x02;
pub(crate) const FLAG_UTP: u8 = 0x04;
pub(crate) const FLAG_HOLEPUNCH: u8 = 0x08;

/// The peers a PEX message adds, with their flags.
pub(crate) fn added(payload: &[u8]) -> Result<Vec<(SocketAddr, u8)>, Error> {
    let value = bencode::decode(payload)?;
    let d = value
        .as_dict()
        .ok_or(Error::Protocol("PEX message is not a dictionary"))?;
    let mut out = Vec::new();
    for (key, flags_key, width) in [("added", "added.f", 6), ("added6", "added6.f", 18)] {
        let Some(addrs) = d.bytes(key) else { continue };
        let flags = d.bytes(flags_key).unwrap_or_default();
        for (i, entry) in addrs.chunks_exact(width).enumerate() {
            if let Some(addr) = compact(entry) {
                out.push((addr, flags.get(i).copied().unwrap_or(0)));
            }
        }
    }
    Ok(out)
}

/// A compact peer: 4 or 16 address bytes then a big-endian port. Port 0 is no peer.
pub(crate) fn compact(b: &[u8]) -> Option<SocketAddr> {
    let (ip, port) = match b.len() {
        6 => (
            IpAddr::V4(Ipv4Addr::from(<[u8; 4]>::try_from(&b[..4]).ok()?)),
            &b[4..],
        ),
        18 => (
            IpAddr::V6(Ipv6Addr::from(<[u8; 16]>::try_from(&b[..16]).ok()?)),
            &b[16..],
        ),
        _ => return None,
    };
    let port = u16::from_be_bytes([port[0], port[1]]);
    (port != 0 && !ip.is_unspecified()).then_some(SocketAddr::new(ip, port))
}

/// `added` with each peer's flags.
pub(crate) fn message(added: &[(SocketAddr, u8)], dropped: &[SocketAddr]) -> Vec<u8> {
    let pack = |addrs: &mut dyn Iterator<Item = &SocketAddr>, v6: bool| {
        let mut out = Vec::new();
        for a in addrs.filter(|a| a.is_ipv6() == v6) {
            write_compact(&mut out, a);
        }
        out
    };
    let added4 = pack(&mut added.iter().map(|a| &a.0), false);
    let added6 = pack(&mut added.iter().map(|a| &a.0), true);
    let flags = |v6: bool| -> Vec<u8> {
        added
            .iter()
            .filter(|a| a.0.is_ipv6() == v6)
            .map(|a| a.1)
            .collect()
    };
    let mut out = Vec::new();
    bencode::write_dict(&mut out, |d| {
        d.bytes("added", &added4)
            .bytes("added.f", &flags(false))
            .bytes("added6", &added6)
            .bytes("added6.f", &flags(true))
            .bytes("dropped", &pack(&mut dropped.iter(), false))
            .bytes("dropped6", &pack(&mut dropped.iter(), true));
    });
    out
}

pub(crate) fn write_compact(out: &mut Vec<u8>, addr: &SocketAddr) {
    match addr.ip() {
        IpAddr::V4(ip) => out.extend_from_slice(&ip.octets()),
        IpAddr::V6(ip) => out.extend_from_slice(&ip.octets()),
    }
    out.extend_from_slice(&addr.port().to_be_bytes());
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn reads_both_families_and_flags() {
        let mut v4 = Vec::new();
        write_compact(&mut v4, &"1.2.3.4:6881".parse().unwrap());
        write_compact(&mut v4, &"5.6.7.8:0".parse().unwrap());
        let mut v6 = Vec::new();
        write_compact(&mut v6, &"[2001:db8::1]:51413".parse().unwrap());
        let mut msg = Vec::new();
        bencode::write_dict(&mut msg, |d| {
            d.bytes("added", &v4)
                .bytes("added.f", &[FLAG_SEED, 0])
                .bytes("added6", &v6);
        });
        let peers = added(&msg).unwrap();
        assert_eq!(
            peers,
            vec![
                ("1.2.3.4:6881".parse().unwrap(), FLAG_SEED),
                ("[2001:db8::1]:51413".parse().unwrap(), 0)
            ]
        );
    }
}
