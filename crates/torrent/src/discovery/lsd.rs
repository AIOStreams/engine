//! BEP 14 local service discovery: torrents announced to the local network by multicast.

use crate::InfoHash;
use std::net::{Ipv4Addr, SocketAddr, SocketAddrV4};

pub const GROUP: SocketAddr =
    SocketAddr::V4(SocketAddrV4::new(Ipv4Addr::new(239, 192, 152, 143), 6771));

/// Torrents in one announce, so it fits a datagram.
pub(crate) const HASHES: usize = 20;

pub(crate) fn announce(port: u16, hashes: &[InfoHash], cookie: &str) -> Vec<u8> {
    let mut out = format!("BT-SEARCH * HTTP/1.1\r\nHost: {GROUP}\r\nPort: {port}\r\n");
    for hash in hashes {
        out.push_str(&format!("Infohash: {hash}\r\n"));
    }
    out.push_str(&format!("cookie: {cookie}\r\n\r\n\r\n"));
    out.into_bytes()
}

/// The port and torrents an announce names, and its cookie.
pub(crate) fn parse(data: &[u8]) -> Option<(u16, Vec<InfoHash>, Option<&str>)> {
    let text = std::str::from_utf8(data).ok()?;
    let mut lines = text.split("\r\n");
    if lines.next()? != "BT-SEARCH * HTTP/1.1" {
        return None;
    }
    let (mut port, mut hashes, mut cookie) = (None, Vec::new(), None);
    for line in lines {
        let Some((key, value)) = line.split_once(':') else {
            continue;
        };
        let value = value.trim();
        match key.trim().to_ascii_lowercase().as_str() {
            "port" => port = value.parse().ok().filter(|p| *p != 0),
            "infohash" => hashes.extend(value.parse::<InfoHash>().ok()),
            "cookie" => cookie = Some(value),
            _ => {}
        }
    }
    Some((port?, hashes, cookie))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn reads_what_it_writes() {
        let hashes = [InfoHash::new([1; 20]), InfoHash::new([0xab; 20])];
        let msg = announce(6881, &hashes, "c00k1e");
        let (port, parsed, cookie) = parse(&msg).unwrap();
        assert_eq!(
            (port, parsed.as_slice(), cookie),
            (6881, &hashes[..], Some("c00k1e"))
        );
        assert!(parse(b"M-SEARCH * HTTP/1.1\r\n\r\n").is_none());
    }
}
