use super::InfoHash;
use crate::Error;
use crate::url::{percent_decode, percent_encode};
use std::fmt;
use std::net::SocketAddr;
use std::str::FromStr;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Magnet {
    pub info_hash: InfoHash,
    pub name: Option<String>,
    pub trackers: Vec<String>,
    pub peers: Vec<SocketAddr>,
    /// BEP 19 `ws`: addresses serving the files over HTTP.
    pub web_seeds: Vec<String>,
    /// BEP 53 `so`: the file indices to download.
    pub select_only: Vec<usize>,
}

impl FromStr for Magnet {
    type Err = Error;

    fn from_str(s: &str) -> Result<Magnet, Error> {
        let query = s
            .strip_prefix("magnet:?")
            .ok_or(Error::Magnet("not a magnet link"))?;
        let mut info_hash = None;
        let mut magnet = Magnet {
            info_hash: InfoHash::new([0; 20]),
            name: None,
            trackers: Vec::new(),
            peers: Vec::new(),
            web_seeds: Vec::new(),
            select_only: Vec::new(),
        };
        for pair in query.split('&') {
            let (key, value) = pair.split_once('=').unwrap_or((pair, ""));
            let key = key
                .split_once('.')
                .filter(|(_, n)| n.bytes().all(|c| c.is_ascii_digit()))
                .map_or(key, |k| k.0);
            match key {
                "xt" => {
                    let value = String::from_utf8_lossy(&percent_decode(value, false)).into_owned();
                    if let Some(hash) = value.strip_prefix("urn:btih:") {
                        info_hash = Some(hash.parse().map_err(|_| Error::Magnet("bad info hash"))?);
                    }
                }
                "dn" => {
                    magnet.name =
                        Some(String::from_utf8_lossy(&percent_decode(value, true)).into_owned())
                }
                "tr" => {
                    let url = String::from_utf8_lossy(&percent_decode(value, false)).into_owned();
                    if !url.is_empty() && !magnet.trackers.contains(&url) {
                        magnet.trackers.push(url);
                    }
                }
                "x.pe" => {
                    let addr = String::from_utf8_lossy(&percent_decode(value, false)).into_owned();
                    if let Ok(addr) = addr.parse() {
                        magnet.peers.push(addr);
                    }
                }
                "ws" => {
                    let url = String::from_utf8_lossy(&percent_decode(value, false)).into_owned();
                    if url.starts_with("http") && !magnet.web_seeds.contains(&url) {
                        magnet.web_seeds.push(url);
                    }
                }
                "so" => magnet.select_only = parse_ranges(value),
                _ => {}
            }
        }
        magnet.info_hash = info_hash.ok_or(Error::Magnet("no btih info hash"))?;
        Ok(magnet)
    }
}

/// `0,2,4-6` as indices.
fn parse_ranges(s: &str) -> Vec<usize> {
    let mut out = Vec::new();
    for part in s.split(',') {
        match part.split_once('-') {
            Some((a, b)) => {
                if let (Ok(a), Ok(b)) = (a.parse::<usize>(), b.parse::<usize>())
                    && a <= b
                    && b - a < 100_000
                {
                    out.extend(a..=b);
                }
            }
            None => out.extend(part.parse::<usize>().ok()),
        }
    }
    out
}

impl fmt::Display for Magnet {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "magnet:?xt=urn:btih:{}", self.info_hash)?;
        if let Some(name) = &self.name {
            write!(f, "&dn={}", percent_encode(name.as_bytes()))?;
        }
        for url in &self.trackers {
            write!(f, "&tr={}", percent_encode(url.as_bytes()))?;
        }
        for peer in &self.peers {
            write!(f, "&x.pe={}", percent_encode(peer.to_string().as_bytes()))?;
        }
        for url in &self.web_seeds {
            write!(f, "&ws={}", percent_encode(url.as_bytes()))?;
        }
        if !self.select_only.is_empty() {
            let list: Vec<String> = self.select_only.iter().map(usize::to_string).collect();
            write!(f, "&so={}", list.join(","))?;
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_a_full_link() {
        let m: Magnet = "magnet:?xt=urn:btih:5b1e0d988fc7a0c9e99bd852071681a59974b39f&dn=Some+Name&tr=udp%3A%2F%2Ft.example%3A80&tr.1=http%3A%2F%2Fx%2Fa&tr=udp%3A%2F%2Ft.example%3A80&x.pe=1.2.3.4%3A5&ws=http%3A%2F%2Fw%2Ff&so=0,2,4-6"
            .parse()
            .unwrap();
        assert_eq!(
            m.info_hash.to_hex(),
            "5b1e0d988fc7a0c9e99bd852071681a59974b39f"
        );
        assert_eq!(m.name.as_deref(), Some("Some Name"));
        assert_eq!(m.trackers, ["udp://t.example:80", "http://x/a"]);
        assert_eq!(m.peers, ["1.2.3.4:5".parse().unwrap()]);
        assert_eq!(m.web_seeds, ["http://w/f"]);
        assert_eq!(m.select_only, [0, 2, 4, 5, 6]);
        let again: Magnet = m.to_string().parse().unwrap();
        assert_eq!(again, m);
    }

    #[test]
    fn needs_a_btih() {
        assert!("magnet:?dn=x".parse::<Magnet>().is_err());
        assert!("magnet:?xt=urn:btmh:1220abcd".parse::<Magnet>().is_err());
        assert!("http://x".parse::<Magnet>().is_err());
    }
}
