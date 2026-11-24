use std::fmt;
use std::net::{IpAddr, SocketAddr, ToSocketAddrs};
use std::time::Duration;

/// A tunnel's settings, as the `.conf` file a VPN provider gives out has them.
#[derive(Clone, PartialEq, Eq)]
pub struct Config {
    pub private_key: [u8; 32],
    /// The tunnel's own addresses, with their prefix lengths.
    pub addresses: Vec<(IpAddr, u8)>,
    /// Resolvers to ask through the tunnel.
    pub dns: Vec<IpAddr>,
    pub mtu: u16,
    pub peer: PeerConfig,
}

#[derive(Clone, PartialEq, Eq)]
pub struct PeerConfig {
    pub public_key: [u8; 32],
    pub preshared_key: Option<[u8; 32]>,
    /// As written: a name or an address, and the port.
    pub endpoint: String,
    pub keepalive: Option<Duration>,
}

/// What wg-quick uses when the file names none.
const DEFAULT_MTU: u16 = 1420;

impl Config {
    /// The `[Interface]` and first `[Peer]` sections of a `.conf` file.
    pub fn parse(text: &str) -> Result<Config, String> {
        let (mut section, mut key, mut peer_key) = ("", None, None);
        let (mut addresses, mut dns, mut mtu) = (Vec::new(), Vec::new(), DEFAULT_MTU);
        let (mut preshared, mut endpoint, mut keepalive) = (None, None, None);
        let mut peers = 0;
        for line in text.lines() {
            let line = line.split('#').next().unwrap_or("").trim();
            if line.is_empty() {
                continue;
            }
            if line.starts_with('[') {
                section = line;
                peers += usize::from(line.eq_ignore_ascii_case("[peer]"));
                continue;
            }
            let Some((name, value)) = line.split_once('=') else {
                return Err(format!("not a setting: {line}"));
            };
            let (name, value) = (name.trim().to_ascii_lowercase(), value.trim());
            let list = || value.split(',').map(str::trim).filter(|v| !v.is_empty());
            match (section.to_ascii_lowercase().as_str(), name.as_str()) {
                ("[interface]", "privatekey") => key = Some(parse_key(value)?),
                ("[interface]", "address") => {
                    for a in list() {
                        addresses.push(parse_cidr(a).ok_or(format!("bad address {a}"))?);
                    }
                }
                ("[interface]", "dns") => {
                    dns.extend(list().filter_map(|d| d.parse::<IpAddr>().ok()))
                }
                ("[interface]", "mtu") => mtu = value.parse().map_err(|_| "bad MTU")?,
                ("[peer]", _) if peers > 1 => {}
                ("[peer]", "publickey") => peer_key = Some(parse_key(value)?),
                ("[peer]", "presharedkey") => preshared = Some(parse_key(value)?),
                ("[peer]", "endpoint") => endpoint = Some(value.to_string()),
                ("[peer]", "persistentkeepalive") => {
                    let secs: u64 = value.parse().map_err(|_| "bad keepalive")?;
                    keepalive = (secs > 0).then(|| Duration::from_secs(secs));
                }
                _ => {}
            }
        }
        Ok(Config {
            private_key: key.ok_or("no private key")?,
            addresses,
            dns,
            mtu,
            peer: PeerConfig {
                public_key: peer_key.ok_or("no peer public key")?,
                preshared_key: preshared,
                endpoint: endpoint.ok_or("no peer endpoint")?,
                keepalive,
            },
        })
    }
}

impl PeerConfig {
    pub fn resolve(&self) -> std::io::Result<SocketAddr> {
        self.endpoint.to_socket_addrs()?.next().ok_or_else(|| {
            std::io::Error::new(std::io::ErrorKind::NotFound, "the endpoint did not resolve")
        })
    }
}

impl fmt::Debug for Config {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Config")
            .field("addresses", &self.addresses)
            .field("dns", &self.dns)
            .field("mtu", &self.mtu)
            .field("endpoint", &self.peer.endpoint)
            .finish_non_exhaustive()
    }
}

impl fmt::Debug for PeerConfig {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("PeerConfig")
            .field("endpoint", &self.endpoint)
            .field("keepalive", &self.keepalive)
            .finish_non_exhaustive()
    }
}

fn parse_cidr(s: &str) -> Option<(IpAddr, u8)> {
    let (ip, len) = s.split_once('/').unwrap_or((s, ""));
    let ip: IpAddr = ip.parse().ok()?;
    let max = if ip.is_ipv4() { 32 } else { 128 };
    let len = if len.is_empty() {
        max
    } else {
        len.parse().ok()?
    };
    (len <= max).then_some((ip, len))
}

/// A key as wg writes it: 32 bytes in base64.
pub fn parse_key(s: &str) -> Result<[u8; 32], String> {
    let digit = |c: u8| match c {
        b'A'..=b'Z' => Some(c - b'A'),
        b'a'..=b'z' => Some(c - b'a' + 26),
        b'0'..=b'9' => Some(c - b'0' + 52),
        b'+' => Some(62),
        b'/' => Some(63),
        _ => None,
    };
    let b = s.trim().as_bytes();
    if b.len() != 44 || b[43] != b'=' {
        return Err("a key is 44 characters of base64".into());
    }
    let mut out = [0u8; 32];
    let (mut acc, mut bits, mut n) = (0u32, 0, 0);
    for &c in &b[..43] {
        acc = acc << 6 | digit(c).ok_or("a key is base64")? as u32;
        bits += 6;
        if bits >= 8 {
            bits -= 8;
            if n < 32 {
                out[n] = (acc >> bits) as u8;
            }
            n += 1;
        }
    }
    Ok(out)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn reads_a_provider_file() {
        let text = "[Interface]\n# Key for x\nPrivateKey = yAnz5TF+lXXJte14tji3zlMNq+hd2rYUIgJBgB3fBmk=\nAddress = 10.2.0.2/32, fd00::2/128\nDNS = 10.2.0.1, search.example\n\n[Peer]\nPublicKey = xTIBA5rboUvnH4htodjb6e697QjLERt1NAB4mZqp8Dg=\nAllowedIPs = 0.0.0.0/0, ::/0\nEndpoint = vpn.example:51820\nPersistentKeepalive = 25\n";
        let c = Config::parse(text).unwrap();
        assert_eq!(c.private_key[0], 0xc8);
        assert_eq!(c.peer.public_key[31], 0x38);
        assert_eq!(
            c.addresses,
            [
                ("10.2.0.2".parse().unwrap(), 32),
                ("fd00::2".parse().unwrap(), 128)
            ]
        );
        assert_eq!(c.dns, ["10.2.0.1".parse::<IpAddr>().unwrap()]);
        assert_eq!(c.mtu, 1420);
        assert_eq!(c.peer.endpoint, "vpn.example:51820");
        assert_eq!(c.peer.keepalive, Some(Duration::from_secs(25)));
    }
}
