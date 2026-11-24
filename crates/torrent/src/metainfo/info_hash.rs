use crate::Error;
use crate::url::hex;
use std::fmt;
use std::str::FromStr;

/// The SHA-1 of the bencoded info dictionary, or for a pure v2 torrent its SHA-256 cut to
/// 20 bytes, as the wire, trackers and the DHT use it.
#[derive(Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct InfoHash([u8; 20]);

impl InfoHash {
    pub const fn new(bytes: [u8; 20]) -> InfoHash {
        InfoHash(bytes)
    }

    pub fn as_bytes(&self) -> &[u8; 20] {
        &self.0
    }

    /// 40 hex digits, or 64 for a v2 hash.
    pub fn from_hex(s: &str) -> Option<InfoHash> {
        let b = s.as_bytes();
        if b.len() != 40 && b.len() != 64 {
            return None;
        }
        let mut out = [0u8; 32];
        for (i, [high, low]) in b.as_chunks().0.iter().enumerate() {
            out[i] = hex(*high)? << 4 | hex(*low)?;
        }
        Some(InfoHash(out[..20].try_into().unwrap()))
    }

    /// The 32-character form some magnet links use.
    pub fn from_base32(s: &str) -> Option<InfoHash> {
        let b = s.as_bytes();
        if b.len() != 32 {
            return None;
        }
        let mut out = [0u8; 20];
        let (mut acc, mut bits, mut n) = (0u64, 0, 0);
        for &c in b {
            let v = match c {
                b'A'..=b'Z' => c - b'A',
                b'a'..=b'z' => c - b'a',
                b'2'..=b'7' => c - b'2' + 26,
                _ => return None,
            };
            acc = acc << 5 | v as u64;
            bits += 5;
            if bits >= 8 {
                bits -= 8;
                out[n] = (acc >> bits) as u8;
                n += 1;
            }
        }
        Some(InfoHash(out))
    }

    pub fn to_hex(&self) -> String {
        self.0.iter().map(|b| format!("{b:02x}")).collect()
    }
}

impl FromStr for InfoHash {
    type Err = Error;

    fn from_str(s: &str) -> Result<InfoHash, Error> {
        InfoHash::from_hex(s)
            .or_else(|| InfoHash::from_base32(s))
            .ok_or(Error::Source("not an info hash"))
    }
}

impl fmt::Display for InfoHash {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.to_hex())
    }
}

impl fmt::Debug for InfoHash {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "InfoHash({})", self.to_hex())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_hex_and_base32() {
        let hex = "5b1e0d988fc7a0c9e99bd852071681a59974b39f";
        let h: InfoHash = hex.parse().unwrap();
        assert_eq!(h.to_hex(), hex);
        let upper: InfoHash = hex.to_uppercase().parse().unwrap();
        assert_eq!(upper, h);
        let b32: InfoHash = "LMPA3GEPY6QMT2M33BJAOFUBUWMXJM47".parse().unwrap();
        assert_eq!(b32, h);
        assert!("5b1e0d".parse::<InfoHash>().is_err());
        assert!(
            "5b1e0d988fc7a0c9e99bd852071681a59974b39g"
                .parse::<InfoHash>()
                .is_err()
        );
    }
}
