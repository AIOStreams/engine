use std::fmt;
use std::net::{IpAddr, Ipv4Addr};

/// Addresses no peer is taken from, read from a P2P (`name:first-last`), DAT
/// (`first - last , level , name`) or CIDR list.
#[derive(Default)]
pub struct Blocklist {
    v4: Vec<(u32, u32)>,
    v6: Vec<(u128, u128)>,
}

impl Blocklist {
    /// Lines it can't read are skipped; `#` and `//` start comments.
    pub fn parse(text: &str) -> Blocklist {
        let mut v4 = Vec::new();
        let mut v6 = Vec::new();
        for line in text.lines().map(str::trim) {
            if line.is_empty() || line.starts_with('#') || line.starts_with("//") {
                continue;
            }
            match range(line) {
                Some((IpAddr::V4(a), IpAddr::V4(b))) => v4.push((u32::from(a), u32::from(b))),
                Some((IpAddr::V6(a), IpAddr::V6(b))) => v6.push((u128::from(a), u128::from(b))),
                _ => {}
            }
        }
        Blocklist {
            v4: merged(v4),
            v6: merged(v6),
        }
    }

    /// Ranges after overlapping ones are merged.
    pub fn len(&self) -> usize {
        self.v4.len() + self.v6.len()
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    pub fn contains(&self, ip: IpAddr) -> bool {
        match ip {
            IpAddr::V4(a) => within(&self.v4, u32::from(a)),
            IpAddr::V6(a) => match a.to_ipv4_mapped() {
                Some(a) => within(&self.v4, u32::from(a)),
                None => within(&self.v6, u128::from(a)),
            },
        }
    }
}

impl fmt::Debug for Blocklist {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "Blocklist({} ranges)", self.len())
    }
}

fn range(line: &str) -> Option<(IpAddr, IpAddr)> {
    if let Some((span, rest)) = line.split_once(',') {
        // eMule's levels above 127 allow the range.
        let level = rest.split(',').next()?.trim().parse::<u32>().ok()?;
        return (level <= 127).then(|| span_of(span)).flatten();
    }
    if let Some((ip, bits)) = line.split_once('/') {
        return cidr(address(ip)?, bits.trim().parse().ok()?);
    }
    // A P2P line's name may hold anything, but its range starts after the last colon.
    let span = match line.rsplit_once(':') {
        Some((_, span)) if span.contains('-') && !span.contains("::") => span,
        _ => line,
    };
    span_of(span)
}

fn span_of(span: &str) -> Option<(IpAddr, IpAddr)> {
    match span.split_once('-') {
        Some((a, b)) => Some((address(a)?, address(b)?)),
        None => address(span).map(|a| (a, a)),
    }
}

/// DAT lists pad octets with zeros, which `Ipv4Addr`'s parser refuses.
fn address(text: &str) -> Option<IpAddr> {
    let text = text.trim();
    if text.contains(':') {
        return text.parse().ok();
    }
    let mut octets = [0u8; 4];
    let mut parts = text.split('.');
    for octet in &mut octets {
        *octet = parts.next()?.parse().ok()?;
    }
    parts
        .next()
        .is_none()
        .then_some(IpAddr::V4(Ipv4Addr::from(octets)))
}

fn cidr(ip: IpAddr, bits: u32) -> Option<(IpAddr, IpAddr)> {
    match ip {
        IpAddr::V4(a) if bits <= 32 => {
            let mask = u32::MAX.checked_shl(32 - bits).unwrap_or(0);
            let first = u32::from(a) & mask;
            Some((IpAddr::V4(first.into()), IpAddr::V4((first | !mask).into())))
        }
        IpAddr::V6(a) if bits <= 128 => {
            let mask = u128::MAX.checked_shl(128 - bits).unwrap_or(0);
            let first = u128::from(a) & mask;
            Some((IpAddr::V6(first.into()), IpAddr::V6((first | !mask).into())))
        }
        _ => None,
    }
}

fn merged<T: Ord + Copy + Successor>(mut ranges: Vec<(T, T)>) -> Vec<(T, T)> {
    ranges.retain(|(a, b)| a <= b);
    ranges.sort_unstable();
    let mut out: Vec<(T, T)> = Vec::with_capacity(ranges.len());
    for (a, b) in ranges {
        match out.last_mut() {
            Some(last) if a <= last.1.next() => last.1 = last.1.max(b),
            _ => out.push((a, b)),
        }
    }
    out
}

fn within<T: Ord + Copy>(ranges: &[(T, T)], x: T) -> bool {
    let after = ranges.partition_point(|r| r.0 <= x);
    after > 0 && ranges[after - 1].1 >= x
}

trait Successor {
    fn next(self) -> Self;
}

impl Successor for u32 {
    fn next(self) -> u32 {
        self.saturating_add(1)
    }
}

impl Successor for u128 {
    fn next(self) -> u128 {
        self.saturating_add(1)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn reads_each_format() {
        let list = Blocklist::parse(
            "# comment\n\
             Some Org: Inc:1.2.3.0-1.2.3.255\n\
             005.006.007.000 - 005.006.007.255 , 000 , dat\n\
             009.000.000.000 - 009.255.255.255 , 200 , allowed\n\
             10.0.0.0/8\n\
             10.255.255.255/32\n\
             2001:db8::/32\n\
             garbage line\n",
        );
        let ip = |s: &str| s.parse::<IpAddr>().unwrap();
        assert_eq!(list.len(), 4);
        assert!(list.contains(ip("1.2.3.200")) && !list.contains(ip("1.2.4.0")));
        assert!(list.contains(ip("5.6.7.8")) && !list.contains(ip("9.1.1.1")));
        assert!(list.contains(ip("10.20.30.40")) && list.contains(ip("::ffff:10.0.0.1")));
        assert!(list.contains(ip("2001:db8::1")) && !list.contains(ip("2001:db9::1")));
    }
}
