//! The default route, read from the kernel's routing table on Apple systems, which have no
//! `/proc/net/route`. `sysctl net.route.0.<family>.flags.gateway` lists every route that goes
//! through a gateway as routing messages: an `rt_msghdr`, then the socket addresses the message
//! names, each padded to four bytes. Reading them is plain byte work, so it is tested on any host;
//! only the `sysctl` call is Apple's.

use std::net::{Ipv4Addr, Ipv6Addr, SocketAddrV6};

// Darwin's `rt_msghdr`, checked against libc's on the systems that have it (below).
const HEADER: usize = 92;
const MSGLEN: usize = 0; // u16
const INDEX: usize = 4; // u16
const FLAGS: usize = 8; // i32
const ADDRS: usize = 12; // i32

// The order the addresses follow the header in, as `rtm_addrs` has them set.
const RTAX_DST: usize = 0;
const RTAX_GATEWAY: usize = 1;
const RTAX_NETMASK: usize = 2;
const RTAX_MAX: usize = 8;

/// A route tied to one interface (`I` in `netstat -rn`), which only that interface's sockets
/// use. The system's default route is the one without it.
const RTF_IFSCOPE: i32 = 0x0100_0000;

const AF_INET: u8 = 2;
const AF_INET6: u8 = 30;

/// A socket address starts with its length and family, and its address after the port (and for
/// IPv6, the flow label): bytes 4 to 8 of a `sockaddr_in`, 8 to 24 of a `sockaddr_in6`.
fn address_at(family: u8) -> (usize, usize) {
    match family {
        AF_INET => (4, 8),
        _ => (8, 24),
    }
}

/// Whether `sock`'s address is all zeros. The kernel cuts trailing zeros off a netmask, so what
/// isn't there counts as zero.
fn unspecified(sock: &[u8], family: u8) -> bool {
    let (from, to) = address_at(family);
    sock.get(from..to.min(sock.len()))
        .is_none_or(|a| a.iter().all(|&b| b == 0))
}

/// The socket addresses a message holds, by their `RTAX_` index. Each starts with its own
/// length and takes that rounded up to four bytes (the kernel's `ROUNDUP32`), zero length
/// included. What is cut short ends the list.
fn addresses(body: &[u8], named: i32) -> [Option<&[u8]>; RTAX_MAX] {
    let mut found = [None; RTAX_MAX];
    let mut at = 0;
    for (i, slot) in found.iter_mut().enumerate() {
        if named & (1 << i) == 0 {
            continue;
        }
        let Some(&length) = body.get(at) else { break };
        let length = usize::from(length);
        let Some(sock) = body.get(at..at + length) else {
            break;
        };
        *slot = Some(sock);
        at += length.max(1).next_multiple_of(4);
    }
    found
}

/// The gateway's socket address and the route's interface, of the first default route of `family`
/// in `table`.
fn default_route(table: &[u8], family: u8) -> Option<(&[u8], u16)> {
    let mut at = 0;
    while let Some(rest) = table.get(at..).filter(|r| r.len() >= HEADER) {
        let length = usize::from(u16::from_ne_bytes([rest[MSGLEN], rest[MSGLEN + 1]]));
        let Some(message) = rest.get(..length).filter(|_| length >= HEADER) else {
            break;
        };
        at += length;
        let int = |at: usize| i32::from_ne_bytes(message[at..at + 4].try_into().unwrap());
        if int(FLAGS) & RTF_IFSCOPE != 0 {
            continue;
        }
        let found = addresses(&message[HEADER..], int(ADDRS));
        let (Some(dst), Some(gateway)) = (found[RTAX_DST], found[RTAX_GATEWAY]) else {
            continue;
        };
        // A gateway that is a link (`default link#14`, as a tunnel's is) has no address to use.
        if dst.get(1) != Some(&family) || gateway.get(1) != Some(&family) {
            continue;
        }
        let default = unspecified(dst, family)
            && found[RTAX_NETMASK].is_none_or(|mask| unspecified(mask, family));
        if default {
            let index = u16::from_ne_bytes([message[INDEX], message[INDEX + 1]]);
            return Some((gateway, index));
        }
    }
    None
}

/// The IPv4 default route's next hop in a `NET_RT_FLAGS` table of `AF_INET`.
pub(super) fn v4(table: &[u8]) -> Option<Ipv4Addr> {
    let (gateway, _) = default_route(table, AF_INET)?;
    let hop: [u8; 4] = gateway.get(4..8)?.try_into().ok()?;
    let hop = Ipv4Addr::from(hop);
    (!hop.is_unspecified()).then_some(hop)
}

/// The IPv6 default route's next hop in a `NET_RT_FLAGS` table of `AF_INET6`, with its interface
/// for a link-local one. The kernel keeps that interface inside the address (bytes 2 and 3), the
/// way KAME did, or in `sin6_scope_id`; failing both, the route's own.
pub(super) fn v6(table: &[u8], port: u16) -> Option<SocketAddrV6> {
    let (gateway, index) = default_route(table, AF_INET6)?;
    let mut octets: [u8; 16] = gateway.get(8..24)?.try_into().ok()?;
    let mut scope = 0;
    if octets[0] == 0xfe && octets[1] & 0xc0 == 0x80 {
        let embedded = u32::from(u16::from_be_bytes([octets[2], octets[3]]));
        let given = gateway
            .get(24..28)
            .map_or(0, |s| u32::from_ne_bytes(s.try_into().unwrap()));
        octets[2] = 0;
        octets[3] = 0;
        scope = [given, embedded, u32::from(index)]
            .into_iter()
            .find(|&s| s != 0)
            .unwrap_or(0);
    }
    let hop = Ipv6Addr::from(octets);
    (!hop.is_unspecified()).then(|| SocketAddrV6::new(hop, port, 0, scope))
}

#[cfg(any(target_os = "macos", target_os = "ios", target_os = "tvos"))]
mod system {
    use super::*;

    /// Routes through a gateway (`route.h`; libc has it for macOS only).
    const RTF_GATEWAY: libc::c_int = 0x2;

    // A wrong constant would read the wrong bytes without failing, so it fails the build where
    // libc can say so. Its routing structs and constants are macOS's alone, but iOS and tvOS
    // share the kernel's headers with it, which is why the values here are the same.
    const _: () = {
        assert!(libc::AF_INET == AF_INET as libc::c_int);
        assert!(libc::AF_INET6 == AF_INET6 as libc::c_int);
    };
    #[cfg(target_os = "macos")]
    const _: () = {
        use std::mem::{offset_of, size_of};
        assert!(size_of::<libc::rt_msghdr>() == HEADER);
        assert!(offset_of!(libc::rt_msghdr, rtm_msglen) == MSGLEN);
        assert!(offset_of!(libc::rt_msghdr, rtm_index) == INDEX);
        assert!(offset_of!(libc::rt_msghdr, rtm_flags) == FLAGS);
        assert!(offset_of!(libc::rt_msghdr, rtm_addrs) == ADDRS);
        assert!(libc::RTAX_DST == RTAX_DST as libc::c_int);
        assert!(libc::RTAX_GATEWAY == RTAX_GATEWAY as libc::c_int);
        assert!(libc::RTAX_NETMASK == RTAX_NETMASK as libc::c_int);
        assert!(libc::RTAX_MAX == RTAX_MAX as libc::c_int);
        assert!(libc::RTF_GATEWAY == RTF_GATEWAY);
        assert!(libc::RTF_IFSCOPE == RTF_IFSCOPE);
    };

    /// The kernel's routes through a gateway for `family`, as routing messages.
    fn table(family: libc::c_int) -> Option<Vec<u8>> {
        let mut mib = [
            libc::CTL_NET,
            libc::PF_ROUTE,
            0,
            family,
            libc::NET_RT_FLAGS,
            RTF_GATEWAY,
        ];
        // The table can grow between asking its size and reading it, which fails with ENOMEM.
        for _ in 0..3 {
            let mut size: libc::size_t = 0;
            // SAFETY: a null buffer only asks for the size, written to `size`.
            let asked = unsafe {
                libc::sysctl(
                    mib.as_mut_ptr(),
                    mib.len() as libc::c_uint,
                    std::ptr::null_mut(),
                    &mut size,
                    std::ptr::null_mut(),
                    0,
                )
            };
            if asked != 0 {
                return None;
            }
            let mut table = vec![0u8; size + size / 4 + 4096];
            size = table.len();
            // SAFETY: `table` holds `size` bytes, which the call keeps within and sets to what
            // it wrote.
            let read = unsafe {
                libc::sysctl(
                    mib.as_mut_ptr(),
                    mib.len() as libc::c_uint,
                    table.as_mut_ptr().cast(),
                    &mut size,
                    std::ptr::null_mut(),
                    0,
                )
            };
            if read == 0 {
                table.truncate(size);
                return Some(table);
            }
            if std::io::Error::last_os_error().raw_os_error() != Some(libc::ENOMEM) {
                return None;
            }
        }
        None
    }

    pub(crate) fn default_gateway() -> Option<Ipv4Addr> {
        v4(&table(libc::AF_INET)?)
    }

    pub(crate) fn default_gateway_v6(port: u16) -> Option<SocketAddrV6> {
        v6(&table(libc::AF_INET6)?, port)
    }
}

#[cfg(any(target_os = "macos", target_os = "ios", target_os = "tvos"))]
pub(crate) use system::{default_gateway, default_gateway_v6};

#[cfg(test)]
mod tests {
    use super::*;

    /// A socket address as the kernel lays one out: length, family, then `body` from byte 2.
    fn sock(family: u8, length: usize, body: &[(usize, &[u8])]) -> Vec<u8> {
        let mut s = vec![0u8; length];
        s[0] = length as u8;
        s[1] = family;
        for &(at, bytes) in body {
            s[at..at + bytes.len()].copy_from_slice(bytes);
        }
        s
    }

    fn inet(a: [u8; 4]) -> Vec<u8> {
        sock(AF_INET, 16, &[(4, &a)])
    }

    fn inet6(a: Ipv6Addr, scope_id: u32) -> Vec<u8> {
        sock(
            AF_INET6,
            28,
            &[(8, &a.octets()), (24, &scope_id.to_ne_bytes())],
        )
    }

    /// A link-layer gateway (`link#14`): length 20, family AF_LINK (18).
    fn link() -> Vec<u8> {
        sock(18, 20, &[(2, &14u16.to_ne_bytes())])
    }

    /// What the kernel sends for a route with no netmask length: a lone zero length byte.
    fn empty() -> Vec<u8> {
        vec![0]
    }

    /// A routing message with the socket addresses given by `RTAX_` index, in that order.
    fn message(flags: i32, index: u16, socks: &[(usize, Vec<u8>)]) -> Vec<u8> {
        let mut named = 0i32;
        let mut body = Vec::new();
        for (rtax, s) in socks {
            named |= 1 << rtax;
            body.extend_from_slice(s);
            let padded = s.len().max(1).next_multiple_of(4);
            body.resize(body.len() + padded - s.len(), 0);
        }
        let mut m = vec![0u8; HEADER];
        m[MSGLEN..MSGLEN + 2].copy_from_slice(&((HEADER + body.len()) as u16).to_ne_bytes());
        m[INDEX..INDEX + 2].copy_from_slice(&index.to_ne_bytes());
        m[FLAGS..FLAGS + 4].copy_from_slice(&flags.to_ne_bytes());
        m[ADDRS..ADDRS + 4].copy_from_slice(&named.to_ne_bytes());
        m.extend(body);
        m
    }

    const UP_GATEWAY: i32 = 0x1 | 0x2;

    fn default_v4(via: [u8; 4], flags: i32, mask: Vec<u8>) -> Vec<u8> {
        message(
            flags,
            6,
            &[
                (RTAX_DST, inet([0; 4])),
                (RTAX_GATEWAY, inet(via)),
                (RTAX_NETMASK, mask),
            ],
        )
    }

    #[test]
    fn finds_the_ipv4_default_among_other_routes() {
        let other = message(
            UP_GATEWAY,
            6,
            &[
                (RTAX_DST, inet([10, 8, 0, 0])),
                (RTAX_GATEWAY, inet([10, 9, 9, 9])),
                (RTAX_NETMASK, sock(AF_INET, 8, &[(4, &[255, 255, 0])])),
            ],
        );
        let table = [other, default_v4([192, 168, 1, 1], UP_GATEWAY, empty())].concat();
        assert_eq!(v4(&table), Some(Ipv4Addr::new(192, 168, 1, 1)));
    }

    #[test]
    fn a_netmask_with_trailing_zeros_cut_off_is_still_zero() {
        for mask in [empty(), sock(AF_INET, 4, &[]), sock(AF_INET, 8, &[])] {
            let table = default_v4([192, 168, 1, 1], UP_GATEWAY, mask);
            assert_eq!(v4(&table), Some(Ipv4Addr::new(192, 168, 1, 1)));
        }
    }

    #[test]
    fn a_route_to_the_zero_network_with_a_mask_is_not_the_default() {
        let eight = sock(AF_INET, 8, &[(4, &[255])]);
        assert_eq!(v4(&default_v4([10, 0, 0, 1], UP_GATEWAY, eight)), None);
    }

    #[test]
    fn skips_interface_scoped_defaults_and_takes_the_unscoped_one() {
        let scoped = default_v4([172, 20, 0, 1], UP_GATEWAY | RTF_IFSCOPE, empty());
        let plain = default_v4([192, 168, 1, 1], UP_GATEWAY, empty());
        assert_eq!(
            v4(&[scoped.clone(), plain].concat()),
            Some(Ipv4Addr::new(192, 168, 1, 1))
        );
        assert_eq!(v4(&scoped), None);
    }

    #[test]
    fn skips_a_default_whose_gateway_is_a_link() {
        let tunnel = message(
            UP_GATEWAY,
            14,
            &[
                (RTAX_DST, inet([0; 4])),
                (RTAX_GATEWAY, link()),
                (RTAX_NETMASK, empty()),
            ],
        );
        let plain = default_v4([192, 168, 1, 1], UP_GATEWAY, empty());
        assert_eq!(
            v4(&[tunnel.clone(), plain].concat()),
            Some(Ipv4Addr::new(192, 168, 1, 1))
        );
        assert_eq!(v4(&tunnel), None);
    }

    #[test]
    fn an_unspecified_gateway_is_none() {
        assert_eq!(v4(&default_v4([0; 4], UP_GATEWAY, empty())), None);
    }

    fn default_v6(via: Ipv6Addr, scope_id: u32, index: u16) -> Vec<u8> {
        message(
            UP_GATEWAY,
            index,
            &[
                (RTAX_DST, inet6(Ipv6Addr::UNSPECIFIED, 0)),
                (RTAX_GATEWAY, inet6(via, scope_id)),
                (RTAX_NETMASK, empty()),
            ],
        )
    }

    #[test]
    fn ipv6_link_local_gateway_takes_its_interface_from_the_address_the_scope_or_the_route() {
        let plain: Ipv6Addr = "fe80::1".parse().unwrap();
        // The interface kept inside the address, as the kernel does: fe80:4::1.
        let embedded: Ipv6Addr = "fe80:4::1".parse().unwrap();
        let hop = v6(&default_v6(embedded, 0, 9), 5351).unwrap();
        assert_eq!((*hop.ip(), hop.scope_id(), hop.port()), (plain, 4, 5351));
        // In sin6_scope_id.
        let hop = v6(&default_v6(plain, 7, 9), 5351).unwrap();
        assert_eq!((*hop.ip(), hop.scope_id()), (plain, 7));
        // From the route.
        let hop = v6(&default_v6(plain, 0, 9), 5351).unwrap();
        assert_eq!((*hop.ip(), hop.scope_id()), (plain, 9));
    }

    #[test]
    fn a_global_ipv6_gateway_has_no_scope() {
        let via: Ipv6Addr = "2001:db8::1".parse().unwrap();
        let hop = v6(&default_v6(via, 0, 9), 5351).unwrap();
        assert_eq!((*hop.ip(), hop.scope_id()), (via, 0));
    }

    /// An IPv6 socket address is 28 bytes, which four-byte padding leaves as it is and eight-byte
    /// padding would not: a route through one with a real netmask after it is read right only with
    /// the first, and would look like the default with the second.
    #[test]
    fn pads_ipv6_addresses_to_four_bytes() {
        let mask = inet6("ffff:ffff:ffff:ffff::".parse().unwrap(), 0);
        let routed = message(
            UP_GATEWAY,
            6,
            &[
                (RTAX_DST, inet6("2001:db8::".parse().unwrap(), 0)),
                (RTAX_GATEWAY, inet6("fe80::1".parse().unwrap(), 0)),
                (RTAX_NETMASK, mask),
            ],
        );
        assert_eq!(v6(&routed, 1), None);
        let table = [routed, default_v6("fe80::2".parse().unwrap(), 0, 6)].concat();
        assert_eq!(
            v6(&table, 1).unwrap().ip(),
            &"fe80::2".parse::<Ipv6Addr>().unwrap()
        );
    }

    #[test]
    fn a_family_finds_only_its_own_default() {
        let table = [
            default_v4([192, 168, 1, 1], UP_GATEWAY, empty()),
            default_v6("fe80::1".parse().unwrap(), 0, 6),
        ]
        .concat();
        assert_eq!(v4(&table), Some(Ipv4Addr::new(192, 168, 1, 1)));
        assert!(v6(&table, 1).is_some());
        assert_eq!(v6(&default_v4([1, 2, 3, 4], UP_GATEWAY, empty()), 1), None);
    }

    #[test]
    fn nothing_in_a_cut_off_or_garbled_table_panics() {
        let table = [
            default_v4([192, 168, 1, 1], UP_GATEWAY, empty()),
            default_v6("fe80::1".parse().unwrap(), 0, 6),
        ]
        .concat();
        for end in 0..table.len() {
            let _ = v4(&table[..end]);
            let _ = v6(&table[..end], 1);
        }
        let mut x = 0x9e37_79b9_7f4a_7c15u64;
        for _ in 0..2000 {
            let junk: Vec<u8> = (0..300)
                .map(|_| {
                    x ^= x << 13;
                    x ^= x >> 7;
                    x ^= x << 17;
                    x as u8
                })
                .collect();
            let _ = v4(&junk);
            let _ = v6(&junk, 1);
            // Garbled in place: right lengths, wrong bytes.
            let mut hurt = table.clone();
            for b in hurt.iter_mut().step_by(7) {
                *b = junk[usize::from(*b)];
            }
            let _ = v4(&hurt);
            let _ = v6(&hurt, 1);
        }
    }
}
