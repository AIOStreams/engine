#[cfg(not(any(target_os = "macos", target_os = "ios", target_os = "tvos")))]
use std::net::{Ipv4Addr, SocketAddrV6};

/// Apple systems have no `/proc/net/route`: their routing table is read through `sysctl`.
#[cfg(any(target_os = "macos", target_os = "ios", target_os = "tvos", test))]
mod routes;
#[cfg(any(target_os = "macos", target_os = "ios", target_os = "tvos"))]
pub(super) use routes::{default_gateway, default_gateway_v6};

/// The default route's next hop, where the system can say.
#[cfg(any(target_os = "linux", target_os = "android"))]
pub(super) fn default_gateway() -> Option<Ipv4Addr> {
    let routes = std::fs::read_to_string("/proc/net/route").ok()?;
    routes.lines().skip(1).find_map(|line| {
        let fields: Vec<&str> = line.split_whitespace().collect();
        if fields.get(1) != Some(&"00000000") {
            return None;
        }
        let hop = u32::from_str_radix(fields.get(2)?, 16).ok()?;
        Some(Ipv4Addr::from(hop.to_ne_bytes())).filter(|ip| !ip.is_unspecified())
    })
}

#[cfg(windows)]
pub(super) fn default_gateway() -> Option<Ipv4Addr> {
    use windows_sys::Win32::NetworkManagement::IpHelper::{GetBestRoute, MIB_IPFORWARDROW};
    // SAFETY: GetBestRoute only writes the row it is given.
    let mut row: MIB_IPFORWARDROW = unsafe { std::mem::zeroed() };
    if unsafe { GetBestRoute(0, 0, &mut row) } != 0 {
        return None;
    }
    let hop = Ipv4Addr::from(row.dwForwardNextHop.to_ne_bytes());
    (!hop.is_unspecified()).then_some(hop)
}

#[cfg(not(any(
    target_os = "linux",
    target_os = "android",
    target_os = "macos",
    target_os = "ios",
    target_os = "tvos",
    windows
)))]
pub(super) fn default_gateway() -> Option<Ipv4Addr> {
    None
}

/// The IPv6 default route's next hop, with its interface for a link-local one.
#[cfg(any(target_os = "linux", target_os = "android"))]
pub(super) fn default_gateway_v6(port: u16) -> Option<SocketAddrV6> {
    let routes = std::fs::read_to_string("/proc/net/ipv6_route").ok()?;
    routes.lines().find_map(|line| {
        let fields: Vec<&str> = line.split_whitespace().collect();
        if fields.first() != Some(&"00000000000000000000000000000000")
            || fields.get(1) != Some(&"00")
        {
            return None;
        }
        let hop = u128::from_str_radix(fields.get(4)?, 16).ok()?;
        let hop = std::net::Ipv6Addr::from(hop);
        if hop.is_unspecified() {
            return None;
        }
        let device = fields.get(9)?;
        let scope = if_addrs::get_if_addrs()
            .ok()?
            .into_iter()
            .find(|i| i.name == *device)
            .and_then(|i| i.index)
            .unwrap_or(0);
        Some(SocketAddrV6::new(hop, port, 0, scope))
    })
}

#[cfg(windows)]
pub(super) fn default_gateway_v6(port: u16) -> Option<SocketAddrV6> {
    use windows_sys::Win32::NetworkManagement::IpHelper::{GetBestRoute2, MIB_IPFORWARD_ROW2};
    use windows_sys::Win32::Networking::WinSock::{AF_INET6, SOCKADDR_INET};
    // SAFETY: plain data, for GetBestRoute2 to read and fill.
    let (mut to, mut route, mut source): (SOCKADDR_INET, MIB_IPFORWARD_ROW2, SOCKADDR_INET) =
        unsafe { (std::mem::zeroed(), std::mem::zeroed(), std::mem::zeroed()) };
    // Any global address: its route is the default one.
    to.Ipv6.sin6_family = AF_INET6;
    to.Ipv6.sin6_addr.u.Byte = std::net::Ipv6Addr::new(0x2000, 0, 0, 0, 0, 0, 0, 1).octets();
    // SAFETY: GetBestRoute2 reads `to` and writes only the row and source it is given.
    if unsafe {
        GetBestRoute2(
            std::ptr::null(),
            0,
            std::ptr::null(),
            &to,
            0,
            &mut route,
            &mut source,
        )
    } != 0
    {
        return None;
    }
    // SAFETY: an IPv6 route's next hop is an IPv6 address.
    let hop = std::net::Ipv6Addr::from(unsafe { route.NextHop.Ipv6.sin6_addr.u.Byte });
    (!hop.is_unspecified()).then(|| SocketAddrV6::new(hop, port, 0, route.InterfaceIndex))
}

#[cfg(not(any(
    target_os = "linux",
    target_os = "android",
    target_os = "macos",
    target_os = "ios",
    target_os = "tvos",
    windows
)))]
pub(super) fn default_gateway_v6(_: u16) -> Option<SocketAddrV6> {
    None
}
