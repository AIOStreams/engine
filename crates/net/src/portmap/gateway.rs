use std::net::Ipv4Addr;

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

#[cfg(not(any(target_os = "linux", target_os = "android", windows)))]
pub(super) fn default_gateway() -> Option<Ipv4Addr> {
    None
}
