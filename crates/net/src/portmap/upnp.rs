//! UPnP IGD: the router is found by SSDP and asked over SOAP to forward a port, and on
//! IGD:2 to let IPv6 peers through its firewall.

use std::io::{self, ErrorKind};
use std::net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr, SocketAddrV6, UdpSocket};
use std::time::{Duration, Instant};

const SSDP: SocketAddr = SocketAddr::V4(std::net::SocketAddrV4::new(
    Ipv4Addr::new(239, 255, 255, 250),
    1900,
));
const SEARCH: Duration = Duration::from_secs(3);
const HTTP_TIMEOUT: Duration = Duration::from_secs(5);
const SERVICES: [&str; 3] = [
    "urn:schemas-upnp-org:service:WANIPConnection:2",
    "urn:schemas-upnp-org:service:WANIPConnection:1",
    "urn:schemas-upnp-org:service:WANPPPConnection:1",
];
const FIREWALL: &str = "urn:schemas-upnp-org:service:WANIPv6FirewallControl:1";
/// The router keeps only mappings without a lease end.
const PERMANENT_ONLY: &str = "<errorCode>725</errorCode>";

pub(super) struct Gateway {
    /// Where the router answered from.
    pub host: IpAddr,
    control: String,
    service: &'static str,
    /// The IPv6 firewall's control address, on IGD:2 routers.
    firewall: Option<String>,
    agent: ureq::Agent,
}

/// What a router's description offers.
struct Described {
    control: String,
    service: &'static str,
    firewall: Option<String>,
}

impl Gateway {
    /// Asks the local network for a router and reads where its forwarding service is.
    pub fn find() -> io::Result<Gateway> {
        let socket = UdpSocket::bind("0.0.0.0:0")?;
        let search = "M-SEARCH * HTTP/1.1\r\nHOST: 239.255.255.250:1900\r\nMAN: \"ssdp:discover\"\r\n\
             MX: 2\r\nST: urn:schemas-upnp-org:device:InternetGatewayDevice:1\r\n\r\n";
        socket.send_to(search.as_bytes(), SSDP)?;
        let agent: ureq::Agent = ureq::Agent::config_builder()
            .timeout_global(Some(HTTP_TIMEOUT))
            .proxy(None)
            .build()
            .into();
        let deadline = Instant::now() + SEARCH;
        let mut buf = [0u8; 2048];
        while let Some(left) = deadline.checked_duration_since(Instant::now()) {
            socket.set_read_timeout(Some(left.max(Duration::from_millis(1))))?;
            let Ok((n, from)) = socket.recv_from(&mut buf) else {
                break;
            };
            let text = String::from_utf8_lossy(&buf[..n]);
            let Some(location) = header(&text, "location") else {
                continue;
            };
            if let Some(d) = describe(&agent, location) {
                return Ok(Gateway {
                    host: from.ip(),
                    control: d.control,
                    service: d.service,
                    firewall: d.firewall,
                    agent,
                });
            }
        }
        Err(io::Error::new(
            ErrorKind::TimedOut,
            "no UPnP router answered",
        ))
    }

    pub fn external_ip(&self) -> io::Result<IpAddr> {
        let answer = self.call("GetExternalIPAddress", "")?;
        element(&answer, "NewExternalIPAddress")
            .and_then(|ip| ip.trim().parse().ok())
            .ok_or_else(|| io::Error::other("no external address in the answer"))
    }

    pub fn add(&self, protocol: &str, port: u16, local: IpAddr, lease: Duration) -> io::Result<()> {
        let args = |lease: u64| {
            format!(
                "<NewRemoteHost></NewRemoteHost><NewExternalPort>{port}</NewExternalPort>\
                 <NewProtocol>{protocol}</NewProtocol><NewInternalPort>{port}</NewInternalPort>\
                 <NewInternalClient>{local}</NewInternalClient><NewEnabled>1</NewEnabled>\
                 <NewPortMappingDescription>torrent</NewPortMappingDescription>\
                 <NewLeaseDuration>{lease}</NewLeaseDuration>"
            )
        };
        match self.call("AddPortMapping", &args(lease.as_secs())) {
            Err(e) if e.to_string().contains(PERMANENT_ONLY) => {
                self.call("AddPortMapping", &args(0)).map(drop)
            }
            other => other.map(drop),
        }
    }

    pub fn remove(&self, protocol: &str, port: u16) {
        let args = format!(
            "<NewRemoteHost></NewRemoteHost><NewExternalPort>{port}</NewExternalPort>\
             <NewProtocol>{protocol}</NewProtocol>"
        );
        let _ = self.call("DeletePortMapping", &args);
    }

    /// The IPv6 firewall service, reached at `router`'s IPv6 address from `client`: IGD:2
    /// routers only open a pinhole for the address a request comes from.
    pub fn firewall(&self, client: Ipv6Addr, router: SocketAddrV6) -> Option<Firewall> {
        let (port, path) = port_and_path(self.firewall.as_deref()?)?;
        let to = SocketAddrV6::new(*router.ip(), port, 0, router.scope_id());
        Some(Firewall {
            url: format!("http://[{}]:{port}{path}", router.ip()),
            agent: crate::http::pinned(IpAddr::V6(client), SocketAddr::V6(to), HTTP_TIMEOUT),
        })
    }

    fn call(&self, action: &str, args: &str) -> io::Result<String> {
        soap(&self.agent, &self.control, self.service, action, args)
    }
}

/// An IGD:2 router's IPv6 firewall, for one of our addresses.
pub(super) struct Firewall {
    url: String,
    agent: ureq::Agent,
}

impl Firewall {
    /// Lets any peer reach `local`'s `port` over `protocol` (6 or 17); returns the
    /// pinhole's id, which renews and closes it.
    pub fn add(
        &self,
        local: Ipv6Addr,
        port: u16,
        protocol: u8,
        lease: Duration,
    ) -> io::Result<String> {
        let args = format!(
            "<RemoteHost></RemoteHost><RemotePort>0</RemotePort><InternalClient>{local}</InternalClient>\
             <InternalPort>{port}</InternalPort><Protocol>{protocol}</Protocol>\
             <LeaseTime>{}</LeaseTime>",
            lease.as_secs()
        );
        let answer = soap(&self.agent, &self.url, FIREWALL, "AddPinhole", &args)?;
        element(&answer, "UniqueID")
            .map(|id| id.trim().to_string())
            .ok_or_else(|| io::Error::other("no pinhole id in the answer"))
    }

    pub fn renew(&self, id: &str, lease: Duration) -> io::Result<()> {
        let args = format!(
            "<UniqueID>{id}</UniqueID><NewLeaseTime>{}</NewLeaseTime>",
            lease.as_secs()
        );
        soap(&self.agent, &self.url, FIREWALL, "UpdatePinhole", &args).map(drop)
    }

    pub fn close(&self, id: &str) {
        let args = format!("<UniqueID>{id}</UniqueID>");
        let _ = soap(&self.agent, &self.url, FIREWALL, "DeletePinhole", &args);
    }
}

fn soap(
    agent: &ureq::Agent,
    control: &str,
    service: &str,
    action: &str,
    args: &str,
) -> io::Result<String> {
    let body = format!(
        "<?xml version=\"1.0\"?><s:Envelope xmlns:s=\"http://schemas.xmlsoap.org/soap/envelope/\" \
         s:encodingStyle=\"http://schemas.xmlsoap.org/soap/encoding/\"><s:Body>\
         <u:{action} xmlns:u=\"{service}\">{args}</u:{action}></s:Body></s:Envelope>"
    );
    let response = agent
        .post(control)
        .header("Content-Type", "text/xml; charset=\"utf-8\"")
        .header("SOAPAction", format!("\"{service}#{action}\""))
        .config()
        .http_status_as_error(false)
        .build()
        .send(body.as_bytes())
        .map_err(io::Error::other)?;
    let ok = response.status().is_success();
    let text = response
        .into_body()
        .read_to_string()
        .map_err(io::Error::other)?;
    if ok {
        Ok(text)
    } else {
        Err(io::Error::other(format!("{action} refused: {text}")))
    }
}

fn describe(agent: &ureq::Agent, location: &str) -> Option<Described> {
    let xml = agent
        .get(location)
        .call()
        .ok()?
        .into_body()
        .read_to_string()
        .ok()?;
    let (control, service) = SERVICES
        .iter()
        .find_map(|service| Some((control_url(&xml, location, service)?, *service)))?;
    Some(Described {
        control,
        service,
        firewall: control_url(&xml, location, FIREWALL),
    })
}

/// The control URL beside `service` in a device description.
fn control_url(xml: &str, location: &str, service: &str) -> Option<String> {
    let at = xml.find(&format!("<serviceType>{service}</serviceType>"))?;
    let block = &xml[at..];
    let block = &block[..block.find("</service>").unwrap_or(block.len())];
    let control = element(block, "controlURL")?.trim();
    Some(absolute(location, control))
}

/// A URL's port (80 when it names none) and path.
fn port_and_path(url: &str) -> Option<(u16, &str)> {
    let rest = url.strip_prefix("http://")?;
    let (authority, path) = rest.split_at(rest.find('/').unwrap_or(rest.len()));
    let port = match authority.rsplit_once(':') {
        Some((host, port)) if !host.ends_with(':') => port.parse().ok()?,
        _ => 80,
    };
    Some((port, if path.is_empty() { "/" } else { path }))
}

/// `path` against the origin of `base`, unless it is already a full URL.
fn absolute(base: &str, path: &str) -> String {
    if path.starts_with("http://") || path.starts_with("https://") {
        return path.to_string();
    }
    let scheme_end = base.find("://").map_or(0, |i| i + 3);
    let origin_end = base[scheme_end..]
        .find('/')
        .map_or(base.len(), |i| scheme_end + i);
    let slash = if path.starts_with('/') { "" } else { "/" };
    format!("{}{slash}{path}", &base[..origin_end])
}

fn header<'a>(text: &'a str, name: &str) -> Option<&'a str> {
    text.lines().find_map(|line| {
        let (key, value) = line.split_once(':')?;
        key.trim().eq_ignore_ascii_case(name).then(|| value.trim())
    })
}

fn element<'a>(xml: &'a str, name: &str) -> Option<&'a str> {
    let open = format!("<{name}>");
    let start = xml.find(&open)? + open.len();
    let end = xml[start..].find(&format!("</{name}>"))? + start;
    Some(&xml[start..end])
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn finds_the_control_url_beside_its_service() {
        let xml = "<root><service><serviceType>urn:schemas-upnp-org:service:Layer3Forwarding:1</serviceType>\
            <controlURL>/l3f</controlURL></service><service><serviceType>\
            urn:schemas-upnp-org:service:WANIPConnection:1</serviceType><controlURL>/ctl/IPConn</controlURL>\
            </service></root>";
        let location = "http://192.168.1.1:5000/rootDesc.xml";
        assert_eq!(
            control_url(xml, location, SERVICES[1]).as_deref(),
            Some("http://192.168.1.1:5000/ctl/IPConn")
        );
        assert_eq!(control_url(xml, location, FIREWALL), None);
        assert_eq!(
            header(
                "HTTP/1.1 200 OK\r\nLocation: http://x/d.xml\r\n",
                "location"
            ),
            Some("http://x/d.xml")
        );
    }
}
