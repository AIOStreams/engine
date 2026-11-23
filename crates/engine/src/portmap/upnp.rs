//! UPnP IGD: the router is found by SSDP and asked over SOAP to forward a port.

use std::io::{self, ErrorKind};
use std::net::{IpAddr, Ipv4Addr, SocketAddr, UdpSocket};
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
/// The router keeps only mappings without a lease end.
const PERMANENT_ONLY: &str = "<errorCode>725</errorCode>";

pub(super) struct Gateway {
    /// Where the router answered from.
    pub host: IpAddr,
    control: String,
    service: &'static str,
    agent: ureq::Agent,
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
            if let Some((control, service)) = describe(&agent, location) {
                return Ok(Gateway {
                    host: from.ip(),
                    control,
                    service,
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

    fn call(&self, action: &str, args: &str) -> io::Result<String> {
        let body = format!(
            "<?xml version=\"1.0\"?><s:Envelope xmlns:s=\"http://schemas.xmlsoap.org/soap/envelope/\" \
             s:encodingStyle=\"http://schemas.xmlsoap.org/soap/encoding/\"><s:Body>\
             <u:{action} xmlns:u=\"{service}\">{args}</u:{action}></s:Body></s:Envelope>",
            service = self.service
        );
        let response = self
            .agent
            .post(&self.control)
            .header("Content-Type", "text/xml; charset=\"utf-8\"")
            .header("SOAPAction", format!("\"{}#{action}\"", self.service))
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
}

/// The forwarding service's control URL in a device description, and its type.
fn describe(agent: &ureq::Agent, location: &str) -> Option<(String, &'static str)> {
    let xml = agent
        .get(location)
        .call()
        .ok()?
        .into_body()
        .read_to_string()
        .ok()?;
    for service in SERVICES {
        let Some(at) = xml.find(&format!("<serviceType>{service}</serviceType>")) else {
            continue;
        };
        let block = &xml[at..];
        let block = &block[..block.find("</service>").unwrap_or(block.len())];
        let control = element(block, "controlURL")?.trim().to_string();
        return Some((absolute(location, &control), service));
    }
    None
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
        let at = xml
            .find("<serviceType>urn:schemas-upnp-org:service:WANIPConnection:1")
            .unwrap();
        assert_eq!(element(&xml[at..], "controlURL"), Some("/ctl/IPConn"));
        assert_eq!(
            absolute("http://192.168.1.1:5000/rootDesc.xml", "/ctl/IPConn"),
            "http://192.168.1.1:5000/ctl/IPConn"
        );
        assert_eq!(
            header(
                "HTTP/1.1 200 OK\r\nLocation: http://x/d.xml\r\n",
                "location"
            ),
            Some("http://x/d.xml")
        );
    }
}
