//! NAT-PMP (RFC 6886): one datagram asks the gateway to forward a port.

use std::io::{self, ErrorKind};
use std::net::{Ipv4Addr, SocketAddr, UdpSocket};
use std::time::Duration;

pub(super) const PORT: u16 = 5351;
/// The RFC's first wait; it doubles on each try.
const FIRST_WAIT: Duration = Duration::from_millis(250);
const TRIES: u32 = 4;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum Protocol {
    Udp = 1,
    Tcp = 2,
}

pub(super) fn external_ip(gateway: SocketAddr) -> io::Result<Ipv4Addr> {
    let answer = ask(gateway, &[0, 0], 12)?;
    Ok(Ipv4Addr::new(answer[8], answer[9], answer[10], answer[11]))
}

/// Forwards `external` to our `port` for `lifetime`. Returns the external port and the
/// lifetime granted.
pub(super) fn map(
    gateway: SocketAddr,
    protocol: Protocol,
    port: u16,
    external: u16,
    lifetime: Duration,
) -> io::Result<(u16, Duration)> {
    let answer = ask(gateway, &request(protocol, port, external, lifetime), 16)?;
    let external = u16::from_be_bytes([answer[10], answer[11]]);
    let granted = u32::from_be_bytes(answer[12..16].try_into().unwrap());
    Ok((external, Duration::from_secs(granted as u64)))
}

/// Removes a mapping, sending once without waiting.
pub(super) fn unmap(gateway: SocketAddr, protocol: Protocol, port: u16) {
    if let Ok(socket) = UdpSocket::bind(SocketAddr::from((Ipv4Addr::UNSPECIFIED, 0))) {
        let _ = socket.send_to(&request(protocol, port, 0, Duration::ZERO), gateway);
    }
}

fn request(protocol: Protocol, port: u16, external: u16, lifetime: Duration) -> Vec<u8> {
    let mut request = vec![0, protocol as u8, 0, 0];
    request.extend_from_slice(&port.to_be_bytes());
    request.extend_from_slice(&external.to_be_bytes());
    request.extend_from_slice(&(lifetime.as_secs() as u32).to_be_bytes());
    request
}

/// Sends `request` until an answer of at least `len` bytes comes, and checks its result code.
fn ask(gateway: SocketAddr, request: &[u8], len: usize) -> io::Result<Vec<u8>> {
    let socket = UdpSocket::bind(SocketAddr::from((Ipv4Addr::UNSPECIFIED, 0)))?;
    socket.connect(gateway)?;
    let mut wait = FIRST_WAIT;
    let mut buf = [0u8; 64];
    for _ in 0..TRIES {
        socket.send(request)?;
        socket.set_read_timeout(Some(wait))?;
        match socket.recv(&mut buf) {
            Ok(n) if n >= len && buf[1] == request[1] + 128 => {
                let code = u16::from_be_bytes([buf[2], buf[3]]);
                if code != 0 {
                    return Err(io::Error::other(format!("NAT-PMP refused: code {code}")));
                }
                return Ok(buf[..n].to_vec());
            }
            Ok(_) => {}
            Err(e) if matches!(e.kind(), ErrorKind::WouldBlock | ErrorKind::TimedOut) => {}
            Err(e) => return Err(e),
        }
        wait *= 2;
    }
    Err(io::Error::new(ErrorKind::TimedOut, "no NAT-PMP answer"))
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::thread;

    #[test]
    fn maps_a_port_with_a_gateway_that_answers() {
        let gateway = UdpSocket::bind("127.0.0.1:0").unwrap();
        let addr = gateway.local_addr().unwrap();
        thread::spawn(move || {
            let mut buf = [0u8; 64];
            for _ in 0..2 {
                let (n, from) = gateway.recv_from(&mut buf).unwrap();
                let mut answer = vec![0, buf[1] + 128, 0, 0, 0, 0, 0, 9];
                if n == 2 {
                    answer.extend_from_slice(&[203, 0, 113, 7]);
                } else {
                    answer.extend_from_slice(&buf[4..6]);
                    answer.extend_from_slice(&51413u16.to_be_bytes());
                    answer.extend_from_slice(&1800u32.to_be_bytes());
                }
                gateway.send_to(&answer, from).unwrap();
            }
        });
        assert_eq!(external_ip(addr).unwrap(), Ipv4Addr::new(203, 0, 113, 7));
        let mapped = map(addr, Protocol::Tcp, 6881, 6881, Duration::from_secs(3600)).unwrap();
        assert_eq!(mapped, (51413, Duration::from_secs(1800)));
    }
}
