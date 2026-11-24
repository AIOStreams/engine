//! Pings an address through a tunnel, which needs a handshake with the peer and
//! the transport working both ways: `ping <file.conf> [address]`, by default the
//! tunnel's first IPv4 resolver.

use std::net::{IpAddr, Ipv4Addr, UdpSocket};
use std::time::{Duration, Instant};
use wireguard::{Config, OVERHEAD, Out, Tunnel};

fn main() {
    let args: Vec<String> = std::env::args().skip(1).collect();
    let path = args.first().expect("usage: ping <file.conf> [address]");
    let text = std::fs::read_to_string(path).expect("the config file");
    let config = Config::parse(&text).expect("a WireGuard config");
    let v4 = |ip: &IpAddr| match ip {
        IpAddr::V4(v4) => Some(*v4),
        IpAddr::V6(_) => None,
    };
    let from = config
        .addresses
        .iter()
        .find_map(|(ip, _)| v4(ip))
        .expect("an IPv4 tunnel address");
    let to: Ipv4Addr = match args.get(1) {
        Some(a) => a.parse().expect("an IPv4 address"),
        None => config.dns.iter().find_map(v4).expect("an address to ping"),
    };
    let endpoint = config.peer.resolve().expect("the endpoint");
    let socket = UdpSocket::bind("0.0.0.0:0").unwrap();
    socket.connect(endpoint).unwrap();
    socket
        .set_read_timeout(Some(Duration::from_millis(50)))
        .unwrap();
    let mut tunnel = Tunnel::new(
        config.private_key,
        config.peer.public_key,
        config.peer.preshared_key,
        config.peer.keepalive,
    );
    let (mut out, mut datagram) = (vec![0u8; 2048], vec![0u8; 2048]);
    println!("{from} -> {to} through {endpoint}");
    let mut answered = 0;
    for seq in 0..5u16 {
        let request = echo(from, to, seq);
        assert!(request.len() + OVERHEAD <= out.len());
        let sent = Instant::now();
        if let Out::Network(bytes) = tunnel.send(&request, &mut out, sent) {
            socket.send(bytes).unwrap();
        }
        let reply = loop {
            let now = Instant::now();
            while let Out::Network(bytes) = tunnel.poll(&mut out, now) {
                socket.send(bytes).unwrap();
            }
            if now.duration_since(sent) > Duration::from_secs(8) {
                break None;
            }
            let Ok(n) = socket.recv(&mut datagram) else {
                continue;
            };
            match tunnel.receive(&datagram[..n], &mut out, Instant::now()) {
                Out::Packet(p) if is_reply(p, seq) => break Some(sent.elapsed()),
                Out::Network(bytes) => {
                    socket.send(bytes).unwrap();
                }
                _ => {}
            }
        };
        match reply {
            Some(rtt) => {
                answered += 1;
                println!("reply {seq} in {:.1} ms", rtt.as_secs_f64() * 1000.0);
            }
            None => println!("no reply to {seq}"),
        }
        std::thread::sleep(Duration::from_millis(500));
    }
    std::process::exit(if answered > 0 { 0 } else { 1 });
}

/// An IPv4 ICMP echo request.
fn echo(from: Ipv4Addr, to: Ipv4Addr, seq: u16) -> Vec<u8> {
    let mut icmp = vec![8, 0, 0, 0, 0x57, 0x47];
    icmp.extend_from_slice(&seq.to_be_bytes());
    icmp.extend_from_slice(b"through the tunnel..");
    let sum = checksum(&icmp);
    icmp[2..4].copy_from_slice(&sum.to_be_bytes());
    let total = (20 + icmp.len()) as u16;
    let mut ip = vec![0x45, 0];
    ip.extend_from_slice(&total.to_be_bytes());
    ip.extend_from_slice(&[0, 0, 0x40, 0, 64, 1, 0, 0]);
    ip.extend_from_slice(&from.octets());
    ip.extend_from_slice(&to.octets());
    let sum = checksum(&ip);
    ip[10..12].copy_from_slice(&sum.to_be_bytes());
    ip.extend_from_slice(&icmp);
    ip
}

fn is_reply(p: &[u8], seq: u16) -> bool {
    p.len() >= 28 && p[9] == 1 && p[20] == 0 && p[26..28] == seq.to_be_bytes()
}

fn checksum(b: &[u8]) -> u16 {
    let mut sum: u32 = b
        .chunks(2)
        .map(|c| u32::from(u16::from_be_bytes([c[0], *c.get(1).unwrap_or(&0)])))
        .sum();
    while sum >> 16 != 0 {
        sum = (sum & 0xffff) + (sum >> 16);
    }
    !(sum as u16)
}
