//! The BEP 5 messages a read-only node sends and the answers it reads.

use crate::InfoHash;
use crate::bencode::{self, Value};
use crate::wire::pex::compact;
use std::net::SocketAddr;

pub(crate) type NodeId = [u8; 20];

/// A `get_peers` query, marked read-only (BEP 43) so nodes don't add us to their tables.
pub(crate) fn get_peers(tid: u16, id: &NodeId, target: &InfoHash) -> Vec<u8> {
    let mut out = Vec::with_capacity(100);
    bencode::write_dict(&mut out, |d| {
        d.dict("a", |a| {
            a.bytes("id", id).bytes("info_hash", target.as_bytes());
        })
        .bytes("q", b"get_peers")
        .int("ro", 1)
        .bytes("t", &tid.to_be_bytes())
        .bytes("y", b"q");
    });
    out
}

#[derive(Debug, Default)]
pub(crate) struct Response {
    pub tid: u16,
    pub id: Option<NodeId>,
    pub nodes: Vec<(NodeId, SocketAddr)>,
    pub values: Vec<SocketAddr>,
    pub error: bool,
}

/// An answer or error to one of our queries; `None` for queries and anything else.
pub(crate) fn parse(data: &[u8]) -> Option<Response> {
    let value = bencode::decode(data).ok()?;
    let d = value.as_dict()?;
    let tid = d.bytes("t").filter(|t| t.len() == 2)?;
    let mut response = Response {
        tid: u16::from_be_bytes([tid[0], tid[1]]),
        ..Default::default()
    };
    match d.bytes("y")? {
        b"e" => {
            response.error = true;
            Some(response)
        }
        b"r" => {
            let r = d.dict("r")?;
            response.id = r.bytes("id").and_then(|id| id.try_into().ok());
            if let Some(nodes) = r.bytes("nodes") {
                for n in nodes.as_chunks::<26>().0 {
                    if let Some(addr) = compact(&n[20..]) {
                        response.nodes.push((n[..20].try_into().unwrap(), addr));
                    }
                }
            }
            for v in r
                .list("values")
                .unwrap_or_default()
                .iter()
                .filter_map(Value::as_bytes)
            {
                if let Some(addr) = compact(v) {
                    response.values.push(addr);
                }
            }
            Some(response)
        }
        _ => None,
    }
}

pub(crate) fn distance(a: &NodeId, b: &[u8; 20]) -> NodeId {
    std::array::from_fn(|i| a[i] ^ b[i])
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::wire::pex::write_compact;

    #[test]
    fn query_and_answers() {
        let q = get_peers(0x0102, &[1; 20], &InfoHash::new([2; 20]));
        let v = bencode::decode(&q).unwrap();
        let d = v.as_dict().unwrap();
        assert_eq!(d.bytes("q"), Some(&b"get_peers"[..]));
        assert_eq!(d.int("ro"), Some(1));
        assert_eq!(
            d.dict("a").unwrap().bytes("info_hash"),
            Some(&[2u8; 20][..])
        );

        let mut nodes = vec![7u8; 20];
        write_compact(&mut nodes, &"10.0.0.1:6881".parse().unwrap());
        let mut peer = Vec::new();
        write_compact(&mut peer, &"10.0.0.2:51413".parse().unwrap());
        let mut answer = Vec::new();
        bencode::write_dict(&mut answer, |d| {
            d.dict("r", |r| {
                r.bytes("id", &[5; 20])
                    .bytes("nodes", &nodes)
                    .list("values", |l| {
                        l.bytes(&peer);
                    });
            })
            .bytes("t", &[1, 2])
            .bytes("y", b"r");
        });
        let r = parse(&answer).unwrap();
        assert_eq!(r.tid, 0x0102);
        assert_eq!(r.id, Some([5; 20]));
        assert_eq!(r.nodes, vec![([7; 20], "10.0.0.1:6881".parse().unwrap())]);
        assert_eq!(r.values, vec!["10.0.0.2:51413".parse().unwrap()]);
        assert!(parse(&q).is_none());
        assert!(parse(b"d1:t2:ab1:y1:ee").unwrap().error);
    }
}
