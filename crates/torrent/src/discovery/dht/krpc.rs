//! BEP 5 messages: the queries we send and answer, and the answers we read.

use crate::InfoHash;
use crate::bencode::{self, Value};
use crate::wire::pex::{compact, write_compact};
use std::net::SocketAddr;

pub(crate) type NodeId = [u8; 20];

/// A `get_peers` query; a read-only node marks it so (BEP 43).
pub(crate) fn get_peers(tid: u16, id: &NodeId, target: &InfoHash, read_only: bool) -> Vec<u8> {
    let mut out = Vec::with_capacity(100);
    bencode::write_dict(&mut out, |d| {
        d.dict("a", |a| {
            a.bytes("id", id).bytes("info_hash", target.as_bytes());
        })
        .bytes("q", b"get_peers");
        if read_only {
            d.int("ro", 1);
        }
        d.bytes("t", &tid.to_be_bytes()).bytes("y", b"q");
    });
    out
}

/// Tells a node we take connections for the torrent on `port`.
pub(crate) fn announce_peer(
    tid: u16,
    id: &NodeId,
    target: &InfoHash,
    port: u16,
    token: &[u8],
) -> Vec<u8> {
    let mut out = Vec::with_capacity(128);
    bencode::write_dict(&mut out, |d| {
        d.dict("a", |a| {
            a.bytes("id", id)
                .bytes("info_hash", target.as_bytes())
                .int("port", port as i64)
                .bytes("token", token);
        })
        .bytes("q", b"announce_peer")
        .bytes("t", &tid.to_be_bytes())
        .bytes("y", b"q");
    });
    out
}

/// A query another node sent us.
#[derive(Debug, PartialEq, Eq)]
pub(crate) struct Query {
    pub tid: Vec<u8>,
    pub id: NodeId,
    pub kind: Ask,
    /// The sender is read-only: answer it, but keep it out of the table.
    pub read_only: bool,
}

#[derive(Debug, PartialEq, Eq)]
pub(crate) enum Ask {
    Ping,
    FindNode(NodeId),
    GetPeers(InfoHash),
    AnnouncePeer {
        target: InfoHash,
        /// `None` when the sender's own port is meant.
        port: Option<u16>,
        token: Vec<u8>,
    },
}

pub(crate) fn parse_query(data: &[u8]) -> Option<Query> {
    let value = bencode::decode(data).ok()?;
    let d = value.as_dict()?;
    if d.bytes("y")? != b"q" {
        return None;
    }
    let a = d.dict("a")?;
    let id20 = |key: &str| -> Option<[u8; 20]> { a.bytes(key)?.try_into().ok() };
    let kind = match d.bytes("q")? {
        b"ping" => Ask::Ping,
        b"find_node" => Ask::FindNode(id20("target")?),
        b"get_peers" => Ask::GetPeers(InfoHash::new(id20("info_hash")?)),
        b"announce_peer" => Ask::AnnouncePeer {
            target: InfoHash::new(id20("info_hash")?),
            port: match a.int("implied_port") {
                Some(1) => None,
                _ => Some(u16::try_from(a.int("port")?).ok().filter(|p| *p != 0)?),
            },
            token: a.bytes("token")?.to_vec(),
        },
        _ => return None,
    };
    Some(Query {
        tid: d.bytes("t")?.to_vec(),
        id: id20("id")?,
        kind,
        read_only: d.int("ro") == Some(1),
    })
}

/// Our answer to a query: the closest nodes we know, peers for the torrent asked about,
/// and the token an announce must bring back.
pub(crate) struct Reply<'a> {
    pub tid: &'a [u8],
    pub id: &'a NodeId,
    pub nodes: &'a [(NodeId, SocketAddr)],
    pub values: &'a [SocketAddr],
    pub token: Option<&'a [u8]>,
}

impl Reply<'_> {
    pub fn write(&self) -> Vec<u8> {
        let mut nodes = Vec::with_capacity(self.nodes.len() * 26);
        for (id, addr) in self.nodes.iter().filter(|(_, a)| a.is_ipv4()) {
            nodes.extend_from_slice(id);
            write_compact(&mut nodes, addr);
        }
        let mut out = Vec::with_capacity(64 + nodes.len());
        bencode::write_dict(&mut out, |d| {
            d.dict("r", |r| {
                r.bytes("id", self.id);
                if !nodes.is_empty() {
                    r.bytes("nodes", &nodes);
                }
                if let Some(token) = self.token {
                    r.bytes("token", token);
                }
                if !self.values.is_empty() {
                    r.list("values", |l| {
                        for v in self.values {
                            let mut peer = Vec::with_capacity(18);
                            write_compact(&mut peer, v);
                            l.bytes(&peer);
                        }
                    });
                }
            })
            .bytes("t", self.tid)
            .bytes("y", b"r");
        });
        out
    }
}

#[derive(Debug, Default)]
pub(crate) struct Response {
    pub tid: u16,
    pub id: Option<NodeId>,
    pub nodes: Vec<(NodeId, SocketAddr)>,
    pub values: Vec<SocketAddr>,
    pub token: Option<Vec<u8>>,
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
            response.token = r.bytes("token").map(<[u8]>::to_vec);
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

    #[test]
    fn query_and_answers() {
        let q = get_peers(0x0102, &[1; 20], &InfoHash::new([2; 20]), true);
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
