//! BEP 15 messages.

use super::{AnnounceEvent, AnnounceReply, AnnounceRequest, Counts};
use crate::InfoHash;
use crate::wire::pex::compact;

const PROTOCOL_ID: u64 = 0x0417_2710_1980;
const CONNECT: u32 = 0;
const ANNOUNCE: u32 = 1;
const SCRAPE: u32 = 2;
const ERROR: u32 = 3;
/// BEP 41.
const URL_DATA: u8 = 2;

pub(crate) enum Response {
    Connect {
        tid: u32,
        connection: u64,
    },
    Announce {
        tid: u32,
        reply: AnnounceReply,
    },
    /// Counts in the order the hashes were asked for.
    Scrape {
        tid: u32,
        counts: Vec<Counts>,
    },
    Error {
        tid: u32,
        message: String,
    },
}

impl Response {
    pub fn tid(&self) -> u32 {
        match self {
            Response::Connect { tid, .. }
            | Response::Announce { tid, .. }
            | Response::Scrape { tid, .. }
            | Response::Error { tid, .. } => *tid,
        }
    }
}

pub(crate) fn connect(tid: u32) -> Vec<u8> {
    let mut out = Vec::with_capacity(16);
    out.extend_from_slice(&PROTOCOL_ID.to_be_bytes());
    out.extend_from_slice(&CONNECT.to_be_bytes());
    out.extend_from_slice(&tid.to_be_bytes());
    out
}

pub(crate) fn announce(connection: u64, tid: u32, req: &AnnounceRequest, target: &str) -> Vec<u8> {
    let event: u32 = match req.event {
        AnnounceEvent::None => 0,
        AnnounceEvent::Completed => 1,
        AnnounceEvent::Started => 2,
        AnnounceEvent::Stopped => 3,
    };
    let mut out = Vec::with_capacity(100 + target.len());
    out.extend_from_slice(&connection.to_be_bytes());
    out.extend_from_slice(&ANNOUNCE.to_be_bytes());
    out.extend_from_slice(&tid.to_be_bytes());
    out.extend_from_slice(req.info_hash.as_bytes());
    out.extend_from_slice(&req.peer_id);
    out.extend_from_slice(&req.downloaded.to_be_bytes());
    out.extend_from_slice(&req.left.to_be_bytes());
    out.extend_from_slice(&req.uploaded.to_be_bytes());
    out.extend_from_slice(&event.to_be_bytes());
    out.extend_from_slice(&0u32.to_be_bytes());
    out.extend_from_slice(&req.key.to_be_bytes());
    out.extend_from_slice(&(req.numwant as i32).to_be_bytes());
    out.extend_from_slice(&req.port.to_be_bytes());
    for chunk in target.as_bytes().chunks(255) {
        out.extend_from_slice(&[URL_DATA, chunk.len() as u8]);
        out.extend_from_slice(chunk);
    }
    out
}

pub(crate) fn scrape(connection: u64, tid: u32, hashes: &[InfoHash]) -> Vec<u8> {
    let mut out = Vec::with_capacity(16 + 20 * hashes.len());
    out.extend_from_slice(&connection.to_be_bytes());
    out.extend_from_slice(&SCRAPE.to_be_bytes());
    out.extend_from_slice(&tid.to_be_bytes());
    for hash in hashes {
        out.extend_from_slice(hash.as_bytes());
    }
    out
}

pub(crate) fn parse(data: &[u8]) -> Option<Response> {
    if data.len() < 8 {
        return None;
    }
    let u32_at = |at: usize| u32::from_be_bytes(data[at..at + 4].try_into().unwrap());
    let tid = u32_at(4);
    match u32_at(0) {
        CONNECT if data.len() >= 16 => Some(Response::Connect {
            tid,
            connection: u64::from_be_bytes(data[8..16].try_into().unwrap()),
        }),
        ANNOUNCE if data.len() >= 20 => Some(Response::Announce {
            tid,
            reply: AnnounceReply {
                interval: Some(u32_at(8)),
                leechers: Some(u32_at(12)),
                seeders: Some(u32_at(16)),
                peers: data[20..]
                    .as_chunks::<6>()
                    .0
                    .iter()
                    .filter_map(|c| compact(c))
                    .collect(),
            },
        }),
        SCRAPE => Some(Response::Scrape {
            tid,
            counts: data[8..]
                .as_chunks::<12>()
                .0
                .iter()
                .map(|c| Counts {
                    seeders: u32::from_be_bytes(c[..4].try_into().unwrap()),
                    leechers: u32::from_be_bytes(c[8..].try_into().unwrap()),
                })
                .collect(),
        }),
        ERROR => Some(Response::Error {
            tid,
            message: String::from_utf8_lossy(&data[8..]).into_owned(),
        }),
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn builds_and_reads_packets() {
        assert_eq!(connect(7).len(), 16);
        let req = AnnounceRequest {
            info_hash: InfoHash::new([1; 20]),
            peer_id: [2; 20],
            key: 3,
            downloaded: 5,
            uploaded: 0,
            left: 9,
            corrupt: 0,
            redundant: 0,
            event: AnnounceEvent::Started,
            numwant: 200,
            port: 0,
        };
        let packet = announce(42, 7, &req, "/announce");
        assert_eq!(&packet[..8], &42u64.to_be_bytes());
        assert_eq!(&packet[80..84], &2u32.to_be_bytes());
        // The option libtorrent sends for `/announce`.
        assert_eq!(&packet[98..], b"\x02\x09/announce");

        let mut reply = vec![0, 0, 0, 1, 0, 0, 0, 7, 0, 0, 7, 8, 0, 0, 0, 3, 0, 0, 0, 9];
        reply.extend_from_slice(&[10, 0, 0, 1, 0x1a, 0xe1, 10, 0, 0, 2, 0, 0]);
        match parse(&reply).unwrap() {
            Response::Announce { tid, reply } => {
                assert_eq!(tid, 7);
                assert_eq!(
                    (reply.interval, reply.leechers, reply.seeders),
                    (Some(1800), Some(3), Some(9))
                );
                assert_eq!(reply.peers, vec!["10.0.0.1:6881".parse().unwrap()]);
            }
            _ => panic!("not an announce"),
        }
        assert!(matches!(
            parse(b"\0\0\0\x03\0\0\0\x07oops"),
            Some(Response::Error { tid: 7, .. })
        ));
        assert!(parse(&[0; 5]).is_none());

        assert_eq!(scrape(42, 8, &[InfoHash::new([1; 20]); 2]).len(), 56);
        let mut reply = vec![0, 0, 0, 2, 0, 0, 0, 8];
        reply.extend_from_slice(&[0, 0, 0, 5, 0, 0, 0, 50, 0, 0, 0, 2]);
        let Some(Response::Scrape { counts, .. }) = parse(&reply) else {
            panic!("not a scrape")
        };
        assert_eq!(
            counts,
            [Counts {
                seeders: 5,
                leechers: 2
            }]
        );
    }
}
