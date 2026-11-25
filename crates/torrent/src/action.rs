use crate::InfoHash;
use crate::discovery::tracker::Counts;
use crate::id::{ConnId, ReaderId, StreamId};
use crate::metainfo::merkle;
use crate::store::Chunk;
use crate::swarm::status::Verdict;
use sha1::{Digest as _, Sha1};
use std::collections::VecDeque;
use std::fmt;
use std::net::SocketAddr;

/// Something only the driver can do. Each names the call that reports back.
#[derive(Debug)]
pub enum Action {
    /// Open a TCP connection, then call `connected` or `closed`.
    Connect { conn: ConnId, addr: SocketAddr },
    /// The connection has bytes to send: write `send_buf` until it is empty or the socket blocks.
    Flush(ConnId),
    /// Close the connection; no call follows.
    Close(ConnId),
    /// Send a datagram from the shared UDP socket.
    Send { to: SocketAddr, data: Vec<u8> },
    /// Resolve a host name, then call `resolved`.
    Resolve { id: u64, host: String, port: u16 },
    /// An HTTP(S) GET, of only the bytes from the first to the last of `range` when
    /// given, then call `fetched`.
    Get {
        id: u64,
        url: String,
        range: Option<(u64, u64)>,
    },
    /// `Digest::of` the data, then call `hashed`.
    Hash {
        id: u64,
        data: Chunk,
        tree: Option<u32>,
    },
    /// Open the torrent's disk store, then call `restore_cache` with the pieces it
    /// holds: the torrent's own files in the host's download folder when `keep`, else
    /// the cache. Store actions must run in the order given.
    OpenCache { torrent: InfoHash, keep: bool },
    /// Write a verified piece to the torrent's disk store, then call `written`.
    Write {
        torrent: InfoHash,
        piece: u32,
        data: Chunk,
    },
    /// Read a piece back from the torrent's disk store, then call `loaded`.
    Load {
        id: u64,
        torrent: InfoHash,
        piece: u32,
    },
    /// These pieces are no longer held: delete them from the cache, or forget them in kept files.
    Discard { torrent: InfoHash, pieces: Vec<u32> },
    /// Nothing uses the torrent's disk store until the next `OpenCache`; its files stay.
    CloseCache { torrent: InfoHash },
    /// A read that was pending can be retried.
    Wake(ReaderId),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Digest {
    Sha1([u8; 20]),
    Sha256([u8; 32]),
}

impl Digest {
    /// SHA-1, or with `tree`, the v2 merkle root over the data's blocks padded with zero
    /// leaves to that many.
    pub fn of(data: &[u8], tree: Option<u32>) -> Digest {
        match tree {
            None => Digest::Sha1(Sha1::digest(data).into()),
            Some(leaves) => Digest::Sha256(merkle::data_root(data, leaves)),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Event {
    Metadata {
        torrent: InfoHash,
        name: String,
        files: usize,
        piece_length: u32,
    },
    /// The stream's file is chosen and can be read.
    StreamReady {
        stream: StreamId,
        file: usize,
        name: String,
        length: u64,
    },
    StreamFailed {
        stream: StreamId,
        reason: Failure,
    },
    /// The stream's hint names no file; it waits for `Session::choose` with one of these.
    StreamFiles {
        stream: StreamId,
        files: Vec<Candidate>,
    },
    /// Bytes read before their piece was verified were wrong; whatever played them should load again.
    Corrupt {
        stream: StreamId,
    },
    /// The stream looks unable to start; a host may move on to another source.
    Verdict {
        stream: StreamId,
        verdict: Verdict,
    },
    /// The stream's opening bytes can be read now, so a player opened on it starts
    /// without waiting for them.
    Readable {
        stream: StreamId,
    },
    /// A v2 torrent from peers has the last of its files' piece hashes, so its metainfo
    /// is whole.
    PieceLayers {
        torrent: InfoHash,
    },
    /// Every piece of the files kept has been written.
    Completed {
        torrent: InfoHash,
    },
    /// What trackers said of each torrent a scrape asked about; `None` where none answered.
    Scraped {
        id: u64,
        counts: Vec<(InfoHash, Option<Counts>)>,
    },
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Candidate {
    pub index: usize,
    /// Its path in the torrent, `/`-separated.
    pub path: String,
    pub length: u64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Failure {
    NoFile,
    /// The stream or its torrent was closed.
    Closed,
    /// Bytes this reader was given were wrong.
    Corrupt,
}

impl fmt::Display for Failure {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Failure::NoFile => "no such file in the torrent",
            Failure::Closed => "closed",
            Failure::Corrupt => "bytes already read were corrupt",
        })
    }
}

#[derive(Debug)]
pub enum Read {
    Data(Vec<Chunk>),
    /// Nothing yet: a `Wake` comes when there may be.
    Pending,
    End,
    Failed(Failure),
}

#[derive(Default)]
pub(crate) struct Outbox {
    pub actions: VecDeque<Action>,
    pub events: VecDeque<Event>,
    next_id: u64,
}

impl Outbox {
    pub fn act(&mut self, action: Action) {
        self.actions.push_back(action);
    }

    pub fn emit(&mut self, event: Event) {
        self.events.push_back(event);
    }

    /// Asks for one `Flush` until the connection's buffer has been drained.
    pub fn flush(&mut self, conn: ConnId, queued: &mut bool) {
        if !*queued {
            *queued = true;
            self.act(Action::Flush(conn));
        }
    }

    pub fn id(&mut self) -> u64 {
        self.next_id += 1;
        self.next_id
    }
}
