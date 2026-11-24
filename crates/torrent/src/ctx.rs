use crate::action::Outbox;
use crate::config::Config;
use crate::id::{ConnId, IdMap};
use crate::rand::Rng;
use crate::swarm::Bucket;
use crate::{InfoHash, Time};
use std::net::SocketAddr;

/// What a torrent borrows from the session for one call.
pub(crate) struct Ctx<'a> {
    pub now: Time,
    pub config: &'a Config,
    pub peer_id: &'a [u8; 20],
    pub rng: &'a mut Rng,
    pub out: &'a mut Outbox,
    pub routes: &'a mut IdMap<ConnId, InfoHash>,
    pub half_open: &'a mut usize,
    /// Hash jobs in flight: id to torrent and piece.
    pub jobs: &'a mut IdMap<u64, (InfoHash, u32)>,
    /// DHT nodes peers told us of.
    pub dht_nodes: &'a mut Vec<SocketAddr>,
    /// This torrent's share of piece memory.
    pub memory: u64,
    /// False while the host has no network to send on.
    pub online: bool,
    /// This torrent's share of the disk cache.
    pub disk: u64,
    pub loads: &'a mut IdMap<u64, (InfoHash, u32)>,
    /// Web seed requests in flight: id to torrent.
    pub web: &'a mut IdMap<u64, InfoHash>,
    pub upload: &'a mut Bucket,
}
