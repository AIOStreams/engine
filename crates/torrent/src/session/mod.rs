use crate::action::{Action, Digest, Event, Failure, Outbox, Read};
use crate::config::Config;
use crate::discovery::dht::Dht;
use crate::discovery::lsd;
use crate::discovery::tracker::{SCRAPE_HASHES, Scrapes, Trackers};
use crate::id::{ConnId, IdMap, ReaderId, StreamId};
use crate::peer::Origin;
use crate::rand::Rng;
use crate::swarm::demand::StreamOptions;
use crate::swarm::status::StreamStatus;
use crate::swarm::{Bucket, StreamFile, Torrent, TorrentStats, Totals};
use crate::{Error, FileChoice, InfoHash, Metainfo, Source, Time};
use std::cmp::Reverse;
use std::collections::HashMap;
use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;

const ACTIVE_TICK: Duration = Duration::from_millis(50);
const IDLE_TICK: Duration = Duration::from_secs(1);
const LSD_SOON: Duration = Duration::from_secs(60);
const LSD_EVERY: Duration = Duration::from_secs(300);

/// What the session's torrents moved since it started, removed ones included.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct Traffic {
    pub downloaded: u64,
    pub uploaded: u64,
    pub wasted: u64,
    /// Bytes read back from the disk cache.
    pub cache_reads: u64,
}

/// Every torrent, with no I/O of its own. The driver feeds it what happened
/// (bytes, datagrams, resolved names, hashes, the time) and carries out the
/// actions it returns.
pub struct Session {
    config: Config,
    rng: Rng,
    peer_id: [u8; 20],
    out: Outbox,
    torrents: HashMap<InfoHash, Torrent>,
    routes: IdMap<ConnId, InfoHash>,
    streams: IdMap<StreamId, InfoHash>,
    readers: IdMap<ReaderId, StreamId>,
    incoming: IdMap<ConnId, incoming::Incoming>,
    utp: crate::utp::Utp,
    trackers: Trackers,
    scrapes: Scrapes,
    dht: Option<Dht>,
    jobs: IdMap<u64, (InfoHash, u32)>,
    half_open: usize,
    dht_nodes: Vec<SocketAddr>,
    next_tick: Time,
    /// The latest time any input brought.
    now: Time,
    online: bool,
    loads: IdMap<u64, (InfoHash, u32)>,
    web: IdMap<u64, InfoHash>,
    /// Each torrent's share of the disk cache.
    disk_share: u64,
    upload: Bucket,
    /// Tells our own local announces from others'.
    lsd_cookie: String,
    lsd_at: Option<Time>,
    /// A torrent started since the last local announce.
    lsd_due: bool,
    /// What removed torrents moved, and every cache read.
    traffic: Traffic,
}

macro_rules! ctx {
    ($self:ident, $now:expr, $memory:expr) => {
        $crate::ctx::Ctx {
            now: $now,
            config: &$self.config,
            peer_id: &$self.peer_id,
            rng: &mut $self.rng,
            out: &mut $self.out,
            routes: &mut $self.routes,
            half_open: &mut $self.half_open,
            jobs: &mut $self.jobs,
            dht_nodes: &mut $self.dht_nodes,
            memory: $memory,
            online: $self.online,
            disk: $self.disk_share,
            loads: &mut $self.loads,
            web: &mut $self.web,
            upload: &mut $self.upload,
        }
    };
}

mod incoming;
mod utp;

impl Session {
    /// `seed` should come from a real source of randomness: it makes the peer id.
    pub fn new(config: Config, seed: u64, now: Time) -> Session {
        let mut rng = Rng::new(seed);
        let mut peer_id = [0u8; 20];
        peer_id[..8].copy_from_slice(&config.peer_id_prefix);
        rng.fill(&mut peer_id[8..]);
        let mut node_id = [0u8; 20];
        rng.fill(&mut node_id);
        let secret = rng.next_u64();
        let dht = config.dht.then(|| {
            let bootstrap = config.dht_bootstrap.clone();
            Dht::new(node_id, bootstrap, !config.dht_node, secret)
        });
        let key = rng.next_u32();
        let upload = Bucket::new(config.upload_rate, now);
        Session {
            config,
            rng,
            peer_id,
            out: Outbox::default(),
            torrents: HashMap::new(),
            routes: IdMap::default(),
            streams: IdMap::default(),
            readers: IdMap::default(),
            incoming: IdMap::default(),
            utp: crate::utp::Utp::default(),
            trackers: Trackers::new(key),
            scrapes: Scrapes::default(),
            dht,
            jobs: IdMap::default(),
            half_open: 0,
            dht_nodes: Vec::new(),
            next_tick: now,
            now,
            online: true,
            loads: IdMap::default(),
            web: IdMap::default(),
            disk_share: 0,
            upload,
            lsd_cookie: format!("{:016x}", secret.rotate_left(17)),
            lsd_at: None,
            lsd_due: false,
            traffic: Traffic::default(),
        }
    }

    pub fn config(&self) -> &Config {
        &self.config
    }

    pub fn peer_id(&self) -> &[u8; 20] {
        &self.peer_id
    }

    /// Splits the disk cache evenly between the torrents not parked, shrinking any
    /// that now hold more than their share.
    fn share_disk(&mut self, now: Time) {
        let open = self
            .torrents
            .values()
            .filter(|t| !t.is_parked() && !t.is_kept())
            .count();
        self.disk_share = self.config.disk / open.max(1) as u64;
        let memory = self.memory_share();
        for t in self.torrents.values_mut() {
            t.fit_disk(self.disk_share, &mut ctx!(self, now, memory));
        }
    }

    fn memory_share(&self) -> u64 {
        let active = self
            .torrents
            .values()
            .filter(|t| t.is_busy())
            .count()
            .max(1) as u64;
        self.config.memory / active
    }

    /// Adds a torrent, or merges what `source` brings into the one already added.
    pub fn add(&mut self, source: Source, now: Time) -> InfoHash {
        let hash = source.info_hash;
        let had_meta = match self.torrents.get_mut(&hash) {
            Some(t) => {
                let had = t.metainfo().is_some();
                t.merge(source, &self.config, now);
                had
            }
            None => {
                self.torrents
                    .insert(hash, Torrent::new(source, &self.config, now));
                self.admit(hash, now);
                self.lsd_due = true;
                false
            }
        };
        let memory = self.memory_share();
        if let Some(t) = self.torrents.get_mut(&hash) {
            t.open_cache(&mut ctx!(self, now, memory));
        }
        if !had_meta && let Some(meta) = self.torrents[&hash].metainfo() {
            self.out.emit(Event::Metadata {
                torrent: hash,
                name: meta.name().to_string(),
                files: meta.files().len(),
                piece_length: meta.piece_length(),
            });
        }
        self.next_tick = now;
        hash
    }

    pub fn remove(&mut self, hash: InfoHash, now: Time) {
        let Some(t) = self.torrents.get(&hash) else {
            return;
        };
        let stats = t.stats();
        self.traffic.downloaded += stats.downloaded;
        self.traffic.uploaded += stats.uploaded;
        self.traffic.wasted += stats.wasted;
        self.park(hash, now);
        self.torrents.remove(&hash);
        self.share_disk(now);
        let streams: Vec<StreamId> = self
            .streams
            .iter()
            .filter(|(_, h)| **h == hash)
            .map(|(s, _)| *s)
            .collect();
        for stream in streams {
            self.streams.remove(&stream);
            self.readers.retain(|_, s| *s != stream);
            self.out.emit(Event::StreamFailed {
                stream,
                reason: Failure::Closed,
            });
        }
        self.jobs.retain(|_, (h, _)| *h != hash);
    }

    fn park(&mut self, hash: InfoHash, now: Time) {
        let memory = self.memory_share();
        let Some(t) = self.torrents.get_mut(&hash) else {
            return;
        };
        for (url, req) in t.stop_announces() {
            self.trackers
                .announce(&url, req, &self.peer_id, &mut self.rng, now, &mut self.out);
        }
        if let (Some(dht), Some(lookup)) = (self.dht.as_mut(), t.lookup.take()) {
            dht.cancel(lookup);
        }
        t.park(&mut ctx!(self, now, memory));
        log::debug!("{hash}: parked");
    }

    fn park_idle(&mut self, hashes: &[InfoHash], now: Time) {
        for &hash in hashes {
            // Only one that sent something this run has just finished seeding.
            if let Some(totals) = self
                .torrents
                .get(&hash)
                .filter(|t| t.stats.uploaded > 0)
                .and_then(|t| t.totals(now).filter(|_| !t.is_filling()))
            {
                log::info!("{hash}: done seeding, {} sent for {} received", totals.uploaded, totals.downloaded);
            }
            self.park(hash, now);
        }
        if !hashes.is_empty() {
            self.share_disk(now);
        }
    }

    fn admit(&mut self, keep: InfoHash, now: Time) {
        loop {
            let active = self.torrents.values().filter(|t| !t.is_parked()).count();
            if active <= self.config.max_active {
                break;
            }
            let oldest = self
                .torrents
                .iter()
                .filter(|(h, t)| **h != keep && !t.is_parked() && !t.is_active())
                .min_by_key(|(_, t)| t.last_used())
                .map(|(h, _)| *h);
            let Some(hash) = oldest else {
                break;
            };
            self.park(hash, now);
        }
        self.share_disk(now);
    }

    /// Unparks kept torrents still filling, the longest waiting first, while there is room.
    fn resume_fills(&mut self, now: Time) {
        let active = self.torrents.values().filter(|t| !t.is_parked()).count();
        let room = self.config.max_active.saturating_sub(active);
        if room == 0 {
            return;
        }
        let mut waiting: Vec<(Time, InfoHash)> = self
            .torrents
            .iter()
            .filter(|(_, t)| t.is_parked() && t.is_filling())
            .map(|(h, t)| (t.last_used(), *h))
            .collect();
        if waiting.is_empty() {
            return;
        }
        waiting.sort_unstable();
        let memory = self.memory_share();
        for (_, hash) in waiting.into_iter().take(room) {
            if let Some(t) = self.torrents.get_mut(&hash) {
                t.unpark(&mut ctx!(self, now, memory));
            }
        }
        self.share_disk(now);
    }

    /// Tells the local network which torrents we take connections for: soon after one
    /// starts, at most once a minute, and every five minutes.
    fn announce_locally(&mut self, now: Time) {
        let due = match self.lsd_at {
            None => self.lsd_due,
            Some(at) => {
                let since = now.since(at);
                (self.lsd_due && since >= LSD_SOON) || since >= LSD_EVERY
            }
        };
        let Some(port) = self
            .config
            .listen
            .filter(|_| self.config.lsd && self.online && due)
        else {
            return;
        };
        self.lsd_at = Some(now);
        self.lsd_due = false;
        let hashes: Vec<InfoHash> = self
            .torrents
            .iter()
            .filter(|(_, t)| !t.is_parked() && !t.is_private())
            .map(|(h, _)| *h)
            .collect();
        log::debug!("announcing {} torrents to the local network", hashes.len());
        for batch in hashes.chunks(lsd::HASHES) {
            let data = lsd::announce(port, batch, &self.lsd_cookie);
            self.out.act(Action::Send {
                to: lsd::GROUP,
                data,
            });
        }
    }

    /// A peer on the local network announced torrents; those we have get it as a peer.
    fn local_announce(&mut self, from: SocketAddr, data: &[u8], now: Time) {
        let Some((port, hashes, cookie)) = lsd::parse(data) else {
            return;
        };
        if !self.config.lsd || cookie == Some(self.lsd_cookie.as_str()) {
            return;
        }
        log::debug!("{from} announced {} torrents locally", hashes.len());
        let memory = self.memory_share();
        let peer = SocketAddr::new(from.ip(), port);
        for hash in hashes {
            if let Some(t) = self
                .torrents
                .get_mut(&hash)
                .filter(|t| !t.is_parked() && !t.is_private())
            {
                t.add_peers([peer], Origin::Local, &mut ctx!(self, now, memory));
            }
        }
    }

    /// Asks trackers how many seeders and leechers each torrent has, without joining any
    /// swarm. `Event::Scraped` with the returned id follows once every tracker has
    /// answered, or after `within` with what had arrived.
    pub fn scrape(&mut self, sources: Vec<Source>, within: Duration, now: Time) -> u64 {
        self.now = self.now.max(now);
        let id = self.out.id();
        let mut hashes: Vec<InfoHash> = Vec::new();
        let mut by_tracker: HashMap<String, Vec<InfoHash>> = HashMap::new();
        for s in &sources {
            if !hashes.contains(&s.info_hash) {
                hashes.push(s.info_hash);
            }
            let private = s.metainfo.as_ref().is_some_and(|m| m.is_private());
            let defaults: &[String] = if private { &[] } else { &self.config.trackers };
            for url in s.trackers.iter().chain(defaults) {
                let list = by_tracker.entry(url.clone()).or_default();
                if !list.contains(&s.info_hash) {
                    list.push(s.info_hash);
                }
            }
        }
        // Name lookups and HTTP requests share the driver's few workers, so the UDP
        // trackers that cover the most torrents go first.
        let mut by_tracker: Vec<_> = by_tracker.into_iter().collect();
        by_tracker.sort_by_key(|(url, list)| (!url.starts_with("udp:"), Reverse(list.len())));
        let mut jobs = 0;
        for (url, list) in by_tracker {
            for chunk in list.chunks(SCRAPE_HASHES) {
                let chunk = chunk.to_vec();
                self.trackers
                    .scrape(&url, id, chunk, &mut self.rng, now, &mut self.out);
                jobs += 1;
            }
        }
        if let Some(counts) = self.scrapes.start(id, hashes, jobs, now + within) {
            self.out.emit(Event::Scraped { id, counts });
        }
        self.route_tracker_results(now);
        id
    }

    /// The totals of a kept torrent, this run's included.
    pub fn totals(&self, hash: InfoHash) -> Option<Totals> {
        self.torrents.get(&hash)?.totals(self.now)
    }

    pub fn kept(&self) -> impl Iterator<Item = InfoHash> + '_ {
        self.torrents
            .iter()
            .filter(|(_, t)| t.is_kept())
            .map(|(h, _)| *h)
    }

    /// Up to `max` peers that sent the torrent pieces that verified, the fastest first.
    pub fn good_peers(&self, hash: InfoHash, max: usize) -> Vec<SocketAddr> {
        self.torrents
            .get(&hash)
            .map_or_else(Vec::new, |t| t.good_peers(max))
    }

    /// A `Write` finished.
    pub fn written(&mut self, torrent: InfoHash, piece: u32, ok: bool) {
        if let Some(t) = self.torrents.get_mut(&torrent) {
            t.written(piece, ok);
        }
    }

    /// A `Load` finished: the bytes, or why there are none.
    pub fn loaded(&mut self, id: u64, data: Result<Vec<u8>, String>, now: Time) {
        self.now = self.now.max(now);
        let Some((hash, piece)) = self.loads.remove(&id) else {
            return;
        };
        if let Ok(bytes) = &data {
            self.traffic.cache_reads += bytes.len() as u64;
        }
        let memory = self.memory_share();
        if let Some(t) = self.torrents.get_mut(&hash) {
            t.loaded(piece, data.ok(), &mut ctx!(self, now, memory));
        }
    }

    /// The pieces a torrent's disk cache already holds, once its metadata is known;
    /// `trusted` when the cache was closed cleanly, else each is hashed before use.
    pub fn restore_cache(&mut self, torrent: InfoHash, pieces: &[u32], trusted: bool, now: Time) {
        self.now = self.now.max(now);
        let memory = self.memory_share();
        if let Some(t) = self.torrents.get_mut(&torrent) {
            t.restore_cache(pieces, trusted, &mut ctx!(self, now, memory));
        }
    }

    /// DHT nodes that answered, to hand back to `add_dht_nodes` next run.
    pub fn dht_nodes(&self) -> Vec<([u8; 20], SocketAddr)> {
        self.dht.as_ref().map_or_else(Vec::new, Dht::good_nodes)
    }

    pub fn add_dht_nodes(&mut self, nodes: impl IntoIterator<Item = ([u8; 20], SocketAddr)>) {
        if let Some(dht) = self.dht.as_mut() {
            for (id, addr) in nodes {
                dht.add_node(id, addr);
            }
        }
    }

    pub fn torrent_of(&self, stream: StreamId) -> Option<InfoHash> {
        self.streams.get(&stream).copied()
    }

    pub fn metainfo(&self, hash: InfoHash) -> Option<Arc<Metainfo>> {
        self.torrents.get(&hash)?.metainfo().cloned()
    }

    pub fn torrents(&self) -> impl Iterator<Item = InfoHash> + '_ {
        self.torrents.keys().copied()
    }

    pub fn traffic(&self) -> Traffic {
        self.torrents.values().map(Torrent::stats).fold(self.traffic, |mut sum, s| {
            sum.downloaded += s.downloaded;
            sum.uploaded += s.uploaded;
            sum.wasted += s.wasted;
            sum
        })
    }

    pub fn stats(&self, hash: InfoHash) -> Option<TorrentStats> {
        let t = self.torrents.get(&hash)?;
        let mut stats = t.stats();
        stats.seeding = t.is_seeding(&self.config, self.now);
        stats.totals = t.totals(self.now);
        Some(stats)
    }

    /// Where the stream is being read, and how many bytes from there are held in order.
    pub fn buffered(&self, stream: StreamId) -> Option<(u64, u64)> {
        self.torrents
            .get(self.streams.get(&stream)?)?
            .buffered(stream)
    }

    /// Keeps the torrent's files, all of them or those listed, in the host's download
    /// folder, carrying on from the `prior` totals of earlier runs. `Event::Completed`
    /// follows once every piece of them is written.
    pub fn keep(
        &mut self,
        hash: InfoHash,
        files: Option<Vec<usize>>,
        prior: Totals,
        now: Time,
    ) -> Result<(), Error> {
        let memory = self.memory_share();
        let t = self.torrents.get_mut(&hash).ok_or(Error::UnknownTorrent)?;
        t.unpark(&mut ctx!(self, now, memory));
        t.keep(files, prior, &mut ctx!(self, now, memory));
        self.admit(hash, now);
        self.next_tick = now;
        Ok(())
    }

    /// Starts streaming a file. `StreamReady` follows once the file is known.
    pub fn open(
        &mut self,
        hash: InfoHash,
        choice: FileChoice,
        opts: StreamOptions,
        now: Time,
    ) -> Result<StreamId, Error> {
        if !self.torrents.contains_key(&hash) {
            return Err(Error::UnknownTorrent);
        }
        let id = StreamId(self.out.id());
        self.streams.insert(id, hash);
        let memory = self.memory_share();
        let t = self.torrents.get_mut(&hash).unwrap();
        t.open(id, choice, opts, &mut ctx!(self, now, memory));
        self.admit(hash, now);
        self.lsd_due = true;
        self.next_tick = now;
        Ok(id)
    }

    /// Streams the file at `index` once `StreamFiles` asked for a choice.
    pub fn choose(&mut self, stream: StreamId, index: usize, now: Time) -> Result<(), Error> {
        let hash = *self.streams.get(&stream).ok_or(Error::UnknownStream)?;
        let memory = self.memory_share();
        let t = self.torrents.get_mut(&hash).ok_or(Error::UnknownTorrent)?;
        t.choose(stream, index, &mut ctx!(self, now, memory));
        self.next_tick = now;
        Ok(())
    }

    /// Closes the stream and returns the readers it had.
    pub fn close(&mut self, stream: StreamId) -> Vec<ReaderId> {
        let Some(hash) = self.streams.remove(&stream) else {
            return Vec::new();
        };
        let readers = self
            .torrents
            .get_mut(&hash)
            .map(|t| t.close(stream, self.now))
            .unwrap_or_default();
        for reader in &readers {
            self.readers.remove(reader);
        }
        readers
    }

    /// Which file the stream reads, once known.
    pub fn file(&self, stream: StreamId) -> Option<StreamFile> {
        self.torrents.get(self.streams.get(&stream)?)?.file(stream)
    }

    pub fn status(&self, stream: StreamId, now: Time) -> Option<StreamStatus> {
        self.torrents
            .get(self.streams.get(&stream)?)?
            .status(stream, now)
    }

    pub fn has_reader(&self, reader: ReaderId) -> bool {
        self.readers.contains_key(&reader)
    }

    pub fn reader(&mut self, stream: StreamId, now: Time) -> Result<ReaderId, Error> {
        self.open_reader(stream, false, now)
    }

    pub fn background_reader(&mut self, stream: StreamId, now: Time) -> Result<ReaderId, Error> {
        self.open_reader(stream, true, now)
    }

    fn open_reader(&mut self, stream: StreamId, background: bool, now: Time) -> Result<ReaderId, Error> {
        let hash = self.streams.get(&stream).ok_or(Error::UnknownStream)?;
        let id = ReaderId(self.out.id());
        self.readers.insert(id, stream);
        if let Some(t) = self.torrents.get_mut(hash) {
            t.add_reader(stream, id, background, now);
        }
        Ok(id)
    }

    pub fn drop_reader(&mut self, reader: ReaderId) {
        let Some(stream) = self.readers.remove(&reader) else {
            return;
        };
        if let Some(t) = self
            .streams
            .get(&stream)
            .and_then(|h| self.torrents.get_mut(h))
        {
            t.drop_reader(stream, reader);
        }
    }

    /// Up to `max` bytes of the stream's file from `offset`.
    pub fn read(&mut self, reader: ReaderId, offset: u64, max: usize, now: Time) -> Read {
        self.now = self.now.max(now);
        let Some(&stream) = self.readers.get(&reader) else {
            return Read::Failed(Failure::Closed);
        };
        let Some(&hash) = self.streams.get(&stream) else {
            return Read::Failed(Failure::Closed);
        };
        let memory = self.memory_share();
        let Some(t) = self.torrents.get_mut(&hash) else {
            return Read::Failed(Failure::Closed);
        };
        t.read(stream, reader, offset, max, &mut ctx!(self, now, memory))
    }

    // Driver input

    pub fn connected(&mut self, conn: ConnId, now: Time) {
        let memory = self.memory_share();
        if let Some(t) = self
            .routes
            .get(&conn)
            .and_then(|h| self.torrents.get_mut(h))
        {
            t.connected(conn, &mut ctx!(self, now, memory));
        }
    }

    /// The connection failed or the peer closed it.
    pub fn closed(&mut self, conn: ConnId, now: Time) {
        if self.incoming.remove(&conn).is_some() {
            return;
        }
        let memory = self.memory_share();
        if let Some(t) = self
            .routes
            .get(&conn)
            .and_then(|h| self.torrents.get_mut(h))
        {
            t.remove_peer(conn, false, &mut ctx!(self, now, memory));
        }
    }

    /// Where the next bytes read from the connection go, for one vectored read:
    /// fill the first slice before the second. `None` for a connection the session doesn't know.
    pub fn recv_bufs(&mut self, conn: ConnId) -> Option<[&mut [u8]; 2]> {
        if self.incoming.contains_key(&conn) {
            return Some([self.incoming_space(conn)?, &mut []]);
        }
        let hash = self.routes.get(&conn)?;
        self.torrents.get_mut(hash)?.recv_bufs(conn)
    }

    /// `n` bytes were read into `recv_bufs`.
    pub fn received(&mut self, conn: ConnId, n: usize, now: Time) {
        self.now = self.now.max(now);
        if self.incoming_received(conn, n, now) {
            return;
        }
        let memory = self.memory_share();
        if let Some(t) = self
            .routes
            .get(&conn)
            .and_then(|h| self.torrents.get_mut(h))
        {
            t.received(conn, n, &mut ctx!(self, now, memory));
        }
        self.drain_dht_nodes();
    }

    /// For drivers that are handed bytes rather than reading them into place.
    pub fn push(&mut self, conn: ConnId, mut data: &[u8], now: Time) {
        while !data.is_empty() {
            let Some([buf, _]) = self.recv_bufs(conn) else {
                return;
            };
            let n = buf.len().min(data.len());
            buf[..n].copy_from_slice(&data[..n]);
            self.received(conn, n, now);
            data = &data[n..];
        }
    }

    pub fn send_buf(&self, conn: ConnId) -> &[u8] {
        if let Some(unsent) = self.incoming_unsent(conn) {
            return unsent;
        }
        match self.routes.get(&conn).and_then(|h| self.torrents.get(h)) {
            Some(t) => t.send_buf(conn),
            None => &[],
        }
    }

    pub fn sent(&mut self, conn: ConnId, n: usize, now: Time) {
        if self.incoming_sent(conn, n) {
            return;
        }
        if let Some(t) = self
            .routes
            .get(&conn)
            .and_then(|h| self.torrents.get_mut(h))
        {
            t.sent(conn, n, now);
        }
    }

    pub fn datagram(&mut self, from: SocketAddr, data: &[u8], now: Time) {
        if data.starts_with(b"BT-SEARCH") {
            self.local_announce(from, data, now);
        } else if self.trackers.is_tracker(&from) {
            self.trackers
                .datagram(from, data, &self.peer_id, &mut self.rng, now, &mut self.out);
            self.route_tracker_results(now);
        } else if crate::utp::is_utp(data) {
            self.utp_datagram(from, data, now);
        } else if let Some(dht) = self.dht.as_mut() {
            dht.datagram(from, data, now, &mut self.out);
            self.route_dht_peers(now);
        }
    }

    pub fn resolved(&mut self, id: u64, addrs: &[SocketAddr], now: Time) {
        if self
            .trackers
            .resolved(id, addrs, &mut self.rng, now, &mut self.out)
        {
            self.route_tracker_results(now);
        } else if let Some(dht) = self.dht.as_mut() {
            dht.resolved(id, addrs, now, &mut self.out);
        }
    }

    /// The body of an HTTP GET, or why there is none.
    pub fn fetched(&mut self, id: u64, result: Result<Vec<u8>, String>, now: Time) {
        if let Some(hash) = self.web.remove(&id) {
            let memory = self.memory_share();
            if let Some(t) = self.torrents.get_mut(&hash) {
                t.web_fetched(id, result, &mut ctx!(self, now, memory));
            }
            return;
        }
        if self.trackers.fetched(id, result) {
            self.route_tracker_results(now);
        }
    }

    pub fn hashed(&mut self, id: u64, digest: Digest, now: Time) {
        self.now = self.now.max(now);
        let Some((hash, piece)) = self.jobs.remove(&id) else {
            return;
        };
        let memory = self.memory_share();
        if let Some(t) = self.torrents.get_mut(&hash) {
            t.hashed(piece, digest, &mut ctx!(self, now, memory));
        }
    }

    /// Whether there is a network to send on. Nothing is dialled or announced while
    /// there isn't; when it returns, every peer and tracker is tried again at once.
    pub fn set_online(&mut self, online: bool, now: Time) {
        if online == self.online {
            return;
        }
        self.online = online;
        if !online {
            return;
        }
        let memory = self.memory_share();
        let hashes: Vec<InfoHash> = self.torrents.keys().copied().collect();
        for hash in hashes {
            let t = self.torrents.get_mut(&hash).unwrap();
            t.network_back(&mut ctx!(self, now, memory));
        }
        self.next_tick = now;
    }

    /// Runs timers; call when `deadline` has passed.
    pub fn tick(&mut self, now: Time) {
        self.now = self.now.max(now);
        self.expire_incoming(now);
        let idle: Vec<InfoHash> = self
            .torrents
            .iter()
            .filter(|(_, t)| t.should_park(&self.config, now))
            .map(|(h, _)| *h)
            .collect();
        self.park_idle(&idle, now);
        self.resume_fills(now);
        self.announce_locally(now);
        let memory = self.memory_share();
        let hashes: Vec<InfoHash> = self.torrents.keys().copied().collect();
        let mut done = Vec::new();
        for hash in hashes {
            let t = self.torrents.get_mut(&hash).unwrap();
            t.tick(&mut ctx!(self, now, memory));
            if t.should_park(&self.config, now) {
                done.push(hash);
                continue;
            }
            if !self.online || t.holding() {
                continue;
            }
            for (url, mut req) in t.due_announces(now) {
                req.port = self.config.listen.unwrap_or(0);
                self.trackers
                    .announce(&url, req, &self.peer_id, &mut self.rng, now, &mut self.out);
            }
            if let Some(dht) = self.dht.as_mut() {
                if t.lookup.is_some_and(|l| !dht.is_running(l)) {
                    t.lookup_done(now);
                }
                if t.wants_lookup(now) {
                    let announce = self
                        .config
                        .listen
                        .filter(|_| self.config.dht_node && self.config.upload_rate > 0);
                    t.lookup = Some(dht.lookup(hash, announce, now, &mut self.out));
                }
            }
        }
        self.park_idle(&done, now);
        self.trackers.tick(now, &mut self.out);
        self.utp.tick(now, &mut self.out);
        self.route_utp(now);
        for (id, counts) in self.scrapes.overdue(now) {
            self.out.emit(Event::Scraped { id, counts });
        }
        if let Some(dht) = self.dht.as_mut() {
            dht.tick(now, &mut self.out);
        }
        self.route_tracker_results(now);
        self.route_dht_peers(now);
        self.drain_dht_nodes();
        let active = self.torrents.values().any(|t| t.is_busy());
        self.next_tick = now + if active { ACTIVE_TICK } else { IDLE_TICK };
    }

    /// When `tick` is next due.
    pub fn deadline(&self) -> Time {
        [
            Some(self.next_tick),
            self.trackers.deadline(),
            self.scrapes.deadline(),
            self.utp.deadline(),
            self.dht.as_ref().and_then(Dht::deadline),
            self.upload.ready_at(),
        ]
        .into_iter()
        .flatten()
        .min()
        .unwrap_or(self.next_tick)
    }

    /// The next thing for the driver to do. Work input left pending, such as
    /// handing out blocks for what arrived, runs once the queue is empty.
    pub fn poll_action(&mut self) -> Option<Action> {
        loop {
            if self.out.actions.is_empty() {
                self.run_due();
            }
            let action = self.out.actions.pop_front()?;
            let now = self.now;
            match action {
                Action::Flush(conn) if self.utp.owns(conn) => self.flush_utp(conn, now),
                Action::Close(conn) if self.utp.owns(conn) => {
                    self.utp.close(conn, now, &mut self.out)
                }
                Action::Connect { conn, addr } if self.dials_utp(conn) => {
                    self.utp
                        .connect(conn, addr, &mut self.rng, now, &mut self.out)
                }
                action => return Some(action),
            }
        }
    }

    fn run_due(&mut self) {
        let memory = self.memory_share();
        let now = self.now;
        for t in self.torrents.values_mut() {
            if t.assign_due() {
                t.assign(&mut ctx!(self, now, memory));
            }
            if t.serve_due() {
                t.serve_all(&mut ctx!(self, now, memory));
            }
        }
        self.utp.send_acks(now, &mut self.out);
    }

    pub fn poll_event(&mut self) -> Option<Event> {
        self.out.events.pop_front()
    }

    fn route_tracker_results(&mut self, now: Time) {
        let memory = self.memory_share();
        for result in self.trackers.take_scrapes() {
            if let Some((id, counts)) = self.scrapes.add(result) {
                self.out.emit(Event::Scraped { id, counts });
            }
        }
        for result in self.trackers.take_results() {
            if let Some(t) = self.torrents.get_mut(&result.torrent) {
                t.announced(&result.url, result.reply, &mut ctx!(self, now, memory));
            }
        }
    }

    fn route_dht_peers(&mut self, now: Time) {
        let Some(dht) = self.dht.as_mut() else { return };
        let found = dht.take_found();
        let memory = self.memory_share();
        for (hash, peers) in found {
            if let Some(t) = self.torrents.get_mut(&hash)
                && !t.is_private()
            {
                log::debug!("{hash}: the DHT gave {} peers", peers.len());
                t.add_peers(peers, Origin::Dht, &mut ctx!(self, now, memory));
            }
        }
    }

    fn drain_dht_nodes(&mut self) {
        if self.dht_nodes.is_empty() {
            return;
        }
        let nodes = std::mem::take(&mut self.dht_nodes);
        if let Some(dht) = self.dht.as_mut() {
            for addr in nodes.into_iter().filter(|a| a.is_ipv4()) {
                dht.add_node([0xff; 20], addr);
            }
        }
    }
}
