mod announce;
mod cache;
pub(crate) mod demand;
mod keep;
mod layers;
mod memory;
mod messages;
mod metadata;
mod peers;
pub(crate) mod pieces;
mod runtime;
mod schedule;
pub(crate) mod status;
mod streams;
mod upload;
mod verify;
mod web;

use crate::action::{Event, Failure};
use crate::ctx::Ctx;
use crate::id::{ConnId, IdMap, ReaderId, StreamId};
use crate::peer::{Origin, Peer, PeerBook, State};
use crate::rand::Rng;
use crate::store::{DiskCache, MemoryStore};
use crate::wire::{BLOCK, Message};
use crate::{Config, InfoHash, Metainfo, Source, Time};
use demand::{Stream, Want};
use keep::Keep;
pub use keep::{KeptProgress, Totals};
use layers::Layers;
use metadata::MetadataFetch;
use pieces::{Pieces, Sent};
use std::collections::{HashMap, HashSet};
use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;
pub(crate) use upload::Bucket;
use upload::Upload;
use web::WebSeeds;

const CONNECT_TIMEOUT: Duration = Duration::from_secs(3);
const HANDSHAKE_TIMEOUT: Duration = Duration::from_secs(5);
const KEEPALIVE: Duration = Duration::from_secs(90);
const SILENCE: Duration = Duration::from_secs(180);
/// A payload that has stopped arriving for this long ends the connection.
const PAYLOAD_STALL: Duration = Duration::from_secs(20);
/// A raced peer may take a block over from a writer that started this long ago.
const TAKE_OVER: Duration = Duration::from_secs(2);
const SCRATCH: usize = 2 * BLOCK as usize;
const TRIM_EVERY: Duration = Duration::from_secs(10);
const RATE_SAMPLE: Duration = Duration::from_millis(250);
/// How long an introduction lasts.
const PUNCH_WINDOW: Duration = Duration::from_secs(30);
/// Long enough without a stream that a re-open or the next file of a pack finds
/// its peers still connected.
const PARK_AFTER: Duration = Duration::from_secs(90);

pub(crate) struct Announce {
    url: String,
    next: Time,
    last: Time,
    fails: u32,
    pending: bool,
    started: bool,
    completed: bool,
}

#[derive(Debug, Clone, Default)]
pub(crate) struct Counters {
    pub downloaded: u64,
    pub uploaded: u64,
    pub wasted: u64,
    /// The part of `wasted` in pieces that failed their hash.
    pub corrupt: u64,
    pub verified: u64,
    pub hash_fails: u32,
}

/// A block of a failed piece, and its sender's address to ban it by.
struct Doubt {
    sent: Sent,
    addr: Option<SocketAddr>,
}

struct Waiter {
    reader: ReaderId,
    /// The torrent offset it waits for; `None` while the file isn't known.
    at: Option<u64>,
    since: Time,
    reported: Time,
}

/// One swarm: its peers, pieces and the streams reading it.
pub(crate) struct Torrent {
    pub hash: InfoHash,
    peer_id: [u8; 20],
    tracker_key: u32,
    name: Option<String>,
    meta: Option<Arc<Metainfo>>,
    private: bool,
    fetch: MetadataFetch,
    announces: Vec<Announce>,
    book: PeerBook,
    peers: IdMap<ConnId, Peer>,
    pieces: Option<Pieces>,
    store: MemoryStore,
    /// Its latest share of the memory budget.
    memory: u64,
    cached: DiskCache,
    cache_open: bool,
    upload: Upload,
    /// Peers a relay introduced us to, whose uTP connections we take though we don't listen.
    punching: HashMap<SocketAddr, Time>,
    keep: Option<Keep>,
    web: WebSeeds,
    parked: bool,
    last_used: Time,
    /// A stream has opened it this run.
    streamed: bool,
    /// Opens of the cache or kept files the disk hasn't answered yet.
    opening: u32,
    /// Pieces being read back from the disk cache.
    loading: HashSet<u32>,
    /// Pieces read back from a cache that wasn't closed cleanly, waiting on their hash.
    rechecks: HashMap<u32, Arc<Vec<u8>>>,
    /// Pieces to check once their v2 hashes come from peers.
    unhashed: HashSet<u32>,
    layers: Layers,
    streams: Vec<Stream>,
    wants: Vec<Want>,
    /// Pieces of `wants` a reader will reach within seconds.
    urgent: HashSet<u32>,
    wants_dirty: bool,
    assign_due: bool,
    waiters: Vec<Waiter>,
    /// Blocks of pieces that failed their hash, checked against each once it verifies.
    doubts: HashMap<u32, Vec<Doubt>>,
    scratch: Vec<u8>,
    rates_at: Time,
    trimmed: Time,
    pub lookup: Option<u64>,
    added: Time,
    first_handshake: Option<Time>,
    lookup_next: Time,
    pub stats: Counters,
}

impl Torrent {
    pub fn new(source: Source, config: &Config, rng: &mut Rng, now: Time) -> Torrent {
        let private = source.metainfo.as_ref().is_some_and(|m| m.is_private());
        let mut torrent = Torrent {
            hash: source.info_hash,
            peer_id: config.identity.peer_id(rng),
            tracker_key: rng.next_u32(),
            name: source.name.clone(),
            meta: None,
            private,
            fetch: MetadataFetch::default(),
            announces: Vec::new(),
            book: PeerBook::default(),
            peers: IdMap::default(),
            pieces: None,
            store: MemoryStore::default(),
            memory: u64::MAX,
            cached: DiskCache::default(),
            cache_open: false,
            upload: Upload::default(),
            punching: HashMap::new(),
            keep: None,
            web: WebSeeds::default(),
            parked: false,
            last_used: now,
            streamed: false,
            opening: 0,
            loading: HashSet::new(),
            rechecks: HashMap::new(),
            unhashed: HashSet::new(),
            layers: Layers::default(),
            streams: Vec::new(),
            wants: Vec::new(),
            urgent: HashSet::new(),
            wants_dirty: true,
            assign_due: false,
            waiters: Vec::new(),
            doubts: HashMap::new(),
            scratch: vec![0; SCRATCH],
            rates_at: now,
            trimmed: now,
            lookup: None,
            added: now,
            first_handshake: None,
            lookup_next: now,
            stats: Counters::default(),
        };
        torrent.merge(source, config, now);
        torrent
    }

    /// Takes trackers, peers and metainfo another add brought.
    pub fn merge(&mut self, source: Source, config: &Config, now: Time) {
        let defaults: &[String] = if self.private { &[] } else { &config.trackers };
        for url in source.trackers.iter().chain(defaults) {
            if !self.announces.iter().any(|a| a.url == *url) {
                self.announces.push(Announce {
                    url: url.clone(),
                    next: now,
                    last: Time::ZERO,
                    fails: 0,
                    pending: false,
                    started: false,
                    completed: false,
                });
            }
        }
        self.web.add(&source.web_seeds);
        for addr in source.peers.into_iter().filter(|a| !config.blocks(*a)) {
            self.book.add(addr, Origin::Hint, false);
        }
        if self.meta.is_none()
            && let Some(meta) = source.metainfo
        {
            self.private = meta.is_private();
            self.name = Some(meta.name().to_string());
            self.pieces = Some(Pieces::new(meta.clone()));
            self.meta = Some(meta);
        }
    }

    pub fn metainfo(&self) -> Option<&Arc<Metainfo>> {
        self.meta.as_ref()
    }

    pub fn is_private(&self) -> bool {
        self.private
    }

    pub fn is_active(&self) -> bool {
        !self.streams.is_empty()
    }

    /// Streaming, or fetching kept files in the background.
    pub fn is_busy(&self) -> bool {
        self.is_active() || (self.is_filling() && !self.parked)
    }

    pub fn is_parked(&self) -> bool {
        self.parked
    }

    pub fn has_all(&self) -> bool {
        self.pieces.as_ref().is_some_and(|p| p.have.is_full())
    }

    pub fn last_used(&self) -> Time {
        self.last_used
    }

    /// Kept with nothing streamed, before its files say whether there is anything left to
    /// fetch or seed: it stays off the network until they do.
    pub fn holding(&self) -> bool {
        self.keep.is_some() && !self.streamed && self.opening > 0
    }

    pub fn should_park(&self, config: &Config, now: Time) -> bool {
        !self.parked
            && self.streams.is_empty()
            && !self.is_filling()
            && !self.is_seeding(config, now)
            // A kept torrent nothing streamed has no reader to hold its peers for.
            && (now.since(self.last_used) >= PARK_AFTER || (self.is_kept() && !self.streamed))
    }

    /// Drops every connection and all it holds in memory, keeping the metainfo, the
    /// peers it knows and the disk cache's files. Trackers should hear `stop_announces`.
    pub fn park(&mut self, ctx: &mut Ctx) {
        self.parked = true;
        self.remove_all(ctx);
        for a in &mut self.announces {
            a.started = false;
        }
        if let Some(meta) = &self.meta {
            self.pieces = Some(Pieces::new(meta.clone()));
        }
        self.store = MemoryStore::default();
        self.loading.clear();
        self.rechecks.clear();
        self.unhashed.clear();
        self.layers = Layers::default();
        self.doubts.clear();
        self.close_cache(ctx);
        self.wants_dirty = true;
    }

    pub fn unpark(&mut self, ctx: &mut Ctx) {
        if !self.parked {
            return;
        }
        self.parked = false;
        for a in &mut self.announces {
            a.next = ctx.now;
            a.fails = 0;
        }
        self.lookup_next = ctx.now;
        self.book.wake_all();
        self.open_cache(ctx);
        self.dial(ctx);
        self.wants_dirty = true;
    }

    pub fn assign_due(&self) -> bool {
        self.assign_due
    }

    pub fn tick(&mut self, ctx: &mut Ctx) {
        if self.parked {
            return;
        }
        let now = ctx.now;
        if let Some(k) = &mut self.keep
            && k.check(&self.cached)
        {
            log::debug!("{}: every kept piece written", self.hash);
            self.upload.seeding_since = Some(now);
            ctx.out.emit(Event::Completed { torrent: self.hash });
        }
        // Nothing to dial for yet, or at all.
        if self.should_park(ctx.config, now) || self.holding() {
            return;
        }
        let late: Vec<ConnId> = self
            .peers
            .values()
            .filter(|p| match p.state {
                // A web seed says nothing between its fetches.
                _ if p.is_web() => false,
                State::Connecting => now.since(p.started) > CONNECT_TIMEOUT,
                State::Handshaking => now.since(p.started) > HANDSHAKE_TIMEOUT,
                State::Active if p.framer.payload().is_some() => {
                    now.since(p.last_recv) > PAYLOAD_STALL
                }
                State::Active => now.since(p.last_recv) > SILENCE,
            })
            .map(|p| p.conn)
            .collect();
        for conn in late {
            self.remove_peer(conn, true, ctx);
        }
        for p in self.peers.values_mut().filter(|p| p.is_active()) {
            if now.since(p.last_send) > KEEPALIVE {
                p.send(&Message::KeepAlive, ctx.out);
            }
        }
        let elapsed = now.since(self.rates_at);
        if elapsed >= RATE_SAMPLE {
            self.rates_at = now;
            for p in self.peers.values_mut() {
                p.rate.sample(elapsed);
                p.up.sample(elapsed);
                p.resize_pipeline();
            }
            if self.check_runway(now) {
                self.widen(ctx);
            }
        }
        if self.meta.is_none() {
            let asking: Vec<ConnId> = self
                .peers
                .values()
                .filter(|p| p.is_active())
                .map(|p| p.conn)
                .collect();
            for conn in asking {
                self.ask_metadata(conn, ctx);
            }
        }
        self.refresh_wants(ctx.memory);
        let starting = self.starting();
        if let Some(pieces) = self.pieces.as_mut() {
            schedule::expire(&mut self.peers, pieces, now);
            if !self.wants.is_empty() {
                let confirm = self.streams.iter().any(|s| !s.opts.verified_only);
                schedule::race(
                    &mut self.peers,
                    pieces,
                    &self.wants,
                    starting,
                    confirm,
                    now,
                    ctx.out,
                );
            }
        }
        self.fetch_web(ctx);
        self.ask_layers(ctx);
        if now.since(self.trimmed) >= TRIM_EVERY {
            self.trimmed = now;
            self.trim(ctx);
        }
        self.book.tick(now);
        self.dial(ctx);
        self.assign(ctx);
        self.report_waits(now);
        self.report_verdicts(now, ctx.out);
        self.punching.retain(|_, at| now.since(*at) < PUNCH_WINDOW);
        self.recheck_kept(ctx);
        self.announce_holdings(ctx);
        self.rechoke(ctx);
        self.serve_all(ctx);
        self.exchange_peers(ctx);
        self.drop_seeds(ctx);
        self.report_readable(ctx);
    }

    pub fn stats(&self) -> TorrentStats {
        let pieces = self.pieces.as_ref();
        TorrentStats {
            name: self.name.clone(),
            metadata: self.meta.is_some(),
            known_peers: self.book.known(),
            connecting: self
                .peers
                .values()
                .filter(|p| p.state != State::Active)
                .count(),
            connected: self.peers.values().filter(|p| p.is_active()).count(),
            unchoked: self
                .peers
                .values()
                .filter(|p| p.is_active() && !p.choking_us)
                .count(),
            sending: self.peers.values().filter(|p| p.rate.get() > 0.0).count(),
            seeds: pieces.map_or(0, |pc| {
                self.peers
                    .values()
                    .filter(|p| p.holdings.is_seed(pc.count()))
                    .count()
            }),
            down_rate: self.peers.values().map(|p| p.rate.get()).sum(),
            downloaded: self.stats.downloaded,
            wasted: self.stats.wasted,
            verified: self.stats.verified,
            hash_fails: self.stats.hash_fails,
            pieces: pieces.map_or(0, |p| p.count()),
            held: pieces.map_or(0, |p| p.have.count()),
            piece_length: self.meta.as_ref().map_or(0, |m| m.piece_length()),
            memory: self.store.bytes() + pieces.map_or(0, |p| p.partial_bytes() + p.pool_bytes()),
            uploaded: self.stats.uploaded,
            up_rate: self.peers.values().map(|p| p.up.get()).sum(),
            seeding: false,
            parked: self.parked,
            kept: self.keep.as_ref().map(|k| k.progress(&self.cached)),
            totals: None,
        }
    }

    pub fn file(&self, stream: StreamId) -> Option<StreamFile> {
        let s = self.streams.iter().find(|s| s.id == stream)?;
        if s.failed {
            return Some(StreamFile::Failed(Failure::NoFile));
        }
        let (Some(f), Some(meta)) = (s.file, self.meta.as_ref()) else {
            return Some(StreamFile::Pending);
        };
        Some(StreamFile::Ready {
            index: f.index,
            name: meta.files()[f.index].name().to_string(),
            length: f.length,
        })
    }

    /// Where the stream is being read, and how many bytes from there are held in order.
    pub fn buffered(&self, stream: StreamId) -> Option<(u64, u64)> {
        let s = self.streams.iter().find(|s| s.id == stream)?;
        let (f, meta) = (s.file?, self.meta.as_ref()?);
        let pos = s.positions()[0].min(f.length);
        let mut at = f.offset + pos;
        let end = f.offset + f.length;
        while at < end {
            let piece = meta.piece_at(at);
            let base = meta.piece_offset(piece);
            if self.holds(piece) {
                at = base + meta.piece_size(piece) as u64;
                continue;
            }
            if let Some(h) = self.store.get(piece)
                && h.contains((at - base) as u32)
            {
                at = base + h.end() as u64;
            }
            break;
        }
        Some((pos, at.min(end) - (f.offset + pos)))
    }
}

fn wait(waiters: &mut Vec<Waiter>, reader: ReaderId, at: Option<u64>, now: Time) {
    match waiters.iter_mut().find(|w| w.reader == reader) {
        Some(w) if w.at == at => {}
        Some(w) => {
            w.at = at;
            w.since = now;
        }
        None => waiters.push(Waiter {
            reader,
            at,
            since: now,
            reported: Time::ZERO,
        }),
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum StreamFile {
    /// The torrent's metadata hasn't arrived.
    Pending,
    Ready {
        index: usize,
        name: String,
        length: u64,
    },
    Failed(Failure),
}

#[derive(Debug, Clone, Default)]
pub struct TorrentStats {
    pub name: Option<String>,
    pub metadata: bool,
    pub known_peers: usize,
    pub connecting: usize,
    pub connected: usize,
    pub unchoked: usize,
    pub sending: usize,
    pub seeds: usize,
    /// Bytes a second, all peers.
    pub down_rate: f64,
    pub downloaded: u64,
    pub wasted: u64,
    pub verified: u64,
    pub hash_fails: u32,
    pub pieces: u32,
    pub held: u32,
    pub piece_length: u32,
    pub memory: u64,
    pub uploaded: u64,
    /// Bytes a second, all peers.
    pub up_rate: f64,
    /// Staying connected to send to peers: see `Config::seed_ratio` and `Config::seed_cached`.
    pub seeding: bool,
    /// Holding no connections and nothing in memory until a stream is opened.
    pub parked: bool,
    pub kept: Option<KeptProgress>,
    /// A kept torrent's totals across runs; `downloaded` and `uploaded` above are this run's.
    pub totals: Option<Totals>,
}
