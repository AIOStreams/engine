pub(crate) mod demand;
mod keep;
mod layers;
mod metadata;
pub(crate) mod pieces;
mod schedule;
pub(crate) mod status;
mod upload;
mod web;

use crate::action::{Action, Digest, Event, Failure, Read};
use crate::ctx::Ctx;
use crate::discovery::tracker::{AnnounceEvent, AnnounceReply, AnnounceRequest};
use crate::id::{ConnId, IdMap, ReaderId, StreamId};
use crate::metainfo::Check;
use crate::peer::{Origin, Peer, PeerBook, State};
use crate::store::{Chunk, DiskCache, MemoryStore};
use crate::wire::holepunch::{Holepunch, Refusal};
use crate::wire::metadata::{MetadataMessage, PIECE_SIZE};
use crate::wire::mse;
use crate::wire::{
    BLOCK, BlockRef, ExtHandshake, Frame, Handshake, LT_DONTHAVE, Message, Ours, UT_HOLEPUNCH,
    UT_METADATA, UT_PEX, pex,
};
use crate::{Config, FileChoice, InfoHash, Metainfo, Source, Time};
use demand::{FileSpan, Reader, Stream, StreamOptions, Want};
use keep::Keep;
pub use keep::{KeptProgress, Totals};
use layers::Layers;
use metadata::MetadataFetch;
use pieces::{Delivery, Pieces, Sent, Write};
use std::collections::{HashMap, HashSet};
use std::net::SocketAddr;
use std::ops::Range;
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
const WAIT_REPORT: Duration = Duration::from_secs(1);
const SCRATCH: usize = 2 * BLOCK as usize;
/// A reader waiting this long means the swarm needs widening.
const WAITING: Duration = Duration::from_secs(1);
const TRIM_EVERY: Duration = Duration::from_secs(10);
/// How long a peer has to show its rate before it can be trimmed.
const SETTLE: Duration = Duration::from_secs(20);
const RATE_SAMPLE: Duration = Duration::from_millis(250);
const LOOKUP_EVERY: Duration = Duration::from_secs(300);
/// How long an introduction lasts.
const PUNCH_WINDOW: Duration = Duration::from_secs(30);
/// Connections a peer on the local network may take beyond the usual count.
const LOCAL_EXTRA: usize = 8;
/// Pieces of kept files read back and hashed at once after an unclean stop.
const RECHECKS: usize = 2;
/// Pieces of kept files fetched at once in the background.
const MIN_FILL: usize = 2;
const MAX_FILL: usize = 32;
/// Smallest saving worth copying a held piece's remaining bytes for.
const MIN_TRIM: u64 = 1 << 20;
/// Long enough without a stream that a re-open or the next file of a pack finds
/// its peers still connected.
const PARK_AFTER: Duration = Duration::from_secs(90);
const MIN_ANNOUNCE: Duration = Duration::from_secs(120);
const MAX_ANNOUNCE: Duration = Duration::from_secs(1800);
const ANNOUNCE_RETRY: Duration = Duration::from_secs(60);
const NUMWANT: u32 = 200;
/// What we tell trackers is left before the size is known, so they don't treat us as a seed.
const UNKNOWN_LEFT: u64 = 1 << 34;

pub(crate) struct Announce {
    url: String,
    next: Time,
    last: Time,
    fails: u32,
    pending: bool,
    started: bool,
}

#[derive(Debug, Clone, Default)]
pub(crate) struct Counters {
    pub downloaded: u64,
    pub uploaded: u64,
    pub wasted: u64,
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
    name: Option<String>,
    meta: Option<Arc<Metainfo>>,
    private: bool,
    fetch: MetadataFetch,
    announces: Vec<Announce>,
    book: PeerBook,
    peers: IdMap<ConnId, Peer>,
    pieces: Option<Pieces>,
    store: MemoryStore,
    cached: DiskCache,
    cache_open: bool,
    upload: Upload,
    /// Peers a relay introduced us to, whose uTP connections we take though we don't listen.
    punching: HashMap<SocketAddr, Time>,
    keep: Option<Keep>,
    web: WebSeeds,
    parked: bool,
    last_used: Time,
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
    pub fn new(source: Source, config: &Config, now: Time) -> Torrent {
        let private = source.metainfo.as_ref().is_some_and(|m| m.is_private());
        let mut torrent = Torrent {
            hash: source.info_hash,
            name: source.name.clone(),
            meta: None,
            private,
            fetch: MetadataFetch::default(),
            announces: Vec::new(),
            book: PeerBook::default(),
            peers: IdMap::default(),
            pieces: None,
            store: MemoryStore::default(),
            cached: DiskCache::default(),
            cache_open: false,
            upload: Upload::default(),
            punching: HashMap::new(),
            keep: None,
            web: WebSeeds::default(),
            parked: false,
            last_used: now,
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

    pub fn last_used(&self) -> Time {
        self.last_used
    }

    pub fn should_park(&self, config: &Config, now: Time) -> bool {
        !self.parked
            && self.streams.is_empty()
            && !self.is_filling()
            && !self.is_seeding(config, now)
            && now.since(self.last_used) >= PARK_AFTER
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

    // Discovery

    fn announce_request(&self, event: AnnounceEvent) -> AnnounceRequest {
        let left = match &self.meta {
            Some(meta) => meta.length().saturating_sub(self.stats.verified),
            None => UNKNOWN_LEFT,
        };
        AnnounceRequest {
            info_hash: self.hash,
            downloaded: self.stats.downloaded,
            uploaded: self.stats.uploaded,
            left,
            event,
            numwant: NUMWANT,
            port: 0,
        }
    }

    pub fn due_announces(&mut self, now: Time) -> Vec<(String, AnnounceRequest)> {
        let mut due = Vec::new();
        if self.parked {
            return due;
        }
        for i in 0..self.announces.len() {
            let a = &self.announces[i];
            if a.pending || a.next > now {
                continue;
            }
            let event = if a.started {
                AnnounceEvent::None
            } else {
                AnnounceEvent::Started
            };
            due.push((a.url.clone(), self.announce_request(event)));
            self.announces[i].pending = true;
            self.announces[i].last = now;
        }
        due
    }

    /// Tells the trackers that heard from us that we have left.
    pub fn stop_announces(&self) -> Vec<(String, AnnounceRequest)> {
        let started = self.announces.iter().filter(|a| a.started);
        started
            .map(|a| (a.url.clone(), self.announce_request(AnnounceEvent::Stopped)))
            .collect()
    }

    pub fn announced(&mut self, url: &str, reply: Result<AnnounceReply, String>, ctx: &mut Ctx) {
        let Some(a) = self.announces.iter_mut().find(|a| a.url == url) else {
            return;
        };
        a.pending = false;
        if self.parked {
            return;
        }
        match reply {
            Ok(reply) => {
                a.started = true;
                a.fails = 0;
                let interval = reply
                    .interval
                    .map_or(MAX_ANNOUNCE, |s| Duration::from_secs(s as u64));
                a.next = ctx.now + interval.clamp(MIN_ANNOUNCE, MAX_ANNOUNCE);
                log::debug!(
                    "{}: {url} gave {} peers ({:?} seeders, {:?} leechers)",
                    self.hash,
                    reply.peers.len(),
                    reply.seeders,
                    reply.leechers
                );
                self.add_peers(reply.peers, Origin::Tracker, ctx);
            }
            Err(why) => {
                a.fails += 1;
                a.next = ctx.now + ANNOUNCE_RETRY * (1 << a.fails.min(5));
                log::debug!("{}: {url} failed: {why}", self.hash);
            }
        }
    }

    pub fn wants_lookup(&self, now: Time) -> bool {
        !self.private && !self.parked && self.lookup.is_none() && now >= self.lookup_next
    }

    pub fn lookup_done(&mut self, now: Time) {
        self.lookup = None;
        self.lookup_next = now + LOOKUP_EVERY;
    }

    /// The network is back: every peer waiting out a retry is tried again now.
    pub fn network_back(&mut self, ctx: &mut Ctx) {
        self.book.wake_all();
        self.widen(ctx);
    }

    /// Dials up to the starting count, asks trackers again and repeats the DHT lookup.
    fn widen(&mut self, ctx: &mut Ctx) {
        let now = ctx.now;
        for a in &mut self.announces {
            if !a.pending && now.since(a.last) >= MIN_ANNOUNCE {
                a.next = now;
            }
        }
        if self.lookup.is_none() {
            self.lookup_next = now;
        }
        log::debug!("{}: struggling, looking for more peers", self.hash);
        self.dial(ctx);
    }

    pub fn add_peers(
        &mut self,
        addrs: impl IntoIterator<Item = SocketAddr>,
        origin: Origin,
        ctx: &mut Ctx,
    ) {
        for addr in addrs {
            if (addr.is_ipv6() && !ctx.config.ipv6) || ctx.config.blocks(addr) {
                continue;
            }
            self.book.add(addr, origin, false);
        }
        self.dial(ctx);
    }

    /// Peers to hold: many while a stream starts or a reader waits, fewer once data flows.
    fn peer_target(&self, config: &Config, now: Time) -> usize {
        let waiting = self.waiters.iter().any(|w| now.since(w.since) > WAITING);
        if self.starting() || waiting || self.streams.iter().any(|s| s.struggling) {
            config.start_peers
        } else {
            config.steady_peers
        }
    }

    fn dial(&mut self, ctx: &mut Ctx) {
        if !ctx.online || self.parked {
            return;
        }
        self.start_web(ctx);
        let target = self.peer_target(ctx.config, ctx.now);
        while self.peers.len() < target && *ctx.half_open < ctx.config.half_open {
            let Some(dial) = self.book.next() else {
                break;
            };
            let addr = dial.addr;
            let conn = ConnId(ctx.out.id());
            let mut peer = Peer::new(conn, addr, ctx.now);
            peer.encrypted = dial.encrypt || ctx.config.encrypt_first;
            peer.utp = dial.utp || ctx.config.utp_only;
            self.peers.insert(conn, peer);
            ctx.routes.insert(conn, self.hash);
            *ctx.half_open += 1;
            ctx.out.act(Action::Connect { conn, addr });
        }
    }

    // Connections

    pub fn connected(&mut self, conn: ConnId, ctx: &mut Ctx) {
        let Some(p) = self.peers.get_mut(&conn) else {
            return;
        };
        if p.state != State::Connecting {
            return;
        }
        *ctx.half_open -= 1;
        p.state = State::Handshaking;
        p.started = ctx.now;
        let h = Handshake {
            reserved: Handshake::OURS,
            info_hash: self.hash,
            peer_id: *ctx.peer_id,
        };
        if p.encrypted {
            let mut ia = Vec::new();
            h.write(&mut ia);
            let provide = mse::PLAINTEXT | mse::RC4;
            let (initiator, first) = mse::Initiator::start(self.hash, ia, provide, ctx.rng);
            p.mse = Some(Box::new(initiator));
            p.send_raw(&first, ctx.out);
        } else {
            p.send_with(ctx.out, |buf| h.write(buf));
        }
    }

    /// Takes a connection a peer opened. `unsent` goes out first, as it is; `first` holds
    /// what the peer sent, its handshake first. False when there is no room for it.
    pub fn adopt(
        &mut self,
        conn: ConnId,
        addr: SocketAddr,
        cipher: Option<mse::Cipher>,
        unsent: &[u8],
        first: &[u8],
        ctx: &mut Ctx,
    ) -> bool {
        let room = ctx.config.start_peers + if is_local(addr) { LOCAL_EXTRA } else { 0 };
        if self.parked || self.peers.len() >= room || self.book.is_banned(addr) {
            return false;
        }
        let mut p = Peer::new(conn, addr, ctx.now);
        p.state = State::Handshaking;
        p.incoming = true;
        p.encrypted = cipher.is_some();
        if !unsent.is_empty() {
            p.send_raw(unsent, ctx.out);
        }
        p.cipher = cipher;
        let space = p.framer.space();
        if space.len() < first.len() {
            return false;
        }
        space[..first.len()].copy_from_slice(first);
        p.framer.filled(first.len());
        self.peers.insert(conn, p);
        ctx.routes.insert(conn, self.hash);
        self.process(conn, ctx);
        true
    }

    /// Forgets a connection; `close` asks the driver to close it too.
    pub fn remove_peer(&mut self, conn: ConnId, close: bool, ctx: &mut Ctx) {
        let Some(p) = self.peers.remove(&conn) else {
            return;
        };
        ctx.routes.remove(&conn);
        if p.state == State::Connecting {
            *ctx.half_open -= 1;
        }
        if let Some(pieces) = self.pieces.as_mut() {
            for r in &p.inflight {
                pieces.release(r.piece, r.block, conn);
            }
            if let Some((piece, block)) = p.writing {
                pieces.abort_write(piece, block, conn);
            }
            if p.holdings.is_all() {
                pieces.seeds = pieces.seeds.saturating_sub(1);
            } else {
                for piece in p.holdings.ones(pieces.count()) {
                    pieces.remove_availability(piece);
                }
            }
        }
        self.fetch.forget(conn);
        self.layers.forget(conn);
        if let Some(web) = &p.web {
            if p.bad_pieces > 0 {
                self.web.drop(&web.url);
            }
            self.web.forget(conn);
            return self.dial(ctx);
        }
        if !close && p.state == State::Handshaking && !p.encrypted {
            self.book.retry_encrypted(p.addr);
        }
        if p.state == State::Connecting && !p.utp && ctx.config.utp {
            self.book.retry_utp(p.addr);
        }
        if p.state == State::Connecting && p.utp {
            self.ask_introduction(p.addr, ctx);
        }
        if p.good_pieces > 0 && p.bad_pieces == 0 {
            self.book.mark_good(p.addr);
        }
        self.book.ended(p.addr, p.state == State::Active, ctx.now);
        if close {
            ctx.out.act(Action::Close(conn));
        }
        self.dial(ctx);
    }

    /// Neither TCP nor uTP reached it: the peer that told us of it may introduce us.
    fn ask_introduction(&mut self, addr: SocketAddr, ctx: &mut Ctx) {
        let Some(relay) = self.book.take_relay(addr) else {
            return;
        };
        let Some(r) = self.peers.get_mut(&relay).filter(|r| r.is_active()) else {
            return;
        };
        let id = r.ext.as_ref().map_or(0, |e| e.ut_holepunch);
        if id != 0 {
            log::debug!("{}: asking {} to introduce us to {addr}", self.hash, r.addr);
            let message = Holepunch::Rendezvous(addr).write();
            r.send(&Message::Extended(id, message), ctx.out);
        }
    }

    /// A peer asks us to introduce it to one we're connected to: both are told to
    /// connect to the other.
    fn introduce(&mut self, asker: ConnId, target: SocketAddr, ctx: &mut Ctx) {
        let Some(a) = self.peers.get(&asker) else {
            return;
        };
        let asker_addr = a.listen_addr().unwrap_or(a.addr);
        let found = self
            .peers
            .values()
            .find(|p| p.is_active() && p.listen_addr() == Some(target))
            .map(|p| (p.conn, p.ext.as_ref().map_or(0, |e| e.ut_holepunch)));
        let refusal = match found {
            _ if target == asker_addr || target == a.addr => Refusal::NoSelf,
            None => Refusal::NotConnected,
            Some((_, 0)) => Refusal::NoSupport,
            Some((other, id)) => {
                if let Some(p) = self.peers.get_mut(&other) {
                    let message = Holepunch::Connect(asker_addr).write();
                    p.send(&Message::Extended(id, message), ctx.out);
                }
                self.reply_holepunch(asker, Holepunch::Connect(target), ctx);
                return;
            }
        };
        self.reply_holepunch(asker, Holepunch::Error(target, refusal), ctx);
    }

    fn reply_holepunch(&mut self, conn: ConnId, message: Holepunch, ctx: &mut Ctx) {
        if let Some(p) = self.peers.get_mut(&conn) {
            let id = p.ext.as_ref().map_or(0, |e| e.ut_holepunch);
            if id != 0 {
                p.send(&Message::Extended(id, message.write()), ctx.out);
            }
        }
    }

    pub fn expects(&self, addr: SocketAddr, now: Time) -> bool {
        self.punching
            .get(&addr)
            .is_some_and(|at| now.since(*at) < PUNCH_WINDOW)
    }

    pub fn good_peers(&self, max: usize) -> Vec<SocketAddr> {
        let mut live: Vec<&Peer> = self
            .peers
            .values()
            .filter(|p| p.good_pieces > 0 && p.bad_pieces == 0 && !p.is_web())
            .collect();
        live.sort_by(|a, b| b.rate.get().total_cmp(&a.rate.get()));
        let mut out: Vec<SocketAddr> = live.iter().map(|p| p.addr).collect();
        for addr in self.book.good() {
            if out.len() >= max {
                break;
            }
            if !out.contains(&addr) {
                out.push(addr);
            }
        }
        out.truncate(max);
        out
    }

    pub fn dials_utp(&self, conn: ConnId) -> bool {
        self.peers
            .get(&conn)
            .is_some_and(|p| p.utp && p.state == State::Connecting)
    }

    pub fn remove_all(&mut self, ctx: &mut Ctx) {
        let conns: Vec<ConnId> = self.peers.keys().copied().collect();
        for conn in conns {
            self.remove_peer(conn, true, ctx);
        }
    }

    pub fn send_buf(&self, conn: ConnId) -> &[u8] {
        self.peers.get(&conn).map_or(&[], |p| p.send_buf())
    }

    pub fn sent(&mut self, conn: ConnId, n: usize, now: Time) {
        if let Some(p) = self.peers.get_mut(&conn) {
            p.sent(n, now);
            self.upload.serve_due |= p.send_buf().is_empty() && !p.asked.is_empty();
        }
    }

    pub fn serve_due(&self) -> bool {
        self.upload.serve_due
    }

    /// Where the next bytes from the connection go, in order: the rest of a
    /// block's payload in its piece, then the framer for what follows it.
    pub fn recv_bufs(&mut self, conn: ConnId) -> Option<[&mut [u8]; 2]> {
        let Torrent {
            peers,
            pieces,
            scratch,
            ..
        } = self;
        let p = peers.get_mut(&conn)?;
        if let Some(mse) = p.mse.as_mut() {
            return Some([mse.space(), &mut []]);
        }
        let Some((block, done)) = p.framer.payload() else {
            return Some([p.framer.space(), &mut []]);
        };
        let rest = (block.length - done) as usize;
        if let Some((_, _, copy)) = p.copy.as_mut() {
            let first = &mut copy[done as usize..];
            let then = if first.len() == rest {
                p.framer.space()
            } else {
                &mut []
            };
            return Some([first, then]);
        }
        let region = match p.writing {
            Some((piece, index)) => pieces
                .as_mut()
                .and_then(|pieces| pieces.region(piece, index)),
            None => None,
        };
        let first = match region {
            Some(region) => &mut region[done as usize..],
            None => {
                p.writing = None;
                &mut scratch[..rest.min(SCRATCH)]
            }
        };
        let then = if first.len() == rest {
            p.framer.space()
        } else {
            &mut []
        };
        Some([first, then])
    }

    /// `n` bytes landed in `recv_bufs`.
    pub fn received(&mut self, conn: ConnId, mut n: usize, ctx: &mut Ctx) {
        let Some(p) = self.peers.get_mut(&conn) else {
            return;
        };
        p.last_recv = ctx.now;
        if p.mse.is_some() {
            return self.negotiated(conn, n, ctx);
        }
        if let Some(mut cipher) = p.cipher.take() {
            if let Some([first, then]) = self.recv_bufs(conn) {
                let k = n.min(first.len());
                cipher.recv.apply(&mut first[..k]);
                cipher.recv.apply(&mut then[..n - k]);
            }
            let Some(p) = self.peers.get_mut(&conn) else {
                return;
            };
            p.cipher = Some(cipher);
        }
        let Some(p) = self.peers.get_mut(&conn) else {
            return;
        };
        if let Some((block, done)) = p.framer.payload() {
            let payload = n.min((block.length - done) as usize);
            n -= payload;
            if let Some(block) = p.framer.payload_filled(payload) {
                self.block_done(conn, block, ctx);
            }
        }
        if n > 0
            && let Some(p) = self.peers.get_mut(&conn)
        {
            p.framer.filled(n);
        }
        self.process(conn, ctx);
        self.report_readable(ctx);
        self.assign_due = true;
    }

    /// Bytes of the encryption handshake arrived.
    fn negotiated(&mut self, conn: ConnId, n: usize, ctx: &mut Ctx) {
        let Some(p) = self.peers.get_mut(&conn) else {
            return;
        };
        let Some(mse) = p.mse.as_mut() else {
            return;
        };
        match mse.filled(n) {
            Ok(mse::Step::More) => {}
            Ok(mse::Step::Send(bytes)) => p.send_raw(&bytes, ctx.out),
            Ok(mse::Step::Done(done)) => {
                log::debug!(
                    "{}: encrypted with {}, {} after",
                    self.hash,
                    p.addr,
                    if done.cipher.is_some() {
                        "rc4"
                    } else {
                        "plaintext"
                    }
                );
                p.mse = None;
                p.cipher = done.cipher;
                let space = p.framer.space();
                let k = done.rest.len().min(space.len());
                space[..k].copy_from_slice(&done.rest[..k]);
                p.framer.filled(k);
                self.process(conn, ctx);
            }
            Err(why) => {
                log::debug!("{}: encryption with {} failed: {why}", self.hash, p.addr);
                self.remove_peer(conn, true, ctx);
            }
        }
    }

    pub fn assign_due(&self) -> bool {
        self.assign_due
    }

    fn process(&mut self, conn: ConnId, ctx: &mut Ctx) {
        loop {
            let Some(p) = self.peers.get_mut(&conn) else {
                return;
            };
            if p.framer.payload().is_some() {
                return;
            }
            let result = match p.framer.next() {
                Ok(None) => return,
                Ok(Some(Frame::Handshake(h))) => self.on_handshake(conn, h, ctx),
                Ok(Some(Frame::Message(m))) => self.on_message(conn, m, ctx),
                Ok(Some(Frame::Block(b))) => {
                    self.on_block(conn, b, ctx);
                    Ok(())
                }
                Err(e) => Err(match e {
                    crate::Error::Protocol(why) => why,
                    _ => "bad frame",
                }),
            };
            if let Err(why) = result {
                log::debug!(
                    "{}: dropping {}: {why}",
                    self.hash,
                    self.peers
                        .get(&conn)
                        .map_or_else(String::new, |p| p.addr.to_string())
                );
                self.remove_peer(conn, true, ctx);
                return;
            }
        }
    }

    fn on_handshake(
        &mut self,
        conn: ConnId,
        h: Handshake,
        ctx: &mut Ctx,
    ) -> Result<(), &'static str> {
        if h.info_hash != self.hash {
            return Err("wrong info hash");
        }
        if h.peer_id == *ctx.peer_id {
            return Err("connected to ourselves");
        }
        let metadata_size = self.meta.as_ref().map(|m| m.info_bytes().len() as u32);
        let Some(p) = self.peers.get_mut(&conn) else {
            return Ok(());
        };
        self.first_handshake.get_or_insert(ctx.now);
        if p.incoming {
            let ours = Handshake {
                reserved: Handshake::OURS,
                info_hash: self.hash,
                peer_id: *ctx.peer_id,
            };
            p.send_with(ctx.out, |buf| ours.write(buf));
        }
        p.peer_id = h.peer_id;
        p.fast = h.fast();
        p.state = State::Active;
        self.send_holdings(conn, ctx);
        let Some(p) = self.peers.get_mut(&conn) else {
            return Ok(());
        };
        if h.extensions() {
            let payload = ExtHandshake::ours(Ours {
                client: &ctx.config.client,
                reqq: ctx.config.reqq,
                metadata_size,
                listen: ctx.config.listen,
                private: self.private,
            });
            p.send(&Message::Extended(0, payload), ctx.out);
        }
        p.am_interested = true;
        p.send(&Message::Interested, ctx.out);
        self.ask_layers(ctx);
        Ok(())
    }

    fn on_message(&mut self, conn: ConnId, m: Message, ctx: &mut Ctx) -> Result<(), &'static str> {
        match m {
            Message::Request(b) => return Ok(self.on_request(conn, b, ctx)),
            Message::Cancel(b) => return Ok(self.on_cancel(conn, b)),
            Message::HashRequest(ask) => {
                self.on_hash_request(conn, ask, ctx);
                return Ok(());
            }
            Message::Hashes(ask, hashes) => {
                self.on_hashes(conn, ask, hashes, ctx);
                return Ok(());
            }
            Message::HashReject(ask) => {
                self.on_hash_reject(conn, ask, ctx);
                return Ok(());
            }
            _ => {}
        }
        let count = self.pieces.as_ref().map(|p| p.count());
        let Torrent {
            peers,
            pieces,
            upload,
            ..
        } = self;
        let Some(p) = peers.get_mut(&conn) else {
            return Ok(());
        };
        match m {
            Message::Choke => {
                p.choking_us = true;
                if let Some(pieces) = pieces.as_mut() {
                    for r in p.inflight.drain(..) {
                        pieces.release(r.piece, r.block, conn);
                    }
                }
            }
            Message::Unchoke => {
                if p.choking_us {
                    p.choking_us = false;
                    p.unchoked_at = Some(ctx.now);
                }
            }
            Message::Have(piece) => {
                if count.is_some_and(|n| piece >= n) {
                    return Err("have for a piece out of range");
                }
                if p.holdings.have(piece, count)
                    && let Some(pieces) = pieces.as_mut()
                {
                    pieces.add_availability(piece);
                }
            }
            Message::Bitfield(bytes) => {
                if !p.holdings.set_bitfield(&bytes, count) {
                    return Err("bitfield of the wrong size");
                }
                if let Some(pieces) = pieces.as_mut() {
                    for piece in p.holdings.ones(pieces.count()) {
                        pieces.add_availability(piece);
                    }
                }
            }
            Message::HaveAll => {
                if !p.holdings.is_all() {
                    p.holdings.set_all();
                    if let Some(pieces) = pieces.as_mut() {
                        pieces.seeds += 1;
                    }
                }
            }
            Message::Interested => {
                p.interested = true;
                upload.rechoke_due |= !p.unchoked;
                upload.serve_due |= !p.unchoked;
            }
            Message::NotInterested => {
                p.interested = false;
                upload.rechoke_due |= p.unchoked;
            }
            Message::Reject(b) => {
                let index = b.offset / BLOCK;
                if p.unqueue(b.piece, index).is_some()
                    && let Some(pieces) = pieces.as_mut()
                {
                    pieces.release(b.piece, index, conn);
                }
            }
            Message::Port(port) => {
                if port != 0 {
                    ctx.dht_nodes.push(SocketAddr::new(p.addr.ip(), port));
                }
            }
            Message::Extended(id, payload) => return self.on_extended(conn, id, &payload, ctx),
            Message::KeepAlive
            | Message::Request(_)
            | Message::Cancel(_)
            | Message::Suggest(_)
            | Message::HaveNone
            | Message::AllowedFast(_)
            | Message::HashRequest(_)
            | Message::Hashes(..)
            | Message::HashReject(_)
            | Message::Unknown(_) => {}
        }
        Ok(())
    }

    fn on_extended(
        &mut self,
        conn: ConnId,
        id: u8,
        payload: &[u8],
        ctx: &mut Ctx,
    ) -> Result<(), &'static str> {
        match id {
            UT_HOLEPUNCH if !self.private => {
                match Holepunch::parse(payload).ok_or("bad holepunch message")? {
                    Holepunch::Rendezvous(target) => self.introduce(conn, target, ctx),
                    Holepunch::Connect(addr) => {
                        log::debug!("{}: introduced to {addr}", self.hash);
                        self.punching.insert(addr, ctx.now);
                        self.book.punch(addr);
                        self.dial(ctx);
                    }
                    Holepunch::Error(addr, why) => {
                        log::debug!("{}: no introduction to {addr}: {why:?}", self.hash);
                    }
                }
            }
            LT_DONTHAVE => {
                let piece = <[u8; 4]>::try_from(payload).map_err(|_| "bad donthave message")?;
                let piece = u32::from_be_bytes(piece);
                if let (Some(p), Some(pieces)) = (self.peers.get_mut(&conn), self.pieces.as_mut())
                    && piece < pieces.count()
                    && p.holdings.lost(piece, pieces.count())
                {
                    pieces.remove_availability(piece);
                }
            }
            0 => {
                let ext = ExtHandshake::parse(payload).map_err(|_| "bad extension handshake")?;
                let size = ext.metadata_size;
                if let Some(p) = self.peers.get_mut(&conn) {
                    p.ext = Some(ext);
                    p.cap = p.cap.min(p.reqq());
                }
                if self.meta.is_none()
                    && let Some(size) = size
                    && self.fetch.offered(size)
                {
                    self.ask_metadata(conn, ctx);
                }
            }
            UT_METADATA => {
                match MetadataMessage::parse(payload).map_err(|_| "bad metadata message")? {
                    MetadataMessage::Request(piece) => self.serve_metadata(conn, piece, ctx),
                    MetadataMessage::Data {
                        piece,
                        total_size,
                        data,
                    } => {
                        if let Some(p) = self.peers.get_mut(&conn) {
                            p.metadata_inflight = p.metadata_inflight.saturating_sub(1);
                        }
                        if self.meta.is_none() {
                            match self.fetch.received(conn, piece, total_size, &data) {
                                Some(info) => self.on_info(info, ctx),
                                None => self.ask_metadata(conn, ctx),
                            }
                        }
                    }
                    MetadataMessage::Reject(piece) => {
                        self.fetch.rejected(conn, piece);
                        if let Some(p) = self.peers.get_mut(&conn) {
                            p.metadata_inflight = p.metadata_inflight.saturating_sub(1);
                            if let Some(ext) = p.ext.as_mut() {
                                ext.ut_metadata = 0;
                            }
                        }
                    }
                }
            }
            UT_PEX if !self.private => {
                if let Ok(added) = pex::added(payload) {
                    let relay = self
                        .peers
                        .get(&conn)
                        .filter(|p| p.ext.as_ref().is_some_and(|e| e.ut_holepunch != 0))
                        .map(|p| p.conn);
                    for (addr, flags) in added {
                        if addr.is_ipv4() || ctx.config.ipv6 {
                            self.book
                                .add(addr, Origin::Pex, flags & pex::FLAG_SEED != 0);
                            if let Some(relay) = relay {
                                self.book.set_relay(addr, relay);
                            }
                        }
                    }
                    self.dial(ctx);
                }
            }
            _ => {}
        }
        Ok(())
    }

    fn serve_metadata(&mut self, conn: ConnId, piece: u32, ctx: &mut Ctx) {
        let Some(p) = self.peers.get_mut(&conn) else {
            return;
        };
        let Some(theirs) = p.ext.as_ref().map(|e| e.ut_metadata).filter(|id| *id != 0) else {
            return;
        };
        let info = self.meta.as_ref().map(|m| m.info_bytes());
        let start = piece as usize * PIECE_SIZE;
        let message = match info {
            Some(info) if start < info.len() => MetadataMessage::Data {
                piece,
                total_size: info.len() as u32,
                data: info[start..(start + PIECE_SIZE).min(info.len())].to_vec(),
            },
            _ => MetadataMessage::Reject(piece),
        };
        let mut payload = Vec::new();
        message.write(&mut payload);
        p.send(&Message::Extended(theirs, payload), ctx.out);
    }

    fn ask_metadata(&mut self, conn: ConnId, ctx: &mut Ctx) {
        if self.meta.is_some() {
            return;
        }
        let Some(p) = self.peers.get_mut(&conn) else {
            return;
        };
        let Some(theirs) = p.ext.as_ref().map(|e| e.ut_metadata).filter(|id| *id != 0) else {
            return;
        };
        for piece in self
            .fetch
            .next_for(conn, p.metadata_inflight as usize, ctx.now)
        {
            let mut payload = Vec::new();
            MetadataMessage::Request(piece).write(&mut payload);
            p.send(&Message::Extended(theirs, payload), ctx.out);
            p.metadata_inflight += 1;
        }
    }

    fn on_info(&mut self, info: Vec<u8>, ctx: &mut Ctx) {
        match Metainfo::from_info(&info) {
            Ok(meta) if meta.matches(self.hash) => {
                self.set_meta(Arc::new(meta.known_as(self.hash)), ctx)
            }
            _ => {
                log::debug!(
                    "{}: metadata from peers did not match the info hash",
                    self.hash
                );
                self.fetch.reset();
                for p in self.peers.values_mut() {
                    p.metadata_inflight = 0;
                }
            }
        }
    }

    fn set_meta(&mut self, meta: Arc<Metainfo>, ctx: &mut Ctx) {
        let n = meta.piece_count();
        let mut pieces = Pieces::new(meta.clone());
        for p in self.peers.values_mut() {
            p.holdings.resolve(n);
            if p.holdings.is_all() {
                pieces.seeds += 1;
            } else {
                for piece in p.holdings.ones(n) {
                    pieces.add_availability(piece);
                }
            }
        }
        self.private = meta.is_private();
        self.name = Some(meta.name().to_string());
        self.pieces = Some(pieces);
        self.meta = Some(meta.clone());
        if let Some(k) = &mut self.keep {
            k.resolve(&meta);
        }
        self.open_cache(ctx);
        ctx.out.emit(Event::Metadata {
            torrent: self.hash,
            name: meta.name().to_string(),
            files: meta.files().len(),
            piece_length: meta.piece_length(),
        });
        self.resolve_streams(ctx);
        self.waiters.retain(|w| {
            if w.at.is_none() {
                ctx.out.act(Action::Wake(w.reader));
            }
            w.at.is_some()
        });
        self.wants_dirty = true;
        self.ask_layers(ctx);
    }

    fn resolve_streams(&mut self, ctx: &mut Ctx) {
        let Some(meta) = self.meta.clone() else {
            return;
        };
        for s in self
            .streams
            .iter_mut()
            .filter(|s| s.file.is_none() && !s.failed)
        {
            match meta.choose(&s.choice) {
                Some(index) => {
                    let f = &meta.files()[index];
                    s.file = Some(FileSpan {
                        index,
                        offset: f.offset(),
                        length: f.length(),
                    });
                    ctx.out.emit(Event::StreamReady {
                        stream: s.id,
                        file: index,
                        name: f.name().to_string(),
                        length: f.length(),
                    });
                }
                None => {
                    s.failed = true;
                    ctx.out.emit(Event::StreamFailed {
                        stream: s.id,
                        reason: Failure::NoFile,
                    });
                }
            }
        }
    }

    // Blocks and pieces

    fn on_block(&mut self, conn: ConnId, b: BlockRef, ctx: &mut Ctx) {
        let Torrent {
            peers,
            pieces,
            urgent,
            ..
        } = self;
        let index = b.offset / BLOCK;
        let write = match pieces.as_mut() {
            Some(pieces) if b.piece < pieces.count() => {
                pieces.start_write(b.piece, index, b.offset, b.length, conn, ctx.now, TAKE_OVER)
            }
            _ => Write::Drop,
        };
        if let Write::TakeOver(old) = write
            && let Some(o) = peers.get_mut(&old)
            && o.writing == Some((b.piece, index))
        {
            o.writing = None;
        }
        let keep = !matches!(write, Write::Drop);
        let Some(p) = peers.get_mut(&conn) else {
            return;
        };
        let region = if keep {
            pieces
                .as_mut()
                .and_then(|pieces| pieces.region(b.piece, index))
        } else {
            None
        };
        let done = match region {
            Some(region) => {
                p.writing = Some((b.piece, index));
                p.framer.take_buffered(Some(region))
            }
            None => {
                p.writing = None;
                let Some(pieces) = pieces.as_mut() else {
                    return;
                };
                if keep {
                    pieces.abort_write(b.piece, index, conn);
                }
                let check = !keep
                    && urgent.contains(&b.piece)
                    && b.offset == index * BLOCK
                    && b.length == pieces.block_len(b.piece, index)
                    && pieces.wants_copy(b.piece, index);
                if check {
                    let copy = &mut p
                        .copy
                        .insert((b.piece, index, vec![0; b.length as usize]))
                        .2;
                    p.framer.take_buffered(Some(copy))
                } else {
                    p.framer.take_buffered(None)
                }
            }
        };
        if let Some(block) = done {
            self.block_done(conn, block, ctx);
        }
    }

    /// Wakes readers waiting inside a block that just became readable early.
    fn wake_block(&mut self, piece: u32, block: u32, ctx: &mut Ctx) {
        let Some(meta) = self.meta.as_ref() else {
            return;
        };
        let start = meta.piece_offset(piece) + (block * BLOCK) as u64;
        let end = start + BLOCK as u64;
        self.waiters.retain(|w| match w.at {
            Some(at) if (start..end).contains(&at) => {
                ctx.out.act(Action::Wake(w.reader));
                false
            }
            _ => true,
        });
    }

    fn block_done(&mut self, conn: ConnId, block: BlockRef, ctx: &mut Ctx) {
        let Torrent {
            peers,
            pieces,
            stats,
            ..
        } = self;
        let Some(p) = peers.get_mut(&conn) else {
            return;
        };
        let writing = p.writing.take();
        let copy = p.copy.take();
        let index = block.offset / BLOCK;
        let asked_at = p.unqueue(block.piece, index).map(|r| r.at);
        p.block_arrived(block.length, asked_at, ctx.now);
        stats.downloaded += block.length as u64;
        if let (Some((piece, index, copy)), Some(pieces)) = (copy, pieces.as_mut()) {
            stats.wasted += block.length as u64;
            pieces.compare(piece, index, copy);
            self.wake_block(piece, index, ctx);
            return;
        }
        let delivery = match (writing, pieces.as_mut()) {
            (Some((piece, index)), Some(pieces)) => pieces.finish_write(piece, index, conn),
            _ => Delivery::Unwanted,
        };
        let Delivery::Stored { cancel, complete } = delivery else {
            stats.wasted += block.length as u64;
            p.wasted += block.length as u64;
            if let Some(pieces) = pieces.as_mut() {
                pieces.release(block.piece, index, conn);
            }
            return;
        };
        for other in cancel {
            if let Some(q) = peers.get_mut(&other)
                && q.unqueue(block.piece, index).is_some()
            {
                q.send(&Message::Cancel(block), ctx.out);
            }
        }
        self.wake_block(block.piece, index, ctx);
        if complete {
            self.verify(block.piece, ctx);
        }
    }

    fn verify(&mut self, piece: u32, ctx: &mut Ctx) {
        let Some(pieces) = self.pieces.as_ref() else {
            return;
        };
        let Some(partial) = pieces.partial(piece) else {
            return;
        };
        match pieces.meta.piece_check(piece) {
            Some(check) => self.hash(piece, partial.buf.clone(), check, ctx),
            None => {
                self.unhashed.insert(piece);
            }
        }
    }

    fn hash(&self, piece: u32, buf: Arc<Vec<u8>>, check: Check, ctx: &mut Ctx) {
        let id = ctx.out.id();
        ctx.jobs.insert(id, (self.hash, piece));
        let (len, tree) = match check {
            Check::Sha1(_) => (buf.len(), None),
            Check::Merkle { leaves, len, .. } => (buf.len().min(len as usize), Some(leaves)),
        };
        ctx.out.act(Action::Hash {
            id,
            data: Chunk::new(buf, 0..len),
            tree,
        });
    }

    /// Checks the pieces that waited for hashes from peers, now that more are in.
    fn check_unhashed(&mut self, ctx: &mut Ctx) {
        let Some(meta) = self.meta.clone() else {
            return;
        };
        for piece in std::mem::take(&mut self.unhashed) {
            match (self.rechecks.get(&piece), meta.piece_check(piece)) {
                (Some(buf), Some(check)) => self.hash(piece, buf.clone(), check, ctx),
                (Some(_), None) => {
                    self.unhashed.insert(piece);
                }
                (None, _) => self.verify(piece, ctx),
            }
        }
    }

    pub fn hashed(&mut self, piece: u32, digest: Digest, ctx: &mut Ctx) {
        let Some(pieces) = self.pieces.as_mut() else {
            return;
        };
        if let Some(buf) = self.rechecks.remove(&piece) {
            return self.rechecked(piece, buf, digest, ctx);
        }
        if !pieces.partial(piece).is_some_and(|p| p.hashing) {
            return;
        }
        if pieces
            .meta
            .piece_check(piece)
            .is_some_and(|c| c.matches(&digest))
        {
            let Some((buf, senders)) = pieces.verified(piece) else {
                return;
            };
            self.stats.verified += buf.len() as u64;
            for s in senders {
                if let Some(p) = self.peers.get_mut(&s) {
                    p.good_pieces += 1;
                }
            }
            if let Some(doubts) = self.doubts.remove(&piece) {
                self.settle(piece, &buf, doubts, ctx);
            }
            self.cache(piece, &buf, ctx);
            self.store.insert(piece, buf);
            self.on_verified(piece, ctx);
            self.report_readable(ctx);
            self.announce_holdings(ctx);
        } else {
            let sent = pieces.failed(piece);
            self.stats.hash_fails += 1;
            self.stats.wasted += pieces.meta.piece_size(piece) as u64;
            let mut senders: Vec<ConnId> = sent.iter().map(|s| s.from).collect();
            senders.sort();
            senders.dedup();
            log::debug!(
                "{}: piece {piece} failed its hash ({} senders)",
                self.hash,
                senders.len()
            );
            if let [only] = senders[..] {
                self.ban(only, ctx);
            }
            for conn in &senders {
                if let Some(p) = self.peers.get_mut(conn) {
                    p.doubted += 1;
                }
            }
            let doubts = sent.into_iter().map(|sent| Doubt {
                addr: self
                    .peers
                    .get(&sent.from)
                    .filter(|p| !p.is_web())
                    .map(|p| p.addr),
                sent,
            });
            self.doubts.entry(piece).or_default().extend(doubts);
            self.wants_dirty = true;
        }
        self.assign_due = true;
    }

    /// A piece that failed before has verified: whoever sent blocks that differ
    /// from it is banned, and readers given such blocks are told.
    fn settle(&mut self, piece: u32, verified: &[u8], doubts: Vec<Doubt>, ctx: &mut Ctx) {
        let mut cleared: Vec<ConnId> = doubts.iter().map(|d| d.sent.from).collect();
        cleared.sort();
        cleared.dedup();
        for conn in &cleared {
            if let Some(p) = self.peers.get_mut(conn) {
                p.doubted = p.doubted.saturating_sub(1);
            }
        }
        let wrong: Vec<&Doubt> = doubts
            .iter()
            .filter(|d| Sent::digest(verified, d.sent.block) != d.sent.digest)
            .collect();
        log::debug!(
            "{}: piece {piece} verified after failing; {} of {} blocks had been wrong",
            self.hash,
            wrong.len(),
            doubts.len()
        );
        for d in &wrong {
            if let Some(addr) = d.addr {
                self.book.ban(addr);
            }
            if let Some(p) = self.peers.get_mut(&d.sent.from) {
                p.bad_pieces += 1;
                self.remove_peer(d.sent.from, true, ctx);
            }
        }
        if wrong.iter().any(|d| d.sent.served) {
            self.corrupt(piece, ctx);
        }
    }

    fn ban(&mut self, conn: ConnId, ctx: &mut Ctx) {
        if let Some(p) = self.peers.get_mut(&conn) {
            p.bad_pieces += 1;
            if !p.is_web() {
                self.book.ban(p.addr);
            }
            self.remove_peer(conn, true, ctx);
        }
    }

    /// Readers were given wrong bytes of a piece: their next reads fail.
    fn corrupt(&mut self, piece: u32, ctx: &mut Ctx) {
        let Some(meta) = self.meta.as_ref() else {
            return;
        };
        let start = meta.piece_offset(piece);
        let end = start + meta.piece_size(piece) as u64;
        for s in &mut self.streams {
            let Some(f) = s.file else { continue };
            if f.offset >= end || f.offset + f.length <= start {
                continue;
            }
            ctx.out.emit(Event::Corrupt { stream: s.id });
            for r in &s.readers {
                if !s.corrupted.contains(&r.id) {
                    s.corrupted.push(r.id);
                }
                ctx.out.act(Action::Wake(r.id));
            }
        }
    }

    fn on_verified(&mut self, piece: u32, ctx: &mut Ctx) {
        let Some(meta) = self.meta.clone() else {
            return;
        };
        let start = meta.piece_offset(piece);
        let end = start + meta.piece_size(piece) as u64;
        self.waiters.retain(|w| match w.at {
            Some(at) if (start..end).contains(&at) => {
                ctx.out.act(Action::Wake(w.reader));
                false
            }
            _ => true,
        });
        for s in &mut self.streams {
            if !s.tail_done
                && let Some((tail_start, tail_end)) = s.tail_range()
            {
                let pieces = self.pieces.as_ref().unwrap();
                s.tail_done = meta
                    .pieces_in(tail_start, tail_end)
                    .all(|p| pieces.have.get(p));
            }
        }
        self.wants_dirty = true;
        self.evict(ctx.memory);
    }

    /// Drops held pieces farthest from every reader until memory fits the budget,
    /// then cuts the pieces readers keep down to the bytes they need.
    fn evict(&mut self, budget: u64) {
        let (Some(meta), Some(pieces)) = (self.meta.as_ref(), self.pieces.as_mut()) else {
            return;
        };
        let mut used = self.store.bytes() + pieces.partial_bytes();
        if used <= budget {
            return;
        }
        let mut marks: Vec<(u32, u32, u32)> = Vec::new();
        let mut zones: Vec<(u64, u64)> = Vec::new();
        for s in &self.streams {
            let Some(f) = s.file else { continue };
            let urgent = s.urgent_bytes();
            for pos in s.positions() {
                let at = f.offset + pos.min(f.length.saturating_sub(1));
                let to = (at + urgent).min(f.offset + f.length);
                marks.push((
                    meta.piece_at(at),
                    meta.piece_at(to - 1),
                    meta.piece_at(f.offset),
                ));
                zones.push((at, to));
            }
            zones.extend(s.head_range());
            if let Some((start, end)) = s.tail_range() {
                let tail = meta.piece_at(start);
                marks.push((tail, meta.piece_at(end - 1), tail));
                zones.push((start, end));
            }
        }
        let score = |piece: u32| -> Option<u64> {
            let mut best = u64::MAX;
            for &(from, keep_to, head) in &marks {
                if (from..=keep_to).contains(&piece) || piece == head {
                    return None;
                }
                let d = if piece > keep_to {
                    (piece - keep_to) as u64
                } else {
                    (from - piece) as u64 * 2
                };
                best = best.min(d);
            }
            Some(best)
        };
        let mut held: Vec<(u64, u32)> = self
            .store
            .pieces()
            .filter_map(|p| score(p).map(|s| (s, p)))
            .collect();
        held.sort_unstable_by(|a, b| b.cmp(a));
        for (_, piece) in held {
            if used <= budget {
                break;
            }
            if let Some(buf) = self.store.remove(piece) {
                used -= buf.len() as u64;
                pieces.recycle(buf);
            }
            if !self.cached.contains(piece) {
                pieces.evicted(piece);
            }
        }
        if used <= budget {
            return;
        }
        let mut cuts: Vec<(u64, u32, Range<u32>)> = Vec::new();
        for piece in self.store.pieces() {
            let Some(h) = self.store.get(piece) else {
                continue;
            };
            let base = meta.piece_offset(piece);
            let end = base + meta.piece_size(piece) as u64;
            let mut keep: Option<(u64, u64)> = None;
            for &(from, to) in &zones {
                let (from, to) = (from.max(base), to.min(end));
                if from < to {
                    keep = Some(keep.map_or((from, to), |(a, b)| (a.min(from), b.max(to))));
                }
            }
            let (from, to) = keep.map_or((0, 0), |(a, b)| ((a - base) as u32, (b - base) as u32));
            let kept = to.min(h.end()).saturating_sub(from.max(h.start)) as u64;
            let saving = h.buf.len() as u64 - kept;
            if kept == 0 || saving >= MIN_TRIM {
                cuts.push((saving, piece, from..to));
            }
        }
        cuts.sort_unstable_by(|a, b| b.0.cmp(&a.0));
        for (saving, piece, keep) in cuts {
            if used <= budget {
                break;
            }
            let whole = self.store.has_whole(piece);
            if let Some(buf) = self.store.trim(piece, keep) {
                used -= saving;
                if whole {
                    pieces.recycle(buf);
                }
            }
            if !self.cached.contains(piece) {
                pieces.evicted(piece);
            }
        }
    }

    // Streams

    pub fn open(&mut self, id: StreamId, choice: FileChoice, opts: StreamOptions, ctx: &mut Ctx) {
        self.unpark(ctx);
        self.last_used = ctx.now;
        self.streams.push(Stream::new(id, choice, opts, ctx.now));
        self.resolve_streams(ctx);
        self.wants_dirty = true;
        self.dial(ctx);
        self.assign_due = true;
    }

    pub fn close(&mut self, id: StreamId, now: Time) -> Vec<ReaderId> {
        self.last_used = now;
        let Some(i) = self.streams.iter().position(|s| s.id == id) else {
            return Vec::new();
        };
        let s = self.streams.remove(i);
        let readers: Vec<ReaderId> = s.readers.iter().map(|r| r.id).collect();
        self.waiters.retain(|w| !readers.contains(&w.reader));
        self.wants_dirty = true;
        readers
    }

    // Disk store

    pub fn open_cache(&mut self, ctx: &mut Ctx) {
        let wanted = ctx.config.disk > 0 || self.keep.is_some();
        if wanted && self.meta.is_some() && !self.cache_open && !self.parked {
            self.cache_open = true;
            ctx.out.act(Action::OpenCache {
                torrent: self.hash,
                keep: self.keep.is_some(),
            });
        }
    }

    fn close_cache(&mut self, ctx: &mut Ctx) {
        if !self.cache_open {
            return;
        }
        self.cache_open = false;
        let cached = std::mem::take(&mut self.cached);
        if let Some(pieces) = self.pieces.as_mut() {
            for piece in cached.pieces().filter(|p| !self.store.has_whole(*p)) {
                pieces.evicted(piece);
            }
        }
        ctx.out.act(Action::CloseCache { torrent: self.hash });
    }

    /// Keeps the torrent's files from now on: its store reopens as those files.
    pub fn keep(&mut self, files: Option<Vec<usize>>, prior: Totals, ctx: &mut Ctx) {
        let mut keep = Keep::new(files, prior);
        if let Some(meta) = &self.meta {
            keep.resolve(meta);
        }
        self.keep = Some(keep);
        self.close_cache(ctx);
        self.open_cache(ctx);
        self.wants_dirty = true;
        self.assign_due = true;
    }

    pub fn is_kept(&self) -> bool {
        self.keep.is_some()
    }

    pub fn is_filling(&self) -> bool {
        self.keep.as_ref().is_some_and(|k| !k.completed)
    }

    fn cache(&mut self, piece: u32, buf: &Arc<Vec<u8>>, ctx: &mut Ctx) {
        let Some(meta) = self.meta.as_ref() else {
            return;
        };
        let piece_length = meta.piece_length() as u64;
        let (len, budget) = (buf.len() as u64, ctx.disk);
        if !self.cache_open || self.cached.contains(piece) {
            return;
        }
        match &self.keep {
            Some(k) if !k.wants(piece) => return,
            Some(_) => return self.write(piece, buf, ctx),
            None if budget < piece_length || !self.cached.has_room_to_write(len) => return,
            None => {}
        }
        let fits = |cached: &DiskCache| (cached.len() as u64 + 1) * piece_length <= budget;
        if !fits(&self.cached) {
            self.fit_disk(budget - piece_length, ctx);
            if !fits(&self.cached) {
                return;
            }
        }
        self.write(piece, buf, ctx);
    }

    fn write(&mut self, piece: u32, buf: &Arc<Vec<u8>>, ctx: &mut Ctx) {
        self.cached.writing(piece, buf.len() as u64);
        ctx.out.act(Action::Write {
            torrent: self.hash,
            piece,
            data: Chunk::new(buf.clone(), 0..buf.len()),
        });
    }

    /// Drops the cached pieces farthest from every reader until the cache fits
    /// `budget`, keeping each file's head and the torrent's last piece.
    pub fn fit_disk(&mut self, budget: u64, ctx: &mut Ctx) {
        let (Some(meta), Some(pieces)) = (self.meta.as_ref(), self.pieces.as_mut()) else {
            return;
        };
        if self.keep.is_some() {
            return;
        }
        let piece_length = meta.piece_length() as u64;
        let mut used = self.cached.len() as u64 * piece_length;
        if used <= budget {
            return;
        }
        let mut marks: Vec<(u32, u32)> = Vec::new();
        for s in &self.streams {
            let Some(f) = s.file else { continue };
            for pos in s.positions() {
                let at = f.offset + pos.min(f.length.saturating_sub(1));
                let to = (at + s.urgent_bytes()).min(f.offset + f.length - 1);
                marks.push((meta.piece_at(at), meta.piece_at(to)));
            }
            marks.push((meta.piece_at(f.offset), meta.piece_at(f.offset)));
        }
        let last = meta.piece_count().saturating_sub(1);
        let distance = |piece: u32| -> u64 {
            marks
                .iter()
                .map(|&(from, to)| match piece {
                    p if (from..=to).contains(&p) => 0,
                    p if p > to => (p - to) as u64,
                    p => (from - p) as u64 * 2,
                })
                .min()
                .unwrap_or(u64::MAX)
        };
        let mut held: Vec<(u64, u32)> = self
            .cached
            .pieces()
            .filter(|p| *p != last)
            .map(|p| (distance(p), p))
            .filter(|(d, _)| *d > 0)
            .collect();
        held.sort_unstable_by(|a, b| b.cmp(a));
        let mut dropped = Vec::new();
        for (_, piece) in held {
            if used <= budget {
                break;
            }
            self.cached.remove(piece);
            used -= piece_length;
            dropped.push(piece);
            if !self.store.has_whole(piece) {
                pieces.evicted(piece);
            }
        }
        if !dropped.is_empty() {
            ctx.out.act(Action::Discard {
                torrent: self.hash,
                pieces: dropped,
            });
            self.wants_dirty = true;
        }
    }

    fn load(&mut self, piece: u32, ctx: &mut Ctx) {
        if !self.loading.insert(piece) {
            return;
        }
        let id = ctx.out.id();
        ctx.loads.insert(id, (self.hash, piece));
        ctx.out.act(Action::Load {
            id,
            torrent: self.hash,
            piece,
        });
    }

    pub fn loaded(&mut self, piece: u32, data: Option<Vec<u8>>, ctx: &mut Ctx) {
        self.loading.remove(&piece);
        let Some(meta) = self.meta.as_ref() else {
            return;
        };
        let data = data.filter(|d| d.len() == meta.piece_size(piece) as usize);
        let Some(data) = data else {
            self.uncache(piece, ctx);
            return self.recheck_kept(ctx);
        };
        let buf = Arc::new(data);
        if self.cached.doubted.contains(&piece) {
            match meta.piece_check(piece) {
                Some(check) => self.hash(piece, buf.clone(), check, ctx),
                None => {
                    self.unhashed.insert(piece);
                }
            }
            self.rechecks.insert(piece, buf);
            return;
        }
        self.store.insert(piece, buf);
        self.on_verified(piece, ctx);
        self.serve_all(ctx);
    }

    fn rechecked(&mut self, piece: u32, buf: Arc<Vec<u8>>, digest: Digest, ctx: &mut Ctx) {
        let Some(meta) = self.meta.as_ref() else {
            return;
        };
        if !meta.piece_check(piece).is_some_and(|c| c.matches(&digest)) {
            log::debug!(
                "{}: piece {piece} from the cache failed its hash",
                self.hash
            );
            self.uncache(piece, ctx);
            return self.recheck_kept(ctx);
        }
        log::debug!(
            "{}: piece {piece} from the cache passed its hash",
            self.hash
        );
        self.cached.doubted.remove(&piece);
        self.store.insert(piece, buf);
        self.on_verified(piece, ctx);
        self.serve_all(ctx);
        self.recheck_kept(ctx);
    }

    /// Hashes the doubted pieces of kept files in the background, a few at a time.
    fn recheck_kept(&mut self, ctx: &mut Ctx) {
        if self.keep.is_none() || !self.cache_open {
            return;
        }
        let room = RECHECKS.saturating_sub(self.loading.len() + self.rechecks.len());
        let next: Vec<u32> = self
            .cached
            .doubted
            .iter()
            .copied()
            .filter(|p| !self.loading.contains(p) && !self.rechecks.contains_key(p))
            .take(room)
            .collect();
        for piece in next {
            self.load(piece, ctx);
        }
    }

    fn uncache(&mut self, piece: u32, ctx: &mut Ctx) {
        if !self.cached.remove(piece) {
            return;
        }
        if let Some(k) = &mut self.keep {
            k.lost(piece);
        }
        ctx.out.act(Action::Discard {
            torrent: self.hash,
            pieces: vec![piece],
        });
        if !self.store.has_whole(piece)
            && let Some(pieces) = self.pieces.as_mut()
        {
            pieces.evicted(piece);
        }
        self.wants_dirty = true;
        self.assign_due = true;
    }

    pub fn written(&mut self, piece: u32, ok: bool) {
        let Some(meta) = self.meta.as_ref() else {
            return;
        };
        self.cached.written(meta.piece_size(piece) as u64);
        if ok || !self.cached.remove(piece) {
            return;
        }
        if let Some(k) = &mut self.keep {
            k.lost(piece);
        }
        if !self.store.has_whole(piece)
            && let Some(pieces) = self.pieces.as_mut()
        {
            pieces.evicted(piece);
            self.wants_dirty = true;
        }
    }

    pub fn restore_cache(&mut self, held: &[u32], trusted: bool, ctx: &mut Ctx) {
        if !self.cache_open {
            return;
        }
        let (Some(meta), Some(pieces)) = (self.meta.as_ref(), self.pieces.as_mut()) else {
            return;
        };
        let mut stale = Vec::new();
        for &piece in held {
            if piece >= pieces.count() || pieces.partial(piece).is_some() {
                stale.push(piece);
                continue;
            }
            pieces.have.set(piece);
            self.cached.restore(piece, trusted);
        }
        log::debug!(
            "{}: {} pieces in the disk cache{}",
            self.hash,
            self.cached.len(),
            if trusted {
                ""
            } else {
                ", each hashed before use"
            }
        );
        let cached = &self.cached;
        self.waiters.retain(|w| match w.at {
            Some(at) if cached.contains(meta.piece_at(at)) => {
                ctx.out.act(Action::Wake(w.reader));
                false
            }
            _ => true,
        });
        if !stale.is_empty() {
            ctx.out.act(Action::Discard {
                torrent: self.hash,
                pieces: stale,
            });
        }
        self.fit_disk(ctx.disk, ctx);
        self.wants_dirty = true;
        self.assign_due = true;
        self.report_readable(ctx);
    }

    /// Whether a verified piece is held in memory or the disk cache.
    fn holds(&self, piece: u32) -> bool {
        self.store.has_whole(piece) || self.cached.contains(piece)
    }

    /// Whether a read at the start of the stream's file would get bytes now.
    fn head_ready(&self, s: &Stream) -> bool {
        let (Some(f), Some(meta)) = (s.file, self.meta.as_ref()) else {
            return false;
        };
        let piece = meta.piece_at(f.offset);
        let within = (f.offset - meta.piece_offset(piece)) as u32;
        if self.holds(piece) || self.store.get(piece).is_some_and(|h| h.contains(within)) {
            return true;
        }
        let block = ((f.offset - meta.piece_offset(piece)) / BLOCK as u64) as u32;
        let peers = &self.peers;
        let trusted = |c: ConnId| peers.get(&c).is_some_and(Peer::trusted);
        !s.opts.verified_only
            && self
                .pieces
                .as_ref()
                .is_some_and(|p| p.readable_run(piece, block, trusted) > 0)
    }

    /// Sends `Event::Readable` for streams whose opening bytes just became readable.
    fn report_readable(&mut self, ctx: &mut Ctx) {
        if self.streams.iter().all(|s| s.readable) {
            return;
        }
        let ready: Vec<StreamId> = self
            .streams
            .iter()
            .filter(|s| !s.readable && self.head_ready(s))
            .map(|s| s.id)
            .collect();
        for s in self.streams.iter_mut().filter(|s| ready.contains(&s.id)) {
            s.readable = true;
            log::debug!("{}: stream {} readable", self.hash, s.id.0);
            ctx.out.emit(Event::Readable { stream: s.id });
        }
    }

    pub fn add_reader(&mut self, stream: StreamId, reader: ReaderId, now: Time) {
        if let Some(s) = self.streams.iter_mut().find(|s| s.id == stream) {
            let pos = s.cursor;
            s.readers.push(Reader {
                id: reader,
                pos,
                last: now,
            });
        }
    }

    pub fn drop_reader(&mut self, stream: StreamId, reader: ReaderId) {
        if let Some(s) = self.streams.iter_mut().find(|s| s.id == stream) {
            s.readers.retain(|r| r.id != reader);
        }
        self.waiters.retain(|w| w.reader != reader);
        self.wants_dirty = true;
    }

    pub fn read(
        &mut self,
        stream: StreamId,
        reader: ReaderId,
        offset: u64,
        max: usize,
        ctx: &mut Ctx,
    ) -> Read {
        self.last_used = ctx.now;
        let Some(s) = self.streams.iter_mut().find(|s| s.id == stream) else {
            return Read::Failed(Failure::Closed);
        };
        if s.failed {
            return Read::Failed(Failure::NoFile);
        }
        if let Some(i) = s.corrupted.iter().position(|r| *r == reader) {
            s.corrupted.swap_remove(i);
            return Read::Failed(Failure::Corrupt);
        }
        let (Some(f), Some(meta)) = (s.file, self.meta.clone()) else {
            wait(&mut self.waiters, reader, None, ctx.now);
            return Read::Pending;
        };
        if offset >= f.length {
            return Read::End;
        }
        let at = f.offset + offset;
        if let Some(r) = s.readers.iter_mut().find(|r| r.id == reader) {
            if meta.piece_at(f.offset + r.pos) != meta.piece_at(at) {
                self.wants_dirty = true;
            }
            r.pos = offset;
            r.last = ctx.now;
        }
        if meta.piece_at(f.offset + s.cursor) != meta.piece_at(at) {
            self.wants_dirty = true;
        }
        s.cursor = offset;
        s.last_read = ctx.now;
        let end = at + (f.length - offset).min(max as u64);
        let early = !s.opts.verified_only;
        let mut chunks = Vec::new();
        let mut pos = at;
        let mut cached = None;
        while pos < end {
            let piece = meta.piece_at(pos);
            let base = meta.piece_offset(piece);
            let within = (pos - base) as usize;
            if let Some(h) = self.store.get(piece)
                && h.contains(within as u32)
            {
                let stop = (base + h.end() as u64).min(end);
                let from = within - h.start as usize;
                chunks.push(Chunk::new(
                    h.buf.clone(),
                    from..from + (stop - pos) as usize,
                ));
                pos = stop;
                continue;
            }
            if self.cached.contains(piece) {
                cached = Some(piece);
                break;
            }
            let Some(pieces) = self.pieces.as_mut().filter(|_| early) else {
                break;
            };
            let peers = &self.peers;
            let trusted = |c: ConnId| peers.get(&c).is_some_and(Peer::trusted);
            let block = within as u32 / BLOCK;
            let run = pieces.readable_run(piece, block, trusted);
            if run == 0 {
                break;
            }
            let run_end = ((block + run) * BLOCK).min(meta.piece_size(piece)) as u64;
            let stop = (base + run_end).min(end);
            chunks.push(Chunk::owned(pieces.serve(
                piece,
                within,
                (stop - base) as usize,
            )));
            pos = stop;
            if stop < base + meta.piece_size(piece) as u64 {
                break;
            }
        }
        s.delivered += pos - at;
        if let Some(piece) = cached {
            self.load(piece, ctx);
        }
        if chunks.is_empty() {
            wait(&mut self.waiters, reader, Some(at), ctx.now);
            self.assign_due = true;
            return Read::Pending;
        }
        self.assign_due = true;
        Read::Data(chunks)
    }

    // Scheduling

    fn refresh_wants(&mut self, memory: u64) {
        if !self.wants_dirty {
            return;
        }
        self.wants_dirty = false;
        let (Some(meta), Some(pieces)) = (self.meta.as_ref(), self.pieces.as_mut()) else {
            return;
        };
        let mut streams: Vec<&Stream> = self.streams.iter().filter(|s| s.file.is_some()).collect();
        streams.sort_by(|a, b| b.last_read.cmp(&a.last_read));
        let store = &self.store;
        let needs = |piece: u32, from: u64, to: u64| {
            let base = meta.piece_offset(piece);
            pieces.needs(piece) && !store.covers(piece, (from - base) as u32, (to - base) as u32)
        };
        self.wants = demand::wanted(&streams, meta, needs, memory);
        let piece_length = meta.piece_length() as u64;
        if let Some(k) = self.keep.as_mut()
            && self.cache_open
            && self.cached.has_room_to_write(piece_length)
        {
            let window = ((memory / 2 / piece_length) as usize).clamp(MIN_FILL, MAX_FILL);
            let wanted: HashSet<u32> = self.wants.iter().map(|w| w.piece).collect();
            for piece in k.fill(&self.cached, window, |p| pieces.needs(p)) {
                if !wanted.contains(&piece) {
                    self.wants.push(Want {
                        piece,
                        urgent: false,
                        reverse: false,
                        due: Duration::MAX,
                    });
                }
            }
        }
        for &piece in self.doubts.keys() {
            if pieces.needs(piece) && !self.wants.iter().any(|w| w.piece == piece) {
                self.wants.push(Want {
                    piece,
                    urgent: false,
                    reverse: false,
                    due: Duration::MAX,
                });
            }
        }
        self.urgent = self
            .wants
            .iter()
            .filter(|w| w.urgent)
            .map(|w| w.piece)
            .collect();
        let wanted: HashSet<u32> = self.wants.iter().map(|w| w.piece).collect();
        let stale: Vec<u32> = pieces
            .partials()
            .map(|(p, _)| p)
            .filter(|p| !wanted.contains(p))
            .collect();
        for piece in stale {
            pieces.abandon(piece);
        }
    }

    /// Hands out blocks for whatever changed since the last pass.
    pub fn assign(&mut self, ctx: &mut Ctx) {
        self.assign_due = false;
        self.refresh_wants(ctx.memory);
        let Some(pieces) = self.pieces.as_mut() else {
            return;
        };
        if self.wants.is_empty() {
            return;
        }
        let started = pieces.partial_bytes();
        schedule::assign(&mut self.peers, pieces, &self.wants, ctx.now, ctx.out);
        if pieces.partial_bytes() > started {
            self.evict(ctx.memory);
        }
        self.fetch_web(ctx);
    }

    /// A stream is waiting for its first bytes.
    fn starting(&self) -> bool {
        self.streams.iter().any(|s| s.delivered == 0)
    }

    pub fn tick(&mut self, ctx: &mut Ctx) {
        if self.parked {
            return;
        }
        let now = ctx.now;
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
        if let Some(k) = &mut self.keep
            && k.check(&self.cached)
        {
            log::debug!("{}: every kept piece written", self.hash);
            self.upload.seeding_since = Some(now);
            ctx.out.emit(Event::Completed { torrent: self.hash });
        }
        self.announce_holdings(ctx);
        self.rechoke(ctx);
        self.serve_all(ctx);
        self.exchange_peers(ctx);
        self.drop_seeds(ctx);
        self.report_readable(ctx);
    }

    /// Drops the slowest peers that have had time to prove themselves, down to the target.
    fn trim(&mut self, ctx: &mut Ctx) {
        let target = self.peer_target(ctx.config, ctx.now);
        let active: Vec<&Peer> = self.peers.values().filter(|p| p.is_active()).collect();
        if active.len() <= target {
            return;
        }
        let mut settled: Vec<(f64, ConnId)> = active
            .iter()
            .filter(|p| ctx.now.since(p.started) > SETTLE)
            .map(|p| (if p.choking_us { -1.0 } else { p.rate.get() }, p.conn))
            .collect();
        settled.sort_by(|a, b| a.0.total_cmp(&b.0));
        let excess = active.len() - target;
        for (_, conn) in settled.into_iter().take(excess) {
            self.remove_peer(conn, true, ctx);
        }
    }

    /// Logs the state of pieces readers have waited on for a while.
    fn report_waits(&mut self, now: Time) {
        if !log::log_enabled!(log::Level::Debug) {
            return;
        }
        let (Some(meta), Some(pieces)) = (self.meta.as_ref(), self.pieces.as_ref()) else {
            return;
        };
        for w in &mut self.waiters {
            let Some(at) = w.at else { continue };
            if now.since(w.reported) < WAIT_REPORT || now.since(w.since) < WAIT_REPORT {
                continue;
            }
            w.reported = now;
            let piece = meta.piece_at(at);
            let state = match pieces.partial(piece) {
                _ if pieces.have.get(piece) => format!("held: {}", self.store.has_whole(piece)),
                None => "not started".to_string(),
                Some(p) => {
                    let index = ((at - meta.piece_offset(piece)) / BLOCK as u64) as usize;
                    let here = p.blocks.get(index).map_or("?".into(), |b| {
                        format!(
                            "{}{}{}",
                            if b.received() { "received" } else { "open" },
                            if b.confirmed { " confirmed" } else { "" },
                            if b.confirming.is_some() {
                                " confirming"
                            } else {
                                ""
                            },
                        )
                    });
                    let open: Vec<String> = p
                        .blocks
                        .iter()
                        .enumerate()
                        .filter(|(_, b)| !b.received())
                        .take(4)
                        .map(|(i, b)| {
                            let askers: Vec<String> = b
                                .asked
                                .iter()
                                .flatten()
                                .chain(b.writer.iter())
                                .map(|c| describe_asker(&self.peers, *c, piece, i as u32, now))
                                .collect();
                            let busy = [b.asked[0], b.asked[1], b.writer];
                            let racer = schedule::racer(&self.peers, piece, &busy, &p.avoid, now)
                                .map_or("none".into(), |(c, eta)| format!("{} in {eta:.2}s", c.0));
                            format!(
                                "#{i} {}ms {askers:?} racer {racer}",
                                now.since(b.at).as_millis()
                            )
                        })
                        .collect();
                    format!(
                        "block {index} {here}, received {}/{} open {open:?}",
                        p.received,
                        p.blocks.len(),
                    )
                }
            };
            log::debug!(
                "{}: reader waited {} ms for piece {piece}: {state}",
                self.hash,
                now.since(w.since).as_millis()
            );
        }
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

fn describe_asker(
    peers: &IdMap<ConnId, Peer>,
    conn: ConnId,
    piece: u32,
    block: u32,
    now: Time,
) -> String {
    let Some(p) = peers.get(&conn) else {
        return format!("{} gone", conn.0);
    };
    let place = p
        .queued(piece, block)
        .map_or("unqueued".into(), |q| format!("{q}/{}", p.inflight.len()));
    let eta = schedule::asked_eta(peers, conn, piece, block, now);
    format!(
        "{} {:.0}KiB/s at {place} eta {eta:.2}s quiet {}ms{}",
        conn.0,
        p.rate.get() / 1024.0,
        now.since(p.last_block).as_millis(),
        if p.writing == Some((piece, block)) {
            " writing"
        } else {
            ""
        },
    )
}

/// On a private, link-local or loopback address.
fn is_local(addr: SocketAddr) -> bool {
    match addr.ip() {
        std::net::IpAddr::V4(ip) => ip.is_private() || ip.is_link_local() || ip.is_loopback(),
        std::net::IpAddr::V6(ip) => {
            let first = ip.segments()[0];
            ip.is_loopback() || first & 0xfe00 == 0xfc00 || first & 0xffc0 == 0xfe80
        }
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
}
