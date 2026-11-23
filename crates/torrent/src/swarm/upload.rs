use super::{Torrent, Totals};
use crate::config::Config;
use crate::ctx::Ctx;
use crate::id::ConnId;
use crate::wire::{BLOCK, BlockRef, Message, pex, write_piece};
use crate::{Bitfield, Time};
use std::collections::{HashMap, HashSet};
use std::net::SocketAddr;
use std::time::Duration;

const RECHOKE_EVERY: Duration = Duration::from_secs(10);
/// How long the peer unchoked at random keeps its slot.
const OPTIMISTIC_EVERY: Duration = Duration::from_secs(30);
/// Bytes waiting to go to a peer before its other requests wait their turn.
const SEND_AHEAD: usize = 256 << 10;
const MAX_BLOCK: u32 = 128 << 10;
const PEX_EVERY: Duration = Duration::from_secs(60);
/// BEP 11's limit on peers added or dropped in one message.
const PEX_MAX: usize = 50;

/// Bytes a second shared by every upload.
pub(crate) struct Bucket {
    rate: u64,
    tokens: f64,
    at: Time,
    /// A send was held back for want of allowance.
    waiting: bool,
}

impl Bucket {
    pub fn new(rate: u64, now: Time) -> Bucket {
        Bucket {
            rate,
            tokens: 0.0,
            at: now,
            waiting: false,
        }
    }

    pub fn is_off(&self) -> bool {
        self.rate == 0
    }

    /// Takes `n` bytes' allowance, if there is that much.
    pub fn take(&mut self, n: u64, now: Time) -> bool {
        match self.rate {
            0 => return false,
            u64::MAX => return true,
            _ => {}
        }
        let earned = now.since(self.at).as_secs_f64() * self.rate as f64;
        self.tokens = (self.tokens + earned).min(self.burst());
        self.at = now;
        self.waiting = self.tokens < n as f64;
        if self.waiting {
            return false;
        }
        self.tokens -= n as f64;
        true
    }

    fn burst(&self) -> f64 {
        (self.rate as f64 / 4.0).max(4.0 * BLOCK as f64)
    }

    /// When a held-back send should try again: once half a burst has built up.
    pub fn ready_at(&self) -> Option<Time> {
        if !self.waiting {
            return None;
        }
        let secs = (self.burst() / 2.0 - self.tokens).max(0.0) / self.rate as f64;
        Some(self.at + Duration::from_secs_f64(secs))
    }
}

/// What we send peers.
#[derive(Default)]
pub(crate) struct Upload {
    /// The pieces peers have been told we hold.
    announced: Option<Bitfield>,
    optimistic: Option<(ConnId, Time)>,
    rechoked: Time,
    /// Whether a stream was struggling at the last rechoke.
    struggled: bool,
    pub rechoke_due: bool,
    pex_at: Time,
    pub serve_due: bool,
    /// When a kept torrent completed and began to seed.
    pub seeding_since: Option<Time>,
}

impl Torrent {
    /// The first message after the handshake: what we hold, as far as we share it.
    pub(super) fn send_holdings(&mut self, conn: ConnId, ctx: &mut Ctx) {
        let Some(p) = self.peers.get_mut(&conn) else {
            return;
        };
        let held = self
            .upload
            .announced
            .as_ref()
            .filter(|a| !ctx.upload.is_off() && a.count() > 0);
        match held {
            Some(a) if p.fast && a.is_full() => p.send(&Message::HaveAll, ctx.out),
            Some(a) => p.send(&Message::Bitfield(a.as_bytes().to_vec()), ctx.out),
            None if p.fast => p.send(&Message::HaveNone, ctx.out),
            None => {}
        }
    }

    /// Tells peers of pieces we came to hold or let go since they were last told.
    /// Pieces still to be hashed again are not offered.
    pub(super) fn announce_holdings(&mut self, ctx: &mut Ctx) {
        let Some(pieces) = self.pieces.as_ref().filter(|_| !ctx.upload.is_off()) else {
            return;
        };
        let count = pieces.count();
        let announced = self
            .upload
            .announced
            .get_or_insert_with(|| Bitfield::new(count));
        let (mut gained, mut lost) = (Vec::new(), Vec::new());
        let bytes = pieces.have.as_bytes().iter().zip(announced.as_bytes());
        for (i, (held, told)) in bytes.enumerate() {
            if held == told {
                continue;
            }
            for piece in (i as u32 * 8..i as u32 * 8 + 8).filter(|p| *p < count) {
                let has = pieces.have.get(piece) && !self.cached.doubted.contains(&piece);
                match (has, announced.get(piece)) {
                    (true, false) => gained.push(piece),
                    (false, true) => lost.push(piece),
                    _ => {}
                }
            }
        }
        if gained.is_empty() && lost.is_empty() {
            return;
        }
        for &piece in &gained {
            announced.set(piece);
        }
        for &piece in &lost {
            announced.clear(piece);
        }
        for p in self.peers.values_mut().filter(|p| p.is_active()) {
            let news: Vec<u32> = gained.iter().copied().filter(|g| !p.has(*g)).collect();
            for piece in news {
                p.send(&Message::Have(piece), ctx.out);
            }
            let donthave = p.ext.as_ref().map_or(0, |e| e.lt_donthave);
            if donthave != 0 {
                for &piece in &lost {
                    let payload = piece.to_be_bytes().to_vec();
                    p.send(&Message::Extended(donthave, payload), ctx.out);
                }
            }
        }
    }

    pub(super) fn on_request(&mut self, conn: ConnId, b: BlockRef, ctx: &mut Ctx) {
        let offered = self
            .upload
            .announced
            .as_ref()
            .is_some_and(|a| a.get(b.piece));
        let fits = self.meta.as_ref().is_some_and(|m| {
            b.piece < m.piece_count()
                && (1..=MAX_BLOCK).contains(&b.length)
                && b.offset as u64 + b.length as u64 <= m.piece_size(b.piece) as u64
        });
        let Some(p) = self.peers.get_mut(&conn) else {
            return;
        };
        if !offered || !fits || !p.unchoked || p.asked.len() >= ctx.config.reqq as usize {
            if p.fast {
                p.send(&Message::Reject(b), ctx.out);
            }
            return;
        }
        p.asked.push_back(b);
        self.serve(conn, ctx);
    }

    pub(super) fn on_cancel(&mut self, conn: ConnId, b: BlockRef) {
        if let Some(p) = self.peers.get_mut(&conn) {
            p.asked.retain(|r| *r != b);
        }
    }

    /// Sends what the peer asked for while little is waiting to go to it and the rate
    /// allows; a block on disk is read in first.
    pub(super) fn serve(&mut self, conn: ConnId, ctx: &mut Ctx) {
        loop {
            let Some(p) = self.peers.get_mut(&conn) else {
                return;
            };
            let Some(&b) = p.asked.front() else {
                return;
            };
            if p.send_buf().len() >= SEND_AHEAD {
                return;
            }
            let held = self
                .store
                .get(b.piece)
                .filter(|h| h.start <= b.offset && b.offset + b.length <= h.end());
            if let Some(h) = held {
                if !ctx.upload.take(b.length as u64, ctx.now) {
                    self.upload.serve_due = true;
                    return;
                }
                let from = (b.offset - h.start) as usize;
                let data = &h.buf[from..from + b.length as usize];
                p.asked.pop_front();
                p.send_with(ctx.out, |buf| write_piece(buf, b.piece, b.offset, data));
                p.up.add(b.length as u64);
                self.stats.uploaded += b.length as u64;
                continue;
            }
            if self.cached.contains(b.piece) && !self.cached.doubted.contains(&b.piece) {
                return self.load(b.piece, ctx);
            }
            p.asked.pop_front();
            if p.fast {
                p.send(&Message::Reject(b), ctx.out);
            }
        }
    }

    /// Runs a due rechoke first.
    pub(crate) fn serve_all(&mut self, ctx: &mut Ctx) {
        self.upload.serve_due = false;
        self.rechoke(ctx);
        let waiting: Vec<ConnId> = self
            .peers
            .values()
            .filter(|p| !p.asked.is_empty())
            .map(|p| p.conn)
            .collect();
        for conn in waiting {
            self.serve(conn, ctx);
        }
    }

    /// Picks the peers we send to: those sending us most while we download, those
    /// taking most once nothing is wanted, and one at random. While a stream
    /// struggles only peers sending to us are picked.
    pub(super) fn rechoke(&mut self, ctx: &mut Ctx) {
        let struggling = self.streams.iter().any(|s| s.struggling);
        let due = self.upload.rechoke_due
            || struggling != self.upload.struggled
            || ctx.now.since(self.upload.rechoked) >= RECHOKE_EVERY;
        if !due {
            return;
        }
        self.upload.rechoked = ctx.now;
        self.upload.rechoke_due = false;
        self.upload.struggled = struggling;
        let slots = if ctx.upload.is_off() || self.meta.is_none() {
            0
        } else {
            ctx.config.upload_slots
        };
        let seeding = self.wants.is_empty();
        let mut ranked: Vec<(f64, ConnId)> = self
            .peers
            .values()
            .filter(|p| p.is_active() && p.interested && (!struggling || p.rate.get() > 0.0))
            .map(|p| (if seeding { p.up.get() } else { p.rate.get() }, p.conn))
            .collect();
        ranked.sort_by(|a, b| b.0.total_cmp(&a.0));
        let mut chosen: HashSet<ConnId> = ranked.iter().take(slots).map(|r| r.1).collect();
        if slots > 0 && !struggling {
            let stale = self.upload.optimistic.is_none_or(|(conn, at)| {
                ctx.now.since(at) >= OPTIMISTIC_EVERY
                    || chosen.contains(&conn)
                    || !ranked.iter().any(|r| r.1 == conn)
            });
            if stale {
                let rest: Vec<ConnId> = ranked.iter().skip(slots).map(|r| r.1).collect();
                self.upload.optimistic = (!rest.is_empty()).then(|| {
                    let i = (ctx.rng.next_u64() % rest.len() as u64) as usize;
                    (rest[i], ctx.now)
                });
            }
            chosen.extend(self.upload.optimistic.map(|(conn, _)| conn));
        }
        for p in self.peers.values_mut().filter(|p| p.is_active()) {
            let unchoke = chosen.contains(&p.conn);
            if unchoke == p.unchoked {
                continue;
            }
            p.unchoked = unchoke;
            if unchoke {
                p.send(&Message::Unchoke, ctx.out);
                continue;
            }
            p.send(&Message::Choke, ctx.out);
            let asked: Vec<BlockRef> = p.asked.drain(..).collect();
            if p.fast {
                for b in asked {
                    p.send(&Message::Reject(b), ctx.out);
                }
            }
        }
    }

    /// Tells peers that speak peer exchange who else we are connected to.
    pub(super) fn exchange_peers(&mut self, ctx: &mut Ctx) {
        if self.private || ctx.now.since(self.upload.pex_at) < PEX_EVERY {
            return;
        }
        self.upload.pex_at = ctx.now;
        let count = self.pieces.as_ref().map_or(0, |p| p.count());
        let live: HashMap<SocketAddr, u8> = self
            .peers
            .values()
            .filter(|p| p.is_active())
            .filter_map(|p| {
                let addr = p.listen_addr()?;
                let ext = p.ext.as_ref();
                let mut flags = 0;
                if p.holdings.is_seed(count) {
                    flags |= pex::FLAG_SEED;
                }
                if p.utp {
                    flags |= pex::FLAG_UTP;
                }
                if ext.is_some_and(|e| e.ut_holepunch != 0) {
                    flags |= pex::FLAG_HOLEPUNCH;
                }
                Some((addr, flags))
            })
            .collect();
        for p in self.peers.values_mut().filter(|p| p.is_active()) {
            let id = p.ext.as_ref().map_or(0, |e| e.ut_pex);
            if id == 0 {
                continue;
            }
            let own = p.listen_addr();
            let added: Vec<(SocketAddr, u8)> = live
                .iter()
                .filter(|(a, _)| Some(**a) != own && !p.pex_sent.contains(*a))
                .take(PEX_MAX)
                .map(|(a, f)| (*a, *f))
                .collect();
            let dropped: Vec<SocketAddr> = p
                .pex_sent
                .iter()
                .filter(|a| !live.contains_key(*a))
                .take(PEX_MAX)
                .copied()
                .collect();
            if added.is_empty() && dropped.is_empty() {
                continue;
            }
            p.pex_sent.extend(added.iter().map(|a| a.0));
            for a in &dropped {
                p.pex_sent.remove(a);
            }
            p.send(
                &Message::Extended(id, pex::message(&added, &dropped)),
                ctx.out,
            );
        }
    }

    /// Complete and short of its seeding goal, or seeding from the cache where the host
    /// wants that.
    pub fn is_seeding(&self, config: &Config, now: Time) -> bool {
        if config.upload_rate == 0 || self.parked {
            return false;
        }
        // A kept torrent's store is its files, not the cache.
        if config.seed_cached && self.keep.is_none() && self.cached.len() > 0 {
            return true;
        }
        let Some(totals) = self
            .totals(now)
            .filter(|_| self.upload.seeding_since.is_some())
        else {
            return false;
        };
        let (by_ratio, by_time) = (config.seed_ratio > 0.0, !config.seed_time.is_zero());
        let ratio_met = by_ratio
            && totals.uploaded as f64 >= config.seed_ratio * totals.downloaded.max(1) as f64;
        let time_met = by_time && totals.seeding >= config.seed_time;
        (by_ratio || by_time) && !ratio_met && !time_met
    }

    pub fn totals(&self, now: Time) -> Option<Totals> {
        let prior = self.keep.as_ref()?.prior;
        let seeding = self
            .upload
            .seeding_since
            .map_or(Duration::ZERO, |s| now.since(s));
        Some(Totals {
            downloaded: prior.downloaded + self.stats.downloaded,
            uploaded: prior.uploaded + self.stats.uploaded,
            seeding: prior.seeding + seeding,
        })
    }

    /// Once every piece is held, connected seeds have nothing for us and we nothing for them.
    pub(super) fn drop_seeds(&mut self, ctx: &mut Ctx) {
        let Some(pieces) = self.pieces.as_ref() else {
            return;
        };
        if !pieces.have.is_full() || !self.cached.doubted.is_empty() {
            return;
        }
        let count = pieces.count();
        let seeds: Vec<ConnId> = self
            .peers
            .values()
            .filter(|p| p.is_active() && p.holdings.is_seed(count))
            .map(|p| p.conn)
            .collect();
        for conn in seeds {
            self.remove_peer(conn, true, ctx);
        }
    }
}
