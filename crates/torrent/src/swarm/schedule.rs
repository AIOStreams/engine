//! Which block goes to which peer.

use super::Torrent;
use super::demand::{self, Stream, Want};
use super::pieces::{Block, Pieces};
use crate::Time;
use crate::action::Outbox;
use crate::ctx::Ctx;
use crate::id::{ConnId, IdMap};
use crate::peer::{Inflight, Peer};
use crate::wire::{BLOCK, BlockRef, Message};
use std::collections::HashSet;
use std::time::Duration;

/// Rate assumed for a peer not yet measured.
const PRIOR_RATE: f64 = 128.0 * 1024.0;
/// Blocks at the very start of the head and tail are raced at once.
const RACE_AT_ONCE: u32 = 16;
const MAX_RACES: usize = 64;
/// A block asked for this recently isn't raced yet.
const RACE_FLOOR: Duration = Duration::from_millis(100);
/// Seconds sooner another peer must deliver a late block to be asked for it too.
const RACE_GAIN: f64 = 0.25;
/// Only blocks a reader reaches this soon get a second copy to confirm them.
const CONFIRM_HORIZON: Duration = Duration::from_millis(1500);
/// A peer that has sent nothing for this long since it was asked loses its requests.
const STALL: Duration = Duration::from_secs(15);
const MIN_TIMEOUT: Duration = Duration::from_secs(10);

struct Candidate {
    conn: ConnId,
    room: u32,
    /// Room for blocks that aren't urgent.
    ahead: u32,
    queued: u32,
    rate: f64,
    latency: f64,
    proven: bool,
    seed: bool,
}

pub(crate) fn best_rate(peers: &IdMap<ConnId, Peer>) -> f64 {
    peers.values().map(|p| p.rate.get()).fold(0.0, f64::max)
}

/// Fills free pipeline room in want order. Urgent blocks go to whoever would
/// deliver them first among peers with a proven rate; the rest go to whoever
/// has room left beside what urgent blocks keep, holding pieces with one peer where it can.
pub(crate) fn assign(
    peers: &mut IdMap<ConnId, Peer>,
    pieces: &mut Pieces,
    wants: &[Want],
    now: Time,
    out: &mut Outbox,
) {
    let best = best_rate(peers);
    let count = pieces.count();
    let mut cands: Vec<Candidate> = peers
        .values()
        .filter(|p| p.can_request() && p.room() > 0)
        .map(|p| Candidate {
            conn: p.conn,
            room: p.room(),
            ahead: p.ahead_room(),
            queued: p.inflight.len() as u32,
            rate: p.rate_or(PRIOR_RATE),
            latency: p.rtt.map_or(0.1, |r| r.as_secs_f64() / 2.0),
            proven: p.proven(best),
            seed: p.holdings.is_seed(count),
        })
        .collect();
    let mut open = cands.len();
    let mut open_ahead = cands.iter().filter(|c| c.ahead > 0).count();
    if open == 0 {
        return;
    }
    let proven = peers
        .values()
        .filter(|p| p.can_request() && p.proven(best))
        .count();
    for want in wants {
        if !want.urgent && open_ahead == 0 {
            break;
        }
        if pieces.free_blocks(want.piece) == 0 {
            continue;
        }
        let (owner, avoid) = pieces
            .partial(want.piece)
            .map(|p| (p.owner, p.avoid.clone()))
            .unwrap_or_default();
        loop {
            let mut pick = soonest(&cands, peers, want, owner, proven, &avoid);
            if pick.is_none() && !avoid.is_empty() {
                pick = soonest(&cands, peers, want, owner, proven, &[]);
            }
            let Some(i) = pick else { break };
            let c = &mut cands[i];
            let Some(block) = pieces.ask(want.piece, c.conn, want.reverse, now) else {
                break;
            };
            if !want.urgent
                && let Some(p) = pieces.partial_mut(want.piece)
                && p.owner.is_none()
            {
                p.owner = Some(c.conn);
            }
            let peer = peers.get_mut(&c.conn).unwrap();
            request(peer, pieces, want.piece, block, now, out);
            c.room -= 1;
            c.queued += 1;
            // A web seed takes the rest of the piece: it is cheapest asked for long runs.
            while peer.is_web()
                && c.room > 0
                && let Some(next) = pieces.ask(want.piece, c.conn, want.reverse, now)
            {
                request(peer, pieces, want.piece, next, now, out);
                c.room -= 1;
                c.queued += 1;
            }
            if c.room == 0 {
                open -= 1;
            }
            if c.ahead > 0 && (c.ahead == 1 || c.room == 0) {
                open_ahead -= 1;
            }
            c.ahead = c.ahead.saturating_sub(1).min(c.room);
            if open == 0 || (!want.urgent && open_ahead == 0) || pieces.free_blocks(want.piece) == 0
            {
                break;
            }
        }
        if open == 0 {
            break;
        }
    }
}

fn soonest(
    cands: &[Candidate],
    peers: &IdMap<ConnId, Peer>,
    want: &Want,
    owner: Option<ConnId>,
    proven: usize,
    avoid: &[ConnId],
) -> Option<usize> {
    let mut pick = None;
    let mut pick_eta = f64::MAX;
    for (i, c) in cands.iter().enumerate() {
        let room = if want.urgent { c.room } else { c.ahead };
        if room == 0 || (want.urgent && proven >= 2 && !c.proven) || avoid.contains(&c.conn) {
            continue;
        }
        if !c.seed && !peers[&c.conn].has(want.piece) {
            continue;
        }
        let mut eta = (c.queued + 1) as f64 * BLOCK as f64 / c.rate + c.latency;
        if !want.urgent && owner == Some(c.conn) {
            eta *= 0.5;
        }
        if eta < pick_eta {
            pick = Some(i);
            pick_eta = eta;
        }
    }
    pick
}

fn request(peer: &mut Peer, pieces: &Pieces, piece: u32, block: u32, now: Time, out: &mut Outbox) {
    peer.inflight.push_back(Inflight {
        piece,
        block,
        at: now,
    });
    let length = pieces.block_len(piece, block);
    peer.send(
        &Message::Request(BlockRef {
            piece,
            offset: block * BLOCK,
            length,
        }),
        out,
    );
}

/// A block to ask one more peer for.
struct Late {
    block: u32,
    /// Seconds until the peers asked would deliver it.
    eta: f64,
    /// Whose request makes room when two are asked already.
    drop: Option<ConnId>,
    /// Peers that hold it or a copy of it already.
    busy: [Option<ConnId>; 3],
}

/// Asks another peer for urgent blocks the peers asked won't deliver before a
/// reader reaches them, when it would deliver them clearly sooner, and, when
/// `confirm` is set, for a second copy of soon-due blocks no trusted peer sent.
/// `starting` is set until the stream's first bytes have arrived.
pub(crate) fn race(
    peers: &mut IdMap<ConnId, Peer>,
    pieces: &mut Pieces,
    wants: &[Want],
    starting: bool,
    confirm: bool,
    now: Time,
    out: &mut Outbox,
) {
    let mut races = 0;
    let mut first_urgent = true;
    for want in wants.iter().filter(|w| w.urgent) {
        let first = std::mem::take(&mut first_urgent);
        let at_start = starting && (first || want.reverse);
        let Some(partial) = pieces.partial(want.piece) else {
            continue;
        };
        if partial.hashing {
            continue;
        }
        let due = want.due.as_secs_f64();
        let avoid = partial.avoid.clone();
        let mut asks: Vec<(Late, bool)> = Vec::new();
        for (i, b) in partial.blocks.iter().enumerate() {
            if b.received() {
                if confirm
                    && want.due < CONFIRM_HORIZON
                    && !b.confirmed
                    && !b.disputed
                    && b.confirming.is_none()
                    && let Some(from) = b.from
                    && !peers.get(&from).is_some_and(Peer::trusted)
                {
                    let busy = [Some(from), None, None];
                    let block = i as u32;
                    asks.push((
                        Late {
                            block,
                            eta: f64::INFINITY,
                            drop: None,
                            busy,
                        },
                        true,
                    ));
                }
                continue;
            }
            if b.writer.is_none() && b.askers() == 0 {
                continue;
            }
            let position = if partial.reverse {
                partial.blocks.len() - 1 - i
            } else {
                i
            } as u32;
            let at_once = at_start && position < RACE_AT_ONCE && b.askers() < 2;
            if !at_once && now.since(b.at) < RACE_FLOOR {
                continue;
            }
            let block = i as u32;
            let eta = arrival(peers, b, want.piece, block, now);
            if !at_once && eta <= due {
                continue;
            }
            let drop = (b.askers() == 2).then(|| slowest(peers, b, want.piece, block, now));
            let busy = [b.asked[0], b.asked[1], b.writer];
            asks.push((
                Late {
                    block,
                    eta: if at_once { f64::INFINITY } else { eta },
                    drop: drop.flatten(),
                    busy,
                },
                false,
            ));
        }
        for (late, second_copy) in asks {
            let other = racer(peers, want.piece, &late.busy, &avoid, now)
                .filter(|(_, eta)| eta + RACE_GAIN < late.eta)
                .map(|(conn, _)| conn);
            let Some(other) = other else { continue };
            if let Some(slow) = late.drop {
                cancel(peers, pieces, want.piece, late.block, slow, out);
            }
            let asked = if second_copy {
                pieces.confirm(want.piece, late.block, other)
            } else {
                pieces.race(want.piece, late.block, other)
            };
            if asked {
                request(
                    peers.get_mut(&other).unwrap(),
                    pieces,
                    want.piece,
                    late.block,
                    now,
                    out,
                );
                races += 1;
                if races >= MAX_RACES {
                    return;
                }
            }
        }
    }
}

/// Seconds until the soonest of the block's writer and askers would deliver it.
fn arrival(peers: &IdMap<ConnId, Peer>, b: &Block, piece: u32, block: u32, now: Time) -> f64 {
    let writing = b
        .writer
        .and_then(|w| peers.get(&w))
        .filter(|w| !w.silent_since(b.at, PRIOR_RATE, now))
        .map_or(f64::INFINITY, |w| w.serve_time(0, PRIOR_RATE));
    b.asked
        .iter()
        .flatten()
        .filter(|c| Some(**c) != b.writer)
        .map(|c| asked_eta(peers, *c, piece, block, now))
        .fold(writing, f64::min)
}

/// The asker, other than one already writing it, that would deliver the block last.
fn slowest(
    peers: &IdMap<ConnId, Peer>,
    b: &Block,
    piece: u32,
    block: u32,
    now: Time,
) -> Option<ConnId> {
    b.asked
        .iter()
        .flatten()
        .filter(|c| Some(**c) != b.writer)
        .map(|c| (*c, asked_eta(peers, *c, piece, block, now)))
        .max_by(|a, b| a.1.total_cmp(&b.1))
        .map(|(c, _)| c)
}

/// The peer, other than `busy` and `avoid`, that would deliver a new request for
/// a block of `piece` first, and in how many seconds. Proven peers only, when any are.
pub(super) fn racer(
    peers: &IdMap<ConnId, Peer>,
    piece: u32,
    busy: &[Option<ConnId>],
    avoid: &[ConnId],
    now: Time,
) -> Option<(ConnId, f64)> {
    let best = best_rate(peers);
    let any_proven = peers.values().any(|p| p.can_request() && p.proven(best));
    peers
        .values()
        .filter(|p| !busy.contains(&Some(p.conn)) && !avoid.contains(&p.conn))
        // A web seed fetches its blocks in long runs, so a copy asked of it arrives late.
        .filter(|p| p.can_request() && p.has(piece) && !p.is_web())
        .filter(|p| p.inflight.len() < p.reqq() as usize)
        .filter(|p| !any_proven || p.proven(best))
        .map(|p| (p.conn, p.eta(p.inflight.len(), PRIOR_RATE, now)))
        .filter(|(_, eta)| eta.is_finite())
        .min_by(|a, b| a.1.total_cmp(&b.1))
}

/// Seconds until `conn` would deliver a block it was asked for.
pub(super) fn asked_eta(
    peers: &IdMap<ConnId, Peer>,
    conn: ConnId,
    piece: u32,
    block: u32,
    now: Time,
) -> f64 {
    let Some(p) = peers.get(&conn) else {
        return f64::INFINITY;
    };
    p.queued(piece, block)
        .map_or(f64::INFINITY, |ahead| p.eta(ahead, PRIOR_RATE, now))
}

fn cancel(
    peers: &mut IdMap<ConnId, Peer>,
    pieces: &mut Pieces,
    piece: u32,
    block: u32,
    conn: ConnId,
    out: &mut Outbox,
) {
    pieces.release(piece, block, conn);
    if let Some(p) = peers.get_mut(&conn)
        && p.unqueue(piece, block).is_some()
    {
        let length = pieces.block_len(piece, block);
        p.send(
            &Message::Cancel(BlockRef {
                piece,
                offset: block * BLOCK,
                length,
            }),
            out,
        );
    }
}

/// Gives back requests a peer has sat on far longer than its rate explains,
/// and shrinks the pipeline of a peer that has stopped sending.
pub(crate) fn expire(peers: &mut IdMap<ConnId, Peer>, pieces: &mut Pieces, now: Time) -> u32 {
    let mut expired = 0;
    for peer in peers.values_mut() {
        let Some(oldest) = peer.inflight.front().map(|r| r.at) else {
            continue;
        };
        let stalled = now.since(peer.last_block.max(oldest)) > STALL;
        let queue = peer.inflight.len() as f64 * BLOCK as f64 / peer.rate.get().max(16384.0);
        let limit = Duration::from_secs_f64(queue * 4.0).max(MIN_TIMEOUT);
        let conn = peer.conn;
        peer.inflight.retain(|r| {
            let late = stalled || now.since(r.at) > limit;
            if late {
                pieces.release(r.piece, r.block, conn);
                expired += 1;
            }
            !late
        });
        if stalled {
            peer.cap = 2;
        }
    }
    expired
}

/// Pieces of kept files fetched at once in the background.
const MIN_FILL: usize = 2;
const MAX_FILL: usize = 32;

impl Torrent {
    pub(super) fn refresh_wants(&mut self, memory: u64) {
        if !self.wants_dirty {
            return;
        }
        self.wants_dirty = false;
        self.memory = memory;
        self.release(memory);
        let (Some(meta), Some(pieces)) = (self.meta.as_ref(), self.pieces.as_mut()) else {
            return;
        };
        let mut streams: Vec<&Stream> = self.streams.iter().filter(|s| s.file.is_some()).collect();
        streams.sort_by_key(|s| std::cmp::Reverse(s.last_read));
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
        assign(&mut self.peers, pieces, &self.wants, ctx.now, ctx.out);
        if pieces.partial_bytes() > started {
            self.evict(ctx.memory);
        }
        self.fetch_web(ctx);
    }

    /// A stream is waiting for its first bytes.
    pub(super) fn starting(&self) -> bool {
        self.streams.iter().any(|s| s.delivered == 0)
    }
}
