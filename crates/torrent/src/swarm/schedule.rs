//! Which block goes to which peer.

use super::demand::Want;
use super::pieces::Pieces;
use crate::Time;
use crate::action::Outbox;
use crate::id::{ConnId, IdMap};
use crate::peer::{Inflight, Peer};
use crate::wire::{BLOCK, BlockRef, Message};
use std::time::Duration;

/// Rate assumed for a peer not yet measured.
const PRIOR_RATE: f64 = 128.0 * 1024.0;
/// A block outstanding this long from a trusted peer is asked of another too.
const RACE_TRUSTED: Duration = Duration::from_millis(1000);
const RACE_TRUSTED_START: Duration = Duration::from_millis(600);
const RACE_UNTRUSTED: Duration = Duration::from_millis(300);
/// Blocks at the very start of the head and tail are raced at once.
const RACE_AT_ONCE: u32 = 16;
const MAX_RACES: usize = 64;
/// Extra requests a peer may take beyond its pipeline to win a race.
const RACE_SLACK: u32 = 4;
/// A peer that has sent nothing for this long since it was asked loses its requests.
const STALL: Duration = Duration::from_secs(15);
const MIN_TIMEOUT: Duration = Duration::from_secs(10);

struct Candidate {
    conn: ConnId,
    room: u32,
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
/// has room, keeping pieces with one peer where it can.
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
            queued: p.inflight.len() as u32,
            rate: if p.rate.get() > 1024.0 {
                p.rate.get()
            } else {
                PRIOR_RATE
            },
            latency: p.rtt.map_or(0.1, |r| r.as_secs_f64() / 2.0),
            proven: p.proven(best),
            seed: p.holdings.is_seed(count),
        })
        .collect();
    let mut open = cands.len();
    if open == 0 {
        return;
    }
    let proven = peers
        .values()
        .filter(|p| p.can_request() && p.proven(best))
        .count();
    for want in wants {
        if pieces.free_blocks(want.piece) == 0 {
            continue;
        }
        let owner = pieces.partial(want.piece).and_then(|p| p.owner);
        loop {
            let mut pick = None;
            let mut pick_eta = f64::MAX;
            for (i, c) in cands.iter().enumerate() {
                if c.room == 0 || (want.urgent && proven >= 2 && !c.proven) {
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
            request(
                peers.get_mut(&c.conn).unwrap(),
                pieces,
                want.piece,
                block,
                now,
                out,
            );
            c.room -= 1;
            c.queued += 1;
            if c.room == 0 {
                open -= 1;
            }
            if open == 0 || pieces.free_blocks(want.piece) == 0 {
                break;
            }
        }
        if open == 0 {
            break;
        }
    }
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

/// Asks a second, faster peer for urgent blocks whose holder is late and, when
/// `confirm` is set, for a second copy of urgent blocks no trusted peer sent.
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
    let best = best_rate(peers);
    let proven = peers
        .values()
        .filter(|p| p.can_request() && p.proven(best))
        .count();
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
        let late: Vec<(u32, ConnId)> = partial
            .blocks
            .iter()
            .enumerate()
            .filter(|(_, b)| {
                !b.received() && b.askers() < 2 && (b.writer.is_some() || b.askers() == 1)
            })
            .filter_map(|(i, b)| {
                let holder = b.writer.or(b.asked[0])?;
                let trusted = peers.get(&holder).is_some_and(|p| p.proven(best));
                let position = if partial.reverse {
                    partial.blocks.len() - 1 - i
                } else {
                    i
                } as u32;
                let limit = if at_start && position < RACE_AT_ONCE {
                    Duration::ZERO
                } else if !trusted {
                    RACE_UNTRUSTED
                } else if starting {
                    RACE_TRUSTED_START
                } else {
                    RACE_TRUSTED
                };
                (now.since(b.at) >= limit).then_some((i as u32, holder))
            })
            .collect();
        let unconfirmed: Vec<(u32, ConnId)> = if confirm {
            partial
                .blocks
                .iter()
                .enumerate()
                .filter(|(_, b)| !b.confirmed && !b.disputed && b.confirming.is_none())
                .filter_map(|(i, b)| Some((i as u32, b.from?)))
                .filter(|(_, from)| !peers.get(from).is_some_and(Peer::trusted))
                .collect()
        } else {
            Vec::new()
        };
        let asks = late
            .into_iter()
            .map(|(block, holder)| (block, holder, false));
        let asks = asks.chain(
            unconfirmed
                .into_iter()
                .map(|(block, from)| (block, from, true)),
        );
        for (block, holder, second_copy) in asks {
            let other = peers
                .values()
                .filter(|p| p.conn != holder && p.can_request() && p.has(want.piece))
                .filter(|p| p.inflight.len() < (p.cap + RACE_SLACK) as usize)
                .filter(|p| proven == 0 || p.proven(best))
                .min_by(|a, b| a.eta(PRIOR_RATE).total_cmp(&b.eta(PRIOR_RATE)))
                .map(|p| p.conn);
            let Some(other) = other else { continue };
            let asked = if second_copy {
                pieces.confirm(want.piece, block, other)
            } else {
                pieces.race(want.piece, block, other)
            };
            if asked {
                request(
                    peers.get_mut(&other).unwrap(),
                    pieces,
                    want.piece,
                    block,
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
