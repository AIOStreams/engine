//! Keeping what pieces hold in memory within the budget.

use super::Torrent;
use crate::ctx::Ctx;
use crate::id::ConnId;
use crate::peer::Peer;
use std::collections::HashSet;
use std::ops::Range;
use std::time::Duration;

/// How long a peer has to show its rate before it can be trimmed.
const SETTLE: Duration = Duration::from_secs(20);
/// Smallest saving worth copying a held piece's remaining bytes for.
const MIN_TRIM: u64 = 1 << 20;
/// Bytes of held pieces no reader needs that stay anyway, newest first, for a peer to ask
/// for or a reader to come back to.
const SPARE: u64 = 16 << 20;

impl Torrent {
    pub(super) fn evict(&mut self, budget: u64) {
        self.memory = budget;
        self.release(budget);
        self.evict_to(budget);
    }

    /// Drops the held pieces readers don't need and peers aren't fetching, past the newest
    /// `SPARE` of them.
    pub(super) fn release(&mut self, budget: u64) {
        let (Some(meta), Some(pieces)) = (self.meta.as_ref(), self.pieces.as_mut()) else {
            return;
        };
        let share = budget / self.streams.len().max(1) as u64;
        let zones: Vec<(u64, u64)> = self.streams.iter().flat_map(|s| s.held(meta, share)).collect();
        let asked: HashSet<u32> = self
            .peers
            .values()
            .flat_map(|p| p.asked.iter().map(|b| b.piece))
            .collect();
        let mut spare = 0;
        for piece in self.store.newest_first() {
            let start = meta.piece_offset(piece);
            let end = start + meta.piece_size(piece) as u64;
            if asked.contains(&piece) || zones.iter().any(|&(from, to)| from < end && start < to) {
                continue;
            }
            let len = self.store.get(piece).map_or(0, |h| h.buf.len() as u64);
            if spare + len <= SPARE {
                spare += len;
                continue;
            }
            if let Some(buf) = self.store.remove(piece) {
                pieces.recycle(buf);
            }
            if !self.cached.contains(piece) {
                pieces.evicted(piece);
            }
        }
    }

    /// Drops held pieces farthest from every reader until memory fits the budget,
    /// then cuts the pieces readers keep down to the bytes they need.
    fn evict_to(&mut self, budget: u64) {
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
        cuts.sort_unstable_by_key(|c| std::cmp::Reverse(c.0));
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

    /// Drops the slowest peers that have had time to prove themselves, down to the target.
    pub(super) fn trim(&mut self, ctx: &mut Ctx) {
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
}
