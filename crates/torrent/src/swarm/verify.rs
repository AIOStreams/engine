//! Blocks arriving, pieces hashed, and the peers whose data failed.

use super::pieces::{Delivery, Sent, Write};
use super::{Doubt, TAKE_OVER, Torrent};
use crate::action::{Action, Digest, Event};
use crate::ctx::Ctx;
use crate::id::ConnId;
use crate::metainfo::Check;
use crate::store::Chunk;
use crate::wire::{BLOCK, BlockRef, Message};
use std::sync::Arc;

impl Torrent {
    pub(super) fn on_block(&mut self, conn: ConnId, b: BlockRef, ctx: &mut Ctx) {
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

    pub(super) fn block_done(&mut self, conn: ConnId, block: BlockRef, ctx: &mut Ctx) {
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

    pub(super) fn hash(&self, piece: u32, buf: Arc<Vec<u8>>, check: Check, ctx: &mut Ctx) {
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
    pub(super) fn check_unhashed(&mut self, ctx: &mut Ctx) {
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
            self.announce_completion(ctx.now);
        } else {
            let sent = pieces.failed(piece);
            let size = pieces.meta.piece_size(piece) as u64;
            self.stats.hash_fails += 1;
            self.stats.wasted += size;
            self.stats.corrupt += size;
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

    pub(super) fn on_verified(&mut self, piece: u32, ctx: &mut Ctx) {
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
}
