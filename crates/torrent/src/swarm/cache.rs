//! The disk cache and kept files: writing verified pieces, reading them back, rechecking.

use super::Torrent;
use crate::action::{Action, Digest};
use crate::ctx::Ctx;
use crate::store::{Chunk, DiskCache};
use std::sync::Arc;

/// Pieces of kept files read back and hashed at once after an unclean stop.
const RECHECKS: usize = 2;

impl Torrent {
    pub fn open_cache(&mut self, ctx: &mut Ctx) {
        let wanted = ctx.config.disk > 0 || self.keep.is_some();
        if wanted && self.meta.is_some() && !self.cache_open && !self.parked {
            self.cache_open = true;
            self.opening += 1;
            ctx.out.act(Action::OpenCache {
                torrent: self.hash,
                keep: self.keep.is_some(),
            });
        }
    }

    pub(super) fn close_cache(&mut self, ctx: &mut Ctx) {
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

    pub(super) fn cache(&mut self, piece: u32, buf: &Arc<Vec<u8>>, ctx: &mut Ctx) {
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

    pub(super) fn load(&mut self, piece: u32, ctx: &mut Ctx) {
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
        // Served before anything is evicted, or a piece loaded for a peer can go before it's sent.
        self.serve_all(ctx);
        self.on_verified(piece, ctx);
    }

    pub(super) fn rechecked(
        &mut self,
        piece: u32,
        buf: Arc<Vec<u8>>,
        digest: Digest,
        ctx: &mut Ctx,
    ) {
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
        if self.wanted(piece) {
            self.store.insert(piece, buf);
            self.serve_all(ctx);
        } else if let Some(pieces) = self.pieces.as_mut() {
            pieces.recycle(buf);
        }
        self.on_verified(piece, ctx);
        self.recheck_kept(ctx);
    }

    /// Whether a reader waits in the piece or a peer asked for some of it: what a piece
    /// checked in the background is kept in memory for.
    fn wanted(&self, piece: u32) -> bool {
        let Some(meta) = self.meta.as_ref() else {
            return false;
        };
        let start = meta.piece_offset(piece);
        let end = start + meta.piece_size(piece) as u64;
        let read = self
            .waiters
            .iter()
            .any(|w| w.at.is_some_and(|at| (start..end).contains(&at)));
        read || self
            .peers
            .values()
            .any(|p| p.asked.iter().any(|b| b.piece == piece))
    }

    /// Hashes the doubted pieces of kept files in the background, a few at a time.
    pub(super) fn recheck_kept(&mut self, ctx: &mut Ctx) {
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
        let piece_length = u64::from(meta.piece_length());
        let fill_blocked = self.is_filling() && !self.cached.has_room_to_write(piece_length);
        self.cached.written(u64::from(meta.piece_size(piece)));
        // Background requests can resume now that the write backlog has room.
        if fill_blocked && self.cached.has_room_to_write(piece_length) {
            self.wants_dirty = true;
            self.assign_due = true;
        }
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
        // Each open gets one answer, also one closed again before it came.
        self.opening = self.opening.saturating_sub(1);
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
}

#[cfg(test)]
mod tests {
    use super::super::{Keep, Torrent, Totals};
    use crate::metainfo::tests::torrent;
    use crate::rand::Rng;
    use crate::{Config, Profile, Source, Time};

    #[test]
    fn background_download_resumes_when_disk_writes_make_room() {
        let piece_length = 2 << 20;
        let source = Source::torrent(&torrent(&[("video.mkv", 64 << 20)], piece_length)).unwrap();
        let mut swarm = Torrent::new(
            source,
            &Config::new(Profile::Server),
            &mut Rng::new(0),
            Time::ZERO,
        );
        let mut keep = Keep::new(None, Totals::default());
        keep.resolve(swarm.meta.as_ref().unwrap());
        swarm.keep = Some(keep);
        swarm.cache_open = true;

        let mut next_piece = 0;
        while swarm.cached.has_room_to_write(u64::from(piece_length)) {
            swarm.cached.writing(next_piece, u64::from(piece_length));
            next_piece += 1;
        }
        let memory = 128 << 20;
        swarm.assign_due = false;
        swarm.refresh_wants(memory);
        assert!(swarm.wants.is_empty());

        swarm.written(0, true);
        assert!(swarm.assign_due());
        swarm.refresh_wants(memory);
        assert_eq!(swarm.wants.first().map(|want| want.piece), Some(next_piece));

        // Further writes should not trigger another pass while there is already room.
        swarm.assign_due = false;
        swarm.written(1, true);
        assert!(!swarm.assign_due());
        assert!(!swarm.wants_dirty);
    }
}
