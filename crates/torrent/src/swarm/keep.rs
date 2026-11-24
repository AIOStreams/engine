use super::Torrent;
use crate::Metainfo;
use crate::bitfield::Bitfield;
use crate::ctx::Ctx;
use crate::store::DiskCache;
use std::time::Duration;

/// What a kept torrent has done across runs, for its seeding goal and for hosts to show.
#[derive(Debug, Clone, Copy, Default, PartialEq)]
pub struct Totals {
    pub downloaded: u64,
    pub uploaded: u64,
    pub seeding: Duration,
}

/// How much of a kept torrent's files is written, in pieces.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct KeptProgress {
    pub pieces: u32,
    pub written: u32,
    pub completed: bool,
}

/// A torrent whose files are kept: every verified piece of them is written, and the
/// rest is fetched in order once streams have what they need.
pub(crate) struct Keep {
    /// File indices kept; `None` for all.
    files: Option<Vec<usize>>,
    /// Pieces of the files kept, once the metadata is known.
    pieces: Option<Bitfield>,
    /// No piece before this one is missing.
    cursor: u32,
    pub completed: bool,
    /// How many pieces were written, and how many of those are doubted, at the last
    /// completion check.
    checked: (usize, usize),
    /// Earlier runs' totals.
    pub prior: Totals,
}

impl Keep {
    pub fn new(files: Option<Vec<usize>>, prior: Totals) -> Keep {
        Keep {
            files,
            pieces: None,
            cursor: 0,
            completed: false,
            checked: (usize::MAX, 0),
            prior,
        }
    }

    pub fn resolve(&mut self, meta: &Metainfo) {
        let mut pieces = Bitfield::new(meta.piece_count());
        for (i, f) in meta.files().iter().enumerate() {
            let chosen = self.files.as_ref().is_none_or(|files| files.contains(&i));
            if chosen && !f.is_padding() && f.length() > 0 {
                for piece in meta.pieces_in(f.offset(), f.offset() + f.length()) {
                    pieces.set(piece);
                }
            }
        }
        self.pieces = Some(pieces);
    }

    pub fn wants(&self, piece: u32) -> bool {
        self.pieces.as_ref().is_some_and(|p| p.get(piece))
    }

    /// Up to `max` kept pieces still to fetch, in order, that `needs` allows.
    pub fn fill(
        &mut self,
        cached: &DiskCache,
        max: usize,
        needs: impl Fn(u32) -> bool,
    ) -> Vec<u32> {
        let Some(pieces) = &self.pieces else {
            return Vec::new();
        };
        while self.cursor < pieces.len()
            && (!pieces.get(self.cursor) || cached.contains(self.cursor))
        {
            self.cursor += 1;
        }
        (self.cursor..pieces.len())
            .filter(|&p| pieces.get(p) && !cached.contains(p) && needs(p))
            .take(max)
            .collect()
    }

    /// A kept piece is missing again.
    pub fn lost(&mut self, piece: u32) {
        self.cursor = self.cursor.min(piece);
        self.completed = false;
    }

    pub fn progress(&self, cached: &DiskCache) -> KeptProgress {
        let Some(pieces) = &self.pieces else {
            return KeptProgress::default();
        };
        KeptProgress {
            pieces: pieces.ones().count() as u32,
            written: pieces.ones().filter(|&p| cached.contains(p)).count() as u32,
            completed: self.completed,
        }
    }

    /// True once, when the last kept piece has been written.
    pub fn check(&mut self, cached: &DiskCache) -> bool {
        let Some(pieces) = &self.pieces else {
            return false;
        };
        let now = (cached.len(), cached.doubted.len());
        if self.completed || cached.writes_pending() || now == self.checked {
            return false;
        }
        self.checked = now;
        self.completed = cached.doubted.is_empty() && pieces.ones().all(|p| cached.contains(p));
        self.completed
    }
}

impl Torrent {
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
}
