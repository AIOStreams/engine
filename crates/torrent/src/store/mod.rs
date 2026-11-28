mod disk;

pub(crate) use disk::DiskCache;

use std::collections::HashMap;
use std::fmt;
use std::ops::{Deref, Range};
use std::sync::Arc;

/// Bytes of a piece, shared without copying.
#[derive(Clone)]
pub struct Chunk {
    buf: Arc<Vec<u8>>,
    range: Range<usize>,
}

impl Chunk {
    pub(crate) fn new(buf: Arc<Vec<u8>>, range: Range<usize>) -> Chunk {
        debug_assert!(range.end <= buf.len());
        Chunk { buf, range }
    }

    pub(crate) fn owned(data: Vec<u8>) -> Chunk {
        let len = data.len();
        Chunk {
            buf: Arc::new(data),
            range: 0..len,
        }
    }
}

impl Deref for Chunk {
    type Target = [u8];

    fn deref(&self) -> &[u8] {
        &self.buf[self.range.clone()]
    }
}

impl AsRef<[u8]> for Chunk {
    fn as_ref(&self) -> &[u8] {
        self
    }
}

impl fmt::Debug for Chunk {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "Chunk({} bytes)", self.range.len())
    }
}

/// Bytes of a verified piece held in memory: all of it, or the part readers still need.
pub(crate) struct Held {
    pub buf: Arc<Vec<u8>>,
    /// Where `buf` starts in the piece.
    pub start: u32,
    pub whole: bool,
    /// Its place in the order pieces were stored.
    stored: u64,
}

impl Held {
    pub fn contains(&self, at: u32) -> bool {
        at >= self.start && ((at - self.start) as usize) < self.buf.len()
    }

    pub fn end(&self) -> u32 {
        self.start + self.buf.len() as u32
    }
}

/// Verified pieces held in memory.
#[derive(Default)]
pub(crate) struct MemoryStore {
    pieces: HashMap<u32, Held>,
    bytes: u64,
    stored: u64,
}

impl MemoryStore {
    pub fn get(&self, piece: u32) -> Option<&Held> {
        self.pieces.get(&piece)
    }

    pub fn has_whole(&self, piece: u32) -> bool {
        self.pieces.get(&piece).is_some_and(|h| h.whole)
    }

    /// Whether the bytes `from..to` of the piece are held.
    pub fn covers(&self, piece: u32, from: u32, to: u32) -> bool {
        self.pieces
            .get(&piece)
            .is_some_and(|h| from >= h.start && to <= h.end())
    }

    pub fn insert(&mut self, piece: u32, buf: Arc<Vec<u8>>) {
        self.bytes += buf.len() as u64;
        self.stored += 1;
        let held = Held {
            buf,
            start: 0,
            whole: true,
            stored: self.stored,
        };
        if let Some(old) = self.pieces.insert(piece, held) {
            self.bytes -= old.buf.len() as u64;
        }
    }

    /// Keeps only `keep` of a piece, copying it out; returns the buffer let go.
    pub fn trim(&mut self, piece: u32, keep: Range<u32>) -> Option<Arc<Vec<u8>>> {
        let h = self.pieces.get_mut(&piece)?;
        let (from, to) = (keep.start.max(h.start), keep.end.min(h.end()));
        if from >= to {
            return self.remove(piece);
        }
        let range = (from - h.start) as usize..(to - h.start) as usize;
        let kept = Arc::new(h.buf[range].to_vec());
        self.bytes -= (h.buf.len() - kept.len()) as u64;
        h.start = from;
        h.whole = false;
        Some(std::mem::replace(&mut h.buf, kept))
    }

    pub fn remove(&mut self, piece: u32) -> Option<Arc<Vec<u8>>> {
        let held = self.pieces.remove(&piece)?;
        self.bytes -= held.buf.len() as u64;
        Some(held.buf)
    }

    pub fn bytes(&self) -> u64 {
        self.bytes
    }

    pub fn pieces(&self) -> impl Iterator<Item = u32> + '_ {
        self.pieces.keys().copied()
    }

    pub fn newest_first(&self) -> Vec<u32> {
        let mut pieces: Vec<(u64, u32)> = self.pieces.iter().map(|(p, h)| (h.stored, *p)).collect();
        pieces.sort_unstable_by(|a, b| b.cmp(a));
        pieces.into_iter().map(|(_, p)| p).collect()
    }
}
