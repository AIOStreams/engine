use std::collections::HashSet;

/// Bytes queued for the disk before more pieces are left out, so a slow disk
/// can't hold pieces in memory without bound.
const WRITE_BACKLOG: u64 = 32 << 20;

/// A torrent's verified pieces in the host's disk cache, counting those still
/// being written.
#[derive(Default)]
pub(crate) struct DiskCache {
    pieces: HashSet<u32>,
    /// Pieces from a cache that wasn't closed cleanly, hashed again before use.
    pub doubted: HashSet<u32>,
    writing: u64,
}

impl DiskCache {
    pub fn contains(&self, piece: u32) -> bool {
        self.pieces.contains(&piece)
    }

    pub fn len(&self) -> usize {
        self.pieces.len()
    }

    pub fn pieces(&self) -> impl Iterator<Item = u32> + '_ {
        self.pieces.iter().copied()
    }

    pub fn has_room_to_write(&self, len: u64) -> bool {
        self.writing == 0 || self.writing + len <= WRITE_BACKLOG
    }

    pub fn writing(&mut self, piece: u32, len: u64) {
        self.pieces.insert(piece);
        self.writing += len;
    }

    pub fn writes_pending(&self) -> bool {
        self.writing > 0
    }

    pub fn written(&mut self, len: u64) {
        self.writing = self.writing.saturating_sub(len);
    }

    pub fn restore(&mut self, piece: u32, trusted: bool) {
        if self.pieces.insert(piece) && !trusted {
            self.doubted.insert(piece);
        }
    }

    pub fn remove(&mut self, piece: u32) -> bool {
        self.doubted.remove(&piece);
        self.pieces.remove(&piece)
    }
}
