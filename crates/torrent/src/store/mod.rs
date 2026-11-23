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

/// Verified pieces held in memory.
#[derive(Default)]
pub(crate) struct MemoryStore {
    pieces: HashMap<u32, Arc<Vec<u8>>>,
    bytes: u64,
}

impl MemoryStore {
    pub fn get(&self, piece: u32) -> Option<&Arc<Vec<u8>>> {
        self.pieces.get(&piece)
    }

    pub fn contains(&self, piece: u32) -> bool {
        self.pieces.contains_key(&piece)
    }

    pub fn insert(&mut self, piece: u32, buf: Arc<Vec<u8>>) {
        self.bytes += buf.len() as u64;
        if let Some(old) = self.pieces.insert(piece, buf) {
            self.bytes -= old.len() as u64;
        }
    }

    pub fn remove(&mut self, piece: u32) -> Option<Arc<Vec<u8>>> {
        let buf = self.pieces.remove(&piece)?;
        self.bytes -= buf.len() as u64;
        Some(buf)
    }

    pub fn bytes(&self) -> u64 {
        self.bytes
    }

    pub fn pieces(&self) -> impl Iterator<Item = u32> + '_ {
        self.pieces.keys().copied()
    }
}
