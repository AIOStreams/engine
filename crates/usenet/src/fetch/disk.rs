//! Where the disk cache holds each article. Records go one after another into slabs,
//! filled in turn; once every slab is full, the oldest is emptied for the next records.
//! An article read back from the half emptied next is placed again, so what is in use
//! stays. The driver does the reading and writing.

use sha1::{Digest, Sha1};
use std::collections::HashMap;

/// An article's name on disk.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct DiskKey(pub u64);

impl DiskKey {
    pub fn of(id: &str) -> DiskKey {
        let digest = Sha1::digest(id.as_bytes());
        DiskKey(u64::from_be_bytes(digest[..8].try_into().expect("8 bytes")))
    }
}

/// A record is a block holding its header, then the article's bytes padded to whole
/// blocks, so records start on one.
pub const BLOCK: u64 = 4096;
/// The size slabs aim for; a large cache has bigger ones rather than more.
const SLAB: u64 = 64 << 20;
const MAX_SLABS: u64 = 256;

pub fn record_len(len: u64) -> u64 {
    BLOCK + len.div_ceil(BLOCK) * BLOCK
}

/// How the cache is cut into slabs.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Layout {
    pub slabs: u32,
    /// Bytes in each, whole blocks.
    pub slab: u64,
}

impl Layout {
    /// The slabs of a cache of `budget` bytes, at least two so emptying one keeps the rest.
    pub fn of(budget: u64) -> Option<Layout> {
        let slabs = (budget / SLAB).clamp(2, MAX_SLABS);
        let slab = budget / slabs / BLOCK * BLOCK;
        (slab > 0).then_some(Layout { slabs: slabs as u32, slab })
    }
}

/// Where an article's record is. Each filling of a slab is a new generation, which its
/// records carry, so a scan tells them from what earlier fillings left past their end.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Spot {
    pub slab: u32,
    pub at: u64,
    pub generation: u64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Stored {
    Cache(Spot),
    /// A file of the host's own, for an article it keeps as no provider has it.
    Kept(DiskKey),
}

/// What a slab held at startup: its generation, and each record's key, offset and
/// length, in order.
#[derive(Debug, Default)]
pub struct Held {
    pub generation: u64,
    pub records: Vec<(DiskKey, u64, u64)>,
}

#[derive(Default)]
pub struct Disk {
    layout: Option<Layout>,
    slabs: Vec<Slab>,
    /// The slab being filled.
    head: usize,
    generation: u64,
    spots: HashMap<DiskKey, Spot>,
}

#[derive(Default)]
struct Slab {
    generation: u64,
    /// Where the next record goes.
    end: u64,
    /// Keys placed here, some since placed again elsewhere or removed.
    keys: Vec<DiskKey>,
}

impl Disk {
    pub fn new(budget: u64) -> Disk {
        let layout = Layout::of(budget);
        let mut disk = Disk {
            layout,
            slabs: (0..layout.map_or(0, |l| l.slabs)).map(|_| Slab::default()).collect(),
            ..Disk::default()
        };
        if layout.is_some() {
            disk.begin(0);
        }
        disk
    }

    pub fn enabled(&self) -> bool {
        self.layout.is_some()
    }

    /// Bytes the records take, and articles held.
    pub fn size(&self) -> (u64, u64) {
        (self.slabs.iter().map(|s| s.end).sum(), self.spots.len() as u64)
    }

    pub fn spot(&self, key: DiskKey) -> Option<Spot> {
        self.spots.get(&key).copied()
    }

    /// Whether an article read back is in the half of the slabs emptied next.
    pub fn fading(&self, key: DiskKey) -> bool {
        let n = self.slabs.len();
        self.spots.get(&key).is_some_and(|s| (self.head + n - s.slab as usize) % n >= n / 2)
    }

    /// Places an article of `len` bytes after the last; `None` when no slab is big enough.
    pub fn add(&mut self, key: DiskKey, len: u64) -> Option<Spot> {
        let layout = self.layout?;
        let size = record_len(len);
        if size > layout.slab {
            return None;
        }
        if self.slabs[self.head].end + size > layout.slab {
            self.begin((self.head + 1) % self.slabs.len());
        }
        let slab = &mut self.slabs[self.head];
        let spot = Spot {
            slab: self.head as u32,
            at: slab.end,
            generation: slab.generation,
        };
        slab.end += size;
        slab.keys.push(key);
        self.spots.insert(key, spot);
        Some(spot)
    }

    pub fn remove(&mut self, key: DiskKey) {
        self.spots.remove(&key);
    }

    /// Empties slab `s` and fills it next.
    fn begin(&mut self, s: usize) {
        self.generation += 1;
        self.head = s;
        let slab = &mut self.slabs[s];
        for key in slab.keys.drain(..) {
            if self.spots.get(&key).is_some_and(|spot| spot.slab as usize == s) {
                self.spots.remove(&key);
            }
        }
        slab.end = 0;
        slab.generation = self.generation;
    }

    pub fn restore(&mut self, held: Vec<Held>) {
        let mut found: Vec<(usize, Held)> = held
            .into_iter()
            .enumerate()
            .take(self.slabs.len())
            .filter(|(_, h)| !h.records.is_empty())
            .collect();
        // Oldest first, so an article held twice keeps its newer spot.
        found.sort_by_key(|(_, h)| h.generation);
        for (s, held) in found {
            let generation = held.generation;
            let slab = &mut self.slabs[s];
            slab.generation = generation;
            for (key, at, len) in held.records {
                slab.keys.push(key);
                slab.end = at + record_len(len);
                self.spots.insert(key, Spot { slab: s as u32, at, generation });
            }
            if generation >= self.generation {
                self.generation = generation;
                self.head = s;
            }
        }
    }
}
