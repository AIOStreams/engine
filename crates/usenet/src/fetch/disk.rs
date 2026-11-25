//! Which articles the disk cache holds, least recently used going first when it is full.
//! The driver does the reading and writing.

use sha1::{Digest, Sha1};
use std::collections::{BTreeMap, HashMap};

/// An article's name in the disk cache.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct DiskKey(pub u64);

impl DiskKey {
    pub fn of(id: &str) -> DiskKey {
        let digest = Sha1::digest(id.as_bytes());
        DiskKey(u64::from_be_bytes(digest[..8].try_into().expect("8 bytes")))
    }
}

#[derive(Default)]
pub struct Disk {
    budget: u64,
    used: u64,
    entries: HashMap<DiskKey, (u64, u64)>,
    /// Use stamp to key, oldest first.
    by_use: BTreeMap<u64, DiskKey>,
    stamp: u64,
}

impl Disk {
    pub fn new(budget: u64) -> Disk {
        Disk {
            budget,
            ..Disk::default()
        }
    }

    pub fn enabled(&self) -> bool {
        self.budget > 0
    }

    /// Bytes and articles held.
    pub fn size(&self) -> (u64, u64) {
        (self.used, self.entries.len() as u64)
    }

    pub fn has(&self, key: DiskKey) -> bool {
        self.entries.contains_key(&key)
    }

    pub fn touch(&mut self, key: DiskKey) {
        if let Some((_, used)) = self.entries.get_mut(&key) {
            self.by_use.remove(used);
            self.stamp += 1;
            *used = self.stamp;
            self.by_use.insert(self.stamp, key);
        }
    }

    /// Notes an article written; returns those to delete to stay within the budget.
    pub fn add(&mut self, key: DiskKey, size: u64) -> Vec<DiskKey> {
        self.remove(key);
        self.stamp += 1;
        self.entries.insert(key, (size, self.stamp));
        self.by_use.insert(self.stamp, key);
        self.used += size;
        let mut evicted = Vec::new();
        while self.used > self.budget
            && let Some((_, oldest)) = self.by_use.pop_first()
        {
            if let Some((size, _)) = self.entries.remove(&oldest) {
                self.used -= size;
            }
            evicted.push(oldest);
        }
        evicted
    }

    pub fn remove(&mut self, key: DiskKey) {
        if let Some((size, used)) = self.entries.remove(&key) {
            self.by_use.remove(&used);
            self.used -= size;
        }
    }

    /// What the cache folder held at startup, least recently used first; returns those
    /// over the budget, to delete.
    pub fn restore(&mut self, entries: Vec<(DiskKey, u64)>) -> Vec<DiskKey> {
        let mut over = Vec::new();
        for (key, size) in entries {
            over.extend(self.add(key, size));
        }
        over
    }
}
