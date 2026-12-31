//! A 7z set's files: the volumes are slices of one archive, whose start header points at
//! the header near its end.

use super::Want;
use super::rarset::{Failure, Solved, Volume};
use crate::store::{Store, View};
use crate::archive::crypto::Keys;
use crate::archive::sevenz;
use crate::archive::{Entry, Run, Stop};
use crate::layout::Layout;

pub(crate) struct SevenSet {
    pub volumes: Vec<Volume>,
    pub solved: Option<Solved>,
    /// The header's CRC failed with some volume sizes inferred: only exact ones now.
    exact: bool,
}

impl SevenSet {
    pub fn new(volumes: Vec<Volume>) -> SevenSet {
        SevenSet {
            volumes,
            solved: None,
            exact: false,
        }
    }

    /// `sizes`: each volume's exact or inferred size, `inferred` saying which; `waiting`:
    /// sizes may still come from elsewhere (a PAR2 index on its way).
    pub fn step(&mut self, store: &Store, keys: &Keys, sizes: &[Option<u64>], inferred: &[bool], waiting: bool) -> Vec<Want> {
        if self.solved.is_some() {
            return Vec::new();
        }
        let n = self.volumes.len();
        let mut wants = Vec::new();
        // The header is usually in the last volume's last article: fetch it with the start.
        if let Some(file) = self.volumes[n - 1].posted {
            let posted = &store.files[file as usize];
            let last = posted.segments - 1;
            if !posted.articles.contains_key(&last) && !posted.failed.contains_key(&last) {
                wants.push(Want::Last(file));
            }
        }
        // The first volume's size stands for its siblings': learn it before asking theirs.
        if let (None, Some(file)) = (sizes[0], self.volumes[0].posted) {
            wants.push(Want::Bytes(crate::archive::Need { file, start: 0, len: 32 }));
            return wants;
        }
        let mut parts: Vec<Layout> = Vec::with_capacity(n);
        let mut unknown = false;
        for (v, volume) in self.volumes.iter().enumerate() {
            let size = sizes[v].filter(|_| !(self.exact && inferred[v]));
            match (volume.posted, size) {
                (Some(file), Some(size)) => parts.push(Layout::posted(file, size)),
                (Some(file), None) => {
                    unknown = true;
                    if !waiting {
                        wants.push(Want::Last(file));
                    }
                }
                (None, _) => parts.push(volume.layout.clone()),
            }
        }
        if unknown {
            return wants;
        }
        let Some(joined) = join(&parts) else {
            self.fail(Failure::Parse);
            return Vec::new();
        };
        let view = View {
            store,
            layout: &joined,
            keys,
        };
        match sevenz::start(&view).and_then(|start| sevenz::files(&view, &start, keys)) {
            Err(Stop::Need(need)) => {
                wants.push(Want::Bytes(need));
                wants
            }
            Err(Stop::Bad(_)) if !self.exact && inferred.iter().any(|&i| i) => {
                self.exact = true;
                self.step(store, keys, sizes, inferred, waiting)
            }
            Err(stop) => {
                self.fail(match stop {
                    Stop::Encrypted => Failure::Encrypted,
                    Stop::BadPassword => Failure::BadPassword,
                    Stop::Missing(_) => Failure::Missing,
                    _ => Failure::Parse,
                });
                if let (Stop::Missing(need), Some(solved)) = (&stop, &mut self.solved) {
                    solved.missing.extend(self.volumes.iter().position(|v| v.posted == Some(need.file)));
                }
                Vec::new()
            }
            Ok(files) => {
                let lens: Vec<u64> = parts.iter().map(Layout::size).collect();
                let entries = files
                    .into_iter()
                    .filter(|f| !f.dir)
                    .map(|f| Entry {
                        runs: split(f.offset, f.len, &lens, inferred),
                        name: f.name,
                        size: f.size,
                        stored: f.stored,
                        solid: false,
                        encrypted: f.encrypted,
                        crypt: f.crypt,
                        locked: None,
                        incomplete: false,
                    })
                    .collect();
                self.solved = Some(Solved {
                    entries,
                    failure: None,
                    missing: Vec::new(),
                });
                Vec::new()
            }
        }
    }

    fn fail(&mut self, failure: Failure) {
        self.solved = Some(Solved {
            entries: Vec::new(),
            failure: Some(failure),
            missing: Vec::new(),
        });
    }
}

/// Volumes end to end; `None` when one only reads through decryption.
fn join(parts: &[Layout]) -> Option<Layout> {
    let mut pieces = Vec::new();
    for part in parts {
        let Layout::Pieces(p) = part else { return None };
        pieces.extend_from_slice(p);
    }
    Some(Layout::Pieces(pieces))
}

/// `[offset, offset + len)` of the joined volumes as runs of each volume.
fn split(offset: u64, len: u64, lens: &[u64], inferred: &[bool]) -> Vec<Run> {
    let mut runs = Vec::new();
    let end = offset + len;
    let mut start = 0;
    for (v, &size) in lens.iter().enumerate() {
        let stop = start + size;
        if offset < stop && end > start {
            let from = offset.max(start);
            let to = end.min(stop);
            runs.push(Run {
                member: v as u32,
                offset: from - start,
                len: to - from,
                inferred: inferred[v],
            });
        }
        start = stop;
    }
    runs
}
