//! What the import found: the listing, the files typed by their bytes, and the best file
//! to play.

use super::grouping::SetKind;
use super::rarset::Failure;
use super::{DEAD_MIN, MAGIC_BYTES};
use super::{Import, Want};
use crate::archive::crypto::Keys;
use crate::archive::names;
use crate::archive::{Entry, Reason, Stop};
use crate::read::{Check, Expect};
use crate::fetch::FetchError;
use crate::filetype::{self, FileType};
use crate::layout::{Layout, Piece};
use serde::{Deserialize, Serialize};
use std::borrow::Cow;
use std::collections::HashSet;

/// Archived files smaller than this are never typed by their bytes.
const MAGIC_MIN: u64 = 1 << 20;
const MAGIC_MAX: usize = 4;

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Listing {
    pub files: Vec<Listed>,
    pub streamable: bool,
    /// Articles asked for and how many were gone, when nearly all were.
    pub dead: Option<(u32, u32)>,
    /// The providers couldn't be asked, so nothing is known about the post.
    pub unavailable: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Listed {
    pub index: u32,
    pub name: Option<String>,
    /// The file's own when `exact`; else its subject's or the NZB's estimate, which a
    /// stream replaces on opening.
    pub size: u64,
    pub exact: bool,
    pub kind: FileType,
    pub error: Option<Cow<'static, str>>,
    pub inner: Vec<Inner>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Inner {
    pub path: String,
    pub size: u64,
    pub kind: FileType,
    pub reason: Option<Reason>,
    /// Where its bytes are, for files that can be streamed.
    pub layout: Option<Layout>,
    /// What vouches for the bytes of `layout` the import placed rather than read.
    pub checks: Vec<Check>,
}

impl Inner {
    pub fn streamable(&self) -> bool {
        self.reason.is_none()
    }
}

impl Listing {
    /// The files a player can be served, each by its selector and the posted files it
    /// reads: a posted file by its index, a file in an archive by its path.
    pub fn targets(&self) -> Vec<(String, Vec<u32>)> {
        let mut out = Vec::new();
        for f in &self.files {
            if f.inner.is_empty() && f.error.is_none() && f.kind.is_media() && f.kind.streamable {
                out.push((f.index.to_string(), vec![f.index]));
            }
            for i in f.inner.iter().filter(|i| i.streamable() && i.kind.is_media()) {
                if let Some(layout) = &i.layout {
                    out.push((i.path.clone(), layout.files()));
                }
            }
        }
        out
    }

    pub fn locked(&self, keys: &Keys) -> bool {
        self.files.iter().flat_map(|f| &f.inner).filter_map(|i| i.layout.as_ref()).any(|l| !l.unlocks(keys))
    }
}

impl Import {
    /// Types the archived files their names can't, by their first bytes: the largest
    /// few, unless a file named as media is already at least as large.
    pub(super) fn step_magic(&mut self, wants: &mut Vec<Want>) {
        for s in 0..self.sets.len() {
            let Some(solved) = self.sets[s].kind.solved() else { continue };
            let nested: HashSet<usize> = self
                .sets
                .iter()
                .filter_map(|n| n.parent.as_ref().filter(|(p, _)| *p == s).map(|(_, e)| e.clone()))
                .flatten()
                .collect();
            let splits: HashSet<String> = names::numeric_splits(
                &solved.entries.iter().enumerate().map(|(i, e)| (i as u32, e.name.as_str())).collect::<Vec<_>>(),
            )
            .into_iter()
            .flat_map(|(_, m)| m.into_iter().map(|m| m.name))
            .collect();
            let mut named_media = 0;
            let mut candidates: Vec<usize> = Vec::new();
            for (i, e) in solved.entries.iter().enumerate() {
                if nested.contains(&i) || e.reason().is_some() {
                    continue;
                }
                if filetype::detect(&[], Some(&e.name)).is_media() {
                    named_media = named_media.max(e.size);
                } else if e.size >= MAGIC_MIN && !splits.contains(&e.name) && !e.runs.iter().take(1).any(|r| r.inferred && r.len < MAGIC_BYTES) {
                    candidates.push(i);
                }
            }
            candidates.sort_by_key(|&i| std::cmp::Reverse(solved.entries[i].size));
            if candidates.first().is_none_or(|&i| named_media >= solved.entries[i].size) {
                continue;
            }
            for &i in candidates.iter().take(MAGIC_MAX) {
                if self.magic.contains_key(&(s, i)) {
                    continue;
                }
                let e = &solved.entries[i];
                let layout = self.entry_layout(s, e);
                match self.store.read(&layout, 0, MAGIC_BYTES.min(e.size), &self.keys) {
                    Ok(sample) => {
                        let kind = filetype::detect(&sample, Some(&e.name));
                        self.magic.insert((s, i), kind);
                    }
                    Err(Stop::Need(need)) => wants.push(Want::Bytes(need)),
                    Err(_) => {
                        self.magic.insert((s, i), filetype::detect(&[], Some(&e.name)));
                    }
                }
            }
        }
    }

    /// The best playable file's first bytes: they show what it is and warm its start.
    pub(super) fn step_target(&mut self, wants: &mut Vec<Want>) {
        // Every set must be solved before the best is known.
        if self.sets.iter().any(|s| s.kind.solved().is_none()) {
            return;
        }
        let Some((_, layout)) = self.best() else { return };
        if let Err(Stop::Need(need)) = self.store.read(&layout, 0, MAGIC_BYTES.min(layout.size()), &self.keys) {
            wants.push(Want::Bytes(need));
        }
    }

    /// The largest file that can be played, plain or archived.
    pub(super) fn best(&self) -> Option<(String, Layout)> {
        if !self.grouped {
            return None;
        }
        let mut best: Option<(u64, String, Layout)> = None;
        let mut consider = |rank: u64, name: &str, layout: Layout| {
            if best.as_ref().is_none_or(|(r, ..)| rank > *r) {
                best = Some((rank, name.to_string(), layout));
            }
        };
        for &f in &self.plain {
            let posted = &self.store.files[f as usize];
            if posted.failed.contains_key(&0) || self.expanded(f) {
                continue;
            }
            let name = self.names[f as usize].as_deref();
            let kind = self.kind_of(f);
            if kind.is_media() && kind.streamable {
                // Ranked by the NZB's sizes, which fetching doesn't change.
                let encoded = self.nzb.files[f as usize].encoded_size;
                let size = posted.size().unwrap_or(encoded);
                consider(encoded, name.unwrap_or(""), Layout::posted(f, size));
            }
        }
        for (s, set) in self.sets.iter().enumerate() {
            let Some(solved) = set.kind.solved() else { continue };
            for (i, e) in solved.entries.iter().enumerate() {
                if e.reason().is_some() || self.is_nested_member(s, i) {
                    continue;
                }
                let kind = self.magic.get(&(s, i)).cloned().unwrap_or_else(|| filetype::detect(&[], Some(&e.name)));
                if kind.is_media() && kind.streamable {
                    consider(e.size, &e.name, self.entry_layout(s, e));
                }
            }
        }
        best.map(|(_, name, layout)| (name, layout))
    }

    /// A posted image its titles stand in for.
    fn expanded(&self, f: u32) -> bool {
        self.sets.iter().any(|set| {
            set.parent.is_none() && set.rep == f && matches!(set.kind, SetKind::Disc(_)) && set.kind.solved().is_some_and(|x| x.failure.is_none())
        })
    }

    fn is_nested_member(&self, s: usize, entry: usize) -> bool {
        self.sets.iter().any(|n| {
            n.parent.as_ref().is_some_and(|(p, entries)| *p == s && entries.contains(&entry))
                && n.kind.solved().is_some_and(|solved| solved.failure.is_none())
        })
    }

    /// What a posted file is: by its bytes when its head is in hand, else by name.
    fn kind_of(&self, f: u32) -> FileType {
        let head = self.store.files[f as usize].head().unwrap_or(&[]);
        filetype::detect(head, self.names[f as usize].as_deref())
    }

    pub(super) fn finish(&mut self) {
        let mut files: Vec<Listed> = (0..self.names.len() as u32)
            .map(|i| {
                let posted = &self.store.files[i as usize];
                let kind = self.kind_of(i);
                let missing = posted.failed.get(&0).is_some_and(FetchError::is_definitive);
                Listed {
                    index: i,
                    name: self.names[i as usize].clone(),
                    size: posted
                        .size()
                        .or_else(|| self.nzb.files[i as usize].declared_size())
                        .unwrap_or(self.nzb.files[i as usize].encoded_size),
                    exact: posted.size().is_some(),
                    error: missing.then_some(Cow::Borrowed("article_not_found")),
                    kind,
                    inner: Vec::new(),
                }
            })
            .collect();
        for (base, members) in &self.joined_media {
            let sizes: Option<Vec<u64>> = members.iter().map(|&m| self.store.files[m as usize].size).collect();
            let Some(sizes) = sizes else { continue };
            let pieces = members
                .iter()
                .zip(&sizes)
                .map(|(&file, &len)| Piece {
                    file,
                    offset: 0,
                    len,
                    inferred: false,
                })
                .collect();
            let kind = filetype::detect(&[], Some(base));
            files[members[0] as usize].inner.push(Inner {
                path: base.clone(),
                size: sizes.iter().sum(),
                kind,
                reason: None,
                layout: Some(Layout::Pieces(pieces)),
                checks: Vec::new(),
            });
        }
        for s in 0..self.sets.len() {
            if self.sets[s].parent.is_some() {
                continue;
            }
            let inner = self.list_set(s);
            let set = &self.sets[s];
            let rep = set.rep as usize;
            if let Some(solved) = set.kind.solved() {
                if solved.failure == Some(Failure::Missing) {
                    let volumes = set.kind.volumes();
                    let culprits: Vec<u32> = solved.missing.iter().filter_map(|&v| volumes[v].posted).collect();
                    for &c in &culprits {
                        files[c as usize].error.get_or_insert(Cow::Borrowed("article_not_found"));
                    }
                    if culprits.is_empty() {
                        files[rep].error.get_or_insert(Cow::Borrowed("article_not_found"));
                    }
                }
                if let Some(f @ (Failure::Encrypted | Failure::BadPassword)) = solved.failure
                    && inner.is_empty()
                {
                    files[rep].inner.push(Inner {
                        path: format!("archive#{rep}"),
                        size: 0,
                        kind: filetype::detect(&[], None),
                        reason: Some(if f == Failure::BadPassword { Reason::BadPassword } else { Reason::Encrypted }),
                        layout: None,
                        checks: Vec::new(),
                    });
                }
            }
            files[rep].inner.extend(inner);
        }
        let streamable = files.iter().any(|f| {
            (f.kind.is_media() && f.kind.streamable && f.error.is_none() && self.plain.contains(&f.index))
                || f.inner.iter().any(|i| i.streamable() && i.kind.is_media())
        });
        let asked = self.asked.len() as u32;
        let gone = self.gone();
        let dead = (!streamable && gone >= DEAD_MIN && gone * 10 >= asked * 9).then_some((asked, gone));
            self.listing = Some(Listing {
            files,
            streamable,
            dead,
            unavailable: self.unavailable.clone(),
        });
    }

    /// Checks for the runs of entry `e` of set `s` that the import placed by geometry,
    /// and for those of the archives the set's volumes are inside. 7z volumes are raw
    /// splits with no headers of their own; the end header's CRC vouched for them.
    fn checks(&self, s: usize, e: &Entry) -> Vec<Check> {
        let mut out = Vec::new();
        if let SetKind::Rar(rar) = &self.sets[s].kind {
            for r in e.runs.iter().filter(|r| r.inferred) {
                let volume = &rar.volumes[r.member as usize].layout;
                let run = Piece {
                    file: 0,
                    offset: r.offset,
                    len: r.len,
                    inferred: true,
                };
                out.push(Check {
                    covers: volume.slice(&[run]),
                    volume: volume.clone(),
                    expect: Expect {
                        name: e.name.clone(),
                        data: r.offset,
                        len: r.len,
                        number: (rar.numbered() && r.member > 0).then_some(r.member),
                    },
                });
            }
        }
        if let Some((p, entries)) = &self.sets[s].parent
            && let Some(outer) = self.sets[*p].kind.solved()
        {
            for &i in entries {
                out.extend(self.checks(*p, &outer.entries[i]));
            }
        }
        out
    }

    /// Set `s`'s files, with the files of archives inside it in place of their volumes.
    fn list_set(&self, s: usize) -> Vec<Inner> {
        let Some(solved) = self.sets[s].kind.solved() else { return Vec::new() };
        let mut out = Vec::new();
        for (i, e) in solved.entries.iter().enumerate() {
            if self.is_nested_member(s, i) {
                continue;
            }
            let kind = self.magic.get(&(s, i)).cloned().unwrap_or_else(|| filetype::detect(&[], Some(&e.name)));
            let reason = e.reason();
            out.push(Inner {
                path: e.name.clone(),
                size: e.size,
                kind,
                reason,
                layout: reason.is_none().then(|| self.entry_layout(s, e)),
                checks: if reason.is_none() { self.checks(s, e) } else { Vec::new() },
            });
        }
        for (n, nested) in self.sets.iter().enumerate() {
            if nested.parent.as_ref().is_some_and(|(p, _)| *p == s) && nested.kind.solved().is_some_and(|x| x.failure.is_none()) {
                out.extend(self.list_set(n));
            }
        }
        out
    }
}
