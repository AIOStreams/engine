//! Posted files into archive sets, by name or by what their heads say, and the sets'
//! progress: volume sizes, read costs, archives inside archives, and where a file in a
//! set has its bytes.

use super::discset::DiscSet;
use super::naming::is_par2;
use super::rarset::{self, RarSet, Volume};
use super::sevenset::SevenSet;
use crate::store::PostedView;
use super::{Discs, Import, Want};
use crate::archive::Entry;
use crate::archive::names::{self, Candidate, Kind};
use crate::archive::rar::{self, Version, Walk};
use crate::disc;
use crate::filetype;
use crate::layout::{Decrypt, Layout, Piece};
use std::collections::HashSet;

/// Archives inside archives are opened this many levels down.
const MAX_DEPTH: u8 = 1;

/// Equal volumes' encoded sizes differ only by yEnc escapes.
const SIBLING_SLACK: f64 = 0.0003;
const SIBLING_MIN_SLACK: u64 = 8 << 10;

/// A typical article's encoded size, for costs where no NZB says.
const ARTICLE_BYTES: u64 = 750_000;

pub(super) struct Set {
    pub(super) kind: SetKind,
    /// The posted file the listing shows it under.
    pub(super) rep: u32,
    depth: u8,
    /// For an archive inside an archive: the outer set and its entries that are this
    /// set's volumes.
    pub(super) parent: Option<(usize, Vec<usize>)>,
    opened_nested: bool,
}

pub(super) enum SetKind {
    Rar(RarSet),
    Seven(SevenSet),
    Disc(DiscSet),
}

impl SetKind {
    pub(super) fn solved(&self) -> Option<&rarset::Solved> {
        match self {
            SetKind::Rar(s) => s.solved.as_ref(),
            SetKind::Seven(s) => s.solved.as_ref(),
            SetKind::Disc(s) => s.solved.as_ref(),
        }
    }

    pub(super) fn volumes(&self) -> &[Volume] {
        match self {
            SetKind::Rar(s) => &s.volumes,
            SetKind::Seven(s) => &s.volumes,
            SetKind::Disc(s) => &s.volumes,
        }
    }
}

impl Import {
    pub(super) fn group(&mut self) {
        self.grouped = true;
        let candidates: Vec<Candidate> = (0..self.names.len())
            .filter_map(|i| {
                let name = self.names[i].as_deref()?;
                let file = &self.nzb.files[i];
                Some(Candidate {
                    index: i as u32,
                    name,
                    segments: file.segments.len() as u32,
                    first_segment: self.nzb.segments_of(file).next().map_or(0, |s| s.number),
                })
            })
            .collect();
        let sets = names::volume_sets(&candidates);
        let mut claimed: HashSet<u32> = HashSet::new();
        let mut new_sets = Vec::new();
        for set in sets {
            let members: Vec<u32> = set.members.iter().map(|m| m.index).collect();
            claimed.extend(&members);
            // Duplicates collapsed out of a set aren't plain files either.
            for c in &candidates {
                if names::base_name(c.name).is_some_and(|(b, k)| b == set.base && k == set.kind) {
                    claimed.insert(c.index);
                }
            }
            new_sets.push((set.kind, members, false));
        }
        let loose: Vec<(u32, &str)> = candidates
            .iter()
            .filter(|c| !claimed.contains(&c.index))
            .map(|c| (c.index, c.name))
            .collect();
        for (base, members) in names::numeric_splits(&loose) {
            let indexes: Vec<u32> = members.iter().map(|m| m.index).collect();
            let kind = filetype::detect(&[], Some(&base));
            if kind.is_media() {
                claimed.extend(&indexes);
                self.joined_media.push((base, indexes));
            } else if let Some(k) = names::kind_of(&base) {
                claimed.extend(&indexes);
                new_sets.push((k, indexes, true));
            }
        }
        let unplaced: Vec<u32> = (0..self.names.len() as u32)
            .filter(|i| !claimed.contains(i) && !self.names[*i as usize].as_deref().is_some_and(is_par2))
            .collect();
        for members in self.identity_sets(&unplaced) {
            claimed.extend(&members);
            new_sets.push((Kind::Rar, members, false));
        }
        for (kind, members, joined) in new_sets {
            let volumes: Vec<Volume> = members
                .iter()
                .map(|&f| Volume {
                    // Posted volumes are read through the store, which knows their size.
                    layout: Layout::posted(f, u64::MAX),
                    posted: Some(f),
                })
                .collect();
            let rep = members[0];
            let kind = match (kind, joined) {
                (Kind::Rar, joined) => SetKind::Rar(RarSet::new(volumes, joined)),
                (Kind::SevenZip, _) => SetKind::Seven(SevenSet::new(volumes)),
            };
            self.sets.push(Set {
                kind,
                rep,
                depth: 0,
                parent: None,
                opened_nested: false,
            });
        }
        self.plain = (0..self.names.len() as u32)
            .filter(|i| !claimed.contains(i) && !self.names[*i as usize].as_deref().is_some_and(is_par2))
            .collect();
        if self.discs == Discs::Titles {
            let images: Vec<&str> = self.plain.iter().filter_map(|&f| self.names[f as usize].as_deref().filter(|n| is_image(n))).collect();
            for &f in &self.plain {
                let Some(name) = self.names[f as usize].as_deref().filter(|n| is_image(n)) else { continue };
                let volume = Volume {
                    layout: Layout::posted(f, u64::MAX),
                    posted: Some(f),
                };
                self.sets.push(Set {
                    kind: SetKind::Disc(DiscSet::image(volume, name, &images)),
                    rep: f,
                    depth: 0,
                    parent: None,
                    opened_nested: false,
                });
            }
        }
    }

    /// The end blocks of RAR 4 volumes no name places: their ordinals order them.
    pub(super) fn identity_wants(&self) -> Vec<Want> {
        let placed = self.placed_by_name();
        (0..self.names.len() as u32)
            .filter(|f| !placed.contains(f))
            .filter(|&f| {
                let p = &self.store.files[f as usize];
                let last = p.segments.saturating_sub(1);
                let head = p.head().unwrap_or(&[]);
                head.starts_with(b"Rar!\x1a\x07\x00") && !p.articles.contains_key(&last) && !p.failed.contains_key(&last)
            })
            .map(Want::Last)
            .collect()
    }

    /// Files the names put in a volume set.
    fn placed_by_name(&self) -> HashSet<u32> {
        let candidates: Vec<Candidate> = (0..self.names.len())
            .filter_map(|i| {
                Some(Candidate {
                    index: i as u32,
                    name: self.names[i].as_deref()?,
                    segments: 0,
                    first_segment: 1,
                })
            })
            .collect();
        names::volume_sets(&candidates).into_iter().flat_map(|s| s.members.into_iter().map(|m| m.index)).collect()
    }

    /// RAR sets of volumes no name places, from what their heads say: the file each
    /// carries and its place in the split chain. Ordered by the RAR 5 ordinals in their
    /// heads, else the RAR 4 ordinals in their end blocks, else their order in the NZB.
    fn identity_sets(&self, files: &[u32]) -> Vec<Vec<u32>> {
        struct Identity {
            file: u32,
            number: Option<u32>,
            first: bool,
            continued: bool,
            continues: bool,
        }
        let mut groups: Vec<((String, u64), Vec<Identity>)> = Vec::new();
        for &f in files {
            let posted = &self.store.files[f as usize];
            if posted.head().is_none() {
                continue;
            }
            let view = PostedView { store: &self.store, file: f };
            let Ok(head) = rar::head(&view, Walk::First, &self.keys) else { continue };
            let Some(block) = head.blocks.first().filter(|_| !head.encrypted_headers) else { continue };
            let number = match head.version {
                Version::Five => Some(head.number.unwrap_or(0)),
                Version::Four => {
                    let last = posted.segments - 1;
                    posted.articles.get(&last).filter(|a| a.has_end()).and_then(|a| rar::tail(&view, a.data.len() as u64, None).ok()).and_then(|t| t.number)
                }
            };
            let identity = Identity {
                file: f,
                number,
                first: head.first,
                continued: block.continued,
                continues: block.continues,
            };
            let key = (block.name.clone(), block.size);
            match groups.iter_mut().find(|(k, _)| *k == key) {
                Some((_, members)) => members.push(identity),
                None => groups.push((key, vec![identity])),
            }
        }
        let mut sets = Vec::new();
        for (_, mut members) in groups {
            // Without ordinals the NZB's order is all there is; the chain check below
            // still holds it to one start and one end.
            let numbered = members.iter().all(|m| m.number.is_some());
            if numbered {
                members.sort_by_key(|m| m.number);
            }
            let base = members[0].number.unwrap_or(0);
            let n = members.len();
            let gapless = !numbered || members.iter().enumerate().all(|(i, m)| m.number == Some(base + i as u32));
            // One complete split chain: it starts once, ends once, and continues between.
            let chain = members.iter().enumerate().all(|(i, m)| m.continued == (i > 0) && m.continues == (i + 1 < n));
            let firsts = members.iter().filter(|m| m.first).count();
            if gapless && chain && firsts <= 1 && (n > 1 || members[0].first) {
                sets.push(members.iter().map(|m| m.file).collect());
            }
        }
        sets
    }

    /// Steps every set, opening the archives a solved set holds as sets of their own.
    pub(super) fn step_sets(&mut self, wants: &mut Vec<Want>) {
        let waiting = !self.par2_settled();
        let mut s = 0;
        while s < self.sets.len() {
            let (sizes, inferred) = self.volume_sizes(s);
            let costs = self.read_costs(s);
            let set = &mut self.sets[s];
            match &mut set.kind {
                SetKind::Rar(r) => wants.extend(r.step(&self.store, &self.keys, &sizes, &costs, waiting)),
                SetKind::Seven(z) => wants.extend(z.step(&self.store, &self.keys, &sizes, &inferred, waiting)),
                SetKind::Disc(d) => wants.extend(d.step(&self.store, &self.keys, &sizes)),
            }
            if self.sets[s].kind.solved().is_some() && !self.sets[s].opened_nested {
                self.sets[s].opened_nested = true;
                match &self.sets[s].kind {
                    SetKind::Disc(d) => {
                        // Its titles and extras stand in for the whole disc.
                        let replaced: Vec<usize> = match (d.dirs(), &self.sets[s].parent) {
                            (Some(dirs), Some((p, _))) => self.sets[*p].kind.solved().map_or_else(Vec::new, |parent| {
                                let under = |name: &str| {
                                    let name = name.replace('\\', "/");
                                    dirs.iter().any(|d| name.len() >= d.len() && name[..d.len()].eq_ignore_ascii_case(d))
                                };
                                parent.entries.iter().enumerate().filter(|(_, e)| under(&e.name)).map(|(i, _)| i).collect()
                            }),
                            (None, Some((_, entries))) => d.played().iter().map(|&v| entries[v]).collect(),
                            (_, None) => Vec::new(),
                        };
                        if let Some((_, entries)) = &mut self.sets[s].parent {
                            *entries = replaced;
                        }
                    }
                    _ => {
                        self.open_nested(s);
                        self.open_discs(s);
                    }
                }
            }
            s += 1;
        }
    }

    /// The bytes of each of set `s`'s volumes' first and last articles, as the NZB
    /// declares them; an article's worth for a volume inside another archive.
    fn read_costs(&self, s: usize) -> Vec<(u64, u64)> {
        self.sets[s]
            .kind
            .volumes()
            .iter()
            .map(|v| match v.posted {
                Some(f) => {
                    let file = &self.nzb.files[f as usize];
                    let mut segments = self.nzb.segments_of(file);
                    let first = segments.next().map_or(0, |s| s.bytes) as u64;
                    let last = segments.last().map_or(first, |s| s.bytes as u64);
                    (first, last)
                }
                None => (ARTICLE_BYTES, ARTICLE_BYTES),
            })
            .collect()
    }

    /// Each volume's size for set `s`: exact where known, else a sibling's.
    fn volume_sizes(&self, s: usize) -> (Vec<Option<u64>>, Vec<bool>) {
        let set = &self.sets[s];
        let volumes = set.kind.volumes();
        let n = volumes.len();
        let mut sizes: Vec<Option<u64>> = volumes
            .iter()
            .map(|v| match v.posted {
                Some(f) => self.store.files[f as usize].size(),
                None => Some(v.layout.size()),
            })
            .collect();
        let mut inferred = vec![false; n];
        // Every volume but the last is cut to one size: a known one stands for the rest
        // whose posts look the same.
        let sample = match set.kind {
            SetKind::Rar(_) => (n >= 3).then_some(n / 2),
            SetKind::Seven(_) => (n >= 2).then_some(0),
            SetKind::Disc(_) => None,
        };
        if let Some(sample) = sample
            && let (Some(size), Some(sf)) = (sizes[sample], volumes[sample].posted)
        {
            let model = &self.nzb.files[sf as usize];
            for v in 0..n.saturating_sub(1) {
                if sizes[v].is_some() {
                    continue;
                }
                let Some(f) = volumes[v].posted else { continue };
                let file = &self.nzb.files[f as usize];
                let slack = (model.encoded_size as f64 * SIBLING_SLACK).max(SIBLING_MIN_SLACK as f64) as u64;
                if file.segments.len() == model.segments.len() && file.encoded_size.abs_diff(model.encoded_size) <= slack {
                    sizes[v] = Some(size);
                    inferred[v] = true;
                }
            }
        }
        (sizes, inferred)
    }

    /// Sets for archives found inside set `s`'s files.
    fn open_nested(&mut self, s: usize) {
        let set = &self.sets[s];
        if set.depth >= MAX_DEPTH {
            return;
        }
        let Some(solved) = set.kind.solved() else { return };
        let candidates: Vec<Candidate> = solved
            .entries
            .iter()
            .enumerate()
            .map(|(i, e)| Candidate {
                index: i as u32,
                name: &e.name,
                segments: 1,
                first_segment: 1,
            })
            .collect();
        let groups = names::volume_sets(&candidates);
        let (rep, depth) = (set.rep, set.depth);
        let mut nested_sets = Vec::new();
        for g in groups {
            let entries: Vec<usize> = g.members.iter().map(|m| m.index as usize).collect();
            if !entries.iter().all(|&e| solved.entries[e].reason().is_none()) {
                continue;
            }
            let volumes: Vec<Volume> = entries
                .iter()
                .map(|&e| Volume {
                    layout: self.entry_layout(s, &solved.entries[e]),
                    posted: None,
                })
                .collect();
            let kind = match g.kind {
                Kind::Rar => SetKind::Rar(RarSet::new(volumes, false)),
                Kind::SevenZip => SetKind::Seven(SevenSet::new(volumes)),
            };
            nested_sets.push(Set {
                kind,
                rep,
                depth: depth + 1,
                parent: Some((s, entries)),
                opened_nested: false,
            });
        }
        self.sets.extend(nested_sets);
    }

    /// Sets for the discs among set `s`'s files: images, and discs posted as folders.
    fn open_discs(&mut self, s: usize) {
        let set = &self.sets[s];
        let Some(solved) = set.kind.solved().filter(|_| self.discs == Discs::Titles) else { return };
        let (rep, depth) = (set.rep, set.depth);
        let mut discs = Vec::new();
        let images: Vec<&str> = solved.entries.iter().filter(|e| e.reason().is_none() && is_image(&e.name)).map(|e| e.name.as_str()).collect();
        for (i, e) in solved.entries.iter().enumerate() {
            if e.reason().is_none() && is_image(&e.name) {
                let volume = Volume {
                    layout: self.entry_layout(s, e),
                    posted: None,
                };
                discs.push((DiscSet::image(volume, &e.name, &images), vec![i]));
            }
        }
        for folder in disc::folders(solved.entries.iter().map(|e| e.name.as_str())) {
            let files = folder.files();
            if files.iter().any(|&i| solved.entries[i].reason().is_some()) {
                continue;
            }
            let volumes = files
                .iter()
                .map(|&i| Volume {
                    layout: self.entry_layout(s, &solved.entries[i]),
                    posted: None,
                })
                .collect();
            let name = self.names[rep as usize].as_deref().unwrap_or("");
            let fallback = names::base_name(name).map_or(name, |(base, _)| base);
            discs.push((DiscSet::folders(folder, files.clone(), volumes, fallback), files));
        }
        for (disc, entries) in discs {
            self.sets.push(Set {
                kind: SetKind::Disc(disc),
                rep,
                depth: depth + 1,
                parent: Some((s, entries)),
                opened_nested: false,
            });
        }
    }

    /// Where an entry of set `s` has its bytes.
    pub(super) fn entry_layout(&self, s: usize, e: &Entry) -> Layout {
        let volumes = self.sets[s].kind.volumes();
        let mut pieces: Vec<Piece> = Vec::new();
        let mut slices: Vec<Layout> = Vec::new();
        for run in &e.runs {
            let piece = Piece {
                file: 0,
                offset: run.offset,
                len: run.len,
                inferred: run.inferred,
            };
            match volumes[run.member as usize].layout.slice(&[piece]) {
                Layout::Pieces(p) => pieces.extend(p),
                other => slices.push(other),
            }
        }
        let cipher = if slices.is_empty() {
            Layout::Pieces(pieces)
        } else {
            // Volumes read through decryption (an encrypted archive holding an archive):
            // rare enough to read volume by volume.
            let parent = &volumes[e.runs[0].member as usize].layout;
            Layout::Slice(
                Box::new(parent.clone()),
                e.runs
                    .iter()
                    .map(|r| Piece {
                        file: 0,
                        offset: r.offset,
                        len: r.len,
                        inferred: r.inferred,
                    })
                    .collect(),
            )
        };
        match &e.crypt {
            Some(crypt) => Layout::Decrypt(Box::new(Decrypt {
                cipher,
                crypt: crypt.clone(),
                size: e.size,
            })),
            None => cipher,
        }
    }
}

/// A disc image, by its name.
fn is_image(name: &str) -> bool {
    filetype::detect(&[], Some(name)).format.as_deref() == Some("iso")
}
