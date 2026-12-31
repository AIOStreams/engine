//! Importing an NZB: what its posted files are, what its archives hold and where each
//! playable file's bytes are, from as few articles as show it. Every arrival re-derives
//! what is still needed from what is in hand, so whatever doesn't wait on another answer
//! is asked for at once. No I/O: the caller fetches what `poll_fetch` asks for and hands
//! the articles to `fetched`.

mod discset;
mod grouping;
mod listing;
mod naming;
mod rarset;
mod sevenset;

pub use listing::{Inner, Listed, Listing};

use crate::archive::Need;
use crate::archive::crypto::Keys;
use crate::article::{Article, Keep};
use crate::fetch::FetchError;
use crate::filetype::FileType;
use crate::holes::Runs;
use crate::layout::{Layout, Moves};
use crate::nzb::Nzb;
use crate::par2::Index;
use crate::read::Release;
use grouping::Set;
use crate::store::{Posted, Store};
use serde::{Deserialize, Serialize};
use std::collections::{HashMap, VecDeque};
use std::sync::Arc;

/// Decoded bytes kept of an article fetched only to see what a file is: enough for every
/// magic check (ISO 9660's at 0x9001) and PAR2's 16 KiB hash.
const PROBE_KEEP: u32 = 64 << 10;
/// How much of a file's start shows what it is.
const MAGIC_BYTES: u64 = 40 << 10;
/// What is kept of an article read for a few bytes, in whole windows so reads near each
/// other share a fetch: a header, or the end of a volume.
const WINDOW: u64 = 64 << 10;
/// Articles gone everywhere, with none arriving, that make a post dead.
const DEAD_MIN: u32 = 3;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Fetch {
    pub file: u32,
    pub segment: u32,
    pub keep: Keep,
}

/// What a Blu-ray or DVD in a release is listed as.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum Discs {
    /// The titles it plays and its extras, in place of its image or folders.
    #[default]
    Titles,
    /// As posted: an image whole, for players that mount one, and folders as their files.
    Posted,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Want {
    Bytes(Need),
    /// The file's last article: its yEnc name, its exact size, and RAR 5's quick-open copies.
    Last(u32),
    /// The file's first bytes, to see what it is.
    Head(u32),
    /// Every article of a (small) file.
    All(u32),
}

pub struct Import {
    nzb: Nzb,
    keys: Keys,
    discs: Discs,
    store: Store,
    /// Each posted file's name, and whether it is settled.
    names: Vec<Option<String>>,
    settled: Vec<bool>,
    /// The subjects number volumes wrongly; names come from the posts.
    distrust: bool,
    par2_file: Option<u32>,
    par2: Option<Option<Index>>,
    grouped: bool,
    sets: Vec<Set>,
    /// Raw splits of one media file, joined.
    joined_media: Vec<(String, Vec<u32>)>,
    plain: Vec<u32>,
    /// Typed by their bytes: archived files by set and entry.
    magic: HashMap<(usize, usize), FileType>,
    asked: HashMap<(u32, u32), Keep>,
    queue: VecDeque<Fetch>,
    /// Fetches handed out and not yet back; a head and then the whole article may both be.
    in_flight: usize,
    unavailable: Option<String>,
    listing: Option<Listing>,
}

impl Import {
    pub fn new(nzb: Nzb, password: Option<&str>, discs: Discs) -> Import {
        let n = nzb.files.len();
        let store = Store {
            files: nzb.files.iter().map(|f| Posted::new(&nzb, f)).collect(),
        };
        let password = password.or(nzb.meta("password")).map(str::to_string);
        let mut import = Import {
            keys: Keys::new(password.as_deref()),
            discs,
            names: nzb.files.iter().map(|f| f.name.clone()).collect(),
            settled: vec![false; n],
            distrust: false,
            nzb,
            store,
            par2_file: None,
            par2: None,
            grouped: false,
            sets: Vec::new(),
            joined_media: Vec::new(),
            plain: Vec::new(),
            magic: HashMap::new(),
            asked: HashMap::new(),
            queue: VecDeque::new(),
            in_flight: 0,
            unavailable: None,
            listing: None,
        };
        import.step();
        import
    }

    pub fn nzb(&self) -> &Nzb {
        &self.nzb
    }

    pub fn poll_fetch(&mut self) -> Option<Fetch> {
        let fetch = self.queue.pop_front()?;
        self.in_flight += 1;
        Some(fetch)
    }

    pub fn fetched(&mut self, file: u32, segment: u32, result: Result<Arc<Article>, FetchError>) {
        self.in_flight -= 1;
        let posted = &mut self.store.files[file as usize];
        match result {
            Ok(article) => {
                // A narrower copy can't replace what is in hand.
                if posted.articles.get(&segment).is_none_or(|have| article.holds(have.kept())) {
                    posted.learn(segment, article);
                }
            }
            Err(error) => {
                if !error.is_definitive() {
                    self.unavailable.get_or_insert_with(|| error.to_string());
                }
                posted.failed.insert(segment, error);
            }
        }
        self.step();
    }

    /// The listing, once nothing more is needed.
    pub fn listing(&self) -> Option<&Listing> {
        self.listing.as_ref()
    }

    /// What reading the files needs, with each posted file's grid as far as the import
    /// learned it. A file no article showed the grid of takes its siblings' part length
    /// as a guess: where its own size and article count admit it, or, its size unknown,
    /// where a file with that grid was posted like it.
    pub fn into_release(self) -> Release {
        let mut files: Vec<Posted> = self.store.files.iter().map(Posted::grid).collect();
        let mut parts: HashMap<u64, usize> = HashMap::new();
        for part in files.iter().filter_map(|f| f.part) {
            *parts.entry(part).or_default() += 1;
        }
        let common = parts.into_iter().max_by_key(|&(part, n)| (n, part)).map(|(part, _)| part);
        let gridded: Vec<(usize, u64)> = (0..files.len())
            .filter(|&i| files[i].part == common)
            .map(|i| (self.nzb.files[i].segments.len(), self.nzb.files[i].encoded_size))
            .collect();
        for (i, f) in files.iter_mut().enumerate().filter(|(_, f)| f.part.is_none()) {
            let n = u64::from(f.parts());
            let nzb = &self.nzb.files[i];
            let alike = || gridded.iter().any(|&(s, e)| s == nzb.segments.len() && e.abs_diff(nzb.encoded_size) * 100 <= e);
            f.hint = common.filter(|&part| match f.size() {
                Some(size) => part * (n - 1) < size && size <= part * n,
                None => alike(),
            });
        }
        let mut holes = Runs::default();
        for (i, posted) in self.store.files.iter().enumerate() {
            for (&segment, error) in &posted.failed {
                if matches!(error, FetchError::Missing { everywhere: true }) {
                    holes.add(i as u32, segment, 1);
                }
            }
        }
        Release {
            nzb: self.nzb,
            keys: self.keys,
            files,
            holes: holes.runs().to_vec(),
            moves: Moves::default(),
        }
    }

    /// Ends the import of a post a census found dead: `missing` of `sampled` articles
    /// gone everywhere.
    pub fn abandon(&mut self, sampled: u32, missing: u32) {
        self.queue.clear();
        if self.listing.is_none() {
            self.finish();
        }
        if let Some(listing) = &mut self.listing {
            listing.streamable = false;
            listing.dead = Some((sampled, missing));
        }
    }

    /// The best playable file so far, once its place is known and its first bytes are in
    /// hand: its name and layout.
    pub fn target(&self) -> Option<(String, Layout)> {
        let (name, layout) = self.best()?;
        let ready = self.store.read(&layout, 0, MAGIC_BYTES.min(layout.size()), &self.keys).is_ok();
        ready.then_some((name, layout))
    }

    fn step(&mut self) {
        if self.listing.is_some() {
            return;
        }
        // Nothing arrived and several articles are gone everywhere: a dead post, which
        // reading more of would only prove again.
        if self.gone() >= DEAD_MIN && self.store.files.iter().all(|p| p.articles.is_empty()) {
            self.queue.clear();
            self.finish();
            return;
        }
        // Until nothing changes: each part may unblock another in the same pass.
        loop {
            let before = self.progress();
            let mut wants = Vec::new();
            self.step_names(&mut wants);
            self.step_par2(&mut wants);
            if !self.distrust && self.subjects_misnumber() {
                self.distrust_subjects();
            }
            if !self.grouped && self.settled.iter().all(|&s| s) {
                let order = self.identity_wants();
                if order.is_empty() {
                    self.group();
                } else {
                    wants.extend(order);
                }
            }
            if self.grouped {
                self.step_sets(&mut wants);
                self.step_magic(&mut wants);
                self.step_target(&mut wants);
            }
            let queued = self.queue.len();
            for w in wants {
                self.want(w);
            }
            if self.progress() == before && self.queue.len() == queued {
                break;
            }
        }
        if self.queue.is_empty() && self.in_flight == 0 {
            self.finish();
        }
    }

    /// Articles no provider has.
    fn gone(&self) -> u32 {
        self.store.files.iter().map(|p| p.failed.values().filter(|e| e.is_definitive()).count() as u32).sum()
    }

    /// What the import has settled so far; a pass that leaves it as it was is the last.
    fn progress(&self) -> (usize, bool, bool, usize, usize, usize) {
        (
            self.settled.iter().filter(|&&s| s).count(),
            self.par2.is_some(),
            self.grouped,
            self.sets.len(),
            self.sets.iter().filter(|s| s.kind.solved().is_some()).count(),
            self.magic.len(),
        )
    }

    fn want(&mut self, want: Want) {
        let (file, wants): (u32, Vec<(u32, Keep)>) = match want {
            Want::Last(file) => {
                let n = self.store.files[file as usize].segments;
                (file, vec![(n - 1, Keep::Tail(WINDOW as u32))])
            }
            Want::Head(file) => (file, vec![(0, Keep::head(PROBE_KEEP))]),
            Want::All(file) => (file, (0..self.store.files[file as usize].segments).map(|s| (s, Keep::All)).collect()),
            Want::Bytes(need) => {
                let posted = &self.store.files[need.file as usize];
                let declared_first = self.nzb.segments_of(&self.nzb.files[need.file as usize]).next().map_or(0, |s| s.bytes as u64);
                let first = posted.segment_at(need.start);
                let last = posted.segment_at(need.start + need.len.max(1) - 1).max(first);
                (need.file, (first..=last).map(|s| (s, window(posted, s, need, declared_first))).collect())
            }
        };
        for (segment, keep) in wants {
            let posted = &self.store.files[file as usize];
            if posted.failed.contains_key(&segment) {
                continue;
            }
            let held = posted.articles.get(&segment);
            let len = held.map(|a| a.size).or_else(|| posted.range_of(segment).map(|(from, to)| to - from));
            let keep = placed(keep, len);
            let asked = self.asked.get(&(file, segment)).map(|&a| placed(a, len));
            if held.is_some_and(|a| a.holds(keep)) || asked.is_some_and(|a| a.covers(keep)) {
                continue;
            }
            // What is in hand or asked for joins it, so reads at two places in one article
            // don't take turns fetching it.
            let keep = [held.map(|a| a.kept()), asked].into_iter().flatten().fold(keep, |k, other| union(k, other, len));
            self.asked.insert((file, segment), keep);
            self.queue.push_back(Fetch { file, segment, keep });
        }
    }
}

/// What of article `segment` holds the bytes `need` asks for, widened to whole windows
/// with one more past them, as parsers read on from where they start: all of it when
/// that is most of it, or when its place in the file isn't known. A first article starts
/// at the file's first byte, so before its length is known it is placed within the size
/// its NZB entry declares, which yEnc only adds to.
fn window(posted: &Posted, segment: u32, need: Need, declared_first: u64) -> Keep {
    let (from, to) = match posted.range_of(segment) {
        Some(range) => range,
        None if segment == 0 && declared_first > 0 => (0, declared_first),
        None => return Keep::All,
    };
    let (start, end) = (need.start.max(from), (need.start + need.len.max(1)).min(to));
    if start >= end {
        return Keep::All;
    }
    let skip = (start - from) / WINDOW * WINDOW;
    let stop = (((end - from).div_ceil(WINDOW) + 1) * WINDOW).min(to - from);
    span(skip, stop, to - from)
}

/// `keep` as a span of an article `len` bytes long, when that is known, so a tail and a
/// span of the same bytes cover each other.
fn placed(keep: Keep, len: Option<u64>) -> Keep {
    match (keep, len) {
        (Keep::Tail(n), Some(len)) if n as u64 >= len => Keep::All,
        (Keep::Tail(n), Some(len)) => Keep::Span { skip: (len - n as u64) as u32, len: n },
        _ => keep,
    }
}

/// The least that keeps both of an article `len` bytes long, when that is known.
fn union(a: Keep, b: Keep, len: Option<u64>) -> Keep {
    let range = |k: Keep| match (k, len) {
        (Keep::Span { skip, len: n }, _) => Some((skip as u64, skip as u64 + n as u64)),
        (Keep::Tail(n), Some(len)) => Some((len.saturating_sub(n as u64), len)),
        _ => None,
    };
    match (a, b, range(a), range(b), len) {
        (Keep::Tail(n), Keep::Tail(m), ..) => Keep::Tail(n.max(m)),
        (_, _, Some((a0, a1)), Some((b0, b1)), Some(len)) => span(a0.min(b0), a1.max(b1), len),
        (_, _, Some((a0, a1)), Some((b0, b1)), None) => Keep::Span { skip: a0.min(b0) as u32, len: (a1.max(b1) - a0.min(b0)) as u32 },
        _ => Keep::All,
    }
}

/// Bytes `from..to` of an article `len` long, or all of it when that is most of it.
fn span(from: u64, to: u64, len: u64) -> Keep {
    match (to - from) * 2 >= len {
        true => Keep::All,
        false => Keep::Span { skip: from as u32, len: (to - from) as u32 },
    }
}
