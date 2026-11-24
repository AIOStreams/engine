//! Importing an NZB: what its posted files are, what its archives hold and where each
//! playable file's bytes are, from as few articles as show it. Every arrival re-derives
//! what is still needed from what is in hand, so whatever doesn't wait on another answer
//! is asked for at once. No I/O: the caller fetches what `poll_fetch` asks for and hands
//! the articles to `fetched`.

mod grouping;
mod listing;
mod naming;
mod rarset;
mod sevenset;

pub use listing::{Inner, Listed, Listing};

use crate::archive::Need;
use crate::archive::crypto::Keys;
use crate::article::Article;
use crate::fetch::FetchError;
use crate::filetype::FileType;
use crate::holes::Runs;
use crate::layout::Layout;
use crate::nzb::Nzb;
use crate::par2::Index;
use crate::read::Release;
use grouping::Set;
use std::collections::{HashMap, VecDeque};
use std::sync::Arc;
use crate::store::{Posted, Store};

/// Decoded bytes kept of an article fetched only to see what a file is: enough for every
/// magic check (ISO 9660's at 0x9001) and PAR2's 16 KiB hash.
const PROBE_KEEP: u32 = 64 << 10;
/// How much of a file's start shows what it is.
const MAGIC_BYTES: u64 = 40 << 10;
/// Articles gone everywhere, with none arriving, that make a post dead.
const DEAD_MIN: u32 = 3;

/// An article to fetch: whole, or only its first `keep` decoded bytes.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Fetch {
    pub file: u32,
    pub segment: u32,
    pub keep: Option<u32>,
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
    asked: HashMap<(u32, u32), u32>,
    queue: VecDeque<Fetch>,
    /// Fetches handed out and not yet back; a head and then the whole article may both be.
    in_flight: usize,
    unavailable: Option<String>,
    listing: Option<Listing>,
}

impl Import {
    pub fn new(nzb: Nzb, password: Option<&str>) -> Import {
        let n = nzb.files.len();
        let store = Store {
            files: nzb.files.iter().map(|f| Posted::new(f.segments.len() as u32)).collect(),
        };
        let password = password.or(nzb.meta("password")).map(str::to_string);
        let mut import = Import {
            keys: Keys::new(password.as_deref()),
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
                // A head can't replace a whole article in hand.
                if posted.articles.get(&segment).is_none_or(|have| article.data.len() >= have.data.len()) {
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
            let n = f.segments as u64;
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
        let (file, segments, keep): (u32, Vec<u32>, Option<u32>) = match want {
            Want::Last(file) => {
                let n = self.store.files[file as usize].segments;
                (file, vec![n - 1], None)
            }
            Want::Head(file) => (file, vec![0], Some(PROBE_KEEP)),
            Want::All(file) => (file, (0..self.store.files[file as usize].segments).collect(), None),
            Want::Bytes(need) => {
                let posted = &self.store.files[need.file as usize];
                let first = posted.segment_at(need.start);
                let last = posted.segment_at(need.start + need.len.max(1) - 1).max(first);
                (need.file, (first..=last).collect(), None)
            }
        };
        for segment in segments {
            let posted = &self.store.files[file as usize];
            if posted.failed.contains_key(&segment) {
                continue;
            }
            let have = posted.articles.get(&segment).map(|a| a.data.len() as u64);
            let wanted = keep.unwrap_or(u32::MAX);
            if have.is_some_and(|h| keep.is_some() || h == posted.articles[&segment].size) {
                continue;
            }
            match self.asked.get(&(file, segment)) {
                Some(&asked) if asked >= wanted => continue,
                _ => {}
            }
            self.asked.insert((file, segment), wanted);
            self.queue.push_back(Fetch { file, segment, keep });
        }
    }
}
