//! Repairing a release from its PAR2 set: its lost articles rebuilt from every other byte
//! of the files the set covers and enough recovery blocks, then kept by the engine, where
//! reads find them as if a provider had them. The rows a rebuild solves with are planned
//! for the slices known lost and held in the engine's memory; when they don't fit, each
//! pass covers a window of every slice, and the rebuilt windows wait on disk.

mod reading;
mod recovery;
mod staging;

use crate::disk::Disk;
use crate::reactor::Command;
use crate::{Engine, Error, Fetching};
use reading::Reading;
use recovery::Recovery;
use staging::Staging;
use std::borrow::Cow;
use std::cell::Cell;
use std::collections::btree_map::{BTreeMap, Entry};
use std::collections::VecDeque;
use std::io;
use std::ops::Range;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::thread;
use std::time::{Duration, Instant};
use usenet::article::{Article, Keep};
use usenet::fetch::{DiskKey, Priority, Request};
use usenet::holes::{Run, Runs};
use usenet::import::Listing;
use usenet::memory::Buffer;
use usenet::par2::repair::{Repair, row_len};
use usenet::par2::{self, Set};
use usenet::read::{Part, Release};
use usenet::yenc::{self, Begin};

pub(crate) use staging::STAGING;

const WAIT: Duration = Duration::from_secs(120);
/// Articles in flight while a file is read through.
const WINDOW: usize = 32;
/// Rows beyond the slices known lost, for ones a read finds lost.
const SPARE: usize = 2;
/// Passes allowed however narrow their windows.
const MIN_PASSES: u64 = 8;
/// Reads that find more lost than a pass planned for start over this many times.
const RETRIES: usize = 2;
const ROOM_WAIT: Duration = Duration::from_millis(50);

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Stage {
    /// Every data article.
    Checking,
    /// The PAR2 index and recovery blocks.
    Recovery,
    /// Every file the set covers.
    Reading,
    Rebuilding,
}

#[derive(Debug, Clone, Copy)]
pub struct Progress {
    pub stage: Stage,
    pub done: u64,
    pub total: u64,
}

#[derive(Debug, Clone)]
pub struct Repaired {
    pub articles: usize,
    pub slices: usize,
    /// Bytes read for it.
    pub read: u64,
    pub took: Duration,
    /// The release's holes left after it.
    pub holes: Vec<Run>,
}

#[derive(Debug)]
pub enum RepairError {
    NoPar2,
    /// The engine has no folder to keep rebuilt articles in.
    NoStore,
    /// A file the set covers isn't in the release.
    Uncovered(String),
    /// More slices lost than recovery blocks to rebuild them.
    TooMuchDamage { lost: usize, blocks: usize },
    /// The rows don't fit in half the memory setting even over the most passes: the
    /// setting that would hold them.
    Memory { setting: u64 },
    /// A rebuilt slice failed its checksum.
    Mismatch,
    Fetch(Error),
    Disk(io::Error),
    Stopped,
}

impl std::fmt::Display for RepairError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            RepairError::NoPar2 => f.write_str("the release has no usable PAR2 set"),
            RepairError::NoStore => f.write_str("the engine has no state folder to keep repairs in"),
            RepairError::Uncovered(what) => write!(f, "the PAR2 set doesn't cover the release: {what}"),
            RepairError::TooMuchDamage { lost, blocks } => write!(f, "{lost} slices lost; the PAR2 set has {blocks} recovery blocks"),
            RepairError::Memory { setting } => write!(f, "rebuilding this much needs a memory setting of {} MiB or more", setting.div_ceil(1 << 20)),
            RepairError::Mismatch => f.write_str("a rebuilt slice failed its checksum"),
            RepairError::Fetch(e) => e.fmt(f),
            RepairError::Disk(e) => write!(f, "staging rebuilt slices: {e}"),
            RepairError::Stopped => f.write_str("stopped"),
        }
    }
}

impl From<Error> for RepairError {
    fn from(e: Error) -> RepairError {
        RepairError::Fetch(e)
    }
}

impl From<io::Error> for RepairError {
    fn from(e: io::Error) -> RepairError {
        RepairError::Disk(e)
    }
}

/// A posted file of the set: where it is in the release and in the set.
struct Covered {
    posted: u32,
    set_file: usize,
}

/// What a repair's parts share while it runs.
struct Job<'a> {
    engine: &'a Engine,
    release: &'a Release,
    progress: &'a dyn Fn(Progress),
    stop: &'a AtomicBool,
    read: Cell<u64>,
}

impl Job<'_> {
    fn articles(&self, file: u32, segments: Vec<u32>) -> Articles<'_> {
        Articles {
            job: self,
            file,
            segments: segments.into_iter(),
            pending: VecDeque::new(),
        }
    }

    fn report(&self, stage: Stage, done: u64, total: u64) {
        (self.progress)(Progress { stage, done, total });
    }
}

/// A posted file's articles, `WINDOW` of them fetched ahead; a lost one comes as `None`.
/// Dropping it cancels the rest.
struct Articles<'a> {
    job: &'a Job<'a>,
    file: u32,
    segments: std::vec::IntoIter<u32>,
    pending: VecDeque<(u32, Fetching)>,
}

impl Iterator for Articles<'_> {
    type Item = Result<(u32, Option<Arc<Article>>), RepairError>;

    fn next(&mut self) -> Option<Self::Item> {
        while self.pending.len() < WINDOW
            && let Some(segment) = self.segments.next()
        {
            let part = Part { file: self.file, segment };
            self.pending.push_back((segment, self.job.engine.fetch(request(self.job.release, part))));
        }
        let (segment, mut fetching) = self.pending.pop_front()?;
        if self.job.stop.load(Ordering::Relaxed) {
            return Some(Err(RepairError::Stopped));
        }
        Some(match fetching.wait(WAIT) {
            Ok(article) => {
                self.job.read.set(self.job.read.get() + article.data.len() as u64);
                Ok((segment, Some(article)))
            }
            Err(Error::Fetch(e)) if e.is_definitive() => Ok((segment, None)),
            Err(e) => Err(e.into()),
        })
    }
}

/// A posted file's bytes as its articles arrive in order, a lost one's as zeros, so what
/// follows stays where its offsets say.
#[derive(Default)]
struct Through {
    part_len: Option<u64>,
}

impl Through {
    fn bytes<'a>(&mut self, release: &Release, part: Part, article: &'a Option<Arc<Article>>) -> Cow<'a, [u8]> {
        match article {
            Some(a) => {
                self.part_len.get_or_insert(a.data.len() as u64);
                Cow::Borrowed(&a.data)
            }
            None => {
                let len = release.range_of(part).map(|(a, b)| b - a).or(self.part_len).unwrap_or(0);
                Cow::Owned(vec![0; len as usize])
            }
        }
    }
}

/// The slices a repair rebuilds, each with its place on disk while windows of it are
/// solved, and the articles they rebuild.
#[derive(Default)]
struct Lost {
    slices: BTreeMap<usize, usize>,
    parts: Vec<(Part, (u64, u64))>,
}

impl Lost {
    /// An article lost at `range` of a covered file whose slices number from `first`.
    fn add(&mut self, part: Part, range: (u64, u64), first: usize, slice: u64) {
        if !self.parts.iter().any(|(p, _)| *p == part) {
            self.parts.push((part, range));
        }
        for s in range.0 / slice..range.1.div_ceil(slice) {
            let next = self.slices.len();
            if let Entry::Vacant(v) = self.slices.entry(first + s as usize) {
                v.insert(next);
            }
        }
    }

    fn count(&self) -> usize {
        self.slices.len()
    }

    fn contains(&self, slice: usize) -> bool {
        self.slices.contains_key(&slice)
    }

    fn slot(&self, slice: usize) -> usize {
        self.slices[&slice]
    }

    fn sorted(&self) -> Vec<usize> {
        self.slices.keys().copied().collect()
    }
}

impl Engine {
    /// Rebuilds `release`'s lost articles, reading every file its PAR2 set covers; the
    /// release's holes are what is known lost.
    pub fn repair(&self, release: &Release, listing: &Listing, progress: &dyn Fn(Progress), stop: &AtomicBool) -> Result<Repaired, RepairError> {
        let started = Instant::now();
        let (local, state) = self.local.as_ref().zip(self.state.as_ref()).ok_or(RepairError::NoStore)?;
        let job = Job {
            engine: self,
            release,
            progress,
            stop,
            read: Cell::new(0),
        };
        let nzb = &release.nzb;
        let name = |i: u32| listing.files.iter().find(|f| f.index == i).and_then(|f| f.name.as_deref()).unwrap_or("");
        let par2s: Vec<u32> = (0..nzb.files.len() as u32).filter(|&i| name(i).to_ascii_lowercase().ends_with(".par2")).collect();
        job.report(Stage::Recovery, 0, 0);
        let set = recovery::index(&job, &par2s, &|i| blocks_of(name(i)).is_some())?;
        let covered = cover(&set, nzb.files.len() as u32, &name)?;
        let mut lost = Lost::default();
        for run in &release.holes {
            // Holes in files the set doesn't cover, its own volumes among them, are left.
            let Some(c) = covered.iter().find(|c| c.posted == run.file) else { continue };
            for segment in run.start..run.start + run.count {
                let part = Part { file: run.file, segment };
                if let Some(range) = release.range_of(part) {
                    lost.add(part, range, set.files[c.set_file].first, set.slice);
                }
            }
        }
        let declared: Vec<(u32, u32)> = par2s.iter().filter_map(|&i| Some((i, blocks_of(name(i))?))).collect();
        // A set whose names declare no counts holds what its volumes' sizes have room for;
        // posted sizes are encoded, so never fewer than a volume holds.
        let room = |i: u32| (nzb.files[i as usize].encoded_size / par2::recovery_len(set.slice)) as u32;
        let mut volumes = match declared.is_empty() {
            false => declared,
            true => par2s.iter().map(|&i| (i, room(i))).filter(|&(_, blocks)| blocks > 0).collect(),
        };
        volumes.sort_by_key(|&(_, blocks)| blocks);
        let available: usize = volumes.iter().map(|&(_, blocks)| blocks as usize).sum();
        if lost.count() > available {
            return Err(RepairError::TooMuchDamage { lost: lost.count(), blocks: available });
        }
        if lost.count() == 0 {
            return Ok(Repaired { articles: 0, slices: 0, read: job.read.get(), took: started.elapsed(), holes: release.holes.clone() });
        }
        let mut rebuild = Rebuild {
            job: &job,
            set: &set,
            covered: &covered,
            recovery: Recovery::new(&job, &set, volumes.iter().map(|&(file, _)| file).collect()),
            reading: Reading::new(&job, &set, &covered),
            staging: Staging::create(&state.join(STAGING), nzb.hash, set.slice)?,
        };
        let article = longest_article(release, &covered);
        let mut attempt = 0;
        loop {
            let rows = (lost.count() + SPARE).min(available);
            let windows = windows(set.slice, rows, self.memory().budget() / 2, article)?;
            if rebuild.passes(&mut lost, rows, &windows)? {
                break;
            }
            attempt += 1;
            if attempt > RETRIES || lost.count() > available {
                return Err(RepairError::TooMuchDamage { lost: lost.count(), blocks: available });
            }
        }
        let keys = rebuild.keep(&lost, &name, local)?;
        let count = keys.len();
        self.shared.send(Command::Call(Box::new(move |session| session.add_local(keys))));
        let mut left = Runs::default();
        for r in &release.holes {
            for segment in (r.start..r.start + r.count).filter(|&s| !lost.parts.iter().any(|(p, _)| *p == Part { file: r.file, segment: s })) {
                left.add(r.file, segment, 1);
            }
        }
        let holes = left.runs().to_vec();
        self.keep_holes(nzb.hash, &holes);
        Ok(Repaired {
            articles: count,
            slices: lost.count(),
            read: job.read.get(),
            took: started.elapsed(),
            holes,
        })
    }
}

/// A repair's passes and what they share.
struct Rebuild<'a> {
    job: &'a Job<'a>,
    set: &'a Set,
    covered: &'a [Covered],
    recovery: Recovery<'a>,
    reading: Reading<'a>,
    staging: Staging,
}

impl Rebuild<'_> {
    /// A pass per window: rows from recovery blocks, every present slice folded out, the
    /// lost ones solved and staged. False when a read found slices lost beyond the rows,
    /// or that earlier windows passed over.
    fn passes(&mut self, lost: &mut Lost, rows: usize, windows: &[Range<u64>]) -> Result<bool, RepairError> {
        for (pass, window) in windows.iter().enumerate() {
            let width = (window.end - window.start) as usize;
            let mut repair = Repair::new(self.set.inputs(), width, self.rows(rows, width)?);
            self.recovery.fill(&mut repair, window.clone(), pass == 0)?;
            if repair.rows() < lost.count() {
                return Err(RepairError::TooMuchDamage { lost: lost.count(), blocks: repair.rows() });
            }
            let before = lost.count();
            self.reading.fold(&mut repair, window.clone(), pass, windows.len(), lost)?;
            if lost.count() > repair.rows() || (pass > 0 && lost.count() > before) {
                return Ok(false);
            }
            self.job.report(Stage::Rebuilding, pass as u64, windows.len() as u64);
            let order = lost.sorted();
            let mut staged = Ok(());
            let solved = repair.finish(&order, |n, bytes| {
                if staged.is_ok() {
                    staged = self.staging.write(lost.slot(order[n]), window.start, &bytes[..width]);
                }
            });
            staged?;
            if !solved {
                return Err(RepairError::TooMuchDamage { lost: lost.count(), blocks: 0 });
            }
        }
        Ok(true)
    }

    /// `count` rows of a `width`-byte window from the engine's memory, waiting while
    /// streams hold what the rows would take.
    fn rows(&self, count: usize, width: usize) -> Result<Vec<Buffer>, RepairError> {
        let len = row_len(width);
        let mut rows = Vec::with_capacity(count);
        while rows.len() < count {
            match self.job.engine.memory().try_take(len) {
                Some(mut row) => {
                    row.commit(len);
                    rows.push(row);
                }
                None if self.job.stop.load(Ordering::Relaxed) => return Err(RepairError::Stopped),
                None => thread::sleep(ROOM_WAIT),
            }
        }
        Ok(rows)
    }

    /// Checks every rebuilt slice, then keeps the articles they rebuild; their keys.
    fn keep<'n>(&self, lost: &Lost, name: &dyn Fn(u32) -> &'n str, local: &Disk) -> Result<Vec<DiskKey>, RepairError> {
        let (nzb, set, slice) = (&self.job.release.nzb, self.set, self.set.slice);
        let mut whole = vec![0u8; slice as usize];
        for (&n, &slot) in &lost.slices {
            self.staging.read(slot, 0, &mut whole)?;
            if !set.checks(n, &whole) {
                return Err(RepairError::Mismatch);
            }
        }
        drop(whole);
        let mut keys = Vec::with_capacity(lost.parts.len());
        for &(part, (from, to)) in &lost.parts {
            let c = self.covered.iter().find(|c| c.posted == part.file).expect("a covered file");
            let first = set.files[c.set_file].first;
            let mut data = self.job.engine.memory().take((to - from) as usize);
            let mut pos = from;
            while pos < to {
                let s = pos / slice;
                let n = (to.min((s + 1) * slice) - pos) as usize;
                self.staging.read(lost.slot(first + s as usize), pos - s * slice, &mut data.spare()[..n])?;
                data.commit(n);
                pos += n as u64;
            }
            let segment = nzb.segments.get(nzb.files[part.file as usize].segments.start + part.segment as usize);
            let id = segment.id.to_string();
            let article = Article {
                crc: yenc::crc32(&data, 0),
                skip: 0,
                size: to - from,
                begin: Begin {
                    part: Some(segment.number),
                    total: Some(nzb.files[part.file as usize].segments.len() as u32),
                    size: Some(set.files[c.set_file].description.length),
                    name: Some(name(part.file).to_string()).filter(|n| !n.is_empty()),
                },
                range: Some((from, to)),
                data,
            };
            let key = DiskKey::of(&id);
            local.keep(key, id, Arc::new(article));
            keys.push(key);
        }
        Ok(keys)
    }
}

/// The windows of each slice a pass covers: the whole slice when `rows` of it fit in
/// `room`, else as few even windows as do. A pass reads the articles its window touches,
/// so windows go down to an `article`'s width, past which each pass reads nearly all.
fn windows(slice: u64, rows: usize, room: usize, article: Option<u64>) -> Result<Vec<Range<u64>>, RepairError> {
    let whole = row_len(slice as usize) as u64;
    let block = row_len(1) as u64;
    let most = article.map_or(MIN_PASSES, |a| (whole / a.max(block)).max(MIN_PASSES));
    let fits = (room / rows.max(1)) as u64 / block * block;
    let passes = whole.div_ceil(fits.max(1));
    if fits == 0 || passes > most {
        let width = whole.div_ceil(most).div_ceil(block) * block;
        return Err(RepairError::Memory { setting: 2 * rows as u64 * width });
    }
    let width = whole.div_ceil(passes).div_ceil(block) * block;
    Ok((0..passes).map(|p| p * width..((p + 1) * width).min(slice)).filter(|w| w.start < w.end).collect())
}

/// The covered files' longest article; none when an article's place isn't known, as a
/// pass then reads all of its file.
fn longest_article(release: &Release, covered: &[Covered]) -> Option<u64> {
    let mut longest = 0;
    for c in covered {
        for segment in 0..release.segments(c.posted) {
            let (from, to) = release.range_of(Part { file: c.posted, segment })?;
            longest = longest.max(to - from);
        }
    }
    Some(longest)
}

fn request(release: &Release, part: Part) -> Request {
    let nzb = &release.nzb;
    let segment = nzb.segments.get(nzb.files[part.file as usize].segments.start + part.segment as usize);
    Request {
        id: segment.id.to_string(),
        part: segment.number,
        bytes: segment.bytes,
        priority: Priority::Low,
        release: Some(nzb.hash),
        keep: Keep::All,
        cache: false,
    }
}

/// `volNN+MM`: the blocks a recovery volume's name says it holds.
pub(crate) fn blocks_of(name: &str) -> Option<u32> {
    let lower = name.to_ascii_lowercase();
    let stem = lower.strip_suffix(".par2")?;
    let (_, counts) = stem.rsplit_once(".vol")?;
    let (_, blocks) = counts.split_once('+')?;
    blocks.parse().ok()
}

/// Each file of the set as the release posted it, by name.
fn cover<'a>(set: &Set, files: u32, name: &dyn Fn(u32) -> &'a str) -> Result<Vec<Covered>, RepairError> {
    let key = |n: &str| n.rsplit(['/', '\\']).next().unwrap_or(n).to_lowercase();
    set.files
        .iter()
        .enumerate()
        .map(|(set_file, f)| {
            let want = key(&f.description.name);
            (0..files)
                .find(|&i| key(name(i)) == want)
                .map(|posted| Covered { posted, set_file })
                .ok_or_else(|| RepairError::Uncovered(f.description.name.clone()))
        })
        .collect()
}
