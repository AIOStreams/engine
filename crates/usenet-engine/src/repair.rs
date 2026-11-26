//! Repairing a release from its PAR2 set: its lost articles rebuilt from every other byte
//! of the files the set covers and enough recovery blocks, then kept by the engine, where
//! reads find them as if a provider had them.

use crate::reactor::Command;
use crate::{Engine, Error};
use std::collections::{BTreeSet, VecDeque};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};
use usenet::article::{Article, Keep};
use usenet::fetch::{DiskKey, Priority, Request};
use usenet::holes::{Run, Runs};
use usenet::import::Listing;
use usenet::par2::repair::Repair;
use usenet::par2::{self, Set};
use usenet::read::{Part, Release};
use usenet::yenc::{self, Begin};

const WAIT: Duration = Duration::from_secs(120);
/// Articles in flight while a file is read through.
const WINDOW: usize = 32;
/// Recovery rows planned up to this many bytes beyond the slices known lost.
const ROWS_MEMORY: u64 = 128 << 20;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Stage {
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
    /// A rebuilt slice failed its checksum.
    Mismatch,
    Fetch(Error),
    Stopped,
}

impl std::fmt::Display for RepairError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            RepairError::NoPar2 => f.write_str("the release has no usable PAR2 set"),
            RepairError::NoStore => f.write_str("the engine has no state folder to keep repairs in"),
            RepairError::Uncovered(what) => write!(f, "the PAR2 set doesn't cover the release: {what}"),
            RepairError::TooMuchDamage { lost, blocks } => write!(f, "{lost} slices lost; the PAR2 set has {blocks} recovery blocks"),
            RepairError::Mismatch => f.write_str("a rebuilt slice failed its checksum"),
            RepairError::Fetch(e) => e.fmt(f),
            RepairError::Stopped => f.write_str("stopped"),
        }
    }
}

impl From<Error> for RepairError {
    fn from(e: Error) -> RepairError {
        RepairError::Fetch(e)
    }
}

/// A posted file of the set: where it is in the release and in the set.
struct Covered {
    posted: u32,
    set_file: usize,
}

impl Engine {
    /// Rebuilds `release`'s lost articles, reading every file its PAR2 set covers. `known`:
    /// a whole census found its holes, so no more are expected.
    pub fn repair(&self, release: &Release, listing: &Listing, known: bool, progress: &dyn Fn(Progress), stop: &AtomicBool) -> Result<Repaired, RepairError> {
        let started = Instant::now();
        let local = self.local.as_ref().ok_or(RepairError::NoStore)?;
        let nzb = &release.nzb;
        let name = |i: u32| listing.files.iter().find(|f| f.index == i).and_then(|f| f.name.as_deref()).unwrap_or("");
        let par2s: Vec<u32> = (0..nzb.files.len() as u32).filter(|&i| name(i).to_ascii_lowercase().ends_with(".par2")).collect();
        let volume = |i: u32| blocks_of(name(i));
        // The index first, then the volumes, which repeat its packets.
        let mut describing = par2s.clone();
        describing.sort_by_key(|&i| (volume(i).is_some(), nzb.files[i as usize].encoded_size));
        progress(Progress { stage: Stage::Recovery, done: 0, total: 0 });
        let mut read = 0u64;
        let mut set = None;
        for i in describing {
            if let Some(parsed) = Set::parse(&self.read_posted(release, i, stop, &mut read)?) {
                set = Some(parsed);
                break;
            }
        }
        let set = set.ok_or(RepairError::NoPar2)?;
        let covered = cover(&set, nzb.files.len() as u32, &name)?;
        let slice = set.slice;
        let mut lost: BTreeSet<usize> = BTreeSet::new();
        let mut lost_parts: Vec<(Part, (u64, u64))> = Vec::new();
        for run in &release.holes {
            // Holes in files the set doesn't cover, its own volumes among them, are left.
            let Some(c) = covered.iter().find(|c| c.posted == run.file) else { continue };
            for segment in run.start..run.start + run.count {
                let part = Part { file: run.file, segment };
                if let Some(range) = release.range_of(part) {
                    lost.extend(slices(range, slice).map(|s| set.files[c.set_file].first + s));
                    lost_parts.push((part, range));
                }
            }
        }
        let mut volumes: Vec<u32> = par2s.iter().copied().filter(|&i| volume(i).is_some()).collect();
        volumes.sort_by_key(|&i| volume(i));
        let available: usize = volumes.iter().filter_map(|&v| volume(v)).sum::<u32>() as usize;
        if lost.len() > available {
            return Err(RepairError::TooMuchDamage { lost: lost.len(), blocks: available });
        }
        if known && lost.is_empty() {
            return Ok(Repaired { articles: 0, slices: 0, read, took: started.elapsed(), holes: release.holes.clone() });
        }
        let mut blocks: Vec<(u32, Vec<u8>)> = Vec::new();
        let mut unread = volumes.into_iter();
        let mut retried = false;
        let repair = loop {
            // Rows for the slices known lost and a spare, or, while more may be lost, what the
            // memory allows, as a second read costs far more.
            let want = match known && !retried {
                true => lost.len() + 2,
                false => (lost.len() + (lost.len() / 4).max(2)).max((ROWS_MEMORY / slice) as usize),
            };
            while blocks.len() < want
                && let Some(v) = unread.next()
            {
                let bytes = self.read_posted(release, v, stop, &mut read)?;
                for (exponent, range) in par2::recovery(&bytes, slice) {
                    if !blocks.iter().any(|(e, _)| *e == exponent) {
                        blocks.push((exponent, bytes[range].to_vec()));
                    }
                }
            }
            if blocks.len() < lost.len() {
                return Err(RepairError::TooMuchDamage { lost: lost.len(), blocks: available });
            }
            let rows: Vec<(u32, &[u8])> = blocks.iter().take(want).map(|(e, b)| (*e, &b[..])).collect();
            let mut repair = Repair::new(slice, set.inputs(), rows).ok_or(RepairError::NoPar2)?;
            let before = lost.len();
            let pass = Pass {
                engine: self,
                release,
                set: &set,
                covered: &covered,
                progress,
                stop,
            };
            let folded = pass.fold(&mut repair, &mut lost, &mut lost_parts, &mut read)?;
            if folded {
                break repair;
            }
            // More was lost than rows to rebuild it: read again knowing all of it, once.
            if retried || lost.len() > available || lost.len() == before {
                return Err(RepairError::TooMuchDamage { lost: lost.len(), blocks: available });
            }
            retried = true;
        };
        progress(Progress { stage: Stage::Rebuilding, done: 0, total: lost.len() as u64 });
        let lost: Vec<usize> = lost.into_iter().collect();
        let rebuilt = repair.finish(&lost).ok_or(RepairError::TooMuchDamage { lost: lost.len(), blocks: 0 })?;
        if lost.iter().zip(&rebuilt).any(|(&n, bytes)| !set.checks(n, bytes)) {
            return Err(RepairError::Mismatch);
        }
        let mut keys = Vec::new();
        for &(part, (from, to)) in &lost_parts {
            let c = covered.iter().find(|c| c.posted == part.file).expect("a covered file");
            let first = set.files[c.set_file].first;
            let mut data = self.memory().take((to - from) as usize);
            let mut pos = from;
            while pos < to {
                let s = (pos / slice) as usize;
                let n = (to.min((s as u64 + 1) * slice) - pos) as usize;
                let i = lost.binary_search(&(first + s)).map_err(|_| RepairError::Mismatch)?;
                let off = (pos - s as u64 * slice) as usize;
                data.spare()[..n].copy_from_slice(&rebuilt[i][off..off + n]);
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
        let count = keys.len();
        self.shared.send(Command::Call(Box::new(move |session| session.add_local(keys))));
        let repaired: Vec<Part> = lost_parts.iter().map(|(p, _)| *p).collect();
        let mut left = Runs::default();
        for r in &release.holes {
            for segment in (r.start..r.start + r.count).filter(|&s| !repaired.contains(&Part { file: r.file, segment: s })) {
                left.add(r.file, segment, 1);
            }
        }
        let holes = left.runs().to_vec();
        self.keep_holes(nzb.hash, &holes);
        Ok(Repaired {
            articles: count,
            slices: lost.len(),
            read,
            took: started.elapsed(),
            holes,
        })
    }

    /// A posted file's bytes, whole; an error when an article is gone.
    /// A posted file's bytes. A lost article's are zeros, so the packets after it stay
    /// where their lengths say.
    fn read_posted(&self, release: &Release, file: u32, stop: &AtomicBool, read: &mut u64) -> Result<Vec<u8>, RepairError> {
        let segments = release.nzb.files[file as usize].segments.len() as u32;
        let mut out = Vec::new();
        let mut pending: VecDeque<_> = VecDeque::new();
        let mut next = 0;
        let mut part_len = None;
        while next < segments || !pending.is_empty() {
            while next < segments && pending.len() < WINDOW {
                pending.push_back((next, self.fetch(request(release, Part { file, segment: next }, Priority::Low))));
                next += 1;
            }
            if stop.load(Ordering::Relaxed) {
                return Err(RepairError::Stopped);
            }
            let (segment, mut fetching) = pending.pop_front().expect("in flight");
            match fetching.wait(WAIT) {
                Ok(article) => {
                    *read += article.data.len() as u64;
                    part_len.get_or_insert(article.data.len() as u64);
                    out.extend_from_slice(&article.data);
                }
                Err(Error::Fetch(e)) if e.is_definitive() => {
                    let len = release.range_of(Part { file, segment }).map(|(a, b)| b - a).or(part_len);
                    out.resize(out.len() + len.unwrap_or(0) as usize, 0);
                }
                Err(e) => return Err(e.into()),
            }
        }
        Ok(out)
    }
}

/// One read of every file of the set, folding each slice that arrives whole.
struct Pass<'a> {
    engine: &'a Engine,
    release: &'a Release,
    set: &'a Set,
    covered: &'a [Covered],
    progress: &'a dyn Fn(Progress),
    stop: &'a AtomicBool,
}

impl Pass<'_> {
    /// Whether every present slice was folded; false when more slices turned out lost
    /// than `repair` has rows, after reading on to find all of them.
    fn fold(&self, repair: &mut Repair, lost: &mut BTreeSet<usize>, lost_parts: &mut Vec<(Part, (u64, u64))>, read: &mut u64) -> Result<bool, RepairError> {
        let (nzb, slice) = (&self.release.nzb, self.set.slice);
        let total: u64 = self.set.files.iter().map(|f| f.description.length).sum();
        let mut done = 0u64;
        for c in self.covered {
            (self.progress)(Progress { stage: Stage::Reading, done, total });
            let file = &self.set.files[c.set_file];
            let len = file.description.length;
            // A slice is folded once all of it is in hand, so one an article turns out lost
            // in is never folded.
            let mut buf: Vec<u8> = Vec::with_capacity(slice as usize);
            let mut holed = false;
            let mut at = 0u64;
            let segments = nzb.files[c.posted as usize].segments.len() as u32;
            let mut pending: VecDeque<_> = VecDeque::new();
            let mut next = 0u32;
            let mut part_len = None;
            while next < segments || !pending.is_empty() {
                while next < segments && pending.len() < WINDOW {
                    pending.push_back((next, self.engine.fetch(request(self.release, Part { file: c.posted, segment: next }, Priority::Low))));
                    next += 1;
                }
                if self.stop.load(Ordering::Relaxed) {
                    return Err(RepairError::Stopped);
                }
                let (segment, mut fetching) = pending.pop_front().expect("in flight");
                let part = Part { file: c.posted, segment };
                let piece = match fetching.wait(WAIT) {
                    Ok(article) => {
                        *read += article.data.len() as u64;
                        if segment + 1 < segments {
                            part_len.get_or_insert(article.data.len() as u64);
                        }
                        Some(article)
                    }
                    Err(Error::Fetch(e)) if e.is_definitive() => None,
                    Err(e) => return Err(e.into()),
                };
                let end = match &piece {
                    Some(a) => at + a.data.len() as u64,
                    None if segment + 1 == segments => len,
                    None => at + part_len.or_else(|| self.release.range_of(part).map(|(a, b)| b - a)).ok_or(RepairError::Mismatch)?,
                };
                if piece.is_none() {
                    lost.extend(slices((at, end), slice).map(|s| file.first + s));
                    if !lost_parts.iter().any(|(p, _)| *p == part) {
                        lost_parts.push((part, (at, end)));
                    }
                }
                let mut pos = at;
                while pos < end {
                    let s = pos / slice;
                    let slice_end = ((s + 1) * slice).min(len);
                    let take = end.min(slice_end) - pos;
                    match &piece {
                        Some(a) if !holed => buf.extend_from_slice(&a.data[(pos - at) as usize..(pos - at + take) as usize]),
                        _ => holed = true,
                    }
                    pos += take;
                    if pos == slice_end {
                        let n = file.first + s as usize;
                        if !holed && !lost.contains(&n) && lost.len() <= repair.rows() {
                            repair.fold(n, 0, &buf);
                        }
                        buf.clear();
                        holed = false;
                    }
                }
                at = end;
            }
            done += len;
        }
        Ok(lost.len() <= repair.rows())
    }
}
fn request(release: &Release, part: Part, priority: Priority) -> Request {
    let nzb = &release.nzb;
    let segment = nzb.segments.get(nzb.files[part.file as usize].segments.start + part.segment as usize);
    Request {
        id: segment.id.to_string(),
        part: segment.number,
        bytes: segment.bytes,
        priority,
        release: Some(nzb.hash),
        keep: Keep::All,
        cache: false,
    }
}

/// The slices a byte range of a file touches, by their place in the file.
fn slices((from, to): (u64, u64), slice: u64) -> impl Iterator<Item = usize> {
    (from / slice..to.div_ceil(slice)).map(|s| s as usize)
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
