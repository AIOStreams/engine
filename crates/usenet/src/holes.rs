//! Articles no provider can give, and how many of them a file can lose to zeros before
//! it is unwatchable. One table serves the census at import and playback: runs of at
//! most `MAX_RUN` articles pad, and a file pads at most `MAX_TOTAL` articles,
//! `MAX_BYTES` bytes and `MAX_SHARE` of its size. Nothing pads in a file's first
//! `HEADER` bytes, where its container keeps what a player needs to start.

use serde::{Deserialize, Serialize};

pub const MAX_RUN: u32 = 4;
pub const MAX_TOTAL: u32 = 64;
pub const MAX_BYTES: u64 = 64 * 768 * 1024;
pub const MAX_SHARE: f64 = 0.02;
pub const HEADER: u64 = 4 << 20;
/// A census may fail an import from a sample only with this many confirmed misses...
pub const PROJECTION_MIN_HITS: u32 = 8;
/// ...and a projection this many times over `MAX_TOTAL`.
pub const PROJECTION_MARGIN: u32 = 2;

/// Consecutive missing articles of one posted file.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct Run {
    pub file: u32,
    pub start: u32,
    pub count: u32,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum Kind {
    /// Gone on every provider.
    Missing,
    /// Every copy failed its checks.
    Undecodable,
    /// Timed out everywhere while the same providers served other articles.
    Unreachable,
}

/// Worst last, so the worse of two is their `max`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum Verdict {
    Clean,
    Degraded,
    Failed,
}

/// Missing articles gathered into maximal runs, per posted file.
#[derive(Debug, Clone, Default)]
pub struct Runs {
    runs: Vec<Run>,
    total: u32,
}

impl Runs {
    pub fn from(runs: &[Run]) -> Runs {
        let mut out = Runs::default();
        for r in runs {
            out.add(r.file, r.start, r.count);
        }
        out
    }

    pub fn total(&self) -> u32 {
        self.total
    }

    pub fn longest(&self) -> u32 {
        self.runs.iter().map(|r| r.count).max().unwrap_or(0)
    }

    /// Ordered by file, then start.
    pub fn runs(&self) -> &[Run] {
        &self.runs
    }

    /// The run holding an article, if it is missing.
    pub fn run_at(&self, file: u32, segment: u32) -> Option<Run> {
        self.runs.iter().copied().find(|r| r.file == file && segment >= r.start && segment < r.start + r.count)
    }

    /// Adds a run, merging it with those it overlaps or touches.
    pub fn add(&mut self, file: u32, start: u32, count: u32) {
        if count == 0 {
            return;
        }
        let (mut from, mut to) = (start, start + count);
        let mut i = 0;
        while i < self.runs.len() {
            let r = self.runs[i];
            if r.file == file && r.start <= to && r.start + r.count >= from {
                from = from.min(r.start);
                to = to.max(r.start + r.count);
                self.total -= r.count;
                self.runs.remove(i);
            } else {
                i += 1;
            }
        }
        let at = self.runs.partition_point(|r| (r.file, r.start) < (file, from));
        self.runs.insert(at, Run { file, start: from, count: to - from });
        self.total += to - from;
    }
}

/// Classifies a file's confirmed damage: `runs` cover all of its posted files,
/// `size` is its size and `article` a typical article's bytes.
pub fn classify(runs: &Runs, size: u64, article: u64) -> Verdict {
    if runs.total() == 0 {
        Verdict::Clean
    } else if runs.longest() > MAX_RUN
        || runs.total() > MAX_TOTAL
        || (size > 0 && (runs.total() as u64 * article.max(1)) as f64 > MAX_SHARE * size as f64)
    {
        Verdict::Failed
    } else {
        Verdict::Degraded
    }
}

/// Classifies from a sample of `sampled` of a file's `segments` articles that found
/// `hits` missing: never clean, as a sample can't show that.
pub fn classify_projected(hits: u32, sampled: u32, segments: u32, longest: u32) -> Option<Verdict> {
    if longest > MAX_RUN {
        return Some(Verdict::Failed);
    }
    if hits == 0 {
        return None;
    }
    if hits >= PROJECTION_MIN_HITS && sampled > 0 {
        let projected = hits as f64 / sampled as f64 * segments as f64;
        if projected > (PROJECTION_MARGIN * MAX_TOTAL) as f64 {
            return Some(Verdict::Failed);
        }
    }
    Some(Verdict::Degraded)
}

/// An article a reader lost: where it sits in the posted file and in the file read.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Lost {
    pub file: u32,
    pub segment: u32,
    pub kind: Kind,
    /// Its bytes in the posted file.
    pub posted: (u64, u64),
    /// Its bytes in the file read.
    pub target: (u64, u64),
}

/// What playing one file has lost so far, and whether it may lose more.
#[derive(Debug, Clone)]
pub struct Damage {
    size: u64,
    runs: Runs,
    /// Missing articles known before this playback, padded without asking again.
    known: Runs,
    bytes: u64,
    /// Padded bytes of the file read, sorted and merged.
    padded: Vec<(u64, u64)>,
    failed: Option<&'static str>,
}

impl Damage {
    pub fn new(size: u64, known: &[Run]) -> Damage {
        Damage {
            size,
            runs: Runs::default(),
            known: Runs::from(known),
            bytes: 0,
            padded: Vec::new(),
            failed: None,
        }
    }

    /// Whether an article is known missing, so it pads without being fetched.
    pub fn known(&self, file: u32, segment: u32) -> bool {
        self.known.run_at(file, segment).is_some()
    }

    pub fn failed(&self) -> Option<&'static str> {
        self.failed
    }

    pub fn padded(&self) -> &[(u64, u64)] {
        &self.padded
    }

    /// Pads a lost article with zeros, or gives the reason the file can't take it.
    pub fn decide(&mut self, lost: &Lost) -> Result<(), &'static str> {
        if let Some(why) = self.failed {
            return Err(why);
        }
        let verdict = self.judge(lost);
        if let Err(why) = verdict {
            self.failed = Some(why);
        }
        verdict
    }

    fn judge(&mut self, lost: &Lost) -> Result<(), &'static str> {
        if lost.target.0 < HEADER {
            return Err("damage in the file's first bytes, where its container starts");
        }
        let (from, to) = lost.target;
        let new = from < to && !self.padded.iter().any(|&(a, b)| from >= a && to <= b);
        if self.runs.run_at(lost.file, lost.segment).is_none() {
            self.runs.add(lost.file, lost.segment, 1);
        }
        if new {
            self.bytes += to - from;
            self.pad(from, to);
        }
        let run = self.runs.run_at(lost.file, lost.segment).map_or(1, |r| r.count);
        if run > MAX_RUN {
            return Err("too many articles missing in a row");
        }
        if self.runs.total() > MAX_TOTAL {
            return Err("too many articles missing");
        }
        if self.bytes > MAX_BYTES || (self.size > 0 && self.bytes as f64 > MAX_SHARE * self.size as f64) {
            return Err("too much of the file missing");
        }
        Ok(())
    }

    fn pad(&mut self, from: u64, to: u64) {
        let (mut a, mut b) = (from, to);
        self.padded.retain(|&(s, e)| {
            let apart = e < a || s > b;
            if !apart {
                a = a.min(s);
                b = b.max(e);
            }
            apart
        });
        let at = self.padded.partition_point(|&(s, _)| s < a);
        self.padded.insert(at, (a, b));
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn lost(segment: u32, at: u64) -> Lost {
        Lost {
            file: 0,
            segment,
            kind: Kind::Missing,
            posted: (at, at + 100),
            target: (at, at + 100),
        }
    }

    #[test]
    fn pads_short_runs_and_fails_long_ones() {
        let mut d = Damage::new(1 << 40, &[]);
        assert!(d.decide(&lost(0, 10)).is_err(), "header");
        let mut d = Damage::new(1 << 40, &[]);
        for s in 100..104 {
            assert_eq!(d.decide(&lost(s, HEADER + s as u64 * 100)), Ok(()));
        }
        assert_eq!(d.padded(), &[(HEADER + 10_000, HEADER + 10_400)]);
        assert!(d.decide(&lost(104, HEADER + 10_400)).is_err(), "fifth in a row");
        assert!(d.decide(&lost(200, HEADER + 20_000)).is_err(), "stays failed");
    }
}
