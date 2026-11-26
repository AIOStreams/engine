//! Whether a release's articles are still on the providers. Every data article is
//! STATed in an order any prefix of which is a uniform sample, each miss is confirmed by
//! BODY, the run around it is measured as soon as it is found, and a provider whose STAT
//! claims articles its BODY lacks is left out of the evidence. No I/O: the driver sends
//! what `poll` asks for and hands each answer to `answer`.

mod densify;
mod judge;
mod trust;

pub use judge::{Judgement, judge};
pub use trust::Trust;

use crate::fetch::{Ask, Probed};
use crate::holes::{self, MAX_RUN, PROJECTION_MIN_HITS, Run, Runs, Verdict};
use crate::nzb::Nzb;
use densify::Densify;
use serde::Serialize;
use std::collections::HashMap;
use trust::{Calibration, Standing};

/// Leading and trailing data files whose first articles go first.
const ANCHOR_HEAD: usize = 3;
const ANCHOR_TAIL: usize = 2;
/// Unanswered checks in a row that end the census: the providers are gone.
const UNKNOWN_STORM: u32 = 50;
/// The share of misses, with `PROJECTION_MIN_HITS` of them, that marks a dead post.
const DEAD_SHARE: f64 = 0.9;
/// Articles fetched when no provider's STAT can be trusted.
const FALLBACK_POINTS: u32 = 16;

/// A question for the providers about one article of a posted file.
#[derive(Debug, Clone)]
pub struct Probe {
    pub tag: u64,
    pub file: u32,
    pub segment: u32,
    pub ask: Ask,
    pub providers: Vec<usize>,
}

/// What a census has found so far.
#[derive(Debug, Clone, Serialize)]
pub struct Snapshot {
    /// Data articles in scope, PAR2 files left out.
    pub total: u32,
    /// Articles with an answer.
    pub sampled: u32,
    /// Articles confirmed missing.
    pub missing: u32,
    /// Checks no provider answered, never evidence.
    pub unknowns: u32,
    pub longest: u32,
    pub holes: Vec<Run>,
    /// Every article answered.
    pub complete: bool,
    /// No provider's STAT could be trusted, so a few articles were fetched instead.
    pub fallback: bool,
    /// The release looks dead: nearly every article checked is gone.
    pub dead: bool,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Outcome {
    Present,
    Missing,
    Unknown,
}

/// What a probe in flight was for.
#[derive(Debug)]
enum Waiter {
    /// A check's STAT, asked under trust `revision`.
    Stat { slot: usize, flat: u32, revision: u32 },
    /// The BODY confirming a check's STAT miss.
    Confirm { slot: usize, flat: u32 },
    /// A BODY on `provider` for an article its STAT claimed.
    Calibrate { provider: usize },
    Fallback { flat: u32 },
}

#[derive(Debug)]
enum Task {
    Spread,
    Densify(Densify),
}

pub struct Census {
    /// Data files: posted index and segment count; flat indices run through them.
    files: Vec<(u32, u32)>,
    prefix: Vec<u32>,
    total: u32,
    providers: usize,
    max_samples: Option<u32>,
    width: usize,
    checked: Vec<bool>,
    answered: Vec<bool>,
    sampled: u32,
    missing: u32,
    unknowns: u32,
    storm: u32,
    holes: Runs,
    anchors: Vec<u32>,
    anchor_at: usize,
    bits: u32,
    perm_at: u64,
    requeue: Vec<u32>,
    slots: Vec<Option<Task>>,
    waiters: HashMap<u64, Waiter>,
    calibrations: Vec<Calibration>,
    samples: HashMap<usize, Vec<u32>>,
    sole: HashMap<usize, Vec<u32>>,
    fallback: bool,
    out: Vec<Probe>,
    next_tag: u64,
    cancelled: bool,
    dead: bool,
    finished: bool,
}

impl Census {
    /// A census of `nzb`'s files but `par2`'s, by `providers` providers, `width` checks
    /// at a time; `max_samples` makes it a spot check of that many articles.
    pub fn new(nzb: &Nzb, par2: &[bool], providers: usize, width: usize, max_samples: Option<u32>) -> Census {
        let files: Vec<(u32, u32)> = (0..nzb.files.len())
            .filter(|&i| !par2.get(i).copied().unwrap_or(false))
            .map(|i| (i as u32, nzb.files[i].segments.len() as u32))
            .filter(|&(_, n)| n > 0)
            .collect();
        let mut prefix = Vec::with_capacity(files.len());
        let mut total = 0;
        for &(_, n) in &files {
            prefix.push(total);
            total += n;
        }
        let mut anchors: Vec<u32> = prefix.iter().copied().take(ANCHOR_HEAD).collect();
        for &p in prefix.iter().skip(prefix.len().saturating_sub(ANCHOR_TAIL)) {
            if !anchors.contains(&p) {
                anchors.push(p);
            }
        }
        Census {
            bits: (total.max(2) as f64).log2().ceil().max(1.0) as u32,
            files,
            prefix,
            total,
            providers,
            max_samples,
            width: width.max(1),
            checked: vec![false; total as usize],
            answered: vec![false; total as usize],
            sampled: 0,
            missing: 0,
            unknowns: 0,
            storm: 0,
            holes: Runs::default(),
            anchors,
            anchor_at: 0,
            perm_at: 0,
            requeue: Vec::new(),
            slots: (0..width.max(1)).map(|_| None).collect(),
            waiters: HashMap::new(),
            calibrations: Vec::new(),
            samples: HashMap::new(),
            sole: HashMap::new(),
            fallback: false,
            out: Vec::new(),
            next_tag: 0,
            cancelled: false,
            dead: false,
            finished: total == 0,
        }
    }

    /// Checks fewer articles at a time from now on, as a census does once its import ends.
    pub fn narrow(&mut self, width: usize) {
        self.width = width.clamp(1, self.slots.len());
    }

    /// Stops asking; a provider being calibrated is calibrated another time.
    pub fn cancel(&mut self, trust: &mut Trust) {
        for c in self.calibrations.drain(..) {
            trust.set(c.provider, Standing::Unknown);
        }
        self.cancelled = true;
        self.waiters.clear();
        self.finished = true;
    }

    pub fn finished(&self) -> bool {
        self.finished
    }

    pub fn dead(&self) -> bool {
        self.dead
    }

    pub fn missing(&self) -> u32 {
        self.missing
    }

    /// A spot check, of part of the release.
    pub fn sampling(&self) -> bool {
        self.max_samples.is_some()
    }

    pub fn snapshot(&self) -> Snapshot {
        Snapshot {
            total: self.total,
            sampled: self.sampled,
            missing: self.missing,
            unknowns: self.unknowns,
            longest: self.holes.longest(),
            holes: self.holes.runs().to_vec(),
            complete: self.finished && !self.cancelled && !self.fallback && self.answered.iter().all(|&a| a),
            fallback: self.fallback,
            dead: self.dead,
        }
    }

    /// What to ask the providers now.
    pub fn poll(&mut self, trust: &mut Trust) -> Vec<Probe> {
        if self.finished {
            return Vec::new();
        }
        let trusted = trust.trusted(self.providers);
        if trusted.is_empty() {
            let idle = self.slots.iter().all(Option::is_none) && self.waiters.is_empty();
            if idle && !self.fallback {
                self.start_fallback();
            }
        } else if !self.fallback {
            for slot in 0..self.width {
                if self.slots[slot].is_some() {
                    continue;
                }
                let Some(flat) = self.next_index() else { break };
                self.slots[slot] = Some(Task::Spread);
                self.check(slot, flat, trust);
            }
        }
        let busy = self.slots.iter().any(Option::is_some) || !self.waiters.is_empty() || !self.calibrations.is_empty();
        if !busy && self.requeue.is_empty() {
            self.finished = true;
        }
        std::mem::take(&mut self.out)
    }

    /// An answer to the probe tagged `tag`.
    pub fn answer(&mut self, tag: u64, result: Probed, trust: &mut Trust) {
        let Some(waiter) = self.waiters.remove(&tag) else { return };
        match waiter {
            Waiter::Stat { slot, flat, revision } => match result {
                // Asked before its provider proved a liar: asked again of the others.
                Probed::Present(p) if trust.standing(p) == Standing::Untrusted && revision != trust.revision => {
                    self.requeue.push(flat);
                    self.slots[slot] = None;
                }
                Probed::Present(p) => {
                    self.observe(p, flat, trust);
                    self.settle(slot, flat, Outcome::Present, trust);
                }
                Probed::Kept => self.settle(slot, flat, Outcome::Present, trust),
                Probed::Missing => {
                    let tag = self.ask(flat, Ask::Body, trust.trusted(self.providers));
                    self.waiters.insert(tag, Waiter::Confirm { slot, flat });
                }
                Probed::Unanswered => self.settle(slot, flat, Outcome::Unknown, trust),
            },
            Waiter::Confirm { slot, flat } => {
                let outcome = match result {
                    Probed::Present(_) | Probed::Kept => Outcome::Present,
                    Probed::Missing => Outcome::Missing,
                    Probed::Unanswered => Outcome::Unknown,
                };
                self.settle(slot, flat, outcome, trust);
            }
            Waiter::Calibrate { provider } => self.calibrated(provider, result, trust),
            Waiter::Fallback { flat } => match result {
                Probed::Present(_) | Probed::Kept => self.answered_one(flat),
                Probed::Missing => {
                    self.answered_one(flat);
                    self.record_miss(flat);
                }
                Probed::Unanswered => {}
            },
        }
    }

    fn next_index(&mut self) -> Option<u32> {
        if let Some(flat) = self.requeue.pop() {
            return Some(flat);
        }
        let asking = self.slots.iter().filter(|s| matches!(s, Some(Task::Spread))).count() as u32;
        if self.max_samples.is_some_and(|max| self.sampled + asking >= max) {
            return None;
        }
        while let Some(&a) = self.anchors.get(self.anchor_at) {
            self.anchor_at += 1;
            if !self.checked[a as usize] {
                self.checked[a as usize] = true;
                return Some(a);
            }
        }
        while self.perm_at < 1u64 << self.bits {
            let v = (self.perm_at.reverse_bits() >> (64 - self.bits)) as u32;
            self.perm_at += 1;
            if v < self.total && !self.checked[v as usize] {
                self.checked[v as usize] = true;
                return Some(v);
            }
        }
        None
    }

    fn locate(&self, flat: u32) -> (usize, u32) {
        let file = self.prefix.partition_point(|&p| p <= flat) - 1;
        (file, flat - self.prefix[file])
    }

    fn flat(&self, file: usize, local: u32) -> u32 {
        self.prefix[file] + local
    }

    fn ask(&mut self, flat: u32, ask: Ask, providers: Vec<usize>) -> u64 {
        let (file, segment) = self.locate(flat);
        self.next_tag += 1;
        self.out.push(Probe {
            tag: self.next_tag,
            file: self.files[file].0,
            segment,
            ask,
            providers,
        });
        self.next_tag
    }

    fn check(&mut self, slot: usize, flat: u32, trust: &Trust) {
        self.checked[flat as usize] = true;
        let tag = self.ask(flat, Ask::Stat, trust.trusted(self.providers));
        self.waiters.insert(tag, Waiter::Stat { slot, flat, revision: trust.revision });
    }

    fn answered_one(&mut self, flat: u32) {
        if !self.answered[flat as usize] {
            self.answered[flat as usize] = true;
            self.sampled += 1;
        }
    }

    fn record_miss(&mut self, flat: u32) {
        let (file, local) = self.locate(flat);
        let posted = self.files[file].0;
        if self.holes.run_at(posted, local).is_none() {
            self.holes.add(posted, local, 1);
            self.missing += 1;
        }
        if !self.dead && self.missing >= PROJECTION_MIN_HITS && self.missing as f64 >= DEAD_SHARE * self.sampled as f64 {
            self.dead = true;
        }
    }

    fn known_missing(&self, file: usize, local: i64) -> bool {
        self.holes.run_at(self.files[file].0, local as u32).is_some()
    }

    /// A check came back: count it, then move its slot's task on.
    fn settle(&mut self, slot: usize, flat: u32, outcome: Outcome, trust: &mut Trust) {
        match outcome {
            Outcome::Unknown => {
                self.unknowns += 1;
                self.storm += 1;
                if !self.answered[flat as usize] {
                    self.checked[flat as usize] = false;
                }
                if self.storm >= UNKNOWN_STORM {
                    log::warn!("census abandoned: the providers stopped answering");
                    self.cancel(trust);
                    return;
                }
            }
            Outcome::Present | Outcome::Missing => {
                self.storm = 0;
                self.answered_one(flat);
                if outcome == Outcome::Missing {
                    self.record_miss(flat);
                }
            }
        }
        match self.slots[slot].take() {
            Some(Task::Spread) if outcome == Outcome::Missing => {
                let (file, local) = self.locate(flat);
                self.densify(slot, Densify::around(file, local), None, trust);
            }
            Some(Task::Densify(d)) => self.densify(slot, d, Some(outcome), trust),
            _ => {}
        }
    }

    fn start_fallback(&mut self) {
        log::warn!("census: no provider's STAT can be trusted; fetching a spread sample instead");
        self.fallback = true;
        // STAT answers to check again mean nothing without a STAT to trust.
        self.requeue.clear();
        let everyone: Vec<usize> = (0..self.providers).collect();
        for k in spread(self.total as i64, FALLBACK_POINTS) {
            let flat = k as u32;
            self.checked[flat as usize] = true;
            let tag = self.ask(flat, Ask::Body, everyone.clone());
            self.waiters.insert(tag, Waiter::Fallback { flat });
        }
    }
}

/// `points` offsets spread evenly over `[0, n)`, first and last included.
fn spread(n: i64, points: u32) -> Vec<i64> {
    if n <= 0 {
        return Vec::new();
    }
    let p = (points as i64).clamp(1, n);
    if p == 1 {
        return vec![0];
    }
    let mut out: Vec<i64> = (0..p).map(|k| ((k * (n - 1)) as f64 / (p - 1) as f64).round() as i64).collect();
    out.dedup();
    out
}
