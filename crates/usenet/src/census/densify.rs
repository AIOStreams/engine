//! Measuring the run of missing articles around a confirmed miss.

use super::*;

/// Checks one run's measurement may spend.
const BUDGET: u32 = 64;
/// Points of a measured run's interior checked before it is closed as missing.
const INTERIOR_POINTS: u32 = 4;

enum Step {
    Check(i64),
    /// The phase changed; judge again with no new outcome.
    Again,
    /// This direction's edge is found.
    Done,
}

/// The measurement of the run around a confirmed miss: a walk outwards to past the
/// padding limit, then galloping and bisecting to each edge, both ways in turn.
#[derive(Debug)]
pub(super) struct Densify {
    file: usize,
    local: i64,
    dir: i64,
    phase: Phase,
    budget: u32,
    at: i64,
}

impl Densify {
    /// Around the miss at article `local` of data file `file`, backwards first.
    pub(super) fn around(file: usize, local: u32) -> Densify {
        let local = local as i64;
        Densify {
            file,
            local,
            dir: -1,
            phase: Phase::Walk { edge: local, steps: 0 },
            budget: BUDGET,
            at: local,
        }
    }
}

#[derive(Debug)]
enum Phase {
    Walk { edge: i64, steps: u32 },
    Gallop { last: i64, stride: i64 },
    Bisect { miss: i64, present: i64 },
    /// Points between the miss and the far edge, all missing before the span closes.
    Interior { far: i64, points: Vec<i64>, next: usize },
}

impl Census {
    /// Moves a run's measurement on from the outcome at `d.at`, checking the next article
    /// it needs, or freeing the slot once both edges are found.
    pub(super) fn densify(&mut self, slot: usize, mut d: Densify, mut last: Option<Outcome>, trust: &mut Trust) {
        let len = self.files[d.file].1 as i64;
        loop {
            let l = match self.step(&mut d, last, len) {
                Step::Again => {
                    last = None;
                    continue;
                }
                Step::Done if d.dir < 0 => {
                    d.dir = 1;
                    d.phase = Phase::Walk { edge: d.local, steps: 0 };
                    last = None;
                    continue;
                }
                Step::Done => return,
                Step::Check(l) => l,
            };
            d.at = l;
            if l < 0 || l >= len {
                last = Some(Outcome::Present);
            } else if self.known_missing(d.file, l) {
                last = Some(Outcome::Missing);
            } else if d.budget == 0 {
                last = Some(Outcome::Unknown);
            } else {
                d.budget -= 1;
                let flat = self.flat(d.file, l as u32);
                self.slots[slot] = Some(Task::Densify(d));
                self.check(slot, flat, trust);
                return;
            }
        }
    }

    fn step(&mut self, d: &mut Densify, last: Option<Outcome>, len: i64) -> Step {
        match (&mut d.phase, last) {
            (Phase::Walk { edge, .. }, None) => Step::Check(*edge + d.dir),
            (Phase::Walk { edge, steps }, Some(Outcome::Missing)) => {
                *edge = d.at;
                *steps += 1;
                if *steps > MAX_RUN {
                    d.phase = Phase::Gallop { last: d.at, stride: 2 };
                    Step::Check(d.at + 2 * d.dir)
                } else {
                    Step::Check(d.at + d.dir)
                }
            }
            (Phase::Walk { .. }, Some(_)) => Step::Done,
            (Phase::Gallop { .. }, _) if d.budget == 0 => Step::Done,
            (Phase::Gallop { last: lm, stride }, Some(Outcome::Missing)) => {
                *lm = d.at;
                *stride *= 2;
                Step::Check(*lm + d.dir * *stride)
            }
            (Phase::Gallop { last: lm, .. }, _) => {
                d.phase = Phase::Bisect {
                    miss: *lm,
                    present: d.at.clamp(0, len - 1),
                };
                Step::Again
            }
            (Phase::Bisect { miss, present }, Some(outcome)) => {
                if outcome == Outcome::Missing {
                    *miss = d.at;
                } else {
                    *present = d.at;
                }
                Step::Again
            }
            (Phase::Bisect { miss, present }, None) => {
                if (*present - *miss).abs() > 1 && d.budget > 0 {
                    return Step::Check((*miss + *present) >> 1);
                }
                let far = *miss;
                let (lo, hi) = (d.local.min(far), d.local.max(far));
                let points = spread(hi - lo + 1, INTERIOR_POINTS)
                    .into_iter()
                    .map(|k| lo + k)
                    .filter(|&l| !self.known_missing(d.file, l))
                    .collect();
                d.phase = Phase::Interior { far, points, next: 0 };
                Step::Again
            }
            // A present point splits the run: only its confirmed misses stand.
            (Phase::Interior { .. }, Some(outcome)) if outcome != Outcome::Missing => Step::Done,
            (Phase::Interior { far, points, next }, _) => {
                if let Some(&p) = points.get(*next) {
                    *next += 1;
                    return Step::Check(p);
                }
                let (lo, hi) = (d.local.min(*far), d.local.max(*far));
                for l in lo..=hi {
                    let flat = self.flat(d.file, l as u32);
                    self.checked[flat as usize] = true;
                    self.answered_one(flat);
                    self.record_miss(flat);
                }
                Step::Done
            }
        }
    }
}
