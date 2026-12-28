//! Per-release provider order: a provider that answers 430 for several of a release's
//! articles in a row goes behind the others for that release. It is still asked first now
//! and then, less often while it keeps missing, and takes its place back once it serves
//! twice in a row.

use crate::Time;
use crate::nzb::ContentHash;
use std::collections::{HashMap, VecDeque};
use std::time::Duration;

const TTL: Duration = Duration::from_secs(30 * 60);
const RELEASES: usize = 512;
const MISSES_TO_HOLD_BACK: u32 = 4;
const SERVES_TO_RESTORE: u32 = 2;
const FIRST_PROBE: u32 = 4;
const LAST_PROBE: u32 = 32;

#[derive(Default)]
pub struct Affinity {
    releases: HashMap<ContentHash, Entry>,
    /// Least recently recorded first.
    order: VecDeque<ContentHash>,
}

struct Entry {
    at: Time,
    providers: HashMap<usize, Stat>,
}

#[derive(Default)]
struct Stat {
    misses: u32,
    serves: u32,
    held_back: bool,
    probe_every: u32,
    until_probe: u32,
    unanswered_probes: u32,
}

/// What a provider did with one of a release's articles. A STAT saying present is not
/// one: gateways say it for articles they can't deliver.
#[derive(Clone, Copy, PartialEq, Eq)]
pub enum Outcome {
    Served,
    Missed,
}

impl Affinity {
    pub fn record(&mut self, release: ContentHash, provider: usize, outcome: Outcome, now: Time) {
        if self.releases.get(&release).is_some_and(|e| now.since(e.at) > TTL) {
            self.releases.remove(&release);
        }
        self.order.retain(|r| *r != release);
        self.order.push_back(release);
        let entry = self.releases.entry(release).or_insert_with(|| Entry {
            at: now,
            providers: HashMap::new(),
        });
        entry.at = now;
        let stat = entry.providers.entry(provider).or_default();
        match outcome {
            Outcome::Served => {
                stat.misses = 0;
                if stat.held_back {
                    stat.unanswered_probes = stat.unanswered_probes.saturating_sub(1);
                    stat.serves += 1;
                    stat.until_probe = 0;
                    if stat.serves >= SERVES_TO_RESTORE {
                        stat.held_back = false;
                        log::debug!("provider {provider} back in order for {release}");
                    }
                }
            }
            Outcome::Missed => {
                stat.serves = 0;
                stat.misses += 1;
                if stat.held_back {
                    if stat.unanswered_probes > 0 {
                        stat.unanswered_probes -= 1;
                        stat.probe_every = (stat.probe_every * 2).min(LAST_PROBE);
                        stat.until_probe = stat.probe_every;
                    }
                } else if stat.misses >= MISSES_TO_HOLD_BACK {
                    stat.held_back = true;
                    stat.unanswered_probes = 0;
                    stat.probe_every = FIRST_PROBE;
                    stat.until_probe = FIRST_PROBE;
                    log::debug!("provider {provider} held back for {release}: {} missing in a row", stat.misses);
                }
            }
        }
        if self.order.len() > RELEASES
            && let Some(oldest) = self.order.pop_front()
        {
            self.releases.remove(&oldest);
        }
    }

    /// Whether the provider keeps its place for the release's next article.
    pub fn in_place(&mut self, release: ContentHash, provider: usize, now: Time) -> bool {
        let Some(stat) = self
            .releases
            .get_mut(&release)
            .filter(|e| now.since(e.at) <= TTL)
            .and_then(|e| e.providers.get_mut(&provider))
            .filter(|s| s.held_back)
        else {
            return true;
        };
        if stat.until_probe == 0 {
            stat.until_probe = stat.probe_every;
            stat.unanswered_probes += 1;
            return true;
        }
        stat.until_probe -= 1;
        false
    }
}
