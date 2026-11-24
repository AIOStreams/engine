//! Per-release provider order: a provider that answers 430 for much of one release goes
//! behind the others for that release only, and comes back once it serves nearly
//! everything again. Cumulative counts make the demotion sticky, so it doesn't flap as
//! playback crosses present and missing runs.

use crate::Time;
use crate::nzb::ContentHash;
use std::collections::{HashMap, VecDeque};
use std::time::Duration;

const TTL: Duration = Duration::from_secs(30 * 60);
const RELEASES: usize = 512;
const MIN_SAMPLES: u32 = 4;
const DEMOTE_AT: f64 = 0.3;
const RECOVER_AT: f64 = 0.12;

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
    served: u32,
    missed: u32,
    demoted: bool,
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
            Outcome::Served => stat.served += 1,
            Outcome::Missed => stat.missed += 1,
        }
        let attempts = stat.served + stat.missed;
        let ratio = stat.missed as f64 / attempts as f64;
        if !stat.demoted && attempts >= MIN_SAMPLES && ratio >= DEMOTE_AT {
            stat.demoted = true;
            log::debug!("provider {provider} demoted for {release}: {} of {attempts} missing", stat.missed);
        } else if stat.demoted && ratio <= RECOVER_AT {
            stat.demoted = false;
            log::debug!("provider {provider} back in order for {release}");
        }
        if self.order.len() > RELEASES
            && let Some(oldest) = self.order.pop_front()
        {
            self.releases.remove(&oldest);
        }
    }

    pub fn is_demoted(&self, release: ContentHash, provider: usize, now: Time) -> bool {
        self.releases
            .get(&release)
            .filter(|e| now.since(e.at) <= TTL)
            .and_then(|e| e.providers.get(&provider))
            .is_some_and(|s| s.demoted)
    }
}
