use super::{Counts, ScrapeResult};
use crate::id::IdMap;
use crate::{InfoHash, Time};
use std::collections::HashMap;
use std::time::Duration;

/// How long a scrape waits for the other trackers, some of which never answer, once
/// every torrent has counts.
const SETTLE: Duration = Duration::from_millis(200);

/// A finished scrape's id and each torrent's counts.
type Scraped = (u64, Vec<(InfoHash, Option<Counts>)>);

/// One scrape a host asked for, across every tracker it went to.
struct Request {
    hashes: Vec<InfoHash>,
    pending: usize,
    until: Time,
    best: HashMap<InfoHash, Counts>,
}

impl Request {
    fn finish(self) -> Vec<(InfoHash, Option<Counts>)> {
        self.hashes
            .iter()
            .map(|h| (*h, self.best.get(h).copied()))
            .collect()
    }
}

/// Scrapes in progress, keeping each torrent's highest counts from any tracker.
#[derive(Default)]
pub(crate) struct Scrapes {
    requests: IdMap<u64, Request>,
}

impl Scrapes {
    /// Returns the counts at once when no tracker was asked.
    pub fn start(
        &mut self,
        id: u64,
        hashes: Vec<InfoHash>,
        jobs: usize,
        until: Time,
    ) -> Option<Vec<(InfoHash, Option<Counts>)>> {
        let request = Request {
            hashes,
            pending: jobs,
            until,
            best: HashMap::new(),
        };
        if jobs == 0 {
            return Some(request.finish());
        }
        self.requests.insert(id, request);
        None
    }

    /// Takes one tracker's answer; the request's counts once every tracker has answered.
    pub fn add(&mut self, result: ScrapeResult, now: Time) -> Option<Scraped> {
        let r = self.requests.get_mut(&result.id)?;
        for (hash, c) in result.counts.unwrap_or_default() {
            if !r.hashes.contains(&hash) {
                continue;
            }
            let best = r.best.entry(hash).or_default();
            best.seeders = best.seeders.max(c.seeders);
            best.leechers = best.leechers.max(c.leechers);
        }
        r.pending -= 1;
        if r.pending > 0 {
            if r.best.len() == r.hashes.len() {
                r.until = r.until.min(now + SETTLE);
            }
            return None;
        }
        let r = self.requests.remove(&result.id)?;
        Some((result.id, r.finish()))
    }

    /// Scrapes past their time, with the counts gathered by then.
    pub fn overdue(&mut self, now: Time) -> Vec<Scraped> {
        let ids: Vec<u64> = self
            .requests
            .iter()
            .filter(|(_, r)| r.until <= now)
            .map(|(id, _)| *id)
            .collect();
        ids.into_iter()
            .filter_map(|id| Some((id, self.requests.remove(&id)?.finish())))
            .collect()
    }

    pub fn deadline(&self) -> Option<Time> {
        self.requests.values().map(|r| r.until).min()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn keeps_the_highest_counts_until_every_tracker_answers() {
        let (a, b) = (InfoHash::new([1; 20]), InfoHash::new([2; 20]));
        let mut s = Scrapes::default();
        assert!(s.start(7, vec![a, b], 2, Time::ZERO).is_none());
        let counts = |seeders, leechers| Counts { seeders, leechers };
        let one = ScrapeResult {
            id: 7,
            counts: Ok(vec![(a, counts(3, 9))]),
        };
        assert!(s.add(one, Time::ZERO).is_none());
        let two = ScrapeResult {
            id: 7,
            counts: Ok(vec![(a, counts(5, 1))]),
        };
        let (id, done) = s.add(two, Time::ZERO).unwrap();
        assert_eq!(id, 7);
        assert_eq!(done, [(a, Some(counts(5, 9))), (b, None)]);
    }
}
