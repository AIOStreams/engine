//! Importing an NZB through the engine's providers, on the caller's thread: the import's
//! parsing and key derivation never hold up the reactor. A census of the release runs
//! beside it and judges it when it ends.

use crate::reactor::{Audited, Command, Reply};
use crate::{Engine, Error};
use std::collections::HashMap;
use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::sync::mpsc::{RecvTimeoutError, channel};
use std::time::{Duration, Instant};
use usenet::fetch::{Priority, Request};
use usenet::holes::{self, Run, Runs, Verdict};
use usenet::import::{Discs, Fetch, Import, Listing};
use usenet::nzb::Nzb;
use usenet::read::Release;

/// No article arriving for this long ends the import.
const STALL: Duration = Duration::from_secs(60);
/// The tag the census answers with when the post looks dead.
const DEAD: u64 = u64::MAX;

#[derive(Debug, Clone)]
pub struct Imported {
    pub listing: Listing,
    /// When the best playable file's place and first bytes were in hand.
    pub target_at: Option<Duration>,
    pub took: Duration,
    pub articles: u32,
    /// Encoded bytes of the articles fetched, as the NZB declares them.
    pub bytes: u64,
    /// The census still checking the release, which reports as `Event::Census`.
    pub census: Option<u64>,
}

impl Engine {
    pub fn import(&self, nzb: Nzb, password: Option<&str>, discs: Discs) -> Result<Imported, Error> {
        self.import_release(nzb, password, discs).map(|(imported, _)| imported)
    }

    /// Imports, keeping what reading the files needs.
    pub fn import_release(&self, nzb: Nzb, password: Option<&str>, discs: Discs) -> Result<(Imported, Release), Error> {
        let started = Instant::now();
        let release = nzb.hash;
        let (tx, rx) = channel();
        let census = self.census.on.then(|| {
            let id = self.shared.tickets.fetch_add(1, Ordering::Relaxed);
            self.shared.send(Command::Census {
                id,
                of: Audited::Nzb(Box::new(nzb.clone())),
                width: self.census.width,
                samples: self.census.samples,
                priority: Priority::Idle,
                dead: Some(Reply::Tagged(DEAD, tx.clone())),
                targets: Vec::new(),
                lifetime: self.census.lifetime,
                repairs: self.census.repairs,
            });
            id
        });
        let mut import = Import::new(nzb, password, discs);
        let mut tags: HashMap<u64, (u64, Fetch, u64)> = HashMap::new();
        let mut next = 0u64;
        let mut target_at = None;
        let (mut articles, mut bytes) = (0u32, 0u64);
        loop {
            while let Some(f) = import.poll_fetch() {
                let nzb = import.nzb();
                let segment = nzb.segments_of(&nzb.files[f.file as usize]).nth(f.segment as usize).expect("a segment the NZB has");
                let request = Request {
                    id: segment.id.to_string(),
                    part: segment.number,
                    begin: None,
                    bytes: segment.bytes,
                    priority: Priority::Low,
                    release: Some(release),
                    keep: f.keep,
                    cache: true,
                };
                let ticket = self.fetch_tagged(request, next, tx.clone());
                tags.insert(next, (ticket, f, segment.bytes as u64));
                next += 1;
            }
            if target_at.is_none() && import.target().is_some() {
                target_at = Some(started.elapsed());
            }
            if let Some(listing) = import.listing() {
                for (ticket, ..) in tags.values() {
                    self.cancel(*ticket);
                }
                let mut listing = listing.clone();
                let judged = census.and_then(|id| self.judge_import(id, &import, &mut listing));
                let mut release = import.into_release();
                if let Some((_, found)) = &judged {
                    let mut runs = Runs::from(&release.holes);
                    for r in found {
                        runs.add(r.file, r.start, r.count);
                    }
                    release.holes = runs.runs().to_vec();
                }
                let imported = Imported {
                    listing,
                    target_at,
                    took: started.elapsed(),
                    articles,
                    bytes,
                    census: judged.map(|(id, _)| id),
                };
                return Ok((imported, release));
            }
            let (tag, result) = match rx.recv_timeout(STALL) {
                Ok(got) => got,
                Err(e) => {
                    for (ticket, ..) in tags.values() {
                        self.cancel(*ticket);
                    }
                    if let Some(id) = census {
                        self.cancel_census(id);
                    }
                    return Err(match e {
                        RecvTimeoutError::Timeout => Error::TimedOut,
                        RecvTimeoutError::Disconnected => Error::Stopped,
                    });
                }
            };
            if tag == DEAD {
                if let Some((snapshot, _)) = census.and_then(|id| self.census_snapshot(id)) {
                    import.abandon(snapshot.sampled, snapshot.missing.max(1));
                }
                continue;
            }
            let Some((_, f, encoded)) = tags.remove(&tag) else { continue };
            if result.is_ok() {
                articles += 1;
                bytes += encoded;
            }
            // A cache or a fetch shared with a reader can hand over the whole article.
            let result = result.map(|a| a.trimmed(f.keep, self.memory()).map_or(a, Arc::new));
            import.fetched(f.file, f.segment, result);
        }
    }

    /// The census's verdict as the import ends: a release whose best file is damaged
    /// past padding, or whose sample projects so, fails as missing; else the census
    /// carries on behind it. The census, if it does, and the damage found so far.
    fn judge_import(&self, id: u64, import: &Import, listing: &mut Listing) -> Option<(u64, Vec<Run>)> {
        let snapshot = match listing.streamable {
            true => self.census_after(id, self.census.budget),
            false => None,
        };
        let Some(snapshot) = snapshot else {
            self.cancel_census(id);
            return None;
        };
        let backing = import.target().map(|(_, layout)| layout.files()).unwrap_or_default();
        let nzb = import.nzb();
        let runs = Runs::from(&snapshot.holes.iter().copied().filter(|r| backing.contains(&r.file)).collect::<Vec<_>>());
        let (size, segments) = backing
            .iter()
            .filter_map(|&f| nzb.files.get(f as usize))
            .fold((0, 0), |(b, s), f| (b + f.encoded_size, s + f.segments.len() as u64));
        let observed = holes::classify(&runs, size, size / segments.max(1));
        let projected = holes::classify_projected(snapshot.missing, snapshot.sampled, snapshot.total, snapshot.longest);
        if observed == Verdict::Failed || (projected == Some(Verdict::Failed) && runs.total() > 0) {
            self.cancel_census(id);
            listing.streamable = false;
            listing.dead = Some((snapshot.sampled, snapshot.missing.max(1)));
            return None;
        }
        self.shared.send(Command::NarrowCensus {
            id,
            width: self.census.shadow_width,
            priority: Priority::Idle,
            targets: listing.targets(),
        });
        Some((id, snapshot.holes))
    }
}
