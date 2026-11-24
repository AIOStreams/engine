//! Importing an NZB through the engine's providers, on the caller's thread: the import's
//! parsing and key derivation never hold up the reactor.

use crate::{Engine, Error};
use std::collections::HashMap;
use std::sync::mpsc::{RecvTimeoutError, channel};
use std::time::{Duration, Instant};
use usenet::fetch::{Priority, Request};
use usenet::import::{Import, Listing};
use usenet::nzb::Nzb;
use usenet::read::Release;

/// No article arriving for this long ends the import.
const STALL: Duration = Duration::from_secs(60);

#[derive(Debug, Clone)]
pub struct Imported {
    pub listing: Listing,
    /// When the best playable file's place and first bytes were in hand.
    pub target_at: Option<Duration>,
    pub took: Duration,
    pub articles: u32,
    /// Encoded bytes of the articles fetched, as the NZB declares them.
    pub bytes: u64,
}

impl Engine {
    pub fn import(&self, nzb: Nzb, password: Option<&str>) -> Result<Imported, Error> {
        self.import_release(nzb, password).map(|(imported, _)| imported)
    }

    /// Imports, keeping what reading the files needs.
    pub fn import_release(&self, nzb: Nzb, password: Option<&str>) -> Result<(Imported, Release), Error> {
        let started = Instant::now();
        let release = nzb.hash;
        let mut import = Import::new(nzb, password);
        let (tx, rx) = channel();
        let mut tags: HashMap<u64, (u64, u32, u32, u64)> = HashMap::new();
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
                    bytes: segment.bytes,
                    priority: Priority::Low,
                    release: Some(release),
                    keep: f.keep,
                };
                let ticket = self.fetch_tagged(request, next, tx.clone());
                tags.insert(next, (ticket, f.file, f.segment, segment.bytes as u64));
                next += 1;
            }
            if target_at.is_none() && import.target().is_some() {
                target_at = Some(started.elapsed());
            }
            if let Some(listing) = import.listing() {
                for (ticket, ..) in tags.values() {
                    self.cancel(*ticket);
                }
                let imported = Imported {
                    listing: listing.clone(),
                    target_at,
                    took: started.elapsed(),
                    articles,
                    bytes,
                };
                return Ok((imported, import.into_release()));
            }
            let (tag, result) = match rx.recv_timeout(STALL) {
                Ok(got) => got,
                Err(RecvTimeoutError::Timeout) => return Err(Error::TimedOut),
                Err(RecvTimeoutError::Disconnected) => return Err(Error::Stopped),
            };
            let Some((_, file, segment, encoded)) = tags.remove(&tag) else { continue };
            if result.is_ok() {
                articles += 1;
                bytes += encoded;
            }
            import.fetched(file, segment, result);
        }
    }
}
