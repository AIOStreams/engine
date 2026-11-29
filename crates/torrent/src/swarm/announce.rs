//! Trackers and DHT lookups: what this torrent tells them and the peers they give it.

use super::Torrent;
use crate::Time;
use crate::ctx::Ctx;
use crate::discovery::tracker::{AnnounceEvent, AnnounceReply, AnnounceRequest};
use crate::peer::Origin;
use std::net::SocketAddr;
use std::time::Duration;

const LOOKUP_EVERY: Duration = Duration::from_secs(300);
const MIN_ANNOUNCE: Duration = Duration::from_secs(120);
const MAX_ANNOUNCE: Duration = Duration::from_secs(1800);
const ANNOUNCE_RETRY: Duration = Duration::from_secs(60);
const NUMWANT: u32 = 200;
/// What we tell trackers is left before the size is known, so they don't treat us as a seed.
const UNKNOWN_LEFT: u64 = 1 << 34;

impl Torrent {
    /// From the pieces held, so a download resumed from disk still reaches 0.
    fn left(&self) -> u64 {
        match (&self.meta, &self.pieces) {
            (Some(meta), Some(pieces)) => {
                let held: u64 = pieces.have.ones().map(|p| meta.piece_size(p) as u64).sum();
                meta.length() - held
            }
            (Some(meta), None) => meta.length(),
            (None, _) => UNKNOWN_LEFT,
        }
    }

    pub(super) fn announce_completion(&mut self, now: Time) {
        if !self.has_all() {
            return;
        }
        for a in &mut self.announces {
            if a.started && !a.completed && !a.pending {
                a.next = now;
            }
        }
    }

    fn announce_request(&self, event: AnnounceEvent, left: u64, listen: Option<u16>) -> AnnounceRequest {
        AnnounceRequest {
            info_hash: self.hash,
            peer_id: self.peer_id,
            key: self.tracker_key,
            downloaded: self.stats.downloaded,
            uploaded: self.stats.uploaded,
            left,
            corrupt: self.stats.corrupt,
            redundant: self.stats.wasted - self.stats.corrupt,
            event,
            numwant: if event == AnnounceEvent::Stopped { 0 } else { NUMWANT },
            port: listen.unwrap_or(0),
        }
    }

    pub fn due_announces(&mut self, listen: Option<u16>, now: Time) -> Vec<(String, AnnounceRequest)> {
        let mut due = Vec::new();
        if self.parked {
            return due;
        }
        let left = self.left();
        for i in 0..self.announces.len() {
            let a = &self.announces[i];
            if a.pending || a.next > now {
                continue;
            }
            let event = match (a.started, left == 0 && !a.completed) {
                (false, _) => AnnounceEvent::Started,
                (true, true) => AnnounceEvent::Completed,
                (true, false) => AnnounceEvent::None,
            };
            due.push((a.url.clone(), self.announce_request(event, left, listen)));
            self.announces[i].pending = true;
            self.announces[i].last = now;
        }
        due
    }

    /// Tells the trackers that heard from us that we have left.
    pub fn stop_announces(&self, listen: Option<u16>) -> Vec<(String, AnnounceRequest)> {
        let left = self.left();
        let started = self.announces.iter().filter(|a| a.started);
        started
            .map(|a| (a.url.clone(), self.announce_request(AnnounceEvent::Stopped, left, listen)))
            .collect()
    }

    /// `left` is what the announce told the tracker.
    pub fn announced(&mut self, url: &str, left: u64, reply: Result<AnnounceReply, String>, ctx: &mut Ctx) {
        let Some(a) = self.announces.iter_mut().find(|a| a.url == url) else {
            return;
        };
        a.pending = false;
        if self.parked {
            return;
        }
        match reply {
            Ok(reply) => {
                a.started = true;
                a.completed |= left == 0;
                a.fails = 0;
                let interval = reply
                    .interval
                    .map_or(MAX_ANNOUNCE, |s| Duration::from_secs(s as u64));
                a.next = ctx.now + interval.clamp(MIN_ANNOUNCE, MAX_ANNOUNCE);
                log::debug!(
                    "{}: {url} gave {} peers ({:?} seeders, {:?} leechers)",
                    self.hash,
                    reply.peers.len(),
                    reply.seeders,
                    reply.leechers
                );
                self.add_peers(reply.peers, Origin::Tracker, ctx);
            }
            Err(why) => {
                a.fails += 1;
                a.next = ctx.now + ANNOUNCE_RETRY * (1 << a.fails.min(5));
                log::debug!("{}: {url} failed: {why}", self.hash);
            }
        }
    }

    pub fn wants_lookup(&self, now: Time) -> bool {
        !self.private && !self.parked && self.lookup.is_none() && now >= self.lookup_next
    }

    pub fn lookup_done(&mut self, now: Time) {
        self.lookup = None;
        self.lookup_next = now + LOOKUP_EVERY;
    }

    /// The network is back: every peer waiting out a retry is tried again now.
    pub fn network_back(&mut self, ctx: &mut Ctx) {
        self.book.wake_all();
        self.widen(ctx);
    }

    /// Dials up to the starting count, asks trackers again and repeats the DHT lookup.
    pub(super) fn widen(&mut self, ctx: &mut Ctx) {
        let now = ctx.now;
        for a in &mut self.announces {
            if !a.pending && now.since(a.last) >= MIN_ANNOUNCE {
                a.next = now;
            }
        }
        if self.lookup.is_none() {
            self.lookup_next = now;
        }
        log::debug!("{}: struggling, looking for more peers", self.hash);
        self.dial(ctx);
    }

    pub fn add_peers(
        &mut self,
        addrs: impl IntoIterator<Item = SocketAddr>,
        origin: Origin,
        ctx: &mut Ctx,
    ) {
        for addr in addrs {
            if (addr.is_ipv6() && !ctx.config.ipv6) || ctx.config.blocks(addr) {
                continue;
            }
            self.book.add(addr, origin, false);
        }
        self.dial(ctx);
    }
}
