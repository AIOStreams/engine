//! Censuses the reactor runs: an import's, from its start to past its end, and checks
//! of opened releases. Each reports as `Event::Census` when it ends.

use crate::reactor::{Audited, Command};
use crate::{Engine, Opened};
use std::sync::atomic::Ordering;
use std::sync::mpsc::sync_channel;
use std::thread;
use std::time::{Duration, Instant};
use usenet::census::Snapshot;
use usenet::fetch::Priority;

impl Engine {
    /// Checks an opened release's articles, all of them or a spot check of `samples`,
    /// judged for `targets`: each file's selector and the posted files it reads.
    pub fn census(&self, release: &Opened, targets: Vec<(String, Vec<u32>)>, samples: Option<u32>) -> u64 {
        let id = self.shared.tickets.fetch_add(1, Ordering::Relaxed);
        self.shared.send(Command::Census {
            id,
            of: Audited::Release(release.id()),
            width: self.census.shadow_width,
            samples,
            // A check may find no connection open, and Idle work never opens one.
            priority: Priority::Low,
            dead: None,
            targets,
            lifetime: self.census.lifetime,
            repairs: self.census.repairs,
        });
        id
    }

    /// Has an import's census read its NZB from `release`, opened from that import, and
    /// drop its own copy.
    pub fn census_reads(&self, id: u64, release: &Opened) {
        self.shared.send(Command::CensusReads { id, release: release.id() });
    }

    pub fn cancel_census(&self, id: u64) {
        self.shared.send(Command::CancelCensus(id));
    }

    /// A census's findings so far, and whether it is done; `None` once it has ended.
    pub fn census_snapshot(&self, id: u64) -> Option<(Snapshot, bool)> {
        let (reply, answer) = sync_channel(1);
        if !self.shared.send(Command::CensusSnapshot { id, reply }) {
            return None;
        }
        answer.recv_timeout(Duration::from_secs(10)).ok().flatten()
    }

    /// Waits up to `budget` for a census to finish; its findings then.
    pub(crate) fn census_after(&self, id: u64, budget: Duration) -> Option<Snapshot> {
        let until = Instant::now() + budget;
        loop {
            let (snapshot, done) = self.census_snapshot(id)?;
            if done || Instant::now() >= until {
                return Some(snapshot);
            }
            thread::sleep(Duration::from_millis(20));
        }
    }
}
