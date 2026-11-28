use std::time::Duration;
use torrent::{ReaderId, Time};

const READ: usize = 1 << 20;

/// Reads a file from its start as fast as the core hands it out.
pub struct Download {
    pub reader: ReaderId,
    total: u64,
    pub read: u64,
    /// A read came back empty; a wake brings the next turn.
    pub pending: bool,
    pub eof: bool,
    pub first: Option<Time>,
    pub done: Option<Time>,
    /// Bytes received in each second of the run.
    seconds: Vec<u64>,
}

/// How a download went.
pub struct Speed {
    pub took: Duration,
    /// Per-second throughput between its first and last full second, bytes a second.
    pub p05: f64,
    pub min: f64,
    /// Seconds in which nothing arrived.
    pub dry: u32,
}

impl Download {
    pub fn new(reader: ReaderId, total: u64) -> Download {
        Download {
            reader,
            total,
            read: 0,
            pending: false,
            eof: false,
            first: None,
            done: None,
            seconds: Vec::new(),
        }
    }

    pub fn next_read(&self) -> Option<(u64, usize)> {
        if self.pending || self.eof || self.read >= self.total {
            return None;
        }
        Some((self.read, (self.total - self.read).min(READ as u64) as usize))
    }

    pub fn got(&mut self, n: usize, now: Time) {
        self.first.get_or_insert(now);
        let second = now.since(Time::ZERO).as_secs() as usize;
        if self.seconds.len() <= second {
            self.seconds.resize(second + 1, 0);
        }
        self.seconds[second] += n as u64;
        self.read += n as u64;
        if self.read >= self.total {
            self.done = Some(now);
        }
    }

    pub fn finished(&self) -> bool {
        self.read >= self.total || self.eof
    }

    pub fn speed(&self, now: Time) -> Speed {
        let first = self.first.map_or(0, |t| t.since(Time::ZERO).as_secs() as usize);
        let last = self.done.unwrap_or(now).since(Time::ZERO).as_secs() as usize;
        let mut full: Vec<u64> = (first + 1..last)
            .map(|s| self.seconds.get(s).copied().unwrap_or(0))
            .collect();
        let dry = full.iter().filter(|b| **b == 0).count() as u32;
        full.sort_unstable();
        let at = |p: f64| full.get(((full.len() as f64 * p) as usize).min(full.len().saturating_sub(1)));
        Speed {
            took: self.done.unwrap_or(now).since(Time::ZERO),
            p05: at(0.05).copied().unwrap_or(0) as f64,
            min: full.first().copied().unwrap_or(0) as f64,
            dry,
        }
    }
}
