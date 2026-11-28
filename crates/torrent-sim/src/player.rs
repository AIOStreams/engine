use std::time::Duration;
use torrent::{ReaderId, Time};

/// When a player starts and resumes, and how far it reads ahead.
#[derive(Debug, Clone, Copy)]
pub struct Buffering {
    /// Seconds buffered before playback starts.
    pub start: f64,
    /// Seconds buffered before playback resumes after running dry.
    pub resume: f64,
    /// Seconds it reads ahead of playback.
    pub ahead: f64,
    pub read_size: usize,
}

impl Buffering {
    /// A player that keeps little ahead, so any late byte shows as a stall.
    pub fn tight() -> Buffering {
        Buffering {
            start: 0.5,
            resume: 0.5,
            ahead: 2.0,
            read_size: 256 << 10,
        }
    }
}

impl Default for Buffering {
    fn default() -> Buffering {
        Buffering {
            start: 1.0,
            resume: 2.0,
            ahead: 20.0,
            read_size: 512 << 10,
        }
    }
}

/// Plays a file from its start at a fixed bitrate, reading ahead into a buffer.
pub struct Player {
    pub reader: ReaderId,
    rate: f64,
    total: u64,
    buffering: Buffering,
    /// Once playback reaches the first offset, it jumps to the second.
    seek: Option<(u64, u64)>,
    sought: Option<Time>,
    /// From the seek until playback went on.
    pub seek_wait: Option<Duration>,
    /// Bytes received, in order from the start.
    pub read: u64,
    /// Bytes played as of `at`.
    played: f64,
    at: Time,
    playing: bool,
    /// A read came back empty; a wake brings the next turn.
    pub pending: bool,
    pub eof: bool,
    pub started: Option<Time>,
    dry_since: Option<Time>,
    pub stalls: u32,
    pub stalled: Duration,
}

impl Player {
    pub fn new(
        reader: ReaderId,
        rate: f64,
        total: u64,
        buffering: Buffering,
        seek: Option<(u64, u64)>,
    ) -> Player {
        Player {
            reader,
            rate,
            total,
            buffering,
            seek,
            sought: None,
            seek_wait: None,
            read: 0,
            played: 0.0,
            at: Time::ZERO,
            playing: false,
            pending: false,
            eof: false,
            started: None,
            dry_since: None,
            stalls: 0,
            stalled: Duration::ZERO,
        }
    }

    /// Plays up to `now`, noting when the buffer ran dry.
    fn advance(&mut self, now: Time) {
        if self.playing {
            let played = self.played + now.since(self.at).as_secs_f64() * self.rate;
            if played >= self.read as f64 && self.read < self.total {
                let left = (self.read as f64 - self.played) / self.rate;
                self.dry_since = Some(self.at + Duration::from_secs_f64(left.max(0.0)));
                self.played = self.read as f64;
                self.playing = false;
            } else {
                self.played = played.min(self.total as f64);
            }
        }
        self.at = now;
        if let Some((at, to)) = self.seek
            && self.played >= at as f64
        {
            self.seek = None;
            self.played = to as f64;
            self.read = to;
            self.playing = false;
            self.pending = false;
            self.dry_since = None;
            self.sought = Some(now);
        }
    }

    pub fn finished(&mut self, now: Time) -> bool {
        self.advance(now);
        self.played >= self.total as f64
    }

    /// Where to read and how much, while it wants more now.
    pub fn next_read(&mut self, now: Time) -> Option<(u64, usize)> {
        self.advance(now);
        if self.pending || self.eof || self.read >= self.total {
            return None;
        }
        if self.read as f64 - self.played >= self.buffering.ahead * self.rate {
            return None;
        }
        let max = (self.total - self.read).min(self.buffering.read_size as u64);
        Some((self.read, max as usize))
    }

    pub fn got(&mut self, n: usize, now: Time) {
        self.read += n as u64;
        if self.playing {
            return;
        }
        let need = match self.started {
            Some(_) if self.sought.is_none() => self.buffering.resume,
            _ => self.buffering.start,
        };
        let left = self.total as f64 - self.played;
        if self.read as f64 - self.played >= (need * self.rate).min(left) {
            self.playing = true;
            self.at = now;
            if self.started.is_none() {
                self.started = Some(now);
            } else if let Some(since) = self.sought.take() {
                self.seek_wait = Some(now.since(since));
            } else if let Some(since) = self.dry_since.take() {
                self.stalls += 1;
                self.stalled += now.since(since);
            }
        }
    }

    /// Time spent dry, counting a stall still going on at `now`.
    pub fn stalled_by(&self, now: Time) -> Duration {
        self.stalled + self.dry_since.map_or(Duration::ZERO, |s| now.since(s))
    }

    /// When it next needs a turn without being woken: to read again, or to finish.
    pub fn turn_at(&self) -> Option<Time> {
        if !self.playing || self.played >= self.total as f64 {
            return None;
        }
        let mut target = self.total as f64;
        if let Some((at, _)) = self.seek {
            target = target.min(at as f64);
        }
        if self.read < self.total {
            target = target.min(self.read as f64);
            if !self.pending {
                let mark = self.read as f64 - self.buffering.ahead * self.rate;
                target = target.min(mark.max(self.played));
            }
        }
        let secs = (target - self.played).max(0.0) / self.rate;
        Some(self.at + Duration::from_secs_f64(secs) + Duration::from_micros(1))
    }
}
