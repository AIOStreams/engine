//! One connection of a provider and the timers that watch it.

use super::Options;
use crate::Time;
use crate::nntp::Connection;
use std::collections::VecDeque;
use std::time::Duration;

/// An idle connection is checked this long after its last work, and closed at
/// `Options::idle_timeout`; the check doesn't count as work.
const KEEPALIVE_AFTER: Duration = Duration::from_secs(30);

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum State {
    /// Looking up, connecting, TLS, greeting and sign-in.
    Dialing,
    Ready,
}

#[derive(Debug, Clone, Copy)]
pub struct Sent {
    /// The flight it serves, or `None` for a keepalive.
    pub flight: Option<u64>,
    pub body: bool,
    pub idle: bool,
}

pub struct Link {
    pub provider: usize,
    pub slot: usize,
    pub conn: Connection,
    pub state: State,
    pub opened: Time,
    pub last_byte: Time,
    /// When the front command became the front.
    pub front_since: Time,
    /// A byte of the front command's reply has arrived.
    pub front_heard: bool,
    pub sent: VecDeque<Sent>,
    pub last_work: Time,
    pub keepalive_sent: bool,
    pub flush_queued: bool,
}

pub enum Expiry {
    DialTimeout,
    /// The front command got no byte for the stall time, or not all its bytes in time.
    Timeout,
    Keepalive,
    Idle,
}

impl Link {
    pub fn new(provider: usize, slot: usize, conn: Connection, now: Time) -> Link {
        Link {
            provider,
            slot,
            conn,
            state: State::Dialing,
            opened: now,
            last_byte: now,
            front_since: now,
            front_heard: false,
            sent: VecDeque::new(),
            last_work: now,
            keepalive_sent: false,
            flush_queued: false,
        }
    }

    /// Before a command goes out: on an idle connection, the reply's waits start now, not
    /// at its last byte.
    pub fn start(&mut self, now: Time) {
        if self.sent.is_empty() {
            self.front_since = now;
            self.front_heard = false;
            self.last_byte = now;
        }
    }

    pub fn deadline(&self, options: &Options) -> (Time, Expiry) {
        if self.state == State::Dialing {
            return (self.opened + options.dial_timeout, Expiry::DialTimeout);
        }
        if let Some(front) = self.sent.front() {
            let mut at = self.last_byte + options.stall_timeout;
            if front.body && !options.article_timeout.is_zero() {
                at = at.min(self.front_since + options.article_timeout);
            }
            return (at, Expiry::Timeout);
        }
        if !self.keepalive_sent {
            (self.last_work + KEEPALIVE_AFTER, Expiry::Keepalive)
        } else {
            (self.last_work + options.idle_timeout, Expiry::Idle)
        }
    }
}
