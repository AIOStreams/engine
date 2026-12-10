//! One provider account: its settings, the work queued for its connections, and what it
//! has shown of its health and speed.

use super::{FlightId, Priority};
use crate::Time;
use std::collections::VecDeque;
use std::net::SocketAddr;
use std::time::Duration;

/// Idle work may fill this share of the connections; the rest stays free for arrivals.
const IDLE_SHARE: f64 = 0.75;
/// A throttled connection ceiling rises by one this often.
const THROTTLE_STEP: Duration = Duration::from_secs(5);
const DIAL_BACKOFF: Duration = Duration::from_secs(1);
/// How long after closing connections early a full account is put down to the server
/// still counting them.
const REPLACE_GRACE: Duration = Duration::from_secs(10);
/// A provider that signed in before and then refused sign-in is retried after this,
/// growing five-fold up to five minutes.
const AUTH_RETRY: Duration = Duration::from_secs(60);
const AUTH_RETRY_CAP: Duration = Duration::from_secs(5 * 60);
const ADDRESS_TTL: Duration = Duration::from_secs(5 * 60);

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ProviderConfig {
    pub id: String,
    pub name: String,
    pub host: String,
    pub port: u16,
    pub tls: bool,
    pub tls_skip_verify: bool,
    pub user: Option<String>,
    pub pass: Option<String>,
    pub connections: usize,
    /// Lower goes first.
    pub priority: i32,
    /// Asked only after the primaries.
    pub backup: bool,
    /// Commands in flight per connection.
    pub pipeline: usize,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Auth {
    Fine,
    /// Never signed in: the credentials are wrong until the settings change.
    Refused,
    /// Signed in before; tried again after `until`.
    Cooling { until: Time, wait: Duration },
}

/// What closing connections early has shown of the server.
struct EarlyCloses {
    /// Closed and not replaced yet.
    pending: usize,
    /// Until when a full account is put down to those.
    grace_until: Time,
    /// A replacement signed in, so the rest may close at once.
    proven: bool,
    /// A replacement was turned away: none closes early again.
    refused: bool,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct Counters {
    pub articles: u64,
    pub bytes: u64,
    pub missing: u64,
    pub undecodable: u64,
    pub errors: u64,
    /// Articles that decoded to all zeros.
    pub zeroed: u64,
    /// Time with commands on the wire, however many at once.
    pub busy_ms: u64,
    /// Time articles took, from command to last byte.
    pub fetch_ms: u64,
    /// Time from a command reaching the front of its connection to its first byte.
    pub ttfb_ms: u64,
    pub ttfb_samples: u64,
}

pub struct Provider {
    pub config: ProviderConfig,
    /// Connections open or opening.
    pub conns: Vec<u64>,
    pub addrs: Vec<SocketAddr>,
    addrs_at: Time,
    /// A lookup in progress, and the connections waiting for it.
    pub resolving: Option<u64>,
    pub awaiting_address: Vec<u64>,
    queues: [VecDeque<(FlightId, Time)>; 3],
    low_odds: u32,
    low_credit: u32,
    /// The connection ceiling, lowered when the server says the account is full.
    pub allowed: usize,
    throttle_step_at: Option<Time>,
    tripped_until: Time,
    /// Failures in a row of each connection slot, so a few failed dials in a burst of
    /// many don't trip the provider. Only an answer ends a row: a provider can sign in
    /// and still not deliver.
    slots: Vec<u32>,
    auth: Auth,
    pub signed_in_at: Option<Time>,
    /// Rested after failures in a row; the next transfer says it works again.
    rested: bool,
    dial_after: Time,
    service_ms: f64,
    miss_rate: f64,
    /// Bytes per millisecond of one transfer.
    throughput: f64,
    /// Milliseconds a connection takes to open and sign in.
    dial_ms: f64,
    early: EarlyCloses,
    /// Commands on its connections, and how many of them are idle-class work.
    pub in_flight: usize,
    pub idle_in_flight: usize,
    busy_since: Time,
    pub counters: Counters,
    pub last_dial_error: Option<String>,
    pub dial_failed_at: Time,
}

impl Provider {
    pub fn new(config: ProviderConfig, streaming_priority: f64) -> Provider {
        let allowed = config.connections.max(1);
        Provider {
            slots: vec![0; allowed],
            config,
            conns: Vec::new(),
            addrs: Vec::new(),
            addrs_at: Time::ZERO,
            resolving: None,
            awaiting_address: Vec::new(),
            queues: Default::default(),
            low_odds: ((1.0 - streaming_priority.clamp(0.0, 1.0)) * 100.0).round() as u32,
            low_credit: 0,
            allowed,
            throttle_step_at: None,
            tripped_until: Time::ZERO,
            auth: Auth::Fine,
            signed_in_at: None,
            rested: false,
            dial_after: Time::ZERO,
            service_ms: 0.0,
            miss_rate: 0.0,
            throughput: 0.0,
            dial_ms: 0.0,
            early: EarlyCloses {
                pending: 0,
                grace_until: Time::ZERO,
                proven: false,
                refused: false,
            },
            in_flight: 0,
            idle_in_flight: 0,
            busy_since: Time::ZERO,
            counters: Counters::default(),
            last_dial_error: None,
            dial_failed_at: Time::ZERO,
        }
    }

    pub fn depth(&self) -> usize {
        self.config.pipeline.max(1)
    }

    /// A flight's command went out on one of its connections.
    pub fn started(&mut self, idle: bool, now: Time) {
        if self.in_flight == 0 {
            self.busy_since = now;
        }
        self.in_flight += 1;
        self.idle_in_flight += usize::from(idle);
    }

    /// A flight's command was answered, or its connection lost.
    pub fn finished(&mut self, idle: bool, now: Time) {
        self.in_flight -= 1;
        self.idle_in_flight -= usize::from(idle);
        if self.in_flight == 0 {
            self.counters.busy_ms += now.since(self.busy_since).as_millis() as u64;
        }
    }

    /// Its counters, counting the time busy up to `now`.
    pub fn counters_at(&self, now: Time) -> Counters {
        let mut counters = self.counters;
        if self.in_flight > 0 {
            counters.busy_ms += now.since(self.busy_since).as_millis() as u64;
        }
        counters
    }

    /// The account never signed in with these credentials.
    pub fn refused(&self) -> bool {
        matches!(self.auth, Auth::Refused)
    }

    pub fn addresses_fresh(&self, now: Time) -> bool {
        !self.addrs.is_empty() && now.since(self.addrs_at) < ADDRESS_TTL
    }

    pub fn set_addresses(&mut self, addrs: &[SocketAddr], now: Time) {
        self.addrs = addrs.to_vec();
        self.addrs_at = now;
    }

    pub fn queue(&mut self, flight: FlightId, priority: Priority, now: Time) {
        self.queues[priority as usize].push_back((flight, now));
    }

    /// Puts back work that was taken but couldn't be sent.
    pub fn queue_front(&mut self, flight: FlightId, priority: Priority, now: Time) {
        self.queues[priority as usize].push_front((flight, now));
    }

    /// Takes a flight out of the queues; false when it wasn't queued here.
    pub fn unqueue(&mut self, flight: FlightId) -> bool {
        for queue in &mut self.queues {
            if let Some(i) = queue.iter().position(|(f, _)| *f == flight) {
                queue.remove(i);
                return true;
            }
        }
        false
    }

    /// Empties the queues, for work to go elsewhere.
    pub fn drain(&mut self) -> Vec<FlightId> {
        self.queues
            .iter_mut()
            .flat_map(|q| q.drain(..).map(|(f, _)| f))
            .collect()
    }

    pub fn queued(&self) -> usize {
        self.queues.iter().map(VecDeque::len).sum()
    }

    /// High and Low work queued before `before`.
    pub fn waited_since(&self, before: Time) -> Vec<FlightId> {
        self.queues[..2]
            .iter()
            .flatten()
            .filter(|(_, at)| *at < before)
            .map(|(f, _)| *f)
            .collect()
    }

    /// The oldest queued High or Low work's time.
    pub fn oldest_queued(&self) -> Option<Time> {
        self.queues[..2].iter().filter_map(|q| q.front().map(|(_, at)| *at)).min()
    }

    /// Commands idle work may have on the connections now: its share, less the rest.
    fn idle_room(&self) -> usize {
        let share = ((self.allowed * self.depth()) as f64 * IDLE_SHARE).floor() as usize;
        let busy = self.in_flight - self.idle_in_flight + self.queues[0].len() + self.queues[1].len();
        share.saturating_sub(busy)
    }

    /// The next work for a free connection slot. When playback and other work both
    /// wait, the other work gets its share of turns so it isn't starved.
    pub fn next(&mut self) -> Option<(FlightId, Priority)> {
        let (high, low) = (!self.queues[0].is_empty(), !self.queues[1].is_empty());
        let class = if high && low && self.low_odds > 0 {
            self.low_credit += self.low_odds;
            if self.low_credit >= 100 {
                self.low_credit -= 100;
                Priority::Low
            } else {
                Priority::High
            }
        } else if high {
            Priority::High
        } else if low {
            Priority::Low
        } else if !self.queues[2].is_empty() && self.idle_in_flight < self.idle_room() {
            Priority::Idle
        } else {
            return None;
        };
        self.queues[class as usize].pop_front().map(|(f, _)| (f, class))
    }

    /// Connections to open for the work waiting and to replace those closed early,
    /// counting those already open or opening.
    pub fn dials_wanted(&self, now: Time) -> usize {
        if !self.can_dial(now) {
            return 0;
        }
        let idle = self.queues[2]
            .len()
            .min(self.idle_room().saturating_sub(self.idle_in_flight));
        let waiting = self.queues[0].len() + self.queues[1].len() + idle;
        let owed = if now < self.early.grace_until { self.early.pending } else { 0 };
        if waiting + owed == 0 {
            return 0;
        }
        if matches!(self.auth, Auth::Cooling { .. }) {
            // One connection tests whether sign-in works again.
            return 1usize.saturating_sub(self.conns.len());
        }
        let want = ((self.in_flight + waiting).div_ceil(self.depth()) + owed).min(self.allowed);
        want.saturating_sub(self.conns.len())
    }

    fn can_dial(&self, now: Time) -> bool {
        now >= self.dial_after && !self.auth_blocked(now)
    }

    /// Whether work must not wait for this provider now: sign-in refused, or cooling
    /// down after it was.
    pub fn auth_blocked(&self, now: Time) -> bool {
        match self.auth {
            Auth::Fine => false,
            Auth::Refused => true,
            Auth::Cooling { until, .. } => now < until,
        }
    }

    pub fn tripped(&self, now: Time) -> bool {
        self.auth_blocked(now) || now < self.tripped_until
    }

    pub fn throttled(&self) -> bool {
        self.allowed < self.config.connections.max(1)
    }

    /// Command slots free on the connections it may have.
    pub fn free_slots(&self, now: Time) -> usize {
        if self.tripped(now) {
            return 0;
        }
        (self.allowed * self.depth()).saturating_sub(self.in_flight)
    }

    /// A connection signed in `took` after it was opened.
    pub fn signed_in(&mut self, took: Duration, now: Time) {
        if self.auth != Auth::Fine {
            log::info!("{}: signed in again", self.config.name);
        }
        self.signed_in_at = Some(now);
        self.auth = Auth::Fine;
        self.last_dial_error = None;
        let ms = took.as_secs_f64() * 1000.0;
        self.dial_ms = if self.dial_ms == 0.0 { ms } else { self.dial_ms * 0.7 + ms * 0.3 };
        if self.early.pending > 0 {
            self.early.pending -= 1;
            self.early.proven = true;
        }
    }

    pub fn dial_ms(&self) -> Option<f64> {
        (self.dial_ms > 0.0).then_some(self.dial_ms)
    }

    /// Connections that may close early now: one until a replacement has signed in, then
    /// any, and none once a replacement was turned away.
    pub fn may_close(&self, now: Time) -> usize {
        if self.early.refused || (!self.early.proven && self.still_counts_closed(now)) {
            0
        } else if self.early.proven {
            usize::MAX
        } else {
            1
        }
    }

    pub fn closed_early(&mut self, now: Time) {
        self.early.pending += 1;
        self.early.grace_until = now + REPLACE_GRACE;
    }

    /// Whether a full account may be down to connections closed early a moment ago.
    pub fn still_counts_closed(&self, now: Time) -> bool {
        self.early.pending > 0 && now < self.early.grace_until
    }

    /// A replacement for a connection closed early was turned away: the server still
    /// counts the old one, which says nothing of the account's limit.
    pub fn slow_to_release(&mut self, now: Time) {
        if !self.early.refused {
            log::info!("{}: the server counts closed connections a while; keeping them open from now on", self.config.name);
        }
        self.early.refused = true;
        self.dial_after = now + DIAL_BACKOFF;
    }

    pub fn answered(&mut self, slot: usize) {
        self.slots[slot] = 0;
    }

    /// Sign-in was refused: wrong credentials if it never worked, else a cool-down.
    pub fn sign_in_refused(&mut self, why: &str, now: Time) {
        self.dial_failed(why, now);
        self.auth = match self.auth {
            _ if self.signed_in_at.is_none() => {
                if self.auth != Auth::Refused {
                    log::warn!("{}: sign-in refused, check the credentials: {why}", self.config.name);
                }
                Auth::Refused
            }
            Auth::Cooling { wait, .. } => {
                let wait = (wait * 5).min(AUTH_RETRY_CAP);
                Auth::Cooling { until: now + wait, wait }
            }
            _ => {
                log::warn!("{}: sign-in refused after working; retrying in a minute: {why}", self.config.name);
                Auth::Cooling { until: now + AUTH_RETRY, wait: AUTH_RETRY }
            }
        };
    }

    /// The server says the account has no more connections: hold the ceiling at what is
    /// open, then raise it a step at a time.
    pub fn limit_reached(&mut self, open: usize, now: Time) {
        if !self.throttled() {
            log::info!("{}: connection limit reached at {open}; holding there", self.config.name);
        }
        self.allowed = self.allowed.min(open.max(1));
        self.throttle_step_at.get_or_insert(now + THROTTLE_STEP);
        self.dial_after = now + DIAL_BACKOFF;
    }

    /// A dial or transfer on connection `slot` failed for a reason other than the
    /// article; true when that trips the provider.
    pub fn failed(&mut self, slot: usize, why: &str, threshold: u32, cooldown: Duration, now: Time) -> bool {
        self.counters.errors += 1;
        self.slots[slot] += 1;
        self.dial_after = self.dial_after.max(now + DIAL_BACKOFF);
        // A sign-in retry that failed some other way waits longer too.
        if let Auth::Cooling { wait, .. } = self.auth {
            let wait = (wait * 5).min(AUTH_RETRY_CAP);
            self.auth = Auth::Cooling { until: now + wait, wait };
        }
        let failures = self.slots[slot];
        if failures < threshold.max(1) {
            return false;
        }
        if now >= self.tripped_until {
            log::warn!("{}: a connection failed {failures} times in a row, resting {cooldown:?}: {why}", self.config.name);
            self.rested = true;
        }
        self.tripped_until = now + cooldown;
        true
    }

    pub fn free_slot(&self, taken: &[usize]) -> usize {
        (0..self.slots.len()).find(|s| !taken.contains(s)).unwrap_or(0)
    }

    pub fn dial_failed(&mut self, why: &str, now: Time) {
        self.last_dial_error = Some(why.to_string());
        self.dial_failed_at = now;
    }

    pub fn transfer_ok(&mut self, bytes: u64, took: Duration) {
        if self.rested {
            self.rested = false;
            log::info!("{}: working again", self.config.name);
        }
        let ms = took.as_secs_f64() * 1000.0;
        self.service_ms = if self.service_ms == 0.0 { ms } else { self.service_ms * 0.8 + ms * 0.2 };
        if bytes > 0 && ms > 0.0 {
            let rate = bytes as f64 / ms;
            self.throughput = if self.throughput == 0.0 { rate } else { self.throughput * 0.8 + rate * 0.2 };
        }
        self.miss_rate *= 0.8;
    }

    pub fn answered_missing(&mut self) {
        self.miss_rate = self.miss_rate * 0.8 + 0.2;
    }

    /// Raises a throttled connection ceiling a step when due.
    pub fn tick(&mut self, now: Time) {
        if let Some(at) = self.throttle_step_at
            && now >= at
        {
            self.allowed = (self.allowed + 1).min(self.config.connections.max(1));
            self.throttle_step_at = self.throttled().then_some(now + THROTTLE_STEP);
        }
    }

    /// When something changes without a reply: a throttle step, a sign-in retry, the
    /// breaker resetting, or a dial waiting out its backoff.
    pub fn next_timer(&self, now: Time) -> Option<Time> {
        let cooling = match self.auth {
            Auth::Cooling { until, .. } => Some(until),
            _ => None,
        };
        let dial = (self.queued() > 0).then_some(self.dial_after);
        let ahead = [cooling, Some(self.tripped_until), dial].into_iter().flatten().filter(|&at| at > now);
        ahead.chain(self.throttle_step_at).min()
    }

    /// Miss rate, bytes a millisecond, and milliseconds an article takes.
    pub fn measures(&self) -> (f64, f64, f64) {
        (self.miss_rate, self.throughput, self.service_ms)
    }
}
