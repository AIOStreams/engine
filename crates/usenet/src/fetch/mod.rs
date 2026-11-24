//! Fetching articles from providers, with no I/O of its own: connections per account,
//! work by priority, failover across providers, and articles kept in memory. The driver
//! carries out `Action`s and reports back through the socket calls.

mod affinity;
mod disk;
mod link;
mod misses;
mod order;
mod provider;
mod ram;

pub use disk::DiskKey;
pub use provider::{Counters, ProviderConfig};

use crate::Time;
use crate::article::{Article, DecodeError, Expected};
use crate::memory::Memory;
use crate::nntp::{self, Command, Connection, Event as Wire, Refusal, Reply};
use crate::nzb::ContentHash;
use affinity::{Affinity, Outcome};
use disk::Disk;
use link::{Expiry, Link, Sent, State};
use misses::Misses;
use provider::Provider;
use ram::Ram;
use rustls::client::UnbufferedClientConnection;
use rustls::pki_types::ServerName;
use std::collections::{HashMap, HashSet, VecDeque};
use std::fmt;
use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;

/// Memory set aside for an article whose NZB entry declares no size.
const UNDECLARED: usize = 1 << 20;
/// The message-id a keepalive asks about; any answer shows the connection works.
const KEEPALIVE_ID: &str = "keepalive@engine.invalid";
/// After this long with nothing asked for, articles in memory are dropped and the memory
/// goes back to the OS.
const IDLE_TRIM: Duration = Duration::from_secs(5 * 60);

#[derive(Debug, Clone)]
pub struct Options {
    /// Article downloads in flight across providers; 0 for no cap beyond the connections.
    pub max_downloads: usize,
    /// The share of contended turns playback gets over other work.
    pub streaming_priority: f64,
    /// An article must arrive this soon after its command reaches the front; zero for no limit.
    pub article_timeout: Duration,
    /// A connection with work may go this long without a byte.
    pub stall_timeout: Duration,
    pub dial_timeout: Duration,
    /// Idle connections close after this.
    pub idle_timeout: Duration,
    /// Failures in a row that rest a provider, and for how long.
    pub breaker_threshold: u32,
    pub breaker_cooldown: Duration,
    /// Playback and other work waits this long for a provider with no usable connection
    /// before moving on.
    pub queue_timeout: Duration,
    /// Bytes of articles kept on disk; zero for none.
    pub disk_cache: u64,
}

impl Default for Options {
    fn default() -> Options {
        Options {
            max_downloads: 0,
            streaming_priority: 0.8,
            article_timeout: Duration::from_secs(30),
            stall_timeout: Duration::from_secs(30),
            dial_timeout: Duration::from_secs(15),
            idle_timeout: Duration::from_secs(60),
            breaker_threshold: 5,
            breaker_cooldown: Duration::from_secs(30),
            queue_timeout: Duration::from_secs(20),
            disk_cache: 0,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum Priority {
    /// Playback.
    High = 0,
    /// Imports and other work someone waits for.
    Low = 1,
    /// Background checks: only on otherwise idle connections, never dialing for itself.
    Idle = 2,
}

#[derive(Debug, Clone)]
pub struct Request {
    pub id: String,
    pub part: u32,
    /// The NZB's declared size, which sizes the memory set aside.
    pub bytes: u32,
    pub priority: Priority,
    /// The release it belongs to, for its provider order.
    pub release: Option<ContentHash>,
    /// Only the first this many decoded bytes; the rest is checked and dropped.
    pub keep: Option<u32>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct FetchId(pub u64);

pub type FlightId = u64;

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum FetchError {
    /// A provider answered that it doesn't have it; `everywhere` when every provider
    /// was asked and answered.
    Missing { everywhere: bool },
    /// Every copy delivered failed its checks.
    Undecodable { error: DecodeError, everywhere: bool },
    /// No provider could be asked, or none answered.
    Unavailable { timed_out: bool, why: String },
}

impl FetchError {
    /// Whether no provider will give these bytes, as opposed to none being reachable now.
    pub fn is_definitive(&self) -> bool {
        matches!(
            self,
            FetchError::Missing { everywhere: true } | FetchError::Undecodable { everywhere: true, .. }
        )
    }
}

impl fmt::Display for FetchError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            FetchError::Missing { everywhere: true } => f.write_str("missing on every provider"),
            FetchError::Missing { everywhere: false } => f.write_str("missing on the providers that answered"),
            FetchError::Undecodable { error, .. } => write!(f, "undecodable: {error}"),
            FetchError::Unavailable { why, .. } => write!(f, "unavailable: {why}"),
        }
    }
}

/// Something only the driver can do; each names the call that reports back.
#[derive(Debug)]
pub enum Action {
    /// Look the host up, then call `resolved`.
    Resolve { id: u64, host: String, port: u16 },
    /// Open a TCP connection, then call `connected` or `closed`.
    Connect { conn: u64, addr: SocketAddr },
    /// Write `send_buf` until it is empty or the socket blocks.
    Flush(u64),
    /// Close the connection; no call follows.
    Close(u64),
    /// Read an article from the disk cache, checking it is the one asked for, then call
    /// `loaded`.
    Load { load: u64, key: DiskKey, id: String, part: u32 },
    /// Write an article to the disk cache; nothing reports back.
    Store { key: DiskKey, id: String, article: Arc<Article> },
    /// Delete these from the disk cache.
    Discard(Vec<DiskKey>),
}

#[derive(Debug)]
pub enum Event {
    Fetched { fetch: FetchId, result: Result<Arc<Article>, FetchError> },
    Probed { fetch: FetchId, result: Probed },
}

/// How a probe asks about an article: never shared, cached or remembered, as it is the
/// providers' answers it wants, not the article.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Ask {
    /// STAT on each provider in turn until one has it.
    Stat,
    /// BODY on each provider in turn until one has it.
    Body,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Probed {
    /// The provider that has it.
    Present(usize),
    /// Every provider asked answered that it hasn't.
    Missing,
    /// Not every provider answered, and none had it.
    Unanswered,
}

/// What a fetch asked for: the whole article, or its first bytes.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Shape {
    Whole,
    Head(u32),
}

impl Shape {
    fn covers(self, wanted: Shape) -> bool {
        match (self, wanted) {
            (Shape::Whole, _) => true,
            (Shape::Head(have), Shape::Head(want)) => have >= want,
            (Shape::Head(_), Shape::Whole) => false,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Place {
    Loading,
    Queued(usize),
    OnWire(u64),
}

/// One article's fetch, shared by every request for it, moving through the providers.
struct Flight {
    id: String,
    part: u32,
    bytes: u32,
    shape: Shape,
    priority: Priority,
    release: Option<ContentHash>,
    candidates: Vec<usize>,
    next: usize,
    /// The current candidate already had its second try after a dropped connection.
    retried: bool,
    place: Place,
    sent_at: Time,
    waiters: Vec<FetchId>,
    missing: bool,
    undecodable: Option<DecodeError>,
    /// Providers that couldn't be asked or didn't answer, and the last reason.
    unanswered: Vec<usize>,
    why: Option<String>,
    timed_out: bool,
    ask: Option<Ask>,
}

impl Flight {
    fn unanswered(&mut self, provider: usize, why: String) {
        if !self.unanswered.contains(&provider) {
            self.unanswered.push(provider);
        }
        self.why = Some(why);
    }

    fn answered(&mut self, provider: usize) {
        self.unanswered.retain(|p| *p != provider);
    }
}

pub struct Session {
    options: Options,
    providers: Vec<Provider>,
    links: HashMap<u64, Link>,
    flights: HashMap<FlightId, Flight>,
    /// Flights by message-id, for requests to share them.
    by_id: HashMap<String, Vec<FlightId>>,
    waiting: HashMap<FetchId, FlightId>,
    /// Flights whose requests all left while on the wire; their articles are dropped.
    abandoned: HashSet<FlightId>,
    resolving: HashMap<u64, usize>,
    ram: Ram,
    disk: Disk,
    misses: Misses,
    affinity: Affinity,
    memory: Memory,
    /// Article downloads on the wire, for `Options::max_downloads`.
    downloads: usize,
    max_downloads: usize,
    /// Providers with work to hand out or connections to open.
    dirty: Vec<bool>,
    /// Work waits for memory or download slots to come back.
    blocked: bool,
    actions: VecDeque<Action>,
    events: VecDeque<Event>,
    next_id: u64,
    now: Time,
    last_asked: Time,
    trimmed: bool,
}

impl Session {
    pub fn new(providers: Vec<ProviderConfig>, options: Options, memory: Memory, now: Time) -> Session {
        let max_downloads = match options.max_downloads {
            0 => usize::MAX,
            n => n,
        };
        let providers: Vec<Provider> = providers
            .into_iter()
            .map(|c| Provider::new(c, options.streaming_priority))
            .collect();
        Session {
            dirty: vec![false; providers.len()],
            disk: Disk::new(options.disk_cache),
            options,
            providers,
            links: HashMap::new(),
            flights: HashMap::new(),
            by_id: HashMap::new(),
            waiting: HashMap::new(),
            abandoned: HashSet::new(),
            resolving: HashMap::new(),
            ram: Ram::default(),
            misses: Misses::default(),
            affinity: Affinity::default(),
            memory,
            downloads: 0,
            max_downloads,
            blocked: false,
            actions: VecDeque::new(),
            events: VecDeque::new(),
            next_id: 0,
            now,
            last_asked: now,
            trimmed: true,
        }
    }

    fn id(&mut self) -> u64 {
        self.next_id += 1;
        self.next_id
    }

    /// Starts fetching an article; the result comes as `Event::Fetched`.
    pub fn fetch(&mut self, request: Request, now: Time) -> FetchId {
        self.now = now;
        self.last_asked = now;
        self.trimmed = false;
        let fetch = FetchId(self.id());
        let shape = request.keep.map_or(Shape::Whole, Shape::Head);
        if let Some(article) = self.ram.get(&request.id) {
            self.events.push_back(Event::Fetched { fetch, result: Ok(article) });
            return fetch;
        }
        if let Some(error) = self.misses.get(&request.id, now) {
            self.events.push_back(Event::Fetched { fetch, result: Err(error) });
            return fetch;
        }
        let shared = self.by_id.get(&request.id).and_then(|flights| {
            flights.iter().copied().find(|f| self.flights[f].shape.covers(shape))
        });
        if let Some(flight) = shared {
            self.join(flight, fetch, request.priority);
            return fetch;
        }
        let flight_id = self.id();
        let candidates = order::candidates(&self.providers, &self.affinity, request.release, now);
        let key = DiskKey::of(&request.id);
        let on_disk = self.disk.has(key);
        self.by_id.entry(request.id.clone()).or_default().push(flight_id);
        self.flights.insert(
            flight_id,
            Flight {
                id: request.id.clone(),
                part: request.part,
                bytes: request.bytes,
                // An article on disk is read whole.
                shape: if on_disk { Shape::Whole } else { shape },
                priority: request.priority,
                release: request.release,
                candidates,
                next: 0,
                retried: false,
                place: Place::Queued(usize::MAX),
                sent_at: now,
                waiters: vec![fetch],
                missing: false,
                undecodable: None,
                unanswered: Vec::new(),
                why: None,
                timed_out: false,
                ask: None,
            },
        );
        self.waiting.insert(fetch, flight_id);
        if on_disk {
            self.flights.get_mut(&flight_id).expect("new flight").place = Place::Loading;
            self.actions.push_back(Action::Load {
                load: flight_id,
                key,
                id: request.id,
                part: request.part,
            });
        } else {
            self.attempt(flight_id);
        }
        fetch
    }

    /// Asks `providers`, by index, about an article; the answer comes as `Event::Probed`.
    pub fn probe(&mut self, id: String, part: u32, ask: Ask, providers: Vec<usize>, priority: Priority, now: Time) -> FetchId {
        self.now = now;
        let fetch = FetchId(self.id());
        let flight_id = self.id();
        let candidates: Vec<usize> = providers.into_iter().filter(|&p| p < self.providers.len()).collect();
        self.flights.insert(
            flight_id,
            Flight {
                id,
                part,
                bytes: 0,
                shape: Shape::Head(1),
                priority,
                release: None,
                candidates,
                next: 0,
                retried: false,
                place: Place::Queued(usize::MAX),
                sent_at: now,
                waiters: vec![fetch],
                missing: false,
                undecodable: None,
                unanswered: Vec::new(),
                why: None,
                timed_out: false,
                ask: Some(ask),
            },
        );
        self.waiting.insert(fetch, flight_id);
        self.attempt(flight_id);
        fetch
    }

    fn settle_probe(&mut self, flight_id: FlightId, result: Probed) {
        let Some(flight) = self.forget(flight_id) else {
            return;
        };
        for fetch in flight.waiters {
            self.waiting.remove(&fetch);
            self.events.push_back(Event::Probed { fetch, result });
        }
    }

    /// A disk cache read finished: `None` when the article wasn't there or failed its
    /// checks, and it is fetched from a provider instead.
    pub fn loaded(&mut self, load: u64, article: Option<Article>, now: Time) {
        self.now = now;
        let Some(flight) = self.flights.get(&load) else {
            return;
        };
        let key = DiskKey::of(&flight.id);
        match article {
            Some(article) => {
                self.disk.touch(key);
                self.deliver(load, article, false);
            }
            None => {
                self.disk.remove(key);
                self.attempt(load);
            }
        }
    }

    /// What the disk cache held at startup, least recently used first.
    pub fn restore_disk(&mut self, entries: Vec<(DiskKey, u64)>) {
        let over = self.disk.restore(entries);
        if !over.is_empty() {
            self.actions.push_back(Action::Discard(over));
        }
    }

    fn join(&mut self, flight_id: FlightId, fetch: FetchId, priority: Priority) {
        self.waiting.insert(fetch, flight_id);
        self.abandoned.remove(&flight_id);
        let flight = self.flights.get_mut(&flight_id).expect("listed flight");
        flight.waiters.push(fetch);
        if priority < flight.priority {
            flight.priority = priority;
            // Playback joining background work moves it up its queue.
            if let Place::Queued(p) = flight.place
                && self.providers[p].unqueue(flight_id)
            {
                self.providers[p].queue(flight_id, priority, self.now);
            }
        }
    }

    /// Stops waiting for a fetch; no event follows. The article still arrives if
    /// another request shares it or it is already on the wire.
    pub fn cancel(&mut self, fetch: FetchId) {
        let Some(flight_id) = self.waiting.remove(&fetch) else {
            self.events.retain(|e| !matches!(e, Event::Fetched { fetch: f, .. } if *f == fetch));
            return;
        };
        let flight = self.flights.get_mut(&flight_id).expect("waited flight");
        flight.waiters.retain(|w| *w != fetch);
        if !flight.waiters.is_empty() {
            return;
        }
        match flight.place {
            Place::Loading => {
                self.forget(flight_id);
            }
            Place::Queued(p) => {
                if p < self.providers.len() {
                    self.providers[p].unqueue(flight_id);
                }
                self.forget(flight_id);
            }
            // The reply is read whatever happens; its article isn't kept.
            Place::OnWire(_) => {
                self.abandoned.insert(flight_id);
            }
        }
    }

    fn forget(&mut self, flight_id: FlightId) -> Option<Flight> {
        let flight = self.flights.remove(&flight_id)?;
        self.abandoned.remove(&flight_id);
        if let Some(list) = self.by_id.get_mut(&flight.id) {
            list.retain(|f| *f != flight_id);
            if list.is_empty() {
                self.by_id.remove(&flight.id);
            }
        }
        Some(flight)
    }

    /// Queues the flight on its next candidate, or settles it when none is left.
    fn attempt(&mut self, flight_id: FlightId) {
        let now = self.now;
        loop {
            let flight = self.flights.get_mut(&flight_id).expect("attempted flight");
            let Some(&p) = flight.candidates.get(flight.next) else {
                self.give_up(flight_id);
                return;
            };
            let provider = &self.providers[p];
            if provider.auth_blocked(now) {
                flight.unanswered(p, format!("{}: sign-in refused", provider.config.id));
                flight.next += 1;
                flight.retried = false;
                continue;
            }
            flight.place = Place::Queued(p);
            self.providers[p].queue(flight_id, flight.priority, now);
            self.dirty[p] = true;
            return;
        }
    }

    /// Moves a flight on after its provider couldn't deliver: a dropped or timed-out
    /// connection gets the same provider once more, anything else the next one.
    fn fail_over(&mut self, flight_id: FlightId, transient: bool) {
        if self.abandoned.contains(&flight_id) {
            self.forget(flight_id);
            return;
        }
        let Some(flight) = self.flights.get_mut(&flight_id) else {
            return;
        };
        if transient && !flight.retried {
            flight.retried = true;
        } else {
            flight.next += 1;
            flight.retried = false;
        }
        self.attempt(flight_id);
    }

    /// Settles a flight every candidate failed.
    fn give_up(&mut self, flight_id: FlightId) {
        if let Some(flight) = self.flights.get(&flight_id)
            && flight.ask.is_some()
        {
            let result = match flight.missing && flight.unanswered.is_empty() {
                true => Probed::Missing,
                false => Probed::Unanswered,
            };
            self.settle_probe(flight_id, result);
            return;
        }
        let Some(flight) = self.forget(flight_id) else {
            return;
        };
        let everywhere = flight.unanswered.is_empty();
        let error = match (flight.missing, flight.undecodable) {
            (_, Some(error)) => FetchError::Undecodable { error, everywhere },
            (true, None) => FetchError::Missing { everywhere },
            (false, None) => FetchError::Unavailable {
                timed_out: flight.timed_out,
                why: flight.why.unwrap_or_else(|| "no provider configured".into()),
            },
        };
        self.misses.record(&flight.id, &error, self.now);
        for fetch in flight.waiters {
            self.waiting.remove(&fetch);
            self.events.push_back(Event::Fetched { fetch, result: Err(error.clone()) });
        }
    }

    /// Hands the article to every request for it, keeping it in memory, and on disk when
    /// it came from a provider.
    fn deliver(&mut self, flight_id: FlightId, article: Article, store: bool) {
        let Some(flight) = self.forget(flight_id) else {
            return;
        };
        let article = Arc::new(article);
        if article.is_whole() {
            self.ram.insert(&flight.id, article.clone());
            if store && self.disk.enabled() {
                let key = DiskKey::of(&flight.id);
                let evicted = self.disk.add(key, article.data.len() as u64);
                self.actions.push_back(Action::Store {
                    key,
                    id: flight.id.clone(),
                    article: article.clone(),
                });
                if !evicted.is_empty() {
                    self.actions.push_back(Action::Discard(evicted));
                }
            }
        }
        for fetch in flight.waiters {
            self.waiting.remove(&fetch);
            self.events.push_back(Event::Fetched { fetch, result: Ok(article.clone()) });
        }
    }

    pub fn poll_event(&mut self) -> Option<Event> {
        self.events.pop_front()
    }

    /// The next action. The driver calls this every time round, and when memory comes back
    /// (`Memory::on_release`), so work waiting for it moves.
    pub fn poll_action(&mut self) -> Option<Action> {
        if std::mem::take(&mut self.blocked) {
            self.dirty.iter_mut().for_each(|d| *d = true);
        }
        if self.actions.is_empty() {
            for p in 0..self.providers.len() {
                if std::mem::take(&mut self.dirty[p]) {
                    self.dispatch(p);
                }
            }
        }
        self.actions.pop_front()
    }

    /// Hands queued work to the provider's ready connections, and opens more when the
    /// work needs them.
    fn dispatch(&mut self, p: usize) {
        let now = self.now;
        let depth = self.providers[p].depth();
        let conns = self.providers[p].conns.clone();
        'links: for conn in conns {
            loop {
                let link = &self.links[&conn];
                if link.state != State::Ready || link.sent.len() >= depth {
                    break;
                }
                let Some((flight_id, class)) = self.providers[p].next() else {
                    break 'links;
                };
                if !self.send(p, conn, flight_id, class) {
                    self.providers[p].queue_front(flight_id, class, now);
                    self.blocked = true;
                    break 'links;
                }
            }
        }
        for _ in 0..self.providers[p].dials_wanted(now) {
            self.dial(p);
        }
    }

    /// Puts a flight's command on a connection; false when memory or the download cap
    /// says wait.
    fn send(&mut self, p: usize, conn: u64, flight_id: FlightId, class: Priority) -> bool {
        let flight = &self.flights[&flight_id];
        if flight.ask == Some(Ask::Stat) {
            let command = Command::Stat {
                tag: flight_id,
                id: flight.id.clone(),
            };
            let link = self.links.get_mut(&conn).expect("ready link");
            if link.sent.is_empty() {
                link.front_since = self.now;
            }
            let idle = class == Priority::Idle;
            link.conn.send(command);
            link.sent.push_back(Sent { flight: Some(flight_id), body: false, idle });
            link.keepalive_sent = false;
            let provider = &mut self.providers[p];
            provider.in_flight += 1;
            provider.idle_in_flight += usize::from(idle);
            let flight = self.flights.get_mut(&flight_id).expect("sent flight");
            flight.place = Place::OnWire(conn);
            flight.sent_at = self.now;
            self.flush(conn);
            return true;
        }
        if self.downloads >= self.max_downloads {
            return false;
        }
        let size = match flight.shape {
            Shape::Whole if flight.bytes > 0 => flight.bytes as usize,
            Shape::Whole => UNDECLARED,
            Shape::Head(keep) => keep as usize,
        };
        let out = loop {
            if let Some(out) = self.memory.try_take(size) {
                break out;
            }
            if !self.ram.evict_one() {
                return false;
            }
        };
        let keep = match flight.shape {
            Shape::Whole => usize::MAX,
            Shape::Head(keep) => keep as usize,
        };
        let command = Command::Body {
            tag: flight_id,
            id: flight.id.clone(),
            out,
            keep,
            expected: Expected { part: flight.part },
        };
        let idle = class == Priority::Idle;
        let link = self.links.get_mut(&conn).expect("ready link");
        if link.sent.is_empty() {
            link.front_since = self.now;
        }
        link.conn.send(command);
        link.sent.push_back(Sent { flight: Some(flight_id), body: true, idle });
        link.keepalive_sent = false;
        let provider = &mut self.providers[p];
        provider.in_flight += 1;
        provider.idle_in_flight += usize::from(idle);
        self.downloads += 1;
        let flight = self.flights.get_mut(&flight_id).expect("sent flight");
        flight.place = Place::OnWire(conn);
        flight.sent_at = self.now;
        self.flush(conn);
        true
    }

    fn flush(&mut self, conn: u64) {
        if let Some(link) = self.links.get_mut(&conn)
            && link.conn.wants_send()
            && !link.flush_queued
        {
            link.flush_queued = true;
            self.actions.push_back(Action::Flush(conn));
        }
    }

    fn dial(&mut self, p: usize) {
        let now = self.now;
        let config = &self.providers[p].config;
        let credentials = config.user.clone().map(|u| (u, config.pass.clone().unwrap_or_default()));
        let tls = match config.tls.then(|| tls_client(config)) {
            None => None,
            Some(Ok(client)) => Some(client),
            Some(Err(why)) => {
                let provider = &mut self.providers[p];
                provider.dial_failed(&why);
                provider.failed(&why, self.options.breaker_threshold, self.options.breaker_cooldown, now);
                return;
            }
        };
        let conn = self.id();
        self.links.insert(conn, Link::new(p, Connection::new(tls, credentials), now));
        let provider = &mut self.providers[p];
        provider.conns.push(conn);
        if provider.addresses_fresh(now) {
            let addr = provider.addrs[provider.conns.len() % provider.addrs.len()];
            self.actions.push_back(Action::Connect { conn, addr });
            return;
        }
        provider.awaiting_address.push(conn);
        if provider.resolving.is_none() {
            let id = self.next_id + 1;
            self.next_id = id;
            let provider = &mut self.providers[p];
            provider.resolving = Some(id);
            self.resolving.insert(id, p);
            let (host, port) = (provider.config.host.clone(), provider.config.port);
            self.actions.push_back(Action::Resolve { id, host, port });
        }
    }

    pub fn resolved(&mut self, id: u64, addrs: &[SocketAddr], now: Time) {
        self.now = now;
        let Some(p) = self.resolving.remove(&id) else {
            return;
        };
        let provider = &mut self.providers[p];
        provider.resolving = None;
        let waiting = std::mem::take(&mut provider.awaiting_address);
        if addrs.is_empty() {
            for conn in waiting {
                self.drop_link(conn, Some("host not found".into()), false);
            }
            return;
        }
        provider.set_addresses(addrs, now);
        for (i, conn) in waiting.into_iter().enumerate() {
            let addr = addrs[i % addrs.len()];
            self.actions.push_back(Action::Connect { conn, addr });
        }
    }

    pub fn connected(&mut self, conn: u64, now: Time) {
        self.now = now;
        let Some(link) = self.links.get_mut(&conn) else {
            return;
        };
        link.last_byte = now;
        link.conn.connected();
        self.after_io(conn);
    }

    /// The connection closed, or never opened.
    pub fn closed(&mut self, conn: u64, now: Time) {
        self.now = now;
        let why = match self.links.get(&conn).map(|l| l.state) {
            Some(State::Dialing) => "could not connect",
            Some(State::Ready) => "connection closed",
            None => return,
        };
        self.drop_link(conn, Some(why.into()), false);
    }

    pub fn receive_buf(&mut self, conn: u64) -> Option<&mut [u8]> {
        self.links.get_mut(&conn).map(|l| l.conn.receive_buf())
    }

    pub fn received(&mut self, conn: u64, n: usize, now: Time) {
        self.now = now;
        let Some(link) = self.links.get_mut(&conn) else {
            return;
        };
        link.last_byte = now;
        link.conn.received(n);
        self.after_io(conn);
    }

    pub fn send_buf(&self, conn: u64) -> &[u8] {
        self.links.get(&conn).map_or(&[], |l| l.conn.send_buf())
    }

    pub fn sent(&mut self, conn: u64, n: usize) {
        if let Some(link) = self.links.get_mut(&conn) {
            link.conn.sent(n);
            if !link.conn.wants_send() {
                link.flush_queued = false;
            }
        }
    }

    /// Handles what a connection reported, and flushes what it has to send.
    fn after_io(&mut self, conn: u64) {
        while let Some(event) = self.links.get_mut(&conn).and_then(|l| l.conn.poll_event()) {
            let p = self.links[&conn].provider;
            match event {
                Wire::Ready => {
                    let link = self.links.get_mut(&conn).expect("ready link");
                    link.state = State::Ready;
                    link.last_work = self.now;
                    self.providers[p].signed_in();
                    self.dirty[p] = true;
                }
                Wire::Refused(refusal) => {
                    self.refused(conn, p, refusal);
                    return;
                }
                Wire::Reply { tag, reply } => self.on_reply(conn, p, tag, reply),
                Wire::Broken(why) => {
                    self.drop_link(conn, Some(why), false);
                    return;
                }
            }
        }
        self.flush(conn);
    }

    fn refused(&mut self, conn: u64, p: usize, refusal: Refusal) {
        let now = self.now;
        let open = self.providers[p].conns.len() - 1;
        let why = refusal.to_string();
        self.providers[p].dial_failed(&why);
        match refusal {
            Refusal::Limit(_) => self.providers[p].limit_reached(open, now),
            Refusal::Credentials(_) => self.providers[p].sign_in_refused(&why, now),
            Refusal::Other(_) => {
                let options = &self.options;
                self.providers[p].failed(&why, options.breaker_threshold, options.breaker_cooldown, now);
            }
        }
        self.drop_link(conn, None, true);
        // Work can't wait on a provider that won't sign in.
        if self.providers[p].auth_blocked(now) {
            for flight in self.providers[p].drain() {
                if let Some(f) = self.flights.get_mut(&flight) {
                    f.unanswered(p, why.clone());
                }
                self.fail_over(flight, false);
            }
        }
    }

    fn on_reply(&mut self, conn: u64, p: usize, tag: u64, reply: Reply) {
        let now = self.now;
        let link = self.links.get_mut(&conn).expect("replying link");
        let Some(sent) = link.sent.pop_front() else {
            return;
        };
        debug_assert_eq!(sent.flight.unwrap_or(tag), tag);
        link.front_since = now;
        if sent.flight.is_some() {
            link.last_work = now;
        }
        let provider = &mut self.providers[p];
        if sent.flight.is_some() {
            provider.in_flight -= 1;
            provider.idle_in_flight -= usize::from(sent.idle);
        }
        if sent.body {
            self.downloads -= 1;
        }
        self.dirty[p] = true;
        let Some(flight_id) = sent.flight else {
            return;
        };
        let (release, took, ask) = match self.flights.get(&flight_id) {
            Some(f) => (f.release, now.since(f.sent_at), f.ask),
            None => (None, Duration::ZERO, None),
        };
        let abandoned = self.abandoned.contains(&flight_id);
        if ask.is_some() {
            self.probe_reply(p, flight_id, reply);
            return;
        }
        match reply {
            Reply::Article(Ok(article)) => {
                let provider = &mut self.providers[p];
                provider.transfer_ok(article.size, took);
                provider.counters.articles += 1;
                provider.counters.bytes += article.size;
                provider.counters.zeroed += u64::from(article.is_zeroed());
                if let Some(release) = release {
                    self.affinity.record(release, p, Outcome::Served, now);
                }
                if abandoned {
                    self.forget(flight_id);
                } else {
                    self.deliver(flight_id, article, true);
                }
            }
            Reply::Article(Err(error)) => {
                log::debug!("{}: article {tag} undecodable: {error}", self.providers[p].config.id);
                self.providers[p].counters.undecodable += 1;
                if let Some(release) = release {
                    self.affinity.record(release, p, Outcome::Missed, now);
                }
                if let Some(f) = self.flights.get_mut(&flight_id) {
                    f.undecodable.get_or_insert(error);
                    f.answered(p);
                }
                self.fail_over(flight_id, false);
            }
            Reply::Missing => {
                let provider = &mut self.providers[p];
                provider.answered_missing();
                provider.counters.missing += 1;
                if let Some(release) = release {
                    self.affinity.record(release, p, Outcome::Missed, now);
                }
                if let Some(f) = self.flights.get_mut(&flight_id) {
                    f.missing = true;
                    f.answered(p);
                }
                self.fail_over(flight_id, false);
            }
            Reply::Present | Reply::Status(..) => {
                let why = match reply {
                    Reply::Status(code, line) => {
                        let refusal = Refusal::classify(code, &line, false);
                        if let Refusal::Limit(_) = refusal {
                            let open = self.providers[p].conns.len();
                            self.providers[p].limit_reached(open, now);
                        } else {
                            let options = &self.options;
                            self.providers[p].failed(&line, options.breaker_threshold, options.breaker_cooldown, now);
                        }
                        format!("{}: {line}", self.providers[p].config.id)
                    }
                    _ => format!("{}: unexpected reply", self.providers[p].config.id),
                };
                if let Some(f) = self.flights.get_mut(&flight_id) {
                    f.unanswered(p, why);
                }
                self.fail_over(flight_id, false);
            }
        }
    }

    /// A probe's answer from provider `p`: settled when it has the article, else on to the
    /// next provider.
    fn probe_reply(&mut self, p: usize, flight_id: FlightId, reply: Reply) {
        if self.abandoned.contains(&flight_id) {
            self.forget(flight_id);
            return;
        }
        match reply {
            // An article that fails its checks is still there.
            Reply::Present | Reply::Article(_) => self.settle_probe(flight_id, Probed::Present(p)),
            Reply::Missing => {
                if let Some(f) = self.flights.get_mut(&flight_id) {
                    f.missing = true;
                    f.answered(p);
                }
                self.fail_over(flight_id, false);
            }
            Reply::Status(_, line) => {
                let why = format!("{}: {line}", self.providers[p].config.id);
                if let Some(f) = self.flights.get_mut(&flight_id) {
                    f.unanswered(p, why);
                }
                self.fail_over(flight_id, false);
            }
        }
    }

    /// The providers' ids, by the index probes name them with.
    pub fn provider_ids(&self) -> Vec<String> {
        self.providers.iter().map(|p| p.config.id.clone()).collect()
    }

    /// Closes a connection and moves its work on. `why` counts as the provider failing;
    /// `quiet` closes without that, as for a refusal already counted.
    fn drop_link(&mut self, conn: u64, why: Option<String>, quiet: bool) {
        let Some(link) = self.links.remove(&conn) else {
            return;
        };
        self.actions.push_back(Action::Close(conn));
        let now = self.now;
        let p = link.provider;
        let provider = &mut self.providers[p];
        provider.conns.retain(|c| *c != conn);
        provider.awaiting_address.retain(|c| *c != conn);
        if let Some(why) = &why
            && !quiet
        {
            if link.state == State::Dialing {
                provider.dial_failed(why);
            }
            let options = &self.options;
            if provider.failed(why, options.breaker_threshold, options.breaker_cooldown, now) {
                // Tripped: queued work goes elsewhere.
                for flight in self.providers[p].drain() {
                    if let Some(f) = self.flights.get_mut(&flight) {
                        f.unanswered(p, why.clone());
                    }
                    self.fail_over(flight, false);
                }
            }
        }
        self.dirty[p] = true;
        let why = why.unwrap_or_else(|| "connection closed".into());
        // The work wasn't the article's fault: the same provider gets it again, unless
        // the provider is resting.
        let again = !self.providers[p].tripped(now);
        for sent in link.sent {
            let provider = &mut self.providers[p];
            if sent.flight.is_some() {
                provider.in_flight -= 1;
                provider.idle_in_flight -= usize::from(sent.idle);
            }
            if sent.body {
                self.downloads -= 1;
            }
            let Some(flight_id) = sent.flight else {
                continue;
            };
            if let Some(f) = self.flights.get_mut(&flight_id) {
                f.unanswered(p, format!("{}: {why}", self.providers[p].config.id));
            }
            self.fail_over(flight_id, again);
        }
    }

    pub fn deadline(&self) -> Time {
        let mut next = Time::NEVER;
        for link in self.links.values() {
            next = next.min(link.deadline(&self.options).0);
        }
        for provider in &self.providers {
            next = next.min(provider.next_timer(self.now));
            if let Some(oldest) = provider.oldest_queued()
                && !self.has_ready(provider)
            {
                next = next.min(oldest + self.options.queue_timeout);
            }
        }
        if !self.trimmed {
            next = next.min(self.last_asked + IDLE_TRIM);
        }
        next
    }

    fn has_ready(&self, provider: &Provider) -> bool {
        provider.conns.iter().any(|c| self.links[c].state == State::Ready)
    }

    pub fn tick(&mut self, now: Time) {
        self.now = now;
        for provider in &mut self.providers {
            provider.tick(now);
        }
        if !self.trimmed && now >= self.last_asked + IDLE_TRIM {
            self.trimmed = true;
            self.ram.clear();
            self.memory.trim();
        }
        let expired: Vec<(u64, Expiry)> = self
            .links
            .iter()
            .filter_map(|(&c, l)| {
                let (at, why) = l.deadline(&self.options);
                (at <= now).then_some((c, why))
            })
            .collect();
        for (conn, expiry) in expired {
            match expiry {
                Expiry::DialTimeout => self.drop_link(conn, Some("timed out connecting".into()), false),
                Expiry::Timeout => self.timed_out(conn),
                Expiry::Keepalive => {
                    let tag = self.id();
                    let link = self.links.get_mut(&conn).expect("expired link");
                    link.keepalive_sent = true;
                    link.front_since = now;
                    link.conn.send(Command::Stat { tag, id: KEEPALIVE_ID.into() });
                    link.sent.push_back(Sent { flight: None, body: false, idle: false });
                    self.flush(conn);
                }
                Expiry::Idle => self.drop_link(conn, None, true),
            }
        }
        for p in 0..self.providers.len() {
            if self.has_ready(&self.providers[p]) {
                continue;
            }
            let before = now.saturating_sub(self.options.queue_timeout);
            for flight in self.providers[p].waited_since(before) {
                self.providers[p].unqueue(flight);
                if let Some(f) = self.flights.get_mut(&flight) {
                    let id = &self.providers[p].config.id;
                    let why = self.providers[p].last_dial_error.clone().unwrap_or_else(|| "no connection".into());
                    f.unanswered(p, format!("{id}: {why}"));
                }
                self.fail_over(flight, false);
            }
        }
        // Memory or download slots may have come back since work last waited for them.
        self.dirty.iter_mut().for_each(|d| *d = true);
    }

    /// A command's reply didn't come in time: the connection is closed, since what is
    /// left of the reply can't be told from the next one.
    fn timed_out(&mut self, conn: u64) {
        let Some(link) = self.links.get(&conn) else {
            return;
        };
        let front = link.sent.front().copied();
        let p = link.provider;
        log::debug!("{}: no reply in time; closing the connection", self.providers[p].config.id);
        if let Some(Sent { flight: Some(flight), .. }) = front
            && let Some(f) = self.flights.get_mut(&flight)
        {
            f.timed_out = true;
        }
        match front {
            Some(Sent { flight: None, .. }) => self.drop_link(conn, None, true),
            _ => self.drop_link(conn, Some("timed out".into()), false),
        }
    }

    pub fn providers(&self) -> impl Iterator<Item = (&ProviderConfig, Counters)> {
        self.providers.iter().map(|p| (&p.config, p.counters))
    }

    /// Drops the articles in memory no reader holds.
    pub fn drop_cached(&mut self) {
        self.ram.clear();
    }
}

fn tls_client(config: &ProviderConfig) -> Result<UnbufferedClientConnection, String> {
    let name = ServerName::try_from(config.host.clone()).map_err(|e| format!("TLS: {e}"))?;
    UnbufferedClientConnection::new(nntp::client_config(config.tls_skip_verify), name)
        .map_err(|e| format!("TLS: {e}"))
}
