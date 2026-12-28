//! Fetching articles from providers, with no I/O of its own: connections per account,
//! work by priority, failover across providers, and articles kept in memory. The driver
//! carries out `Action`s and reports back through the socket calls.

mod affinity;
pub mod disk;
mod link;
mod misses;
mod order;
mod provider;
mod ram;
mod wire;

pub use disk::{DiskKey, Spot, Stored};
pub use provider::{Counters, ProviderConfig};

use crate::Time;
use crate::article::{Article, DecodeError, Expected, Keep};
use crate::ids::{IdMap, IdSet};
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

/// What a provider is doing, for a dashboard.
#[derive(Debug, Clone)]
pub struct ProviderStatus {
    pub id: String,
    /// `online`, `connecting`, `offline` or `auth_failed`.
    pub state: &'static str,
    /// Connections open or opening, those signed in, and those with commands on them.
    pub open: usize,
    pub ready: usize,
    pub working: usize,
    /// Connections it may have now; less than configured once the server said it was full.
    pub allowed: usize,
    /// Commands on its connections.
    pub busy: usize,
    pub queued: usize,
    pub tripped: bool,
    /// Bytes a second one transfer gets.
    pub rate: u64,
    pub last_dial_error: Option<String>,
    pub dial_failed_ago: Option<Duration>,
    pub signed_in_ago: Option<Duration>,
    pub counters: Counters,
}

/// Where fetches found their articles: memory, the disk cache, or a provider.
#[derive(Debug, Clone, Copy, Default)]
pub struct Caching {
    pub memory_hits: u64,
    pub disk_hits: u64,
    pub misses: u64,
    pub disk_bytes: u64,
    pub disk_articles: u64,
}

/// Memory set aside for an article whose NZB entry declares no size.
const UNDECLARED: usize = 1 << 20;
/// The most set aside for one article, whatever its NZB entry declares, so it fits the
/// budget's free share.
const MOST_RESERVED: usize = 8 << 20;
/// The message-id a keepalive asks about; any answer shows the connection works.
const KEEPALIVE_ID: &str = "keepalive@engine.invalid";
/// Bytes of articles no reader holds that stay in memory, for a reader going back a little;
/// keeping more is the disk cache's job.
const RAM_SPARE: u64 = 16 << 20;
/// A replacement connection costs its sign-in this many times over, as it also starts
/// slow while its window grows.
const REPLACE_COST: f64 = 2.0;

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
    /// After this long with nothing asked for, articles in memory are dropped and the
    /// memory goes back to the OS.
    pub idle_trim: Duration,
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
            idle_trim: Duration::from_secs(5 * 60),
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum Priority {
    /// Playback.
    High = 0,
    /// Imports and other work someone waits for.
    Low = 1,
    /// Background checks: in the room other work leaves, on at most three quarters of
    /// the connections.
    Idle = 2,
}

#[derive(Debug, Clone)]
pub struct Request {
    pub id: String,
    pub part: u32,
    pub begin: Option<u64>,
    /// The NZB's declared size, which sizes the memory set aside.
    pub bytes: u32,
    pub priority: Priority,
    /// The release it belongs to, for its provider order.
    pub release: Option<ContentHash>,
    pub keep: Keep,
    /// Kept in memory after, for reads to come; work that reads through once has none.
    pub cache: bool,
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
    /// Read an article from disk, checking it is the one asked for, then call `loaded`.
    Load { load: u64, id: String, part: u32, at: Stored },
    /// Write an article to the disk cache; nothing reports back.
    Store { id: String, article: Arc<Article>, at: Spot },
}

#[derive(Debug)]
pub enum Event {
    Fetched { fetch: FetchId, result: Result<Arc<Article>, FetchError> },
    Probed { fetch: FetchId, result: Probed },
}

/// How a probe asks the providers: never shared, cached or remembered, as it is their
/// answers it wants, not the article.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Ask {
    /// STAT on each provider in turn until one has it.
    Stat,
    /// BODY on each provider in turn until one has it.
    Body,
    /// DATE on each provider in turn until one answers; the id is ignored.
    Date,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Probed {
    /// The provider that has it.
    Present(usize),
    /// Every provider asked answered that it hasn't.
    Missing,
    /// Not every provider answered, and none had it.
    Unanswered,
    /// Rebuilt and kept here, so the providers weren't asked.
    Kept,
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
    begin: Option<u64>,
    bytes: u32,
    keep: Keep,
    priority: Priority,
    release: Option<ContentHash>,
    cache: bool,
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
    links: IdMap<u64, Link>,
    flights: IdMap<FlightId, Flight>,
    /// Flights by message-id, for requests to share them.
    by_id: HashMap<String, Vec<FlightId>>,
    waiting: IdMap<FetchId, FlightId>,
    /// Flights whose requests all left while on the wire; their articles are only cached,
    /// for a reader coming back.
    abandoned: IdSet<FlightId>,
    /// Flights a read waits for.
    hurried: IdSet<FlightId>,
    resolving: IdMap<u64, usize>,
    ram: Ram,
    disk: Disk,
    /// Articles the host keeps itself, rebuilt where no provider has them.
    local: HashSet<DiskKey>,
    caching: Caching,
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
            local: HashSet::new(),
            options,
            providers,
            links: IdMap::default(),
            flights: IdMap::default(),
            by_id: HashMap::new(),
            waiting: IdMap::default(),
            abandoned: IdSet::default(),
            hurried: IdSet::default(),
            resolving: IdMap::default(),
            ram: Ram::default(),
            caching: Caching::default(),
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
        if let Some(article) = self.ram.get(&request.id) {
            self.caching.memory_hits += 1;
            self.events.push_back(Event::Fetched { fetch, result: Ok(article) });
            return fetch;
        }
        // An article kept here was rebuilt because the providers miss it.
        if !self.local.contains(&DiskKey::of(&request.id))
            && let Some(error) = self.misses.get(&request.id, now)
        {
            self.events.push_back(Event::Fetched { fetch, result: Err(error) });
            return fetch;
        }
        let shared = self.by_id.get(&request.id).and_then(|flights| {
            flights.iter().copied().find(|f| self.flights[f].keep.covers(request.keep))
        });
        if let Some(flight) = shared {
            self.join(flight, fetch, request.priority);
            self.flights.get_mut(&flight).expect("a flight").cache |= request.cache;
            return fetch;
        }
        let flight_id = self.id();
        let candidates = order::candidates(&self.providers, &mut self.affinity, request.release, now);
        let key = DiskKey::of(&request.id);
        let stored = match self.local.contains(&key) {
            true => Some(Stored::Kept(key)),
            false => self.disk.spot(key).map(Stored::Cache),
        };
        match stored {
            Some(_) => self.caching.disk_hits += 1,
            None => self.caching.misses += 1,
        }
        self.by_id.entry(request.id.clone()).or_default().push(flight_id);
        self.flights.insert(
            flight_id,
            Flight {
                id: request.id.clone(),
                part: request.part,
                begin: request.begin,
                bytes: request.bytes,
                // An article on disk is read whole.
                keep: if stored.is_some() { Keep::All } else { request.keep },
                priority: request.priority,
                release: request.release,
                cache: request.cache,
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
        if let Some(at) = stored {
            self.flights.get_mut(&flight_id).expect("new flight").place = Place::Loading;
            self.actions.push_back(Action::Load {
                load: flight_id,
                id: request.id,
                part: request.part,
                at,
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
        if self.is_local(&id) {
            self.events.push_back(Event::Probed { fetch, result: Probed::Kept });
            return fetch;
        }
        let flight_id = self.id();
        let candidates: Vec<usize> = providers.into_iter().filter(|&p| p < self.providers.len()).collect();
        self.flights.insert(
            flight_id,
            Flight {
                id,
                part,
                begin: None,
                bytes: 0,
                keep: Keep::head(1),
                priority,
                release: None,
                cache: false,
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
                let again = self.disk.fading(key);
                self.deliver(load, article, again);
            }
            None => {
                self.disk.remove(key);
                self.attempt(load);
            }
        }
    }

    pub fn add_local(&mut self, keys: impl IntoIterator<Item = DiskKey>) {
        self.local.extend(keys);
    }

    pub fn is_local(&self, id: &str) -> bool {
        self.local.contains(&DiskKey::of(id))
    }

    /// What the disk cache held at startup, by slab.
    pub fn restore_disk(&mut self, held: Vec<disk::Held>) {
        self.disk.restore(held);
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

    /// A read waits for the fetch: it moves ahead of the rest of its class.
    pub fn hurry(&mut self, fetch: FetchId) {
        let Some(&flight_id) = self.waiting.get(&fetch) else { return };
        self.hurried.insert(flight_id);
        let flight = &self.flights[&flight_id];
        if let Place::Queued(p) = flight.place
            && self.providers[p].unqueue(flight_id)
        {
            self.providers[p].queue_front(flight_id, flight.priority, self.now);
            self.dirty[p] = true;
        }
        self.close_abandoned();
    }

    /// While a read waits, closes the connections busy only with abandoned articles whose
    /// rest would take longer than a replacement takes to open and get up to speed: the
    /// read gets their bandwidth, and their slots come back sooner.
    fn close_abandoned(&mut self) {
        let now = self.now;
        let mut doomed: Vec<(usize, u64)> = Vec::new();
        for (p, provider) in self.providers.iter().enumerate() {
            let Some(dial_ms) = provider.dial_ms() else { continue };
            let (provider_pace, _) = provider.measures();
            let mut slow: Vec<(f64, u64)> = Vec::new();
            for &conn in &provider.conns {
                let link = &self.links[&conn];
                let abandoned = !link.sent.is_empty() && link.sent.iter().all(|s| s.flight.is_some_and(|f| self.abandoned.contains(&f)));
                let pace = link.pace(now).unwrap_or(provider_pace);
                if link.state != State::Ready || !abandoned || pace <= 0.0 {
                    continue;
                }
                let bytes: u64 = link.sent.iter().filter_map(|s| self.flights.get(&s.flight?)).map(|f| u64::from(f.bytes)).sum();
                let left_ms = bytes.saturating_sub(link.front_bytes) as f64 / pace;
                if left_ms > REPLACE_COST * dial_ms {
                    slow.push((left_ms, conn));
                }
            }
            slow.sort_by(|a, b| b.0.total_cmp(&a.0));
            doomed.extend(slow.into_iter().take(provider.may_close(now)).map(|(_, conn)| (p, conn)));
        }
        if !doomed.is_empty() {
            log::debug!("closing {} connections busy with abandoned articles", doomed.len());
        }
        for (p, conn) in doomed {
            self.providers[p].closed_early(now);
            self.drop_link(conn, None, true);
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
        let place = flight.place;
        self.hurried.remove(&flight_id);
        match place {
            Place::Loading => {
                self.forget(flight_id);
            }
            Place::Queued(p) => {
                if p < self.providers.len() {
                    self.providers[p].unqueue(flight_id);
                }
                self.forget(flight_id);
            }
            // The reply is read whatever happens.
            Place::OnWire(_) => {
                self.abandoned.insert(flight_id);
                if !self.hurried.is_empty() {
                    self.close_abandoned();
                }
            }
        }
    }

    fn forget(&mut self, flight_id: FlightId) -> Option<Flight> {
        let flight = self.flights.remove(&flight_id)?;
        self.abandoned.remove(&flight_id);
        self.hurried.remove(&flight_id);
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
                flight.unanswered(p, format!("{}: sign-in refused", provider.config.name));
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
    /// `store`: it came from a provider, or from a slab emptied soon.
    fn deliver(&mut self, flight_id: FlightId, article: Article, store: bool) {
        let Some(flight) = self.forget(flight_id) else {
            return;
        };
        let article = Arc::new(article);
        if article.is_whole() && flight.cache {
            self.ram.insert(&flight.id, article.clone());
            self.ram.fit(RAM_SPARE);
            if store && let Some(at) = self.disk.add(DiskKey::of(&flight.id), article.data.len() as u64) {
                self.actions.push_back(Action::Store {
                    id: flight.id.clone(),
                    article: article.clone(),
                    at,
                });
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

    /// The providers' ids, by the index probes name them with.
    pub fn provider_ids(&self) -> Vec<String> {
        self.providers.iter().map(|p| p.config.id.clone()).collect()
    }

    pub fn memory(&self) -> &Memory {
        &self.memory
    }

    pub fn caching(&self) -> Caching {
        let (disk_bytes, disk_articles) = self.disk.size();
        Caching {
            disk_bytes,
            disk_articles,
            ..self.caching
        }
    }

    pub fn status(&self) -> Vec<ProviderStatus> {
        let now = self.now;
        self.providers
            .iter()
            .map(|p| {
                let links = || p.conns.iter().filter_map(|c| self.links.get(c)).filter(|l| l.state == State::Ready);
                let ready = links().count();
                let working = links().filter(|l| !l.sent.is_empty()).count();
                let state = match () {
                    _ if p.refused() => "auth_failed",
                    _ if ready > 0 => "online",
                    _ if !p.conns.is_empty() => "connecting",
                    _ => "offline",
                };
                ProviderStatus {
                    id: p.config.id.clone(),
                    state,
                    open: p.conns.len(),
                    ready,
                    working,
                    allowed: p.allowed,
                    busy: p.in_flight,
                    queued: p.queued(),
                    tripped: p.tripped(now),
                    rate: (p.measures().0 * 1000.0) as u64,
                    last_dial_error: p.last_dial_error.clone(),
                    dial_failed_ago: p.last_dial_error.as_ref().map(|_| now.since(p.dial_failed_at)),
                    signed_in_ago: p.signed_in_at.map(|at| now.since(at)),
                    counters: p.counters_at(now),
                }
            })
            .collect()
    }

    /// Drops the articles in memory no reader holds.
    pub fn drop_cached(&mut self) {
        self.ram.clear();
    }
}

/// Memory a fetch sets aside for a whole article its NZB entry declares `bytes` of.
fn reserved(bytes: u32) -> usize {
    match bytes as usize {
        0 => UNDECLARED,
        n => n.min(MOST_RESERVED),
    }
}

fn tls_client(config: &ProviderConfig) -> Result<UnbufferedClientConnection, String> {
    let name = ServerName::try_from(config.host.clone()).map_err(|e| format!("TLS: {e}"))?;
    UnbufferedClientConnection::new(nntp::client_config(config.tls_skip_verify), name)
        .map_err(|e| format!("TLS: {e}"))
}
