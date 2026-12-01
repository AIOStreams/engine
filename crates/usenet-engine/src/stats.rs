//! A file's stream in the stats shape every engine's streams share.

use serde_json::{Map, Value, json};
use std::collections::VecDeque;
use std::time::{Duration, Instant};
use stream::{Buffered, Rate, Sources, State, Stats, Waiting};
use usenet::fetch::{Caching, ProviderStatus};

/// A read waiting longer than this is buffering rather than streaming.
const BUFFERING: Duration = Duration::from_millis(500);
/// Read-ahead short of a window for this long is struggling; longer than a seek's ramp.
const STRUGGLING: Duration = Duration::from_secs(4);
/// What the download rate is measured over.
const RATE_SPAN: Duration = Duration::from_secs(3);

/// One file's stream as the reactor sees it.
#[derive(Debug, Clone, Default)]
pub struct StreamStatus {
    /// Bytes handed to its readers.
    pub delivered: u64,
    /// Articles that came for its readers, from providers or the caches, and their
    /// decoded bytes.
    pub articles: u64,
    pub received: u64,
    /// Bytes of the file served as zeros, as no provider has them.
    pub padded: u64,
    /// Why the file can't be played on: it lost bytes its container can't do without.
    pub failed: Option<&'static str>,
    /// The reader furthest past its last seek.
    pub reader: Option<ReaderStatus>,
    pub providers: Vec<ProviderStatus>,
    pub caching: Caching,
}

#[derive(Debug, Clone, Copy)]
pub struct ReaderStatus {
    pub position: u64,
    /// Bytes in hand in order from the position.
    pub buffered: u64,
    /// Articles on their way, and the most that may be.
    pub in_flight: usize,
    pub window: u64,
    /// How long its read has waited, while one does.
    pub waiting: Option<Duration>,
    /// A window of articles in hand, or nothing on its way.
    pub ahead: bool,
}

/// What a stream's stats measure across calls.
#[derive(Default)]
pub(crate) struct Meter {
    received: VecDeque<(Instant, u64)>,
    short_since: Option<Instant>,
}

impl Meter {
    pub(crate) fn stats(&mut self, s: &StreamStatus, bitrate: Option<u64>) -> Stats {
        let now = Instant::now();
        let down = self.rate(now, s.received);
        let sum = |count: fn(&ProviderStatus) -> usize| s.providers.iter().map(count).sum::<usize>();
        let (allowed, ready, working) = (sum(|p| p.allowed), sum(|p| p.ready), sum(|p| p.working));
        let reader = s.reader;
        let waited = reader.and_then(|r| r.waiting).is_some_and(|w| w > BUFFERING);
        let short = reader.is_some_and(|r| !r.ahead);
        if !short {
            self.short_since = None;
        }
        let short_for = match short {
            true => now - *self.short_since.get_or_insert(now),
            false => Duration::ZERO,
        };
        let held_up = if ready == 0 { Waiting::Connecting } else { Waiting::Data };
        let (state, waiting) = match () {
            _ if s.failed.is_some() => (State::Failed, None),
            _ if s.delivered == 0 => (State::Starting, Some(held_up)),
            _ if waited => (State::Buffering, Some(held_up)),
            _ if short_for > STRUGGLING => (State::Struggling, None),
            _ => (State::Streaming, None),
        };
        let problem = match (state, waiting) {
            (State::Failed, _) => Some("damaged"),
            (_, Some(Waiting::Connecting)) => providers_problem(&s.providers),
            _ => None,
        };
        let buffered = reader.map_or(0, |r| r.buffered);
        Stats {
            kind: "usenet",
            state,
            waiting,
            problem,
            bitrate,
            buffered: Buffered {
                bytes: buffered,
                seconds: bitrate.filter(|&b| b > 0).map(|b| buffered as f64 / b as f64),
            },
            rate: Rate { down, up: 0 },
            sources: Sources {
                known: allowed,
                connected: ready,
                sending: working,
            },
            detail: detail(s),
        }
    }

    /// Bytes a second that came over the last few seconds.
    fn rate(&mut self, now: Instant, received: u64) -> u64 {
        self.received.push_back((now, received));
        while self.received.len() > 2 && now - self.received[1].0 >= RATE_SPAN {
            self.received.pop_front();
        }
        let (then, from) = self.received[0];
        let secs = (now - then).as_secs_f64();
        match secs > 0.0 {
            true => (received.saturating_sub(from) as f64 / secs) as u64,
            false => 0,
        }
    }
}

fn providers_problem(providers: &[ProviderStatus]) -> Option<&'static str> {
    let refused = |p: &ProviderStatus| p.state == "auth_failed";
    let unreachable = |p: &ProviderStatus| p.state == "offline" && p.last_dial_error.is_some();
    if providers.is_empty() || !providers.iter().all(|p| refused(p) || unreachable(p)) {
        return None;
    }
    Some(if providers.iter().any(refused) { "refused" } else { "unreachable" })
}

fn detail(s: &StreamStatus) -> Map<String, Value> {
    let mut detail = Map::new();
    let mut put = |key: &str, value: Value| {
        detail.insert(key.to_string(), value);
    };
    put("articles", json!(s.articles));
    put("received", json!(s.received));
    put("padded", json!(s.padded));
    if let Some(r) = s.reader {
        put("inFlight", json!(r.in_flight));
        put("window", json!(r.window));
    }
    let c = s.caching;
    let fetched = c.memory_hits + c.disk_hits + c.misses;
    if fetched > 0 {
        put("cacheHits", json!((c.memory_hits + c.disk_hits) as f64 / fetched as f64));
    }
    let providers: Vec<Value> = s
        .providers
        .iter()
        .map(|p| {
            let c = p.counters;
            json!({
                "id": p.id,
                "state": p.state,
                "ready": p.ready,
                "working": p.working,
                "allowed": p.allowed,
                "articles": c.articles,
                "bytes": c.bytes,
                "missing": c.missing,
                "errors": c.errors,
                "firstByteMs": (c.ttfb_samples > 0).then(|| c.ttfb_ms / c.ttfb_samples),
            })
        })
        .collect();
    put("providers", Value::Array(providers));
    detail
}
