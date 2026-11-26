//! The usenet half of the control API: providers pushed by the parent, NZBs imported on
//! the request's thread, and their files served.

mod config;
mod files;
mod health;
mod providers;

use super::api::{Failure, json, param, parse};
use config::Config;
use files::describe;
use health::{Health, Notify, Repairing, watch};
use super::streams::Streams;
use serde::Deserialize;
use serde_json::{Value, json};
use std::collections::HashMap;
use std::sync::mpsc::Receiver;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, OnceLock, Weak};
use std::thread;
use std::time::{Duration, Instant};
use stream::{Reply, Request};
use torrent_engine::torrent::url::percent_decode;
use usenet_engine::usenet::fetch::ProviderConfig;
use usenet_engine::usenet::census::Snapshot;
use usenet_engine::usenet::holes::{Kind, Run, Runs, Verdict};
use usenet_engine::usenet::import::{Discs, Listing};
use usenet_engine::usenet::nzb::{ContentHash, Nzb};
use usenet_engine::repair::{Progress, Repaired, Stage};
use usenet_engine::{Added, Engine, Error, Event, Opened, WINDOW};

type Releases = Arc<Mutex<HashMap<ContentHash, Arc<Held>>>>;
type Healths = Arc<Mutex<HashMap<ContentHash, Health>>>;

/// How long a release nothing streams or checks stays in memory. A request after that
/// reads it back from the engine's store, or, with none, answers that it isn't added.
const IDLE_RELEASE: Duration = Duration::from_secs(5 * 60);

#[derive(Default)]
pub struct Usenet {
    running: Mutex<Option<Running>>,
    releases: Releases,
    pub streams: Streams<(ContentHash, String)>,
    health: Healths,
    notify: OnceLock<Notify>,
}

struct Running {
    engine: Arc<Engine>,
    config: Config,
}

/// An imported release in memory, while it is used.
struct Held {
    listing: Listing,
    took: Duration,
    kept: bool,
    password: Option<String>,
    release: Arc<Opened>,
    used: Mutex<Instant>,
}

impl Held {
    fn touch(self: &Arc<Self>) -> Arc<Self> {
        *self.used.lock().unwrap() = Instant::now();
        self.clone()
    }
}

impl Usenet {
    pub fn route(&self, request: &Request, parts: &[&str], query: &str) -> Result<Reply, Failure> {
        match (request.method.as_str(), parts) {
            ("PUT", ["config"]) => {
                self.configure(parse(&request.body)?)?;
                Ok(json(200, &()))
            }
            // A provider as given, saved or not; neither touches the running engine.
            ("POST", ["providers", "test"]) => Ok(json(200, &providers::test(&parse(&request.body)?))),
            ("POST", ["providers", "speedtest"]) => Ok(json(200, &providers::speed_test(parse(&request.body)?)?)),
            ("GET", ["stats"]) => {
                let engine = self.engine()?;
                let (status, caching) = engine.status().map_err(failure)?;
                let providers: Vec<Value> = status
                    .into_iter()
                    .map(|p| {
                        let c = p.counters;
                        json!({
                            "id": p.id,
                            "state": p.state,
                            "open": p.open,
                            "ready": p.ready,
                            "allowed": p.allowed,
                            "busy": p.busy,
                            "queued": p.queued,
                            "tripped": p.tripped,
                            "rate": p.rate,
                            "lastDialError": p.last_dial_error,
                            "articles": c.articles,
                            "bytes": c.bytes,
                            "missing": c.missing,
                            "undecodable": c.undecodable,
                            "errors": c.errors,
                            "zeroed": c.zeroed,
                            "busyMs": c.busy_ms,
                            "fetchMs": c.fetch_ms,
                            "ttfbMs": c.ttfb_ms,
                            "ttfbSamples": c.ttfb_samples,
                        })
                    })
                    .collect();
                let memory = engine.memory();
                Ok(json(
                    200,
                    &json!({
                        "memory": { "held": memory.held(), "budget": memory.budget() },
                        "cache": {
                            "memoryHits": caching.memory_hits,
                            "diskHits": caching.disk_hits,
                            "misses": caching.misses,
                            "diskBytes": caching.disk_bytes,
                            "diskArticles": caching.disk_articles,
                        },
                        "releases": self.releases.lock().unwrap().len(),
                        "streams": self.streams.count(),
                        "providers": providers,
                    }),
                ))
            }
            ("POST", ["releases"]) => {
                let password = param(query, "password").map(|p| decode(p, true)).filter(|p| !p.is_empty());
                let (hash, held) = self.add(&request.body, password)?;
                Ok(json(200, &self.describe(hash, &held)))
            }
            ("GET", ["releases", hash]) => {
                let hash = release_hash(hash)?;
                let held = self.held(hash)?;
                Ok(json(200, &self.describe(hash, &held)))
            }
            ("DELETE", ["releases", hash]) => {
                let hash = release_hash(hash)?;
                if let Some(r) = self.health.lock().unwrap().remove(&hash).and_then(|h| h.repair) {
                    r.stop.store(true, Ordering::Relaxed);
                }
                self.streams.close(|(h, _)| *h == hash);
                self.releases.lock().unwrap().remove(&hash);
                if let Ok(engine) = self.engine() {
                    engine.forget(hash);
                }
                Ok(json(200, &()))
            }
            ("GET" | "HEAD", ["releases", hash, "files", selector]) => {
                let hash = release_hash(hash)?;
                let held = self.held(hash)?;
                let key = (hash, decode(selector, false));
                // Found before the streams are locked: finding a file may fetch its size.
                let file = match self.streams.find(&key) {
                    Some(_) => None,
                    None => Some(held.file(&key.1)?),
                };
                let (window, fill) = self.stream_settings();
                let shared = self.streams.get(key, || {
                    let file = file.ok_or(Failure(409, "the stream just closed".into()))?;
                    let mut stream = held.release.stream(file.name, file.layout, file.checks);
                    stream.set_window(window);
                    if fill && file.matroska {
                        stream.fill_matroska();
                    }
                    Ok::<Box<dyn stream::Source>, Failure>(Box::new(stream))
                })?;
                Ok(Reply::Source(shared))
            }
            // Rebuilds the release's lost articles from its PAR2 set, in the background.
            ("POST", ["releases", hash, "repair"]) => {
                let hash = release_hash(hash)?;
                self.repair(hash)?;
                Ok(json(202, &()))
            }
            // Checks the release's articles again, all or `samples` of them.
            ("POST", ["releases", hash, "check"]) => {
                let hash = release_hash(hash)?;
                let held = self.held(hash)?;
                let samples = param(query, "samples").and_then(|s| s.parse().ok());
                let engine = self.engine()?;
                let mut health = self.health.lock().unwrap();
                let h = health.entry(hash).or_default();
                if let Some((running, _)) = h.census.take() {
                    engine.cancel_census(running);
                }
                h.census = Some((engine.census(&held.release, held.listing.targets(), samples), samples.is_some()));
                Ok(json(202, &()))
            }
            ("POST", ["releases", hash, "files", selector, "warm"]) => {
                let held = self.held(release_hash(hash)?)?;
                held.release.warm(held.file(&decode(selector, false))?.layout);
                Ok(json(200, &()))
            }
            _ => Err(Failure(404, "no such endpoint".into())),
        }
    }

    /// Where changes to releases' standing go, for engines started from now on.
    pub fn notify_with(&self, notify: Notify) {
        let _ = self.notify.set(notify);
    }

    /// Closes the streams nothing reads, then lets go of the releases nothing uses.
    pub fn sweep(&self) {
        self.streams.sweep();
        let health = self.health.lock().unwrap();
        self.releases.lock().unwrap().retain(|hash, held| {
            // Held by a request, a stream, or a census reading through the release.
            Arc::strong_count(held) > 1
                || Arc::strong_count(&held.release) > 1
                || health.get(hash).is_some_and(|h| h.census.is_some())
                || held.used.lock().unwrap().elapsed() < IDLE_RELEASE
        });
    }

    pub fn stop(&self) {
        self.streams.clear();
        self.releases.lock().unwrap().clear();
        self.running.lock().unwrap().take();
    }

    fn engine(&self) -> Result<Arc<Engine>, Failure> {
        let running = self.running.lock().unwrap();
        let running = running.as_ref().ok_or(Failure(409, "no usenet configuration".into()))?;
        Ok(running.engine.clone())
    }

    fn describe(&self, hash: ContentHash, held: &Held) -> Value {
        let running = self.health.lock().unwrap().get(&hash).and_then(|h| h.census.map(|(id, _)| id));
        // Asked of the reactor without the health lock, which its events thread takes.
        let progress = running
            .and_then(|id| self.engine().ok()?.census_snapshot(id))
            .map(|(s, _)| (s.sampled, s.total));
        describe(hash, held, self.health.lock().unwrap().get(&hash), progress)
    }

    /// The read-ahead window, and whether Matroska damage is rewritten, for new streams.
    fn stream_settings(&self) -> (u32, bool) {
        let running = self.running.lock().unwrap();
        let config = running.as_ref().map(|r| &r.config);
        (
            config.and_then(|c| c.prefetch_segments).unwrap_or(WINDOW),
            config.and_then(|c| c.matroska_hole_fill).unwrap_or(true),
        )
    }

    fn discs(&self) -> Discs {
        self.running.lock().unwrap().as_ref().map(|r| r.config.discs).unwrap_or_default()
    }

    /// Imports an NZB, or answers with the release already imported with that password.
    fn add(&self, body: &[u8], password: Option<String>) -> Result<(ContentHash, Arc<Held>), Failure> {
        let engine = self.engine()?;
        let nzb = Nzb::parse(body).map_err(|e| Failure::bad(&e.to_string()))?;
        let hash = nzb.hash;
        if let Some(held) = self.releases.lock().unwrap().get(&hash).filter(|h| h.password == password) {
            return Ok((hash, held.touch()));
        }
        let added = engine.add(nzb, body, password.as_deref(), self.discs()).map_err(failure)?;
        Ok((hash, self.hold(&engine, added)?))
    }

    /// Starts rebuilding a kept release's lost articles; one repair runs at a time.
    fn repair(&self, hash: ContentHash) -> Result<(), Failure> {
        let engine = self.engine()?;
        let added = engine.stored(hash, self.discs()).map_err(failure)?.ok_or(Failure(404, "release not added".into()))?;
        let stop = Arc::new(AtomicBool::new(false));
        let known = {
            let mut health = self.health.lock().unwrap();
            if health.values().any(|h| h.repair.as_ref().is_some_and(|r| r.result.is_none())) {
                return Err(Failure(409, "a repair is running".into()));
            }
            let h = health.entry(hash).or_default();
            let known = h.census.is_none() && h.checked.as_ref().is_some_and(|c| c.complete);
            h.repair = Some(Repairing {
                progress: Progress {
                    stage: Stage::Recovery,
                    done: 0,
                    total: 0,
                },
                result: None,
                stop: stop.clone(),
            });
            known
        };
        let (health, releases, notify) = (self.health.clone(), self.releases.clone(), self.notify.get().cloned());
        let spawned = thread::Builder::new().name("usenet-repair".into()).spawn(move || {
            let report = |progress: Progress| {
                if let Some(r) = health.lock().unwrap().get_mut(&hash).and_then(|h| h.repair.as_mut()) {
                    r.progress = progress;
                }
            };
            let result = engine.repair(&added.release, &added.listing, known, &report, &stop);
            match &result {
                Ok(r) => log::info!("release {hash}: {} articles rebuilt from {} bytes in {:?}", r.articles, r.read, r.took),
                Err(e) => log::warn!("release {hash} not repaired: {e}"),
            }
            let mut health = health.lock().unwrap();
            let Some(h) = health.get_mut(&hash) else { return };
            if let Ok(repaired) = &result {
                h.missing = Runs::from(&repaired.holes);
                if repaired.holes.is_empty() {
                    (h.verdict, h.why, h.played) = (Some(Verdict::Clean), None, false);
                    h.unplayable.clear();
                }
            }
            if let Some(r) = h.repair.as_mut() {
                r.result = Some(result.map_err(|e| e.to_string()));
            }
            let message = json!({ "type": "usenet", "release": hash.to_string(), "damage": files::damage(h, None) });
            drop(health);
            // Read back from the store with the holes it has left.
            releases.lock().unwrap().remove(&hash);
            if let Some(notify) = &notify {
                notify(message);
            }
        });
        spawned.map(|_| ()).map_err(|e| Failure(500, e.to_string()))
    }

    /// A release in memory, or kept by the engine from before.
    fn held(&self, hash: ContentHash) -> Result<Arc<Held>, Failure> {
        if let Some(held) = self.releases.lock().unwrap().get(&hash) {
            return Ok(held.touch());
        }
        let engine = self.engine()?;
        let added = engine.stored(hash, self.discs()).map_err(failure)?.ok_or(Failure(404, "release not added".into()))?;
        self.hold(&engine, added)
    }

    fn hold(&self, engine: &Arc<Engine>, added: Added) -> Result<Arc<Held>, Failure> {
        let hash = added.hash;
        let spot = self.running.lock().unwrap().as_ref().is_some_and(|r| r.config.spot_checks());
        {
            let mut health = self.health.lock().unwrap();
            let h = health.entry(hash).or_default();
            h.missing = Runs::from(&added.release.holes);
            if let Some(id) = added.census {
                h.census = Some((id, spot));
            }
        }
        let held = Arc::new(Held {
            password: added.release.keys().password().map(str::to_string),
            listing: added.listing,
            took: added.took,
            kept: added.kept,
            release: engine.open(added.release),
            used: Mutex::new(Instant::now()),
        });
        // A configuration change while importing stopped the engine this was opened on.
        let current = self.running.lock().unwrap().as_ref().is_some_and(|r| Arc::ptr_eq(&r.engine, engine));
        if !current {
            return Err(Failure(409, "the usenet configuration changed during the import".into()));
        }
        let kept = {
            let mut releases = self.releases.lock().unwrap();
            match releases.get(&hash) {
                // Another request read it back first: one copy in the reactor.
                Some(other) if other.password == held.password => other.touch(),
                other => {
                    // Streams of the import with another password.
                    if other.is_some() {
                        self.streams.close(|(h, _)| *h == hash);
                    }
                    releases.insert(hash, held.clone());
                    held.clone()
                }
            }
        };
        if let Some(id) = added.census {
            engine.census_reads(id, &kept.release);
        }
        if !Arc::ptr_eq(&kept, &held) {
            return Ok(kept);
        }
        // A season pack's episode is warmed when its stream is minted instead.
        if let Some(file) = usenet_engine::files::best(&held.listing).and_then(|s| held.file(&s).ok()) {
            held.release.warm(file.layout);
        }
        Ok(held)
    }
}

fn failure(e: Error) -> Failure {
    let status = match e {
        Error::Nzb(_) => 400,
        Error::Fetch(_) => 502,
        Error::NoSize => 409,
        Error::TimedOut => 504,
        Error::Stopped => 503,
    };
    Failure(status, e.to_string())
}

fn release_hash(text: &str) -> Result<ContentHash, Failure> {
    text.parse().map_err(|_| Failure::bad("bad release hash"))
}

/// `plus` reads `+` as a space, as a query does and a path doesn't.
fn decode(text: &str, plus: bool) -> String {
    String::from_utf8_lossy(&percent_decode(text, plus)).into_owned()
}
